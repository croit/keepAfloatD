#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
export ROOT_DIR
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-keepafloatd-e2e-issue51}"
export ARTIFACT_DIR="${ARTIFACT_DIR:-${ROOT_DIR}/e2e-artifacts/compose51}"
export KEEPAFLOATD_E2E_LOCAL_INTERFACES=1
# shellcheck source=tests/e2e/scripts/lib.sh
. "${ROOT_DIR}/tests/e2e/scripts/lib.sh"

cleanup() {
  local status=$?
  trap - EXIT
  capture_cluster_artifacts local_interfaces || status=1
  compose down -v --remove-orphans || status=1
  exit "${status}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

reset_cluster

compose exec -T node-a cat /usr/local/bin/keepafloatd |
  compose exec -T e2e-runner sh -c 'cat >/shared/reload-test-daemon && chmod 0755 /shared/reload-test-daemon'
compose cp "${ROOT_DIR}/tests/config_reload.py" e2e-runner:/shared/config_reload.py
runner_sh 'timeout 30 python3 /shared/config_reload.py --binary /shared/reload-test-daemon'
wait_for_startup_without_overlap 30 "${NODES[@]}"
wait_for_single_agreed_leader 20
log "VIPs bound on eno1, ens3 and bond0 with one owner per VIP"

set_node_unhealthy node-a
wait_for_even_without_overlap 20 node-b node-c
assert_node_lacks_all_vips node-a
log "unhealthy holder released its VIP to a different local interface"

set_node_healthy node-a
wait_for_even_without_overlap 20 "${NODES[@]}"
log "heterogeneous-interface recovery passed"

node_sh node-a "sed -i 's@^  command:.*@  command: [\"/bin/sh\", \"-c\", \"touch /shared/reload-health-observed; exit 1\"]@' /tmp/local-interface.yaml"
replacement_probe_ran() { runner_sh 'test -f /shared/reload-health-observed'; }
wait_until 12 replacement_probe_ran || { dump_cluster_diagnostics; fail "replacement health command did not run"; exit 1; }
wait_for_even_without_overlap 20 node-b node-c
assert_node_lacks_all_vips node-a
service_is_running node-a
log "configuration update released old VIPs and started the replacement health command"

checkpoint="$(log_checkpoint)"
node_sh node-a "sed -i 's/stale_secs: 6/stale_secs: 7/; s@touch /shared/reload-health-observed; exit 1@touch /shared/rejected-health-command; exit 0@' /tmp/local-interface.yaml"
wait_for_log_any_after "${checkpoint}" 5 'configuration candidate rejected'
runner_sh 'test ! -e /shared/rejected-health-command'
assert_node_lacks_all_vips node-a
assert_unique_holders
service_is_running node-a
log "shared-policy drift stayed rejected after a local runtime replacement"
