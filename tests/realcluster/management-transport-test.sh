#!/usr/bin/env bash
# Exercise management routing without accessing a live host or private env.sh.
set -uo pipefail

SOURCE_HARNESS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT
mkdir -p "${scratch}/harness" "${scratch}/bin"
cp "${SOURCE_HARNESS}/lib.sh" "${SOURCE_HARNESS}/evidence.sh" "${scratch}/harness/"
cp "${SOURCE_HARNESS}/env.example.sh" "${scratch}/harness/env.sh"
export SSH_CTL_DIR="${scratch}/ssh" TRANSPORT_LOG="${scratch}/calls"
export SSH_COMMAND_TIMEOUT=23 MGMT_LOCAL=0

cat > "${scratch}/bin/timeout" <<'FAKE'
#!/usr/bin/env bash
[[ "$1" == --foreground && "$2" == 23 ]] || exit 90
shift 2
printf 'timeout\n' >> "${TRANSPORT_LOG}"
[[ -z "${FAKE_TIMEOUT_STATUS:-}" ]] || exit "${FAKE_TIMEOUT_STATUS}"
exec "$@"
FAKE
cat > "${scratch}/bin/ssh" <<'FAKE'
#!/usr/bin/env bash
while [[ "$1" == -* ]]; do shift 2; done
printf 'ssh:%s\n' "$1" >> "${TRANSPORT_LOG}"
shift
[[ -z "${FAKE_SSH_STATUS:-}" ]] || exit "${FAKE_SSH_STATUS}"
exec bash -c "$*"
FAKE
cat > "${scratch}/bin/docker" <<'FAKE'
#!/usr/bin/env bash
[[ "$1" == exec && "$2" == -i && "$3" == -- ]] || exit 91
shift 3
[[ "$1" == "${EXPECTED_CONTAINER}" ]] || exit 92
printf 'docker\n' >> "${TRANSPORT_LOG}"
shift
export FAKE_DOCKER_ACTIVE=1
exec "$@"
FAKE
cat > "${scratch}/bin/base64" <<'FAKE'
#!/usr/bin/env python3
import base64
import sys
data = sys.stdin.buffer.read()
sys.stdout.buffer.write(base64.b64decode(data) if '-d' in sys.argv else base64.b64encode(data))
FAKE
chmod +x "${scratch}/bin/"*
export PATH="${scratch}/bin:${PATH}"
# shellcheck source=lib.sh
source "${scratch}/harness/lib.sh"

failures=0
assert() {
  local description="${1:?}"; shift
  : > "${TRANSPORT_LOG}"
  if ("$@"); then
    printf 'ok - %s\n' "${description}"
  else
    printf 'not ok - %s\n' "${description}" >&2
    failures=$((failures + 1))
  fi
}

native_command() {
  unset MGMT_CONTAINER
  [[ "$(mgmt_sh printf "'%s'" "'native space'")" == 'native space' ]] || return 1
  ! grep -q '^docker$' "${TRANSPORT_LOG}"
}
container_command() {
  export MGMT_CONTAINER=management EXPECTED_CONTAINER=management
  [[ "$(mgmt_sh 'printf "%s" "${FAKE_DOCKER_ACTIVE:-native}"')" == 1 ]]
}
quoted_command() {
  export MGMT_CONTAINER=management EXPECTED_CONTAINER=management
  local payload="single' double\" slash\\ dollar\$(printf unexpected)"
  [[ "$(mgmt_sh "printf '%s' $(shell_quote "${payload}")")" == "${payload}" ]] || return 1
  grep -q '^docker$' "${TRANSPORT_LOG}"
}
quoted_container() {
  export MGMT_CONTAINER="-container; touch $(shell_quote "${scratch}/injected"); #"
  export EXPECTED_CONTAINER="${MGMT_CONTAINER}"
  [[ "$(mgmt_sh 'printf safe')" == safe ]] || return 1
  [[ ! -e "${scratch}/injected" ]] || return 1
  grep -q '^docker$' "${TRANSPORT_LOG}"
}
stdin_bytes() {
  export MGMT_CONTAINER=management EXPECTED_CONTAINER=management
  printf 'first\000second\nlast\n' > "${scratch}/input"
  mgmt_sh cat < "${scratch}/input" > "${scratch}/output" || return 1
  cmp "${scratch}/input" "${scratch}/output" || return 1
  grep -q '^docker$' "${TRANSPORT_LOG}"
}
node_command() {
  export MGMT_CONTAINER=management EXPECTED_CONTAINER=management
  [[ "$(node_sh 192.0.2.101 'printf "%s" "${FAKE_DOCKER_ACTIVE:-native}"')" == 1 ]] || return 1
  grep -q '^ssh:192.0.2.101$' "${TRANSPORT_LOG}"
}
command_failure() {
  export MGMT_CONTAINER=management EXPECTED_CONTAINER=management
  local status=0
  mgmt_sh 'exit 37' || status=$?
  [[ "${status}" == 37 ]] || return 1
  grep -q '^docker$' "${TRANSPORT_LOG}"
}
ssh_failure() {
  export MGMT_CONTAINER=management EXPECTED_CONTAINER=management FAKE_SSH_STATUS=255
  local status=0
  mgmt_sh 'touch forbidden' || status=$?
  [[ "${status}" == 255 ]] || return 1
  ! grep -q '^docker$' "${TRANSPORT_LOG}"
}
outer_timeout() {
  export MGMT_CONTAINER=management EXPECTED_CONTAINER=management FAKE_TIMEOUT_STATUS=124
  local status=0
  mgmt_sh 'touch forbidden' || status=$?
  [[ "${status}" == 124 && "$(cat "${TRANSPORT_LOG}")" == timeout ]]
}

local_native_command() {
  MGMT_LOCAL=1 MGMT_CONTAINER=""
  [[ "$(mgmt_sh printf "'%s'" "'local space'")" == 'local space' ]] || return 1
  grep -q '^timeout$' "${TRANSPORT_LOG}" || return 1
  ! grep -q '^ssh:' "${TRANSPORT_LOG}"
}
local_container_command() {
  export MGMT_LOCAL=1 MGMT_CONTAINER=management EXPECTED_CONTAINER=management
  [[ "$(mgmt_sh 'printf "%s" "${FAKE_DOCKER_ACTIVE:-native}"')" == 1 ]] || return 1
  grep -q '^timeout$' "${TRANSPORT_LOG}" || return 1
  ! grep -q '^ssh:' "${TRANSPORT_LOG}"
}
local_stdin_bytes() {
  MGMT_LOCAL=1 MGMT_CONTAINER=""
  printf 'local\000stdin\nlast\n' > "${scratch}/input"
  mgmt_sh cat < "${scratch}/input" > "${scratch}/output" || return 1
  cmp "${scratch}/input" "${scratch}/output" || return 1
  ! grep -q '^ssh:' "${TRANSPORT_LOG}"
}
invalid_local_mode() {
  MGMT_LOCAL=2
  if mgmt_sh 'printf unexpected' >/dev/null 2>&1; then return 1; fi
  [[ ! -s "${TRANSPORT_LOG}" ]]
}
local_command_failure() {
  export MGMT_LOCAL=1 MGMT_CONTAINER=management EXPECTED_CONTAINER=management
  local status=0
  mgmt_sh 'exit 37' || status=$?
  [[ "${status}" == 37 ]] || return 1
  ! grep -q '^ssh:' "${TRANSPORT_LOG}"
}

local_timeout_status() {
  MGMT_LOCAL=1
  outer_timeout
}

assert 'native command retains existing SSH argument handling' native_command
assert 'container command executes in selected management context' container_command
assert 'command quoting preserves literal shell metacharacters' quoted_command
assert 'container selector is one literal Docker argument' quoted_container
assert 'container transport preserves binary stdin and newlines' stdin_bytes
assert 'node SSH hop uses the management container context' node_command
assert 'remote command failure is propagated' command_failure
assert 'SSH failure prevents container execution' ssh_failure
assert 'existing outer timeout and exit status are preserved' outer_timeout
assert 'local management runs natively without self-SSH and keeps its timeout' local_native_command
assert 'local management can execute inside its existing container' local_container_command
assert 'local management preserves binary stdin' local_stdin_bytes
assert 'invalid local mode cannot execute any command' invalid_local_mode
assert 'local management preserves command failure status' local_command_failure
assert 'local management preserves the timeout failure status' local_timeout_status
[[ "${failures}" == 0 ]]
