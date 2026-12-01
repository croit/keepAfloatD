#!/usr/bin/env bash
# Keep S3 transport regressions isolated from live credentials and SSH.
set -uo pipefail

SOURCE_HARNESS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT
mkdir -p "${scratch}/harness" "${scratch}/bin"
cp "${SOURCE_HARNESS}/lib.sh" "${SOURCE_HARNESS}/evidence.sh" "${scratch}/harness/"
cp "${SOURCE_HARNESS}/env.example.sh" "${scratch}/harness/env.sh"
export SSH_CTL_DIR="${scratch}/ssh"
# shellcheck source=lib.sh
source "${scratch}/harness/lib.sh"
export FAKE_S3_CAPTURE="${scratch}/capture.json"
export FAKE_S3_CALLS="${scratch}/calls"
export PATH="${scratch}/bin:${PATH}"
cat > "${scratch}/bin/s3cmd" <<'FAKE'
#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys
args = sys.argv[1:]
record = {"args": args, "context": os.environ.get("FAKE_S3_CONTEXT", "")}
if "put" in args:
    record["body"] = Path(args[args.index("put") + 1]).read_text()
Path(os.environ["FAKE_S3_CAPTURE"]).write_text(json.dumps(record))
sys.exit(int(os.environ.get("FAKE_S3_EXIT", "0")))
FAKE
chmod +x "${scratch}/bin/s3cmd"

mgmt_sh() {
  local command="$*" path_q
  printf 'called\n' >> "${FAKE_S3_CALLS}"
  printf -v path_q '%q' "${scratch}/put-file"
  command="${command//\/tmp\/kafd-s3-put.txt/${path_q}}"
  FAKE_S3_CONTEXT="${MGMT_CONTAINER:-native}" bash -c "${command}"
}
node_sh() {
  printf 'unexpected credential lookup\n' >> "${FAKE_S3_CALLS}"
  return 97
}

failures=0
assert() {
  local description="${1:?}"; shift
  rm -f "${FAKE_S3_CAPTURE}" "${FAKE_S3_CALLS}"
  if (
    MGMT_CONTAINER=management
    S3_ACCESS=fixture-access
    S3_SECRET=fixture-secret
    unset S3_CONFIG_FILE S3_PORT S3_HTTPS S3_MGMT_CONTAINER FAKE_S3_EXIT
    "$@"
  ); then
    printf 'ok - %s\n' "${description}"
  else
    printf 'not ok - %s\n' "${description}" >&2
    failures=$((failures + 1))
  fi
}

legacy_defaults() {
  _s3 192.0.2.210 info s3://fixture >/dev/null || return 1
  python3 - <<'CHECK'
import json, os
r = json.load(open(os.environ['FAKE_S3_CAPTURE']))
assert r['context'] == 'management'
assert '--no-ssl' in r['args']
assert '--host=192.0.2.210' in r['args']
assert '--host-bucket=192.0.2.210' in r['args']
assert '--access_key=fixture-access' in r['args']
CHECK
}
https_native_config() {
  S3_MGMT_CONTAINER=""
  S3_CONFIG_FILE='/remote/config with spaces'
  S3_PORT=9443
  S3_HTTPS=1
  S3_ACCESS="" S3_SECRET=""
  _s3 192.0.2.210 info s3://fixture >/dev/null || return 1
  [[ "${MGMT_CONTAINER}" == management ]] || return 1
  python3 - <<'CHECK'
import json, os
r = json.load(open(os.environ['FAKE_S3_CAPTURE']))
assert r['context'] == 'native'
assert '--config=/remote/config with spaces' in r['args']
assert '--host=192.0.2.210:9443' in r['args']
assert '--ssl' in r['args'] and '--no-check-certificate' in r['args']
assert '--no-ssl' not in r['args']
assert not any(x.startswith(('--access_key=', '--secret_key=')) for x in r['args'])
CHECK
}
separate_container() {
  S3_MGMT_CONTAINER=tools
  _s3 192.0.2.210 ls >/dev/null || return 1
  python3 - <<'CHECK'
import json, os
assert json.load(open(os.environ['FAKE_S3_CAPTURE']))['context'] == 'tools'
CHECK
}
put_uses_same_transport() {
  S3_MGMT_CONTAINER="" S3_CONFIG_FILE=/remote/config S3_PORT=9443 S3_HTTPS=1
  S3_ACCESS="" S3_SECRET=""
  s3_put 192.0.2.210 $'quoted \' body\nsecond line' || return 1
  python3 - <<'CHECK'
import json, os
r = json.load(open(os.environ['FAKE_S3_CAPTURE']))
assert r['context'] == 'native'
assert '--config=/remote/config' in r['args'] and '--ssl' in r['args']
assert '--host=192.0.2.210:9443' in r['args']
assert r['body'] == "quoted ' body\nsecond line"
CHECK
}
invalid_port() {
  local value
  for value in 0 65536 999999 '443; printf injected'; do
    S3_PORT="${value}"
    if _s3 192.0.2.210 ls >/dev/null 2>&1; then return 1; fi
    [[ ! -e "${FAKE_S3_CALLS}" ]] || return 1
  done
}
invalid_https() {
  S3_HTTPS=2
  if _s3 192.0.2.210 ls >/dev/null 2>&1; then return 1; fi
  [[ ! -e "${FAKE_S3_CALLS}" ]]
}
command_status() {
  export FAKE_S3_EXIT=37
  local status=0
  _s3 192.0.2.210 ls >/dev/null || status=$?
  [[ "${status}" == 37 ]]
}

valid_port_bounds() {
  local value
  for value in 1 65535; do
    S3_PORT="${value}"
    _s3 192.0.2.210 ls >/dev/null || return 1
    python3 - "${value}" <<'CHECK'
import json, os, sys
r = json.load(open(os.environ['FAKE_S3_CAPTURE']))
assert '--host=192.0.2.210:' + sys.argv[1] in r['args']
CHECK
    [[ "$?" == 0 ]] || return 1
  done
}
config_path_is_literal() {
  S3_CONFIG_FILE="\$(touch ${scratch}/injected); config with spaces"
  S3_ACCESS="" S3_SECRET=""
  _s3 192.0.2.210 ls >/dev/null || return 1
  [[ ! -e "${scratch}/injected" ]] || return 1
  python3 - "${S3_CONFIG_FILE}" <<'CHECK'
import json, os, sys
r = json.load(open(os.environ['FAKE_S3_CAPTURE']))
assert '--config=' + sys.argv[1] in r['args']
CHECK
}
config_failure_does_not_fetch_keys() {
  S3_CONFIG_FILE=/remote/missing-config S3_ACCESS="" S3_SECRET=""
  export FAKE_S3_EXIT=37
  local status=0
  _s3 192.0.2.210 ls >/dev/null || status=$?
  [[ "${status}" == 37 ]] || return 1
  ! grep -q 'credential lookup' "${FAKE_S3_CALLS}"
}
legacy_credentials_are_cached() {
  S3_ACCESS="" S3_SECRET=""
  node_sh() {
    printf 'lookup\n' >> "${scratch}/lookups"
    printf 'fixture-access\tfixture-secret\n'
  }
  _s3 192.0.2.210 ls >/dev/null || return 1
  _s3 192.0.2.210 ls >/dev/null || return 1
  [[ "$(wc -l < "${scratch}/lookups")" -eq 1 ]]
}

assert 'legacy plaintext endpoint and inherited management context remain unchanged' legacy_defaults
assert 'HTTPS uses the selected port and remote config in native context' https_native_config
assert 'S3 can select a separate management container' separate_container
assert 'put preserves payload and uses the selected transport' put_uses_same_transport
assert 'invalid port is rejected before remote execution' invalid_port
assert 'invalid HTTPS mode is rejected before remote execution' invalid_https
assert 'S3 client exit status is propagated' command_status
assert 'minimum and maximum explicit ports are accepted' valid_port_bounds
assert 'remote config path metacharacters stay literal' config_path_is_literal
assert 'remote config failure never falls back to fetching keys' config_failure_does_not_fetch_keys
assert 'legacy credential lookup remains cached between S3 requests' legacy_credentials_are_cached
[[ "${failures}" == 0 ]]
