#!/bin/sh
set -eu
umask 077

interface=${1:?interface required}
node=${2:?node required}
case "${interface}:${node}" in
  eno1:a|ens3:b|bond0:c) ;;
  *) echo "invalid local-interface fixture" >&2; exit 2 ;;
esac

ip link set eth0 down
ip link set eth0 name "${interface}"
ip link set "${interface}" up
sed "s/interface: eth0/interface: ${interface}/g" \
  "/opt/keepafloatd-tests/configs/${node}.yaml" >/tmp/local-interface.yaml
exec /usr/local/bin/keepafloatd -c /tmp/local-interface.yaml
