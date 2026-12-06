#!/usr/bin/env bash
set -euo pipefail

NETWORK="vitess-cm-poc"
CONTAINERS=(
  cm-vtgate-a cm-vtgate-b
  cm-vtctld-a cm-vtctld-b
  cm-tablet-a1 cm-tablet-a2
  cm-tablet-b1 cm-tablet-b2
  cm-etcd-a cm-etcd-b
)

docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
docker network rm "${NETWORK}" >/dev/null 2>&1 || true
