#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN_DIR="${BIN_DIR:-/tmp/cluster-migrate-poc-bin}"
NETWORK="vitess-cm-poc"
ETCD_IMAGE="997601596833.dkr.ecr.us-east-1.amazonaws.com/main/etcd:v3.5.35"
MYSQL_IMAGE="mysql:8.4"
VTCTLDCLIENT="${BIN_DIR}/vtctldclient"

chmod +x "${DIR}/tablet-entrypoint.sh" "${DIR}/down.sh"
"${DIR}/down.sh"

docker network create "${NETWORK}" >/dev/null

echo "==> Starting independent etcd global topos (etcd-a, etcd-b)..."
docker run -d --name cm-etcd-a --network "${NETWORK}" --network-alias etcd-a \
  "${ETCD_IMAGE}" etcd \
  --name etcd-a \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://etcd-a:2379 >/dev/null

docker run -d --name cm-etcd-b --network "${NETWORK}" --network-alias etcd-b \
  "${ETCD_IMAGE}" etcd \
  --name etcd-b \
  --listen-client-urls http://0.0.0.0:2379 \
  --advertise-client-urls http://etcd-b:2379 >/dev/null

echo "==> Starting vtctld-a (host :15991) and vtctld-b (host :15992)..."
docker run -d --name cm-vtctld-a --network "${NETWORK}" --network-alias vtctld-a \
  -u mysql \
  -p 15991:15999 -p 15011:15000 \
  -v "${BIN_DIR}:/vt/bin:ro" \
  --entrypoint /vt/bin/vtctld "${MYSQL_IMAGE}" \
  --topo-implementation=etcd2 \
  --topo-global-server-address=etcd-a:2379 \
  --topo-global-root=/vitess/a/global \
  --service-map=grpc-vtctl,grpc-vtctld \
  --port=15000 \
  --grpc-port=15999 \
  --log-format=text >/dev/null

docker run -d --name cm-vtctld-b --network "${NETWORK}" --network-alias vtctld-b \
  -u mysql \
  -p 15992:15999 -p 15012:15000 \
  -v "${BIN_DIR}:/vt/bin:ro" \
  --entrypoint /vt/bin/vtctld "${MYSQL_IMAGE}" \
  --topo-implementation=etcd2 \
  --topo-global-server-address=etcd-b:2379 \
  --topo-global-root=/vitess/b/global \
  --service-map=grpc-vtctl,grpc-vtctld \
  --port=15000 \
  --grpc-port=15999 \
  --log-format=text >/dev/null

wait_vtctld() {
  local name="$1" port="$2"
  for _ in $(seq 1 40); do
    if [ "$(docker inspect -f '{{.State.Running}}' "${name}" 2>/dev/null)" != "true" ]; then
      echo "${name} exited unexpectedly:" >&2
      docker logs --tail 30 "${name}" >&2
      return 1
    fi
    if "${VTCTLDCLIENT}" --server "127.0.0.1:${port}" GetCellInfoNames >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "Timed out waiting for ${name}" >&2
  return 1
}

wait_vtctld cm-vtctld-a 15991
wait_vtctld cm-vtctld-b 15992

echo "==> Registering identical cell name (zone1) and keyspace (commerce) in both clusters..."
"${VTCTLDCLIENT}" --server 127.0.0.1:15991 AddCellInfo --root /vitess/a/zone1 --server-address etcd-a:2379 zone1
"${VTCTLDCLIENT}" --server 127.0.0.1:15992 AddCellInfo --root /vitess/b/zone1 --server-address etcd-b:2379 zone1

"${VTCTLDCLIENT}" --server 127.0.0.1:15991 CreateKeyspace commerce
"${VTCTLDCLIENT}" --server 127.0.0.1:15992 CreateKeyspace commerce

start_tablet() {
  local name="$1" alias_host="$2" server_id="$3" tablet_alias="$4" etcd_addr="$5" topo_root="$6"
  docker run -d --name "${name}" --network "${NETWORK}" --network-alias "${alias_host}" \
    -v "${BIN_DIR}:/vt/bin:ro" \
    -v "${DIR}/tablet-entrypoint.sh:/tablet-entrypoint.sh:ro" \
    -e "SERVER_ID=${server_id}" \
    -e "TABLET_HOST=${alias_host}" \
    -e "TABLET_ALIAS=${tablet_alias}" \
    -e "ETCD_ADDR=${etcd_addr}" \
    -e "TOPO_ROOT=${topo_root}" \
    --entrypoint /tablet-entrypoint.sh "${MYSQL_IMAGE}" >/dev/null
}

echo "==> Starting tablets with colliding aliases (zone1-0000000101, zone1-0000000102) in both clusters..."
start_tablet cm-tablet-a1 tablet-a1 101 zone1-0000000101 etcd-a:2379 /vitess/a/global
start_tablet cm-tablet-a2 tablet-a2 102 zone1-0000000102 etcd-a:2379 /vitess/a/global
start_tablet cm-tablet-b1 tablet-b1 201 zone1-0000000101 etcd-b:2379 /vitess/b/global
start_tablet cm-tablet-b2 tablet-b2 202 zone1-0000000102 etcd-b:2379 /vitess/b/global

wait_tablets() {
  local port="$1" prefix="$2"
  for _ in $(seq 1 120); do
    for c in "${prefix}1" "${prefix}2"; do
      if [ "$(docker inspect -f '{{.State.Running}}' "${c}" 2>/dev/null)" != "true" ]; then
        echo "${c} exited unexpectedly:" >&2
        docker logs --tail 30 "${c}" >&2
        return 1
      fi
    done
    local count
    count=$("${VTCTLDCLIENT}" --server "127.0.0.1:${port}" GetTablets --keyspace commerce 2>/dev/null | wc -l)
    if [ "${count}" -ge 2 ]; then
      return 0
    fi
    sleep 0.5
  done
  echo "Timed out waiting for tablets on vtctld :${port}" >&2
  return 1
}

wait_tablets 15991 cm-tablet-a
wait_tablets 15992 cm-tablet-b

echo "==> Initializing shard primaries on Cluster A and Cluster B..."
"${VTCTLDCLIENT}" --server 127.0.0.1:15991 PlannedReparentShard commerce/0 --new-primary zone1-0000000101
"${VTCTLDCLIENT}" --server 127.0.0.1:15992 PlannedReparentShard commerce/0 --new-primary zone1-0000000101

echo "==> Applying initial schema and seed data on Cluster A..."
"${VTCTLDCLIENT}" --server 127.0.0.1:15991 ApplySchema --sql "
  CREATE TABLE orders (
    id BIGINT NOT NULL AUTO_INCREMENT,
    payload VARCHAR(128) NOT NULL,
    writer VARCHAR(64) NOT NULL,
    PRIMARY KEY (id)
  );
" commerce

"${VTCTLDCLIENT}" --server 127.0.0.1:15991 ApplyVSchema --vschema '{"tables":{"orders":{}}}' commerce
"${VTCTLDCLIENT}" --server 127.0.0.1:15992 ApplyVSchema --vschema '{}' commerce

echo "==> Starting vtgate-a (MySQL :15306, HTTP :15001) and vtgate-b (MySQL :15307, HTTP :15002) with buffering enabled..."
docker run -d --name cm-vtgate-a --network "${NETWORK}" --network-alias vtgate-a \
  -u mysql \
  -p 15306:15306 -p 15001:15001 \
  -v "${BIN_DIR}:/vt/bin:ro" \
  --entrypoint /vt/bin/vtgate "${MYSQL_IMAGE}" \
  --topo-implementation=etcd2 \
  --topo-global-server-address=etcd-a:2379 \
  --topo-global-root=/vitess/a/global \
  --cell=zone1 \
  --cells-to-watch=zone1 \
  --tablet-types-to-wait=PRIMARY,REPLICA \
  --service-map=grpc-vtgateservice \
  --port=15001 \
  --grpc-port=15991 \
  --mysql-server-port=15306 \
  --mysql-auth-server-impl=none \
  --enable-buffer=true \
  --buffer-window=30s \
  --buffer-max-failover-duration=30s \
  --buffer-min-time-between-failovers=1s \
  --buffer-drain-concurrency=10 \
  --schema-change-signal=true \
  --tablet-refresh-interval=2s \
  --log-format=text >/dev/null

docker run -d --name cm-vtgate-b --network "${NETWORK}" --network-alias vtgate-b \
  -u mysql \
  -p 15307:15306 -p 15002:15001 \
  -v "${BIN_DIR}:/vt/bin:ro" \
  --entrypoint /vt/bin/vtgate "${MYSQL_IMAGE}" \
  --topo-implementation=etcd2 \
  --topo-global-server-address=etcd-b:2379 \
  --topo-global-root=/vitess/b/global \
  --cell=zone1 \
  --cells-to-watch=zone1 \
  --tablet-types-to-wait=PRIMARY,REPLICA \
  --service-map=grpc-vtgateservice \
  --port=15001 \
  --grpc-port=15991 \
  --mysql-server-port=15306 \
  --mysql-auth-server-impl=none \
  --enable-buffer=true \
  --buffer-window=30s \
  --buffer-max-failover-duration=30s \
  --buffer-min-time-between-failovers=1s \
  --buffer-drain-concurrency=10 \
  --schema-change-signal=true \
  --tablet-refresh-interval=2s \
  --log-format=text >/dev/null

wait_vtgate() {
  local name="$1" port="$2"
  for _ in $(seq 1 60); do
    if [ "$(docker inspect -f '{{.State.Running}}' "${name}" 2>/dev/null)" != "true" ]; then
      echo "${name} exited unexpectedly:" >&2
      docker logs --tail 30 "${name}" >&2
      return 1
    fi
    if curl -sf "http://127.0.0.1:${port}/debug/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "Timed out waiting for ${name}" >&2
  return 1
}

wait_vtgate cm-vtgate-a 15001
wait_vtgate cm-vtgate-b 15002

echo "==> Both Vitess clusters are UP and HEALTHY!"
echo "    Cluster A: vtctld=127.0.0.1:15991  vtgate-mysql=127.0.0.1:15306  vtgate-http=127.0.0.1:15001"
echo "    Cluster B: vtctld=127.0.0.1:15992  vtgate-mysql=127.0.0.1:15307  vtgate-http=127.0.0.1:15002"
