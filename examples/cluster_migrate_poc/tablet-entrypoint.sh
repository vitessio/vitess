#!/usr/bin/env bash
set -euo pipefail

: "${SERVER_ID:?}"
: "${TABLET_HOST:?}"
: "${TABLET_ALIAS:?}"
: "${ETCD_ADDR:?}"
: "${TOPO_ROOT:?}"

mkdir -p /var/run/mysqld /var/lib/mysql
chown -R mysql:mysql /var/run/mysqld /var/lib/mysql

if [ ! -d /var/lib/mysql/mysql ]; then
  mysqld --initialize-insecure --user=mysql --datadir=/var/lib/mysql
fi

mysqld \
  --user=mysql \
  --datadir=/var/lib/mysql \
  --socket=/var/run/mysqld/mysqld.sock \
  --port=3306 \
  --bind-address=0.0.0.0 \
  --server-id="${SERVER_ID}" \
  --gtid-mode=ON \
  --enforce-gtid-consistency=ON \
  --log-bin=mysql-bin \
  --binlog-format=ROW \
  --log-replica-updates=ON \
  --skip-name-resolve \
  --mysql-native-password=ON \
  --report-host="${TABLET_HOST}" \
  --report-port=3306 &

for _ in $(seq 1 60); do
  if mysqladmin --socket=/var/run/mysqld/mysqld.sock ping --silent >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

mysql --socket=/var/run/mysqld/mysqld.sock -u root <<'SQL'
SET sql_log_bin = 0;
CREATE DATABASE IF NOT EXISTS vt_commerce;
CREATE DATABASE IF NOT EXISTS _vt;

CREATE USER IF NOT EXISTS 'vt_dba'@'localhost' IDENTIFIED WITH mysql_native_password BY '';
GRANT ALL ON *.* TO 'vt_dba'@'localhost' WITH GRANT OPTION;

CREATE USER IF NOT EXISTS 'vt_app'@'localhost' IDENTIFIED WITH mysql_native_password BY '';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, RELOAD, PROCESS, FILE,
  REFERENCES, INDEX, ALTER, SHOW DATABASES, CREATE TEMPORARY TABLES,
  LOCK TABLES, EXECUTE, REPLICATION SLAVE, REPLICATION CLIENT, CREATE VIEW,
  SHOW VIEW, CREATE ROUTINE, ALTER ROUTINE, CREATE USER, EVENT, TRIGGER
  ON *.* TO 'vt_app'@'localhost';

CREATE USER IF NOT EXISTS 'vt_allprivs'@'localhost' IDENTIFIED WITH mysql_native_password BY '';
GRANT ALL ON *.* TO 'vt_allprivs'@'localhost' WITH GRANT OPTION;

CREATE USER IF NOT EXISTS 'vt_repl'@'%' IDENTIFIED WITH mysql_native_password BY '';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'vt_repl'@'%';

CREATE USER IF NOT EXISTS 'vt_filtered'@'localhost' IDENTIFIED WITH mysql_native_password BY '';
GRANT ALL ON *.* TO 'vt_filtered'@'localhost' WITH GRANT OPTION;

CREATE USER IF NOT EXISTS 'vt_appdebug'@'localhost' IDENTIFIED WITH mysql_native_password BY '';
GRANT SELECT, SHOW DATABASES, PROCESS ON *.* TO 'vt_appdebug'@'localhost';

FLUSH PRIVILEGES;
SET sql_log_bin = 1;
SQL

exec gosu mysql /vt/bin/vttablet \
  --topo-implementation=etcd2 \
  --topo-global-server-address="${ETCD_ADDR}" \
  --topo-global-root="${TOPO_ROOT}" \
  --tablet-path="${TABLET_ALIAS}" \
  --tablet-hostname="${TABLET_HOST}" \
  --port=15100 \
  --grpc-port=16100 \
  --service-map="grpc-queryservice,grpc-tabletmanager,grpc-updatestream" \
  --init-keyspace=commerce \
  --init-shard=0 \
  --init-tablet-type=replica \
  --init-db-name-override=vt_commerce \
  --mycnf-server-id="${SERVER_ID}" \
  --mycnf-socket-file=/var/run/mysqld/mysqld.sock \
  --mycnf-mysql-port=3306 \
  --db-socket=/var/run/mysqld/mysqld.sock \
  --db-dba-user=vt_dba \
  --db-app-user=vt_app \
  --db-allprivs-user=vt_allprivs \
  --db-repl-user=vt_repl \
  --db-filtered-user=vt_filtered \
  --db-appdebug-user=vt_appdebug \
  --enable-replication-reporter=true \
  --vreplication-heartbeat-update-interval=1 \
  --health-check-interval=1s \
  --log-format=text
