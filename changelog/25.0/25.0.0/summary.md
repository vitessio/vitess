# Release of Vitess v25.0.0

## Summary

### Table of Contents

- **[Major Changes](#major-changes)**
    - **[Security](#security)**
        - [Legacy vtctld HTTP API removed](#vtctld-http-api-removed)
        - [VTAdmin VExplain modes that can run the statement require the `execute` action](#vtadmin-vexplain-execute-action)
        - [TLS 1.3 required](#tls13-required)
    - **[New Support](#new-support)**
        - [VTOrc failover of an unreachable primary `vttablet` via replica quorum](#vtorc-quorum-unreachable-primary)
        - [Query throttler `TABLET_THROTTLER` strategy](#vttablet-query-throttler-tablet-throttler)
        - [Back up binary logs with full builtin backups](#backup-include-binlogs)
        - [Reloading TLS certificates without a restart](#tls-reload)
    - **[Breaking Changes](#breaking-changes)**
        - [`glog` logging removed](#glog-removed)
        - [`--watch-replication-stream` flag removed](#vttablet-watch-replication-stream-removed)
        - [VRLog feature removed](#vttablet-vrlog-removed)
        - [Snapshot Topology feature removed](#vtorc-snapshot-topology-removed)
        - [VTOrc `--cell` flag is now required](#vtorc-cell-required)
        - [`BackupHandle` interface gains `Wait()` method](#backup-handle-wait-method)
        - [VTOrc: `--cells-to-watch` removed in favor of `--cells-no-recovery`](#vtorc-cells-no-recovery)
        - [Connection character sets restricted](#vttablet-connection-charsets-restricted)
        - [VTGate reports `REPLACE` statements as `REPLACE`](#vtgate-replace-statement-type)
        - [Qualified stars are no longer coalesced by `JOIN ... USING`](#vtgate-qualified-star-join-using)
        - [Declared column lists must match their select list](#vtgate-column-list-length)
        - [Log messages are becoming constant, with values in attributes](#log-constant-messages)
        - [gRPC mTLS authorization checks only the verified client certificate and refuses empty entries](#grpc-mtls-verified-leaf)
        - [Comment directives apply only to their statement](#vtgate-statement-directive-options)
        - [Versioned comments in statements sent to MySQL as written are refused](#vttablet-forwarded-versioned-comments)
    - **[Deprecations](#deprecations)**
        - [CLI Flags](#deprecated-cli-flags)
        - [Legacy streaming-path plan types in query rules](#deprecated-selectstream-rule-plan)
        - [`//` comments](#deprecated-double-slash-comments)
        - [`TLSv1.2` as a minimal TLS version](#deprecated-tls12-min-version)
- **[Minor Changes](#minor-changes)**
    - **[VReplication](#minor-changes-vreplication)**
        - [Default data protection for `_reverse` workflow cancel/complete](#vreplication-reverse-workflow-data-protection)
        - [`vdiff show --no-samples` strips the per-table row-sample report](#vreplication-vdiff-no-samples)
        - [`vdiff update` changes tablet picker options on an existing VDiff](#vreplication-vdiff-update)
        - [Preserve Materialize target data on cancel by default](#vreplication-materialize-cancel-data-protection)
        - [Online DDL migrations are no longer failed by recoverable vreplication errors](#onlineddl-vrepl-auto-resume)
        - [VStream: `before_data_columns` bitmap for partial before images](#vstream-before-data-columns)
        - [Copied tables whose statistics aren't recalculated automatically are analyzed](#vreplication-analyze-stats-auto-recalc)
        - [Bounded memory for VStreamRows streams](#vreplication-vstream-memory-bounds)
    - **[VTGate](#minor-changes-vtgate)**
        - [Ingress bytes in query LogStats](#vtgate-logstats-ingress-bytes)
        - [New controls for cross-keyspace reads](#vtgate-cross-keyspace-reads)
        - [information_schema queries with IN predicates route correctly](#information-schema-in-routing)
        - [Streaming errors no longer surface as connection loss](#vtgate-streamexecute-real-errors)
        - [Temporary-table connections are kept alive with a heartbeat](#vtgate-temp-table-heartbeat)
        - [Temp-table idle timeout gives gRPC API sessions MySQL-equivalent temp-table lifetime](#vttablet-temp-table-idle-timeout)
        - [SHA256-hashed passwords in the static gRPC auth plugin](#vtgate-grpc-static-auth-sha256)
        - [PREPARE statements no longer report the prepared statement's tables](#vtgate-prepare-tables-used)
        - [Preparing a statement no longer starts an implicit transaction](#vtgate-prepare-no-implicit-tx)
        - [Stricter validation of SQL-level PREPARE statements](#vtgate-prepare-stricter-validation)
        - [Stricter PROXY protocol v1 header validation](#vtgate-proxy-protocol-v1-strictness)
        - [MySQL-faithful validation and rejection of unsupported `sql_mode` values](#vtgate-sql-mode-rejection)
        - [New `VEXPLAIN MYSQLPLAN` statement](#vtgate-vexplain-mysqlplan)
        - [VStream metrics report live streams and can include the caller](#vtgate-vstream-metrics)
    - **[Reparent](#minor-changes-reparent)**
        - [`EmergencyReparentShard` no longer waits on replicas that cannot win the election](#ers-lagging-relay-log-wait)
        - [`EmergencyReparentShard` can explicitly recover from split brain](#ers-allow-split-brain-promotion)
        - [Reparent candidate ordering now respects partially ordered GTID histories](#reparent-gtid-candidate-ordering)
        - [`EmergencyReparentShard` can require a position on the new primary](#ers-required-position)
    - **[VTOrc](#minor-changes-vtorc)**
        - [VTOrc can require the last known primary position in an emergency reparent](#vtorc-emergency-reparent-require-primary-position)
        - [Consistent hash ring to partition shard monitoring across instances](#vtorc-consistent-hash-ring)
        - [Routine VTOrc `Discovered` poll logs moved to `DEBUG`](#vtorc-routine-discovered-debug)
        - [VTOrc keeps SQLite temporary storage in memory](#vtorc-sqlite-temp-store-memory)
    - **[VTTablet](#minor-changes-vttablet)**
        - [VTTablet rejects unsupported `sql_mode` values](#vttablet-reject-unsupported-sql-modes)
        - [Consolidator Reject on Waiter Cap](#vttablet-consolidator-reject-on-cap)
        - [Query timeouts no longer kill reserved connections outside transactions](#vttablet-reserved-conn-kill-query)
        - [Query timeout for state-changing statements on the streaming path](#vttablet-stream-query-timeout)
        - [Query rules now apply to queries on the streaming path](#vttablet-rules-apply-to-streaming)
        - [New `--demote-primary-lock-wait-timeout` flag](#vttablet-demote-primary-lock-wait-timeout)
        - [Schema engine table-count limit is now configurable](#vttablet-schema-max-table-count)
        - [Replicas are placed in a crash-safe state before shutdown](#vttablet-replica-crash-safe-shutdown)
        - [Skip MySQL version check when restoring from a mysql-shell backup](#vttablet-mysql-shell-restore-skip-version-check)
        - [ApplySchema session variables](#vttablet-applyschema-session-variables)
        - [Table ACL: statements whose tables cannot be determined are denied under strict table ACL](#vttablet-table-acl-undetermined-table-set)
        - [Table ACL: reads embedded in non-SELECT statements are now checked](#vttablet-table-acl-embedded-reads)
        - [Tablets outside `--throttle-tablet-types` keep their on-demand heartbeats running](#vttablet-throttler-unprobed-heartbeats)
        - [Throttler rules can target VTGate VStreams separately from VReplication workflows](#vttablet-throttler-vtgate-vstream-app)
        - [Shard-wide topo reads read each cell's `CellInfo` once](#topo-shard-reads-cell-info-once)
        - [A dormant tablet throttler refreshes its tablet inventory once a minute](#vttablet-throttler-dormant-inventory-refresh)
        - [New `DDLCommitWait` type in the `Waits` timings](#vttablet-ddl-commit-wait-timings)
        - [Replication initialization is serialized with reparents](#vttablet-replication-init-shard-lock)
        - [Warning for MySQL servers with `lower_case_table_names` other than 0](#vttablet-lower-case-table-names-warning)
    - **[VTCtld](#minor-changes-vtctld)**
        - [MySQL version-aware reparent candidate election](#vtctld-version-aware-reparent)
    - **[Backup/Restore](#minor-changes-backup)**
        - [Chunked backup/restore for the builtinbackupengine](#backup-chunked-builtin)
        - [Slow clean mysqld shutdowns no longer fail backups](#backup-mysqld-shutdown-timeout)
        - [Parallel S3 downloads during restore](#vttablet-s3-parallel-downloads)
        - [AWS SDK retry changes in S3 backups and restores](#backup-s3-aws-retry-behavior)
        - [lz4 engine: library upgrade and `--compression-level` mapping](#backup-lz4-v4)
        - [`vtbackup` can refuse backups with errant GTIDs](#vtbackup-errant-gtid-checks)
        - [`vtbackup` stops catching up at the primary's committed position](#vtbackup-stop-at-committed-position)
        - [`BackupShard` can choose the tablet type to back up from](#backup-shard-tablet-types)
    - **[VTAdmin](#minor-changes-vtadmin)**
        - [vtadmin-web updated to node v24.21.0 (LTS)](#vtadmin-updated-node)
    - **[General](#minor-changes-general)**
        - [Build version metadata now sourced from VCS stamping](#build-info-from-vcs)
        - [Connections whose certificate revocation cannot be checked against a configured CRL are rejected](#vttls-crl-fail-closed)
        - [Optional gRPC TLS: connections are counted by transport](#grpc-optional-tls-connections)
        - [ORCA metrics now report QPS and EPS](#grpc-orca-qps)
        - [Statements are trimmed of MySQL's space characters only](#sqlparser-mysql-space-set)
        - [Charset and collation names are quoted when regenerated](#sqlparser-charset-name-quoting)

## <a id="major-changes"/>Major Changes</a>

### <a id="security"/>Security</a>

#### <a id="vtctld-http-api-removed"/>Legacy vtctld HTTP API removed</a>

The HTTP API that vtctld served under `/api/` has been removed because it was dead code that exposed a security attack surface. It was built for the vtctld web UI, which VTAdmin replaced in v16, and nothing has served or called it since; VTAdmin reaches vtctld over gRPC. What remained was an unauthenticated HTTP surface that served topology data, tablet health, arbitrary vtctl commands, schema changes, and keyspace and shard validations, with `--security-policy` coverage that varied from one endpoint to the next. Removing it removes that surface, rather than patching it endpoint by endpoint.

The removed endpoints are `cells`, `keyspaces`, `keyspace`, `shards`, `srv_keyspace`, `tablets`, `topodata`, `vtctl`, `schema/apply`, and `features`, and the keyspace, shard, and tablet action endpoints behind them. The `--cell`, `--proxy-tablets`, `--action-timeout`, and `--tablet-health-keep-alive` flags of vtctld and vtcombo that configured the API are now deprecated no-ops, so that a process started with them keeps starting, and will be removed in v26.

**Migration**: use `vtctldclient`, or the `VtctldServer` gRPC service it calls, for anything a script did against `/api/`. Remove `--cell`, `--proxy-tablets`, `--action-timeout`, and `--tablet-health-keep-alive` from vtctld and vtcombo startup arguments. The `/debug/health` and `/debug/status` endpoints are unchanged.

**Impact**: requests to `/api/` on vtctld's HTTP port return `404 Not Found`. Passing one of the four flags logs a deprecation warning and has no effect. For anyone who builds on the Go packages, `vtctld.InitVtctld`, `vtctld.ActionRepository`, `vtctld.ActionResult`, and `vtctld.TabletWithURL` are gone.

See [#21169](https://github.com/vitessio/vitess/issues/21169) for the removal and [#21170](https://github.com/vitessio/vitess/issues/21170) for the removal of the flags in v26.

#### <a id="vtadmin-vexplain-execute-action"/>VTAdmin VExplain modes that can run the statement require the `execute` action</a>

VTAdmin's VExplain API was authorized with the `get` action, but `VEXPLAIN QUERIES`, `ALL` and `TRACE` run the statement they explain, and MySQL's `EXPLAIN`, which `VEXPLAIN MYSQLPLAN` runs, calls the statement's functions in some query shapes, so an actor allowed only to read could change data through it ([GHSA-c2r8-grjp-w8c2](https://github.com/vitessio/vitess/security/advisories/GHSA-c2r8-grjp-w8c2)). Those modes now require the new `execute` action on the `VExplain` resource; `PLAN` and `KEYS`, which only plan the statement, still require only `get`. For those modes VTAdmin also accepts only a `SELECT` without `INTO`, sequence next-values or advisory lock functions, and runs `QUERIES`, `ALL` and `TRACE` in a read-only transaction that is always rolled back.

**Migration**: grant the `execute` action on `VExplain` to the actors that should run `VEXPLAIN QUERIES`, `ALL`, `TRACE` or `MYSQLPLAN`. Rules that grant all actions (`*`) and `--no-rbac` already include it.

**Impact**: an actor with only `get` on `VExplain` gets an `unauthorized` error from `VEXPLAIN QUERIES`, `ALL`, `TRACE` and `MYSQLPLAN`.

#### <a id="tls13-required"/>TLS 1.3 required</a>

Every TLS connection that Vitess configures now requires TLS 1.3 by default, and gRPC between Vitess components requires it without exception. In December 2026, after AI labs disclosed new cryptographic discoveries made with AI, the NSA [advised](https://www.nsa.gov/Press-Room/Press-Releases-Statements/Press-Release-View/Article/4662430/nsa-advises-immediate-transition-to-post-quantum-cryptography-to-protect-nation/) owners, operators and vendors of U.S. national security systems to adopt post-quantum cryptography immediately and to move TLS services to TLS 1.3. Go, which Vitess is built with, offers hybrid post-quantum key exchange (`X25519MLKEM768`) by default, but only in TLS 1.3. The hybrid combines classical X25519 with ML-KEM, so its session keys stay secret unless both are broken. TLS 1.2 has only classical key exchange, so it can't follow that advice. This covers:

- gRPC between Vitess components, and gRPC clients such as `vtctldclient`
- VTGate's MySQL protocol listener
- connections to MySQL
- the LDAP authentication server
- the etcd and ZooKeeper topo clients
- the S3 backup storage client
- VTAdmin's experimental passthrough to tablets' `/debug/vars`, whose `--http-tablet-url-tmpl` uses `https` by default
- MySQL replication over TLS, which Vitess now configures with `SOURCE_TLS_VERSION = 'TLSv1.3'` (`MASTER_TLS_VERSION` before MySQL 8.0.26)
- mysqld: the bundled my.cnf files for MySQL 8.0.26 and later set `tls_version = TLSv1.3`, which covers every TLS connection to mysqld over TCP, replicas' included. An existing tablet's mysqld gets it when the v25 `mysqlctld` starts, since `mysqlctld` regenerates my.cnf from its bundled template before it starts mysqld, unless `--mysqlctl-mycnf-template` or a `make_mycnf` hook supplies the template. `mysqlctl reinit_config` also regenerates my.cnf, with a new `server_id`, and the change takes effect when mysqld next restarts

`--mysql-server-tls-min-version`, `--db-tls-min-version`, `tlsMinVersion` in VTTablet's config file (including each external connection's) and the LDAP configuration's `LdapTLSMinVersion` now default to `TLSv1.3`. `TLSv1.0` and `TLSv1.1` are errors: VTGate fails to start when its MySQL listener uses TLS or its LDAP configuration names one, and VTTablet, VTCombo, VTBackup, `mysqlctl` and `mysqlctld` fail to start when `--db-tls-min-version` names one and their MySQL connection settings enable TLS, or, for VTTablet, when `tlsMinVersion` names one for a connection that uses TLS. A clone over TLS (`--db-clone-use-ssl`, on by default) fails when the setting names one, checked before the clone touches the recipient's mysqld, since the donor connection can use TLS when no other connection does.

**Deprecated TLS 1.2 opt-out**: for peers that can't use TLS 1.3 yet, those four settings still accept `TLSv1.2` in v25. It is [deprecated](#deprecated-tls12-min-version), and v26 removes it. It lowers the floor only for the connections that its setting covers: VTGate's MySQL listener, Vitess's MySQL connections, external connections included (for example a VReplication import from a MySQL 5.7 server built with OpenSSL, which Vitess still supports), and VTGate's connections to the LDAP server (for example Active Directory on Windows Server 2019, whose TLS stack lacks TLS 1.3). A peer that supports TLS 1.3 still negotiates TLS 1.3, and the post-quantum key exchange when it supports ML-KEM; only a peer without TLS 1.3 falls back to TLS 1.2 and its classical key exchange. Each process logs a deprecation warning at startup when a setting it uses with TLS asks for `TLSv1.2`, VTGate logs one when it loads the LDAP configuration, and VTTablet and VTBackup log one when they clone over TLS. When the repl user's connection uses TLS, each process that checks `--db-tls-min-version` at startup also warns that the setting doesn't apply to replication. The opt-out doesn't apply to gRPC, the topo clients, the S3 client, VTAdmin's passthrough or MySQL replication, whose `SOURCE_TLS_VERSION` stays `'TLSv1.3'`, and doesn't change the bundled my.cnf files' `tls_version`: operators control both ends of those connections.

Not covered: the GCS, Azure Blob, Ceph and Consul clients, the Vault clients behind `--db-credentials-vault-*` and `--mysql-auth-vault-*`, the OpenTelemetry trace exporter and the OpenTSDB stats client keep their libraries' TLS settings, which allow TLS 1.2; MariaDB replication has no per-channel TLS version option; `CLONE INSTANCE ... REQUIRE SSL` uses whatever the donor's `tls_version` allows; and the bundled my.cnf files for MySQL 5.7, MySQL 8.0 before 8.0.26 and MariaDB leave `tls_version` unset, because those versions may lack TLS 1.3. A TLS 1.3 connection to a peer without ML-KEM, such as a mysqld linked against OpenSSL older than 3.5, uses classical key exchange.

**Migration**: remove `TLSv1.0` and `TLSv1.1` from those settings, and check that every TLS peer supports TLS 1.3 and has it enabled. Where a MySQL or LDAP peer can't use TLS 1.3 yet, set the setting that covers its connections to `TLSv1.2` until the peer moves to TLS 1.3, which has to happen before upgrading to v26:

- MySQL clients of VTGate. Before upgrading, watch the `MysqlServerConnCountByTLSVer` gauge (`vtgate_mysql_server_conn_count_by_tls_ver` in Prometheus), which v24 also exports, on every VTGate and over a period that covers periodic jobs. It counts open MySQL connections by TLS version, and VTGate supports TLS 1.3, so clients whose connections appear under `TLS10`, `TLS11` or `TLS12` don't use TLS 1.3. Those under `TLS10` or `TLS11` will fail to connect; those under `TLS12` need `--mysql-server-tls-min-version=TLSv1.2` until they move to TLS 1.3.
- MySQL servers that Vitess connects to, including unmanaged ones, and the replicas' own mysqld for replication over TLS. MySQL 5.7, MySQL 8.0 before 8.0.16 and any MySQL built against OpenSSL older than 1.1.1 lack TLS 1.3: Vitess connects to them over TLS only with `--db-tls-min-version=TLSv1.2`, or an external connection's `tlsMinVersion: TLSv1.2`, and replication over TLS fails when the source or the replica runs one of them, since the opt-out doesn't cover replication. VTTablet sets `SOURCE_TLS_VERSION` whenever it configures replication: at a reparent or a VTOrc repair, after a restore or clone, and each time a replica's VTTablet starts (unless `--disable-active-reparents` is set), even when the source hasn't changed (with `--restore-from-backup` or `--restore-with-clone`, a tablet that starts with its data and replication already configured leaves replication as it is). VTTablet starts normally; the replica's IO thread reports the handshake error. So where replication uses TLS and such a mysqld is involved, replicas can stop replicating as their VTTablets are upgraded, and with semi-sync, the primary's writes block once too few replicas are left to acknowledge them, since the bundled my.cnf files keep the primary waiting for acknowledgements with practically no timeout. Move those servers to TLS 1.3 before upgrading VTTablet.
- Clients and replicas that connect directly to a mysqld that uses the bundled my.cnf over TCP, including ones that never configured TLS: mysqld enables TLS by default, and a client in its default `PREFERRED` mode doesn't fall back to an unencrypted connection when the handshake fails.
- The LDAP server (or set `LdapTLSMinVersion` to `TLSv1.2`), S3-compatible object stores, and any HTTPS endpoint that VTAdmin's `--http-tablet-url-tmpl` points at.
- The STS or SSO endpoint behind S3 web-identity, AssumeRole or SSO credentials: the AWS SDK reaches it through the S3 client's transport, so an endpoint without TLS 1.3 fails the credential fetch before S3 sees a request.
- Proxies with an `https://` URL in `HTTPS_PROXY` or `HTTP_PROXY` that the S3 client or VTAdmin's passthrough use: the TLS connection to the proxy uses the same settings.
- etcd: a server started with `--tls-max-version=TLS1.2` can't accept TLS 1.3.
- ZooKeeper: before 3.9 it enables only TLS 1.2 by default, so set `ssl.protocol=TLSv1.3`, or add `TLSv1.3` to `ssl.enabledProtocols`, before upgrading Vitess.

A MySQL 8.0.26 or later server built against OpenSSL older than 1.1.1 lacks TLS 1.3, so with the bundled `tls_version` it offers no TLS at all: MySQL clients other than Vitess in `preferred` mode connect unencrypted, but Vitess's own TCP connections in `preferred` mode still ask for TLS and fail, as do clients that require TLS. Set `tls_version` for it in a file named in `EXTRA_MY_CNF`.

**Impact**: a peer that can't negotiate TLS 1.3 fails the TLS handshake, for example a MySQL driver whose TLS library lacks TLS 1.3, such as OpenSSL 1.0.x or the TLS stack of Windows Server 2019, unless the deprecated `TLSv1.2` opt-out covers the connection. The `preferred` SSL mode doesn't fall back to an unencrypted connection when that handshake fails, so a tablet that connects to such a MySQL server over TCP with `--db-ssl-mode=preferred` can no longer connect. A replica keeps `SOURCE_TLS_VERSION = 'TLSv1.3'` after a downgrade to v24, which doesn't set it. To clear it, stop the replica's IO thread, then run `CHANGE REPLICATION SOURCE TO SOURCE_TLS_VERSION = ''` (`CHANGE MASTER TO MASTER_TLS_VERSION = ''` before MySQL 8.0.23). For anyone who builds on the Go packages, `vttls.ClientConfig` and `vttls.ServerConfig` no longer take a minimum version and return configs that require TLS 1.3, `vttls.TLSVersionToNumber` returns TLS 1.3 for an empty value, and refuses `TLSv1.0` and `TLSv1.1`, returning TLS 1.3 rather than TLS 1.2 along with the error, `dbconfigs.DBConfigs.InitWithSocket` returns an error, `mysqlctl.CloneFromDonor` takes the minimal TLS version for the donor connection, and `tabletenv.TabletConfig.Verify` no longer tests an unmanaged tablet's connection: `TabletConfig.VerifyUnmanagedConnection` does, after `InitWithSocket`, with the settings that the tablet's config file can change.

See [#22343](https://github.com/vitessio/vitess/issues/22343).

### <a id="new-support"/>New Support</a>

#### <a id="vtorc-quorum-unreachable-primary"/>VTOrc failover of an unreachable primary `vttablet` via replica quorum</a>

VTOrc can now run an Emergency Reparent Shard (ERS) when a `PRIMARY` tablet's `vttablet` process is unreachable while its MySQL keeps running — a case the existing replication-based detection misses, because the replicas keep replicating from the still-running MySQL.

To avoid acting on VTOrc's own connectivity problems (for example, a network partition between VTOrc and the primary), the failover requires a quorum: a configurable fraction of the shard's `REPLICA`/`RDONLY` tablets must also report the primary's `vttablet` unreachable, in addition to VTOrc's own failed check. The liveness signal is gathered over the existing `Ping` and `FullStatus` RPCs — there is no new protocol or service.

The feature is opt-in and disabled by default:

- On `vttablet`, set `--track-shard-tablet-health` so the tablet periodically pings its shard's current primary and reports the primary's `vttablet` liveness in `FullStatus`.
- On VTOrc, set `--emergency-reparent-on-primary-tablet-unreachable` to act on the quorum. The strictness is tunable via `--shard-tablet-health-quorum-fraction` (default `1.0`, i.e. unanimous), `--shard-tablet-health-quorum-min-observers`, `--shard-tablet-health-failure-threshold`, and `--shard-tablet-health-freshness`.

The quorum decision is observable: VTOrc logs why it did or did not fail over an unreachable primary, records the per-observer vote tally in the recovery audit message, and exposes the live per-shard quorum state — the primary, the verdict, and each observer's vote — at the read-only `/api/shard-tablet-health-quorum` endpoint.

Detection and decision latency is bounded by the tunables: an observer considers the primary down after `--shard-tablet-health-failure-threshold` consecutive failed pings at `--shard-tablet-health-interval` (defaults: 3 × 1s), its report reaches VTOrc with the next `FullStatus` poll of that observer, and the report counts toward quorum only while younger than `--shard-tablet-health-freshness` (default `15s`, measured from the observer's underlying ping). VTOrc therefore acts on evidence that is at most one freshness window old — and immediately before reparenting it re-polls the observers and the primary itself and re-evaluates the analysis under the shard lock, so a primary whose `vttablet` recovered in the meantime aborts the failover. Note that `--shard-tablet-health-quorum-fraction` values below `1.0` make detection more tolerant of partial agreement, but give up the default (unanimous) guarantee that a single fresh "up" report vetoes the failover.

For the quorum to add protection beyond VTOrc's own view, the shard's observers should sit in failure domains independent of VTOrc and of one another: if VTOrc and a majority of observers share a network segment that is partitioned from a still-serving primary, the failover can still fire on a live primary. The strict-majority gate requires a genuine majority of the shard's `REPLICA`/`RDONLY` tablets, counted from topology — so unreported (e.g. down) replicas still count toward the denominator, and for shards with two or more eligible observers no single flaky report can drive a reparent. A shard whose only eligible observer is a single `REPLICA`/`RDONLY` therefore rests on that one observer plus VTOrc's own failed check; raise `--shard-tablet-health-quorum-min-observers` if you want quorum ERS to require more than one observer (at the cost of not failing such single-observer shards over automatically).

A graceful `vttablet` shutdown records a shutdown marker in the topology server so that intentionally stopped primaries (e.g. during rolling restarts) are not failed over by the quorum. That marker write is best-effort: if it fails — which requires the topology server to be unavailable at shutdown time — the graceful shutdown is indistinguishable from a crash and may be failed over. In that situation VTOrc's own topology access is typically degraded as well, which further gates any recovery.

Note that in this scenario the old primary's MySQL keeps running, and because its `vttablet` is the unreachable component, it cannot be demoted until that `vttablet` comes back and discovers the shard has a new primary. As with any emergency reparent away from an unreachable primary, a semi-sync durability policy (e.g. `semi_sync`) is what prevents the old primary from acknowledging new writes in the meantime; with `none` durability, anything writing directly to the old MySQL (bypassing `vtgate`) could cause a split brain.

See [#19918](https://github.com/vitessio/vitess/issues/19918).

#### <a id="vttablet-query-throttler-tablet-throttler"/>Query throttler `TABLET_THROTTLER` strategy</a>

VTTablet's incoming query throttler has a new `TABLET_THROTTLER` strategy, which throttles queries based on the tablet throttler's metrics (for example `lag` or `loadavg`). Rules are keyed by tablet type and statement type, and give each metric a list of thresholds with the percentage of matching queries to reject once the metric goes above that threshold. A query's priority (`/*vt+ PRIORITY=N */`, from 0 to 100, default 100) scales that percentage: a query with priority 50 is rejected half as often, and one with priority 0 is never throttled. A throttled query fails with `RESOURCE_EXHAUSTED`, which MySQL clients receive through a v25 `vtgate` as `ER_OUT_OF_RESOURCES` (1041). `dry_run` evaluates the rules and records metrics without rejecting anything: a query that would have been rejected counts in `QueryThrottlerThrottled` with `DryRun` set to `true`, and in `QueryThrottlerTabletStrategyDecisionCount` with the `would_throttle` outcome rather than `throttled`. Rules can target `REPLACE` statements separately from `INSERT`. VTTablet's own plans, query logs and metrics still report a `REPLACE` with the `Insert` plan type.

VTTablet does not throttle some statements, because rejecting them would cost more than running them:

- Statements that run inside a transaction, because VTGate rolls back the whole transaction when one of its statements is rejected. That covers more than explicit `BEGIN` ... `COMMIT` blocks:
  - Statements in a session with `autocommit=0`, which is common with ORMs, on replicas as well as primaries: from the session's first statement other than a `SELECT` that names no table, `SET`, `USE`, `PREPARE`, `DEALLOCATE PREPARE`, `SHOW CREATE` or a `SHOW` statement that reads only server state, such as `SHOW VARIABLES`, VTGate runs its statements in a transaction that it opens for them.
  - DML that VTGate runs in a transaction of its own even under autocommit: an `INSERT`, `UPDATE` or `DELETE` that spans several shards, unless it has the `MULTI_SHARD_AUTOCOMMIT` comment directive, and a write to a table with an owned lookup vindex, unless that lookup vindex sets `autocommit=true` (which `multi_shard_autocommit=true` implies).
- Sequence fetches. VTGate fetches sequence values outside the user's transaction, both for an `INSERT` that needs them and for `SELECT NEXT ... VALUES`.
- Statements that take or release an advisory lock (`GET_LOCK()`, `RELEASE_LOCK()`, `RELEASE_ALL_LOCKS()`), so that clients can still release their locks while a rule rejects queries.
- `SELECT` statements that name no table, such as `SELECT SLEEP(1)`. VTGate sends them to check a `SET` and to keep a lock session or a temporary table's connection alive. The exemption depends only on the tables a statement names, so it also covers a `SELECT` that names none but still loads the server, for example one that calls a stored function that reads or writes tables, calls `BENCHMARK()`, or generates rows with a recursive common table expression.

The query throttler does not evaluate these statements at all, so the `dry_run` counts do not include them either.

Statements that VTGate runs outside the user's transaction, or as autocommit statements of their own, can still be throttled:

- A lookup vindex with `autocommit=true` reads and inserts its lookup rows on a session of its own, so a rule in the lookup table's keyspace can reject the reads, and the inserts when they go to a single shard or the vindex also sets `multi_shard_autocommit=true`. A statement inside a transaction then fails with error 1041, for example an `INSERT` whose lookup row a `PRIMARY` rule for `INSERT` in the lookup keyspace rejects, although VTGate keeps the transaction open. Outside a transaction, VTGate commits the lookup rows before it writes the table itself, and a write to a single shard then runs as an autocommit statement, so a rule can reject it and leave the lookup rows behind, as any other error at that point would.
- An `INSERT`, `UPDATE` or `DELETE` with the `MULTI_SHARD_AUTOCOMMIT` comment directive runs as an autocommit statement on each shard, so a rule can reject it on some shards after others have committed it.

A `lag` rule ties every query it matches to the slowest tablet that the throttler probes. On a primary, `lag` (or `shard/lag`) is the highest of the primary's own heartbeat lag and the lag of the tablets of the `--throttle-tablet-types` types. On a replica, it is the replica's own lag. The throttler leaves a tablet out only when it cannot probe it, cannot read its lag, or the tablet does not run the query throttler itself, for example while it is not serving, and a rule whose metric cannot be read does not throttle. So a single replica that lags, for example one whose replication is stopped for maintenance or is broken, makes the primary reject the share of matching queries that the rule sets, for as long as that replica lags. VTGate does not retry these rejections, so clients receive error 1041. The tablet throttler aggregates `lag` the same way, but there it delays Online DDL and VReplication rather than user traffic. Try a configuration with `dry_run` first, and take a tablet out of the probed types before maintenance, for example by changing its type to `DRAINED`. After a reparent, `lag` also reads high on every tablet of the shard until the new primary writes its first heartbeat: it is the time since the old primary's last heartbeat, which is the duration of the reparent plus up to about 3 seconds with the default `--heartbeat-interval` of 1 second. A rule whose lowest `above` is below that can reject matching queries for up to one `--query-throttler-cache-update-interval` after a reparent.

The configuration is set per keyspace with the new `vtctldclient UpdateQueryThrottlerConfig` command, which validates an enabled configuration and stores it in the `Keyspace` and then in each cell's `SrvKeyspace`; a cell with no `SrvKeyspace` for the keyspace yet gets the configuration when its `SrvKeyspace` is built. If some cells can't be updated, the command fails with `UNAVAILABLE`, while the `Keyspace` and the other cells already have the new configuration, so re-run it to update the rest. Until then, if one of those cells holds a shard's primary and has no enabled configuration, `REPLICA` and `RDONLY` rules on `lag` in the updated cells can reject queries on a healthy shard, as the upgrade note describes. The command replaces the whole configuration, so `{"enabled":false}` also removes every rule. A disabled configuration is stored without validating the rest of it, and tablets ignore it. Rules can name the statement types `SELECT`, `INSERT`, `REPLACE`, `UPDATE`, `DELETE`, `DDL`, `SHOW`, `OTHER`, `ANALYZE`, `EXPLAIN`, `FLUSH` and `CALL_PROC`. Rules for `MIGRATION`, `SET` and `UNLOCK_TABLES` are refused: they would also reject `ALTER VITESS_MIGRATION ... CANCEL`, the statements that set up a session, and the `UNLOCK TABLES` that releases a `FLUSH TABLES ... WITH READ LOCK`. Rules for `SAVEPOINT`, `SAVEPOINT_ROLLBACK` (`ROLLBACK TO`) and `RELEASE` are refused as well, because those statements only run inside a transaction and could never be throttled. A tablet ignores rules for any of these statement types even if a configuration written straight to the topology server holds one. A rule names a metric either bare, such as `lag`, or with a scope, such as `shard/lag` or `self/lag`. `custom` is not supported, and neither are `default`, `self` and `shard` on their own, which name the throttler's default metric rather than `lag`. A metric can appear in any number of rules, but always spelled the same way, so a configuration that names both `lag` and `shard/lag` is refused. The dedicated throttler that the strategy checks keeps one threshold per metric, the lowest `above` among that metric's rules, and that is the threshold its status shows; each rule still applies its own thresholds. Tablets apply a change as soon as their `SrvKeyspace` watch delivers it, without a restart, but their decisions are based on throttler check results that they refresh every `--query-throttler-cache-update-interval` (default `10s`). So throttling starts and stops up to that long after a metric crosses its threshold, plus the time the throttler takes to collect the metric: under a second, or up to 5 seconds with an interval longer than a minute. A change that adds a metric or lowers its lowest threshold likewise takes effect up to that long after a tablet applies it. If refreshing the check keeps failing, for example because it times out, a tablet stops throttling once its last check result is more than six intervals old, rather than keep throttling on an old result. A disabled configuration runs no strategy. The strategy exports its metrics under the `QueryThrottlerTabletStrategy` prefix (for example `QueryThrottlerTabletStrategyDecisionCount` and `QueryThrottlerTabletStrategyCacheHits`), and registers them only once a tablet first runs it, so tablets that never enable it export none of them. The dedicated tablet throttler instance that the strategy checks exports its metrics under the `QueryThrottlerDedicated` prefix (for example `QueryThrottlerDedicatedCheckAnyTotal` and `QueryThrottlerDedicatedProbesTotal`), rather than into the tablet throttler's `Throttler*` metrics, and likewise only once the query throttler is enabled. Its MySQL connection pool keeps the `QueryThrottlerPool` prefix it has had since v23 (for example `QueryThrottlerPoolCapacity`) and, like every connection pool, exports those metrics on every tablet from startup.

While a `TABLET_THROTTLER` configuration is enabled, in `dry_run` too and whatever metrics its rules use, the primary renews its heartbeat lease every 2 seconds. A tablet refreshes its throttler check only once per `--query-throttler-cache-update-interval`, which can be longer than an on-demand lease, and heartbeats that paused when the lease lapsed would read as replication lag on an idle, healthy shard, including right after a `lag` rule is added to a configuration that had none. So with the default heartbeat settings or with `--heartbeat-on-demand-duration`, the primary writes a heartbeat every `--heartbeat-interval` (default `1s`) for as long as the configuration is enabled, as it always does with `--heartbeat-enable`. Each heartbeat is a row write on the primary and a binary log event that every replica applies, which on-demand heartbeats otherwise avoid while nothing checks the throttler.

`vtctldclient CheckThrottler` and `vtctldclient GetThrottlerStatus` have a new `--throttler-type` flag. It defaults to `DEFAULT_LAG_THROTTLER`, the tablet throttler; `DEDICATED_QUERY_THROTTLER` inspects the instance the query throttler checks. The responses have a new `throttler_type` field that names the throttler that answered. `DEDICATED_QUERY_THROTTLER` needs v25 throughout: a v24 `vtctld` drops `throttler_type` from the request and a v24 `vttablet` ignores it, so the tablet throttler answers instead, and `vtctldclient` then fails with `UNIMPLEMENTED` rather than print that answer as the query throttler's. The default works against any version.

Existing query throttler metrics and behavior change as follows:

- The dedicated tablet throttler instance now runs only while the query throttler is enabled. Previously it ran wherever the tablet throttler was enabled and wrote into the tablet throttler's `Throttler*` metrics, so those metrics now describe only the tablet throttler.
- `QueryThrottlerThrottled` no longer has a `MetricValue` label, which created a new time series for every distinct metric value.
- The `Workload` label of `QueryThrottlerRequests`, `QueryThrottlerThrottled`, `QueryThrottlerTotalLatencyNs` and `QueryThrottlerEvaluateLatencyNs` is `unknown` unless `--enable-per-workload-table-metrics` is set, to bound the number of time series. With the flag set, a query without a `WORKLOAD_NAME` is now labeled `unknown` rather than `default`.
- In vtcombo and vtexplain, which run several tablets in one process, those four metrics no longer have a `Tablet` label. The tablets in a process now share one set of series.
- While a configuration is enabled, `QueryThrottlerRequests`, `QueryThrottlerThrottled`, `QueryThrottlerTotalLatencyNs` and `QueryThrottlerEvaluateLatencyNs` no longer count the statements that the query throttler does not evaluate: the statements that VTTablet does not throttle, listed above, and statements of the types that rules cannot name.

**Upgrade note**: upgrade every `vtctld`, `vttablet` and `vtgate` to v25 before enabling a `TABLET_THROTTLER` configuration. A v24 `vtgate` returns throttled queries to clients as `ER_TOO_MANY_USER_CONNECTIONS` (1203) rather than 1041, and until every other component is upgraded, query throttling can stop without anything reporting it:

- A v24 `vtctld` rebuilds each `SrvKeyspace` with only the tablet throttler configuration, so `RebuildKeyspaceGraph` on it drops `query_throttler_config`.
- A v24 `vttablet` or `vtgate` that starts in a cell with no `SrvKeyspace` for the keyspace creates one without `query_throttler_config`.
- A v24 `vttablet` has no `TABLET_THROTTLER` strategy. It runs the NoOp strategy and logs `Unknown strategy ..., using NoOp`. While the configuration is enabled, it still records `QueryThrottlerRequests`, `QueryThrottlerTotalLatencyNs` and `QueryThrottlerEvaluateLatencyNs` for every query, labeled with the client's `WORKLOAD_NAME` and priority, which can create many time series.
- A v24 `vttablet` answers a v25 primary's probes from its tablet throttler. While that throttler is disabled, the primary leaves the replica out, so its lag does not count.

In the first two cases the tablets fall back to the NoOp strategy. To restore throttling, re-run `UpdateQueryThrottlerConfig` or rebuild the keyspace graph with a v25 `vtctld`.

Until every `vttablet` is upgraded, a `lag` rule can also reject queries on a healthy shard. A replica's `lag` is the age of the last heartbeat it replicated, and with the default heartbeat settings or with `--heartbeat-on-demand-duration`, the primary writes heartbeats only while their lease is renewed, which in v25 the primary's own query throttler does for as long as the configuration is enabled. A v24 primary has no such throttler: its tablet throttler renews the lease for the replicas only while it is enabled, and a replica of a type in `--throttle-tablet-types` (default `replica`) asks it to only about once a minute. So while a v24 `vttablet` is the primary, the heartbeats that the v25 replicas read, and with them their `lag`, can go stale, and while they are stale, a `REPLICA` or `RDONLY` rule on `lag` rejects the queries it matches. The same happens while the primary's cell doesn't have the enabled configuration, for example in the first two cases above, or in a cell that `UpdateQueryThrottlerConfig` couldn't update. Unless the primary's heartbeats always run, with `--heartbeat-enable` and without `--heartbeat-on-demand-duration`, disable the configuration before downgrading a `vttablet` and before a reparent onto a `vttablet` that isn't upgraded yet, and as soon as an emergency reparent promotes one. To keep its rules, pass the whole configuration with `"enabled":false`.

#### <a id="backup-include-binlogs"/>Back up binary logs with full builtin backups</a>

A full backup taken with the `builtin` backup engine can now include the source's binary logs. Pass `--include-binlogs` to `vtbackup`, `vtctldclient Backup` or `vtctldclient BackupShard`. Restores need no flag: when a backup's manifest includes binary logs, a restore puts them in place under the target's own `log-bin` basename, adds them to the binlog index before `mysqld` starts, keeps their original file modification times, and does not reset or purge them. The restored server can therefore serve binlog streams (replicas, VStreams) for transactions from before the backup. Point-in-time recovery from such a backup still works.

`--include-binlogs` is only supported with the `builtin` backup engine. The builtin engine stops `mysqld` cleanly before copying files, so the backed-up binary logs end at exactly the position the data was taken at. `xtrabackup` and `mysqlshell` back up a running server, so binary logs copied alongside the data would contain transactions the backup doesn't. A server restored from such a backup would report those transactions as executed, and replicas or VStreams reading from it would silently miss them. Requests that combine `--include-binlogs` with another engine, or with an incremental backup, fail with `INVALID_ARGUMENT`, as does `vtbackup` with both `--include-binlogs` and `--restore-with-clone`.

Limitations and requirements:

- Full backups only.
- `vtbackup --restore-with-clone` together with `--include-binlogs` is refused in this release, because CLONE does not copy binary logs.
- The backup source must have `log_bin` and `log_replica_updates` enabled. Otherwise the backup fails with `FAILED_PRECONDITION`.
- The tablet's `log-bin` (and `log-bin-index`, if set) must say where `mysqld` keeps its binary logs, as the `my.cnf` that Vitess generates does. A source whose `mysqld` uses its default basename because `log-bin` isn't set, or another basename, is refused with `FAILED_PRECONDITION` before `mysqld` is stopped, as is one whose binary log index can't be read.

Things to be aware of:

- Backups grow by the size of the source's retained binary logs.
- The binary logs keep every transaction the source logged, including errant GTIDs. Without them, a replica of the restored server that lacks such a transaction stops with error 1236, because the restored `gtid_purged` covers it. With them, the restored server sends the transaction and the replica applies it. VTOrc's errant GTID detection still applies.
- Binlog expiry (`binlog_expire_logs_seconds`) on the restored server follows the original file times, so old binary logs may be purged soon after the restored `mysqld` starts.
- Older Vitess versions restoring such a backup restore only the data and ignore the binary logs.
- Encrypted binary logs (`binlog_encryption`) are backed up as they are, so only a server whose keyring holds the source's binary log master key, such as one sharing the source's keyring, can restore them. A restore fails when it cannot read a restored binary log (and `mysqld` does not start when the newest one is unreadable). The tablet then doesn't start replicating, and restarting it retries the restore. `ALTER INSTANCE ROTATE BINLOG MASTER KEY` removes the previous key from the keyring, so a backup whose binary logs were encrypted before a rotation can no longer be restored.

**Upgrade order**: upgrade both `vtctld` and the tablets before using `--include-binlogs` with `vtctldclient Backup` or `BackupShard`. An older `vtctld` or `vttablet` silently ignores the field and takes a backup without binary logs.

See [#17667](https://github.com/vitessio/vitess/issues/17667).

#### <a id="tls-reload"/>Reloading TLS certificates without a restart</a>

Vitess components can now reload their TLS certificate, key, CA and CRL files from disk without a restart, on `SIGHUP` with the new `--tls-reload-on-sighup` flag, and periodically with the new `--tls-reload-interval` flag. Both are off by default. The files reloaded are those of:

- The gRPC server of every Vitess component (`--grpc-cert`, `--grpc-key`, `--grpc-ca`, `--grpc-crl`, `--grpc-server-ca`), and the MySQL server of `vtgate` and `vtcombo` (`--mysql-server-ssl-cert`, `--mysql-server-ssl-key`, `--mysql-server-ssl-ca`, `--mysql-server-ssl-crl`, `--mysql-server-ssl-server-ca`). `vtgate` already reloaded its MySQL server's TLS config on `SIGHUP`, but reused the certificate, key and CA it had loaded at startup, so only a changed CRL took effect; with the new flags, every file does.
- The TLS clients of `vtgate`, `vttablet`, `vtctld`, `vtorc`, `vtbackup`, `vtcombo`, `mysqlctld` and `vttestserver`: their gRPC clients (the `--tablet-grpc-*`, `--tablet-manager-grpc-*`, `--vtgate-grpc-*`, `--vtctld-grpc-*` and `--binlog-player-grpc-*` flags), their MySQL client connections to `mysqld` (the `--db-ssl-*` flags), and the connections of the LDAP authentication server to LDAP.

These TLS files are not reloaded, and a process that uses them needs a restart to pick up a change:

- The client of the etcd topo server (`--topo-etcd-tls-cert`, `--topo-etcd-tls-key`, `--topo-etcd-tls-ca`) reads them once, when it connects. A client certificate that expires, or a CA it stops trusting, therefore cuts the process off from the topology when that connection next reconnects, and it stays cut off until it restarts.
- The ZooKeeper topo client (`--topo-zk-tls-cert`, `--topo-zk-tls-key`, `--topo-zk-tls-ca`) is not reloaded either, but reads its files again on every new connection, so a rotation reaches it on the next one; it exits when a file cannot be loaded.
- The Vault authentication server of `vtgate` (`--mysql-auth-vault-tls-ca`), and the Vault credential provider (`--db-credentials-vault-tls-ca`), read their CA once at startup.
- `vtadmin` does not reload the files of its gRPC client to `vtctld` (`--vtctld-grpc-cert`, `--vtctld-grpc-key`, `--vtctld-grpc-ca`, `--vtctld-grpc-crl`), which it reads when it starts.

The commands that run and exit (`vtctldclient`, `vtctlclient`, `vtbench`, `vtclient`) have no reload to wait for: they read their TLS files when they start, so the next run uses what is on disk.

`--tls-reload-interval` (default `0`, disabled) checks the files for changes periodically, which suits deployments that update certificates without signaling the process, such as Kubernetes secrets. `--tls-reload-on-sighup` (default `false`) reloads them on every `SIGHUP`. Without it, `SIGHUP` reloads only the CRL of the MySQL server of `vtgate` and `vtcombo`, under the CA it loaded, as it did before, and leaves every other TLS file as it was loaded. `vttestserver` passes both flags on to the `vtcombo` process it starts, but not the signal: to reload the files of `vtcombo`'s gRPC and MySQL servers on `SIGHUP`, send it to the `vtcombo` process.

New connections use the reloaded files as soon as a reload succeeds; established connections keep the session they negotiated until they close. A reload keeps the minimal TLS version that the process started with, so `--mysql-server-tls-min-version` and its deprecated `TLSv1.2` still hold for the configs a reload builds. A gRPC client connection, such as the one from `vtgate` to a `vttablet`, stays open for as long as it is healthy, and uses the reloaded files when it next reconnects. A reload reads every file twice and builds its config from what the two reads agreed on, so it never builds one out of two sets of files that were each half-replaced. A rotation still going on a moment later, a new certificate next to the key that is not its own, is a set of files that make no config: the reload is logged, counted in `TLSReloadErrors`, and leaves the previous files in use until they change again, which with `--tls-reload-interval` is the next check and with `--tls-reload-on-sighup` alone the next `SIGHUP`. A reload that makes no config still applies the CRL the CRL file holds, validated under the CA in use, so a key or certificate that cannot be loaded does not stop a client the CRL revokes from being refused.

In a process that sets either flag, the last CRL of an issuer stays in force when the CRL file no longer holds a CRL of that issuer, and the CRL file is reported as an error, counted in `TLSReloadErrors` without moving `TLSReloadSuccessTimestamp`, on every reload until it is fixed. Halfway through a rotation to another CA, the CRL file can hold that CA's CRL alone, and a CRL file for several CAs can be read while half-written; either says nothing about the issuers still trusted, and dropping their CRLs would admit a client, or accept a server, that is refused a moment before. This covers the certificates of the CA file for as long as they stay in it, and, for as long as the CA file keeps every certificate it held, the intermediate CAs that only a peer's chain holds. A CA file that only gains certificates, as one does when the new CA is added next to the old one at the start of a rotation, keeps them; once the CA file loses a certificate, an intermediate's CRL is applied while the CRL file holds it, since only a handshake shows whether the intermediate is still trusted. The CRL of any other issuer that the CRL file held, such as a CA that the CA file does not trust at all, cannot be told from an intermediate's, and is kept and reported the same way. It applies to every reload of a server, the reload of the CRL alone on `SIGHUP` included, and to every TLS client (gRPC, MySQL and LDAP), which also read their CRL file on new connections. A CRL file that does hold a CRL of an issuer is taken as it is, so a CRL file put back to an earlier one takes effect, and a certificate taken off hold comes back. A complete CRL of an issuer, one without an issuing distribution point, replaces every partition of that issuer that was kept; a CRL file that holds another partition of the issuer alone keeps the partition it lost, and the error names it. Only the newest CRL of each issuer and partition is kept, so what a process holds does not grow with every CRL it is given. A kept CRL stops being kept once the CRL file holds a CRL of its issuer again, once the CA file no longer holds the CA certificate, or for an intermediate, once the CA file loses a certificate it held. A kept CRL that the CA file comes to refuse, such as one that names no authority key after the CA file gains a re-keyed certificate under its issuer's name, fails the reload, and a client's new connections, as a CRL file that held it would; the error says that the CRL was kept, and that a CRL of its issuer that names the issuer's key, put in the CRL file, clears it. What is kept is held in memory alone: a restart forgets it, and nothing reports it after that, so fix the CRL file before a restart rather than count on one. A process that sets neither flag takes its CRL files as they are, as it did before: the reload of the CRL alone on `SIGHUP`, and every TLS client, apply what the CRL file holds, and a CRL file that no longer holds a CRL of a CA drops that CA's revocations.

In a process that sets either flag, a reload that finds a TLS file ending in an incomplete PEM block, as a file read while it is written does, reports it and keeps the files it loaded before, rather than load the blocks written so far as if they were the whole file. A TLS client that reads such a CRL file for a new connection keeps the CRLs it checked before, with the CA file they were loaded with, and logs a warning once per change of the file. At startup, such a file still loads as it did before. A reload also refuses a TLS file that is not a regular file once its symbolic links are followed, such as a named pipe or a file of process substitution (`<(...)`), without opening it or waiting on it: opening a named pipe whose writer has exited would wait for good, opening one whose writer is waiting would leave that writer with no reader, and a file of process substitution holds nothing the second time it is read. What such a file held at startup stays in use, and the startup load reads such files as it did before. A TLS client that reads such a CRL file for a new connection takes it as it is, as a process that sets neither flag does, with no lock held that a reload waits on. In a process that sets neither flag, the `SIGHUP` that reloads the CRL of the MySQL server of `vtgate` and `vtcombo` reads such a CRL file once, as it did before, and the process can still stop while that read waits for a writer.

The LDAP client still reads its CRL file for every new connection, and a gRPC client every time it dials, as `vtgate` dials a `vttablet` again once it restarts, so a new CRL takes effect for them without a reload, and a CRL file that cannot be read or parsed still fails them; a gRPC connection that is already dialed picks up a changed CRL with the next reload, as it does its other files. While the CRL file cannot be used after a reload, such as when it is empty, missing, or cut off by a failed download, the connection uses the certificate, key, CA and CRLs that the last reload loaded together, rather than the config it was dialed with, and tries the files again on its next handshake. A connection first dialed while the CRL file is cut off uses the files that its CRLs were loaded with, and the files the reloads cached once a reload takes the CRL file whole, even when it is put back as it was. A connection already dialed does not read a CRL file that is not a regular file, such as a named pipe, again: it keeps the config it has, rather than wait on the pipe, or fall back to CRLs that were loaded before it read the pipe, while the file was still a regular file. A TLS session established before a reload of a server's files that built a new config does not resume after it: the client makes a full handshake, against the reloaded files. A check of `--tls-reload-interval` that finds the files unchanged builds no config and keeps the sessions, and so does a reload of the CRL alone, under which a resumed session is held against the reloaded CRL. A `SIGHUP` with `--tls-reload-on-sighup` always builds a new config, even when the files are unchanged, so the sessions established before it do not resume after it.

The first load of a TLS file reads it once, as it did before, so a file that holds what it has only for the reading still works: a key from `--grpc-key <(vault kv get -field=key secret/tls)` loads, and the process runs with it. Such a file cannot be reloaded, because it holds nothing on the second read; a reload of it reports that and keeps the files the process loaded. A certificate, key or CA file of this kind that several settings name, such as `--grpc-key` and `--tablet-grpc-key`, is read once at startup and shared between them, as it was before. A regular certificate, key or CA file that several settings name is read by each server and client configuration that names it, when that configuration first loads, whether or not either flag is set. Vitess used to read such a file once per process and give every setting that named it what the first of them read, so a client given the files of the process's server got what they held at startup. A client now gets what they hold when it first loads them, which for some clients is long after startup: the tablet manager client, for example, loads its files when it first dials a tablet. A certificate renewed since startup is then used, but so is a CA file that holds only a new CA, put in place ahead of a rolling restart, and that client cannot connect to the servers that still use the old CA until they restart. Install a CA file that holds both CAs first, as the rotation below does.

Every component listed above already handled `SIGHUP` rather than terminating on it, so sending it to reload the TLS files does not stop any of them. **Note** that operators already send `SIGHUP` to `vttablet` and `vtgate` to reload the table ACLs, `--db-credentials-file` and the static authentication file. With `--tls-reload-on-sighup`, that signal also installs whatever TLS files are on disk. Do not stage new TLS files, such as a new CA ahead of a rolling restart, at the paths a running component uses; if a reload installs them early, restore the previous files and send `SIGHUP` again.

To rotate a CA, first install a CA file that holds both the old and the new CA and reload, then reissue the certificates under the new CA, and remove the old CA last.

Each server exports, labeled by `Server` (`grpc` or `mysql`), `TLSReloadSuccessTimestamp`, the Unix time at which its TLS files were last read successfully, whether or not they had changed and which a reload that made no config leaves where it was, `TLSReloadErrors`, the number of failed reloads, and `TLSCertNotAfter`, the Unix time at which the certificate it presents expires. The reloads of a component's TLS clients are counted in `TLSReloadSuccessTimestamp` and `TLSReloadErrors` under `clients`. Every TLS server logs a line naming the certificate it loaded, and exports `TLSReloadSuccessTimestamp` and `TLSCertNotAfter`, from startup, whether or not either flag is set.

### <a id="breaking-changes"/>Breaking Changes</a>

#### <a id="glog-removed"/>`glog` logging removed</a>

The `glog` backend and its command-line flags have been removed after their deprecation in
[v24](../../24.0/24.0.0/summary.md#structured-logging). Vitess uses structured logging only.

This release removes the following `glog` flags from each binary that registered them.

- `--logtostderr`, `--alsologtostderr`, `--stderrthreshold`
- `--log_dir`, `--log_link`, `--log_backtrace_at`
- `--v`, `--vmodule`, `--logbuflevel`

The following flags did not show a deprecation warning in v24. This release keeps them as no-ops that show a
deprecation warning. v26 removes them.

- `--log-structured`, `--log-rotate-max-size`, `--keep-logs`, `--keep-logs-by-mtime`, and `--purge-logs-interval` on
  all binaries that registered them
- `--logtostderr`, `--alsologtostderr`, `--stderrthreshold`, `--log_dir`, `--log_link`, `--log_backtrace_at`, `--v`,
  `--vmodule`, and `--logbuflevel` on `vtctl`, `vtctldclient`, `vtctlclient`, `vtclient`, and `vtbench`

A binary fails to start with `--log-structured=false`, because that value asks for `glog` log files.

`vtctldclient` uses `-v` as the shorthand for `--version`, the same as the other binaries. `-v` does not set a log level.

The `/debug/flushlogs` HTTP endpoint is deprecated and is a no-op. It responds with success and logs a deprecation
warning. v26 removes it.

**Migration**: remove the flags above from startup arguments.

**Impact**: a binary fails to start when it receives a removed flag or `--log-structured=false`.

See [#21310](https://github.com/vitessio/vitess/issues/21310).

#### <a id="vttablet-watch-replication-stream-removed"/>`--watch-replication-stream` flag removed</a>

The deprecated `--watch-replication-stream` VTTablet flag has been removed.

**Migration**: remove `--watch-replication-stream` from VTTablet startup arguments.

**Impact**: VTTablet will fail to start if `--watch-replication-stream` is still passed.

See [#20048](https://github.com/vitessio/vitess/pull/20048) for the removal and [#19204](https://github.com/vitessio/vitess/pull/19204) for the original deprecation.

#### <a id="vttablet-vrlog-removed"/>VRLog feature removed</a>

The VRLog feature — a streaming log of VReplication events served at VTTablet's `/debug/vrlog` HTTP endpoint, [disabled by default since v22](../../22.0/22.0.0/changelog.md) — has been removed. The `--vreplication-enable-http-log` flag that enabled it is now a deprecated no-op and will be removed in v26.

**Migration**: remove `--vreplication-enable-http-log` from VTTablet startup arguments.

**Impact**: The `/debug/vrlog` endpoint no longer exists. Passing `--vreplication-enable-http-log` logs a deprecation warning and has no effect.

#### <a id="vtorc-snapshot-topology-removed"/>Snapshot Topology feature removed</a>

VTOrc's Snapshot Topology feature, [deprecated in v24](../../24.0/24.0.0/summary.md#vtorc-snapshot-topology-deprecation), has been removed. This includes the `--snapshot-topology-interval` flag and the `database_instance_topology_history` table.

**Migration**: remove `--snapshot-topology-interval` from VTOrc startup arguments.

**Impact**: VTOrc will fail to start if `--snapshot-topology-interval` is still passed.

See [#20048](https://github.com/vitessio/vitess/pull/20048) for the removal and [#19070](https://github.com/vitessio/vitess/pull/19070) for the original deprecation.

#### <a id="vtorc-cell-required"/>VTOrc `--cell` flag is now required</a>

The `--cell` VTOrc flag, [introduced in v24](../../24.0/24.0.0/summary.md#vtorc-cell-flag), is now required.

**Migration**: ensure `--cell` is set on every VTOrc deployment.

**Impact**: VTOrc will fail to start with a `FAILED_PRECONDITION` error if `--cell` is empty.

See [#20048](https://github.com/vitessio/vitess/pull/20048) for the removal and [#19047](https://github.com/vitessio/vitess/pull/19047) for the original `--cell` flag introduction.

#### <a id="backup-handle-wait-method"/>`BackupHandle` interface gains `Wait()` method</a>

The `backupstorage.BackupHandle` interface now requires a `Wait()` method. This method blocks until all pending asynchronous `AddFile` operations complete without finalizing the backup. It is idempotent and safe to call multiple times.

**Impact**: Any out-of-tree or custom `BackupHandle` implementation will fail to compile until a `Wait()` method is added. For synchronous backends, a no-op implementation is sufficient:

```go
func (bh *MyBackupHandle) Wait() {}
```

See [#20167](https://github.com/vitessio/vitess/pull/20167) for details.

#### <a id="vtorc-cells-no-recovery"/>VTOrc: `--cells-to-watch` removed in favor of `--cells-no-recovery`</a>

The `--cells-to-watch` flag has been removed. It restricted vtorc's tablet discovery to a fixed set of cells, which created a serious failure mode for any keyspace that spanned cells: if the primary lived in a cell *not* in `--cells-to-watch`, vtorc filtered the primary out of discovery, concluded the keyspace had no primary, and triggered an `EmergencyReparentShard` against a replica in a watched cell. The other cell's vtorc then saw its primary demoted and ran its own ERS — the two vtorcs ping-ponged ERS operations until the keyspace was destroyed. The flag only "worked" under true cell isolation (each cell hosting an independent primary), a configuration with no practical purpose.

The replacement, `--cells-no-recovery`, is a deny-list for *recovery actions only*; vtorc's discovery still spans all cells, so it always sees the real topology. When a problem is detected, vtorc skips the actionable recovery if the *analyzed* (failed) tablet is in a listed cell, recording a `CellNoRecovery` reason under the existing `SkippedRecoveries` stat. For `ClusterHasNoPrimary` (no primary exists in the shard), recovery is suppressed only when every cell that has tablets in the shard appears in the deny-list; a partial deny-list lets the initial PlannedReparentShard (PRS) proceed. Detection still happens for tablets in listed cells (so operators retain visibility), and non-actionable recoveries (pure detection paths) are unaffected. The cells passed to `--cells-no-recovery` are validated against the topology's known cells at startup; an unknown cell name causes vtorc to exit. For per-tablet recoveries, the filter gates on the analyzed tablet's cell: it does not, on its own, prevent a replica in a no-recovery cell from being chosen as a promotion candidate during an `EmergencyReparentShard` triggered by a failure in another cell (use `--prevent-cross-cell-failover` for that).

**Schema change:** this PR changes `recovery_detection.detection_id` from a plain `INTEGER PRIMARY KEY` to `INTEGER PRIMARY KEY AUTOINCREMENT`, adds a `UNIQUE (alias, analysis)` index, and changes the detection write to an upsert (`INSERT … ON CONFLICT(alias, analysis) DO UPDATE SET detection_timestamp = now()`). VTOrc drops and recreates its SQLite database on startup, so no migration is needed. The behavioral effect is that repeated detections of the same ongoing failure on the same tablet upsert a single row, refreshing `detection_timestamp` on each poll, rather than accumulating one row per poll cycle; the `detection_id` is stable for the duration of that incident. When a recovery successfully promotes a new primary (ERS/PRS), the triggering `recovery_detection` row is deleted, creating a clean incident boundary: the next recurrence of the same failure inserts a fresh row with a new `detection_id`. Failed recovery attempts and non-primary-promotion recoveries (`fixReplica`, `fixPrimary`, etc.) leave the row intact so retries within the same incident share the same `detection_id`; those rows are cleaned up by expiry-based history pruning. Suppressed recoveries (e.g. cell gate, quorum gate) follow the same expiry path. This change applies to all vtorc deployments, not only those using `--cells-no-recovery`.

**Migration:** drop `--cells-to-watch` from your vtorc invocation. If you previously used it for true cell-isolated deployments, the new flag is not a like-for-like replacement (vtorc will now discover and watch all cells); discuss your scenario in the linked issue if the new flag does not cover your needs. If you are upgrading from v24.0.0 specifically and have `--cells-to-watch` in your vtorc flags, note that this flag was already removed in v24.0.1; replace it with `--cells-no-recovery` before upgrading.

See [#20021](https://github.com/vitessio/vitess/issues/20021) for details.

#### <a id="vttablet-connection-charsets-restricted"/>Connection character sets restricted</a>

`--db-charset`, and the other places a MySQL connection character set is configured, no longer accept `sjis`, `cp932`, `gb18030`, `gbk`, `big5`, `ucs2`, `utf16`, `utf16le` or `utf32`, whether given as a character set or as one of its collations. A tablet configured with one of them fails to start, VTGate refuses a `SET` of `character_set_client`, `character_set_connection`, `character_set_results` or `collation_connection` to one of them, or to a name that is not a character set or collation, which it used to answer with OK and ignore, and VTTablet refuses a setting or `SET` statement that would switch a session's connection to one of them. A client may still ask for one of them at the handshake: VTGate reads its statements byte by byte, as the tablet's connection to MySQL does, so they cannot break out of a literal.

Vitess parses and escapes SQL text byte by byte, and in these character sets the second byte of a character can be a backslash or a back quote, so text in them was misparsed or corrupted on its way through Vitess. Use `utf8mb4` as the connection character set instead. Tables and columns can still be declared with any of these character sets; MySQL converts between them and the connection character set.

#### <a id="vtgate-replace-statement-type"/>VTGate reports `REPLACE` statements as `REPLACE`</a>

VTGate used to report a planned `REPLACE` statement with the `INSERT` statement type, because `REPLACE` is parsed as an `INSERT` that carries a "replace" action. It now reports it as `REPLACE`, which is what VTGate already reported for `REPLACE` on paths that don't build a plan, such as `PREPARE`. This changes the statement type of `REPLACE` statements in:

- `StmtType` in the VTGate query log
- the query-type label of the `QueryExecutions`, `QueryRoutes`, `QueryExecutionsByTable` and `SlowQueries` metrics
- `QueryType` in plan output (`/debug/query_plans` and the `vtexplain` tool's JSON output)
- `statementType` in `VEXPLAIN KEYS` output

**Impact**: dashboards, alerts and query-log parsing that count `INSERT` no longer include `REPLACE` statements. Planning, routing, transactions and results are unchanged.

**Migration**: match `REPLACE` as well as `INSERT` wherever `REPLACE` statements should be included.

#### <a id="vtgate-qualified-star-join-using"/>Qualified stars are no longer coalesced by `JOIN ... USING`</a>

MySQL coalesces the join columns of a `JOIN ... USING` for an unqualified `*` only: a qualified `tbl.*` returns every column of the named table, join columns included. VTGate previously applied the coalescing to qualified stars too, omitting the join columns from the right-hand table's `tbl.*` and moving them to the front of the left-hand table's. Qualified stars now expand to every column of the named table in table order, matching MySQL, and unqualified `*` is unchanged.

**Impact**: The right-hand table's `tbl.*` returns additional columns. The left-hand table's `tbl.*` keeps its column count and raises no error, so clients that read it by position get different columns, `ORDER BY` positions sort by a different column, and `INSERT ... SELECT tbl.*` writes values into different columns and can route rows to a different shard. Statements written against the old expansion now fail: a derived table selecting both stars has a duplicate column name, and an `INSERT ... SELECT` column list or a `UNION` whose column count matched the old expansion fails as it does on MySQL, although a `UNION` that VTGate deduplicates itself can fail with the existing `VT13001: [BUG] weight_string offsets did not line up for UNION` instead. A derived table or CTE column list sized for the old expansion no longer matches it.

**Migration**: before upgrading, replace a qualified `tbl.*` selected from a `JOIN ... USING` with an explicit column list wherever its columns or their order matter, since an explicit list returns the same columns before and after the upgrade.

See [#20759](https://github.com/vitessio/vitess/pull/20759) for details.

#### <a id="vtgate-column-list-length"/>Declared column lists must match their select list</a>

MySQL rejects a derived table or common table expression whose declared column list does not have one name for each column of its select list (error 1353). VTGate now rejects these itself with `VT03033`, except for a statement that it passes to an unsharded keyspace as written, which MySQL still rejects. Most previously failed inside VTGate with a panic or an internal error, or in MySQL with error 1353.

**Impact**: A derived table, or a CTE in a `WITH` clause without `RECURSIVE`, whose list is longer than its select list was accepted with the extra names ignored, and the statement ran wherever VTGate planned it without sending the list to MySQL, as in `select a from (select count(*) from user) as x(a, b)`. Such statements now fail.

**Migration**: remove the extra names from the column list, since the corrected statement runs before and after the upgrade.

See [#20633](https://github.com/vitessio/vitess/pull/20633) for details.

#### <a id="log-constant-messages"/>Log messages are becoming constant, with values in attributes</a>

Log messages across Vitess are being converted to constant messages, with the values they used to contain, such as tablet aliases, keyspaces, tables, positions, queries and errors, in structured attributes ([#21323](https://github.com/vitessio/vitess/issues/21323)). This keeps row data and query text out of the message itself. Some components are converted in this release, and others will follow.

With the default JSON log format, each attribute is a field next to `msg`. With `--log-format=text`, attributes follow the message as `key=value` pairs.

Converted lines follow these conventions:

- The message is a fixed sentence, and every value is in an attribute.
- Errors are under `error`. Many lines that log a Vitess error also log its code, such as `INVALID_ARGUMENT`, under `error_code`.
- Lines from a throttled logger carry the logger's name under `logger`, where it used to prefix the message. Their report of skipped lines is `skipped log messages`, with `logger` and `skipped`.
- With the JSON format, attributes logged as durations are integer nanoseconds. The text format prints durations such as `1.5s`. With `--log-err-stacks` set, errors from `vterrors.New`, `Errorf`, `Wrap` and the like still include their stack traces when logged as attributes, in both formats; with the JSON format, `error` is then the error's text followed by its stack traces.

When a converted line logs a MySQL error under `error`, the record also gets `mysql_errno`, MySQL's error number as an integer, so you can filter and alert on it without parsing `error` ([#21982](https://github.com/vitessio/vitess/pull/21982)). `mysql_errno` holds only the number. MySQL's error text is still logged under `error`, except that with `--queryserver-config-terse-errors`, vttablet's `Request failed` line can have `mysql_errno` and `sql_state` but no `error`. If an error passed between Vitess components as plain text, the number is read back out of that text. A client can influence that text, so the number can sometimes be wrong or missing. Use it for filtering and alerts, not as proof.

Some attributes can contain user data, such as query text, row values, column definitions or error messages. If you send Vitess logs somewhere others can read them, consider dropping or redacting keys like `error`, `query`, `row`, `values`, `alter`, `stderr` and `message`. More examples are listed in the doc comment of `go/tools/logcheck/logcheck.go`. That list isn't complete either, so if you filter logs, keeping only keys you know are safe is safer than trying to block every unsafe one. Lines that aren't converted yet can still carry these values in `msg`. `tablet` and `error_code` don't carry user data. `keyspace` and `shard` don't carry row or query data, but they can contain names a client sent.

**Impact**: alerts, dashboards, log searches, log-based rules and redaction rules that match on a line's old message text, or on a value inside it, stop matching once that line is converted. For example, `Error applying event for table <table> while processing position <position>: <error>` is now `Error applying event`, with `table`, `processing_position` and `error` attributes.

**Migration**: if you search or alert on a log line's text, match on its new constant message and filter on its attributes instead. For example, search for the message `Error applying event` with `table` set to `users`, rather than for the text `Error applying event for table users`. The pull requests linked from [#21323](https://github.com/vitessio/vitess/issues/21323) list, in their Deployment Notes, the changed lines you're most likely to be matching on.

#### <a id="grpc-mtls-verified-leaf"/>gRPC mTLS authorization checks only the verified client certificate and refuses empty entries</a>

With `--grpc-auth-mode=mtls`, `--grpc-auth-mtls-allowed-substrings` is now matched only against the subject of the client's verified leaf certificate, rather than against every certificate the client presents. In that mode, the flag also can no longer have an empty entry, which matched every subject: an unset or empty value (the flag is empty by default), or a leading, trailing or repeated colon, such as the trailing colon in `CN=vtctld:`.

**Impact**: a process started with `--grpc-auth-mode=mtls` fails to start if `--grpc-auth-mtls-allowed-substrings` has an empty entry. An entry that matches only a non-leaf certificate that the client presents, such as an intermediate CA's subject, no longer admits that client, so RPCs between components, such as VTGate, VTOrc or vtctld calling an upgraded VTTablet, can start failing with `client certificate not authorized` (gRPC code `Unauthenticated`). The error is returned to the client, and the server doesn't log it.

**Migration**: before upgrading, set `--grpc-auth-mtls-allowed-substrings` to a list of non-empty entries, and check that each client's certificate subject contains at least one of them. Entries are matched, as before, against the subject as Go formats it, such as `CN=vtctld,OU=Vitess,O=Example,C=US`. A client certificate with an empty subject, such as one that names the client only in its SANs, matches no entry: reissue it with a subject, or use the alternative below.

If a server only needs its clients to hold a certificate issued by the `--grpc-ca` CA, `--grpc-ca` without `--grpc-auth-mode=mtls` already requires one on TLS connections; unlike mtls mode, though, it serves the plain-text connections that `--grpc-enable-optional-tls` accepts, without authenticating them. vttestserver can't use this alternative: it passes `--grpc-cert`, `--grpc-key` and `--grpc-ca` to vtcombo only in mtls mode, so to require client certificates it needs mtls mode, with `--grpc-auth-mtls-allowed-substrings` set.

#### <a id="vtgate-statement-directive-options"/>Comment directives apply only to their statement</a>

The execute options that the `WORKLOAD_NAME`, `PRIORITY`, `CONSOLIDATOR` and `QUERY_TIMEOUT_MS` comment directives set now apply only to the statement that carries them, and to the statements that VTGate runs on its behalf, such as lookup vindex queries and savepoints. VTGate used to write them into the session. A `WORKLOAD_NAME` then carried over to every later statement on the same connection, and a statement without directives cleared the `Priority` and `Consolidator` that a gRPC client had set in its session's `Options`.

**Impact**:

- A `WORKLOAD_NAME` directive no longer applies to the later statements of the session.
- `Priority` and `Consolidator` set in a gRPC session's `Options` are now sent to vttablet with the queries of each statement that doesn't override them with a directive, and an earlier statement's directive no longer replaces the session's `WorkloadName`. VTGate clamps such a `Priority` to the range of the `PRIORITY` directive, and ignores one that it can't parse as an integer.
- `EXECUTE` of a statement prepared with SQL `PREPARE` runs with all of the prepared text's directives, as a statement prepared over the binary protocol does. It used to get only the text's `WORKLOAD_NAME`.
- A gRPC session keeps the `WORKLOAD_NAME`, `PRIORITY` and `CONSOLIDATOR` values that an older VTGate wrote into it, and a newer VTGate sends them with each later statement of the session that doesn't override them with a directive. Only an older VTGate clears a `PRIORITY` or `CONSOLIDATOR` value, with the session's next statement that doesn't set it, so once every VTGate runs v25, such a value stays until the client starts a new session. For example, after a single `PRIORITY=0` statement that an older VTGate served, the session's later statements run with priority 0, so the transaction throttler never throttles their transactions.

**Migration**: a client that relied on a `WORKLOAD_NAME` directive carrying over to later statements has to repeat the directive on each statement, or, over gRPC, set `WorkloadName` in its session's `Options`. A gRPC client that uses `WORKLOAD_NAME`, `PRIORITY` or `CONSOLIDATOR` directives should start new sessions, for example by recycling its connection pool, once every VTGate runs v25.

See [#22008](https://github.com/vitessio/vitess/pull/22008) for details.

#### <a id="vttablet-forwarded-versioned-comments"/>Versioned comments in statements sent to MySQL as written are refused</a>

VTTablet now refuses a statement that it sends to MySQL as the client wrote it when its text contains a versioned comment (`/*!` or `/*M!`), with `versioned comments are not supported in a statement that is sent to MySQL as written` (error 1235). VTGate and VTTablet expand or skip a versioned comment by `--mysql-server-version`, not by the server's actual version, so MySQL could run a different statement from the one Vitess planned. Savepoint, `FLUSH` and `SHOW ENGINE` statements are now sent as Vitess parsed them, and a versioned comment that applies now fails to parse when it is nested inside another one that applies.

**Impact**:

- These statements fail when they contain `/*!` or `/*M!`, even inside a quoted string or identifier: the `SHOW` forms that VTTablet sends as written, such as `SHOW GRANTS`; `OPTIMIZE` and `REPAIR`, for example with `/*!40000 NO_WRITE_TO_BINLOG */`; `DO`; `LOAD DATA`; DDL that Vitess parses only partially; `UNLOCK TABLES` sent straight to VTTablet; and reserved-connection settings that a gRPC client writes itself.
- Statements that Vitess sends as SQL generated from the parse are unaffected, including the `SHOW /*!40100 ENGINE*/ INNODB STATUS` that Percona Toolkit and innotop send, and most versioned comments in mysqldump output (`/*!40000 ALTER TABLE … DISABLE KEYS */`, `/*!50001 CREATE … VIEW … */`, `/*!50100 PARTITION BY … */`, `SELECT /*!40001 SQL_NO_CACHE */` and `/*!40101 SET … */`). A column's `/*!50606 STORAGE DISK */` or `/*!50606 STORAGE MEMORY */` is an exception: Vitess parses such a `CREATE TABLE` only partially, so VTTablet refuses it.
- While only some VTTablets are upgraded, a direct DDL that Vitess parses only partially and that contains a versioned comment runs on the shards whose VTTablet isn't upgraded yet and is refused on the others. VTGate sends such a DDL to every shard as written and doesn't undo it on the shards where it ran, so the shards' schemas can differ.

**Migration**: remove the versioned comment from such statements, or write it out as the statement MySQL should run. Remove it from direct DDL that Vitess parses only partially before you upgrade the first VTTablet. The refusal is in VTTablet and takes effect once VTTablet is upgraded. The parser changes take effect in each of VTGate and VTTablet as soon as it is upgraded.

See [#22540](https://github.com/vitessio/vitess/pull/22540) for details.

### <a id="deprecations"/>Deprecations</a>

#### <a id="deprecated-cli-flags"/>CLI Flags</a>

The VTGate flag `--legacy-replication-lag-algorithm` is now deprecated and is a no-op. VTGate always uses the simpler replication lag algorithm based on low lag, high lag and the minimum number of tablets. A detailed explanation of the algorithm [is available in this code comment](https://github.com/vitessio/vitess/blob/main/go/vt/discovery/replicationlag.go).

The flag will be removed entirely in v26. This deprecation is tracked in https://github.com/vitessio/vitess/issues/18914.

**Impact**: Remove any usage of the `--legacy-replication-lag-algorithm` flag from VTGate startup scripts or configuration.

The VTTablet flag `--vreplication-enable-http-log` is now deprecated and is a no-op, as the [VRLog feature it enabled has been removed](#vttablet-vrlog-removed). The flag will be removed entirely in v26.

**Impact**: Remove any usage of the `--vreplication-enable-http-log` flag from VTTablet startup scripts or configuration.

The vtctld and vtcombo flags `--cell`, `--proxy-tablets`, `--action-timeout`, and `--tablet-health-keep-alive` are now deprecated and are no-ops, as the [legacy vtctld HTTP API they configured has been removed](#vtctld-http-api-removed). The flags will be removed entirely in v26. This deprecation is tracked in https://github.com/vitessio/vitess/issues/21170.

**Impact**: Remove any usage of these flags from vtctld and vtcombo startup scripts or configuration.

The VTTablet and vtcombo flag `--query-throttler-config-refresh-interval` is now deprecated. It has had no effect since v24, when the query throttler started applying configuration changes as its `SrvKeyspace` topology watch delivers them, instead of polling on an interval. The flag will be removed entirely in v26.

**Impact**: Remove any usage of the `--query-throttler-config-refresh-interval` flag from VTTablet and vtcombo startup scripts or configuration.

The logging flags `--log-structured`, `--log-rotate-max-size`, `--keep-logs`, `--keep-logs-by-mtime`, and `--purge-logs-interval`, and the `glog` flags on `vtctl`, `vtctldclient`, `vtctlclient`, `vtclient`, and `vtbench`, are now deprecated and are no-ops, as the [`glog` backend has been removed](#glog-removed). The flags will be removed entirely in v26.

**Impact**: Remove any usage of these flags from startup scripts or configuration.

The `/debug/flushlogs` HTTP endpoint is now deprecated and is a no-op, as the [`glog` backend has been removed](#glog-removed). The endpoint will be removed entirely in v26.

**Impact**: Remove any calls to `/debug/flushlogs`.

#### <a id="deprecated-selectstream-rule-plan"/>Legacy streaming-path plan types in query rules</a>

The `SelectStream` query plan type no longer exists: statements served over the streaming path now produce the same plan types as buffered execution (`Select`, `Show`, `SelectLockFunc`, ...), so query rules keyed on those concrete plan names now apply to both execution paths.

For backward compatibility, rules keep matching queries on the streaming path by their pre-v25 plan types:

- Rules files using `SelectStream` in a `Plans` condition keep loading and match only queries on the streaming path, for the statement shapes the streaming planner used to label `SelectStream` (`Select`, `SelectImpossible`, `SelectLockFunc`, `Nextval`, `Show`, `ShowMigrations`, `OtherRead`). VTTablet logs a deprecation warning when such a rule is loaded.
- `ANALYZE` statements on the streaming path, which used to carry the `OtherRead` plan type and now plan as `Select`, keep matching rules keyed on `OtherRead` (and do not match `SelectStream` rules, as before). Because `OtherRead` remains a valid plan name, this cannot be detected when the rules file is loaded; VTTablet logs a deprecation warning when a rule matches a streamed `ANALYZE` only through this compatibility behavior.

Both compatibility behaviors will be removed in v26, along with the `SelectStream` plan name.

**Impact**: Update query rules that use `SelectStream` to the concrete plan names listed above, and re-key `OtherRead` rules meant to gate streamed `ANALYZE` on the `Select` plan or a `Query` pattern. Note that rules keyed on concrete plan names match on both execution paths, not only streamed queries.

#### <a id="deprecated-double-slash-comments"/>`//` comments</a>

Vitess accepts `//` line comments, which are not part of MySQL's syntax. For MySQL compatibility, support for them is deprecated. It will be disabled by default in v26 and removed in v27.

VTGate counts each executed statement that uses a `//` comment under the `DoubleSlashComment` type of the `VtGateWarnings` metric, and logs a throttled warning. The client gets a MySQL warning (`ER_WARN_DEPRECATED_SYNTAX`, 1287) for the statement, which `SHOW WARNINGS` and many drivers show.

**Impact**: Replace `//` comments in queries with `-- `, `#` or `/* */` comments. Use the `VtGateWarnings` metric, the VTGate log, and the warnings that clients receive to find the remaining uses.

#### <a id="deprecated-tls12-min-version"/>`TLSv1.2` as a minimal TLS version</a>

`TLSv1.2` in `--mysql-server-tls-min-version`, `--db-tls-min-version`, `tlsMinVersion` in VTTablet's config file and the LDAP configuration's `LdapTLSMinVersion` is deprecated: v25 still accepts it as an opt-out from [requiring TLS 1.3](#tls13-required) for MySQL and LDAP peers that can't use TLS 1.3 yet, and warns at startup when the setting is used with TLS (VTGate warns when it loads the LDAP configuration, and VTTablet and VTBackup when they clone over TLS). v26 removes it: those settings will then accept only `TLSv1.3`, and a process that still sets `TLSv1.2` for a connection that uses TLS will fail to start, or, for a clone over TLS, to clone, as one that sets `TLSv1.1` does in v25.

**Impact**: move those peers to TLS 1.3, then set the settings to `TLSv1.3` or remove them, before upgrading to v26.

## <a id="minor-changes"/>Minor Changes</a>

### <a id="minor-changes-vreplication"/>VReplication</a>

#### <a id="vreplication-reverse-workflow-data-protection"/>Default data protection for `_reverse` workflow cancel/complete</a>

When calling `cancel` or `complete` on an auto-generated `_reverse` workflow without explicitly providing `--keep-data=false`, the system now defaults to keeping data and returns a warning. This prevents accidental deletion of production tables on the original source side, where the `_reverse` workflow's target is actually your production keyspace.

**Behavior change:**

| Workflow type | `--keep-data` flag | Effective `keep_data` | Warning emitted |
|--------------|-------------------|----------------------|-----------------|
| Normal       | omitted           | `false`              | No              |
| `_reverse`   | omitted           | `true`               | **Yes** |
| `_reverse`   | `--keep-data=false` | `false`            | No              |

The `--keep-data` flag help text has been updated to note this default explicitly. This change applies to MoveTables, Reshard, and other VReplication workflow types that use the shared cancel/complete paths.

See [#19906](https://github.com/vitessio/vitess/pull/19906) for details.

#### <a id="vreplication-vdiff-no-samples"/>`vdiff show --no-samples` strips the per-table row-sample report</a>

`vtctldclient vdiff ... show` now accepts a `--no-samples` flag. When set, the per-table diff report has its row-sample arrays (`MismatchedRowsSample`, `ExtraRowsSourceSample`, `ExtraRowsTargetSample`) stripped on the tablet, while the scalar counters and all other summary fields are preserved. This avoids exceeding gRPC message limits when `vdiff show` aggregates large blob/JSON row samples across every target shard. It is exposed as `no_samples` on the `VDiffShowRequest` (vtctld) and `VDiffReportOptions` (tablet) protobuf messages, and is opt-in and backward compatible.

`vdiff create --wait` also uses `no_samples` for its internal progress polls. Text output is unchanged; with `--format json`, the per-interval progress output no longer includes the row samples (they remain available via `vdiff show --verbose` once the diff completes).

See [#20870](https://github.com/vitessio/vitess/pull/20870) for details.

#### <a id="vreplication-vdiff-update"/>`vdiff update` changes tablet picker options on an existing VDiff</a>

`vtctldclient vdiff ... update <uuid>` merges tablet types (`PRIMARY`, `REPLICA`, `RDONLY`) and cells into the stored `_vt.vdiff.options` tablet picker options on each target shard primary, without changing lastpk/progress or core/report options. Only stopped or completed VDiffs can be updated: if the VDiff is pending, started, or in the error state on an affected shard, or a live controller exists there, the update is rejected. Stop it with `VDiff stop`, update, then `VDiff resume` so the new options take effect. Resume and retry continue from the stored progress, so the new tablet types and cells only apply to rows that have not been compared yet; rows already compared are not re-checked. To re-compare everything, create a new VDiff. Tablet types other than `PRIMARY`, `REPLICA`, and `RDONLY`, and cells that are not a cell or cell alias in the topology, are rejected before anything is stored. If a shard rejects the update, other shards may already have been updated; rerunning the update after stopping the remaining shards is safe. `--clear-source-cells` resets source cells to all cells in the source cluster (for Mount/Migrate workflows, the external cluster), and `--clear-target-cells` resets target cells to all cells in the local cluster. They are mutually exclusive with `--source-cells` / `--target-cells`. Optional `--target-shards` limits the fan-out. The RPC is `VDiffUpdate` on vtctld; there is no legacy vtctl command.

The target tablets must run v25 or later. During an upgrade, a shard whose primary tablet still runs an older version rejects the update with a `FAILED_PRECONDITION` error, while shards with upgraded primaries may already have been updated. Rerun the update once all target primaries are upgraded.

See [#21853](https://github.com/vitessio/vitess/issues/21853) for details.

#### <a id="vreplication-materialize-cancel-data-protection"/>Preserve Materialize target data on cancel by default</a>

`vtctldclient Materialize cancel` now preserves the materialized target tables and their data. To remove the target tables when canceling the workflow, explicitly pass `--keep-data=false`.

Previously `Materialize cancel` exposed no `--keep-data` flag and always omitted `keep_data` from the `WorkflowDelete` request. The server resolves an omitted `keep_data` to `false`, so canceling a Materialize workflow always dropped the target tables with no way to opt out. `Materialize cancel` now has its own command that always sends `keep_data` explicitly.

This is a client-side fix. The server and the generic `vtctldclient Workflow delete` command are unchanged, so operators must upgrade `vtctldclient` to pick it up; an older client canceling a Materialize workflow against a newer server still drops the target tables.

See [#20711](https://github.com/vitessio/vitess/issues/20711) for details.

#### <a id="onlineddl-vrepl-auto-resume"/>Online DDL migrations are no longer failed by recoverable vreplication errors</a>

Online DDL now creates its vreplication streams with a per-workflow configuration override that pins `--vreplication-max-time-to-retry-on-error` to 0 (retry forever). A recoverable error therefore keeps the stream retrying instead of exhausting the retry window and failing the migration, regardless of the tablet-wide flag value. Genuinely unrecoverable errors (e.g. a duplicate-key error on the shadow table) still fail the migration immediately, and the existing 180-minute stale-migration policy remains the overall limit on a migration that makes no progress. A stream created before this change (an in-flight migration across a rolling upgrade) that stops on a retries-exhausted error is repaired on the fly: the executor restarts it with the retry-forever override installed, preserving the migration's copy progress.
As part of this change, vreplication terminal errors are now classified in their error message as either unrecoverable (retrying cannot fix them) or retries-exhausted (the retry window expired on an otherwise recoverable error), making it clear to operators why a stream stopped.

See [#20926](https://github.com/vitessio/vitess/issues/20926) for details.

#### <a id="vstream-before-data-columns"/>VStream: `before_data_columns` bitmap for partial before images</a>

When MySQL runs with `binlog_row_image=NOBLOB`, it omits BLOB/TEXT columns that are not part of the primary key from the before image of UPDATE and DELETE row events, whether or not they changed. The vstreamer already signaled this for the after image via `RowChange.data_columns`, but the before image carried no such information, so VStream consumers could not tell an omitted column apart from a `NULL`.

`RowChange` now has an additional `before_data_columns` bitmap, set only when the before image is partial (and `--vreplication-experimental-flags` allows NOBLOB row images, which is the default). A bit is set for every column that is present in the before image, in the order of the columns emitted by the stream's filter (after projection). Note that the existing `data_columns` bitmap for the after image remains in the source table's column order for compatibility with existing consumers; aligning the two is tracked in [#21075](https://github.com/vitessio/vitess/issues/21075). The field is additive: VReplication ignores it and consumers that do not know about it are unaffected.

See [#21065](https://github.com/vitessio/vitess/issues/21065) for details.

#### <a id="vreplication-analyze-stats-auto-recalc"/>Copied tables whose statistics aren't recalculated automatically are analyzed</a>

VReplication creates target tables with the source's table options, including `STATS_AUTO_RECALC=0`. InnoDB saves empty persistent statistics for such a table when it is created and never recalculates them on its own, so after a copy the target, its replicas and their backups kept statistics that describe an empty table. The same happens to an InnoDB table that leaves `STATS_AUTO_RECALC` at its default while `innodb_stats_auto_recalc` is off. Tables of other engines, and InnoDB tables with transient statistics (`STATS_PERSISTENT=0`, or the default while `innodb_stats_persistent` is off), are not affected, as InnoDB recalculates transient statistics whenever it opens a table.

At the end of each copy cycle of a workflow or Online DDL migration, the target now runs `ANALYZE TABLE` on the table the cycle copied, if its persistent statistics aren't recalculated automatically:

- The statement is written to the target's binary log, with its own GTID, and the target's replicas apply it. A replica applying it waits while a backup there holds `LOCK INSTANCE FOR BACKUP`, as it does for DDL.
- It is best effort: a failure does not fail the copy, and is logged and recorded in the workflow's log, which `vtctldclient Workflow show` displays. On the target, its wait for a metadata lock, such as one held by `LOCK TABLES` or `LOCK INSTANCE FOR BACKUP`, is bounded at 60 seconds; a replica applies it under its own `lock_wait_timeout`. If the workflow, or the tablet's VReplication engine, stops while it runs, it is killed, and the table is analyzed when the copy resumes; an atomic copy, which can't resume, finishes without it and logs a warning in the vttablet log.
- Tables copied before the upgrade keep their empty statistics until `ANALYZE TABLE` is run on them.

See [#21749](https://github.com/vitessio/vitess/issues/21749) for details.

#### <a id="vreplication-vstream-memory-bounds"/>Bounded memory for VStreamRows streams</a>

The row streams behind VReplication copies and VDiffs (`VStreamRows`, `VStreamTables`) reuse one set of rows across packets on both the source and the receiving tablet. Each reused row only ever grew to the largest value it had held, so a long stream retained the sum of those high-water marks until it ended, and its dynamically sized packets had no upper bound. Both ends now drop the reused rows when they retain more than about four times the live packet, and dynamic packet sizing stops growing at 16 times `--vstream-packet-size`.

This is controlled by the new `vttablet` flag `--vstream-memory-bounds`, on by default. `--vstream-memory-bounds=false` restores the previous behavior. On the source side it can also be set per workflow with `Workflow update --config-overrides vstream-memory-bounds=false`; a workflow that benefited from packets above 16 times the base can instead raise `vstream-packet-size` the same way. A workflow's config overrides are sent to every tablet it streams from and to, and a tablet rejects a key it does not know: a source on an earlier release fails the copy or the replication with an error naming the key (on v24 and earlier that surfaces as an "uncaught panic" error from the nil streamer). So set `vstream-memory-bounds` only once every source and target tablet runs a release that has it. A VDiff does not carry the workflow's overrides: its streams follow the tablets' `--vstream-memory-bounds` and `--vstream-packet-size` alone. The same goes for the copy phase of a VTGate `VStream`, which copies each table through the same row streamer and so also gets the sender's trim and the cap; VTGate sends no config overrides, so only the source tablets' flags apply to it.

See [#20954](https://github.com/vitessio/vitess/issues/20954) for details.

### <a id="minor-changes-vtgate"/>VTGate</a>

#### <a id="vtgate-logstats-ingress-bytes"/>Ingress bytes in query LogStats</a>

VTGate query `LogStats` now include an `IngressBytes` field that records the approximate number of inbound request bytes attributed to each query.

For MySQL-protocol connections, this is the number of bytes read from the client packets for the command that produced the query, including any prepared-statement long-data chunks folded in when `COM_STMT_EXECUTE` consumes them. For gRPC connections, it is approximated from the serialized size of the protobuf request. When a single command carries multiple statements, the bytes are distributed across them by query length.

`IngressBytes` is available through the `LogStats` struct for telemetry and monitoring integrations. It is not written to VTGate's query log output and defaults to zero for callers that do not set it.

See [#20358](https://github.com/vitessio/vitess/pull/20358) for details.

#### <a id="vtgate-cross-keyspace-reads"/>New controls for cross-keyspace reads</a>

VTGate now supports preventing cross-keyspace reads (joins and UNIONs), preventing queries that would combine data from different keyspaces. This can be configured at two levels:

**VTGate flag** (applies to all queries):

```
--prevent-cross-keyspace-reads
```

**Per-keyspace VSchema setting** (applies to specific keyspaces):

```bash
vtctldclient ApplyVSchema --vschema='{"prevent_cross_keyspace_reads": true}' my_keyspace
```

When enabled, the planner will reject queries that require joining or combining (via UNION) tables from different keyspaces. This can be overridden on a per-query basis using the `ALLOW_CROSS_KEYSPACE_READS` comment directive:

```sql
/*vt+ ALLOW_CROSS_KEYSPACE_READS */ SELECT * FROM ks1.t1 JOIN ks2.t2 ON t1.id = t2.id;
```

The VTGate flag prevents cross-keyspace reads globally, regardless of per-keyspace VSchema settings.

#### <a id="information-schema-in-routing"/>`information_schema` queries with IN predicates route correctly</a>

An `IN` predicate on `table_schema` or `table_name` in an `information_schema`
query previously bypassed schema-name routing entirely and silently returned
an empty or incomplete result (issue #20878) — the form ORMs such as Rails
now generate. A single-valued `IN` (a literal list of one, a bound list with
one value, or a prepared statement's `IN (?)`) now routes exactly like the
equivalent `=` predicate, including routed-table handling for `table_name`.
A multi-value `IN` list routes when it names exactly one schema (duplicates and
`NULL` elements do not count). A list naming more than one schema — in any of
those forms, or an `OR` of schema equalities, which plans identically — cannot
be routed to a single keyspace and now fails with an explicit `VT12001` error
instead of returning wrong rows. Multi-value `table_name` lists are unaffected
and keep working as plain filters, and a list containing `database()` or
`schema()` is left for the tablet to evaluate, as `= database()` always has been.

One narrow shape that previously worked is currently rejected as well: a
multi-value `IN` list naming only system schemas (e.g. `table_schema IN
('information_schema', 'performance_schema')`) now returns the same `VT12001`,
because the routing rewrite cannot carry a multi-schema filter. Split the
query per schema or use equality predicates as a workaround; issue #20974
tracks restoring support for that shape.

Two `=` behaviors change as well. Contradictory predicates on the same
table-name column (`table_name = 'a' AND table_name = 'b'`) previously collapsed
to the last value and returned its rows; they now return the empty result they
describe. A query with several table-name predicates naming routed tables
(routing rules, or tables mid-`MoveTables`) previously honored only whichever
predicate it evaluated first and left the other names unrewritten. Every routed
name is now rewritten, so tables in one keyspace return complete results, and
tables in different keyspaces fail with an explicit `cannot send the query to
multiple keyspace` error instead of routing unpredictably.

#### <a id="vtgate-streamexecute-real-errors"/>Streaming errors no longer surface as connection loss</a>

Streaming queries (under `SET workload = 'OLAP'`, multi-statement batches, and prepared-statement execution) previously returned `ERROR 2013 (HY000): Lost connection to MySQL server during query` and tore down the underlying TCP connection whenever the streaming handler returned an error *after* the first row or field packet had been emitted. VTGate now writes a proper ERR packet in place of the result-set terminator, so the real error code and message reach the client and the connection remains usable for subsequent queries.

This affects all three streaming code paths in `go/mysql`: `COM_QUERY` (text protocol), multi-statement `COM_QUERY`, and `COM_STMT_EXECUTE` (binary protocol).

**Impact**: Application error-handling and retry logic that branched on `2013 / Lost connection` will now see the real error code — for example, `errno 1317 / context canceled` after a `KILL QUERY` against a streaming session, or planner errors such as `specifying two different database in the query is not supported`.

#### <a id="vtgate-temp-table-heartbeat"/>Temporary-table connections are kept alive with a heartbeat</a>

A session that creates an explicit `CREATE TEMPORARY TABLE` pins a reserved connection on the tablet. Previously that connection was reclaimed by the tablet's idle timeout (`--queryserver-config-transaction-timeout`, default 30s), silently dropping the temporary table out from under an idle session. VTGate now sends a low-frequency background keepalive on those reserved connections, controlled by the new `--temp-table-heartbeat-time` flag (default 10s). The keepalive refreshes only the tablet's own reserved-connection timers — nothing is sent to mysqld, so mysqld's `wait_timeout` keeps counting real session traffic and reclaims idle connections exactly as MySQL would: a session idle past `wait_timeout` loses its connection, and with it its temporary tables, just like on a direct MySQL connection. All of a tablet's reserved connections are refreshed with batched touch RPCs — each touch refreshes up to 1024 reservations, so a tablet holding more is refreshed in a few concurrent touches. Batching amortizes the RPC overhead to one touch per 1024 reservations per tablet; VTGate's registry and the tablet-side timer work still scale with the number of reservations and participating tablets. The keepalive also detects a connection that mysqld has already closed (again without sending anything) and releases it, so dead connections do not linger in the tablet's pools. Keepalives run concurrently with client commands: a keepalive that finds the reserved connection busy counts it as alive, and a client command that collides with a keepalive's brief tablet-side timer refresh waits it out (a matter of microseconds, with no query executed). Keepalives stop for reserved connections that no longer exist, and for one whose tablet has changed type (for example `REPLICA` to `RDONLY`) so the session can no longer reach it: the tablet validates the keepalive's target just as it would a query, and vtgate drops a registration the tablet rejects as a wrong tablet, so the orphaned reservation is reclaimed at the tablet's idle timeout rather than kept open. **Upgrade tablets before vtgate.** The keepalive always carries reserved id 0 (the ids to refresh travel in a separate list), so a tablet that predates this feature runs the fallback query on a throwaway pooled connection rather than a reserved one — it can never kill a reserved connection or its temporary tables. Such a tablet's reserved connections are simply not kept alive until it is upgraded, falling back to the tablet timeout as before this feature. Reserved connections on shards with an open transaction are not kept alive: the tablet intentionally does not reset its transaction timer for in-transaction activity, so transactions — with or without temporary tables — remain subject to the transaction timeout as always. Within the same session, reserved connections on other shards keep their keepalives, and a shard's keepalives resume once its transaction commits.

`--temp-table-heartbeat-time` **must be set far enough below the tablets' effective reserved-connection timeout for the workload** — `--queryserver-config-transaction-timeout`, or `--queryserver-config-olap-transaction-timeout` for OLAP sessions — **to leave room for one keepalive round-trip**, or the connection can still be reclaimed between heartbeats. The tablet refreshes a connection's timer only when a keepalive reaches it, so the worst-case gap is the interval plus one round-trip (bounded by the per-tablet beat budget, which can reach three-quarters of the interval at short intervals); as a rule of thumb keep the interval under half of that timeout. A session whose own shorter transaction timeout (`SET @@transaction_timeout`) is at or below that worst-case gap is not protected by the keepalive — its temporary tables are then subject to that shorter timeout, by design. Note the scope: the tablet applies the session value to a reserved connection when the connection is reserved, and again whenever a transaction begins on it; setting a shorter timeout after the connection was reserved does not shorten the existing reservation's timer until a transaction next begins on that connection. If VTGate is lost (crash or restart), the heartbeats stop and the tablet reclaims the connection at its normal timeout, so nothing leaks.

The keepalive applies to connections using the MySQL protocol. Sessions used via the VTGate gRPC API travel with each request and live client-side between calls, so VTGate cannot observe whether the client is still alive between calls and they do not receive keepalives. Their temporary tables are instead covered by the tablet-side temp-table idle timeout described in the next section.

Relatedly, `CREATE TEMPORARY TABLE` issued with an explicit tablet-type or shard target (e.g. `USE \`ks:-80\``) now runs on a reserved connection and registers keepalives like any other temporary-table create. Previously it passed through to an ordinary pooled connection, where the temporary table could outlive the query and leak into whichever session used that connection next. Because a temporary table lives on one reserved connection, temporary-table DDL (`CREATE`/`DROP`) now requires its destination to resolve to exactly one shard. A multi-shard destination is rejected — whether from an explicit keyrange target spanning several shards or from an untargeted statement on a sharded keyspace, which resolves to all shards; both previously fanned the statement out to arbitrary pooled connections on every shard.

A tablet that is not serving (not serving state, unhealthy replication, stalled demotion, shutting down) rejects keepalives just as it rejects queries, so its reserved connections age out at the tablet's timeout exactly as they did before this feature.

`COM_RESET_CONNECTION` now resets vtgate's session the way MySQL resets its own: it releases the reserved connections and rebuilds the session as a fresh default — system and user variables, `LAST_INSERT_ID`, autocommit, and the temp-table and reserved-connection state all return to their just-connected values, and only the default database is preserved. Previously the recorded `SET` values survived a reset and were silently re-applied on the next query; applications behind connection poolers that reset connections between checkouts (Connector/J, ProxySQL) will now observe MySQL-standard behavior.

See [#20320](https://github.com/vitessio/vitess/issues/20320) for details.

#### <a id="vttablet-temp-table-idle-timeout"/>Temp-table idle timeout gives gRPC API sessions MySQL-equivalent temp-table lifetime</a>

The heartbeat described above covers MySQL-protocol sessions, whose keepalives are anchored to the client's wire connection to VTGate. Sessions used via the VTGate gRPC API have no such anchor — the session travels with each request — so their temporary tables were still reclaimed at the tablet's reserved-connection timeout (`--queryserver-config-transaction-timeout`, default 30s) when the session idled.

VTTablet now applies a separate idle timeout to reserved connections that hold temporary tables and are **not** covered by the VTGate keepalive, controlled by the new `--queryserver-config-temp-table-idle-timeout` flag:

- `-1` (default, "auto"): the tablet mirrors its own mysqld's `@@global.wait_timeout`, read via the dba pool when the query service opens and refreshed on the periodic schema reload, so a runtime `SET GLOBAL wait_timeout` converges without a restart. Out of the box, a gRPC API session's temporary tables live exactly as long as they would on a direct mysqld connection — mysqld reclaims any connection idle past `wait_timeout` regardless, so `wait_timeout` is the ceiling it already enforces.
- `0`: disabled — temp-table reserved connections are reclaimed at the transaction timeout, exactly as before this feature. This is the kill switch.
- `> 0`: an explicit idle timeout. Keep it **at or below mysqld's `wait_timeout`** (mysqld reclaims first otherwise, making extra headroom meaningless) and **at or above the transaction timeout** (the flag replaces the transaction timeout for these connections, so a smaller value reclaims them *sooner* than before; the tablet logs a startup warning in that case).

Every query on the connection refreshes the idle clock, just as every query resets mysqld's `wait_timeout` clock. Activity on the *session* counts too — queries no matter where they route, statement prepares, and any other client protocol command, including the ones VTGate answers locally (`COM_PING`, `COM_SET_OPTION`, prepared-statement bookkeeping), each of which restarts the idle `wait_timeout` wait on a direct MySQL connection: VTGate fans session activity out to the session's idle temp-table reserved connections by running a trivial statement on each (rate-limited to once per `--temp-table-heartbeat-time` per connection, fire-and-forget), resetting both the tablet's idle timer and mysqld's `wait_timeout` clock. An active session therefore keeps its temporary tables even when its queries route to other shards, exactly as on a direct MySQL connection — where session activity and connection activity are the same thing — while a truly idle session still ages out at `wait_timeout` as MySQL intends. Connections with an open transaction always keep the transaction timeout — bounded transaction lifetime is intended semantics — and connections kept alive by the VTGate heartbeat keep the short timer, so they are still reclaimed quickly when their heartbeats stop.

**This default is a behavior change on tablet upgrade**: an abandoned gRPC temp-table session (e.g. a crashed client) now lingers up to `wait_timeout` (8 hours by mysqld default) instead of the transaction timeout — the same window mysqld itself grants a vanished client. These connections occupy the stateful pool capped by `--queryserver-config-transaction-cap` (default **20**), so a burst of abandoned temp-table sessions could pin most of that pool for the full window. Size the cap and the flag together for your workload, or set the flag to `0` to restore the previous behavior.

Two new metrics make the feature observable: the `TempTableUnmanagedConnections` gauge counts connections currently holding temporary tables without keepalive coverage, and the `TempTableIdleTimeoutKills` counter counts connections the tablet reclaimed because this idle timeout elapsed.

#### <a id="vtgate-grpc-static-auth-sha256"/>SHA256-hashed passwords in the static gRPC auth plugin</a>

The static gRPC authentication plugin (`--grpc-auth-static-password-file`) now accepts SHA256-hashed passwords in addition to plaintext ones. Each entry in the credentials file gains an optional `CachingSha2Password` field holding the hex-encoded `SHA256(SHA256(password))`, with an optional leading `*`. This is the same format the MySQL protocol's static auth server uses for its own `CachingSha2Password` field, so a single stored credential can authenticate a user on both the MySQL and gRPC endpoints, and existing `caching_sha2_password`-style hashes can be copied over verbatim.

When an entry sets `CachingSha2Password`, it takes precedence over the plaintext `Password` field. A single credentials file may mix plaintext and hashed entries:

```json
[
  {"Username": "user1", "Password": "plaintext_password"},
  {"Username": "user2", "CachingSha2Password": "*49bbd275dd4bfb1170ced93e839a8ec1d5b86eab6acb0842502130a31702390d"}
]
```

The hash is validated and hex-decoded once when the plugin loads. An entry whose `CachingSha2Password` is not valid hex, or does not decode to a 32-byte SHA256 digest, causes the plugin to fail to initialize. No new plugin or flag is introduced.

See [#19250](https://github.com/vitessio/vitess/pull/19250) for details.

#### <a id="vtgate-prepare-tables-used"/>PREPARE statements no longer report the prepared statement's tables</a>

Plans for SQL-level `PREPARE` statements no longer record the tables of the statement text being prepared. `PREPARE` only plans the statement text and registers it in the session; it does not access any tables. As a result, VTGate query logs no longer list those tables in `TablesUsed` for `PREPARE` statements, and the `QueryExecutionsByTable` metric no longer counts a `PREPARE` as an execution against them. `EXECUTE` is unchanged and still reports the tables of the statement it runs.

See [#20562](https://github.com/vitessio/vitess/pull/20562) for details.

#### <a id="vtgate-prepare-no-implicit-tx"/>Preparing a statement no longer starts an implicit transaction</a>

With autocommit disabled, preparing a statement no longer opens an implicit transaction. This applies both to preparing over the MySQL binary protocol (`COM_STMT_PREPARE`) and to the SQL-level `PREPARE` and `DEALLOCATE PREPARE` statements, which previously started an implicit transaction like any other statement.

This matches MySQL's behavior: preparing a statement doesn't access table data, so the transaction only starts when the prepared statement is executed. `EXECUTE` and `COM_STMT_EXECUTE` still start an implicit transaction as before.

See [#20538](https://github.com/vitessio/vitess/pull/20538) and [#20562](https://github.com/vitessio/vitess/pull/20562) for details.

#### <a id="vtgate-prepare-stricter-validation"/>Stricter validation of SQL-level PREPARE statements</a>

SQL-level `PREPARE` and binary-protocol `COM_STMT_PREPARE` now reject statement text that itself manages prepared statements (`PREPARE`, `EXECUTE`, `DEALLOCATE PREPARE`) with MySQL's `ER_UNSUPPORTED_PS` error (1295). Previous versions accepted most of these and performed the nested statement's session changes while planning the outer one; MySQL rejects them all at PREPARE time.

Additionally, `PREPARE ... FROM ?` is now a syntax error, matching MySQL: the grammar accidentally accepted a positional parameter as the statement text, but no value could ever reach it and the statement always failed. This also affects programs that parse SQL using the `go/vt/sqlparser` package directly.

See [#20562](https://github.com/vitessio/vitess/pull/20562) for details.

#### <a id="vtgate-proxy-protocol-v1-strictness"/>Stricter PROXY protocol v1 header validation</a>

On listeners with `--proxy-protocol` enabled, malformed PROXY protocol v1 headers that earlier versions tolerated are now rejected, and the connection is closed before the MySQL handshake. This also comes from the go-proxyproto upgrade, which brought the v1 parser in line with the PROXY protocol specification. The newly rejected forms are:

- `TCP6` headers whose address fields contain plain IPv4 addresses. The specification requires addresses in IPv6 format on a `TCP6` line; the nginx OSS stream module is known to emit the IPv4 form when it proxies between address families (for example, an IPv6 client reaching an IPv4 upstream).
- Port fields with leading zeros (`01234`) or a sign (`+80`).
- Header lines with extra fields after the destination port.
- IPv6 addresses carrying a zone identifier (`fe80::1%eth0`).

Specification-conformant v1 headers, as emitted by HAProxy, AWS load balancers, and common nginx configurations, are unaffected.

**Impact**: Deployments whose proxy emits one of the forms above — most notably the nginx stream module proxying between IPv6 clients and IPv4 upstreams — will have those connections rejected before the MySQL handshake. Configure the proxy to emit specification-conformant headers (for nginx, listen on a matching address family or on a v4-mapped socket so addresses are rendered in IPv6 form).

See [#20733](https://github.com/vitessio/vitess/pull/20733) for details.

#### <a id="vtgate-sql-mode-rejection"/>MySQL-faithful validation and rejection of unsupported `sql_mode` values</a>

VTGate already rejected `SET sql_mode = ...` statements that enable a mode the Vitess parser does not support (`ANSI_QUOTES`, `NO_BACKSLASH_ESCAPES`, `PIPES_AS_CONCAT`, `REAL_AS_FLOAT`). The check compared mode names textually and could be bypassed. VTGate now implements MySQL 8.x's `sql_mode` assignment semantics, verified against MySQL 8.0.46. It validates every assignment against them:

- Setting an unsupported mode is rejected even when the underlying MySQL already runs with that mode, that is, when the `SET` would not change the value. Such statements previously succeeded, even though VTGate does not parse queries under these modes. The combination mode `ANSI` is rejected as well, because it enables `ANSI_QUOTES`, `PIPES_AS_CONCAT`, and `REAL_AS_FLOAT`.
- `IGNORE_SPACE` and `HIGH_NOT_PRECEDENCE` are now also rejected. They are the two remaining modes that change how SQL text is interpreted. The Vitess parser does not honor them, so queries would be parsed differently at the VTGate than the session's `sql_mode` promises.
- Unknown mode names and invalid numeric values fail with MySQL's own errors: `ER_WRONG_VALUE_FOR_VAR` (1231), and `ER_UNSUPPORTED_SQL_MODE` (3899) for the bits of modes removed in MySQL 8.0.
- Numeric values decode against MySQL's `sql_mode` bitmask. For example, `SET sql_mode = 1048576` reports that `NO_BACKSLASH_ESCAPES` is unsupported. Valid numeric values are accepted.
- Constant values are validated at planning time, with no shard round trip. This includes constant expressions such as `CONCAT` over literals, and it applies also when `--enable-system-settings` is disabled. Non-constant expressions are validated at execution time, once their value is known.

**Impact**: Clients that issue `SET sql_mode` with an unsupported mode now receive an error, also when the `SET` is a no-op that matches the backend's existing `sql_mode`. Clients that set mode names the backend MySQL would itself reject receive an error as well. Such sessions were already unreliable, because VTGate parses queries without honoring these modes.

#### <a id="vtgate-vexplain-mysqlplan"/>New `VEXPLAIN MYSQLPLAN` statement</a>

A new `VEXPLAIN MYSQLPLAN <query>` statement runs MySQL's `EXPLAIN FORMAT=JSON` against the shards a `SELECT` would target, **without executing the query itself**. It resolves each `Route`'s target shards from its vindex at resolution time and issues `EXPLAIN` against every resolved shard, attaching the per-shard MySQL plan to the VTGate plan tree keyed by shard, so per-shard plan and cost differences are visible.

Unlike `VEXPLAIN ALL`, which executes the query to discover the shard-level queries before explaining them, `VEXPLAIN MYSQLPLAN` never runs the wrapped query.

This no-execution guarantee is specifically about the wrapped query. The `EXPLAIN FORMAT=JSON` statement itself is still executed by MySQL on each shard, and — exactly like a plain `EXPLAIN` — MySQL may evaluate parts of it as a side effect: [`EXPLAIN` can execute a stored function](https://dev.mysql.com/doc/refman/8.4/en/derived-tables.html) reached through a view or derived table that MySQL [materializes during optimization](https://dev.mysql.com/doc/refman/8.4/en/derived-table-optimization.html), and such a function can modify data. `VEXPLAIN MYSQLPLAN` rejects the query shapes it can detect that carry this risk (derived tables, subqueries, CTEs, sequence and advisory-lock functions, and views known to the schema tracker), but with view tracking disabled (`--enable-views=false`) it cannot tell an untracked view from a base table, so `EXPLAIN` against such a view can still trigger these side effects. This matches what issuing `EXPLAIN` directly does — except that a plain `EXPLAIN` lands on a single arbitrary shard whereas `VEXPLAIN MYSQLPLAN` runs it against every resolved shard, and `VEXPLAIN ALL` is more exposed still, since it executes the wrapped query before explaining it.

Only `SELECT` statements whose target shards can be resolved from a vindex without reading cluster data are supported. DML (`INSERT`/`UPDATE`/`DELETE`), and any query whose shard set depends on data — cross-shard joins, subqueries, recursive CTEs, and lookup vindexes — are rejected with an error suggesting `VEXPLAIN ALL` instead. Derived tables, views, and common table expressions are likewise unsupported: `EXPLAIN FORMAT=JSON` can materialize a derived table during optimization (running any stored function inside it once per shard), which would break the promise never to run the wrapped query.

For queries eligible for deferred plan optimization (where equal bind variable values let the plan collapse to a single shard at execution time), `VEXPLAIN MYSQLPLAN` explains the general (baseline) plan rather than the value-specific optimized one, so it reports the full shard footprint the query can target regardless of the bind variable values supplied.

For each `Route` in the plan, the per-shard `EXPLAIN` queries are run concurrently across that `Route`'s shards, reusing the same scatter fan-out a real query would use; plans with multiple `Route` nodes (for example, a `UNION`) explain each `Route` in turn. If the `EXPLAIN` against any targeted shard fails (for example, an unreachable shard), the whole `VEXPLAIN MYSQLPLAN` command fails with that error rather than returning a partial result — matching the default all-or-nothing behavior of a scatter query.

Because each per-shard `EXPLAIN` runs on a separate connection, a `VEXPLAIN MYSQLPLAN` issued inside an open transaction reflects the pre-transaction state of each shard rather than any uncommitted changes made in that transaction — the same limitation as `VEXPLAIN ALL`.

Like a plain `EXPLAIN`, the per-shard `EXPLAIN FORMAT=JSON` queries `VEXPLAIN MYSQLPLAN` issues are not subject to table ACL checks on the explained tables, so `VEXPLAIN MYSQLPLAN` can return per-shard plan metadata (index names, row estimates, filtered percentages) for tables the caller could not otherwise read. For the same reason — the tablet plans an `EXPLAIN` without the explained table's identity — query denylist rules that are conditioned on a table name are not enforced against these per-shard `EXPLAIN` queries either; denylist rules conditioned on the query pattern still apply if their pattern matches the `explain format = json ...` query text. Unlike a plain `EXPLAIN`, which reaches a single arbitrary shard, `VEXPLAIN MYSQLPLAN` extends this to every resolved shard of every keyspace in the plan. Deployments that rely on table ACLs or table-scoped query denylist rules to restrict read access should restrict access to `VEXPLAIN MYSQLPLAN` accordingly.

#### <a id="vtgate-vstream-metrics"/>VStream metrics report live streams and can include the caller</a>

`VStreamsLag` now reports, for each keyspace, shard, and tablet type, the highest lag across the VStreams that are currently streaming from that shard. Previously it reported the lag of whichever stream sent an event last, and kept reporting it after every stream for the shard had closed. A shard's series now disappears when its last stream closes, and a newly opened stream is not reported until its first event arrives. Alerts that use `absent()` on `VStreamsLag`, or that fire when lag stays above a threshold, may behave differently.

`VStreamsCount` now also drops streams that end without an error, such as a shard stream ended by a resharding journal event. Previously those streams were counted as active forever.

The new `--vstream-metrics-include-caller` flag adds a `CallerID` label to `VStreamsCreated`, `VStreamsCount`, `VStreamsEventsStreamed`, `VStreamsEndedWithErrors`, `VStreamsLag`, and `VStreamsTransactionsChunked`, so each streaming application can be monitored separately. The label is set to the principal of the effective caller ID in the `VStreamRequest`, or to the MySQL user for SQL `VSTREAM`; streams without one get an empty `CallerID`. The `VStreamRequest` principal is set by the client and is not authenticated by VTGate. Each distinct principal adds a series per keyspace, shard, and tablet type, and the counters keep their series until VTGate restarts, so the number of series grows with the distinct principals seen over the process lifetime, not only those of open streams. For example, if each client instance sets its own principal, the number of series grows with every instance that has connected, so consider the cardinality before enabling the flag. The flag is off by default, and the metrics keep their existing labels when it is off.

### <a id="minor-changes-reparent"/>Reparent</a>

#### <a id="ers-lagging-relay-log-wait"/>`EmergencyReparentShard` no longer waits on replicas that cannot win the election</a>

`EmergencyReparentShard` (including VTOrc-triggered failovers) used to wait for every candidate to finish applying its relay logs before electing a new primary, and to fail the whole reparent if any candidate could not do so within `--wait-replicas-timeout`. A single lagging or stuck replica — a busy `RDONLY`, a replica freshly restored from a backup, a stopped SQL thread — could fail an emergency failover that it could never have won anyway.

For shards using GTID-based replication, ERS now waits only on the candidates at the most-advanced *received* relay log position, and one of them finishing to apply is sufficient to elect a winner. Candidates that are behind on received relay logs, or that fail to apply them, are excluded from the election but are still repointed under the new primary afterwards. Shards not using GTID-based replication (e.g. FilePos) keep the previous wait-for-all behavior.

This mirrors a tradeoff `orchestrator` made before Vitess: it never gated dead-primary promotion on all replicas draining their relay logs — its relay-log gates (`DelayMasterPromotionIfSQLThreadNotUpToDate`, `FailMasterPromotionIfSQLThreadNotUpToDate`) were candidate-scoped and opt-in, and `PostponeReplicaRecoveryOnLagMinutes` explicitly deferred lagging replicas until after the election. ERS remains more conservative: the promoted candidate must always have fully applied everything it received.

**Impact**: emergency failovers now succeed in shard states where they previously timed out. A reparent can succeed while some replicas are still catching up; they are repointed and continue replicating under the new primary. No flags were added or changed.

See [#18529](https://github.com/vitessio/vitess/issues/18529).

#### <a id="ers-allow-split-brain-promotion"/>`EmergencyReparentShard` can explicitly recover from split brain</a>

`EmergencyReparentShard` now identifies divergent leading MySQL GTID histories before waiting for relay logs or filtering errant GTIDs. The default path proceeds only when existing errant-GTID detection proves exactly one upfront leader remains; otherwise ERS fails with the tablet alias and position of every leader. An operator can proceed by passing `--new-primary <tablet-alias> --allow-split-brain-promotion`; the requested primary must be one of those upfront undominated candidates. The override requires `--new-primary`. ERS promotes exactly that tablet and preserves its complete history. It bypasses nothing else: the chosen primary must still apply its relay logs, and the `MustNot` promotion rule, cross-cell restrictions, the semi-sync forward-progress check, and the shard lock re-checks all still apply. VTOrc never opts in automatically.

**Impact**: allowing a split-brain promotion discards divergent transactions that exist only on losing branches, and tablets containing those branches may need to be rebuilt from the new primary. Each override whose promotion completes increments `EmergencyReparentSplitBrainOverrides{Keyspace,Shard}` so operators can alert on and audit use of the escape hatch; an override that aborts before promotion discards nothing and is not counted.

See [#20199](https://github.com/vitessio/vitess/issues/20199).

#### <a id="reparent-gtid-candidate-ordering"/>Reparent candidate ordering now respects partially ordered GTID histories</a>

GTID containment is pairwise, so a candidate set can mix comparable and divergent histories: candidate A at `p:1-100,a:1-10` is strictly ahead of B at `p:1-100,a:1-5`, while C at `p:1-100,c:1-3` is incomparable with both. The reparent sorter that both `EmergencyReparentShard` and `PlannedReparentShard` use compared such candidates non-transitively, so ordering could depend on map iteration or RPC completion order, and `PlannedReparentShard` could select B even though A was known to be more advanced.

Candidates are now ordered by GTID dominance before the existing promotion-rule, buffer-pool, and tablet-alias tiebreakers, so a dominated candidate can never rank ahead of its dominator regardless of input order. `EmergencyReparentShard` still rejects incomparable candidates as split brain, and `PlannedReparentShard` still chooses among incomparable maximal candidates. Positions that contain each other without being equal (possible with MariaDB GTIDs, where containment ignores the origin server) are now also rejected by `EmergencyReparentShard` as split brain, wherever the pair sits among the candidates; previously a leading pair failed with an internal sorting error, while a pair behind a more advanced candidate was not detected at all.

See [#20579](https://github.com/vitessio/vitess/issues/20579).

#### <a id="ers-required-position"/>`EmergencyReparentShard` can require a position on the new primary</a>

`EmergencyReparentShard` (ERS) can now require that the new primary has a given position. A new `--required-position` flag and a new `required_position` field on the `EmergencyReparentShard` RPC name that position. At least one candidate must have received it, either applied or still in its relay log.

Use this when you know a position that the new primary must not lose, for example the last `gtid_executed` of the failed primary. ERS compares the candidates only to each other. When every candidate lost the same received transactions, for example after a `CHANGE REPLICATION SOURCE TO` or a restart with `relay_log_recovery=1`, the candidates look fully applied, and ERS alone cannot see that they are behind.

If no candidate has received the position, ERS fails with `FAILED_PRECONDITION` before it waits on any relay log, and reports the most advanced received positions it found. ERS does the check again after errant GTID detection. It fails in the same way if detection removes every candidate that has the position.

The check supports MySQL GTID sets on MySQL GTID shards only. A position of another flavor fails with `INVALID_ARGUMENT` before ERS locks the shard. On a shard that does not use MySQL GTIDs, ERS fails with `INVALID_ARGUMENT` only after it stops replication and demotes a reachable primary. Do not use the flag on such a shard.

The check runs in vtctld. An older vtctld ignores `--required-position` and runs ERS without it. Upgrade vtctld before relying on the flag.

See [#21109](https://github.com/vitessio/vitess/issues/21109).

### <a id="minor-changes-vtorc"/>VTOrc</a>

#### <a id="vtorc-emergency-reparent-require-primary-position"/>VTOrc can require the last known primary position in an emergency reparent</a>

VTOrc can now require that the new primary of an emergency reparent has received the last `gtid_executed` that VTOrc saw on the failed primary. VTOrc stores that GTID set on every successful poll of the primary, and passes it to `EmergencyReparentShard` (ERS) as the required minimum position (see [`EmergencyReparentShard` can require a position on the new primary](#ers-required-position)).

Use this to prevent the promotion of a stale replica when every replica lost the same received transactions. For example, a `CHANGE REPLICATION SOURCE TO` or a restart with `relay_log_recovery=1` can discard the relay logs on every replica. The replicas then look fully applied, and ERS alone cannot see that they are behind the primary.

The feature is opt-in and disabled by default. Set `--emergency-reparent-require-primary-position` on VTOrc. VTOrc then passes the stored set to ERS when all of these are true:

- The shard uses MySQL GTIDs. VTOrc passes no position for a MariaDB or file position shard.
- The keyspace durability policy uses semi-sync. Without semi-sync, the primary can have transactions that no replica received, and the policy accepts their loss.
- VTOrc has a stored set for the primary. See the limitation below.

If no replica received the stored set, the failover fails with `FAILED_PRECONDITION`. VTOrc does not promote a replica, and the shard has no serving primary until an operator runs `EmergencyReparentShard` manually. The most common case is losing the primary together with its only semi-sync acker, for example in a zone outage under `semi_sync` with one required ack. The remaining replicas may miss the last acknowledged transactions, and the shard then waits for a manual ERS. VTOrc keeps retrying the failover and takes the shard lock on each attempt, so first disable VTOrc's ERS for the shard with `vtctldclient SetVtorcEmergencyReparent --disable <keyspace> <shard>`, and enable it again after the manual ERS. The recovery audit records the required position, or the reason VTOrc did not pass one, and the ERS error with the most advanced positions the replicas received.

VTOrc can only require a position that it had observed on the primary before the primary failed. VTOrc does not keep its stored instance data across a restart, and it cannot poll a dead primary. For these reasons, VTOrc has no stored set if it restarted after the primary failed or if the primary failed before the first poll. In these cases VTOrc runs the failover without the requirement and records a warning in the recovery audit. It does not block the failover until an operator acts. More than one VTOrc per shard makes this less likely, but does not prevent it as VTOrcs do not have shared state and a restarted VTOrc can be the first one to take the shard lock and execute a recovery.

See [#21109](https://github.com/vitessio/vitess/issues/21109).

#### <a id="vtorc-consistent-hash-ring"/>Consistent hash ring to partition shard monitoring across instances</a>

VTOrc can now split shard-monitoring responsibility across a pool of instances using rendezvous (highest-random-weight) hashing, so each instance watches only a deterministic slice of the fleet instead of the entire topology. It is controlled by three new flags:

- `--ring-size` (default `1`, disabled): total number of VTOrc instances in the ring.
- `--ring-index`: this instance's 0-based position in the ring. It is required when `--ring-size` is greater than `1`, and VTOrc refuses to start without it.
- `--ring-watchers-per-shard` (default `3`): number of instances that watch each shard.

Each shard is watched by the `--ring-watchers-per-shard` highest-ranked instances under rendezvous hashing of `keyspace/shard`, giving that many watchers per shard for HA. Because rendezvous weights are independent of the ring membership, changing the ring by one instance moves a shard between at most one old and one new watcher, so the old and new watcher sets share at least `watchers-per-shard - 1` instances; a change of `m` instances shares at least `watchers-per-shard - m`, and the sets can become disjoint once `m` reaches `watchers-per-shard`. These bounds hold when the larger of the two rings has at least `watchers-per-shard` instances. If it has fewer, every instance watches every shard in both rings, so the sets share only as many watchers as the smaller ring has instances, which can be fewer than the bound says: with 3 watchers per shard, going from 2 instances to 1 shares one.

Changing any ring flag requires restarting the instance, which is offline while it restarts and is not reported healthy by `/debug/health` until its first discovery cycle completes. Translating that set overlap into gap-free live coverage therefore depends on the rollout. All of the guidance below assumes that you restart one instance at a time and wait for `/debug/health` to return 200 before restarting the next. Restarting several instances together can leave shards with no live watcher: growing a ring of 10 to 11 with 3 watchers per shard leaves 8/11 of shards on the same watcher set, so restarting every incumbent at once leaves those shards unwatched until they are back. **With `--ring-watchers-per-shard` set to at least 2, staging the rollout so the instances that will watch a shard under the new size are live before the old watchers stop preserves coverage for any resize:** to grow, start all added indices on the new size before restarting the incumbents onto it (added instances can be started together; the one-at-a-time rule applies to restarting running instances); to shrink, restart every surviving instance onto the new size before removing any old index. If instances are instead restarted in arbitrary order (any one may be offline at a time), at least one watcher survives only when the old and new watcher sets share at least two instances. When the larger of the two rings has at least `watchers-per-shard` instances, that is a change of at most `watchers-per-shard - 2` instances per rollout. When it has fewer, the sets share as many watchers as the smaller ring has instances, so a resize to or from a single instance never qualifies: with 3 watchers per shard, removing index 1 before restarting index 0 in a 2 to 1 shrink leaves every shard unwatched. A StatefulSet cannot follow the shrink order above: its rolling update restarts the highest ordinal first, which is the instance being removed, and an instance restarted with a ring size at or below its index exits at startup. Shrink the ring by one instance per rollout instead: scale the StatefulSet down by one, then roll the remaining instances onto the new size, waiting for `/debug/health` between restarts. Each shard then briefly has up to two fewer watchers than it normally has (the removed instance and the survivor being restarted). A shard normally has `--ring-watchers-per-shard` watchers, or one per instance in a ring smaller than that. So with `--ring-watchers-per-shard=2` a shrink can leave some shards with no watcher, and shrinking a StatefulSet from 2 instances to 1 leaves every shard unwatched while the survivor restarts, whatever the watcher count.

The ring does not fail over between instances. It picks a shard's watchers from the ring flags alone, never from which instances are running, so nothing takes over the shards of an instance that is down. Each of those shards is left with its other watchers, and a shard whose watchers are all down is not watched until one of them is back, whereas without the ring any surviving VTOrc watching the same clusters can recover any shard. Setting `--ring-watchers-per-shard=1` therefore provides no redundancy at all: any restart or failure of the single watcher leaves its shards unwatched until it is back, and a resize leaves the shards that change owner unwatched until their new watcher is running; VTOrc logs a warning at startup in that case. The ranking also ignores cells and zones, so a shard's watchers are not guaranteed to be in different zones. With 12 instances spread evenly over 3 zones and 3 watchers per shard, losing one zone leaves about 1.8% of shards with no watcher, and with 30 instances about 3%. Choose the ring size and `--ring-watchers-per-shard` for the failures you need to survive, such as the loss of a node or a zone.

Ring sizes at or below `--ring-watchers-per-shard` are a no-op (every instance watches every shard); the default `--ring-size=1` preserves the existing behavior of watching the entire topology.

The ring partitions only the per-shard MySQL polling and recovery work, **not topology reads**: every instance still lists all tablets and fetches every shard record from the topology server on each refresh, filtering by ring membership afterward. Topology-server load therefore grows with the ring size rather than shrinking, so size the ring against your topology server's capacity when running many instances. Reducing those reads is planned as a follow-up.

Because each instance only reports its own ring configuration (via the `RingSize`, `RingIndex`, and `RingWatchersPerShard` vars), a misconfiguration — two instances sharing an index, an index that no instance runs, or one instance left on an old ring size — silently lowers the watcher count for some shards without any single instance detecting it. Alert on those vars disagreeing across the pool (every instance should report the same size and watcher count, and together cover each index in `[0, size)`) to catch such drift outside of a rollout.

A shard that no instance watches does not appear in any instance's `TabletsWatchedByShard` var, and the ring vars above do not reveal it either. Each instance publishes in that var one `keyspace.shard` entry for every shard it watches that has at least one tablet: compare the union of those keys across the pool with the shards in your topology that have tablets, and check that each is listed by the expected number of instances. An instance also answers `/api/problems`, `/api/errant-gtids`, `/api/detection-analysis` and `/api/shard-tablet-health-quorum` from the shards it watches only, so a `200` with no entries from one instance does not mean that a shard is healthy; ask an instance that watches it. Every instance in a ring must run with the same `--clusters-to-watch`. The ring chooses a shard's watchers among all instances before that filter applies, so with 6 instances, 3 watchers per shard, and indices 0 to 2 watching only `ks1` while indices 3 to 5 watch only `ks2`, about 5% of the shards of `ks1` have no watcher.

See [#21121](https://github.com/vitessio/vitess/pull/21121) for details.

#### <a id="vtorc-routine-discovered-debug"/>Routine VTOrc `Discovered` poll logs moved to `DEBUG`</a>

Routine `DiscoverInstance` polls (`force_discovery=false`) now log `"Discovered"` at `DEBUG` rather than `INFO`. Forced discoveries during recovery (`force_discovery=true`) remain at `INFO`, discovery failures (`"Failed to discover"`) remain at `ERROR`, and nil-instance warnings (`"DiscoverInstance: instance is nil"`) remain at `WARN`.

Operators who want routine `Discovered` records can pass `--log-level=debug`.

#### <a id="vtorc-sqlite-temp-store-memory"/>VTOrc keeps SQLite temporary storage in memory</a>

VTOrc now sets `PRAGMA temp_store = MEMORY` on its SQLite connections by default so temporary tables and large query sorters (such as `GetDetectionAnalysis`) do not spill to disk when they exceed SQLite's ~2 MiB default cache threshold. Because SQLite allocates this memory outside the Go heap, `GOMEMLIMIT` does not bound it.

The footprint is small for typical topologies. Operators running very large topologies under tight memory limits who want file-backed SQLite temporary storage can opt out by setting `_pragma=temp_store(FILE)` in `--sqlite-data-file`.

### <a id="minor-changes-vttablet"/>VTTablet</a>

#### <a id="vttablet-reject-unsupported-sql-modes"/>VTTablet rejects unsupported `sql_mode` values</a>

VTTablet now applies the same `sql_mode` validation as VTGate (see [the VTGate section](#vtgate-sql-mode-rejection)) at its own entry points and returns the identical errors. The entry points are connection settings (the settings pool and reserved connections) and session-scope `SET sql_mode` statements. This check concerns clients that bypass VTGate's validation: older VTGates in a mixed-version cluster, and clients that talk to the query service directly. `SET_VAR` optimizer hints are not judged: a hint applies to the hinted statement's execution only and cannot change how that statement's own text is lexed, so VTTablet forwards it verbatim and MySQL warns about and ignores an invalid hint value, exactly as it does for a client that sends the hint to it directly.

Constant values are judged before execution. Connection settings must parse as SET statements that carry constant `sql_mode` values. Settings are applied with no verification afterwards, so a value that cannot be judged upfront, such as a `CONCAT` expression, is rejected. This holds on both the settings-pool and reserved-connection paths.

A non-constant expression in a `SET` statement executed on a dedicated connection is verified after execution instead. The applied `@@sql_mode` is read back. The assignment is undone by restoring the previous mode when that value fails validation, does not decode as MySQL 8.x modes, or cannot be read back at all, so the failed `SET` does not apply, just as in MySQL. The connection is closed if the restore itself fails. Such a `SET` must assign `sql_mode` alone: MySQL applies none of a failed `SET`'s assignments, and a multi-assignment `SET` whose `sql_mode` can only be judged afterwards would already have applied its other assignments by then, so it is rejected upfront.

The `ApplySchema` `--session-variable` option validates `sql_mode` values the same way. Validation runs when the DDL strategy is parsed, and again on the tablet applying the variables.

The server's own configuration is covered as well. MySQL lexes every statement under the session `sql_mode` in effect *before* the statement; a `SET_VAR` hint cannot influence the parsing of its own statement. Vitess-formatted SQL should therefore always be lexed under the same rules it was serialized with, regardless of how the backend happens to be configured. Every MySQL connection Vitess creates now strips the lexer modes from the session `sql_mode` it inherits from the server's global value. This happens at the single connector choke point all components dial through: query serving, schema tracking and apply, heartbeats, replication management, Online DDL, vreplication and VDiff, VStream snapshots, and init scripts alike. All runtime modes (strict modes, zero-date handling, and so on) are preserved. The settings-pool reset restores this neutralized value rather than `default`, for the same reason.

Two consequences are deliberate. Connections that serve `ExecuteFetchAsDba`-style admin RPCs also start neutralized: operator-supplied statements run with the server's lexer modes stripped, and a multi-statement batch can still set the session `sql_mode` explicitly. Connections to *external* MySQL servers (vreplication sources, point-in-time recovery) are neutralized too, because Vitess sends them the same Vitess-formatted SQL. Statements that an operator's `sql_mode`-sensitive tooling sends outside Vitess are unaffected: the neutralization is session-scoped and never touches the global value.

**Impact**: During a rolling upgrade, VTTablets are typically upgraded before VTGates. A session that set a now-rejected `sql_mode`, such as `ANSI`, through a not-yet-upgraded VTGate will start receiving errors from upgraded VTTablets. Such sessions were already unreliable, because VTGate parses queries without honoring these modes. Queries now always run with the server's lexer modes stripped from the session, so Vitess-formatted SQL parses consistently regardless of the backend's global configuration.

#### <a id="vttablet-consolidator-reject-on-cap"/>Consolidator Reject on Waiter Cap</a>

A new `--consolidator-reject-on-cap` flag (default `false`) has been added to VTTablet. When enabled alongside a non-zero `--consolidator-query-waiter-cap`, queries that would join a consolidated result but exceed the **global** consolidator waiter cap are rejected with a `RESOURCE_EXHAUSTED` error instead of silently falling back to independent MySQL execution.

**Important:** The cap is enforced against the consolidator's global `totalWaiterCount` across all queries, not a per-query waiter count. This means a duplicate for query B can be rejected because query A has already consumed most of the global waiter budget. This provides backpressure when the consolidator as a whole is saturated, rather than when any single query has too many waiters.

See [#19836](https://github.com/vitessio/vitess/pull/19836) for details.

#### <a id="vttablet-reserved-conn-kill-query"/>Query timeouts no longer kill reserved connections outside transactions</a>

Previously, when a query executing on a reserved connection (one holding temporary tables or session settings) exceeded its timeout, the tablet killed the entire MySQL connection, destroying the session state along with it. Now, when the reserved connection is not inside a transaction and the statement is a read or DML, only the query is killed (`KILL QUERY`): the client receives a query-interrupted error, and the connection — with its temporary tables and settings — survives. This applies to both regular and streaming (OLAP) execution. This matches how timeouts already behaved for regular (non-reserved) queries and mirrors MySQL's own statement-timeout semantics. Statements whose interruption could leave session state the session never recorded — `SET`, lock functions such as `GET_LOCK`, DDL, and admin statements — still kill the whole connection, as does any timeout inside a transaction, because a partially-executed transaction cannot be safely continued. If a `KILL QUERY` does not actually unblock the statement (for example a thread wedged in storage I/O), the tablet escalates to killing the connection after one kill timeout (5s) rather than leaving the connection stuck in use; this escalation applies to timeouts on pooled connections as well, where previously only the query was killed — so a statement whose rollback outlasts the kill timeout now also costs its pooled connection. Stored-procedure calls (`CALL`) outside a transaction are also an exception: because a procedure can start a transaction that Vitess does not track, any `CALL` error — including a timeout — closes the reserved connection, so its temporary tables and settings do not survive in that case. Inside a Vitess-tracked transaction a failed buffered `CALL` returns the error and leaves the connection and transaction usable, matching MySQL; on the streaming path any `CALL` error still closes the connection, whose interrupted result stream cannot be safely reused. The mutating advisory-lock functions (`release_lock`, `release_all_locks`) are now classified like `get_lock` on the tablet for timeout handling: on a reserved connection, a timeout kills the connection rather than keeping it with lock state the session never recorded. Unlike `get_lock`, they do not require a reserved connection — when the session holds no locks they continue to execute on a pooled connection, where releasing is a safe no-op. The classification now also looks at the whole statement rather than only the select list, and covers DML as well as SELECT: a `get_lock` in a predicate (e.g. `select id from t where get_lock('x', 0) = 1`, or the same predicate in an `UPDATE`/`DELETE`/`INSERT ... SELECT`) previously planned as an ordinary statement and acquired the lock on an arbitrary pooled connection, leaking it to that connection's next borrower; such statements now require a reserved connection and are rejected without one, and DML containing any mutating lock function likewise kills the connection on a timeout rather than keeping it.

See [#20429](https://github.com/vitessio/vitess/pull/20429) for details.

#### <a id="vttablet-stream-query-timeout"/>Query timeout for state-changing statements on the streaming path</a>

Streaming reads (`StreamExecute` outside a transaction) remain exempt from the tablet query timeout so OLAP results can stream indefinitely. State-changing statements served over the streaming path — DML, DDL, `FLUSH`, sequence allocation, migration commands, and similar — are bounded by the same query timeout that buffered execution applies. In v24 and earlier, these statements were rejected on the streaming path entirely; v25 introduces support for them, bounded by the standard query timeout from the start. Only streaming reads retain the unbounded exemption, unchanged from previous releases.

See [#20499](https://github.com/vitessio/vitess/pull/20499) for details.

#### <a id="vttablet-rules-apply-to-streaming"/>Query rules now apply to queries on the streaming path</a>

Before v25, queries served over the streaming path (`workload=olap` connections and the `StreamExecute` API) carried the internal `SelectStream` plan type, so query rules keyed on concrete plan types such as `Select`, `Insert`, or `Show` matched only buffered execution. In v25 these queries produce the same plan types as buffered execution, so a query rule keyed on a concrete plan type now applies to both execution paths.

**Impact**: Review existing query rules. A rule written for buffered queries — including one enforcing a `FAIL` or `BUFFER` policy — now also affects the same statements arriving over `workload=olap`/`StreamExecute` connections. See the [`SelectStream` deprecation note](#deprecated-selectstream-rule-plan) for the backward-compatibility behavior of rules keyed on the old streaming plan types.

See [#20499](https://github.com/vitessio/vitess/pull/20499) for details.

#### <a id="vttablet-demote-primary-lock-wait-timeout"/>New `--demote-primary-lock-wait-timeout` flag</a>

A new VTTablet flag, `--demote-primary-lock-wait-timeout` (default `0`, disabled), bounds how long enabling `super_read_only` waits for metadata locks during a primary demotion. Long-running queries hold metadata locks that block `SET GLOBAL super_read_only`, which can stall a `PlannedReparentShard` or `EmergencyReparentShard` behind them. With the flag set, the demotion applies a session `lock_wait_timeout` (rounded up to whole seconds) so the statement fails fast with a lock-wait-timeout error instead of waiting indefinitely.

When disabled (the default), demotion behavior is unchanged and the wait is unbounded.

See [#20285](https://github.com/vitessio/vitess/pull/20285) for details.

#### <a id="vttablet-schema-max-table-count"/>Schema engine table-count limit is now configurable</a>

Previously the schema engine had a hardcoded cap of 10,000 tables: a vttablet whose underlying MySQL had more than 10,000 tables would fail to load its schema and could not serve queries. This made recovery from `EmergencyReparentShard` impossible without dropping tables directly on MySQL.

Two changes:

1. The schema engine no longer enforces a row cap on its reload queries. A vttablet with any number of tables will load successfully.
2. A new flag, `--queryserver-config-schema-max-table-count` (default `10000`), governs new schema object creation for tables and views. `CREATE TABLE` and `CREATE VIEW` statements that would push the engine's tracked schema-object count above this limit are rejected at vttablet with a clear error before they reach MySQL. The flag is dynamic: changes are observed without restart.

Tablets that already have more tracked schema objects than the configured limit will reload fine — only new creations are gated. Operators who need to support more tables and views should increase the flag and ensure both vttablet and mysqld have enough memory to comfortably hold the larger schema.

See [#19978](https://github.com/vitessio/vitess/issues/19978) for details.

#### <a id="vttablet-replica-crash-safe-shutdown"/>Replicas are placed in a crash-safe state before shutdown</a>

When VTTablet gracefully shuts down a `REPLICA`/`RDONLY` MySQL, it now proactively puts the server into a crash-safe state first, so that an interrupted shutdown or a host crash during shutdown cannot leave the replica with unsynced writes that are lost or re-applied on restart.

Just before handing off to the shutdown hook, VTTablet, on replicas only:

- restores full commit durability by setting `innodb_flush_log_at_trx_commit=1` and `sync_binlog=1` (these are commonly relaxed together to let a replica catch up faster, and may still be relaxed when a shutdown begins),
- sets `sync_relay_log=1`, then flushes the engine, binary, and relay logs so the InnoDB redo, binary-log, and relay-log tails already written under the relaxed settings become durable (the settings alone only govern commits from that point on), and
- stops the replication receiver (I/O) and applier (SQL) threads so the multi-threaded applier queue drains to a gap-free, position-consistent point.

The whole preparation is best effort: if any step fails, or the (bounded) preparation times out, the error is logged and shutdown proceeds regardless, so making a replica crash-safe never blocks or fails the shutdown itself. If the shutdown itself then fails while mysqld is still running — for example a failing `mysqld_shutdown` hook — the previous replication and durability state is restored (best effort), so a failed shutdown does not leave a live replica with replication stopped.

A failed shutdown that leaves such a restoration pending can delay process exit past `--shutdown-wait-time` while the exit waits for the restoration to finish — by up to roughly 10 minutes in the worst case — and environments that enforce a hard exit deadline (e.g. Kubernetes' termination grace period) will SIGKILL and discard the restoration, leaving the safely fenced replica to external recovery such as VTOrc. Shutdown attempts are also now serialized across processes sharing a mysqld instance via a lock file next to the pid file: while one process's shutdown attempt (or its pending restoration) is in flight, another process's attempt waits within its own timeout and then fails, rather than proceed unserialized.

**Impact**: On a graceful replica shutdown that completes the preparation, `innodb_flush_log_at_trx_commit`, `sync_binlog`, and `sync_relay_log` are set to `1` and both replication threads are stopped, regardless of their prior runtime values; if the preparation cannot complete, it is skipped and logged. The preparation keys off `SHOW REPLICA STATUS`, so it applies to any mysqld with a replication source configured — which excludes a normally promoted `PRIMARY`, but includes a `PRIMARY` that keeps a replication channel configured (e.g. one replicating from an external source with `--disable_active_reparents`), whose replication is stopped by the preparation like any replica's.

See [#20599](https://github.com/vitessio/vitess/pull/20599) for details.

#### <a id="vttablet-mysql-shell-restore-skip-version-check"/>Skip MySQL version check when restoring from a mysql-shell backup</a>

A new `--mysql-shell-restore-skip-version-check` flag (default `false`) has been added to VTTablet and VTBackup. When enabled, the MySQL version compatibility check that normally gates restores is skipped, but only for backups taken with the `mysqlshell` engine. Backups taken with other engines still go through the usual version check regardless of this flag.

Because mysql-shell performs a logical restore, its backups are not tied to the on-disk data dictionary format the way physical backups are, so restoring across otherwise-incompatible MySQL versions can be safe. This flag lets operators opt into that behavior.

**Impact**: With this flag set, VTTablet may select and restore a `mysqlshell` backup whose MySQL version would otherwise be rejected as incompatible. Leave it unset to preserve the existing behavior.

#### <a id="vttablet-applyschema-session-variables"/>ApplySchema session variables</a>

`ApplySchema` now accepts repeatable `--session-variable name=value` DDL
strategy options. The assignments use MySQL `SESSION` scope and are applied in
the order supplied.

A `sql_mode` assignment gets the same MySQL-faithful validation as a `SET sql_mode`
statement on a VTGate session (see [the VTGate section](#vtgate-sql-mode-rejection)).
This includes the rejection of modes that change how SQL text is interpreted, because
the statements executed under these variables are Vitess-formatted SQL. Validation runs
when the DDL strategy is parsed, and again on the tablet applying the variables.

For the `direct` strategy, the variables apply to the dedicated DBA connection
that executes the requested schema statements. For Online DDL, they apply to
the dedicated connections used for:

- scheduler-executed direct DDL;
- VReplication shadow-table creation, alteration, and `AUTO_INCREMENT`
  adjustment;
- declarative comparison-table DDL; and
- online view artifact creation and its view swap.

The variables do not apply to the pooled connections used during a
VReplication cutover. In particular, they do not affect sentry-table DDL or the
final `RENAME TABLE` that swaps the original and shadow tables.

Each affected connection's previous values are restored afterward. Invalid,
duplicate, or denied variable names and failed assignments stop the operation
before schema DDL executes on that connection. `sql_log_bin`,
`foreign_key_checks`, and `gtid_next` are denied.

**Compatibility note:** `--session-variable` requires vtctld and vttablet at
v25 or newer. On a mixed-version cluster, an upgraded caller can send the new
`session_variables` RPC field (or Online DDL options) to an older tablet that
does not understand them. The tablet may still run the DDL while skipping the
requested session state, so the option can appear to succeed without effect.
Upgrade vtctld, vtctldclient, vtgate and vttablet before executing a schema
change with `--session-variable`.

See [#20654](https://github.com/vitessio/vitess/pull/20654) for details.

#### <a id="vttablet-table-acl-undetermined-table-set"/>Table ACL: statements whose tables cannot be determined are denied under strict table ACL</a>

Under strict table ACL (`--queryserver-config-strict-table-acl`), vttablet checks a statement against the tables its planner derives for it. `DO`, `CALL`, `REPAIR`, `OPTIMIZE` and `LOAD DATA` are parsed into nodes that discard their table-bearing text, so no permission was derived for them and the check had nothing to enforce: any authenticated caller could run them against tables the ACL denies, with vttablet's own MySQL privileges — a `DO` carrying a table-reading subquery or a `CALL` into a procedure body to read, and a server-side `LOAD DATA INFILE` to write. See [GHSA-w6mx-2f8x-pqf4](https://github.com/vitessio/vitess/security/advisories/GHSA-w6mx-2f8x-pqf4).

vttablet now fails closed: when it cannot determine a statement's tables, it denies the statement under strict table ACL rather than skip the check. With strict table ACL on, these five statements are denied for every caller outside the exempt ACL (`--queryserver-config-acl-exempt-acl`), including callers whose table grants would otherwise have sufficed, since the tablet cannot confirm which tables the statement touches. The one exception is a caller that is a reader, a writer and an admin in a table group covering every table (`"table_names_or_prefixes": ["%"]`): it holds every role on any table the statement could touch, so `DO`, `REPAIR` and `OPTIMIZE` run for it. `CALL` and `LOAD DATA` are not covered even then, since a `SQL SECURITY DEFINER` procedure runs with its definer's privileges and `LOAD DATA INFILE` reads files on the server, neither of which table ACL grants. Operators who need them otherwise should issue them as a caller in the exempt ACL. With dry-run (`--queryserver-config-enable-table-acl-dry-run`) the denial is only recorded and the statement runs. Nothing changes with strict table ACL off.

These checks have no table to name, so they are counted under a new `TableName` label, `undetermined-table-set`, in `TableACLDenied`, or in `TableACLAllowed` for a caller with every role on every table. Its `TableGroup` is empty. With dry-run on, every `DO`, `CALL`, `REPAIR`, `OPTIMIZE` and `LOAD DATA` from a request carrying a caller id that the check would deny increments `TableACLPseudoDenied` under that label whether or not strict table ACL is on, so operators sizing a strict-ACL rollout will see a new series appear.

The exported `planbuilder.BuildPermissions` now returns a second result, `tablesUndetermined bool`, alongside the permissions. This breaks any out-of-tree caller on purpose: a one-result compatibility wrapper would keep returning "no permissions" for exactly these statements with no way to learn the table set was undetermined, so a caller left on it would silently keep the behavior this fix closes. Callers should take the new result and deny the statement when it is true.

This covers statements. A stored **function** invoked inside an expression (`SELECT f()`, a `WHERE` clause, a `SET` in DML) is not `CALL`ed, so it still runs its body with vttablet's MySQL privileges while the ACL checks only the tables the statement itself names; Vitess does not parse `CREATE FUNCTION`, so this applies to functions defined directly in MySQL. That gap is tracked in [#21134](https://github.com/vitessio/vitess/issues/21134). Reads embedded in statements the planner does parse — `CREATE TABLE ... AS SELECT`, `EXPLAIN ANALYZE`, `SHOW ... WHERE`, `SET` — are covered by [#21139](https://github.com/vitessio/vitess/pull/21139).

See [#21053](https://github.com/vitessio/vitess/pull/21053) for details.

#### <a id="vttablet-table-acl-embedded-reads"/>Table ACL: reads embedded in non-SELECT statements are now checked</a>

This completes the fix for [GHSA-w6mx-2f8x-pqf4](https://github.com/vitessio/vitess/security/advisories/GHSA-w6mx-2f8x-pqf4) begun [above](#vttablet-table-acl-undetermined-table-set): that change fails closed on statements whose tables the parser discards; this one derives permissions for the reads embedded in four statement types the planner does parse but never checked, so a caller with no grant on a table could read it through them. Each is now checked like a plain `SELECT` of the same tables, under strict table ACL (`--queryserver-config-strict-table-acl`), with the same dry-run and exempt-ACL behavior as any other table ACL check:

- `CREATE TABLE ... AS SELECT` requires `READER` on the tables the `SELECT` reads (through CTEs, joins and unions included), in addition to `ADMIN` on the table it creates. `CREATE VIEW ... AS SELECT` and `ALTER VIEW ... AS SELECT` require the same `READER` on their source tables: a view reads nothing when it is defined, but it reads its sources as the tablet's MySQL user whenever it is queried, and the ACL then sees only the view's name, so the source is checked when the view is defined, as MySQL requires `SELECT` on it.
- `EXPLAIN`, in any format, and `DESCRIBE <statement>` now require the explained statement's permissions, `WRITER` on the target of a DML included, as MySQL requires the explained statement's privileges. `EXPLAIN ANALYZE` executes the statement, and a plain `EXPLAIN` reads too: MySQL reads single-row tables and evaluates uncorrelated subqueries while it optimizes, and the plan shows the outcome (`Impossible WHERE`), so an `EXPLAIN` answers a yes/no question about the data. This covers the `EXPLAIN` that `VEXPLAIN MYSQLPLAN` sends to each shard.
- `SHOW ... WHERE <expr>` requires `READER` on the tables read by any subquery in the filter, which MySQL evaluates. The `SHOW`'s own subject (the table of `SHOW COLUMNS FROM t`) remains unchecked. This covers `SHOW VITESS_MIGRATIONS ... WHERE` as well.
- `SET` requires `READER` on the tables read by any subquery in its expressions.

A `CREATE TABLE` that vttablet's parser cannot fully parse is forwarded to MySQL as the client's raw text, with only the `CREATE TABLE <name>` prefix known to the planner. Some such statements copy rows from a table the planner never sees (`CREATE TABLE t (SELECT ...)`, `CREATE TABLE t AS TABLE src`, an `EXCEPT` or `INTERSECT` source), and the planner cannot tell them from a valid statement in syntax Vitess lacks. Every partially parsed `CREATE TABLE` is therefore treated as a statement whose tables cannot be determined and denied the same way, for callers outside the exempt ACL that do not hold every role in a table group covering every table; a `CREATE TABLE` in syntax vttablet does not parse must be issued by such a caller. Parsing these sources is tracked in [#21138](https://github.com/vitessio/vitess/issues/21138).

A statement flagged this way now has the permissions the planner did derive checked first, so a caller lacking `ADMIN` on the table a partial `CREATE TABLE` creates is denied on that table by name, and a dry run records both that denial and the undetermined one.

Connection settings — the SET statements vtgate attaches to a session's queries, and the pre-queries of a reservation — are applied to a connection with no table ACL check. Under strict table ACL, vttablet now rejects a setting whose expressions contain a subquery: settings carry constants, and vtgate only sends values. Without strict table ACL the setting is accepted as before, since there is nothing for the check to protect. With table ACL dry run (`--queryserver-config-enable-table-acl-dry-run`), the setting is accepted as well, as dry run lets through any request the table ACL would deny, and vttablet logs a throttled warning naming the setting that strict table ACL would reject (with `--sanitize-log-messages`, only the variables it sets). To make settings constants for every session, a `SET` of a system variable in a targeted session (`use ks:-80`) is now evaluated once on the target shard, with the tablet checking the read, and the resulting value is what the session applies and stores, matching an untargeted session. Previously such a session stored the expression as written and re-evaluated it on every reserved connection; as a side effect, `SELECT @@var` after a non-constant targeted `SET` now returns the value instead of failing to evaluate the stored text. Each targeted `SET` costs one additional round trip to the shard.

**Compatibility note:** a v24 vtgate still stores a targeted session's `SET` expression as written. Against a vttablet with this change running strict table ACL without dry run, a v24 vtgate session that runs `SET @@var = (<subquery>)` while targeted has that setting rejected on every later query until the client reconnects. Upgrade vtgate before vttablet, or avoid subqueries in targeted `SET` statements during the upgrade. Without strict table ACL nothing changes for such a session.

See [#21139](https://github.com/vitessio/vitess/pull/21139) for details.

#### <a id="vttablet-throttler-unprobed-heartbeats"/>Tablets outside `--throttle-tablet-types` keep their on-demand heartbeats running</a>

When heartbeats run on demand, which is the case unless `--heartbeat-enable` is set without `--heartbeat-on-demand-duration`, the primary renews the heartbeat lease only for the tablet types it probes: the primary and the types in `--throttle-tablet-types` (default `replica`). A tablet of another type, RDONLY by default, asked the primary for heartbeats at most once a minute, so its heartbeats, and with them its lag, went stale for most of every minute. VTGate VStreams, workflows run with `--tablet-types rdonly`, and VDiffs sourced from RDONLY tablets were then throttled on false lag.

While the throttler on such a tablet is being checked, the tablet now asks the primary for heartbeats every 2 seconds, half of the shortest lease, so its lag stays accurate. The primary writes heartbeats while those checks continue, as it already does while the throttler on a replica is being checked. Nothing changes while nothing checks the throttler on the tablet. When the primary's heartbeats always run, it ignores these requests.

Each tablet decides from its own `--throttle-tablet-types` whether the primary probes it, so set the flag to the same value on the primary and on the other tablets of the keyspace. A tablet that lists its own type while the primary does not would ask for heartbeats only once a minute, as before.

See [#20248](https://github.com/vitessio/vitess/issues/20248) for details.

#### <a id="vttablet-throttler-vtgate-vstream-app"/>Throttler rules can target VTGate VStreams separately from VReplication workflows</a>

VTGate VStreams and VReplication workflows (MoveTables, Reshard, Materialize, Online DDL) used to check the source tablet's throttler under the same app names, `vstreamer` and `rowstreamer`, so a rule for those names applied to both. VTGate VStreams now check as `vstreamer:vtgate-vstream` and `rowstreamer:vtgate-vstream`, so a rule for the new `vtgate-vstream` app applies to them alone. For example, to exempt them while workflows stay throttled:

```sh
vtctldclient UpdateThrottlerConfig --throttle-app vtgate-vstream --throttle-app-exempt --throttle-app-duration 8760h <keyspace>
```

Existing rules for `vstreamer` and `rowstreamer` still apply to VTGate VStreams. Things to be aware of:

- A fractional `--throttle-app-ratio` rule for `vstreamer` or `rowstreamer` now denies fewer VTGate VStream checks: about 50% instead of about 75% at ratio 0.5. The default ratio of 1 is unaffected.
- VTGate VStreams exempted through `vtgate-vstream` no longer keep on-demand heartbeats running, and no longer appear in `GetThrottlerStatus`.
- The new names are used only once both VTGate and the source VTTablet include this change.

See [#21673](https://github.com/vitessio/vitess/issues/21673) and [#21872](https://github.com/vitessio/vitess/pull/21872) for details.

#### <a id="topo-shard-reads-cell-info-once"/>Shard-wide topo reads read each cell's `CellInfo` once</a>

`topo.Server.ConnForCell` reads a cell's `CellInfo` from the global topo server on every call, to notice the cell being pointed at another topo server. The reads that span a shard's cells repeated that read for every record: `FindAllTabletAliasesInShard` read it once per cell for the replication graph, and `GetTabletsByShard`, `GetTabletMapForShard`, `GetTabletList` and `GetTabletMap` once more per tablet record, milliseconds apart. They now read each cell's `CellInfo` once per call and connect to the cells from that read: in one `List` of the cells path on topo servers that support it (etcd, Consul), and once per cell on ZooKeeper. `GetTablet` and the other single-record reads are unchanged.

The tablet throttler's inventory refresh, which runs every 10 seconds on every primary while the throttler is checked and once a minute while it is dormant (see [A dormant tablet throttler refreshes its tablet inventory once a minute](#vttablet-throttler-dormant-inventory-refresh)), now reads the shard's tablets with one `GetTabletsByShard`. Its global topo reads per refresh go from `2 + cells + tablets` to 2 on etcd and Consul, whatever the number of cells and tablets: a shard of 4 cells and 4 tablets goes from 10 to 2. On ZooKeeper, which has no `List`, they go to `2 + cells`, and each of these reads first makes a `List` call that fails with `NoImplementation`, counted in `TopologyConnErrors` under `List.global`, as `FindAllShardsInKeyspace` already does.

#### <a id="vttablet-throttler-dormant-inventory-refresh"/>A dormant tablet throttler refreshes its tablet inventory once a minute</a>

The tablet throttler on a primary reads the shard's tablets from the topology server to know which tablets to probe. It did so every 10 seconds for as long as it was enabled, whether or not anything checked it, so a fleet of enabled but idle throttlers was a steady load on the topology servers, the cell-local ones in particular.

The primary now refreshes the inventory every 10 seconds only while the throttler is being checked. Once no check that requests heartbeats has arrived for a minute, the throttler is dormant, as it already is for its metric collection, and it refreshes the inventory once a minute instead. The first check that requests heartbeats after a quiet period, and a promotion or demotion of the tablet, refresh it at once. Online DDL and VReplication checks request heartbeats; the first such check after a quiet period still sees the dormant inventory, up to a minute old, and from then on the migration or workflow runs against an inventory at most 10 seconds old, as before.

Checks that do not request heartbeats (`vtctldclient CheckThrottler` without `--request-heartbeats`, `/throttler/check?s=true`, the throttler's own `vitess` app) do not end dormancy. A shard-scope check of a dormant primary may therefore report tablets up to a minute old, and a replica that was added, removed or changed type can take up to a minute to show in the shard's metrics while nothing wakes the throttler. A change to the throttler configuration's legacy threshold or custom query now takes effect when the tablet applies it rather than at the next refresh.

The new counter `ThrottlerInventoryRefreshes` (`QueryThrottlerDedicatedInventoryRefreshes` for the dedicated query throttler) counts the refreshes that read the topology server, so it increases only on primaries.

See [#22220](https://github.com/vitessio/vitess/pull/22220) and [#21536](https://github.com/vitessio/vitess/issues/21536) for details.

#### <a id="vttablet-ddl-commit-wait-timings"/>New `DDLCommitWait` type in the `Waits` timings</a>

The `Waits` timings have a new `DDLCommitWait` type. Before a VStream reloads the schema at a schema-changing DDL that it has read from the binlog, VTTablet waits up to `--schema-change-reload-timeout` for MySQL to commit the DDL, if the DDL has a MySQL GTID. `DDLCommitWait` times that wait, so a DDL that is slow to commit, such as one held for a semi-sync acknowledgement, shows in `Waits`. VStreams that reach a DDL while it is being waited for share one wait, which is timed once.

See [#21887](https://github.com/vitessio/vitess/pull/21887) for details.


#### <a id="vttablet-replication-init-shard-lock"/>Replication initialization is serialized with reparents</a>

A replica now initializes replication at startup, and after a restore, under the shard lock, so a tablet that restarts or finishes a restore while an `EmergencyReparentShard` holds the shard lock no longer reconnects to the old primary. If another operation holds the lock for longer than the new `--init-replication-lock-wait` flag (default `1s`), the replica leaves replication unchanged and stays `NOT_SERVING` until VTOrc, a reparent or an operator starts replication; VTOrc has been required since v16. Replicas that restart together contend for the lock as well. The new `ReplicationInitDeferred` gauge is `1` while a replica waits this way. A longer wait lets replicas that restart together take turns, but a reparent that holds the lock can wait as long for the tablet's RPCs, so keep it well below the reparent's `--wait-replicas-timeout`. A tablet that waits out a reparent also initializes right after the reparent releases the lock, while the shard record can still name the old primary until the new primary publishes itself ([#21670](https://github.com/vitessio/vitess/issues/21670)): it then fails to start if the old primary doesn't answer, or can replicate from it if it does.

See [#21802](https://github.com/vitessio/vitess/pull/21802) for details.

#### <a id="vttablet-lower-case-table-names-warning"/>Warning for MySQL servers with `lower_case_table_names` other than 0</a>

Toward its clients, Vitess behaves like a MySQL server that runs with `lower_case_table_names=0`: it matches database names, table names and table aliases exactly. Toward its own MySQL servers, it assumes that they run with `0` as well. `0`, MySQL's default on Linux, is the only setting that Vitess supports in production, and every MySQL server in a production Vitess cluster has to use it.

VTTablet now logs a warning when its MySQL server runs with another value. The new `MysqlLowerCaseTableNames` gauge reports the value, so operators can find those tablets; it is `-1` while VTTablet has not read the value or could not read it. VTTablet only warns, because some development setups run with `1` or `2`, such as local clusters on macOS, where `2` is MySQL's default and MySQL refuses to initialize a data directory with `0` on a case-insensitive volume.

If a MySQL server behind Vitess runs with `1` or `2` instead, Vitess's behavior is undefined, on any cluster. For example, DDL that spells a table name in a different case can alter the table when it should fail, and table ACLs and query rules written for a table may not apply to a query that spells its name in a different case. A cluster in that state may appear to work. It happens most often by accident on a development cluster, such as a local cluster on macOS. Make every change, whether to Vitess or to an application and its schema, for `0`, and don't rely on how a cluster with `1` or `2` behaves.

To run a macOS development cluster with `0`, put `VTDATAROOT` on a case-sensitive APFS volume and set `lower_case_table_names=0` in a file that `EXTRA_MY_CNF` names.

**Impact**: None for servers that run with `lower_case_table_names=0`. A production server that runs with `1` or `2` should be replaced by one that runs with `0`: MySQL only sets `lower_case_table_names` when it initializes its data directory, so this requires a dump and a reload into a new server. A server that runs with `1` stores database and table names in lowercase, and they stay lowercase after the reload. Before you start VTTablet on the new server:

- Make sure that the database has the exact name that VTTablet expects: `vt_` followed by the keyspace name, or the value of `--init-db-name-override`. For a keyspace called `Commerce`, that is `vt_Commerce`, not `vt_commerce`. If VTTablet doesn't find its database, it can create an empty one and serve from it or, with `--restore-from-backup`, delete the reloaded data and restore the latest backup.
- Use the lowercase table names in applications, the VSchema, routing rules, table ACLs and query rules.

See [#22560](https://github.com/vitessio/vitess/pull/22560) for details.

### <a id="minor-changes-vtctld"/>VTCtld</a>

#### <a id="vtctld-version-aware-reparent"/>MySQL version-aware reparent candidate election</a>

`PlannedReparentShard` (PRS) and `EmergencyReparentShard` (ERS) now consider the MySQL server version when electing a new primary. During rolling MySQL upgrades, this prevents promoting a newer-version tablet that would break replication for replicas still on the older version.

Versions are compared by major.minor. The patch component is normally ignored (patch releases are bugfix-only and do not affect replication compatibility), with one exception: within the MySQL 8.0 series, feature additions before 8.0.34 (the first bugfix-only 8.0 patch — e.g. binary log transaction compression added in 8.0.20) can make a newer patch incompatible as a source to an older-patch replica. So when both candidates are in the 8.0 series and the lower patch is below 8.0.34, the patch is compared too.

**Sort order:**
- PRS (graceful and initialization paths): promotion rules > MySQL version > replication position > buffer pool > alias
- PRS (no-clear-primary path): replication position > promotion rules > MySQL version > buffer pool > alias
- ERS: replication position > promotion rules > MySQL version > buffer pool > alias

PRS prefers version over position on most paths because it catches the elected tablet up to a known position before promotion (so position is not a data-safety concern), and on the initialization path because no tablet has ever replicated (nothing to lose). On the no-clear-primary path, however, PRS promotes the elected tablet *without* catching it up, and demoted replicas can hold received-but-unapplied relay-log transactions — so there PRS keeps position first (matching ERS), using version only to break ties among equally-advanced candidates. When this causes a lower (more broadly compatible) version to be passed over because a higher-version candidate is more advanced, PRS logs a warning; run PRS again once the shard has a healthy primary to move to the preferred version if desired.

    **Behavior change:** PRS during a rolling MySQL upgrade will now prefer lower-version candidates on the graceful and initialization paths regardless of how far behind they are in replication position — the ordering compares version before position, so there is no bound on the position gap (see the no-clear-primary caveat above). The elected tablet will catch up to the old primary's demotion position before completing the reparent, which may increase reparent latency. Operators should ensure `--wait-replicas-timeout` is generous enough to accommodate this catch-up time.

**Behavior change (PRS ordering):** independent of any version difference, PRS on the graceful and initialization paths now orders candidates by promotion rule before replication position (previously position came first). This can change which tablet PRS elects even in a cluster with a single MySQL version — for example, a `PREFERRED` candidate that is slightly behind is now chosen over a same-position candidate with a neutral promotion rule. As above, those paths either catch the elected tablet up to the old primary's position before completing or promote a never-replicated tablet, so this does not risk data loss. On the no-clear-primary path PRS keeps replication position first (as it promotes without catch-up), and ERS is likewise unchanged with position first.

**Cross-cell limitation:** PRS will still promote a higher-version tablet if no lower-version candidate exists in the same cell as the current primary. The cell boundary is enforced before version comparison. Operators who want version preference to override cell locality can use `--allow-cross-cell-promotion`.

Tablets that do not report a version (e.g. running an older Vitess build) are treated as "unknown version" and sorted last. When every candidate is unknown, the version comparison is a no-op and election falls through to the previous position/promotion ordering. But during a rolling upgrade of Vitess itself — where some `vttablet`s already report a version and others do not yet — this biases elections toward the already-upgraded tablets: the known-version candidates remain comparable to each other while the not-yet-upgraded ones sort last. How strong that bias is depends on the path. On the graceful and initialization paths (version-first ordering), a known-version candidate is preferred over an unknown-version one regardless of replication position — the elect is caught up (graceful) or has never replicated (init), so position is not a data-safety concern there. On the no-clear-primary path and in ERS (position-first ordering), the version bias only breaks ties among equally-advanced candidates and never overrides a more-advanced tablet. In neither case does this promote a replication-incompatible primary.

**Former-primary tie-breaking:** as part of this change, an ERS candidate that was the former primary and is equally advanced (same replication position) as a replica now participates in the promotion-rule and version tie-breakers. Previously such a candidate was treated as slightly behind and could lose the election to an equally-advanced replica, because its executed position was left uninitialized.

**Flavor compatibility:** version comparison is only applied when all candidates belong to the same flavor family. MySQL and Percona Server share a version lineage and are compared against each other; MariaDB is a separate lineage, so a shard mixing MariaDB with MySQL/Percona disables version-aware election and falls back to the previous position/promotion ordering (with a warning logged).

**ERS is version-aware only for MySQL-GTID shards; PRS applies to all single-family shards.** This is a deliberate asymmetry between the two operations:

- **PRS** applies version-aware election whenever all candidates share one flavor family (see above), including MariaDB-only shards and shards using file-position (non-GTID) replication. On the graceful path PRS catches the elected tablet up to the old primary's exact position before completing, and on the initialization path no tablet has ever replicated, so replication position is not a data-safety concern on those paths and preferring a compatible version is safe. On the no-clear-primary path PRS promotes without catch-up, so it orders by position first there (version only breaks ties among equally-advanced candidates) — see the sort-order note above.
- **ERS** applies version-aware election only when the shard uses MySQL GTID-based replication (`MySQL56` GTID sets — i.e. MySQL or Percona Server). ERS is **not** version-aware, and retains the previous position/promotion ordering with no version tiebreak, when:
  - the shard uses file-position (non-GTID) replication, or
  - the shard uses MariaDB (whose GTID sets are not `MySQL56`-based and take the same non-GTID code path).

  ERS prioritizes certainty that it picked the most-advanced candidate to minimize data loss, and only the MySQL-GTID path reconciles equally-advanced candidates to a common applied position after the relay-log wait — which is what lets the version tiebreak fire without misordering candidates by position. On the other paths ERS compares candidates on their executed positions and leaves version out of the decision.

**Upgrade ordering for non-`REPLICA` tablets:** version-aware election only considers `REPLICA`-type candidates, but a completed reparent repoints every non-`RESTORE` tablet (including `RDONLY`) to the new primary. Because the election prefers the lowest-version replica, all other replicas are at least as new as the winner and replicate safely; a non-`REPLICA` tablet on an *older* MySQL version, however, could be made to replicate from a newer-version primary, which is not guaranteed safe. To avoid this during a rolling MySQL upgrade, upgrade non-`REPLICA` tablets (e.g. `RDONLY`) **before** `REPLICA` tablets, so that no older non-`REPLICA` tablet ever needs to replicate from a newer elected primary. This is operational guidance — PRS does not enforce the ordering or fail when it is not followed.

The same caveat applies to a `REPLICA` that is *excluded from election* — because it is taking a backup, reports an unknown replication status, or exceeds `--tolerable-replication-lag`. Such a replica does not contribute to the version floor the election computes, yet it is still repointed to the new primary afterward, so an older excluded replica could end up replicating from a newer elected primary. During a rolling MySQL upgrade, avoid running PRS while an older-version replica is in one of those excluded states. As above, PRS does not currently enforce this or fail when it is not followed; basing the compatibility floor on the full repointed set (and a force flag to override) is planned as a follow-up.

**Behavior change (file-position PRS without an explicit primary):** when PRS elects the new primary itself (no `--new-primary` given) on the initialization or no-clear-primary paths, it now confirms the elected tablet's replication position contains every other tablet's before promoting — those paths promote directly, without first catching the elect up to a source. On file-position (non-GTID) shards this containment cannot be established: each tablet's binlog coordinates are local to that tablet and not comparable across tablets. PRS now **fails closed** in that case rather than risk promoting a tablet that is missing another's transactions. Operators of file-position shards should pass an explicit `--new-primary` to PRS on these paths. GTID-based shards (MySQL/Percona/MariaDB GTID) and freshly-initialized shards with empty positions are unaffected. A shard that *mixes* GTID-based and file-position tablets (for example, mid-migration between the two) also **fails closed** on these paths, and here even an explicit `--new-primary` does not override the rejection: a GTID elect's transactions cannot be compared against a file-position peer's, so there is no safe way to prove the elect is not discarding the peer's history.

**Behavior change (self-elected initial promotion now reads and checks every tablet's position):** on the initialization path (a shard that has never had a primary), PRS now issues a `PrimaryPosition` read to every non-`RESTORE` tablet and requires the elect's position to contain all of them before calling `InitPrimary` (the containment check above). This closes a data-loss window — a tablet seeded from a backup or external source can hold transactions the version-preferred elect lacks, which a blind `InitPrimary` would discard. Two consequences follow: initialization now also **fails if any tablet's position read fails** (PRS already required every tablet to be reachable, but it did not previously read positions on this path), and on file-position (non-GTID) shards the elect's containment cannot be established across tablets, so PRS **fails closed** unless an explicit `--new-primary` is given. Passing `--new-primary` does not skip the GTID dominance check — an explicitly-named primary must still contain every reachable tablet's position. On MariaDB shards, which report an executed GTID position but no separate relay-log position, the containment check compares each peer's executed position (the only cross-tablet-comparable position MariaDB exposes), so a version-preferred elect that is behind a MariaDB peer is correctly rejected.

See [#20211](https://github.com/vitessio/vitess/pull/20211) for details.

### <a id="minor-changes-backup"/>Backup/Restore</a>

#### <a id="backup-chunked-builtin"/>Chunked backup/restore for the `builtinbackupengine`</a>

The builtin backup engine now supports splitting large files into chunks for parallel backup and restore. This significantly improves restore throughput for keyspaces dominated by a small number of large InnoDB files, as individual chunks can be restored concurrently via parallel writes.

Two new flags control chunking behavior:

- `--builtinbackup-file-chunk-threshold` (default `0`, chunking disabled): files larger than this size in bytes are split into chunks during backup.
- `--builtinbackup-file-chunk-size` (default `1073741824` / 1 GiB): the target size in bytes for each chunk. It must be a multiple of 1 MiB (`1048576`), so that chunks can be restored with `O_DIRECT`.

A third flag controls how chunks are written to disk during restores:

- `--builtinbackup-restore-write-mode` (default `buffered`): `buffered` writes chunks through the page cache. `direct` writes them with `O_DIRECT`, bypassing the page cache, and preallocates chunked files so that chunks of the same file are written in parallel. Direct mode requires Linux, a filesystem that supports `O_DIRECT` and `fallocate`, and a backup taken with a `--builtinbackup-file-chunk-size` that is a multiple of 1 MiB (`1048576`). If any of these is missing, the restore fails before the existing data is removed, and the backup can be restored with `buffered` instead. Direct mode only applies to files that were chunked when the backup was taken, i.e. backups taken with `--builtinbackup-file-chunk-threshold` greater than `0`, and only to their files above that threshold. All other files are still written buffered, and so are incremental backups, whose binlogs are written to a temporary directory and only read once.

**Compatibility note:** Backups created with chunking enabled are **not restorable by older Vitess versions** that do not understand the `Chunks` field in the backup MANIFEST. Non-chunked backups (the default) remain fully compatible with older versions.

See [#20167](https://github.com/vitessio/vitess/pull/20167) for details.

#### <a id="backup-mysqld-shutdown-timeout"/>Slow clean mysqld shutdowns no longer fail backups</a>

The builtin backup engine's shutdown deadline (`--builtinbackup-mysqld-timeout`) is now raised to the backup request's mysqld shutdown timeout (e.g. vtbackup's `--mysql-shutdown-timeout`) plus a 30 second grace period whenever that is larger, so the two settings can no longer silently conflict. The same grace period now pads the shutdown contexts of `mysqlctl`, `mysqlctld` and `vtbackup`, which moves `mysqlctld`'s derived `--onterm-timeout` default from `5m10s` to `5m30s`.

In addition, when `mysqladmin` gives up waiting for mysqld to stop, the shutdown is no longer failed immediately: the `SHUTDOWN` command has already been delivered at that point, so Vitess keeps waiting on the pid/socket files until the caller's deadline expires (or for a 30 second grace period, when the caller has no deadline). Slow-but-clean shutdowns, such as upgrade-safe backups running with `innodb_fast_shutdown=0` on large databases, previously failed with `Aborted waiting on pid file` even though mysqld was stopping normally.

#### <a id="backup-lz4-v4"/>lz4 engine: library upgrade and `--compression-level` mapping</a>

The `lz4` compression engine now uses the `pierrec/lz4/v4` library instead of `pierrec/lz4` v2. The frame format is unchanged, so backups written by older Vitess versions remain restorable and backups written by this version are restorable by older versions.

The upgrade changes how `--compression-level` is interpreted for the lz4 engine. Values `0` and `1`, including the default of `1`, select the fast compressor. Values `2` through `9` now select lz4's named hash-chain levels (`Level2` through `Level9`) instead of using the raw value as the hash-chain search depth, so higher values produce a better ratio at more CPU cost. Values above `9` and negative values, which previously requested an unlimited search, select `Level9`. Other compression engines are not affected.

See [#20778](https://github.com/vitessio/vitess/pull/20778) for details.

#### <a id="vtbackup-errant-gtid-checks"/>`vtbackup` can refuse backups with errant GTIDs</a>

The new `--enable-errant-gtid-checks` flag makes `vtbackup` fail a run, without completing a backup, when a position has errant GTIDs: GTIDs that the shard primary doesn't have, under any server UUID but the primary's own. A replica restored from a backup that has them fails with `Errant GTID detected`, and without the checks every `vtbackup` run restores such a backup and carries the errant GTIDs into the next one. With the flag, `vtbackup` checks three times:

- **The restored backup**, or the data cloned with `--restore-with-clone`, before catching up.
- **The data to back up**, before the upload. Errant GTIDs here come from a reparent that lost transactions `vtbackup` had already applied, or from `--init-backup-sql-queries` running binlogged statements such as `ANALYZE TABLE`, `OPTIMIZE TABLE` or `FLUSH TABLES`.
- **The new backup**, just before its `MANIFEST` is written. If an emergency reparent during the upload loses transactions that the backup holds, the backup is aborted instead of left for restores to reject.

The error names where the errant GTIDs came from and how to repair them. Before the upload, and again before writing the `MANIFEST`, `vtbackup` also waits while the primary hasn't committed GTIDs under its own UUID that `vtbackup` already applied, as when the primary waits for semi-sync acknowledgements, and then checks them against whichever primary the shard has.

Before turning the flag on:
- If the shard's newest backup already has errant GTIDs, every run fails. `vtbackup` restores the newest backup, so take a new backup of a healthy replica with `vtctldclient Backup`, and then remove the backups that hold the errant GTIDs.
- Init SQL that runs binlogged statements fails the run. Use the statements' `NO_WRITE_TO_BINLOG` or `LOCAL` forms, or start the queries with `SET sql_log_bin = 0`.
- The checks wait for a missing or unreachable primary, an unreachable topo server, for the primary to commit GTIDs that `vtbackup` already applied, and, after a reparent during the upload, for the new primary. Like the existing wait for the primary's position, these waits are bounded only by the job's deadline, if it has one. While the checks of the restored data and of the data to back up run, the `Phase` metric reports the `VerifyErrantGTIDs` phase; the check before the `MANIFEST` runs within `TakeNewBackup`.
- MariaDB and other non-MySQL56 flavors are not checked, as on tablets.

See [#20677](https://github.com/vitessio/vitess/issues/20677) and [#20678](https://github.com/vitessio/vitess/issues/20678).

#### <a id="vtbackup-stop-at-committed-position"/>`vtbackup` stops catching up at the primary's committed position</a>

On MySQL 8.4 and later, and on MySQL 8.0 with `replica_parallel_workers` set to 0 or 1, `vtbackup` no longer applies binlogged transactions that are still waiting for their semi-sync acknowledgement. An emergency reparent during or after the run can lose such transactions, and a backup that held them would then have errant GTIDs: every replica restored from it, or from a later backup built on it, would fail with `Errant GTID detected`.

It stops catch-up at the primary's committed position, which, with semi-sync's default `AFTER_SYNC` wait point, doesn't include them yet. MySQL 8.0 runs a parallel applier on a single thread until it reaches a stop position, so with more workers (the default is 4 from 8.0.27), `vtbackup` catches up as before, as it does on other versions and MariaDB.

When `vtbackup` stops at the committed position:
- At startup, it waits while it can't read the shard primary or that tablet's record doesn't say `PRIMARY`, but a shard with no primary still fails the run at once. As with the existing wait for an unreachable primary, only the job's deadline, if it has one, bounds this wait.
- If replication breaks, it restarts replication only from a primary whose `vttablet` answers and whose tablet record says `PRIMARY`. As before, the run fails once replication has stayed stopped for 60 seconds.

With `--enable-errant-gtid-checks`, whether or not catch-up stops at the committed position, a restart after replication breaks also needs such a primary, and `vtbackup` first checks the data caught up so far for errant GTIDs, failing the run if it finds any.

See [#20676](https://github.com/vitessio/vitess/issues/20676) and [#20679](https://github.com/vitessio/vitess/issues/20679).

#### <a id="backup-shard-tablet-types"/>`BackupShard` can choose the tablet type to back up from</a>

`BackupShard` picks whichever of the shard's `REPLICA`, `RDONLY` and `SPARE` tablets has the lowest replication lag, ignoring the type. A new `--tablet-types` flag, and the matching `tablet_types` field on `BackupShardRequest`, turn that into an ordered preference: the first listed type with a usable tablet wins, and the lowest lag decides within a type. When the flag is unset, the tablet with the lowest lag among `REPLICA`, `RDONLY` and `SPARE` is used, as before.

Passing `--tablet-types=rdonly,replica` prioritises backups from an `RDONLY` tablet and falls back to a `REPLICA` if no `RDONLY` tablet can serve one, which keeps backup load off the tablets serving replica reads.

`primary` cannot be listed. `--allow-primary` keeps its meaning: when no tablet of the listed types can take the backup, it is taken on the primary.

| flags | result |
|---|---|
| `--tablet-types=rdonly,replica` | an `RDONLY` tablet, falling back to a `REPLICA` when none can serve the backup |
| `--tablet-types=rdonly` | an `RDONLY` tablet only, with no fallback |
| `--tablet-types=rdonly --allow-primary` | an `RDONLY` tablet, falling back to the primary when none can serve the backup |
| `--tablet-types=rdonly,primary` | rejected: `primary` cannot be listed, use `--allow-primary` |
| unset | unchanged, including the existing fallback to the primary under `--allow-primary` |

`--tablet-types` needs a v25 `vtctld`. An older `vtctld` ignores the field and uses the lowest-lag tablet of any of those types, so `--tablet-types=rdonly` against it can back up from a `REPLICA`. Upgrade `vtctld` before relying on the flag.

### <a id="minor-changes-vtadmin"/>VTAdmin</a>

#### <a id="vtadmin-updated-node"/>vtadmin-web updated to node v24.21.0 (LTS)</a>

Building `vtadmin-web` now requires node v24.15.0 or newer on the 24 line, or v26 and above, with npm v11.12.1 or newer, up from node v22.13.0 and npm v10.9.2; node 22 is no longer supported. `package.json` declares exactly that range and `npm ci` enforces it. The vtadmin build script, the CI workflows, and the `vitess/vtadmin` image build with node v24.21.0. The node range is what jsdom 30, a test dependency, supports on those lines. npm 11 is required because `npm ci` on npm 10 fails against the lock file that npm 11 writes. Full details on the node v24.21.0 release can be found at https://nodejs.org/en/blog/release/v24.21.0.

### <a id="minor-changes-general"/>General</a>

#### <a id="build-info-from-vcs"/>Build version metadata now sourced from VCS stamping</a>

The build timestamp is no longer injected via linker flags. Because it changed on every `make build`, it forced every binary to be re-linked even when nothing else changed. Build metadata is now read from the VCS information the Go toolchain stamps into the binary (`runtime/debug.ReadBuildInfo`), which makes the linker flags stable across rebuilds and lets the build cache hit.

User-visible consequences:

- The `build_time` reported by `--version`, exposed via `/debug/vars` (`BuildTimestamp`), and set as a tablet tag (`build_time`) now defaults to the **commit time** of the built revision rather than the wall-clock time of the build.
- Binaries built from a dirty working tree report their Git revision with a `-dirty` suffix.

The `BUILD_GIT_REV`, `BUILD_GIT_BRANCH`, and `BUILD_TIME` environment-variable overrides still work for builds without VCS metadata (e.g. from a release tarball). When `BUILD_TIME` is set, it takes precedence over the commit time.

#### <a id="vttablet-s3-parallel-downloads"/>Parallel S3 downloads during restore</a>

S3 backup restores can now use the AWS SDK v2 transfer manager for parallel downloads. Each file is fetched via concurrent byte-range GETs instead of a single sequential stream, which should reduce restore wall-clock time for large backups.

The feature is opt-in and disabled by default: set `--s3-backup-download-concurrency` to a value greater than 1 to enable parallel downloads. With the default value of 1, the restore path is unchanged (a single `GetObject` call per file, no `HeadObject`, no ranged GETs).

**When enabled (`--s3-backup-download-concurrency` > 1):**

- A `HeadObject` call is issued per file to determine object size before downloading. This includes MANIFEST reads during backup selection, adding one extra round trip per candidate backup.
- Downloads use ranged GETs sized by `--s3-backup-download-part-size` (default 8 MiB) with the configured number of parallel workers per file.
- `AWS:Request:Send` stats are recorded per API call, so with parallel downloads they become per-part rather than per-file. Existing dashboards using this metric will see higher counts.
- Per-file memory is guarded at 1 GiB (SDK buffer + read buffer). Configurations exceeding this fail fast at storage initialization.

**New flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--s3-backup-download-part-size` | `8388608` (8 MiB) | Part size in bytes for parallel S3 downloads. |
| `--s3-backup-download-concurrency` | `1` | Number of parallel goroutines per file download. Set > 1 to enable parallel byte-range GETs. |

**CPU note (when parallel downloads are enabled):** The SDK transfer manager's dispatch loop busy-spins while a download window is in flight, consuming meaningful CPU even when the workload is network-bound. With `--restore-concurrency=4` (the default), up to 4 busy-spinning goroutines (one per file) compete with decompression for CPU. This is upstream SDK behaviour.

See [#20225](https://github.com/vitessio/vitess/pull/20225) for details.

#### <a id="backup-s3-aws-retry-behavior"/>AWS SDK retry changes in S3 backups and restores</a>

Vitess now uses AWS SDK for Go v2 v1.48.0, which makes AWS's Retry Behavior 2.1 the default ([aws/aws-sdk-go-v2#3416](https://github.com/aws/aws-sdk-go-v2/issues/3416)). S3 backups and restores keep the SDK's previous backoff and retry cost for their S3 requests, with or without `--s3-backup-aws-retries`, so they ride out a short S3 or network interruption as before. Some of their retries do change:

- The clients that fetch AWS credentials from STS, SSO or the container credentials endpoint (ECS, EKS Pod Identity) take Retry Behavior 2.1: after a transient error that is not throttling, such as a connection reset or a 500, their first retry waits 25ms on average instead of about 1s.
- S3 requests retry an HTTP 429 response as throttling, even when its error code isn't one that the SDK knows as throttling.
- An S3 request's retry after a timeout takes 5 tokens from the retry bucket instead of 10, like any other retry.

#### <a id="vttls-crl-fail-closed"/>Connections whose certificate revocation cannot be checked against a configured CRL are rejected</a>

The certificate revocation lists configured with `--grpc-crl`, `--mysql-server-ssl-crl`, `--tablet-grpc-crl`, `--vtgate-grpc-crl`, and the other `*-crl` flags are now enforced in every SSL mode and on resumed TLS sessions, see [GHSA-fxqj-c35w-x6rq](https://github.com/vitessio/vitess/security/advisories/GHSA-fxqj-c35w-x6rq). A CRL is held against the peer's verified certificate chain: each certificate of the chain, except the trust anchor it ends at, is looked up in the CRLs signed by its issuer, the next certificate of the chain. In the `preferred` and `required` SSL modes, where the server's certificate chain is otherwise not verified, a client with a CRL now builds that chain to the configured CA, or to the system roots when no CA is configured, and rejects the connection when that chain cannot be built or verified rather than leave the CRL unchecked: for example, a client in `required` mode with a CRL but no CA file, connecting to a server whose certificate a private CA issued; a client with a CRL and the root CA configured, connecting to a server that presents its certificate without the intermediate CA that issued it; or a client with a CRL connecting to a server whose certificate has expired or is not valid for server authentication, which those modes accept without a CRL. To keep such connections working, configure the CA that the server's chain leads to, have the server present its whole chain and a valid certificate, or drop the CRL.

Along with that:

- A peer passes when any of its verified chains holds no revoked certificate, as verification itself accepts the peer on any valid chain; every chain used to have to be clean. An intermediate CA cross-signed by two roots and revoked by one of them, as during a CA rollover, still carries the peer through the other root.
- A trust anchor, that is, a CA certificate in the CA file that a chain ends at, is trusted as configured and not checked against a CRL of its own issuer, unless that issuer is in the CA file as well and its CRL lists the anchor, or the anchor was issued, through CA certificates in the CA file, under one so listed: every chain that ends at such an anchor is then rejected, whether or not the peer presents it, and a warning names the CA certificate when the configuration is built. An intermediate CA configured without its root is not checked against the root's CRL.
- When a CRL file holds several complete CRLs from one issuer, only the newest applies, as a complete CRL supersedes the ones issued before it; they used to be combined.
- A CRL only applies when the certificate of its issuer in the chain validates it. A CA that signs its CRLs with a separate certificate under the same name is therefore not supported.
- A gRPC client with a CRL configured (`--tablet-grpc-crl`, `--vtgate-grpc-crl`, `--vtctld-grpc-crl`, and the other `*-grpc-crl` flags) but neither a client certificate nor a CA now connects with TLS, verifying the server against the system roots, rather than in plaintext with the CRL silently ignored. Configure the CA along with the CRL, or drop the CRL.

Several configurations that used to connect with the CRL silently ignored are now refused when the TLS configuration is built, at startup, since the CRL cannot be applied as configured:

- A server-side CRL (`--grpc-crl`, `--mysql-server-ssl-crl`) without the matching CA (`--grpc-ca`, `--mysql-server-ssl-ca`): without a CA no client certificate is requested, so the CRL could not apply. Configure the CA, or drop the CRL.
- A server-side CRL (`--grpc-crl`, `--mysql-server-ssl-crl`) without the matching certificate and key (`--grpc-cert` and `--grpc-key`, `--mysql-server-ssl-cert` and `--mysql-server-ssl-key`): the server is then not configured for TLS at all, so the CRL could not apply; the gRPC server used to start in plaintext, and the MySQL server without TLS, with the CRL silently ignored. Configure the certificate and the key along with the CA, or drop the CRL.
- A `*-crl` file that holds no CRL. Point the flag at a file with at least one `X509 CRL` block, or drop the flag.
- A CRL that the certificate of its issuer in the CA file does not validate: one whose signature does not verify against that certificate, or one signed by the key of a CA certificate that is not allowed to sign CRLs, that is, without the `cRLSign` key usage. Re-issue the CRL, or the CA certificate with `cRLSign`. When such an issuer is only found in a peer's chain, as an intermediate CA the peer presents, that peer's connections are rejected instead. A CRL whose authority key identifier names another key than the CA certificate's, as the CRL of a re-keyed CA's predecessor does, is not held against that CA's certificates; one that names another key while the certificate's key signed it is refused, since it would otherwise be passed over. Re-issue such a CRL with the certificate's subject key identifier as its authority key identifier.
- A CRL signed with an algorithm that is not supported.
- A CRL signed by a CA certificate in the CA file whose issuer name is encoded differently from that certificate's subject, as a CRL written by another tool than the CA's can be: the names are matched byte for byte, so the CRL would not be applied. Re-issue the CRL with the certificate's subject as its issuer.
- A delta CRL, an indirect CRL, or a CRL that its issuing distribution point limits to end-entity certificates, to CA certificates, to attribute certificates, or to some revocation reasons: only complete CRLs are supported. A CRL that names its distribution point without limiting itself otherwise is accepted, and every such partition of an issuer's CRL is applied.
- A CRL that carries a critical extension other than the issuing distribution point, on the list or on an entry.
- A CRL whose `thisUpdate` lies more than five minutes in the future, so that a CRL staged ahead of time cannot supersede the current one. Provide the current CRL, and check the clocks.

#### <a id="grpc-optional-tls-connections"/>Optional gRPC TLS: connections are counted by transport</a>

A gRPC server started with `--grpc-enable-optional-tls` now reports its connections by transport, `tls` or `plaintext`, in two new stats: `GrpcOptionalTlsOpenConnections`, the connections currently open, and `GrpcOptionalTlsConnections`, the connections handshaken so far. Optional TLS serves plain-text connections unauthenticated so that clients can be moved to TLS one at a time, including when `--grpc-ca` is set, whose client certificate check only applies to the TLS connections. The stats are the evidence to check before dropping `--grpc-enable-optional-tls`: the first shows whether a plain-text client is connected right now, which matters because gRPC connections are long-lived and a client that connected long ago does not handshake again, and the second whether any has connected lately. Neither shows a client that is offline or connects only now and then, so they support the decision rather than prove it. A server that has both flags also says so in its startup warning now.

See [#21161](https://github.com/vitessio/vitess/issues/21161) for details.

#### <a id="grpc-orca-qps"/>ORCA metrics now report QPS and EPS</a>

With `--grpc-enable-orca-metrics`, gRPC servers now report QPS and EPS in their ORCA load reports, alongside CPU and memory utilization. QPS is the rate of gRPC messages sent plus failed calls: one per unary response or stream message, and one per call that fails, so long-lived streams such as `VStream` keep counting while they send. EPS is the rate of calls whose gRPC handler returns an error; query errors that VTGate returns inside a successful response, as `Execute` does, are not counted. Health checks and ORCA reports are not counted.

Clients using gRPC's standard `weighted_round_robin` policy with `enableOobLoadReport: true` ignore reports without QPS, so they previously fell back to plain round robin. After upgrading a server that has `--grpc-enable-orca-metrics` set, those clients switch to weighted routing with no configuration change. The policy weighs each server by its QPS, CPU utilization, and error rate.

#### <a id="sqlparser-mysql-space-set"/>Statements are trimmed of MySQL's space characters only</a>

VTGate and VTTablet trim whitespace from the start and end of a statement before they parse it. They used to trim every Unicode space character, including the no-break space (U+00A0), which MySQL does not treat as a space. They now trim only the characters MySQL treats as spaces: space, tab, line feed, vertical tab, form feed and carriage return. A statement that starts or ends with any other space character is now rejected with a syntax error, as MySQL rejects it, where Vitess used to remove the character and run the statement. Clients that send such characters must remove them before upgrading.

#### <a id="sqlparser-charset-name-quoting"/>Charset and collation names are quoted when regenerated</a>

A charset, collation, engine, tablespace or full-text parser name is now decoded when parsed, and written back as a single token when Vitess regenerates the statement: bare when it is a known charset, collation, engine, index type or parser name, back-quoted otherwise.

User-visible consequences:

- **A quoted name is normalized.** `COLLATE 'utf8_bin'` regenerates as `COLLATE utf8_bin` — the quoted and unquoted spellings mean the same name, and the decoded form is what is stored. Anything comparing the printed form of these statements byte for byte sees the new spelling.
- **Only known names stay bare.** A charset or collation name of any MySQL or MariaDB version, a known storage engine such as `InnoDB` or `memory`, the `BTREE`, `HASH` and `RTREE` index types, the `ngram` and `mecab` parsers, and the `innodb_system` and `innodb_file_per_table` tablespaces are written back as they were spelled. Any other name is back-quoted: `TABLESPACE ts` regenerates as ``TABLESPACE `ts` ``, and so does an engine Vitess does not know or a keyword used as a name. `WITH PARSER` accepts only a plain identifier, so a known name that is a keyword is quoted there: ``WITH PARSER `memory` `` keeps its quoting where `ENGINE memory` does not. `binary` is still bare where the grammar has a `BINARY` alternative, except directly before the `BINARY` attribute: `CHARACTER SET 'binary' BINARY` regenerates as ``CHARACTER SET `binary` BINARY``.
- **`COLLATE binary` in an expression is quoted.** `expr COLLATE binary` regenerates as ``expr COLLATE `binary` ``, because MySQL's expression `COLLATE` only accepts `binary` quoted. Column, table and database `COLLATE binary` and `CHARACTER SET binary` stay bare.
- **An empty charset, collation, engine or partition tablespace name is rejected.** `CHARACTER SET ''` and `COLLATE ''` on a column, a table, `ALTER TABLE ... CONVERT TO`, `CAST`/`CONVERT`, `CONVERT ... USING`, `CHAR ... USING`, `SELECT ... INTO OUTFILE` and an expression, `ENGINE ''` on a table or a partition, and a partition's `TABLESPACE ''` no longer parse. An empty name in these positions is indistinguishable from the clause being absent, so it would previously have been dropped or mangled and a statement MySQL rejects could have become a valid, different one. Non-DDL statements get the error directly; DDL falls back to a partial parse, so the client's own text is forwarded and MySQL rejects it. `SET NAMES ... COLLATE ''` and `SET CHARACTER SET ... COLLATE ''`, which used to parse and discard the collation, are now parse errors too; MySQL rejects both. `CREATE`/`ALTER DATABASE ... CHARACTER SET ''` and `COLLATE ''` are unchanged: they still parse and are written back as `''`.
- **`ENCRYPTION` requires a quoted value.** `CREATE`/`ALTER DATABASE ... ENCRYPTION N` no longer fully parses, matching MySQL, which only accepts `'Y'` or `'N'` as a quoted string. Such a statement now falls back to a partial parse rather than being regenerated into a spelling MySQL would refuse.
