# Changelog of Vitess v23.0.9

### Bug fixes 
#### Authn/z
 * [release-23.0] servenv: authorize mTLS clients on the verified leaf certificate only (#22234) [#22236](https://github.com/vitessio/vitess/pull/22236) 
#### Backup and Restore
 * [release-23.0] mysqlctl: log a placeholder instead of the operator's flags in the mysqlsh and xbstream command lines (#21994) [#22060](https://github.com/vitessio/vitess/pull/22060) 
#### Cluster management
 * [release-23.0] vtctld: judge aliased GetTablets primaries against their own shard (#22114) [#22115](https://github.com/vitessio/vitess/pull/22115)
 * [release-23.0] vtctld: judge stale primaries in GetTablets when the current primary may not be fetched (#22134) [#22146](https://github.com/vitessio/vitess/pull/22146) 
#### Documentation
 * [release-23.0] ERS: only go on without the primary when stopping replication (#21658) [#21671](https://github.com/vitessio/vitess/pull/21671) 
#### Query Serving
 * [release-23.0] sqlparser: keep trailing comments before a statement terminator (#21550) [#21718](https://github.com/vitessio/vitess/pull/21718)
 * [release-23.0] vtgate: stop routing to replicas whose lag grows slowly past the high lag threshold (#21882) [#21923](https://github.com/vitessio/vitess/pull/21923)
 * [release-23.0] Apply sql_select_limit to the UNION statement, not to each UNION branch #21234 (#21235) [#21944](https://github.com/vitessio/vitess/pull/21944)
 * [release-23.0] vtgate: stop buffering when a primary recovers without a reparent (#22091) [#22111](https://github.com/vitessio/vitess/pull/22111)
 * [release-23.0] mysql: don't use a read packet after recycling it (#22247) [#22249](https://github.com/vitessio/vitess/pull/22249) 
#### Schema Tracker
 * [release-23.0] VReplication: reload the schema at a DDL only once MySQL has committed it (#21887) [#22142](https://github.com/vitessio/vitess/pull/22142) 
#### Topology
 * [release-23.0] topo: make `TryLock` fail fast instead of check-then-lock (#21590) [#21870](https://github.com/vitessio/vitess/pull/21870)
 * [release-23.0] topo: honor ctx in consultopo KV calls, drop closed cell conns, fix read-only races (#21687) [#22071](https://github.com/vitessio/vitess/pull/22071) 
#### VDiff
 * [release-23.0] vtctl,wrangler,vdiff: do not interpret schema-derived text as a template or format (#22240) [#22242](https://github.com/vitessio/vitess/pull/22242)
 * [release-23.0] vdiff: escape the identifiers in the --update-table-stats ANALYZE TABLE (#22243) [#22245](https://github.com/vitessio/vitess/pull/22245) 
#### VReplication
 * [release-23.0] VReplication: cancel the switch when reading the source positions fails (#21531) [#21591](https://github.com/vitessio/vitess/pull/21591)
 * [release-23.0] VReplication: refresh shards concurrently before switching traffic (#21607) [#21644](https://github.com/vitessio/vitess/pull/21644)
 * [release-23.0] VReplication: refresh target shards concurrently when switching reads (#21663) [#21702](https://github.com/vitessio/vitess/pull/21702)
 * [release-23.0] vtctld: act once on each shard when a request repeats one (#21814) [#21820](https://github.com/vitessio/vitess/pull/21820)
 * [release-23.0] VReplication: fix qualified sequence VSchema registration in MoveTables (#21834) [#21875](https://github.com/vitessio/vitess/pull/21875)
 * [release-23.0] VReplication: match sequence VSchema names as VTGate does when switching traffic (#21891) [#21902](https://github.com/vitessio/vitess/pull/21902)
 * [release-23.0] VReplication: read the workflow state under the lock in WorkflowDelete (#21938) [#21963](https://github.com/vitessio/vitess/pull/21963)
 * [release-23.0] vdiff: escape the snapshot position in the stop_pos UPDATE (#22250) [#22252](https://github.com/vitessio/vitess/pull/22252) 
#### VTAdmin
 * [release-23.0] vtadmin: don't crash on gRPC calls with a cluster header (#21905) [#21989](https://github.com/vitessio/vitess/pull/21989) 
#### VTGate
 * [release-23.0] vtgate: fix None routing handling when merging unions (#20629) [#20940](https://github.com/vitessio/vitess/pull/20940)
 * [release-23.0] evalengine: remove every repeated remstr in TRIM (#21237) [#21490](https://github.com/vitessio/vitess/pull/21490)
 * [release-23.0] vtgate: support row comparisons with subqueries that can't be merged (#21634) [#21704](https://github.com/vitessio/vitess/pull/21704)
 * [release-23.0] evalengine, mysql/json: fix JSON equality in compiled and interpreted paths (#21205) [#21822](https://github.com/vitessio/vitess/pull/21822)
 * [release-23.0] vtgate: preserve IN value lists in complex aggregate projections (#20632) [#21844](https://github.com/vitessio/vitess/pull/21844)
 * [release-23.0] vtgate: stop racing SafeSession.LastInsertId from parallel streams (#21639) [#21946](https://github.com/vitessio/vitess/pull/21946)
 * [release-23.0] evalengine: report the result types of ROUND, TRUNCATE and CRC32 (#22000) [#22128](https://github.com/vitessio/vitess/pull/22128)
 * [release-23.0] sql_mode: judge unquoted mode names as constants at vtgate and vttablet (#21025) [#22138](https://github.com/vitessio/vitess/pull/22138) 
#### VTTablet
 * [release-23.0] tabletserver: update the sequence cache only after the refill commits (#21375) [#21417](https://github.com/vitessio/vitess/pull/21417)
 * [release-23.0] connpool: buffer the exec and stream result channels so cancelled transactional statements do not leak goroutines [#21726](https://github.com/vitessio/vitess/pull/21726)
 * [release-23.0] VReplication: encode config override keys and values in workflow updates (#21829) [#21831](https://github.com/vitessio/vitess/pull/21831)
 * [release-23.0] VTTablet: omit connection-setting values from validation errors (#21529) [#21849](https://github.com/vitessio/vitess/pull/21849)
 * [release-23.0] tabletmanager: stop background goroutines when Start fails (#21052) [#21928](https://github.com/vitessio/vitess/pull/21928)
 * [release-23.0] tabletserver: check tables named by MERGE UNION and EXCHANGE PARTITION (#22237) [#22239](https://github.com/vitessio/vitess/pull/22239) 
#### schema management
 * [release-23.0] fix(schemadiff): reject tables with multiple AUTO_INCREMENT columns (#21690) [#21991](https://github.com/vitessio/vitess/pull/21991) 
#### vtctldclient
 * [release-23.0] vtctldclient: register the gRPC tabletconn dialer for --server=internal (#21661) [#21674](https://github.com/vitessio/vitess/pull/21674)
 * [release-23.0] fix: honor --shards on vtctldclient Workflow update (#21771) [#21797](https://github.com/vitessio/vitess/pull/21797)
 * [release-23.0] zk2topo: restrict znode ACLs to the authenticated identity (#22231) [#22233](https://github.com/vitessio/vitess/pull/22233)
### CI/Build 
#### Build/CI
 * [release-23.0] ci: export the bootstrap BuildKit cache from one job on main and release branches only (#21009) [#21582](https://github.com/vitessio/vitess/pull/21582)
 * [release-23.0] ci: upload release packages with the gh CLI (#21565) [#21588](https://github.com/vitessio/vitess/pull/21588)
 * [release-23.0] ci: compile the e2e tests with the same flags as make build (#21603) [#21608](https://github.com/vitessio/vitess/pull/21608)
 * [release-23.0] ci: build the Go module and build caches in a dedicated warm workflow (#21614) [#21650](https://github.com/vitessio/vitess/pull/21650)
 * [release-23.0] ci: stop PR runs from saving Go caches, split module and build caches (#20646) [#21659](https://github.com/vitessio/vitess/pull/21659)
 * [release-23.0] ci: run each upgrade/downgrade version mix in its own job (#21642) [#21680](https://github.com/vitessio/vitess/pull/21680)
 * [release-23.0] test: pass vtbackup the flag names its version accepts [#21706](https://github.com/vitessio/vitess/pull/21706)
 * [release-23.0] ci: use the shared setup-go action in the remaining workflows (#20694) [#21716](https://github.com/vitessio/vitess/pull/21716)
 * [release-23.0] CI: point apt at a responsive Ubuntu archive server (#21724) [#21731](https://github.com/vitessio/vitess/pull/21731)
 * [release-23.0] CI: run on CNCF runners in every vitessio repository (#21755) [#21757](https://github.com/vitessio/vitess/pull/21757)
 * [release-23.0] CI: take lightweight jobs off CNCF VMs, and vitess-security off GitHub-hosted runners (#21788) [#21800](https://github.com/vitessio/vitess/pull/21800)
 * [release-23.0] CI: remove the semi-sync upgrade/downgrade workflow [#21808](https://github.com/vitessio/vitess/pull/21808)
 * [release-23.0] CI: skip the docker lite build check when no image input changed (#21812) [#21815](https://github.com/vitessio/vitess/pull/21815)
 * [release-23.0] CI: add GitHub Actions workflow lockfile (#21806) [#21817](https://github.com/vitessio/vitess/pull/21817)
 * [release-23.0] ci: bump Maven to 3.9.16 and cache the verified tool downloads (#21886) [#21910](https://github.com/vitessio/vitess/pull/21910)
 * [release-23.0] CI: read credentials from environments and sign in to Docker Hub through OIDC (#22175) [#22195](https://github.com/vitessio/vitess/pull/22195)
 * [release-23.0] CI: remove the GITHUB_TOKEN auto-approval of vitess-bot pull requests [#22199](https://github.com/vitessio/vitess/pull/22199) 
#### Cluster management
 * [release-23.0] test: don't hang `TestErrorsInTransaction` when an assertion fails [#21825](https://github.com/vitessio/vitess/pull/21825) 
#### Docker
 * [release-23.0] docker/bootstrap: build every image from one multi-stage Dockerfile (#21596) [#21714](https://github.com/vitessio/vitess/pull/21714)
 * [release-23.0] CI: share the Go and Maven caches between docker_ci test containers (#21721) [#21889](https://github.com/vitessio/vitess/pull/21889)
 * [release-23.0] docker: install MySQL 8.4.13.1 in the MySQL 8.4 images (#22154) [#22180](https://github.com/vitessio/vitess/pull/22180) 
#### Examples
 * [release-23.0] examples/backups: retry removing a tablet directory in upgrade_cluster.sh (#21805) [#21921](https://github.com/vitessio/vitess/pull/21921) 
#### General
 * [release-23.0] Bump GitHub Actions to the versions on main [#21577](https://github.com/vitessio/vitess/pull/21577) 
#### VTGate
 * [release-23.0] vtgate: fix goroutine leak on failure in buffering tests (#19944) [#21696](https://github.com/vitessio/vitess/pull/21696)
 * [release-23.0] engine: stop the TestMirror fast and slow target subtests racing the clock (#21908) [#21913](https://github.com/vitessio/vitess/pull/21913) 
#### VTTablet
 * [release-23.0] vstreamer: restore test globals even when newEngine fails (#19945) [#21698](https://github.com/vitessio/vitess/pull/21698)
 * [release-23.0] vstreamer: keep the test engine when a replacement fails to start, and log why mysqld did not come up (#21909) [#21915](https://github.com/vitessio/vitess/pull/21915)
### Dependencies 
#### Docker
 * [release-23.0] docker: refresh the pinned Debian base image digests [#21786](https://github.com/vitessio/vitess/pull/21786) 
#### Java
 * [release-23.0] Bump Netty and Log4j to versions without known vulnerabilities [#21580](https://github.com/vitessio/vitess/pull/21580)
 * [release-23.0] Bump Guava to 33.8.0-jre [#22218](https://github.com/vitessio/vitess/pull/22218) 
#### Throttler
 * [release-23.0] Bump Go dependencies with known vulnerabilities [#21571](https://github.com/vitessio/vitess/pull/21571) 
#### VTAdmin
 * [release-23.0] build(deps): bump fast-uri from 3.1.2 to 3.1.9 in /web/vtadmin (#21759) [#21767](https://github.com/vitessio/vitess/pull/21767)
 * [release-23.0] Bump VTAdmin npm dependencies with known vulnerabilities [#21784](https://github.com/vitessio/vitess/pull/21784)
 * [release-23.0] build(deps): bump decode-uri-component from 0.2.2 to 0.5.1 in /web/vtadmin (#21811) [#21813](https://github.com/vitessio/vitess/pull/21813) 
#### VTGate
 * [release-23.0] Upgrade Go to 1.26.11 and bump dependencies with known vulnerabilities [#22216](https://github.com/vitessio/vitess/pull/22216)
### Enhancement 
#### Build/CI
 * [release-23.0] CI: diff paths-filter against the base of the pull request's merge commit (#21445) [#21503](https://github.com/vitessio/vitess/pull/21503) 
#### VTGate
 * [release-23.0] Refer to flags by their dashed names in help and error text (#21339) [#21355](https://github.com/vitessio/vitess/pull/21355)
### Internal Cleanup 
#### Docker
 * [release-23.0] docker: use `ENV key=value` in the remaining Dockerfiles (#21569) [#21586](https://github.com/vitessio/vitess/pull/21586)
### Performance 
#### VTTablet
 * [release-23.0] vreplication: recheck WaitForPos after 100ms, backing off to 1s (#21630) [#21652](https://github.com/vitessio/vitess/pull/21652)
### Release 
#### Documentation
 * [release-23.0] java: fix Maven Central publishing with Maven 3.10 (#21570) [#21575](https://github.com/vitessio/vitess/pull/21575) 
#### General
 * [release-23.0] Bump to `v23.0.9-SNAPSHOT` after the `v23.0.8` release [#21564](https://github.com/vitessio/vitess/pull/21564)
### Security 
#### Docker
 * [release-23.0] docker: stop overwriting the lite CA bundle with the Go builder's copy (#21842) [#21846](https://github.com/vitessio/vitess/pull/21846)
### Testing 
#### Build/CI
 * [release-23.0] test: kill processes instead of shutting them down in e2e teardown (#21598) [#21604](https://github.com/vitessio/vitess/pull/21604)
 * [release-23.0] test: remove dead waits from the vstream e2e tests (#21619) [#21621](https://github.com/vitessio/vitess/pull/21621)
 * [release-23.0] test: remove dead waits from the reparent e2e tests (#21623) [#21646](https://github.com/vitessio/vitess/pull/21646)
 * [release-23.0] test: deflake the foreign key stress test (#20777) [#21699](https://github.com/vitessio/vitess/pull/21699) 
#### Query Serving
 * [release-23.0] go/mysql: close the client in TestErrorCodes [#22155](https://github.com/vitessio/vitess/pull/22155) 
#### VDiff
 * [release-23.0] test: fix the flaky VDiff waits in the vreplication e2e tests (#21835) [#21839](https://github.com/vitessio/vitess/pull/21839) 
#### VTOrc
 * [release-23.0] vtorc e2e: disable semi-sync before instance cleanup to avoid a deadlock (#20805) [#21917](https://github.com/vitessio/vitess/pull/21917) 
#### VTTablet
 * [release-23.0] onlineddl: shorten the test suite's post-cut-over position wait (#21629) [#21653](https://github.com/vitessio/vitess/pull/21653)

