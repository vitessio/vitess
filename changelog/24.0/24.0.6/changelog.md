# Changelog of Vitess v24.0.6

### Bug fixes 
#### Authn/z
 * [release-24.0] servenv: authorize mTLS clients on the verified leaf certificate only (#22234) [#22235](https://github.com/vitessio/vitess/pull/22235) 
#### Backup and Restore
 * [release-24.0] mysqlctl: log a placeholder instead of the operator's flags in the mysqlsh and xbstream command lines (#21994) [#22061](https://github.com/vitessio/vitess/pull/22061) 
#### Cluster management
 * [release-24.0] vtctld: judge aliased GetTablets primaries against their own shard (#22114) [#22116](https://github.com/vitessio/vitess/pull/22116)
 * [release-24.0] vtctld: judge stale primaries in GetTablets when the current primary may not be fetched (#22134) [#22147](https://github.com/vitessio/vitess/pull/22147) 
#### Docker
 * [release-24.0] Update libperconaserverclient22 to libperconaserverclient24 (#22096) [#22214](https://github.com/vitessio/vitess/pull/22214) 
#### Documentation
 * [release-24.0] ERS: only go on without the primary when stopping replication (#21658) [#21672](https://github.com/vitessio/vitess/pull/21672) 
#### Query Serving
 * [release-24.0] sqlparser: keep trailing comments before a statement terminator (#21550) [#21719](https://github.com/vitessio/vitess/pull/21719)
 * [release-24.0] vtgate: stop routing to replicas whose lag grows slowly past the high lag threshold (#21882) [#21924](https://github.com/vitessio/vitess/pull/21924)
 * [release-24.0] Apply sql_select_limit to the UNION statement, not to each UNION branch #21234 (#21235) [#21945](https://github.com/vitessio/vitess/pull/21945)
 * [release-24.0] vtgate: stop buffering when a primary recovers without a reparent (#22091) [#22112](https://github.com/vitessio/vitess/pull/22112)
 * [release-24.0] mysql: don't use a read packet after recycling it (#22247) [#22248](https://github.com/vitessio/vitess/pull/22248) 
#### Schema Tracker
 * [release-24.0] VReplication: reload the schema at a DDL only once MySQL has committed it (#21887) [#22143](https://github.com/vitessio/vitess/pull/22143) 
#### Topology
 * [release-24.0] topo: make `TryLock` fail fast instead of check-then-lock (#21590) [#21871](https://github.com/vitessio/vitess/pull/21871)
 * [release-24.0] topo: honor ctx in consultopo KV calls, drop closed cell conns, fix read-only races (#21687) [#22072](https://github.com/vitessio/vitess/pull/22072) 
#### VDiff
 * [release-24.0] vtctl,wrangler,vdiff: do not interpret schema-derived text as a template or format (#22240) [#22241](https://github.com/vitessio/vitess/pull/22241)
 * [release-24.0] vdiff: escape the identifiers in the --update-table-stats ANALYZE TABLE (#22243) [#22244](https://github.com/vitessio/vitess/pull/22244) 
#### VReplication
 * [release-24.0] VReplication: cancel the switch when reading the source positions fails (#21531) [#21592](https://github.com/vitessio/vitess/pull/21592)
 * [release-24.0] VReplication: refresh shards concurrently before switching traffic (#21607) [#21645](https://github.com/vitessio/vitess/pull/21645)
 * [release-24.0] VReplication: refresh target shards concurrently when switching reads (#21663) [#21703](https://github.com/vitessio/vitess/pull/21703)
 * [release-24.0] vtctld: act once on each shard when a request repeats one (#21814) [#21821](https://github.com/vitessio/vitess/pull/21821)
 * [release-24.0] VReplication: fix qualified sequence VSchema registration in MoveTables (#21834) [#21876](https://github.com/vitessio/vitess/pull/21876)
 * [release-24.0] VReplication: match sequence VSchema names as VTGate does when switching traffic (#21891) [#21903](https://github.com/vitessio/vitess/pull/21903)
 * [release-24.0] VReplication: read the workflow state under the lock in WorkflowDelete (#21938) [#21964](https://github.com/vitessio/vitess/pull/21964)
 * [release-24.0] vdiff: escape the snapshot position in the stop_pos UPDATE (#22250) [#22251](https://github.com/vitessio/vitess/pull/22251) 
#### VTAdmin
 * [release-24.0] vtadmin: don't crash on gRPC calls with a cluster header (#21905) [#21990](https://github.com/vitessio/vitess/pull/21990) 
#### VTCombo
 * [release-24.0] Scope schema timestamp comparisons to the current database (#21712) [#22081](https://github.com/vitessio/vitess/pull/22081) 
#### VTGate
 * [release-24.0] vtgate: fix None routing handling when merging unions (#20629) [#20941](https://github.com/vitessio/vitess/pull/20941)
 * [release-24.0] evalengine: remove every repeated remstr in TRIM (#21237) [#21491](https://github.com/vitessio/vitess/pull/21491)
 * [release-24.0] vtgate: support row comparisons with subqueries that can't be merged (#21634) [#21705](https://github.com/vitessio/vitess/pull/21705)
 * [release-24.0] evalengine, mysql/json: fix JSON equality in compiled and interpreted paths (#21205) [#21823](https://github.com/vitessio/vitess/pull/21823)
 * [release-24.0] vtgate: preserve IN value lists in complex aggregate projections (#20632) [#21845](https://github.com/vitessio/vitess/pull/21845)
 * [release-24.0] vtgate: stop racing SafeSession.LastInsertId from parallel streams (#21639) [#21947](https://github.com/vitessio/vitess/pull/21947)
 * [release-24.0] evalengine: report the result types of ROUND, TRUNCATE and CRC32 (#22000) [#22129](https://github.com/vitessio/vitess/pull/22129)
 * [release-24.0] sql_mode: judge unquoted mode names as constants at vtgate and vttablet (#21025) [#22139](https://github.com/vitessio/vitess/pull/22139) 
#### VTOrc
 * [release-24.0] VTOrc: don't repair a replica whose MySQL state VTOrc can no longer read (#21534) [#21574](https://github.com/vitessio/vitess/pull/21574) 
#### VTTablet
 * [release-24.0] tabletserver: update the sequence cache only after the refill commits (#21375) [#21418](https://github.com/vitessio/vitess/pull/21418)
 * [release-24.0] VReplication: encode config override keys and values in workflow updates (#21829) [#21832](https://github.com/vitessio/vitess/pull/21832)
 * [release-24.0] VTTablet: omit connection-setting values from validation errors (#21529) [#21850](https://github.com/vitessio/vitess/pull/21850)
 * [release-24.0] tabletserver: check tables named by MERGE UNION and EXCHANGE PARTITION (#22237) [#22238](https://github.com/vitessio/vitess/pull/22238) 
#### schema management
 * [release-24.0] fix(schemadiff): reject tables with multiple AUTO_INCREMENT columns (#21690) [#21992](https://github.com/vitessio/vitess/pull/21992) 
#### vtctldclient
 * [release-24.0] vtctldclient: register the gRPC tabletconn dialer for --server=internal (#21661) [#21675](https://github.com/vitessio/vitess/pull/21675)
 * [release-24.0] fix: honor --shards on vtctldclient Workflow update (#21771) [#21798](https://github.com/vitessio/vitess/pull/21798)
 * [release-24.0] zk2topo: restrict znode ACLs to the authenticated identity (#22231) [#22232](https://github.com/vitessio/vitess/pull/22232)
### CI/Build 
#### Build/CI
 * [release-24.0] ci: export the bootstrap BuildKit cache from one job on main and release branches only (#21009) [#21583](https://github.com/vitessio/vitess/pull/21583)
 * [release-24.0] ci: upload release packages with the gh CLI (#21565) [#21589](https://github.com/vitessio/vitess/pull/21589)
 * [release-24.0] ci: compile the e2e tests with the same flags as make build (#21603) [#21609](https://github.com/vitessio/vitess/pull/21609)
 * [release-24.0] ci: build the Go module and build caches in a dedicated warm workflow (#21614) [#21651](https://github.com/vitessio/vitess/pull/21651)
 * [release-24.0] ci: stop PR runs from saving Go caches, split module and build caches (#20646) [#21660](https://github.com/vitessio/vitess/pull/21660)
 * [release-24.0] ci: run each upgrade/downgrade version mix in its own job (#21642) [#21681](https://github.com/vitessio/vitess/pull/21681)
 * [release-24.0] ci: use the shared setup-go action in the remaining workflows (#20694) [#21717](https://github.com/vitessio/vitess/pull/21717)
 * [release-24.0] CI: point apt at a responsive Ubuntu archive server (#21724) [#21732](https://github.com/vitessio/vitess/pull/21732)
 * [release-24.0] CI: run on CNCF runners in every vitessio repository (#21755) [#21758](https://github.com/vitessio/vitess/pull/21758)
 * [release-24.0] CI: take lightweight jobs off CNCF VMs, and vitess-security off GitHub-hosted runners (#21788) [#21801](https://github.com/vitessio/vitess/pull/21801)
 * [release-24.0] CI: remove the semi-sync upgrade/downgrade workflow [#21807](https://github.com/vitessio/vitess/pull/21807)
 * [release-24.0] CI: skip the docker lite build check when no image input changed (#21812) [#21816](https://github.com/vitessio/vitess/pull/21816)
 * [release-24.0] CI: add GitHub Actions workflow lockfile (#21806) [#21818](https://github.com/vitessio/vitess/pull/21818)
 * [release-24.0] ci: remove the Copilot code review instructions (#21906) [#21907](https://github.com/vitessio/vitess/pull/21907)
 * [release-24.0] ci: bump ZooKeeper to 3.9.7 and Maven to 3.9.16, and cache the verified tool downloads (#21886) [#21911](https://github.com/vitessio/vitess/pull/21911)
 * [release-24.0] CI: read credentials from environments and sign in to Docker Hub through OIDC (#22175) [#22196](https://github.com/vitessio/vitess/pull/22196)
 * [release-24.0] CI: remove the GITHUB_TOKEN auto-approval of vitess-bot pull requests [#22198](https://github.com/vitessio/vitess/pull/22198) 
#### Cluster management
 * [release-24.0] test: don't hang `TestErrorsInTransaction` when an assertion fails [#21824](https://github.com/vitessio/vitess/pull/21824) 
#### Docker
 * [release-24.0] docker/bootstrap: build every image from one multi-stage Dockerfile (#21596) [#21715](https://github.com/vitessio/vitess/pull/21715)
 * [release-24.0] CI: share the Go and Maven caches between docker_ci test containers (#21721) [#21890](https://github.com/vitessio/vitess/pull/21890)
 * [release-24.0] docker: install MySQL 8.4.13.1 in the MySQL 8.4 images (#22154) [#22181](https://github.com/vitessio/vitess/pull/22181) 
#### Examples
 * [release-24.0] examples/backups: retry removing a tablet directory in upgrade_cluster.sh (#21805) [#21922](https://github.com/vitessio/vitess/pull/21922) 
#### General
 * [release-24.0] Bump GitHub Actions to the versions on main [#21578](https://github.com/vitessio/vitess/pull/21578) 
#### VTGate
 * [release-24.0] vtgate: fix goroutine leak on failure in buffering tests (#19944) [#21697](https://github.com/vitessio/vitess/pull/21697)
 * [release-24.0] engine: stop the TestMirror fast and slow target subtests racing the clock (#21908) [#21914](https://github.com/vitessio/vitess/pull/21914) 
#### VTTablet
 * [release-24.0] vstreamer: restore test globals even when newEngine fails (#19945) [#21700](https://github.com/vitessio/vitess/pull/21700)
 * [release-24.0] vstreamer: keep the test engine when a replacement fails to start, and log why mysqld did not come up (#21909) [#21916](https://github.com/vitessio/vitess/pull/21916)
### Dependencies 
#### Docker
 * [release-24.0] Upgrade the Golang version to `go1.26.10` [#21688](https://github.com/vitessio/vitess/pull/21688)
 * [release-24.0] docker: refresh the pinned Debian base image digests [#21787](https://github.com/vitessio/vitess/pull/21787)
 * [release-24.0] Upgrade the Golang version to `go1.26.11` [#22006](https://github.com/vitessio/vitess/pull/22006) 
#### General
 * [release-24.0] Bump Go dependencies with known vulnerabilities [#21572](https://github.com/vitessio/vitess/pull/21572)
 * [release-24.0] Bump Go dependencies with known vulnerabilities [#22217](https://github.com/vitessio/vitess/pull/22217) 
#### Java
 * [release-24.0] Bump Guava to 33.8.0-jre [#22219](https://github.com/vitessio/vitess/pull/22219) 
#### VTAdmin
 * [release-24.0] build(deps): bump undici from 7.24.7 to 7.30.1 in /web/vtadmin (#21763) [#21766](https://github.com/vitessio/vitess/pull/21766)
 * [release-24.0] build(deps): bump fast-uri from 3.1.2 to 3.1.9 in /web/vtadmin (#21759) [#21768](https://github.com/vitessio/vitess/pull/21768)
 * [release-24.0] Bump VTAdmin npm dependencies with known vulnerabilities [#21785](https://github.com/vitessio/vitess/pull/21785)
### Enhancement 
#### Build/CI
 * [release-24.0] CI: diff paths-filter against the base of the pull request's merge commit (#21445) [#21504](https://github.com/vitessio/vitess/pull/21504) 
#### VTAdmin
 * [release-24.0] vtadmin: catch up with react-query, react-router and headlessui (#21131) [#21152](https://github.com/vitessio/vitess/pull/21152) 
#### VTGate
 * [release-24.0] Refer to flags by their dashed names in help and error text (#21339) [#21356](https://github.com/vitessio/vitess/pull/21356)
### Internal Cleanup 
#### Docker
 * [release-24.0] docker: use `ENV key=value` in the remaining Dockerfiles (#21569) [#21587](https://github.com/vitessio/vitess/pull/21587) 
#### Examples
 * [release-24.0] examples: remove deprecated glog flags from common scripts [#22194](https://github.com/vitessio/vitess/pull/22194)
### Performance 
#### VTTablet
 * [release-24.0] vreplication: recheck WaitForPos after 100ms, backing off to 1s (#21630) [#21654](https://github.com/vitessio/vitess/pull/21654)
### Release 
#### Documentation
 * [release-24.0] java: fix Maven Central publishing with Maven 3.10 (#21570) [#21576](https://github.com/vitessio/vitess/pull/21576) 
#### General
 * [release-24.0] Bump to `v24.0.6-SNAPSHOT` after the `v24.0.5` release [#21568](https://github.com/vitessio/vitess/pull/21568)
 * [release-24.0] Code Freeze for `v24.0.6` [#22254](https://github.com/vitessio/vitess/pull/22254)
### Security 
#### Docker
 * [release-24.0] docker: stop overwriting the lite CA bundle with the Go builder's copy (#21842) [#21847](https://github.com/vitessio/vitess/pull/21847)
### Testing 
#### Build/CI
 * [release-24.0] test: kill processes instead of shutting them down in e2e teardown (#21598) [#21605](https://github.com/vitessio/vitess/pull/21605)
 * [release-24.0] test: remove dead waits from the vstream e2e tests (#21619) [#21622](https://github.com/vitessio/vitess/pull/21622)
 * [release-24.0] test: remove dead waits from the reparent e2e tests (#21623) [#21647](https://github.com/vitessio/vitess/pull/21647)
 * [release-24.0] test: deflake the foreign key stress test (#20777) [#21701](https://github.com/vitessio/vitess/pull/21701) 
#### VDiff
 * [release-24.0] test: fix the flaky VDiff waits in the vreplication e2e tests (#21835) [#21840](https://github.com/vitessio/vitess/pull/21840) 
#### VTOrc
 * [release-24.0] vtorc e2e: disable semi-sync before instance cleanup to avoid a deadlock (#20805) [#21918](https://github.com/vitessio/vitess/pull/21918) 
#### VTTablet
 * [release-24.0] onlineddl: shorten the test suite's post-cut-over position wait (#21629) [#21655](https://github.com/vitessio/vitess/pull/21655)

