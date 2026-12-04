# AGENTS.md - XDCR Tests

## Project Purpose and Scope

XDCR (Cross Data Center Replication) test suite validates Couchbase replication between clusters. Tests cover all major XDCR features including replication topologies, filtering, collections, security, conflict resolution, and performance tuning.

## XDCR Features Covered

| Feature | Test File | Description |
|---------|-----------|-------------|
| **Replication Direction** | `uniXDCR.py`, `biXDCR.py` | Unidirectional and bidirectional replication |
| **Topologies** | `xdcrTopologyTests.py` | Chain, star, ring cluster topologies |
| **Collections** | `collectionsXDCR.py`, `collectionsMappingXDCR.py` | Scope/collection mapping, mirroring mode, migration mode |
| **Filtering** | `filterXDCR.py`, `advFilteringXDCR.py`, `filterDelExpXDCR.py`, `xdcrFilterChangeTests.py`, `testXdcrFilterSkipRestream.py` | Key/regex filtering, deletion/expiration filtering, filter changes; `filterDelExpXDCR.py` also asserts `/settings/replications` payload integrity — no blank key leaked from the internal `filterExpDelType` bitmask, and `filterDeletionsWithExpression`/`filterExpirationsWithExpression` rejected without their base flag (`-p GROUP=settings`) |
| **LWW (Last Writer Wins)** | `lww.py`, `lwwXDCR.py` | Conflict resolution with timestamp-based LWW |
| **CCV (Custom Conflict Resolution)** | `ccvTestXDCR.py` | Custom conflict resolution with mobile import simulation |
| **Conflict Logging** | `conflictLoggingTests.py` | Logging conflicts to specified collections |
| **Compression** | `compressionXDCR.py` | XDCR data compression. `compressionType` only accepts `Auto` or `None` over REST -- goxdcr keeps `Snappy` as an internal-only value and rejects it as user input, so conf rows must never set it |
| **Priority** | `prioritizationXDCR.py` | DCP stream prioritization (High, Medium, Low) |
| **Network Bandwidth** | `nwusageXDCR.py` | Network usage throttling and bandwidth limits |
| **KV Rate Limiting** | `rateLimitXDCR.py` | XDCR against per-bucket KV throttling (8.5, MB-64385; CBQE-8920). XDCR is NOT exempt (MB-70229 Won't Do): source DCP is charged read units on the source bucket, SetWithMeta/GetMeta on the target, and a throttled op blocks rather than erroring. Covers source/target/both throttled, units counted with throttling disabled, backfill vs application reads, toggling mid-replication, free-pool isolation (MB-73910), bidirectional, pause/resume and a long target-throttle soak. Limits are set per cluster with `rl_*` params, not the shared infra's `node_capacity`/`throttle_enabled`/`bucket_throttle_*`, which throttle every cluster alike. Counters come from memcached `stats` per node. The base replaces `items` with the collection density's doc count, so the module reads `items` itself. Needs `b/resources/6-nodes-template-xdcr.ini` |
| **Security/TLS** | `secureXDCR.py` | TLS encryption, n2n encryption, multiple CA support |
| **Internal identity password check** | `ipc_xdcr_base.py`, `ipcXDCR.py`, `ipcReuseXDCR.py` | MB-73874: `internalIdentityPasswordCheckUnderMtls` stops a client certificate carrying the internal SAN from authenticating by itself; in XDCR goxdcr's p2p calls present one, and its conflict logger does to a peer node's data service (REG-2), only in the hot configuration: clusterEncryptionLevel `all` or `strict` with clientCertAuth `hybrid` or `mandatory` (`client_cert_state`); every setUp asserts an `all` cell, RT-7 the `strict` one. `XDCRIPCBase` (fixture, constants, predicates, shared helpers) extends the CRL suite's `XDCRCRLBase`; conf `conf/xdcr/py-xdcr-ipc.conf`. Covers p2p inside a cluster (discovery, checkpoint pull and push, connection pre-check, the identity p2p is served as), runtime toggling (rapid, with a node down, across clientCertAuth and encryption-level moves), internal password rotation (no pipeline restart, a partitioned node, a goxdcr kill, the password never logged), remote cluster references, XDCR REST endpoints presented with a forged internal certificate (per-request identity, audit, untrusted CA), rebalance, failover, node and whole-cluster restarts, joins through the client-certificate path, checkpoint resume, and existing suites rerun under the fixture (backfill, CRL, unidirectional, pause/resume, conflict logging). How to write a test here: "Internal identity password check tests" below. Traps (measured on 8.5.0): any POST of the setting pins it and drops the default derived from cluster compatibility (MB-74433), so the tests put an unpinned key back by deleting it from ns_config through diag/eval, never by posting the old value; an internal client certificate must carry SAN `internal@internal.couchbase.com` (CN and serial may differ per node): with `int-<host>@` ns_server's REST accepted it but memcached refused it node to node, so no replica was built and no rebalance completed while XDCR kept replicating, and `XDCRIPCBase.setUp` fails a test on such a refusal in `memcached.log`; with the setting on a certificate-only request is the anonymous identity, 401 on `/xdcr/*` and 403 on XDCR's other endpoints, and ns_server answers 401 to any unauthenticated `/xdcr/` path, existing or not, so a refusal needs a "path is real" control (the same request with administrator credentials); goxdcr takes up a source topology change by itself only minutes after it settles (a node that gave vbuckets away restarts its pipeline about two minutes later, on their stream ends; `Restarting pipeline due to source topology change` comes at about 300 s and is ignored where that restart already happened), so topology tests restart the pipeline or wait for it; a rotation is observed through `Password rotation finished` in ns_server's `info.log`, never a sleep; the p2p failure-marker scan ignores only Prometheus scrape lines, refused connects, and `failed to send to nodes` lines naming that node alone, on the peers of a node the test itself stopped, and a hard- or auto-failed-over node's own lines until its add-back (the ownership conflict `P2P PreReplicate Ckpt Pull and merge had errors`, counted and logged), and the discovery test, whose own goxdcr kill makes peers log send errors, scans before the kill and restarts the window after it; rows that need C2's own p2p or replications (topology on C2, the endpoint sweep, the forged p2p/heartbeat check) run `rdirection=bidirection`; rows that add a node (rebalance in or swap, auto failover, rotation during a rebalance, checkpoint resume) need one spare node in the ini outside both clusters, which joins as `kv`: `b/resources/6-nodes-template-xdcr.ini` (two clusters of two, and two spares with no `services` line) |
| **CNG (cloud-native gateway)** | `cngXDCR.py`, `cng/`, `cng_utils.py`, `haproxy_utils.py` | XDCR through stellar-gateway over `couchbase2://`, behind HAProxy: basic replication, resiliency, topologies, rebalance/failover, and **mutual TLS** — references authenticated by `clientCertificate`/`clientKey` instead of a username. mTLS drives a different goxdcr branch (`base/grpcConn.go` `NewGrpcCredentials` -> `IsMTLS=true`, no per-RPC credentials; the gateway derives identity from the TLS session), so it needs the gateway launched with `--client-ca-cert` AND client-cert auth enabled on the target, or cbauth refuses every cert. Negative cases assert the refusal is *surfaced*: `parts/cng/pool.go` `isRetryableError` treats `PermissionDenied`/`Unauthenticated` as retryable inside an unbounded `WithConn` loop, so an auth failure can otherwise be retried forever below the nozzle while the ref still reports `RC_OK` |
| **Staged Credentials** | `stagedCredentialsXDCR.py` | Credential rotation without replication interruption |
| **Checkpoints** | `checkpointXDCR.py` | Checkpoint intervals, persistence, recovery |
| **Legacy pre-replicate** | `legacyPreReplicateXDCR.py` | Checkpoint resume with the goxdcr internal setting `UseLegacyPreReplicate=true` (MB-71545), which brings back the pre-8.1 per-vbucket `POST /_goxdcr/_pre_replicate` to the target in place of 8.1's local check against the target failover log: pause/resume, goxdcr kill -9, target flush while paused (every checkpoint must be rejected), target hard failover, and flipping the setting both ways on a live replication. The target's `http_access*.log`, counted by client and status, tells the two paths apart: in legacy mode a source node's pipeline start sends one call per vbucket it owns (200 for a valid checkpoint, 400 for a stale one), the default mode none. `docs_received_from_dcp` starts from 0 at every pipeline start, so docs streamed beyond those loaded since the resume were sent again; the CR counters cannot show a restream, because these small docs replicate optimistically (`test_restream_is_detected` guards this). A pause is acknowledged before the pipeline writes its stop checkpoint, so tests wait for goxdcr's "Pipeline <id> has been stopped" on every source node before touching the target. Count goxdcr.log lines with `grep -a`: an unclean stop leaves NULs in it and plain grep then prints "binary file matches". The setting lives in metakv and a change restarts goxdcr cluster-wide, so tests wait for a new goxdcr pid on every node and `tearDown` restores the shipped values |
| **P2P (Peer-to-Peer)** | `p2pXDCR.py`, `xdcrP2PCheckpointTests.py` | P2P discovery, VB master checks |
| **Backfill** | `backfillXDCR.py` | Backfill pipeline for collections, rebalance during backfill |
| **Broken-mapping metakv patch** | `brokenMappingPatchXDCR.py`, `brokenmap_utils.py` | CBSE-23458: support's `broken_mappings.py` (goxdcr change 254675; not in this repo, passed as `brokenmap_script`) clears a stuck broken collection mapping by patching metakv on every source KV node. Covers view/prep/patch and restore, main and backfill pipelines (a backfill break is built with mapping=implicit, `ManifestRefreshTgtInterval=5`, `collectionsOSOMode=false` and two collections in one capped backfill -- see `test_main_and_backfill_broken_patch`; a backfill break is never shown live, only persisted under `ckpt/backfill_<replId>/`), variable-VB (global checkpoints; `CB_ENABLE_VARVB` + python-snappy) and non-variable layouts, same-named and differently named targets, the script's refusals, and MB-73479's false positive (unfixed builds only). Checkpoints are node-local, so metakv is read on each node; a `GET /_metakv/<dir>/` listing is concatenated JSON objects, not an array (`brokenmap_utils.parse_metakv_listing`), and a variable-VB record reaches its broken map through a snappy-compressed GlobalTimestamp in `globalInfo` (read with `brokenmap_utils.snappy_decompress`, stdlib only). Asserts the (source, target) pair -- never an empty error list -- and per-collection counts, since a broken mapping drops mutations while `changes_left` drains; docs written while the mapping was broken are logged as the data gap (0 in every run so far: creating the target raises a backfill from seqno 0). Every row recreates the same replication id, and 7.6.11 and 8.0.1 leave a deleted replication's `ckpt/` docs (checkpoints, manifests, backfill) on source nodes other than the one it was created on; the next replication starts from them and misses backfills. So setUp deletes every `ckpt/` doc on the source and restarts goxdcr (`fresh_goxdcr`, default on). Rows set `default_bucket=False` and name their vbucket layout. Parsers unit-tested offline: `python3 -m unittest pytests.xdcr.test_brokenmap_utils` |
| **Pause/Resume** | `pauseResumeXDCR.py` | Replication pause and resume lifecycle |
| **Rebalance** | `rebalanceXDCR.py` | Replication during cluster rebalance/failover |
| **Upgrade** | `upgradeXDCR.py` | XDCR upgrade path validation |
| **Target Awareness** | `targetAwarenessXDCR.py` | Topology heartbeats: incoming/outgoing replication tracking, plus `SourceClusterNodes` correctness -- non-KV source nodes never advertised (including when the non-KV node is the source orchestrator, i.e. the heartbeat sender: MB-71771), failed-over and rebalanced nodes reflected, every target node agreeing (P2P heartbeat proxying), source cluster name propagation, heartbeats surviving an orchestrator crash, and the target-side `xdcr_number_of_source_nodes_total` gauge. Tests shorten the heartbeat cadence via `SrcHeartbeatMinInterval`/`SrcHeartbeatMaxIntervalFactor` (shipped defaults put the next heartbeat up to 300s away; these are metakv-backed, so one POST per cluster covers every node and restarts goxdcr cluster-wide), assert the values read back before deriving any wait from them, and restore the shipped values in `tearDown`. Needs an ini with spare nodes -- `b/resources/6-nodes-template-xdcr.ini` |
| **Variable vBuckets** | `variableVbucketXDCR.py` | Dynamic vBucket configuration |
| **XATTR** | `xdcr_xattr_sdk.py` | Extended attributes replication |
| **forwardLocalOnly** | `forwardLocalOnlyXDCR.py` | AA bidirectional ECCV replication of local-only mutations; covers Type-1/2/3 mutation classification, foreign-HLV skip, `disableHlvBasedShortCircuit`, deletes/tombstones/expiry, advanced filtering, creation-time validation (source/target ECCV checks, FLO+mobile mutual exclusion), 3-cluster mixed-ECCV, full-mesh exactly-once delivery, ring-topology data-loss callout (with leg-liveness control), mixed-mode setting persistence; verifies `xdcr_non_local_mutations_skipped_total` and appends a post-scenario FLO-enforcement probe to lifecycle/topology tests |
| **JWT Auth** | `xdcr_jwt_auth.py` | JWT bearer-token auth for XDCR's REST admin surface (create/pause/resume/delete replication, remote cluster reference CRUD), delegated entirely to cbauth; RBAC-negative, malformed-token, Basic/JWT coexistence, and P2P non-interference coverage |
| **Statistics** | `statsXDCR.py` | XDCR replication statistics and metrics |
| **Memory** | `memoryTestXDCR.py` | Memory usage during replication |
| **xdcrDiffer** | `xdcrDiffer.py` | Data comparison tool with encryption support |
| **Elasticsearch** | `esXDCR.py`, `esbasetests.py` | Elasticsearch integration |
| **CAPI** | `capiXDCR.py` | Legacy CAPI protocol tests |

## Core Commands

### Run XDCR Tests
```bash
# Run unidirectional replication tests
./testrunner -i b/resources/dev-4-nodes-xdcr.ini -c conf/xdcr/py-xdcr-unidirectional-1.conf

# Run collections XDCR tests
./testrunner -i b/resources/dev-4-nodes-xdcr.ini -c conf/xdcr/py-xdcr-collections-P0.conf

# Run specific test with parameters
./testrunner -i b/resources/dev-4-nodes-xdcr.ini -t xdcr.uniXDCR.unidirectional.load_with_ops -p items=100000,rdirection=unidirection,ctopology=chain

# Run bidirectional tests
./testrunner -i b/resources/dev-4-nodes-xdcr.ini -c conf/xdcr/py-xdcr-bidirectional.conf
```

### INI File Templates
INI files in `b/resources/` define cluster topology with dynamic IP placeholders:
- `b/resources/dev-4-nodes-xdcr.ini` - 4 node XDCR setup
- `b/resources/6-nodes-template-xdcr.ini` - 6 node template
- `b/resources/8-nodes-template-xdcr.ini` - 8 node template with 3 clusters

## Repo Layout

- `AGENTS.md` - This file
- `xdcrnewbasetests.py` - Base class for all XDCR tests (XDCRNewBaseTest)
- `collectionsXDCR.py` - Scope/collection mapping validation
- `uniXDCR.py` - Unidirectional replication tests
- `biXDCR.py` - Bidirectional replication tests
- `lww.py` - Last Writer Wins conflict resolution
- `upgradeXDCR.py` - XDCR upgrade path validation
- `secureXDCR.py` - TLS/SSL encryption tests
- `ipc_xdcr_base.py`, `ipcXDCR.py`, `ipcReuseXDCR.py` - Internal identity password check (MB-73874): `ipc_xdcr_base.py` holds the constants, predicates and pure parsers and the fixture `XDCRIPCBase` with every shared helper (new helpers and constants go there); `ipcXDCR.py` the test classes `XDCRIPCLocalTests` (p2p inside a cluster, runtime, rotation, process failure, topology) and `XDCRIPCRemoteTests` (remote cluster references, XDCR REST endpoints, security); `ipcReuseXDCR.py` `IPCReuseGuard`, `XDCRIPCReuseBase` and the classes that rerun existing suites under the fixture; conf `conf/xdcr/py-xdcr-ipc.conf`
- `cngXDCR.py` - XDCR through the cloud-native gateway, including mutual-TLS references; per-concern managers live in `cng/` (`certs.py`, `infra.py`, `refs.py`, `replication.py`, `topology.py`, `registry.py`, `diagnostics.py`)
- `stagedCredentialsXDCR.py` - Staged credential management
- `variableVbucketXDCR.py` - Dynamic vbucket configuration
- `filterXDCR.py`, `testXdcrFilterSkipRestream.py`, `xdcrFilterChangeTests.py` - Replication filtering
- `pauseResumeXDCR.py` - Replication pause/resume lifecycle
- `brokenMappingPatchXDCR.py`, `brokenmap_utils.py`, `test_brokenmap_utils.py` - CBSE-23458 broken-mapping metakv patch (+ offline parser tests); INI `b/resources/6-nodes-template-xdcr-3x3-kv.ini`
- `rebalanceXDCR.py` - Replication during cluster rebalance
- `compressionXDCR.py` - Compression over XDCR
- `forwardLocalOnlyXDCR.py` - forwardLocalOnly replication setting tests (AA bidirectional ECCV)
- `xdcr_jwt_auth.py` - JWT bearer-token auth coverage for the XDCR REST admin surface
- `xdcrDiffer.py` - xdcrDiffer binary tests
- `conf/xdcr/*.conf` - 40+ test configuration files

## Development Patterns and Constraints

### Test Structure
- All tests inherit from `XDCRNewBaseTest` in `xdcrnewbasetests.py`
- Use `setUp()` for cluster initialization and XDCR replication setup
- Access parameters via `self._input.param(name, default)`
- Common cluster retrieval: `self.get_cb_cluster_by_name('C1')` (source), `self.get_cb_cluster_by_name('C2')` (target)
- Pattern: `setup_xdcr_and_load()` → `perform_update_delete()` → `verify_results()`

### Configuration Format
- `.conf` files use `module.Class.method,param1=value1,param2=value2` format
- Common parameters: `rdirection=unidirection|bidirection`, `ctopology=chain|star|ring`, `items=100000`
- Comments with `#` disable specific tests

### Base Class
- `XDCRNewBaseTest` in `xdcrnewbasetests.py` - The only active base class for XDCR tests
- Note: `xdcrbasetests.py` is deprecated and should not be used for new tests
- Topology helpers worth reusing instead of re-deriving:
  - `get_orchestrator_node(cluster)` - the ns_server orchestrator as a server object, **not** the same thing as `cluster.get_master_node()`; it is the only node that sends topology heartbeats, and leadership moves on its own after restarts/rebalances/failovers
  - `get_active_kv_nodes(cluster)` - `"<host>:<port>"` of active data nodes, matching how XDCR advertises source nodes
  - `get_live_rest(cluster)` - `RestConnection` to the first responsive node, for tests that take nodes down
  - `query_prometheus_metric_series(cluster, metric)` - per-series metric read with labels; cluster-level goxdcr gauges are exported by every node, so `query_prometheus_metric()`'s sum multiplies them by the node count
  - `CouchbaseCluster.rebalance_in_with_services(["index,n1ql"])` - rebalance in service-only (non-KV) nodes; `rebalance_in()` always adds data nodes
- goxdcr's admin surface is proxied by ns_server on 8091: `GET`/`POST /xdcr/internalSettings` and `GET /xdcr/sourceClusters` all work through `RestConnection`, so tests do not need SSH + `curl localhost:9998` (which also puts the admin password into the logs and returns no usable status)
- Remote commands: `execute_command(..., use_channel=True)` does **not** surface stderr or a failure - it logged "command executed successfully" for a command that died with `nft: command not found`, which is how a firewall test blocked nothing and then blamed the product. Use `get_exit_code=True` and assert on the exit code, and where the command is supposed to change behaviour, verify the effect too
- Orchestrator placement: there is no supported way to hand orchestration to a chosen node. Stopping the current orchestrator moves leadership within seconds, but the node **reclaims it as soon as it is started again** (4/4 on 8.1.0-2570); rebalancing a node *in* does land leadership on the new node. A test that needs a node which is not the orchestrator should read the orchestrator and choose relative to it (`kv_node_other_than_orchestrator()` in `targetAwarenessXDCR.py`) rather than trying to move leadership

### Internal identity password check tests (MB-73874)
- Fixture: `XDCRIPCLocalTests` defaults to `ipc_src=on`, `ipc_dest=default`, `XDCRIPCRemoteTests` to `ipc_src=default`, `ipc_dest=on`. setUp writes the setting only where the row's value differs (any POST pins it), puts both clusters at the row's `client_cert_state` (default `hybrid`), asserts the hot configuration, opens each node's log window and fails on a peer-certificate refusal; tearDown puts `hybrid` and the setting back as found. A row with `on_cluster=C2` runs `rdirection=bidirection,ipc_dest=on`
- Reuse (`ipcReuseXDCR.py`): `IPCReuseGuard` is the first base of every reuse class. At the end of setUp it runs the negative control for the row's setting on both clusters (`assert_ipc_matches_setting`); at tearDown it checks that internal certificates are still in play on both and, where the class sets `SCAN_P2P_MARKERS` and the body passed, that no p2p failure marker was logged. A suite is inherited only if it imports its base as `xdcr.xdcrnewbasetests`, the fixture's own: `backfillXDCR.py` imports `pytests.xdcr.xdcrnewbasetests`, a second copy whose `XDCRNewBaseTest` would end the setUp/tearDown chain before the fixture and run every row cold, so `XDCRIPCBackfillTests` borrows its test bodies by class attribute. Before putting another suite in an MRO with `XDCRIPCBase`, print the MRO and read what its setUp does after `super().setUp()`: if that can raise, end the bases with `XDCRIPCReuseBase`, so the guard tears the fixture down (unittest skips tearDown when setUp raises). A suite with a `suite_tearDown` of its own gets `XDCRNewBaseTest`'s skipped one back: testrunner runs the last row's class `suite_tearDown`, setUp included, after every run
- Every p2p test carries four checks: the precondition (setUp's `assert_internal_certs_in_play`), a negative control (`assert_ipc_matches_setting` or `wait_for_ipc_enforcement`), a positive signal (`assert_p2p_exchange`, or the step's own log line) and no failure markers (`assert_no_p2p_failure_markers`, which `assert_p2p_exchange` ends with)
- No test may pass while its claim is false: every refusal needs a control that the path is real (the same request with administrator credentials `served`, a 403 naming an XDCR permission, a trusted-CA twin, a clean reference accepted), and every "nothing logged" or "count unchanged" a control that it could have been seen (ROT-3's pause and resume must raise the restart lines its rotations must not). Predicates: `rejected_auth` (401), `forbidden` (403), `refused` (either), `past_auth`, `served`. Administrator credentials go only on read-only requests and those `INERT_WITH_EMPTY_BODY` lists
- Count log lines only through the scoped helpers with a `since` window (`count_new_goxdcr_lines`, `wait_for_new_goxdcr_phrase`); the window covers `TIMESTAMPED_LOGS` only (goxdcr, memcached, access and audit logs, `crl_xdcr_utils.py`): extend it for another log. The exceptions count all time and compare a before with an after: `count_password_rotations` / `wait_for_password_rotations` (ns_server's `info.log` is not in the window) and ROT-7's per-log controls (`secret_scan_marks`). The window's `since` is the node's Erlang clock, which ran 30-57 ms ahead of the OS clock that stamps goxdcr, memcached and audit lines on 8.5.0-1510 (SEC-5's `AUDIT_CLOCK_GAP`): a line logged within that much after a `since` read falls outside it. No dotted quad: build addresses and patterns from `node.ip`, and match a peer in a goxdcr line with `host_pattern(node)`. A new remote call goes through `on_fresh_shell`; a command meant to change behaviour is checked by its exit code (`get_exit_code=True`, which waits with no timeout, so read-only and best-effort commands pass `timeout=` instead) and by its effect. No secret in a log, a message, a command line or a file: `internal_passwords` returns `RedactedSecret`s, and `assert_secret_not_logged` brings the logs to the test host to search them
- Record, then pin: an outcome nobody has measured is first recorded (`IPC-FACT <case>:` lines through `_fact`, asserting only that the outcome was obtained), then pinned to what the run showed, before the test is merged. Never pin an absolute threshold from one run; report an outcome that looks like a product defect instead of pinning it. A spelling or behaviour read from source rather than measured says so in its comment until a run shows it; a path no row reaches says `not exercised on <build>`
- A disruptive test (Couchbase stopped, a partition, a goxdcr kill, a clientCertAuth move) keeps one order: `assert_no_p2p_failure_markers`, disrupt, recover, `reset_p2p_log_window` (or `record_and_reset_p2p_log_window`, which logs what the reset hides), `assert_p2p_exchange`; a join or a toggle, which should log no p2p error, never resets the window. It disrupts one node, the one `prepare_failover(cluster)` returns: never the framework's master, through which every cluster helper goes, and not the orchestrator when the cluster has another node; the two exceptions are TOP-6, which stops every source node, and P0's discovery test, which kills goxdcr on every source node. ns_server ranks mastership by version, then by services, so a kv-only node takes orchestration from a master that also runs `index, n1ql` (8.5.0-1510, at every cluster build on both clusters once the masters ran `index, kv, n1ql` for REG-2: `Current master's compat version: [8,5,0] services [index,kv,...`, `Current master is strongly lower priority and I'll try to takeover`); on such a two-node cluster the victim is the orchestrator itself, and `prepare_failover`'s fact line says so. Measured on that shape (the orchestrator pass, 10 rows, all passing): a stopped orchestrator is not replaced while it is down (5-7 s; the master logged no takeover) and takes mastership back 10 s after it comes up (`Somebody thinks we're master`, then `I'm taking over`); cut off by blackhole routes it keeps leading its side while the master takes over about 9 s after the cut, and after the heal both are master for 18-33 s until the master surrenders; ns_server fails the orchestrator over, graceful or hard, by its own `ns_orchestrator`, which stays the orchestrator through the failover and the add-back rebalance; none of these moved a listing wait, a marker scan or a rotation count. Couchbase is stopped and started only by `with_couchbase_stopped` (every start in a `finally`, over a fresh connection), then `wait_until_listed(..., "healthy", ...)`; goxdcr is killed only by `kill_goxdcr` and restarted by ns_server (`wait_for_new_goxdcr_pid`); work that must overlap a rotation goes through `run_beside`, and work inside a rebalance through `rebalance_while_loading(during=)` (RT-5's toggle, TOP-1's load). A partition goes through `with_node_partitioned`, which holds the cut until the master lists the node `unhealthy` (node-down detection took 61 to 81 s on 8.5.0-1510; a rotation in flight waits on a cut-off node until then). A partition is a pair of blackhole routes (`blackhole_between`, then `remove_blackhole_between` in a `finally`): the guests have no `nft`, `iptables` or `ufw`, and nothing is installed on them. `blackhole_between` shows the p2p-port connects pass before the routes and fail after, both ways
- The restore path (`_restore_joinable_state`, on every ini node, spares included: at setUp before the clusters are built, on a failed setUp and at tearDown) heals what a killed or failed row left: blackhole routes between ini nodes, a node left at `clusterEncryptionLevel` `strict` (set back to `all` over HTTPS) and a stopped Couchbase (started when SSH answers, both REST ports refuse and no `beam.smp` runs there); setUp and tearDown also put back a leaked 30 s rotation interval. Each heal is logged as a warning and does not fail the row. Not healed after a killed row (no known effect on another row's result): REF-10's sped-up heartbeat cadence on C1, P2P-6's push ticker, a spare prepared for a join and not added (its pinned setting and diag/eval from this host), and audit left on on C2 by SEC-5
- Spares: `provision_spare` (the cluster's CA, the spare's own internal certificate, node encryption, the generated CAs trusted both ways), then `async_rebalance_in_spare`. A join through the client-certificate path starts from `prepare_spare_for_cert_join` (the ini's administrator credentials on the spare, `hybrid` and the row's `spare_ipc` there, and a 401 to an anonymous request before each join); the test's `finally` (`undo_spare_join`) ejects a spare left added, and the framework's cleanup at its cluster's master behind it. P1's joins are the block at the end of the conf, run on an ini with one spare outside both clusters; P0's add-node rows need that spare too; the other P1 rows are meant for an ini of the four cluster nodes, as the restore path visits every ini node. A joining node that carries a custom certificate keeps its own node certificate (8.5.0-1510: `Not using autogenerated certs because this node uses custom certs`; going by the load time, the custom certificate is provision_spare's internal client certificate), so a full-encryption reference to its cluster must trust its generated CA before the join (REF-9). The block repeats class headings, which testrunner reads as a new prefix
- Topology: from the start of a spare's join the rebalance ends in about 35-55 s, 10-30 s once it is seen running (8.5.0-1510; the 55 s and 30 s are REF-9's in row, under a load), and the spare starts its pipeline once, as the rebalance ends; the old owners restart later on their stream ends (`PIPELINE_FIX`, then `PIPELINE_STARTED`): wait for that with `XDCRIPCLocalTests._wait_for_restarted_pipelines(nodes, since)` (in `ipcXDCR.py`, not the base; move it there before another class uses it) or restart the pipeline yourself, then check with `assert_ipc_holds_after_topology_change`. `PIPELINE_RESTART` (`Try to start/restart Pipeline`) is logged at a replication's creation, at a pause and at the resume (8.5.0-1510), and no internal password rotation logs it or any other `RESTART_SIGNS` line (ROT-3; each of the five seen logged on 8.5.0-1510, `TGT_TOPOLOGY_CHANGES` during C2 rebalances)
- Measured on 8.5.0-1510 (P1 run phase), for the next test here: a reference whose client certificate carries the internal SAN carries no data even with the target's setting off: the target's memcached takes the certificate as `@internal` before any CN mapping and refuses it the bucket (`select_bucket failed - No access`), so the setting closes the REST half only (BL-4). ns_server audits a refused p2p probe itself, 8264 for the 401 and 8275 for the 403, and answers before proxying, so goxdcr's 16396 is never written (SEC-5). The conflict logger opens TLS connections to its peer's KV port with the internal certificate, then logs in as `@goxdcr` by password; the query service does the same as `@cbq-engine` (REG-2, which needs the query service on the source master). A node whose goxdcr or Couchbase restarted logs `starting with local ckpts only` and `P2P PreReplicate Ckpt Pull and merge had errors` once, cause `source bucket default wasn't registered`, a start-up race also in logs from before these tests: `record_and_reset_p2p_log_window` logs each hidden cause and fails on one not in `BENIGN_PULL_MERGE_CAUSES`
- Conf order (P1 rows; P0's three discovery rows, which kill goxdcr, follow one another): a `client_cert_state=mandatory` row, `test_client_cert_state_transitions` and `test_encryption_level_transitions` are each followed by a row of another test with no `client_cert_state` (the last by the P1 `test_ipc_fixture_smoke`), so a row that leaves the cluster unreachable shows up as another test failing in setUp; a row that stops Couchbase, partitions a node or kills goxdcr is followed by one that does none of those

### Adding New Test Files
- When creating a new test file, ensure it is tracked in git (`git add <filename>`)
- Update the "XDCR Features Covered" table in this AGENTS.md with the new test file
- Update the "Repo Layout" section if the file covers a major new feature

### Key Libraries
- `lib/couchbase_helper/cluster.py` - Cluster REST API operations
- `lib/couchbase_helper/documentgenerator.py` - Data generators (BlobGenerator, DocumentGenerator, SDKDataLoader)
- `lib/sdk_client3.py` - Couchbase SDK client wrapper
- `lib/remote/remote_util.py` - SSH connections for remote server operations
- `membase/api/rest_client.py` - REST API for cluster/bucket configuration

### Document Loading Methods

**BlobGenerator** - Primary method for generating test documents with binary blob values:
```python
from couchbase_helper.documentgenerator import BlobGenerator
gen = BlobGenerator('prefix', 'prefix-', value_size=512, start=0, end=1000)
self.src_cluster.load_all_buckets_from_generator(kv_gen=gen)
```

**DocumentGenerator** - For JSON documents with specific templates:
```python
from couchbase_helper.documentgenerator import DocumentGenerator
gen = DocumentGenerator('doc_name', template, field1, field2, start=0, end=1000)
```

**SDKDataLoader** - Java SDK-based loader for high-performance loading:
```python
from couchbase_helper.documentgenerator import SDKDataLoader
gen = SDKDataLoader(num_ops=10000, percent_create=100, percent_update=0, 
                    percent_delete=0, doc_expiry=0, all_collections=True)
```

**cbc-pillowfight** - CLI tool for high-throughput binary document loading:
```python
def load_docs_with_pillowfight(self, server, items, bucket, batch=1000, docsize=100, 
                                rate_limit=100000, scope="_default", collection="_default"):
    cmd = f"/opt/couchbase/bin/cbc-pillowfight -u Administrator -P password " \
          f"-U couchbase://localhost/{bucket} -I {items} -m {docsize} -M {docsize} " \
          f"-B {batch} --rate-limit={rate_limit} --populate-only --collection {scope}.{collection}"
```

**Cluster loading methods:**
- `cluster.load_all_buckets(num_items, value_size, exp)` - Sync load to all buckets
- `cluster.async_load_all_buckets(num_items, value_size, exp)` - Async load
- `cluster.load_all_buckets_from_generator(kv_gen, ops, exp)` - Load using generator
- `cluster.load_all_buckets_till_dgm(active_resident_threshold, value_size, expiry)` - Load until DGM state

## Validation and Evidence Required

### Before Code Changes to XDCR Tests
- Run relevant test conf files to validate changes
- Verify test logs in `logs/` for failures

### Test Output Analysis
- Test results: logs and xunit XML in `tmp-{timestamp}/` directories
- Console summary: "summary so far suite {name}, pass X, fail Y"
- XDCR-specific logs: `goxdcr.log`, `xdcr.log` in logs directory

### Data Verification Patterns
- Use `verify_results()` to compare source/destination data
- Use `self.verify_cluster()` to validate cluster health
- Use `RestConnection` to query bucket stats via REST API

## Security and Sensitive Path Guidance

### Credential Management
- `.ini` files in `resources/` contain REST usernames, passwords, and SSH keys
- Never commit hardcoded credentials to test files
- Staged credentials tests involve rotating credentials without replication interruption

### Sensitive Information
- TLS certificates for secureXDCR.py tests
- SSH keys for remote server connections in `lib/remote/remote_util.py`
- xdcrDiffer encryption passphrases (test-pass, `P@ssw0rd!#$123`)

### Access Control
- Some tests require non-root SSH access to remote clusters
- Security tests (TLS, RBAC) require appropriate cluster configuration
- xdcrDiffer at-rest encryption requires `encryptionPassphrase` parameter

## Supporting Documentation

### Internal Docs
- [Domain Glossary](../../docs/agent-context/domain-glossary.md) - Couchbase terminology and XDCR concepts
- [Build Test Matrix](../../docs/agent-context/build-test-matrix.md) - Test execution commands by feature
- [Repo Inventory](../../docs/agent-context/repo-inventory.md) - XDCR directory and file structure
- [Troubleshooting](../../docs/agent-context/troubleshooting.md) - Common failures and escalation points
- [Architecture](../../docs/architecture.agents.md) - Testrunner architecture and runtime flows

### External Couchbase Documentation
- [XDCR Overview](https://docs.couchbase.com/server/current/learn/clusters-and-availability/xdcr-overview.html) - Conceptual overview of XDCR
- [XDCR REST API](https://docs.couchbase.com/server/current/rest-api/rest-xdcr-intro.html) - REST API for XDCR operations
- [XDCR Reference](https://docs.couchbase.com/server/current/xdcr-reference/xdcr-reference-intro.html) - Advanced settings and filtering expressions
- [XDCR Advanced Settings](https://docs.couchbase.com/server/current/xdcr-reference/xdcr-advanced-settings.html) - Compression, nozzles, checkpoints, network limits
- [XDCR Advanced Filtering](https://docs.couchbase.com/server/current/xdcr-reference/xdcr-filtering-reference-intro.html) - Regular expressions and filtering expressions
- [XDCR Management Overview](https://docs.couchbase.com/server/current/manage/manage-xdcr/xdcr-management-overview.html) - Managing XDCR replications
- [Enable Secure Replications](https://docs.couchbase.com/server/current/manage/manage-xdcr/enable-full-secure-replication.html) - TLS/security configuration
