"""``ClusterRunTarget`` -- a per-cluster ``RunTarget`` for multi-cluster (XDCR) tests.

253066's ``RunTarget`` is one target per test, driven by the global ``CbServer.capella_run``.
Here every cluster carries its own target, built from a ``ClusterContext``: an on-prem cluster
gets the SSH/N1QL backends, a Capella cluster gets only the control-plane verbs. Constructing
one never writes ``CbServer.capella_run``, so on-prem and Capella clusters can coexist in a run.
Tests gate on ``target.supports(capability)`` and call the neutral bucket verbs below.
"""

import time
from dataclasses import dataclass, field
from typing import Optional

import logger
from lib.capella.v2_client import CapellaV2Client
from lib.testops.capabilities import Capability, UnsupportedOnTarget
from lib.testops.node_ops import NodeOps, make_node_ops
from lib.testops.query_ops import QueryOps, make_query_ops
from lib.testops.run_target import RunTarget
from membase.api.rest_client import RestConnection


@dataclass
class ClusterContext:
    name: str
    servers: list
    capella_cluster_id: Optional[str] = None
    srv: Optional[str] = None
    ca_path: Optional[str] = None
    client: Optional[CapellaV2Client] = None
    created_buckets: set = field(default_factory=set)

    @property
    def is_capella(self):
        return self.capella_cluster_id is not None


_TOPOLOGY_HINT = ("use CouchbaseCluster topology methods; "
                  "per-cluster target topology arrives in phase 2")

# REST create_bucket kwargs that have no Capella equivalent and are dropped on Capella
_CAPELLA_IGNORED_CREATE = ("proxyPort", "threadsNumber", "replica_index", "bucket_priority", "compressionMode")

_CAPELLA_UPDATE_MAP = {"enableCrossClusterVersioning": "enableCrossClusterVersioning",
                       "maxTTL": "timeToLive", "flushEnabled": "flush",
                       "replicaNumber": "replicas", "ramQuotaMB": "memoryAllocationInMb"}


def _as_bool(value):
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes")
    return bool(value)


_QUERY_LOG_HINT = ("per-cluster log collection and query arrive in phase 2; "
                   "use the CouchbaseCluster/NodeHelper helpers meanwhile")


class ClusterRunTarget(RunTarget):
    """A ``RunTarget`` bound to one cluster's ``ClusterContext``.

    Capabilities describe what the cluster permits. Target-level topology, failover, query and
    log verbs are phase 2 and raise ``NotImplementedError`` on-prem; tests gate on ``supports()``
    and then use the existing per-cluster helpers. ``install_packages`` defaults to this
    cluster's servers; ``restart_service``, ``reboot`` and ``read_service_log`` take an explicit node.
    """

    def __init__(self, test, context):
        # RunTarget.__init__ is deliberately not called: it writes the global CbServer.capella_run
        self.test = test
        self._context = context
        self.log = logger.Logger.get_logger()
        self.capella_run = context.is_capella
        self.ssh_reachable = not context.is_capella
        if context.is_capella:
            self._node = NodeOps(self)
            self._query = QueryOps(self)
        else:
            self._node = make_node_ops(self)
            self._query = make_query_ops(self)
        self.capabilities = self._compute_caps()

    # --- identity ---
    @property
    def context(self):
        return self._context

    @property
    def is_capella(self):
        return self._context.is_capella

    @property
    def master(self):
        return self._context.servers[0]

    def sdk_hosts(self):
        if self.is_capella:
            return [self._context.srv]
        return [s.ip for s in self._context.servers]

    def sdk_certpath(self):
        return self._context.ca_path if self.is_capella else None

    def version(self):
        rest = RestConnection(self.master)
        if self.is_capella:
            return rest.get_pools_info()["implementationVersion"]
        return rest.get_nodes_self().version

    # --- capabilities ---
    def _compute_caps(self):
        if self.is_capella:
            return frozenset({Capability.PRIVATE_ENDPOINT})
        return frozenset({Capability.TOPOLOGY_CONTROL, Capability.NODE_FAILOVER,
                          Capability.CLUSTER_SETTINGS} | self._node.CAPS | self._query.CAPS)

    # --- topology / failover: not wired per cluster yet ---
    def resize_cluster(self, add=None, remove=None, services=None):
        if self.is_capella:
            raise UnsupportedOnTarget(Capability.TOPOLOGY_CONTROL)
        raise NotImplementedError(_TOPOLOGY_HINT)

    def refresh_cluster_nodes(self, prefer_service="kv"):
        if self.is_capella:
            raise UnsupportedOnTarget(Capability.TOPOLOGY_CONTROL)
        raise NotImplementedError(_TOPOLOGY_HINT)

    def node_to_add(self, services=None):
        if self.is_capella:
            raise UnsupportedOnTarget(Capability.TOPOLOGY_CONTROL)
        raise NotImplementedError(_TOPOLOGY_HINT)

    def failover_node(self, nodes, graceful=False):
        if self.is_capella:
            raise UnsupportedOnTarget(Capability.NODE_FAILOVER)
        raise NotImplementedError(_TOPOLOGY_HINT)

    def install_packages(self, packages, nodes=None):
        if nodes is None and not self.is_capella:
            nodes = self._context.servers
        return self._node.install_packages(packages, nodes)

    def collect_logs(self, reason=None):
        if self.is_capella:
            raise UnsupportedOnTarget(Capability.LOG_ACCESS)
        raise NotImplementedError(_QUERY_LOG_HINT)

    def query_node(self):
        if self.is_capella:
            return self._query.query_node()
        raise NotImplementedError(_QUERY_LOG_HINT)

    def run_query(self, query=None, server=None, **kwargs):
        if self.is_capella:
            return self._query.run_query(query=query, server=server, **kwargs)
        raise NotImplementedError(_QUERY_LOG_HINT)

    # --- neutral bucket verbs ---
    def create_bucket(self, name, **rest_kwargs):
        """Create a bucket; ``rest_kwargs`` use ``RestConnection.create_bucket``'s names."""
        if not self.is_capella:
            RestConnection(self.master).create_bucket(bucket=name, **rest_kwargs)
            self._context.created_buckets.add(name)
            return
        ignored = [k for k in _CAPELLA_IGNORED_CREATE if k in rest_kwargs]
        if ignored:
            self.log.debug("%s: create_bucket %s ignoring REST-only args on Capella: %s"
                           % (self._context.name, name, ignored))
        ephemeral = rest_kwargs.get("bucketType", "membase") == "ephemeral"
        if ephemeral:
            eviction = rest_kwargs.get("evictionPolicy", "noEviction")
        else:
            eviction = "fullEviction"
            if rest_kwargs.get("evictionPolicy", eviction) != eviction:
                self.log.warning("%s: create_bucket %s: Capella requires fullEviction for couchbase buckets, "
                                 "ignoring evictionPolicy=%s" % (self._context.name, name,
                                                                 rest_kwargs["evictionPolicy"]))
        spec = {"name": name,
                "memoryAllocationInMb": max(100, int(rest_kwargs.get("ramQuotaMB", 100))),
                "replicas": rest_kwargs.get("replicaNumber", 1),
                "type": "ephemeral" if ephemeral else "couchbase",
                "evictionPolicy": eviction,
                "bucketConflictResolution": "lww" if _as_bool(rest_kwargs.get("lww", False)) else "seqno",
                "durabilityLevel": "none"}
        if not ephemeral:
            spec["storageBackend"] = rest_kwargs.get("storageBackend", "couchstore")
        if "flushEnabled" in rest_kwargs:
            spec["flush"] = _as_bool(rest_kwargs["flushEnabled"])
        if "maxTTL" in rest_kwargs:
            spec["timeToLive"] = rest_kwargs["maxTTL"]
        if "numVBuckets" in rest_kwargs:
            spec["numVBuckets"] = rest_kwargs["numVBuckets"]
        self._context.client.create_bucket(self._context.capella_cluster_id, spec)
        self._context.created_buckets.add(name)

    def wait_bucket_ready(self, name, timeout=300):
        rest = RestConnection(self.master)
        deadline = time.time() + timeout
        while True:
            info = rest.get_bucket_json(name)
            if info and (info.get("vBucketServerMap") or {}).get("vBucketMap"):
                return
            if time.time() >= deadline:
                raise TimeoutError("bucket %s on %s not ready after %ss"
                                   % (name, self._context.name, timeout))
            time.sleep(2)

    def delete_bucket(self, name):
        if self.is_capella:
            # imported here: multi_cluster imports this module
            from lib.capella.multi_cluster import CAPELLA_TEST_BUCKET_RE
            if not CAPELLA_TEST_BUCKET_RE.match(name):
                raise ValueError("refusing to delete bucket %s on Capella %s: not a test bucket name"
                                 % (name, self._context.name))
            self._context.client.delete_bucket(self._context.capella_cluster_id, name)
        else:
            RestConnection(self.master).delete_bucket(name)
        self._context.created_buckets.discard(name)

    def update_bucket(self, name, **props):
        if not self.is_capella:
            RestConnection(self.master).change_bucket_props(name, **props)
            return
        unmapped = [k for k in props if k not in _CAPELLA_UPDATE_MAP]
        if unmapped:
            self.log.debug("%s: update_bucket %s unsupported on Capella: %s"
                           % (self._context.name, name, unmapped))
            raise UnsupportedOnTarget(Capability.CLUSTER_SETTINGS)
        changes = {}
        for key, value in props.items():
            if key in ("enableCrossClusterVersioning", "flushEnabled"):
                value = _as_bool(value)
            changes[_CAPELLA_UPDATE_MAP[key]] = value
        self._context.client.update_bucket(self._context.capella_cluster_id, name, changes)

    def flush_bucket(self, name):
        if self.is_capella:
            self._context.client.flush_bucket(self._context.capella_cluster_id, name)
        else:
            RestConnection(self.master).flush_bucket(name)
