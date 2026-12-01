"""XDCR replication control routed to the on-prem REST API or to the Capella control plane.

`OnPremXdcrOps` issues exactly the RestConnection calls xdcrnewbasetests makes today. `CapellaXdcrOps` drives the
same verbs through the control plane (async create, pause/start endpoints, settings passthrough). The source cluster's
target picks the backend; remote references are explicit on-prem and implicit on Capella (the create call names the
target cluster).
"""

import json
from contextlib import contextmanager
from urllib.parse import quote, urlencode

import logger
from lib.capella.multi_cluster import CAPELLA_TEST_BUCKET_RE
from lib.capella.v2_client import CapellaApiError
from lib.capella.v2_xdcr import (CREATE_SETTING_KEYS, CapellaXdcrApi, goxdcr_message, goxdcr_repl_id)
from lib.membase.api.exception import XDCRException
from lib.testops.capabilities import Capability, UnsupportedOnTarget
from membase.api.rest_client import RestConnection

PAUSE_REQUESTED = "pauseRequested"


class XdcrOpError(XDCRException):
    """A failed XDCR control call. `goxdcr_message` is the goxdcr text, `raw` the underlying error."""

    def __init__(self, http_status, goxdcr_message, raw=None):
        super().__init__("%s: %s" % (http_status, goxdcr_message))
        self.http_status = http_status
        self.goxdcr_message = goxdcr_message
        self.raw = raw


@contextmanager
def _as_op_error():
    """Control-plane failures surface as XdcrOpError, an XDCRException, so the base class handlers catch them."""
    try:
        yield
    except CapellaApiError as e:
        raise XdcrOpError(e.status, goxdcr_message(e), e)
    except TimeoutError as e:
        raise XdcrOpError(None, str(e), e)


def _truthy(value):
    return str(value).strip().lower() == "true"


class XdcrOps(object):
    implicit_remote_refs = False

    def __init__(self, src_cluster):
        self.src_cluster = src_cluster
        self.log = logger.Logger.get_logger()

    def describe_remote_ref(self, ref):
        rest = RestConnection(ref.get_dest_cluster().get_master_node())
        uuid = rest.get_pools_info().get("uuid")
        if not uuid:
            raise XDCRException("no cluster uuid in pools of the destination of remote reference %s" % ref.get_name())
        return {"uuid": uuid, "name": ref.get_name()}

    def create_replication(self, repl, xdcr_params):
        raise NotImplementedError

    def start_replications(self, repls):
        raise NotImplementedError

    def is_paused(self, repl, by_id=False):
        raise NotImplementedError

    def pause_resume_by_id(self, repl, value):
        raise NotImplementedError

    def get_setting(self, repl, key):
        raise NotImplementedError

    def set_setting(self, repl, key, value):
        raise NotImplementedError

    def get_settings(self, repl):
        raise NotImplementedError

    def set_settings(self, repl, settings):
        raise NotImplementedError

    def delete_replications(self, repls):
        raise NotImplementedError

    def get_global_settings(self):
        raise NotImplementedError

    def set_global_setting(self, key, value):
        raise NotImplementedError

    def set_global_settings(self, settings):
        raise NotImplementedError

    def replication_status(self, repl):
        raise NotImplementedError


class OnPremXdcrOps(XdcrOps):

    def _rest(self, cluster=None):
        return RestConnection((cluster or self.src_cluster).get_master_node())

    def create_replication(self, repl, xdcr_params):
        from xdcr.xdcrnewbasetests import REPLICATION_TYPE
        # XDCReplication.start
        return self._rest(repl.get_src_cluster()).start_replication(
            REPLICATION_TYPE.CONTINUOUS,
            repl.get_src_bucket(),
            repl.get_remote_cluster_ref().get_name(),
            rep_type=repl.get_rep_type(),
            toBucket=repl.get_dest_bucket(),
            xdcr_params=xdcr_params)

    def start_replications(self, repls):
        # XDCRRemoteClusterRef.start_all_replications
        [repl.start() for repl in repls]

    def is_paused(self, repl, by_id=False):
        rest = self._rest(repl.get_src_cluster())
        if by_id:
            return rest.is_replication_paused_by_id(repl.get_repl_id())
        return rest.is_replication_paused(repl.get_src_bucket().name, repl.get_dest_bucket().name)

    def pause_resume_by_id(self, repl, value):
        from xdcr.xdcrnewbasetests import REPL_PARAM
        self._rest(repl.get_src_cluster()).pause_resume_repl_by_id(repl.get_repl_id(), REPL_PARAM.PAUSE_REQUESTED, value)

    def get_setting(self, repl, key):
        return self._rest(repl.get_src_cluster()).get_xdcr_param(
            repl.get_src_bucket().name, repl.get_dest_bucket().name, key)

    def set_setting(self, repl, key, value):
        # set_xdcr_param lower-cases the value, as it does for the base class today
        self._rest(repl.get_src_cluster()).set_xdcr_param(
            repl.get_src_bucket().name, repl.get_dest_bucket().name, key, value)

    def get_settings(self, repl):
        # the endpoint compressionXDCR._get_repl_setting reads
        rest = self._rest(repl.get_src_cluster())
        api = rest.baseUrl + "settings/replications/" + quote(str(repl.get_repl_id()), safe="")
        status, content, _ = rest._http_request(api)
        if not status:
            raise XDCRException("Unable to get replication settings for %s: %s" % (repl.get_repl_id(), content))
        return json.loads(content)

    def set_settings(self, repl, settings):
        # the endpoint get_settings reads, by this replication's own id: set_xdcr_params would match the
        # replication by bucket-name substring. urlencode takes strings, so booleans are spelled out here
        coerced = {k: ("true" if v is True else "false" if v is False else v) for k, v in settings.items()}
        rest = self._rest(repl.get_src_cluster())
        api = rest.baseUrl + "settings/replications/" + quote(str(repl.get_repl_id()), safe="")
        status, content, _ = rest._http_request(api, "POST", urlencode(coerced))
        if not status:
            raise XDCRException("{0} \n Unable to set replication settings {1} on replication {2} on node {3}".format(
                content, coerced, repl.get_repl_id(), rest.ip))
        self.log.info("Updated {0} on replication {1} on {2}".format(coerced, repl.get_repl_id(), rest.ip))

    def delete_replications(self, repls):
        # XDCRRemoteClusterRef.stop_all_replications
        rest = self._rest()
        rest_all_repls = rest.get_replications()
        for repl in repls:
            for rest_all_repl in rest_all_repls:
                if repl.get_repl_id() == rest_all_repl['id']:
                    repl.cancel(rest, rest_all_repl)

    def get_global_settings(self):
        return self._rest().get_global_xdcr_params()

    def set_global_setting(self, key, value):
        self._rest().set_global_xdcr_param(key, value)

    def set_global_settings(self, settings):
        self._rest().set_global_xdcr_params(settings)

    def replication_status(self, repl):
        for task in self._rest(repl.get_src_cluster()).get_replications():
            if task.get("id") == repl.get_repl_id():
                return {"status": task.get("status"), "changes_left": task.get("changesLeft") or 0,
                        "errors": task.get("errors") or []}
        raise XDCRException("replication %s is not in pools/default/tasks" % repl.get_repl_id())


class CapellaXdcrOps(XdcrOps):
    implicit_remote_refs = True

    @staticmethod
    def _ids(repl):
        return (repl.get_src_cluster().target.context.capella_cluster_id,
                repl.get_dest_cluster().target.context.capella_cluster_id)

    @staticmethod
    def _api(repl):
        return CapellaXdcrApi(repl.get_src_cluster().target.context.client)

    def _rid(self, repl):
        if not getattr(repl, "capella_id", None):
            raise XDCRException("replication %s has no Capella id yet" % repl.get_repl_id())
        return repl.capella_id

    @staticmethod
    def _check_deletable(repl):
        """Refuse to delete a replication whose source is not a test bucket, such as the xdcr_anchor sentinel."""
        name = repl.get_src_bucket().name
        if not CAPELLA_TEST_BUCKET_RE.match(name):
            raise XDCRException("refusing to delete replication %s on Capella: source bucket %s is not a test "
                                "bucket name" % (repl, name))

    @staticmethod
    def _find(api, repl):
        """The replication for this source bucket, target cluster and target bucket, or None."""
        src_cid, tgt_cid = CapellaXdcrOps._ids(repl)
        return api.find(src_cid, repl.get_src_bucket().name, tgt_cid, repl.get_dest_bucket().name)

    def _submit(self, repl, params):
        """Delete a stale replication for the same pair, then post the create. Returns (job id, remaining params)."""
        src_cid, tgt_cid = self._ids(repl)
        api = self._api(repl)
        src_bucket, dest_bucket = repl.get_src_bucket().name, repl.get_dest_bucket().name
        with _as_op_error():
            stale = self._find(api, repl)
            if stale:
                self._check_deletable(repl)
                self.log.warning("replication %s/%s -> %s/%s already exists on Capella, deleting it first",
                                 src_cid, src_bucket, tgt_cid, dest_bucket)
                api.delete(src_cid, stale["id"])
            params = dict(params or {})
            create = {k: v for k, v in params.items() if k in CREATE_SETTING_KEYS}
            rest = {k: v for k, v in params.items() if k not in CREATE_SETTING_KEYS}
            return api.create_async(src_cid, src_bucket, tgt_cid, dest_bucket, create), rest

    def _finish(self, repl, job_id, rest):
        src_cid, _ = self._ids(repl)
        api = self._api(repl)
        with _as_op_error():
            rid = api.wait_job(src_cid, job_id)
            api.wait_status(src_cid, rid, {"running"})
        repl.capella_id = rid
        if rest:
            self.set_settings(repl, rest)
        return rid

    def create_replication(self, repl, xdcr_params):
        job_id, rest = self._submit(repl, xdcr_params)
        return goxdcr_repl_id(self._finish(repl, job_id, rest))

    def start_replications(self, repls):
        """Submit every create, then wait for each. One XdcrOpError names every failure; the others are started."""
        failures, jobs = [], []
        for repl in repls:
            try:
                jobs.append((repl,) + self._submit(repl, repl.get_create_params()))
            except XDCRException as e:
                # such as the refusal to delete a stale replication: the jobs already submitted are still awaited
                failures.append((repl, e if isinstance(e, XdcrOpError) else XdcrOpError(None, str(e), e)))
        for repl, job_id, rest in jobs:
            try:
                rid = self._finish(repl, job_id, rest)
            except XdcrOpError as e:
                failures.append((repl, e))
                continue
            repl.set_started(goxdcr_repl_id(rid), rid)
        if failures:
            raise XdcrOpError(failures[0][1].http_status, "; ".join(
                "%s: %s" % (repl, e.goxdcr_message) for repl, e in failures), failures[0][1].raw)

    def is_paused(self, repl, by_id=False):
        src_cid, _ = self._ids(repl)
        with _as_op_error():
            return str(self._api(repl).get(src_cid, self._rid(repl)).get("status") or "").lower() == "paused"

    def _pause_or_resume(self, repl, pause):
        src_cid, _ = self._ids(repl)
        api, rid = self._api(repl), self._rid(repl)
        with _as_op_error():
            if pause:
                api.pause(src_cid, rid)
                api.wait_status(src_cid, rid, {"paused"})
            else:
                api.start(src_cid, rid)
                api.wait_status(src_cid, rid, {"running"})

    def pause_resume_by_id(self, repl, value):
        self._pause_or_resume(repl, _truthy(value))

    def get_setting(self, repl, key):
        if key == PAUSE_REQUESTED:
            return self.is_paused(repl)
        src_cid, _ = self._ids(repl)
        api = self._api(repl)
        with _as_op_error():
            settings = api.get_settings(src_cid, self._rid(repl))
            if key in settings:
                return settings[key]
            # goxdcr leaves a setting out while it matches the global value
            global_settings = api.get_settings(src_cid, "")
        if key in global_settings:
            return global_settings[key]
        raise XDCRException("replication setting %s is in neither the replication nor the global settings" % key)

    def set_setting(self, repl, key, value):
        self.set_settings(repl, {key: value})

    def get_settings(self, repl):
        src_cid, _ = self._ids(repl)
        with _as_op_error():
            settings = dict(self._api(repl).get_settings(src_cid, self._rid(repl)))
        if PAUSE_REQUESTED not in settings:
            settings[PAUSE_REQUESTED] = self.is_paused(repl)
        return settings

    def set_settings(self, repl, settings):
        settings = dict(settings)
        pause = settings.pop(PAUSE_REQUESTED, None)
        if settings:
            src_cid, _ = self._ids(repl)
            with _as_op_error():
                self._api(repl).set_settings(src_cid, self._rid(repl), settings)
        if pause is not None:
            self._pause_or_resume(repl, _truthy(pause))

    def delete_replications(self, repls):
        for repl in repls:
            self._check_deletable(repl)
            src_cid, _ = self._ids(repl)
            api = self._api(repl)
            rid = getattr(repl, "capella_id", None)
            with _as_op_error():
                if not rid:
                    found = self._find(api, repl)
                    rid = found["id"] if found else None
                if rid:
                    api.delete(src_cid, rid)
            repl.capella_id = None

    def get_global_settings(self):
        context = self.src_cluster.target.context
        with _as_op_error():
            return CapellaXdcrApi(context.client).get_settings(context.capella_cluster_id, "")

    def set_global_setting(self, key, value):
        raise UnsupportedOnTarget(Capability.CLUSTER_SETTINGS)

    def set_global_settings(self, settings):
        raise UnsupportedOnTarget(Capability.CLUSTER_SETTINGS)

    def replication_status(self, repl):
        src_cid, _ = self._ids(repl)
        with _as_op_error():
            view = self._api(repl).get(src_cid, self._rid(repl))
        return {"status": view.get("status"), "changes_left": view.get("changesLeft") or 0,
                "errors": view.get("errors") or []}


def make_xdcr_ops(src_cluster):
    if src_cluster.target.is_capella:
        return CapellaXdcrOps(src_cluster)
    return OnPremXdcrOps(src_cluster)
