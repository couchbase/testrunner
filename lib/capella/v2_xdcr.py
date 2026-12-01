"""XDCR endpoints of the Capella internal v2 API, on top of the generic CapellaV2Client.

Replication is administered through the control plane: async create plus job polling, status, pause/start, delete,
and a settings passthrough to goxdcr. A failed call raises CapellaApiError; a failed list is never read as "empty".
"""

import base64
import json
import time

import logger
from lib.capella.v2_client import CapellaApiError, b64url, is_transient, note_transient

SETTINGS_PREFIX = "Unable to get or set replication settings. "
# Settings the create call accepts (all three took effect at create on sbx-5, 8.0.3); the rest go through
# set_settings after the replication exists.
CREATE_SETTING_KEYS = ("filterExpression", "priority", "checkpointInterval")
TERMINAL_JOB_STATES = ("complete", "failed", "skipped", "killed", "notfound")


def goxdcr_repl_id(capella_id):
    """Capella replication ids are padded base64url of the goxdcr id."""
    return base64.urlsafe_b64decode(capella_id + "=" * (-len(capella_id) % 4)).decode()


def form_encode(value):
    """Form value for a goxdcr setting. Never lower-cased: goxdcr enums are case-sensitive."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def goxdcr_message(err):
    """The goxdcr text of a failed settings call, without the control plane's prefix."""
    text = err.message or ""
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict) and parsed.get("message"):
        text = str(parsed["message"])
    if text.startswith(SETTINGS_PREFIX):
        text = text[len(SETTINGS_PREFIX):]
    return text.rstrip()


def _unwrap(js):
    """Responses come bare or under `data`."""
    if isinstance(js, dict) and isinstance(js.get("data"), dict):
        return js["data"]
    return js if isinstance(js, dict) else {}


class CapellaXdcrApi(object):

    def __init__(self, client):
        self.client = client
        self.log = logger.Logger.get_logger()

    def _scaled(self, seconds):
        return seconds * self.client.wait_scale

    def _path(self, src_cid, suffix):
        return self.client.cluster_path(src_cid, suffix)

    # ------------------------------------------------------------------ list / find / get

    def list(self, src_cid):
        _, js, _ = self.client.request("GET", self._path(src_cid, "/xdcr"))
        items = js.get("data") if isinstance(js, dict) else None
        if not isinstance(items, list):
            raise CapellaApiError("GET", self._path(src_cid, "/xdcr"), 200, "replication list has no data array")
        return [i["data"] if isinstance(i, dict) and isinstance(i.get("data"), dict) else i for i in items]

    def find(self, src_cid, src_bucket, tgt_cid, tgt_bucket=None):
        """The replication from src_bucket to cluster tgt_cid, or None. Pass tgt_bucket to match the target bucket
        too, the last part of the goxdcr id the Capella id encodes; without it, the first replication to any bucket
        of tgt_cid matches."""
        for r in self.list(src_cid):
            if (((r.get("source") or {}).get("bucket") or {}).get("name") != src_bucket
                    or ((r.get("target") or {}).get("cluster") or {}).get("id") != tgt_cid):
                continue
            if tgt_bucket is None:
                return r
            try:
                if goxdcr_repl_id(r["id"]).rsplit("/", 1)[1] == tgt_bucket:
                    return r
            except (KeyError, ValueError, IndexError):
                continue
        return None

    def get(self, src_cid, repl_id):
        _, js, _ = self.client.request("GET", self._path(src_cid, "/xdcr/%s" % repl_id))
        return _unwrap(js)

    def wait_status(self, src_cid, repl_id, wanted, timeout=1200, poll=15):
        wanted = {w.lower() for w in wanted}
        deadline = time.time() + self._scaled(timeout)
        status = ""
        while True:
            try:
                status = str(self.get(src_cid, repl_id).get("status") or "").lower()
                if status in wanted:
                    return status
            except CapellaApiError as e:
                if not is_transient(e):
                    raise
                note_transient(self.log, "replication %s on %s" % (repl_id, src_cid), e)
            if time.time() > deadline:
                raise TimeoutError("replication %s on %s is %r, wanted %s" % (repl_id, src_cid, status, sorted(wanted)))
            time.sleep(self._scaled(poll))

    # ------------------------------------------------------------------ create

    def create_async(self, src_cid, src_bucket, tgt_cid, tgt_bucket, settings):
        """POST /xdcrAsync. Returns the job id."""
        body = {"direction": "one-way", "sourceBucket": b64url(src_bucket),
                "target": {"type": "capella", "cluster": tgt_cid, "bucket": b64url(tgt_bucket)},
                "settings": settings}
        _, js, _ = self.client.request("POST", self._path(src_cid, "/xdcrAsync"), body=body, timeout=600)
        job_id = _unwrap(js).get("jobId") if js else None
        if not job_id:
            raise CapellaApiError("POST", self._path(src_cid, "/xdcrAsync"), 200, "no jobId in the response")
        return job_id

    def wait_job(self, src_cid, job_id, timeout=1200, poll=15):
        """Follow the job to a terminal state; returns the Capella replication id.

        The control plane enforces the peering cooldown and its locks inside the job by rescheduling it, so a rising
        attemptNo while pending only means waiting. Three consecutive failed polls raise."""
        path = self._path(src_cid, "/xdcrCheckAsyncJob/%s" % job_id)
        deadline = time.time() + self._scaled(timeout)
        errors, job, last_status = 0, {}, None
        while True:
            try:
                last_status, js, _ = self.client.request("GET", path)
                errors = 0
            except CapellaApiError as e:
                errors += 1
                last_status = e.status
                if errors >= 3:
                    raise
            else:
                job = _unwrap(js)
                state = str(job.get("state") or "").lower()
                self.log.info("capella xdcr job %s state=%s attempt=%s", job_id, state, job.get("attemptNo"))
                if state == "complete":
                    if not job.get("replicationId"):
                        raise CapellaApiError("GET", path, last_status, "job %s complete without a replicationId" % job_id)
                    return job["replicationId"]
                if state in TERMINAL_JOB_STATES:
                    raise CapellaApiError("GET", path, last_status, "async job %s ended %s: %s" % (
                        job_id, state, job.get("error")))
            if time.time() > deadline:
                raise CapellaApiError("GET", path, last_status, "async job %s still %s after %ss" % (
                    job_id, job.get("state"), timeout))
            time.sleep(self._scaled(poll))

    # ------------------------------------------------------------------ lifecycle

    def pause(self, src_cid, repl_id):
        self.client.request("POST", self._path(src_cid, "/xdcr/%s/pause" % repl_id))

    def start(self, src_cid, repl_id):
        self.client.request("POST", self._path(src_cid, "/xdcr/%s/start" % repl_id))

    def delete(self, src_cid, repl_id, timeout=600):
        """204, a 500 XDCRNonFatalJobError (the delete carries on in the background) or 404 all count; the list decides,
        and a list failure raises."""
        path = self._path(src_cid, "/xdcr/%s" % repl_id)
        try:
            self.client.request("DELETE", path, timeout=120)
        except CapellaApiError as e:
            if not (e.status == 404 or (e.status is not None and e.status >= 500
                                        and e.error_type == "XDCRNonFatalJobError")):
                raise
        deadline = time.time() + self._scaled(timeout)
        while True:
            try:
                if not [r for r in self.list(src_cid) if r.get("id") == repl_id]:
                    return
            except CapellaApiError as e:
                if not is_transient(e):
                    raise
                note_transient(self.log, "deletion of replication %s on %s" % (repl_id, src_cid), e)
            if time.time() > deadline:
                raise TimeoutError("replication %s on %s still listed after %ss" % (repl_id, src_cid, timeout))
            time.sleep(self._scaled(10))

    # ------------------------------------------------------------------ settings

    def get_settings(self, src_cid, repl_id):
        """repl_id="" gives the global settings."""
        _, js, _ = self.client.request("GET", self._path(src_cid, "/xdcrSettings/%s" % repl_id))
        return _unwrap(js)

    def set_settings(self, src_cid, repl_id, settings, readback_timeout=20):
        """Form-encoded POST. A slow goxdcr gives 422 'timeout' although the change may apply, so that case polls the
        settings until every key reads back as sent, or raises the original error."""
        form = {k: form_encode(v) for k, v in settings.items()}
        try:
            self.client.request("POST", self._path(src_cid, "/xdcrSettings/%s" % repl_id), form=form)
            return
        except CapellaApiError as e:
            if not (e.status == 422 and "timeout exceeded" in (e.message or "").lower()):
                raise
            err = e
        deadline = time.time() + self._scaled(readback_timeout)
        while True:
            current = self.get_settings(src_cid, repl_id)
            if all(k in current and form_encode(current[k]) == form[k] for k in form):
                self.log.info("capella xdcr settings applied despite the timeout: %s", sorted(form))
                return
            if time.time() > deadline:
                raise err
            time.sleep(self._scaled(2))
