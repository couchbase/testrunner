"""Self-contained client for the Capella internal v2 control-plane API.

One session JWT per client (basic-auth login on POST /sessions), re-login once on a 401. Generic cluster, bucket,
allowlist and database-user calls live here; XDCR endpoints go in a separate module on top of `request()`.
Every log line and every CapellaApiError message passes through redact().
"""

import base64
import html
import json
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, quote_plus

import requests

import logger

_SECRETS = set()
_SECRETS_LOCK = threading.Lock()
_ERR_TEXT_MAX = 500


def add_secret(value):
    """Register a secret and its URL-, JSON-, HTML- and Go-escaped forms for redaction."""
    if not value or len(value) < 4:
        return

    def go_esc(s):
        return s.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
    variants = {value, quote(value, safe=""), quote_plus(value), html.escape(value, quote=True),
                json.dumps(value)[1:-1], go_esc(value), go_esc(json.dumps(value)[1:-1])}
    with _SECRETS_LOCK:
        _SECRETS.update(v for v in variants if v)


def redact(text):
    """Replace every registered secret in `text` with ***."""
    if text is None:
        return ""
    text = str(text)
    with _SECRETS_LOCK:
        secrets = sorted(_SECRETS, key=len, reverse=True)
    for s in secrets:
        text = text.replace(s, "***")
    return text


def b64url(name):
    """Capella bucket IDs are Go base64.URLEncoding (padded)."""
    return base64.urlsafe_b64encode(name.encode()).decode()


class CapellaApiError(Exception):
    """A failed control-plane call. status is None for a transport error."""

    def __init__(self, method, path, status, body_text):
        self.method, self.path, self.status = method, path, status
        self.error_type = None
        text = "" if body_text is None else str(body_text)
        message = text
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            et = parsed.get("errorType")
            self.error_type = et if isinstance(et, str) else None
            if parsed.get("message"):
                message = str(parsed["message"])
        self.message = redact(message)[:_ERR_TEXT_MAX]
        super().__init__("%s %s -> %s%s: %s" % (
            method, redact(path), "transport error" if status is None else status,
            " (%s)" % self.error_type if self.error_type else "", self.message))


TRANSIENT_STATUSES = (502, 503, 504)


def is_transient(err):
    """A gateway blip or transport error that a poll loop should ride out; 4xx and 500 are real answers."""
    return isinstance(err, CapellaApiError) and (err.status is None or err.status in TRANSIENT_STATUSES)


def note_transient(log, what, err):
    log.warning("transient control-plane error waiting for %s, polling on: %s %s",
                what, "transport error" if err.status is None else err.status, err.message)


class CapellaV2Client(object):

    def __init__(self, internal_url, tenant_id, project_id, user, password, timeout=120, wait_scale=1.0):
        self.internal_url = internal_url.rstrip("/")
        self.tenant_id, self.project_id = tenant_id, project_id
        self.user, self.password = user, password
        self.timeout, self.wait_scale = timeout, wait_scale
        self.log = logger.Logger.get_logger()
        self.http = requests.Session()
        self.jwt = None
        add_secret(password)

    @classmethod
    def from_capella_config(cls, capella):
        """Build from a normalised [capella] dict."""
        add_secret(capella.get("token_for_internal_support"))
        return cls(capella["pod"].replace("https://cloud", "https://", 1), capella["tenant_id"],
                   capella["project_id"], capella["capella_user"], capella["capella_pwd"])

    def redact(self, text):
        return redact(text)

    # ------------------------------------------------------------------ transport

    def _login(self):
        path = "/sessions"
        self.log.debug("capella POST %s (login)", path)
        try:
            r = self.http.post(self.internal_url + path, auth=(self.user, self.password), timeout=60)
        except requests.RequestException as e:
            self.log.warning(redact("capella login transport error: %s: %s" % (type(e).__name__, e)))
            raise CapellaApiError("POST", path, None, "%s: %s" % (type(e).__name__, e))
        if r.status_code >= 300:
            self.log.warning(redact("capella login failed: HTTP %s" % r.status_code))
            raise CapellaApiError("POST", path, r.status_code, r.text)
        try:
            jwt = r.json().get("jwt")
        except (ValueError, AttributeError):
            jwt = None
        if not jwt:
            raise CapellaApiError("POST", path, r.status_code, "session login returned no jwt")
        add_secret(jwt)
        self.jwt = jwt

    def _send(self, method, path, body, form, timeout):
        headers = {"Authorization": "Bearer %s" % self.jwt}
        if body is not None:
            headers["Content-Type"] = "application/json"
        self.log.debug("capella %s %s", method, redact(path))
        try:
            r = self.http.request(method, self.internal_url + path, headers=headers,
                                  data=json.dumps(body) if body is not None else form,
                                  timeout=timeout or self.timeout)
        except requests.RequestException as e:
            self.log.warning(redact("capella %s %s transport error: %s: %s" % (method, path, type(e).__name__, e)))
            raise CapellaApiError(method, path, None, "%s: %s" % (type(e).__name__, e))
        self.log.debug(redact("capella %s %s -> %s" % (method, path, r.status_code)))
        return r.status_code, r.text

    def request(self, method, path, body=None, form=None, timeout=None, ok=(200, 201, 202, 204)):
        """Returns (status, parsed JSON or None, text). A 401 triggers one re-login and one retry, no more."""
        if self.jwt is None:
            self._login()
        status, text = self._send(method, path, body, form, timeout)
        if status == 401:
            self._login()
            status, text = self._send(method, path, body, form, timeout)
        if status not in ok:
            self.log.warning(redact("capella %s %s failed: HTTP %s %s" % (method, path, status, text))[:200])
            raise CapellaApiError(method, path, status, text)
        try:
            parsed = json.loads(text) if text else None
        except ValueError:
            parsed = None
        return status, parsed, text

    # ------------------------------------------------------------------ clusters

    def cluster_path(self, cluster_id, suffix=""):
        return "/v2/organizations/%s/projects/%s/clusters/%s%s" % (
            self.tenant_id, self.project_id, cluster_id, suffix)

    def cluster_info(self, cluster_id):
        return self.request("GET", self.cluster_path(cluster_id))[1]["data"]

    def cluster_srv(self, cluster_id):
        return self.cluster_info(cluster_id)["connect"]["srv"]

    def cluster_nodes(self, cluster_id):
        _, js, _ = self.request("GET", self.cluster_path(cluster_id, "/nodes"))
        return [n["data"] for n in js["data"]]

    def trusted_cas_pem(self, cluster_id):
        _, js, _ = self.request("GET", "/v2/databases/%s/proxy/pools/default/trustedCAs" % cluster_id)
        return "".join(ca["pem"] for ca in js)

    def add_allowlist(self, cluster_id, cidr, comment, expires_days=7):
        """Add an allowlist entry; an existing CIDR counts as success."""
        expires = (datetime.now(timezone.utc) + timedelta(days=expires_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
        body = {"create": [{"cidr": cidr, "comment": comment, "expiresAt": expires}]}
        try:
            self.request("POST", self.cluster_path(cluster_id, "/allowlists-bulk"), body=body)
        except CapellaApiError as e:
            if not (e.status == 422 and e.error_type == "ErrAllowListsCreateDuplicateCIDR"):
                raise

    def ensure_db_user(self, cluster_id, name, password):
        """Create a data_reader/data_writer database user. True = created, False = already existed."""
        add_secret(password)
        body = {"name": name, "password": password, "permissions": {"data_reader": {}, "data_writer": {}}}
        try:
            self.request("POST", self.cluster_path(cluster_id, "/users"), body=body)
        except CapellaApiError as e:
            if e.status == 422 and e.error_type == "ErrDataplaneUserNameExists":
                return False
            raise
        return True

    # ------------------------------------------------------------------ buckets

    def _bucket_path(self, cluster_id, name, suffix=""):
        return self.cluster_path(cluster_id, "/buckets/%s%s" % (b64url(name), suffix))

    def _wait(self, what, done, wait_s):
        deadline = time.time() + wait_s * self.wait_scale
        last = None
        while True:
            try:
                if done():
                    return
            except CapellaApiError as e:
                if not is_transient(e):
                    raise
                last = e
                note_transient(self.log, what, e)
            if time.time() > deadline:
                raise TimeoutError("timed out waiting for %s%s" % (
                    what, "" if last is None else " (last transient error: %s)" % last))
            time.sleep(10 * self.wait_scale)

    def get_bucket(self, cluster_id, name):
        status, js, _ = self.request("GET", self._bucket_path(cluster_id, name), ok=(200, 404))
        return js["data"] if status == 200 else None

    def create_bucket(self, cluster_id, spec, wait_s=300):
        self.request("POST", self.cluster_path(cluster_id, "/buckets"), body=spec)
        self._wait("bucket %s on %s" % (spec["name"], cluster_id),
                   lambda: self.get_bucket(cluster_id, spec["name"]) is not None, wait_s)

    def update_bucket(self, cluster_id, name, changes, wait_s=180):
        """PUT needs the full updatable payload, so start from the bucket's current values."""
        current = self.get_bucket(cluster_id, name)
        if current is None:
            raise CapellaApiError("PUT", self._bucket_path(cluster_id, name), 404, "bucket %s not found" % name)
        # The v2 PUT rejects a partial payload, so the five required fields are always sent.
        payload = {"memoryAllocationInMb": current.get("memoryAllocationInMb") or 200,
                   "replicas": current.get("replicas") if current.get("replicas") is not None else 1,
                   "flush": bool(current.get("flush")),
                   "durabilityLevel": current.get("durabilityLevel") or "none",
                   "timeToLive": current.get("timeToLive")}
        payload.update(changes)
        self.request("PUT", self._bucket_path(cluster_id, name), body=payload)

        def applied():
            b = self.get_bucket(cluster_id, name) or {}
            return all(k in b and b[k] == v for k, v in changes.items())
        self._wait("bucket %s update on %s" % (name, cluster_id), applied, wait_s)

    def delete_bucket(self, cluster_id, name, wait_s=300):
        self.request("DELETE", self._bucket_path(cluster_id, name), ok=(200, 202, 204, 404))
        self._wait("bucket %s deletion on %s" % (name, cluster_id),
                   lambda: self.get_bucket(cluster_id, name) is None, wait_s)

    def flush_bucket(self, cluster_id, name):
        self.request("POST", self._bucket_path(cluster_id, name, "/flush"))
