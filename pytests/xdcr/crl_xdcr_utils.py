"""Helpers for the XDCR CRL suite.

Kept separate from crlXDCR.py so the test module carries test logic only.
"""
import datetime
import json
import os
import re
import shlex
import tempfile
import time

import logger
import paramiko
from membase.api.rest_client import RestConnection
from remote.remote_util import RemoteMachineHelper, RemoteMachineShellConnection
from security.x509_multiple_CA_util import x509main
from testconstants import WIN_COUCHBASE_LOGS_PATH
from xdcr.xdcrnewbasetests import NodeHelper

log = logger.Logger.get_logger()

# A fresh connection's first command can die on these while the node is
# healthy: seen twice against 8.5.0-1510, seconds after a rebalance the node
# took part in, an EOFError on the first SSH command to it.
SSH_TRANSPORT_ERRORS = (EOFError, paramiko.SSHException)

INBOX_SUBDIR = "inbox"
CLIENT_CHAIN_FILE = "client_chain.pem"
CLIENT_KEY_FILE = "client_pkey.key"
CA_SUBDIR = "CA"
CA_FILE = "ca.pem"

# ns_server's access log of every REST request a node answered, its peers'
# included. It already holds every http_access.log line, so reading both
# counts each request twice.
HTTP_ACCESS_INTERNAL_LOG = "http_access_internal.log"
# Logs whose lines carry the access-log timestamp, `<client> <ident> <user>
# [01/Dec/2026:21:33:38 +0000] "<request>" <status> ...` (M5), in whole
# seconds.
ACCESS_LOGS = (HTTP_ACCESS_INTERNAL_LOG,)
# The audit log: one JSON event per line, its own ISO-8601 `timestamp` field
# in it (ns_server writes UTC, goxdcr the node's zone: goxdcr totoro
# log/logger.go:387-390). current-audit.log is the link to the file being
# written, `<host>-<time>-audit.log`; audit.log is a placeholder nothing
# writes, and the link is gone while audit is off (the backup-service and
# audit-config suites' notes). So a read reaches the file being written now
# and no file rotated away before it.
# Measured on 8.5.0-1510 (SEC-5): this name and the field; with audit put
# back off the file is left as `<host>-<time>-audit.log`.
AUDIT_LOG = "current-audit.log"
AUDIT_LOGS = (AUDIT_LOG,)
# goxdcr_log_count(lines=True): the most lines it returns (more raise), and
# how long it waits before reading again when the last line read is one
# its writer has not finished.
WINDOW_LINES_MAX = 10000
LAST_LINE_REREAD = 2
# Logs whose lines the `since` window of goxdcr_log_count can read: the
# ACCESS_LOGS, the AUDIT_LOGS, and those whose every line starts with an
# ISO-8601 timestamp. ns_server's info.log starts `[ns_server:info,<time>`
# and would silently count 0 in a window.
TIMESTAMPED_LOGS = (("goxdcr.log", "memcached.log") + ACCESS_LOGS
                    + AUDIT_LOGS)
# Logs with no live file of a fixed name: memcached writes only
# memcached.log.<n>.txt.
ROTATED_ONLY_LOGS = ("memcached.log",)

# goxdcr's own leading log timestamp. A multi-line log entry's
# CONTINUATION fragment (starting 'map[...]', 'sendPeerToPeerReq(...)',
# etc.) has no such prefix, and must be skipped rather than have its own
# leading token read as a time (M8).
_TIMESTAMP_PREFIX = re.compile(r"^\d{4}-\d\d-\d\dT")
# An ACCESS_LOGS line's timestamp: the first bracketed one, which follows
# the client, ident and user fields.
_ACCESS_TIMESTAMP = re.compile(r"\[(\d\d/\w{3}/\d{4}:[\d:]{8} [+-]\d{4})\]")
_ACCESS_TIMESTAMP_FORMAT = "%d/%b/%Y:%H:%M:%S %z"


def _parse_iso_timestamp(token):
    """Parse an ISO-8601 timestamp into a timezone-AWARE datetime.

    Accepts both spellings this suite has to reconcile:
    `2026-09-14T06:00:14.123Z` (UTC, what `_read_node_started_utc` produces)
    and `2026-09-13T23:09:54.969-07:00` (local time plus offset, what goxdcr
    actually writes). A token with no zone at all is read as UTC.

    Python 3.10's `datetime.fromisoformat` does not accept a trailing 'Z'
    (that arrived in 3.11), so the 'Z' is rewritten to '+00:00' first --
    do not "simplify" that away, the suite runs on 3.10.13.

    Returns None when `token` is not a timestamp at all; callers decide
    whether that is benign (a continuation fragment) or a hard error.
    """
    token = token.strip()
    if token.endswith("Z") or token.endswith("z"):
        token = token[:-1] + "+00:00"
    try:
        parsed = datetime.datetime.fromisoformat(token)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed


def _line_is_at_or_after(line, since, log_name="goxdcr.log"):
    """True when `line`'s own leading timestamp is at or after `since`.

    Compares ABSOLUTE INSTANTS, never strings. The obvious shortcut -- a
    lexicographic `line.split()[0] >= since` -- is wrong and silently
    returns 0 matches forever on any node whose clock is not set to UTC,
    which is what made every "the phrase must appear" assertion in this
    suite fail on the QE fleet while the product was behaving correctly:
    goxdcr timestamps a line in the NODE's own zone (`/etc/timezone` is
    `US/Pacific` there, so `2026-09-13T23:09:54.969-07:00`) while `since`
    is UTC (`2026-09-14T06:00:14.123Z`). Those two name the SAME instant,
    but '2026-09-13...' sorts below '2026-09-14...', so the line -- and
    every other line in the window -- was discarded.

    A continuation fragment (no leading timestamp) is not a log line and
    returns False, as before (M8). A line that DOES start with something
    timestamp-shaped but cannot be parsed raises: silently dropping such a
    line is precisely the failure mode above, and a count that quietly
    goes to zero reads as a product bug rather than a fixture bug.

    `since` may be an ISO-8601 string or an already-parsed aware datetime
    (`goxdcr_log_count` parses it once, up front, so a malformed value
    fails even on a run where no line matches the pattern at all).

    An ACCESS_LOGS line is stamped in whole seconds, so it is compared with
    `since` truncated to the second: a line logged in `since`'s own second
    counts, even when it came a fraction of a second before it. Read as the
    `until` of a count, the same truncation leaves out a line of `until`'s
    own second.
    """
    if log_name in ACCESS_LOGS:
        return _access_line_is_at_or_after(line, since, log_name)
    if log_name in AUDIT_LOGS:
        return _audit_line_is_at_or_after(line, since, log_name)
    if not _TIMESTAMP_PREFIX.match(line):
        return False
    token = line.split(" ", 1)[0]
    stamp = _parse_iso_timestamp(token)
    if stamp is None:
        raise ValueError(
            "could not parse the leading timestamp {0!r} of {1} line "
            "{2!r} -- refusing to silently drop it from the `since` "
            "window".format(token, log_name, line[:200]))
    return stamp >= _since_stamp(since)


def _access_line_is_at_or_after(line, since, log_name):
    """`_line_is_at_or_after` for an ACCESS_LOGS line. Every line of those
    logs is stamped and none spans lines, so one whose stamp cannot be found
    or read raises rather than drop out of the window."""
    found = _ACCESS_TIMESTAMP.search(line)
    stamp = None
    if found:
        try:
            stamp = datetime.datetime.strptime(found.group(1),
                                               _ACCESS_TIMESTAMP_FORMAT)
        except ValueError:
            pass
    if stamp is None:
        raise ValueError(
            "could not read the timestamp of {0} line {1!r} -- refusing to "
            "silently drop it from the `since` window".format(
                log_name, line[:200]))
    return stamp >= _since_stamp(since).replace(microsecond=0)


def _audit_line_is_at_or_after(line, since, log_name):
    """`_line_is_at_or_after` for an AUDIT_LOGS line, by the event's own
    top-level `timestamp` (a nested one, in an event's payload, is not the
    event's). Every line is one event with that field, so a line whose
    field cannot be read raises rather than drop out of the window."""
    stamp = None
    try:
        stamp = _parse_iso_timestamp(json.loads(line)["timestamp"])
    except (ValueError, KeyError, TypeError, AttributeError):
        pass
    if stamp is None:
        raise ValueError(
            "could not read the timestamp of {0} line {1!r} -- refusing to "
            "silently drop it from the `since` window".format(
                log_name, line[:200]))
    return stamp >= _since_stamp(since)


def _since_stamp(since):
    """`since`, an ISO-8601 string or an aware datetime, as the latter."""
    since_stamp = since if isinstance(
        since, datetime.datetime) else _parse_iso_timestamp(since)
    if since_stamp is None:
        raise ValueError(
            "could not parse `since` value {0!r} as an ISO-8601 "
            "timestamp".format(since))
    return since_stamp


def _is_windows(shell):
    """True when `shell` is connected to a Windows (cygwin) node."""
    return shell.info.type.lower() == "windows"


def _inbox_path(shell):
    """Absolute inbox path on the node `shell` is connected to.

    On Windows this is x509main.WININSTALLPATH + 'inbox', the spelling the
    security suite (and crl_base) already hand to sftp there. It contains a
    space, so a shell command built from it must quote it.
    """
    if _is_windows(shell):
        return x509main.WININSTALLPATH + INBOX_SUBDIR
    return "/opt/couchbase/var/lib/couchbase/" + INBOX_SUBDIR


def install_internal_client_cert(server, chain_pem, key_pem, reload=True):
    """Install an internal client certificate into `server`'s inbox.

    This is the certificate XDCR presents on its intra-cluster surfaces. It is
    NOT the node certificate: x509main handles chain.pem/pkey.key, this handles
    client_chain.pem/client_pkey.key, and the two are reloaded by different
    REST endpoints.

    Both files must be mode 600 and owned by `couchbase`, or the reload is
    rejected.

    Args:
        chain_pem: PEM bytes or str of the client cert (leaf first, CA after)
        key_pem: PEM bytes or str of the matching private key
        reload: call POST /node/controller/reloadClientCertificate afterwards

    Returns:
        True when the certificate is in place (and reloaded, if asked).
    """
    if isinstance(chain_pem, bytes):
        chain_pem = chain_pem.decode()
    if isinstance(key_pem, bytes):
        key_pem = key_pem.decode()

    shell = RemoteMachineShellConnection(server)
    try:
        inbox = _inbox_path(shell)
        shell.create_directory(inbox)
        for filename, content in ((CLIENT_CHAIN_FILE, chain_pem),
                                  (CLIENT_KEY_FILE, key_pem)):
            local = tempfile.NamedTemporaryFile(
                mode="w", suffix=".pem", delete=False)
            try:
                local.write(content)
                local.close()
                shell.copy_file_local_to_remote(
                    local.name, "{0}/{1}".format(inbox, filename))
            finally:
                os.unlink(local.name)
        # Linux only: a Windows node has no `couchbase` account to chown to.
        if not _is_windows(shell):
            shell.execute_command(
                "chmod 600 {0}/{1} {0}/{2} && chown couchbase:couchbase "
                "{0}/{1} {0}/{2}".format(inbox, CLIENT_CHAIN_FILE, CLIENT_KEY_FILE))
    finally:
        shell.disconnect()

    if reload:
        status, _, _ = RestConnection(server).reload_client_certificate()
        return bool(status)
    return True


def install_ca_cert(server, ca_pem, load=True, filename=CA_FILE):
    """Install a trusted CA certificate into `server`'s inbox/CA folder.

    `RestConnection.load_trusted_CAs()` loads every .pem file it finds in
    inbox/CA -- it reads a directory, not a single file -- so the CA must be
    written there before that call is made. An empty (or missing) inbox/CA
    directory fails *silently*: loadTrustedCAs still returns success, the
    cluster simply ends up trusting nothing, and every certificate presented
    afterwards is rejected by a handshake failure that gives no hint the CA
    was never installed. Call this before load_trusted_CAs(), not after.

    Unlike the private key in install_internal_client_cert, ca.pem is a
    public certificate: mode 644, not 600.

    Args:
        ca_pem: PEM bytes or str of the CA certificate
        load: call POST /node/controller/loadTrustedCAs afterwards
        filename: the file in inbox/CA. A second CA needs its own name, or
            it replaces the first one's file (the first stays trusted, but
            is no longer there for the next load).

    Returns:
        True when the CA certificate is in place (and loaded, if asked).
    """
    if isinstance(ca_pem, bytes):
        ca_pem = ca_pem.decode()

    shell = RemoteMachineShellConnection(server)
    try:
        inbox = _inbox_path(shell)
        ca_dir = "{0}/{1}".format(inbox, CA_SUBDIR)
        # sftp.mkdir is not recursive: ensure the parent exists first in case
        # this runs before any internal client cert has been installed.
        shell.create_directory(inbox)
        shell.create_directory(ca_dir)
        local = tempfile.NamedTemporaryFile(
            mode="w", suffix=".pem", delete=False)
        try:
            local.write(ca_pem)
            local.close()
            shell.copy_file_local_to_remote(
                local.name, "{0}/{1}".format(ca_dir, filename))
        finally:
            os.unlink(local.name)
        # Linux only: a Windows node has no `couchbase` account to chown to.
        if not _is_windows(shell):
            shell.execute_command(
                "chmod 644 {0}/{1} && chown couchbase:couchbase {0}/{1}".format(
                    ca_dir, filename))
    finally:
        shell.disconnect()

    if load:
        status, _ = RestConnection(server).load_trusted_CAs()
        return bool(status)
    return True


def delete_inbox_contents(server):
    """Best-effort removal of the three files this suite writes into
    `server`'s inbox: the internal client cert pair (CLIENT_CHAIN_FILE,
    CLIENT_KEY_FILE) and everything under inbox/CA.

    Mirrors the ordering `pytests/security/x509_multiple_CA_util.py`'s
    `X509main.teardown_certs` uses for the security suite's own PKI
    teardown: wipe the inbox FIRST, before the REST calls
    (regenerateCertificate/deleteTrustedCA) that follow this in
    `crlXDCR.py`'s `_reset_node_pki`. Doing it in the other order leaves a
    stale client_chain.pem behind, signed by a CA the REST call just
    deleted -- exactly the cert this node keeps presenting on
    intra-cluster mTLS afterward (a node restart, or a later suite
    enabling node encryption, then finds nobody trusts it).

    `load_trusted_CAs` loads EVERY .pem file it finds in inbox/CA (see
    `install_ca_cert`), and `pytests/security/crl_base.py`'s
    `_trust_ca_on_cluster` writes its own crl_test_ca.pem into that same
    directory. Leaving our ca.pem behind after the REST delete_trusted_CA
    call means a later run of the security suite silently re-trusts a CA
    this suite's REST call had just removed -- and, symmetrically, leaves
    that suite's own CA to leak into ours on the next run. Wiping all of
    inbox/CA here (not just our own file) closes both directions.

    Unlike x509_multiple_CA_util's teardown, this removes only the FILES
    -- never the `inbox` directory (or `inbox/CA`) itself. Other suites
    and ns_server both expect `inbox` to exist as a directory.

    Best-effort: an unreachable node must not abort the caller's sweep
    across the rest of the fleet, so this connects with
    `exit_on_failure=False` -- the default would otherwise SIGKILL this
    entire process on one unreachable node (see
    `RemoteMachineShellConnection.ssh_connect_with_retries`). This still
    RAISES on failure, so the caller (`_reset_node_pki`) can log it, the
    same way it already logs a failed `refresh_certificate()` call.
    """
    shell = RemoteMachineShellConnection(server, exit_on_failure=False)
    try:
        inbox = _inbox_path(shell)
        ca_dir = "{0}/{1}".format(inbox, CA_SUBDIR)
        # shlex.quote leaves the Linux path as-is; the Windows one has a space.
        shell.execute_command(
            "rm -f {0}/{1} {0}/{2}; rm -rf {3}/*".format(
                shlex.quote(inbox), CLIENT_CHAIN_FILE, CLIENT_KEY_FILE,
                shlex.quote(ca_dir)))
    finally:
        shell.disconnect()


def goxdcr_log_count(server, pattern, since=None, log_name="goxdcr.log",
                     exclude=None, until=None, lines=False):
    """Count matches of `pattern` across `log_name`* on `server`.

    NodeHelper.check_goxdcr_log cannot be used for counting. It returns
    len(lines) from the grep output, which collapses to 1 when zgrep reports
    'Binary file ... matches' on a compressed rotated log, and it greps a glob
    so every line arrives filename-prefixed once the log has rotated. Both
    distort a count, and the second breaks any positional parse of the line.

    `zgrep -c` reports per-file counts as 'file:count' (or a bare count for a
    single file); summing $NF handles both.

    goxdcr.log is never truncated between tests or runs, so an all-time count
    (the `since=None` default) spans the machine's entire history, not just
    the current test -- residue from an earlier run/probe can fail a
    "must not appear" assertion forever, or silently pass a "must appear"
    assertion while the current test does nothing at all. `assert_no_cert_material_logged`
    is the one caller that deliberately wants the all-time count regardless
    (certificate material must never be logged at any point), so its default
    stays unchanged.

    Args:
        since: optional ISO-8601 timestamp string, e.g.
            '2026-09-01T21:27:00.727Z'. When given, only lines whose OWN
            leading timestamp is at or after `since` AS AN INSTANT are
            counted -- see `_line_is_at_or_after`, and do not revert that
            to a string comparison: goxdcr timestamps its lines in the
            NODE's own timezone, not UTC, so the two spellings of one
            instant do not sort alike.
        log_name: the log in the same directory (ns_server's "info.log"
            for one of its lines). The `since` window parses each line's
            own timestamp, so it works only for TIMESTAMPED_LOGS; an
            ACCESS_LOGS line's is in whole seconds (see
            `_line_is_at_or_after`). memcached.log exists only as rotated
            memcached.log.<n>.txt files; every `log_name`* file is searched.
        exclude: a fixed string, a compiled regular expression, or several;
            a matching line that also contains any of the strings, or that
            any of the expressions finds, is not counted. Needs `since` (the
            window reads each line).
        until: an ISO-8601 timestamp like `since`; only lines before it are
            counted. Needs `since`.
        lines: return the lines that would be counted, as zgrep gives
            them, instead of their count. Needs `since`. At most
            WINDOW_LINES_MAX, and an unfinished last line is read again
            once: see `_window_lines`.
    """
    if since is not None and log_name not in TIMESTAMPED_LOGS:
        raise ValueError("`since` is only supported for {0}, not "
                         "{1}".format(TIMESTAMPED_LOGS, log_name))
    if exclude is not None and since is None:
        raise ValueError("`exclude` needs `since`")
    if until is not None and since is None:
        raise ValueError("`until` needs `since`")
    if lines and since is None:
        raise ValueError("`lines` needs `since`")
    if isinstance(exclude, (str, re.Pattern)):
        exclude = (exclude,)
    # A log read retried cannot hide what the product did.
    return on_fresh_shell(
        server, "goxdcr_log_count",
        lambda shell: _goxdcr_log_count_on(shell, server, pattern, since,
                                           log_name, exclude, until, lines))


def on_fresh_shell(server, what, action):
    """`action(shell)` on a new SSH connection to `server`, closed again
    afterwards. When the transport fails (SSH_TRANSPORT_ERRORS) the action
    runs once more on another new connection, and the retry is logged with
    `what` and the node. Nothing else is retried.

    The connection is opened with exit_on_failure=False, like
    `delete_inbox_contents`: with the default, a node still unreachable
    after the constructor's own connect retries SIGKILLs the whole run --
    no tearDown, no xunit, and a node a test stopped stays stopped. Here
    the constructor raises a plain Exception instead, which is not
    retried, so the row fails and tearDown runs. A constructor that raises
    leaves no object to close: its transport is the one that failed."""
    for attempt in (1, 2):
        shell = None
        try:
            shell = RemoteMachineShellConnection(server, exit_on_failure=False)
            return action(shell)
        except SSH_TRANSPORT_ERRORS as error:
            if attempt == 2:
                raise
            log.warning("{0}: the SSH transport to {1} failed ({2}: {3}); "
                        "retrying once on a fresh connection".format(
                            what, server.ip, type(error).__name__, error))
        finally:
            if shell is not None:
                shell.disconnect()


def _parse_bound(name, value):
    """`value`, the `since` or `until` of a count, as an aware datetime."""
    stamp = _parse_iso_timestamp(value)
    if stamp is None:
        raise ValueError(
            "could not parse `{0}` value {1!r} as an ISO-8601 "
            "timestamp".format(name, value))
    return stamp


def _excluded(line, exclude):
    """True when `line` contains one of `exclude`'s strings or one of its
    compiled expressions finds a match in it."""
    return any(text in line if isinstance(text, str) else text.search(line)
               for text in exclude)


def _goxdcr_log_count_on(shell, server, pattern, since, log_name, exclude,
                         until=None, lines=False):
    """goxdcr_log_count over `shell`, a connection to `server`."""
    windows = _is_windows(shell)
    if windows:
        # The diag/eval log dir is a native path with a space in it, which
        # splits the unquoted glob below; use the cygwin spelling
        # NodeHelper.check_goxdcr_log uses on Windows. stderr is kept, not
        # discarded, so a missing zgrep or log file raises below instead
        # of reading as 0 matches.
        log_dir = WIN_COUCHBASE_LOGS_PATH.rstrip("/")
        discard_stderr = ""
    else:
        log_dir = NodeHelper.get_goxdcr_log_dir(server)
        discard_stderr = " 2>/dev/null"
        # stderr is discarded below, so an unreadable log or a bad log dir from
        # diag/eval would read as 0 matches and pass every "must not appear" check.
        if log_name in ROTATED_ONLY_LOGS:
            probe = ("for f in {0}/{1}.*; do test -r \"$f\" && "
                     "echo GOXDCR_LOG_READABLE && break; done")
        else:
            probe = "test -r {0}/{1} && echo GOXDCR_LOG_READABLE"
        readable, _ = shell.execute_command(
            probe.format(log_dir, log_name))
        if not readable or "GOXDCR_LOG_READABLE" not in str(readable[-1]):
            raise RuntimeError("{0} is not readable at {1} on {2}".format(
                log_name, log_dir, server.ip))
    if since is None:
        cmd = ("zgrep -c -- {0} {1}/{3}*{2} "
               "| awk -F: '{{s += $NF}} END {{print s + 0}}'").format(
                   shlex.quote(pattern), log_dir, discard_stderr,
                   log_name)
        output, error = shell.execute_command(cmd)
        if windows and error:
            raise RuntimeError(
                "{0} search failed on Windows node {1}: {2}".format(
                    log_name, server.ip, error))
        # awk always prints a number, so no output or a non-number is a failed read.
        try:
            return int(str(output[0]).strip())
        except (IndexError, ValueError):
            raise RuntimeError("{0} count on {1} returned {2}".format(
                log_name, server.ip, output))

    # `since` needs each matching line's own leading timestamp, not just
    # a count, so this greps for lines rather than -c. Two of zgrep's
    # multi-file/rotated-log quirks would otherwise corrupt that just as
    # they would a naive count: `-h` drops the filename prefix zgrep adds
    # once more than one goxdcr.log* file matches, so there is no
    # 'file:line' prefix to strip back off before reading the leading
    # timestamp; `--text` disables grep's binary-content heuristic so a
    # compressed rotated log always comes back as real lines instead of
    # collapsing to a single 'Binary file ... matches' placeholder with
    # no timestamp to compare.
    # Parse `since` BEFORE reading the log, not per line: a malformed
    # value must fail the test outright, including on a run where the
    # pattern matches nothing at all. Deferring it into the loop would
    # let a "must be 0" assertion pass vacuously on a bad `since` --
    # the same shape of silent-zero bug this window filter already had.
    since_stamp = _parse_bound("since", since)
    until_stamp = None if until is None else _parse_bound("until", until)

    cmd = "zgrep -h --text -- {0} {1}/{3}*{2}".format(
        shlex.quote(pattern), log_dir, discard_stderr, log_name)
    output, error = shell.execute_command(cmd)
    if windows and error:
        raise RuntimeError(
            "{0} search failed on Windows node {1}: {2}".format(
                log_name, server.ip, error))
    if lines:
        return _window_lines(shell, server, cmd, windows, output,
                             since_stamp, until_stamp, log_name, exclude)
    if not output:
        return 0
    count = 0
    for line in output:
        line = str(line)
        if exclude and _excluded(line, exclude):
            continue
        # M8 (continuation fragments) and the timezone comparison both
        # live in `_line_is_at_or_after` -- see there.
        if _line_is_at_or_after(line, since_stamp, log_name) and (
                until_stamp is None
                or not _line_is_at_or_after(line, until_stamp, log_name)):
            count += 1
    return count


def _window_lines(shell, server, cmd, windows, output, since_stamp,
                  until_stamp, log_name, exclude, reread=True):
    """The lines of `output`, what `cmd` printed, that the count would
    count: goxdcr_log_count's `lines=True`.

    The last line printed may be one its writer has not finished: auditd
    appends a JSON event, and a read can end in the middle of it. When that
    line's timestamp cannot be read, `cmd` runs once more,
    LAST_LINE_REREAD s later, and that answer decides; an unreadable line
    anywhere else raises at once, as the count does. (zgrep prints the
    files in name order: for AUDIT_LOG, one file through its link, the
    last line printed is the live file's last line.)

    More than WINDOW_LINES_MAX lines in the window raise, naming how many,
    rather than return a list a caller might take for all of them."""
    output = [str(line) for line in output or []]
    matched = []
    for index, line in enumerate(output):
        if exclude and _excluded(line, exclude):
            continue
        try:
            inside = _line_is_at_or_after(line, since_stamp, log_name) and (
                until_stamp is None
                or not _line_is_at_or_after(line, until_stamp, log_name))
        except ValueError:
            if not reread or index != len(output) - 1:
                raise
            log.warning("{0} on {1}: the last line read has no readable "
                        "timestamp yet; reading again in {2} s".format(
                            log_name, server.ip, LAST_LINE_REREAD))
            time.sleep(LAST_LINE_REREAD)
            again, error = shell.execute_command(cmd)
            if windows and error:
                raise RuntimeError(
                    "{0} search failed on Windows node {1}: {2}".format(
                        log_name, server.ip, error))
            return _window_lines(shell, server, cmd, windows, again,
                                 since_stamp, until_stamp, log_name,
                                 exclude, reread=False)
        if inside:
            matched.append(line)
    if len(matched) > WINDOW_LINES_MAX:
        raise RuntimeError(
            "{0} lines of {1} on {2} fall in the window, more than the {3} "
            "goxdcr_log_count returns: narrow the pattern or the "
            "window".format(len(matched), log_name, server.ip,
                            WINDOW_LINES_MAX))
    return matched


def wait_for_goxdcr_phrase(server, pattern, timeout=180, interval=10,
                           since=None, at_least=1, log_name="goxdcr.log"):
    """Poll goxdcr.log (or `log_name`, see `goxdcr_log_count`) until
    `pattern` appears `at_least` times, or `timeout` expires.

    The 'possible certificate revocation' line is emitted only after retry
    exhaustion — roughly 50s after the first failure on 8.1, never on the first
    error. Asserting immediately after the trigger reads a log that is correct
    but not yet written.

    Args:
        since: forwarded to `goxdcr_log_count` -- see there. Omitting it
            (the default) means a phrase already sitting in the log from
            before this poll started satisfies the wait immediately, which
            is almost never what a caller wants; pass the test's start time
            to require a fresh occurrence.
        at_least: the count that ends the wait.

    Returns the match count once it reaches `at_least`, or the last count,
    below it, on timeout (0 when `at_least` is 1), so a caller can assert on
    it.
    """
    end = time.time() + timeout
    while True:
        count = goxdcr_log_count(server, pattern, since=since,
                                 log_name=log_name)
        if count >= at_least:
            return count
        if time.time() >= end:
            return count
        time.sleep(interval)


def goxdcr_pid(server):
    """PID of the goxdcr process on `server`, or None.

    R4 requires a rotated certificate to take effect with no process restart,
    so the hot-reload tests compare this before and after. Without it, a test
    that restarts goxdcr passes while proving the opposite of the requirement.

    Matched by the process name, which is exactly `goxdcr` (8.5.0-1510), not
    by the command line: `pgrep -f` also lists any process whose arguments
    name goxdcr.log, such as a zgrep or a tail of it. More than one process
    of that name raises rather than pick one.
    """
    shell = RemoteMachineShellConnection(server)
    try:
        if _is_windows(shell):
            # cygwin's pgrep cannot see the native goxdcr.exe, so it would
            # always answer None; use remote_util's tasklist lookup instead.
            process = RemoteMachineHelper(shell).is_process_running("goxdcr")
            return int(process.pid) if process else None
        output, _ = shell.execute_command("pgrep -x goxdcr")
        pids = [str(line).strip() for line in output or []
                if str(line).strip()]
        if not pids:
            return None
        if len(pids) > 1:
            raise RuntimeError("more than one process named goxdcr on {0}: "
                               "{1}".format(server.ip, pids))
        try:
            return int(pids[0])
        except ValueError:
            return None
    finally:
        shell.disconnect()
