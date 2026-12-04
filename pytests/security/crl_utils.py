import datetime
import ipaddress
import json
import socket
import ssl

import requests
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import NameOID

# Key algorithms covering the two most common real-world Couchbase PKI shapes:
# RSA 2048 (still the default for legacy/enterprise AD CS setups) and ECDSA
# P-256 (default for Vault PKI, cert-manager, and cloud-native private CAs).
KEY_ALGORITHMS = {"rsa2048", "ecdsa_p256"}

POLICY_MODES = {"Disabled", "Permissive", "Require"}
SCOPES = {"clientAuth", "nodeToNode"}
CACHE_STATUS_VALUES = {
    "active", "expired", "notYetValid", "untrusted", "invalid", "notLoaded",
}
RELOAD_RESULT_VALUES = {
    "loaded", "failed", "notAttempted", "uploaded", "notDownloaded",
    "checksumMismatch", "readError",
}
# MB-73679 renames the not-revoked status ("valid" -> "good"/"not_revoked"),
# so accept every spelling rather than pinning one build's wording.
DIAGNOSTIC_OK_STATUSES = frozenset({"valid", "good", "not_revoked"})
DIAGNOSTIC_STATUS_VALUES = (DIAGNOSTIC_OK_STATUSES
                            | {"revoked", "undetermined", "failed"})


class CRLUtils:
    """
    Utility class for CRL (Certificate Revocation List) test automation.
    See CRL_INFO.md for the full REST/API reference this class implements
    against.

    Covers in-memory CA/leaf-cert generation and CRL building (via
    `cryptography`, RFC 5280), plus a small set of convenience helpers on top
    of RestConnection's native CRL methods (get_crl_settings, post_crl_settings,
    get_crl_files, upload_crl_file, delete_crl_file, get_diagnostics_status,
    post_diagnostics_status, post_diagnostics_validate, reload_crl,
    cbauth_crls_validate — call those directly on a RestConnection instance,
    e.g. `rest.get_crl_settings()`, the same way JWT tests call
    `self.rest.get_jwt_config()`. This class does not wrap them.
    """

    def __init__(self, log=None):
        self.log = log

    # ── Crypto: CA / leaf certs ──────────────────────────────────────────────

    @staticmethod
    def _generate_private_key(key_algorithm):
        """Return a private key for one of KEY_ALGORITHMS."""
        if key_algorithm == "rsa2048":
            return rsa.generate_private_key(public_exponent=65537, key_size=2048)
        if key_algorithm == "ecdsa_p256":
            return ec.generate_private_key(ec.SECP256R1())
        raise ValueError(
            f"Unsupported key_algorithm: {key_algorithm!r}, expected one of {KEY_ALGORITHMS}"
        )

    @staticmethod
    def generate_ca(cn, key_algorithm="rsa2048", valid_days=3650):
        """
        Generate a self-signed CA cert/key pair, in memory.

        Args:
            key_algorithm: one of KEY_ALGORITHMS — "rsa2048" (default, matches
                legacy/enterprise AD CS) or "ecdsa_p256" (matches Vault PKI,
                cert-manager, cloud-native private CAs)

        Returns:
            tuple: (ca_cert: x509.Certificate, ca_key)
        """
        key = CRLUtils._generate_private_key(key_algorithm)
        subject = issuer = x509.Name(
            [x509.NameAttribute(NameOID.COMMON_NAME, cn)]
        )
        now = datetime.datetime.now(datetime.timezone.utc)
        cert = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(issuer)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=valid_days))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=False, content_commitment=False,
                    key_encipherment=False, data_encipherment=False,
                    key_agreement=False, key_cert_sign=True, crl_sign=True,
                    encipher_only=False, decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(
                x509.SubjectKeyIdentifier.from_public_key(key.public_key()),
                critical=False,
            )
            .sign(key, hashes.SHA256())
        )
        return cert, key

    @staticmethod
    def generate_leaf_cert(ca_cert, ca_key, cn, key_algorithm="rsa2048",
                            valid_days=825, extended_key_usage=None,
                            crl_distribution_url=None, dns_names=None,
                            email_sans=None):
        """
        Generate a leaf cert signed by ca_cert/ca_key, in memory.

        Args:
            key_algorithm: one of KEY_ALGORITHMS — "rsa2048" (default) or
                "ecdsa_p256". Independent of ca_key's own algorithm — a CA can
                sign leaf certs of either algorithm.
            extended_key_usage: list of x509.oid.ExtendedKeyUsageOID, defaults
                to CLIENT_AUTH
            crl_distribution_url: optional http(s) URL to embed as a
                CRLDistributionPoints extension (informational only —
                Couchbase does not auto-fetch from this, see CRL_INFO.md)
            dns_names: optional list of SAN DNS names (needed for node certs)
            email_sans: optional list of SAN rfc822 (email) addresses. An
                address at @internal.couchbase.com is what makes a certificate
                an *internal client cert* — the certificate XDCR presents on
                its intra-cluster surfaces, evaluated under the nodeToNode CRL
                scope rather than clientAuth.

        Returns:
            tuple: (cert: x509.Certificate, key, serial: int)
        """
        if extended_key_usage is None:
            extended_key_usage = [x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH]
        key = CRLUtils._generate_private_key(key_algorithm)
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
        now = datetime.datetime.now(datetime.timezone.utc)
        serial = x509.random_serial_number()
        builder = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(ca_cert.subject)
            .public_key(key.public_key())
            .serial_number(serial)
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=valid_days))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True, content_commitment=False,
                    key_encipherment=True, data_encipherment=False,
                    key_agreement=False, key_cert_sign=False, crl_sign=False,
                    encipher_only=False, decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(x509.ExtendedKeyUsage(extended_key_usage), critical=False)
        )
        san_entries = []
        if dns_names:
            for name in dns_names:
                try:
                    san_entries.append(x509.IPAddress(ipaddress.ip_address(name)))
                except ValueError:
                    san_entries.append(x509.DNSName(name))
        if email_sans:
            for address in email_sans:
                san_entries.append(x509.RFC822Name(address))
        if san_entries:
            builder = builder.add_extension(
                x509.SubjectAlternativeName(san_entries), critical=False)
        if crl_distribution_url:
            dp = x509.DistributionPoint(
                full_name=[x509.UniformResourceIdentifier(crl_distribution_url)],
                relative_name=None, reasons=None, crl_issuer=None,
            )
            builder = builder.add_extension(x509.CRLDistributionPoints([dp]), critical=False)
        cert = builder.sign(ca_key, hashes.SHA256())
        return cert, key, serial

    @staticmethod
    def build_crl(ca_cert, ca_key, revoked_serials=None, this_update=None,
                  next_update=None, crl_number=None, expired=False):
        """
        Build and sign a CRL for ca_cert/ca_key.

        Args:
            revoked_serials: list of int serial numbers to mark revoked
            this_update: datetime, defaults to 1 day ago — or, when next_update
                is itself in the past, to 1 day before next_update (RFC 5280
                requires nextUpdate to be after thisUpdate, and `cryptography`
                enforces it)
            next_update: datetime, defaults to now+30d (or now-30d if expired)
            crl_number: optional int, adds a CRLNumber extension
            expired: if True and next_update not given, sets next_update to
                30 days in the past (server rejects genuinely-expired CRLs at
                upload time unless allow_expired_crls is set via diag/eval —
                see CRL_INFO.md)

        Returns:
            bytes: PEM-encoded CRL
        """
        now = datetime.datetime.now(datetime.timezone.utc)
        if this_update is None:
            this_update = (
                now - datetime.timedelta(days=30) if expired
                else now - datetime.timedelta(days=1)
            )
        if next_update is None:
            next_update = (
                now - datetime.timedelta(days=1) if expired
                else now + datetime.timedelta(days=30)
            )
        if this_update is None:
            this_update = min(now - datetime.timedelta(days=1),
                              next_update - datetime.timedelta(days=1))
        builder = x509.CertificateRevocationListBuilder().issuer_name(
            ca_cert.subject
        ).last_update(this_update).next_update(next_update)
        for serial in (revoked_serials or []):
            revoked = (
                x509.RevokedCertificateBuilder()
                .serial_number(serial)
                .revocation_date(now)
                .build()
            )
            builder = builder.add_revoked_certificate(revoked)
        if crl_number is not None:
            builder = builder.add_extension(
                x509.CRLNumber(crl_number), critical=False
            )
        crl = builder.sign(private_key=ca_key, algorithm=hashes.SHA256())
        return crl.public_bytes(serialization.Encoding.PEM)

    @staticmethod
    def cert_to_pem(cert):
        return cert.public_bytes(serialization.Encoding.PEM)

    @staticmethod
    def key_to_pem(key):
        return key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    # ── Convenience helpers ──────────────────────────────────────────────────

    @staticmethod
    def parse_content(content):
        """Return parsed JSON, tolerating bytes/str/dict input."""
        if content is None:
            return None
        if isinstance(content, (bytes, bytearray)):
            content = content.decode("utf-8", "replace")
        if isinstance(content, str):
            try:
                return json.loads(content)
            except ValueError:
                return content
        return content

    @staticmethod
    def revoke_and_upload(rest, ca_cert, ca_key, serials, filename,
                           timeout=300, **crl_kwargs):
        """
        Convenience: build_crl() revoking `serials` (int or list of int) then
        rest.upload_crl_file() it. The single most-used helper across CRL tests.

        Returns (status_bool, content).
        """
        if isinstance(serials, int):
            serials = [serials]
        pem = CRLUtils.build_crl(ca_cert, ca_key, revoked_serials=serials, **crl_kwargs)
        status, content, _ = rest.upload_crl_file(filename, pem, timeout=timeout)
        return status, content

    @staticmethod
    def perform_mtls_handshake(host, port, client_cert_path, client_key_path,
                                ca_cert_path=None, path="/whoami", timeout=30,
                                auth=None, method="GET", data=None,
                                headers=None, session=None):
        """
        Perform a real mTLS handshake using plain `requests` with a client cert.

        Args:
            host/port: target node, e.g. "18091" for the TLS mgmt port
            client_cert_path/client_key_path: filesystem paths to PEM files.
                client_cert_path=None sends no client certificate at all.
            ca_cert_path: filesystem path to the CA cert PEM to verify the
                SERVER against. Pass None to skip server verification, which is
                required when the node still presents its own out-of-the-box
                self-signed certificate: that cert lacks the CA:TRUE
                constraint, so verifying aborts locally in the client's OpenSSL
                binding before the server ever sees the client certificate.
            auth: optional (username, password) sent as Basic auth alongside
                the certificate. Leave as None to present the certificate
                ALONE -- a request carrying an Authorization header is
                authenticated by password, so passing auth here would mask
                whether the certificate itself established any identity.
            method/data/headers: passed to `requests.request` unchanged.
            session: optional `requests.Session` to send through instead,
                with the same arguments, so that several calls share its
                connection pool (and its cookies). The caller closes it. None
                (the default) sends through `requests.request`, which makes
                and closes a session per call.

        Returns:
            requests.Response on a successful handshake, or raises
            requests.exceptions.SSLError on TLS-layer rejection (e.g. a
            revoked cert — callers should catch this explicitly, since a
            revoked-cert rejection is a connection-level failure, not an
            HTTP status code — see CRL_INFO.md).
        """
        url = "https://{0}:{1}{2}".format(host, port, path)
        cert = None
        if client_cert_path is not None:
            cert = (client_cert_path, client_key_path)
        send = requests.request if session is None else session.request
        return send(
            method, url, cert=cert,
            verify=ca_cert_path if ca_cert_path else False,
            timeout=timeout, auth=auth, data=data, headers=headers,
        )

    @classmethod
    def get_identity_via_mtls(cls, host, port, client_cert_path,
                              client_key_path, ca_cert_path=None, timeout=30,
                              auth=None):
        """
        GET /whoami over mTLS and return the parsed identity JSON.

        Proves genuine cert-based identity mapping -- the response's "id" field
        is the account the server actually resolved -- rather than just a
        TLS-layer pass followed by an unrelated response.

        Note /whoami does NOT reject an unidentified caller: it answers 200
        with {"roles": [], "id": "", "domain": "anonymous"}. That body is the
        signal when a certificate is expected to confer no identity; waiting
        for a non-2xx here would wait forever.

        Raises:
            requests.exceptions.SSLError: connection rejected at the TLS layer
                (revoked/expired/untrusted client cert).
            requests.exceptions.HTTPError: handshake succeeded but /whoami
                itself returned a non-2xx status.
        """
        resp = cls.perform_mtls_handshake(
            host, port, client_cert_path, client_key_path,
            ca_cert_path=ca_cert_path, timeout=timeout, auth=auth,
        )
        resp.raise_for_status()
        return resp.json()

    @staticmethod
    def tls_client_context(client_cert_path, client_key_path, tls_version):
        """SSLContext for mTLS pinned to one TLS version (ssl.TLSVersion.TLSv1_2 /
        TLSv1_3). Server cert is not verified, as in perform_mtls_handshake(). Reuse the
        same context to resume a session it produced."""
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        ctx.minimum_version = tls_version
        ctx.maximum_version = tls_version
        ctx.load_cert_chain(client_cert_path, client_key_path)
        return ctx

    @staticmethod
    def https_request_on_session(host, port, ssl_ctx, path, body="", method="POST",
                                 content_type="application/x-www-form-urlencoded",
                                 session=None, timeout=15):
        """
        One HTTPS request over a raw TLS socket, optionally resuming `session`
        (TLS 1.2 session ticket / TLS 1.3 PSK). requests/urllib3 always do a full
        handshake, so they cannot test revocation on resumed sessions (MB-75748).

        Returns (http_status_or_None, session_reused, session_to_resume_later, error_str).
        http_status is None when the handshake or the request was rejected.
        """
        request = (f"{method} {path} HTTP/1.1\r\n"
                   f"Host: {host}:{port}\r\n"
                   f"Content-Type: {content_type}\r\n"
                   f"Content-Length: {len(body)}\r\n"
                   f"Connection: close\r\n\r\n{body}").encode()
        raw = socket.create_connection((host, port), timeout=timeout)
        tls = None
        reused = False
        try:
            tls = ssl_ctx.wrap_socket(raw, server_hostname=host, session=session)
            reused = tls.session_reused
            tls.sendall(request)
            response = b""
            while True:
                chunk = tls.recv(65536)
                if not chunk:
                    break
                response += chunk
            # TLS 1.3 tickets arrive after the handshake: read the response before saving
            new_session = tls.session
            try:
                # Clean close_notify: OpenSSL marks a session not resumable after an unclean close
                tls = tls.unwrap()
            except (ssl.SSLError, OSError):
                pass
            status_line = response.split(b"\r\n", 1)[0].decode(errors="replace")
            parts = status_line.split()
            if len(parts) < 2 or not parts[1].isdigit():
                return None, reused, new_session, f"no HTTP response: {status_line!r}"
            return int(parts[1]), reused, new_session, ""
        except (ssl.SSLError, OSError) as e:
            return None, reused, None, str(e)
        finally:
            (tls or raw).close()

    # ── Assert helpers ───────────────────────────────────────────────────────

    @staticmethod
    def assert_settings_equal(actual, expected_subset):
        """Assert every key/value in expected_subset matches actual."""
        for key, value in expected_subset.items():
            if actual.get(key) != value:
                raise AssertionError(
                    f"CRL settings mismatch for {key!r}: "
                    f"expected {value!r}, got {actual.get(key)!r}"
                )

    @staticmethod
    def assert_diagnostics_entry(entry, expected_status=None, expected_source=None):
        """Assert a single diagnostics/status file entry matches expectations."""
        if expected_status is not None and entry.get("cacheStatus") != expected_status:
            raise AssertionError(
                f"Expected cacheStatus={expected_status!r}, "
                f"got {entry.get('cacheStatus')!r}"
            )
        if expected_source is not None and entry.get("source") != expected_source:
            raise AssertionError(
                f"Expected source={expected_source!r}, got {entry.get('source')!r}"
            )
