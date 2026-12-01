"""Resolve the Capella clusters an INI declares in [capella] into per-position ClusterContexts.

    [capella]
    clusters: 1:<cluster-id>,2:<cluster-id>
    cluster_names: 1:<name>,2:<name>

Positions without a Capella entry come from the INI's on-prem [clusterN] sections. Before any write,
every position's cluster name is read back and compared with cluster_names (the ownership guard).
"""

import os
import re
import urllib.request

import logger
from lib.capella.utils import format_nodes
from lib.capella.v2_client import CapellaV2Client
from lib.testops.cluster_target import ClusterContext

# The only bucket names a test may create or delete on Capella, and the only source buckets whose replications it
# may delete, matched whole, never by prefix.
CAPELLA_TEST_BUCKET_RE = re.compile(r"^(default|sasl_bucket_\d+|standard_bucket_\d+)$")


class CapellaConfigError(Exception):
    pass


class CapellaOwnershipError(CapellaConfigError):
    pass


def strip_quotes(value):
    """Trim whitespace, then remove one matching pair of single or double quotes."""
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
        return value[1:-1]
    return value


def normalise_section(section):
    return {k: strip_quotes(v) if isinstance(v, str) else v for k, v in section.items()}


def parse_position_map(value):
    """'1:aaa,2:bbb' (or ';'-separated) -> {1: 'aaa', 2: 'bbb'}."""
    result = {}
    for item in value.replace(";", ",").split(","):
        pos_text, sep, ident = item.partition(":")
        pos_text, ident = pos_text.strip(), ident.strip()
        if not sep or not pos_text.isdigit() or int(pos_text) < 1 or not ident:
            raise CapellaConfigError("bad position entry %r in %r; expected <position>:<value>" % (item, value))
        pos = int(pos_text)
        if pos in result:
            raise CapellaConfigError("duplicate position %d in %r" % (pos, value))
        result[pos] = ident
    return result


def capella_positions(test_input):
    """{position: capella cluster id}; {} when [capella] has no (or a blank) clusters value."""
    section = normalise_section(getattr(test_input, "capella", None) or {})
    value = section.get("clusters")
    if value is None or not value.strip():
        return {}
    return parse_position_map(value)


def merge_cluster_positions(onprem_clusters, capella, chain_length):
    """Walk positions 1..chain_length: a Capella position takes its context, any other takes the next
    unused on-prem list in INI order. Returns [(position, onprem_servers_or_None, capella_ctx_or_None)]."""
    beyond = sorted(p for p in capella if p > chain_length)
    if beyond:
        raise CapellaConfigError("Capella position %s is beyond chain_length=%d" % (beyond[0], chain_length))
    unused = iter(onprem_clusters)
    merged = []
    for pos in range(1, chain_length + 1):
        if pos in capella:
            merged.append((pos, None, capella[pos]))
            continue
        servers = next(unused, None)
        if servers is None:
            raise CapellaConfigError("no cluster for position %d: neither [capella] clusters nor an "
                                     "on-prem [cluster%d] section provides one" % (pos, pos))
        merged.append((pos, servers, None))
    return merged


def runner_public_cidr():
    """The runner's public IPv4 as a /32, via ipify with an icanhazip fallback."""
    last = None
    for url in ("https://api.ipify.org", "https://ipv4.icanhazip.com"):
        try:
            with urllib.request.urlopen(url, timeout=15) as resp:
                ip = resp.read().decode().strip()
            if ip:
                return "%s/32" % ip
        except Exception as e:  # noqa: BLE001 - fall through to the next provider
            last = e
    raise CapellaConfigError("cannot determine the runner's public IP: %s" % last)


def db_credentials(test_input):
    ms = test_input.membase_settings
    if ms is None:
        raise CapellaConfigError("[membase] rest_username/rest_password are missing; they supply the database user and password")
    user = strip_quotes(ms.rest_username or "")
    pwd = strip_quotes(ms.rest_password or "")
    if not user or not pwd:
        raise CapellaConfigError("[membase] rest_username/rest_password must both be set")
    return user, pwd


def resolve_capella_clusters(test_input, workdir, client=None, runner_cidr=None):
    """Return {position: ClusterContext} for every Capella position. All reads and checks come first;
    allowlist, user and CA writes only happen once every cluster name has matched."""
    log = logger.Logger.get_logger()
    section = normalise_section(test_input.capella)
    positions = capella_positions(test_input)
    if not positions:
        return {}
    names_text = section.get("cluster_names")
    names = parse_position_map(names_text) if names_text else {}
    for pos in sorted(positions):
        if pos not in names:
            raise CapellaConfigError("cluster_names has no entry for position %d" % pos)
    user, pwd = db_credentials(test_input)
    client = client or CapellaV2Client.from_capella_config(section)

    infos, reads = {}, {}
    for pos in sorted(positions):
        cid = positions[pos]
        actual = client.cluster_info(cid).get("name")
        if actual != names[pos]:
            raise CapellaOwnershipError("position %d: cluster %s is named %r, cluster_names expects %r; "
                                        "refusing to touch it" % (pos, cid, actual, names[pos]))
        infos[pos] = actual
        reads[pos] = (client.cluster_srv(cid), client.cluster_nodes(cid), client.trusted_cas_pem(cid))

    cidr = runner_cidr or strip_quotes(str(test_input.param("capella_runner_cidr", "") or "")) \
        or runner_public_cidr()
    contexts = {}
    for pos in sorted(positions):
        cid = positions[pos]
        client.add_allowlist(cid, cidr, "xdcr-dualrun")
        client.ensure_db_user(cid, user, pwd)
        srv, nodes, ca_pem = reads[pos]
        ca_path = os.path.join(workdir, "ca-C%d.pem" % pos)
        with open(ca_path, "w") as f:
            f.write(ca_pem)
        servers = format_nodes(nodes, user, pwd)
        for s in servers:
            s.capella_cluster_id = cid
        contexts[pos] = ClusterContext("C%d" % pos, servers, capella_cluster_id=cid, srv=srv,
                                       ca_path=ca_path, client=client)
        log.info("Capella position %d -> cluster %s (%s), %d node(s)" % (pos, cid, infos[pos], len(servers)))
    return contexts
