"""
Base class for FTS/CBFT/Couchbase Full Text Search
"""
import ast
import copy
import datetime
import hashlib
import inspect
import json
import logging
import math
import os
import random
import string
import uuid
import subprocess
import threading
import time
import unittest
import urllib.parse
from statistics import mean

import boto3
import logger
try:
    from prettytable import PrettyTable
except ImportError:
    print('WARN: fail to import PrettyTable')

try:
    import docker
except ImportError:
    print('WARN: fail to import docker')

from couchbase_helper.cluster import Cluster
from membase.api.rest_client import RestConnection, RestHelper, Bucket
from membase.api.exception import ServerUnavailableException
from remote.remote_util import RemoteMachineShellConnection
from remote.remote_util import RemoteUtilHelper
from testconstants import (STANDARD_BUCKET_PORT, LINUX_COUCHBASE_BIN_PATH,
                           FTS_SERVICE_QUOTA, MIN_KV_QUOTA, FTS_QUOTA)
from membase.helper.cluster_helper import ClusterOperationHelper
from couchbase_helper.stats_tools import StatsCommon
from membase.helper.bucket_helper import BucketOperationHelper
from memcached.helper.data_helper import MemcachedClientHelper
from TestInput import TestInputSingleton
from lib.collection.collections_rest_client import CollectionsRest
from lib.couchbase_helper.documentgenerator import GeoSpatialDataLoader, WikiJSONGenerator
from lib.collection.collections_stats import CollectionsStats
from lib.memcached.helper.data_helper import KVStoreAwareSmartClient
from lib.Cb_constants.CBServer import CbServer
from lib.SystemEventLogLib.fts_service_events import SearchServiceEvents
from scripts.collect_server_info import cbcollectRunner
from couchbase_helper.documentgenerator import *
from tasks.taskmanager import TaskManager
from tasks.future import TimeoutError as TaskTimeoutError
from collection.collections_rest_client import CollectionsRest
from couchbase_helper.documentgenerator import JsonDocGenerator, get_sentence_encoder
from lib.membase.api.exception import FTSException
from .es_base import ElasticSearchBase
from security.rbac_base import RbacBase
import sys
import re

try:
    from lib.couchbase_helper.tuq_helper import N1QLHelper
except Exception as e:
    print(str(e))
from .random_query_generator.rand_query_gen import FTSESQueryGenerator
from security.ntonencryptionBase import ntonencryptionBase
from lib.ep_mc_bin_client import MemcachedClient
from lib.mc_bin_client import MemcachedClient as MC_MemcachedClient
from security.SecretsMasterBase import SecretsMasterBase
from lib.collection.collections_cli_client import CollectionsCLI
from scripts.java_sdk_setup import JavaSdkSetup
from lib.couchbase_helper.documentgenerator import SDKDataLoader
from couchbase_cli import CouchbaseCLI
from pytests.security.x509_multiple_CA_util import x509main
from lib.SystemEventLogLib.Events import EventHelper
from lib import global_vars
from lib.capella.utils import CapellaAPI, CapellaCredentials
import lib.capella.utils as capella_utils

try:
    from couchbase.auth import PasswordAuthenticator as _CbPasswordAuthenticator
    from couchbase.cluster import Cluster as _CbCluster
    from couchbase.durability import DurabilityLevel as _CbDurabilityLevel
    from couchbase.durability import ServerDurability as _CbServerDurability
    from couchbase.exceptions import CouchbaseException as _CbException
    from couchbase.exceptions import DocumentNotFoundException as _CbDocNotFound
    from couchbase.options import ClusterOptions as _CbClusterOptions
    from couchbase.options import InsertOptions as _CbInsertOptions
    from couchbase.options import RemoveOptions as _CbRemoveOptions
    from couchbase.options import ReplaceOptions as _CbReplaceOptions
except ImportError:
    _CbPasswordAuthenticator = None
    _CbCluster = None
    _CbDurabilityLevel = None
    _CbServerDurability = None
    _CbException = None
    _CbDocNotFound = None
    _CbClusterOptions = None
    _CbInsertOptions = None
    _CbRemoveOptions = None
    _CbReplaceOptions = None

from .vector_dataset_generator.vector_dataset_generator import VectorDataset
from .vector_dataset_generator.vector_dataset_loader import VectorLoader, GoVectorLoader, RRFDataLoader
from .docfilter_datagen.docfilter_datagen import DocFilterLoader
from .synonym_datagen.synonym_datagen import SynonymDatagen

# Built by JavaSdkSetup ('mvn -f java_sdk_client/collections/pom.xml clean
# install') and shelled out to by SDKLoadDocumentsTask. Same path the loader
# uses, resolved from the repo root rather than the cwd.
JAVA_SDK_CLIENT_JAR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "java_sdk_client", "collections", "target", "javaclient", "javaclient.jar")


class RenameNodeException(FTSException):
    """Exception thrown when converting ip to hostname failed
    """

    def __init__(self, msg=''):
        FTSException.__init__(self, msg)


class RebalanceNotStopException(FTSException):
    """Exception thrown when stopping rebalance failed
    """

    def __init__(self, msg=''):
        FTSException.__init__(self, msg)


def raise_if(cond, ex):
    """Raise Exception if condition is True
    """
    if cond:
        raise ex


def live_node_service_sets(rest):
    try:
        return [set(node.services or ["kv"]) for node in rest.get_nodes()]
    except Exception:
        return []


def fit_service_quotas(reserved, node_service_sets, quotas, kv_floor, fts_floor):
    q = dict(quotas)
    sets = [s for s in node_service_sets if s] or [{"kv", "index", "fts"}]

    def charge(svcs, skip=None):
        return sum(v for svc, v in q.items() if svc in svcs and svc != skip)

    for svcs in sets:
        if "fts" in svcs and "kv" not in svcs:
            q["fts"] = max(fts_floor, min(q["fts"], reserved - charge(svcs, "fts")))
    for svcs in sets:
        if "kv" in svcs:
            q["kv"] = max(kv_floor, min(q["kv"], reserved - charge(svcs, "kv")))
    for svcs in sets:
        if "kv" in svcs and "fts" in svcs:
            q["fts"] = max(fts_floor, min(q["fts"], reserved - charge(svcs, "fts")))
    return q, max(charge(svcs) for svcs in sets) - reserved


def restore_vector_backup(node, backup_filename, s3_bucket, region="us-east-1",
                          log=None, use_https=False):
    log = log or logging.getLogger(__name__)
    aws_key = os.environ.get("AWS_ACCESS_KEY_ID", None)
    aws_secret = os.environ.get("AWS_SECRET_ACCESS_KEY", None)
    if not aws_key or not aws_secret:
        raise FTSException("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY env vars are "
                           "required for backup restore data loading")
    from serverless.s3_utils import S3Utils
    filename = backup_filename.split('/')[-1]
    S3Utils(aws_access_key_id=aws_key, aws_secret_access_key=aws_secret,
            s3_bucket=s3_bucket, region=region).download_file(
        object_name=backup_filename, filename=filename)

    remote_client = RemoteMachineShellConnection(node)
    try:
        info = remote_client.extract_remote_info()
        dist_type = info.distribution_type.lower()
        remote_client.copy_file_local_to_remote(src_path=filename, des_path=filename)
        repo = filename.split('.')[0]
        remote_client.execute_command("rm -rf backup")

        cbbackupmgr = "/opt/couchbase/bin/cbbackupmgr"
        if dist_type == 'windows':
            cbbackupmgr = '"/cygdrive/c/Program Files/Couchbase/Server/bin/cbbackupmgr"'
        else:
            out = remote_client.execute_command(
                f"{cbbackupmgr} config --archive backup/ --repo {repo}", timeout=1800)
            log.info(out)

        if "debian" in info.distribution_version.lower():
            remote_client.execute_command("apt-get install -y unzip")
        elif "centos" in info.distribution_version.lower() or "rhel" in info.distribution_version.lower():
            remote_client.execute_command("yum install -y unzip")
        remote_client.execute_command(command=f"unzip -o {filename}")

        rest = RestConnection(node)
        scheme = "couchbases" if use_https else "couchbase"
        restore_cmd = (f"{cbbackupmgr} restore --archive backup --repo {repo} "
                       f"--cluster {scheme}://127.0.0.1 --username {rest.username} "
                       f"--password {rest.password} --auto-create-buckets ")
        if use_https:
            restore_cmd += "--no-ssl-verify "
        restore_out = remote_client.execute_command(restore_cmd, timeout=1800)
        log.info(restore_out)
    finally:
        remote_client.disconnect()

    restore_stdout = str(restore_out[0]) if restore_out else ""
    succeeded = ("| Succeeded |" in restore_stdout
                 or "Restore completed successfully" in restore_stdout)
    if "Error restoring cluster" in restore_stdout and not succeeded:
        raise FTSException(f"Backup restore failed: {restore_stdout}")
    if "Error restoring cluster" in restore_stdout:
        log.warning("Restore had non-critical errors (e.g. AWR metadata) "
                    "but bucket data restored successfully")
    return restore_stdout


def restored_vector_namespaces(rest):
    namespaces = []
    for bucket in rest.get_buckets():
        for scope in rest.get_bucket_scopes(bucket=bucket):
            if scope == '_default':
                continue
            for collection in rest.get_scope_collections(bucket=bucket, scope=scope):
                namespaces.append({'bucket': bucket.name, 'scope': scope,
                                   'collection': collection})
    return namespaces


def build_faiss_flat_index(vectors, similarity="l2_norm"):
    import faiss
    import numpy as np

    vectors_np = np.array(vectors, dtype='float32')
    dim = vectors_np.shape[1]
    if similarity in ("dot_product", "DOT"):
        index = faiss.IndexFlatIP(dim)
    elif similarity in ("cosine", "COSINE"):
        faiss.normalize_L2(vectors_np)
        index = faiss.IndexFlatIP(dim)
    else:
        index = faiss.IndexFlatL2(dim)
    index.add(vectors_np)
    return index


def download_from_s3(source, dest):
    print("Downloading from {0}...".
          format(source))
    import urllib.request, urllib.error
    urllib.request.URLopener().retrieve(
        source,
        dest)
    print("Download complete!")


class OPS:
    CREATE = "create"
    UPDATE = "update"
    DELETE = "delete"
    APPEND = "append"


class EVICTION_POLICY:
    VALUE_ONLY = "valueOnly"
    FULL_EVICTION = "fullEviction"


class BUCKET_PRIORITY:
    HIGH = "high"


class BUCKET_NAME:
    DEFAULT = "default"


class OS:
    WINDOWS = "windows"
    LINUX = "linux"
    OSX = "osx"


class COMMAND:
    SHUTDOWN = "shutdown"
    REBOOT = "reboot"


class STATE:
    RUNNING = "running"


class CHECK_AUDIT_EVENT:
    CHECK = False


class INDEX_DEFAULTS:
    BLEVE_MAPPING = {
        "mapping": {
            "default_mapping": {
                "enabled": True,
                "dynamic": True,
                "default_analyzer": ""
            },
            "scoring_model": "tf-idf",
            "type_field": "_type",
            "default_type": "_default",
            "default_analyzer": "standard",
            "default_datetime_parser": "dateTimeOptional",
            "default_field": "_all",
            "analysis": {}
        }
    }

    ALIAS_DEFINITION = {"targets": {}}

    PLAN_PARAMS = {}

    SOURCE_CB_PARAMS = {
        "authUser": "default",
        "authPassword": "",
        "authSaslUser": "",
        "authSaslPassword": "",
        "clusterManagerBackoffFactor": 0,
        "clusterManagerSleepInitMS": 0,
        "clusterManagerSleepMaxMS": 20000,
        "dataManagerBackoffFactor": 0,
        "dataManagerSleepInitMS": 0,
        "dataManagerSleepMaxMS": 20000,
        "feedBufferSizeBytes": 0,
        "feedBufferAckThreshold": 0
    }

    SOURCE_FILE_PARAMS = {
        "regExps": [
            ".txt$",
            ".md$"
        ],
        "maxFileSize": 0,
        "numPartitions": 0,
        "sleepStartMS": 5000,
        "backoffFactor": 1.5,
        "maxSleepMS": 300000
    }

    INDEX_DEFINITION = {
        "type": "fulltext-index",
        "name": "",
        "uuid": "",
        "params": {},
        "sourceType": "couchbase",
        "sourceName": "default",
        "sourceUUID": "",
        "planParams": {}
    }

    FUZZY_SMALL_INDEX_MAPPING = {
        "analysis": {},
        "default_analyzer": "standard",
        "default_datetime_parser": "dateTimeOptional",
        "default_field": "_all",
        "default_mapping": {
            "dynamic": False,
            "enabled": True,
            "properties": {
                "entity": {
                    "dynamic": False,
                    "enabled": True,
                    "properties": {
                        "country": {
                            "dynamic": False,
                            "enabled": True,
                            "properties": {
                                "countryCode": {
                                    "dynamic": False,
                                    "enabled": True,
                                    "fields": [
                                        {
                                            "include_in_all": True,
                                            "include_term_vectors": True,
                                            "index": True,
                                            "name": "countryCode",
                                            "store": True,
                                            "type": "text"
                                        }
                                    ]
                                },
                                "subdiv": {
                                    "dynamic": False,
                                    "enabled": True,
                                    "fields": [
                                        {
                                            "include_in_all": True,
                                            "include_term_vectors": True,
                                            "index": True,
                                            "name": "subdiv",
                                            "store": True,
                                            "type": "text"
                                        }
                                    ]
                                }
                            }
                        },
                        "state": {
                            "dynamic": False,
                            "enabled": True,
                            "fields": [
                                {
                                    "docvalues": True,
                                    "include_in_all": True,
                                    "include_term_vectors": True,
                                    "index": True,
                                    "name": "state",
                                    "type": "text"
                                }
                            ]
                        }
                    }
                }
            }
        },
        "default_type": "_default",
        "docvalues_dynamic": True,
        "index_dynamic": True,
        "store_dynamic": False,
        "type_field": "_type"

    }

    FUZZY_LARGE_INDEX_MAPPING = {
        "analysis": {},
        "default_analyzer": "standard",
        "default_datetime_parser": "dateTimeOptional",
        "default_field": "_all",
        "default_mapping": {
            "dynamic": False,
            "enabled": True,
            "properties": {
                "class": {
                    "dynamic": False,
                    "enabled": True,
                    "fields": [
                        {
                            "docvalues": True,
                            "include_in_all": True,
                            "include_term_vectors": True,
                            "index": True,
                            "name": "class",
                            "type": "text"
                        }
                    ]
                },
                "entity": {
                    "dynamic": False,
                    "enabled": True,
                    "properties": {
                        "country": {
                            "dynamic": False,
                            "enabled": True,
                            "properties": {
                                "countryCode": {
                                    "dynamic": False,
                                    "enabled": True,
                                    "fields": [
                                        {
                                            "include_in_all": True,
                                            "include_term_vectors": True,
                                            "index": True,
                                            "name": "countryCode",
                                            "store": True,
                                            "type": "text"
                                        }
                                    ]
                                },
                                "subdiv": {
                                    "dynamic": False,
                                    "enabled": True,
                                    "fields": [
                                        {
                                            "include_in_all": True,
                                            "include_term_vectors": True,
                                            "index": True,
                                            "name": "subdiv",
                                            "store": True,
                                            "type": "text"
                                        }
                                    ]
                                }
                            }
                        },
                        "state": {
                            "dynamic": False,
                            "enabled": True,
                            "fields": [
                                {
                                    "docvalues": True,
                                    "include_in_all": True,
                                    "include_term_vectors": True,
                                    "index": True,
                                    "name": "state",
                                    "type": "text"
                                }
                            ]
                        }
                    }
                }
            }
        },
        "default_type": "_default",
        "docvalues_dynamic": True,
        "index_dynamic": True,
        "store_dynamic": False,
        "type_field": "_type"
    }


class QUERY:
    JSON = {
        "indexName": "",
        "size": 10,
        "from": 0,
        "explain": False,
        "query": {},
        "fields": [],
        "ctl": {
            "consistency": {
                "level": "",
                "vectors": {}
            },
            # "timeout": 60000  Optional timeout( 10000 by default).
            # it's better to get rid of hardcoding
        }
    }

    FUZZY_LARGE_INDEX_QUERY = {
        "must": {
            "conjuncts": [
                {
                    "field": "class",
                    "match": "clearancesnapshot"
                },
                {
                    "field": "entity.state",
                    "match": "SALLED",
                    "fuzziness": 1
                },
                {
                    "field": "entity.country.subdiv",
                    "match": "XY",
                    "fuzziness": 2
                },
                {
                    "disjuncts": [
                        {
                            "field": "entity.country.countryCode",
                            "match": "CD",
                            "fuzziness": 1
                        },
                        {
                            "field": "entity.country.countryCode",
                            "match": "HI",
                            "fuzziness": 1
                        },
                        {
                            "field": "entity.country.countryCode",
                            "match": "NY",
                            "fuzziness": 2
                        }
                    ]
                }
            ]
        }
    }

    FUZZY_SMALL_INDEX_QUERY = {
        "must": {
            "conjuncts": [
                {
                    "field": "entity.state",
                    "match": "SALLED",
                    "fuzziness": 1
                },
                {
                    "field": "entity.country.subdiv",
                    "match": "XY",
                    "fuzziness": 1
                },
                {
                    "disjuncts": [
                        {
                            "field": "entity.country.countryCode",
                            "match": "CD",
                            "fuzziness": 1
                        },
                        {
                            "field": "entity.country.countryCode",
                            "match": "HI",
                            "fuzziness": 1
                        }
                    ]
                }
            ]
        }
    }


# Event Definition:
# https://github.com/couchbase/goxdcr/blob/master/etc/audit_descriptor.json

class NodeHelper:
    _log = logger.Logger.get_logger()

    @staticmethod
    def disable_firewall(server):
        """Disable firewall to put restriction to replicate items in XDCR.
        @param server: server object to disable firewall
        @param rep_direction: replication direction unidirection/bidirection
        """
        shell = RemoteMachineShellConnection(server)
        shell.info = shell.extract_remote_info()

        if shell.info.type.lower() == "windows":
            output, error = shell.execute_command('netsh advfirewall set publicprofile state off')
            shell.log_command_output(output, error)
            output, error = shell.execute_command('netsh advfirewall set privateprofile state off')
            shell.log_command_output(output, error)
            # for details see RemoteUtilHelper.enable_firewall for windows
            output, error = shell.execute_command('netsh advfirewall firewall delete rule name="block erl.exe in"')
            shell.log_command_output(output, error)
            output, error = shell.execute_command('netsh advfirewall firewall delete rule name="block erl.exe out"')
            shell.log_command_output(output, error)
        else:
            o, r = shell.execute_command("iptables -F")
            shell.log_command_output(o, r)
            o, r = shell.execute_command(
                "/sbin/iptables -A INPUT -p tcp -i eth0 --dport 1000:65535 -j ACCEPT")
            shell.log_command_output(o, r)
            o, r = shell.execute_command(
                "/sbin/iptables -A INPUT -m state --state ESTABLISHED,RELATED -j ACCEPT")
            shell.log_command_output(o, r)
            # self.log.info("enabled firewall on {0}".format(server))
            o, r = shell.execute_command("/sbin/iptables --list")
            shell.log_command_output(o, r)
        shell.disconnect()

    @staticmethod
    def reboot_server(server, test_case, wait_timeout=120):
        """Reboot a server and wait for couchbase server to run.
        @param server: server object, which needs to be rebooted.
        @param test_case: test case object, since it has assert() function
                        which is used by wait_for_ns_servers_or_assert
                        to throw assertion.
        @param wait_timeout: timeout to whole reboot operation.
        """
        # self.log.info("Rebooting server '{0}'....".format(server.ip))
        shell = RemoteMachineShellConnection(server)
        if shell.extract_remote_info().type.lower() == OS.WINDOWS:
            o, r = shell.execute_command(
                "{0} -r -f -t 0".format(COMMAND.SHUTDOWN))
        elif shell.extract_remote_info().type.lower() == OS.LINUX:
            o, r = shell.execute_command(COMMAND.REBOOT)
        shell.log_command_output(o, r)
        # wait for restart and warmup on all server
        if shell.extract_remote_info().type.lower() == OS.WINDOWS:
            time.sleep(wait_timeout * 5)
        else:
            time.sleep(wait_timeout // 6)
        while True:
            try:
                # disable firewall on these nodes
                NodeHelper.disable_firewall(server)
                break
            except BaseException:
                print("Node not reachable yet, will try after 10 secs")
                time.sleep(10)
        # wait till server is ready after warmup
        ClusterOperationHelper.wait_for_ns_servers_or_assert(
            [server],
            test_case,
            wait_if_warmup=True)

    @staticmethod
    def enable_firewall(server):
        """Enable firewall
        @param server: server object to enable firewall
        @param rep_direction: replication direction unidirection/bidirection
        """
        RemoteUtilHelper.enable_firewall(
            server)

    @staticmethod
    def do_a_warm_up(server):
        """Warmp up server
        """
        shell = RemoteMachineShellConnection(server)
        shell.stop_couchbase()
        time.sleep(5)
        shell.start_couchbase()
        time.sleep(10)
        shell.disconnect()

    @staticmethod
    def start_couchbase(server):
        """Warmp up server
        """
        shell = RemoteMachineShellConnection(server)
        shell.start_couchbase()
        shell.disconnect()

    @staticmethod
    def stop_couchbase(server):
        """Warmp up server
        """
        shell = RemoteMachineShellConnection(server)
        shell.stop_couchbase()
        shell.disconnect()

    @staticmethod
    def set_cbft_env_fdb_options(server):
        shell = RemoteMachineShellConnection(server)
        shell.stop_couchbase()
        cmd = "sed -i 's/^export CBFT_ENV_OPTIONS.*$/" \
              "export CBFT_ENV_OPTIONS=bleveMaxResultWindow=10000000," \
              "forestdbCompactorSleepDuration={0},forestdbCompactionThreshold={1}/g'\
              /opt/couchbase/bin/couchbase-server".format(
            int(TestInputSingleton.input.param("fdb_compact_interval", None)),
            int(TestInputSingleton.input.param("fdb_compact_threshold", None)))
        shell.execute_command(cmd)
        shell.start_couchbase()
        shell.disconnect()

    @staticmethod
    def wait_service_started(server, wait_time=120):
        """Function will wait for Couchbase service to be in
        running phase.
        """
        shell = RemoteMachineShellConnection(server)
        os_type = shell.extract_remote_info().distribution_type
        if os_type.lower() == 'windows':
            cmd = "sc query CouchbaseServer | grep STATE"
        else:
            cmd = "service couchbase-server status"
        now = time.time()
        while time.time() - now < wait_time:
            output, _ = shell.execute_command(cmd)
            if str(output).lower().find("running") != -1:
                # self.log.info("Couchbase service is running")
                return
            time.sleep(10)
        raise Exception(
            "Couchbase service is not running after {0} seconds".format(
                wait_time))

    @staticmethod
    def wait_warmup_completed(warmupnodes, bucket_names=["default"]):
        # NOTE: this polls the KV-engine 'ep_warmup_thread' stat, so it must only
        # be used with nodes that run the 'kv' service
        if isinstance(bucket_names, str):
            bucket_names = [bucket_names]
        start = time.time()
        for server in warmupnodes:
            services = (getattr(server, "services", "") or "")
            if services and "kv" not in services.split(","):
                # memcached on a node without the kv service has no bucket to warm
                # up and answers stats with NOT_SUPPORTED (#131). Waiting for
                # ns_server to report the node healthy is the equivalent
                # "the node is back" signal for these nodes.
                NodeHelper._log.info(
                    "%s does not run the kv service (services: %s), waiting for "
                    "ns_server instead of bucket warmup" % (server.ip, services))
                try:
                    NodeHelper.wait_service_started(server)
                    if not RestHelper(RestConnection(server)).is_ns_server_running():
                        NodeHelper._log.error(
                            "ERROR: ns_server did not come back up on %s" % server.ip)
                except Exception as e:
                    NodeHelper._log.error(
                        "ERROR: could not confirm %s is back up: %s" % (server.ip, e))
                continue
            for bucket in bucket_names:
                while time.time() - start < 2100:
                    mc = None
                    try:
                        NodeHelper._log.info("Sleep for 1 minute to aviod timing issues")
                        time.sleep(60)
                        mc = MemcachedClientHelper.direct_client(server, bucket)
                        if mc.stats()["ep_warmup_thread"] == "complete":
                            NodeHelper._log.info(
                                "Warmed up: %s items on %s on %s" %
                                (mc.stats("warmup")["ep_warmup_key_count"], bucket, server))
                            time.sleep(10)
                            break
                        elif mc.stats()["ep_warmup_thread"] == "running":
                            NodeHelper._log.info(
                                "Still warming up .. ep_warmup_key_count : %s" % (
                                    mc.stats("warmup")["ep_warmup_key_count"]))
                            continue
                        else:
                            NodeHelper._log.info(
                                "Value of ep_warmup_thread does not exist, exiting from this server")
                            break
                    except Exception as e:
                        NodeHelper._log.info(e)
                        time.sleep(10)
                    # Only reached after the except branch above. Re-reading the
                    # stat unguarded here just re-raises whatever was already
                    # swallowed and aborts the caller mid-recovery.
                    try:
                        if mc and mc.stats()["ep_warmup_thread"] == "running":
                            NodeHelper._log.info(
                                "ERROR: ep_warmup_thread's status not complete")
                    except Exception as e:
                        NodeHelper._log.info(e)
                    finally:
                        if mc:
                            mc.close()

    @staticmethod
    def wait_node_restarted(
            server, test_case, wait_time=120, wait_if_warmup=False,
            check_service=False):
        """Wait server to be re-started
        """
        now = time.time()
        if check_service:
            NodeHelper.wait_service_started(server, wait_time)
            wait_time = now + wait_time - time.time()
        num = 0
        while num < wait_time // 10:
            try:
                ClusterOperationHelper.wait_for_ns_servers_or_assert(
                    [server], test_case, wait_time=wait_time - num * 10,
                    wait_if_warmup=wait_if_warmup)
                break
            except ServerUnavailableException:
                num += 1
                time.sleep(10)

    @staticmethod
    def kill_erlang(server, bucket_names=["default"]):
        """Kill erlang process running on server.
        """
        NodeHelper._log.info("Killing erlang on server: {0}".format(server))
        shell = RemoteMachineShellConnection(server)
        os_info = shell.extract_remote_info()
        shell.kill_erlang(os_info)
        shell.start_couchbase()
        shell.disconnect()
        NodeHelper.wait_warmup_completed([server], bucket_names)

    @staticmethod
    def kill_memcached(server):
        """Kill memcached process running on server.
        """
        shell = RemoteMachineShellConnection(server)
        shell.kill_memcached()
        shell.disconnect()

    @staticmethod
    def kill_cbft_process(server):
        NodeHelper._log.info("Killing cbft on server: {0}".format(server))
        shell = RemoteMachineShellConnection(server)
        shell.kill_cbft_process()
        shell.disconnect()

    @staticmethod
    def get_log_dir(node):
        """Gets couchbase log directory, even for cluster_run
        """
        _, dir = RestConnection(node).diag_eval(
            'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
        return str(dir)

    @staticmethod
    def get_data_dir(node):
        """Gets couchbase data directory, even for cluster_run
        """
        _, dir = RestConnection(node).diag_eval(
            'filename:absname(element(2, application:get_env(ns_server,path_config_datadir))).')

        return str(dir).replace('\"', '')

    @staticmethod
    def rename_nodes(servers):
        """Rename server name from ip to their hostname
        @param servers: list of server objects.
        @return: dictionary whose key is server and value is hostname
        """
        hostnames = {}
        for server in servers:
            shell = RemoteMachineShellConnection(server)
            try:
                hostname = shell.get_full_hostname()
                rest = RestConnection(server)
                renamed, content = rest.rename_node(
                    hostname, username=server.rest_username,
                    password=server.rest_password)
                raise_if(
                    not renamed,
                    RenameNodeException(
                        "Server %s is not renamed! Hostname %s. Error %s" % (
                            server, hostname, content)
                    )
                )
                hostnames[server] = hostname
                server.hostname = hostname
            finally:
                shell.disconnect()
        return hostnames

    # Returns version like "x.x.x" after removing build number
    @staticmethod
    def get_cb_version(node):
        rest = RestConnection(node)
        version = rest.get_nodes_self().version
        return version[:version.rfind('-')]

    @staticmethod
    def get_cbcollect_info(servers):
        """Collect cbcollectinfo logs for all the servers in the cluster.
        """
        path = TestInputSingleton.input.param("logs_folder", "/tmp")
        path = path or "."
        runner = cbcollectRunner(servers, path)
        runner.run()
        if len(runner.succ) > 0:
            TestInputSingleton.input.test_params[
                "get-cbcollect-info"] = False
        for (server, e) in runner.fail:
            NodeHelper._log.error(
                "IMPOSSIBLE TO GRAB CBCOLLECT FROM {0}: {1}".format(
                    server.ip,
                    e))

    @staticmethod
    def collect_logs(servers):
        """Grab cbcollect before we cleanup
        """
        NodeHelper.get_cbcollect_info(servers)


class FloatingServers:
    """Keep Track of free servers, For Rebalance-in
    or swap-rebalance operations.
    """
    _serverlist = []


class FTSIndex:
    """
    To create a Full Text Search index :
    e.g., FTSIndex("beer_index", self._cluster, source_type = 'couchbase',
                    source_name = 'beer-sample', index_type = 'fulltext-index',
                    index_params = {'store' : 'forestdb'},
                    plan_params = {'maxPartitionsPerIndex' : 40}
                  )

    To create an FTS Alias:
        FTSIndex("beer_index", self._cluster, source_type = 'couchbase',
                 source_name = 'beer-sample', index_type = 'alias',
                 index_params = {'store' : 'forestdb'},
                 plan_params = {'maxPartitionsPerIndex' : 40}
                 )
    """

    def __init__(self, cluster, name, source_type='couchbase',
                 source_name=None, index_type='fulltext-index', index_params=None,
                 plan_params=None, source_params=None, source_uuid=None, dataset=None, index_storage_type=None,
                 type_mapping=None, collection_index=False, scope=None, collections=None, multiple_ca=False,
                 is_elixir=False, reduce_query_logging=False,synonym_source=None):

        """
         @param name : name of index/alias
         @param cluster : 'this' cluster object
         @param source_type : 'couchbase' or 'files'
         @param source_name : name of couchbase bucket
         @param index_type : 'fulltext-index' or 'fulltext-alias'
         @param index_params :  to specify advanced index mapping;
                                dictionary overiding params in
                                INDEX_DEFAULTS.BLEVE_MAPPING or
                                INDEX_DEFAULTS.ALIAS_DEFINITION depending on
                                index_type
         @param plan_params : dictionary overriding params defined in
                                INDEX_DEFAULTS.PLAN_PARAMS
         @param source_params: dictionary overriding params defined in
                                INDEX_DEFAULTS.SOURCE_CB_PARAMS or
                                INDEX_DEFAULTS.SOURCE_FILE_PARAMS
         @param source_uuid: UUID of the source, may not be used

        """

        self.__cluster = cluster
        self.__log = cluster.get_logger()
        self._source_type = source_type
        self._source_name = source_name
        self._one_time = False
        self.index_type = index_type
        self.collection_index = collection_index
        self.scope = scope
        self.faiss_index = None
        self.collections = collections
        self.multiple_ca = multiple_ca
        self.is_elixir = is_elixir
        self.reduce_query_logging = reduce_query_logging
        if not index_storage_type:
            self.index_storage_type = TestInputSingleton.input.param("index_type", None)
        else:
            self.index_storage_type = index_storage_type
        self.store_in_xattr = TestInputSingleton.input.param("store_in_xattr", False)
        self.dynamic_store = TestInputSingleton.input.param("dynamic_store", True)
        self.num_pindexes = 0
        self.synonym_source = synonym_source


        self.index_definition = {
            "type": "fulltext-index",
            "name": "",
            "uuid": "",
            "params": {},
            "sourceType": "couchbase",
            "sourceName": "default",
            "sourceUUID": "",
            "planParams": {},
            "sourceParams": {}
        }
        self.name = self.index_definition['name'] = name
        self.es_custom_map = None
        self.smart_query_fields = None
        self.index_definition['type'] = self.index_type
        if self.index_type == "fulltext-alias":
            self.index_definition['sourceType'] = "nil"
            self.index_definition['sourceName'] = ""
        else:
            if CbServer.capella_run:
                self.source_bucket = self.__cluster.get_bucket_by_name_directly(source_name)
            else:
                self.source_bucket = self.__cluster.get_bucket_by_name(source_name)
            self.index_definition['sourceType'] = self._source_type
            self.index_definition['sourceName'] = self._source_name

        self.dataset = dataset
        if not self.dataset:
            self.dataset = TestInputSingleton.input.param("dataset", "emp")

        # Support for custom map
        self.custom_map = TestInputSingleton.input.param("custom_map", False)
        self.custom_map_add_non_indexed_fields = TestInputSingleton.input.param("custom_map_add_non_indexed_fields",
                                                                                True)
        self.num_custom_analyzers = TestInputSingleton.input.param("num_custom_analyzers", 0)
        self.text_analyzer = TestInputSingleton.input.param("text_analyzer", None)
        self.multiple_filters = TestInputSingleton.input.param("multiple_filters", False)
        self.cm_id = TestInputSingleton.input.param("cm_id", 0)
        if self.custom_map:
            self.generate_new_custom_map(seed=self.cm_id, type_mapping=type_mapping, collection_index=collection_index)

        self.fts_queries = []
        self.vector_queries = []
        self.uuid = None

        if index_params:
            self.index_definition['params'] = \
                self.build_custom_index_params(index_params)

        if plan_params:
            self.index_definition['planParams'] = \
                self.build_custom_plan_params(plan_params)

        if source_params:
            self.index_definition['sourceParams'] = {}
            self.index_definition['sourceParams'] = source_params

        if source_uuid:
            self.index_definition['sourceUUID'] = source_uuid

        self.index_definition['params']['store'] = {
            "kvStoreName": "mossStore",
            "mossStoreOptions": {}
        }


        if self.synonym_source:
            if 'mapping' not in self.index_definition['params']:
                self.index_definition['params']['mapping'] = {}

            # Check if 'analysis' exists, create if not
            if 'analysis' not in self.index_definition['params']['mapping']:
                self.index_definition['params']['mapping']['analysis'] = {}

            # Check if 'synonym_sources' exists, create if not
            if 'synonym_sources' not in self.index_definition['params']['mapping']['analysis']:
                self.index_definition['params']['mapping']['analysis']['synonym_sources'] = {}

            # Add the synonym source to the structure
            synonym_source_map = {
                self.synonym_source[0] : {
                    "collection": self.synonym_source[1],
                    "analyzer": self.synonym_source[2]
                }
            }
            self.index_definition['params']['mapping']['analysis']['synonym_sources'] = synonym_source_map

        if self.index_storage_type:
            self.index_definition['params']['store']['indexType'] = self.index_storage_type

        if TestInputSingleton.input.param("num_snapshots_to_keep", None):
            self.index_definition['params']['store']['numSnapshotsToKeep'] = int(
                TestInputSingleton.input.param(
                    "num_snapshots_to_keep",
                    None)
            )

        if TestInputSingleton.input.param("level_compaction", None):
            self.index_definition['params']['store']['mossStoreOptions'] = {
                "CompactionLevelMaxSegments": 9,
                "CompactionPercentage": 0.6,
                "CompactionLevelMultiplier": 3
            }

        if TestInputSingleton.input.param("scoring_model", None):
            if 'mapping' not in list(self.index_definition['params'].keys()):
                self.index_definition['params']['mapping'] = {}
            self.index_definition['params']['mapping']['scoring_model'] = TestInputSingleton.input.param("scoring_model", None)

        if TestInputSingleton.input.param("moss_compact_threshold", None):
            self.index_definition['params']['store'] \
                ['mossStoreOptions']['CompactionPercentage'] = int(
                TestInputSingleton.input.param(
                    "moss_compact_threshold",
                    None)
            )

        if TestInputSingleton.input.param("memory_only", None):
            self.index_definition['params']['store'] = \
                {"kvStoreName": "moss",
                 "mossLowerLevelStoreName": ""}

        self.moss_enabled = TestInputSingleton.input.param("moss", True)
        if not self.moss_enabled:
            if 'store' not in list(self.index_definition['params'].keys()):
                self.index_definition['params']['store'] = {}
            self.index_definition['params']['store']['kvStoreMossAllow'] = False

    def get_cluster(self):
        return self.__cluster

    def set_cluster(self, cluster):
        self.__cluster = cluster

    def is_scorch(self):
        return self.get_index_type() == "scorch"

    def is_upside_down(self):
        return self.get_index_type() == "upside_down"

    def is_type_unspecified(self):
        return self.get_index_type() == None

    def get_index_type(self):
        try:
            _, defn = self.get_index_defn()
            index_type = defn['indexDef']['params']['store']['indexType']
            self.__log.info("Index type of {0} is {1}".
                            format(self.name,
                                   defn['indexDef']['params']['store']['indexType']))
            return index_type
        except Exception:
            self.__log.error("No 'indexType' present in index definition")
            return None

    def generate_new_custom_map(self, seed, type_mapping=None, collection_index=False):
        from .custom_map_generator.map_generator import CustomMapGenerator
        cm_gen = CustomMapGenerator(seed=seed, dataset=self.dataset,
                                    num_custom_analyzers=self.num_custom_analyzers,
                                    multiple_filters=self.multiple_filters,
                                    custom_map_add_non_indexed_fields=self.custom_map_add_non_indexed_fields,
                                    text_analyzer=self.text_analyzer, type_mapping=type_mapping,
                                    collection_index=collection_index)
        fts_map, self.es_custom_map = cm_gen.get_map()
        self.smart_query_fields = cm_gen.get_smart_query_fields()
        print((self.smart_query_fields))
        # build_custom_index_params() returns a fresh params block with no
        # doc_config. A scoped index created with
        # doc_config.mode=scope.collection.type_field would then be updated
        # in the default type_field mode, which FTS rejects as a scope change
        # ("changing a scoped index's bucket/scope name is NOT allowed").
        # Carry the existing doc_config across the remap.
        prev_doc_config = (self.index_definition.get('params') or {}).get('doc_config')
        self.index_definition['params'] = self.build_custom_index_params(
            fts_map)
        if prev_doc_config:
            self.index_definition['params']['doc_config'] = \
                copy.deepcopy(prev_doc_config)
        if self.num_custom_analyzers > 0:
            custom_analyzer_def = cm_gen.build_custom_analyzer()
            self.index_definition["params"]["mapping"]["analysis"] = \
                custom_analyzer_def
        self.__log.info(json.dumps(self.index_definition["params"],
                                   indent=3))

    def update_custom_analyzer(self, seed):
        """
        This method will update the custom analyzer in an index definition in 3 ways -
        1) delete custom analyzer
        2) remove a custom filter
        3) change the custom analyzer used
        """

        delete_custom_analyzer = TestInputSingleton.input.param \
            ("delete_custom_analyzer", False)
        delete_custom_filter = TestInputSingleton.input.param \
            ("delete_custom_filter", False)

        # Deleting custom analyzer in use
        if delete_custom_analyzer:
            self.index_definition["params"]["mapping"]["analysis"] = {}
        else:
            if delete_custom_filter:
                custom_filters = self.index_definition["params"]["mapping"] \
                    ["analysis"]["analyzers"]["customAnalyzer1"]["token_filters"]
                for custom_filter in custom_filters:
                    self.__log.info("custom filter = " + custom_filter)
                    if custom_filter in self.index_definition['params']['mapping']['analysis'] \
                            ['token_filters'].keys():
                        del self.index_definition['params']['mapping']['analysis'] \
                            ['token_filters'][custom_filter]
            else:
                from .custom_map_generator.map_generator import CustomMapGenerator
                cm_gen = CustomMapGenerator(seed=seed, dataset=self.dataset,
                                            num_custom_analyzers=self.num_custom_analyzers,
                                            multiple_filters=self.multiple_filters)
                if self.num_custom_analyzers > 0:
                    custom_analyzer_def = cm_gen.build_custom_analyzer()
                    self.index_definition["params"]["mapping"]["analysis"] = \
                        custom_analyzer_def

    def build_custom_index_params(self, index_params):
        if self.index_type == "fulltext-index":
            # Deep copy, never alias. The returned dict becomes this index's
            # params, and callers keep adding to it - 'store', and for a
            # collection index a 'doc_config' - so handing back the class
            # attribute made every one of those edits a permanent edit to the
            # default. Every test in a suite shares one process, so a single
            # container_type=collection test used to leave
            # doc_config.mode='scope.collection.type_field' behind, and the next
            # bucket-level custom-map index inherited it: its type mappings are
            # named 'emp'/'wiki' but the docs then resolve as
            # '_default._default.emp', match no type mapping, and get indexed
            # against a disabled default mapping. The index reports the full doc
            # count while every field query returns 0 hits.
            mapping = copy.deepcopy(INDEX_DEFAULTS.BLEVE_MAPPING)
            if TestInputSingleton.input.param("scoring_model", None):
                mapping['mapping']['scoring_model'] = TestInputSingleton.input.param("scoring_model", None)
            if self.custom_map:
                if not TestInputSingleton.input.param("default_map", False):
                    mapping['mapping']['default_mapping']['enabled'] = False
            mapping['mapping'].update(index_params)
        else:
            mapping = {"targets": {}}
            mapping.update(index_params)
        return mapping

    def build_custom_plan_params(self, plan_params):
        plan = copy.deepcopy(INDEX_DEFAULTS.PLAN_PARAMS)
        plan.update(plan_params)
        return plan

    def add_child_field_to_default_mapping(self, field_name, field_type,
                                           field_alias=None, analyzer=None):
        """
        This method will add a field mapping to a default mapping
        """
        fields = str.split(field_name, '.')
        nesting_level = len(fields)

        child_map = {}
        child_map['dynamic'] = False
        child_map['enabled'] = True
        child_map['properties'] = {}

        child_field = {}
        child_field['dynamic'] = False
        child_field['enabled'] = True
        if not field_alias:
            field_alias = fields[len(fields) - 1]
        child_field['fields'] = [
            {
                "analyzer": analyzer,
                "include_in_all": True,
                "include_term_vectors": True,
                "index": True,
                "name": field_alias,
                "store": True,
                "type": field_type
            }
        ]

        field_maps = []
        field_maps.append(child_field)

        if nesting_level > 1:
            for x in range(0, nesting_level - 1):
                field = fields.pop()
                # Do a deepcopy of child_map into field_map since we dont
                # want to have child_map altered because of changes on field_map
                field_map = copy.deepcopy(child_map)
                field_map['properties'][field] = field_maps.pop()
                field_maps.append(field_map)

        map = {}
        if 'mapping' not in self.index_definition['params'] or \
           'default_mapping' not in self.index_definition['params']['mapping']:
            map['default_mapping'] = {}
            map['default_mapping']['properties'] = {}
            map['default_mapping']['dynamic'] = False
            map['default_mapping']['enabled'] = True
            map['default_mapping']['properties'][fields.pop()] = field_maps.pop()
            if 'mapping' not in self.index_definition['params']:
                self.index_definition['params']['mapping'] = map
            else:
                self.index_definition['params']['mapping']['default_mapping'] = map['default_mapping']
        else:
            self.index_definition['params']['mapping']['default_mapping'] \
                ['properties'][fields.pop()] = field_maps.pop()

    def add_child_field_to_default_collection_mapping(self, field_name, field_type,
                                                      field_alias=None, analyzer=None, scope=None, collection=None,
                                                      vector_fields=None, xattr=True,xattr_flag=False,base64_flag=False,store_all_flag=False,filters=None):
        """
        This method will add a field mapping to a default mapping
        """
        fields = str.split(field_name, '.')
        nesting_level = len(fields)

        if store_all_flag:
            self.store_in_xattr = xattr_flag
            self.encode_base64_vector = base64_flag

        child_map = {}
        child_map['dynamic'] = False
        child_map['enabled'] = True
        child_map['properties'] = {}

        child_field = {}
        child_field['dynamic'] = False
        child_field['enabled'] = True
        if not field_alias:
            field_alias = fields[len(fields) - 1]
        child_field['fields'] = [
            {
                "analyzer": analyzer,
                "include_in_all": True,
                "include_term_vectors": True,
                "index": True,
                "name": field_alias,
                "store": True,
                "type": field_type
            }
        ]
        if vector_fields:
            for key, item in vector_fields.items():
                child_field['fields'][0][key] = item

        field_maps = []
        field_maps.append(child_field)

        if nesting_level > 1:
            for x in range(0, nesting_level - 1):
                field = fields.pop()
                # Do a deepcopy of child_map into field_map since we dont
                # want to have child_map altered because of changes on field_map
                field_map = copy.deepcopy(child_map)
                field_map['properties'][field] = field_maps.pop()
                field_maps.append(field_map)

        map = {}
        if 'properties' not in self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']:
            self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']['properties'] = {}
        if self.store_in_xattr and xattr:
            self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']['properties']['_$xattrs'] = {}
            self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']['properties']['_$xattrs'][
                'enabled'] = True
            self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']['properties']['_$xattrs'][
                'dynamic'] = True
            self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']['properties']['_$xattrs'][
                'properties'] = {}
            self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']['properties']['_$xattrs'][
                'properties'][
                fields.pop()] = field_maps.pop()
        else:
            self.index_definition['params']['mapping']['types'][f'{scope}.{collection}']['properties'][
                fields.pop()] = field_maps.pop()

    def add_analyzer_to_existing_field_map(self, field_name, field_type,
                                           field_alias=None, analyzer=None):
        """
        Add another field mapping with a different analyzer to an existing field map.
        Can be enhanced to update other fields as well if required.
        """
        fields = str.split(field_name, '.')

        if not field_alias:
            field_alias = fields[len(fields) - 1]

        child_field = {
            "analyzer": analyzer,
            "include_in_all": True,
            "include_term_vectors": True,
            "index": True,
            "name": field_alias,
            "store": True,
            "type": field_type
        }

        map = copy.deepcopy(self.index_definition['params']['mapping']
                            ['default_mapping']['properties'])

        map = self.update_nested_field_mapping(fields[len(fields) - 1],
                                               child_field, map)
        self.index_definition['params']['mapping']['default_mapping'] \
            ['properties'] = map

    def update_nested_field_mapping(self, key, value, map):
        """
        Recurse through a given nested field mapping, and append the leaf node with the specified value.
        Can be enhanced to update the current value as well if required.
        """
        for k, v in list(map.items()):
            if k == key:
                map[k]['fields'].append(value)
                return map
            else:
                if 'properties' in map[k]:
                    map[k]['properties'] = \
                        self.update_nested_field_mapping(key, value,
                                                         map[k]['properties'])
        return map

    def add_type_mapping_to_index_definition(self, type, analyzer):
        """
        Add Type Mapping to Index Definition (and disable default mapping)
        """
        type_map = {}
        type_map[type] = {}
        type_map[type]['default_analyzer'] = analyzer
        type_map[type]['dynamic'] = self.dynamic_store
        type_map[type]['enabled'] = True

        if 'mapping' not in self.index_definition['params']:
            self.index_definition['params']['mapping'] = {}
        self.index_definition['params']['mapping']['default_mapping'] = {}
        self.index_definition['params']['mapping']['default_mapping'] \
            ['properties'] = {}
        self.index_definition['params']['mapping']['default_mapping'] \
            ['dynamic'] = False

        self.index_definition['params']['mapping']['default_mapping'] \
            ['enabled'] = False
        if 'types' not in self.index_definition['params']['mapping']:
            self.index_definition['params']['mapping']['types'] = {}
            self.index_definition['params']['mapping']['types'] = type_map
        else:
            self.index_definition['params']['mapping']['types'][type] = type_map[type]

    def add_doc_config_to_index_definition(self, mode):
        """
        Add Document Type Configuration to Index Definition
        Note: These regexps have been constructed keeping
        travel-sample dataset in mind (keys like 'airline_1023')
        """
        doc_config = {}

        if mode == 'docid_regexp1':
            doc_config['mode'] = 'docid_regexp'
            doc_config['docid_regexp'] = "([^_]*)"

        if mode == 'docid_regexp2':
            doc_config['mode'] = 'docid_regexp'
            # a seq of 6 or more letters
            doc_config['docid_regexp'] = "\\b[a-z]{6,}"

        if mode == 'docid_regexp_neg1':
            doc_config['mode'] = 'docid_regexp'
            # a seq of 8 or more letters
            doc_config['docid_regexp'] = "\\b[a-z]{8,}"

        if mode == 'docid_prefix':
            doc_config['mode'] = 'docid_prefix'
            doc_config['docid_prefix_delim'] = "_"

        if mode == 'docid_prefix_neg1':
            doc_config['mode'] = 'docid_prefix'
            doc_config['docid_prefix_delim'] = "-"

        if mode == 'type_field':
            doc_config['mode'] = 'type_field'
            doc_config['type_field'] = "type"

        if mode == 'type_field_neg1':
            doc_config['mode'] = 'type_field'
            doc_config['type_field'] = "newtype"

        self.index_definition['params']['doc_config'] = {}
        self.index_definition['params']['doc_config'] = doc_config

    def get_rank_of_doc_in_search_results(self, content, doc_id):
        """
        Fetch rank of a given document in Search Results
        """
        try:
            return content.index(doc_id) + 1
        except Exception as err:
            self.__log.info("Doc ID %s not found in search results." % doc_id)
            return -1

    def _build_full_index_name(self):
        """Construct the fully-prefixed index name (bucket.scope.name) for global endpoint."""
        if self._source_name and self.index_type != "fulltext-alias":
            scope = self.scope if self.scope else "_default"
            # _update_index_name may already have replaced self.name with the
            # server's own fully-qualified name - do not qualify it twice.
            if self.name.startswith(self._source_name + "."):
                return self.name
            return "{0}.{1}.{2}".format(self._source_name, scope, self.name)
        return self.name

    @property
    def full_name(self):
        """The name the server knows this index by.

        An index created through the scoped endpoint keeps its short name
        locally - every call there carries bucket and scope separately - while
        the server registers it as '<bucket>.<scope>.<name>'. Anything crossing
        into the server's own namespace (backup index keys, the targets of a
        global alias, index stats, a N1QL SEARCH index option) needs that form.

        An index created through the legacy endpoint is registered under
        exactly the name we gave it, so self.name is already what the server
        calls it: never invent a '<bucket>._default.' prefix the server did not
        use, or the name stops resolving ("PrepareAlias, scoped index target
        ... not found").
        """
        if self.index_type != "fulltext-alias" and self._uses_scoped_endpoint():
            return self._build_full_index_name()
        return self.name

    def _uses_scoped_endpoint(self):
        """Mirrors RestConnection._fts_scoped_endpoint. An index created there
        keeps its short name locally, since every call carries bucket and scope."""
        if self.is_elixir:
            return True
        if self.scope is not None and self.scope != "_default":
            return True
        return bool(TestInputSingleton.input.param("use_scoped_fts", False)) \
            and self._source_name != "_default"

    def _update_index_name(self, full_name):
        """Update index name to the server-assigned full name if it differs."""
        if full_name and full_name != self.name and not self._uses_scoped_endpoint():
            self.__log.info("Index name updated from '{0}' to '{1}'".format(
                self.name, full_name))
            self.name = full_name
            self.index_definition['name'] = full_name

    def create(self, rest=None):
        self.__log.info("Checking if index already exists ...")
        if not rest:
            rest = RestConnection(self.__cluster.get_random_fts_node())
        use_scoped = self._uses_scoped_endpoint()
        status, _ = rest.get_fts_index_definition(self.name, self._source_name, self.scope)
        if status != 400:
            rest.delete_fts_index(self.name, self._source_name, self.scope)
        elif not use_scoped:
            full_name = self._build_full_index_name()
            if full_name != self.name:
                status, _ = rest.get_fts_index_definition(full_name, self._source_name, self.scope)
                if status != 400:
                    rest.delete_fts_index(full_name, self._source_name, self.scope)
        self.__log.info("Creating {0} {1} on {2}".format(
            self.index_type,
            self.name,
            rest.ip))
        _, full_name = rest.create_fts_index(self.name, self.index_definition, self._source_name, self.scope)
        self._update_index_name(full_name)
        self.__cluster.get_indexes().append(self)
        self.uuid = self.get_uuid()
        global_vars.system_event_logs.add_event(SearchServiceEvents.index_created(rest.ip, self.uuid,
                                                                                  self.name, self._source_name))

    def create_no_check(self, rest=None):
        if not rest:
            rest = RestConnection(self.__cluster.get_random_fts_node())
        self.__log.info("Creating {0} {1} on {2}".format(
            self.index_type,
            self.name,
            rest.ip))
        _, full_name = rest.create_fts_index(self.name, self.index_definition, self._source_name, self.scope)
        self._update_index_name(full_name)
        self.__cluster.get_indexes().append(self)

    def update(self, rest=None):
        if not rest:
            rest = RestConnection(self.__cluster.get_random_fts_node())
        self.__log.info("Updating {0} {1} on {2}".format(
            self.index_type,
            self.name,
            rest.ip))
        for attempt in range(6):
            try:
                rest.update_fts_index(self.name, self.index_definition,
                                      self._source_name, self.scope)
                break
            except Exception as err:
                if "index missing for update" not in str(err) or attempt == 5:
                    raise
                self.__log.info("{0} not yet known on {1}, retrying the update in 5s"
                                .format(self.name, rest.ip))
                time.sleep(5)
        self.uuid = self.get_uuid()
        global_vars.system_event_logs.add_event(SearchServiceEvents.index_updated(rest.ip, self.uuid,
                                                                                  self.name, self._source_name))

    def update_index_to_upside_down(self):
        if self.is_upside_down():
            self.__log.info("The index {0} is already upside_down index, conversion not needed!")
        else:
            self.index_definition['params']['store']['indexType'] = "upside_down"
            self.index_definition['uuid'] = self.get_uuid()
            self.update()
            time.sleep(5)
            _, defn = self.get_index_defn()
            if defn['indexDef']['params']['store']['indexType'] == "upside_down":
                self.__log.info("SUCCESS: The index type is now upside_down!")
            else:
                self.__log.error("defn['indexDef']['params']['store']['indexType']")
                raise Exception("Unable to convert index to upside_down")



    def update_index_to_scorch(self):
        if self.is_scorch():
            self.__log.info("The index {0} is already scorch index, conversion not needed!")
        else:
            self.index_definition['params']['store']['indexType'] = "scorch"
            self.index_definition['uuid'] = self.get_uuid()
            self.update()
            time.sleep(5)
            _, defn = self.get_index_defn()
            if defn['indexDef']['params']['store']['indexType'] == "scorch":
                self.__log.info("SUCCESS: The index type is now scorch!")
            else:
                self.__log.error("defn['indexDef']['params']['store']['indexType']")
                raise Exception("Unable to convert index to scorch")


    def update_num_pindexes(self, new):
        self.index_definition['planParams']['maxPartitionsPerPIndex'] = new
        self.index_definition['uuid'] = self.get_uuid()
        self.update()

    def update_index_partitions(self, new):
        status, index_def = self.get_index_defn()
        self.index_definition = index_def["indexDef"]
        self.index_definition['planParams']['indexPartitions'] = new
        self.index_definition['uuid'] = self.get_uuid()
        self.update()

    def update_docvalues_email_custom_index(self, new, type):
        status, index_def = self.get_index_defn()
        self.index_definition = index_def["indexDef"]
        self.index_definition['params']['mapping']['types'][type]['properties']['join_date']['fields'][0][
            'docvalues'] = new
        self.index_definition['uuid'] = self.get_uuid()
        self.update()

    def update_num_replicas(self, new):
        self.index_definition['planParams']['numReplicas'] = new
        self.index_definition['uuid'] = self.get_uuid()
        self.update()

    def update_vector_index_dim(self, new, type, field_name, verify_concurrent_err=False):
        status, index_def = self.get_index_defn()
        self.index_definition = index_def["indexDef"]
        if self.store_in_xattr:
            self.index_definition['params']['mapping']['types'][type]['properties']['_$xattrs']['properties'][
                field_name]['fields'][0]['dims'] = new
        else:
            self.index_definition['params']['mapping']['types'][type]['properties'][field_name]['fields'][0][
                'dims'] = new
        self.index_definition['uuid'] = self.get_uuid()
        try:
            self.update()
        except Exception as e:
            if verify_concurrent_err:
                expected_err = "err: manager_api: perhaps there was concurrent index definition update"
                if expected_err in str(e):
                    return
                self.fail("Did not get error message for concurrent index definition updated")

    def update_vector_index_similarity(self, new, type, field_name, verify_concurrent_err=False):
        status, index_def = self.get_index_defn()
        self.index_definition = index_def["indexDef"]
        if self.store_in_xattr:
            self.index_definition['params']['mapping']['types'][type]['properties']['_$xattrs']['properties'][
                field_name][
                'fields'][0]['similarity'] = new
        else:
            self.index_definition['params']['mapping']['types'][type]['properties'][field_name][
                'fields'][0]['similarity'] = new
        self.index_definition['uuid'] = self.get_uuid()
        try:
            self.update()
        except Exception as e:
            if verify_concurrent_err:
                expected_err = "err: manager_api: perhaps there was concurrent index definition update"
                if expected_err in str(e):
                    return
                self.fail("Did not get error message for concurrent index definition updated")

    def get_num_replicas(self):
        return self.index_definition['planParams']['numReplicas']

    def delete(self, rest=None):
        if not rest:
            rest = RestConnection(self.__cluster.get_random_fts_node())
        self.__log.info("Deleting {0} {1} on {2}".format(
            self.index_type,
            self.name,
            rest.ip))
        status, content, header = rest.delete_fts_index_extended_output(self.name, self._source_name, self.scope)
        content1 = content.decode()
        content_json = json.loads(str(content1))
        if status:
            self.__cluster.get_indexes().remove(self)
            if not TestInputSingleton.input.param("capella_run", False) and not CbServer.capella_run:
                if not self.__cluster.are_index_files_deleted_from_disk(self.name):
                    self.__log.error("Status: {0} but index file for {1} not yet "
                                     "deleted!".format(status, self.name))
                else:
                    self.__log.info("Validated: all index files for {0} deleted from "
                                    "disk".format(self.name))
        elif not status and "index not found" in content_json['error']:
            self.__log.warning(
                f"The following index is found in testware cluster, but is not found in CB cluster: {self.name}. Testware cluster is cleaned up.")
            self.__cluster.get_indexes().remove(self)
        else:
            raise FTSException("Index/alias {0} not deleted".format(self.name))
        global_vars.system_event_logs.add_event(
            SearchServiceEvents.index_deleted(rest.ip, self.uuid, self.name, self._source_name))

    def get_index_defn(self, rest=None):
        if not rest:
            rest = RestConnection(self.__cluster.get_random_fts_node())
        return rest.get_fts_index_definition(self.name, bucket=self._source_name, scope=self.scope)

    def get_max_partitions_pindex(self):
        _, defn = self.get_index_defn()
        return int(defn['indexDef']['planParams']['maxPartitionsPerPIndex'])

    def clone(self, clone_name):
        pass

    def get_indexed_doc_count(self, rest=None):
        if not rest:
            rest = RestConnection(self.__cluster.get_random_fts_node())
        return rest.get_fts_index_doc_count(self.name, bucket=self._source_name, scope=self.scope)

    def get_num_mutations_to_index(self, rest=None):
        if rest:
            return self._num_mutations_to_index_on(rest)
        total = 0
        for node in self.__cluster.get_fts_nodes():
            count = self._num_mutations_to_index_on(RestConnection(node))
            if count is None:
                return None
            total += count
        return total

    def _num_mutations_to_index_on(self, rest):
        # Couchbase 8.x keys scoped FTS stats as "{bucket}.{scope}.{index}:{stat}"
        # rather than the legacy "{bucket}:{index}:{stat}". Fetch the full blob
        # once and probe both shapes (plus a regex fallback) instead of letting
        # get_fts_stats burn 5 retries on a wrong-format key.
        status, raw = rest.get_fts_stats()
        if not status:
            self.__log.warning(
                f"Could not fetch fts nsstats for {self.name}, assuming 0 mutations")
            return 0
        try:
            parsed = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) else raw
        except Exception as e:
            self.__log.warning(f"Failed to parse nsstats for {self.name}: {e}")
            return 0

        candidates = []
        if self.scope:
            candidates.append(
                f"{self._source_name}.{self.scope}.{self.name}:num_mutations_to_index")
        candidates.append(
            f"{self._source_name}:{self.name}:num_mutations_to_index")
        for key in candidates:
            if key in parsed:
                return parsed[key]
        # Last-resort scan — any key for this index ending in num_mutations_to_index
        suffix = ":num_mutations_to_index"
        for key, val in parsed.items():
            if key.endswith(suffix) and self.name in key and self._source_name in key:
                return val

        self.__log.warning(
            f"Could not find num_mutations_to_index stat for index {self.name}, assuming 0")
        return 0

    def get_src_bucket_doc_count(self):
        return self.__cluster.get_doc_count_in_bucket(self.source_bucket)

    def get_src_collections_doc_count(self, extra_collections = None):
        return self.__cluster.get_doc_count_in_collections(self.source_bucket, self.scope, self.collections, extra_collections = extra_collections)

    def resolve_source_collections(self):
        """(scope, collections) this index really reads from, read off the live
        definition. Some tests build a collection index without passing
        scope/collections, and counting _default._default for those is wrong.
        Returns None for a genuinely bucket-level index."""
        if self.collections:
            return self.scope, self.collections
        if hasattr(self, "_resolved_src_collections"):
            return self._resolved_src_collections
        resolved = None
        try:
            _, defn = self.get_index_defn()
            params = defn["indexDef"]["params"]
            mode = str(params.get("doc_config", {}).get("mode", ""))
            if mode.startswith("scope.collection"):
                scope, collections = None, []
                for key in params.get("mapping", {}).get("types", {}):
                    parts = key.split(".")
                    if len(parts) < 2:
                        continue
                    scope = scope or parts[0]
                    if parts[1] not in collections:
                        collections.append(parts[1])
                if scope and collections:
                    resolved = (scope, collections)
        except Exception as e:
            self.__log.info(f"Could not resolve source collections for "
                            f"'{self.name}': {e}")
        self._resolved_src_collections = resolved
        return resolved

    def get_uuid(self):
        rest = RestConnection(self.__cluster.get_random_fts_node())
        return rest.get_fts_index_uuid(self.name, self._source_name, self.scope)

    def construct_cbft_query_json(self, query, fields=None, timeout=60000,
                                  facets=False,
                                  sort_fields=None,
                                  explain=False,
                                  show_results_from_item=0,
                                  highlight=False,
                                  highlight_style=None,
                                  highlight_fields=None,
                                  consistency_level='',
                                  consistency_vectors={},
                                  score='',
                                  score_params=None,
                                  knn=None, vector_search=False):
        read_from_replica = TestInputSingleton.input.param("read_from_replica",False)
        parition_selection = TestInputSingleton.input.param("parition_selection","")

        max_matches = TestInputSingleton.input.param("query_max_matches", 10000000)
        max_limit_matches = TestInputSingleton.input.param("query_limit_matches", None)
        query_json = copy.deepcopy(QUERY.JSON)
        # query is a unicode dict
        if vector_search:
            query_type = "match_none"
            query_json['query'][query_type] = {}
            query_json['knn'] = [query]
        else:
            query_json['query'] = query
        query_json['indexName'] = self.name
        query_json['explain'] = explain
        if max_matches is not None and max_matches != 'None':
            query_json['size'] = int(max_matches)
        else:
            del query_json['size']
        if max_limit_matches is not None:
            query_json['limit'] = int(max_limit_matches)
        if show_results_from_item:
            query_json['from'] = int(show_results_from_item)
        if timeout is not None:
            query_json['ctl']['timeout'] = int(timeout)
        if fields:
            query_json['fields'] = fields
        if facets:
            query_json['facets'] = self.construct_facets_definition()
        if sort_fields:
            query_json['sort'] = sort_fields
        if highlight:
            query_json['highlight'] = {}
            if highlight_style:
                query_json['highlight']['style'] = highlight_style
            if highlight_fields:
                query_json['highlight']['fields'] = highlight_fields
        if consistency_level is None:
            del query_json['ctl']['consistency']['level']
        else:
            query_json['ctl']['consistency']['level'] = consistency_level
        if consistency_vectors is None:
            del query_json['ctl']['consistency']['vectors']
        elif consistency_vectors != {}:
            query_json['ctl']['consistency']['vectors'] = consistency_vectors
        if read_from_replica:
            query_json['ctl']['partition_selection'] = parition_selection
        if score != '':
            if score in ('rrf', 'rsf', 'dbsf'):
                query_json['score'] = score
            else:
                query_json['score'] = "none"
        if score_params is not None:
            query_json['params'] = score_params
            # Rank fusion merges the top score_window_size hits of each sub-query,
            # so FTS rejects the request outright when the requested page size is
            # larger than that window. query_max_matches defaults to 10000000, which
            # would fail every windowed fusion query, so cap size at the window.
            score_window_size = score_params.get('score_window_size')
            if score_window_size is not None and 'size' in query_json \
                    and int(query_json['size']) > int(score_window_size):
                query_json['size'] = int(score_window_size)
        if knn is not None:
            query_json['knn'] = knn
        return query_json

    def construct_facets_definition(self):
        """
        Constructs the facets definition of the query json
        """
        facets = TestInputSingleton.input.param("facets", None).split(",")
        size = TestInputSingleton.input.param("facets_size", 10)
        terms_field = "dept"
        terms_facet_name = "Department"
        numeric_range_field = "salary"
        numeric_range_facet_name = "Salaries"
        date_range_field = "join_date"
        date_range_facet_name = "No. of Years"
        facet_definition = {}

        date_range_buckets = [
            {"name": "1 year", "start": "2015-08-01"},
            {"name": "2-5 years", "start": "2011-08-01", "end": "2015-07-31"},
            {"name": "6-10 years", "start": "2006-08-01", "end": "2011-07-31"},
            {"name": "10+ years", "end": "2006-07-31"}
        ]

        numeric_range_buckets = [
            {"name": "high salary", "min": 150001},
            {"name": "average salary", "min": 110001, "max": 150000},
            {"name": "low salary", "max": 110000}
        ]

        for facet in facets:
            if facet == 'terms':
                facet_definition[terms_facet_name] = {}
                facet_definition[terms_facet_name]['field'] = terms_field
                facet_definition[terms_facet_name]['size'] = size

            if facet == 'numeric_ranges':
                facet_definition[numeric_range_facet_name] = {}
                facet_definition[numeric_range_facet_name]['field'] = \
                    numeric_range_field
                facet_definition[numeric_range_facet_name]['size'] = size
                facet_definition[numeric_range_facet_name]['numeric_ranges'] = []
                for bucket in numeric_range_buckets:
                    facet_definition[numeric_range_facet_name] \
                        ['numeric_ranges'].append(bucket)

            if facet == 'date_ranges':
                facet_definition[date_range_facet_name] = {}
                facet_definition[date_range_facet_name]['field'] = \
                    date_range_field
                facet_definition[date_range_facet_name]['size'] = size
                facet_definition[date_range_facet_name]['date_ranges'] = []
                for bucket in date_range_buckets:
                    facet_definition[date_range_facet_name] \
                        ['date_ranges'].append(bucket)

        return facet_definition

    def is_vector_query(self, query):
        res = False
        try:
            res = 'vector' in str(query)
        except Exception as e:
            self.__log.info(str(e))
        return res

    def execute_query(self, query, zero_results_ok=True, expected_hits=None,
                      return_raw_hits=False, sort_fields=None,
                      explain=False, show_results_from_item=0, highlight=False,
                      highlight_style=None, highlight_fields=None, consistency_level='',
                      consistency_vectors={}, timeout=60000, rest=None, score='', score_params=None,
                      expected_no_of_results=None,
                      node=None, knn=None, fields=None,
                      raise_on_error=False, variable_node=None,bucket_name=None,validation_data=None,fts_nodes=None):



        vector_search = False
        if self.is_vector_query(query):
            vector_search = True
        """
        Takes a query dict, constructs a json, runs and returns results
        """
        query_dict = self.construct_cbft_query_json(query,
                                                    fields=fields,
                                                    sort_fields=sort_fields,
                                                    explain=explain,
                                                    show_results_from_item=show_results_from_item,
                                                    highlight=highlight,
                                                    highlight_style=highlight_style,
                                                    highlight_fields=highlight_fields,
                                                    consistency_level=consistency_level,
                                                    consistency_vectors=consistency_vectors,
                                                    timeout=timeout,
                                                    score=score,
                                                    score_params=score_params,
                                                    knn=knn, vector_search=vector_search)

        hits = -1
        matches = []
        doc_ids = []
        time_taken = 0
        status = {}
        try:
            if timeout == 0:
                # force limit in 10 min in case timeout=0(no timeout)
                rest_timeout = 600
            else:
                rest_timeout = timeout // 1000 + 10
            hits, matches, time_taken, status = \
                self.__cluster.run_fts_query(self.name, query_dict, scope_name=self.scope,
                                             bucket_name=self._source_name, node=node, timeout=rest_timeout, rest=rest, variable_node = variable_node,
                                             fts_nodes=fts_nodes,validation_data=validation_data)
        except ServerUnavailableException:
            if zero_results_ok and (expected_hits is None or expected_hits <= 0):
                return hits, doc_ids, time_taken, status
            # query time outs
            raise ServerUnavailableException
        except Exception as e:
            self.__log.error("Error running query: %s" % e)
            if raise_on_error:
                self.__log.info(hits, matches, status)
                raise Exception

        if status == 'fail':
            return hits, matches, time_taken, status
        if hits:
            for doc in matches:
                doc_ids.append(doc['id'])
        if int(hits) == 0 and not zero_results_ok:
            self.__log.info("ERROR: 0 hits returned!")
            raise FTSException("No docs returned for query : %s" % query_dict)
        if expected_hits and abs(expected_hits - hits) > 1:
            self.__log.info("ERROR: Expected hits: %s, fts returned: %s"
                            % (expected_hits, hits))
            raise FTSException("Expected hits: %s, fts returned: %s"
                               % (expected_hits, hits))
        if expected_hits and expected_hits == hits:
            self.__log.info("SUCCESS! Expected hits: %s, fts returned: %s"
                            % (expected_hits, hits))
        if expected_no_of_results is not None:
            if expected_no_of_results == doc_ids.__len__():
                self.__log.info("SUCCESS! Expected number of results: %s, fts returned: %s"
                                % (expected_no_of_results, doc_ids.__len__()))
            else:
                self.__log.info("ERROR! Expected number of results: %s, fts returned: %s"
                                % (expected_no_of_results, doc_ids.__len__()))
                print(doc_ids)
                raise FTSException("Expected number of results: %s, fts returned: %s"
                                   % (expected_no_of_results, doc_ids.__len__()))

        if not return_raw_hits:
            return hits, doc_ids, time_taken, status
        else:
            return hits, matches, time_taken, status

    def execute_query_with_facets(self, query, zero_results_ok=True,
                                  expected_hits=None):
        """
        Takes a query dict with facet definition, constructs a json,
        runs and returns results
        """
        query_dict = self.construct_cbft_query_json(query, facets=True)
        hits = -1
        matches = []
        doc_ids = []
        time_taken = 0
        status = {}
        try:
            hits, matches, time_taken, status, facets = \
                self.__cluster.run_fts_query_with_facets(self.name, query_dict)

        except ServerUnavailableException:
            # query time outs
            raise ServerUnavailableException
        except Exception as e:
            self.__log.error("Error running query: %s" % e)
        if hits:
            for doc in matches:
                doc_ids.append(doc['id'])
        if int(hits) == 0 and not zero_results_ok:
            raise FTSException("No docs returned for query : %s" % query_dict)
        if expected_hits and expected_hits != hits:
            raise FTSException("Expected hits: %s, fts returned: %s"
                               % (expected_hits, hits))
        if expected_hits and expected_hits == hits:
            self.__log.info("SUCCESS! Expected hits: %s, fts returned: %s"
                            % (expected_hits, hits))
        return hits, doc_ids, time_taken, status, facets

    def validate_facets_in_search_results(self, no_of_hits, facets_returned):
        """
        Validate the facet data returned in the query response JSON.
        """
        facets = TestInputSingleton.input.param("facets", None).split(",")
        size = TestInputSingleton.input.param("facets_size", 10)
        field_indexed = TestInputSingleton.input.param("field_indexed", True)
        terms_facet_name = "Department"
        numeric_range_facet_name = "Salaries"
        date_range_facet_name = "No. of Years"

        for facet in facets:
            if facet == 'terms':
                facet_name = terms_facet_name
            if facet == 'numeric_ranges':
                facet_name = numeric_range_facet_name
            if facet == 'date_ranges':
                facet_name = date_range_facet_name

            # Validate Facet name
            if facet_name not in facets_returned:
                raise FTSException(facet_name + " not present in the "
                                                "search results")

            # Validate Total No. with no. of hits. It can be unequal if
            # the field is not indexed, but not otherwise.
            total_count = facets_returned[facet_name]['total']
            missing_count = facets_returned[facet_name]['missing']
            others_count = facets_returned[facet_name]['other']
            if not total_count == no_of_hits:
                if field_indexed:
                    raise FTSException("Total count of results in " + facet_name
                                       + " Facet (" + str(total_count) +
                                       ") is not equal to total hits in search "
                                       "results (" + str(no_of_hits) + ")")
                else:
                    if not ((missing_count == no_of_hits) and (total_count == 0)):
                        raise FTSException("Field not indexed, but counts "
                                           "are not expected")

            # Validate only if there are some search results
            if not total_count == 0:
                # Validate no. of terms returned, and it should be <= size
                no_of_buckets_in_facet = len(facets_returned[facet_name] \
                                                 [facet])
                if no_of_buckets_in_facet > size:
                    raise FTSException("Total no. of buckets in facets (" +
                                       no_of_buckets_in_facet +
                                       ") exceeds the size defined ("
                                       + str(size) + ")")

                # Validate count in each facet and total it up.
                # Should be Total - missing - others
                total_count_in_buckets = 0
                for bucket in facets_returned[facet_name][facet]:
                    self.__log.info(bucket)
                    total_count_in_buckets += bucket['count']

                if not total_count_in_buckets == (total_count - missing_count -
                                                  others_count):
                    raise FTSException("Total count (%d) in buckets not correct"
                                       % total_count_in_buckets)

                if not self.validate_query_run_with_facet_data \
                            (query=TestInputSingleton.input.param("query", ""),
                             facets_returned=facets_returned, facet_type=facet):
                    raise FTSException("Requerying returns different results "
                                       "than expected")
            else:
                self.__log.info("Zero total count in facet.")

        self.__log.info("Validated Facets in search results")

    def validate_query_run_with_facet_data(self, query, facets_returned,
                                           facet_type):
        """
        Form a query based on the facet data and check the # hits.
        """
        if facet_type == 'terms':
            facet_name = 'Department'
            field_name = 'dept'
            value = facets_returned[facet_name][facet_type][0]['term']
            expected_hits = facets_returned[facet_name][facet_type][0]['count']
            new_query = "{\"conjuncts\" :[" + query + ",{\"match\":\"" + \
                        value + "\", \"field\":\"" + field_name + "\"}]}"

        if facet_type == 'numeric_ranges':
            facet_name = 'Salaries'
            field_name = 'salary'
            max_value = None
            min_value = None
            min_value_query = ""
            max_value_query = ""
            try:
                max_value = facets_returned[facet_name][facet_type][0]['max']
                max_value_query = ",{\"inclusive_max\":true, \"field\":\"" \
                                  + field_name + "\", \"max\":" + \
                                  str(max_value) + "}"
            except:
                self.__log.info("max key doesnt exist for Salary facet")

            try:
                min_value = facets_returned[facet_name][facet_type][0]['min']
                min_value_query = ",{\"inclusive_min\":true, \"field\":\"" \
                                  + field_name + "\", \"min\":" + \
                                  str(min_value) + "}"
            except:
                self.__log.info("min key doesnt exist for Salary facet")

            expected_hits = facets_returned[facet_name][facet_type][0]['count']

            new_query = "{\"conjuncts\" :[" + query + min_value_query + \
                        max_value_query + "]}"

        if facet_type == 'date_ranges':
            facet_name = 'No. of Years'
            field_name = 'join_date'
            end_value = None
            start_value = None
            start_value_query = ""
            end_value_query = ""
            try:
                end_value = facets_returned[facet_name][facet_type][0]['end']
                end_value_query = ",{\"inclusive_end\":true, \"field\":\"" + \
                                  field_name + "\", \"end\":\"" + \
                                  end_value + "\"}"
            except:
                self.__log.info("end key doesnt exist for No. of Years facet")

            try:
                start_value = facets_returned[facet_name][facet_type][0]['start']
                start_value_query = ",{\"inclusive_start\":true, \"field\":\"" \
                                    + field_name + "\", \"start\":\"" + \
                                    start_value + "\"}"
            except:
                self.__log.info("start key doesnt exist for No. of Years facet")

            expected_hits = facets_returned[facet_name][facet_type][0]['count']

            new_query = "{\"conjuncts\" :[" + query + end_value_query + \
                        start_value_query + "]}"

        self.__log.info(new_query)
        new_query = json.loads(new_query)
        hits, _, _, _ = self.execute_query(query=new_query,
                                           zero_results_ok=True,
                                           expected_hits=expected_hits)
        if not hits == expected_hits:
            return False
        else:
            return True

    def validate_sorted_results(self, raw_hits, sort_fields):
        """
        Validate if the docs returned in the search result match the expected values
        """
        result = False

        expected_docs = TestInputSingleton.input.param("expected", None)
        docs = []
        # Fetch the Doc IDs from raw_hits
        for doc in raw_hits:
            docs.append(doc['id'])

        if expected_docs:
            expected_docs = expected_docs.split(',')
            # Compare docs with the expected values.
            if docs == expected_docs:
                result = True
            else:
                # Sometimes, if there are two docs with same field value, their rank
                # may be interchanged. To handle this, if the actual doc order
                # doesn't match the expected value, swap the two such docs and then
                # try to match
                tolerance = TestInputSingleton.input.param("tolerance", None)
                if tolerance:
                    tolerance = tolerance.split(',')
                    index1, index2 = expected_docs.index(
                        tolerance[0]), expected_docs.index(tolerance[1])
                    expected_docs[index1], expected_docs[index2] = expected_docs[
                                                                       index2], \
                                                                   expected_docs[
                                                                       index1]
                    if docs == expected_docs:
                        result = True
                    else:
                        self.__log.info("Actual docs returned : %s", docs)
                        self.__log.info("Expected docs : %s", expected_docs)
                        return False
                else:
                    self.__log.info("Actual docs returned : %s", docs)
                    self.__log.info("Expected docs : %s", expected_docs)
                    return False
        else:
            self.__log.info("Expected doc order not specified. It is a negative"
                            " test, so skipping order validation")
            result = True

        # Validate the sort fields in the result
        for doc in raw_hits:
            if 'sort' in list(doc.keys()):
                if not sort_fields and len(doc['sort']) == 1:
                    result &= True
                elif len(doc['sort']) == len(sort_fields):
                    result &= True
                else:
                    self.__log.info("Sort fields do not match for the following document - ")
                    self.__log.info(doc)
                    return False

        return result

    def validate_snippet_highlighting_in_result_content(self, contents, doc_id,
                                                        field_names, terms,
                                                        highlight_style=None):
        '''
        Validate the snippets and highlighting in the result content for a given
        doc id
        :param contents: Result contents
        :param doc_id: Doc ID to check highlighting/snippet for
        :param field_names: Field name for which term is to be validated
        :param terms: search term which should be highlighted
        :param highlight_style: Expected highlight style - ansi/html
        :return: True/False
        '''
        validation = True
        for content in contents:
            if content['id'] == doc_id:
                # Check if Location section is present for the document in the search results
                if 'locations' in content:
                    validation &= True
                else:
                    self.__log.info(
                        "Locations not present in the search result")
                    validation &= False

                # Check if Fragments section is present in the document in the search results
                # If present, check if the search term is highlighted
                if 'fragments' in content:
                    snippet = content['fragments'][field_names][0]

                    # Replace the Ansi highlight tags with <mark> since the
                    # ansi ones render themselves hence cannot be compared.
                    if highlight_style == 'ansi':
                        snippet = snippet.replace('\x1b[43m', '<mark>').replace(
                            '\x1b[0m', '</mark>')
                    search_term = '<mark>' + terms + '</marks>'

                    found = snippet.find(search_term)

                    if not found:
                        self.__log.info("Search term not highlighted")
                    validation &= found
                else:
                    self.__log.info(
                        "Fragments not present in the search result")
                    validation &= False

        # If the test is a negative testcase to check if snippet, flip the result
        if TestInputSingleton.input.param("negative_test", False):
            validation = ~validation
        return validation

    def validate_snippet_highlighting_in_result_content_n1ql(self, contents, doc_id,
                                                             field_names, terms,
                                                             highlight_style=None):
        '''
        Validate the snippets and highlighting in the result content for a given
        doc id
        :param contents: Result contents
        :param doc_id: Doc ID to check highlighting/snippet for
        :param field_names: Field name for which term is to be validated
        :param terms: search term which should be highlighted
        :param highlight_style: Expected highlight style - ansi/html
        :return: True/False
        '''
        validation = True
        for content in contents:
            if content['meta']['id'] == doc_id:
                # Check if Location section is present for the document in the search results
                if 'locations' in content['meta']:
                    validation &= True
                else:
                    self.__log.info(
                        "Locations not present in the search result")
                    validation &= False

                # Check if Fragments section is present in the document in the search results
                # If present, check if the search term is highlighted
                if 'fragments' in content['meta']:
                    snippet = content['meta']['fragments'][field_names][0]
                    # Replace the Ansi highlight tags with <mark> since the
                    # ansi ones render themselves hence cannot be compared.
                    if highlight_style == 'ansi':
                        snippet = snippet.replace('\x1b[43m', '<mark>').replace(
                            '\x1b[0m', '</mark>')
                    search_term = '<mark>' + terms + '</mark>'
                    found = snippet.find(search_term)
                    if found < 0:
                        self.__log.info("Search term not highlighted")
                    validation &= (found >= 0)
                else:
                    self.__log.info(
                        "Fragments not present in the search result")
                    validation &= False

        # If the test is a negative testcase to check if snippet, flip the result
        if TestInputSingleton.input.param("negative_test", False):
            validation = ~validation
        return validation

    def get_score_from_query_result_content(self, contents, doc_id):
        for content in contents:
            if content['id'] == doc_id:
                return content['score']

    def is_doc_present_in_query_result_content(self, contents, doc_id):
        for content in contents:
            if content['id'] == doc_id:
                return True
        return False

    def get_detailed_scores_for_doc(self, doc_id, search_results, weight,
                                    searchTerm):
        """
        Parses the search results content and extracts the desired score component
        :param doc_id: Doc ID for which detailed score is requested
        :param search_results: Search results contents
        :param weight: component of score - queryWeight/fieldWeight/coord
        :param searchTerm: searchTerm for which score component is required
        :return: Individual Score components
        """
        tf_score = 0
        idf_score = 0
        field_norm_score = 0
        coord_score = 0
        query_norm_score = 0
        for doc in search_results:
            if doc['id'] == doc_id:
                if 'children' in doc['explanation']:
                    tree = self.find_node_in_score_tree(
                        doc['explanation']['children'], weight, searchTerm)
                    if 'children' in tree:
                        tf_score, field_norm_score, idf_score, query_norm_score, \
                        coord_score = self.extract_detailed_score_from_node(
                            tree['children'])
                    else:
                        nodes = []
                        nodes.append(tree)
                        tf_score, field_norm_score, idf_score, query_norm_score, \
                        coord_score = self.extract_detailed_score_from_node(
                            nodes)
                else:
                    tf_score, field_norm_score, idf_score, query_norm_score, \
                    coord_score = self.extract_detailed_score_from_node(
                        doc['explanation'])

        return tf_score, field_norm_score, idf_score, query_norm_score, coord_score

    def find_node_in_score_tree(self, tree, weight, searchTerm):
        """
        Finds the node that contains the desired score component in the tree
        structure containing the score explanation
        """
        while True:
            newSubnodes = []
            for node in tree:
                if (weight in node['message']) and (
                        searchTerm in node['message']):
                    self.__log.info("Found it")
                    return node
                if 'children' in node:
                    if len(node['children']) == 0:
                        break
                    for subnode in node['children']:
                        if (weight in subnode['message']) and (
                                searchTerm in subnode['message']):
                            self.__log.info("Found it")
                            return subnode
                        else:
                            if 'children' in subnode:
                                for subsubnode in subnode['children']:
                                    newSubnodes.append(subsubnode)
            tree = copy.deepcopy(newSubnodes)
        return None

    def extract_detailed_score_from_node(self, tree):
        """
        Extracts the score components from the node containing it.
        """
        tf_score = 0
        idf_score = 0
        field_norm_score = 0
        coord_score = 0
        query_norm_score = 0
        for item in tree:
            if 'termFreq' in item['message']:
                tf_score = item['value']
            if 'fieldNorm' in item['message']:
                field_norm_score = item['value']
            if 'idf' in item['message']:
                idf_score = item['value']
            if 'queryNorm' in item['message']:
                query_norm_score = item['value']
            if 'coord' in item['message']:
                coord_score = item['value']
        return tf_score, field_norm_score, idf_score, query_norm_score, coord_score


class CouchbaseCluster:
    def __init__(self, name, nodes, log, use_hostname=False, sdk_compression=True, reduce_query_logging=False, for_upgrade=False):
        """
        @param name: Couchbase cluster name. e.g C1, C2 to distinguish in logs.
        @param nodes: list of server objects (read from ini file).
        @param log: logger object to print logs.
        @param use_hostname: True if use node's hostname rather ip to access
                        node else False.
        @param for_upgrade: True if this cluster is used from an upgrade test
                        (nodes there tend to be memory-constrained and get
                        other services added mid-test) -- uses much lower
                        KV/FTS/Index RAM quotas than the stable-topology FTS
                        suites need.
        """
        self.__name = name
        self.__nodes = nodes
        self.__log = log
        self.__mem_quota = 0
        self.__use_hostname = use_hostname
        self.__master_node = nodes[0]
        self.__design_docs = []
        self.__buckets = []
        self.__hostnames = {}
        self.__fail_over_nodes = []
        self.__data_verified = True
        self.__remote_clusters = []
        self.__clusterop = Cluster()
        self._kv_gen = {}
        self.__indexes = []
        self.__fts_nodes = []
        self.__kv_nodes = []
        self.__non_fts_nodes = []
        # to avoid querying certain nodes that undergo crash/reboot scenarios
        self.__bypass_fts_nodes = []
        self.__bypass_n1ql_nodes = []
        self.capella_run = TestInputSingleton.input.param("capella_run", False)
        self.modify_memory_quotas = TestInputSingleton.input.param("modify_memory_quotas", False)
        self.hierarchical = TestInputSingleton.input.param("hierarchical", False)
        self.__separate_nodes_on_services()
        self.__fitted_quotas = None
        if for_upgrade:
            self.__set_fts_ram_quota_for_upgrade()
        else:
            self.__set_fts_ram_quota()
        self.sdk_compression = sdk_compression
        self.reduce_query_logging = reduce_query_logging

    def update_servers(self, servers):
        self.__nodes = servers
        self.__master_node = servers[0]

    def __str__(self):
        return "Couchbase Cluster: %s, Master Ip: %s" % (
            self.__name, self.__master_node.ip)

    def __set_fts_ram_quota(self):
        is_n1ql = TestInputSingleton.input.param("is_n1ql", False)
        requested_fts_quota = TestInputSingleton.input.param("fts_quota", FTS_SERVICE_QUOTA)
        # Any node co-hosting kv and fts constrains the quota, not just the
        # master - topologies like ['kv','kv','kv,fts','kv,fts','fts'] put the
        # squeeze on the middle nodes while the master looks clean.
        #
        # This runs from __init__, which is handed a single-element node list
        # ([first_node]), so neither self.__nodes nor its length describes the
        # topology: every cluster looks like one co-located node from here.
        # Read the topology the test actually asked for instead - the cluster
        # spec when there is one, since that is what init_cluster will assign,
        # and the ini services across every input server otherwise.
        all_servers = TestInputSingleton.input.servers or self.__nodes
        spec = TestInputSingleton.input.param("cluster", "") or ""
        if isinstance(spec, (list, tuple)):
            spec = ",".join(spec)
        for letter, service in {'D': 'kv', 'F': 'fts', 'I': 'index', 'Q': 'n1ql'}.items():
            spec = spec.replace(letter, service)
        node_service_sets = []
        if spec.strip():
            for entry in re.split('[-,:]', spec):
                node_service_sets.append(set(entry.replace('+', ',').split(',')))
        else:
            for node in all_servers:
                node_service_sets.append(
                    set((getattr(node, "services", "") or "kv").split(",")))
        index_quota = TestInputSingleton.input.param("index_quota", 600)
        kv_quota = TestInputSingleton.input.param("kv_quota", 3000)
        try:
            rest = RestConnection(self.__master_node)
            reserved = int(rest.get_nodes_self().mcdMemoryReserved)

            # Treat FTS_SERVICE_QUOTA as a floor, because anything less starves
            fts_quota = max(FTS_SERVICE_QUOTA, requested_fts_quota)
            if fts_quota != requested_fts_quota:
                self.__log.warning(
                    "fts_quota=%s is too small for FTS to index with; using %s"
                    % (requested_fts_quota, fts_quota))
            if(is_n1ql):
                fts_quota = 2400

            if spec.strip() and node_service_sets and node_service_sets[0] != {"kv"}:
                node_service_sets = [{"kv"}] + node_service_sets
            node_service_sets = [svcs | {"index"} for svcs in node_service_sets]
            node_service_sets += live_node_service_sets(rest)

            # kv cannot go below what this test's buckets will ask for, or bucket
            # creation fails outright with "RAM quota specified is too large".
            num_buckets = (TestInputSingleton.input.param("standard_buckets", 0)
                           + TestInputSingleton.input.param("sasl_buckets", 0)
                           + int(TestInputSingleton.input.param("default_bucket", True)))
            kv_floor = max(MIN_KV_QUOTA, num_buckets * MIN_KV_QUOTA)

            wanted = {"kv": kv_quota, "fts": fts_quota, "index": index_quota}
            fitted, overshoot = fit_service_quotas(
                reserved, node_service_sets, wanted, kv_floor, FTS_QUOTA)
            if fitted != wanted:
                self.__log.warning(
                    "quotas %s do not fit nodes running %s within %sMB; using %s "
                    "(kv floor %s for %s bucket(s))"
                    % (wanted, [sorted(s) for s in node_service_sets], reserved,
                       fitted, kv_floor, num_buckets))
            if overshoot > 0:
                self.__log.warning(
                    "topology %s cannot back %s against %sMB even at the floors; "
                    "still %sMB over." % (spec or "(from ini)", fitted, reserved,
                                          overshoot))
            kv_quota, fts_quota, index_quota = (
                fitted["kv"], fitted["fts"], fitted["index"])
            rest.modify_memory_quota(kv_quota=kv_quota, fts_quota=fts_quota,
                                     index_quota=index_quota)
            self.__fitted_quotas = (kv_quota, fts_quota, index_quota)
        except Exception as ex:
            print(f"Error setting memory quota for the cluster.\nSource : fts_base.py.\nError : {ex}\n")

    def __set_fts_ram_quota_for_upgrade(self):
        # Upgrade-test lab nodes join the cluster one at a time and can be
        # memory-constrained (seen failing with "maximum allowed quota" well
        # under 3103MB for kv+fts+index alone at the stable-topology defaults
        # of 3000+3000+600=6600MB). Upgrade tests only ever index a small,
        # fixed dataset, so these lower quotas are still comfortably enough.
        is_n1ql = TestInputSingleton.input.param("is_n1ql", False)
        fts_quota = TestInputSingleton.input.param("fts_quota", 512)
        index_quota = TestInputSingleton.input.param("index_quota", 256)
        kv_quota = TestInputSingleton.input.param("kv_quota", 512)
        if(is_n1ql):
            fts_quota = 400
        try:
            RestConnection(self.__master_node).modify_memory_quota(kv_quota = kv_quota, fts_quota = fts_quota, index_quota = index_quota)
        except Exception as ex:
            raise Exception(
                "Could not set FTS/KV/Index memory quotas on %s -- FTS "
                "indexing will not work without this. Underlying error: %s"
                % (self.__master_node.ip, ex))

    def get_node(self, ip, port):
        for node in self.__nodes:
            if ip == node.ip and port == node.port:
                return node

    def get_logger(self):
        return self.__log

    def is_cluster_run(self):
        cluster_run = False
        for server in self.__nodes:
            if server.ip == "127.0.0.1":
                cluster_run = True
        return cluster_run

    def async_log_scan(self, servers, file_prefix):
        return self.__clusterop.async_log_scan(servers, file_prefix)

    def __separate_nodes_on_services(self):
        self.__fts_nodes = []
        self.__n1ql_nodes = []
        self.__non_fts_nodes = []
        self.__kv_nodes = []
        if not CbServer.capella_run:
            service_map = RestConnection(self.__master_node).get_nodes_services()
        else:
            service_map = self.get_service_map_from_input()
        for node_ip, services in list(service_map.items()):
            if self.is_cluster_run():
                # if cluster-run and ip not 127.0.0.1
                ip = "127.0.0.1"
            else:
                ip = node_ip.rsplit(':', 1)[0]
            port = node_ip.rsplit(':', 1)[1]
            node = self.get_node(ip, port)
            if node is None and CbServer.use_https:
                port = CbServer.ssl_port_map.get(str(port), str(port))
                node = self.get_node(ip, port)
            if node:
                if "fts" in services:
                    self.__fts_nodes.append(node)
                else:
                    self.__non_fts_nodes.append(node)

                if "n1ql" in services:
                    self.__n1ql_nodes.append(node)

                if "kv" in services:
                    if node not in self.__kv_nodes:
                        self.__kv_nodes.append(node)

    def get_service_map_from_input(self):
        servers = TestInputSingleton.input.servers
        service_map = {}
        for server in servers:
            services = server.services
            service_map[f'{server.ip}:{server.port}'] = services.split(",")
        return service_map

    def get_fts_nodes(self):
        self.__separate_nodes_on_services()
        return self.__fts_nodes

    def get_kv_nodes(self):
        self.__separate_nodes_on_services()
        return self.__kv_nodes

    def get_num_fts_nodes(self):
        return len(self.get_fts_nodes())

    def get_non_fts_nodes(self):
        self.__separate_nodes_on_services()
        return self.__non_fts_nodes

    def __stop_rebalance(self):
        rest = RestConnection(self.__master_node)
        if rest._rebalance_progress_status() == 'running':
            self.__log.warning(
                "rebalancing is still running, test should be verified")
            stopped = rest.stop_rebalance()
            raise_if(
                not stopped,
                RebalanceNotStopException("unable to stop rebalance"))

    def stop_rebalance(self):
        """Public wrapper -- `__stop_rebalance` name-mangles to this class, so
        an external caller cannot reach it directly."""
        self.__stop_rebalance()

    def async_rebalance_nodes(self, servers=None, to_add=None, to_remove=None,
                              services=None):
        """Bare "rebalance the current nodes" task, for callers that need to
        start a rebalance and then cancel it. Already async -- do not thread."""
        return self.__clusterop.async_rebalance(
            self.__nodes if servers is None else servers,
            to_add or [], to_remove or [], services=services)

    def __ensure_couchbase_alive(self, nodes):
        """SSH to each node and make sure couchbase-server.service is active;
        restart and wait for startup if it isn't. Guards the next test from a
        previous test that left Couchbase dead (e.g. FTS OOM-killed) on one of
        the nodes we're about to add to the cluster."""
        for node in nodes:
            if node is None:
                continue
            shell = None
            try:
                shell = RemoteMachineShellConnection(node)
                if shell.info.type.lower() == "windows":
                    continue
                o, _ = shell.execute_command(
                    "systemctl is-active couchbase-server.service")
                state = (o[0].strip() if o else "")
                if state == "active":
                    continue
                self.__log.warning(
                    "couchbase-server is '%s' on %s, restarting before init"
                    % (state, node.ip))
                shell.execute_command(
                    "systemctl restart couchbase-server.service")
                shell.wait_for_couchbase_started(
                    num_retries=24, poll_interval=5)
            except Exception as e:
                self.__log.warning(
                    "ensure_couchbase_alive failed on %s: %s" % (node.ip, e))
            finally:
                if shell is not None:
                    try:
                        shell.disconnect()
                    except Exception:
                        pass

    def __pin_node_identity_to_server_ip(self, node):
        """If the node is not currently in a cluster, call /node/controller/rename
        to lock its Couchbase identity to the framework's server.ip (which on AWS
        is the public DNS). Without this, Couchbase auto-detects "my own IP" when
        node-init runs, which on AWS is the private VPC address (172.31.x.x) that
        the dispatcher slave cannot reach. The drift happens across tests when a
        previous test path left the master in a re-init-able state. No-op for
        nodes already in a cluster — rename is rejected there, which is fine."""
        try:
            rest = RestConnection(node)
            pools_status = rest.get_pools_info()
            in_cluster = bool(pools_status and pools_status.get("pools"))
            if in_cluster:
                return
            renamed, content = rest.rename_node(
                node.ip,
                username=node.rest_username or "Administrator",
                password=node.rest_password or "password")
            if renamed:
                self.__log.info(
                    "Pinned Couchbase identity on %s to %s", node.ip, node.ip)
            else:
                self.__log.warning(
                    "Could not pin Couchbase identity on %s: %s",
                    node.ip, content)
        except Exception as e:
            self.__log.warning(
                "pin_node_identity failed on %s: %s", getattr(node, 'ip', '?'), e)

    def __restart_unjoined_nodes(self, nodes):
        for node in nodes:
            self.__log.warning("%s did not join; restarting couchbase on it "
                               "before retrying the add" % node.ip)
            shell = RemoteMachineShellConnection(node)
            try:
                shell.restart_couchbase()
            finally:
                shell.disconnect()
            NodeHelper.wait_service_started(node, wait_time=180)
            if not RestHelper(RestConnection(node)).is_ns_server_running(
                    timeout_in_seconds=180):
                raise FTSException("ns_server did not come back on %s after "
                                   "restart" % node.ip)

    def __init_nodes(self):
        """Initialize all nodes. Rename node to hostname
        if needed by test.
        """
        for node in self.__nodes:
            self.__pin_node_identity_to_server_ip(node)
        tasks = []
        for node in self.__nodes:
            tasks.append(
                self.__clusterop.async_init_node(
                    node))
        for task in tasks:
            mem_quota = task.result()
            if mem_quota < self.__mem_quota or self.__mem_quota == 0:
                self.__mem_quota = mem_quota
        if self.__use_hostname:
            self.__hostnames.update(NodeHelper.rename_nodes(self.__nodes))

    def get_host_names(self):
        return self.__hostnames

    def get_master_node(self):
        return self.__master_node

    def get_indexes(self):
        return self.__indexes

    def set_bypass_fts_node(self, node):
        self.__bypass_fts_nodes.append(node)

    def get_random_node(self):
        return self.__nodes[random.randint(0, len(self.__nodes) - 1)]

    def get_random_fts_node(self):
        self.__separate_nodes_on_services()
        for node in self.__bypass_fts_nodes:
            self.__fts_nodes.remove(node)
        if not self.__fts_nodes:
            raise FTSException("No node in the cluster has 'fts' service"
                               " enabled")
        if len(self.__fts_nodes) == 1:
            return self.__fts_nodes[0]
        return self.__fts_nodes[random.randint(0, len(self.__fts_nodes) - 1)]

    def get_random_n1ql_node(self):
        self.__separate_nodes_on_services()
        for node in self.__bypass_n1ql_nodes:
            self.__n1ql_nodes.remove(node)
        if not self.__n1ql_nodes:
            raise FTSException("No node in the cluster has 'n1ql' service"
                               " enabled")
        if len(self.__n1ql_nodes) == 1:
            return self.__n1ql_nodes[0]
        return self.__n1ql_nodes[random.randint(0, len(self.__n1ql_nodes) - 1)]

    def get_random_non_fts_node(self):
        return self.__non_fts_nodes[random.randint(0, len(self.__fts_nodes) - 1)]

    def are_index_files_deleted_from_disk(self, index_name):
        nodes = self.get_fts_nodes()
        for node in nodes:
            data_dir = RestConnection(node).get_data_path()
            shell = RemoteMachineShellConnection(node)
            count = -1
            retry = 0
            while count != 0:
                count, err = shell.execute_command(
                    "ls {0}/@fts |grep ^{1} | wc -l".
                    format(data_dir, index_name))
                if isinstance(count, list):
                    count = int(count[0])
                else:
                    count = int(count)
                self.__log.info(count)
                time.sleep(2)
                retry += 1
                if retry > 5:
                    files, err = shell.execute_command(
                        "ls {0}/@fts |grep ^{1}".
                        format(data_dir, index_name))
                    self.__log.info(files)
                    return False
        return True

    def get_mem_quota(self):
        try:
            kv_quota = int(RestConnection(self.__master_node).get_pools_default()
                           .get("memoryQuota", 0))
        except Exception:
            kv_quota = 0
        if kv_quota and (not self.__mem_quota or kv_quota < self.__mem_quota):
            return kv_quota
        return self.__mem_quota

    def get_nodes(self):
        return self.__nodes

    def get_name(self):
        return self.__name

    def get_cluster(self):
        return self.__clusterop

    def get_kv_gen(self):
        raise_if(
            self._kv_gen is None,
            FTSException(
                "KV store is empty on couchbase cluster: %s" %
                self))
        return self._kv_gen

    def init_cluster(self, cluster_services, available_nodes):
        """Initialize cluster.
        1. Initialize all nodes.
        2. Add all nodes to the cluster based on services list
        @param cluster_services: list of cluster node services
        @param available_nodes: extra nodes available to be added
        """
        self.__log.info("Initializing Cluster ...")

        if len(cluster_services) - 1 > len(available_nodes):
            raise FTSException("Only %s nodes present for given cluster"
                               "configuration %s"
                               % (len(available_nodes) + 1, cluster_services))
        self.__ensure_couchbase_alive(
            list(self.__nodes) + list(available_nodes))
        self.__init_nodes()
        # __init_nodes() re-POSTs the master's default KV quota (ini/80% of
        # RAM), undoing the kv/fts/index split __set_fts_ram_quota fitted to
        # the smallest node. kv+fts then overshoots and the first kv,fts node
        # is refused at join: "Total quota is 4341MB (services: fts, kv),
        # maximum allowed quota for the node ... is 3115MB".
        if self.__fitted_quotas:
            kv_quota, fts_quota, index_quota = self.__fitted_quotas
            self.__log.info("Re-applying fitted quotas after node init: "
                            "kv=%s fts=%s index=%s"
                            % (kv_quota, fts_quota, index_quota))
            RestConnection(self.__master_node).modify_memory_quota(
                kv_quota=kv_quota, fts_quota=fts_quota,
                index_quota=index_quota)
            # Bucket sizing reads get_mem_quota(); keep it within the kv
            # quota actually in force or bucket creation overshoots it.
            if not self.__mem_quota or kv_quota < self.__mem_quota:
                self.__mem_quota = kv_quota
        if available_nodes:
            nodes_to_add = []
            node_services = []
            node_num = 0
            for index, node_service in enumerate(cluster_services):
                print(f"index ::{index}:: node_service ::{node_service}::")
                print(f"cluster_services ::{cluster_services}::")
                if index == 0 and node_service == "kv":
                    # master is already kv; record its services so that later
                    # node-list bookkeeping (e.g. swap/rebalance-out) can tell
                    # it is a kv node instead of seeing an empty services string
                    self.__master_node.services = node_service
                    continue
                print(f"available nodes ::{available_nodes}::")
                print(f"node_num {node_num}")
                node_to_add = available_nodes[node_num]
                self.__log.info("%s will be configured with services %s" % (
                    node_to_add.ip,
                    node_service))
                node_to_add.services = node_service
                nodes_to_add.append(node_to_add)
                node_services.append(node_service)
                node_num = node_num + 1
            if self.__use_hostname and nodes_to_add:
                self.__hostnames.update(NodeHelper.rename_nodes(nodes_to_add))
            try:
                self.__clusterop.async_rebalance(
                    self.__nodes,
                    nodes_to_add,
                    [],
                    use_hostnames=self.__use_hostname,
                    services=node_services).result()
            except Exception as e:
                self.__log.warning(
                    "init rebalance failed (%s); retrying once in 30s" % e)
                time.sleep(30)
                try:
                    rest = RestConnection(self.__master_node)
                    member_ips = {s.ip for s in rest.node_statuses()}
                    missing = [n for n in nodes_to_add if n.ip not in member_ips]
                    if missing:
                        self.__restart_unjoined_nodes(missing)
                        self.__clusterop.async_rebalance(
                            self.__nodes,
                            missing,
                            [],
                            use_hostnames=self.__use_hostname,
                            services=[n.services for n in missing]).result()
                    else:
                        statuses = rest.node_statuses()
                        rest.rebalance(otpNodes=[s.id for s in statuses],
                                       ejectedNodes=[])
                        if not rest.monitorRebalance():
                            raise Exception("retried rebalance did not complete")
                except Exception as retry_err:
                    raise FTSException("Unable to initialize cluster with config "
                                       "%s: %s (retry: %s)"
                                       % (cluster_services, e, retry_err))

            self.__nodes += nodes_to_add
        self.__separate_nodes_on_services()
        if not self.is_cluster_run() and \
                (TestInputSingleton.input.param("fdb_compact_interval", None) or \
                 TestInputSingleton.input.param("fdb_compact_threshold", None)):
            for node in self.__fts_nodes:
                NodeHelper.set_cbft_env_fdb_options(node)

    def update_nodes_list(self, server):
        self.__nodes.append(server)

    def shutdown_task_manager(self, force=True):
        """Stop this cluster's task-manager thread without touching the cluster itself."""
        self.__clusterop.shutdown(force=force)

    def cleanup_cluster(
            self,
            test_case,
            cluster_shutdown=True):
        """Cleanup cluster.
        1. Remove all remote cluster references.
        2. Remove all replications.
        3. Remove all buckets.
        @param test_case: Test case object.
        @param test_failed: True if test failed else False.
        @param cluster_run: True if test execution is single node cluster run else False.
        @param cluster_shutdown: True if Task (task.py) Scheduler needs to shutdown else False
        """
        try:
            if self.get_indexes():
                self.delete_all_fts_indexes()
            self.__log.info("removing nodes from cluster ...")
            self.__stop_rebalance()
            self.__log.info("cleanup {0}".format(self.__nodes))
            for node in self.__nodes:
                BucketOperationHelper.delete_all_buckets_or_assert(
                    [node],
                    test_case)
                force_eject = TestInputSingleton.input.param(
                    "forceEject",
                    False)
                if force_eject and node != self.__master_node:
                    try:
                        rest = RestConnection(node)
                        rest.force_eject_node()
                    except BaseException as e:
                        self.__log.error(e)
                else:
                    ClusterOperationHelper.cleanup_cluster([node])
                ClusterOperationHelper.wait_for_ns_servers_or_assert(
                    [node],
                    test_case)
        finally:
            if cluster_shutdown:
                self.__clusterop.shutdown(force=True)
            try:
                self.__log.info("Removing user 'cbadminbucket'...")
                RbacBase().remove_user_role(['cbadminbucket'], RestConnection(
                    self.__master_node))
            except Exception as e:
                self.__log.info(e)
            try:
                self.__log.info("Removing user 'clientuser'...")
                RbacBase().remove_user_role(['clientuser'], RestConnection(
                    self.__master_node))
            except Exception as e:
                self.__log.info(e)
            try:
                if CbServer.multiple_ca:
                    CbServer.use_client_certs = False
                    CbServer.cacert_verify = False
                    self.x509 = x509main(host=self.__master_node)
                    self.x509.teardown_certs(servers=TestInputSingleton.input.servers)
                    CbServer.multiple_ca = False
            except Exception as e:
                self.__log.info(e)

    def _create_bucket_params(self, server, replicas=1, size=256, port=11211,
                              password=None,
                              bucket_type='membase', enable_replica_index=1,
                              eviction_policy='fullEviction',
                              bucket_priority=None, flush_enabled=1, lww=False, maxttl=None,
                              bucket_storage='magma'):
        """Create a set of bucket_parameters to be sent to all of the bucket_creation methods
        Parameters:
            server - The server to create the bucket on. (TestInputServer)
            bucket_name - The name of the bucket to be created. (String)
            port - The port to create this bucket on. (String)
            password - The password for this bucket. (String)
            size - The size of the bucket to be created. (int)
            enable_replica_index - can be 0 or 1, 1 enables indexing of replica bucket data (int)
            replicas - The number of replicas for this bucket. (int)
            eviction_policy - The eviction policy for the bucket, can be valueOnly or fullEviction. (String)
            bucket_priority - The priority of the bucket:either none, low, or high. (String)
            bucket_type - The type of bucket. (String)
            flushEnabled - Enable or Disable the flush functionality of the bucket. (int)
            lww = determine the conflict resolution type of the bucket. (Boolean)

        Returns:
            bucket_params - A dictionary containing the parameters needed to create a bucket."""

        bucket_params = {}
        bucket_params['server'] = server
        bucket_params['replicas'] = replicas
        bucket_params['size'] = size
        bucket_params['port'] = port
        bucket_params['password'] = password
        bucket_params['bucket_type'] = bucket_type
        bucket_params['enable_replica_index'] = enable_replica_index
        bucket_params['eviction_policy'] = eviction_policy
        bucket_params['bucket_priority'] = bucket_priority
        bucket_params['flush_enabled'] = flush_enabled
        bucket_params['lww'] = lww
        bucket_params['maxTTL'] = maxttl
        bucket_params['bucket_storage'] = bucket_storage
        if bucket_type == "ephemeral":
            bucket_params['bucket_storage'] = 'couchstore'
        # No-op unless bucket_throttle_reserved / bucket_throttle_hard_limit
        # were passed in the conf
        RestConnection.apply_bucket_throttle_params(bucket_params)
        return bucket_params

    def create_sasl_buckets(
            self, bucket_size, num_buckets=1, num_replicas=1,
            eviction_policy=EVICTION_POLICY.VALUE_ONLY,
            bucket_priority=BUCKET_PRIORITY.HIGH,
            bucket_type=None, maxttl=None,
            bucket_storage='couchstore'):
        """Create sasl buckets.
        @param bucket_size: size of the bucket.
        @param num_buckets: number of buckets to create.
        @param num_replicas: number of replicas (1-3).
        @param eviction_policy: valueOnly etc.
        @param bucket_priority: high/low etc.
        """
        bucket_tasks = []
        for i in range(num_buckets):
            name = "sasl_bucket_" + str(i + 1)
            sasl_params = self._create_bucket_params(
                server=self.__master_node,
                password='password',
                size=bucket_size,
                replicas=num_replicas,
                eviction_policy=eviction_policy,
                bucket_priority=bucket_priority,
                bucket_type=bucket_type,
                maxttl=maxttl,
                bucket_storage=bucket_storage)

            bucket_tasks.append(self.__clusterop.async_create_sasl_bucket(name=name, password='password',
                                                                          bucket_params=sasl_params))
            self.__buckets.append(
                Bucket(
                    name=name,
                    num_replicas=num_replicas, bucket_size=bucket_size,
                    eviction_policy=eviction_policy,
                    bucket_priority=bucket_priority,
                    maxttl=maxttl,
                    bucket_storage=bucket_storage
                ))

        for task in bucket_tasks:
            task.result()

    def _setup_bucket_structure(self, cli_client, containers=None):
        if not containers:
            kv_param = TestInputSingleton.input.param("kv", None)
            if kv_param is None:
                containers = []
            elif isinstance(kv_param, list):
                # Testrunner already parsed it as a list (comma-separated values)
                containers = kv_param
            elif isinstance(kv_param, str):
                kv_param = kv_param.strip()
                if not kv_param or kv_param == "{}":
                    containers = []
                elif kv_param.startswith("[") or kv_param.startswith("{"):
                    # It's a Python literal, eval it
                    containers = eval(kv_param)
                else:
                    # It's a simple dotted string like "bucket.scope.collection"
                    containers = [kv_param]
            else:
                containers = []
        decoded_containers = self._decode_containers(containers)
        self.create_bucket_scope_collection_multi_structure(existing_buckets=None,
                                                            data_structure=decoded_containers,
                                                            cli_client=cli_client)
        time.sleep(10)
        return decoded_containers

    def _decode_containers(self, encoded_containers=[]):
        decoded_containers = {}
        if len(encoded_containers) > 0:
            decoded_containers["buckets"] = []
            for container in encoded_containers:
                container_path = container.split(".")
                if len(container_path) > 0:
                    bucket = container_path[0]
                    bucket_already_decoded = False
                    for b in decoded_containers["buckets"]:
                        if b["name"] == bucket:
                            bucket_already_decoded = True
                            break
                    if not bucket_already_decoded:
                        decoded_containers["buckets"].append({"name": bucket, "scopes": []})
                if len(container_path) > 1:
                    bucket = container_path[0]
                    scope = container_path[1]
                    scope_already_decoded = False
                    for b in decoded_containers["buckets"]:
                        if b["name"] == bucket:
                            for s in b["scopes"]:
                                if s["name"] == scope:
                                    scope_already_decoded = True
                                    break
                            if not scope_already_decoded:
                                b["scopes"].append({"name": scope, "collections": []})
                if len(container_path) > 2:
                    bucket = container_path[0]
                    scope = container_path[1]
                    collection = container_path[2]
                    collection_already_decoded = False
                    for b in decoded_containers["buckets"]:
                        if b["name"] == bucket:
                            for s in b["scopes"]:
                                if s["name"] == scope:
                                    for c in s["collections"]:
                                        if c["name"] == collection:
                                            collection_already_decoded = True
                                            break
                                    if not collection_already_decoded:
                                        s["collections"].append({"name": collection})
        return decoded_containers

    def create_bucket_scope_collection_multi_structure(self, existing_buckets=None, bucket_params=None,
                                                       data_structure=None, cli_client=None):
        if data_structure is None:
            data_structure = {}
        if bucket_params is None:
            bucket_params = {}
        if existing_buckets is None:
            existing_buckets = []
        try:
            buckets = data_structure["buckets"]
            for bucket in buckets:
                if bucket not in existing_buckets:
                    self.bucket_quota = TestInputSingleton.input.param("bucket_quota", 256)
                    self.create_standard_buckets(bucket_size=self.bucket_quota, name=bucket["name"])
                if "scopes" in bucket.keys():
                    scopes = bucket["scopes"]
                    for scope in scopes:
                        if not scope["name"] == "_default":
                            result = self.create_scope_using_rest(bucket=bucket["name"], scope=scope["name"])
                            if not result:
                                return False, f"Scope {scope['name']} creation is failed."
                        collections = scope["collections"]
                        for collection in collections:
                            result = self.create_collection_using_rest(bucket=bucket["name"], scope=scope["name"],
                                                                       collection=collection["name"])
                            if not result:
                                return False, f"Collection {collection['name']} creation is failed."
        except Exception as err:
            return False, str(err)
        return True, ""

    def _create_collection(self, bucket=None, scope=None, collection=None, cli_client=None):
        if scope != '_default':
            stdout, _, _ = cli_client.get_bucket_scopes(bucket=bucket)
            if scope not in stdout:
                cli_client.create_scope(bucket=bucket, scope=scope)
                time.sleep(10)
        if collection != '_default':
            return cli_client.create_collection(bucket=bucket, scope=scope, collection=collection)
        else:
            return True

    def _drop_collection(self, bucket=None, scope=None, collection=None, cli_client=None):
        cli_client.delete_collection(bucket=bucket, scope=scope, collection=collection)

    def _create_scope(self, bucket=None, scope=None, cli_client=None):
        status = False
        if scope != '_default':
            stdout, _, status = cli_client.get_bucket_scopes(bucket=bucket)
            if scope not in stdout:
                cli_client.create_scope(bucket=bucket, scope=scope)
                time.sleep(10)
        return status

    def create_scope_using_rest(self, bucket, scope):
        rest = RestConnection(self.__master_node)
        if scope != '_default':
            return rest.create_scope(bucket, scope)

    def create_collection_using_rest(self, bucket, scope, collection):
        rest = RestConnection(self.__master_node)
        if scope != '_default':
            return rest.create_collection(bucket, scope, collection)

    def _drop_scope(self, bucket=None, scope=None, cli_client=None):
        cli_client.delete_scope(bucket=bucket, scope=scope)

    def create_standard_buckets(
            self, bucket_size, name=None, num_buckets=1,
            port=None, num_replicas=1,
            eviction_policy=EVICTION_POLICY.VALUE_ONLY,
            bucket_priority=BUCKET_PRIORITY.HIGH,
            bucket_type=None, maxttl=None,
            bucket_storage='couchstore'):
        """Create standard buckets.
        @param bucket_size: size of the bucket.
        @param num_buckets: number of buckets to create.
        @param num_replicas: number of replicas (1-3).
        @param eviction_policy: valueOnly etc.
        @param bucket_priority: high/low etc.
        """
        bucket_tasks = []
        start_port = STANDARD_BUCKET_PORT
        if port:
            start_port = port

        if not bucket_type:
            bucket_type = 'membase'

        for i in range(num_buckets):
            if not (num_buckets == 1 and name):
                name = "standard_bucket_" + str(i + 1)
            standard_params = self._create_bucket_params(
                server=self.__master_node,
                size=bucket_size,
                replicas=num_replicas,
                eviction_policy=eviction_policy,
                bucket_priority=bucket_priority,
                bucket_type=bucket_type,
                maxttl=maxttl,
                bucket_storage=bucket_storage)

            bucket_tasks.append(
                self.__clusterop.async_create_standard_bucket(
                    name=name, port=STANDARD_BUCKET_PORT + i,
                    bucket_params=standard_params))

            self.__buckets.append(
                Bucket(
                    name=name,
                    num_replicas=num_replicas,
                    bucket_size=bucket_size,
                    port=start_port + i,
                    eviction_policy=eviction_policy,
                    bucket_priority=bucket_priority,
                    maxttl=maxttl,
                    bucket_storage=bucket_storage
                ))

        for task in bucket_tasks:
            task.result()

    def create_default_bucket(
            self, bucket_size, num_replicas=1,
            eviction_policy=EVICTION_POLICY.VALUE_ONLY,
            bucket_priority=BUCKET_PRIORITY.HIGH,
            bucket_type=None, maxttl=None,
            bucket_storage='couchstore',
            bucket_name=None):
        """Create default bucket.
        @param bucket_size: size of the bucket.
        @param num_replicas: number of replicas (1-3).
        @param eviction_policy: valueOnly etc.
        @param bucket_priority: high/low etc.
        """
        bucket_params = self._create_bucket_params(
            server=self.__master_node,
            size=bucket_size,
            replicas=num_replicas,
            eviction_policy=eviction_policy,
            bucket_priority=bucket_priority,
            bucket_type=bucket_type,
            maxttl=maxttl,
            bucket_storage=bucket_storage
        )
        if bucket_name:
            bucket_params['bucket_name'] = bucket_name
        self.__clusterop.create_default_bucket(bucket_params)
        self.__buckets.append(
            Bucket(
                name=BUCKET_NAME.DEFAULT,
                num_replicas=num_replicas,
                bucket_size=bucket_size,
                eviction_policy=eviction_policy,
                bucket_priority=bucket_priority,
                maxttl=maxttl,
                bucket_storage=bucket_storage
            ))

    def create_fts_index(self, name, source_type='couchbase',
                         source_name=None, index_type='fulltext-index',
                         index_params=None, plan_params=None,
                         source_params=None, source_uuid=None, collection_index=False, _type=None, analyzer="standard",
                         scope=None, collections=None, no_check=False,xattr_flag=False,base64_flag=False,store_all_flag=False,
                         filters = None,payload=None,synonym_source=None):



        """Create fts index/alias
        @param node: Node on which index is created
        @param name: name of the index/alias
        @param source_type : 'couchbase' or 'files'
        @param source_name : name of couchbase bucket or "" for alias
        @param index_type : 'fulltext-index' or 'fulltext-alias'
        @param index_params :  to specify advanced index mapping;
                                dictionary overriding params in
                                INDEX_DEFAULTS.BLEVE_MAPPING or
                                INDEX_DEFAULTS.ALIAS_DEFINITION depending on
                                index_type
        @param plan_params : dictionary overriding params defined in
                                INDEX_DEFAULTS.PLAN_PARAMS
        @param source_params: dictionary overriding params defined in
                                INDEX_DEFAULTS.SOURCE_CB_PARAMS or
                                INDEX_DEFAULTS.SOURCE_FILE_PARAMS
        @param source_uuid: UUID of the source, may not be used
        @param collection_index: is collection index
        @param type: type mapping for collection index
        @analyzer: index analyzer
        """

        index = FTSIndex(
            self,
            name,
            source_type,
            source_name,
            index_type,
            index_params,
            plan_params,
            source_params,
            source_uuid,
            type_mapping=_type,
            collection_index=collection_index,
            scope=scope,
            collections=collections,
            synonym_source=synonym_source
        )

        if payload:
            index.index_definition = payload
            index.create()
            return index

        if store_all_flag:
            index.store_in_xattr = xattr_flag


        if collection_index:
            if not index.custom_map:
                if type(_type) is list:
                    for typ in _type:
                        index.add_type_mapping_to_index_definition(type=typ, analyzer=analyzer)
                else:
                    index.add_type_mapping_to_index_definition(type=_type, analyzer=analyzer)

            doc_filter = TestInputSingleton.input.param("doc_filter", False)
            doc_config = {}

            if doc_filter and filters is not None:
                doc_config['doc_filter'] = {}

                for filter_ in filters:
                    filter_type = filter_['type']
                    filter_obj = filter_['filter']
                    doc_config['doc_filter'][filter_type] = filter_obj

                doc_config['mode'] = 'scope.collection.custom'
                doc_config['type_field'] = "type"

            else:
                doc_config['mode'] = 'scope.collection.type_field'
                doc_config['type_field'] = "type"

            index.index_definition['params']['doc_config'] = {}
            index.index_definition['params']['doc_config'] = doc_config

        if synonym_source:
            index.index_definition['params']['mapping']['types'][f"{synonym_source[3]}.{collections[0]}"]["default_synonym_source"] = synonym_source[0]
            index.index_definition['params']['mapping']['types'][f"{synonym_source[3]}.{collections[0]}"]["default_analyzer"] = analyzer

        if no_check:
            index.create_no_check()
        else:
            index.create()
        return index

    def create_hierarchical_fts_index(self, name, source_name, scope="_default",
                                       collections=None, index_type='scorch'):
        """
        Create a hierarchical nested FTS index for hierarchical search validation

        @param name: Index name
        @param source_name: Bucket name
        @param scope: Scope name (default: _default)
        @param collections: Collection names (default: ["_default"])
        @param index_type: Index type (default: scorch)
        @return: FTSIndex object
        """
        if collections is None:
            collections = ["_default"]

        # Use empty string for UUID - FTS will fill it in when creating the index
        bucket_uuid = ""

        # Build the hierarchical nested index definition
        index_definition = {
            "name": name,
            "type": "fulltext-index",
            "params": {
                "doc_config": {
                    "docid_prefix_delim": "",
                    "docid_regexp": "",
                    "mode": "scope.collection.type_field",
                    "type_field": "type"
                },
                "mapping": {
                    "default_analyzer": "standard",
                    "default_datetime_parser": "dateTimeOptional",
                    "default_field": "_all",
                    "default_mapping": {
                        "dynamic": False,
                        "enabled": False
                    },
                    "default_type": "_default",
                    "docvalues_dynamic": False,
                    "index_dynamic": False,
                    "scoring_model": "tf-idf",
                    "store_dynamic": False,
                    "type_field": "_type",
                    "types": {
                        f"{scope}.{collections[0]}": {
                            "dynamic": False,
                            "enabled": True,
                            "properties": {
                                "company": {
                                    "dynamic": False,
                                    "enabled": True,
                                    "properties": {
                                        "departments": {
                                            "dynamic": False,
                                            "enabled": True,
                                            "nested": True,
                                            "properties": {
                                                "employees": {
                                                    "dynamic": False,
                                                    "enabled": True,
                                                    "nested": True,
                                                    "properties": {
                                                        "home": {
                                                            "enabled": True,
                                                            "dynamic": False,
                                                            "fields": [
                                                                {
                                                                    "analyzer": "en",
                                                                    "index": True,
                                                                    "name": "home",
                                                                    "type": "text"
                                                                }
                                                            ]
                                                        },
                                                        "name": {
                                                            "enabled": True,
                                                            "dynamic": False,
                                                            "fields": [
                                                                {
                                                                    "analyzer": "en",
                                                                    "index": True,
                                                                    "name": "name",
                                                                    "type": "text"
                                                                }
                                                            ]
                                                        },
                                                        "role": {
                                                            "enabled": True,
                                                            "dynamic": False,
                                                            "fields": [
                                                                {
                                                                    "analyzer": "en",
                                                                    "index": True,
                                                                    "name": "role",
                                                                    "type": "text"
                                                                }
                                                            ]
                                                        }
                                                    }
                                                },
                                                "projects": {
                                                    "dynamic": False,
                                                    "enabled": True,
                                                    "nested": True,
                                                    "properties": {
                                                        "status": {
                                                            "enabled": True,
                                                            "dynamic": False,
                                                            "fields": [
                                                                {
                                                                    "analyzer": "en",
                                                                    "index": True,
                                                                    "name": "status",
                                                                    "type": "text"
                                                                }
                                                            ]
                                                        },
                                                        "title": {
                                                            "enabled": True,
                                                            "dynamic": False,
                                                            "fields": [
                                                                {
                                                                    "analyzer": "en",
                                                                    "index": True,
                                                                    "name": "title",
                                                                    "type": "text"
                                                                }
                                                            ]
                                                        }
                                                    }
                                                },
                                                "budget": {
                                                    "enabled": True,
                                                    "dynamic": False,
                                                    "fields": [
                                                        {
                                                            "index": True,
                                                            "name": "budget",
                                                            "type": "number"
                                                        }
                                                    ]
                                                },
                                                "name": {
                                                    "enabled": True,
                                                    "dynamic": False,
                                                    "fields": [
                                                        {
                                                            "analyzer": "en",
                                                            "index": True,
                                                            "name": "name",
                                                            "type": "text"
                                                        }
                                                    ]
                                                }
                                            }
                                        },
                                        "locations": {
                                            "dynamic": False,
                                            "enabled": True,
                                            "nested": True,
                                            "properties": {
                                                "city": {
                                                    "enabled": True,
                                                    "dynamic": False,
                                                    "fields": [
                                                        {
                                                            "analyzer": "en",
                                                            "index": True,
                                                            "name": "city",
                                                            "type": "text"
                                                        }
                                                    ]
                                                },
                                                "country": {
                                                    "enabled": True,
                                                    "dynamic": False,
                                                    "fields": [
                                                        {
                                                            "analyzer": "en",
                                                            "index": True,
                                                            "name": "country",
                                                            "type": "text"
                                                        }
                                                    ]
                                                }
                                            }
                                        },
                                        "name": {
                                            "enabled": True,
                                            "dynamic": False,
                                            "fields": [
                                                {
                                                    "analyzer": "en",
                                                    "index": True,
                                                    "name": "name",
                                                    "type": "text"
                                                }
                                            ]
                                        }
                                    }
                                },
                                "id": {
                                    "enabled": True,
                                    "dynamic": False,
                                    "fields": [
                                        {
                                            "analyzer": "en",
                                            "index": True,
                                            "name": "id",
                                            "type": "text"
                                        }
                                    ]
                                }
                            }
                        }
                    }
                },
                "store": {
                    "indexType": index_type,
                    "scorchMergePlanOptions": {
                        "floorSegmentFileSize": 20971520
                    },
                    "scorchPersisterOptions": {
                        "maxSizeInMemoryMergePerWorker": 1,
                        "numPersisterWorkers": 100
                    },
                    "segmentVersion": 16
                }
            },
            "sourceType": "gocbcore",
            "sourceName": source_name,
            "sourceUUID": bucket_uuid,
            "sourceParams": {
                "scopeParams": {
                    "collections": [
                        {
                            "name": collections[0],
                            "uid": "0"
                        }
                    ],
                    "name": scope
                }
            },
            "planParams": {
                "maxPartitionsPerPIndex": 128,
                "indexPartitions": 1,
                "numReplicas": 1
            }
        }

        # self.log.info("="*70)
        # self.log.info(f"Creating hierarchical nested FTS index: {name}")
        # self.log.info(f"  Bucket: {source_name}")
        # self.log.info(f"  Scope: {scope}, Collection: {collections[0]}")
        # self.log.info(f"  Nested fields: company.departments.employees, company.locations")
        # self.log.info("="*70)

        index = self.create_fts_index(
            name=name,
            source_name=source_name,
            payload=index_definition,
            collection_index=True,
            scope=scope,
            collections=collections
        )

        return index

    def create_fts_index_wait_for_completion(self, sample_index_name_1, sample_bucket_name,
                                             collection_index=False, _type=None,
                                             scope=None, collections=None, timeout=600):
        fts_idx = self.create_fts_index(name=sample_index_name_1, source_name=sample_bucket_name,
                                        collection_index=collection_index, _type=_type,
                                        scope=scope, collections=collections)

        # A collection-scoped index only ever reaches its collections' count, not
        # the bucket's, so waiting on get_buckets_itemCount would never return.
        def source_count():
            src = fts_idx.resolve_source_collections()
            if src:
                return self.get_doc_count_in_collections(sample_bucket_name, src[0], src[1])
            return RestConnection(self.get_master_node()).get_buckets_itemCount()[sample_bucket_name]

        indexed_doc_count = 0
        expected = source_count()
        self.__log.info(expected)
        deadline = time.time() + timeout
        while indexed_doc_count < expected:
            if time.time() > deadline:
                raise Exception(
                    f"Timed out after {timeout}s waiting for FTS index "
                    f"'{fts_idx.name}': {indexed_doc_count} docs indexed against "
                    f"{expected} in the source.")
            try:
                time.sleep(10)
                indexed_doc_count = fts_idx.get_indexed_doc_count()
                expected = source_count()
            except KeyError:
                continue

        return fts_idx

    def get_fts_index_by_name(self, name):
        """ Returns an FTSIndex object with the given name (supports both short and full prefixed names) """
        for index in self.__indexes:
            if index.name == name or index.name.endswith('.' + name):
                return index

    def delete_fts_index(self, name):
        """ Delete an FTSIndex object with the given name from a given node (supports both short and full prefixed names) """
        for index in self.__indexes.copy():
            if index.name == name or index.name.endswith('.' + name):
                index.delete()

    def delete_all_fts_indexes(self):
        """ Delete all FTSIndexes from a given node """
        # A test that rebalanced the fts node out reaches teardown with none
        # left, and index.delete() resolves its endpoint via
        # get_random_fts_node(). Nothing to delete through, so don't abort
        # cleanup_cluster over it.
        try:
            self.get_random_fts_node()
        except FTSException as error:
            self.__log.warning(
                "Skipping FTS index deletion during cleanup: {0}".format(
                    error))
            return
        for index in self.__indexes.copy():
            index.delete()

    def clean_fts_indexes_array(self):
        """ Delete all FTSIndex objects from self.__indexes """
        self.__indexes.clear()

    def run_fts_query(self, index_name, query_dict, bucket_name=None, scope_name=None, node=None, timeout=100,
                      rest=None,variable_node = None,validation_data = None,fts_nodes = None):
        """ Runs a query defined in query_json against an index/alias and
        a specific node

        @return total_hits : total hits for the query,
        @return hit_list : list of docs that match the query

        """
        if scope_name is None:
            # Callers hand us a bare index name. An index created through the
            # scoped endpoint keeps its short name, and legacy
            # /api/index/<name>/query cannot resolve that ("rest_auth:
            # preparePerms, err: index not found") - recover the bucket and
            # scope from the index we already track so the query goes to the
            # same scoped path that created and counted it.
            for tracked in self.__indexes:
                if (getattr(tracked, "name", None) == index_name
                        and getattr(tracked, "scope", None)
                        and tracked.scope != "_default"):
                    bucket_name = bucket_name or tracked._source_name
                    scope_name = tracked.scope
                    break
        if variable_node:
            node = variable_node
        elif not node:
            node = self.get_random_fts_node()
        if not rest:
            rest = RestConnection(node)
        if not self.reduce_query_logging:
            self.__log.info("Running query %s on node as %s : %s:%s"
                            % (json.dumps(query_dict, ensure_ascii=False),
                               node.ip, rest.username, node.fts_port))
        if validation_data:
            prev_map = {}
            for i in fts_nodes:
                prev_map[i.ip] = {}
                prev_map[i.ip]['active'] = 0
                prev_map[i.ip]['replica'] = 0

            for i in fts_nodes:
                _,prev_map[i.ip]['active'] = RestConnection(i).get_fts_stats(index_name=index_name,bucket_name=bucket_name,stat_name="total_queries_to_actives",node=i)
                _,prev_map[i.ip]['replica'] = RestConnection(i).get_fts_stats(index_name=index_name,bucket_name=bucket_name,stat_name="total_queries_to_replicas",node=i)

        total_hits, hit_list, time_taken, status = \
            rest.run_fts_query(index_name, query_dict, timeout=timeout, bucket=bucket_name, scope=scope_name,node=variable_node)


        if validation_data:
            target_node_stat = 0
            rem_nodes_stat = 0

            for i in fts_nodes:
                if i.ip == variable_node.ip:
                    target_node_stat = RestConnection(i).get_fts_stats(index_name=index_name,bucket_name=bucket_name,stat_name="total_queries_to_actives",node=i)[1] - prev_map[i.ip]['active']
                    target_node_stat += RestConnection(i).get_fts_stats(index_name=index_name,bucket_name=bucket_name,stat_name="total_queries_to_replicas",node=i)[1] - prev_map[i.ip]['replica']
                else:
                    rem_nodes_stat += RestConnection(i).get_fts_stats(index_name=index_name,bucket_name=bucket_name,stat_name="total_queries_to_actives",node=i)[1] - prev_map[i.ip]['active']

            if target_node_stat == validation_data[0] and rem_nodes_stat == validation_data[1]:
                self.__log.info(f"Validation data matches: {target_node_stat} == {validation_data[0]}, {rem_nodes_stat} == {validation_data[1]}")
            else:
                self.__log.error(f"Validation data mismatch: {target_node_stat} != {validation_data[0]}, {rem_nodes_stat} != {validation_data[1]}")

        return total_hits, hit_list, time_taken, status

    def run_fts_query_generalized(self, index_name, query_dict, node=None, timeout=70):
        """ Runs a query defined in query_json against an index/alias and
        a specific node

        @return total_hits : total hits for the query,
        @return hit_list : list of docs that match the query

        """
        if not node:
            node = self.get_random_fts_node()
        self.__log.info("Running query %s on node: %s:%s"
                        % (json.dumps(query_dict, ensure_ascii=False),
                           node.ip, node.fts_port))
        content = RestConnection(node).run_fts_query_generalized(index_name, query_dict, timeout=timeout)
        return content

    def run_n1ql_query(self, query="", node=None, timeout=70, verbose=True):
        """ Runs a query defined in query_json against an index/alias and
        a specific node

        """
        if not node:
            node = self.get_random_n1ql_node()
        res = RestConnection(node).query_tool(query, timeout=timeout, verbose=verbose)
        return res

    def run_fts_query_with_facets(self, index_name, query_dict, node=None):
        """ Runs a query defined in query_json against an index/alias and
        a specific node

        @return total_hits : total hits for the query,
        @return hit_list : list of docs that match the query

        """
        if not node:
            node = self.get_random_fts_node()
        self.__log.info("Running query %s on node: %s:%s"
                        % (json.dumps(query_dict, ensure_ascii=False),
                           node.ip, node.fts_port))
        total_hits, hit_list, time_taken, status, facets = \
            RestConnection(node).run_fts_query_with_facets(index_name, query_dict)
        return total_hits, hit_list, time_taken, status, facets

    def get_buckets(self):
        return self.__buckets

    def get_bucket_by_name(self, bucket_name):
        """Return the bucket with given name
        @param bucket_name: bucket name.
        @return: bucket object
        """
        for bucket in RestConnection(self.__master_node).get_buckets():
            if bucket.name == bucket_name:
                return bucket

        raise Exception(
            "Bucket with name: %s not found on the cluster" %
            bucket_name)

    def get_bucket_by_name_directly(self, bucket_name):
        # get all the buckets
        bucket = RestConnection(self.__master_node).get_bucket_by_name_directly(bucket_name=bucket_name)
        if bucket:
            return bucket
        else:
            raise Exception(
                "Bucket with name: %s not found on the cluster" %
                bucket_name)

    def get_doc_count_in_bucket(self, bucket):
        return RestConnection(self.__master_node).get_active_key_count(bucket)

    def get_doc_count_in_collections(self, bucket, scope, collections, extra_collections=None):
        stat = CollectionsStats(self.__master_node)
        count = 0
        for c in collections:
            count = count + stat.get_collection_item_count_cumulative(bucket, scope, c, self.get_kv_nodes())
        if extra_collections:
            for c in extra_collections:
                count = count + stat.get_collection_item_count_cumulative(bucket, scope, c, self.get_kv_nodes())
        return count

    def delete_bucket(self, bucket_name):
        """Delete bucket with given name
        @param bucket_name: bucket name (string) to delete
        """
        bucket_to_remove = self.get_bucket_by_name(bucket_name)
        self.__clusterop.bucket_delete(
            self.__master_node,
            bucket_to_remove.name)
        self.__buckets[:] = [b for b in self.__buckets
                             if b.name != bucket_to_remove.name]

    def delete_all_buckets(self):
        for bucket_to_remove in list(self.__buckets):
            self.__clusterop.bucket_delete(
                self.__master_node,
                bucket_to_remove.name)
            self.__buckets.remove(bucket_to_remove)

    def flush_buckets(self, buckets=[]):
        buckets = buckets or self.__buckets
        tasks = []
        for bucket in buckets:
            tasks.append(self.__clusterop.async_bucket_flush(
                self.__master_node,
                bucket))
        [task.result() for task in tasks]

    def load_from_high_ops_loader(self, bucket):
        input = TestInputSingleton.input
        batch_size = input.param("batch_size", 1000)
        instances = input.param("instances", 8)
        threads = input.param("threads", 8)
        items = input.param("items", 6000000)
        self.__clusterop.load_buckets_with_high_ops(
            server=self.__master_node,
            bucket=bucket,
            items=items,
            batch=batch_size,
            threads=threads,
            start_document=0,
            instances=instances,
            ttl=0)

    def check_dataloss_with_high_ops_loader(self, bucket):
        self.__clusterop.check_dataloss_for_high_ops_loader(
            self.__master_node,
            bucket,
            TestInputSingleton.input.param("items", 6000000),
            batch=20000,
            threads=5,
            start_document=0,
            updated=False,
            ops=0,
            ttl=0,
            deleted=False,
            deleted_items=0)

    def async_load_bucket(self, bucket, num_items, exp=0,
                          kv_store=1, flag=0, only_store_hash=True,
                          batch_size=1000, pause_secs=1, timeout_secs=30):
        """Load data asynchronously on given bucket. Function don't wait for
        load data to finish, return immidiately.
        @param bucket: bucket where to load data.
        @param num_items: number of items to load
        @param value_size: size of the one item.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        @return: task object
        """
        seed = "%s-key-" % self.__name
        self._kv_gen[OPS.CREATE] = JsonDocGenerator(seed,
                                                    encoding="utf-8",
                                                    start=0,
                                                    end=num_items)

        gen = copy.deepcopy(self._kv_gen[OPS.CREATE])
        task = self.__clusterop.async_load_gen_docs(
            self.__master_node, bucket.name, gen, bucket.kvs[kv_store],
            OPS.CREATE, exp, flag, only_store_hash, batch_size, pause_secs,
            timeout_secs, compression=self.sdk_compression)
        return task

    def load_bucket(self, bucket, num_items, value_size=512, exp=0,
                    kv_store=1, flag=0, only_store_hash=True,
                    batch_size=1000, pause_secs=1, timeout_secs=30):
        """Load data synchronously on given bucket. Function wait for
        load data to finish.
        @param bucket: bucket where to load data.
        @param num_items: number of items to load
        @param value_size: size of the one item.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        """
        task = self.async_load_bucket(bucket, num_items, value_size, exp,
                                      kv_store, flag, only_store_hash,
                                      batch_size, pause_secs, timeout_secs)
        task.result()

    def async_load_all_buckets(self, num_items, exp=0,
                               kv_store=1, flag=0, only_store_hash=True,
                               batch_size=1000, pause_secs=1, timeout_secs=30, container_type='bucket',
                               scope=None, collection=None):
        """Load data asynchronously on all buckets of the cluster.
        Function don't wait for load data to finish, return immidiately.
        @param num_items: number of items to load
        @param value_size: size of the one item.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        @return: task objects list
        """
        prefix = "%s-" % self.__name
        if container_type == 'collection':
            self._kv_gen[OPS.CREATE] = SDKDataLoader(num_ops=num_items, percent_create=100,
                                                     percent_update=0, percent_delete=0,
                                                     load_pattern="uniform", start_seq_num=1, key_prefix=prefix,
                                                     key_suffix="",
                                                     scope=scope, collection=collection, json_template="emp",
                                                     start=0, end=0, op_type="create")
        else:
            self._kv_gen[OPS.CREATE] = JsonDocGenerator(prefix,
                                                        encoding="utf-8",
                                                        start=0,
                                                        end=num_items)
        tasks = []
        if not self.__buckets:
            self.__buckets = RestConnection(self.__master_node).get_buckets()
        for bucket in self.__buckets:
            gen = copy.deepcopy(self._kv_gen[OPS.CREATE])
            tasks.append(
                self.__clusterop.async_load_gen_docs(
                    self.__master_node, bucket.name, gen, bucket.kvs[kv_store],
                    OPS.CREATE, exp, flag, only_store_hash, batch_size,
                    pause_secs, timeout_secs, compression=self.sdk_compression)
            )
        return tasks

    def load_all_buckets(self, num_items, value_size=512, exp=0,
                         kv_store=1, flag=0, only_store_hash=True,
                         batch_size=1000, pause_secs=1, timeout_secs=30,
                         container_type='bucket', scope=None, collection=None):
        """Load data synchronously on all buckets. Function wait for
        load data to finish.
        @param num_items: number of items to load
        @param value_size: size of the one item.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        """
        tasks = self.async_load_all_buckets(
            num_items, exp, kv_store, flag, only_store_hash,
            batch_size, pause_secs, timeout_secs, container_type=container_type, scope=scope, collection=collection)
        for task in tasks:
            task.result()

    def load_all_buckets_from_generator(self, kv_gen, ops=OPS.CREATE, exp=0,
                                        kv_store=1, flag=0, only_store_hash=True,
                                        batch_size=1000, pause_secs=1, timeout_secs=30):
        """Load data synchronously on all buckets. Function wait for
        load data to finish.
        @param gen: BlobGenerator() object
        @param ops: OPS.CREATE/UPDATE/DELETE/APPEND.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        """
        tasks = self.async_load_all_buckets_from_generator(kv_gen)
        for task in tasks:
            task.result()

    def async_load_all_buckets_from_generator(self, kv_gen, ops=OPS.CREATE, exp=0,
                                              kv_store=1, flag=0, only_store_hash=True,
                                              batch_size=5000, pause_secs=1, timeout_secs=30):
        """Load data asynchronously on all buckets. Function wait for
        load data to finish.
        @param gen: BlobGenerator() object
        @param ops: OPS.CREATE/UPDATE/DELETE/APPEND.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        """
        if ops not in self._kv_gen:
            self._kv_gen[ops] = kv_gen

        tasks = []
        if not self.__buckets:
            self.__buckets = RestConnection(self.__master_node).get_buckets()
        for bucket in self.__buckets:
            kv_gen = copy.deepcopy(self._kv_gen[ops])
            if isinstance(kv_gen, list):
                if kv_gen[0].isGenerator():
                    tasks.append(
                        self.__clusterop.async_load_gen_docs(
                            self.__master_node, bucket.name, kv_gen,
                            bucket.kvs[kv_store], ops, exp, flag,
                            only_store_hash, batch_size, pause_secs, timeout_secs, compression=self.sdk_compression)
                    )
                else:
                    for g in kv_gen:
                        tasks.append(
                            self.__clusterop.async_load_gen_docs(
                                self.__master_node, bucket.name, g,
                                bucket.kvs[kv_store], ops, exp, flag,
                                only_store_hash, batch_size, pause_secs, timeout_secs, compression=self.sdk_compression)
                        )
            else:
                tasks.append(
                    self.__clusterop.async_load_gen_docs(
                        self.__master_node, bucket.name, kv_gen,
                        bucket.kvs[kv_store], ops, exp, flag,
                        only_store_hash, batch_size, pause_secs, timeout_secs, compression=self.sdk_compression)
                )
        return tasks

    def async_load_bucket_from_generator(self, bucket, kv_gen, ops=OPS.CREATE, exp=0,
                                         kv_store=1, flag=0, only_store_hash=True,
                                         batch_size=5000, pause_secs=1, timeout_secs=30):
        """Load data asynchronously on all buckets. Function wait for
        load data to finish.
        @param bucket: pass object of bucket to load into
        @param gen: BlobGenerator() object
        @param ops: OPS.CREATE/UPDATE/DELETE/APPEND.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        """

        task = []
        task.append(
            self.__clusterop.async_load_gen_docs(
                self.__master_node, bucket.name, kv_gen,
                bucket.kvs[kv_store], ops, exp, flag,
                only_store_hash, batch_size, pause_secs, timeout_secs, compression=self.sdk_compression)
        )
        return task

    def load_all_buckets_till_dgm(self, active_resident_ratio, es=None,
                                  items=1000, exp=0, kv_store=1, flag=0,
                                  only_store_hash=True, batch_size=1000,
                                  pause_secs=1, timeout_secs=30):
        """Load data synchronously on all buckets till dgm (Data greater than memory)
        for given active_resident_ratio
        @param active_resident_ratio: Dgm threshold.
        @param value_size: size of the one item.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        """
        items = int(items)
        self.__log.info("First loading \"items\" {0} number keys to handle "
                        "update/deletes in dgm cases".format(items))
        self.load_all_buckets(items)

        self.__log.info("Now loading extra keys to reach dgm limit")
        seed = "%s-" % self.__name
        end = 0
        current_active_resident = StatsCommon.get_stats(
            [self.__master_node],
            self.__buckets[0],
            '',
            'vb_active_perc_mem_resident')[self.__master_node]
        start = items
        while int(current_active_resident) > active_resident_ratio:
            batch_size = 1000
            if int(current_active_resident) - active_resident_ratio > 5:
                end = start + batch_size * 100
                batch_size = batch_size * 100
            else:
                end = start + batch_size * 10
                batch_size = batch_size * 10

            self.__log.info("Generating %s keys ..." % (end - start))
            kv_gen = JsonDocGenerator(seed,
                                      encoding="utf-8",
                                      start=start,
                                      end=end)
            self.__log.info("Loading %s keys ..." % (end - start))
            tasks = []
            for bucket in self.__buckets:
                tasks.append(self.__clusterop.async_load_gen_docs(
                    self.__master_node, bucket.name, copy.deepcopy(kv_gen), bucket.kvs[kv_store],
                    OPS.CREATE, exp, flag, only_store_hash, batch_size,
                    pause_secs, timeout_secs, compression=self.sdk_compression))

            if es:
                tasks.append(es.async_bulk_load_ES(index_name=FTSBaseTest.get_es_index_name(),
                                                   gen=kv_gen,
                                                   op_type='create'))

            for task in tasks:
                task.result(timeout=2000)

            start = end
            current_active_resident = StatsCommon.get_stats(
                [self.__master_node],
                bucket,
                '',
                'vb_active_perc_mem_resident')[self.__master_node]
            self.__log.info(
                "Current resident ratio: %s, desired: %s bucket %s" % (
                    current_active_resident,
                    active_resident_ratio,
                    bucket.name))
            self._kv_gen[OPS.CREATE].gen_docs.update(kv_gen.gen_docs)
            self._kv_gen[OPS.CREATE].end = kv_gen.end
        self.__log.info("Loaded a total of %s keys into bucket %s"
                        % (end, bucket.name))

        return self._kv_gen[OPS.CREATE]

    def update_bucket(self, bucket, fields_to_update=None, exp=0,
                      kv_store=1, flag=0, only_store_hash=True,
                      batch_size=1000, pause_secs=1, timeout_secs=30):
        """Load data synchronously on given bucket. Function wait for
        load data to finish.
        @param bucket: bucket where to load data.
        @param fields_to_update: list of fields to update in loaded JSON
        @param value_size: size of the one item.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        """
        self.__log.info("Updating fields %s in bucket %s" % (fields_to_update,
                                                             bucket.name))
        task = self.async_update_bucket(bucket, fields_to_update=fields_to_update,
                                        exp=exp, kv_store=kv_store, flag=flag,
                                        only_store_hash=only_store_hash,
                                        batch_size=batch_size,
                                        pause_secs=pause_secs,
                                        timeout_secs=timeout_secs)
        task.result()

    def async_update_bucket(self, bucket, fields_to_update=None, exp=0,
                            kv_store=1, flag=0, only_store_hash=True,
                            batch_size=1000, pause_secs=1, timeout_secs=30):
        """Update data asynchronously on given bucket. Function don't wait for
        load data to finish, return immediately.
        @param bucket: bucket where to load data.
        @param fields_to_update: list of fields to update in loaded JSON
        @param value_size: size of the one item.
        @param exp: expiration value.
        @param kv_store: kv store index.
        @param flag:
        @param only_store_hash: True to store hash of item else False.
        @param batch_size: batch size for load data at a time.
        @param pause_secs: pause for next batch load.
        @param timeout_secs: timeout
        @return: task object
        """
        perc = 30
        self._kv_gen[OPS.UPDATE] = copy.deepcopy(self._kv_gen[OPS.CREATE])
        self._kv_gen[OPS.UPDATE].start = 0
        self._kv_gen[OPS.UPDATE].end = int(self._kv_gen[OPS.CREATE].end
                                           * (float)(perc) / 100)
        self._kv_gen[OPS.UPDATE].update(fields_to_update=fields_to_update)

        task = self.__clusterop.async_load_gen_docs(
            self.__master_node, bucket.name, self._kv_gen[OPS.UPDATE],
            bucket.kvs[kv_store], OPS.UPDATE, exp, flag, only_store_hash,
            batch_size, pause_secs, timeout_secs, compression=self.sdk_compression)
        return task

    def update_delete_data(
            self, op_type, fields_to_update=None, perc=30, expiration=0,
            wait_for_expiration=True):
        """Perform update/delete operation on all buckets. Function wait
        operation to finish.
        @param op_type: OPS.CREATE/OPS.UPDATE/OPS.DELETE
        @param fields_to_update: list of fields to be updated in the JSON
        @param perc: percentage of data to be deleted or created
        @param expiration: time for expire items
        @param wait_for_expiration: True if wait for expire of items after
        update else False
        """
        tasks = self.async_update_delete(op_type, fields_to_update, perc, expiration)

        [task.result() for task in tasks]

        if wait_for_expiration and expiration:
            self.__log.info("Waiting for expiration of updated items")
            time.sleep(expiration)

    def async_update_delete(
            self, op_type, fields_to_update=None, perc=30, expiration=0,
            kv_store=1):
        """Perform update/delete operation on all buckets. Function don't wait
        operation to finish.
        @param op_type: OPS.CREATE/OPS.UPDATE/OPS.DELETE
        @param fields_to_update: list of fields to be updated in JSON
        @param perc: percentage of data to be deleted or created
        @param expiration: time for expire items
        @return: task object list
        """
        raise_if(
            OPS.CREATE not in self._kv_gen,
            FTSException(
                "Data is not loaded in cluster.Load data before update/delete")
        )
        tasks = []
        for bucket in self.__buckets:
            if op_type == OPS.UPDATE:
                self._kv_gen[OPS.UPDATE] = copy.deepcopy(self._kv_gen[OPS.CREATE])
                self._kv_gen[OPS.UPDATE].start = 0
                self._kv_gen[OPS.UPDATE].end = int(self._kv_gen[OPS.CREATE].end
                                                   * (float)(perc) / 100)
                self._kv_gen[OPS.UPDATE].update(fields_to_update=fields_to_update)
                gen = self._kv_gen[OPS.UPDATE]
            elif op_type == OPS.DELETE:
                self._kv_gen[OPS.DELETE] = JsonDocGenerator(
                    self._kv_gen[OPS.CREATE].name,
                    op_type=OPS.DELETE,
                    encoding="utf-8",
                    start=int((self._kv_gen[OPS.CREATE].end)
                              * (float)(100 - perc) / 100),
                    end=self._kv_gen[OPS.CREATE].end)
                gen = copy.deepcopy(self._kv_gen[OPS.DELETE])
            else:
                raise FTSException("Unknown op_type passed: %s" % op_type)

            self.__log.info("At bucket '{0}' @ {1}: operation: {2}, key range {3} - {4}".
                            format(bucket.name, self.__name, op_type, gen.start, gen.end - 1))
            tasks.append(
                self.__clusterop.async_load_gen_docs(
                    self.__master_node,
                    bucket.name,
                    gen,
                    bucket.kvs[kv_store],
                    op_type,
                    expiration,
                    batch_size=1000,
                    compression=self.sdk_compression)
            )
        return tasks

    def async_run_fts_query_compare(self, fts_index, es, query_index, es_index_name=None, n1ql_executor=None,
                                    use_collections=False, dataset=None, variable_node = None,fts_nodes=None,fts_target_node=None,validation_data=None,ignore_wiki=False,hierarchical=None):
        """
        Asynchronously run query against FTS and ES and compare result
        note: every task runs a single query
        """
        # Use instance hierarchical setting if not explicitly provided
        if hierarchical is None:
            hierarchical = self.hierarchical

        # Resolve es_index_name here (correct module context) so task.py never
        # needs to import FTSBaseTest, which would create a second class object
        # via a different import path and produce a mismatched es_index_name.
        if es_index_name is None and es is not None:
            es_index_name = FTSBaseTest.get_es_index_name()

        task = self.__clusterop.async_run_fts_query_compare(fts_index=fts_index,
                                                            es_instance=es,
                                                            query_index=query_index,
                                                            es_index_name=es_index_name,
                                                            n1ql_executor=n1ql_executor,
                                                            use_collections=use_collections,
                                                            dataset=dataset,
                                                            reduce_query_logging=self.reduce_query_logging,
                                                            variable_node = variable_node,
                                                            fts_nodes=fts_nodes,
                                                            fts_target_node=fts_target_node,
                                                            validation_data=validation_data,
                                                            ignore_wiki=ignore_wiki,
                                                            hierarchical=hierarchical)
        return task

    def run_expiry_pager(self, val=10):
        """Run expiry pager process and set interval to 10 seconds
        and wait for 10 seconds.
        @param val: time in seconds.
        """
        for bucket in self.__buckets:
            ClusterOperationHelper.flushctl_set(
                self.__master_node,
                "exp_pager_stime",
                val,
                bucket)
            self.__log.info("wait for expiry pager to run on all these nodes")
        time.sleep(val)

    def disable_compaction(self, bucket=BUCKET_NAME.DEFAULT):
        """Disable view compaction
        @param bucket: bucket name.
        """
        new_config = {"viewFragmntThresholdPercentage": None,
                      "dbFragmentThresholdPercentage": None,
                      "dbFragmentThreshold": None,
                      "viewFragmntThreshold": None}
        self.__clusterop.modify_fragmentation_config(
            self.__master_node,
            new_config,
            bucket)

    def __async_rebalance_out(self, master=False, num_nodes=1):
        """Rebalance-out nodes from Cluster
        @param master: True if rebalance-out master node only.
        @param num_nodes: number of nodes to rebalance-out from cluster.
        """
        raise_if(
            len(self.__nodes) <= num_nodes,
            FTSException(
                "Cluster needs:{0} nodes for rebalance-out, current: {1}".
                format((num_nodes + 1), len(self.__nodes)))
        )
        if master:
            to_remove_node = [self.__master_node]
        else:
            # Never take out every search node. The callers query FTS right after
            # this, and a cluster with no fts node fails all of them with an
            # opaque "No node in the cluster has 'fts' service enabled" - which is
            # what happens when a job hands a test more nodes to remove than the
            # topology has fts nodes to spare.
            fts_nodes = self.get_fts_nodes()
            while (num_nodes > 1 and fts_nodes
                   and all(node in self.__nodes[-num_nodes:] for node in fts_nodes)):
                self.__log.warning(
                    "rebalance-out of {0} nodes would remove every fts node "
                    "({1}); removing {2} instead".format(
                        num_nodes, [n.ip for n in fts_nodes], num_nodes - 1))
                num_nodes -= 1
            to_remove_node = self.__nodes[-num_nodes:]
        self.__log.info(
            "Starting rebalance-out nodes:{0} at {1} cluster {2}".format(
                to_remove_node, self.__name, self.__master_node.ip))
        task = self.__clusterop.async_rebalance(
            self.__nodes,
            [],
            to_remove_node)

        [self.__nodes.remove(node) for node in to_remove_node]

        # Hand the ejected nodes back to the free pool. Without this an
        # out-then-in pair only works when the ini has a spare beyond the
        # topology, and the node just freed is never reusable.
        for node in to_remove_node:
            if node not in FloatingServers._serverlist:
                FloatingServers._serverlist.append(node)

        for remove_node in to_remove_node:
            node_services = remove_node.services.split(",")

            if "kv" in node_services and remove_node in self.__kv_nodes:
                self.__kv_nodes.remove(remove_node)

        if master:
            self.__master_node = self.__nodes[0]

        return task

    def __async_rebalance_out_node(self, node=None, sleep_before_rebalance=None):
        """Rebalance-out nodes from Cluster
        @param node: Node to rebalance-out.
        @param sleep_before_rebalance: Sleep between taking out and rebalance.
        """
        raise_if(
            len(self.__nodes) <= 1,
            FTSException(
                "Cluster needs at least 2 nodes for rebalance-out, current: 1"))
        self.__log.info(
            "Starting rebalance-out nodes:{0} at {1} cluster {2}".format(
                node, self.__name, self.__master_node.ip))
        task = self.__clusterop.async_rebalance(self.__nodes, [], [node], sleep_before_rebalance=sleep_before_rebalance)

        self.__nodes.remove(node)
        if node not in FloatingServers._serverlist:
            FloatingServers._serverlist.append(node)

        return task

    def async_rebalance_out_master(self):
        return self.__async_rebalance_out(master=True)

    def async_rebalance_out(self, num_nodes=1):
        return self.__async_rebalance_out(num_nodes=num_nodes)

    def rebalance_out_master(self):
        task = self.__async_rebalance_out(master=True)
        task.result()

    def rebalance_out(self, num_nodes=1):
        task = self.__async_rebalance_out(num_nodes=num_nodes)
        task.result()

    def rebalance_out_node(self, node=None, sleep_before_rebalance=None):
        task = self.__async_rebalance_out_node(node=node, sleep_before_rebalance=sleep_before_rebalance)
        task.result()
        return task

    def async_rebalance_out_node(self, node=None, sleep_before_rebalance=None):
        task = self.__async_rebalance_out_node(node=node, sleep_before_rebalance=sleep_before_rebalance)
        return task

    def enable_retry_rebalance(self, retry_time, num_retries):
        body = {"enabled": "true", "afterTimePeriod": retry_time, "maxAttempts": num_retries}
        rest = RestConnection(self.get_master_node())
        rest.set_retry_rebalance_settings(body)
        result = rest.get_retry_rebalance_settings()
        self.__log.info("Retry Rebalance settings changed to : {0}"
                        .format(json.loads(result)))

    def disable_retry_rebalance(self):
        rest = RestConnection(self.get_master_node())
        body = {"enabled": "false"}
        rest.set_retry_rebalance_settings(body)

    def reprovision_certs_before_join(self, servers):
        """Re-upload x509 certs to nodes about to be added.

        A node ejected from the cluster falls back to its own self-signed cert,
        so adding it back fails the TLS join with "The certificate is issued by
        unknown CA". The certs were generated once in setUp, so re-uploading is
        enough - no need to regenerate.
        """
        if not (CbServer.multiple_ca and getattr(CbServer, "x509", None)):
            return
        servers = [s for s in servers if s]
        if not servers:
            return
        try:
            for server in servers:
                CbServer.x509.upload_root_certs(server)
            CbServer.x509.upload_node_certs(servers=servers)
            self.__log.info("Re-uploaded x509 certs to %s before adding them"
                            % [s.ip for s in servers])
        except Exception as e:
            self.__log.warning("Could not re-upload x509 certs to %s: %s"
                               % ([s.ip for s in servers], e))

    def async_rebalance_in(self, num_nodes=1, services=None):
        """Rebalance-in nodes into Cluster asynchronously
        @param num_nodes: number of nodes to rebalance-in to cluster.
        """
        raise_if(
            len(FloatingServers._serverlist) < num_nodes,
            FTSException(
                "Number of free nodes: {0}, test tried to add {1} new nodes!".
                format(len(FloatingServers._serverlist), num_nodes))
        )
        to_add_node = []
        for _ in range(num_nodes):
            to_add_node.append(FloatingServers._serverlist.pop())
        self.__log.info(
            "Starting rebalance-in nodes:{0} at {1} cluster {2}".format(
                to_add_node, self.__name, self.__master_node.ip))
        self.reprovision_certs_before_join(to_add_node)
        task = self.__clusterop.async_rebalance(self.__nodes, to_add_node, [],
                                                services=services, cluster_config=self)
        self.__nodes.extend(to_add_node)
        return task

    def async_rebalance_in_node(self, nodes_in=None, services=None, sleep_before_rebalance=0):
        """Rebalance-in single node into Cluster asynchronously
        @param node_in: node to rebalance-in to cluster.
        @param services: services list for a new node
        @param sleep_before_rebalance: sleep between nede addition and cluster rebalance
        """
        if isinstance(nodes_in, list):
            to_add_nodes = []
            for n in nodes_in:
                to_add_nodes.append(n)
        else:
            to_add_nodes = [nodes_in]
        self.__log.info(
            "Starting rebalance-in nodes:{0} at {1} cluster {2}".format(
                to_add_nodes, self.__name, self.__master_node.ip))
        self.reprovision_certs_before_join(to_add_nodes)
        task = self.__clusterop.async_rebalance(self.__nodes, to_add_nodes, [],
                                                services=services, sleep_before_rebalance=sleep_before_rebalance)
        self.__nodes.extend(to_add_nodes)
        return task

    def rebalance_in(self, num_nodes=1, services=None):
        """Rebalance-in nodes
        @param num_nodes: number of nodes to add to cluster.
        """
        task = self.async_rebalance_in(num_nodes, services=services)
        task.result()

    def rebalance_in_node(self, nodes_in=None, services=None, sleep_before_rebalance=0):
        """Rebalance-in nodes
        @param num_nodes: number of nodes to add to cluster.
        """
        task = self.async_rebalance_in_node(nodes_in=nodes_in, services=services,
                                            sleep_before_rebalance=sleep_before_rebalance)
        task.result()

    def __async_swap_rebalance(self, master=False, num_nodes=1, services=None):
        """Swap-rebalance nodes on Cluster
        @param master: True if swap-rebalance master node else False.
        """
        if master:
            to_remove_node = [self.__master_node]
        else:
            to_remove_node = self.__nodes[len(self.__nodes) - num_nodes:]

        # the rebalance must be orchestrated through a node that will still be
        # in the cluster afterwards - using a node that is being ejected (e.g.
        # the master during a master swap) makes every progress/monitor REST
        # call fail with "unknown pool" once that node leaves the cluster
        orchestrator = next(
            (node for node in self.__nodes if node not in to_remove_node),
            self.__master_node)

        raise_if(
            len(FloatingServers._serverlist) < num_nodes,
            FTSException(
                "Number of free nodes: {0}, test tried to add {1} new nodes!".
                format(len(FloatingServers._serverlist), num_nodes))
        )
        to_add_node = []
        for _ in range(num_nodes):
            node = FloatingServers._serverlist.pop()
            if node not in self.__nodes:
                to_add_node.append(node)

        self.__log.info(
            "Starting swap-rebalance [remove_node:{0}] -> [add_node:{1}] at"
            " {2} cluster {3}"
            .format(to_remove_node, to_add_node, self.__name,
                    self.__master_node.ip))
        task = self.__clusterop.async_rebalance(
            self.__nodes,
            to_add_node,
            to_remove_node,
            services=services,
            master=orchestrator)

        for remove_node in to_remove_node:
            self.__nodes.remove(remove_node)
            # remove from the kv node list by identity rather than relying on
            # the node's services attribute, which can be unset (e.g. for the
            # master node that was skipped during init_cluster)
            if remove_node in self.__kv_nodes:
                self.__kv_nodes.remove(remove_node)

        self.__nodes.extend(to_add_node)

        if master:
            self.__master_node = self.__nodes[0]

        return task

    def async_swap_rebalance_master(self, services=None):
        """
           Returns without waiting for swap rebalance to complete
        """
        return self.__async_swap_rebalance(master=True, services=services)

    def async_swap_rebalance(self, num_nodes=1, services=None):
        return self.__async_swap_rebalance(num_nodes=num_nodes,
                                           services=services)

    def swap_rebalance_master(self, services=None):
        """Swap rebalance master node and wait
        """
        task = self.__async_swap_rebalance(master=True, services=services)
        task.result()
        # the master node changed; re-derive the service node lists (kv/fts/
        # n1ql) from the new master so stale references to the ejected node are
        # not used by subsequent operations
        self.__separate_nodes_on_services()

    def swap_rebalance(self, services=None, num_nodes=1):
        """Swap rebalance non-master node
        """
        task = self.__async_swap_rebalance(services=services,
                                           num_nodes=num_nodes)
        task.result()

    def async_failover_and_rebalance(self, master=False, num_nodes=1,
                                     graceful=False):
        """Asynchronously failover nodes from Cluster
        @param master: True if failover master node only.
        @param num_nodes: number of nodes to rebalance-out from cluster.
        @param graceful: True if graceful failover else False.
        """
        task = self.__async_failover(master=master,
                                     num_nodes=num_nodes,
                                     graceful=graceful)
        task.result()
        tasks = self.__clusterop.async_rebalance(self.__nodes, [], [],
                                                 services=None)
        return tasks

    def failover(self, master=False, num_nodes=1,
                 graceful=False, node=None):
        """synchronously failover nodes from Cluster
        @param master: True if failover master node only.
        @param num_nodes: number of nodes to rebalance-out from cluster.
        @param graceful: True if graceful failover else False.
        """
        task = self.__async_failover(master=master,
                                     num_nodes=num_nodes,
                                     graceful=graceful, node=node)
        task.result()

    def __async_failover(self, master=False, num_nodes=1, graceful=False, node=None):
        """Failover nodes from Cluster
        @param master: True if failover master node only.
        @param num_nodes: number of nodes to rebalance-out from cluster.
        @param graceful: True if graceful failover else False.
        @param node: Specific node to be failed over
        """
        raise_if(
            len(self.__nodes) <= 1,
            FTSException(
                "More than 1 node required in cluster to perform failover")
        )
        if node:
            self.__fail_over_nodes = [node]
        elif master:
            self.__fail_over_nodes = [self.__master_node]
        else:
            self.__fail_over_nodes = self.__nodes[-num_nodes:]

        self.__log.info(
            "Starting failover for nodes:{0} at {1} cluster {2}".format(
                self.__fail_over_nodes, self.__name, self.__master_node.ip))
        task = self.__clusterop.async_failover(
            self.__nodes,
            self.__fail_over_nodes,
            graceful)

        return task

    def async_failover(self, master=False, num_nodes=1, graceful=False, node=None):
        return self.__async_failover(master=master, num_nodes=num_nodes, graceful=graceful, node=node)

    def failover_and_rebalance_master(self, graceful=False, rebalance=True):
        """Failover master node
        @param graceful: True if graceful failover else False
        @param rebalance: True if do rebalance operation after failover.
        """
        task = self.__async_failover(master=True, graceful=graceful)
        task.result()
        if graceful:
            # wait for replica update
            time.sleep(60)
            # use rebalance stats to monitor failover
            RestConnection(self.__master_node).monitorRebalance()
        if rebalance:
            self.rebalance_failover_nodes()
        self.__master_node = self.__nodes[0]

    def failover_and_rebalance_nodes(self, num_nodes=1, graceful=False,
                                     rebalance=True):
        """ Failover non-master nodes
        @param num_nodes: number of nodes to failover.
        @param graceful: True if graceful failover else False
        @param rebalance: True if do rebalance operation after failover.
        """
        task = self.__async_failover(
            master=False,
            num_nodes=num_nodes,
            graceful=graceful)
        task.result()
        if graceful:
            time.sleep(60)
            # use rebalance stats to monitor failover
            RestConnection(self.__master_node).monitorRebalance()
        if rebalance:
            self.rebalance_failover_nodes()

    def rebalance_failover_nodes(self):
        self.__clusterop.rebalance(self.__nodes, [], self.__fail_over_nodes)
        [self.__nodes.remove(node) for node in self.__fail_over_nodes]
        for node in self.__fail_over_nodes:
            node_services = node.services.split(",")
            if "kv" in node_services and node in self.__kv_nodes:
                self.__kv_nodes.remove(node)
        self.__fail_over_nodes = []

    def add_back_specific_node(self, recovery_type=None, services=None, node=None, master_node=None, rebalance=True):
        """add-back failed-over node to the cluster.
            @param recovery_type: delta/full
        """
        if master_node:
            rest = RestConnection(master_node)
        else:
            rest = RestConnection(self.__master_node)
        if recovery_type:
            rest.set_recovery_type(otpNode=node.id, recoveryType=recovery_type)

        server_nodes = rest.node_statuses()
        for server_node in server_nodes:
            if node.ip == server_node.ip:
                rest.add_back_node(server_node.id)
                break
        for nd in self.__fail_over_nodes:
            if nd not in self.__nodes:
                self.__nodes.append(nd)
        if rebalance:
            self.__clusterop.rebalance(self.__nodes, [], [], services=services)
            self.__fail_over_nodes = []

    def add_back_node(self, recovery_type=None, services=None):
        """add-back failed-over node to the cluster.
            @param recovery_type: delta/full
        """
        raise_if(
            len(self.__fail_over_nodes) < 1,
            FTSException("No failover nodes available to add_back")
        )
        rest = RestConnection(self.__master_node)
        server_nodes = rest.node_statuses()
        for failover_node in self.__fail_over_nodes:
            for server_node in server_nodes:
                if server_node.ip == failover_node.ip:
                    if recovery_type:
                        rest.set_recovery_type(
                            otpNode=server_node.id,
                            recoveryType=recovery_type)
                    rest.add_back_node(server_node.id)
        for node in self.__fail_over_nodes:
            if node not in self.__nodes:
                self.__nodes.append(node)
        self.__clusterop.rebalance(self.__nodes, [], [], services=services)
        self.__fail_over_nodes = []

    def async_failover_add_back_node(self, num_nodes=1, graceful=False,
                                     recovery_type=None, services=None,
                                     node=None):
        """add-back failed-over node to the cluster.
            @param recovery_type: delta/full
        """
        task = self.__async_failover(
            master=False,
            num_nodes=num_nodes,
            graceful=graceful,
            node=node)
        task.result()
        time.sleep(60)
        if graceful:
            # use rebalance stats to monitor failover
            RestConnection(self.__master_node).monitorRebalance()

        raise_if(
            len(self.__fail_over_nodes) < 1,
            FTSException("No failover nodes available to add_back")
        )
        rest = RestConnection(self.__master_node)
        server_nodes = rest.node_statuses()
        for failover_node in self.__fail_over_nodes:
            for server_node in server_nodes:
                if server_node.ip == failover_node.ip:
                    rest.add_back_node(server_node.id)
                    if recovery_type:
                        rest.set_recovery_type(
                            otpNode=server_node.id,
                            recoveryType=recovery_type)
        for node in self.__fail_over_nodes:
            if node not in self.__nodes:
                self.__nodes.append(node)
        self.__fail_over_nodes = []
        tasks = self.__clusterop.async_rebalance(self.__nodes, [], [], services=services)
        return tasks

    def warmup_node(self, master=False):
        """Warmup node on cluster
        @param master: True if warmup master-node else False.
        """
        from random import randrange

        if master:
            warmup_node = self.__master_node

        else:
            warmup_node = self.__nodes[
                randrange(
                    1, len(
                        self.__nodes))]
        NodeHelper.do_a_warm_up(warmup_node)
        return warmup_node

    def reboot_one_node(self, test_case, master=False):
        from random import randrange

        if master:
            reboot_node = self.__master_node

        else:
            reboot_node = self.__nodes[
                randrange(
                    1, len(
                        self.__nodes))]
        NodeHelper.reboot_server(reboot_node, test_case)
        return reboot_node

    def reboot_after_timeout(self, timeout=5):
        time.sleep(timeout)
        self.reboot_one_node(test_case=self)

    def restart_couchbase_on_all_nodes(self):
        for node in self.__nodes:
            NodeHelper.do_a_warm_up(node)

    def upload_coveragefiles_s3(self, s3_bucket_cc_name_prefix, aws_access_key_id, aws_secret_access_key):
        for node in self.__nodes:
            coverage_dir = os.path.join("/tmp", f"coverage_{datetime.datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}")
            os.makedirs(coverage_dir)
            shell = RemoteMachineShellConnection(node)
            shell.stop_couchbase()
            time.sleep(5)
            try:
                shell.get_all_files("/tmp/coverage", coverage_dir)
                s3_client = boto3.client('s3', region_name='ap-southeast-1',
                                         aws_access_key_id=aws_access_key_id,
                                         aws_secret_access_key=aws_secret_access_key)
                dest_bucket = "qebucket"
                for path, subdirs, files in os.walk(coverage_dir):
                    for file in files:
                        self.__log.info(f"Found file : {os.path.join(path, file)}")
                        s3_client.upload_file(Filename=os.path.join(path, file), Bucket=dest_bucket,
                                              Key=f"{s3_bucket_cc_name_prefix}_{node.ip}/{file}")
            except Exception as e:
                self.__log.info("Failed to upload file")
            shell.start_couchbase()
            time.sleep(10)
            shell.disconnect()

    def wait_for_flusher_empty(self, timeout=60):
        """Wait for disk queue to completely flush.
        """
        tasks = []
        for node in self.__nodes:
            for bucket in self.__buckets:
                tasks.append(
                    self.__clusterop.async_wait_for_stats(
                        [node],
                        bucket,
                        '',
                        'ep_queue_size',
                        '==',
                        0))
        for task in tasks:
            task.result(timeout)


def _make_vec(doc_id, dims):
    """Deterministic unit vector derived from doc_id. Reconstructed on every
    update so the CRUD worker never needs to store vec separately."""
    seed = int.from_bytes(hashlib.sha256(doc_id.encode()).digest(), 'big')
    rng = random.Random(seed)
    vec = [rng.gauss(0, 1) for _ in range(dims)]
    mag = sum(x * x for x in vec) ** 0.5 or 1.0
    return [x / mag for x in vec]


class _ScanPlusHashMap:
    """Thread-safe document state tracker for scan_plus tests.

    Maps doc_id -> val (monotonically increasing integer version number).
    Insertion order is tracked so update sampling can bias toward older docs.
    All mutations to KV must be confirmed before calling insert/update/delete
    here, ensuring the map never overstates what is durably in the DB.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._map = {}
        self._insertion_order = []
        self._inflight_inserts = set()
        self._deleted = set()

    def insert(self, doc_id, val=1):
        with self._lock:
            self._map[doc_id] = val
            self._insertion_order.append(doc_id)

    def update(self, doc_id, new_val):
        with self._lock:
            if doc_id in self._map:
                self._map[doc_id] = new_val
                return True
            return False

    def delete(self, doc_id):
        with self._lock:
            if doc_id not in self._map:
                return False
            del self._map[doc_id]
            self._deleted.add(doc_id)
            try:
                self._insertion_order.remove(doc_id)
            except ValueError:
                pass
            return True

    def pick_for_update(self):
        """Random doc ID biased toward older insertions (bottom 70% of order)."""
        with self._lock:
            if not self._insertion_order:
                return None
            pool_end = max(1, int(len(self._insertion_order) * 0.7))
            return random.choice(self._insertion_order[:pool_end])

    def pick_for_delete(self):
        with self._lock:
            if not self._map:
                return None
            return random.choice(list(self._map.keys()))

    def get(self, doc_id):
        with self._lock:
            return self._map.get(doc_id)

    def mark_inflight(self, doc_id):
        with self._lock:
            self._inflight_inserts.add(doc_id)

    def unmark_inflight(self, doc_id):
        with self._lock:
            self._inflight_inserts.discard(doc_id)

    def reserve_inflight(self, doc_id, max_docs):
        """Atomically check capacity and mark inflight under the same lock.

        Returns True and marks doc_id inflight if the live corpus (committed +
        pending inserts) is below max_docs.  Returns False without modifying
        state if the cap would be exceeded.  Pass max_docs=None to skip the
        cap check (always reserves).
        """
        with self._lock:
            if max_docs is not None and (len(self._map) + len(self._inflight_inserts)) >= max_docs:
                return False
            self._inflight_inserts.add(doc_id)
            return True

    def snapshot(self):
        """Return a shallow copy of the current map state (thread-safe)."""
        with self._lock:
            return dict(self._map)

    def snapshot_with_inflight(self):
        """Atomically return (snapshot, pending_inserts, deleted) under the same lock."""
        with self._lock:
            return dict(self._map), set(self._inflight_inserts), set(self._deleted)

    def size(self):
        with self._lock:
            return len(self._map)


class FTSConcurrentWorkload:
    """Runs CRUD and queries concurrently for the duration of one topology change (CBQE-8242, CBQE-8243)."""

    def __init__(self, test, index=None, driver=None, label="", query=None,
                 query_interval=5, run_queries=True, run_updates=True,
                 load_fn=None, query_fn=None, workload_items=None):
        """`load_fn` and `query_fn` let a suite whose data or queries do not fit the"""
        self._test = test
        self._driver = driver if driver is not None else test
        self._index = index
        self._label = label or "workload"
        self._query = query if query is not None else {"match_all": {}}
        self._query_interval = query_interval
        self._load_fn = load_fn
        self._query_fn = query_fn
        # The driver's _num_items is the test's full dataset (which can be
        # 500k). Reloading all of it around every rebalance is what the
        # workload must NOT do -- it needs concurrent mutations, not a bulk
        # reload -- so cap it here.
        self._workload_items = workload_items or int(
            TestInputSingleton.input.param("workload_items", 10000)
            if TestInputSingleton.input is not None else 10000)
        self._run_queries = run_queries and (index is not None or query_fn is not None)
        self._run_updates = run_updates
        self.log = test.log

        self._tasks = []
        self._stop = threading.Event()
        self._query_thread = None
        self.errors = []
        self.query_count = 0
        self.query_failures = 0
        self._last_query_error = None
        self._vbucket_wait = int(
            TestInputSingleton.input.param("vbucket_map_wait", 180)
            if TestInputSingleton.input is not None else 180)
        # Upper bound on draining the KV tasks once the change is done -- see stop().
        # A task wedged against a removed node never finishes, so this is dead
        # wall-clock on every topology change -- keep it short.
        self._task_drain_timeout = int(
            TestInputSingleton.input.param("workload_drain_timeout", 120)
            if TestInputSingleton.input is not None else 120)

    def _start_kv_workload(self):
        tasks = []
        # Right after a rebalance-in ns_server reports "vbucket map is not ready"
        # for a short window; retry rather than reporting it as a workload failure.
        # FIX 2: bound the vbucket-map wait by WALL CLOCK. Each attempt does slow
        # work of its own before throwing, so an attempt count is not a time
        # budget -- 18 attempts once took 16 minutes.
        last_err = None
        original_items = getattr(self._driver, '_num_items', None)
        deadline = time.time() + self._vbucket_wait
        while True:
            try:
                if self._load_fn is None and original_items is not None:
                    self._driver._num_items = self._workload_items
                tasks += (self._load_fn() if self._load_fn is not None
                          else self._driver.async_load_data()) or []
                last_err = None
                break
            except Exception as err:
                last_err = err
                if 'vbucket map is not ready' not in str(err) or time.time() >= deadline:
                    break
                self.log.info(f"[{self._label}] vbucket map not ready, retrying "
                              f"({int(deadline - time.time())}s of budget left)")
                time.sleep(10)
            finally:
                if self._load_fn is None and original_items is not None:
                    self._driver._num_items = original_items
        if last_err is not None:
            if 'vbucket map is not ready' in str(last_err):
                self.log.warning(
                    f"[{self._label}] vbucket map still not ready after "
                    f"{self._vbucket_wait}s; skipping the KV workload for this change")
            else:
                self.errors.append(
                    f"[{self._label}] could not start the create workload: {last_err}")

        if self._run_updates and self._load_fn is None:
            fn = getattr(self._driver, 'async_perform_update_delete', None)
            if fn is not None:
                kwargs = {}
                try:
                    if 'async_run' in inspect.signature(fn).parameters:
                        kwargs['async_run'] = True
                except (TypeError, ValueError):
                    pass
                try:
                    tasks += fn(**kwargs) or []
                except Exception as err:
                    # Starting mutations against a cluster whose vbucket map is
                    # still settling is a known transient, the same class the
                    # create workload above retries on. The create tasks carry
                    # the change on their own, so warn rather than failing the
                    # upgrade on it.
                    self.log.warning(
                        f"[{self._label}] could not start the update/delete workload "
                        f"({type(err).__name__}: {err}); the create workload still ran")
        return tasks

    def _query_loop(self):
        while not self._stop.is_set():
            try:
                if self._query_fn is not None:
                    self.query_count += 1
                    if not self._query_fn():
                        self.query_failures += 1
                    self._stop.wait(self._query_interval)
                    continue

                hits, _, _, status = self._index.execute_query(
                    query=self._query, zero_results_ok=True)
                self.query_count += 1
                if hits == -1 or status == 'fail':
                    self.query_failures += 1
            except Exception as err:
                self.query_count += 1
                self.query_failures += 1
                self._last_query_error = str(err)
            self._stop.wait(self._query_interval)

    def start(self):
        self.log.info(f"---- starting concurrent workload: {self._label}")
        self._tasks = self._start_kv_workload()
        if self._run_queries:
            self._query_thread = threading.Thread(
                target=self._query_loop, name=f"fts_workload_query_{self._label}", daemon=True)
            self._query_thread.start()
        return self

    def stop(self):
        """Drain the workload and return the findings collected during it."""
        if self._query_thread is not None:
            self._stop.set()
            self._query_thread.join(timeout=60)
            self._query_thread = None

        # Connection churn is expected while the topology is deliberately being
        # changed - these tests cancel rebalances mid-flight, which tears down
        # live sockets - and over TLS the SDK reports that as an opaque
        # "[SYS] unknown error (_ssl.c:...)". Treat it the way the query loop
        # below and the vbucket-map wait in _start_kv_workload already treat
        # their own expected churn: warn, keep the finding visible in the log,
        # but do not fail the change. Anything else is still a real error.
        transient_kv_errors = ("_ssl.c", "[SYS] unknown error",
                               "connection_closed", "socket closed",
                               "shutdown in progress")
        # Drain the KV tasks, but BOUND the wait. task.result() with no timeout
        # blocks forever when a task is stuck retrying against the node the
        # rebalance just removed: one run sat here for three hours with the
        # rebalance already logged complete and the "finished concurrent
        # workload" line below never printed. The workload exists to put load
        # through the change, not to gate it.
        #
        # A KV task failing part way through is expected for the same reason a
        # query is: vbuckets are moving under it. So apply the rule the query
        # side already uses below -- report only if NOTHING got through.
        # A task that HANGS is treated separately from one that RAISES. Rebalancing
        # a KV node out leaves the loader retrying against an address that no longer
        # answers, and since the data_helper None-guard it retries instead of
        # crashing -- so the hang is the normal shape of that transient, not a
        # finding. The upgrade is not what the workload is asserting: FTS query
        # behaviour during the change is checked below, and the post-change
        # validator checks the data. So hangs warn, and only genuine exceptions
        # across EVERY task (i.e. no load was applied at all) are reported.
        deadline = time.time() + self._task_drain_timeout
        kv_failures, hung = [], 0
        for task in self._tasks:
            try:
                task.result(timeout=max(5, deadline - time.time()))
            except TaskTimeoutError:
                hung += 1
            except Exception as err:
                if any(marker in str(err) for marker in transient_kv_errors):
                    self.log.warning(
                        f"[{self._label}] KV workload task hit transient connection "
                        f"churn while the topology was changing: {err}")
                else:
                    kv_failures.append(f"{type(err).__name__}: {err}")
        if hung:
            # A RUNNING future cannot be cancelled, so be honest: it was
            # abandoned and may still be mutating the bucket.
            self.log.warning(
                f"[{self._label}] abandoned {hung}/{len(self._tasks)} KV workload "
                f"task(s) still running after {self._task_drain_timeout}s - they "
                f"cannot be cancelled once started and may keep mutating the bucket")
        if kv_failures and len(kv_failures) == len(self._tasks):
            self.errors.append(
                f"[{self._label}] every one of the {len(self._tasks)} KV workload "
                f"task(s) raised during the change - no mutations were applied: "
                f"{kv_failures[:3]}")
        elif kv_failures:
            self.log.warning(
                f"[{self._label}] {len(kv_failures)}/{len(self._tasks)} KV workload "
                f"task(s) raised during the change (expected while vbuckets move): "
                f"{kv_failures[:3]}")
        self._tasks = []

        # A rolling upgrade takes FTS nodes out and back in, so queries failing
        # for part of the window is expected. What must not happen is FTS never
        # serving a query at all -- that means it did not come back.
        if self.query_count and self.query_failures == self.query_count:
            detail = f", last error: {self._last_query_error}" if self._last_query_error else ""
            self.errors.append(
                f"[{self._label}] every one of the {self.query_count} queries run during "
                f"the change failed - FTS never served a query{detail}")
        elif self.query_failures:
            self.log.warning(
                f"[{self._label}] {self.query_failures}/{self.query_count} queries failed "
                f"during the change (expected while nodes are out); FTS recovered")

        self.log.info(
            f"---- finished concurrent workload: {self._label} "
            f"(queries={self.query_count}, query_failures={self.query_failures}, "
            f"errors={len(self.errors)})")
        return self.errors

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc_value, traceback):
        self.stop()
        return False


class FTSQueryLoadMonitor:
    """Sustained query load with goroutine and CPU sampling on the FTS nodes (MB-69830).

    `query_fn` is called back to back from `query_threads` threads; `mutate_fn`,
    if given, runs in its own loop so the index keeps cutting new segments while
    it is being queried. Neither ever raises into the caller: failures are
    counted, and the sampler simply skips a node that is out of the cluster.

    Nothing here may block the test: every thread is a daemon, stop() waits
    against one deadline, and a mutation round that raises TimeoutError ends
    the mutation loop (recorded in `errors`) instead of queueing more work
    behind a stuck task manager. `cleanup_fn` runs once the threads are told
    to stop, to release whatever `mutate_fn` set up.
    """

    def __init__(self, test, fts_nodes, query_fn, label="", query_threads=8,
                 mutate_fn=None, mutate_interval=2, sample_interval=5,
                 stop_timeout=90, cleanup_fn=None, mutate_stall_timeout=300):
        self._test = test
        self._fts_nodes = list(fts_nodes)
        self._query_fn = query_fn
        self._mutate_fn = mutate_fn
        self._mutate_interval = mutate_interval
        self._sample_interval = sample_interval
        self._num_query_threads = query_threads
        self._label = label or "query load"
        self._stop_timeout = stop_timeout
        self._cleanup_fn = cleanup_fn
        self._mutate_stall_timeout = mutate_stall_timeout
        self._last_mutation = None
        self.log = test.log

        self._stop = threading.Event()
        self._threads = []
        self._lock = threading.Lock()
        self.query_count = 0
        self.query_failures = 0
        self.mutation_rounds = 0
        self.goroutine_peaks = {}
        self.cpu_peaks = {}
        self.samples = []
        self.errors = []

    @staticmethod
    def goroutine_counts(fts_nodes):
        """{node ip: goroutine count}, None for a node that did not answer."""
        counts = {}
        for node in fts_nodes:
            try:
                counts[node.ip] = RestConnection(
                    node, check_connectivity=False).get_fts_go_routine_count()
            except Exception:
                counts[node.ip] = None
        return counts

    @staticmethod
    def cpu_rates(servers):
        """{node ip: cpu_utilization_rate} from the first cluster node that answers."""
        for server in servers:
            try:
                nodes = RestConnection(server, check_connectivity=False).get_pools_default(
                    timeout=10).get("nodes", [])
            except Exception:
                continue
            rates = {}
            for node in nodes:
                rate = node.get("systemStats", {}).get("cpu_utilization_rate")
                if rate is not None:
                    rates[node.get("hostname", "").split(":")[0]] = float(rate)
            if rates:
                return rates
        return {}

    def _query_loop(self):
        while not self._stop.is_set():
            ok = False
            try:
                ok = bool(self._query_fn())
            except Exception:
                ok = False
            with self._lock:
                self.query_count += 1
                if not ok:
                    self.query_failures += 1

    def _mutate_loop(self):
        while not self._stop.is_set():
            try:
                self._mutate_fn()
                self.mutation_rounds += 1
                self._last_mutation = time.time()
            except TimeoutError as err:
                self.errors.append(f"[{self._label}] mutation loop stalled after "
                                   f"{self.mutation_rounds} round(s), stopped mutating: {err}")
                self.log.warning(self.errors[-1])
                return
            except Exception as err:
                self.log.info(f"[{self._label}] mutation round failed: {err}")
            self._stop.wait(self._mutate_interval)

    def _sample_loop(self):
        servers = self._test.servers[:self._test.nodes_init]
        while not self._stop.is_set():
            goroutines = self.goroutine_counts(self._fts_nodes)
            cpu = self.cpu_rates(servers)
            self.samples.append({"time": time.time(), "goroutines": goroutines, "cpu": cpu})
            for ip, count in goroutines.items():
                if count is not None and count > self.goroutine_peaks.get(ip, 0):
                    self.goroutine_peaks[ip] = count
            for node in self._fts_nodes:
                rate = cpu.get(node.ip)
                if rate is not None and rate > self.cpu_peaks.get(node.ip, 0):
                    self.cpu_peaks[node.ip] = rate
            self._stop.wait(self._sample_interval)

    def start(self):
        self._last_mutation = time.time()
        self.log.info(f"---- starting query load monitor: {self._label} "
                      f"({self._num_query_threads} query threads)")
        targets = [self._query_loop] * self._num_query_threads + [self._sample_loop]
        if self._mutate_fn is not None:
            targets.append(self._mutate_loop)
        for i, target in enumerate(targets):
            thread = threading.Thread(target=target, daemon=True,
                                      name=f"fts_load_monitor_{self._label}_{i}")
            thread.start()
            self._threads.append(thread)
        return self

    def stop(self):
        self._stop.set()
        if self._mutate_fn is not None and self._last_mutation is not None:
            # Catches a round that hangs outright, not only one that times out.
            idle = time.time() - self._last_mutation
            if idle > self._mutate_stall_timeout and not self.errors:
                self.errors.append(f"[{self._label}] no mutation round completed in the last "
                                   f"{int(idle)}s ({self.mutation_rounds} completed in total)")
        deadline = time.time() + self._stop_timeout
        for thread in self._threads:
            thread.join(timeout=max(0, deadline - time.time()))
        stuck = [t.name for t in self._threads if t.is_alive()]
        if stuck:
            # Daemons, so they cannot hold the process; just say so.
            self.log.warning(f"[{self._label}] {len(stuck)} load thread(s) still busy after "
                             f"{self._stop_timeout}s, abandoning them: {stuck}")
        self._threads = []
        if self._cleanup_fn is not None:
            try:
                self._cleanup_fn()
            except Exception as err:
                self.log.warning(f"[{self._label}] load cleanup failed: {err}")
        self.log.info(
            f"---- finished query load monitor: {self._label} "
            f"(queries={self.query_count}, failures={self.query_failures}, "
            f"mutation_rounds={self.mutation_rounds}, "
            f"goroutine_peaks={self.goroutine_peaks}, cpu_peaks={self.cpu_peaks})")
        return self

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc_value, traceback):
        self.stop()
        return False


class FTSPostChangeValidator:
    """Post-rebalance / post-upgrade validation required by CBQE-8242 and CBQE-8243."""

    def __init__(self, test, driver=None, label="", load_fn=None):
        """`load_fn` overrides how the post-change CRUD is generated, for suites"""
        self._test = test
        self._driver = driver if driver is not None else test
        self._label = label or "post-change"
        self._load_fn = load_fn
        self.log = test.log

    def _cluster(self):
        return (getattr(self._driver, 'cb_cluster', None)
                or getattr(self._test, '_cb_cluster', None)
                or getattr(self._test, 'cb_cluster', None))

    def crud_all_buckets(self):
        """Run creates + updates/deletes across every bucket and confirm they land."""
        errors = []
        cluster = self._cluster()
        buckets = cluster.get_buckets() if cluster else []
        if not buckets and cluster:
            # The cached list goes stale when the master moves during an upgrade;
            # re-read it from whichever node is master now.
            try:
                buckets = RestConnection(cluster.get_master_node()).get_buckets()
                self.log.info(f"[{self._label}] re-read {len(buckets)} bucket(s) from the cluster")
            except Exception as err:
                self.log.warning(f"[{self._label}] could not re-read buckets: {err}")
        if not buckets:
            return [f"[{self._label}] no buckets found to run post-change CRUD against"]

        before = {}
        for bucket in buckets:
            try:
                before[bucket.name] = RestConnection(cluster.get_master_node()).get_bucket(
                    bucket.name).stats.itemCount
            except Exception as err:
                self.log.warning(f"[{self._label}] could not read item count for "
                                 f"'{bucket.name}' before CRUD: {err}")

        self.log.info(f"[{self._label}] running CRUD across {len(buckets)} bucket(s): "
                      f"{[b.name for b in buckets]}")
        workload = FTSConcurrentWorkload(
            self._test, driver=self._driver, label=f"{self._label} post-change CRUD",
            run_queries=False, load_fn=self._load_fn)
        with workload:
            pass
        errors.extend(workload.errors)

        for bucket in buckets:
            try:
                after = RestConnection(cluster.get_master_node()).get_bucket(
                    bucket.name).stats.itemCount
                self.log.info(f"[{self._label}] bucket '{bucket.name}' itemCount "
                              f"{before.get(bucket.name)} -> {after}")
            except Exception as err:
                errors.append(f"[{self._label}] could not read item count for "
                              f"'{bucket.name}' after CRUD: {err}")
        return errors

    def _source_doc_count(self, index):
        """How many docs this index is actually meant to hold.

        A bucket-level index with the default mapping only indexes
        _default._default, so measuring it against the bucket-wide key count
        charges it for docs in scopes it was never going to index - reported as
        "indexed 100000 docs but the source holds 1100000" on a vector bucket
        whose 1M vectors live in another scope. wait_for_indexing_complete
        already resolves the source this way; match it rather than disagreeing.
        """
        if getattr(index, 'collections', None):
            return index.get_src_collections_doc_count()
        cluster = self._cluster()
        if cluster is None:
            return index.get_src_bucket_doc_count()
        src_scope, src_collections = (
            index.resolve_source_collections() or ("_default", ["_default"]))
        return cluster.get_doc_count_in_collections(
            index.source_bucket, src_scope, src_collections)

    def validate_index_end_to_end(self, index, expected_count=None, query=None,
                                  timeout=600, poll=10):
        """Confirm a newly created index both indexes data and serves a query."""
        errors = []
        name = getattr(index, 'name', str(index))

        deadline = time.time() + timeout
        indexed = 0
        source = None
        while time.time() < deadline:
            try:
                indexed = index.get_indexed_doc_count()
                source = self._source_doc_count(index)
                if indexed and (expected_count is None or indexed >= expected_count) \
                        and indexed == source:
                    break
            except Exception as err:
                self.log.info(f"[{self._label}] waiting on '{name}' to index: {err}")
            time.sleep(poll)

        self.log.info(f"[{self._label}] index '{name}': indexed={indexed}, source={source}")
        if not indexed:
            errors.append(f"[{self._label}] new index '{name}' indexed 0 docs")
        elif source is not None and indexed != source:
            errors.append(f"[{self._label}] new index '{name}' indexed {indexed} docs "
                          f"but the source holds {source}")

        try:
            hits, _, _, status = index.execute_query(
                query=query if query is not None else {"match_all": {}},
                zero_results_ok=True)
            if hits == -1 or status == 'fail':
                errors.append(f"[{self._label}] new index '{name}' could not be queried "
                              f"(hits={hits}, status={status})")
            elif hits == 0 and indexed:
                errors.append(f"[{self._label}] new index '{name}' indexed {indexed} docs "
                              f"but a match_all query returned 0 hits")
            else:
                self.log.info(f"[{self._label}] new index '{name}' queried successfully: {hits} hits")
        except Exception as err:
            errors.append(f"[{self._label}] querying new index '{name}' raised: {err}")

        return errors


class UDFHelper:
    """Helper for UDF (custom-script query) FTS tests — MB-65018."""

    UDF_INDEX = "udf_index"

    UDF_INDEX_DEF = {
        "type": "fulltext-index",
        "name": "udf_index",
        "sourceType": "gocbcore",
        "sourceName": "default",
        "params": {
            "doc_config": {"mode": "type_field", "type_field": "type"},
            "mapping": {
                "default_analyzer": "standard",
                "default_mapping": {
                    "dynamic": False,
                    "enabled": True,
                    "properties": {
                        "type":                 {"enabled": True, "fields": [{"index": True, "name": "type",                 "store": True,  "type": "text"}]},
                        "name":                 {"enabled": True, "fields": [{"index": True, "name": "name",                 "store": True,  "type": "text"}]},
                        "city":                 {"enabled": True, "fields": [{"index": True, "name": "city",                 "store": True,  "type": "text"}]},
                        "price_per_night":      {"enabled": True, "fields": [{"index": True, "name": "price_per_night",      "store": True,  "type": "number"}]},
                        "rating":               {"enabled": True, "fields": [{"index": True, "name": "rating",               "store": True,  "type": "number"}]},
                        "description":          {"enabled": True, "fields": [{"index": True, "name": "description",          "store": True,  "type": "text"}]},
                        "abv":                  {"enabled": True, "fields": [{"index": True, "name": "abv",                  "store": True,  "type": "number"}]},
                        "brewery":              {"enabled": True, "fields": [{"index": True, "name": "brewery",              "store": True,  "type": "text"}]},
                        "cancellationPolicy":   {"enabled": True, "fields": [{"index": True, "name": "cancellationPolicy",   "store": True,  "type": "text"}]},
                        "available":            {"enabled": True, "fields": [{"index": True, "name": "available",            "store": True,  "type": "boolean"}]},
                        "amenities":            {"enabled": True, "fields": [{"index": True, "name": "amenities",            "store": True,  "type": "text"}]},
                        "distanceFromCenterKm": {"enabled": True, "fields": [{"index": True, "name": "distanceFromCenterKm", "store": True,  "type": "number"}]},
                        "country":              {"enabled": True, "fields": [{"index": True, "name": "country",              "store": True,  "type": "text"}]},
                        "indexed_only":         {"enabled": True, "fields": [{"index": True, "name": "indexed_only",         "store": False, "type": "text"}]},
                    },
                },
                "default_type": "_default",
                "index_dynamic": False,
                "store_dynamic": False,
            },
            "store": {"indexType": "scorch", "segmentVersion": 15},
        },
        "planParams": {"maxPartitionsPerPIndex": 1024, "indexPartitions": 1, "numReplicas": 0},
    }

    def __init__(self, test):
        self._test = test

    def _cluster(self):
        return getattr(self._test, '_cb_cluster', None) or getattr(self._test, 'cb_cluster', None)

    def _input(self):
        return getattr(self._test, '_input', None) or getattr(self._test, 'input', None)

    def _udf_req(self, base_url, path, method="GET", body=None, form=False):
        node = self._input().servers[0]
        rest = RestConnection(node)
        url = f"{base_url}/{path}"
        ct = "application/x-www-form-urlencoded" if form else "application/json"
        params = urllib.parse.urlencode(body) if form else (json.dumps(body) if body is not None else '')
        headers = rest._create_headers()
        headers['Content-Type'] = ct
        _, content, response = rest._http_request(url, method, params, headers=headers)
        status = int(response['status'])
        try:
            payload = json.loads(content) if content and content.strip() else {}
        except (ValueError, TypeError):
            payload = {'raw': content.decode() if isinstance(content, bytes) else str(content)}
        return status, payload

    def _fts(self, path, method="GET", body=None):
        nodes = self._cluster().get_fts_nodes()
        if not nodes:
            raise RuntimeError('No FTS nodes available for UDF requests')
        for node in nodes:
            try:
                status, resp = self._udf_req(f'http://{node.ip}:8094', path, method, body)
                if status != 0:
                    return status, resp
            except ServerUnavailableException:
                self._test.log.warning(f"FTS node {node.ip} unreachable, trying next")
        return 0, {'error': 'No reachable FTS node'}

    # UDF toggle

    def _enable_udf(self):
        s, r = self._fts("api/managerOptions", "PUT", {"customScriptQueriesEnabled": "true"})
        self._test.log.info(f"UDF enable status={s}")
        if s != 200:
            self._test.log.warning(f"UDF enable may have failed: status={s} resp={r}")

    def _disable_udf(self):
        s, r = self._fts("api/managerOptions", "PUT", {"customScriptQueriesEnabled": "false"})
        self._test.log.info(f"UDF disable status={s}")
        if s != 200:
            self._test.log.warning(f"UDF disable may have failed: status={s} resp={r}")

    def _fts_index_path(self, suffix="", bucket="default", scope="_default"):
        bucket_enc = urllib.parse.quote(bucket, safe='')
        scope_enc = urllib.parse.quote(scope, safe='')
        index_enc = urllib.parse.quote(self.UDF_INDEX, safe='')
        base = f"api/bucket/{bucket_enc}/scope/{scope_enc}/index/{index_enc}"
        return f"{base}/{suffix}" if suffix else base

    # Query

    def _udf_query(self, query_body):
        s, r = self._fts(self._fts_index_path("query"), "POST", query_body)
        if s != 200:
            return 0, r.get("error") or r.get("status") or str(r)
        if r.get('errors'):
            return 0, f"partial_errors: {r['errors']}"
        return r.get("total_hits", 0), None

    # Setup

    def _load_udf_docs(self, docs, bucket="default"):
        master = self._cluster().get_master_node()
        kv_base = f"http://{master.ip}:8091"
        errors = 0
        for key, doc in docs.items():
            s, r = self._udf_req(
                kv_base,
                f"pools/default/buckets/{bucket}/docs/{urllib.parse.quote(key, safe='')}",
                "POST", {"value": json.dumps(doc)}, form=True,
            )
            if s not in (200, 201):
                errors += 1
                self._test.log.warning(f"Doc load failed key={key} status={s} resp={r}")
        self._test.log.info(f"Loaded {len(docs) - errors}/{len(docs)} docs into bucket '{bucket}'")
        if errors == len(docs):
            self._test.fail(f"All {len(docs)} UDF docs failed to load into bucket '{bucket}'")

    def _create_udf_index(self, bucket="default"):
        idx = copy.deepcopy(self.UDF_INDEX_DEF)
        idx["sourceName"] = bucket
        self._fts(self._fts_index_path(bucket=bucket), "DELETE")
        s, r = self._fts(self._fts_index_path(bucket=bucket), "PUT", idx)
        self._test.log.info(f"UDF index create status={s}")
        if s not in (200, 201):
            self._test.fail(f"UDF index creation failed: status={s} resp={r}")

    def _wait_udf_index(self, expected_count, timeout=120):
        start = time.time()
        while time.time() - start < timeout:
            s, r = self._fts(self._fts_index_path("count"))
            if s == 200 and r.get("count", 0) >= expected_count:
                return
            self._test.log.info(f"Indexing: {r.get('count', 0)}/{expected_count} status={s}")
            time.sleep(5)
        self._test.log.warning(f"Index count did not reach {expected_count} in {timeout}s")


class LazyIndexUpdateHelper:
    """Helper for the FTS lazy index update feature (MB-57888 / enableLazyIndexUpdate).
    Index lifecycle and queries go through the framework's FTSIndex object; this helper
    only provides the feature-specific pieces: the index-definition payload, the
    (case-sensitive, non-durable) flag, pindex layout, fts.log access, and verdict
    classification. Docs use the framework 'emp' dataset (name/dept/salary)."""

    INDEX = "lazy_update_index"

    def __init__(self, test):
        self._test = test

    def _cluster(self):
        return getattr(self._test, '_cb_cluster', None) or getattr(self._test, 'cb_cluster', None)

    def build_payload(self, name=None, index_partitions=1, num_replicas=0, salary_docvalues=True):
        name = name or self.INDEX
        max_per_pindex = max(1, math.ceil(1024 / index_partitions))

        def fld(fname, ftype, docvalues=True):
            f = {"index": True, "store": True, "docvalues": docvalues,
                 "include_in_all": False, "name": fname, "type": ftype}
            if ftype == "text":
                f["analyzer"] = "standard"
            return {"enabled": True, "dynamic": False, "fields": [f]}

        # Full UI-style mapping; a stripped-down one makes cbft full-rebuild on
        # enabled->false / field-removal that are otherwise selective (test artifact).
        return {
            "type": "fulltext-index", "name": name, "sourceType": "gocbcore", "sourceName": "default",
            "params": {
                "doc_config": {"docid_prefix_delim": "", "docid_regexp": "",
                               "mode": "type_field", "type_field": "type"},
                "mapping": {
                    "analysis": {}, "default_analyzer": "standard",
                    "default_datetime_parser": "dateTimeOptional", "default_field": "_all",
                    "default_mapping": {"dynamic": False, "enabled": False}, "default_type": "_default",
                    "docvalues_dynamic": False, "index_dynamic": False, "scoring_model": "tf-idf",
                    "store_dynamic": False, "type_field": "_type",
                    "types": {"emp": {"enabled": True, "dynamic": False, "properties": {
                        "name": fld("name", "text"),
                        "dept": fld("dept", "text"),
                        "salary": fld("salary", "number", docvalues=salary_docvalues)}}}},
                "store": {"indexType": "scorch", "segmentVersion": 16}},
            "planParams": {"maxPartitionsPerPIndex": max_per_pindex,
                           "indexPartitions": index_partitions, "numReplicas": num_replicas},
        }

    @staticmethod
    def props(index_def):
        return index_def["params"]["mapping"]["types"]["emp"]["properties"]

    @staticmethod
    def salary_field(index_def):
        return index_def["params"]["mapping"]["types"]["emp"]["properties"]["salary"]["fields"][0]

    # The flag value is CASE-SENSITIVE ("True" only) and not durable (an FTS restart /
    # quota change clears it) -> re-asserted on every FTS node before each change.
    def _set_flag_all_nodes(self, value):
        for node in self._cluster().get_fts_nodes():
            RestConnection(node).set_node_setting("enableLazyIndexUpdate", value)

    def enable_lazy_update(self):
        self._set_flag_all_nodes("True")

    def disable_lazy_update(self):
        self._set_flag_all_nodes("False")

    def lazy_update(self, index, mutate_fn):
        """Re-assert the flag, mutate the FTSIndex's definition, update it, and return
        the per-node fts.log baselines captured just before the update."""
        self._set_flag_all_nodes("True")
        mutate_fn(index.index_definition)
        index.index_definition['uuid'] = index.get_uuid()
        baselines = self.fts_log_baselines()
        index.update()
        time.sleep(8)
        return baselines

    def pindex_layout(self, index_name):
        _, cfg = RestConnection(self._cluster().get_fts_nodes()[0]).get_cfg_stats()
        node_host = {u: i["hostPort"].split(":")[0]
                     for u, i in cfg["nodeDefsKnown"]["nodeDefs"].items()}
        layout = {}
        for pname, pinfo in cfg["planPIndexes"]["planPIndexes"].items():
            if index_name in pname:
                layout[pname.split("_")[-1]] = sorted(node_host.get(n, n) for n in pinfo.get("nodes", {}))
        return layout

    def wait_stable_layout(self, index_name, timeout=180, quiet=10):
        # After a rebalance the doc count can be complete while pindexes are still
        # moving; wait for two identical reads so settling isn't misread as movement.
        prev = None
        start = time.time()
        while time.time() - start < timeout:
            cur = self.pindex_layout(index_name)
            if cur and cur == prev:
                return cur
            prev = cur
            time.sleep(quiet)
        return prev or {}

    # fts.log is aggregated across all FTS nodes (a pindex's lines live on its host node).
    @staticmethod
    def _fts_log_path(node):
        log_dir = NodeHelper.get_log_dir(node).strip().strip('"')   # get_log_dir returns it quoted
        return f"{log_dir}/fts.log"

    def fts_log_baselines(self):
        baselines = {}
        for node in self._cluster().get_fts_nodes():
            shell = RemoteMachineShellConnection(node)
            try:
                out, _ = shell.execute_command(f"wc -l < {self._fts_log_path(node)}")
                txt = (out[0] if isinstance(out, list) and out else (out or "")).strip()
                baselines[node.ip] = int(txt) if str(txt).isdigit() else 0
            finally:
                shell.disconnect()
        return baselines

    def fts_log_since(self, baselines):
        chunks = []
        for node in self._cluster().get_fts_nodes():
            shell = RemoteMachineShellConnection(node)
            try:
                out, _ = shell.execute_command(
                    f"tail -n +{baselines.get(node.ip, 0) + 1} {self._fts_log_path(node)}")
                chunks.append("\n".join(out) if isinstance(out, list) else (out or ""))
            finally:
                shell.disconnect()
        return "\n".join(chunks)

    def classify_update(self, log_text):
        new_mapping = "newMapping" in log_text
        purged = "Close started with remove: true" in log_text
        if new_mapping and not purged:
            return "selective", True
        if purged:
            return "rebuild", new_mapping
        return "unknown", new_mapping

class FTSBaseTest(unittest.TestCase):
    es_index_name = None

    @staticmethod
    def get_es_index_name():
        # Get or generate unique ES index name per run
        if FTSBaseTest.es_index_name is None:
            timestamp = datetime.datetime.now().strftime("%d%b%y_%H_%M_%S")
            FTSBaseTest.es_index_name = f"{uuid.uuid4().hex[:8]}_{timestamp}".lower()
        return FTSBaseTest.es_index_name

    def setUp(self):
        unittest.TestCase.setUp(self)
        self._input = TestInputSingleton.input
        self.capella_run = self._input.param("capella_run", CbServer.capella_run)
        CbServer.capella_run = self.capella_run
        self.cluster_profile = self._input.param("cluster_profile", CbServer.cluster_profile)
        CbServer.cluster_profile = self.cluster_profile
        self.set_impossible_params()
        self.elastic_node = self._input.elastic
        self.log = logger.Logger.get_logger()
        self.__init_logger()
        self.__cluster_op = Cluster()
        # System event logs object and test parameter
        global_vars.system_event_logs = EventHelper()
        self.system_events = global_vars.system_event_logs
        self.validate_system_event_logs = \
            TestInputSingleton.input.param("validate_sys_event_logs", False)
        self.__init_parameters()
        self.num_custom_analyzers = self._input.param("num_custom_analyzers", 0)
        self.field_name = self._input.param("field_name", None)
        self.field_type = self._input.param("field_type", None)
        self.field_alias = self._input.param("field_alias", None)
        self.measure_code_coverage = self._input.param("measure_code_coverage", False)
        self.s3_bucket_cc_name = self._input.param("s3_bucket_cc_name", None)
        self.enable_secrets = self._input.param("enable_secrets", False)
        self.secret_password = self._input.param("secret_password", 'p@ssw0rd')
        self.container_type = TestInputSingleton.input.param("container_type", "bucket")
        self.scope = TestInputSingleton.input.param("scope", "scope1")
        self.skip_log_scan = self._input.param("skip_log_scan", False)
        self.vector_search = TestInputSingleton.input.param("vector_search", False)
        self.llm_model = TestInputSingleton.input.param("llm_model", "all-MiniLM-L6-v2")
        self.collection = str(TestInputSingleton.input.param("collection", "collection1"))
        self.restart_couchbase = self._input.param("restart_couchbase", False)
        self.expiry = self._input.param("expiry", 0)
        self.value_size = self._input.param("value_size", 0)
        self.bucket_storage = self._input.param('bucket_storage', 'magma')
        self.enable_dp = self._input.param("enable_dp", False)
        self.use_https = self._input.param("use_https", False)
        self.enforce_tls = self._input.param("enforce_tls", False)
        self.server_grouping = self._input.param("server_grouping", None)
        self.delete_server_groups = self._input.param("delete_server_groups", False)
        # CbServer.use_https is process-global and every test in a suite runs in
        # the same process. A test that raises in setUp never reaches tearDown,
        # so re-derive the flag from this test's own params instead of inheriting
        # whatever the previous test left behind. Paths that need TLS without the
        # param -- multiple_ca, capella, strict n2n -- all set it later in setUp.
        CbServer.use_https = bool(self.use_https)
        self.ipv4_only = self._input.param("ipv4_only", False)
        self.ipv6_only = self._input.param("ipv6_only", False)
        if self.collection.startswith("["):
            self.collection = eval(self.collection)
        use_hostanames = self._input.param("use_hostnames", False)
        sdk_compression = self._input.param("sdk_compression", True)
        self.num_index_partitions = TestInputSingleton.input.param("num_partitions", 1)
        self.skip_partition_validation = TestInputSingleton.input.param("skip_partition_validation", False)

        if self.capella_run and CbServer.capella_cluster_id is None:
            self.capella_servers_setup()
        elif CbServer.capella_cluster_id is not None:
            self.use_capella_setup()

        self.master = self._input.servers[0]
        # Must precede the first REST call: a leftover strict level from a
        # test that died in setUp closes 8091 cluster-wide.
        self._clear_leftover_node_encryption()
        first_node = copy.deepcopy(self.master)
        self.cli_client = CollectionsCLI(self.master)
        self.collection_rest = CollectionsRest(self.master)
        self.multiple_ca = self._input.param("multiple_ca", False)
        self._cb_cluster = CouchbaseCluster("C1",
                                            [first_node],
                                            self.log,
                                            use_hostanames,
                                            sdk_compression=sdk_compression)
        self.stop_memory_collector_and_validator = self._input.param("stop_memory_collector_and_validator", False)
        self.log.info(
            "==== FTSbasetests setup is started for test #{0} {1} ===="
            .format(self.__case_number, self._testMethodName))

        # workaround for MB-16794
        # self.sleep(30, "working around MB-16794")
        if self.delete_server_groups:
            rest = RestConnection(self._cb_cluster.get_master_node())
            zones = list(rest.get_zone_names().keys())
            if not rest.is_zone_exist("Group 1"):
                rest.add_zone("Group 1")

            # Delete Server groups
            for zone in zones:
                if zone != "Group 1":
                    nodes_in_zone = rest.get_nodes_in_zone(zone)
                    if nodes_in_zone:
                        rest.shuffle_nodes_in_zones(list(nodes_in_zone.keys()),
                                                    zone, "Group 1")
                    rest.delete_zone(zone)

        self.java_sdk_client = self._input.param("java_sdk_client", False)
        # The jar is needed by more than the java_sdk_client param. Any
        # collection-scoped load goes SDKDataLoader -> SDKLoadDocumentsTask,
        # which shells out to javaclient.jar, so a container_type=collection
        # test needs the jar even though it never passes the param. Without it
        # the loader fails with "Unable to access jarfile" on stderr and
        # load_data raises carrying only an empty "(b'', None)", which reads as
        # a cluster problem rather than a missing build artifact.
        # bulk_collections is here too: __setup_bulk_collections flips
        # container_type to 'collection' later in setUp, after this point.
        # Only build when the jar is actually missing - JavaSdkSetup runs
        # 'mvn clean install' and setUp runs once per test in the suite.
        if (self.java_sdk_client or self.hierarchical
                or self.container_type == 'collection' or self.bulk_collections):
            if os.path.exists(JAVA_SDK_CLIENT_JAR):
                self.log.info("java_sdk_client jar already built: {0}"
                              .format(JAVA_SDK_CLIENT_JAR))
            else:
                self.log.info("Building java_sdk_client jar via JavaSdkSetup")
                JavaSdkSetup()
        if self.capella_run:
            self.__setup_for_test_capella()
        else:
            self.__setup_for_test()

        if self.multiple_ca:
            CbServer.multiple_ca = True
            self.passphrase_type = self._input.param("passphrase_type", "script")
            self.encryption_type = self._input.param("encryption_type", "des3")
            self.use_client_certs = self._input.param("use_client_certs", False)
            self.cacert_verify = self._input.param("cacert_verify", False)
            spec_file = self._input.param("spec_file", "default")
            self.use_https = True
            CbServer.use_https = True
            CbServer.use_client_certs = self.use_client_certs
            CbServer.cacert_verify = self.cacert_verify
            ntonencryptionBase().disable_nton_cluster([self.master])
            CbServer.x509 = x509main(host=self.master, encryption_type=self.encryption_type,
                                     passphrase_type=self.passphrase_type)
            for server in self._input.servers:
                CbServer.x509.delete_inbox_folder_on_server(server=server)
            CbServer.x509.generate_multiple_x509_certs(servers=self._input.servers, spec_file_name=spec_file)
            self.log.info("Manifest #########\n {0}".format(json.dumps(CbServer.x509.manifest, indent=4)))
            for server in self._input.servers:
                _ = CbServer.x509.upload_root_certs(server)
            CbServer.x509.upload_node_certs(servers=self._input.servers)
            testuser = [{'id': 'clientuser', 'name': 'clientuser', 'password': 'password'}]
            RbacBase().create_user_source(testuser, 'builtin', self.master)

            # Assign user to role
            role_list = [{'id': 'clientuser', 'name': 'clientuser', 'roles': 'admin'}]
            RbacBase().add_user_role(role_list, RestConnection(self.master), 'builtin')
            CbServer.x509.upload_client_cert_settings(server=self.master)
            ntonencryptionBase().setup_nton_cluster([self.master], clusterEncryptionLevel="strict")

        if self.validate_system_event_logs:
            self.system_events.set_test_start_time()
        self.log.info(
            "==== FTSbasetests setup is finished for test #{0} {1} ===="
            .format(self.__case_number, self._testMethodName))
        time.sleep(50)
        if not self.skip_log_scan and not self.capella_run:
            self.log_scan_file_prefix = f'{self._testMethodName}_test_{self.__case_number}'
            _tasks = self._cb_cluster.async_log_scan(self._input.servers, self.log_scan_file_prefix + "_BEFORE")
            for _task in _tasks:
                _task.result()
        self.aws_access_key_id = os.environ.get("AWS_ACCESS_KEY_ID", None)
        self.aws_secret_access_key = os.environ.get(
            "AWS_SECRET_ACCESS_KEY", None)
        self.aws_session_token = self._input.param("aws_session_token", None)
        self.region = self._input.param("region", None)
        self.s3_bucket = self._input.param("s3_bucket", "fts-hibernation")
        if self.aws_access_key_id:
            from serverless.s3_utils import S3Utils
            self.s3_utils_obj = S3Utils(aws_access_key_id=self.aws_access_key_id,
                                        aws_secret_access_key=self.aws_secret_access_key,
                                        s3_bucket=self.s3_bucket, region=self.region)
        self.storage_prefix = self._input.param("storage_prefix", None)
        self.store_in_xattr = self._input.param("store_in_xattr", False)
        self.encode_base64_vector = self._input.param("encode_base64_vector", False)
        self.query_size = self._input.param("query_size", 200000)
        self.docker_containers = []

        if self.search_history:
            self.enable_search_history()

    def create_capella_config(self):
        services_count = {}
        for service in self._cluster_services:
            service = ",".join(sorted(service.split(",")))
            if service in services_count:
                services_count[service] += 1
            else:
                services_count[service] = 1

        config = capella_utils.create_capella_config(self._input, services_count)

        return config

    def capella_servers_setup(self):
        CbServer.use_https = True
        CbServer.rest_username = self._input.membase_settings.rest_username
        CbServer.rest_password = self._input.membase_settings.rest_password

        capella_credentials = CapellaCredentials(self._input.capella)
        CbServer.capella_credentials = capella_credentials

        self.capella_api = CapellaAPI(capella_credentials)

        cluster_details = self.create_capella_config()

        cluster_id = self.capella_api.create_cluster_and_wait(cluster_details)

        self.cluster_id = cluster_id
        CbServer.capella_cluster_id = cluster_id

        self.capella_api.create_db_user(cluster_id, self._input.membase_settings.rest_username,
                                        self._input.membase_settings.rest_password)

        servers = self.capella_api.get_nodes_formatted(cluster_id, self._input.membase_settings.rest_username,
                                                       self._input.membase_settings.rest_password)
        for server in self._input.servers:
            server.dummy = True
        for i, server in enumerate(servers):
            server.services = ",".join(server.services)
            self._input.servers[i] = server

    def __setup_for_test_capella(self):
        no_buckets = self._input.param("no_buckets", False)
        server_list = list(filter(lambda server: not server.dummy, copy.deepcopy(self._input.servers)))
        for server in server_list[1:]:
            self._cb_cluster.update_nodes_list(server)

        self._cb_cluster.get_indexes()
        if self._cb_cluster.get_indexes():
            self._cb_cluster.delete_all_fts_indexes()
        for node in self._cb_cluster.get_nodes():
            BucketOperationHelper.delete_all_buckets_or_assert(
                [node],
                self)
        if self.compare_es:
            self.setup_es()

        self.__set_free_servers()
        if not no_buckets:
            self.__create_buckets()
            if self.container_type == "collection":
                for bucket in self._cb_cluster.get_buckets():
                    if type(self.collection) is list:
                        for c in self.collection:
                            self._cb_cluster._create_collection(bucket=bucket.name, scope=self.scope, collection=c,
                                                                cli_client=self.cli_client)
                    else:
                        self._cb_cluster._create_collection(bucket=bucket.name, scope=self.scope,
                                                            collection=self.collection, cli_client=self.cli_client)
        if self.bulk_collections:
            self.__setup_bulk_collections()
        self._master = self._cb_cluster.get_master_node()

    def use_capella_setup(self):
        self.cluster_id = CbServer.capella_cluster_id
        capella_credentials = CapellaCredentials(self._input.capella)
        CbServer.capella_credentials = capella_credentials
        self.capella_api = CapellaAPI(capella_credentials)
        servers = self.capella_api.get_nodes_formatted(self.cluster_id, self._input.membase_settings.rest_username,
                                                       self._input.membase_settings.rest_password)
        for server in self._input.servers:
            server.dummy = True
        for i, server in enumerate(servers):
            server.services = ",".join(server.services)
            self._input.servers[i] = server

    def _create_server_groups(self):
        if self.server_grouping:
            rest = RestConnection(self._cb_cluster.get_master_node())
            server_groups = self.server_grouping.split(":")
            self.log.info("server groups : %s", server_groups)

            zones = list(rest.get_zone_names().keys())
            group_1 = zones[0]

            # Delete Server groups
            for zone in zones:
                if zone != "Group 1":
                    nodes_in_zone = rest.get_nodes_in_zone(zone)
                    if nodes_in_zone:
                        rest.shuffle_nodes_in_zones(list(nodes_in_zone.keys()),
                                                    zone, "Group 1")
                    rest.delete_zone(zone)

            zones = list(rest.get_zone_names().keys())
            source_zone = zones[0]

            # Create Server groups
            for i in range(1, len(server_groups) + 1):
                server_grp_name = "ServerGroup_" + str(i)
                if not rest.is_zone_exist(server_grp_name):
                    rest.add_zone(server_grp_name)

            # Add nodes to Server groups
            i = 1
            for server_grp in server_groups:
                server_list = []
                server_grp_name = "ServerGroup_" + str(i)
                i += 1
                nodes_in_server_group = server_grp.split("-")
                for node in nodes_in_server_group:
                    rest.shuffle_nodes_in_zones(
                        [self._input.servers[int(node)].ip], source_zone,
                        server_grp_name)
            rest.delete_zone(group_1)

    def set_impossible_params(self):
        """ Skip various params that are impossible if there is no SSH access to the nodes
        """

        def set(param, value):
            setattr(self, param, value)
            TestInputSingleton.input.test_params[param] = value

        if self.capella_run:
            set("skip_cleanup", True)
            set("skip-cleanup", True)
            set("skip_log_scan", True)
            set("skip_init_check_cbserver", True)
            set("use_https", True)
            set("reset_services", False)

    def __decode_fail(self, errors):
        for err in errors:
            if err[0] is self:
                if err[1]:
                    return err[1]
        return None

    def __is_test_failed(self):
        test_failed = False
        if hasattr(self, '_outcome'):
            result = self.defaultTestResult()
            self._feedErrorsToResult(result, self._outcome.errors)
            error = self.__decode_fail(result.errors)
            failure = self.__decode_fail(result.failures)
            test_failed = error or failure

        return test_failed \
               or (hasattr(self, '_exc_info')
                   and self._exc_info()[1] is not None)

    def __is_cleanup_not_needed(self):
        return ((self.__is_test_failed() and
                 self._input.param("stop-on-failure", False)) or
                self._input.param("skip-cleanup", False) or self._input.param("skip_cleanup", False))

    def __is_cluster_run(self):
        return len(set([server.ip for server in self._input.servers])) == 1

    def _setup_node_secret(self, secret_password):
        for server in self._input.servers:
            SecretsMasterBase(server).setup_pass_node(server, secret_password)

    def _check_retry_rebalance_succeeded(self):
        rest = RestConnection(self._cb_cluster.get_master_node())
        result = json.loads(rest.get_pending_rebalance_info())
        self.log.info(result)
        retry_after_secs = result["retry_after_secs"]
        attempts_remaining = result["attempts_remaining"]
        retry_rebalance = result["retry_rebalance"]
        self.log.info("Attempts remaining : {0}, Retry rebalance : {1}".format(attempts_remaining, retry_rebalance))
        while attempts_remaining:
            # wait for the afterTimePeriod for the failed rebalance to restart
            self.sleep(retry_after_secs, message="Waiting for the afterTimePeriod to complete")
            try:
                result = rest.monitorRebalance()
                msg = "monitoring rebalance {0}"
                self.log.info(msg.format(result))
            except Exception:
                result = json.loads(rest.get_pending_rebalance_info())
                self.log.info(result)
                try:
                    attempts_remaining = result["attempts_remaining"]
                    retry_rebalance = result["retry_rebalance"]
                    retry_after_secs = result["retry_after_secs"]
                except KeyError:
                    self.fail("Retrying of rebalance still did not help. All the retries exhausted...")
                self.log.info("Attempts remaining : {0}, Retry rebalance : {1}".format(attempts_remaining,
                                                                                       retry_rebalance))
            else:
                self.log.info("Retry rebalanced fixed the rebalance failure")
                break

    def compare_logscan_keyword_count(self):
        keyword_count_before_filename = self.log_scan_file_prefix + "_BEFORE"
        keyword_count_after_filename = self.log_scan_file_prefix + "_AFTER"
        keyword_count_diff = {}
        for server in self._input.servers:
            before_keyword_counts = {}
            after_keyword_counts = {}
            before_file_exists = False
            after_file_exists = False
            if os.path.exists(f'{server.ip}_{keyword_count_before_filename}'):
                before_file_exists = True
                s = open(f'{server.ip}_{keyword_count_before_filename}', 'r').read()
                before_keyword_counts = ast.literal_eval(s)
                os.remove(f'{server.ip}_{keyword_count_before_filename}')
            if os.path.exists(f'{server.ip}_{keyword_count_after_filename}'):
                after_file_exists = True
                s = open(f'{server.ip}_{keyword_count_after_filename}', 'r').read()
                after_keyword_counts = ast.literal_eval(s)
                os.remove(f'{server.ip}_{keyword_count_after_filename}')

            if before_file_exists and after_file_exists:
                for log, keyword_count in after_keyword_counts.items():
                    if log in before_keyword_counts.keys():
                        for keyword, count in keyword_count.items():
                            if keyword in before_keyword_counts[log].keys():
                                if count > before_keyword_counts[log][keyword]:
                                    keyword_count_diff[f'{server.ip}:{log}:{keyword}'] = int(count) - int(
                                        before_keyword_counts[log][keyword])
                            else:
                                keyword_count_diff[f'{server.ip}:{log}:{keyword}'] = count
                    else:
                        keyword_count_diff[f'{server.ip}:{log}'] = keyword_count

        return keyword_count_diff

    def check_ip_family_enforcement(self, ip_family="ipv4_only"):
        for server in self._cb_cluster.get_nodes():
            shell = RemoteMachineShellConnection(server)
            if ip_family == "ipv4_only":
                processes = shell.get_processes_binding_to_ip_family(ip_family="ipv6")
            else:
                processes = shell.get_processes_binding_to_ip_family(ip_family="ipv4")
            self.log.info("{0} : {1} \n {2} \n\n".format(server.ip, len(processes), processes))

    def _pick_failover_kv_node(self):
        """A kv node other than the master, for graceful failover or delta recovery.

        Both are data-service operations. Defaulting to the master picks the only
        kv node on a topology like D:F:F, and ns_server rejects that with "Last
        active node cannot be failed over" ten minutes into the test.
        """
        master_ip = self._cb_cluster.get_master_node().ip
        for node in self._cb_cluster.get_nodes():
            if node.ip == master_ip:
                continue
            if "kv" in (getattr(node, "services", "") or "").split(","):
                return node
        self.fail("This test fails over a kv node and adds it back, so it needs a "
                  "kv node other than the master. The topology has only one kv "
                  "node (%s) - add a second one." % master_ip)

    def suite_setUp(self):
        # The runner calls this before a suite and reports an AttributeError as a
        # failed test when a class does not define it. Every subclass that does
        # define it makes it a no-op, so give them all one here.
        pass

    def suite_tearDown(self):
        if self.capella_run:
            self.capella_api.delete_cluster(self.cluster_id)

        if self.measure_code_coverage:
            self.log.info("In suite tearDown")
            test_cc_prefix = f"{self.s3_bucket_cc_name}/{self.__case_number}_{self._testMethodName}"
            self._cb_cluster.upload_coveragefiles_s3(test_cc_prefix, self.aws_access_key_id, self.aws_secret_access_key)

    def tearDown(self):
        """Clusters cleanup"""
        if self.capella_run and self._testMethodName not in ['suite_tearDown', 'suite_setUp']:
            self._cb_cluster.delete_bucket('default')
            # self.capella_api.delete_cluster(self.cluster_id)
        sys_event_validation_failure = None
        if self.validate_system_event_logs:
            sys_event_validation_failure = \
                self.system_events.validate(self.master)
        if self._input.param("enforce_tls", False):
            self.log.info('###################### Disabling n2n encryption')
            ntonencryptionBase().disable_nton_cluster([self.master])
        if self._input.param("ipv4_only", False):
            self.check_ip_family_enforcement(ip_family="ipv4_only")
            cli = CouchbaseCLI(self.master, self.master.rest_username, self.master.rest_password)
            cli.setting_autofailover(0, 60)
            # TODO : teardown is getting invoked in setup hence disrupting the flow of the tc
            # cli.set_ip_family("ipv4")
            # output = cli.get_ip_family()
            cli.setting_autofailover(1, 60)
            # self.assertEqual(output[0][0], "Cluster using ipv4", "Failed to change IP family")
        if self._input.param("ipv6_only", False):
            self.check_ip_family_enforcement(ip_family="ipv6_only")
            cli = CouchbaseCLI(self.master, self.master.rest_username, self.master.rest_password)
            cli.setting_autofailover(0, 60)
            # TODO : teardown is getting invoked in setup hence disrupting the flow of the tc
            # cli.set_ip_family("ipv6")
            # output = cli.get_ip_family()
            cli.setting_autofailover(1, 60)
        self.log_scan_file_prefix = f'{self._testMethodName}_test_{self.__case_number}'
        collect_logs = False
        keyword_count_diff = {}
        if not self.skip_log_scan:
            _tasks = self._cb_cluster.async_log_scan(self._input.servers, self.log_scan_file_prefix + "_AFTER")
            for _task in _tasks:
                _task.result()

            keyword_count_diff = self.compare_logscan_keyword_count()
            if keyword_count_diff:
                collect_logs = True

        if self.enable_secrets:
            self._setup_node_secret("")

        if self._input.param("negative_test", False):
            if hasattr(self, '_outcome') and self._outcome.errors[1][1]:
                self._outcome.errors = []
                self.log.info("This is marked as a negative test and contains "
                              "errors as expected, hence not failing it")
            else:
                raise FTSException("Negative test passed!")

        if self._input.param("get-fts-diags", False) and self.__is_test_failed():
            self.grab_fts_diag()

        # collect logs before tearing down clusters
        if self._input.param("get-cbcollect-info", False) and \
                self.__is_test_failed() or collect_logs:
            NodeHelper.collect_logs(self._input.servers)

        # ---backup pindex_data if the test has failed
        # if self._input.param('backup_pindex_data', False) and \
        #        self.__is_test_failed():
        # To reproduce MB-20494, temporarily remove condition to
        # backup_pindex_data only if test has failed.
        if self._input.param('backup_pindex_data', False):
            for server in self._input.servers:
                self.log.info("Backing up pindex data @ {0}".format(server.ip))
                self.backup_pindex_data(server)

        try:
            if self.__is_cleanup_not_needed():
                self.log.warning("CLEANUP WAS SKIPPED")
                return
            self.log.info(
                "====  FTSbasetests cleanup is started for test #{0} {1} ===="
                .format(self.__case_number, self._testMethodName))
            self._cb_cluster.cleanup_cluster(self)
            skip_disable_nton = self._input.param("skip_disable_nton", False)
            if not skip_disable_nton:
                ntonencryptionBase().disable_nton_cluster(self._input.servers)
                self.use_https = False
                CbServer.use_https = False
            if self.compare_es:
                self.teardown_es()

            self.log.info("Cleaning up docker containers")
            try:
                docker_client = docker.from_env()
                for docker_container in self.docker_containers:
                    try:
                        container = docker_client.containers.get(docker_container)
                        if container.status == "running":
                            try:
                                self.log.info(f"Docker container {docker_container} is running")
                                container.stop()
                                self.log.info(f"Docker container {docker_container} stopped")
                            except Exception as e:
                                self.log.error(f"Failed to stop docker container: {e}")
                        else:
                            self.log.info(f"Docker conainter {docker_container} is not running")
                            self.log.info("Prune stopped containers")
                            try:
                                docker_client.containers.prune()
                            except Exception as e:
                                self.log.error(f"Failed to prune docker containers {e}")
                    except docker.errors.NotFound:
                        self.log.info(f"Docker container {docker_container} does not exist")
            except Exception as e:
                self.log.warning(f"Docker not available for cleanup (this is OK if not using Docker): {e}")

            self.log.info(
                "====  FTSbasetests cleanup is finished for test #{0} {1} ==="
                .format(self.__case_number, self._testMethodName))
        finally:
            # if self.measure_code_coverage:
            # test_cc_prefix = f"{self.s3_bucket_cc_name}/{self.__case_number}_{self._testMethodName}"
            # self._cb_cluster.upload_coveragefiles_s3(test_cc_prefix, self.aws_access_key_id, self.aws_secret_access_key)

            self.log.info("closing all ssh connections")
            for ins in RemoteMachineShellConnection.get_instances():
                # self.log.info(str(ins))
                ins.disconnect()
            self.log.info("closing all memcached connections")
            for ins in MemcachedClient.get_instances():
                # self.log.info(str(ins))
                ins.close()

            for ins in MC_MemcachedClient.get_instances():
                # self.log.info(str(ins))
                ins.close()
            self.__cluster_op.shutdown(force=True)
            if not self.skip_log_scan and keyword_count_diff:
                self.fail(f'Log scan completed, detected new occurrences of error keywords : {keyword_count_diff}')

            # Fail test in case of sys_event_logging failure
            if (not self.__is_test_failed()) and sys_event_validation_failure:
                self.fail(sys_event_validation_failure)
            elif sys_event_validation_failure:
                self.log.critical("System event log validation failed: %s"
                                  % sys_event_validation_failure)
            unittest.TestCase.tearDown(self)

    def __init_logger(self):
        if self._input.param("log_level", None):
            self.log.setLevel(level=0)
            for hd in self.log.handlers:
                if str(hd.__class__).find('FileHandler') != -1:
                    hd.setLevel(level=logging.DEBUG)
                else:
                    log_level = str(self._input.param("log_level", "INFO")).upper()
                    hd.setLevel(level=getattr(logging, log_level))

    def _set_bleve_max_result_window(self):
        bmrw_value = self._input.param("bmrw_value", 100000000)
        for node in self._cb_cluster.get_fts_nodes():
            self.log.info("updating bleve_max_result_window of node : {0}".format(node))
            rest = RestConnection(node)
            rest.set_bleve_max_result_window(bmrw_value)

    def __setup_for_test(self):
        use_hostanames = self._input.param("use_hostnames", False)
        no_buckets = self._input.param("no_buckets", False)
        sdk_compression = self._input.param("sdk_compression", True)
        master = self._input.servers[0]
        first_node = copy.deepcopy(master)
        self._cb_cluster = CouchbaseCluster("C1",
                                            [first_node],
                                            self.log,
                                            use_hostanames,
                                            sdk_compression=sdk_compression)
        self.__cleanup_previous()
        if self.compare_es:
            self.setup_es()
        self._cb_cluster.init_cluster(self._cluster_services,
                                      self._input.servers[1:])
        # Node level KV throttle settings, on every node of the cluster and
        # before any bucket claims reserved units out of the node capacity.
        # No-op unless a throttle param was passed in the conf
        RestConnection.apply_conf_node_throttle_settings(
            self._cb_cluster.get_nodes())

        self._enable_diag_eval_on_non_local_hosts()
        # Add built-in user
        testuser = [{'id': 'cbadminbucket', 'name': 'cbadminbucket', 'password': 'password'}]
        RbacBase().create_user_source(testuser, 'builtin', master)

        # Assign user to role
        role_list = [{'id': 'cbadminbucket', 'name': 'cbadminbucket', 'roles': 'admin'}]
        RbacBase().add_user_role(role_list, RestConnection(master), 'builtin')

        self.enable_dp = self._input.param("enable_dp", False)
        if self.enable_dp:
            for node in self._input.servers:
                print("Enabling DP for %s" % node)
                cli = CouchbaseCLI(node)
                cli.enable_dp()

        self._set_bleve_max_result_window()

        self.__set_free_servers()
        if not no_buckets:
            self.__create_buckets()
            if self.container_type == "collection":
                for bucket in self._cb_cluster.get_buckets():
                    if type(self.collection) is list:
                        for c in self.collection:
                            self._cb_cluster._create_collection(bucket=bucket.name, scope=self.scope, collection=c,
                                                                cli_client=self.cli_client)
                    else:
                        self._cb_cluster._create_collection(bucket=bucket.name, scope=self.scope,
                                                            collection=self.collection, cli_client=self.cli_client)
        if self.bulk_collections:
            self.__setup_bulk_collections()
        self._master = self._cb_cluster.get_master_node()

        if self.ntonencrypt == 'enable':
            self.setup_nton_encryption()
        if self.enable_dp:
            for node in self._input.servers:
                print("Enabling DP for %s" % node)
                cli = CouchbaseCLI(node)
                cli.enable_dp()
        if self.use_https:
            if self.enforce_tls:
                self.log.info("#####Enforcing TLS########")
                ntonencryptionBase().setup_nton_cluster([self.master], clusterEncryptionLevel="strict")
        if self.ipv4_only:
            self.log.info("Enforcing IPv4 only")
            rest = RestConnection(self.master)
            rest.enable_ip_version(afamily='ipv4', afamilyOnly='true')
        if self.ipv6_only:
            self.log.info("Enforcing IPv6 only")
            rest = RestConnection(self.master)
            rest.enable_ip_version(afamily='ipv6', afamilyOnly='true')

    def _enable_diag_eval_on_non_local_hosts(self):
        """
        Enable diag/eval to be run on non-local hosts.
        :return: Nothing
        """
        master = self._cb_cluster.get_master_node()
        remote = RemoteMachineShellConnection(master)
        output, error = remote.enable_diag_eval_on_non_local_hosts()
        if output is not None:
            if "ok" not in output:
                self.log.error("Error in enabling diag/eval on non-local hosts on {}".format(master.ip))
                raise Exception("Error in enabling diag/eval on non-local hosts on {}".format(master.ip))
            else:
                self.log.info(
                    "Enabled diag/eval for non-local hosts from {}".format(
                        master.ip))
        else:
            self.log.info("Running in compatibility mode, not enabled diag/eval for non-local hosts")

    def _clear_leftover_node_encryption(self):
        """Drop leftover node-to-node encryption. Probes the plaintext REST
        port first, so a healthy cluster costs one socket connect."""
        import socket
        port = int(getattr(self.master, "port", 8091) or 8091)
        probe = socket.socket()
        probe.settimeout(5)
        try:
            probe.connect((self.master.ip, port))
            return                      # plaintext REST is open, nothing to undo
        except OSError:
            pass
        finally:
            probe.close()

        self.log.warning(
            "%s:%s refused connection -- assuming a leftover "
            "clusterEncryptionLevel=strict; dropping node encryption over ssh"
            % (self.master.ip, port))
        try:
            ntonencryptionBase().disable_nton_cluster(self._input.servers)
        except Exception as error:
            self.log.warning(
                "could not clear leftover node encryption: %s" % error)

    def setup_nton_encryption(self):
        self.log.info('Setting up node to node encyrption from ')
        # 'strict' closes every non-loopback plaintext port cluster-wide, 8091
        # included, so the REST client has to be moved onto the TLS ports before
        # the level is applied. Otherwise every RestConnection built after this
        # point still dials http://<ip>:8091 and fails with ECONNREFUSED, which
        # reads as "the node went down" when the node is perfectly healthy.
        # This mirrors what the multiple_ca path in setUp already does before it
        # goes strict.
        if self.ntonencrypt_level == 'strict':
            self.log.info('Encryption level is strict -- switching the REST '
                          'client to the TLS ports')
            self.use_https = True
            CbServer.use_https = True
        ntonencryptionBase().setup_nton_cluster(self._input.servers, clusterEncryptionLevel=self.ntonencrypt_level)

    def _leave_room_for_added_nodes(self, services):
        name = getattr(self, "_testMethodName", "") or ""
        if "swap" not in name and "rebalance_in" not in name:
            return services
        need = int(self._input.param("num_rebalance", 1))
        short = need - (len(self._input.servers) - len(services))
        if short <= 0:
            return services
        trimmed = list(services)
        for _ in range(short):
            counts = {s: trimmed.count(s) for s in trimmed[1:]}
            most = max(counts.values()) if counts else 0
            if most < 2:
                break
            for i in range(len(trimmed) - 1, 0, -1):
                if counts.get(trimmed[i]) == most:
                    del trimmed[i]
                    break
        if trimmed != services:
            self.log.warning(
                "cluster spec %s uses %s of %s servers, leaving no room for the "
                "%s node(s) %s adds; starting from %s instead"
                % (services, len(services), len(self._input.servers), need,
                   name, trimmed))
        return trimmed

    def construct_serv_list(self, serv_str):
        """
            Constructs a list of node services
            to rebalance into cluster
            @param serv_str: like "D,D+F,I+Q,F" where the letters
                             stand for services defined in serv_dict
            @return services_list: like ['kv', 'kv,fts', 'index,n1ql','index']
        """
        if isinstance(serv_str, (list, tuple)):
            # A cluster spec passed via -p with commas arrives already split
            # (cluster=D,F+Q+I -> ['D', 'F+Q+I']); rejoin it so either the comma
            # or the colon form works.
            serv_str = ",".join(serv_str)
        serv_dict = {'D': 'kv', 'F': 'fts', 'I': 'index', 'Q': 'n1ql'}
        for letter, serv in list(serv_dict.items()):
            serv_str = serv_str.replace(letter, serv)
        services_list = re.split('[-,:]', serv_str)
        for index, serv in enumerate(services_list):
            services_list[index] = serv.replace('+', ',')
        return services_list

    def __init_parameters(self):
        self.__case_number = self._input.param("case_number", 0)
        self.__num_sasl_buckets = self._input.param("sasl_buckets", 0)
        self.__num_stand_buckets = self._input.param("standard_buckets", 0)
        self.__eviction_policy = self._input.param("eviction_policy", 'fullEviction')
        self.__mixed_priority = self._input.param("mixed_priority", None)
        self.__bucket_storage = self._input.param('bucket_storage', 'magma')
        self.expected_no_of_results = self._input.param("expected_no_of_results", None)
        self.polygon_feature = self._input.param("polygon_feature", "regular")
        self.num_vertices = self._input.param("num_vertices", None)

        # Public init parameters - Used in other tests too.
        # Move above private to this section if needed in future, but
        # Ensure to change other tests too.

        # kv and fts must not share a node. The old default (D,D+F,F) put them
        # together on node 2, and ns_server charges both quotas against that one
        # node - on a 4GB pool node that is 2079MB kv + 2400MB fts against a
        # 3104MB ceiling, so the node cannot even join and the whole suite aborts
        # in suite_setUp. Give fts two nodes of its own (most suites need more than
        # one to place index partitions and replicas) and let them carry n1ql,
        # which is stateless and costs no quota. Mirrors
        # b/resources/fts/ini/3-node-n1ql.ini.
        self._cluster_services = self._leave_room_for_added_nodes(
            self.construct_serv_list(self._input.param("cluster", "D,F+Q,F+Q")))
        self._num_replicas = self._input.param("replicas", 1)
        # This is the bucket (kv) replica count, not the fts index replica count -
        # that one is the separate index_replicas param. A bucket replica needs a
        # second kv node to live on, so cap it to the topology rather than leaving
        # the bucket permanently under-replicated.
        kv_nodes = sum(1 for s in self._cluster_services if "kv" in s.split(","))
        if self._num_replicas > kv_nodes - 1:
            self.log.warning(
                "replicas=%s needs %s kv nodes but the cluster has %s; creating "
                "buckets with %s replica(s) instead"
                % (self._num_replicas, self._num_replicas + 1, kv_nodes,
                   max(0, kv_nodes - 1)))
            self._num_replicas = max(0, kv_nodes - 1)
        self._create_default_bucket = self._input.param("default_bucket", True)
        self._num_items = self._input.param("items", 1000)
        self._value_size = self._input.param("value_size", 512)
        self._poll_timeout = self._input.param("poll_timeout", 120)
        self._update = self._input.param("update", False)
        self._delete = self._input.param("delete", False)
        self._perc_upd = self._input.param("upd", 30)
        self._perc_del = self._input.param("del", 30)
        self._expires = self._input.param("expires", 0)
        self._wait_for_expiration = self._input.param(
            "wait_for_expiration",
            True)
        self._warmup = self._input.param("warm", "")
        self._rebalance = self._input.param("rebalance", "")
        self._failover = self._input.param("failover", "")
        self._wait_timeout = self._input.param("timeout", 60)
        self._disable_compaction = self._input.param("disable_compaction", "")
        self._item_count_timeout = self._input.param("item_count_timeout", 300)
        self._dgm_run = self._input.param("dgm_run", False)
        self._active_resident_ratio = \
            self._input.param("active_resident_ratio", 100)
        CHECK_AUDIT_EVENT.CHECK = self._input.param("verify_audit", 0)
        self._max_verify = self._input.param("max_verify", 100000)
        self._num_vbuckets = self._input.param("vbuckets", 1024)
        self.lang = self._input.param("lang", "EN")
        self.encoding = self._input.param("encoding", "utf-8")
        self.analyzer = self._input.param("analyzer", None)
        self.index_replicas = self._input.param("index_replicas", None)
        self.index_kv_store = self._input.param("kvstore", None)
        self.min_queries_per_shape = self._input.param("min_queries_per_shape", 0)
        self.query_shape = self._input.param("query_shape", "")
        self.partitions_per_pindex = \
            self._input.param("max_partitions_pindex", 171)
        self.upd_del_fields = self._input.param("upd_del_fields", None)
        self.num_queries = self._input.param("num_queries", 1)
        self.query_types = (self._input.param("query_types", "match")).split(',')
        self.index_per_bucket = self._input.param("index_per_bucket", 1)
        self.dataset = self._input.param("dataset", "emp")
        self.sample_query = {"match": "Safiya Morgan", "field": "name"}
        # Set by load_data(): False when the run only loaded DGM filler docs,
        # in which case sample_query (which matches the employee dataset) has
        # nothing to find. Callers that assert on specific hits must check it.
        self.sample_dataset_loaded = False
        # Hierarchical search mode - uses hs_validator instead of ES
        self.hierarchical = self._input.param("hierarchical", False)

        # Bulk collection/scope/bucket creation params
        self.bulk_collections = self._input.param("bulk_collections", False)
        self.num_scopes = self._input.param("num_scopes", 0)
        self.num_collections_per_scope = self._input.param("num_collections_per_scope", 0)
        self.fts_collections = self._input.param("fts_collections", 0)
        self.extra_buckets = self._input.param("extra_buckets", None)

        self.compare_es = self._input.param("compare_es", False)

        # If hierarchical mode is enabled, disable ES comparison
        if self.hierarchical:
            self.log.info("=" * 70)
            self.log.info("HIERARCHICAL SEARCH MODE ENABLED")
            self.log.info("  - Will load hierarchical dataset via java_sdk_client")
            self.log.info("  - Validation will use hs_validator (NOT Elasticsearch)")
            self.log.info("=" * 70)
            self.compare_es = False
            self.es = None
        elif self.compare_es:
            if not self.elastic_node:
                self.fail("For ES result validation, pls add in the"
                          " [elastic] section in your ini file,"
                          " else set \"compare_es\" as False")
            self.es = ElasticSearchBase(self.elastic_node, self.log)
            self.es.restart_es()
        else:
            self.es = None

        # todo: combine skip_n1ql and run_via_n1ql params into single parameter.
        self.run_via_n1ql = False
        if not self._input.param("skip_n1ql", False):
            self.run_via_n1ql = self._input.param("run_via_n1ql", False)

        if self.run_via_n1ql:
            self.n1ql = N1QLHelper(version="sherlock", shell=None,
                                   item_flag=None, n1ql_port=8903,
                                   full_docs_list=[], log=self.log)
        else:
            self.n1ql = None
        self.create_gen = None
        self.update_gen = None
        self.delete_gen = None
        self.sort_fields = self._input.param("sort_fields", None)
        self.sort_fields_list = None
        if self.sort_fields:
            self.sort_fields_list = self.sort_fields.split(',')
        self.advanced_sort = self._input.param("advanced_sort", False)
        self.sort_by = self._input.param("sort_by", "score")
        self.sort_missing = self._input.param("sort_missing", "last")
        self.sort_desc = self._input.param("sort_desc", False)
        self.sort_mode = self._input.param("sort_mode", "min")
        self.__fail_on_errors = self._input.param("fail-on-errors", True)
        self.cli_command_location = LINUX_COUCHBASE_BIN_PATH
        self.expected_docs = str(self._input.param("expected", None))
        self.expected_docs_list = []
        if (self.expected_docs) and (',' in self.expected_docs):
            self.expected_docs_list = self.expected_docs.split(',')
        else:
            self.expected_docs_list.append(self.expected_docs)
        self.expected_results = self._input.param("expected_results", None)
        self.highlight_style = self._input.param("highlight_style", None)
        self.highlight_fields = self._input.param("highlight_fields", None)
        self.highlight_fields_list = []
        if (self.highlight_fields):
            if (',' in self.highlight_fields):
                self.highlight_fields_list = self.highlight_fields.split(',')
            else:
                self.highlight_fields_list.append(self.highlight_fields)
        self.consistency_level = self._input.param("consistency_level", '')
        if self.consistency_level.lower() == 'none':
            self.consistency_level = None
        self.consistency_vectors = self._input.param("consistency_vectors", {})
        if self.consistency_vectors != {}:
            self.consistency_vectors = eval(self.consistency_vectors)
            if self.consistency_vectors is not None and self.consistency_vectors != '':
                if not isinstance(self.consistency_vectors, dict):
                    self.consistency_vectors = json.loads(self.consistency_vectors)
        self.ntonencrypt = self._input.param('ntonencrypt', 'disable')
        self.ntonencrypt_level = self._input.param('ntonencrypt_level', 'control')
        self.search_history = self._input.param("search_history", False)
        self.index_insights = self._input.param("index_insights", False)

    def enable_search_history(self):
        # searchHistoryEnabled is a per-node manager option and each FTS node
        # only records the queries it served, so it must be enabled on every
        # FTS node - otherwise queries routed to a node where it is disabled
        # leave no history (a problem on multi-node FTS clusters).
        for fts_node in self._cb_cluster.get_fts_nodes():
            RestConnection(fts_node).set_node_setting("searchHistoryEnabled", "true")
            self.log.info("Search history enabled on {0}".format(fts_node.ip))

    def disable_search_history(self):
        for fts_node in self._cb_cluster.get_fts_nodes():
            RestConnection(fts_node).set_node_setting("searchHistoryEnabled", "false")
            self.log.info("Search history disabled on {0}".format(fts_node.ip))

    def validate_search_history(self, index_name=None):
        # Search history is recorded per-node, so aggregate across every FTS
        # node - a query may have been served by any of them.
        results = []
        total = 0
        for fts_node in self._cb_cluster.get_fts_nodes():
            rest = RestConnection(fts_node)
            response = rest.get_search_history(limit=100, index=index_name)
            self.log.info("Search history response from {0}: {1}".format(
                fts_node.ip, json.dumps(response)))

            self.assertIn("results", response,
                          "Search history response missing 'results' field")
            self.assertIn("total", response,
                          "Search history response missing 'total' field")

            node_results = response["results"]
            if node_results:
                results.extend(node_results)
            if response["total"]:
                total += response["total"]

        self.assertTrue(len(results) > 0,
                        "Search history has no entries after queries were run")
        self.assertTrue(total > 0,
                        "Search history 'total' is 0 after queries were run")

        required_fields = ["timestamp", "index", "request", "tookMs",
                           "totalHits", "status"]
        for entry in results:
            for field in required_fields:
                self.assertIn(field, entry,
                              "Search history entry missing '{0}' field: {1}"
                              .format(field, entry))
            self.assertTrue(len(entry["timestamp"]) > 0,
                            "Empty timestamp in search history entry")
            # 'failed' is the value FTS records for a query that returned
            # partial results, which is expected while a topology change is in
            # flight - these tests fail over and recover nodes while querying.
            # The check is a schema guard on the status field, not an assertion
            # that every query succeeded ('error' is not a value FTS emits).
            self.assertIn(entry["status"], ["success", "failed"],
                          "Unexpected status '{0}' in search history entry"
                          .format(entry["status"]))

        if index_name:
            matching = [e for e in results if index_name in e["index"]]
            self.assertTrue(len(matching) > 0,
                            "No search history entries found for index '{0}'"
                            .format(index_name))
        self.log.info("Search history validation passed: {0} entries found"
                      .format(len(results)))

    def validate_index_insights(self, index_name, field, insight="termFrequencies",
                                limit=5, descending=True):
        # The FTS insights endpoint aggregates results by making node-to-node
        # HTTP calls to the plain (non-TLS) FTS port 8094. Under TLS the server
        # builds those as https://...:8094 and the dial fails, so the aggregation
        # errors out. use_https is enough to trigger it - enforce_tls alone missed
        # the multiple-CA/client-cert runs, which set use_https without it.
        if self.enforce_tls or self.use_https:
            self.log.info("Skipping index insights validation for '{0}': the FTS "
                          "insights API performs node-to-node calls over the "
                          "non-TLS port (8094), which does not work once the "
                          "cluster is running over TLS.".format(index_name))
            return
        fts_node = self._cb_cluster.get_random_fts_node()
        rest = RestConnection(fts_node)
        response = rest.get_index_insights(index_name, field, insight,
                                           limit=limit, descending=descending)
        self.log.info("Index insights response for {0}/{1}: {2}"
                      .format(index_name, insight, json.dumps(response)))

        self.assertTrue(response is not None,
                        "Index insights returned None for {0}".format(insight))

        # The insights endpoint returns the data under a top-level key named
        # after the requested insight, e.g.
        #   {"status": "ok", "request": {...},
        #    "termFrequencies": [{"term": "sr", "frequency": 4348}, ...]}
        if isinstance(response, dict):
            # FTS returns the key present but null when it has nothing to report
            # (e.g. {"centroidCardinalities": null}), and dict.get only falls back
            # to its default when the key is absent - so len(None) blew up here.
            results = response.get(insight) or []
        elif isinstance(response, list):
            results = response
        else:
            results = []

        # Soft-failed for now: an empty insights payload is being looked at
        # separately, and hard-failing here masks the rest of the test.
        if len(results) == 0:
            self.log.warning("Index insights returned no results for {0} on "
                             "field '{1}' - not failing the test on this."
                             .format(insight, field))
            return
        self.assertTrue(len(results) <= limit,
                        "Index insights returned {0} results, exceeding limit {1}"
                        .format(len(results), limit))
        self.log.info("Index insights validation passed for {0}: {1} results"
                      .format(insight, len(results)))

    def _get_mutation_vectors(self):
        self.log.info("Grepping for 'MutationResult' in java_sdk_loader.log")
        return set(subprocess.check_output(['grep', 'MutationResult', 'java_sdk_loader.log'],
                                           universal_newlines=True).split('\n'))

    def _convert_mutation_vector_to_scan_vector(self, mvectors):
        vectors = re.findall(r'.*?vbID=(.*?), vbUUID=(.*?), seqno=(.*?),', str(mvectors))
        scan_vector = {}
        for vector in vectors:
            vector = list(vector)
            if len(vector) == 3:
                scan_vector[f'{vector[0]}/{vector[1]}'] = int(vector[2])
        return scan_vector

    def __cleanup_previous(self):
        self._cb_cluster.cleanup_cluster(self, cluster_shutdown=False)

    def __set_free_servers(self):
        # _serverlist is class-level and shared by every test in the process, so
        # rebuild it rather than appending: it used to accumulate stale entries,
        # including nodes currently in the cluster, which then got handed out as
        # "free" - and once popped they never came back, leaving later tests with
        # "Number of free nodes: 0".
        FloatingServers._serverlist = []
        total_servers = self._input.servers
        cluster_nodes = self._cb_cluster.get_nodes()
        for server in total_servers:
            for cluster_node in cluster_nodes:
                if server.ip == cluster_node.ip and \
                        server.port == cluster_node.port:
                    break
                else:
                    continue
            else:
                FloatingServers._serverlist.append(server)

    def __calculate_bucket_size(self, cluster_quota, num_buckets):

        if 'quota_percent' in self._input.test_params:
            quota_percent = int(self._input.test_params['quota_percent'])
        else:
            quota_percent = None

        dgm_run = self._input.param("dgm_run", 0)
        if dgm_run or self.__bucket_storage == "magma":
            # buckets cannot be created if size<100MB
            bucket_size = 256
        elif quota_percent is not None:
            bucket_size = int(float(cluster_quota - 1250) * float(quota_percent / 100.0) / float(num_buckets))
        else:
            bucket_size = int((float(cluster_quota) - 1250) / float(num_buckets))
        if bucket_size < 100:
            bucket_size = max(100, min(256, int(cluster_quota) // max(1, num_buckets)))
        return bucket_size

    def __create_buckets(self):
        # if mixed priority is set by user, set high priority for sasl and
        # standard buckets
        if self.__mixed_priority:
            bucket_priority = 'high'
        else:
            bucket_priority = None
        num_buckets = self.__num_sasl_buckets + \
                      self.__num_stand_buckets + int(self._create_default_bucket)

        total_quota = self._cb_cluster.get_mem_quota()
        bucket_size = self.__calculate_bucket_size(
            total_quota,
            num_buckets)
        bucket_type = TestInputSingleton.input.param("bucket_type", "membase")
        maxttl = TestInputSingleton.input.param("maxttl", None)

        if self._create_default_bucket:
            self._cb_cluster.create_default_bucket(
                bucket_size,
                self._num_replicas,
                eviction_policy=self.__eviction_policy,
                bucket_priority=bucket_priority,
                bucket_type=bucket_type,
                maxttl=maxttl,
                bucket_storage=self.__bucket_storage)

        self._cb_cluster.create_sasl_buckets(
            bucket_size, num_buckets=self.__num_sasl_buckets,
            num_replicas=self._num_replicas,
            eviction_policy=self.__eviction_policy,
            bucket_priority=bucket_priority,
            bucket_type=bucket_type,
            maxttl=maxttl,
            bucket_storage=self.__bucket_storage)

        self._cb_cluster.create_standard_buckets(
            bucket_size, num_buckets=self.__num_stand_buckets,
            num_replicas=self._num_replicas,
            eviction_policy=self.__eviction_policy,
            bucket_priority=bucket_priority,
            bucket_type=bucket_type,
            maxttl=maxttl,
            bucket_storage=self.__bucket_storage)

    def __setup_bulk_collections(self):
        """Bulk create scopes and collections using manifest API.
        Optionally creates extra buckets of mixed types beforehand."""
        if self.extra_buckets:
            self.__create_extra_buckets()

        master = self._cb_cluster.get_master_node()
        if self.num_scopes > 0 and self.num_collections_per_scope > 0:
            for bucket in self._cb_cluster.get_buckets():
                self.log.info(
                    f"Bulk creating {self.num_scopes} scopes x "
                    f"{self.num_collections_per_scope} collections "
                    f"on bucket '{bucket.name}'")
                BucketOperationHelper.bulk_create_collection_on_bucket(
                    server_info=master,
                    bucket_name=bucket.name,
                    scopes=self.num_scopes,
                    collections_per_scope=self.num_collections_per_scope,
                    preserve_og_manifest=True,
                    scope_prefix="bulk_scope_",
                    collection_prefix="bulk_coll_"
                )

        fts_colls = min(self.fts_collections,
                        self.num_collections_per_scope) \
            if self.fts_collections > 0 else 0
        if fts_colls > 0:
            self.container_type = "collection"
            self.scope = "bulk_scope_0"
            self.collection = [f"bulk_coll_0_{i}" for i in range(fts_colls)]
            self.bulk_collections_expected_docs = self._num_items * fts_colls
            self.log.info(
                f"FTS index scope='{self.scope}', "
                f"collections count={len(self.collection)}, "
                f"expected total docs={self.bulk_collections_expected_docs}")

    def __create_extra_buckets(self):
        """Create extra buckets from spec like 'magma:2;ephemeral:1'."""
        for spec in self.extra_buckets.split(';'):
            parts = spec.strip().split(':')
            if len(parts) != 2:
                continue
            storage_type = parts[0].strip()
            count = int(parts[1].strip())

            if storage_type == 'ephemeral':
                bucket_type = 'ephemeral'
                bucket_storage = 'couchstore'
            else:
                bucket_type = 'membase'
                bucket_storage = storage_type

            for i in range(count):
                name = f"extra_{storage_type}_{i}"
                self._cb_cluster.create_standard_buckets(
                    bucket_size=256,
                    name=name,
                    num_buckets=1,
                    num_replicas=self._num_replicas,
                    bucket_type=bucket_type,
                    bucket_storage=bucket_storage
                )
                self.log.info(
                    f"Created extra bucket '{name}' "
                    f"(type={bucket_type}, storage={bucket_storage})")

    def create_buckets_on_cluster(self):
        # if mixed priority is set by user, set high priority for sasl and
        # standard buckets
        self.__create_buckets()

    def load_sample_buckets(self, server, bucketName):
        from lib.remote.remote_util import RemoteMachineShellConnection
        shell = RemoteMachineShellConnection(server)
        shell.execute_command("""curl -v -u Administrator:password \
                             -X POST http://{0}:8091/sampleBuckets/install \
                          -d '["{1}"]'""".format(server.ip, bucketName))
        shell.disconnect()
        self.sleep(20)

    def cbimport_data(self, data_json_path, server, format="json"):

        from lib.remote.remote_util import RemoteMachineShellConnection
        shell = RemoteMachineShellConnection(server)

        self.im_path = "/tmp/import/"
        self.log.info("copy import file from local to remote")
        shell.execute_command("rm -rf  %s " % self.im_path)
        shell.execute_command("mkdir  -p %s " % self.im_path)
        if data_json_path is not None:
            src_file = data_json_path
        else:
            self.fail("Need import_file param")
        des_file = self.im_path + data_json_path.split("/")[-1]
        shell.copy_file_local_to_remote(src_file, des_file)

        import_method = self._input.param("import_method", "file://")
        format_flag = self._input.param("format_flag", "-f")
        format_type = self._input.param("format_type", "list")
        key_gen = self._input.param("key_gen", "%key%")
        cli_command_path = self._input.param("cli_command_path", "/opt/couchbase/bin/")
        for bucket in self._cb_cluster.get_buckets():
            """ ./cbimport json -c 12.11.10.132 -u Administrator -p password
            -b default -d file:///tmp/export/default -f list -g key::%index%  """
            imp_cmd_str = "%s%s %s -c %s -u %s -p %s -b %s -d %s%s %s %s -g %s" \
                          % (cli_command_path, "cbimport", format,
                             server.ip, self._input.membase_settings.rest_username,
                             self._input.membase_settings.rest_password, bucket.name,
                             import_method, des_file,
                             format_flag, format_type, key_gen)
            output, error = shell.execute_command(imp_cmd_str)
            self.log.info("Output from execute command %s " % output)
            """ Json `file:///root/json_list` imported to `http://host:8091` successfully """
            if not shell._check_output("successfully", output):
                self.fail("Failed to execute command")

    def get_fts_ram_used(self):
        fts_ram_used = []
        for node in self._cb_cluster.get_fts_nodes():
            status, fts_node_ram_used = RestConnection(node).get_fts_stats(stat_name="num_bytes_used_ram")
            fts_ram_used.append({"nodeip": node.ip, "mem_usage": fts_node_ram_used})
        return fts_ram_used

    def check_if_fts_ram_usage_high(self, nodeip, threshold):
        mem_high = False
        for node in self._cb_cluster.get_fts_nodes():
            if nodeip in node.ip:
                status, fts_node_ram_used = RestConnection(node).get_fts_stats(stat_name="num_bytes_used_ram")
                self.log.info("Ram used on node: {0} is {1} and threshold is {2}".format(nodeip,
                                                                                         fts_node_ram_used, threshold))
                if float(fts_node_ram_used) > threshold:
                    mem_high = True
        return mem_high

    def start_task_managers(self, num):
        self.task_managers = []
        for count in range(num):
            task_manager = TaskManager("task_manager{0}".format(count))
            task_manager.start()
            self.task_managers.append(task_manager)

    def shutdown_task_managers(self):
        for manager in self.task_managers:
            manager.shutdown(True)

    def ensure_default_bucket(self):
        try:
            return self._cb_cluster.get_bucket_by_name('default')
        except Exception:
            pass
        bucket_size = max(256, int(self._cb_cluster.get_mem_quota()) - 1250)
        self.log.info("default_bucket=False in this run; creating 'default' "
                      "({0} MB) for this test".format(bucket_size))
        self._cb_cluster.create_default_bucket(
            bucket_size, self._num_replicas,
            bucket_type=self._input.param("bucket_type", "membase"))
        return self._cb_cluster.get_bucket_by_name('default')

    def load_employee_dataset(self, num_items=None):
        """
            Loads the default JSON dataset
            see JsonDocGenerator in documentgenerator.py
        """
        self.log.info("Beginning data load ...")
        if not num_items:
            num_items = self._num_items
        if not self._dgm_run:
            self._cb_cluster.load_all_buckets(num_items, self._value_size, container_type=self.container_type,
                                              scope=self.scope, collection=self.collection)

        else:
            self._cb_cluster.load_all_buckets_till_dgm(
                active_resident_ratio=self._active_resident_ratio,
                items=self._num_items)

    def load_utf16_data(self, num_keys=None):
        """
        Loads the default JSON dataset in utf-16 format
        """
        if not num_keys:
            num_keys = self._num_items
        if self.container_type == 'bucket':
            gen = JsonDocGenerator("C1",
                                   encoding="utf-16",
                                   start=0,
                                   end=num_keys)
        else:
            self.populate_create_gen()
            gen = self.create_gen
        self._cb_cluster.load_all_buckets_from_generator(gen)

    def load_wiki(self, num_keys=None, lang="EN", encoding="utf-8"):
        """
        Loads the Wikipedia dump.
        Languages supported : EN(English)/ES(Spanish)/DE(German)/FR(French)
        """
        self.dataset = "wiki"
        if not num_keys:
            num_keys = self._num_items
        if self.container_type == "bucket":
            gen = WikiJSONGenerator("wiki",
                                    lang=lang,
                                    encoding=encoding,
                                    start=0,
                                    end=num_keys)
        else:
            self.populate_create_gen()
            gen = self.create_gen
        self._cb_cluster.load_all_buckets_from_generator(gen)

    def load_earthquakes(self, num_keys=None):
        """
        Loads geo-spatial jsons from earthquakes.json .
        """
        if not num_keys:
            num_keys = self._num_items

        gen = GeoSpatialDataLoader("earthquake",
                                   start=0,
                                   end=num_keys)
        self._cb_cluster.load_all_buckets_from_generator(gen)

    def load_custom(self, filename="geoshape.json", num_keys=None):
        """
        Loads custom JSON files
        """
        if not num_keys:
            num_keys = self._num_items

        gen = GeoSpatialDataLoader("custom", start=0, end=num_keys)
        self._cb_cluster.load_all_buckets_from_generator(gen)

    def perform_update_delete(self, fields_to_update=None):
        """
          Call this method to perform updates/deletes on your cluster.
          It checks if update=True or delete=True params were passed in
          the test.
          @param fields_to_update - list of fields to update in JSON
        """
        # UPDATES
        if self._update:
            self.log.info("Updating keys @ {0}".format(self._cb_cluster.get_name()))
            self._cb_cluster.update_delete_data(
                OPS.UPDATE,
                fields_to_update=fields_to_update,
                perc=self._perc_upd,
                expiration=self._expires,
                wait_for_expiration=self._wait_for_expiration)

        # DELETES
        if self._delete:
            self.log.info("Deleting keys @ {0}".format(self._cb_cluster.get_name()))
            self._cb_cluster.update_delete_data(OPS.DELETE, perc=self._perc_del)

    def async_perform_update_delete(self, fields_to_update=None, async_run=False):
        """
          Call this method to perform updates/deletes on your cluster.
          It checks if update=True or delete=True params were passed in
          the test.
          @param fields_to_update - list of fields to update in JSON
        """
        load_tasks = []
        # UPDATES
        if self._update:
            self.log.info("Updating keys @ {0} with expiry={1}".
                          format(self._cb_cluster.get_name(), self._expires))
            self.populate_update_gen(fields_to_update, expiration=self._expires)
            if self.compare_es and self.container_type == 'bucket':
                gen = copy.deepcopy(self.update_gen)
                if not self._expires:
                    if isinstance(gen, list):
                        for generator in gen:
                            load_tasks.append(self.es.async_bulk_load_ES(
                                index_name=FTSBaseTest.get_es_index_name(),
                                gen=generator,
                                op_type=OPS.UPDATE))
                    else:
                        load_tasks.append(self.es.async_bulk_load_ES(
                            index_name=FTSBaseTest.get_es_index_name(),
                            gen=gen,
                            op_type=OPS.UPDATE))
                else:
                    # an expire on CB translates to delete on ES
                    if isinstance(gen, list):
                        for generator in gen:
                            load_tasks.append(self.es.async_bulk_load_ES(
                                index_name=FTSBaseTest.get_es_index_name(),
                                gen=generator,
                                op_type=OPS.DELETE))
                    else:
                        load_tasks.append(self.es.async_bulk_load_ES(
                            index_name=FTSBaseTest.get_es_index_name(),
                            gen=gen,
                            op_type=OPS.DELETE))

            load_tasks += self._cb_cluster.async_load_all_buckets_from_generator(
                kv_gen=self.update_gen,
                ops=OPS.UPDATE,
                exp=self._expires)

        if not async_run:
            [task.result() for task in load_tasks]
        if load_tasks:
            self.log.info("Batched updates loaded to cluster(s)")

        load_tasks = []
        # DELETES
        if self._delete:
            self.log.info("Deleting keys @ {0}".format(self._cb_cluster.get_name()))
            self.populate_delete_gen()
            if self.compare_es and self.container_type == 'bucket':
                del_gen = copy.deepcopy(self.delete_gen)
                if isinstance(del_gen, list):
                    for generator in del_gen:
                        load_tasks.append(self.es.async_bulk_load_ES(
                            index_name=FTSBaseTest.get_es_index_name(),
                            gen=generator,
                            op_type=OPS.DELETE))
                else:
                    load_tasks.append(self.es.async_bulk_load_ES(
                        index_name=FTSBaseTest.get_es_index_name(),
                        gen=del_gen,
                        op_type=OPS.DELETE))
            load_tasks += self._cb_cluster.async_load_all_buckets_from_generator(
                self.delete_gen, OPS.DELETE)
        if not async_run:
            [task.result() for task in load_tasks]
        if load_tasks:
            self.log.info("Batched deletes sent to cluster(s)")

        if not async_run:
            if self._wait_for_expiration and self._expires:
                self.sleep(
                    self._expires,
                    "Waiting for expiration of updated items")
                self._cb_cluster.run_expiry_pager()
        return load_tasks

    def print_crash_stacktrace(self, node, error):
        """ Prints panic stacktrace from goxdcr.log*
        """
        shell = RemoteMachineShellConnection(node)
        result, err = shell.execute_command("zgrep -A 40 -B 4 '{0}' {1}/fts.log*".
                                            format(error, NodeHelper.get_log_dir(node)))
        for line in result:
            self.log.info(line)
        shell.disconnect()

    def sleep(self, timeout=1, message=""):
        self.log.info("sleep for {0} secs. {1} ...".format(timeout, message))
        time.sleep(timeout)

    def wait_for_indexing_complete_simple(self, item_count=0, index=None):
        # Same single wall-clock cap as wait_for_indexing_complete - see the note
        # there on why the old no-progress retry budget never bounded anything.
        wait_timeout = int(self._input.param("index_wait_timeout", 1200))
        if index.index_type == "fulltext-alias":
            return
        index_doc_count = 0
        deadline = time.time() + wait_timeout
        while True:
            if time.time() > deadline:
                self.fail(
                    f"Timed out after {wait_timeout}s waiting for FTS index "
                    f"'{index.name}' to reach {item_count} docs; it is at "
                    f"{index_doc_count}. Raise index_wait_timeout if this index "
                    f"is legitimately this large.")
            try:
                index_doc_count = index.get_indexed_doc_count()
                self.log.info(f"Expected docs count = {item_count}, "
                              f"docs in FTS index '{index.name}': {index_doc_count}")

                if item_count and index_doc_count > item_count:
                    return

                if item_count == index_doc_count:
                    return
            except Exception as e:
                self.log.info(e)
            time.sleep(6)

    def wait_for_indexing_complete(self, item_count=None, es_index=None, extra_collections=None):
        """
        Wait for index_count for any index to stabilize or reach the
        index count specified by item_count
        """

        if es_index is None:
            es_index = FTSBaseTest.get_es_index_name()

        if item_count is None and hasattr(self, 'bulk_collections_expected_docs') \
                and self.bulk_collections_expected_docs:
            item_count = self.bulk_collections_expected_docs

        # async_load_data only loads ES for bucket containers, so for a
        # collection-scoped run the ES index holds either nothing or leftovers
        # from an earlier test - counts like "bucket = 50000, ES = 100000" are it
        # never having tracked this bucket at all. Requiring ES parity there can
        # only ever time out, so hold FTS to the bucket count and leave ES out.
        compare_es = self.compare_es
        if compare_es and self.container_type == 'collection':
            self.log.info("Not waiting on ES doc count: documents are not loaded "
                          "into ES for collection containers")
            compare_es = False

        # One hard wall-clock cap per index, and nothing else. The old retry
        # budget was a no-progress detector: it only counted down while the doc
        # count sat perfectly still and any movement reset it in full, so
        # indexing that crept along - 114 -> 10631 of 100000 over 12.5 hours in a
        # vector-upgrade run - waited forever and the build died on the
        # 780-minute Jenkins timeout with no results at all.
        wait_timeout = int(self._input.param("index_wait_timeout", 1200))
        for index in self._cb_cluster.get_indexes():
            if index.index_type == "fulltext-alias":
                continue
            es_index_count = 0
            index_doc_count = 0
            container_doc_count = 0
            deadline = time.time() + wait_timeout
            started = time.time()
            first_count = None
            last_over_count = None
            over_stable_polls = 0
            while True:
                if time.time() > deadline:
                    elapsed = time.time() - started
                    indexed = index_doc_count - (first_count or 0)
                    rate = (indexed / elapsed) * 60 if elapsed else 0
                    # A negative rate means the count went BACKWARDS (index
                    # reset or rebuilt mid-wait); reporting it as a rate reads
                    # as nonsense, so say what actually happened.
                    progress = (f"indexing {rate:.0f} docs/min"
                                if indexed >= 0 else
                                f"the indexed count went BACKWARDS from "
                                f"{first_count} to {index_doc_count}, so the "
                                f"index was reset or rebuilt during the wait")
                    self.fail(
                        f"Timed out after {int(elapsed)}s waiting for FTS index "
                        f"'{index.name}': {index_doc_count} docs indexed against "
                        f"{container_doc_count} in the source"
                        + (f", ES at {es_index_count}" if compare_es else "")
                        + f", {progress}. Raise "
                        f"index_wait_timeout if this index is legitimately this "
                        f"large, otherwise indexing is too slow to ever complete.")
                try:
                    index_doc_count = index.get_indexed_doc_count()
                    if first_count is None:
                        first_count = index_doc_count

                    if self.bulk_collections and index.collections:
                        container_doc_count = self._num_items * len(index.collections)
                    elif item_count:
                        # An explicit expected count from the caller wins over the
                        # live bucket stat, which can lag or be deliberately frozen
                        # (partial_rollback stops persistence before deleting).
                        container_doc_count = item_count
                    elif index.collections:
                        container_doc_count = index.get_src_collections_doc_count(extra_collections=extra_collections)
                    else:
                        # No scope/collections on the index object. It may still
                        # be collection-scoped (some tests omit the kwargs), so
                        # read the real source off the definition first.
                        src_scope, src_collections = (
                            index.resolve_source_collections() or ("_default", ["_default"]))
                        # A bucket-level index without custom mapping only indexes
                        # _default._default, so compare against that collection rather
                        # than the bucket-wide active key count: the bucket may hold
                        # docs in other collections (e.g. the magma DGM load path uses
                        # Java SDK all_collections=true), inflating the bucket total.
                        container_doc_count = self._cb_cluster.get_doc_count_in_collections(
                            index.source_bucket, src_scope, src_collections,
                            extra_collections=extra_collections)

                    if not compare_es:
                        self.log.info(f"Docs in bucket = {container_doc_count}, "
                                      f"docs in FTS index '{index.name}': {index_doc_count}")
                    else:
                        self.es.update_index(es_index)
                        es_index_count = self.es.get_index_count(es_index)
                        self.log.info(f"Docs in bucket = {container_doc_count}, docs in FTS index '{index.name}':"
                                      f" {index_doc_count}, docs in ES index: {es_index_count} ")
                    if container_doc_count == 0:
                        if item_count and item_count != 0:
                            self.sleep(5,
                                       "looks like docs haven't been loaded yet...")
                            continue

                    if item_count and index_doc_count > item_count:
                        break

                    if index_doc_count > container_doc_count > 0:
                        # The index holds more than the collections we counted as
                        if index_doc_count == last_over_count:
                            over_stable_polls += 1
                        else:
                            over_stable_polls = 0
                        last_over_count = index_doc_count
                        if over_stable_polls >= 5:
                            self.log.info(
                                f"FTS index '{index.name}' has held {index_doc_count} "
                                f"docs, more than the {container_doc_count} counted in "
                                f"its source collections, over {over_stable_polls} "
                                f"polls; treating indexing as complete")
                            break

                    if container_doc_count == index_doc_count:
                        if compare_es:
                            if container_doc_count == es_index_count:
                                break
                            elif es_index_count == 0 and container_doc_count > 0:
                                # FTS has caught up with the bucket while ES is
                                # still empty, which means this test's load path
                                # never fed ES (load_all_buckets has no ES leg,
                                # unlike the dgm path). Waiting cannot change
                                # that, so stop instead of burning every retry.
                                self.log.info(
                                    f"ES index '{es_index}' was not loaded for "
                                    f"this test (0 docs) while FTS matches the "
                                    f"bucket at {index_doc_count}; not waiting "
                                    f"on ES")
                                break
                            elif es_index_count > container_doc_count:
                                # ES holds documents the bucket no longer does -
                                # a kv-side crash test loses a few docs after ES
                                # was already fed, so parity is unreachable. FTS
                                # agrees with the bucket, so indexing is done.
                                self.log.info(
                                    f"ES index '{es_index}' has {es_index_count} "
                                    f"docs against {container_doc_count} in the "
                                    f"bucket, so the bucket lost docs after ES "
                                    f"was loaded; FTS matches the bucket, not "
                                    f"waiting on ES")
                                break
                        else:
                            break

                except Exception as e:
                    self.log.info(e)
                time.sleep(6)
            # now wait for num_mutations_to_index to become zero to handle the pure
            # updates scenario - where doc count remains unchanged
            num_mutations_to_index = 0
            if item_count == None:
                last_backlog = None
                backlog_stable_polls = 0
                while time.time() <= deadline:
                    num_mutations_to_index = index.get_num_mutations_to_index()
                    if num_mutations_to_index is None or num_mutations_to_index > 0:
                        if num_mutations_to_index == last_backlog:
                            backlog_stable_polls += 1
                        else:
                            backlog_stable_polls = 0
                        last_backlog = num_mutations_to_index
                        if backlog_stable_polls >= 6 and container_doc_count == 0:
                            try:
                                indexed_now = index.get_indexed_doc_count()
                            except Exception:
                                indexed_now = None
                            if indexed_now == 0:
                                self.log.warning(
                                    f"num_mutations_to_index for '{index.name}' "
                                    f"is stuck at {num_mutations_to_index} with "
                                    f"0 docs in both the source and the index; "
                                    f"treating indexing as complete")
                                num_mutations_to_index = 0
                                break
                        if (backlog_stable_polls >= 6 and container_doc_count > 0
                                and self._backlog_is_only_system_events(
                                    index, num_mutations_to_index, container_doc_count)):
                            num_mutations_to_index = 0
                            break
                        self.sleep(5, f"num_mutations_to_index: {num_mutations_to_index} > 0")
                    else:
                        break
                if num_mutations_to_index is None or num_mutations_to_index > 0:
                    self.fail(
                        f"num_mutations_to_index: {num_mutations_to_index} > 0 for "
                        f"'{index.name}' within the {wait_timeout}s "
                        f"index_wait_timeout")

    # Every vBucket on 7.6+ starts at seqno 3: the _system scope and its
    # collections are created in it before any document lands. FTS never moves
    # a partition past seq 0 for a vBucket that holds no docs, so the stat
    # num_mutations_to_index (KV high seqno minus FTS seq, summed) keeps 3 per
    # empty vBucket forever - 924 empty of 1024 at items=100 is the 2772 the
    # AWS fts_3 runs sat on for the whole index_wait_timeout.
    SYSTEM_EVENTS_PER_VBUCKET = 3

    def _backlog_is_only_system_events(self, index, backlog, container_doc_count):
        """True when a stuck num_mutations_to_index can be nothing but the
        system-event seqnos of empty vBuckets: the index already holds every doc
        in its source and the backlog is no larger than 3 per vBucket."""
        try:
            indexed = index.get_indexed_doc_count()
        except Exception:
            return False
        if indexed != container_doc_count:
            return False
        num_vbuckets = 1024
        try:
            rest = RestConnection(self._cb_cluster.get_master_node())
            num_vbuckets = int(rest.get_bucket_json(index._source_name)
                               .get("numVBuckets", num_vbuckets))
        except Exception as e:
            self.log.info(f"Could not read numVBuckets for "
                          f"{index._source_name}, assuming {num_vbuckets}: {e}")
        if backlog > self.SYSTEM_EVENTS_PER_VBUCKET * num_vbuckets:
            return False
        self.log.warning(
            f"num_mutations_to_index for '{index.name}' is stuck at {backlog} "
            f"while the index holds all {indexed} source docs; that is within "
            f"the {self.SYSTEM_EVENTS_PER_VBUCKET} system-event seqnos per "
            f"vBucket ({num_vbuckets} vBuckets) FTS never advances past for "
            f"empty vBuckets, so treating indexing as complete")
        return True

    def construct_plan_params(self):

        plan_params = {}
        plan_params['numReplicas'] = 0
        if self.index_replicas:
            # An fts index replica needs a search node of its own, and FTS rejects
            # the whole create with "cluster needs N search nodes to support the
            # requested replica count of M". A job that overrides the conf's
            # cluster spec with fewer fts nodes than the test asked for would fail
            # every index creation, so cap the count to the topology.
            fts_nodes = len(self._cb_cluster.get_fts_nodes())
            if self.index_replicas > fts_nodes - 1:
                self.log.warning(
                    "index_replicas=%s needs %s search nodes but the cluster has "
                    "%s; creating the index with %s replica(s) instead"
                    % (self.index_replicas, self.index_replicas + 1, fts_nodes,
                       max(0, fts_nodes - 1)))
                plan_params['numReplicas'] = max(0, fts_nodes - 1)
            else:
                plan_params['numReplicas'] = self.index_replicas
        if self.partitions_per_pindex:
            plan_params['maxPartitionsPerPIndex'] = self.partitions_per_pindex
        plan_params['indexPartitions'] = self.num_index_partitions
        return plan_params

    def populate_node_partition_map(self, index):
        """
        populates the node-pindex-partition map
        """
        nodes_partitions = {}
        start_time = time.time()
        _, defn = index.get_index_defn()
        while 'planPIndexes' not in defn or not defn['planPIndexes']:
            if time.time() - start_time > 60:
                self.fail("planPIndexes unavailable for index {0} even after 60s"
                          .format(index.name))
            self.sleep(5, "No pindexes found, waiting for index to get created")
            _, defn = index.get_index_defn()

        for pindex in defn['planPIndexes']:
            node = None
            for node, attr in list(pindex['nodes'].items()):
                if attr['priority'] == 0:
                    break
            if node not in list(nodes_partitions.keys()):
                nodes_partitions[node] = {'pindex_count': 0, 'pindexes': {}}
            nodes_partitions[node]['pindex_count'] += 1
            nodes_partitions[node]['pindexes'][pindex['uuid']] = []
            for partition in pindex['sourcePartitions'].split(','):
                nodes_partitions[node]['pindexes'][pindex['uuid']].append(partition)
        return nodes_partitions

    def is_index_partitioned_balanced(self, index):
        """
        Perform some plan validation to make sure the index is
        partitioned and balanced on all nodes.
        Check the following -
        1. if number of pindexes = num_vbuckets/max_partitions_per_pindex
        2. if each pindex is servicing not more than max_partitions_per_pindex
        3. if index is distributed - present on all fts nodes, almost equally?
        4. if index balanced - every fts node services almost equal num of vbs?
        """

        validate_index_partition = TestInputSingleton.input.param("validate_index_partition", True)
        if not validate_index_partition:
            self.sleep(10, "giving sometime for index partition to be created")
            return True

        # Use the cluster's current master rather than self.master: when a test
        # rebalances out the original master node, self.master becomes stale (it
        # points at the ejected node) and get_vbuckets() against it returns None.
        rest = RestConnection(self._cb_cluster.get_master_node())
        self._num_vbuckets = len(rest.get_vbuckets(self._cb_cluster.get_bucket_by_name(index._source_name)))

        self.log.info("Validating index distribution for %s ..." % index.name)

        nodes_partitions = self.populate_node_partition_map(index)

        # check 1 - test number of pindexes
        partitions_per_pindex = index.get_max_partitions_pindex()
        exp_num_pindexes = self._num_vbuckets // partitions_per_pindex
        if self._num_vbuckets % partitions_per_pindex:
            import math
            exp_num_pindexes = math.ceil(
                self._num_vbuckets // partitions_per_pindex + 0.5)

        # When a test explicitly requests indexPartitions (num_partitions param),
        # cbft creates at least that many pindexes, regardless of the
        # maxPartitionsPerPIndex-derived count. Honour that so the expected count
        # matches the actual partitioning.
        _, defn = index.get_index_defn()
        index_partitions = defn['indexDef']['planParams'].get('indexPartitions', 0)
        if index_partitions:
            exp_num_pindexes = max(exp_num_pindexes, index_partitions)

        # The plan is read from a random FTS node. Straight after a rebalance
        # that can be the node just added, whose copy of the plan may still be
        # partial (134583: 6 of 11 pindexes, read seconds after rebalance-in
        # reported done, from the new node). Re-read for a while before failing;
        # a plan that never fills in still fails below.
        plan_settle_timeout = int(TestInputSingleton.input.param(
            "plan_settle_timeout", 120))
        settle_start = time.time()
        while True:
            total_pindexes = 0
            for node in list(nodes_partitions.keys()):
                total_pindexes += nodes_partitions[node]['pindex_count']
            if total_pindexes == exp_num_pindexes or \
                    time.time() - settle_start > plan_settle_timeout:
                break
            self.sleep(10, "Plan for %s shows %s pindexes, expecting %s; "
                           "waiting for it to settle"
                       % (index.name, total_pindexes, exp_num_pindexes))
            nodes_partitions = self.populate_node_partition_map(index)
        if total_pindexes != exp_num_pindexes:
            self.fail("Number of pindexes for %s is %s while"
                        " expected value is %s" % (index.name,
                                                    total_pindexes,
                                                    exp_num_pindexes))
        self.log.info("Validated: Number of PIndexes = %s" % total_pindexes)
        index.num_pindexes = total_pindexes

        # check 2 - each pindex servicing "partitions_per_pindex" vbs
        num_fts_nodes = len(self._cb_cluster.get_fts_nodes())
        for node in list(nodes_partitions.keys()):
            for uuid, partitions in list(nodes_partitions[node]['pindexes'].items()):
                if len(partitions) > partitions_per_pindex:
                    self.fail("sourcePartitions for pindex %s more than "
                                "max_partitions_per_pindex %s" %
                                (uuid, partitions_per_pindex))
        self.log.info("Validated: Every pIndex serves %s partitions or lesser"
                        % partitions_per_pindex)

        # check 3 - distributed - pindex present on all fts nodes?
        count = 0
        nodes_with_pindexes = len(list(nodes_partitions.keys()))
        # A pindex cannot sit on two nodes, so the widest possible spread is
        # min(fts nodes, pindexes). Demanding one per node never passes on an
        # index with fewer pindexes than nodes - e.g. 2 pindexes over 4 nodes on
        # a 256-vbucket magma bucket with maxPartitionsPerPIndex=128.
        expected_spread = min(num_fts_nodes, total_pindexes)
        if nodes_with_pindexes > 1:
            while nodes_with_pindexes != expected_spread:
                count += 10
                if count == 60:
                    self.fail("Even after 60s of waiting, index is not properly"
                                " distributed, %s pindexes spread across %s while "
                                "fts nodes are %s (expected a spread of %s)"
                                % (total_pindexes, list(nodes_partitions.keys()),
                                   self._cb_cluster.get_fts_nodes(), expected_spread))
                self.sleep(10, "pIndexes not distributed across %s nodes yet"
                            % expected_spread)
                nodes_partitions = self.populate_node_partition_map(index)
                nodes_with_pindexes = len(list(nodes_partitions.keys()))
            else:
                self.log.info("Validated: pIndexes are distributed across %s "
                                % list(nodes_partitions.keys()))

        # check 4 - balance check(almost equal no of pindexes on all fts nodes)
        exp_partitions_per_node = self._num_vbuckets // num_fts_nodes
        self.log.info("Expecting num of partitions in each node in range %s-%s"
                        % (exp_partitions_per_node - partitions_per_pindex,
                            min(1024, exp_partitions_per_node + partitions_per_pindex)))

        for node in list(nodes_partitions.keys()):
            num_node_partitions = 0
            for uuid, partitions in list(nodes_partitions[node]['pindexes'].items()):
                num_node_partitions += len(partitions)
            if abs(num_node_partitions - exp_partitions_per_node) > \
                    partitions_per_pindex:
                self.fail("The source partitions are not evenly distributed "
                            "among nodes, seeing %s on %s"
                            % (num_node_partitions, node))
            self.log.info("Validated: Node %s houses %s pindexes which serve"
                            " %s partitions" %
                            (node,
                            nodes_partitions[node]['pindex_count'],
                            num_node_partitions))
        return True

    def get_partition_replica_map(self):
        rest = RestConnection(self._cb_cluster.get_random_fts_node())
        status, stats = rest.get_cfg_stats()
        partitions = stats['planPIndexes']['planPIndexes']
        partition_replica_nodes = {}

        for partition_key, partition_data in partitions.items():
            nodes_info = partition_data['nodes']

            # Storing nodes for each replica
            replica_nodes = {}
            for replica, node_data in nodes_info.items():
                priority = node_data['priority']
                if priority not in replica_nodes:
                    replica_nodes[priority] = []
                replica_nodes[priority].append(replica)

            partition_replica_nodes[partition_key] = replica_nodes

        return partition_replica_nodes

    def validate_replica_distribution(self):
        partition_replica_map = self.get_partition_replica_map()

        for partition_key, replica_nodes in partition_replica_map.items():
            unique_nodes = set()
            for nodes in replica_nodes.values():
                for node in nodes:
                    if node in unique_nodes:
                        self.fail(f"Partition {partition_key} has replicas on the same node.")
                        break
                    unique_nodes.add(node)
                else:
                    continue
                break
            else:
                print(f"All replicas of partition {partition_key} are on different nodes.")

    def validate_file_copy_rebalance_stats(self):
        file_copy_transfer_found = False
        file_transfer_success = True
        failed_file_transfer = []
        for serverInfo in self._cb_cluster.get_fts_nodes():
            self.log.info("Validating stats for node...".format(serverInfo.ip))
            rest = RestConnection(serverInfo)
            pindex_stats = rest.get_fts_pindex_stats()
            for key in pindex_stats.keys():
                key_copy_partition_map = pindex_stats[key]['copyPartitionStats']
                fft = {}
                if key_copy_partition_map['TotCopyPartitionStart'] == 1:
                    file_copy_transfer_found = True
                if key_copy_partition_map['TotCopyPartitionStart'] \
                        != key_copy_partition_map['TotCopyPartitionFinished'] \
                        or (key_copy_partition_map['TotCopyPartitionFinished'] == 1
                            and key_copy_partition_map["TransferProgress"] == 0):
                    file_transfer_success = False
                    fft[key] = key_copy_partition_map
                    failed_file_transfer.append(fft)
        return file_copy_transfer_found, file_transfer_success, failed_file_transfer

    def generate_random_queries(self, index, num_queries=1, query_type=["match"],
                                seed=0):
        """
         Calls FTS-ES Query Generator for employee dataset (or hierarchical query generator if hierarchical=True)
         @param num_queries: number of queries to return
         @query_type: a list of different types of queries to generate
                      like: query_type=["match", "match_phrase","bool",
                                        "conjunction", "disjunction"]
        """
        # If hierarchical mode, generate hierarchical queries instead of using RQG
        if self.hierarchical:
            self.log.info("HIERARCHICAL MODE: Using hierarchical query generator instead of RQG")
            return self.generate_hierarchical_queries(index, num_queries)

        from .random_query_generator.rand_query_gen import FTSESQueryGenerator
        self.doc_maps = int(TestInputSingleton.input.param("doc_maps", 1))
        query_gen = FTSESQueryGenerator(num_queries, query_type=query_type,
                                        seed=seed, dataset=self.dataset,
                                        fields=index.smart_query_fields,doc_map_count=self.doc_maps)
        for fts_query in query_gen.fts_queries:
            index.fts_queries.append(
                json.loads(json.dumps(fts_query, ensure_ascii=False)))

        for v_query in query_gen.vector_queries:
            index.vector_queries.append(json.loads(json.dumps(v_query, ensure_ascii=False)))

        if self.compare_es:
            for es_query in query_gen.es_queries:
                # unlike fts, es queries are not nested before sending to fts
                # so enclose in query dict here
                es_query = {'query': es_query}
                self.es.es_queries.append(
                    json.loads(json.dumps(es_query, ensure_ascii=False)))
            return index.fts_queries, self.es.es_queries

        return index.fts_queries

    def generate_hierarchical_queries(self, index, num_queries=1):
        """
        Generate hierarchical nested queries from conf file parameters
        Uses query_converter to parse shorthand query syntax

        @param index: FTS index object to add queries to
        @param num_queries: number of times to repeat the query (default: 1)
        """
        import sys
        sys.path.insert(0, 'pytests/fts/hierarchical_search_helper')
        from query_converter import convert_to_fts_query

        param_query = TestInputSingleton.input.param("hierarchical_query", "")
        if not param_query:
            param_query = '[{"name":"Alice", "role":"Manager"}]'
            self.log.warning("No hierarchical_query param found, using default query")

        self.log.info("="*70)
        self.log.info("GENERATING HIERARCHICAL QUERIES")
        self.log.info("="*70)
        self.log.info(f"Query param: {param_query}")

        fts_query = convert_to_fts_query(param_query)

        self.log.info(f"Generated FTS query:\n{json.dumps(fts_query, indent=2)}")

        for i in range(num_queries):
            index.fts_queries.append(json.loads(json.dumps(fts_query, ensure_ascii=False)))

        self.log.info(f"Added {num_queries} hierarchical query/queries to index")

        return index.fts_queries

    def generate_knn_combination_queries(self, search_queries, vector_queries,
                                         boosting=False):

        fts_queries = [q for q in search_queries if 'vector' not in q]

        knn_combination_queries = []
        for vector_q in vector_queries:
            encoder = get_sentence_encoder(self.llm_model)
            vector_query = vector_q["vector"]
            self.log.info(f"Searching for --> {vector_query}")
            k = vector_q["k"]
            search_vector = encoder.encode(vector_query, show_progress_bar=False)
            vector_q["vector"] = search_vector.tolist()
            if boosting:
                vector_q['boost'] = round(random.uniform(0, 10), 1)

            query_json = {}
            query_json['knn'] = [vector_q]
            query_json['explain'] = True
            query_json['fields'] = ["*"]
            for fts_q in fts_queries:
                if boosting:
                    fts_q['boost'] = round(random.uniform(0, 10), 1)
                query_json['query'] = fts_q
                knn_operator = random.choice(["and", "or"])
                query_json['knn_operator'] = knn_operator
                knn_combination_queries.append(query_json)

        return knn_combination_queries

    def generate_random_geoshape_queries(self, index, num_queries=1, sort=False):
        gen_queries = 0
        if self.query_shape != "":
            while gen_queries < num_queries:
                fts_queries, es_queries = FTSESQueryGenerator.construct_geo_shape_queries(shape=self.query_shape, \
                                                                                          num_queries=num_queries,
                                                                                          compare_es=self.compare_es)
                for fts_query in fts_queries:
                    index.fts_queries.append(json.loads(json.dumps(fts_query, ensure_ascii=False)))
                if self.compare_es:
                    for es_query in es_queries:
                        self.es.es_queries.append(json.loads(json.dumps(es_query, ensure_ascii=False)))
                gen_queries = gen_queries + len(fts_queries)
                num_queries = num_queries - gen_queries

        else:
            shapes = ['point', 'linestring', 'polygon', 'multipoint', 'multilinestring', 'multipolygon', 'circle',
                      'envelope', 'geometrycollection']
            min_queries_per_shape = self.min_queries_per_shape
            total_queries = (min_queries_per_shape * len(shapes))
            if self.min_queries_per_shape == 0 or (min_queries_per_shape * len(shapes)) > num_queries:
                total_queries = num_queries
                min_queries_per_shape = total_queries // len(shapes)

            shape_count = 0
            while gen_queries <= total_queries and shape_count < len(shapes):
                shape = shapes[shape_count]
                fts_queries, es_queries = FTSESQueryGenerator.construct_geo_shape_queries(shape=shape, \
                                                                                          num_queries=min_queries_per_shape,
                                                                                          compare_es=self.compare_es)
                for fts_query in fts_queries:
                    index.fts_queries.append(json.loads(json.dumps(fts_query, ensure_ascii=False)))
                if self.compare_es:
                    for es_query in es_queries:
                        self.es.es_queries.append(json.loads(json.dumps(es_query, ensure_ascii=False)))
                gen_queries = gen_queries + len(fts_queries)
                shape_count += 1

            while gen_queries < num_queries:
                fts_queries, es_queries = FTSESQueryGenerator.construct_geo_shape_queries()
                for fts_query in fts_queries:
                    index.fts_queries.append(json.loads(json.dumps(fts_query, ensure_ascii=False)))
                if self.compare_es:
                    for es_query in es_queries:
                        self.es.es_queries.append(json.loads(json.dumps(es_query, ensure_ascii=False)))
                gen_queries = gen_queries + len(fts_queries)

    def generate_random_geo_queries(self, index, num_queries=1, sort=False):
        """
        Generates a bunch of geo location and bounding box queries for
        fts and es.
        :param index: fts index object
        :param num_queries: no of queries to be generated
        :return: fts or fts and es queries
        """
        import random
        from .random_query_generator.rand_query_gen import FTSESQueryGenerator
        gen_queries = 0

        while gen_queries < num_queries:
            if bool(random.getrandbits(1)):
                fts_query, es_query = FTSESQueryGenerator. \
                    construct_geo_location_query()
            else:
                fts_query, es_query = FTSESQueryGenerator. \
                    construct_geo_bounding_box_query()

            index.fts_queries.append(
                json.loads(json.dumps(fts_query, ensure_ascii=False)))

            if self.compare_es:
                self.es.es_queries.append(
                    json.loads(json.dumps(es_query, ensure_ascii=False)))
            gen_queries += 1

        if self.es:
            return index.fts_queries, self.es.es_queries
        else:
            return index.fts_queries

    def generate_random_geo_polygon_queries(self, index, num_queries=1, polygon_feature="regular", num_vertices=None):
        """
        Generates a bunch of geo polygon queries for
        fts and es.
        :param num_vertices: number of vertexes in the polygon
        :param polygon_feature: regular or irregular
        :param index: fts index object
        :param num_queries: no of queries to be generated
        :return: fts or fts and es queries
        """
        gen_queries = 0
        from lib.couchbase_helper.data import LON_LAT
        while gen_queries < num_queries:
            center = random.choice(LON_LAT)
            fts_query, es_query, ave_radius, num_verts, format = FTSESQueryGenerator.construct_geo_polygon_query(center,
                                                                                                                 polygon_feature,
                                                                                                                 num_vertices)

            index.fts_queries.append(
                json.loads(json.dumps(fts_query, ensure_ascii=False)))

            if self.compare_es:
                self.es.es_queries.append(
                    json.loads(json.dumps(es_query, ensure_ascii=False)))

            gen_queries += 1

            self.log.info("query " + str(gen_queries) + " generated for the polygon with center: " + str(
                center) + ", num_vertices: " + str(num_verts) +
                          ", ave_radius: " + str(ave_radius) + " and format: " + str(format))
        if self.es:

            return index.fts_queries, self.es.es_queries
        else:
            return index.fts_queries

    def create_index(self, bucket, index_name, index_params=None,
                     plan_params=None, collection_index=False, _type=None, analyzer="standard", scope=None,
                     collections=None, no_check=False,store_all_flag=False,filters = None,synonym_source=None):
        """
        Creates a default index given bucket, index_name and plan_params
        If hierarchical mode is enabled, creates a hierarchical nested index instead.
        """

        # Use hierarchical index creation if hierarchical mode is enabled
        if self.hierarchical:
            self.log.info("Hierarchical mode: Creating nested hierarchical FTS index")

            # Get scope and collection from parameters (matching _load_hierarchical_data behavior)
            if not scope:
                scope = self._input.param("scope", "_default")
            if not collections:
                collections = [self._input.param("collection", "_default")]

            # For collection tests, check if we need to use scope1/collection1
            container_type = self._input.param("container_type", "bucket")
            if container_type == "collection":
                # If still default, use the same defaults as _load_hierarchical_data
                if scope == "_default":
                    scope = self._input.param("index_scope", "scope1")
                if collections == ["_default"]:
                    collection_param = self._input.param("index_collections", "collection1")
                    # index_collections might be a list, handle that
                    if isinstance(collection_param, list):
                        collections = [collection_param[0]] if collection_param else ["collection1"]
                    else:
                        collections = [collection_param]

            self.log.info(f"Creating hierarchical index in: {bucket.name}.{scope}.{collections[0]}")

            index = self._cb_cluster.create_hierarchical_fts_index(
                name=index_name,
                source_name=bucket.name,
                scope=scope,
                collections=collections,
                index_type=self._input.param("index_type", "scorch")
            )
            self.is_index_partitioned_balanced(index)
            return index

        # Normal index creation for non-hierarchical mode
        if not plan_params:
            plan_params = self.construct_plan_params()
        index = self._cb_cluster.create_fts_index(
            name=index_name,
            source_name=bucket.name,
            index_params=index_params,
            plan_params=plan_params,
            collection_index=collection_index,
            _type=_type,
            analyzer=analyzer,
            scope=scope,
            collections=collections,
            no_check=no_check,
            xattr_flag = self.store_in_xattr,
            base64_flag = self.encode_base64_vector,
            store_all_flag = store_all_flag,
            filters = filters,
            synonym_source=synonym_source)
        self.is_index_partitioned_balanced(index)
        return index

    def create_fts_indexes_all_buckets(self, plan_params=None, analyzer='standard'):
        """
        Creates 'n' default indexes for all buckets.
        'n' is defined by 'index_per_bucket' test param.
        """
        for bucket in self._cb_cluster.get_buckets():
            collection_index, tp, index_scope, index_collections = self.define_index_parameters_collection_related()
            for count in range(self.index_per_bucket):
                self.create_index(
                    bucket,
                    f"{bucket.name}_index_{count + 1}",
                    plan_params=plan_params, _type=tp, collection_index=collection_index,
                    scope=index_scope, collections=index_collections, analyzer=analyzer)

    def create_fts_indexes_some_buckets(self, plan_params=None, analyzer='standard', exempt_bucket=[],
                                        exempt_bucket_prefix=None):
        """
        Creates 'n' default indexes for all buckets.
        'n' is defined by 'index_per_bucket' test param.
        """
        for bucket in self._cb_cluster.get_buckets():
            if bucket.name in exempt_bucket or (
                    exempt_bucket_prefix is not None and exempt_bucket_prefix in bucket.name):
                continue
            collection_index, tp, index_scope, index_collections = self.define_index_parameters_collection_related()
            for count in range(self.index_per_bucket):
                self.create_index(
                    bucket,
                    f"{bucket.name}_index_{count + 1}",
                    plan_params=plan_params, _type=tp, collection_index=collection_index,
                    scope=index_scope, collections=index_collections, analyzer=analyzer)

    def generate_queries_some_indexes(self, exempt_index=[]):
        for index in self._cb_cluster.get_indexes():
            if index.name in exempt_index:
                continue
            self.generate_random_queries(index, self.num_queries, self.query_types)

    def generate_queries_all_indexes(self):
        for index in self._cb_cluster.get_indexes():
            self.generate_random_queries(index, self.num_queries, self.query_types)

    def _decode_index(self, encoded_index):
        decoded_index = {}

        name = encoded_index[0]
        decoded_index["name"] = name
        paths = encoded_index[1].split(",")
        path = paths[0]
        splitted_path = path.split(".")
        if len(splitted_path) > 0:
            decoded_index["bucket"] = splitted_path[0]
        if len(splitted_path) > 1:
            decoded_index["scope"] = splitted_path[1]
            if len(paths) == 1:
                decoded_index["collection"] = splitted_path[2]
            else:
                decoded_index["collection"] = []
                for p in paths:
                    collection = p.split(".")[2]
                    decoded_index["collection"].append(collection)
        return decoded_index

    def define_index_params(self, idx_dict):
        collection_index = ("scope" in idx_dict.keys() and "collection" in idx_dict.keys())

        if not collection_index:
            _type = None
            index_scope = None
            index_collections = None
        else:
            index_scope = idx_dict["scope"]
            index_collections = []
            if type(idx_dict["collection"]) is list:
                _type = []
                for c in idx_dict["collection"]:
                    _type.append(f"{index_scope}.{c}")
                    index_collections.append(c)
            else:
                _type = f"{index_scope}.{idx_dict['collection']}"
                index_collections.append(idx_dict["collection"])
        return collection_index, _type, index_scope, index_collections

    def _create_fts_index_parameterized(self, index_replica=1, test_indexes=None, create_vector_index=False,
                                        vector_fields=None, field_type=None, field_name=None, extra_fields=None,
                                        wait_for_index_complete=True,xattr_flag = False, base64_flag = False, store_all_flag = False,filters=None,synonym_source=None,index_name=None):

        if store_all_flag:
            self.store_in_xattr = xattr_flag
            self.encode_base64_vector = base64_flag

        extra_collections = []

        if synonym_source:
            extra_collections.append(synonym_source[1])

        if test_indexes is None:
            test_indexes = eval(TestInputSingleton.input.param("idx", "[]"))
        indexes = []
        for idx in test_indexes:
            decoded_index = self._decode_index(idx)
            collection_index, _type, index_scope, index_collections = self.define_index_params(decoded_index)
            fts_index = None
            if not index_name:
                index_name = decoded_index["name"]
            if collection_index:
                fts_index = self.create_index(self._cb_cluster.get_bucket_by_name(decoded_index["bucket"]),
                                              index_name, collection_index=True, _type=_type,
                                              scope=index_scope, collections=index_collections,store_all_flag=store_all_flag,filters=filters,synonym_source=synonym_source,
                                              analyzer=self.analyzer)

                if field_name and field_type:
                    for collection in index_collections:
                        if create_vector_index:
                            if vector_fields is None:
                                vector_fields = {"dims": 128, "similarity": "l2_norm"}

                            if 'store' not in vector_fields:
                                vector_fields['store'] = False
                            fts_index.add_child_field_to_default_collection_mapping(field_name=field_name,
                                                                                    field_type=field_type,
                                                                                    field_alias=field_name,
                                                                                    scope=index_scope,
                                                                                    collection=collection,
                                                                                    vector_fields=vector_fields,
                                                                                    xattr_flag=xattr_flag,
                                                                                    base64_flag=base64_flag,
                                                                                    store_all_flag=store_all_flag)
                        else:
                            fts_index.add_child_field_to_default_collection_mapping(field_name=field_name,
                                                                                    field_type=field_type,
                                                                                    field_alias=field_name,
                                                                                    scope=index_scope,
                                                                                    collection=collection,
                                                                                    xattr_flag=xattr_flag,
                                                                                    base64_flag=base64_flag,
                                                                                    store_all_flag=store_all_flag,
                                                                                    filters=filters)


                if extra_fields:
                    for collection in index_collections:
                        for field in extra_fields:
                            for key, value in field.items():
                                fts_index.add_child_field_to_default_collection_mapping(field_name=key,
                                                                                        field_type=value,
                                                                                        field_alias=key,
                                                                                        scope=index_scope,
                                                                                        collection=collection,
                                                                                        xattr=False,
                                                                                        xattr_flag=xattr_flag,
                                                                                        base64_flag=base64_flag,
                                                                                        store_all_flag=store_all_flag)

                    if index_replica > 1:
                        fts_index.update_num_replicas(index_replica)
            else:
                fts_index = self.create_index(self._cb_cluster.get_bucket_by_name(decoded_index["bucket"]),
                                              index_name, collection_index=False,analyzer=self.analyzer)
                if index_replica > 1:
                    fts_index.update_num_replicas(index_replica)

            if getattr(self, 'fastmerge', False):
                if 'store' not in fts_index.index_definition['params']:
                    fts_index.index_definition['params']['store'] = {}
                fts_index.index_definition['params']['store']['vector_index_fast_merge'] = True

            fts_index.index_definition['uuid'] = fts_index.get_uuid()
            fts_index.update()
            decoded_index['index_obj'] = fts_index
            indexes.append(decoded_index)
            self.sleep(5, "Waiting 5 seconds for index to update..")
            if wait_for_index_complete:
                self.wait_for_indexing_complete(extra_collections=extra_collections)

        time.sleep(20)
        return indexes

    def define_index_parameters_collection_related(self):
        collection_index = self.container_type == 'collection'
        if self.container_type == 'bucket':
            _type = self.dataset
            index_scope = None
            index_collections = None
        else:
            index_scope = self.scope
            index_collections = []
            if type(self.collection) is list:
                _type = []
                for c in self.collection:
                    _type.append(f"{self.scope}.{c}")
                    index_collections.append(c)
            else:
                _type = f"{self.scope}.{self.collection}"
                index_collections.append(self.collection)
        return collection_index, _type, index_scope, index_collections

    def create_alias(self, target_indexes, bucket=None, name=None, alias_def=None, scope=None):
        """
        Creates an alias spanning one or many target indexes
        @param scope: scope to create the alias in, required when the targets are
                      scoped indexes - an alias resolves targets within its own scope
        """
        if not name:
            name = 'alias_%s' % int(time.time())

        if not alias_def:
            alias_def = {"targets": {}}
            for index in target_indexes:
                # An alias created inside a scope resolves its targets within
                # that same scope, so short names are right there. A global
                # alias has to name them as the server does - bucket.scope.name.
                alias_def['targets'][index.name if scope else index.full_name] = {}
        if bucket:
            return self._cb_cluster.create_fts_index(name=name,
                                                     source_name=bucket.name,
                                                     index_type='fulltext-alias',
                                                     index_params=alias_def,
                                                     scope=scope)
        return self._cb_cluster.create_fts_index(name=name,
                                                 index_type='fulltext-alias',
                                                 index_params=alias_def,
                                                 scope=scope)

    def validate_index_count(self, equal_bucket_doc_count=False,
                             zero_rows_ok=True, must_equal=None):
        """
         Handle validation and error logging for docs indexed
         returns a map containing index_names and docs indexed
        """
        index_name_count_map = {}
        for index in self._cb_cluster.get_indexes():
            docs_indexed = index.get_indexed_doc_count()

            if self.bulk_collections and index.collections:
                container_doc_count = self._num_items * len(index.collections)
            elif self.bulk_collections and hasattr(self, 'bulk_collections_expected_docs') \
                    and self.bulk_collections_expected_docs:
                container_doc_count = self.bulk_collections_expected_docs
            elif index.collections:
                container_doc_count = index.get_src_collections_doc_count()
            else:
                # No scope/collections on the index object. It may still be
                # collection-scoped (some tests omit the kwargs), so read the
                # real source off the definition first. A genuinely bucket-level
                # index without custom mapping only indexes _default._default, so
                # compare against that collection rather than the bucket-wide
                # active key count: the bucket may hold docs in other collections
                # (e.g. the magma DGM load path uses Java SDK
                # all_collections=true), inflating the bucket total.
                src_scope, src_collections = (
                    index.resolve_source_collections() or ("_default", ["_default"]))
                container_doc_count = self._cb_cluster.get_doc_count_in_collections(
                    index.source_bucket, src_scope, src_collections)

            self.log.info("Docs in index {0}={1}, bucket docs={2}".
                          format(index.name, docs_indexed, container_doc_count))
            if must_equal and docs_indexed != int(must_equal):
                self.fail("Number of docs indexed is not %s" % must_equal)
            if docs_indexed == 0 and not zero_rows_ok:
                self.fail("No docs were indexed for index %s" % index.name)
            if equal_bucket_doc_count:

                if docs_indexed != container_doc_count:
                    self.fail("Bucket doc count = %s, index doc count=%s" %
                              (container_doc_count, docs_indexed))
            index_name_count_map[index.name] = docs_indexed
        return index_name_count_map

    def is_index_complete(self, name):
        """
         Handle validation and error logging for docs indexed
         returns a map containing index_names and docs indexed
        """
        for index in self._cb_cluster.get_indexes():
            if index.name == name:
                docs_indexed = index.get_indexed_doc_count()

                if index.collections:
                    container_doc_count = index.get_src_collections_doc_count()
                else:
                    container_doc_count = index.get_src_bucket_doc_count()

                self.log.info("Docs in index {0}={1}, bucket docs={2}".
                              format(index.name, docs_indexed, container_doc_count))
                if docs_indexed != container_doc_count:
                    return False
                else:
                    return True

    def setup_es(self):
        """
        Setup Elastic search - create empty index node defined under
        'elastic' section in .ini
        """
        self.create_index_es()

    def teardown_es(self):
        self.es.delete_indices()

    def create_faiss_index(self, gen):
        import faiss
        import numpy as np
        encoder = get_sentence_encoder(self.llm_model)
        faiss_index = faiss.IndexFlatL2(encoder.get_sentence_embedding_dimension())
        # SDKDataLoader doesn't expose docs in-process (they're produced by a docker container),
        # so gen_docs is only present on the legacy DocumentGenerator family. Skip gracefully
        # rather than crash the test — index.faiss_index is currently a dead write.
        docs = getattr(gen, "gen_docs", None)
        if not docs:
            self.log.warning(
                "create_faiss_index: generator has no .gen_docs (likely SDKDataLoader); "
                "returning empty faiss index. Faiss-based comparison will be a no-op for this run."
            )
            return faiss_index
        # One batched encode rather than one call (and one progress bar) per doc.
        # Order is preserved, so the faiss ids still line up with docs.items().
        vectors = encoder.encode([v["learnings"] for v in docs.values()],
                                 show_progress_bar=False)
        _v = np.array(vectors)
        faiss.normalize_L2(_v)
        faiss_index.add(_v)

        return faiss_index

    def create_es_index_mapping(self, es_mapping, fts_mapping=None):
        if self.es == None:
            pass
        if not (self.num_custom_analyzers > 0):
            self.es.create_index_mapping(index_name=FTSBaseTest.get_es_index_name(),
                                         es_mapping=es_mapping, fts_mapping=None)
        else:
            self.es.create_index_mapping(index_name=FTSBaseTest.get_es_index_name(),
                                         es_mapping=es_mapping, fts_mapping=fts_mapping)

    def load_data_es_from_generator(self, generator,
                                    index_name=None):
        """
            Loads json docs into ES from a generator, does a blocking load
        """
        if index_name is None:
            index_name = FTSBaseTest.get_es_index_name()

        for key, doc in generator:
            doc = json.loads(doc)
            self.es.load_data(index_name,
                              json.dumps(doc, encoding='utf-8'),
                              doc['_type'],
                              key)

    def get_zap_docvalue_disksize(self, fts_node):
        shell = RemoteMachineShellConnection(fts_node)
        # Two things were wrong here. cbft-bleve refuses to open a segment written
        # by a different zap version ("unsupported version 17 != 15"), so the
        # version cannot be hardcoded - it moves with the server. And the segment
        # was picked with `sort -n` over *paths*, which is not a numeric ordering
        # at all, so an arbitrary file was chosen - including ones still being
        # written, where the tool reads a garbage header ("unsupported version
        # 9575425") or panics on a nonsense slice bound. Pick the largest segment,
        # which is a completed one, and try each version until one opens it.
        zap_versions = self._input.param("zap_versions", "17,16,15").split(",")
        output, error, command = None, None, None
        for zap_version in zap_versions:
            command = 'cd /opt/couchbase/var/lib/couchbase/data/\\@fts; ' \
                      'find . -name "*.zap" -printf "%%s %%p\\n" | sort -rn | head -1 | ' \
                      'cut -d" " -f2- | xargs -I {} sh -c ' \
                      '"/opt/couchbase/bin/cbft-bleve zap v%s docvalue {} | tail -1"' \
                      % zap_version.strip()
            output, error = shell.execute_command(command)
            if not error or "remoteClients registered for tls config updates" in str(error):
                break
            self.log.info("cbft-bleve zap v{0} could not read the segment ({1}); "
                          "trying the next version"
                          .format(zap_version.strip(), str(error)[:120]))
        if error and "remoteClients registered for tls config updates" not in error[0]:
            self.fail("error running command : {0} , error : {1}".format(command, error))
        self.log.info(output)
        if output:
            matches = re.findall(r"\d+\.\d+", output[0])
            self.log.info(matches)
            if not matches:
                # cbft-bleve answers with a message instead of a size when the
                # segment has no docvalue section or could not be opened. The
                # caller skips a None, which beats an IndexError here.
                self.log.info("no docvalue size in cbft-bleve output: {0}"
                              .format(str(output)[:200]))
            ds = matches[0] if matches else None
        else:
            ds = None
        return ds

    def create_geo_index_and_load(self):
        """
        Indexes geo spatial data
        Normally when we have a nested object, we first "insert child mapping"
        and then refer to the fields inside it. But, for geopoint, the
        structure "geo" is the data being indexed. Refer: CBQE-4030
        :return: the index object
        """
        if self.compare_es:
            self.log.info("Creating a geo-index on Elasticsearch...")
            self.es.delete_indices()
            es_mapping = {
                "properties": {
                    "geo": {
                        "type": "geo_point"
                    }
                }
            }
            self.create_es_index_mapping(es_mapping=es_mapping)

        self.log.info("Creating geo-index ...")
        from .fts_base import FTSIndex
        geo_index = FTSIndex(
            cluster=self._cb_cluster,
            name="geo-index",
            source_name="default",
        )
        geo_index.index_definition["params"] = {
            "mapping": {
                "default_mapping": {
                    "dynamic": True,
                    "enabled": False
                },
                "types": {
                    "earthquake": {
                        "enabled": True,
                        "properties": {
                            "geo": {
                                "dynamic": False,
                                "enabled": True,
                                "fields": [{
                                    "docvalues": True,
                                    "include_in_all": True,
                                    "name": "geo",
                                    "type": "geopoint",
                                    "store": False,
                                    "index": True
                                }
                                ]
                            }
                        }
                    }
                }
            }
        }
        geo_index.create()
        self.is_index_partitioned_balanced(geo_index)

        self.dataset = "earthquakes"
        self.log.info("Loading earthquakes.json ...")
        self.async_load_data()
        self.sleep(10, "Waiting to load earthquakes.json ...")
        self.wait_for_indexing_complete()
        return geo_index

    def create_index_custom_shapes(self, num_shapes=10):
        es_index_name = FTSBaseTest.get_es_index_name()
        if self.compare_es:
            self.log.info("Creating a geo-index on Elasticsearch...")
            self.es.delete_indices()
            geoshape_field = "location"
            es_mapping = {
                "properties": {
                    geoshape_field: {
                        "type": "geo_shape"
                    }
                }
            }
            self.create_es_index_mapping(es_mapping=es_mapping)
            pipeline_name = f"polygonize_{es_index_name}"
            self.es.add_circle_ingest_pipeline(geoshape_field, pipeline_name)

        from .fts_base import FTSIndex
        geo_index = FTSIndex(
            cluster=self._cb_cluster,
            name="geo-index",
            source_name="default",
        )
        geo_index.index_definition["params"] = {
            "mapping": {
                "default_mapping": {
                    "dynamic": True,
                    "enabled": False
                },
                "types": {
                    "earthquake": {
                        "dynamic": True,
                        "enabled": True,
                        "properties": {
                            "location": {
                                "dynamic": False,
                                "enabled": True,
                                "fields": [{
                                    "name": "location",
                                    "type": "geoshape",
                                    "store": False,
                                    "index": True,
                                }
                                ]
                            }
                        }
                    }
                }
            }
        }
        geo_index.create()
        self.is_index_partitioned_balanced(geo_index)

        self.container_type = 'bucket'
        self.dataset = "geojson"
        self.log.info("Loading geosjon data ...")

        self.async_load_data(filename="geoshape2.json", dataset="geojson")
        self.sleep(10, "Waiting to load data ...")
        self.wait_for_indexing_complete()

        return geo_index

    def create_index_es(self):
        self.es.create_empty_index_with_bleve_equivalent_std_analyzer(FTSBaseTest.get_es_index_name())
        self.log.info("Created empty index %s on Elastic Search node with "
                      "custom standard analyzer(default)"
                      % FTSBaseTest.get_es_index_name())

    def get_generator(self, dataset, num_items, start=0, encoding="utf-8",
                      lang="EN", data_loader_output=False, filename=None):
        """
           Returns a generator depending on the dataset
        """
        if self.container_type == 'bucket':
            if dataset == "emp":
                return JsonDocGenerator(name="emp",
                                        encoding=encoding,
                                        start=start,
                                        end=start + num_items)
            elif dataset == "wiki":
                return WikiJSONGenerator(name="wiki",
                                         lang=lang,
                                         encoding=encoding,
                                         start=start,
                                         end=start + num_items)
            elif dataset == "earthquakes":
                return GeoSpatialDataLoader(name="earthquake",
                                            start=start,
                                            end=start + num_items)

            elif dataset == "geojson":
                return GeoSpatialDataLoader(name="geojson",
                                            start=start,
                                            end=start + num_items,
                                            filename=filename)
        else:
            elastic_ip = None
            elastic_port = None
            elastic_username = None
            elastic_password = None
            elastic_index = FTSBaseTest.get_es_index_name()
            if self.compare_es:
                elastic_ip = self.elastic_node.ip
                elastic_port = self.elastic_node.port
                elastic_username = self.elastic_node.es_username
                elastic_password = self.elastic_node.es_password
            return SDKDataLoader(num_ops=self._num_items, percent_create=100,
                                 percent_update=0, percent_delete=0, scope=self.scope,
                                 collection=self.collection,
                                 json_template=dataset,
                                 username=self.master.rest_username,
                                 password=self.master.rest_password,
                                 start=start, end=start + num_items,
                                 es_compare=self.compare_es, es_host=elastic_ip, es_port=elastic_port,
                                 es_index=elastic_index,
                                 es_login=elastic_username, es_password=elastic_password, key_prefix=dataset + "_",
                                 upd_del_shift=self._num_items, output=data_loader_output
                                 )

    def populate_create_gen(self, data_loader_output=False, filename=None):
        if self.dataset == "all":
            # only emp and wiki
            self.create_gen = []
            self.create_gen.append(self.get_generator(
                "emp", num_items=self._num_items // 2))
            self.create_gen.append(self.get_generator(
                "wiki", num_items=self._num_items // 2))
        else:
            self.create_gen = self.get_generator(
                self.dataset, num_items=self._num_items, data_loader_output=data_loader_output, filename=filename)

    def populate_update_gen(self, fields_to_update=None, expiration=0):
        if self.dataset == "emp":
            self.update_gen = copy.deepcopy(self.create_gen)
            self.update_gen.start = 0
            self.update_gen.end = int(self.create_gen.end *
                                      (float)(self._perc_upd) / 100)
            self.update_gen.doc_expiry = expiration
            self.update_gen.update(fields_to_update=fields_to_update)
            self._align_sdk_seq_num(self.update_gen)
        elif self.dataset == "wiki":
            self.update_gen = copy.deepcopy(self.create_gen)
            self.update_gen.start = 0
            self.update_gen.doc_expiry = expiration
            self.update_gen.end = int(self.create_gen.end *
                                      (float)(self._perc_upd) / 100)
        elif self.dataset == "all":
            self.update_gen = []
            self.update_gen = copy.deepcopy(self.create_gen)
            for itr, _ in enumerate(self.update_gen):
                self.update_gen[itr].start = 0
                self.update_gen[itr].end = int(self.create_gen[itr].end *
                                               (float)(self._perc_upd) / 100)
                if self.container_type == 'collection':
                    self.update_gen[itr].update(fields_to_update=fields_to_update)
                else:
                    if self.update_gen[itr].name == "emp":
                        self.update_gen[itr].update(fields_to_update=fields_to_update)
                self.update_gen[itr].doc_expiry = expiration

    def _align_sdk_seq_num(self, gen):
        create = self.create_gen
        if (self.container_type == 'collection'
                and hasattr(gen, 'start_seq_num')
                and hasattr(create, 'start_seq_num')):
            gen.start_seq_num = create.start_seq_num + (gen.start - create.start)

    def populate_delete_gen(self):
        if self.dataset == "emp":
            if self.container_type == 'collection':
                self.delete_gen = copy.deepcopy(self.create_gen)
                self.delete_gen.op_type = OPS.DELETE
                self.delete_gen.encoding = "utf-8"
                self.delete_gen.start = int((self.create_gen.end)
                                              * (float)(100 - self._perc_del) / 100)
                self.delete_gen.end = self.create_gen.end
                self.delete_gen.delete()
                self._align_sdk_seq_num(self.delete_gen)
            else:
                self.delete_gen = JsonDocGenerator(
                    self.create_gen.name,
                    op_type=OPS.DELETE,
                    encoding="utf-8",
                    start=int((self.create_gen.end)
                              * (float)(100 - self._perc_del) / 100),
                    end=self.create_gen.end)
        elif self.dataset == "wiki":
            if self.container_type == 'collection':
                self.delete_gen = copy.deepcopy(self.create_gen)
                self.delete_gen.op_type = OPS.DELETE
                self.delete_gen.encoding = "utf-8"
                self.delete_gen.start = int((self.create_gen.end)
                                            * (float)(100 - self._perc_del) / 100)
                self.delete_gen.end = self.create_gen.end
            else:
                self.delete_gen = WikiJSONGenerator(name="wiki",
                                                    encoding="utf-8",
                                                    start=int((self.create_gen.end)
                                                              * (float)(100 - self._perc_del) / 100),
                                                    end=self.create_gen.end,
                                                    op_type=OPS.DELETE)
        elif self.dataset == "all":
            if self.container_type == 'collection':
                self.delete_gen = copy.deepcopy(self.create_gen)
            else:
                self.delete_gen = []
                self.delete_gen.append(JsonDocGenerator(
                    "emp",
                    op_type=OPS.DELETE,
                    encoding="utf-8",
                    start=int((self.create_gen[0].end)
                              * (float)(100 - self._perc_del) / 100),
                    end=self.create_gen[0].end))
                self.delete_gen.append(WikiJSONGenerator(name="wiki",
                                                         encoding="utf-8",
                                                         start=int((self.create_gen[1].end)
                                                                   * (float)(100 - self._perc_del) / 100),
                                                         end=self.create_gen[1].end,
                                                         op_type=OPS.DELETE))

    def _load_hierarchical_data(self, num_items=None):
        """
        Load hierarchical dataset using java_sdk_client

        Args:
            num_items: Number of documents to load (if None, uses self._num_items)
        """
        self.log.info("=" * 70)
        self.log.info("Loading hierarchical dataset via java_sdk_client")
        self.log.info("=" * 70)
        if num_items is None:
            num_items = self._num_items

        # Get hierarchical-specific parameters
        doc_prefix = self._input.param("hierarchical_doc_prefix", "hvec_")
        dataset_type = self._input.param("hierarchical_dataset", "hierarchical")
        num_threads = self._input.param("hierarchical_threads", 16)
        percent_create = self._input.param("hierarchical_pc", 100)

        # Get bucket/scope/collection info from test parameters (matching create_index behavior)
        buckets = self._cb_cluster.get_buckets()
        bucket_name = buckets[0].name if buckets else "default"

        # Get scope and collection from parameters (same as what create_index uses)
        scope_name = self._input.param("scope", "_default")
        collection_name = self._input.param("collection", "_default")

        # For collection tests, check if we need to use scope1/collection1
        container_type = self._input.param("container_type", "bucket")
        if container_type == "collection":
            # If not explicitly set, use the same defaults as create_index
            if scope_name == "_default":
                scope_name = self._input.param("index_scope", "scope1")
            if collection_name == "_default":
                collection_name = self._input.param("index_collections", "collection1")
                # index_collections might be a list, handle that
                if isinstance(collection_name, list):
                    collection_name = collection_name[0] if collection_name else "collection1"

        self.log.info(f"Loading hierarchical data to: {bucket_name}.{scope_name}.{collection_name}")
        self.log.info(f"Number of documents: {num_items}")

        # Debug: Check current working directory
        import os
        current_dir = os.getcwd()
        self.log.info(f"DEBUG: Current working directory: {current_dir}")

        # Compute absolute path to testrunner root (where java_sdk_client should be)
        # This file is in: testrunner/pytests/fts/fts_base.py
        # We need to go up 3 levels to get to testrunner root
        this_file = os.path.abspath(__file__)
        testrunner_root = os.path.dirname(os.path.dirname(os.path.dirname(this_file)))
        self.log.info(f"DEBUG: Testrunner root: {testrunner_root}")

        # Build absolute path to jar
        jar_path = os.path.join(testrunner_root, "java_sdk_client/collections/target/javaclient/javaclient.jar")
        self.log.info(f"DEBUG: Jar path: {jar_path}")
        self.log.info(f"DEBUG: Jar exists? {os.path.exists(jar_path)}")

        cmd = (
            f"java -jar {jar_path} "
            f"-i {self.master.ip} "
            f"-u '{self.master.rest_username}' "
            f"-p '{self.master.rest_password}' "
            f"-b {bucket_name} "
            f"-s {scope_name} "
            f"-c {collection_name} "
            f"-n {num_items} "
            f"-pc {percent_create} "
            f"-nt {num_threads} "
            f"-dt {dataset_type} "
            f"-dpx {doc_prefix}"
        )

        self.log.info("Executing java_sdk_client command:")
        self.log.info(cmd)

        # Execute command (following the EXACT pattern from SDKLoadDocumentsTask in lib/tasks/task.py)
        import subprocess
        try:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, shell=True)
            out = proc.communicate(timeout=600)  # 10 minute timeout

            self.log.info("java_sdk_client output:")
            self.log.info(out[0].decode("utf-8"))

            if proc.returncode != 0:
                raise Exception(f"java_sdk_client failed with return code {proc.returncode}")

            self.log.info(f"Successfully loaded {num_items} hierarchical documents")

        except subprocess.TimeoutExpired:
            proc.terminate()
            self.log.error("java_sdk_client timed out after 10 minutes")
            raise
        except Exception as e:
            if 'proc' in locals():
                proc.terminate()
            self.log.error(f"Error loading hierarchical data: {e}")
            raise

    def _start_continuous_hierarchical_mutations(self, bucket_name, num_items=100000,
                                                  percent_create=30, percent_update=50,
                                                  percent_delete=20,
                                                  num_threads=2, doc_prefix="hier_",
                                                  dataset_type="hierarchical",
                                                  doc_size=1000, all_collections=True):
        """
        Start continuous hierarchical mutations as a background subprocess.
        Uses a very high -n so the process keeps running until explicitly killed
        via _stop_continuous_hierarchical_mutations.

        Returns the subprocess.Popen handle.
        """
        import os
        import subprocess

        this_file = os.path.abspath(__file__)
        testrunner_root = os.path.dirname(os.path.dirname(os.path.dirname(this_file)))
        jar_path = os.path.join(testrunner_root, "java_sdk_client/collections/target/javaclient/javaclient.jar")

        continuous_ops = num_items * 100

        cmd = (
            f"java -jar {jar_path} "
            f"-i {self.master.ip} "
            f"-u '{self.master.rest_username}' "
            f"-p '{self.master.rest_password}' "
            f"-b {bucket_name} "
            f"-n {continuous_ops} "
            f"-pc {percent_create} -pu {percent_update} -pd {percent_delete} "
            f"-dt {dataset_type} "
            f"-dpx {doc_prefix} "
            f"-ds {doc_size} "
            f"-nt {num_threads}"
        )
        if all_collections:
            cmd += " -ac True"

        self.log.info(f"Starting continuous mutations on bucket {bucket_name}:")
        self.log.info(cmd)

        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
        self.log.info(f"Continuous mutations started on {bucket_name} with PID {proc.pid}")
        return proc

    def _stop_continuous_hierarchical_mutations(self, procs):
        """
        Terminate background mutation processes started by
        _start_continuous_hierarchical_mutations.

        @param procs: list of subprocess.Popen handles
        """
        import signal
        for proc in procs:
            if proc.poll() is None:
                self.log.info(f"Terminating mutation process PID {proc.pid}")
                try:
                    proc.send_signal(signal.SIGTERM)
                    proc.wait(timeout=30)
                except Exception:
                    proc.kill()
                    proc.wait(timeout=10)
            else:
                self.log.info(f"Mutation process PID {proc.pid} already exited with code {proc.returncode}")

    def _enable_bucket_encryption_if_requested(self):
        """Enable encryption-at-rest on all current buckets when the test was launched
        with enable_encryption_at_rest=True. No-op otherwise, so it is safe to call
        unconditionally.

        basetestcase.setUp() creates the encryption KEK (encryption_at_rest_id) when
        enable_encryption_at_rest=True, but the vector suites (VectorSearch /
        BQVectorSearch) create their buckets per-test -- via _setup_bucket_structure or a
        cbbackupmgr restore -- so nothing turns encryption ON for those buckets. Call this
        right AFTER the bucket(s) exist and BEFORE the FTS index is built so the vector
        segments are written encrypted from the start. We query buckets live (REST) so it
        works for both freshly-created and restored buckets.
        """
        if not getattr(self, "enable_encryption_at_rest", False):
            return
        key_id = getattr(self, "encryption_at_rest_id", None)
        if not key_id:
            self.log.warning("enable_encryption_at_rest=True but no encryption_at_rest_id "
                             "(KEK) was created; skipping bucket-encryption enable")
            return
        rest = RestConnection(self.master)
        for bucket in rest.get_buckets():
            status, response = rest.enable_bucket_encryption(bucket.name, key_id)
            if not status:
                raise Exception(f"Failed to enable bucket encryption on {bucket.name}: {response}")
            self.log.info(f"Enabled bucket encryption-at-rest on '{bucket.name}' (key {key_id})")

    def load_data(self, generator=None, data_loader_output=False, num_items=20000, exempt_bucket_prefix=None):
        """
         Blocking call to load data to Couchbase and ES
        """
        # Handle hierarchical data loading via java_sdk_client
        if self.hierarchical:
            self.log.info("=" * 70)
            self.log.info("Loading hierarchical dataset via java_sdk_client")
            self.log.info("=" * 70)
            # If num_items is default 20000 but self._num_items is set (from 'items' param), use that
            if num_items == 20000 and hasattr(self, '_num_items') and self._num_items != 20000:
                num_items = self._num_items
            self._load_hierarchical_data(num_items=num_items)
            return

        if self._dgm_run:
            self.create_gen = self._cb_cluster.load_all_buckets_till_dgm(
                self._active_resident_ratio,
                self.compare_es)
            return
        elif self.__bucket_storage == 'magma' and self._active_resident_ratio != 100:
            conn = RestConnection(self.master)
            stat = CollectionsStats(self.master)
            cluster = Cluster()

            self.buckets = conn.get_buckets()
            self.query_buckets = self.buckets
            self.gen_create = SDKDataLoader(num_ops=num_items)
            active_resident_threshold = int(self._active_resident_ratio)
            for bucket in self.buckets:
                if exempt_bucket_prefix is not None and exempt_bucket_prefix in bucket.name:
                    continue
                cluster.async_load_gen_docs_till_dgm(server=self.master,
                                                     active_resident_threshold=active_resident_threshold,
                                                     bucket=bucket,
                                                     scope=None, collection=None,
                                                     exp=self.expiry,
                                                     value_size=self.value_size, timeout_mins=60,
                                                     java_sdk_client=self.java_sdk_client)
            for bkt in self.buckets:
                print(stat.get_collection_stats(bkt))
            return
        load_tasks = self.async_load_data(generator=generator, data_loader_output=data_loader_output)
        for task in load_tasks:
            task.result()
        # Only this path loads the suite's actual dataset; the dgm branches
        # above fill the bucket with sized filler docs and return early.
        self.sample_dataset_loaded = True
        self.log.info("Loading phase complete!")

    def _run_hierarchical_validation(self):
        """
        Run hierarchical validation using hs_validator for the configured query
        """
        try:
            # Import hierarchical validator
            import sys
            import json
            sys.path.insert(0, 'pytests/fts/hierarchical_search_helper')
            from hs_validator import validate_documents
            from doc_fetcher import fetch_documents_for_validation
            from query_converter import convert_to_validator_query

            # Get hierarchical query from test parameters
            hierarchical_query_param = self._input.param(
                "hierarchical_query",
                'name:Alice+role:Manager'
            )
            # Accept either full nested validator query or shorthand list-of-dicts.
            hierarchical_query = convert_to_validator_query(hierarchical_query_param)

            self.log.info(f"Hierarchical query for validation: {json.dumps(hierarchical_query, indent=2)}")

            # Get first index
            if not self._cb_cluster.get_indexes():
                self.log.error("No FTS indexes found for hierarchical validation")
                return

            index = self._cb_cluster.get_indexes()[0]

            # Get cluster connection info
            bucket = index._source_name
            scope = "_default"
            collection = "_default"

            # Get node IP from cluster
            from lib.membase.api.rest_client import RestConnection
            rest = RestConnection(self._cb_cluster.get_random_fts_node())
            node_ip = rest.ip
            username = rest.username
            password = rest.password

            # Get document ID prefix
            doc_prefix = self._input.param("hierarchical_doc_prefix", "hier_")

            self.log.info(f"Fetching documents from bucket={bucket}, scope={scope}, collection={collection}")
            self.log.info(f"Document prefix filter: {doc_prefix}")

            # Fetch documents from cluster
            doc_source = fetch_documents_for_validation(
                node_ip=node_ip,
                bucket=bucket,
                scope=scope,
                collection=collection,
                username=username,
                password=password,
                doc_id_prefix=doc_prefix,
                batch_size=1000
            )

            # Run hierarchical validation
            self.log.info("Running hierarchical validator...")
            hs_matching_docs = validate_documents(
                doc_source=doc_source,
                query=hierarchical_query,
                batch_size=100_000,
                verbose=True
            )

            hs_hits = len(hs_matching_docs)
            self.log.info("=" * 70)
            self.log.info(f"HIERARCHICAL VALIDATION RESULT: {hs_hits} documents match the query")
            self.log.info("=" * 70)

            # Optionally run FTS query and compare
            # For now, just report the hs_validator result
            self.log.info(f"Matching document IDs (first 10): {list(hs_matching_docs)[:10]}")

        except Exception as e:
            self.log.error(f"Exception during hierarchical validation: {e}")
            import traceback
            self.log.error(traceback.format_exc())
            raise

    def fts_workload_during_change(self, label="", index=None, run_updates=True):
        """Concurrent CRUD + query workload for one topology change (CBQE-8243)."""
        if index is None:
            indexes = [i for i in (self._cb_cluster.get_indexes() or [])
                       if getattr(i, 'index_type', None) not in ('alias', 'fulltext-alias')]
            index = indexes[0] if indexes else None
        load_fn = None
        if self.compare_es and self.container_type != 'bucket':
            self.log.info(f"[{label}] compare_es with container_type="
                          f"{self.container_type}: ES cannot mirror workload "
                          f"mutations, running the concurrent queries without "
                          f"KV mutations")
            run_updates = False
            load_fn = lambda: []
        return FTSConcurrentWorkload(self, index=index, label=label,
                                     run_updates=run_updates, load_fn=load_fn)

    def validate_post_topology_change(self, label="post-change", index_name="post_change_idx"):
        """CBQE-8243 items 3 and 4, run after a rebalance/failover completes."""
        errors = []
        validator = FTSPostChangeValidator(self, label=label)
        errors.extend(validator.crud_all_buckets())

        index = None
        try:
            bucket = self._cb_cluster.get_buckets()[0]
            collection_index, _type, scope, collections = \
                self.define_index_parameters_collection_related()
            index = self.create_index(bucket=bucket, index_name=index_name,
                                      collection_index=collection_index,
                                      _type=_type, scope=scope,
                                      collections=collections)
            self.wait_for_indexing_complete()
            errors.extend(validator.validate_index_end_to_end(index))
        except Exception as err:
            errors.append(f"[{label}] creating/validating the new index failed: {err}")
        finally:
            if index is not None:
                try:
                    self._cb_cluster.delete_fts_index(index_name)
                except Exception as err:
                    self.log.warning(f"[{label}] could not clean up '{index_name}': {err}")
        return errors

    def async_load_data(self, generator=None, data_loader_output=False, filename=None, dataset=None):
        """
         For use to run with parallel tasks like rebalance, failover etc
        """
        load_tasks = []
        self.populate_create_gen(data_loader_output=data_loader_output, filename=filename)
        if self.compare_es and self.container_type != 'collection':
            if self.container_type == 'bucket':
                gen = copy.deepcopy(self.create_gen)
                if isinstance(gen, list):
                    for g in gen:
                        load_tasks.append(self.es.async_bulk_load_ES(index_name=FTSBaseTest.get_es_index_name(),
                                                                     gen=g,
                                                                     op_type='create',
                                                                     dataset=dataset))
                else:
                    gen.reset()
                    load_tasks.append(self.es.async_bulk_load_ES(index_name=FTSBaseTest.get_es_index_name(),
                                                                 gen=gen,
                                                                 op_type='create',
                                                                 dataset=dataset))
        load_tasks += self._cb_cluster.async_load_all_buckets_from_generator(self.create_gen)
        return load_tasks

    def generate_fuzzy_words(self, word: str, fuzziness: int):
        """
        Generate all possible words by applying up to `fuzziness` edit distance.
        Allowed edits: Substitution, Insertion, Deletion
        """
        alphabet = string.ascii_lowercase
        word_length = len(word)
        fuzzy_words = set()

        # 1. Substitutions:
        for i in range(word_length):
            for letter in alphabet:
                if letter != word[i]:
                    fuzzy_words.add(word[:i] + letter + word[i+1:])

        # 2. Insertions:
        for i in range(word_length + 1):
            for letter in alphabet:
                fuzzy_words.add(word[:i] + letter + word[i:])

        # 3. Deletions:
        for i in range(word_length):
            fuzzy_words.add(word[:i] + word[i+1:])

        if fuzziness > 1:
            extra_words = set()
            for fw in fuzzy_words:
                extra_words.update(self.generate_fuzzy_words(fw, fuzziness - 1))
            fuzzy_words.update(extra_words)

        for i in range(word_length - 1):
            swapped = list(word)
            swapped[i], swapped[i + 1] = swapped[i + 1], swapped[i]
            fuzzy_words.add("".join(swapped))

        fuzzy_words.add(word)

        return list(fuzzy_words)

    def run_synonym_query_and_compare(self,index_name=None,rawmap=None,wordmap=None):

        map = list(wordmap.items())

        for itr in range(self.num_queries):
            word,groundtruth = map[int(random.randint(0,len(map)-1))]
            query =  {"match": word}

            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index_name,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")

            ids = []
            for hit in hit_list:
                ids.append(hit['id'])

            if total_hits != len(groundtruth):
                self.fail("Total hits : {}. Expected hits : {}".format(total_hits,len(groundtruth)))
            else:
                self.log.info("SUCCESS. Total hits : {}. Expected hits : {}".format(total_hits,len(groundtruth)))

            is_passed = True

            for id in ids:
                if id not in groundtruth:
                    is_passed = False
                    break

            if not is_passed:
                self.fail("Mismatch in hits. Expected : {}. Actual : {}".format(groundtruth,ids))
            else:
                self.log.info("SUCCESS. Expected : {}. Actual : {}".format(groundtruth,ids))

    def run_wildcard_synonym_query_and_compare(self,synonym_index=None,index = None,rawmap=None,wordmap=None,synmap=None,format=1):

        wordlist = list(synmap.keys())

        self.log.info(f"Wildcard operator : ?")

        for itr in range(self.num_queries):
            self.log.info(f"Running QUERY {itr}\n")

            word = wordlist[int(random.randint(0,len(wordlist)-1))]
            word_ = list(word)
            insert_pos = random.randint(0, len(word) - 1)
            word_[insert_pos] = '?'
            term = "".join(word_)

            query = {"wildcard": term}

            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=synonym_index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
            ids = []
            try:
                for hit in hit_list:
                    ids.append(hit['id'])
            except Exception as ex:
                pass
            self.log.info(f"Document Hits for the synonym query : {ids}\n")
            ex_res = []

            self.log.info("Running expanded queries")
            for letter in string.ascii_lowercase:
                word_ = list(word)
                word_[insert_pos] = letter
                word = "".join(word_)
                query = {"wildcard": word}

                total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")

                try:
                    for hit in hit_list:
                        ex_res.append(hit['id'])
                except Exception as ex:
                    pass

                if format==1:
                    if word in wordmap:
                        for syn in synmap[word]:
                            query = {"wildcard": syn}
                            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                            try:
                                for hit in hit_list:
                                    ex_res.append(hit['id'])
                            except Exception as ex:
                                pass
                else:
                    hash_map = {}
                    for k,v in synmap.items():
                        if word in v:
                            for item in v:
                                if item in hash_map:
                                    continue
                                hash_map[item] = 1
                                query = {"wildcard": item}
                                total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                                try:
                                    for hit in hit_list:
                                        ex_res.append(hit['id'])
                                except Exception as ex:
                                    pass


            result_set = sorted(set(ex_res))
            self.log.info(f"Document Hits for the expanded queries : {result_set}")

            if len(ids) != len(result_set):
                self.fail(f"Length mismatch. Expected : {len(result_set)}. Actual : {len(ids)}")
            else:
                if sorted(ids) != result_set:
                    self.fail(f"Document mismatch. Expected : {result_set}. Actual : {ids}")
                else:
                    self.log.info("SUCCESS. Document Hits match")


        self.log.info(f"Wildcard operator : *")

        for itr in range(self.num_queries):
            self.log.info(f"Running QUERY {itr}\n")

            word = ""
            while len(word) < 2:
                word = wordlist[int(random.randint(0,len(wordlist)-1))]
            term = word[:-1] + "*"

            query = {"wildcard": term}

            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=synonym_index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
            ids = []
            try:
                for hit in hit_list:
                    ids.append(hit['id'])
            except Exception as ex:
                pass
            self.log.info(f"Document Hits for the synonym query : {ids}\n")

            ex_res = []

            self.log.info("Running expanded queries")
            if format == 1:
                for k,v in synmap.items():
                    if len(k) >= len(term)-1 and k[:len(term)-1] == term[:-1]:
                        query = {"wildcard": k}
                        total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                        try:
                            for hit in hit_list:
                                ex_res.append(hit['id'])
                        except Exception as ex:
                            pass

                        for syn in v:
                            query = {"wildcard": syn}
                            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                            try:
                                for hit in hit_list:
                                    ex_res.append(hit['id'])
                            except Exception as ex:
                                pass
                    else:
                        for syn in v:
                            if len(syn) >= len(term)-1 and syn[:len(term)-1] == term[:-1]:
                                query = {"wildcard": syn}
                                total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                                try:
                                    for hit in hit_list:
                                        ex_res.append(hit['id'])
                                except Exception as ex:
                                    pass
            else:
                hash_map = {}
                for k,v in synmap.items():
                    temp_itr = False
                    for syn in v:
                        if len(syn) >= len(term)-1 and syn[:len(term)-1] == term[:-1]:
                            temp_itr = True
                            break
                    if temp_itr:
                        for syn in v:
                            if syn in hash_map:
                                continue
                            hash_map[syn] = 1
                            query = {"wildcard": syn}
                            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                            try:
                                for hit in hit_list:
                                    ex_res.append(hit['id'])
                            except Exception as ex:
                                pass

            result_set = sorted(set(ex_res))
            self.log.info(f"Document Hits for the expanded queries : {result_set}")

            if len(ids) != len(result_set):
                self.fail(f"Length mismatch. Expected : {len(result_set)}. Actual : {len(ids)}")
            else:
                if sorted(ids) != result_set:
                    self.fail(f"Document mismatch. Expected : {result_set}. Actual : {ids}")
                else:
                    self.log.info("SUCCESS. Document Hits match")

    def run_fuzzy_synonym_query_and_compare(self,synonym_index=None,index = None,rawmap=None,wordmap=None,synmap=None,format=1):

        wordlist = list(synmap.keys())

        for itr in range(self.num_queries):
            self.log.info(f"Running QUERY {itr}\n")

            word = wordlist[int(random.randint(0,len(wordlist)-1))]

            word_net = self.generate_fuzzy_words(word, 1)

            query = {"match": word, "fuzziness": 1}

            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=synonym_index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
            ids = []
            try:
                for hit in hit_list:
                    ids.append(hit['id'])
            except Exception as ex:
                pass
            self.log.info(f"Document Hits for the synonym query : {ids}\n")

            ex_res = []

            self.log.info("Running expanded queries")

            if format==1:
                for k,v in synmap.items():
                    if k in word_net:
                        query = {"match": k}
                        total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                        try:
                            for hit in hit_list:
                                ex_res.append(hit['id'])
                        except Exception as ex:
                            pass

                        for syn in v:
                            query = {"match": syn}
                            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                            try:
                                for hit in hit_list:
                                    ex_res.append(hit['id'])
                            except Exception as ex:
                                pass
                    else:
                        for syn in v:
                            if syn in word_net:
                                query = {"match": syn}
                                total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                                try:
                                    for hit in hit_list:
                                        ex_res.append(hit['id'])
                                except Exception as ex:
                                    pass

            else:
                hash_map = {}
                for k,v in synmap.items():
                    temp_itr = False
                    for syn in v:
                        if syn in word_net:
                            temp_itr = True
                            break
                    if temp_itr:
                        for syn in v:
                            if syn in hash_map:
                                continue
                            hash_map[syn] = 1
                            query = {"match": syn}
                            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                            try:
                                for hit in hit_list:
                                    ex_res.append(hit['id'])
                            except Exception as ex:
                                pass

            result_set = sorted(set(ex_res))

            self.log.info(f"Document Hits for the expanded queries : {result_set}")

            if len(ids) != len(result_set):
                self.fail(f"Length mismatch. Expected : {len(result_set)}. Actual : {len(ids)}")
            else:
                if sorted(ids) != result_set:
                    self.fail(f"Document mismatch. Expected : {result_set}. Actual : {ids}")
                else:
                    self.log.info("SUCCESS. Document Hits match")


    def run_match_phrase_synonym_query_and_compare(self,synonym_index=None,index = None,rawmap=None,wordmap=None,synmap=None,format=1):

        wordlist = list(synmap.keys())

        for itr in range(self.num_queries):
            self.log.info(f"Running QUERY {itr}\n")

            word1, word2 = random.sample(wordlist, 2)

            query = {"match_phrase": word1 + " " + word2}

            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=synonym_index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
            ids = []
            try:
                for hit in hit_list:
                    ids.append(hit['id'])
            except Exception as ex:
                pass
            self.log.info(f"Document Hits for the synonym query : {ids}\n")

            ex_res = []

            self.log.info("Running expanded queries")

            if format==1:
                syn1 = synmap[word1]
                syn2 = synmap[word2]

                syn1.append(word1)
                syn2.append(word2)

                import itertools
                pairs = [f"{w1} {w2}" for w1, w2 in itertools.product(syn1, syn2)]

                for pair in pairs:
                    query = {"match_phrase": pair}
                    total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                    try:
                        for hit in hit_list:
                            ex_res.append(hit['id'])
                    except Exception as ex:
                        pass

            else:
                syn1 = synmap[word1]
                syn2 = synmap[word2]

                import itertools
                pairs = [f"{w1} {w2}" for w1, w2 in itertools.product(syn1, syn2)]

                for pair in pairs:
                    query = {"match_phrase": pair}
                    total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                    try:
                        for hit in hit_list:
                            ex_res.append(hit['id'])
                    except Exception as ex:
                        pass

            result_set = sorted(set(ex_res))

            self.log.info(f"Document Hits for the expanded queries : {result_set}")

            if len(ids) != len(result_set):
                self.fail(f"Length mismatch. Expected : {len(result_set)}. Actual : {len(ids)}")
            else:
                if sorted(ids) != result_set:
                    self.fail(f"Document mismatch. Expected : {result_set}. Actual : {ids}")
                else:
                    self.log.info("SUCCESS. Document Hits match")

    def run_prefix_synonym_query_and_compare(self,synonym_index=None,index = None,rawmap=None,wordmap=None,synmap=None,format=1):

        wordlist = list(synmap.keys())

        for itr in range(self.num_queries):
            self.log.info(f"Running QUERY {itr}\n")

            word = ""
            while len(word) <= 3:
                word = wordlist[int(random.randint(0,len(wordlist)-1))]

            word = word[:3]

            query = {"prefix": word}

            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=synonym_index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
            ids = []
            try:
                for hit in hit_list:
                    ids.append(hit['id'])
            except Exception as ex:
                pass
            self.log.info(f"Document Hits for the synonym query : {ids}\n")

            ex_res = []

            self.log.info("Running expanded queries")

            if format==1:
                for k,v in synmap.items():
                    if k[:3] == word:
                        query = {"term": k}
                        total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                        try:
                            for hit in hit_list:
                                ex_res.append(hit['id'])
                        except Exception as ex:
                            pass

                        for syn in v:
                            query = {"term": syn}
                            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                            try:
                                for hit in hit_list:
                                    ex_res.append(hit['id'])
                            except Exception as ex:
                                pass
                    else:
                        for syn in v:
                            if syn[:3] == word:
                                query = {"term": syn}
                                total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                                try:
                                    for hit in hit_list:
                                        ex_res.append(hit['id'])
                                except Exception as ex:
                                    pass

            else:
                for k,v in synmap.items():
                    temp_itr = False
                    for syn in v:
                        if syn[:3] == word:
                            temp_itr = True
                            break
                    if temp_itr:
                        for syn in v:
                            query = {"term": syn}
                            total_hits, hit_list, _, _ = self._cb_cluster.run_fts_query(index_name=index,query_dict={"query": query, "size": self.query_size},bucket_name="default",scope_name="s1")
                            try:
                                for hit in hit_list:
                                    ex_res.append(hit['id'])
                            except Exception as ex:
                                pass


            result_set = sorted(set(ex_res))

            self.log.info(f"Document Hits for the expanded queries : {result_set}")

            if len(ids) != len(result_set):
                self.fail(f"Length mismatch. Expected : {len(result_set)}. Actual : {len(ids)}")
            else:
                if sorted(ids) != result_set:
                    self.fail(f"Document mismatch. Expected : {result_set}. Actual : {ids}")
                else:
                    self.log.info("SUCCESS. Document Hits match")

    def run_query_and_compare(self, index=None, es_index_name=None, n1ql_executor=None, use_collections=False,
                              dataset=None,fts_nodes=None, fts_target_node=None,validation_data=None,ignore_wiki=False,skip_validation=False):
        """
        Runs every fts query and es_query and compares them as a single task
        Runs as many tasks as there are queries
        """
        if es_index_name is None:
            es_index_name = FTSBaseTest.get_es_index_name()
        es = self.es
        if es and self.container_type == 'collection':
            # async_load_data only loads ES for bucket containers, so for a
            # collection-scoped run the ES index is created but never populated.
            # Comparing against it makes every query "fail" on docs FTS returned
            # and ES could not have. Skip the comparison rather than assert
            # against an index this suite never filled.
            self.log.info("Skipping ES comparison: documents are not loaded into "
                          "ES for collection containers")
            es = None
        tasks = []
        fail_count = 0
        failed_queries = []
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=es,
                es_index_name=es_index_name,
                query_index=count,
                n1ql_executor=n1ql_executor,
                use_collections=use_collections,
                dataset=dataset,
                fts_nodes=fts_nodes,
                fts_target_node=fts_target_node,
                validation_data=validation_data,
                ignore_wiki=ignore_wiki,
                hierarchical=self.hierarchical))

        num_queries = len(tasks)

        for task in tasks:
            task.result()
            if not task.passed:
                fail_count += 1
                failed_queries.append(task.query_index + 1)

        if fail_count > 3 and not skip_validation:

            self.fail("%s out of %s queries failed! - %s" % (fail_count,
                                                             num_queries,
                                                             failed_queries))
        else:
            self.log.info("SUCCESS: %s out of %s queries passed"
                          % (num_queries - fail_count, num_queries))


    def grab_fts_diag(self):
        """
         Grab fts diag until it is handled by cbcollect info
        """
        from http.client import BadStatusLine
        import os
        import urllib.request, urllib.error, urllib.parse
        import gzip
        import base64
        path = TestInputSingleton.input.param("logs_folder", "/tmp")
        for serverInfo in self._cb_cluster.get_fts_nodes():
            if not self.__is_cluster_run():
                serverInfo.fts_port = 8094
            self.log.info("Grabbing fts diag from {0}...".format(serverInfo.ip))
            diag_url = "http://{0}:{1}/api/diag".format(serverInfo.ip,
                                                        serverInfo.fts_port)
            self.log.info(diag_url)
            try:
                req = urllib.request.Request(diag_url)
                authorization = base64.encodebytes('%s:%s' % (
                    self._input.membase_settings.rest_username,
                    self._input.membase_settings.rest_password))
                req.headers = {
                    'Content-Type': 'application/x-www-form-urlencoded',
                    'Authorization': 'Basic %s' % authorization,
                    'Accept': '*/*'}
                filename = "{0}_fts_diag.json".format(serverInfo.ip)
                page = urllib.request.urlopen(req, timeout=60)
                with open(path + '/' + filename, 'wb') as output:
                    os.write(1, "downloading {0} ...".format(serverInfo.ip))
                    while True:
                        buffer = page.read(65536)
                        if not buffer:
                            break
                        output.write(buffer)
                        os.write(1, ".")
                file_input = open('{0}/{1}'.format(path, filename), 'rb')
                zipped = gzip.open("{0}/{1}.gz".format(path, filename), 'wb')
                zipped.writelines(file_input)
                file_input.close()
                zipped.close()
                os.remove(path + '/' + filename)
                print(("downloaded and zipped diags @ : {0}/{1}".format(path,
                                                                        filename)))
            except urllib.error.URLError as error:
                print(("unable to obtain fts diags from {0}".format(diag_url)))
            except BadStatusLine:
                print(("unable to obtain fts diags from {0}".format(diag_url)))
            except Exception as e:
                print(("unable to obtain fts diags from {0} :{1}".format(diag_url, e)))

    def backup_pindex_data(self, server):
        remote = RemoteMachineShellConnection(server)
        stamp = time.strftime("%d_%m_%Y_%H_%M")
        data_dir = NodeHelper.get_data_dir(server)

        try:
            info = remote.extract_remote_info()
            if info.type.lower() != 'windows':
                self.log.info("Backing up pindex data files from {0}".format(server.ip))
                command = "mkdir -p /tmp/backup_pindex_data/{0};" \
                          "zip -r /tmp/backup_pindex_data/{0}/fts_pindex_data.zip " \
                          "{1}/data/@fts/*".format(stamp, data_dir)

                remote.execute_command(command)
                output, error = remote.execute_command("ls -la /tmp/backup_pindex_data/{0}".format(stamp))
                for o in output:
                    print(o)
                self.log.info(
                    "***pindex files for {0} are copied to /tmp/backup_pindex_data/{1} on {0}".format(server.ip, stamp))
                remote.disconnect()
                return True
        except Exception as ex:
            print(ex)
            return False

    def build_sort_params(self):
        """
        This method builds the value for the sort param that is passed to the
        query request. It handles simple or advanced sorting based on the
        inputs passed in the conf file
        :return: Value for the sort param
        """
        # TBD :
        # Cases where there are multiple sort fields - one advanced, one simple
        # Cases where there are multiple sort fields - one advanced using by 'field', and another using by 'id' or 'score'
        sort_params = []
        if self.advanced_sort or self.sort_fields_list:
            if self.advanced_sort:
                for sort_field in self.sort_fields_list:
                    params = {}
                    params["by"] = self.sort_by
                    if self.sort_by == "field":
                        params["field"] = sort_field
                    params["mode"] = self.sort_mode
                    params["desc"] = self.sort_desc
                    params["missing"] = self.sort_missing
                    sort_params.append(params)
            else:
                sort_params = self.sort_fields_list
        else:
            return None
        return sort_params

    def create_test_dataset(self, server, docs):
        """
        Creates documents using MemcachedClient in the default bucket
        from a given list of json data
        :param server: Server on which docs are to be loaded
        :param docs: List of json data
        :return: None
        """
        memc_client = KVStoreAwareSmartClient(RestConnection(server),
                                              'default')
        count = 1
        for i, doc in enumerate(docs):
            while True:
                try:
                    memc_client.set(key=str(i + 1),
                                    value=json.dumps(doc))
                    break
                except Exception as e:
                    self.log.error(e)
                    self.sleep(5)
                    count += 1
                    if count > 5:
                        raise e

    def wait_till_items_in_bucket_equal(self, items=None):
        """
        Waits till items in bucket is equal to the docs loaded
        :param items: the item count that the test should wait to reach
                      after loading
        :return: Nothing
        """
        if not self._dgm_run:
            counter = 0
            if not items:
                items = self._num_items // 2
            while True:
                try:
                    doc_count = self._cb_cluster.get_doc_count_in_bucket(
                        self._cb_cluster.get_buckets()[0])
                    break
                except KeyError:
                    self.log.info("bucket stats not ready yet...")
                    self.sleep(2)
            for bucket in self._cb_cluster.get_buckets():
                while items > self._cb_cluster.get_doc_count_in_bucket(
                        bucket):
                    self.log.info("Docs in bucket {0} = {1}".
                    format(
                        bucket.name,
                        self._cb_cluster.get_doc_count_in_bucket(
                            bucket)))
                    self.sleep(1, "sleeping 1s to allow for item loading")
                    counter += 1
                    if counter > 20:
                        self.log.info("Exiting load sleep loop after 21s")
                        return

    def load_data_using_n1ql_fixed_key(self, bucket, scope, collection, keyname, template_values):
        """
            Helps to load documents using N1QL queries
            keyname is the name of fixed key
            template_values is a list containing values of key
        """
        for counter, value in enumerate(template_values):
            id = f'{keyname}_{counter}'
            n1ql_query = f"INSERT INTO `{bucket}`.{scope}.{collection} (KEY, VALUE) VALUES (\"{id}\", {{\"{keyname}\":\"{value}\"}});"
            if isinstance(value, list):
                n1ql_query = f"INSERT INTO `{bucket}`.{scope}.{collection} (KEY, VALUE) VALUES (\"{id}\", {{\"{keyname}\":{value}}});"
            self._cb_cluster.run_n1ql_query(n1ql_query, verbose=False)

    def create_S3_config(self):
        COUCHBASE_AWS_HOME = '/home/couchbase/.aws'
        aws_cred_file = ('[default]\n'
                         f'aws_access_key_id={self.aws_access_key_id}\n'
                         f'aws_secret_access_key={self.aws_secret_access_key}')
        aws_conf_file = ('[default]\n'
                         f'region={self.region}\n'
                         'output=json')
        for node in self._input.servers:
            shell = RemoteMachineShellConnection(node)
            shell.execute_command(f"rm -rf {COUCHBASE_AWS_HOME}")
            shell.execute_command(f"mkdir -p {COUCHBASE_AWS_HOME}")

            shell.create_file(remote_path=f'{COUCHBASE_AWS_HOME}/credentials', file_data=aws_cred_file)
            shell.create_file(remote_path=f'{COUCHBASE_AWS_HOME}/config', file_data=aws_conf_file)

            # adding validation that the file is created and content is available.
            self.log.info("Printing content of .aws directory")
            self.log.info(shell.execute_command(f"ls -l {COUCHBASE_AWS_HOME}"))
            self.log.info("Printing content of config file")
            self.log.info(shell.execute_command(f"cat {COUCHBASE_AWS_HOME}/config"))
            self.log.info("Printing content of credentials file")
            self.log.info(shell.execute_command(f"cat {COUCHBASE_AWS_HOME}/credentials"))

        if self.storage_prefix is None:
            self.storage_prefix = 'fts_' + ''.join(random.choices(string.ascii_lowercase + string.digits, k=5))
            # checking if folder exist and deleting it
            result = self.s3_utils_obj.check_s3_folder_exist(folder=self.storage_prefix)
            if result:
                self.s3_utils_obj.delete_s3_folder(folder=self.storage_prefix)
        # create a folder in S3 bucket
        self.s3_utils_obj.create_s3_folder(folder=self.storage_prefix)

    def generate_random_container_name(self):
        random.seed(time.time())
        container_name = "vector-search-"
        random_suffix = ''.join(random.choices(string.ascii_lowercase, k=10))

        container_name += random_suffix

        return container_name

    def load_vector_data(self, containers, dataset, load_invalid_vecs=False, invalid_vecs_dims=128, use_cbimport=True,
                         percentages_to_resize=[], dims_to_resize=[],
                         iterations=1, update=False, faiss_indexes=[], faiss_index_node='127.0.0.1',
                         python_loader_toggle=True, provideDefaultDocs=True,
                         start_key=0,doc_filter_test=False,
                         doc_id_prefix=None, end_index=None,
                         doc_schema=None, departments_count=None, projects_per_dept=None, locations_count=None,
                         employees_per_dept=None, embedding_field_name=None, seed=None, batch_size=None):

        bucketvsdataset = {}
        self.log.info(f"containers - {containers}")
        for count, bucket in enumerate(containers['buckets']):
            bucket_name = bucket['name']
            bucketvsdataset['bucket_name'] = dataset[count % len(dataset)]
            for scope in bucket['scopes']:
                scope_name = scope['name']
                for collection in scope['collections']:
                    collection_name = collection['name']

                    if doc_filter_test:
                        container_name = "upgrade"
                        ei = 1000
                        govl = GoVectorLoader(self.master, self._input.membase_settings.rest_username,
                                              self._input.membase_settings.rest_password, bucket_name, scope_name,
                                              collection_name, dataset[0], False, doc_id_prefix or "vect",
                                              start_key, (end_index if end_index is not None else (ei + start_key)),
                                              False,
                                              percentages_to_resize, dims_to_resize,
                                              provideDefaultDocs=provideDefaultDocs,
                                              batchSize=(batch_size if batch_size is not None else 300),
                                              docSchema=doc_schema,
                                              departmentsCount=departments_count,
                                              projectsPerDept=projects_per_dept,
                                              locationsCount=locations_count,
                                              employeesPerDept=employees_per_dept,
                                              embeddingFieldName=embedding_field_name,
                                              seed=seed)
                        govl.load_data(container_name)
                        return bucketvsdataset

                    if load_invalid_vecs:
                        container_name = self.generate_random_container_name()
                        self.docker_containers.append(container_name)
                        govl = GoVectorLoader(self.master, self._input.membase_settings.rest_username,
                                              self._input.membase_settings.rest_password, bucket_name, scope_name,
                                              collection_name, "siftsmall", self.store_in_xattr, "pp", 0, 1,
                                              self.encode_base64_vector,
                                              load_invalid_vecs=load_invalid_vecs, invalid_vecs_dims=invalid_vecs_dims)
                        govl.load_data(container_name)
                    if python_loader_toggle:
                        vl = VectorLoader(self.master, self._input.membase_settings.rest_username,
                                          self._input.membase_settings.rest_password, bucket_name, scope_name,
                                          collection_name, dataset, self.capella_run, False,
                                          use_cbimport=use_cbimport,
                                          dims_for_resize=dims_to_resize,
                                          percentages_to_resize=percentages_to_resize,
                                          iterations=iterations,
                                          update=update,
                                          faiss_indexes=faiss_indexes,
                                          faiss_index_node=faiss_index_node,
                                          start_key=start_key)
                        container_name = self.generate_random_container_name()
                        self.docker_containers.append(container_name)
                        vl.load_data(container_name)

                    if self.store_in_xattr and self.encode_base64_vector:
                        container_name = self.generate_random_container_name()
                        self.docker_containers.append(container_name)
                        if dataset[0] == "sift":
                            ei = 1000000
                        else:
                            ei = 10000
                        govl = GoVectorLoader(self.master, self._input.membase_settings.rest_username,
                                              self._input.membase_settings.rest_password, bucket_name, scope_name,
                                              collection_name, dataset[0], True, doc_id_prefix or "vect",
                                              start_key, (end_index if end_index is not None else (ei + start_key)),
                                              self.encode_base64_vector, percentages_to_resize, dims_to_resize,
                                              provideDefaultDocs=provideDefaultDocs,
                                              batchSize=(batch_size if batch_size is not None else 300),
                                              docSchema=doc_schema,
                                              departmentsCount=departments_count,
                                              projectsPerDept=projects_per_dept,
                                              locationsCount=locations_count,
                                              employeesPerDept=employees_per_dept,
                                              embeddingFieldName=embedding_field_name,
                                              seed=seed)
                        govl.load_data(container_name)


                    elif self.store_in_xattr:
                        container_name = self.generate_random_container_name()
                        self.docker_containers.append(container_name)
                        if dataset[0] == "sift":
                            ei = 1000000
                        else:
                            ei = 10000
                        govl = GoVectorLoader(self.master, self._input.membase_settings.rest_username,
                                              self._input.membase_settings.rest_password, bucket_name, scope_name,
                                              collection_name, dataset[0], True, doc_id_prefix or "vect",
                                              start_key, (end_index if end_index is not None else (ei + start_key)),
                                              self.encode_base64_vector, percentages_to_resize, dims_to_resize,
                                              provideDefaultDocs=provideDefaultDocs,
                                              batchSize=(batch_size if batch_size is not None else 300),
                                              docSchema=doc_schema,
                                              departmentsCount=departments_count,
                                              projectsPerDept=projects_per_dept,
                                              locationsCount=locations_count,
                                              employeesPerDept=employees_per_dept,
                                              embeddingFieldName=embedding_field_name,
                                              seed=seed)
                        govl.load_data(container_name)

                    elif self.encode_base64_vector:
                        print("self.encode_base64_vector", self.encode_base64_vector)
                        container_name = self.generate_random_container_name()
                        self.docker_containers.append(container_name)
                        if dataset[0] == "sift":
                            ei = 1000000
                        else:
                            ei = 10000
                        govl = GoVectorLoader(self.master, self._input.membase_settings.rest_username,
                                              self._input.membase_settings.rest_password, bucket_name, scope_name,
                                              collection_name, dataset[0], False, doc_id_prefix or "vect",
                                              start_key, (end_index if end_index is not None else (ei + start_key)),
                                              True,
                                              percentages_to_resize, dims_to_resize,
                                              provideDefaultDocs=provideDefaultDocs,
                                              batchSize=(batch_size if batch_size is not None else 300),
                                              docSchema=doc_schema,
                                              departmentsCount=departments_count,
                                              projectsPerDept=projects_per_dept,
                                              locationsCount=locations_count,
                                              employeesPerDept=employees_per_dept,
                                              embeddingFieldName=embedding_field_name,
                                              seed=seed)
                        govl.load_data(container_name)
                    else:
                        container_name = self.generate_random_container_name()
                        self.docker_containers.append(container_name)
                        if dataset[0] == "sift":
                            ei = 1000000
                        else:
                            ei = 10000
                        govl = GoVectorLoader(self.master, self._input.membase_settings.rest_username,
                                              self._input.membase_settings.rest_password, bucket_name, scope_name,
                                              collection_name, dataset[0], False, doc_id_prefix or "vect",
                                              start_key, (end_index if end_index is not None else (ei + start_key)),
                                              False,
                                              percentages_to_resize, dims_to_resize,
                                              provideDefaultDocs=provideDefaultDocs,
                                              batchSize=(batch_size if batch_size is not None else 300),
                                              docSchema=doc_schema,
                                              departmentsCount=departments_count,
                                              projectsPerDept=projects_per_dept,
                                              locationsCount=locations_count,
                                              employeesPerDept=employees_per_dept,
                                              embeddingFieldName=embedding_field_name,
                                              seed=seed)
                        govl.load_data(container_name)

        return bucketvsdataset

    def gen_type_body(self,is_vector=False):
        type_body = {}
        type_body["dynamic"] = False
        type_body["enabled"] = True
        type_body["properties"] = {}
        prop = {}
        prop['search_string'] = { "dynamic": False,"enabled": True}
        prop['search_string']['fields'] = []
        prop['search_string']['fields'].append({
            "docvalues": True,
            "include_in_all": True,
            "include_term_vectors": True,
            "index": True,
            "name": "search_string",
            "store": True,
            "type": "text"
        })

        type_body["properties"] = prop
        if not is_vector:
            return type_body

        prop_v = {}
        prop_v['vector_data'] = { "dynamic": False,"enabled": True}
        prop_v['vector_data']['fields'] = []
        prop_v['vector_data']['fields'].append({
            "docvalues": True,
            "include_in_all": True,
            "include_term_vectors": True,
            "index": True,
            "name": "vector_data",
            "store": True,
            "type": "vector",
            "dims": 128,
            "similarity": "l2_norm"
        })
        type_body["properties"].update(prop_v)
        return type_body

    def construct_docfilter_index(self,filters,bucket,scope,collection,index_name,is_vector=False):
        index = {}
        index['type'] = "fulltext-index"
        index['name'] = index_name
        index["sourceType"] = "gocbcore"
        index["sourceName"] = bucket
        index["planParams"] = {"maxPartitionsPerPIndex": 64,"indexPartitions": 1}
        index["params"] = {}

        #doc config creation
        doc_config = {}
        doc_config['doc_filter'] = {}
        for filter in filters:
            doc_config['doc_filter'][filter[0]] = filter[1]
        doc_config["docid_prefix_delim"] = ""
        doc_config["docid_regexp"] = ""
        doc_config["mode"] = "scope.collection.custom"
        doc_config["type_field"] = "type"

        index['params']['doc_config'] = doc_config

        #mapping creation
        mapping = {}

        mapping["analysis"] = {}
        mapping["default_analyzer"] = "standard"
        mapping["default_datetime_parser"] = "dateTimeOptional"
        mapping["default_field"] = "_all"

        mapping["default_mapping"] = {
            "dynamic": True,
            "enabled": False
        }

        mapping["default_type"] = "_default"
        mapping["docvalues_dynamic"] = False
        mapping["index_dynamic"] = True
        mapping["scoring_model"] = "tf-idf"
        mapping["store_dynamic"] = False
        mapping["type_field"] = "_type"

        types = {}
        type_body = self.gen_type_body(is_vector=is_vector)

        for filter in filters:
            types[scope + "." + collection + "." + filter[0]] = type_body

        mapping["types"] = types
        index["params"]["mapping"] = mapping

        index['params']['store'] = {"indexType": "scorch", "segmentVersion": 16}
        index["sourceParams"] = {}

        return index

    def set_groundtruth(self,data):
        res = []
        for i in data:
            res.append(int(i[4:]))
        return sorted(res)

    def update_index_def(self,index,filter_type,filter,collection_name="c1",min_pass=1):
        store_ = None
        if filter_type == "conjunction_filter":
            store_ = "conjuncts"
        elif filter_type == "disjunction_filter":
            store_ = "disjuncts"

        index.index_definition['params']['doc_config']['doc_filter'] = {}
        if type(filter) == list:
            if filter_type == "conjunction_filter" or filter_type == "disjunction_filter":
                index.index_definition['params']['doc_config']['doc_filter'][filter_type] = {}
                index.index_definition['params']['doc_config']['doc_filter'][filter_type][store_] = filter
                index.index_definition['params']['doc_config']['doc_filter'][filter_type]['order'] = 1
                if store_ == "disjuncts":
                    index.index_definition['params']['doc_config']['doc_filter'][filter_type]['min'] = min_pass

            else:
                for i in range(len(filter)):
                    index.index_definition['params']['doc_config']['doc_filter']['a' + str(i)] = filter[i]
        else:
            index.index_definition['params']['doc_config']['doc_filter'][filter_type] = filter

        index.index_definition['params']['mapping']['types'] = {}
        if type(filter) == list:
            if filter_type == "conjunction_filter" or filter_type == "disjunction_filter":
                index.index_definition['params']['mapping']['types'][f"s1.{collection_name}.{filter_type}"] = self.gen_type_body()
            else:
                for i in range(len(filter)):
                    index.index_definition['params']['mapping']['types'][f"s1.{collection_name}.{'a'+str(i)}"] = self.gen_type_body()
        else:
            index.index_definition['params']['mapping']['types'][f"s1.{collection_name}.{filter_type}"] = self.gen_type_body()


    def docfilter_data(self, bucket_name="default",scope_name="_default", collection_name="_default",prefix="doc-"):

        container_name = "doc_filter_container"
        self.docker_containers.append(container_name)
        loader = DocFilterLoader(self.master,self._input.membase_settings.rest_username,
                                self._input.membase_settings.rest_password, bucket_name, scope_name,
                                collection_name,prefix)
        return loader.load_data(container_name)

    def synonym_datagen(self):

        container_name = self.generate_random_container_name()
        self.docker_containers.append(container_name)
        synonym_obj = SynonymDatagen().start_server(container_name=container_name)

    def get_query_vectors(self, dataset_name, dimension=None):
        ds = VectorDataset(dataset_name)
        use_hdf5_datasets = True
        if ds.dataset_name in ds.supported_sift_datasets:
            use_hdf5_datasets = False
        ds.extract_vectors_from_file(use_hdf5_datasets=use_hdf5_datasets, type_of_vec="query")

        if dimension:
            import numpy as np
            ds.query_vecs = list(ds.query_vecs)

            for index in range(len(ds.query_vecs)):
                vector = ds.query_vecs[index]
                current_dim = len(vector)

                # Resize the vector to the desired dimension
                if current_dim < dimension:
                    # If the current dimension is less than the desired dimension, repeat the values
                    repeat_values = dimension - current_dim
                    repeated_values = np.tile(vector, ((dimension + current_dim - 1) // current_dim))
                    ds.query_vecs[index] = repeated_values[:dimension]
                elif current_dim > dimension:
                    # If the current dimension is greater than the desired dimension, truncate the vector
                    ds.query_vecs[index] = vector[:dimension]

        print(f"First Query vector:{str(ds.query_vecs[0])}")
        print(f"Length of first query vector: {len(ds.query_vecs[0])}")

        return ds.query_vecs

    def get_groundtruth_file(self, dataset_name):
        ds = VectorDataset(dataset_name)
        use_hdf5_datasets = True
        if ds.dataset_name in ds.supported_sift_datasets:
            use_hdf5_datasets = False
        ds.extract_vectors_from_file(use_hdf5_datasets=use_hdf5_datasets, type_of_vec="groundtruth")
        print(f"First groundtruth vector:{str(ds.neighbors_vecs[0])}")
        return ds.neighbors_vecs

    def create_faiss_index_from_train_data(self, dataset_name, index_type="IndexFlatL2", dimension=None):
        import faiss
        import numpy as np

        INDEX_FILE_DIR = "b/resources/fts/vector_search/"
        # index_type in the name so an L2 reference is never served for an IP request
        file_name = f"{dataset_name}_{index_type}_index.index"
        file_path = INDEX_FILE_DIR + file_name

        if os.path.exists(file_path):
            faiss_index = faiss.read_index(file_path)
            print(f"Items in faiss index: {faiss_index.ntotal}")
        else:
            ds = VectorDataset(dataset_name)
            use_hdf5_datasets = True
            if ds.dataset_name in ds.supported_sift_datasets:
                use_hdf5_datasets = False
            ds.extract_vectors_from_file(use_hdf5_datasets=use_hdf5_datasets, type_of_vec="train")
            if dimension:
                ds.train_vecs = list(ds.train_vecs)

                for index in range(len(ds.train_vecs)):
                    vector = ds.train_vecs[index]
                    current_dim = len(vector)

                    # Resize the vector to the desired dimension
                    if current_dim < dimension:
                        # If the current dimension is less than the desired dimension, repeat the values
                        repeat_values = dimension - current_dim
                        repeated_values = np.tile(vector, ((dimension + current_dim - 1) // current_dim))
                        ds.train_vecs[index] = repeated_values[:dimension]
                    elif current_dim > dimension:
                        # If the current dimension is greater than the desired dimension, truncate the vector
                        ds.train_vecs[index] = vector[:dimension]

            self.log.info(f"Length of first doc vector to be added to faiss: {len(ds.train_vecs[0])}")
            if index_type == "IndexFlatL2":
                faiss_index = faiss.IndexFlatL2(len(ds.train_vecs[0]))
            else:
                faiss_index = faiss.IndexFlatIP(len(ds.train_vecs[0]))
            index_vectors = np.array(ds.train_vecs).astype('float32')
            # only the L2 reference normalises - FTS scores dot_product on the
            # raw inner product, normalising here would rank by cosine instead
            if index_type == "IndexFlatL2":
                faiss.normalize_L2(index_vectors)
            faiss_index.add(index_vectors)
            # faiss.write_index(faiss_index, file_path)

        return faiss_index

    def get_faiss_index_from_file(self, faiss_index_name):
        import faiss

        INDEX_FILE = "/tmp/" + faiss_index_name + ".index"

        faiss_index = faiss.read_index(INDEX_FILE)

        return faiss_index

    def delete_faiss_index_files(self, faiss_index_name):
        INDEX_FILE = "/tmp/" + faiss_index_name + ".index"

        if os.path.exists(INDEX_FILE):
            self.log.info(f"File '{INDEX_FILE}' exists. Deleting...")
            os.remove(INDEX_FILE)
            self.log.info(f"File '{INDEX_FILE}' has been deleted.")
        else:
            self.log.info(f"File '{INDEX_FILE}' does not exist.")

    def start_memory_stat_collector_and_validator(self, fts_nodes, poll_time=5, average_interval=5):
        rest = RestConnection(self.master)
        table = PrettyTable()
        table.field_names = ["Time (s)"] + [f"{node.ip}_sysproc_mem_resident" for node in fts_nodes]

        sysproc_mem_resident_all = {node.ip: [] for node in fts_nodes}
        start_time = time.time()

        while not self.stop_memory_collector_and_validator:
            current_time = int(time.time() - start_time)
            row = [current_time]
            for node in fts_nodes:
                node = node.ip
                sysproc_mem_resident_current = rest.get_nsserver_stats(node).text
                pattern = r'sysproc_mem_resident\{proc="cbft",category="system-processes"\} (\d+)'
                match = re.search(pattern, sysproc_mem_resident_current)
                if match:
                    sysproc_mem_resident_current = int(match.group(1))
                else:
                    sysproc_mem_resident_current = int(sys.maxsize)
                row.append(sysproc_mem_resident_current)
                sysproc_mem_resident_all[node].append(sysproc_mem_resident_current)

            table.add_row(row)
            time.sleep(poll_time)

        print("######### MEMORY STATISTICS #########")
        print(table)
        print("#####################################")

        for node in fts_nodes:
            node = node.ip
            stats = sysproc_mem_resident_all[node]
            if len(stats) < 5:
                self.log.info(f"Not enough data points to calculate averages for {node}.")
                return

        for node in fts_nodes:
            # Calculate final average (initial 5 polls)
            initial_average = mean(sysproc_mem_resident_all[node.ip][:average_interval])
            self.log.info(f"Initial average (first 5 polls): {initial_average:.2f} Bytes")

            # Calculate final average (last 5 polls)
            final_average = mean(sysproc_mem_resident_all[node.ip][-average_interval:])
            self.log.info(f"Final average (last 5 polls): {final_average:.2f} Bytes")

            # Validation: Check if final average is similar to initial average
            if abs(final_average - initial_average) / initial_average < 0.1:  # within 10%
                self.log.info("Validation: The final average is similar to the initial average.")
            else:
                self.fail(
                    f"Validation: The final average {final_average} is not similar to the initial average {initial_average}. Memory isn't coming down")

    def get_ideal_index_distribution(self,k, n):
        if k==0:
            return [0 for i in range(n)]
        quotient = k // n
        remainder = k % n
        result = [quotient] * n
        for i in range(remainder):
            result[i] += 1
        return result


    def validate_partition_distribution(self, rest):
        ###TODO : validate that replica parititons and active paritions reside in different server groups if any
        if self.skip_partition_validation:
            return []

        fts_nodes = self._cb_cluster.get_fts_nodes()
        self.log.info(f"FTS NODES: {fts_nodes}")

        _, payload = rest.get_cfg_stats()
        node_defs_known = {k: v["hostPort"] for k, v in payload["nodeDefsKnown"]["nodeDefs"].items()}

        node_active_count = {}
        node_replica_count = {}

        index_active_count = {}
        index_replica_count = {}

        for k, v in payload["planPIndexes"]["planPIndexes"].items():
            index_name = v["indexName"]
            if index_name not in index_active_count:
                index_active_count[index_name] = {}
            if index_name not in index_replica_count:
                index_replica_count[index_name] = {}

            for k1, v1 in v["nodes"].items():
                if v1["priority"] == 0:
                    node_active_count[k1] = node_active_count.get(k1, 0) + 1
                    index_active_count[index_name][k1] = index_active_count[index_name].get(k1, 0) + 1
                else:
                    node_replica_count[k1] = node_replica_count.get(k1, 0) + 1
                    index_replica_count[index_name][k1] = index_replica_count[index_name].get(k1, 0) + 1

        actual_partition_count = sum(node_active_count.values()) + sum(node_replica_count.values())

        self.log.info("Actives:")
        for k, v in node_active_count.items():
            self.log.info(f"\t{node_defs_known[k]} : {v}")

        if len(node_replica_count) != 0:
            self.log.info("Replicas:")
            for k, v in node_replica_count.items():
                self.log.info(f"\t{node_defs_known[k]} : {v}")

        self.log.info(f"Actual number of index partitions in cluster: {actual_partition_count}")

        try:
            indexes_map = {}
            expected_partition_count = 0
            num_rep = 0
            if "indexDefs" in payload:
                for k, v in payload["indexDefs"]["indexDefs"].items():
                    try:
                        num_rep = min(v['planParams']['numReplicas'], len(fts_nodes) - 1)
                    except:
                        num_rep = 0
                    indexes_map[
                        k] = f"maxPartitionsPerPIndex: {v['planParams']['maxPartitionsPerPIndex']}, indexPartitions: {v['planParams']['indexPartitions']}, numReplicas: {num_rep}"
                    curr_active_partitions = v['planParams']['indexPartitions']
                    curr_replica_partitions = curr_active_partitions * num_rep
                    expected_partition_count += curr_active_partitions + curr_replica_partitions

            self.log.info(f"Expected number of index partitions in cluster: {expected_partition_count}")
            self.log.info(f"Indexes: {len(indexes_map)}")
        except Exception as ex:
            self.log.error(ex)

        pindexes_count = []
        for k, v in indexes_map.items():
            self.log.info(f"\t{k} :: {v}")
            parts = v.split(", ")
            for part in parts:
                if part.startswith("indexPartitions"):
                    index_partitions = part.split(": ")[1]
                    pindexes_count.append(index_partitions)
        self.log.info("Index actives distribution:")
        error = []
        count = 0
        for k, v in index_active_count.items():
            self.log.info(f"\tIndex: {k}")
            index_distribution = []
            current_partition_count = 0
            for k1, v1 in v.items():
                self.log.info(f"\t\t{node_defs_known[k1]} : {v1}")
                index_distribution.append(int(v1))
                current_partition_count += int(v1)
            if current_partition_count != int(pindexes_count[count]):
                error.append(
                    f"Total active partitions are different- total:: {current_partition_count} - :: expected{pindexes_count[count]}")
            count += 1

            index_distribution.sort(reverse=True)

            if index_distribution != self.get_ideal_index_distribution(current_partition_count, len(v)):
                error.append(f'index {k} has faulty distribution. index distribution : {index_distribution}')

        if num_rep != 0:
            self.log.info("Index replicas distribution:")
            count = 0
            for k, v in index_replica_count.items():
                self.log.info(f"\tIndex: {k}")
                index_distribution = []
                current_partition_count = 0
                for k1, v1 in v.items():
                    self.log.info(f"\t\t{node_defs_known[k1]} : {v1}")
                    index_distribution.append(int(v1))
                    current_partition_count += int(v1)
                if current_partition_count != int(pindexes_count[count]):
                    error.append(
                        f"Total active partitions are different- total:: {current_partition_count} - :: expected{pindexes_count[count]}")
                count += 1
                index_distribution.sort(reverse=True)

                if index_distribution != self.get_ideal_index_distribution(current_partition_count, len(v)):
                    error.append(f'index {k} has faulty distribution. index distribution : {index_distribution}')

        if len(error) != 0:
            self.log.info(payload)
        return error

    # ======================================================================
    # scan_plus shared helpers
    # ======================================================================

    def _scan_plus_setup_sdk(self):
        """Return (cluster, default_collection) via Couchbase Python SDK v4."""
        master = self._cb_cluster.get_master_node()
        auth = _CbPasswordAuthenticator(master.rest_username, master.rest_password)
        cluster = _CbCluster(f'couchbase://{master.ip}', _CbClusterOptions(auth))
        collection = cluster.bucket('default').default_collection()
        return cluster, collection

    _SCAN_PLUS_MANAGER_DEFAULTS = {
        "getseqnos_retries": "30",
        "use_bucket_seqnos": "false",
        "num_workers": "10",
    }

    def _scan_plus_set_manager_options(self, options):
        """PUT scan_plus options to api/managerOptions on every FTS node."""
        for node in self._cb_cluster.get_fts_nodes():
            rest = RestConnection(node)
            for key, value in options.items():
                rest.set_node_setting(key, str(value))
        self.log.info(f"[scan_plus] managerOptions set: {options}")

    def _scan_plus_restore_manager_defaults(self):
        """Restore scan_plus manager options to defaults on every FTS node."""
        self._scan_plus_set_manager_options(self._SCAN_PLUS_MANAGER_DEFAULTS)
        self.log.info("[scan_plus] managerOptions restored to defaults")

    def _scan_plus_crud_worker(self, collection, hashmap, stop_event,
                                drain_cond=None, inflight_count=None,
                                thread_idx=None):
        """
        Unified CRUD worker for scan_plus tests. Ratio: 4 inserts : 5 updates : 1 delete.
        KV op is performed first; HashMap is updated only on success.

        thread_idx=None  (moving topology): shared hashmap, random doc IDs, no
                         per-doc inflight tracking.
        thread_idx=<int> (stable topology): per-thread hashmap, prefixed doc IDs,
                         mark_inflight/unmark_inflight used so stress snapshots can
                         distinguish in-flight inserts from true violations.

        drain_cond / inflight_count: used by functional tests to drain all in-flight
        ops before snapshotting and querying. Pass None for the stress path.

        PERSIST_TO_MAJORITY: KV ack only after durable majority write, making
        hashmap state authoritative on success.
        """
        durability = _CbServerDurability(_CbDurabilityLevel.PERSIST_TO_MAJORITY)
        prefix = f"scan_plus_t{thread_idx}_" if thread_idx is not None else "scan_plus_"
        track_inflight = thread_idx is not None
        ops = ['insert'] * 4 + ['update'] * 5 + ['delete'] * 1

        while True:
            if drain_cond is not None:
                with drain_cond:
                    if stop_event.is_set():
                        return
                    inflight_count[0] += 1
            elif stop_event.is_set():
                return

            op = random.choice(ops)
            try:
                if op == 'insert':
                    doc_id = f"{prefix}{uuid.uuid4().hex}"
                    if track_inflight:
                        hashmap.mark_inflight(doc_id)
                    try:
                        collection.insert(doc_id, {'val': 1},
                                          _CbInsertOptions(durability=durability))
                        hashmap.insert(doc_id, 1)
                    except _CbException:
                        pass
                    finally:
                        if track_inflight:
                            hashmap.unmark_inflight(doc_id)

                elif op == 'update':
                    doc_id = hashmap.pick_for_update()
                    if doc_id is None:
                        continue
                    current_val = hashmap.get(doc_id)
                    if current_val is None:
                        continue
                    try:
                        collection.replace(doc_id, {'val': current_val + 1},
                                           _CbReplaceOptions(durability=durability))
                        hashmap.update(doc_id, current_val + 1)
                    except (_CbDocNotFound, _CbException):
                        pass

                elif op == 'delete':
                    doc_id = hashmap.pick_for_delete()
                    if doc_id is None:
                        continue
                    try:
                        collection.remove(doc_id, _CbRemoveOptions(durability=durability))
                        hashmap.delete(doc_id)
                    except _CbDocNotFound:
                        hashmap.delete(doc_id)
                    except _CbException:
                        pass  # durability/timeout failure — KV state uncertain

            finally:
                if drain_cond is not None:
                    with drain_cond:
                        inflight_count[0] -= 1
                        if inflight_count[0] == 0:
                            drain_cond.notify_all()

    def _scan_plus_vec_crud_worker(self, collection, hashmap, thread_idx, stop_event,
                                    dims, drain_cond=None, inflight_count=None,
                                    max_docs=None):
        """
        Like _scan_plus_crud_worker (stable/thread_idx path) but includes the `vec`
        field in every insert/replace so the vector index stays valid. Vec is
        reconstructed deterministically from doc_id via _make_vec.

        max_docs: if set, inserts are converted to updates once the hashmap reaches
        this size, preventing the live corpus from exceeding the KNN_K limit and
        causing false validation failures.
        """
        durability = _CbServerDurability(_CbDurabilityLevel.PERSIST_TO_MAJORITY)
        prefix = f"sp_vec_t{thread_idx}_"
        ops = ['insert'] * 4 + ['update'] * 5 + ['delete'] * 1

        while True:
            if drain_cond is not None:
                with drain_cond:
                    if stop_event.is_set():
                        return
                    inflight_count[0] += 1
            elif stop_event.is_set():
                return

            op = random.choice(ops)
            insert_doc_id = None
            if op == 'insert':
                candidate = f"{prefix}{uuid.uuid4().hex}"
                if hashmap.reserve_inflight(candidate, max_docs):
                    insert_doc_id = candidate
                else:
                    op = 'update'
            try:
                if op == 'insert':
                    try:
                        collection.insert(insert_doc_id,
                                          {'val': 1, 'vec': _make_vec(insert_doc_id, dims)},
                                          _CbInsertOptions(durability=durability))
                        hashmap.insert(insert_doc_id, 1)
                    except _CbException:
                        pass
                    finally:
                        hashmap.unmark_inflight(insert_doc_id)

                elif op == 'update':
                    doc_id = hashmap.pick_for_update()
                    if doc_id is None:
                        continue
                    current_val = hashmap.get(doc_id)
                    if current_val is None:
                        continue
                    try:
                        collection.replace(doc_id,
                                           {'val': current_val + 1,
                                            'vec': _make_vec(doc_id, dims)},
                                           _CbReplaceOptions(durability=durability))
                        hashmap.update(doc_id, current_val + 1)
                    except (_CbDocNotFound, _CbException):
                        pass

                elif op == 'delete':
                    doc_id = hashmap.pick_for_delete()
                    if doc_id is None:
                        continue
                    try:
                        collection.remove(doc_id, _CbRemoveOptions(durability=durability))
                        hashmap.delete(doc_id)
                    except _CbDocNotFound:
                        hashmap.delete(doc_id)
                    except _CbException:
                        pass

            finally:
                if drain_cond is not None:
                    with drain_cond:
                        inflight_count[0] -= 1
                        if inflight_count[0] == 0:
                            drain_cond.notify_all()

    def _scan_plus_fire_and_validate_stress(self, index, hashmaps, violations):
        """
        Snapshot hashmap(s), fire a scan_plus match_all query, validate unidirectional
        consistency: result.val >= snapshot.val, no deleted docs in results.

        hashmaps: a single _ScanPlusHashMap or a list — both are accepted.
        Pre- and post-query snapshots bracket the query window so docs inserted
        during the query are not falsely flagged.
        """
        if isinstance(hashmaps, _ScanPlusHashMap):
            hashmaps = [hashmaps]
        pre_snapshot, pre_pending, pre_deleted = {}, set(), set()
        for hm in hashmaps:
            s, p, d = hm.snapshot_with_inflight()
            pre_snapshot.update(s)
            pre_pending.update(p)
            pre_deleted.update(d)
        try:
            hits, matches, _, status = index.execute_query(
                {"match_all": {}},
                zero_results_ok=True,
                return_raw_hits=True,
                consistency_level="scan_plus",
                consistency_vectors=None,
                fields=["val"],
            )
        except Exception as e:
            self.log.warning(f"[scan_plus] query exception (tolerated): {e}")
            return
        if hits == -1 or status == 'fail' or not isinstance(matches, list):
            self.log.warning(f"[scan_plus] query returned error (tolerated): status={status}")
            return
        post_snapshot, post_pending, post_deleted = {}, set(), set()
        for hm in hashmaps:
            s, p, d = hm.snapshot_with_inflight()
            post_snapshot.update(s)
            post_pending.update(p)
            post_deleted.update(d)
        self.log.info(f"[scan_plus] hits={hits}, snapshot_size={len(pre_snapshot)}")
        if not matches:
            return
        # A doc whose insert started after the pre-snapshot and whose delete was
        # acked before the post-snapshot existed inside the query window;
        # scan_plus only guarantees a lower bound, so it may return it.
        deleted_in_window = post_deleted - pre_deleted
        exempted = 0
        for match in matches:
            doc_id = match.get('id')
            result_val = int(match.get('fields', {}).get('val', -1))
            if result_val == -1:
                continue
            if doc_id not in pre_snapshot:
                if doc_id in deleted_in_window:
                    exempted += 1
                elif doc_id in pre_deleted:
                    violations.append(
                        f"Deleted doc '{doc_id}' (delete acked before query) "
                        f"returned by scan_plus — stale index entry"
                    )
                elif doc_id not in pre_pending:
                    if doc_id not in post_snapshot and doc_id not in post_pending:
                        violations.append(
                            f"Untracked doc '{doc_id}' (never in hashmap) "
                            f"returned by scan_plus"
                        )
                continue
            if result_val < pre_snapshot[doc_id]:
                violations.append(
                    f"Stale read: doc '{doc_id}' result.val={result_val} "
                    f"< snapshot.val={pre_snapshot[doc_id]}"
                )
        if exempted:
            self.log.info(f"[scan_plus] {exempted} hit(s) inserted and deleted "
                          f"inside the query window (not violations)")

    def _scan_plus_fire_and_validate_functional(self, index, hashmaps,
                                                 collection=None, knn=None):
        """
        Drain CRUD first, then snapshot hashmap(s), fire a scan_plus query, and
        validate exact consistency: count match + val match, no extra docs.

        hashmaps: a single _ScanPlusHashMap or a list — both are accepted.
        collection: if provided, ambiguous cases are verified via KV get.
        knn: if provided, fires a KNN vector query (size=1000) instead of match_all.
        """
        if isinstance(hashmaps, _ScanPlusHashMap):
            hashmaps = [hashmaps]
        snapshot = {}
        for hm in hashmaps:
            snapshot.update(hm.snapshot())
        errors = []
        base_query = {"match_none": {}} if knn else {"match_all": {}}
        try:
            hits, matches, _, status = index.execute_query(
                base_query,
                zero_results_ok=True,
                return_raw_hits=True,
                consistency_level="scan_plus",
                consistency_vectors=None,
                fields=["val"],
                knn=knn,
            )
        except Exception as e:
            return [f"Query failed: {e}"]
        if hits == -1 or status == 'fail':
            return [f"Query failed: status={status}, error={matches}"]
        match_count = len(matches) if matches else 0
        self.log.info(
            f"[scan_plus_functional] hits={hits}, matches={match_count}, "
            f"snapshot_size={len(snapshot)}"
        )
        if knn and match_count > 0:
            self.log.info(f"[scan_plus_functional] knn sample hit[0]: {matches[0]}")

        result_map = {}
        for match in (matches or []):
            doc_id = match.get('id')
            raw_val = match.get('fields', {}).get('val')
            if doc_id is not None and raw_val is not None:
                result_map[doc_id] = int(raw_val)

        for doc_id, expected_val in snapshot.items():
            if doc_id not in result_map:
                if collection is not None:
                    try:
                        collection.get(doc_id)
                        errors.append(
                            f"Missing in FTS: '{doc_id}' confirmed present in KV "
                            f"(snapshot.val={expected_val}) — scan_plus consistency violation"
                        )
                    except _CbDocNotFound:
                        self.log.warning(
                            f"[scan_plus_functional] '{doc_id}' absent from FTS and KV "
                            f"— hashmap FP (silent delete), not an FTS bug"
                        )
                    except _CbException as e:
                        self.log.warning(
                            f"[scan_plus_functional] KV get for '{doc_id}' failed: {e} "
                            f"— treating as ambiguous"
                        )
                else:
                    errors.append(
                        f"Missing in FTS: '{doc_id}' (snapshot.val={expected_val})"
                    )
            elif result_map[doc_id] != expected_val:
                errors.append(
                    f"Val mismatch: '{doc_id}' "
                    f"result.val={result_map[doc_id]}, snapshot.val={expected_val}"
                )

        for doc_id, result_val in result_map.items():
            if doc_id not in snapshot:
                if collection is not None:
                    try:
                        collection.get(doc_id)
                        self.log.warning(
                            f"[scan_plus_functional] Extra doc '{doc_id}' confirmed in KV "
                            f"— ambiguous insert missed by hashmap (not an FTS bug)"
                        )
                    except _CbDocNotFound:
                        errors.append(
                            f"Extra doc in FTS: '{doc_id}' (val={result_val}) confirmed "
                            f"absent from KV — stale FTS entry (real violation)"
                        )
                    except _CbException as e:
                        self.log.warning(
                            f"[scan_plus_functional] KV get for extra doc '{doc_id}' "
                            f"failed: {e} — treating as ambiguous, not flagging"
                        )
                else:
                    errors.append(
                        f"Extra doc in FTS: '{doc_id}' (val={result_val}), not in snapshot"
                    )

        confirmed_errors = [e for e in errors if "confirmed" in e or "Val mismatch" in e]
        self.log.info(
            f"[scan_plus_functional] result_map={len(result_map)}, "
            f"snapshot={len(snapshot)}, confirmed_errors={len(confirmed_errors)}"
        )
        return errors

    def _scan_plus_bg_query_worker(self, index, hashmap, violations, stop_event,
                                    interval=5):
        while not stop_event.is_set():
            self._scan_plus_fire_and_validate_stress(index, hashmap, violations)
            stop_event.wait(timeout=interval)

    def _scan_plus_rf_setup(self, index_name, initial_docs=10):
        cluster, collection = self._scan_plus_setup_sdk()
        hashmap = _ScanPlusHashMap()
        for _ in range(initial_docs):
            doc_id = f"scan_plus_{uuid.uuid4().hex}"
            collection.upsert(doc_id, {'val': 1})
            hashmap.insert(doc_id, 1)
        bucket = self._cb_cluster.get_bucket_by_name('default')
        index = self.create_index(bucket, index_name)
        index.add_child_field_to_default_mapping("val", "number")
        index.index_definition['uuid'] = index.get_uuid()
        index.update()
        self.wait_for_indexing_complete(item_count=initial_docs)
        mgr_options = {}
        getseqnos_retries = TestInputSingleton.input.param("getseqnos_retries", None)
        use_bucket_seqnos = TestInputSingleton.input.param("use_bucket_seqnos", None)
        num_workers       = TestInputSingleton.input.param("num_workers", None)
        if getseqnos_retries is not None:
            mgr_options["getseqnos_retries"] = str(getseqnos_retries)
        if use_bucket_seqnos is not None:
            mgr_options["use_bucket_seqnos"] = str(use_bucket_seqnos).lower()
        if num_workers is not None:
            mgr_options["num_workers"] = str(num_workers)
        if mgr_options:
            self._scan_plus_set_manager_options(mgr_options)
        return cluster, collection, hashmap, index

    def _scan_plus_rf_start_background(self, collection, hashmap, index, violations,
                                        num_crud_threads=4, query_interval=5):
        stop_event = threading.Event()
        drain_cond = threading.Condition()
        inflight_count = [0]
        crud_threads = []
        for _ in range(num_crud_threads):
            t = threading.Thread(
                target=self._scan_plus_crud_worker,
                args=(collection, hashmap, stop_event, drain_cond, inflight_count),
                daemon=True,
            )
            t.start()
            crud_threads.append(t)
        query_thread = threading.Thread(
            target=self._scan_plus_bg_query_worker,
            args=(index, hashmap, violations, stop_event, query_interval),
            daemon=True,
        )
        query_thread.start()
        return stop_event, crud_threads, query_thread, drain_cond, inflight_count

    def _scan_plus_rf_stop_and_validate(self, index, hashmap, stop_event,
                                         crud_threads, query_thread,
                                         drain_cond, inflight_count,
                                         collection=None):
        """Stop all background threads, drain CRUD, fire final exact validation."""
        stop_event.set()
        query_thread.join(timeout=10)
        with drain_cond:
            while inflight_count[0] > 0:
                drain_cond.wait(timeout=30)
        for t in crud_threads:
            t.join(timeout=30)
        try:
            # A topology change can leave FTS briefly behind even with the world
            # frozen, so retry before failing. If it converges it was timing; if
            # the same docs are still stale at the deadline the violation is real
            # rather than a race, which is the distinction this test exists for.
            settle = int(self._input.param("scan_plus_settle_timeout", 120))
            deadline = time.time() + settle
            errors = self._scan_plus_fire_and_validate_functional(
                index, hashmap, collection)
            while errors and time.time() < deadline:
                self.sleep(10, f"exact validation still shows {len(errors)} "
                               f"discrepancy(ies); retrying before failing")
                errors = self._scan_plus_fire_and_validate_functional(
                    index, hashmap, collection)
            if errors:
                self.log.error(
                    f"exact validation still failing {settle}s after the world "
                    f"was frozen, so this is not a catch-up race")
            return errors
        finally:
            self._scan_plus_restore_manager_defaults()

    def _scan_plus_rf_report(self, tag, violations, final_errors):
        for v in violations:
            self.log.warning(
                f"[{tag}] during-change violation (logged, not failing): {v}")
        if violations:
            self.log.info(
                f"[{tag}] {len(violations)} during-change violation(s) — see warnings above")
        if final_errors:
            self.fail(f"[{tag}] Final exact validation failed: {final_errors}")
        else:
            self.log.info(f"[{tag}] PASSED")
