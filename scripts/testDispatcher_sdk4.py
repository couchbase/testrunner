import base64
import configparser
import ipaddress
import json
import logging
import os as OS
import subprocess
import time
import traceback
import urllib.parse
import requests
from copy import deepcopy
from optparse import OptionParser
from uuid import uuid4

import paramiko
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.options import ClusterOptions

import capella
import cloud_provision
import find_rerun_job
import httplib2
from constants.cb_constants.rel_branch_map import CB_VERSION_NAME
from server_manager import ServerManager
from lib.table_view import TableView

# takes an ini template as input, standard out is populated with the server pool
# need a descriptor as a parameter
# need a timeout param

POLL_INTERVAL = 60
MAX_DISPATCH_FAILURES = 3

TEST_SUITE_DB = '172.23.217.21'
TEST_SUITE_DB_USER_NAME = 'Administrator'
TEST_SUITE_DB_PASSWORD = "esabhcuoc"
TIMEOUT = 120
SSH_NUM_RETRIES = 3
SSH_POLL_INTERVAL = 20
QE_SERVER_POOL_BUCKET = 'QE-server-pool'

DOCKER = "DOCKER"
AWS = "AWS"
# AWS_ONDEMAND = same as AWS for CB/ES provisioning, but the Jenkins slave is
# also spun up on-demand in AWS (via the EC2 cloud plugin) instead of a static
# on-prem slave, and the build is pulled from S3 (latestbuilds is unreachable
# from AWS). See aws-poc-estimation/FTS_AWS_OnDemand_Design.md.
AWS_ONDEMAND = "AWS_ONDEMAND"
AZURE = "AZURE"
GCP = "GCP"
KUBERNETES = "KUBERNETES"
VM = "VM"
CAPELLA_LOCAL = "CAPELLA_LOCAL"
SERVERLESS_ONCLOUD = "SERVERLESS_ONCLOUD"
PROVISIONED_ONCLOUD = "PROVISIONED_ONCLOUD"
ELIXIR_ONPREM = "ELIXIR_ONPREM"
ON_PREM_PROVISIONED = "ON_PREM_PROVISIONED"
SERVERLESS_COLUMNAR = "SERVERLESS_COLUMNAR"

# Frameworks whose ini file may need to be fetched from GitHub, keyed by
# the doc's "framework" value. RTAF's ini never lives in this repo's
# b/resources/, so it's always fetched. Others (e.g. TAF) normally have
# their ini committed here already, and are only fetched as a fallback
# when a branch (e.g. TAF's "trinity") adds a new ini that hasn't been
# ported into this repo's master yet.
FRAMEWORK_GITHUB_REPO_MAP = {
    # "testrunner": "couchbase/testrunner",
    "TAF": "couchbaselabs/TAF",
    "RTAF": "couchbaselabs/RTAF",
}

CLOUD_SERVER_TYPES = [AWS, AWS_ONDEMAND, AZURE, GCP, SERVERLESS_ONCLOUD,
                      PROVISIONED_ONCLOUD, SERVERLESS_COLUMNAR]

DEFAULT_ARCHITECTURE = "x86_64"
DEFAULT_SERVER_TYPE = VM
log = logging.getLogger()
Server_Manager_Obj = None


def sleep_function(seconds, message=None):
    log.info(f"Sleeping for {seconds} seconds. Reason: {message}")
    time.sleep(seconds)


# Configure logging with dynamic log level
def setup_logging(log_level):
    """Setup logging with configurable log level."""
    log_format = '%(asctime)s: %(funcName)s:L%(lineno)d: %(levelname)s: %(message)s'
    log_level = getattr(logging, str(log_level).upper())

    logging.basicConfig(
        level=log_level,
        format=log_format,
        datefmt='%Y-%m-%d %H:%M:%S')


def getNumberOfServers(iniFile):
    f = open(iniFile)
    contents = f.read()
    f.close()
    return contents.count('dynamic')


def getNumberOfAddpoolServers(iniFile, addPoolId):
    f = open(iniFile)
    contents = f.read()
    f.close()
    try:
        return contents.count(addPoolId)
    except Exception as e:
        log.error(f"Error in getNumberOfAddpoolServers: {str(e)}")
        return 0


def get_ssh_username_password(ini_file_name):
    u_name, p_word = None, None
    for line in open(ini_file_name).readlines():
        if u_name is None and "username:" in line:
            arr = line.split(":")[1:]
            u_name = arr[0].rstrip()
        if p_word is None and "password:" in line:
            arr = line.split(":")[1:]
            p_word = arr[0].rstrip()

        if u_name and p_word:
            break
    return u_name, p_word


def rreplace(str, pattern, num_replacements):
    return str.rsplit(pattern, num_replacements)[0]


def get_dashboard_descriptor(job):
    """Build the dashboard descriptor for a job.

    RTAF jobs are aggregated (one Jenkins trigger covering every
    subcomponent for a component), so the descriptor carries the
    {subcomponent: confFile} map instead of a single subcomponent name.
    """
    if job['framework'] == 'RTAF' and 'subcomponent_conf_map' in job:
        return urllib.parse.quote(json.dumps(job['subcomponent_conf_map']))
    return urllib.parse.quote(job['subcomponent'])


def ensure_rtaf_not_mixed_with_other_frameworks(tests_to_launch):
    """RTAF jobs get aggregated per (component, iniFile) and dispatched
    out of original query order (see aggregate_rtaf_jobs). Mixing RTAF
    with other frameworks in the same dispatch run would silently
    reorder the non-RTAF jobs relative to the query, so refuse to
    proceed if both are present."""
    frameworks = {job['framework'] for job in tests_to_launch}
    if 'RTAF' in frameworks and len(frameworks) > 1:
        raise Exception(
            "RTAF cannot be dispatched together with other frameworks "
            f"in the same run. Frameworks found: {sorted(frameworks)}. "
            "Run RTAF components separately from non-RTAF components.")


def aggregate_rtaf_jobs(tests_to_launch):
    """Collapse per-subcomponent RTAF job entries into a single job per
    (component, iniFile), carrying a {subcomponent: confFile} map. All
    other frameworks are left untouched.

    Grouping is keyed on iniFile (not just component) because iniFile
    determines the cluster topology/serverCount that gets booked for the
    single Jenkins trigger. Jobs needing different topologies (e.g. a
    1-node vs a 3-node suite) must never share one booking/trigger, since
    the executor books servers once per trigger and runs the whole map as
    a train against that one cluster. RTAF subcomponents are unique
    within a (component, iniFile) group, so grouping on that pair alone
    is safe.
    """
    rtaf_groups = {}
    other_jobs = []
    for job in tests_to_launch:
        if job['framework'] == 'RTAF':
            rtaf_groups.setdefault(
                (job['component'], job['iniFile']), []).append(job)
        else:
            other_jobs.append(job)

    aggregated_rtaf_jobs = []
    for (component, ini_file), jobs in rtaf_groups.items():
        aggregated_job = deepcopy(jobs[0])
        aggregated_job['subcomponent_conf_map'] = {
            job['subcomponent']: job['confFile'] for job in jobs}
        aggregated_job['subcomponent'] = "None"
        aggregated_job['confFile'] = "None"
        aggregated_rtaf_jobs.append(aggregated_job)

    return other_jobs + aggregated_rtaf_jobs


def fetch_ini_from_github(ini_file, repo, ref):
    """Fetch an ini file from an internal GitHub repo and write it to
    ini_file's path relative to the current working directory."""
    gh_user = OS.environ.get("GITHUB_USER")
    gh_token = OS.environ.get("GITHUB_TOKEN")
    if not gh_user or not gh_token:
        raise Exception(
            "GITHUB_USER/GITHUB_TOKEN env vars must be set to fetch "
            f"{ini_file} from {repo}")

    url = f"https://raw.githubusercontent.com/{repo}/{ref}/{ini_file}"
    response = requests.get(url, auth=(gh_user, gh_token), timeout=30)
    response.raise_for_status()

    parent_dir = OS.path.dirname(ini_file)
    if parent_dir:
        OS.makedirs(parent_dir, exist_ok=True)
    with open(ini_file, "wb") as f:
        f.write(response.content)
    log.info(f"Fetched {ini_file} from {repo}@{ref}")


def get_available_servers_count(options=None, is_addl_pool=False,
                                os_version="", pool_id=None):
    if options.is_dynamic_vms == "true" and not is_addl_pool:
        return int(Server_Manager_Obj.get_dynamic_vms_available_count(
            os_type=os_version))
    if options.serverType == DOCKER:
        count = Server_Manager_Obj.get_available_count(os_type=os_version,
                                                       pool_id=pool_id,
                                                       docker=True)
    else:
        count = Server_Manager_Obj.get_available_count(os_type=os_version,
                                                       pool_id=pool_id)

    count = int(count)
    return count


def get_servers_cloud(options, descriptor, how_many, is_addl_pool, os_version,
                      pool_id):
    descriptor = urllib.parse.unquote(descriptor)
    type = "couchbase"
    if is_addl_pool:
        type = pool_id
    if options.serverType in (AWS, AWS_ONDEMAND):
        ssh_key_path = OS.environ.get("AWS_SSH_KEY")
        return cloud_provision.aws_get_servers(
            descriptor, how_many, os_version, type, ssh_key_path,
            options.architecture, gpu_count=int(options.gpu_count),
            instance_type=options.instance_type), None
    elif options.serverType == GCP:
        ssh_key_path = OS.environ.get("GCP_SSH_KEY")
        return cloud_provision.gcp_get_servers(
            descriptor, how_many, os_version, type, ssh_key_path,
            options.architecture), None
    elif options.serverType == AZURE:
        """Azure provisioning via SSH keypair."""
        ssh_public_key_path = OS.environ.get("AZURE_SSH_PUBLIC_KEY")
        ssh_private_key_path = OS.environ.get("AZURE_SSH_PRIVATE_KEY")
        # Azure VMs are addressed by name (<descriptor>-0, -1, ...), so the
        # additional pool must not reuse the main pool's names: otherwise
        # create_or_update targets the main pool's <descriptor>-0 and, with
        # a different image (elastic-fts is centos7, the job is azurelinux),
        # Azure refuses it with CannotUpdatePlan. az_terminate matches VMs by
        # descriptor prefix, so these are still released with the job.
        az_name = descriptor + "-addl" if is_addl_pool else descriptor
        return cloud_provision.az_get_servers(
            az_name, how_many, os_version, type, ssh_public_key_path,
            ssh_private_key_path)
    elif options.serverType == SERVERLESS_ONCLOUD:
        return [], []
    elif options.serverType == PROVISIONED_ONCLOUD:
        return [], []
    elif options.serverType == SERVERLESS_COLUMNAR:
        return [], []


def get_servers(options=None, descriptor="", test=None, how_many=0,
                is_addl_pool=False, os_version="", pool_id=None):
    if options.serverType in CLOUD_SERVER_TYPES:
        return get_servers_cloud(options, descriptor, how_many, is_addl_pool,
                                 os_version, pool_id)

    if options.is_dynamic_vms == "true" and not is_addl_pool:
        ip_list = Server_Manager_Obj.get_dynamic_vms(
            username=descriptor,
            count=how_many,
            os_type=os_version,
            pool_id=pool_id,
            expires_in_minutes=test['timeLimit'] if test else None)
        return ip_list, None

    if options.serverType == DOCKER:
        ip_list = Server_Manager_Obj.get_dockers(
            username=descriptor,
            count=how_many,
            pool_id=pool_id)
    else:
        ip_list = Server_Manager_Obj.get_servers(
            username=descriptor,
            count=how_many,
            os_type=os_version,
            expires_in=test['timeLimit'],
            pool_id=pool_id,
            dont_reserve=False)
    return ip_list, None


def check_servers_via_ssh(servers=[], test=None):
    alive_servers = []
    bad_servers = []
    for server in servers:
        if is_vm_alive(
                server=server,
                ssh_username=test['ssh_username'],
                ssh_password=test['ssh_password']):
            alive_servers.append(server)
        else:
            bad_servers.append(server)
    return alive_servers, bad_servers


def is_vm_alive(server="", ssh_username="", ssh_password=""):
    try:
        if '[' in server or ']' in server:
            server = server.replace('[', '')
            server = server.replace(']','')
        _ = ipaddress.ip_address(server).version
    except ValueError as e:
        log.critical(f"Invalid address for {server}: {str(e)}")
        return False
    num_retries = 1
    while num_retries <= SSH_NUM_RETRIES:
        try:
            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh.connect(
                hostname=server,
                username=ssh_username,
                password=ssh_password)
            ssh.close()
            log.info(f"SSH to {server} successful")
            return True
        except Exception as e:
            num_retries = num_retries + 1
            sleep_function(
                SSH_POLL_INTERVAL,
                f"Exception occured while trying to ssh {server}: {str(e)}")
            continue

    log.critical(f"{server} is unreachable. Tried {num_retries-1} times")
    return False


def flatten_param_to_str(value):
    """
    Convert dict/list -> str
    """
    result = ""
    if isinstance(value, dict):
        result = '{'
        for key, val in value.items():
            if isinstance(val, dict) or isinstance(val, list):
                result += flatten_param_to_str(val)
            else:
                try:
                    val = int(val)
                except ValueError:
                    val = '\"%s\"' % val
                result += '\"%s\":%s,' % (key, val)
        result = result.rstrip(",") + '}'
    elif isinstance(value, list):
        result = '['
        for val in value:
            if isinstance(val, dict) or isinstance(val, list):
                result += flatten_param_to_str(val)
            else:
                result += '"%s",' % val
        result = result.rstrip(",") + ']'
    return result


def extract_individual_tests_from_query_result(col_rel_version,
                                               query_result_row):
    def sub_component_is_supported_in_this_release(data_from_db_doc):
        if 'implementedIn' in data_from_db_doc \
                and RELEASE_VERSION < float(data_from_db_doc['implementedIn']):
            # Return empty list since feature not supported in this version
            print(
                f"{unsupported_feature_msg}:{data_from_db_doc['subcomponent']}")
            return False

        if 'maxVersion' in data_from_db_doc:
            if RELEASE_VERSION > float(data_from_db_doc['maxVersion']) \
                    or (col_rel_version
                        and col_rel_version > float(
                            data_from_db_doc['maxVersion'])):
                # Return empty list since feature not supported in this version
                print(f"{unsupported_feature_msg}:{data_from_db_doc['subcomponent']}")
                return False
        return True

    def populate_required_dispatcher_data(data_from_db_doc,
                                          sub_comp_dict_to_update):
        mixed_build_config = dict()
        if data["component"] == "columnar":
            if 'mixed_build_config' in data_from_db_doc:
                mixed_build_config = data_from_db_doc["mixed_build_config"]

        # Update dict with required values
        sub_comp_dict_to_update["subcomponent"] = data_from_db_doc['subcomponent']
        if "parameters" in data_from_db_doc:
            sub_comp_dict_to_update["parameters"] = data_from_db_doc['parameters']
        sub_comp_dict_to_update["mixed_build_config"] = urllib.parse.quote(
            flatten_param_to_str(mixed_build_config))

    # CBQE-8380
    global options, RELEASE_VERSION, REPO_PULLED

    # Having 'test_jobs_list' as list for the following cases:
    # Case 1: Simple dict where component/subcomponent resides in direct dict
    #         (Traditional way)
    # Case 2: subcomponents resides as list where single confFile maps to
    #         multiple subcomponents to run
    #         (GCP / AWS or even durability jobs with different levels)
    test_jobs_list = list()
    data = query_result_row['QE-Test-Suites']

    # Check if OS is compatible to run
    os_compatible = False
    if "os" not in data \
            or data['os'] == options.os \
            or (data['os'] == 'linux'
                and options.os in {'centos', 'ubuntu', 'debian'}):
        os_compatible = True

    if not os_compatible:
        # return empty list since nothing to run from this query result row
        print(f"OS not supported - {data['component']}")
        return test_jobs_list

    # Fetch common params for both cases
    # trailing spaces causes problems opening the files

    ini_file = str(data["config"]).strip()
    conf_file = str(data['confFile']).strip()
    component = str(data["component"]).strip()
    framework = data["framework"] if "framework" in data else "testrunner"
    if framework in FRAMEWORK_GITHUB_REPO_MAP and not OS.path.isfile(ini_file):
        fetch_ini_from_github(
            ini_file, FRAMEWORK_GITHUB_REPO_MAP[framework], options.branch)
    jenkins_server_url = data['jenkins_server_url'] \
        if 'jenkins_server_url' in data else options.jenkins_server_url
    jenkins_server_url = str(jenkins_server_url)
    mailing_list = data['mailing_list'] \
        if 'mailing_list' in data else 'qa@couchbase.com'
    mode = data["mode"] \
        if 'mode' in data else "rest"
    slave = data['slave'] \
        if 'slave' in data else "P0"
    support_py3 = data["support_py3"] \
        if 'support_py3' in data else "false"
    time_out = data["timeOut"] \
        if "timeOut" in data else "120"
    init_nodes = data['initNodes'].lower() == 'true' \
        if 'initNodes' in data else True
    parameters = data["parameters"] \
        if "parameters" in data else ""
    install_parameters = data["installParameters"] \
        if 'installParameters' in data else 'None'
    owner = data['owner'] \
        if 'owner' in data else 'QE'

    add_pool_id = options.addPoolId
    # if there's an additional pool, get the number
    # of additional servers needed from the ini
    add_pool_server_count = getNumberOfAddpoolServers(ini_file, add_pool_id)

    if options.serverType in CLOUD_SERVER_TYPES:
        config = configparser.ConfigParser()
        config.read(data['config'])

        for section in config.sections():
            if section == "cbbackupmgr" and config.has_option(section,
                                                              "endpoint"):
                add_pool_server_count = 1
                add_pool_id = "localstack"
                break

    ssh_u_name, ssh_p_word = get_ssh_username_password(ini_file)
    common_sub_comp_dict = {
        'component': component,
        'subcomponent': "None",
        'confFile': conf_file,
        'iniFile': ini_file,
        'serverCount': getNumberOfServers(ini_file),
        'ssh_username': ssh_u_name,
        'ssh_password': ssh_p_word,
        'addPoolServerCount': add_pool_server_count,
        'timeLimit': time_out,
        'parameters': parameters,
        'initNodes': init_nodes,
        'installParameters': install_parameters,
        'slave': slave,
        'owner': owner,
        'mailing_list': mailing_list,
        'mode': mode,
        'framework': framework,
        'addPoolId': add_pool_id,
        'target_jenkins': jenkins_server_url,
        'support_py3': support_py3,
        'mixed_build_config': {}}

    if not REPO_PULLED:
        if options.branch != "master":
            try:
                subprocess.run(
                    ["git", "fetch", "--depth", "1", "origin",
                     options.branch], check=True)
                subprocess.run(
                    ["git", "checkout", "origin/" + options.branch,
                     "--", data['config']], check=True)
            except Exception:
                print(
                    'Git error: Did not find {} in {} branch'.format(
                        data['config'], options.branch))
        try:
            subprocess.run(["git", "pull"], check=True)
        except Exception:
            print("Git pull failed !!!")
        REPO_PULLED = True

    unsupported_feature_msg = f"Not supported in {options.version} - {component}:"
    if "subcomponents" in data:
        # Config entry has multiple subcomponents to evaluate
        user_input_sub_components = options.subcomponent.split(',')
        for inner_json_dict in data['subcomponents']:
            # Create a new copy to append multiple subcomponents
            sub_comp_dict = deepcopy(common_sub_comp_dict)
            if sub_component_is_supported_in_this_release(inner_json_dict):
                # Check to consider only user input sub-components
                # Eg: if user input is 'aws_upgrade_1', then only consider
                # that alone leaving out other sub-components from the list
                if user_input_sub_components[0] != 'None' \
                        and inner_json_dict["subcomponent"] not in user_input_sub_components:
                    continue
                populate_required_dispatcher_data(inner_json_dict, sub_comp_dict)
                # Append to list for returning back
                test_jobs_list.append(sub_comp_dict)
    else:
        # Traditional way (one sub-component case)
        # Use the above template as actual dict since no need to duplicate
        sub_comp_dict = common_sub_comp_dict
        if sub_component_is_supported_in_this_release(data):
            populate_required_dispatcher_data(data, sub_comp_dict)
            # Append to list for returning back
            test_jobs_list.append(sub_comp_dict)
    return test_jobs_list


def handle_no_launch_flag(testsToLaunch, options, total_jobs_count,
                         total_servers_being_used, total_addl_servers_being_used,
                         launchString, curr_job_info):
    """Handle no launch mode by processing all tests to launch without actually launching."""
    t_index = 0
    while len(testsToLaunch) > 0:
        i = 0
        t_index += 1
        print("\n\n *** Dispatching job#{} of {} with {} servers (total={}) and {} "
              "additional "
              "servers(total={}) :  {}-{} with {}\n".format(t_index, total_jobs_count,
                                                            testsToLaunch[i]['serverCount'],
                                                            total_servers_being_used,
                                                            testsToLaunch[i][
                                                                'addPoolServerCount'],
                                                            total_addl_servers_being_used,
                                                            testsToLaunch[i]['component'],
                                                            testsToLaunch[i][
                                                                'subcomponent'],
                                                            testsToLaunch[i][
                                                                'framework'], ))
        # sample data as it is a noLaunch to get the general URL
        descriptor = "descriptor"
        dashboardDescriptor = "dashboardDescriptor"
        parameters = "parameters"
        url = launchString.format(options.version, testsToLaunch[i]['confFile'], descriptor,
                                  testsToLaunch[i]['component'], dashboardDescriptor,
                                  testsToLaunch[i]['iniFile'],
                                  urllib.parse.quote(parameters), options.os,
                                  testsToLaunch[i]['initNodes'],
                                  testsToLaunch[i]['installParameters'], options.branch,
                                  testsToLaunch[i]['slave'],
                                  urllib.parse.quote(testsToLaunch[i]['owner']),
                                  urllib.parse.quote(testsToLaunch[i]['mailing_list']),
                                  testsToLaunch[i]['mode'], testsToLaunch[i]['timeLimit'],
                                  options.columnar_version,
                                  testsToLaunch[i]['mixed_build_config'],
                                  options.is_dynamic_vms,
                                  options.rosetta_version)
        url = url + '&dispatcher_params=' + urllib.parse.urlencode(
            {"parameters": curr_job_info})
        # optional add [-docker] [-Jenkins extension] - TBD duplicate
        launchStringBase = testsToLaunch[i]['target_jenkins'] \
            + '/job/' + str(options.launch_job)
        launchStringBaseF = launchStringBase
        if options.serverType == DOCKER:
            launchStringBaseF = launchStringBase + '-docker'
        if options.test:
            launchStringBaseF = launchStringBase + '-test'
        framework = testsToLaunch[i]['framework']
        if framework != 'testrunner':
            launchStringBaseF = launchStringBaseF + "-" + framework
        elif options.jenkins is not None:
            launchStringBaseF = launchStringBaseF + '-' + options.jenkins

        url = launchStringBaseF + url
        if options.job_params:
            url = update_url_with_job_params(url, options.job_params)

        print('\n', time.asctime(time.localtime(time.time())), 'launching ', url)
        total_servers_being_used += testsToLaunch[0]['serverCount']
        total_addl_servers_being_used += testsToLaunch[0]['addPoolServerCount']
        testsToLaunch.pop(0)

    print("\n Done!")
    return


def is_executor_available_for_label(target_url, target_slave):
    try:
        # Query Jenkins queue to see if the target label already has a queued job.
        api_url = f"{target_url.rstrip('/')}/queue/api/json"
        response = requests.get(api_url)
        response.raise_for_status()
        data = response.json()
        for item in data.get('items', []):
            for action in item.get('actions', []):
                # Look for parameters that include the node label.
                if action.get('_class') == 'hudson.model.ParametersAction':
                    for param in action.get('parameters', []):
                        if param.get('_class') == 'org.jvnet.jenkins.plugins.nodelabelparameter.LabelParameterValue' \
                                and param.get('name') == 'slave' and param.get('value') == target_slave:
                            # Queue size limit is 1, no slot is available.
                            return False
        # No matching queue entries found for this label, executor is free
        return True
    except Exception as e:
        log.error(f"Error checking job queue: {e}")
    # On queue API errors, allow dispatching to avoid blocking jobs.
    return True


def main():
    global TIMEOUT
    global SSH_NUM_RETRIES
    global SSH_POLL_INTERVAL
    global REPO_PULLED
    global RELEASE_VERSION
    global options
    global Server_Manager_Obj

    usage = '%prog -s suitefile -v version -o OS'
    parser = OptionParser(usage)
    parser.add_option('-v', '--version', dest='version')
    parser.add_option('-r', '--run', dest='run')  # Should be 12 hour or weekly
    parser.add_option('-o', '--os', dest='os')
    parser.add_option('-n', '--noLaunch', action="store_true", dest='noLaunch', default=False)
    parser.add_option('-c', '--component', dest='component', default=None)
    parser.add_option('-p', '--poolId', dest='poolId', default='12hour')
    parser.add_option('-a', '--addPoolId', dest='addPoolId', default=None)
    # Used the test Jenkins
    parser.add_option('-t', '--test', dest='test', default=False, action='store_true')
    parser.add_option('-s', '--subcomponent', dest='subcomponent', default=None)
    parser.add_option('--subcomponent_regex', dest='subcomponent_regex', default=None)
    parser.add_option('-e', '--extraParameters', dest='extraParameters', default=None)
    parser.add_option('-y', '--serverType', dest='serverType', type="choice",
                      default=DEFAULT_SERVER_TYPE,
                      choices=[VM, AWS, AWS_ONDEMAND, DOCKER, GCP, AZURE,
                               CAPELLA_LOCAL, ELIXIR_ONPREM, SERVERLESS_ONCLOUD,
                               PROVISIONED_ONCLOUD, ON_PREM_PROVISIONED,
                               SERVERLESS_COLUMNAR])  # or could be Docker
    # override server type passed to executor job e.g. CAPELLA_LOCAL
    parser.add_option('--server_type_name', dest='server_type_name', default=None)
    parser.add_option('-u', '--url', dest='url', default=None)
    # AWS_ONDEMAND: S3 bucket the build is mirrored to (latestbuilds is
    # unreachable from AWS); the executor's build URL is rewritten to s3://<bucket>/...
    parser.add_option('--s3_build_bucket', dest='s3_build_bucket',
                      default='cb-qe-build-cache')
    # Pin the testrunner git ref the executor job checks out. Needed for
    # AWS_ONDEMAND so the executor runs the branch that has the s3:// install
    # handler (install_utils). Left unset -> executor uses its own default.
    parser.add_option('--testrunner_tag', dest='testrunner_tag', default=None)
    parser.add_option('-j', '--jenkins', dest='jenkins', default=None)
    parser.add_option('-b', '--branch', dest='branch', default='master')
    parser.add_option('-g', '--cherrypick', dest='cherrypick', default=None)
    # whether to use production version of a test_suite_executor or test version
    parser.add_option('-l', '--launch_job', dest='launch_job', default='test_suite_executor')
    parser.add_option('-f', '--jenkins_server_url', dest='jenkins_server_url', default='http://qa.sc.couchbase.com')
    parser.add_option('-m', '--rerun_params', dest='rerun_params', default='')
    parser.add_option('-i', '--retries', dest='retries', default='1')
    parser.add_option('-q', '--fresh_run', dest='fresh_run',
                      default=True, action='store_false')
    parser.add_option('--rerun_condition', dest="rerun_condition",
                      default="all")
    parser.add_option('-k', '--include_tests', dest='include_tests', default=None)

    parser.add_option('--test_suite_db', dest="TEST_SUITE_DB",
                      default='172.23.217.21')
    parser.add_option('-z', '--timeout', dest='TIMEOUT', default='60')
    parser.add_option('-w', '--check_vm', dest='check_vm', default="False")
    parser.add_option('--ssh_poll_interval', dest='SSH_POLL_INTERVAL', default="20")
    parser.add_option('--ssh_num_retries', dest='SSH_NUM_RETRIES', default="3")
    parser.add_option('--job_params', dest='job_params', default=None)
    parser.add_option('--architecture', dest='architecture', default=DEFAULT_ARCHITECTURE)
    parser.add_option('--gpu-count', dest='gpu_count', default=0,
                      help='Number of GPU-enabled nodes to provision (AWS only). '
                           'These nodes are appended at the end of the returned list '
                           'so they map to the F slot(s) in cluster=D,D,D,D,F confs.')
    # AWS only: pin the EC2 instance type of the CB nodes instead of the default
    # t3.xlarge (4 vCPU / 16 GB). For memory-hungry suites, e.g. the analytics
    # 10k-collections subcomponent (t2.2xlarge = 32 GB, r6i.2xlarge = 64 GB).
    parser.add_option('--instance-type', dest='instance_type', default=None,
                      help='EC2 instance type for the Couchbase nodes (AWS only). '
                           'Unset -> the per-arch default (t3.xlarge x86_64, '
                           't4g.xlarge arm64). Additional-pool nodes (elastic-fts, '
                           'localstack) and GPU nodes are unaffected.')
    parser.add_option('--capella_url', dest='capella_url', default=None)
    parser.add_option('--capella_user', dest='capella_user', default=None)
    parser.add_option('--capella_password', dest='capella_password', default=None)
    parser.add_option('--capella_tenant', dest='capella_tenant', default=None)
    parser.add_option('--capella_token', dest='capella_token', default=None)
    parser.add_option('--build_url', dest='build_url', default=None)
    parser.add_option('--job_url', dest='job_url', default=None)
    parser.add_option('--sleep_between_trigger', dest='sleep_between_trigger', default=0)
    parser.add_option('--columnar_version', dest='columnar_version', default=0)
    parser.add_option('--rosetta_version', dest='rosetta_version', default='')
    parser.add_option('--is_dynamic_vms', dest='is_dynamic_vms', default="false")
    parser.add_option('--log_level', dest='log_level', default='INFO',
                      help='Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)')

    # set of parameters for testing purposes.
    # TODO: delete them after successful testing

    # dashboardReportedParameters is of the form param1=abc,param2=def
    parser.add_option('-d', '--dashboardReportedParameters',
                      dest='dashboardReportedParameters', default=None)

    options, args = parser.parse_args()

    # Setup logging with user-specified log level
    setup_logging(options.log_level)

    # Using debian since we have now upgraded all elastic-fts VMs to debian
    branch_mismatch_warning = ""
    addPoolServer_os = "debian"
    RELEASE_VERSION = float('.'.join(options.version.split('.')[:2]))

    if options.branch == "default":
        options.branch = CB_VERSION_NAME.get(str(RELEASE_VERSION),
                                             options.branch)
    elif CB_VERSION_NAME.get(str(RELEASE_VERSION)) != options.branch:
        branch_mismatch_warning = \
            f"[Alert: Expected branch {CB_VERSION_NAME.get(str(RELEASE_VERSION), options.branch)}]"

    if options.branch == "default":
        raise Exception(f"Unable to select a valid branch for {RELEASE_VERSION}")

    columnar_rel_version = float('.'.join(options.columnar_version.split('.')[:2])) \
        if options.columnar_version else float(0.0)

    print("""
          Run..................{}
          Version..............{}
          Release version......{}
          Branch...............{} {}
          OS...................{}
          URL..................{}
          cherry-pick..........{}
          reportedParameters...{}
          rerun params.........{}
          Timeout..............{}
          nolaunch.............{}
          is_dynamic_vms.......{}
          Columnar version.....{}
          Rosetta version......{}
          """.format(options.run, options.version, RELEASE_VERSION,
                     options.branch, branch_mismatch_warning, options.os,
                     options.url, options.cherrypick,
                     options.dashboardReportedParameters,
                     options.rerun_params, options.TIMEOUT, options.noLaunch,
                     options.is_dynamic_vms, options.columnar_version,
                     options.rosetta_version))

    if options.TEST_SUITE_DB:
        TEST_SUITE_DB = options.TEST_SUITE_DB
    if options.TIMEOUT:
        TIMEOUT = int(options.TIMEOUT)
    if options.SSH_POLL_INTERVAL:
        SSH_POLL_INTERVAL = int(options.SSH_POLL_INTERVAL)
    if options.SSH_NUM_RETRIES:
        SSH_NUM_RETRIES = int(options.SSH_NUM_RETRIES)

    if options.poolId:
        options.poolId = options.poolId.split(",")

    # What do we do with any reported parameters?
    # 1. Append them to the extra (testrunner) parameters
    # 2. Append the right hand of the equals sign to the subcomponent to make a report descriptor

    if options.extraParameters is None:
        if options.dashboardReportedParameters is None:
            runTimeTestRunnerParameters = None
        else:
            runTimeTestRunnerParameters = options.dashboardReportedParameters
    else:
        runTimeTestRunnerParameters = options.extraParameters
        if options.dashboardReportedParameters is not None:
            runTimeTestRunnerParameters = options.extraParameters + ',' \
                + options.dashboardReportedParameters

    testsToLaunch = []
    active_jobs = list()
    retry_jobs = list()
    auth = ClusterOptions(PasswordAuthenticator(TEST_SUITE_DB_USER_NAME,
                                                TEST_SUITE_DB_PASSWORD))
    cluster = Cluster('couchbase://{}'.format(TEST_SUITE_DB), auth)
    qe_test_suite_bucket = cluster.bucket('QE-Test-Suites')
    Server_Manager_Obj = ServerManager(cluster, QE_SERVER_POOL_BUCKET,
                                       logger=log)

    if options.run == "12hr_weekly":
        suiteString = "('12hour' in partOf or 'weekly' in partOf)"
    else:
        suiteString = "'" + options.run + "' in partOf"

    if options.component is None or options.component == 'None':
        queryString = "select * from `QE-Test-Suites` where " + suiteString + " order by component"
    else:
        if (options.subcomponent is None or options.subcomponent == 'None') \
                and (options.subcomponent_regex is None or options.subcomponent_regex == "None"):
            splitComponents = options.component.split(',')
            componentString = ''
            for i in range(len(splitComponents)):
                componentString = componentString + "'" + splitComponents[i] + "'"
                if i < len(splitComponents) - 1:
                    componentString = componentString + ','

            queryString = "select * from `QE-Test-Suites` where {0} and component in [{1}] order by component;".format(
                suiteString, componentString)

        elif options.subcomponent_regex is None or options.subcomponent_regex == "None":
            # have a subcomponent, assume only 1 component
            splitSubcomponents = options.subcomponent.split(',')
            subcomponentString = ''
            for i in range(len(splitSubcomponents)):
                subcomponentString = subcomponentString + "'" + splitSubcomponents[i] + "'"
                if i < len(splitSubcomponents) - 1:
                    subcomponentString = subcomponentString + ','
            queryString = (
                "SELECT * FROM `QE-Test-Suites`"
                " WHERE {0}"
                " AND component in ['{1}']"
                " AND (subcomponent in [{2}]"
                "      OR ANY `inner_json` IN `subcomponents` SATISFIES `inner_json`.`subcomponent` in [{2}] END);")\
                .format(suiteString, options.component, subcomponentString)
        else:
            splitComponents = options.component.split(',')
            componentString = ''
            for comp in splitComponents:
                comp = f'"{comp}"'
                if componentString == '':
                    componentString = comp
                else:
                    componentString = f'{componentString},{comp}'

            queryString = (
                "SELECT * FROM `QE-Test-Suites`.`_default`.`_default` AS `QE-Test-Suites`"
                " WHERE {0}"
                " AND (component in [{1}] and subcomponent like \"{2}\""
                "      OR ANY `inner_json` IN `subcomponents` SATISFIES `inner_json`.`subcomponent` LIKE \"{2}\" END);")\
                .format(suiteString, componentString, options.subcomponent_regex)

    log.info("Query: '{}'".format(queryString))
    results = cluster.query(queryString)

    REPO_PULLED = False
    for row in results.rows():
        try:
            tests_dict_list = extract_individual_tests_from_query_result(
                columnar_rel_version, row)
            testsToLaunch.extend(tests_dict_list)
        except Exception:
            log.error('exception in querying tests, possible bad record')
            log.error((traceback.format_exc()))
            log.error(row)

    ensure_rtaf_not_mixed_with_other_frameworks(testsToLaunch)
    testsToLaunch = aggregate_rtaf_jobs(testsToLaunch)

    if not options.fresh_run:
        # Filter out jobs which have already passed in rerun (not a fresh_run)
        job_index_to_pop = list()
        for t_job_index, test_to_launch in enumerate(testsToLaunch):
            # build the dashboard descriptor
            dashboard_desc = get_dashboard_descriptor(test_to_launch)
            if options.dashboardReportedParameters is not None:
                for o in options.dashboardReportedParameters.split(','):
                    dashboard_desc += '_' + o.split('=')[1]

            if runTimeTestRunnerParameters is None:
                parameters = test_to_launch['parameters']
            else:
                if test_to_launch['parameters'] == 'None':
                    parameters = runTimeTestRunnerParameters
                else:
                    parameters = test_to_launch['parameters'] \
                        + ',' + runTimeTestRunnerParameters
            dispatch_job = find_rerun_job.should_dispatch_job(
                options.os,
                test_to_launch['component'],
                dashboard_desc,
                options.version,
                parameters)
            if not dispatch_job:
                job_index_to_pop.append(t_job_index)

        # Popping in reverse so the indexes won't mess up
        job_index_to_pop.reverse()
        for t_job_index in job_index_to_pop:
            testsToLaunch.pop(t_job_index)

    total_req_servercount = 0
    total_req_addservercount = 0
    for i in testsToLaunch:
        # Reset server count request to 0 for provisioned
        if options.serverType == "PROVISIONED_ONCLOUD":
            i['serverCount'] = 0
        if options.serverType == "SERVERLESS_COLUMNAR":
            i['serverCount'] = 0
        total_req_servercount = total_req_servercount + i['serverCount']
        total_req_addservercount = total_req_addservercount + i['addPoolServerCount']
    table_view = TableView(log.critical)
    table_view.add_row(["Jobs to launch", len(testsToLaunch)])
    table_view.add_row(["Req. serverCount", total_req_servercount])
    table_view.add_row(["addPoolServerCount", total_req_addservercount])
    table_view.display("Total overview:")

    table_view.rows = list()
    table_view.set_headers(["component", "subcomponent", "serverCount",
                            "addPoolServerCount", "framework"])
    for i in testsToLaunch:
        table_view.add_row([i['component'], i['subcomponent'],
                            i['serverCount'], i['addPoolServerCount'],
                            i['framework']])
    table_view.display("Tests to launch:")
    print('\n')

    # this are VM/Docker dependent - or maybe not
    launchString = '/buildWithParameters?token=test_dispatcher&' + \
                   'version_number={0}&confFile={1}&descriptor={2}&component={3}&subcomponent={4}&' + \
                   'iniFile={5}&parameters={6}&os={7}&initNodes={8}&' \
                   'installParameters={9}&branch={10}&slave={11}&' \
                   'owners={12}&mailing_list={13}&mode={14}&timeout={15}&' \
                   'columnar_version_number={16}&mixed_build_config={17}&' \
                   'is_dynamic_vms={18}&rosetta_version={19}'
    if options.rerun_params:
        rerun_params = options.rerun_params.strip('\'')
        launchString = launchString + '&' + urllib.parse.urlencode({
            "rerun_params": rerun_params})
    launchString = launchString + '&retries=' + options.retries
    if options.include_tests:
        launchString = launchString + '&include_tests='+urllib.parse.quote(options.include_tests.replace("'", " ").strip())
    launchString = launchString + '&fresh_run=' + urllib.parse.quote(
        str(options.fresh_run).lower())
    # AWS_ONDEMAND: tag all provisioned CB/ES/GPU nodes for PoC cost attribution
    # (cloud_provision reads these env vars; regular AWS runs leave them unset).
    if options.serverType == AWS_ONDEMAND:
        OS.environ['AWS_POC_PROJECT'] = 'FTS-AWS-PoC'
        OS.environ.setdefault('AWS_POC_RUNID', str(options.version))

    # AWS_ONDEMAND: the build is mirrored to S3 by the BUILD/REGRESSION PIPELINE (in
    # test_infra_runner), NOT here -- latestbuilds is unreachable from AWS. The dispatcher
    # only DERIVES the s3:// URL (same <codename>/<build>/<file> key the pipeline uploads to)
    # and hands it to the executor; the slave pulls it via `aws s3 cp`
    # (skip_local_download=False) and SCPs to the CB nodes. s3:// has no '&', so appending
    # raw below is safe. No upload/boto3 -> mirror_build_to_s3.py lives in test_infra_runner.
    if options.serverType == AWS_ONDEMAND and not str(options.url or "").startswith("s3://"):
        if options.url:
            from urllib.parse import urlparse
            s3_key = "/".join(urlparse(options.url).path.strip("/").split("/")[-3:])
        else:
            import testconstants
            base, build_num = options.version.split("-", 1)
            major_minor = ".".join(base.split(".")[:2])
            codename = testconstants.CB_VERSION_NAME[major_minor]
            if options.os.lower().startswith(("ubuntu", "debian")):
                arch = "arm64" if options.architecture in ("aarch64", "arm64") else "amd64"
                fname = "couchbase-server-enterprise_{}-linux_{}.deb".format(options.version, arch)
            else:
                arch = "aarch64" if options.architecture in ("aarch64", "arm64") else "x86_64"
                fname = "couchbase-server-enterprise-{}-linux.{}.rpm".format(options.version, arch)
            s3_key = "{}/{}/{}".format(codename, build_num, fname)
        options.url = "s3://{}/{}".format(options.s3_build_bucket, s3_key)
        log.info("AWS_ONDEMAND: referencing pipeline-mirrored build at %s", options.url)
    if options.url is not None:
        launchString = launchString + '&url=' + options.url
    # Pin the executor's testrunner checkout (e.g. our AWS_ONDEMAND branch) so it
    # runs the install_utils that understands s3:// build URLs.
    if options.testrunner_tag is not None:
        launchString = launchString + '&testrunner_tag=' + options.testrunner_tag
    if options.cherrypick is not None:
        launchString = launchString + '&cherrypick=' + urllib.parse.quote(options.cherrypick)
    if options.architecture != DEFAULT_ARCHITECTURE:
        launchString = launchString + '&arch=' + options.architecture
    if options.serverType != DEFAULT_SERVER_TYPE or options.server_type_name is not None:
        server_type = options.serverType if options.server_type_name is None else options.server_type_name
        # AWS_ONDEMAND behaves like AWS from the executor/testrunner's point of
        # view (install onto AWS nodes); the on-demand slave is a Jenkins/EC2-cloud
        # concern the executor doesn't need to know about.
        if server_type == AWS_ONDEMAND:
            server_type = AWS
        launchString = launchString + '&server_type=' + server_type

    # Block to pass dispatcher job / build num for backtracking purpose
    b_url = OS.getenv("BUILD_URL", None)
    j_url = OS.getenv('JOB_URL', None)
    if not b_url and options.build_url:
        b_url = options.build_url
    if not j_url and options.job_url:
        j_url = options.job_url
    curr_job_info = {"build_url": b_url, "dispatcher_url": j_url}
    curr_job_info = json.dumps(curr_job_info)

    summary = []
    total_jobs_count = len(testsToLaunch)
    job_index = 1
    total_servers_being_used = 0
    total_addl_servers_being_used = 0

    if options.noLaunch:
        log.critical("\n -- No launch selected -- \n")
        handle_no_launch_flag(
            testsToLaunch, options, total_jobs_count,
            total_servers_being_used, total_addl_servers_being_used,
            launchString, curr_job_info)

    active_jobs = testsToLaunch
    # Consecutive dispatch exceptions per job. A job whose provisioning keeps
    # failing (e.g. a broken addl-pool image) would otherwise be retried forever.
    dispatch_failures = dict()
    while len(active_jobs) > 0 or len(retry_jobs) > 0:
        curr_job = None
        try:
            # Flip retry_jobs to active_jobs if active is empty
            if len(active_jobs) == 0:
                if len(retry_jobs) > 0:
                    sleep_function(seconds=120,
                                   message=f"{len(retry_jobs)} jobs to retry")
                    active_jobs = retry_jobs.copy()
                    retry_jobs.clear()
                elif len(retry_jobs) == 0:
                    # If both lists are empty, exit the loop
                    break

            # this bit is Docker/VM dependent
            # see if we can match a test
            haveTestToLaunch = False
            i = 0
            pool_to_use = options.poolId[0]

            # Following loop check if we have enough servers in pool before
            # proceeding to actual booking+trigger of the job
            for pool_id in options.poolId:
                if options.serverType in CLOUD_SERVER_TYPES:
                    haveTestToLaunch = True
                    break

                serverCount = get_available_servers_count(
                    options=options,
                    os_version=options.os,
                    pool_id=pool_id)
                if not serverCount or serverCount == 0:
                    continue

                test_index = 0
                while not haveTestToLaunch and test_index < len(active_jobs):
                    if active_jobs[test_index]['serverCount'] <= serverCount:
                        if active_jobs[test_index]['addPoolServerCount']:
                            addPoolId = active_jobs[test_index]['addPoolId']
                            addlServersCount = get_available_servers_count(options=options, is_addl_pool=True, os_version=addPoolServer_os, pool_id=addPoolId)
                            if addlServersCount == 0:
                                print(time.asctime(time.localtime(time.time())), 'no {0} VMs at this time'.format(addPoolId))
                                test_index = test_index + 1
                            else:
                                print(time.asctime(
                                    time.localtime(time.time())), "there are {0} {1} servers available".format(
                                    addlServersCount, addPoolId))
                                haveTestToLaunch = True
                        else:
                            haveTestToLaunch = True
                    else:
                        test_index = test_index + 1
                i = test_index
                pool_to_use = pool_id

                if haveTestToLaunch:
                    break

            # If no job can be launched (i >= len(active_jobs)), no job matches current server availability
            # Do NOT default to index 0, as that creates infinite retry loops
            # Instead, sleep and continue the loop to wait for servers to become available
            if i >= len(active_jobs):
                log.info(f"No job matches current server availability. Active jobs: {len(active_jobs)}, Retry jobs: {len(retry_jobs)}")
                sleep_function(seconds=POLL_INTERVAL, message="No job matches server availability, waiting...")
                continue

            curr_job = active_jobs[i]
            if haveTestToLaunch:
                print("\n\n *** Dispatching job#{} of {} with {} servers "
                      "(total={}) and {} additional servers(total={}):  {}-{} with {}\n"
                      .format(job_index, total_jobs_count,
                              curr_job['serverCount'],
                              total_servers_being_used,
                              curr_job['addPoolServerCount'],
                              total_addl_servers_being_used,
                              curr_job['component'],
                              curr_job['subcomponent'],
                              curr_job['framework'],))

                # build the dashboard descriptor
                dashboardDescriptor = get_dashboard_descriptor(curr_job)
                if options.dashboardReportedParameters is not None:
                    for o in options.dashboardReportedParameters.split(','):
                        dashboardDescriptor += '_' + o.split('=')[1]

                dispatch_job = True
                if not options.fresh_run:
                    if runTimeTestRunnerParameters is None:
                        parameters = curr_job['parameters']
                    else:
                        if curr_job['parameters'] == 'None':
                            parameters = runTimeTestRunnerParameters
                        else:
                            parameters = curr_job['parameters'] + ',' + runTimeTestRunnerParameters
                    rerun_condition = options.rerun_condition
                    only_failed = False
                    only_pending = False
                    only_unstable = False
                    only_install_failed = False
                    if rerun_condition == "FAILED":
                        only_failed = True
                    elif rerun_condition == "UNSTABLE":
                        only_unstable = True
                    elif rerun_condition == "PENDING":
                        only_pending = True
                    elif rerun_condition == "INST_FAIL":
                        only_install_failed = True
                    dispatch_job = \
                        find_rerun_job.should_dispatch_job(
                            options.os, curr_job['component'], dashboardDescriptor
                            , options.version, parameters,
                            only_pending, only_failed, only_unstable, only_install_failed)

                # and this is the Jenkins descriptor
                descriptor = curr_job['component'] + '-' + curr_job['subcomponent'] + '-' + time.strftime('%b-%d-%X') + '-' + options.version

                if options.serverType == GCP:
                    # GCP labels are limited to 63 characters which might be too small.
                    # Must also start with a lowercase letter. Just use a UUID which is 32 characters.
                    descriptor = "testrunner-" + str(uuid4())
                elif options.serverType in (AWS, AWS_ONDEMAND):
                    # A stack name can contain only alphanumeric characters (case-sensitive) and hyphens
                    descriptor = descriptor.replace("_", "-")
                    descriptor = "".join(filter(lambda char: str.isalnum(char) or char == "-", descriptor))
                elif options.serverType == AZURE:
                    descriptor = "testrunner-" + str(uuid4())

                descriptor = urllib.parse.quote(descriptor)

                branch_to_trigger = options.branch
                slave_to_use = curr_job['slave']
                if curr_job['framework'] == "TAF":
                    if float(options.version[:3]) >= 8.1:
                        if curr_job["component"] == "analytics" \
                                and str(options.columnar_version) == "0":
                            # TAF::analytics and 8.1 or greater and EA is None
                            # Force to use this branch
                            branch_to_trigger = "master_jython"
                        elif curr_job["component"] == "columnar":
                            # Honor the slave configured in the QE-Test-Suites DB row
                            curr_job['target_jenkins'] = 'http://172.23.121.80'
                        elif curr_job["component"] == "capella_fusion":
                            # TAF::capella_fusion honors the slave configured
                            # in the QE-Test-Suites DB row (e.g. aws) instead
                            # of being forced onto deb12_jython_slave
                            pass
                        elif curr_job["component"] == "fusion":
                            slave_to_use = "fusion_slave"
                            curr_job['target_jenkins'] = 'http://172.23.121.80'
                        else:
                            # TAF and 8.1 or greater
                            slave_to_use = "deb12_jython_slave"
                            curr_job['target_jenkins'] = 'http://172.23.121.80'
                    elif (str(options.version[:3]) == "8.0"
                          and options.branch == "morpheus"
                          and curr_job["support_py3"] == "false"):
                        # TAF and 8.0 morpheus branch with support_py3=false
                        branch_to_trigger = "master_jython"
                elif curr_job['framework'] == "testrunner":
                    if float(options.version[:3]) >= 8.1:
                        # Force to use qe jenkins and deb12 slave for all
                        # testrunner jobs on 8.1 and above
                        curr_job['target_jenkins'] = 'http://172.23.121.80'
                        if slave_to_use in ["rqg_testing"]:
                            # Force to use qe jenkins and deb12_rqg slave
                            slave_to_use = "deb12_rqg_slave"
                        elif slave_to_use in ["bhive_slave"]:
                            # No need to update the slave, since this is
                            # already present on QE jenkins
                            pass
                        else:
                            # If nothing matches, fallback to default slave
                            slave_to_use = "deb12_P0_slave"
                    elif curr_job['component'] in ["xdcr", "backup_recovery"]:
                        # For all version <= 8.0 use legacy slaves on
                        # qa jenkins with particular slave
                        curr_job['target_jenkins'] = 'http://172.23.120.81'
                        slave_to_use = "P3XDCR"

                # AWS_ONDEMAND: normalise the label BEFORE appending "_aws".
                # The version gates above decide which ON-PREM slave pool to use and must
                # not leak into AWS: below 8.1 they leave the raw QE-Test-Suites value
                # (P0, rqg_testing, magma_slave, bkrs3, or null) untouched, so the suffix
                # produced labels like "P0_aws"/"None_aws" that no template serves and the
                # jobs queued forever ("There are no nodes with the label 'P0_aws'").
                # On a 7.6 run that was ~1100 of ~1900 weekly jobs.
                # The AWS fleet is a fixed set of deb12 golden AMIs with four labels,
                # independent of the server version under test, so map onto those here --
                # the same collapse 8.1+ already does, applied at every version.
                if options.serverType == AWS_ONDEMAND:
                    aws_slave_map = {
                        "P0":                 "P0",                  # CentOS 7 AMI, pre-8.1 runs
                        "bhive_slave":        "bhive_slave",
                        "rqg_testing":        "deb12_rqg_slave",
                        "deb12_rqg_slave":    "deb12_rqg_slave",
                        "jython_slave":       "jython_slave",        # analytics AMI
                        "aws_analytics":      "jython_slave",        # analytics, DB-named
                        "deb12_jython_slave": "deb12_jython_slave",
                        "magma_slave":        "deb12_jython_slave",  # as 8.1+ collapses it
                    }
                    # Default is framework-aware on purpose: a TAF job needs Jython at
                    # /opt/jython, which the P0 AMI does not have.
                    aws_default = ("deb12_jython_slave"
                                   if curr_job['framework'] == "TAF"
                                   else "deb12_P0_slave")
                    slave_to_use = aws_slave_map.get(slave_to_use, aws_default)
                    slave_to_use = slave_to_use + "_aws"
                    # Run the AWS on-demand executor on the qa master (Jenkins 2.516.1),
                    # where the AWS-only slaves live and the EC2 automation will run --
                    # NOT the old qe-jenkins1 (172.23.121.80 / 2.332.4). Overrides any
                    # force-to-qe target_jenkins set above.
                    curr_job['target_jenkins'] = 'http://qa.sc.couchbase.com'

                # AWS_ONDEMAND: the EC2 cloud plugin auto-provisions an agent for
                # the label and queues if none is free, so skip the on-prem
                # executor-availability gate entirely.
                if options.serverType != AWS_ONDEMAND and not is_executor_available_for_label(
                        curr_job['target_jenkins'], slave_to_use):
                    log.warning(
                        f"Adding job {curr_job['component']}-{curr_job['subcomponent']} "
                        f"to retry_jobs, reason: No free executors for slave label: {slave_to_use}")
                    retry_jobs.append(curr_job)
                    active_jobs.pop(i)
                    continue

                # grab the server resources
                # this bit is Docker/VM dependent
                servers = []
                internal_servers = None
                unreachable_servers = []
                how_many = curr_job['serverCount'] - len(servers)
                if options.check_vm == "True" and options.is_dynamic_vms != "true":
                    while how_many > 0:
                        unchecked_servers, _ = get_servers(
                            options=options,
                            descriptor=descriptor,
                            test=curr_job,
                            how_many=how_many,
                            os_version=options.os,
                            pool_id=pool_to_use)
                        checked_servers, bad_servers = check_servers_via_ssh(
                            servers=unchecked_servers,
                            test=curr_job)
                        for ss in checked_servers:
                            servers.append(ss)
                        for ss in bad_servers:
                            unreachable_servers.append(ss)
                        how_many = curr_job['serverCount'] - len(servers)

                else:
                    servers, internal_servers = get_servers(
                        options=options,
                        descriptor=descriptor,
                        test=curr_job,
                        how_many=how_many,
                        os_version=options.os,
                        pool_id=pool_to_use)

                if options.serverType != DOCKER:
                    # sometimes there could be a race, before a dispatcher process acquires vms,
                    # another waiting dispatcher process could grab them, resulting in lesser vms
                    # for the second dispatcher process
                    if len(servers) != curr_job['serverCount']:
                        release_servers(options, descriptor)
                        log.warning(f"Adding job {curr_job['component']}-{curr_job['subcomponent']} "
                                    f"to retry_jobs, reason: Received server count "
                                    f"\"{len(servers)} != {curr_job['serverCount']}\" expected")
                        retry_jobs.append(curr_job)
                        active_jobs.pop(i)
                        continue

                # get additional pool servers as needed
                addl_servers = []

                if curr_job['addPoolServerCount']:
                    how_many_addl = curr_job['addPoolServerCount'] - len(addl_servers)
                    addPoolId = curr_job['addPoolId']
                    addl_servers, _ = get_servers(
                        options=options, descriptor=descriptor,
                        test=curr_job, how_many=how_many_addl,
                        is_addl_pool=True, os_version=addPoolServer_os,
                        pool_id=addPoolId)
                    if len(addl_servers) != curr_job['addPoolServerCount']:
                        release_servers(options, descriptor)
                        log.warning(
                            f"Adding job {curr_job['component']}-{curr_job['subcomponent']} "
                            f"to retry_jobs due to additional pool {addPoolId}."
                            f"VM count mismatch: got {len(addl_servers)}, "
                            f"expected {curr_job['addPoolServerCount']}")
                        retry_jobs.append(curr_job)
                        active_jobs.pop(i)
                        continue

                # and send the request to the test executor

                # figure out the parameters, there are test suite specific, and added at dispatch time
                if runTimeTestRunnerParameters is None:
                    parameters = curr_job['parameters']
                else:
                    if curr_job['parameters'] == 'None':
                        parameters = runTimeTestRunnerParameters
                    else:
                        parameters = curr_job['parameters'] + ',' + runTimeTestRunnerParameters

                url = launchString.format(options.version,
                                          curr_job['confFile'],
                                          descriptor,
                                          curr_job['component'],
                                          dashboardDescriptor,
                                          curr_job['iniFile'],
                                          urllib.parse.quote(parameters),
                                          options.os,
                                          curr_job['initNodes'],
                                          curr_job['installParameters'],
                                          branch_to_trigger,
                                          slave_to_use,
                                          urllib.parse.quote(curr_job['owner']),
                                          urllib.parse.quote(
                                              curr_job['mailing_list']),
                                          curr_job['mode'],
                                          curr_job['timeLimit'],
                                          options.columnar_version,
                                          curr_job['mixed_build_config'],
                                          options.is_dynamic_vms,
                                          options.rosetta_version)
                url = url + '&dispatcher_params=' + urllib.parse.urlencode(
                    {"parameters": curr_job_info})

                if options.serverType != DOCKER:
                    servers_str = json.dumps(servers).replace(' ','').replace('[','', 1)
                    servers_str = rreplace(servers_str, ']', 1)
                    url = url + '&servers=' + urllib.parse.quote(servers_str)

                    if internal_servers:
                        internal_servers_str = json.dumps(internal_servers).replace(' ','').replace('[','', 1)
                        internal_servers_str = rreplace(internal_servers_str, ']', 1)
                        url = url + '&internal_servers=' + urllib.parse.quote(internal_servers_str)

                    if curr_job['addPoolServerCount']:
                        addPoolServers = json.dumps(addl_servers).replace(' ','').replace('[','', 1)
                        addPoolServers = rreplace(addPoolServers, ']', 1)
                        url = url + '&addPoolServerId=' +\
                                curr_job['addPoolId'] +\
                                '&addPoolServers=' +\
                                urllib.parse.quote(addPoolServers)

                if len(unreachable_servers) > 0:
                    print("Marking following VM(s) as 'ssh_failed'")
                    for s in unreachable_servers:
                        Server_Manager_Obj.release_ip(s, "ssh_failed")

                # optional add [-docker] [-Jenkins extension]
                launchStringBase = "%s/job/%s" % (
                    curr_job['target_jenkins'],
                    str(options.launch_job))
                launchStringBaseF = launchStringBase
                if options.serverType == DOCKER:
                    launchStringBaseF = launchStringBase + '-docker'
                if options.test:
                    launchStringBaseF = launchStringBase + '-test'
                #     if options.framework.lower() == "jython":
                framework = curr_job['framework']
                if framework != 'testrunner':
                    launchStringBaseF = launchStringBaseF + "-" + framework
                elif options.jenkins is not None:
                    launchStringBaseF = launchStringBaseF + '-' + options.jenkins
                url = launchStringBaseF + url

                # For capella, invite new user for each test job to launch
                if options.serverType in [
                        SERVERLESS_ONCLOUD,
                        PROVISIONED_ONCLOUD,
                        SERVERLESS_COLUMNAR]:
                    if "cloud.couchbase.com" in options.capella_url:
                        print(
                            f'CAPELLA: Skipping Inviting new user to capella production'
                            f'tenant {options.capella_tenant} on {options.capella_url}')
                        url = update_url_with_job_params(
                            url,
                            f"capella_user={options.capella_user}&capella_password={options.capella_password}")
                    else:
                        print(f'CAPELLA: Inviting new user to capella tenant {options.capella_tenant} on {options.capella_url}')
                        invited_user, invited_password = capella.invite_user(
                            options.capella_token, options.capella_url,
                            options.capella_user, options.capella_password,
                            options.capella_tenant)
                        if invited_user is None or invited_password is None:
                            print("CAPELLA: We could not invite user to capella cluster. Skipping job.")
                            job_index += 1
                            active_jobs.pop(i)
                            continue
                        url = update_url_with_job_params(url, f"capella_user={invited_user}&capella_password={invited_password}")

                if options.job_params:
                    url = update_url_with_job_params(url, options.job_params)
                log.info(f"Launching {url}")

                if not dispatch_job:
                    # free the VMs
                    sleep_function(3, f"Freeing servers for {descriptor}")
                    if options.serverType == DOCKER:
                        # Docker gets only a single sever from
                        # get_server. Not hard coding the server
                        # we get, which as of now is constant,
                        # but might change in the future.
                        ipaddr = servers[0]
                        status = Server_Manager_Obj.release_dockers(descriptor,
                                                                    ipaddr)
                        log.info(f"Release docker status: {status}")
                    else:
                        release_servers(options, descriptor)
                else:
                    doc = qe_test_suite_bucket.default_collection().get(
                        "jenkins_cred")
                    if not doc.success:
                        raise Exception(
                            "Cred doc missing in QE_Test-Suites bucket")
                    doc = doc.value
                    credentials = "%s:%s" % (doc["username"], doc["password"])
                    auth = base64.encodebytes(credentials.encode('utf-8'))
                    auth = auth.decode('utf-8').rstrip('\n')
                    header = {'Content-Type': 'application/json',
                              'Authorization': 'Basic %s' % auth,
                              'Accept': '*/*'}
                    response, content = httplib2.Http(timeout=TIMEOUT)\
                        .request(url, 'GET', headers=header)
                    print("Response is: {0}".format(str(response)))
                    print("Content is: {0}".format(str(content)))
                    if int(response['status'])>=400:
                        raise Exception("Unexpected response while dispatching the request!")

                total_servers_being_used += curr_job['serverCount']
                total_addl_servers_being_used += curr_job['addPoolServerCount']
                job_index += 1
                active_jobs.pop(i)
                summary.append({
                    'test': descriptor,
                    'time': time.asctime(time.localtime(time.time()))})
                if len(active_jobs) > 0:
                    if options.serverType == DOCKER:
                        sleep_function(240, f"Waiting for docker port allocation for {descriptor}")     # this is due to the docker port allocation race
                    elif int(options.sleep_between_trigger) != 0:
                        sleep_function(int(options.sleep_between_trigger), f"Waiting for {options.sleep_between_trigger} seconds between triggers for {descriptor}")
                    else:
                        # sleep=10sec else the waiting job may trigger false-negative as job queued
                        sleep_function(10)
            else:
                log.warning(
                    f"Adding job {curr_job['component']}-{curr_job['subcomponent']} "
                    f"to retry_jobs due to insufficient servers")
                retry_jobs.append(curr_job)
                active_jobs.pop(i)
        except Exception as e:
            log.critical(f'Have an exception: {str(e)}\n'
                         f'{traceback.format_exc()}')
            if 'descriptor' in locals():
                try:
                    log.info(f"Releasing servers for {descriptor}")
                    release_servers(options, descriptor)
                except Exception:
                    pass
            if curr_job is not None and curr_job in active_jobs:
                job_key = f"{curr_job['component']}-{curr_job['subcomponent']}"
                dispatch_failures[job_key] = dispatch_failures.get(job_key, 0) + 1
                if dispatch_failures[job_key] >= MAX_DISPATCH_FAILURES:
                    log.error(f"Dropping job {job_key} after "
                              f"{dispatch_failures[job_key]} failed dispatch "
                              f"attempts")
                    active_jobs.remove(curr_job)
            sleep_function(POLL_INTERVAL, 'Exception in main loop')
    # end of while

    if not options.noLaunch:
        print('\n\n\ndone, everything is launched')
        for i in summary:
            print((i['test'], 'was launched at', i['time']))
        print("\n\n *** Dispatched total {} jobs using total {} servers and {} additional "
              "servers "
              "\n".format(total_jobs_count,
                          total_servers_being_used,
                          total_addl_servers_being_used))
    return


def update_url_with_job_params(url, job_params):
    dict = {}
    newurl = ''
    url_keys_values = url.split('&')
    for param_key in url_keys_values:
        param_index = param_key.find('=', 1)
        rparam_name = param_key[0:param_index]
        if param_index < 0:
            rparam_value = ''
        else:
            rparam_value = param_key[param_index + 1:]
        dict[rparam_name] = rparam_value

    param_keys_values = job_params.split('&')
    for param_key in param_keys_values:
        param_index = param_key.find('=', 1)
        rparam_name = param_key[0:param_index]
        if param_index < 0:
            rparam_value = ''
        else:
            rparam_value = param_key[param_index + 1:]
        dict[rparam_name] = urllib.parse.urlencode({rparam_name: rparam_value})

    print(dict)
    for key in dict:
        if newurl == '':
            newurl = key + "=" + dict[key]
        elif dict[key].startswith(key+"="):
            newurl += '&' + dict[key]
        else:
            newurl += '&' + key + "=" + dict[key]
    return newurl


def release_servers_cloud(options, descriptor):
    if options.serverType in (AWS, AWS_ONDEMAND):
        cloud_provision.aws_terminate(descriptor)
    elif options.serverType == GCP:
        cloud_provision.gcp_terminate(descriptor)
    elif options.serverType == AZURE:
        cloud_provision.az_terminate(descriptor)
    elif options.serverType == SERVERLESS_ONCLOUD:
        print("SERVERLESS: nothing to release")
    elif options.serverType == PROVISIONED_ONCLOUD:
        print("PROVISIONED: nothing to release")
    elif options.serverType == SERVERLESS_COLUMNAR:
        print("COLUMNAR: nothing to release")


def release_servers(options, descriptor):
    if options.serverType in CLOUD_SERVER_TYPES:
        descriptor = urllib.parse.unquote(descriptor)
        release_servers_cloud(options, descriptor)
        return
    if options.is_dynamic_vms == "true":
        Server_Manager_Obj.release_dynamic_vms(username=descriptor)
    # Always also run the static-pool release: an addl pool (addPoolId) is
    # always booked from the static QE-server-pool bucket regardless of
    # is_dynamic_vms, and this is a harmless no-op if descriptor never
    # booked anything there (e.g. a pure dynamic-VM job with no addl pool).
    Server_Manager_Obj.release_servers(username=descriptor)


if __name__ == "__main__":
    main()
