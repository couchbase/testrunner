import httplib2
import json
from tasks.taskmanager import TaskManager
from tasks.task import *
from remote.remote_util import RemoteMachineShellConnection, RemoteUtilHelper
import time
import ast

def replace_analyzer(d):
    for k, v in d.items():
        if isinstance(v, dict):
            replace_analyzer(v)
        elif k == "analyzer" and v == "standard":
            d[k] = "custom_standard_analyzer"

class BLEVE:
    STOPWORDS = ['i', 'me', 'my', 'myself', 'we', 'our', 'ours', 'ourselves',
                 'you', 'your', 'yours', 'yourself', 'yourselves', 'he', 'him',
                 'his', 'himself', 'she', 'her', 'hers', 'herself', 'it', 'its',
                 'itself', 'they', 'them', 'their', 'theirs', 'themselves',
                 'what', 'which', 'who', 'whom', 'this', 'that', 'these',
                 'those', 'am', 'is', 'are', 'was', 'were', 'be', 'been',
                 'being', 'have', 'has', 'had', 'having', 'do', 'does', 'did',
                 'doing', 'would', 'should', 'could', 'ought', "i'm", "you're",
                 "he's", "she's", "it's", "we're", "they're", "i've", "you've",
                 "we've", "they've", "i'd", "you'd", "he'd", "she'd", "we'd",
                 "they'd", "i'll", "you'll", "he'll", "she'll", "we'll",
                 "they'll", "isn't", "aren't", "wasn't", "weren't", "hasn't",
                 "haven't", "hadn't", "doesn't", "don't", "didn't", "won't",
                 "wouldn't", "shan't", "shouldn't", "can't", 'cannot',
                 "couldn't", "mustn't", "let's", "that's", "who's", "what's",
                 "here's", "there's", "when's", "where's", "why's", "how's",
                 'a', 'an', 'the', 'and', 'but', 'if', 'or', 'because', 'as',
                 'until', 'while', 'of', 'at', 'by', 'for', 'with', 'about',
                 'against', 'between', 'into', 'through', 'during', 'before',
                 'after', 'above', 'below', 'to', 'from', 'up', 'down', 'in',
                 'out', 'on', 'off', 'over', 'under', 'again', 'further',
                 'then', 'once', 'here', 'there', 'when', 'where', 'why',
                 'how', 'all', 'any', 'both', 'each', 'few', 'more', 'most',
                 'other', 'some', 'such', 'no', 'nor', 'not', 'only', 'own',
                 'same', 'so', 'than', 'too', 'very']

    CUSTOM_STOP_FILTER = {"type": "stop",
                        "stopwords": STOPWORDS}

    BLEVE_STD_ANALYZER = {
        "type": "custom",
        "tokenizer": "standard",
        "filter": ["lowercase", "custom_stop_filter"]
    }

    STD_ANALYZER = {
        "settings": {
            "analysis": {
                "analyzer": {
                    "default": BLEVE_STD_ANALYZER,
                    "custom_standard_analyzer": BLEVE_STD_ANALYZER
                },
                "filter": {
                    "custom_stop_filter": CUSTOM_STOP_FILTER
                },
                "tokenizer": {
                    "standard": {
                        "type": "standard"
                    }
                }
            },
            "index": {
                "max_ngram_diff": 2
            },
            "index.max_shingle_diff": 4
        }
    }
    
    CUSTOM_ANALYZER = {
        "settings": {
            "analysis": {
                "analyzer": {},
                "char_filter": {
                    "mapping": {
                        "type": "mapping",
                        "mappings": ["f => ph"]
                    }
                },
                "tokenizer": {
                    "alphanumeric": {
                        "type": "pattern",
                        "pattern": "[^a-zA-Z0-9_]"
                    }
                },
                "filter": {
                    "back_edge_ngram": {
                        "type": "edge_ngram",
                        "min_gram": 3,
                        "max_gram": 5
                    },
                    "front_edge_ngram": {
                        "type": "edge_ngram",
                        "min_gram": 3,
                        "max_gram": 5
                    },
                    "ngram": {
                        "type": "ngram",
                        "min_gram": 3,
                        "max_gram": 5
                    },
                    "keyword_marker": {
                        "type": "keyword_marker",
                        "keywords": STOPWORDS
                    },
                    "stopwords": {
                        "type": "stop",
                        "stopwords": STOPWORDS
                    },
                    "length": {
                        "type": "length",
                        "min": 3,
                        "max": 5
                    },
                    "shingle": {
                        "type": "shingle",
                        "max_shingle_size": 5,
                        "min_shingle_size": 2,
                        "output_unigrams": True,
                        "output_unigrams_if_no_shingles": False,
                        "token_separator": "",
                        "filler_token": ""
                    },
                    "truncate": {
                        "type": "truncate",
                        "length": 10
                    },
                    "cjk_bigram": {
                        "type": "cjk_bigram"
                    },
                    "stemmer_it_light": {
                        "type": "stemmer",
                        "name": "light_italian"
                    },
                    "stemmer_fr_light": {
                        "type": "stemmer",
                        "name": "light_french"
                    },
                    "stemmer_fr_min": {
                        "type": "stemmer",
                        "name": "minimal_french"
                    },
                    "stemmer_pt_light": {
                        "type": "stemmer",
                        "name": "light_portuguese"
                    },
                    "reverse": {
                        "type": "reverse"
                    }
                }
            }
        }
    }

    FTS_ES_ANALYZER_MAPPING = {
        "char_filters" : {
            "html":"html_strip",
            "zero_width_spaces":"html_strip",
            "mapping":"mapping"
        },
        "token_filters": {
            "apostrophe":"apostrophe",
            "elision_fr":"elision",
            "to_lower":"lowercase",
            "ngram":"ngram",
            "back_edge_ngram":"back_edge_ngram",
            "front_edge_ngram": "front_edge_ngram",
            "length":"length",
            "shingle":"shingle",
            "stemmer_porter":"porter_stem",
            "truncate":"truncate",
            "keyword_marker":"keyword_marker",
            "stopwords":"stopwords",
            "cjk_width":"cjk_width",
            "cjk_bigram":"cjk_bigram",
            "stemmer_it_light":"stemmer_it_light",
            "stemmer_fr_light":"stemmer_fr_light",
            "stemmer_fr_min": "stemmer_fr_min",
            "stemmer_pt_light": "stemmer_pt_light"
        },
        "tokenizers": {
            "letter":"letter",
            "web":"uax_url_email",
            "whitespace":"whitespace",
            "unicode":"standard",
            "single":"keyword",
            "alphanumeric":"alphanumeric"
        }
    }

class ElasticSearchBase(object):

    def __init__(self, host, logger):
        #host is in the form IP address
        self.__log = logger
        self.__host = host
        self.__document = {}
        self.__mapping = {}
        self.__STATUSOK = 200
        self.__indices = []
        self.__index_types = {}
        self.__connection_url = 'http://{0}:{1}/'.format(self.__host.ip,
                                                        self.__host.port)
        self.es_queries = []
        self.task_manager = TaskManager("ES_Thread")
        self.task_manager.start()
        self.http = httplib2.Http

    def _http_request(self, api, method='GET', params='', headers=None,
                      timeout=600):
        if not headers:
            headers = {'Content-Type': 'application/json',
                       'Accept': '*/*'}

        wait = 5
        for i in range(1, 6):
            try:
                response, content = httplib2.Http(timeout=timeout).request(api,
                                                                           method,
                                                                           params,
                                                                           headers)

                if response['status'] in ['200', '201', '202']:
                    return True, content, response
                else:
                    try:
                        json_parsed = ast.literal_eval(content)
                    except ValueError as e:
                        json_parsed = {}
                        json_parsed["error"] = "status: {0}, content: {1}".\
                            format(response['status'], content)
                    reason = "unknown"
                    if "error" in json_parsed:
                        reason = json_parsed["error"]
                    self.__log.error('{0} error {1} reason: {2} {3}'.format(
                        api,
                        response['status'],
                        reason,
                        content.rstrip(b'\n')))
                    return False, content, response
            except socket.error as e:
                self.__log.error("socket error while connecting to {0} error {1} ".
                                 format(api, e))
                self.sleep(wait*i, "Resilience sleeps")

        raise ServerUnavailableException(ip=self.__host.ip)


    def restart_es(self):
        shell = RemoteMachineShellConnection(self.__host)
        # ES 8.x on Debian 12 is systemd-managed and ships no init script, so the
        # init.d command fails with "No such file or directory" and this method
        # silently becomes a no-op - is_running() then reports the still-running
        # old process and the restart is logged as a success. Try systemd first
        # and keep init.d only as a fallback for older ES hosts.
        restarted = False
        for es_restart_cmd in ("systemctl restart elasticsearch",
                               "/etc/init.d/elasticsearch restart"):
            o, e = shell.execute_non_sudo_command(es_restart_cmd)
            shell.log_command_output(o, e)
            if not any("No such file or directory" in line or
                       "not found" in line for line in (e or [])):
                restarted = True
                break
        if not restarted:
            self.__log.warning(
                "Could not restart Elastic Search on %s: neither systemctl nor "
                "/etc/init.d/elasticsearch worked. ES was left as it was."
                % self.__host.ip)

        es_start = False
        for i in range(2):
            self.sleep(10, "is running sleep")
            if self.is_running():
                es_start = True
                break
        if not es_start:
            self.__log.error("Could not reach Elastic Search server on %s"
                      % self.__host.ip)
        else:
            self.__log.info("Restarted ES server %s successfully" % self.__host.ip)

    def is_running(self):
        """
         make sure ES is up and running
         check the service is running , if not abort the test
        """

        try:
            status, content, response = self._http_request(
                self.__connection_url,
                'GET')
            if status:
                return True
            else:
                return False
        except Exception as e:
            return False

    def delete_index(self, index_name):
        """
        Deletes index
        """
        try:
            url = self.__connection_url + index_name
            status, content, _ = self._http_request(url, 'DELETE')
        except Exception as e:
            raise e

    def delete_indices(self):
        """
        Delete all indices present
        """
        for index_name in self.__indices:
            self.delete_index(index_name)
            self.__log.info("ES index %s deleted" % index_name)

    def create_empty_index(self, index_name):
        """
        Creates an empty index, given the name
        """
        try:
            self.delete_index(index_name)
            status, content, _ = self._http_request(
                self.__connection_url + index_name,
                'PUT')
            if status:
                self.__indices.append(index_name)
                self.enable_scroll(index_name=index_name)
            else:
                raise Exception("HTTP request failed: %s" % content)
        except Exception as e:
            raise Exception("Could not create ES index : %s" % e)

    def create_empty_index_with_bleve_equivalent_std_analyzer(self, index_name):
        """
        Refer:
        https://www.elastic.co/guide/en/elasticsearch/guide/current/
        configuring-analyzers.html
        """
        try:
            self.delete_index(index_name)
            status, content, _ = self._http_request(
                self.__connection_url + index_name,
                'PUT', json.dumps(BLEVE.STD_ANALYZER))
            if status:
                self.__indices.append(index_name)
                self.enable_scroll(index_name=index_name)
            else:
                raise Exception("HTTP request failed: %s" % content)
        except Exception as e:
            raise Exception("Could not create index with ES std analyzer : %s"
                            % e)

    def create_index_mapping(self, index_name, es_mapping, fts_mapping=None):
        """
        Creates a new default index, with the given mapping
        """
        self.delete_index(index_name)
        es_settings = {}

        if not fts_mapping:
            map = {"mappings": es_mapping, "settings": BLEVE.STD_ANALYZER['settings']}
        else :
            # Find the ES equivalent char_filter, token_filter and tokenizer
            es_settings = self.populate_es_settings(fts_mapping['params']
                                                    ['mapping']['analysis']['analyzers'])

            # Create an ES custom index definition
            map = {"mappings": es_mapping, "settings": es_settings['settings']}
        
        if "geo" in es_mapping['properties']:
            map['mappings']['properties']['geo'] = {"type": "geo_point","ignore_malformed": False,"ignore_z_value": True}

        replace_analyzer(es_mapping)

        # Create ES index
        try:
            self.__log.info("Creating %s with mapping %s"
                            % (index_name, json.dumps(map, indent=3)))
            status, content, _ = self._http_request(
                self.__connection_url + index_name,
                'PUT',
                json.dumps(map))
            if status:
                self.__log.info("SUCCESS: ES index created with above mapping")
                self.enable_scroll(index_name=index_name)
            else:
                raise Exception("Could not create ES index")
        except Exception as e:
            raise Exception("Could not create ES index : %s" % e)

    def add_circle_ingest_pipeline(self, field="location", pipeline_name="polygonize_es_index"):
        pipeline_mapping = {
            "description": "translate circle to polygon",
            "processors": [
                {
                "circle": {
                    "field": field,
                    "error_distance": 1.0,
                    "shape_type": "geo_shape"
                    }
                }
            ]
        }
        status, content, _ = self._http_request(
                self.__connection_url + "_ingest/pipeline/" + pipeline_name,
                'PUT',
                json.dumps(pipeline_mapping))
        if status:
                self.__log.info("SUCCESS: ES circle ingestion pipeline created")
    
    def enable_scroll(self, index_name="es_index"):
        try:
            status, content, _ = self._http_request(
                self.__connection_url + index_name +'/_settings',
                'PUT',
                json.dumps({"index": {"max_result_window": 1000000}}))
        except Exception as e:
            raise e

    def populate_es_settings(self, fts_custom_analyzers_def):
        """
        Populates the custom analyzer defintion of the ES Index Definition.
        Refers to the FTS Custom Analyzers definition and creates an
            equivalent definition for each ES custom analyzer
        :param fts_custom_analyzers_def: FTS Custom Analyzer Definition
        :return:
        """

        num_custom_analyzers = len(fts_custom_analyzers_def)
        n = 1
        analyzer_map = {}
        while n <= num_custom_analyzers:
            customAnalyzerName = list(fts_custom_analyzers_def.keys())[n-1]
            fts_char_filters = fts_custom_analyzers_def[customAnalyzerName]["char_filters"]
            fts_tokenizer = fts_custom_analyzers_def[customAnalyzerName]["tokenizer"]
            fts_token_filters = fts_custom_analyzers_def[customAnalyzerName]["token_filters"]

            analyzer_map[customAnalyzerName] = {}
            analyzer_map[customAnalyzerName]["char_filter"] = []
            analyzer_map[customAnalyzerName]["filter"] = []
            analyzer_map[customAnalyzerName]["tokenizer"] = ""

            for fts_char_filter in fts_char_filters:
                analyzer_map[customAnalyzerName]['char_filter'].append( \
                    BLEVE.FTS_ES_ANALYZER_MAPPING['char_filters'][fts_char_filter])

            analyzer_map[customAnalyzerName]['tokenizer'] = \
                BLEVE.FTS_ES_ANALYZER_MAPPING['tokenizers'][fts_tokenizer]

            for fts_token_filter in fts_token_filters:
                if fts_token_filter == "back_edge_ngram":
                    analyzer_map[customAnalyzerName]['filter'].extend(["reverse", "front_edge_ngram", "reverse"])
                else:
                    analyzer_map[customAnalyzerName]['filter'].append(BLEVE.FTS_ES_ANALYZER_MAPPING['token_filters'][fts_token_filter])

            n += 1

        analyzer = BLEVE.CUSTOM_ANALYZER
        analyzer['settings']['analysis']['analyzer'] = analyzer_map
        analyzer['settings']['index'] = {}
        analyzer['settings']['index']['max_ngram_diff'] = 2
        analyzer['settings']['index']['max_shingle_diff'] = 4
        return analyzer

    def create_alias(self, name, indexes):
        """
        @name: alias name
        @indexes: list of target indexes
        """
        try:
            self.__log.info("Checking if ES alias '{0}' exists...".format(name))
            self.delete_index(name)
            alias_info = {"actions": []}
            for index in indexes:
                alias_info['actions'].append({"add": {"index": index,
                                                      "alias": name}})
            self.__log.info("Creating ES alias '{0}' on {1}...".format(
                name,
                indexes))
            status, content, _ = self._http_request(
                self.__connection_url + "_aliases",
                'POST',
                json.dumps(alias_info))
            if status:
                self.__log.info("ES alias '{0}' created".format(name))
                self.__indices.append(name)
        except Exception as ex:
            raise Exception("Could not create ES alias : %s" % ex)

    def async_load_ES(self, index_name, gen, op_type='create'):
        """
        Asynchronously run query against FTS and ES and compare result
        note: every task runs a single query
        """

        _task = ESLoadGeneratorTask(es_instance=self,
                                    index_name=index_name,
                                    generator=gen,
                                    op_type=op_type)
        self.task_manager.schedule(_task)
        return _task

    def async_bulk_load_ES(self, index_name, gen, op_type='create', batch=5000,dataset=None):
        _task = ESBulkLoadGeneratorTask(es_instance=self,
                                    index_name=index_name,
                                    generator=gen,
                                    op_type=op_type,
                                    batch=batch,
                                    dataset=dataset)
        self.task_manager.schedule(_task)
        return _task

    def load_bulk_data(self, bulk_data, index_name):
        """
        Bulk load to ES. 'bulk_data' is the NDJSON request body as bytes:
        { "index" : { "_index" : "your_es_index", "_type" : "aruna", "_id" : "1" } }
        { "field1" : "value1" , "field2" : "value2"}
        { "index" : { "_index" : "your_es_index", "_type" : "aruna", "_id" : "2" } }
        { "field1" : "value1" , "field2" : "value2"}

        Returns False if the request failed OR if any individual item was
        rejected - ES answers 200 with "errors": true in that case, so the
        status alone would hide the dropped docs.

        Note: Use unique index names (e.g., with test ID suffix) to avoid conflicts
        when multiple tests run concurrently on the same ES cluster.
        """
        try:
            # This used to take a filename and read it here. Callers that were
            # not updated pass a path instead of a body, and ES answers every
            # such request with "The bulk request must be terminated by a
            # newline" - a 400 that looks like a server or content-type problem
            # rather than the argument mismatch it actually is. Fail loudly.
            if isinstance(bulk_data, str):
                bulk_data = bulk_data.encode()
            if not bulk_data.endswith(b"\n"):
                raise Exception(
                    "ES bulk body for index '%s' is not newline-terminated NDJSON "
                    "(got %s bytes starting %r) - load_bulk_data takes the request "
                    "body, not a filename" % (index_name, len(bulk_data),
                                              bulk_data[:80]))
            url = self.__connection_url + index_name + "/_bulk"
            status, content, _ = self._http_request(url,
                                                    'POST',
                                                    bulk_data)
            if not status:
                return False
            return self.__check_bulk_response(content, index_name)
        except Exception as e:
            raise e

    def __check_bulk_response(self, content, index_name):
        """
        Logs the per-item failures of a _bulk response and returns False if
        there were any.
        """
        try:
            response = json.loads(content)
        except ValueError:
            self.__log.error("Could not parse ES bulk response on index '%s': %s"
                             % (index_name, content))
            return False

        if not response.get("errors"):
            return True

        failed = [item for op in response.get("items", [])
                  for item in op.values() if "error" in item]
        self.__log.error("ES bulk load on index '%s': %s of %s items rejected"
                         % (index_name, len(failed), len(response.get("items", []))))
        for item in failed[:5]:
            self.__log.error("ES bulk item '%s' rejected: %s"
                             % (item.get("_id"), item.get("error")))
        return False

    def load_data(self, index_name, document_json, doc_type, doc_id, scope=None, collection=None):
        """
        index_name : name of index into which the doc is loaded
        document_json: json doc
        doc_type : type of doc. Usually the '_type' field in the doc body
        doc_id : document id
        """
        try:
            url = self.__connection_url + index_name + '/' + doc_type + '/' +\
                  doc_id
            status, content, _ = self._http_request(url,
                                                    'POST',
                                                    document_json)
        except Exception as e:
            raise e

    def update_index(self, index_name):
        """
        This procedure will refresh index when insert is performed .
        Need to call this API to take search in effect.
        :param index_name:
        :return:
        """
        try:
            status, content, _ = self._http_request(
                self.__connection_url + index_name +'/_refresh',
                'POST')
        except Exception as e:
            raise e

    def search(self, index_name, query, result_size=1000000,dataset=None,ignore_wiki=False): 
    # the default limit without requiring the scroll API is 10000
        if dataset == "geojson":
            result_size=10000
        """
           This function will be used for search . based on the query
           :param index_name:
           :param query:
           :return: number of matches found, doc_ids and time taken
        """
        try:
            doc_ids = []
            self.__log.info("ES query '{0}' ".format(query))
            url = self.__connection_url + index_name + '/_search?size='+ \
                  str(result_size)
            status, content, _ = self._http_request(
                url,
                'POST',
                json.dumps(query))
            if status:
                content = json.loads(content)
                for doc in content['hits']['hits']:
                    if ignore_wiki:
                        if 'wiki' in doc['_id']:
                            continue
                    doc_ids.append(doc['_id'])
                return len(doc_ids), doc_ids, content['took']
            else:
                raise Exception("ES search on index '%s' failed: %s" % (index_name, content))
        except Exception as e:
            self.__log.error("Couldn't run query on ES: %s, reason : %s"
                             % (json.dumps(query), e))
            raise e

    def get_index_count(self, index_name):
        """
         Returns count of docs in the index
        """
        try:
            status, content, _ = self._http_request(
                self.__connection_url + index_name + '/_count',
                'POST')
            if status:
                return json.loads(content)['count']
            else:
                raise Exception("ES get_index_count on '%s' failed: %s" % (index_name, content))
        except Exception as e:
            raise e

    def get_indices(self):
        """
        Return all the indices created
        :return: List of all indices
        """
        return self.__indices

    def sleep(self, timeout=1, message=""):
        self.__log.info("sleep for {0} secs. {1} ...".format(timeout, message))
        time.sleep(timeout)
