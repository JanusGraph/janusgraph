// Copyright 2017 JanusGraph Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.janusgraph.diskstorage.es;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.collect.LinkedListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClientBuilder;
import org.janusgraph.core.Cardinality;
import org.janusgraph.core.JanusGraphException;
import org.janusgraph.core.attribute.Cmp;
import org.janusgraph.core.attribute.Geo;
import org.janusgraph.core.attribute.Geoshape;
import org.janusgraph.core.attribute.Text;
import org.janusgraph.core.schema.Mapping;
import org.janusgraph.core.schema.Parameter;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.BaseTransaction;
import org.janusgraph.diskstorage.BaseTransactionConfig;
import org.janusgraph.diskstorage.BaseTransactionConfigurable;
import org.janusgraph.diskstorage.PermanentBackendException;
import org.janusgraph.diskstorage.TemporaryBackendException;
import org.janusgraph.diskstorage.configuration.ConfigNamespace;
import org.janusgraph.diskstorage.configuration.ConfigOption;
import org.janusgraph.diskstorage.configuration.Configuration;
import org.janusgraph.diskstorage.es.compat.AbstractESCompat;
import org.janusgraph.diskstorage.es.compat.ESCompatUtils;
import org.janusgraph.diskstorage.es.mapping.IndexMapping;
import org.janusgraph.diskstorage.es.rest.RestSearchResponse;
import org.janusgraph.diskstorage.es.rest.util.HttpAuthTypes;
import org.janusgraph.diskstorage.es.script.ESScriptResponse;
import org.janusgraph.diskstorage.indexing.IndexEntry;
import org.janusgraph.diskstorage.indexing.IndexFeatures;
import org.janusgraph.diskstorage.indexing.IndexHit;
import org.janusgraph.diskstorage.indexing.IndexMutation;
import org.janusgraph.diskstorage.indexing.IndexProvider;
import org.janusgraph.diskstorage.indexing.IndexQuery;
import org.janusgraph.diskstorage.indexing.KeyInformation;
import org.janusgraph.diskstorage.indexing.RawQuery;
import org.janusgraph.diskstorage.mixed.utils.MixedIndexUtilsConfigOptions;
import org.janusgraph.diskstorage.mixed.utils.processor.CircleProcessor;
import org.janusgraph.diskstorage.util.DefaultTransaction;
import org.janusgraph.graphdb.configuration.PreInitializeConfigOptions;
import org.janusgraph.graphdb.database.serialize.AttributeUtils;
import org.janusgraph.graphdb.query.JanusGraphPredicate;
import org.janusgraph.graphdb.query.Query;
import org.janusgraph.graphdb.query.QueryUtil;
import org.janusgraph.graphdb.query.condition.And;
import org.janusgraph.graphdb.query.condition.Condition;
import org.janusgraph.graphdb.query.condition.Not;
import org.janusgraph.graphdb.query.condition.Or;
import org.janusgraph.graphdb.query.condition.PredicateCondition;
import org.janusgraph.graphdb.tinkerpop.optimize.step.Aggregation;
import org.janusgraph.graphdb.types.ParameterType;
import org.janusgraph.util.datastructures.IterablesUtil;
import org.locationtech.spatial4j.shape.Rectangle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.janusgraph.diskstorage.configuration.ConfigOption.disallowEmpty;
import static org.janusgraph.diskstorage.es.ElasticSearchConstants.ES_DOC_KEY;
import static org.janusgraph.diskstorage.es.ElasticSearchConstants.ES_GEO_COORDS_KEY;
import static org.janusgraph.diskstorage.es.ElasticSearchConstants.ES_LANG_KEY;
import static org.janusgraph.diskstorage.es.ElasticSearchConstants.ES_SCRIPT_KEY;
import static org.janusgraph.diskstorage.es.ElasticSearchConstants.ES_TYPE_KEY;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.GRAPH_NAME;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_MAX_RESULT_SET_SIZE;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_NAME;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_NS;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_STORE_EDGE_SORT_KEY;
import static org.janusgraph.util.StringUtils.lowerCaseCodePoints;

/**
 * @author Matthias Broecheler (me@matthiasb.com)
 */

@PreInitializeConfigOptions
public class ElasticSearchIndex implements IndexProvider {

    private static final Logger log = LoggerFactory.getLogger(ElasticSearchIndex.class);

    private static final String STRING_MAPPING_SUFFIX = "__STRING";

    public static final ConfigNamespace ELASTICSEARCH_NS =
            new ConfigNamespace(INDEX_NS, "elasticsearch", "Elasticsearch index configuration");

    public static final ConfigOption<String> INTERFACE =
            new ConfigOption<>(ELASTICSEARCH_NS, "interface",
            "Interface for connecting to Elasticsearch. " +
            "TRANSPORT_CLIENT and NODE were previously supported, but now are required to migrate to REST_CLIENT. " +
            "See the JanusGraph upgrade instructions for more details.",
            ConfigOption.Type.MASKABLE, String.class, ElasticSearchSetup.REST_CLIENT.toString(),
            disallowEmpty(String.class));

    public static final ConfigOption<String> HEALTH_REQUEST_TIMEOUT =
            new ConfigOption<>(ELASTICSEARCH_NS, "health-request-timeout",
            "When JanusGraph initializes its ES backend, JanusGraph waits up to this duration for the " +
            "ES cluster health to reach at least yellow status.  " +
            "This string should be formatted as a natural number followed by the lowercase letter " +
            "\"s\", e.g. 3s or 60s.", ConfigOption.Type.MASKABLE, "30s");

    public static final ConfigOption<String> BULK_REFRESH =
            new ConfigOption<>(ELASTICSEARCH_NS, "bulk-refresh",
            "Elasticsearch bulk API refresh setting used to control when changes made by this request are made " +
            "visible to search", ConfigOption.Type.MASKABLE, "false");

    public static final ConfigNamespace ES_CREATE_NS =
            new ConfigNamespace(ELASTICSEARCH_NS, "create", "Settings related to index creation");

    public static final ConfigOption<Long> CREATE_SLEEP =
            new ConfigOption<>(ES_CREATE_NS, "sleep",
            "How long to sleep, in milliseconds, between the successful completion of a (blocking) index " +
            "creation request and the first use of that index.  This only applies when creating an index in ES, " +
            "which typically only happens the first time JanusGraph is started on top of ES. If the index JanusGraph is " +
            "configured to use already exists, then this setting has no effect.", ConfigOption.Type.MASKABLE, 200L);

    public static final ConfigNamespace ES_CREATE_EXTRAS_NS =
            new ConfigNamespace(ES_CREATE_NS, "ext", "Overrides for arbitrary settings applied at index creation.\n" +
            		"See [Elasticsearch](../index-backend/elasticsearch.md#index-creation-options), The full list of possible setting is available at " + 
            		"[Elasticsearch index settings](https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules.html#index-modules-settings).");

    public static final ConfigOption<Boolean> USE_EXTERNAL_MAPPINGS =
            new ConfigOption<>(ES_CREATE_NS, "use-external-mappings",
            "Whether JanusGraph should make use of an external mapping when registering an index.", ConfigOption.Type.MASKABLE, false);

    public static final ConfigOption<Integer> NUMBER_OF_REPLICAS =
            new ConfigOption<>(ES_CREATE_EXTRAS_NS, "number_of_replicas",
            "The number of replicas each primary shard has", ConfigOption.Type.MASKABLE, 1);

    public static final ConfigOption<Integer> NUMBER_OF_SHARDS =
            new ConfigOption<>(ES_CREATE_EXTRAS_NS, "number_of_shards",
            "The number of primary shards that an index should have." +
            "Default value is 5 on ES 6 and 1 on ES 7", ConfigOption.Type.MASKABLE, Integer.class);

    
    public static final ConfigOption<Boolean> ALLOW_MAPPING_UPDATE =
            new ConfigOption<>(ES_CREATE_NS, "allow-mapping-update",
            "Whether JanusGraph should allow a mapping update when registering an index. " +
            "Only applicable when " + USE_EXTERNAL_MAPPINGS.getName() + " is true.", ConfigOption.Type.MASKABLE, false);

    public static final ConfigOption<Boolean> USE_ALL_FIELD =
        new ConfigOption<>(ELASTICSEARCH_NS, "use-all-field",
            "Whether JanusGraph should add an \"all\" field mapping. When enabled field mappings will " +
            "include a \"copy_to\" parameter referencing the \"all\" field. This is supported since Elasticsearch 6.x " +
            " and is required when using wildcard fields starting in Elasticsearch 6.x.", ConfigOption.Type.GLOBAL_OFFLINE, true);

    public static final ConfigOption<Integer> ES_SCROLL_KEEP_ALIVE =
            new ConfigOption<>(ELASTICSEARCH_NS, "scroll-keep-alive",
            "How long (in seconds) elasticsearch should keep alive the scroll context, or the point in time, of a result " +
                "which is read in pages.", ConfigOption.Type.GLOBAL_OFFLINE, 60);

    public static final ConfigOption<String> PAGING_MODE =
            new ConfigOption<>(ELASTICSEARCH_NS, "paging-mode",
            String.format("How a result larger than a page (`index.[X].max-result-set-size`) is read.<br>" +
                "Supported modes:<br>" +
                "- `%s` - Every result is read through a scroll.<br>" +
                "- `%s` - Every result is read through a point in time and `search_after`. A point in time isn't " +
                "counted against `search.max_open_scroll_context`, its pages don't count the total number of hits, " +
                "and a page which is sent again after a failure comes back the same, where a scroll may skip it. But " +
                "it reads the pages more slowly than a scroll unless they come in the order of the index, on an " +
                "index of one shard and in pages of up to about 500 hits; the Elasticsearch page of the " +
                "documentation has the measurements.<br>" +
                "- `%s` - A result is read through a point in time where that is about as fast as a scroll or " +
                "faster: the result of a graph query without a limit and without an order, whose pages come in the " +
                "order of the index, on an index of at most `%s` shards and with pages of at most `%s` hits. A graph " +
                "query is limited where its traversal limits it, where `query.smart-limit` is on, and where " +
                "`query.hard-max-limit` is lowered. Every other result is read through a scroll.<br>" +
                "A cluster which reports an Elasticsearch version older than 7.12 scrolls in every mode, as does one " +
                "whose version isn't asked for (`major-version` 7) or can't be, and OpenSearch, whose point in time " +
                "lacks the tiebreaker `search_after` needs.",
                ElasticSearchPagingMode.SCROLL.getConfigName(), ElasticSearchPagingMode.POINT_IN_TIME.getConfigName(),
                ElasticSearchPagingMode.ADAPTIVE_POINT_IN_TIME.getConfigName(), "adaptive-point-in-time-max-shards",
                "adaptive-point-in-time-max-page-size"),
            ConfigOption.Type.MASKABLE, ElasticSearchPagingMode.ADAPTIVE_POINT_IN_TIME.getConfigName(),
            mode -> ElasticSearchPagingMode.fromConfigName(mode) != null);

    public static final ConfigOption<Integer> ADAPTIVE_POINT_IN_TIME_MAX_SHARDS =
            new ConfigOption<>(ELASTICSEARCH_NS, "adaptive-point-in-time-max-shards",
            "The most shards an index may have, as the first request of a result reports them, for `paging-mode` " +
                "`adaptive_point_in_time` to read the result through a point in time. 1 is the recommended value: " +
                "on Elasticsearch 9.5.4, reading the pages of an index of two or three shards through a point in " +
                "time took 4% to 37% longer than through a scroll, even in the order of the index. Raise it only " +
                "where a point in time keeps up with a scroll on indexes of more shards.",
            ConfigOption.Type.MASKABLE, 1, ConfigOption.positiveInt());

    public static final ConfigOption<Integer> ADAPTIVE_POINT_IN_TIME_MAX_PAGE_SIZE =
            new ConfigOption<>(ELASTICSEARCH_NS, "adaptive-point-in-time-max-page-size",
            "The largest page size (`index.[X].max-result-set-size`) with which `paging-mode` " +
                "`adaptive_point_in_time` reads a result through a point in time. 500 is the recommended value: on " +
                "Elasticsearch 9.5.4, a point in time read the pages of an index of one shard in the order of the " +
                "index about as fast as a scroll or faster with pages of up to 500 hits, and more slowly with pages " +
                "of 1,000. Lower it where a point in time falls behind a scroll with smaller pages, raise it where " +
                "it keeps up with larger ones.",
            ConfigOption.Type.MASKABLE, 500, ConfigOption.positiveInt());

    public static final ConfigOption<Integer> LIMITED_RESULT_MAX_PAGE_SIZE =
            new ConfigOption<>(ELASTICSEARCH_NS, "limited-result-max-page-size",
            "The largest page of an index query with a limit which is too large for a single request, one whose " +
                "offset and limit together go beyond 10,000 hits. Such a result is read from its first hit on in as " +
                "few pages as this allows, all of one size, which split the hits up to the end of its limit evenly, " +
                "but never in pages smaller than `index.[X].max-result-set-size`, the page size of a query without " +
                "a limit. Larger pages take fewer round trips and a larger response each. `scroll-keep-alive` must " +
                "cover consuming one page: each page renews it, and a consumer which takes longer over a page than " +
                "the keep-alive loses the scroll context or point in time, and the next page fails, unless " +
                "`allow-partial-results` lets it come back with the hits of the shards which kept theirs. A slower " +
                "consumer can lower this option in its local configuration, as it is MASKABLE, or raise " +
                "`scroll-keep-alive`, which is GLOBAL_OFFLINE. 10,000 is the practical ceiling: Elasticsearch " +
                "accepts at most `index.max_result_window` hits in a page of a scroll or of a point in time, 10,000 " +
                "by default, which JanusGraph lifts only on the indexes it creates; on those, the time a consumer " +
                "has for each hit bounds it. A value no larger than `max-result-set-size` reads such results in " +
                "pages of `max-result-set-size`, as earlier versions did.",
            ConfigOption.Type.MASKABLE, 250, ConfigOption.positiveInt());

    public static final ConfigOption<Boolean> ALLOW_PARTIAL_RESULTS =
            new ConfigOption<>(ELASTICSEARCH_NS, "allow-partial-results",
            "Whether an index query, count or aggregation uses the results of the shards which answered where other " +
                "shards of the index failed, weren't available or ran out of time: where the search context of a " +
                "scroll expired on some nodes but not on others, for example, or where a search ran out of its " +
                "`timeout`, set as a parameter of a direct index query or by the cluster's " +
                "`search.default_search_timeout`. Elasticsearch answers with such partial results unless it is told " +
                "otherwise. By default, JanusGraph tells it otherwise, with `allow_partial_search_results=false` on " +
                "the searches and counts it sends to Elasticsearch 7 and later and to OpenSearch, and fails every " +
                "answer which lacks the results of some shards, with their failures in the error, the later pages " +
                "of a scroll among them, which take no such parameter. JanusGraph doesn't reattempt a search which " +
                "ran out of time, though the Elasticsearch client still sends a request answered with 502, 503 or " +
                "504 to its next host, and Elasticsearch 8.15.3 answers a time-out with 504. Set this to true to " +
                "use partial results, as earlier versions did.",
            ConfigOption.Type.MASKABLE, false);

    public static final ConfigNamespace ES_INGEST_PIPELINES =
            new ConfigNamespace(ELASTICSEARCH_NS, "ingest-pipeline", "Ingest pipeline applicable to a store of an index.");

    public static final ConfigNamespace SSL_NS =
            new ConfigNamespace(ELASTICSEARCH_NS, "ssl", "Elasticsearch SSL configuration");

    public static final ConfigOption<Boolean> SSL_ENABLED =
            new ConfigOption<>(SSL_NS, "enabled",
            "Controls use of the SSL connection to Elasticsearch.", ConfigOption.Type.LOCAL, false);

    public static final ConfigOption<Boolean> SSL_DISABLE_HOSTNAME_VERIFICATION =
            new ConfigOption<>(SSL_NS, "disable-hostname-verification",
            "Disables the SSL hostname verification if set to true. Hostname verification is enabled by default.",
            ConfigOption.Type.LOCAL, false);

    public static final ConfigOption<Boolean> SSL_ALLOW_SELF_SIGNED_CERTIFICATES =
            new ConfigOption<>(SSL_NS, "allow-self-signed-certificates",
            "Controls the accepting of the self-signed SSL certificates.",
            ConfigOption.Type.LOCAL, false);

    public static final ConfigNamespace SSL_TRUSTSTORE_NS =
            new ConfigNamespace(SSL_NS, "truststore", "Configuration options for SSL Truststore.");

    public static final ConfigOption<String> SSL_TRUSTSTORE_LOCATION =
            new ConfigOption<>(SSL_TRUSTSTORE_NS, "location",
            "Marks the location of the SSL Truststore.", ConfigOption.Type.LOCAL, "");

    public static final ConfigOption<String> SSL_TRUSTSTORE_PASSWORD =
            new ConfigOption<>(SSL_TRUSTSTORE_NS, "password",
            "The password to access SSL Truststore.", ConfigOption.Type.LOCAL, "", Objects::nonNull);

    public static final ConfigNamespace SSL_KEYSTORE_NS =
            new ConfigNamespace(SSL_NS, "keystore", "Configuration options for SSL Keystore.");

    public static final ConfigOption<String> SSL_KEYSTORE_LOCATION =
            new ConfigOption<>(SSL_KEYSTORE_NS, "location",
            "Marks the location of the SSL Keystore.", ConfigOption.Type.LOCAL, "");

    public static final ConfigOption<String> SSL_KEYSTORE_PASSWORD =
            new ConfigOption<>(SSL_KEYSTORE_NS, "storepassword",
            "The password to access SSL Keystore.", ConfigOption.Type.LOCAL, "", Objects::nonNull);

    public static final ConfigOption<String> SSL_KEY_PASSWORD =
            new ConfigOption<>(SSL_KEYSTORE_NS, "keypassword",
            "The password to access the key in the SSL Keystore. If the option is not present, the value of \"storepassword\" is used.",
            ConfigOption.Type.LOCAL, "", Objects::nonNull);

    public static final ConfigNamespace ES_HTTP_NS =
            new ConfigNamespace(ELASTICSEARCH_NS, "http", "Configuration options for HTTP(S) transport.");

    public static final ConfigNamespace ES_HTTP_AUTH_NS =
            new ConfigNamespace(ES_HTTP_NS, "auth", "Configuration options for HTTP(S) authentication.");

    public static final ConfigOption<String> ES_HTTP_AUTH_TYPE =
            new ConfigOption<>(ES_HTTP_AUTH_NS, "type",
            "Authentication type to be used for HTTP(S) access. Available options are `NONE`, `BASIC` and `CUSTOM`.",
            ConfigOption.Type.LOCAL, HttpAuthTypes.NONE.toString());

    public static final ConfigNamespace ES_HTTP_AUTH_BASIC_NS =
            new ConfigNamespace(ES_HTTP_AUTH_NS, "basic", "Configuration options for HTTP(S) Basic authentication.");

    public static final ConfigOption<String> ES_HTTP_AUTH_USERNAME =
            new ConfigOption<>(ES_HTTP_AUTH_BASIC_NS, "username",
            "Username for HTTP(S) authentication.", ConfigOption.Type.LOCAL, "");

    public static final ConfigOption<String> ES_HTTP_AUTH_PASSWORD =
            new ConfigOption<>(ES_HTTP_AUTH_BASIC_NS, "password",
            "Password for HTTP(S) authentication.", ConfigOption.Type.LOCAL, "");

    public static final ConfigOption<String> ES_HTTP_AUTH_REALM = new ConfigOption<>(ES_HTTP_AUTH_BASIC_NS,
            "realm", "Realm value for HTTP(S) authentication. If empty, any realm is accepted.",
            ConfigOption.Type.LOCAL, "");

    public static final ConfigNamespace ES_HTTP_AUTH_CUSTOM_NS =
            new ConfigNamespace(ES_HTTP_AUTH_NS, "custom", "Configuration options for custom HTTP(S) authenticator.");

    public static final ConfigOption<String> ES_HTTP_AUTHENTICATOR_CLASS = new ConfigOption<>(
            ES_HTTP_AUTH_CUSTOM_NS, "authenticator-class", "Authenticator fully qualified class name.",
            ConfigOption.Type.LOCAL, "");

    public static final ConfigOption<String[]> ES_HTTP_AUTHENTICATOR_ARGS = new ConfigOption<>(
            ES_HTTP_AUTH_CUSTOM_NS, "authenticator-args", "Comma-separated custom authenticator constructor arguments.",
            ConfigOption.Type.LOCAL, new String[0]);

    public static final ConfigOption<Boolean> SETUP_MAX_OPEN_SCROLL_CONTEXTS =
        new ConfigOption<>(ELASTICSEARCH_NS, "setup-max-open-scroll-contexts",
            "Whether JanusGraph should setup max_open_scroll_context to maximum value for the cluster or not.",
            ConfigOption.Type.MASKABLE, true);

    public static final ConfigOption<Integer> MAJOR_VERSION =
        new ConfigOption<>(ELASTICSEARCH_NS, "major-version",
            "Major version of the Elasticsearch API which the index backend provides: 6, 7, 8 or 9. JanusGraph adapts its " +
                "requests to it. If it isn't set, JanusGraph asks the cluster for its version. OpenSearch provides the " +
                "Elasticsearch 7 API, which JanusGraph uses when the cluster reports an OpenSearch version. If this option " +
                "is set for OpenSearch, which has no mapping types since version 2, keep use-mapping-for-es7 disabled.",
            ConfigOption.Type.MASKABLE, Integer.class, ElasticMajorVersion.supportedNumbers());

    public static final ConfigOption<Boolean> USE_MAPPING_FOR_ES7 =
        new ConfigOption<>(ELASTICSEARCH_NS, "use-mapping-for-es7",
            "Mapping types are deprecated in ElasticSearch 7 and JanusGraph will not use mapping types by default " +
                "for ElasticSearch 7 but if you want to preserve mapping types, you can setup this parameter to true. " +
                "If you are updating ElasticSearch from 6 to 7 and you don't want to reindex your indexes, you may setup " +
                "this parameter to true but we do recommend to reindex your indexes and don't use this parameter. " +
                "It is ignored when the cluster reports OpenSearch, which has no mapping types since version 2.",
            ConfigOption.Type.MASKABLE, false);

    public static final ConfigOption<Long> CLIENT_KEEP_ALIVE =
        new ConfigOption<>(ELASTICSEARCH_NS, "client-keep-alive",
            "How long (in milliseconds) the Elasticsearch client keeps reusing a connection after a response. " +
                "Without it the client keeps connections open as long as Elasticsearch does. A load balancer, NAT " +
                "gateway or firewall between JanusGraph and Elasticsearch may drop a connection which stays idle " +
                "longer than its own idle timeout, and the next request on it fails. Set this below that timeout.",
            ConfigOption.Type.GLOBAL_OFFLINE, Long.class);

    public static final ConfigOption<Integer> RETRY_ON_CONFLICT =
        new ConfigOption<>(ELASTICSEARCH_NS, "retry_on_conflict",
            "How many times Elasticsearch reattempts an update of a document which another request changed after " +
                "the update read it. JanusGraph updates the document of an element which a transaction changes, " +
                "and transactions which change the same element at the same time conflict this way. Elasticsearch " +
                "reattempts the update against the latest version of the document. A conflict which survives these " +
                "attempts fails the update with status 409, which is permanent unless `retry-error-codes` lists it. " +
                "Set to 0 to leave conflicts unattempted.", ConfigOption.Type.MASKABLE, 3,
            ConfigOption.nonnegativeInt());

    public static final ConfigOption<Boolean> ENABLE_INDEX_STORE_NAMES_CACHE =
        new ConfigOption<>(ELASTICSEARCH_NS, "enable_index_names_cache",
            "Enables cache for generated index store names. " +
                "It is recommended to always enable index store names cache unless you have more then 50000 indexes " +
                "per index store.", ConfigOption.Type.MASKABLE, true);

    public static final ConfigOption<Integer> CONNECT_TIMEOUT =
        new ConfigOption<>(ELASTICSEARCH_NS, "connect-timeout",
            "Sets the maximum connection timeout (in milliseconds).", ConfigOption.Type.MASKABLE,
            Integer.class, RestClientBuilder.DEFAULT_CONNECT_TIMEOUT_MILLIS);

    public static final ConfigOption<Integer> SOCKET_TIMEOUT =
        new ConfigOption<>(ELASTICSEARCH_NS, "socket-timeout",
            "Sets the maximum socket timeout (in milliseconds).", ConfigOption.Type.MASKABLE,
            Integer.class, RestClientBuilder.DEFAULT_SOCKET_TIMEOUT_MILLIS);

    public static final ConfigOption<Integer> MAX_CONNECTIONS_PER_HOST =
        new ConfigOption<>(ELASTICSEARCH_NS, "max-connections-per-host",
            "The most connections the Elasticsearch client of this index backend opens to each Elasticsearch host. " +
                "A request waits until one of them is free, so this caps the requests which the index backend has " +
                "in flight at a host at once, its queries and the bulk requests of its commits together. Without " +
                "this option `max-connections` is divided evenly among the hosts, but each gets at least 10, the " +
                "limit of the Elasticsearch client on its own. So a single host, such as a load balancer or the " +
                "endpoint of a hosted cluster, can take all 30 connections by default, while three hosts get 10 " +
                "each, which keeps a host which stops answering from holding every connection. A JanusGraph Server " +
                "which runs more Gremlin threads than a host can take may need more.",
            ConfigOption.Type.MASKABLE, Integer.class, ConfigOption.positiveInt());

    public static final ConfigOption<Integer> MAX_CONNECTIONS =
        new ConfigOption<>(ELASTICSEARCH_NS, "max-connections",
            "The most connections the Elasticsearch client of this index backend opens to all Elasticsearch hosts " +
                "together. A request waits until one of them is free. It caps `max-connections-per-host`, whose " +
                "default it also gives.", ConfigOption.Type.MASKABLE, Integer.class, 30, ConfigOption.positiveInt());

    public static final ConfigOption<Integer> IO_THREADS =
        new ConfigOption<>(ELASTICSEARCH_NS, "io-threads",
            "The number of I/O threads with which the Elasticsearch client of this index backend sends requests " +
                "and receives responses. They don't wait for Elasticsearch, so a few are enough for many " +
                "connections. Every index backend of every graph has a client of its own, and without this option " +
                "each client starts as many I/O threads as the JVM has processors. With `compression` on, a thread " +
                "compresses each request it sends, and the other requests of the thread wait meanwhile.",
            ConfigOption.Type.MASKABLE, Integer.class, ConfigOption.positiveInt());

    public static final ConfigOption<Boolean> COMPRESSION =
        new ConfigOption<>(ELASTICSEARCH_NS, "compression",
            "Whether the Elasticsearch client compresses the bodies of its requests with gzip, bulk requests above " +
                "all, and asks Elasticsearch to compress its responses, which saves network traffic at the cost of " +
                "CPU on both sides. Elasticsearch compresses responses only if its `http.compression` setting " +
                "allows it, which it does by default on a cluster without TLS. The client compresses a request on " +
                "one of its I/O threads, whose other requests wait meanwhile, so a large bulk request can delay " +
                "queries. More `io-threads` make it less likely that a query shares that thread, and a smaller " +
                "`bulk-chunk-size-limit-bytes` shortens the wait. A compressed request is sent in chunks without a " +
                "Content-Length header, which some request signers, such as interceptors which sign requests with " +
                "AWS Signature Version 4, may not handle.",
            ConfigOption.Type.MASKABLE, false);

    public static final ConfigOption<Integer> RETRY_LIMIT =
        new ConfigOption<>(ELASTICSEARCH_NS, "retry-limit",
            "Number of times the Elasticsearch client reattempts a request which failed transiently before giving " +
                "up on it: a request answered with a status code listed in `retry-error-codes`, or one which " +
                "produced no response at all when `retry-transport-failures` is enabled. The failed items of a bulk " +
                "request are reattempted on their own, so these attempts do not resend items which already " +
                "succeeded. Set to 0 to disable them. A failure which survives these attempts is then classified by " +
                "the same two options, and an index mutation which is still transient is reattempted as a whole by " +
                "JanusGraph for up to `storage.write-time`.", ConfigOption.Type.LOCAL, Integer.class, 3);

    public static final ConfigOption<Long> RETRY_INITIAL_WAIT =
        new ConfigOption<>(ELASTICSEARCH_NS, "retry-initial-wait",
            "The backoff (in milliseconds) before the first of the `retry-limit` reattempts of the Elasticsearch " +
                "client. The backoff before each further reattempt is ten times the one before, up to " +
                "`retry-max-wait`. The client waits a random time between half of the backoff and all of it, so " +
                "that requests which failed together don't all come back at the same moment.",
            ConfigOption.Type.LOCAL, Long.class, 1L);

    public static final ConfigOption<Long> RETRY_MAX_WAIT =
        new ConfigOption<>(ELASTICSEARCH_NS, "retry-max-wait",
            "The largest backoff (in milliseconds) before a reattempt of the Elasticsearch client. See " +
                "`retry-initial-wait`.", ConfigOption.Type.LOCAL,
            Long.class, 1000L);

    public static final ConfigOption<String[]> RETRY_ERROR_CODES =
        new ConfigOption<>(ELASTICSEARCH_NS, "retry-error-codes",
            "Comma separated list of Elasticsearch HTTP status codes which are considered transient, whether " +
                "answered to a request or reported for a single bulk item. Such a failure is reattempted at two " +
                "levels. First the Elasticsearch client reattempts the request `retry-limit` times, resending only " +
                "the failed items of a bulk request. If that does not succeed, an index mutation which failed this " +
                "way is reported as a temporary rather than a permanent backend exception, so JanusGraph reattempts " +
                "the whole mutation with exponential backoff for up to `storage.write-time` instead of dropping it " +
                "and leaving the mixed index inconsistent with the graph; a bulk request qualifies only when every " +
                "item which failed did so with one of these codes. Resubmitting a whole mutation resends items " +
                "which already succeeded, which duplicates the values of LIST cardinality properties - the client " +
                "level attempts do not. A query, count or aggregation is likewise reattempted as a whole for up " +
                "to `storage.read-time`, but not the later pages of a result read in pages, which get the client " +
                "level attempts only. JanusGraph doesn't reattempt a search which ran out of its time, whatever its " +
                "status, though the Elasticsearch client still sends a request answered with 502, 503 or 504 to its " +
                "next host. Set to an empty list to consider every status code permanent, which disables both " +
                "levels. E.g. \"429,502,503,504\"",
            ConfigOption.Type.LOCAL, String[].class, new String[]{"429", "502", "503", "504"},
            ElasticSearchIndex::isStatusCodeList);

    public static final ConfigOption<Boolean> RETRY_TRANSPORT_FAILURES =
        new ConfigOption<>(ELASTICSEARCH_NS, "retry-transport-failures",
            "Whether Elasticsearch failures which never produced an HTTP response - connection refused, connection " +
                "reset, socket timeout, prematurely closed connection, TLS failure - are considered transient and " +
                "reattempted at the same two levels as a status code listed in `retry-error-codes`: `retry-limit` " +
                "times by the Elasticsearch client, then as a whole index mutation by JanusGraph for up to " +
                "`storage.write-time`. Such a failure leaves it unknown whether Elasticsearch applied the request, " +
                "so any reattempt may resubmit items which already succeeded; resubmission is idempotent except for " +
                "LIST cardinality properties, whose values are appended. While this option is enabled every TLS " +
                "failure is treated as transient, not only a handshake which was interrupted, so a write against a " +
                "persistently misconfigured or untrusted certificate is reattempted for the whole write time before " +
                "it fails.", ConfigOption.Type.LOCAL, true);

    public static final ConfigOption<Integer> BULK_CHUNK_SIZE_LIMIT_BYTES =
        new ConfigOption<>(ELASTICSEARCH_NS, "bulk-chunk-size-limit-bytes",
            "The total size limit in bytes of a bulk request. Mutation batches in excess of this limit will be " +
                "chunked to this size. If a single bulk item exceeds this limit an exception will be thrown after the " +
                "smaller bulk items are submitted. Ensure that this limit is always less than or equal to the configured " +
                "limit of `http.max_content_length` on the Elasticsearch servers. For more information, refer to the " +
                "[Elasticsearch documentation](https://www.elastic.co/guide/en/elasticsearch/reference/master/modules-network.html).",
            ConfigOption.Type.LOCAL, Integer.class, 100_000_000);

    public static final int HOST_PORT_DEFAULT = 9200;

    /**
     * Default tree_levels used when creating geo_shape mappings.
     */
    public static final int DEFAULT_GEO_MAX_LEVELS = 20;

    /**
     * Default distance_error_pct used when creating geo_shape mappings.
     */
    public static final double DEFAULT_GEO_DIST_ERROR_PCT = 0.025;

    private static final String PARAMETERIZED_DELETION_SCRIPT = parameterizedScriptPrepare("",
            "for (field in params.fields) {",
            "    if (field.cardinality == 'SINGLE') {",
            "        ctx._source.remove(field.name);",
            "    } else if (ctx._source.containsKey(field.name)) {",
            "        def fieldIndex = ctx._source[field.name].indexOf(field.value);",
            "        if (fieldIndex >= 0 && fieldIndex < ctx._source[field.name].size()) {",
            "            ctx._source[field.name].remove(fieldIndex);",
            "        }",
            "    }",
            "}");

    //Every change of one document in one script - its removals, its collection additions and its single valued
    //fields - for the update which carries the element's complete document as its upsert: Elasticsearch writes the
    //upsert of an update whose document is missing and skips its script, so the outcome the snapshot already holds is
    //not applied a second time. Removing one occurrence of a LIST value, or adding one, is what a second application
    //would get wrong. A single valued field is assigned as a whole, an object value such as a geo shape included
    private static final String PARAMETERIZED_MUTATION_SCRIPT = parameterizedScriptPrepare("",
            "for (field in params.deletions) {",
            "    if (field.cardinality == 'SINGLE') {",
            "        ctx._source.remove(field.name);",
            "    } else if (ctx._source.containsKey(field.name)) {",
            "        def fieldIndex = ctx._source[field.name].indexOf(field.value);",
            "        if (fieldIndex >= 0 && fieldIndex < ctx._source[field.name].size()) {",
            "            ctx._source[field.name].remove(fieldIndex);",
            "        }",
            "    }",
            "}",
            "for (field in params.additions) {",
            "    if (ctx._source[field.name] == null) {",
            "        ctx._source[field.name] = [];",
            "    }",
            "    if (field.cardinality != 'SET' || ctx._source[field.name].indexOf(field.value) == -1) {",
            "        ctx._source[field.name].add(field.value);",
            "    }",
            "}",
            "ctx._source.putAll(params.doc);");

    private static final String MUTATION_SCRIPT_DELETIONS_KEY = "deletions";
    private static final String MUTATION_SCRIPT_ADDITIONS_KEY = "additions";
    private static final String MUTATION_SCRIPT_DOC_KEY = "doc";

    private static final String PARAMETERIZED_ADDITION_SCRIPT = parameterizedScriptPrepare("",
            "for (field in params.fields) {",
            "    if (ctx._source[field.name] == null) {",
            "        ctx._source[field.name] = [];",
            "    }",
            "    if (field.cardinality != 'SET' || ctx._source[field.name].indexOf(field.value) == -1) {",
            "        ctx._source[field.name].add(field.value);",
            "    }",
            "}");

    static final String INDEX_NAME_SEPARATOR = "_";

    private static final int MIN_HTTP_STATUS_CODE = 100;

    private static final int MAX_HTTP_STATUS_CODE = 599;
    private static final String SCRIPT_ID_SEPARATOR = "-";

    private static final String MAX_OPEN_SCROLL_CONTEXT_PARAMETER = "search.max_open_scroll_context";
    private static final Map<String, Object> MAX_RESULT_WINDOW = ImmutableMap.of("index.max_result_window", Integer.MAX_VALUE);

    private final Function<String, String> generateIndexStoreNameFunction = this::generateIndexStoreName;
    private final Map<String, String> indexStoreNamesCache = new ConcurrentHashMap<>();
    private final boolean indexStoreNameCacheEnabled;

    private final AbstractESCompat compat;
    private final ElasticSearchClient client;
    private final ElasticSearchSearcher searcher;
    private final String indexName;
    private final int batchSize;
    private final boolean useExternalMappings;
    private final boolean allowMappingUpdate;
    //Whether the edge documents this instance writes carry EDGE_SORT_KEY_FIELD: index.[X].store-edge-sort-key, the
    //option the core reads from the same configuration to decide whether it writes the field
    private final boolean storesEdgeSortKey;
    //The stores whose mapping holds EDGE_SORT_KEY_FIELD, and the stores whose mapping cannot hold it and whose
    //documents are written without it, as far as this instance knows, see mapSortKeyField
    private final Set<String> storesWithSortKeyField = ConcurrentHashMap.newKeySet();
    private final Set<String> storesWithoutSortKeyField = ConcurrentHashMap.newKeySet();
    private final Map<String, Object> indexSetting;
    private final long createSleep;
    private final boolean useAllField;
    private final Map<String, Object> ingestPipelines;
    private final String parameterizedAdditionScriptId;
    private final String parameterizedDeletionScriptId;
    private final String parameterizedMutationScriptId;
    private final boolean supportsGeoShapePrefixTree;
    private final CircleProcessor bdbCircleProcessor;
    private final Set<Integer> retryErrorCodes;
    private final boolean retryTransportFailures;

    public ElasticSearchIndex(Configuration config) throws BackendException {
        indexName = determineIndexName(config);
        parameterizedAdditionScriptId = generateScriptId("add");
        parameterizedDeletionScriptId = generateScriptId("del");
        parameterizedMutationScriptId = generateScriptId("mut");
        useAllField = config.get(USE_ALL_FIELD);
        useExternalMappings = config.get(USE_EXTERNAL_MAPPINGS);
        allowMappingUpdate = config.get(ALLOW_MAPPING_UPDATE);
        storesEdgeSortKey = config.get(INDEX_STORE_EDGE_SORT_KEY);
        createSleep = config.get(CREATE_SLEEP);
        ingestPipelines = config.getSubset(ES_INGEST_PIPELINES);
        indexStoreNameCacheEnabled = config.get(ENABLE_INDEX_STORE_NAMES_CACHE);
        batchSize = config.get(INDEX_MAX_RESULT_SET_SIZE);
        log.debug("Configured ES query nb result by query to {}", batchSize);
        bdbCircleProcessor = MixedIndexUtilsConfigOptions.buildBKDCircleProcessor(config);
        retryErrorCodes = parseStatusCodes(config.get(RETRY_ERROR_CODES));
        retryTransportFailures = config.get(RETRY_TRANSPORT_FAILURES);

        client = interfaceConfiguration(config).getClient();
        supportsGeoShapePrefixTree = client.getMajorVersion().getValue() <= 7;

        checkClusterHealth(config.get(HEALTH_REQUEST_TIMEOUT));

        compat = ESCompatUtils.acquireCompatForVersion(client.getMajorVersion());
        //The option's verification rejects any other value as the configuration is read; this names it all the same
        final String pagingModeName = config.get(PAGING_MODE);
        final ElasticSearchPagingMode pagingMode = ElasticSearchPagingMode.fromConfigName(pagingModeName);
        Preconditions.checkArgument(pagingMode != null, "Unknown %s: %s", PAGING_MODE.toStringWithoutRoot(),
            pagingModeName);
        searcher = new ElasticSearchSearcher(client, compat, batchSize, config.get(LIMITED_RESULT_MAX_PAGE_SIZE),
            pagingMode, config.get(ADAPTIVE_POINT_IN_TIME_MAX_SHARDS),
            config.get(ADAPTIVE_POINT_IN_TIME_MAX_PAGE_SIZE));

        indexSetting = ElasticSearchSetup.getSettingsFromJanusGraphConf(config);

        setupMaxOpenScrollContextsIfNeeded(config);

        setupStoredScripts();
    }

    public static String determineIndexName(Configuration config) {
        return !config.has(INDEX_NAME) && config.has(GRAPH_NAME)
            ? config.get(GRAPH_NAME)
            : config.get(INDEX_NAME);
    }

    private void checkClusterHealth(String healthCheck) throws BackendException {
        try {
            client.clusterHealthRequest(healthCheck);
        } catch (final IOException e) {
            throw new PermanentBackendException(e.getMessage(), e);
        }
    }

    private void setupStoredScripts() throws PermanentBackendException {
        setupStoredScriptIfNeeded(parameterizedAdditionScriptId, PARAMETERIZED_ADDITION_SCRIPT);
        setupStoredScriptIfNeeded(parameterizedDeletionScriptId, PARAMETERIZED_DELETION_SCRIPT);
        setupStoredScriptIfNeeded(parameterizedMutationScriptId, PARAMETERIZED_MUTATION_SCRIPT);
    }

    private void setupStoredScriptIfNeeded(String storedScriptId, String source) throws PermanentBackendException {

        ImmutableMap<String, Object> preparedScript = compat.prepareScript(source).build();

        String lang = (String) ((ImmutableMap<String, Object>) preparedScript.get(ES_SCRIPT_KEY)).get(ES_LANG_KEY);

        try {
            ESScriptResponse esScriptResponse = client.getStoredScript(storedScriptId);

            if(Boolean.FALSE.equals(esScriptResponse.getFound()) || !Objects.equals(lang, esScriptResponse.getScript().getLang()) ||
                !Objects.equals(source, esScriptResponse.getScript().getSource())){
                client.createStoredScript(storedScriptId, preparedScript);
            }

        } catch (final IOException e) {
            throw new PermanentBackendException(e.getMessage(), e);
        }
    }

    private void setupMaxOpenScrollContextsIfNeeded(Configuration config) throws PermanentBackendException {

        if(client.getMajorVersion().getValue() > 6){

            boolean setupMaxOpenScrollContexts;

            if(config.has(SETUP_MAX_OPEN_SCROLL_CONTEXTS)){
                setupMaxOpenScrollContexts = config.get(SETUP_MAX_OPEN_SCROLL_CONTEXTS);
            } else {
                setupMaxOpenScrollContexts = SETUP_MAX_OPEN_SCROLL_CONTEXTS.getDefaultValue();
            }

            if(setupMaxOpenScrollContexts){

                Map<String, Object> settings = ImmutableMap.of("persistent",
                    ImmutableMap.of(MAX_OPEN_SCROLL_CONTEXT_PARAMETER, Integer.MAX_VALUE));

                try {
                    client.updateClusterSettings(settings);
                } catch (final IOException e) {
                    throw new PermanentBackendException(e.getMessage(), e);
                }
            }
        }
    }

    /**
     * If ES already contains this instance's target index, then do nothing.
     * Otherwise, create the index, then wait {@link #CREATE_SLEEP}.
     * <p>
     * The {@code client} field must point to a live, connected client.
     * The {@code indexName} field must be non-null and point to the name
     * of the index to check for existence or create.
     *
     * @param index index name
     * @throws IOException if the index status could not be checked or index could not be created
     */
    private void checkForOrCreateIndex(String index) throws IOException {
        Objects.requireNonNull(client);
        Objects.requireNonNull(index);

        // Create index if it does not useExternalMappings and if it does not already exist
        if (!useExternalMappings && !client.indexExists(index)) {
            client.createIndex(index, indexSetting);
            client.updateIndexSettings(index, MAX_RESULT_WINDOW);
            try {
                log.debug("Sleeping {} ms after {} index creation returned from actionGet()", createSleep, index);
                Thread.sleep(createSleep);
            } catch (final InterruptedException e) {
                throw new JanusGraphException("Interrupted while waiting for index to settle in", e);
            }
        }
        Preconditions.checkState(client.indexExists(index), "Could not create index: %s",index);
        client.addAlias(indexName, index);
    }


    /**
     * Configure ElasticSearchIndex's ES client. See{@link org.janusgraph.diskstorage.es.ElasticSearchSetup} for more
     * information.
     *
     * @param config a config passed to ElasticSearchIndex's constructor
     * @return a client object open and ready for use
     */
    private ElasticSearchSetup.Connection interfaceConfiguration(Configuration config) {
        final ElasticSearchSetup clientMode = ConfigOption.getEnumValue(config.get(INTERFACE), ElasticSearchSetup.class);

        try {
            return clientMode.connect(config);
        } catch (final IOException e) {
            throw new JanusGraphException(e);
        }
    }

    //BackendOperation reattempts a temporary failure by calling mutate again with the same map, so take out of it what
    //is known to have applied: every store whose bulk request returned, and in the bulk which failed every document
    //none of whose items failed - which leaves in the documents whose items failed and the documents of the chunks
    //the failure stopped from being sent. A failure which reports no item statuses - no response at all, or a status
    //for the bulk request as a whole - says nothing about what the bulk it interrupted applied, so that bulk is resent
    //whole. A resent document which had applied is written twice, which appends the values of its LIST cardinality
    //properties again, so what is taken out is exactly what a reattempt would otherwise duplicate
    @VisibleForTesting
    static void retainUnappliedDocuments(Map<String, Map<String, IndexMutation>> mutations, Set<String> appliedStores,
                                         Set<String> storesInBulk, Exception failure) {
        //A map the caller does not allow to change is left alone: when the applied stores cannot be taken out of it,
        //nothing inside it is narrowed either, and the whole mutation is resent
        if (!narrowQuietly("the stores whose bulk request returned", () -> mutations.keySet().removeAll(appliedStores))) {
            return;
        }
        final ElasticSearchBulkFailureException bulkFailure = findBulkFailure(failure);
        if (bulkFailure == null) {
            return;
        }
        final Map<String, Set<String>> documentsToResend = documentsToResend(bulkFailure);
        //Only narrow the bulk when the response names documents this mutation holds; anything else would leave the
        //reattempt with nothing to resend and the failure silently forgotten
        if (documentsToResend.isEmpty() || !namesPendingDocuments(documentsToResend, mutations)) {
            return;
        }
        for (final String store : storesInBulk) {
            final Map<String, IndexMutation> documents = mutations.get(store);
            if (documents == null) {
                continue;
            }
            narrowQuietly("the applied documents of store " + store, () -> {
                documents.keySet().retainAll(documentsToResend.getOrDefault(store, Collections.emptySet()));
                if (documents.isEmpty()) {
                    mutations.remove(store);
                }
            });
        }
    }

    //Each step takes out only content which is known to have applied and stands on its own, so a document map the
    //caller does not allow to change simply has that store resent whole, while the other stores are still narrowed.
    //Nothing which must be resent is ever lost, whichever steps go through
    private static boolean narrowQuietly(String what, Runnable narrowing) {
        try {
            narrowing.run();
            return true;
        } catch (UnsupportedOperationException e) {
            log.debug("Could not take {} out of the Elasticsearch mutation before its reattempt", what, e);
            return false;
        }
    }

    //The documents a failed bulk request leaves to resend: those whose items failed, and those of the chunks which
    //were never sent because an earlier chunk failed
    private static Map<String, Set<String>> documentsToResend(ElasticSearchBulkFailureException failure) {
        final Map<String, Set<String>> toResend = new HashMap<>();
        failure.getFailedDocumentsByStore().forEach((store, ids) ->
            toResend.computeIfAbsent(store, k -> new HashSet<>()).addAll(ids));
        failure.getUnsentDocumentsByStore().forEach((store, ids) ->
            toResend.computeIfAbsent(store, k -> new HashSet<>()).addAll(ids));
        return toResend;
    }

    private static boolean namesPendingDocuments(Map<String, Set<String>> documentsToResend,
                                                 Map<String, Map<String, IndexMutation>> mutations) {
        for (final Map.Entry<String, Set<String>> store : documentsToResend.entrySet()) {
            final Map<String, IndexMutation> documents = mutations.get(store.getKey());
            if (documents == null || !documents.keySet().containsAll(store.getValue())) {
                return false;
            }
        }
        return true;
    }

    private static ElasticSearchBulkFailureException findBulkFailure(Throwable failure) {
        for (final Throwable cause : TransientFailures.causalChain(failure)) {
            if (cause instanceof ElasticSearchBulkFailureException) {
                return (ElasticSearchBulkFailureException) cause;
            }
        }
        return null;
    }

    //With the element's complete document in hand, the document is updated by exactly one update, which carries the
    //complete document as its upsert, so a document which turns out to be missing is recreated whole in the same round
    //trip - and nothing is applied on top of it: Elasticsearch writes the upsert of an update whose document is
    //missing and skips that update's script. So every change of the document travels in one script, which either
    //applies to the existing document or is skipped as a whole; sent separately, a later part would apply to a snapshot
    //which already holds its outcome, and removing or adding one occurrence of a LIST value is not idempotent. Being
    //one item, the update is also applied or rejected as a whole: a bulk request split into chunks cannot separate the
    //changes of a document, and a reattempt of a failed document never replays a part of them which had applied.
    //An update the complete document would make too large to send goes without it, as the client decides
    private void addUpdatesCarryingTheCompleteDocument(List<ElasticSearchMutation> requests, String indexStoreName,
                                                       String storeName, String documentId, IndexMutation mutation,
                                                       KeyInformation.IndexRetriever information,
                                                       Map<String, Object> completeDocument, boolean withoutSortKey)
            throws BackendException {
        final KeyInformation.StoreRetriever storeRetriever = information.get(storeName);
        final List<Map<String, Object>> deletions = mutation.hasDeletions()
            ? getParameters(storeRetriever, written(mutation.getDeletions(), withoutSortKey), true)
            : Collections.emptyList();
        final List<IndexEntry> additions = written(mutation.getAdditions(), withoutSortKey);
        final List<Map<String, Object>> collectionAdditions = mutation.hasAdditions()
            ? getParameters(storeRetriever, additions, false, Cardinality.SINGLE) : Collections.emptyList();
        final Map<String, Object> singleValuedAdditions = mutation.hasAdditions()
            ? getAdditionDoc(information, storeName, additions) : Collections.emptyMap();
        if (deletions.isEmpty() && collectionAdditions.isEmpty() && singleValuedAdditions.isEmpty()) {
            return;
        }
        final ImmutableMap.Builder<String, Object> script = compat.prepareStoredScript(parameterizedMutationScriptId,
            ImmutableMap.of(MUTATION_SCRIPT_DELETIONS_KEY, deletions, MUTATION_SCRIPT_ADDITIONS_KEY, collectionAdditions,
                MUTATION_SCRIPT_DOC_KEY, singleValuedAdditions));
        requests.add(ElasticSearchMutation.createUpdateRequestWithCompleteDocument(indexStoreName, storeName,
            documentId, script, completeDocument, collectionAdditions.isEmpty() && singleValuedAdditions.isEmpty()));
        log.trace("Mutation script {} with deletions {}, collection additions {} and single valued additions {}",
            PARAMETERIZED_MUTATION_SCRIPT, deletions, collectionAdditions, singleValuedAdditions);
    }

    //The mapping of EDGE_SORT_KEY_FIELD: a keyword which is neither indexed nor has doc values. It is read back from
    //_source with each hit only, and cannot be searched
    private static final Map<String, Object> SORT_KEY_FIELD_MAPPING = ImmutableMap.of("properties",
        ImmutableMap.of(EDGE_SORT_KEY_FIELD, ImmutableMap.of(ES_TYPE_KEY, "keyword", "index", false, "doc_values", false)));

    private static boolean hasSortKeyField(Collection<IndexEntry> entries) {
        for (final IndexEntry entry : entries) {
            if (EDGE_SORT_KEY_FIELD.equals(entry.field)) return true;
        }
        return false;
    }

    //The entries a document of a store is written with: all of them, or all but EDGE_SORT_KEY_FIELD where the store's
    //mapping cannot hold it, see mapSortKeyField
    private static List<IndexEntry> written(List<IndexEntry> entries, boolean withoutSortKey) {
        if (!withoutSortKey || !hasSortKeyField(entries)) return entries;
        return entries.stream().filter(entry -> !EDGE_SORT_KEY_FIELD.equals(entry.field)).collect(Collectors.toList());
    }

    //Decides, on the first write of the store by this instance which finds out, whether its documents carry
    //EDGE_SORT_KEY_FIELD. Only edge stores can, and only when the option is enabled: the core describes the field for
    //the stores of edge indexes alone, see IndexInfoRetriever. Each store is decided once, whether or not the write
    //carries the field, so that no write looks through its entries for it
    private void prepareSortKeyField(String store, KeyInformation.StoreRetriever storeRetriever)
            throws BackendException {
        if (!storesEdgeSortKey || storesWithSortKeyField.contains(store) || storesWithoutSortKeyField.contains(store)
                || storeRetriever.get(EDGE_SORT_KEY_FIELD) == null) {
            return;
        }
        mapSortKeyField(store);
    }

    //Maps EDGE_SORT_KEY_FIELD in the store before the first document which carries it is written. Elasticsearch would
    //otherwise map it dynamically as a searchable text field, and an index created with an explicit mapping cannot
    //change the field's type later. Where the mapping cannot hold the field, which JanusGraph may not change, or
    //Elasticsearch doesn't map it, as for an instance whose user may not change mappings or an index at its limit of
    //fields, the store's documents are written without it rather than rejected: the field only spares reads, and a
    //hit without it is read as before. A failure which the instance reattempts is thrown instead, see unlessReattempted
    private void mapSortKeyField(String store) throws BackendException {
        final String indexStoreName = getIndexStoreName(store);
        IndexMapping mappings = null;
        //Why the mapping could not be read or changed, which is logged with the warning as its cause
        IOException failure = null;
        try {
            mappings = client.getMapping(indexStoreName, store);
        } catch (final IOException e) {
            failure = unlessReattempted(e);
        }
        final Object field = mappings == null || mappings.getProperties() == null
            ? null : mappings.getProperties().get(EDGE_SORT_KEY_FIELD);
        final String unusable;
        if (field != null) {
            unusable = holdsSortKey(field) ? null : "maps it as " + field;
        } else if (!useExternalMappings || allowMappingUpdate && mappings != null && mappings.isDynamic()) {
            try {
                client.createMapping(indexStoreName, store, SORT_KEY_FIELD_MAPPING);
                failure = null;
            } catch (final IOException e) {
                failure = unlessReattempted(e);
            }
            unusable = failure == null ? null : "could not be updated";
        } else if (mappings != null && !mappings.isDynamic() && !mappings.isStrict()) {
            //A mapping which ignores the fields it does not have keeps the field in _source, unmapped, which is
            //where a hit reads it from
            unusable = null;
        } else {
            unusable = mappings == null ? "is missing or could not be read"
                : "does not have it, and may not be updated";
        }
        if (unusable == null) {
            storesWithSortKeyField.add(store);
        } else if (storesWithoutSortKeyField.add(store)) {
            //Once for the store, also where several writes decide it at a time
            log.warn("The mapping of Elasticsearch index '{}' {} for the field '{}', which "
                    + "index.[X].store-edge-sort-key writes, so its edge documents are written without the field, and "
                    + "their edges read as before. Restart to have the mapping looked at again, after mapping the "
                    + "field as {\"type\":\"keyword\",\"index\":false,\"doc_values\":false} where JanusGraph may not",
                indexStoreName, unusable, EDGE_SORT_KEY_FIELD, failure);
        }
    }

    //The failure to read or to change the mapping for EDGE_SORT_KEY_FIELD, unless it is one which the instance
    //reattempts: that one is thrown as the failure of the write, which is reattempted with it and decides nothing
    //about the store. Any other failure is none of the write, which none of the store's documents needs the field for
    private IOException unlessReattempted(IOException failure) throws BackendException {
        final BackendException converted = convert(failure);
        if (converted instanceof TemporaryBackendException) {
            throw converted;
        }
        return failure;
    }

    //Whether a field mapped this way holds the encoded sort key, a hex string read back from _source
    private static boolean holdsSortKey(Object fieldMapping) {
        final Object type = fieldMapping instanceof Map ? ((Map<?, ?>) fieldMapping).get(ES_TYPE_KEY) : null;
        return "keyword".equals(type) || "text".equals(type);
    }

    //The complete indexed content of the element as an Elasticsearch document, when the transaction supplied it for
    //an update of an existing document and the element has anything indexed; null otherwise, which includes a complete
    //document supplied empty: there is nothing to recreate a missing document from, so the mutation goes as without one
    private Map<String, Object> completeDocument(IndexMutation mutation, KeyInformation.StoreRetriever storeRetriever,
                                                 boolean withoutSortKey) throws BackendException {
        if (mutation.isNew() || mutation.isDeleted() || !mutation.hasCompleteDocument()) {
            return null;
        }
        final List<IndexEntry> entries = mutation.getCompleteDocument();
        return entries.isEmpty() ? null : getNewDocument(written(entries, withoutSortKey), storeRetriever);
    }

    private BackendException convert(Exception esException) {
        return convert(esException, retryErrorCodes, retryTransportFailures);
    }

    //Only a TemporaryBackendException is reattempted by BackendOperation, so a transient failure classified as
    //permanent means the index mutation is dropped rather than reattempted
    @VisibleForTesting
    static BackendException convert(Exception esException, Set<Integer> retryErrorCodes,
                                    boolean retryTransportFailures) {
        final Throwable temporaryCause = findTemporaryCause(esException, retryErrorCodes, retryTransportFailures);
        if (temporaryCause instanceof InterruptedException) {
            //Throwing the InterruptedException cleared the interrupt status of the thread, and the exception itself
            //is consumed here, so restore the status. BackendOperation reattempts a temporary failure and relies on
            //the status to abort that wait, without which a cancelled operation keeps reattempting the mutation for
            //the whole write time budget
            Thread.currentThread().interrupt();
            return new TemporaryBackendException("Interrupted while waiting for response", esException);
        } else if (temporaryCause != null) {
            return new TemporaryBackendException("Temporary exception while executing index operation, classified as "
                + "transient by " + describe(temporaryCause), esException);
        } else {
            return new PermanentBackendException("Unknown exception while executing index operation", esException);
        }
    }

    //Names the signal the classification was taken from, so that an operator reading the log knows whether the
    //reattempt was decided by a status code, by the statuses of the failed bulk items, or by a transport failure
    private static String describe(Throwable temporaryCause) {
        if (temporaryCause instanceof ResponseException) {
            return "HTTP status "
                + ((ResponseException) temporaryCause).getResponse().getStatusLine().getStatusCode();
        }
        if (temporaryCause instanceof ElasticSearchBulkFailureException) {
            return "bulk item statuses "
                + ((ElasticSearchBulkFailureException) temporaryCause).getFailedItemStatusCodes();
        }
        return "transport failure " + temporaryCause.getClass().getSimpleName();
    }

    //Returns the first cause indicating that the operation may succeed if reattempted, or null if the failure is not
    //recognised as transient. The whole chain is inspected because the Elasticsearch client wraps the failure, and
    //wraps an interrupt during a client side retry wait in a RuntimeException
    private static Throwable findTemporaryCause(Throwable throwable, Set<Integer> retryErrorCodes,
                                                boolean retryTransportFailures) {
        for (Throwable cause : TransientFailures.causalChain(throwable)) {
            if (cause instanceof InterruptedException) {
                return cause;
            } else if (cause instanceof ResponseException) {
                final int statusCode = ((ResponseException) cause).getResponse().getStatusLine().getStatusCode();
                if (retryErrorCodes.contains(statusCode) && !TransientFailures.isSearchTimeout(cause)) {
                    return cause;
                }
            } else if (cause instanceof ElasticSearchBulkFailureException) {
                //A bulk request is only worth reattempting if every item which failed did so transiently
                final Set<Integer> statusCodes = ((ElasticSearchBulkFailureException) cause).getFailedItemStatusCodes();
                if (!statusCodes.isEmpty() && retryErrorCodes.containsAll(statusCodes)) {
                    return cause;
                }
            } else if (retryTransportFailures && TransientFailures.isTransportFailure(cause)) {
                return cause;
            }
        }
        return null;
    }

    //An empty list is meaningful here - it turns both levels of reattempt off, and both the option description and
    //the changelog document it as the way to restore the previous behavior - so the disallowEmpty verification which
    //ConfigOption installs by default cannot be used. Verify the shape of the value instead, because otherwise a
    //value which is not a status code leaves the constructor as a bare NumberFormatException naming neither the
    //option nor the offending entry. Public because RestClientSetup reads the same option for the client level
    public static boolean isStatusCodeList(String[] statusCodes) {
        if (statusCodes == null) {
            return false;
        }
        return nonBlank(statusCodes).allMatch(ElasticSearchIndex::isStatusCode);
    }

    //A value outside the range an HTTP status code can take never matches a response, so accepting it would leave
    //the classification it was meant to enable switched off with nothing said about it
    private static boolean isStatusCode(String statusCode) {
        try {
            final int parsed = Integer.parseInt(statusCode);
            return parsed >= MIN_HTTP_STATUS_CODE && parsed <= MAX_HTTP_STATUS_CODE;
        } catch (NumberFormatException notAStatusCode) {
            return false;
        }
    }

    //Immutable, because the parsed set is held for the lifetime of the index and read from every classification
    public static Set<Integer> parseStatusCodes(String[] statusCodes) {
        return nonBlank(statusCodes).map(Integer::parseInt).collect(ImmutableSet.toImmutableSet());
    }

    //A trailing separator, or a separator surrounded by spaces, is a plausible way to write the list and says
    //nothing about the codes which were intended
    private static Stream<String> nonBlank(String[] statusCodes) {
        return Arrays.stream(statusCodes).map(String::trim).filter(statusCode -> !statusCode.isEmpty());
    }

    private static String getDualMappingName(String key) {
        return key + STRING_MAPPING_SUFFIX;
    }

    private String generateScriptId(String uniqueScriptSuffix){
        return indexName + SCRIPT_ID_SEPARATOR + uniqueScriptSuffix;
    }

    private String generateIndexStoreName(String store){
        return indexName + INDEX_NAME_SEPARATOR + store.toLowerCase(Locale.ROOT);
    }

    private String getIndexStoreName(String store) {

        if(indexStoreNameCacheEnabled){
            return indexStoreNamesCache.computeIfAbsent(store, generateIndexStoreNameFunction);
        }

        return generateIndexStoreName(store);
    }

    @Override
    public void register(String store, String key, KeyInformation information,
                         BaseTransaction tx) throws BackendException {
        final Class<?> dataType = information.getDataType();
        final Mapping map = Mapping.getMapping(information);
        Preconditions.checkArgument(map==Mapping.DEFAULT || AttributeUtils.isString(dataType) ||
            AttributeUtils.isGeo(dataType) && (map==Mapping.BKD || map==Mapping.PREFIX_TREE),
                "Specified illegal mapping [%s] for data type [%s]",map,dataType);
        if(map==Mapping.PREFIX_TREE && !supportsGeoShapePrefixTree){
            String error = "PREFIX_TREE geo_shape indexing strategy was removed in ElasticSearch 8. " +
                "Please, select BKD strategy for geo_shape index. Key ["+key+"].";
            log.error(error);
            throw new IllegalArgumentException(error);
        }
        final String indexStoreName = getIndexStoreName(store);
        if (useExternalMappings) {
            try {
                //We check if the externalMapping have the property 'key'
                final IndexMapping mappings = client.getMapping(indexStoreName, store);
                if (mappings == null || (!mappings.isDynamic() && !mappings.getProperties().containsKey(key))) {
                    //Error if it is not dynamic and have not the property 'key'
                    throw new PermanentBackendException("The external mapping for index '"+ indexStoreName + "' and type '" + store + "' do not have property '" + key + "'");
                } else if (allowMappingUpdate && mappings.isDynamic()) {
                    //If it is dynamic, we push the unknown property 'key'
                    this.pushMapping(store, key, information);
                }
            } catch (final IOException e) {
                throw new PermanentBackendException(e);
            }
        } else {
            try {
                checkForOrCreateIndex(indexStoreName);
            } catch (final IOException e) {
                throw new PermanentBackendException(e);
            }
            this.pushMapping(store, key, information);
        }
    }

    /**
     * Push mapping to ElasticSearch
     * @param store the type in the index
     * @param key the name of the property in the index
     * @param information information of the key
     */
    private void pushMapping(String store, String key,
                             KeyInformation information) throws AssertionError, BackendException {
        final Class<?> dataType = information.getDataType();
        Mapping map = Mapping.getMapping(information);
        final Map<String,Object> properties = new HashMap<>();
        if (AttributeUtils.isString(dataType)) {
            if (map==Mapping.DEFAULT) map=Mapping.TEXT;
            log.debug("Registering string type for {} with mapping {}", key, map);
            final String stringAnalyzer
                    = ParameterType.STRING_ANALYZER.findParameter(information.getParameters(), null);
            final String textAnalyzer = ParameterType.TEXT_ANALYZER.findParameter(information.getParameters(), null);
            // use keyword type for string mappings unless custom string analyzer is provided
            final Map<String,Object> stringMapping
                    = stringAnalyzer == null ? compat.createKeywordMapping() : compat.createTextMapping(stringAnalyzer);
            switch (map) {
                case STRING:
                    properties.put(key, stringMapping);
                    break;
                case TEXT:
                    properties.put(key, compat.createTextMapping(textAnalyzer));
                    break;
                case TEXTSTRING:
                    properties.put(key, compat.createTextMapping(textAnalyzer));
                    properties.put(getDualMappingName(key), stringMapping);
                    break;
                default: throw new AssertionError("Unexpected mapping: "+map);
            }
        } else if (dataType == Float.class) {
            log.debug("Registering float type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "float"));
        } else if (dataType == Double.class) {
            log.debug("Registering double type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "double"));
        } else if (dataType == Byte.class) {
            log.debug("Registering byte type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "byte"));
        } else if (dataType == Short.class) {
            log.debug("Registering short type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "short"));
        } else if (dataType == Integer.class) {
            log.debug("Registering integer type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "integer"));
        } else if (dataType == Long.class) {
            log.debug("Registering long type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "long"));
        } else if (dataType == Boolean.class) {
            log.debug("Registering boolean type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "boolean"));
        } else if (dataType == Geoshape.class) {
            switch (map) {
                case BKD:
                    properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "geo_shape"));
                    break;
                case PREFIX_TREE:
                    final int maxLevels = ParameterType.INDEX_GEO_MAX_LEVELS.findParameter(information.getParameters(),
                            DEFAULT_GEO_MAX_LEVELS);
                    final double distErrorPct
                            = ParameterType.INDEX_GEO_DIST_ERROR_PCT.findParameter(information.getParameters(),
                                                                                   DEFAULT_GEO_DIST_ERROR_PCT);
                    log.debug("Registering geo_shape type for {} with tree_levels={} and distance_error_pct={}", key,
                            maxLevels, distErrorPct);
                    properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "geo_shape",
                        "tree", "quadtree",
                        "tree_levels", maxLevels,
                        "distance_error_pct", distErrorPct));
                    break;
                default:
                    log.debug("Registering geo_point type for {}", key);
                    properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "geo_point"));
            }
        } else if (dataType == Date.class || dataType == Instant.class) {
            log.debug("Registering date type for {}", key);
            properties.put(key, ImmutableMap.of(ES_TYPE_KEY, "date"));
        } else if (dataType == UUID.class) {
            log.debug("Registering uuid type for {}", key);
            properties.put(key, compat.createKeywordMapping());
        }

        if (useAllField) {
            // add custom all field mapping if it doesn't exist
            properties.put(ElasticSearchConstants.CUSTOM_ALL_FIELD, compat.createTextMapping(null));

            // add copy_to for custom all field mapping
            if (properties.containsKey(key) && dataType != Geoshape.class) {
                final Map<String, Object> mapping = new HashMap<>(((Map<String, Object>) properties.get(key)));
                mapping.put("copy_to", ElasticSearchConstants.CUSTOM_ALL_FIELD);
                properties.put(key, mapping);
            }
        }

        final List<Parameter> customParameters = ParameterType.getCustomParameters(information.getParameters());

        if (properties.containsKey(key) && !customParameters.isEmpty()) {
            final Map<String, Object> mapping = new HashMap<>(((Map<String, Object>) properties.get(key)));
            customParameters.forEach(p -> mapping.put(p.key(), p.value()));
            properties.put(key, mapping);
        }

        final Map<String,Object> mapping = ImmutableMap.of("properties", properties);

        try {
            client.createMapping(getIndexStoreName(store), store, mapping);
        } catch (final Exception e) {
            throw convert(e);
        }
    }

    private static Mapping getStringMapping(KeyInformation information) {
        assert AttributeUtils.isString(information.getDataType());
        Mapping map = Mapping.getMapping(information);
        if (map==Mapping.DEFAULT) map = Mapping.TEXT;
        return map;
    }

    private static boolean hasDualStringMapping(KeyInformation information) {
        return AttributeUtils.isString(information.getDataType()) && getStringMapping(information)==Mapping.TEXTSTRING;
    }

    public Map<String, Object> getNewDocument(final List<IndexEntry> additions,
                                              KeyInformation.StoreRetriever information) throws BackendException {
        // JSON writes duplicate fields one after another, which forces us
        // at this stage to make de-duplication on the IndexEntry list. We don't want to pay the
        // price map storage on the Mutation level because none of other backends need that.

        final Multimap<String, IndexEntry> unique = LinkedListMultimap.create();
        for (final IndexEntry e : additions) {
            unique.put(e.field, e);
        }

        final Map<String, Object> doc = new HashMap<>();
        for (final Map.Entry<String, Collection<IndexEntry>> add : unique.asMap().entrySet()) {
            final KeyInformation keyInformation = information.get(add.getKey());
            final Object value;
            switch (keyInformation.getCardinality()) {
                case SINGLE:
                    value = convertToEsType(Iterators.getLast(add.getValue().iterator()).value,
                            Mapping.getMapping(keyInformation));
                    break;
                case SET:
                case LIST:
                    value = add.getValue().stream()
                        .map(v -> convertToEsType(v.value, Mapping.getMapping(keyInformation)))
                        .filter(v -> {
                            Preconditions.checkArgument(!(v instanceof byte[]),
                                "Collections not supported for %s", add.getKey());
                            return true;
                        }).toArray();
                    break;
                default:
                    value = null;
                    break;
            }

            doc.put(add.getKey(), value);
            if (hasDualStringMapping(information.get(add.getKey())) && keyInformation.getDataType() == String.class) {
                doc.put(getDualMappingName(add.getKey()), value);
            }


        }

        return doc;
    }

    private Object convertToEsType(Object value, Mapping mapping) {
        if (value instanceof Number) {
            if (AttributeUtils.isWholeNumber((Number) value)) {
                return ((Number) value).longValue();
            } else { //double or float
                return ((Number) value).doubleValue();
            }
        } else if (AttributeUtils.isString(value)) {
            return value;
        } else if (value instanceof Geoshape) {
            return convertGeoshape((Geoshape) value, mapping);
        } else if (value instanceof Date) {
            return value;
        } else if (value instanceof  Instant) {
            return Date.from((Instant) value);
        } else if (value instanceof Boolean) {
            return value;
        } else if (value instanceof UUID) {
            return value.toString();
        } else throw new IllegalArgumentException("Unsupported type: " + value.getClass() + " (value: " + value + ")");
    }

    @SuppressWarnings("unchecked")
    private Object convertGeoshape(Geoshape geoshape, Mapping mapping) {
        if (geoshape.getType() == Geoshape.Type.POINT && Mapping.BKD != mapping && Mapping.PREFIX_TREE != mapping) {
            final Geoshape.Point p = geoshape.getPoint();
            return new double[]{p.getLongitude(), p.getLatitude()};
        } else if (geoshape.getType() == Geoshape.Type.BOX) {
            final Rectangle box = geoshape.getShape().getBoundingBox();
            final Map<String,Object> map = new HashMap<>();
            map.put("type", "envelope");
            map.put("coordinates", new double[][] {{box.getMinX(),box.getMaxY()},{box.getMaxX(),box.getMinY()}});
            return map;
        } else if (geoshape.getType() == Geoshape.Type.CIRCLE) {
            try {
                if(Mapping.BKD.equals(mapping)){
                    geoshape = bdbCircleProcessor.process(geoshape);
                    if (geoshape.getType() != Geoshape.Type.CIRCLE){
                        return convertGeoshape(geoshape, mapping);
                    }
                }
                Map<String,Object> map = geoshape.toMap();
                map.put("radius", map.get("radius") + ((Map<String, String>) map.remove("properties")).get("radius_units"));
                return map;
            } catch (final IOException e) {
                throw new IllegalArgumentException("Invalid geoshape: " + geoshape, e);
            }
        } else {
            try {
                return geoshape.toMap();
            } catch (final IOException e) {
                throw new IllegalArgumentException("Invalid geoshape: " + geoshape, e);
            }
        }
    }

    @Override
    public void mutate(Map<String, Map<String, IndexMutation>> mutations, KeyInformation.IndexRetriever information,
                       BaseTransaction tx) throws BackendException {
        final List<ElasticSearchMutation> requests = new ArrayList<>();
        //Which stores were sent in a bulk request which returned, and which are in the one in flight, so that a
        //reattempt after a temporary failure resends only what is not known to have applied
        final Set<String> appliedStores = new HashSet<>();
        final Set<String> storesInBulk = new HashSet<>();
        final Set<String> pooledStores = new HashSet<>();
        try {
            for (final Map.Entry<String, Map<String, IndexMutation>> stores : mutations.entrySet()) {
                final List<ElasticSearchMutation> requestByStore = new ArrayList<>();
                final String storeName = stores.getKey();
                final String indexStoreName = getIndexStoreName(storeName);
                prepareSortKeyField(storeName, information.get(storeName));
                final boolean withoutSortKey = storesWithoutSortKeyField.contains(storeName);
                for (final Map.Entry<String, IndexMutation> entry : stores.getValue().entrySet()) {
                    final String documentId = entry.getKey();
                    final IndexMutation mutation = entry.getValue();
                    assert mutation.isConsolidated();
                    Preconditions.checkArgument(!(mutation.isNew() && mutation.isDeleted()));
                    Preconditions.checkArgument(!mutation.isNew() || !mutation.hasDeletions());
                    Preconditions.checkArgument(!mutation.isDeleted() || !mutation.hasAdditions());
                    //The complete indexed content of the element, when the transaction supplied it, is the upsert of
                    //every update sent for the document: a document which turns out to be missing is recreated whole
                    //in the same round trip, rather than from the touched fields alone or not at all
                    final Map<String, Object> completeDocument = completeDocument(mutation, information.get(storeName),
                        withoutSortKey);
                    if (mutation.hasDeletions() && mutation.isDeleted()) {
                        log.trace("Deleting entire document {}", documentId);
                        requestByStore.add(ElasticSearchMutation.createDeleteRequest(indexStoreName, storeName,
                                documentId));
                    } else if (completeDocument != null) {
                        addUpdatesCarryingTheCompleteDocument(requestByStore, indexStoreName, storeName, documentId,
                            mutation, information, completeDocument, withoutSortKey);
                    } else {
                        final List<IndexEntry> additions = written(mutation.getAdditions(), withoutSortKey);
                        //Deletions first. Without the sort key, a mutation may have none left to send
                        final List<Map<String, Object>> deletions = mutation.hasDeletions()
                            ? getParameters(information.get(storeName),
                                written(mutation.getDeletions(), withoutSortKey), true)
                            : Collections.emptyList();
                        if (!deletions.isEmpty()) {
                            Map doc = compat.prepareStoredScript(parameterizedDeletionScriptId, deletions).build();
                            log.trace("Deletion script {} with params {}", PARAMETERIZED_DELETION_SCRIPT, deletions);
                            requestByStore.add(ElasticSearchMutation.createFieldDeletionRequest(indexStoreName,
                                storeName, documentId, doc));
                        }
                        if (!additions.isEmpty()) {
                            if (mutation.isNew()) { //Index
                                log.trace("Adding entire document {}", documentId);
                                final Map<String, Object> source = getNewDocument(additions,
                                        information.get(storeName));
                                requestByStore.add(ElasticSearchMutation.createIndexRequest(indexStoreName, storeName,
                                        documentId, source));
                            } else {
                                final Map upsert;
                                if (!mutation.hasDeletions()) {
                                    upsert = getNewDocument(additions, information.get(storeName));
                                } else {
                                    upsert = null;
                                }

                                List<Map<String, Object>> params = getParameters(information.get(storeName),
                                        additions, false, Cardinality.SINGLE);
                                if (!params.isEmpty()) {
                                    ImmutableMap.Builder builder = compat.prepareStoredScript(parameterizedAdditionScriptId, params);
                                    requestByStore.add(ElasticSearchMutation.createUpdateRequest(indexStoreName, storeName,
                                            documentId, builder, upsert));
                                    log.trace("Adding script {} with params {}", PARAMETERIZED_ADDITION_SCRIPT, params);
                                }

                                final Map<String, Object> doc = getAdditionDoc(information, storeName, additions);
                                if (!doc.isEmpty()) {
                                    final ImmutableMap.Builder builder = ImmutableMap.builder().put(ES_DOC_KEY, doc);
                                    requestByStore.add(ElasticSearchMutation.createUpdateRequest(indexStoreName, storeName,
                                            documentId, builder, upsert));
                                    log.trace("Adding update {}", doc);
                                }
                            }
                        }
                    }
                }
                if (!requestByStore.isEmpty() && ingestPipelines.containsKey(storeName)) {
                    storesInBulk.clear();
                    storesInBulk.add(storeName);
                    client.bulkRequest(requestByStore, String.valueOf(ingestPipelines.get(storeName)));
                    appliedStores.add(storeName);
                } else if (!requestByStore.isEmpty()) {
                    requests.addAll(requestByStore);
                    pooledStores.add(storeName);
                } else {
                    appliedStores.add(storeName);
                }
            }
            if (!requests.isEmpty()) {
                storesInBulk.clear();
                storesInBulk.addAll(pooledStores);
                client.bulkRequest(requests, null);
            }
        } catch (final Exception e) {
            final BackendException converted = convert(e);
            //Reserve the error level for a mutation which is about to be dropped: a temporary failure is reattempted
            //by BackendOperation, and is only lost if the write time budget runs out, which commit reports itself
            if (converted instanceof TemporaryBackendException) {
                retainUnappliedDocuments(mutations, appliedStores, storesInBulk, e);
                log.warn("Transient failure while executing bulk Elasticsearch mutation", e);
            } else {
                log.error("Failed to execute bulk Elasticsearch mutation", e);
            }
            throw converted;
        }
    }

    private List<Map<String, Object>> getParameters(KeyInformation.StoreRetriever storeRetriever,
                                                    List<IndexEntry> entries,
                                                    boolean deletion,
                                                    Cardinality... cardinalitiesToSkip) {
        Set<Cardinality> cardinalityToSkipSet = Sets.newHashSet(cardinalitiesToSkip);
        List<Map<String, Object>> result = new ArrayList<>();
        for (IndexEntry entry : entries) {
            KeyInformation info = storeRetriever.get(entry.field);
            if (cardinalityToSkipSet.contains(info.getCardinality())) {
                continue;
            }
            Object jsValue = deletion && info.getCardinality() == Cardinality.SINGLE ?
                "" : convertToEsType(entry.value, Mapping.getMapping(info));
            result.add(ImmutableMap.of("name", entry.field,
                    "value", jsValue,
                    "cardinality", info.getCardinality().name()));
            if (hasDualStringMapping(info)) {
                result.add(ImmutableMap.of("name", getDualMappingName(entry.field),
                        "value", jsValue,
                        "cardinality", info.getCardinality().name()));
            }
        }
        return result;
    }

    private Map<String,Object> getAdditionDoc(KeyInformation.IndexRetriever information,
                                              String store, List<IndexEntry> additions)
            throws PermanentBackendException {
        final Map<String,Object> doc = new HashMap<>();
        for (final IndexEntry e : additions) {
            final KeyInformation keyInformation = information.get(store).get(e.field);
            if (keyInformation.getCardinality() == Cardinality.SINGLE) {
                doc.put(e.field, convertToEsType(e.value, Mapping.getMapping(keyInformation)));
                if (hasDualStringMapping(keyInformation)) {
                    doc.put(getDualMappingName(e.field), convertToEsType(e.value, Mapping.getMapping(keyInformation)));
                }
            }
        }

        return doc;
    }

    @Override
    public void restore(Map<String,Map<String, List<IndexEntry>>> documents, KeyInformation.IndexRetriever information,
                        BaseTransaction tx) throws BackendException {
        final List<ElasticSearchMutation> requests = new ArrayList<>();
        try {
            for (final Map.Entry<String, Map<String, List<IndexEntry>>> stores : documents.entrySet()) {
                final List<ElasticSearchMutation> requestByStore = new ArrayList<>();
                final String store = stores.getKey();
                final String indexStoreName = getIndexStoreName(store);
                prepareSortKeyField(store, information.get(store));
                final boolean withoutSortKey = storesWithoutSortKeyField.contains(store);
                for (final Map.Entry<String, List<IndexEntry>> entry : stores.getValue().entrySet()) {
                    final String docID = entry.getKey();
                    final List<IndexEntry> content = entry.getValue();
                    if (content == null || content.size() == 0) {
                        // delete
                        if (log.isTraceEnabled())
                            log.trace("Deleting entire document {}", docID);

                        requestByStore.add(ElasticSearchMutation.createDeleteRequest(indexStoreName, store, docID));
                    } else {
                        // Add
                        if (log.isTraceEnabled())
                            log.trace("Adding entire document {}", docID);
                        final Map<String, Object> source = getNewDocument(written(content, withoutSortKey),
                            information.get(store));
                        requestByStore.add(ElasticSearchMutation.createIndexRequest(indexStoreName, store, docID,
                                source));
                    }
                }
                if (!requestByStore.isEmpty() && ingestPipelines.containsKey(store)) {
                    client.bulkRequest(requestByStore, String.valueOf(ingestPipelines.get(store)));
                } else if (!requestByStore.isEmpty()) {
                    requests.addAll(requestByStore);
                }
            }
            if (!requests.isEmpty())
                client.bulkRequest(requests, null);
        } catch (final Exception e) {
            throw convert(e);
        }
    }

    //A decimal comparison finds what it finds in memory, as Cmp.test has it. Elasticsearch holds finite values only, as
    //it rejects a document with an infinity or NaN, and some versions fail a query with one, or read a range up to NaN
    //as one which reaches every value. Every finite value compares with an infinity or NaN as 0.0 does, a value of a
    //Float key too, as Cmp compares numbers by their doubleValue and no finite value equals such a bound: a comparison
    //with one finds every value or none
    private Map<String, Object> getRelationFromCmp(final Cmp cmp, String key, final Object value) {
        if (value instanceof Number && !Double.isFinite(((Number) value).doubleValue())) {
            return cmp.test(0.0, value) ? compat.exists(key) : compat.matchNone();
        }
        switch (cmp) {
            case EQUAL:
                return compat.term(key, value);
            case NOT_EQUAL:
                return compat.boolMust(ImmutableList.of(compat.exists(key), compat.boolMustNot(compat.term(key, value))));
            case LESS_THAN:
                return compat.lt(key, lowerZero(value));
            case LESS_THAN_EQUAL:
                return compat.lte(key, upperZero(value));
            case GREATER_THAN:
                return compat.gt(key, upperZero(value));
            case GREATER_THAN_EQUAL:
                return compat.gte(key, lowerZero(value));
            default:
                throw new IllegalArgumentException("Unexpected relation: " + cmp);
        }
    }

    //Elasticsearch orders -0.0 below 0.0, while a comparison, as AttributeUtils.compare, holds them equal, and only
    //equality, as Double.equals, tells them apart. A comparison's decimal bound at either zero spans both: an inclusive
    //bound moves to the zero on its far side and a strict one to the zero on its near side, beyond which
    //Elasticsearch's neighbour skips both
    private static Object lowerZero(Object bound) {
        return isDecimalZero(bound) ? -0.0 : bound;
    }

    private static Object upperZero(Object bound) {
        return isDecimalZero(bound) ? 0.0 : bound;
    }

    private static boolean isDecimalZero(Object value) {
        return (value instanceof Double || value instanceof Float) && ((Number) value).doubleValue() == 0.0;
    }

    public Map<String,Object> getFilter(Condition<?> condition, KeyInformation.StoreRetriever information) {
        if (condition instanceof PredicateCondition) {
            final PredicateCondition<String, ?> atom = (PredicateCondition) condition;
            Object value = atom.getValue();
            final String key = atom.getKey();
            final JanusGraphPredicate predicate = atom.getPredicate();
            if (value == null && predicate == Cmp.NOT_EQUAL) {
                return compat.exists(key);
            } else if (value instanceof Number) {
                Preconditions.checkArgument(predicate instanceof Cmp,
                        "Relation not supported on numeric types: %s", predicate);
                return getRelationFromCmp((Cmp) predicate, key, value);
            } else if (value instanceof String) {

                final Mapping mapping = getStringMapping(information.get(key));
                final String fieldName;
                if (mapping==Mapping.TEXT && !(Text.HAS_CONTAINS.contains(predicate) || predicate instanceof Cmp))
                    throw new IllegalArgumentException("Text mapped string values only support CONTAINS and Compare queries and not: " + predicate);
                if (mapping==Mapping.STRING && Text.HAS_CONTAINS.contains(predicate))
                    throw new IllegalArgumentException("String mapped string values do not support CONTAINS queries: " + predicate);
                //A TEXTSTRING key holds the string whole in its dual field, which it is sorted by, and its words in its
                //text field: the predicates on words, as CONTAINS is, read the text field, and the others the string
                if (mapping==Mapping.TEXTSTRING && !Text.HAS_CONTAINS.contains(predicate)) {
                    fieldName = getDualMappingName(key);
                } else {
                    fieldName = key;
                }

                if (predicate == Text.CONTAINS || predicate == Cmp.EQUAL) {
                    return compat.match(fieldName, value);
                } else if (predicate == Text.NOT_CONTAINS) {
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName),
                        compat.boolMustNot(compat.match(fieldName, value))));
                } else if (predicate == Text.CONTAINS_PHRASE) {
                    return compat.matchPhrase(fieldName, value);
                } else if (predicate == Text.NOT_CONTAINS_PHRASE) {
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName),
                        compat.boolMustNot(compat.matchPhrase(fieldName, value))));
                } else if (predicate == Text.CONTAINS_PREFIX) {
                    if (!ParameterType.TEXT_ANALYZER.hasParameter(information.get(key).getParameters()))
                        value = lowerCaseCodePoints((String) value);
                    return compat.prefix(fieldName, value);
                } else if (predicate == Text.NOT_CONTAINS_PREFIX) {
                    if (!ParameterType.TEXT_ANALYZER.hasParameter(information.get(key).getParameters()))
                        value = lowerCaseCodePoints((String) value);
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName),
                        compat.boolMustNot(compat.prefix(fieldName, value))));
                } else if (predicate == Text.CONTAINS_REGEX) {
                    if (!ParameterType.TEXT_ANALYZER.hasParameter(information.get(key).getParameters()))
                        value = lowerCaseCodePoints((String) value);
                    return compat.regexp(fieldName, value);
                } else if (predicate == Text.NOT_CONTAINS_REGEX) {
                    if (!ParameterType.TEXT_ANALYZER.hasParameter(information.get(key).getParameters()))
                        value = lowerCaseCodePoints((String) value);
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName),
                        compat.boolMustNot(compat.regexp(fieldName, value))));
                } else if (predicate == Text.PREFIX) {
                    return compat.prefix(fieldName, value);
                } else if (predicate == Text.NOT_PREFIX) {
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName),
                        compat.boolMustNot(compat.prefix(fieldName, value))));
                } else if (predicate == Text.REGEX) {
                    return compat.regexp(fieldName, value);
                } else if (predicate == Text.NOT_REGEX) {
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName),
                        compat.boolMustNot(compat.regexp(fieldName, value))));
                } else if (predicate == Cmp.NOT_EQUAL) {
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName), compat.boolMustNot(compat.match(fieldName, value))));
                } else if (predicate == Text.FUZZY || predicate == Text.CONTAINS_FUZZY) {
                    return compat.fuzzyMatch(fieldName, value);
                } else if (predicate == Text.NOT_FUZZY || predicate == Text.NOT_CONTAINS_FUZZY) {
                    return compat.boolMust(ImmutableList.of(compat.exists(fieldName),
                        compat.boolMustNot(compat.fuzzyMatch(fieldName, value))));
                } else if (predicate == Cmp.LESS_THAN) {
                    return compat.lt(fieldName, value);
                } else if (predicate == Cmp.LESS_THAN_EQUAL) {
                    return compat.lte(fieldName, value);
                } else if (predicate == Cmp.GREATER_THAN) {
                    return compat.gt(fieldName, value);
                } else if (predicate == Cmp.GREATER_THAN_EQUAL) {
                    return compat.gte(fieldName, value);
                } else
                    throw new IllegalArgumentException("Predicate is not supported for string value: " + predicate);
            } else if (value instanceof Geoshape && Mapping.getMapping(information.get(key)) == Mapping.DEFAULT) {
                // geopoint
                final Geoshape shape = (Geoshape) value;
                Preconditions.checkArgument(predicate instanceof Geo && predicate != Geo.CONTAINS,
                        "Relation not supported on geopoint types: %s", predicate);

                final Map<String,Object> query;
                switch (shape.getType()) {
                    case CIRCLE:
                        final Geoshape.Point center = shape.getPoint();
                        query = compat.geoDistance(key, center.getLatitude(), center.getLongitude(), shape.getRadius());
                        break;
                    case BOX:
                        final Geoshape.Point southwest = shape.getPoint(0);
                        final Geoshape.Point northeast = shape.getPoint(1);
                        query = compat.geoBoundingBox(key, southwest.getLatitude(), southwest.getLongitude(),
                            northeast.getLatitude(), northeast.getLongitude());
                        break;
                    case POLYGON:
                        final List<List<Double>> points = IntStream.range(0, shape.size())
                            .mapToObj(i -> ImmutableList.of(shape.getPoint(i).getLongitude(),
                                shape.getPoint(i).getLatitude()))
                            .collect(Collectors.toList());
                        query = compat.geoPolygon(key, points);
                        break;
                    default:
                        throw new IllegalArgumentException("Unsupported or invalid search shape type for geopoint: "
                            + shape.getType());
                }

                return predicate == Geo.DISJOINT ?  compat.boolMustNot(query) : query;
            } else if (value instanceof Geoshape) {
                Preconditions.checkArgument(predicate instanceof Geo,
                        "Relation not supported on geoshape types: %s", predicate);
                final Geoshape shape = (Geoshape) value;
                final Map<String,Object> geo;
                switch (shape.getType()) {
                    case CIRCLE:
                        final Geoshape.Point center = shape.getPoint();
                        geo = ImmutableMap.of(ES_TYPE_KEY, "circle",
                            ES_GEO_COORDS_KEY, ImmutableList.of(center.getLongitude(), center.getLatitude()),
                            "radius", shape.getRadius() + "km");
                        break;
                    case BOX:
                        final Geoshape.Point southwest = shape.getPoint(0);
                        final Geoshape.Point northeast = shape.getPoint(1);
                        geo = ImmutableMap.of(ES_TYPE_KEY, "envelope",
                            ES_GEO_COORDS_KEY,
                            ImmutableList.of(
                                ImmutableList.of(southwest.getLongitude(), northeast.getLatitude()),
                                ImmutableList.of(northeast.getLongitude(), southwest.getLatitude())));
                        break;
                    case LINE:
                        final List lineCoords = IntStream.range(0, shape.size())
                            .mapToObj(i -> ImmutableList.of(shape.getPoint(i).getLongitude(),
                                    shape.getPoint(i).getLatitude()))
                            .collect(Collectors.toList());
                        geo = ImmutableMap.of(ES_TYPE_KEY, "linestring", ES_GEO_COORDS_KEY, lineCoords);
                        break;
                    case POLYGON:
                        final List polyCoords = IntStream.range(0, shape.size())
                            .mapToObj(i -> ImmutableList.of(shape.getPoint(i).getLongitude(),
                                    shape.getPoint(i).getLatitude()))
                            .collect(Collectors.toList());
                        geo = ImmutableMap.of(ES_TYPE_KEY, "polygon", ES_GEO_COORDS_KEY,
                                ImmutableList.of(polyCoords));
                        break;
                    case POINT:
                        geo = ImmutableMap.of(ES_TYPE_KEY, "point",
                            ES_GEO_COORDS_KEY, ImmutableList.of(shape.getPoint().getLongitude(),
                                    shape.getPoint().getLatitude()));
                        break;
                    default:
                        throw new IllegalArgumentException("Unsupported or invalid search shape type: "
                                + shape.getType());
                }

                return compat.geoShape(key, geo, (Geo) predicate);
            } else if (value instanceof Date || value instanceof Instant) {
                Preconditions.checkArgument(predicate instanceof Cmp,
                        "Relation not supported on date types: %s", predicate);

                if (value instanceof Instant) {
                    value = Date.from((Instant) value);
                }
                return getRelationFromCmp((Cmp) predicate, key, value);
            } else if (value instanceof Boolean) {
                final Cmp numRel = (Cmp) predicate;
                switch (numRel) {
                    case EQUAL:
                        return compat.term(key, value);
                    case NOT_EQUAL:
                        return compat.boolMust(ImmutableList.of(compat.exists(key), compat.boolMustNot(compat.term(key, value))));
                    default:
                        throw new IllegalArgumentException("Boolean types only support EQUAL or NOT_EQUAL");
                }
            } else if (value instanceof UUID) {
                if (predicate == Cmp.EQUAL) {
                    return compat.term(key, value);
                } else if (predicate == Cmp.NOT_EQUAL) {
                    return compat.boolMust(ImmutableList.of(compat.exists(key), compat.boolMustNot(compat.term(key, value))));
                } else {
                    throw new IllegalArgumentException("Only equal or not equal is supported for UUIDs: "
                            + predicate);
                }
            } else throw new IllegalArgumentException("Unsupported type: " + value);
        } else if (condition instanceof Not) {
            return compat.boolMustNot(getFilter(((Not) condition).getChild(),information));
        } else if (condition instanceof And) {
            final List queries = IterablesUtil.stream(condition.getChildren())
                .map(c -> getFilter(c,information)).collect(Collectors.toList());
            return compat.boolMust(queries);
        } else if (condition instanceof Or) {
            final List queries = IterablesUtil.stream(condition.getChildren())
                .map(c -> getFilter(c,information)).collect(Collectors.toList());
            return compat.boolShould(queries);
        } else throw new IllegalArgumentException("Invalid condition: " + condition);
    }

    @Override
    public Stream<String> query(IndexQuery query, KeyInformation.IndexRetriever informations,
                                BaseTransaction tx) throws BackendException {
        return search(query, informations, false).map(RawQuery.Result::getResult);
    }

    @Override
    public Stream<IndexHit> queryHits(IndexQuery query, KeyInformation.IndexRetriever informations,
                                      BaseTransaction tx, boolean withSortKey) throws BackendException {
        return search(query, informations, withSortKey).map(r -> hit(r));
    }

    //The hit of a search result, with the sort key of the document if it carries one
    private static IndexHit hit(RawQuery.Result<String> result) {
        return new IndexHit(result.getResult(),
            result instanceof RestSearchResponse.SortKeyedResult ? ((RestSearchResponse.SortKeyedResult) result).getSortKey() : null);
    }

    //Requests EDGE_SORT_KEY_FIELD from the _source of each hit, or no _source at all, as for a store whose documents
    //are written without the field
    private void requestSource(ElasticSearchRequest sr, String store, boolean withSortKey) {
        if (withSortKey && !storesWithoutSortKeyField.contains(store)) {
            sr.setFields(Collections.singletonList(EDGE_SORT_KEY_FIELD));
        } else {
            sr.setDisableSourceRetrieval(true);
        }
    }

    private Stream<RawQuery.Result<String>> search(IndexQuery query, KeyInformation.IndexRetriever informations,
                                                   boolean withSortKey) throws BackendException {
        final ElasticSearchRequest sr = new ElasticSearchRequest();
        final Map<String,Object> esQuery = getFilter(query.getCondition(), informations.get(query.getStore()));
        sr.setQuery(compat.prepareQuery(esQuery));
        if (!query.getOrder().isEmpty()) {
            addOrderToQuery(informations, sr, query.getOrder(), query.getStore());
        }
        requestSource(sr, query.getStore(), withSortKey);

        try {
            log.debug("Executing query [{}]", query.getCondition());
            return searcher.search(getIndexStoreName(query.getStore()), sr, null, 0, query.getLimit());
        } catch (final IOException e) {
            //Classified like a write failure, so that BackendOperation reattempts a transient one within the read time
            throw convert(e);
        }
    }

    //The unmapped_type of a sort by a key of the data type: the type which Elasticsearch takes the field for in an
    //index without a mapping of it, where no document holds a value of it. It is the type which pushMapping maps a
    //sortable field of the data type to, but keyword for any string key, which pushMapping maps to text where it has a
    //string analyzer: with no values to sort, any type which Elasticsearch can sort by will do. Elasticsearch rejects a
    //sort whose unmapped_type is null, and from version 8 on, where the index has no mapping of the field, one whose
    //unmapped_type is "string", which versions 6 and 7 read as keyword with a deprecation warning
    private String convertToEsDataType(Class<?> dataType, Mapping mapping) {
        if(String.class.isAssignableFrom(dataType)) {
            return "keyword";
        }
        else if (Integer.class.isAssignableFrom(dataType)) {
            return "integer";
        }
        else if (Long.class.isAssignableFrom(dataType)) {
            return "long";
        }
        else if (Short.class.isAssignableFrom(dataType)) {
            return "short";
        }
        else if (Byte.class.isAssignableFrom(dataType)) {
            return "byte";
        }
        else if (Float.class.isAssignableFrom(dataType)) {
            return "float";
        }
        else if (Double.class.isAssignableFrom(dataType)) {
            return "double";
        }
        else if (Boolean.class.isAssignableFrom(dataType)) {
            return "boolean";
        }
        else if (Date.class.isAssignableFrom(dataType)) {
            return "date";
        }
        else if (Instant.class.isAssignableFrom(dataType)) {
            return "date";
        }
        else if (Geoshape.class.isAssignableFrom(dataType)) {
            return mapping == Mapping.DEFAULT ? "geo_point" : "geo_shape";
        }
        else if (UUID.class.isAssignableFrom(dataType)) {
            //Mapped as a keyword, so sorted by its string form
            return "keyword";
        }

        return null;
    }

    private long runCountQuery(RawQuery query) throws BackendException{
        if (countsNothing(query)) {
            return 0;
        }
        try {
            long countTotal = client.countTotal(
                getIndexStoreName(query.getStore()),
                compat.createRequestBody(compat.queryString(query.getQuery()), query.getParameters()),
                countBound(query.getOffset(), query));
            return QueryUtil.applyOffsetWithQueryLimitAfterCount(countTotal, query.getOffset(), query);
        } catch (final IOException | UncheckedIOException e) {
            //Classified like a write failure, so that BackendOperation reattempts a transient one within the read time
            throw convert(e);
        }
    }

    private void addOrderToQuery(KeyInformation.IndexRetriever informations, ElasticSearchRequest sr, final List<IndexQuery.OrderEntry> orders,
                                 String store) {
        for (final IndexQuery.OrderEntry orderEntry : orders) {
            final String order = orderEntry.getOrder().name();
            final KeyInformation information = informations.get(store).get(orderEntry.getKey());
            final Mapping mapping = Mapping.getMapping(information);
            final Class<?> datatype = orderEntry.getDatatype();
            final String key = hasDualStringMapping(information) ? getDualMappingName(orderEntry.getKey()) : orderEntry.getKey();
            sr.addSort(key, order.toLowerCase(Locale.ROOT), convertToEsDataType(datatype, mapping));
        }
    }

    @Override
    public Stream<RawQuery.Result<String>> query(RawQuery query, KeyInformation.IndexRetriever information,
                                                 BaseTransaction tx) throws BackendException {
        return search(query, information, false);
    }

    @Override
    public Stream<RawQuery.Result<IndexHit>> queryHits(RawQuery query, KeyInformation.IndexRetriever information,
                                                       BaseTransaction tx, boolean withSortKey) throws BackendException {
        return search(query, information, withSortKey).map(r -> new RawQuery.Result<>(hit(r), r.getScore()));
    }

    private Stream<RawQuery.Result<String>> search(RawQuery query, KeyInformation.IndexRetriever information,
                                                   boolean withSortKey) throws BackendException {
        final ElasticSearchRequest sr = new ElasticSearchRequest();
        sr.setQuery(compat.queryString(query.getQuery()));
        if (!query.getOrders().isEmpty()) {
            addOrderToQuery(information, sr, query.getOrders(), query.getStore());
        }
        //The hits of a raw query carry their scores, and come in their order
        sr.setRelevanceOrdered(true);
        requestSource(sr, query.getStore(), withSortKey);
        try {
            log.debug("Executing query [{}]", query.getQuery());
            return searcher.search(getIndexStoreName(query.getStore()), sr, query.getParameters(), query.getOffset(),
                query.getLimit());
        } catch (final IOException e) {
            //Classified like a write failure, so that BackendOperation reattempts a transient one within the read time
            throw convert(e);
        }
    }

    @Override
    public Number queryAggregation(IndexQuery query, KeyInformation.IndexRetriever information, BaseTransaction tx, Aggregation aggregation) throws BackendException {
        final ElasticSearchRequest sr = new ElasticSearchRequest();
        final Map<String, Object> esQuery = getFilter(query.getCondition(), information.get(query.getStore()));
        sr.setQuery(compat.prepareQuery(esQuery));
        try {
            final String indexName = getIndexStoreName(query.getStore());
            final Map<String,Object> requestData = compat.createRequestBody(sr, null);
            switch (aggregation.getType()) {
                case COUNT: return countsNothing(query) ? 0L : QueryUtil.applyQueryLimitAfterCount(client.countTotal(indexName, requestData, countBound(0, query)), query);
                case MIN: return client.min(indexName, requestData, aggregation.getFieldName(), aggregation.getDataType());
                case MAX: return client.max(indexName, requestData, aggregation.getFieldName(), aggregation.getDataType());
                case AVG: return client.avg(indexName, requestData, aggregation.getFieldName());
                case SUM: return client.sum(indexName, requestData, aggregation.getFieldName(), aggregation.getDataType());
                default: throw new UnsupportedOperationException();
            }
        } catch (final IOException | UncheckedIOException e) {
            //Classified like a write failure, so that BackendOperation reattempts a transient one within the read time
            throw convert(e);
        }
    }

    /**
     * Whether a count of the given query is 0 before any match is counted: with a limit of 0, which the count would be
     * clamped to, there is nothing to ask Elasticsearch.
     */
    @VisibleForTesting
    static boolean countsNothing(Query query) {
        return query.hasLimit() && query.getLimit() <= 0;
    }

    /**
     * The most matches a count of the given query has to find: its offset and limit, which the count is clamped to
     * afterwards, or 0, no bound, without a limit, and also where the two don't fit an int, as a bound no count
     * reaches would only keep Elasticsearch from answering a count from its statistics.
     */
    @VisibleForTesting
    static int countBound(int offset, Query query) {
        if (!query.hasLimit()) {
            return 0;
        }
        final long bound = (long) offset + query.getLimit();
        return bound < Integer.MAX_VALUE ? (int) bound : 0;
    }

    @Override
    public Long totals(RawQuery query, KeyInformation.IndexRetriever information,
                       BaseTransaction tx) throws BackendException {
        long startTime = System.currentTimeMillis();
        long count = runCountQuery(query);
        if(log.isDebugEnabled()){
            log.debug("Executed count query [{}] in {} ms", query.getQuery(), System.currentTimeMillis() - startTime);
        }
        return count;
    }

    @Override
    public boolean supports(KeyInformation information, JanusGraphPredicate janusgraphPredicate) {
        final Class<?> dataType = information.getDataType();
        final Mapping mapping = Mapping.getMapping(information);
        if (mapping!=Mapping.DEFAULT && !AttributeUtils.isString(dataType) &&
                !(AttributeUtils.isGeo(dataType) && (mapping==Mapping.BKD || mapping==Mapping.PREFIX_TREE))) return false;

        if (Number.class.isAssignableFrom(dataType)) {
            return janusgraphPredicate instanceof Cmp;
        } else if (dataType == Geoshape.class) {
            switch(mapping) {
                case DEFAULT:
                    return janusgraphPredicate instanceof Geo && janusgraphPredicate != Geo.CONTAINS;
                case BKD:
                case PREFIX_TREE:
                    return janusgraphPredicate instanceof Geo;
            }
        } else if (AttributeUtils.isString(dataType)) {
            switch(mapping) {
                case DEFAULT:
                case TEXT:
                    return janusgraphPredicate == Text.CONTAINS || janusgraphPredicate == Text.NOT_CONTAINS
                            || janusgraphPredicate == Text.CONTAINS_FUZZY || janusgraphPredicate == Text.NOT_CONTAINS_FUZZY
                            || janusgraphPredicate == Text.CONTAINS_PREFIX || janusgraphPredicate == Text.NOT_CONTAINS_PREFIX
                            || janusgraphPredicate == Text.CONTAINS_REGEX || janusgraphPredicate == Text.NOT_CONTAINS_REGEX
                            || janusgraphPredicate == Text.CONTAINS_PHRASE || janusgraphPredicate == Text.NOT_CONTAINS_PHRASE;
                case STRING:
                    return janusgraphPredicate instanceof Cmp
                            || janusgraphPredicate==Text.REGEX || janusgraphPredicate==Text.NOT_REGEX
                            || janusgraphPredicate==Text.PREFIX || janusgraphPredicate==Text.NOT_PREFIX
                            || janusgraphPredicate == Text.FUZZY || janusgraphPredicate == Text.NOT_FUZZY;
                case TEXTSTRING:
                    return janusgraphPredicate instanceof Text || janusgraphPredicate instanceof Cmp;
            }
        } else if (dataType == Date.class || dataType == Instant.class) {
            return janusgraphPredicate instanceof Cmp;
        } else if (dataType == Boolean.class) {
            return janusgraphPredicate == Cmp.EQUAL || janusgraphPredicate == Cmp.NOT_EQUAL;
        } else if (dataType == UUID.class) {
            return janusgraphPredicate == Cmp.EQUAL || janusgraphPredicate==Cmp.NOT_EQUAL;
        }
        return false;
    }


    @Override
    public boolean supports(KeyInformation information) {
        final Class<?> dataType = information.getDataType();
        final Mapping mapping = Mapping.getMapping(information);
        if (Number.class.isAssignableFrom(dataType) || dataType == Date.class || dataType== Instant.class
                || dataType == Boolean.class || dataType == UUID.class) {
            return mapping == Mapping.DEFAULT;
        } else if (AttributeUtils.isString(dataType)) {
            return mapping == Mapping.DEFAULT || mapping == Mapping.STRING
                || mapping == Mapping.TEXT || mapping == Mapping.TEXTSTRING;
        } else if (AttributeUtils.isGeo(dataType)) {
            return mapping == Mapping.DEFAULT || mapping == Mapping.BKD || mapping == Mapping.PREFIX_TREE && supportsGeoShapePrefixTree;
        }
        return false;
    }

    //Elasticsearch doesn't sort by a text field, to which pushMapping maps a TEXT or DEFAULT string key, a STRING key
    //with a custom string analyzer, and the dual field of a TEXTSTRING key with one, by which addOrderToQuery sorts it
    @Override
    public boolean supportsOrdering(KeyInformation information) {
        final Class<?> dataType = information.getDataType();
        if (AttributeUtils.isString(dataType)) {
            final Mapping mapping = getStringMapping(information);
            return (mapping == Mapping.STRING || mapping == Mapping.TEXTSTRING)
                && !ParameterType.STRING_ANALYZER.hasParameter(information.getParameters());
        }
        return Number.class.isAssignableFrom(dataType) || dataType == Date.class || dataType == Instant.class
            || dataType == Boolean.class || dataType == UUID.class;
    }

    @Override
    public String mapKey2Field(String key, KeyInformation information) {
        IndexProvider.checkKeyValidity(key);
        return key.replace(' ', IndexProvider.REPLACEMENT_CHAR);
    }

    @Override
    public IndexFeatures getFeatures() {
        return compat.getIndexFeatures();
    }

    @Override
    public BaseTransactionConfigurable beginTransaction(BaseTransactionConfig config) throws BackendException {
        return new DefaultTransaction(config);
    }

    @Override
    public void close() throws BackendException {
        try {
            client.close();
        } catch (final IOException e) {
            throw new PermanentBackendException(e);
        }

    }

    @Override
    public void clearStorage() throws BackendException {
        try {
            client.deleteIndex(indexName);
        } catch (final Exception e) {
            throw new PermanentBackendException("Could not delete index " + indexName, e);
        } finally {
            close();
        }
    }

    @Override
    public void clearStore(String storeName) throws BackendException {
        //Derive the name the same way every read and write path does, so that a store name which is not already
        //lowercase still resolves to the Elasticsearch index which actually holds its documents
        final String indexStoreName = getIndexStoreName(storeName);
        try {
            client.clearStore(indexStoreName);
        } catch (final Exception e) {
            throw new PermanentBackendException("Could not clear store " + storeName
                + " (Elasticsearch index " + indexStoreName + ")", e);
        }
        //The Elasticsearch index is gone with its mapping: a store recreated under this name is decided again
        storesWithSortKeyField.remove(storeName);
        storesWithoutSortKeyField.remove(storeName);
    }

    @Override
    public boolean exists() throws BackendException {
        try {
            return client.indexExists(indexName);
        } catch (final IOException e) {
            throw new PermanentBackendException("Could not check if index " + indexName + " exists", e);
        }
    }

    ElasticMajorVersion getVersion() {
        return client.getMajorVersion();
    }

    boolean usesMappingTypes() {
        return client.usesMappingTypes();
    }

    private static String parameterizedScriptPrepare(String ... lines){
        return Arrays.stream(lines).map(String::trim).collect(Collectors.joining(""));
    }
}
