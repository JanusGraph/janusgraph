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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.commons.io.IOUtils;
import org.apache.http.HttpHost;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.apache.tinkerpop.shaded.jackson.core.type.TypeReference;
import org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper;
import org.janusgraph.core.Cardinality;
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphException;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.core.attribute.Cmp;
import org.janusgraph.core.attribute.Text;
import org.janusgraph.core.schema.Mapping;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.BaseTransactionConfig;
import org.janusgraph.diskstorage.PermanentBackendException;
import org.janusgraph.diskstorage.TemporaryBackendException;
import org.janusgraph.diskstorage.configuration.BasicConfiguration;
import org.janusgraph.diskstorage.configuration.Configuration;
import org.janusgraph.diskstorage.configuration.ModifiableConfiguration;
import org.janusgraph.diskstorage.configuration.backend.CommonsConfiguration;
import org.janusgraph.diskstorage.es.mapping.IndexMapping;
import org.janusgraph.diskstorage.es.mapping.TypedIndexMappings;
import org.janusgraph.diskstorage.es.mapping.TypelessIndexMappings;
import org.janusgraph.diskstorage.es.rest.RestElasticSearchClient;
import org.janusgraph.diskstorage.indexing.IndexEntry;
import org.janusgraph.diskstorage.indexing.IndexHit;
import org.janusgraph.diskstorage.indexing.IndexProvider;
import org.janusgraph.diskstorage.indexing.IndexProviderTest;
import org.janusgraph.diskstorage.indexing.IndexQuery;
import org.janusgraph.diskstorage.indexing.IndexTransaction;
import org.janusgraph.diskstorage.indexing.KeyInformation;
import org.janusgraph.diskstorage.indexing.StandardKeyInformation;
import org.janusgraph.diskstorage.util.StandardBaseTransactionConfig;
import org.janusgraph.diskstorage.util.time.TimestampProviders;
import org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration;
import org.janusgraph.graphdb.database.index.IndexInfoRetriever;
import org.janusgraph.graphdb.internal.Order;
import org.janusgraph.graphdb.query.condition.PredicateCondition;
import org.janusgraph.util.system.ConfigurationUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.janusgraph.diskstorage.es.ElasticSearchIndex.ALLOW_MAPPING_UPDATE;
import static org.janusgraph.diskstorage.es.ElasticSearchIndex.USE_EXTERNAL_MAPPINGS;
import static org.janusgraph.diskstorage.es.ElasticSearchIndex.USE_MAPPING_FOR_ES7;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_HOSTS;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_PORT;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_STORE_EDGE_SORT_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Test behavior JanusGraph ConfigOptions governing ES client setup.
 */
@Testcontainers
public class ElasticsearchConfigTest {

    private static final Logger log = LoggerFactory.getLogger(ElasticsearchConfigTest.class);
    @Container
    public static JanusGraphElasticsearchContainer esr = new JanusGraphElasticsearchContainer();

    private static final String INDEX_NAME = "escfg";

    private static final String ANALYZER_KEYWORD = "keyword";

    private static final String ANALYZER_ENGLISH = "english";

    private static final String ANALYZER_STANDARD = "standard";

    private HttpHost host;

    private CloseableHttpClient httpClient;

    private ObjectMapper objectMapper;

    public static Stream<Boolean> useMappingsForES7Configuration() {
        return Stream.of(true, false);
    }

    @BeforeEach
    public void setup() throws Exception {
        httpClient = HttpClients.createDefault();
        host = new HttpHost(InetAddress.getByName(esr.getHostname()), esr.getPort());
        objectMapper = new ObjectMapper();
        IOUtils.closeQuietly(httpClient.execute(host, new HttpDelete("_template/template_1")));
    }

    @AfterEach
    public void teardown() throws Exception {
        IOUtils.closeQuietly(httpClient.execute(host, new HttpDelete("janusgraph*")));
        IOUtils.closeQuietly(httpClient);
    }

    @Test
    public void testJanusGraphFactoryBuilder() {
        final JanusGraphFactory.Builder builder = JanusGraphFactory.build();
        builder.set("storage.backend", "inmemory");
        builder.set("index." + INDEX_NAME + ".hostname", esr.getHostname() + ":" + esr.getPort());
        final JanusGraph graph = builder.open(); // Must not throw an exception
        assertTrue(graph.isOpen());
        graph.close();
    }

    @Test
    public void testClientThrowsExceptionIfServerNotReachable() throws BackendException, InterruptedException {
        final ModifiableConfiguration config = esr.setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME);
        Configuration indexConfig = config.restrictTo(INDEX_NAME);
        IndexProvider idx = open(indexConfig);
        simpleWriteAndQuery(idx);
        idx.close();

        config.set(INDEX_HOSTS, new String[]{ "localhost:" + esr.getPort()+1 }, INDEX_NAME);
        final Configuration wrongHostConfig = config.restrictTo(INDEX_NAME);

        assertThrows(Exception.class, () -> new ElasticSearchIndex(wrongHostConfig));
    }

    @ParameterizedTest
    @MethodSource("useMappingsForES7Configuration")
    public void testIndexCreationOptions(Boolean useMappingsForES7) throws InterruptedException, BackendException, IOException {
        final int shards = 7;

        final CommonsConfiguration cc = new CommonsConfiguration(ConfigurationUtil.createBaseConfiguration());
        cc.set("index." + INDEX_NAME + ".elasticsearch.create.ext.number_of_shards", String.valueOf(shards));
        if(useMappingsForES7){
            cc.set("index." + INDEX_NAME + ".elasticsearch.use-mapping-for-es7", String.valueOf(true));
        }
        final ModifiableConfiguration config =
            new ModifiableConfiguration(GraphDatabaseConfiguration.ROOT_NS,
                cc, BasicConfiguration.Restriction.NONE);
        esr.setConfiguration(config, INDEX_NAME);
        final Configuration indexConfig = config.restrictTo(INDEX_NAME);
        final IndexProvider idx = open(indexConfig);
        simpleWriteAndQuery(idx);
        idx.close();

        final ElasticSearchClient client = ElasticSearchSetup.REST_CLIENT.connect(indexConfig).getClient();

        assertEquals(String.valueOf(shards), client.getIndexSettings("janusgraph_jvmlocal_test_store").get("number_of_shards"));

        client.close();
    }

    @ParameterizedTest
    @MethodSource("useMappingsForES7Configuration")
    public void testExternalMappingsViaMapping(Boolean useMappingsForES7) throws Exception {
        final Duration maxWrite = Duration.ofMillis(2000L);
        final String storeName = "test_mapping";
        final ModifiableConfiguration modifiableConfiguration = esr
            .setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME)
            .set(USE_EXTERNAL_MAPPINGS, true, INDEX_NAME);

        if(useMappingsForES7){
            modifiableConfiguration.set(USE_MAPPING_FOR_ES7, true, INDEX_NAME);
        }

        final Configuration indexConfig = modifiableConfiguration.restrictTo(INDEX_NAME);

        final IndexProvider idx = open(indexConfig);

        // Test that the "date" property throws an exception.
        final KeyInformation.IndexRetriever indexRetriever = IndexProviderTest
            .getIndexRetriever(IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()));
        final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
        final IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
        try {
            idx.register(storeName, "date", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("date"), itx);
            fail("should fail");
        } catch (final PermanentBackendException e) {
            log.debug(e.getMessage(), e);
        }

        if(isMappingUsed(idx)){
            executeRequestWithStringEntity(idx, "janusgraph_"+storeName, readTypesMapping("/strict_mapping.json"));
        } else {
            executeRequestWithStringEntity(idx, "janusgraph_"+storeName, readTypelessMapping("/typeless_strict_mapping.json"));
        }

        // Test that the "date" property works well.
        idx.register(storeName, "date", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("date"), itx);
        // Test that the "weight" property throws an exception.
        try {
            idx.register(storeName, "weight", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("weight"), itx);
            fail("should fail");
        } catch (final BackendException e) {
            log.debug(e.getMessage(), e);
        }
        itx.rollback();
        idx.close();
    }

    private TypedIndexMappings readTypesMapping(final String mappingFilePath) throws IOException {
        try (final InputStream inputStream = getClass().getResourceAsStream(mappingFilePath)) {
            return objectMapper.readValue(inputStream, new TypeReference<TypedIndexMappings>() {});
        }
    }

    private TypelessIndexMappings readTypelessMapping(final String mappingFilePath) throws IOException {
        try (final InputStream inputStream = getClass().getResourceAsStream(mappingFilePath)) {
            TypelessIndexMappings typelessIndexMappings = objectMapper.readValue(inputStream, new TypeReference<TypelessIndexMappings>() {});
            if(JanusGraphElasticsearchContainer.getEsMajorVersion().value >= 8){
                // Prefix tree is not supported for geo_shape indexing starting from ElasticSearch 8.
                // Thus, below text replaces geo_shape mapping of the `boundary` index.
                IndexMapping indexMappings = typelessIndexMappings.getMappings();
                if(indexMappings.getProperties().containsKey("boundary")){
                    indexMappings.getProperties().put("boundary", Collections.singletonMap("type", "geo_shape"));
                }
            }
            return typelessIndexMappings;
        }
    }

    @ParameterizedTest
    @MethodSource("useMappingsForES7Configuration")
    public void testExternalDynamic(Boolean useMappingsForES7) throws Exception {

        testExternalDynamic(false, useMappingsForES7);
    }

    @ParameterizedTest
    @MethodSource("useMappingsForES7Configuration")
    public void testUpdateExternalDynamicMapping(Boolean useMappingsForES7) throws Exception {

        testExternalDynamic(true, useMappingsForES7);
    }

    /**
     * A sort by a string key which the index has no mapping for yet, as under an external dynamic mapping before any
     * document holds the key, finds the documents. JanusGraph gave such a sort the unmapped type "string", which
     * Elasticsearch 5 replaced with text and keyword: Elasticsearch 8 and newer reject it, and Elasticsearch 6 and 7
     * read it as keyword with a deprecation warning.
     */
    @Test
    public void testOrderByStringKeyWhichTheIndexHasNotMapped() throws Exception {
        final String storeName = "test_mapping";
        final Configuration indexConfig = esr
            .setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME)
            .set(USE_EXTERNAL_MAPPINGS, true, INDEX_NAME)
            .set(ALLOW_MAPPING_UPDATE, false, INDEX_NAME)
            .restrictTo(INDEX_NAME);
        final IndexProvider idx = open(indexConfig);
        try {
            orderByStringKeyWhichTheIndexHasNotMapped(idx, indexConfig, storeName);
        } finally {
            idx.close();
        }
    }

    private void orderByStringKeyWhichTheIndexHasNotMapped(IndexProvider idx, Configuration indexConfig,
                                                           String storeName) throws Exception {
        if (isMappingUsed(idx)) {
            executeRequestWithStringEntity(idx, "janusgraph_" + storeName, readTypesMapping("/dynamic_mapping.json"));
        } else {
            executeRequestWithStringEntity(idx, "janusgraph_" + storeName,
                readTypelessMapping("/typeless_dynamic_mapping.json"));
        }
        final Map<String, KeyInformation> keys = new HashMap<>(IndexProviderTest.getMapping(idx.getFeatures(),
            ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()));
        keys.put("nickname",
            new StandardKeyInformation(String.class, Cardinality.SINGLE, Mapping.STRING.asParameter()));
        final KeyInformation.IndexRetriever indexRetriever = IndexProviderTest.getIndexRetriever(keys);
        final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
        final Duration maxWrite = Duration.ofMillis(2000L);
        IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
        // Without allow-mapping-update, the dynamic mapping maps the key only once a document holds it
        idx.register(storeName, "nickname", keys.get("nickname"), itx);
        itx.add(storeName, "doc", IndexProviderTest.TIME, 1L, true);
        itx.commit();
        try (ElasticSearchClient client = ElasticSearchSetup.REST_CLIENT.connect(indexConfig).getClient()) {
            final IndexMapping mapping = client.getMapping("janusgraph_" + storeName, storeName);
            assertFalse(mapping.getProperties().containsKey("nickname"), mapping.getProperties().toString());
        }

        itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
        final IndexQuery byNickname = new IndexQuery(storeName,
            PredicateCondition.of(IndexProviderTest.TIME, Cmp.EQUAL, 1L),
            ImmutableList.of(new IndexQuery.OrderEntry("nickname", Order.ASC, String.class)));
        try {
            assertEquals(Collections.singletonList("doc"),
                itx.queryStream(byNickname).collect(Collectors.toList()));
        } finally {
            itx.rollback();
        }
    }

    // Under an external mapping which JanusGraph may not update, and which does not have the sort-key field, a strict
    // or dynamic mapping has the edge documents written without the field rather than rejected, and their hits come
    // without a sort key. A mapping which ignores the fields it does not have keeps the field unmapped in _source,
    // where the hits read it from
    @ParameterizedTest
    @ValueSource(strings = {"strict", "true", "false"})
    public void testSortKeyFieldUnderAnExternalMappingWithoutIt(String dynamic) throws Exception {
        final String storeName = "test_mapping";
        final Configuration indexConfig = esr
            .setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME)
            .set(USE_EXTERNAL_MAPPINGS, true, INDEX_NAME)
            .set(ALLOW_MAPPING_UPDATE, false, INDEX_NAME)
            .set(INDEX_STORE_EDGE_SORT_KEY, true, INDEX_NAME)
            .restrictTo(INDEX_NAME);
        final IndexProvider idx = open(indexConfig);
        try {
            //Written as is rather than read into IndexMapping, which does not keep "strict" apart from "false"
            final Map<String, Object> typeMapping = new HashMap<>();
            typeMapping.put("dynamic", dynamic);
            typeMapping.put("properties", Collections.singletonMap(IndexProviderTest.TIME,
                Collections.singletonMap("type", "long")));
            executeRequestWithStringEntity(idx, "janusgraph_" + storeName, Collections.singletonMap("mappings",
                isMappingUsed(idx) ? Collections.singletonMap(storeName, typeMapping) : typeMapping));
            final Map<String, KeyInformation> keys = new HashMap<>(IndexProviderTest.getMapping(idx.getFeatures(),
                ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()));
            keys.put(IndexProvider.EDGE_SORT_KEY_FIELD, IndexInfoRetriever.EDGE_SORT_KEY_INFORMATION);
            final KeyInformation.IndexRetriever indexRetriever = IndexProviderTest.getIndexRetriever(keys);
            final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
            final Duration maxWrite = Duration.ofMillis(2000L);
            IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            idx.register(storeName, IndexProviderTest.TIME, keys.get(IndexProviderTest.TIME), itx);
            itx.add(storeName, "doc", new IndexEntry(IndexProviderTest.TIME, 1L), true);
            itx.add(storeName, "doc", new IndexEntry(IndexProvider.EDGE_SORT_KEY_FIELD, "0a0b"), true);
            itx.commit();
            try (ElasticSearchClient client = ElasticSearchSetup.REST_CLIENT.connect(indexConfig).getClient()) {
                final IndexMapping mapping = client.getMapping("janusgraph_" + storeName, storeName);
                assertFalse(mapping.getProperties().containsKey(IndexProvider.EDGE_SORT_KEY_FIELD),
                    mapping.getProperties().toString());
            }

            itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            try {
                final List<IndexHit> hits = itx.queryHits(new IndexQuery(storeName,
                    PredicateCondition.of(IndexProviderTest.TIME, Cmp.EQUAL, 1L)), true).collect(Collectors.toList());
                assertEquals(1, hits.size());
                assertEquals("doc", hits.get(0).getId());
                assertEquals("false".equals(dynamic) ? "0a0b" : null, hits.get(0).getSortKey());
            } finally {
                itx.rollback();
            }
        } finally {
            idx.close();
        }
    }

    // A store whose name is an alias of the index which holds its documents, as it is after the index was rebuilt
    // under another name, answers a request for its mapping under the name of that index. The sort-key field is
    // mapped and written all the same, rather than every write of the store failing on the lookup of its mapping
    @Test
    public void testSortKeyFieldOfAStoreBehindAnAlias() throws Exception {
        final String storeName = "aliased_store";
        final String indexBehindTheAlias = "janusgraph_" + storeName + "_v2";
        final Configuration indexConfig = esr
            .setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME)
            .set(INDEX_STORE_EDGE_SORT_KEY, true, INDEX_NAME)
            .restrictTo(INDEX_NAME);
        final IndexProvider idx = open(indexConfig);
        try {
            final Map<String, Object> typeMapping = Collections.singletonMap("properties",
                Collections.singletonMap(IndexProviderTest.TIME, Collections.singletonMap("type", "long")));
            executeRequestWithStringEntity(idx, indexBehindTheAlias, Collections.singletonMap("mappings",
                isMappingUsed(idx) ? Collections.singletonMap(storeName, typeMapping) : typeMapping));
            final HttpPost alias = new HttpPost("_aliases");
            alias.setHeader("Content-Type", "application/json");
            alias.setEntity(new StringEntity(objectMapper.writeValueAsString(Collections.singletonMap("actions",
                Collections.singletonList(Collections.singletonMap("add", ImmutableMap.of(
                    "index", indexBehindTheAlias, "alias", "janusgraph_" + storeName))))), StandardCharsets.UTF_8));
            try (CloseableHttpResponse response = httpClient.execute(host, alias)) {
                assertEquals(200, response.getStatusLine().getStatusCode(), EntityUtils.toString(response.getEntity()));
            }

            final Map<String, KeyInformation> keys = new HashMap<>(IndexProviderTest.getMapping(idx.getFeatures(),
                ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()));
            keys.put(IndexProvider.EDGE_SORT_KEY_FIELD, IndexInfoRetriever.EDGE_SORT_KEY_INFORMATION);
            final KeyInformation.IndexRetriever indexRetriever = IndexProviderTest.getIndexRetriever(keys);
            final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
            final Duration maxWrite = Duration.ofMillis(2000L);
            IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            itx.add(storeName, "doc", new IndexEntry(IndexProviderTest.TIME, 1L), true);
            itx.add(storeName, "doc", new IndexEntry(IndexProvider.EDGE_SORT_KEY_FIELD, "0a0b"), true);
            itx.commit();
            try (ElasticSearchClient client = ElasticSearchSetup.REST_CLIENT.connect(indexConfig).getClient()) {
                final Object sortKeyField = client.getMapping("janusgraph_" + storeName, storeName).getProperties()
                    .get(IndexProvider.EDGE_SORT_KEY_FIELD);
                assertTrue(sortKeyField instanceof Map, String.valueOf(sortKeyField));
                assertEquals("keyword", ((Map<?, ?>) sortKeyField).get("type"));
                assertEquals(false, ((Map<?, ?>) sortKeyField).get("index"));
            }

            itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            try {
                final List<IndexHit> hits = itx.queryHits(new IndexQuery(storeName,
                    PredicateCondition.of(IndexProviderTest.TIME, Cmp.EQUAL, 1L)), true).collect(Collectors.toList());
                assertEquals(Collections.singletonList(new IndexHit("doc", "0a0b")), hits);
            } finally {
                itx.rollback();
            }
        } finally {
            idx.close();
        }
    }

    // Where Elasticsearch refuses to map the sort-key field, as it refuses an index at its limit of fields or an
    // instance whose user may not change mappings, the edge documents are written without the field, rather than
    // every write of the store failing on a mapping which none of them needs
    @Test
    public void testSortKeyFieldWhichElasticsearchRefusesToMap() throws Exception {
        final String storeName = "full_mapping";
        final Configuration indexConfig = esr
            .setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME)
            .set(INDEX_STORE_EDGE_SORT_KEY, true, INDEX_NAME)
            .restrictTo(INDEX_NAME);
        final IndexProvider idx = open(indexConfig);
        try {
            createIndexOfTime(idx, storeName);
            limitTotalFields(storeName, 1);
            final KeyInformation.IndexRetriever indexRetriever = retrieverWithSortKeyField(idx);
            final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
            final Duration maxWrite = Duration.ofMillis(2000L);
            IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            itx.add(storeName, "doc", new IndexEntry(IndexProviderTest.TIME, 1L), true);
            itx.add(storeName, "doc", new IndexEntry(IndexProvider.EDGE_SORT_KEY_FIELD, "0a0b"), true);
            itx.commit();
            //The store is decided: a second write neither fails nor maps the field, which the mapping would take now
            limitTotalFields(storeName, 1000);
            itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            itx.add(storeName, "doc2", new IndexEntry(IndexProviderTest.TIME, 1L), true);
            itx.add(storeName, "doc2", new IndexEntry(IndexProvider.EDGE_SORT_KEY_FIELD, "0c0d"), true);
            itx.commit();
            try (ElasticSearchClient client = ElasticSearchSetup.REST_CLIENT.connect(indexConfig).getClient()) {
                final IndexMapping mapping = client.getMapping("janusgraph_" + storeName, storeName);
                assertEquals(Collections.singleton(IndexProviderTest.TIME), mapping.getProperties().keySet());
            }

            final Map<String, String> expected = new HashMap<>();
            expected.put("doc", null);
            expected.put("doc2", null);
            assertEquals(expected, sortKeysOfTime(idx, indexRetriever, storeName));
        } finally {
            idx.close();
        }
    }

    // A failure to map the sort-key field which the instance reattempts is that of the write, which is reattempted
    // and fails with it, rather than a reason to write the store without the field from then on: once the mapping
    // takes the field, the next write maps it and the documents carry it
    @Test
    public void testSortKeyFieldWhichElasticsearchFailsToMapForAWhile() throws Exception {
        final String storeName = "full_for_a_while";
        final Configuration indexConfig = esr
            .setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME)
            .set(INDEX_STORE_EDGE_SORT_KEY, true, INDEX_NAME)
            //The refusal of a mapping beyond the limit of fields, which this has reattempted, by the write alone
            .set(ElasticSearchIndex.RETRY_ERROR_CODES, new String[]{"400"}, INDEX_NAME)
            .set(ElasticSearchIndex.RETRY_LIMIT, 0, INDEX_NAME)
            .restrictTo(INDEX_NAME);
        final IndexProvider idx = open(indexConfig);
        try {
            createIndexOfTime(idx, storeName);
            limitTotalFields(storeName, 1);
            final KeyInformation.IndexRetriever indexRetriever = retrieverWithSortKeyField(idx);
            final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
            final Duration maxWrite = Duration.ofMillis(2000L);
            final IndexTransaction failing = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            failing.add(storeName, "doc", new IndexEntry(IndexProviderTest.TIME, 1L), true);
            failing.add(storeName, "doc", new IndexEntry(IndexProvider.EDGE_SORT_KEY_FIELD, "0a0b"), true);
            final JanusGraphException failure = assertThrows(JanusGraphException.class, failing::commit);
            assertTrue(failure.getCause() instanceof TemporaryBackendException, String.valueOf(failure.getCause()));
            failing.rollback();
            assertEquals(Collections.emptyMap(), sortKeysOfTime(idx, indexRetriever, storeName));

            limitTotalFields(storeName, 1000);
            final IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
            itx.add(storeName, "doc", new IndexEntry(IndexProviderTest.TIME, 1L), true);
            itx.add(storeName, "doc", new IndexEntry(IndexProvider.EDGE_SORT_KEY_FIELD, "0a0b"), true);
            itx.commit();
            assertEquals(Collections.singletonMap("doc", "0a0b"), sortKeysOfTime(idx, indexRetriever, storeName));
        } finally {
            idx.close();
        }
    }

    // The Elasticsearch index of the store, which maps the time field alone
    private void createIndexOfTime(IndexProvider idx, String storeName) throws Exception {
        final Map<String, Object> typeMapping = Collections.singletonMap("properties",
            Collections.singletonMap(IndexProviderTest.TIME, Collections.singletonMap("type", "long")));
        executeRequestWithStringEntity(idx, "janusgraph_" + storeName, Collections.singletonMap("mappings",
            isMappingUsed(idx) ? Collections.singletonMap(storeName, typeMapping) : typeMapping));
    }

    // Sets how many fields the mapping of the store's index may have. Set once the index exists, as Elasticsearch
    // checks the limit when a mapping changes, and its versions differ in which fields they count
    private void limitTotalFields(String storeName, int limit) throws Exception {
        final HttpPut settings = new HttpPut("janusgraph_" + storeName + "/_settings");
        settings.setHeader("Content-Type", "application/json");
        settings.setEntity(new StringEntity(objectMapper.writeValueAsString(
            Collections.singletonMap("index.mapping.total_fields.limit", limit)), StandardCharsets.UTF_8));
        try (CloseableHttpResponse response = httpClient.execute(host, settings)) {
            assertEquals(200, response.getStatusLine().getStatusCode(), EntityUtils.toString(response.getEntity()));
        }
    }

    // The keys of the provider tests with the sort-key field, as the core describes it for an edge index
    private KeyInformation.IndexRetriever retrieverWithSortKeyField(IndexProvider idx) {
        final Map<String, KeyInformation> keys = new HashMap<>(IndexProviderTest.getMapping(idx.getFeatures(),
            ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()));
        keys.put(IndexProvider.EDGE_SORT_KEY_FIELD, IndexInfoRetriever.EDGE_SORT_KEY_INFORMATION);
        return IndexProviderTest.getIndexRetriever(keys);
    }

    // The sort keys of the documents of the store whose time is 1, by document id
    private Map<String, String> sortKeysOfTime(IndexProvider idx, KeyInformation.IndexRetriever indexRetriever,
                                               String storeName) throws BackendException {
        final IndexTransaction itx = new IndexTransaction(idx, indexRetriever,
            StandardBaseTransactionConfig.of(TimestampProviders.MILLI), Duration.ofMillis(2000L));
        try {
            final Map<String, String> sortKeys = new HashMap<>();
            itx.queryHits(new IndexQuery(storeName, PredicateCondition.of(IndexProviderTest.TIME, Cmp.EQUAL, 1L)), true)
                .forEach(hit -> sortKeys.put(hit.getId(), hit.getSortKey()));
            return sortKeys;
        } finally {
            itx.rollback();
        }
    }

    @ParameterizedTest
    @MethodSource("useMappingsForES7Configuration")
    public void testExternalMappingsViaTemplate(Boolean useMappingsForES7) throws Exception {
        final Duration maxWrite = Duration.ofMillis(2000L);
        final String storeName = "test_mapping";
        final ModifiableConfiguration modifiableConfiguration = esr
            .setConfiguration(GraphDatabaseConfiguration.buildGraphConfiguration(), INDEX_NAME)
            .set(USE_EXTERNAL_MAPPINGS, true, INDEX_NAME);

        if(useMappingsForES7){
            modifiableConfiguration.set(USE_MAPPING_FOR_ES7, true, INDEX_NAME);
        }

        final Configuration indexConfig = modifiableConfiguration.restrictTo(INDEX_NAME);

        final IndexProvider idx = open(indexConfig);

        final Map<String, Object> content = new HashMap<>(2);
        content.put("index_patterns", Collections.singletonList("janusgraph_test_mapping*"));

        if(isMappingUsed(idx)){
            content.put("mappings", readTypesMapping("/strict_mapping.json").getMappings());
        } else {
            content.put("mappings", readTypelessMapping("/typeless_strict_mapping.json").getMappings());
        }

        executeRequestWithStringEntity(idx, "_template/template_1", content);

        final HttpPut newMapping = new HttpPut("janusgraph_" + storeName);
        executeRequest(newMapping);

        final KeyInformation.IndexRetriever indexRetriever = IndexProviderTest
            .getIndexRetriever(IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()));
        final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
        final IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);

        // Test that the "date" property works well.
        idx.register(storeName, "date", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("date"), itx);
        // Test that the "weight" property throws an exception.
        try {
            idx.register(storeName, "weight", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("weight"), itx);
            fail("should fail");
        } catch (final BackendException e) {
            log.debug(e.getMessage(), e);
        }
        itx.rollback();
        idx.close();
    }

    private void simpleWriteAndQuery(IndexProvider idx) throws BackendException, InterruptedException {
        final Duration maxWrite = Duration.ofMillis(2000L);
        final String storeName = "jvmlocal_test_store";
        final KeyInformation.IndexRetriever indexRetriever = IndexProviderTest.getIndexRetriever(IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_STANDARD, ANALYZER_KEYWORD, preferredGeoShapeMapping()));

        final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
        IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
        for (final Entry<String, KeyInformation> entry : IndexProviderTest.getMapping(idx.getFeatures(), "english", "keyword", preferredGeoShapeMapping()).entrySet()) {
           idx.register(storeName, entry.getKey(), entry.getValue(), itx);
        }
        assertEquals(0, itx.queryStream(new IndexQuery(storeName, PredicateCondition.of(IndexProviderTest.NAME, Text.PREFIX, "ali"))).count());
        itx.add(storeName, "doc", IndexProviderTest.NAME, "alice", false);
        itx.commit();
        Thread.sleep(1500L); // Slightly longer than default 1s index.refresh_interval
        itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
        assertEquals(0, itx.queryStream(new IndexQuery(storeName, PredicateCondition.of(IndexProviderTest.NAME, Text.PREFIX, "zed"))).count());
        assertEquals(1, itx.queryStream(new IndexQuery(storeName, PredicateCondition.of(IndexProviderTest.NAME, Text.PREFIX, "ali"))).count());
        itx.rollback();
    }

    private void executeRequest(HttpRequestBase request) throws IOException {
        request.setHeader("Content-Type", "application/json");
        try (final CloseableHttpResponse res = httpClient.execute(host, request)) {
            final int statusCode = res.getStatusLine().getStatusCode();
            if(statusCode < 200 || statusCode >= 300 || EntityUtils.toString(res.getEntity()).contains("error")){
                fail("Failed to execute a request:"+request.toString()+". Entity: "+EntityUtils.toString(res.getEntity()));
            }
        }
    }

    private IndexProvider open(Configuration indexConfig) throws BackendException {
        final ElasticSearchIndex idx = new ElasticSearchIndex(indexConfig);
        idx.clearStorage();
        idx.close();
        return new ElasticSearchIndex(indexConfig);
    }

    private void testExternalDynamic(boolean withUpdateMapping, boolean useMappingsForES7) throws Exception {

        final Duration maxWrite = Duration.ofMillis(2000L);
        final String storeName = "test_mapping";

        final Configuration indexConfig = buildIndexConfigurationForExternalDynamic(withUpdateMapping, useMappingsForES7);

        final IndexProvider idx = open(indexConfig);

        // Test that the "date" property throws an exception.
        final KeyInformation.IndexRetriever indexRetriever = IndexProviderTest
            .getIndexRetriever(IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()));
        final BaseTransactionConfig txConfig = StandardBaseTransactionConfig.of(TimestampProviders.MILLI);
        final IndexTransaction itx = new IndexTransaction(idx, indexRetriever, txConfig, maxWrite);
        try {
            idx.register(storeName, "date", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("date"), itx);
            fail("should fail");
        } catch (final PermanentBackendException e) {
            log.debug(e.getMessage(), e);
        }

        if(isMappingUsed(idx)){
            executeRequestWithStringEntity(idx, "janusgraph_"+storeName, readTypesMapping("/dynamic_mapping.json"));
        } else {
            executeRequestWithStringEntity(idx, "janusgraph_"+storeName, readTypelessMapping("/typeless_dynamic_mapping.json"));
        }

        // Test that the "date" property works well.
        idx.register(storeName, "date", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("date"), itx);
        // Test that the "weight" property works well due to dynamic mapping.
        idx.register(storeName, "weight", IndexProviderTest.getMapping(idx.getFeatures(), ANALYZER_ENGLISH, ANALYZER_KEYWORD, preferredGeoShapeMapping()).get("weight"), itx);
        itx.rollback();
        idx.close();
        final ElasticSearchClient client = ElasticSearchSetup.REST_CLIENT.connect(indexConfig).getClient();
        final Map<String, Object> properties = client.getMapping("janusgraph_"+storeName, storeName).getProperties();

        assertEquals(withUpdateMapping, properties.containsKey("weight"), properties.toString());
    }

    private Configuration buildIndexConfigurationForExternalDynamic(boolean withUpdateMapping, boolean useMappingsForES7){

        ModifiableConfiguration indexConfig = GraphDatabaseConfiguration.buildGraphConfiguration().set(USE_EXTERNAL_MAPPINGS, true, INDEX_NAME);
        indexConfig = indexConfig.set(INDEX_PORT, esr.getPort(), INDEX_NAME);
        if(withUpdateMapping){
            indexConfig = indexConfig.set(ALLOW_MAPPING_UPDATE, true, INDEX_NAME);
        }
        if(useMappingsForES7){
            indexConfig.set(USE_MAPPING_FOR_ES7, true, INDEX_NAME);
        }
        return indexConfig.restrictTo(INDEX_NAME);
    }

    private void executeRequestWithStringEntity(IndexProvider idx, String endpoint, Object content) throws URISyntaxException, IOException {

        ElasticSearchIndex elasticSearchIndex = ((ElasticSearchIndex) idx);

        URIBuilder uriBuilder = new URIBuilder(endpoint);
        //OpenSearch 2 and newer ignore use-mapping-for-es7, since they removed mapping types
        if(ElasticMajorVersion.SEVEN.equals(elasticSearchIndex.getVersion()) && elasticSearchIndex.usesMappingTypes()){
            uriBuilder.setParameter(RestElasticSearchClient.INCLUDE_TYPE_NAME_PARAMETER, "true");
        }

        final HttpPut newMapping = new HttpPut(uriBuilder.build());
        newMapping.setEntity(new StringEntity(objectMapper.writeValueAsString(content), StandardCharsets.UTF_8));
        executeRequest(newMapping);
    }

    private boolean isMappingUsed(IndexProvider idx){
        ElasticSearchIndex elasticSearchIndex = ((ElasticSearchIndex) idx);

        return elasticSearchIndex.usesMappingTypes();
    }

    private Mapping preferredGeoShapeMapping() {
        if(JanusGraphElasticsearchContainer.getEsMajorVersion().value <= 6){
            return Mapping.PREFIX_TREE;
        }
        return Mapping.BKD;
    }
}
