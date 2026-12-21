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

package org.janusgraph.graphdb;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Sets;
import io.github.artsok.RepeatedIfExceptionsTest;
import org.apache.commons.codec.DecoderException;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.ElementValueComparator;
import org.apache.tinkerpop.gremlin.process.traversal.util.Metrics;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalMetrics;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.Property;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.janusgraph.TestCategory;
import org.janusgraph.core.Cardinality;
import org.janusgraph.core.EdgeLabel;
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphEdge;
import org.janusgraph.core.JanusGraphElement;
import org.janusgraph.core.JanusGraphException;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.core.JanusGraphIndexQuery;
import org.janusgraph.core.JanusGraphQuery;
import org.janusgraph.core.JanusGraphTransaction;
import org.janusgraph.core.JanusGraphVertex;
import org.janusgraph.core.JanusGraphVertexProperty;
import org.janusgraph.core.Multiplicity;
import org.janusgraph.core.PropertyKey;
import org.janusgraph.core.VertexLabel;
import org.janusgraph.core.attribute.Cmp;
import org.janusgraph.core.attribute.Contain;
import org.janusgraph.core.attribute.Geo;
import org.janusgraph.core.attribute.Geoshape;
import org.janusgraph.core.attribute.Text;
import org.janusgraph.core.log.LogProcessorFramework;
import org.janusgraph.core.log.TransactionRecovery;
import org.janusgraph.core.schema.CompositeIndexInfo;
import org.janusgraph.core.schema.ConsistencyModifier;
import org.janusgraph.core.schema.JanusGraphIndex;
import org.janusgraph.core.schema.JanusGraphManagement;
import org.janusgraph.core.schema.Mapping;
import org.janusgraph.core.schema.Parameter;
import org.janusgraph.core.schema.SchemaAction;
import org.janusgraph.core.schema.SchemaStatus;
import org.janusgraph.core.util.ManagementUtil;
import org.janusgraph.diskstorage.Backend;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.BackendTransaction;
import org.janusgraph.diskstorage.configuration.ConfigElement;
import org.janusgraph.diskstorage.configuration.WriteConfiguration;
import org.janusgraph.diskstorage.indexing.IndexEntry;
import org.janusgraph.diskstorage.indexing.IndexFeatures;
import org.janusgraph.diskstorage.indexing.IndexHit;
import org.janusgraph.diskstorage.indexing.IndexInformation;
import org.janusgraph.diskstorage.indexing.IndexProvider;
import org.janusgraph.diskstorage.indexing.IndexQuery;
import org.janusgraph.diskstorage.indexing.IndexTransaction;
import org.janusgraph.diskstorage.keycolumnvalue.scan.ScanJobFuture;
import org.janusgraph.diskstorage.keycolumnvalue.scan.ScanMetrics;
import org.janusgraph.diskstorage.log.kcvs.KCVSLog;
import org.janusgraph.diskstorage.util.MetricInstrumentedStore;
import org.janusgraph.diskstorage.util.time.TimestampProvider;
import org.janusgraph.example.GraphOfTheGodsFactory;
import org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration;
import org.janusgraph.graphdb.database.IndexRecordEntry;
import org.janusgraph.graphdb.database.index.IndexMutationType;
import org.janusgraph.graphdb.database.index.IndexUpdate;
import org.janusgraph.graphdb.database.management.ManagementSystem;
import org.janusgraph.graphdb.database.util.IndexRecordUtil;
import org.janusgraph.graphdb.database.util.StaleIndexRecordUtil;
import org.janusgraph.graphdb.olap.job.StaleIndexEntryRemoveJob;
import org.janusgraph.graphdb.internal.ElementCategory;
import org.janusgraph.graphdb.internal.ElementLifeCycle;
import org.janusgraph.graphdb.internal.Order;
import org.janusgraph.graphdb.internal.RelationCategory;
import org.janusgraph.graphdb.log.StandardTransactionLogProcessor;
import org.janusgraph.graphdb.predicate.OrJanusPredicate;
import org.janusgraph.graphdb.query.condition.PredicateCondition;
import org.janusgraph.graphdb.query.index.ApproximateIndexSelectionStrategy;
import org.janusgraph.graphdb.query.index.BruteForceIndexSelectionStrategy;
import org.janusgraph.graphdb.query.index.ThresholdBasedIndexSelectionStrategy;
import org.janusgraph.graphdb.query.profile.QueryProfiler;
import org.janusgraph.graphdb.query.vertex.BaseVertexCentricQuery;
import org.janusgraph.graphdb.query.vertex.VertexCentricQueryBuilder;
import org.janusgraph.graphdb.tinkerpop.optimize.step.JanusGraphMixedIndexAggStep;
import org.janusgraph.graphdb.tinkerpop.optimize.step.JanusGraphStep;
import org.janusgraph.graphdb.tinkerpop.optimize.strategy.JanusGraphMixedIndexAggStrategy;
import org.janusgraph.graphdb.tinkerpop.optimize.strategy.JanusGraphMixedIndexCountStrategy;
import org.janusgraph.graphdb.transaction.StandardJanusGraphTx;
import org.janusgraph.graphdb.types.IndexField;
import org.janusgraph.graphdb.types.MixedIndexType;
import org.janusgraph.graphdb.types.ParameterIndexField;
import org.janusgraph.graphdb.types.ParameterType;
import org.janusgraph.graphdb.types.StandardEdgeLabelMaker;
import org.janusgraph.graphdb.types.vertices.JanusGraphSchemaVertex;
import org.janusgraph.graphdb.vertices.CacheVertex;
import org.janusgraph.testutil.TestGraphConfigs;
import org.janusgraph.util.stats.MetricManager;
import org.javatuples.Pair;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.tinkerpop.gremlin.process.traversal.Order.asc;
import static org.apache.tinkerpop.gremlin.process.traversal.Order.desc;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.BASIC_METRICS;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.FORCE_INDEX_USAGE;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.HARD_MAX_LIMIT;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_BACKEND;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_CDC_ENABLED;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_NAME_MAPPING;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_SELECT_STRATEGY;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.INDEX_STORE_EDGE_SORT_KEY;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.LOG_READ_INTERVAL;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.LOG_SEND_DELAY;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.MANAGEMENT_LOG;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.MAX_COMMIT_TIME;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.METRICS_MERGE_STORES;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.STORAGE_WRITE_WAITTIME;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.SYSTEM_LOG_TRANSACTIONS;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.TRANSACTION_LOG;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.USER_LOG;
import static org.janusgraph.graphdb.query.index.ThresholdBasedIndexSelectionStrategy.INDEX_SELECT_BRUTE_FORCE_THRESHOLD;
import static org.janusgraph.testutil.JanusGraphAssert.assertBackendHit;
import static org.janusgraph.testutil.JanusGraphAssert.assertCount;
import static org.janusgraph.testutil.JanusGraphAssert.assertEmpty;
import static org.janusgraph.testutil.JanusGraphAssert.assertIntRange;
import static org.janusgraph.testutil.JanusGraphAssert.assertNoBackendHit;
import static org.janusgraph.testutil.JanusGraphAssert.assertNotEmpty;
import static org.janusgraph.testutil.JanusGraphAssert.assertTraversal;
import static org.janusgraph.testutil.JanusGraphAssert.assertTraversalAndIndexUsage;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * @author Matthias Broecheler (me@matthiasb.com)
 */
@SuppressWarnings({"rawtypes", "unchecked"})
public abstract class JanusGraphIndexTest extends JanusGraphBaseTest {

    private static final ElementValueComparator ORDER_AGE_DESC = new ElementValueComparator("age", org.apache.tinkerpop.gremlin.process.traversal.Order.desc);
    private static final ElementValueComparator ORDER_AGE_ASC = new ElementValueComparator("age", org.apache.tinkerpop.gremlin.process.traversal.Order.asc);
    private static final ElementValueComparator ORDER_LENGTH_DESC = new ElementValueComparator("length", org.apache.tinkerpop.gremlin.process.traversal.Order.desc);
    private static final ElementValueComparator ORDER_LENGTH_ASC = new ElementValueComparator("length", org.apache.tinkerpop.gremlin.process.traversal.Order.asc);

    public static final String INDEX = GraphOfTheGodsFactory.INDEX_NAME;
    public static final String VINDEX = "v" + INDEX;
    public static final String EINDEX = "e" + INDEX;
    public static final String PINDEX = "p" + INDEX;

    public static final String INDEX2 = INDEX + "2";

    private static final int RETRY_COUNT = 30;
    private static final long RETRY_INTERVAL = 1000L;
    //A graph opened by clopen() without these reads the transaction log every 5 s. Recovery started on such a graph
    //gets them again, so that it reads back what a test has just written within a fraction of a second.
    private static final Object[] RECOVERY_LOG_READS = {
        option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG), Duration.ofMillis(50),
        option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250)
    };
    //Long enough for recovery to count a transaction it read once more, as it used to when a transaction's final status
    //came in after recovery had given the transaction up: its least wait of 5 s and the 5 s between the passes of its
    //cleaner, with some to spare
    private static final Duration RECOVERY_SETTLING = Duration.ofSeconds(12);

    public final boolean supportsGeoPoint;
    public final boolean supportsNumeric;
    public final boolean supportsText;
    public final boolean supportsOrderingListProperty;

    public IndexFeatures indexFeatures;

    private static final Logger log =
            LoggerFactory.getLogger(JanusGraphIndexTest.class);

    protected JanusGraphIndexTest(boolean supportsGeoPoint, boolean supportsNumeric, boolean supportsText, boolean supportsOrderingListProperty) {
        this.supportsGeoPoint = supportsGeoPoint;
        this.supportsNumeric = supportsNumeric;
        this.supportsText = supportsText;
        this.supportsOrderingListProperty = supportsOrderingListProperty;
    }

    protected String[] getIndexBackends() {
        return new String[] {INDEX, INDEX2};
    }

    private Parameter getStringMapping() {
        if (indexFeatures.supportsStringMapping(Mapping.STRING)) return Mapping.STRING.asParameter();
        else if (indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) return Mapping.TEXTSTRING.asParameter();
        throw new AssertionError("String mapping not supported");
    }

    private Parameter getTextMapping() {
        if (indexFeatures.supportsStringMapping(Mapping.TEXT)) return Mapping.TEXT.asParameter();
        else if (indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) return Mapping.TEXTSTRING.asParameter();
        throw new AssertionError("Text mapping not supported");
    }

    private Parameter getFieldMap(PropertyKey key) {
        return ParameterType.MAPPED_NAME.getParameter(key.name());
    }

    public abstract boolean supportsLuceneStyleQueries();

    public abstract boolean supportsWildcardQuery();

    public abstract boolean supportsGeoPointExistsQuery();

    public abstract boolean supportsGeoShapePrefixTreeMapping();

    public String getStringField(String propertyKey) {
        return propertyKey;
    }

    public String getTextField(String propertyKey) {
        return propertyKey;
    }

    //The name by which a key's string-analyzer or text-analyzer parameter gives the index Lucene's StandardAnalyzer,
    //which splits a string into its words in lower case
    protected String getStandardAnalyzerName() {
        return "org.apache.lucene.analysis.standard.StandardAnalyzer";
    }

    @Override
    public void open(WriteConfiguration config) {
        super.open(config);
        indexFeatures = graph.getBackend().getIndexFeatures().get(INDEX);
    }

    @Override
    public void clopen(Object... settings) {
        graph.tx().commit();
        super.clopen(settings);
    }

    /**
     * Tests the {@link org.janusgraph.example.GraphOfTheGodsFactory#load(org.janusgraph.core.JanusGraph)}
     * method used as the standard example that ships with JanusGraph.
     */
    @Test
    public void testGraphOfTheGods() {
        GraphOfTheGodsFactory.load(graph);
        assertGraphOfTheGods(graph);
    }

    public static void assertGraphOfTheGods(JanusGraph graphOfTheGods) {
        assertCount(12, graphOfTheGods.query().vertices());
        assertCount(3, graphOfTheGods.query().has(LABEL_NAME, "god").vertices());
        final JanusGraphVertex h = getOnlyVertex(graphOfTheGods.query().has("name", "hercules"));
        assertEquals(30, h.<Integer>value("age").intValue());
        assertEquals("demigod", h.label());
        assertCount(5, h.query().direction(Direction.BOTH).edges());
        graphOfTheGods.tx().commit();
    }

    @Test
    public void testCdcIndexOptionsCanBeChangedOnARunningCluster() {
        final String cdcEnabled = ConfigElement.getPath(INDEX_CDC_ENABLED, INDEX);
        assertFalse(cdcBackingIndexNames().contains(INDEX));

        // Unlike a GLOBAL_OFFLINE option, the stored value can be changed while another instance is open
        final JanusGraph otherInstance = JanusGraphFactory.open(config);
        try {
            mgmt.set(cdcEnabled, true);
            mgmt.commit();
        } finally {
            otherInstance.close();
        }
        clopen();
        assertTrue(cdcBackingIndexNames().contains(INDEX));

        // The local configuration of an instance overrides the stored value
        clopen(option(INDEX_CDC_ENABLED, INDEX), false);
        assertFalse(cdcBackingIndexNames().contains(INDEX));
        assertEquals("true", mgmt.get(cdcEnabled));
    }

    private Set<String> cdcBackingIndexNames() {
        return GraphDatabaseConfiguration.getCdcBackingIndexNames(graph.getConfiguration().getConfiguration(), false);
    }

    @Test
    public void testMixedIndexNamesDifferingOnlyInCaseAreRejected() {
        PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        PropertyKey age = mgmt.makePropertyKey("age").dataType(Integer.class).make();
        //Only this index reaches the backend, so its name is one every index backend under test provides: the Solr
        //tests upload a config set for a fixed list of collection names only
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).buildMixedIndex(INDEX);

        //The backend derives its own index name from this one case insensitively, so the two would share a backend
        //index and each other's documents. The rejection happens before the backend is asked for anything
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> mgmt.buildIndex("Mixed", Vertex.class).addKey(age).buildMixedIndex(INDEX));
        //The message names both the index which was asked for and the one which is in the way
        assertTrue(e.getMessage().contains("'Mixed'") && e.getMessage().contains("'mixed'"), e.getMessage());
        //Nor on another element type: the backend index name does not carry it
        assertThrows(IllegalArgumentException.class,
            () -> mgmt.buildIndex("MIXED", Edge.class).addKey(age).buildMixedIndex(INDEX));

        //A composite index has no backend index, so it may spell its name any way
        mgmt.buildIndex("Mixed", Vertex.class).addKey(age).buildCompositeIndex();
        finishSchema();

        assertTrue(mgmt.getGraphIndex("mixed").isMixedIndex());
        assertTrue(mgmt.getGraphIndex("Mixed").isCompositeIndex());
    }

    @Test
    public void testUpdateSchemaChangeNameForPropertyKey() {
        PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        graph.addVertex("name", "original");
        graph.tx().commit();

        PropertyKey prop = mgmt.getPropertyKey("name");
        mgmt.changeName(prop, "oldName");
        assertEquals("oldName", prop.name());
        finishSchema();

        assertTrue(mgmt.containsPropertyKey("oldName"));
        assertFalse(mgmt.containsPropertyKey("name"));

        // the renamed property can now be used for insertion and query
        graph.addVertex("oldName", "old");
        graph.tx().commit();
        clopen(option(FORCE_INDEX_USAGE), true);
        assertTrue(graph.traversal().V().has("oldName", "old").hasNext());

        // create a new property using the old name
        name = mgmt.makePropertyKey("name").dataType(String.class).make();
        finishSchema();
        graph.addVertex("name", "new");
        JanusGraphException ex = assertThrows(JanusGraphException.class, () -> graph.traversal().V().has("name", "new").hasNext());
        assertEquals("Could not find a suitable index to answer graph query and graph scans are disabled: [(name = new)]:VERTEX", ex.getMessage());
        clopen();
        assertTrue(graph.traversal().V().has("name", "new").hasNext());

        // demonstrate that the same property name cannot be added to the same mixed index
        // see https://github.com/JanusGraph/janusgraph/issues/2653
        finishSchema();
        mgmt.addIndexKey(mgmt.getGraphIndex("mixed"), mgmt.getPropertyKey("name"), getStringMapping());
        mgmt.commit();
        graph.addVertex("name", "new");
        ex = assertThrows(JanusGraphException.class, () -> graph.tx().commit());
        assertEquals("Duplicate index field names found, likely you have multiple properties mapped to the same index field", ex.getCause().getMessage());
    }

    @Test
    public void testMultipleIndexBackends() {
        PropertyKey p1 = makeKey("p1", String.class);
        PropertyKey p2 = makeKey("p2", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(p1, Mapping.STRING.asParameter()).buildMixedIndex(INDEX);
        mgmt.buildIndex("mi", Vertex.class).addKey(p2, Mapping.STRING.asParameter()).buildMixedIndex(INDEX2);
        finishSchema();

        assertEquals(0, tx.traversal().V().has("p1", "val1").has("p2", "val2").count().next());
        tx.addVertex("p1", "val1", "p2", "val2");
        tx.addVertex("p1", "val1");
        tx.addVertex("p2", "val2");
        tx.commit();

        clopen(option(FORCE_INDEX_USAGE), true);
        assertEquals(2, tx.traversal().V().has("p1", "val1").count().next());
        assertEquals(2, tx.traversal().V().has("p2", "val2").count().next());
        assertEquals(1, tx.traversal().V().has("p1", "val1").has("p2", "val2").count().next());
        assertEquals(3, tx.traversal().V().or(__.has("p1", "val1"), __.has("p2", "val2")).count().next());
    }

    @Test
    public void testNullQueries() {
        makeKey("p2", String.class);
        PropertyKey p3 = makeKey("p3", String.class);
        PropertyKey p4 = makeKey("p4", String.class);
        mgmt.buildIndex("composite", Vertex.class).addKey(p3).buildCompositeIndex();
        mgmt.buildIndex("mixed", Vertex.class).addKey(p4, Mapping.STRING.asParameter()).buildMixedIndex(INDEX);
        finishSchema();

        tx.addVertex();
        tx.commit();
        newTx();

        // test neq query
        assertFalse(tx.traversal().V().has("p4", P.neq("v")).hasNext());
        assertFalse(tx.traversal().V().has("p4", P.neq(null)).hasNext());

        // test has null query
        assertTrue(tx.traversal().V().has("p4", (Object) null).hasNext());

        // test has not query
        assertTrue(tx.traversal().V().hasNot("p4").hasNext());
        assertTrue(tx.query().hasNot("p4").vertices().iterator().hasNext());
        assertFalse(tx.query().hasNot("p4", null).vertices().iterator().hasNext());
        assertFalse(tx.query().hasNot("p4", "value").vertices().iterator().hasNext());

        // test not has query
        assertTrue(tx.traversal().V().not(__.has("p4")).hasNext());
    }

    /**
     * Ensure clearing storage actually removes underlying graph and index databases.
     * @throws Exception
     */
    @Test
    public void testClearStorage() throws Exception {
        GraphOfTheGodsFactory.load(graph);
        tearDown();
        config.set(ConfigElement.getPath(GraphDatabaseConfiguration.DROP_ON_CLEAR), true);
        final Backend backend = getBackend(config, false);
        assertStorageExists(backend, true);
        clearGraph(config);
        try { backend.close(); } catch (final Exception e) { /* Most backends do not support closing after clearing */}
        try (final Backend newBackend = getBackend(config, false)) {
            assertStorageExists(newBackend, false);
        }
    }

    private static void assertStorageExists(Backend backend, boolean exists) throws Exception {
        final String suffix = exists ? "should exist before clearing" : "should not exist after clearing";
        assertEquals(backend.getStoreManager().exists(), exists, "graph " + suffix);
        for (final IndexInformation index : backend.getIndexInformation().values()) {
            assertEquals(((IndexProvider) index).exists(), exists, "index " + suffix);
        }
    }

    @Test
    public void testGeoshapeExistsQuery() {
        if (!supportsGeoPointExistsQuery()) return;

        PropertyKey geoshape = mgmt.makePropertyKey("geoshape").dataType(Geoshape.class).make();
        mgmt.buildIndex("theIndex", Vertex.class).addKey(geoshape).buildMixedIndex(INDEX);
        finishSchema();

        tx.addVertex("geoshape", Geoshape.point(37.97, 23.72));
        tx.addVertex();
        tx.commit();

        clopen(option(FORCE_INDEX_USAGE), true);
        assertEquals(1, graph.traversal().V().has("geoshape").count().next());
    }

    /**
     * test exists query, i.e., has(key) query using all data types supported by mixed index, except
     * Geoshape which has a separate test case
     */
    @Test
    public void testExistsQuery() {
        PropertyKey compositeInt = mgmt.makePropertyKey("compositeInt").dataType(Integer.class).make();
        PropertyKey mixedInt = mgmt.makePropertyKey("mixedInt").dataType(Integer.class).make();
        PropertyKey stringKey = mgmt.makePropertyKey("string").dataType(String.class).make();
        PropertyKey textKey = mgmt.makePropertyKey("text").dataType(String.class).make();
        PropertyKey boolKey = mgmt.makePropertyKey("bool").dataType(Boolean.class).make();
        PropertyKey longKey = mgmt.makePropertyKey("long").dataType(Long.class).make();
        PropertyKey byteKey = mgmt.makePropertyKey("byte").dataType(Byte.class).make();
        PropertyKey shortKey = mgmt.makePropertyKey("short").dataType(Short.class).make();
        PropertyKey floatKey = mgmt.makePropertyKey("float").dataType(Float.class).make();
        PropertyKey dateKey = mgmt.makePropertyKey("date").dataType(Date.class).make();
        PropertyKey instant = mgmt.makePropertyKey("instant").dataType(Instant.class).make();
        PropertyKey uuid = mgmt.makePropertyKey("uuid").dataType(UUID.class).make();

        mgmt.buildIndex("int", Vertex.class).addKey(compositeInt).buildCompositeIndex();
        mgmt.buildIndex("namev", Vertex.class).addKey(stringKey, Mapping.STRING.asParameter())
            .buildMixedIndex(INDEX);
        mgmt.buildIndex("mixed", Vertex.class).addKey(textKey, Mapping.TEXT.asParameter()).addKey(longKey)
            .addKey(instant).addKey(boolKey).buildMixedIndex(INDEX);
        mgmt.buildIndex("mi", Vertex.class).addKey(mixedInt).addKey(floatKey).addKey(uuid).buildMixedIndex(INDEX);
        mgmt.buildIndex("theIndex", Vertex.class).addKey(floatKey).addKey(byteKey)
            .addKey(shortKey).addKey(dateKey).buildMixedIndex(INDEX);
        finishSchema();

        JanusGraphVertex v = tx.addVertex("string", "", "compositeInt", 30, "text", "male", "mixedInt", 0,
            "short", 0, "float", 0.0, "date", new Date(), "instant", Instant.ofEpochMilli(1), "uuid", UUID.randomUUID());
        v.property("compositeInt").property("bool2", true);
        tx.addVertex("string", "robert", "text", "female", "long", 12345678L,
            "float", 100000.5, "instant", Instant.ofEpochMilli(100), "uuid", UUID.randomUUID(), "bool", true);
        tx.addVertex("text", "prefer not to say", "long", 23456789L,
            "byte", Byte.MIN_VALUE, "uuid", UUID.randomUUID());
        tx.addVertex(T.label, "person", "mixedInt", 2, "short", 1);
        tx.commit();

        /* force index to be used */
        clopen(option(FORCE_INDEX_USAGE), true);

        // test has(key) -> has(key, NOT_EQUAL, null) (exists query) transformation in JanusGraph GraphCentricQuery
        assertCount(2, tx.query().has("string").vertices());
        assertCount(3, tx.query().has("text").vertices());
        assertCount(2, tx.query().has("mixedInt").vertices());
        assertCount(2, tx.query().has("short").vertices());
        assertCount(1, tx.query().has("byte").vertices());
        assertCount(2, tx.query().has("float").vertices());
        assertCount(1, tx.query().has("date").vertices());
        assertCount(2, tx.query().has("instant").vertices());
        assertCount(3, tx.query().has("uuid").vertices());
        assertCount(1, tx.query().has("bool").vertices());

        // test has(key) -> has(key, neq(null)) transformation in Gremlin query
        assertEquals(2, graph.traversal().V().has("string").as("v").select("v").count().next());
        assertEquals(3, graph.traversal().V().has("text").count().next());
        assertEquals(2, graph.traversal().V().has("mixedInt").count().next());
        assertEquals(2, graph.traversal().V().has("short").count().next());
        assertEquals(1, graph.traversal().V().has("byte").count().next());
        assertEquals(2, graph.traversal().V().has("float").count().next());
        assertEquals(1, graph.traversal().V().has("date").count().next());
        assertEquals(2, graph.traversal().V().has("instant").count().next());
        assertEquals(3, graph.traversal().V().has("uuid").count().next());
        assertEquals(1, graph.traversal().V().has("bool").count().next());

        // test has(key) transformations in OR/AND clauses where all conditions can use mixed index
        assertEquals(3, graph.traversal().V().or(__.has("string"), __.has("text")).count().next());
        assertEquals(2, graph.traversal().V().and(__.has("string"), __.has("text")).count().next());

        // test mixed index for multiple fields, especially when some fields are missing in some vertices
        assertEquals(3, graph.traversal().V().has("text").count().next());
        assertEquals(2, graph.traversal().V().has("long").count().next());
        assertEquals(3, graph.traversal().V().or(__.has("text"), __.has("long")).count().next());
        assertEquals(2, graph.traversal().V().and(__.has("text"), __.has("long")).count().next());

        /* composite index does not support exists query */
        clopen(option(FORCE_INDEX_USAGE), false);

        assertEquals(1, graph.traversal().V().has("compositeInt").count().next());

        Vertex vertex = graph.traversal().V().has("compositeInt").next();
        assertEquals(1, graph.traversal().V().hasId(vertex.id()).has("string").count().next());
        assertEquals(1, graph.traversal().V(vertex).has("string").count().next());
        assertEquals(0, graph.traversal().V().hasId(vertex.id()).has("byte").count().next());
        assertEquals(0, graph.traversal().V(vertex).has("byte").count().next());
        assertEquals(1, graph.traversal().V().hasLabel("person").has("short").count().next());
        assertEquals(0, graph.traversal().V().hasLabel("person").has("string").count().next());

        // test has(key) transformations in OR/AND clauses where one of conditions can use mixed index
        assertEquals(2, graph.traversal().V().or(__.has("string"), __.has("compositeInt")).count().next());
        assertEquals(1, graph.traversal().V().and(__.has("string"), __.has("compositeInt")).count().next());

        // test has(key) transformations for meta-properties
        assertNotNull(graph.traversal().V().has("compositeInt").properties("compositeInt").has("bool2").next());
        assertNotNull(graph.traversal().V().has("compositeInt").properties("compositeInt").as("p").has("bool2").select("p").next());
    }

    /**
     * has(key) finds the vertices, edges and vertex properties which hold a value of the key, and hasNot(key) the
     * others, whatever the data type and the cardinality of the key. Lucene indexes the numbers, dates, instants and
     * booleans of a key of several values as points alone, without the doc values which its exists query read
     */
    @ParameterizedTest
    @ValueSource(strings = {"SINGLE", "LIST", "SET"})
    public void testExistsQueryOnKeysOfEachDataTypeAndCardinality(Cardinality cardinality) {
        if (!indexFeatures.supportsCardinality(cardinality)) return;
        //The name, data type and mapping of each key, and two values of it, the second of which the elements keep
        final List<Object[]> keys = new ArrayList<>(Arrays.asList(
            new Object[]{"byte", Byte.class, Mapping.DEFAULT, (byte) 1, (byte) -2},
            new Object[]{"short", Short.class, Mapping.DEFAULT, (short) 1, (short) -2},
            new Object[]{"int", Integer.class, Mapping.DEFAULT, 1, -2},
            new Object[]{"long", Long.class, Mapping.DEFAULT, 1L, Long.MIN_VALUE},
            new Object[]{"float", Float.class, Mapping.DEFAULT, 1.5f, -2.5f},
            new Object[]{"double", Double.class, Mapping.DEFAULT, 1.5, -2.5},
            new Object[]{"date", Date.class, Mapping.DEFAULT, new Date(1000), new Date(2000)},
            new Object[]{"instant", Instant.class, Mapping.DEFAULT, Instant.ofEpochSecond(1), Instant.ofEpochSecond(2)},
            new Object[]{"bool", Boolean.class, Mapping.DEFAULT, true, false},
            new Object[]{"defaultString", String.class, Mapping.DEFAULT, "First Value", "second value"}));
        for (final Object[] string : new Object[][]{{"text", Mapping.TEXT}, {"string", Mapping.STRING},
                {"textString", Mapping.TEXTSTRING}}) {
            if (indexFeatures.supportsStringMapping((Mapping) string[1])) {
                keys.add(new Object[]{string[0], String.class, string[1], "First Value", "second value"});
            }
        }
        //The schema of the Solr tests has no field of several UUIDs
        if (cardinality == Cardinality.SINGLE || !"solr".equals(readConfig.get(INDEX_BACKEND, INDEX))) {
            keys.add(new Object[]{"uuid", UUID.class, Mapping.DEFAULT, UUID.randomUUID(), UUID.randomUUID()});
        }
        final PropertyKey kind = makeKey("kind", String.class);
        makeKey("tag", String.class);
        makeLabel("knows");
        final List<JanusGraphManagement.IndexBuilder> indexes = Arrays.asList(
            mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()),
            mgmt.buildIndex("edges", Edge.class).addKey(kind, getStringMapping()),
            mgmt.buildIndex("psearch", JanusGraphVertexProperty.class).addKey(kind, getStringMapping()));
        for (final Object[] key : keys) {
            final PropertyKey propertyKey = mgmt.makePropertyKey((String) key[0]).dataType((Class<?>) key[1])
                .cardinality(cardinality).make();
            indexes.forEach(index -> index.addKey(propertyKey, ((Mapping) key[2]).asParameter()));
        }
        indexes.forEach(index -> index.buildMixedIndex(INDEX));
        finishSchema();

        final JanusGraphVertex with = tx.addVertex("kind", "k");
        final JanusGraphVertex without = tx.addVertex("kind", "k");
        final JanusGraphVertex removed = tx.addVertex("kind", "k");
        final JanusGraphEdge withEdge = with.addEdge("knows", without, "kind", "k");
        final JanusGraphEdge withoutEdge = with.addEdge("knows", without, "kind", "k");
        final JanusGraphEdge removedEdge = with.addEdge("knows", without, "kind", "k");
        final JanusGraphVertexProperty<String> withProperty = with.property("tag", "t", "kind", "k");
        without.property("tag", "t", "kind", "k");
        for (final Object[] key : keys) {
            final String name = (String) key[0];
            for (final JanusGraphVertex vertex : new JanusGraphVertex[]{with, removed}) {
                vertex.property(cardinality.convert(), name, key[3]);
                if (cardinality != Cardinality.SINGLE) {
                    vertex.property(cardinality.convert(), name, key[4]);
                }
            }
            withEdge.property(name, key[3]);
            removedEdge.property(name, key[3]);
            withProperty.property(name, key[3]);
        }
        newTx();
        //The first vertex and edge keep the second value of each key, which replaces the first one of a key of one
        //value, and the vertex and the edge whose values are removed keep none
        GraphTraversalSource g = tx.traversal();
        for (final Object[] key : keys) {
            final String name = (String) key[0];
            if (cardinality == Cardinality.SINGLE) {
                g.V(with).property(name, key[4]).iterate();
            } else {
                g.V(with).properties(name).hasValue(key[3]).drop().iterate();
            }
            g.V(removed).properties(name).drop().iterate();
            g.E(withEdge).property(name, key[4]).iterate();
            g.E(removedEdge).properties(name).drop().iterate();
        }
        clopen(option(FORCE_INDEX_USAGE), true);

        g = tx.traversal();
        for (final Object[] key : keys) {
            final String name = (String) key[0];
            assertEquals(Collections.singletonList(with.id()), g.V().has(name).id().toList(), name);
            assertEquals(Collections.singletonList(with.id()), g.V().has("kind", "k").has(name).id().toList(), name);
            assertEquals(1L, g.V().has(name).count().next(), name);
            assertEquals(Sets.newHashSet(without.id(), removed.id()), g.V().has("kind", "k").hasNot(name).id().toSet(),
                name);
            assertEquals(Collections.singletonList(key[4]), g.V().has(name).values(name).toList(), name);
            assertEquals(Collections.singletonList(withEdge.id()), g.E().has(name).id().toList(), name);
            assertEquals(1L, g.E().has(name).count().next(), name);
            assertEquals(Sets.newHashSet(withoutEdge.id(), removedEdge.id()),
                g.E().has("kind", "k").hasNot(name).id().toSet(), name);
            final List<Object> properties = new ArrayList<>();
            tx.query().has(name).properties().forEach(property -> properties.add(property.id()));
            assertEquals(Collections.singletonList(withProperty.id()), properties, name);
        }
    }

    @Test
    public void testSimpleUpdate() {
        final PropertyKey name = makeKey("name", String.class);
        makeLabel("knows");
        mgmt.buildIndex("namev", Vertex.class).addKey(name).buildMixedIndex(INDEX);
        mgmt.buildIndex("namee", Edge.class).addKey(name).buildMixedIndex(INDEX);
        finishSchema();

        JanusGraphVertex v = tx.addVertex("name", "Marko Rodriguez");
        Edge e = v.addEdge("knows", v, "name", "Hulu Bubab");
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        assertCount(1, tx.query().has("name", Text.CONTAINS, "Hulu").edges());
        for (final Vertex u : tx.getVertices()) assertEquals("Marko Rodriguez", u.value("name"));
        clopen();
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        assertCount(1, tx.query().has("name", Text.CONTAINS, "Hulu").edges());
        for (final Vertex u : tx.getVertices()) assertEquals("Marko Rodriguez", u.value("name"));
        v = getOnlyVertex(tx.query().has("name", Text.CONTAINS, "marko"));
        v.property(VertexProperty.Cardinality.single, "name", "Marko");
        e = getOnlyEdge(v.query().direction(Direction.OUT));
        e.property("name", "Tubu Rubu");
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        assertCount(1, tx.query().has("name", Text.CONTAINS, "Rubu").edges());
        assertCount(0, tx.query().has("name", Text.CONTAINS, "Hulu").edges());
        for (final Vertex u : tx.getVertices()) assertEquals("Marko", u.value("name"));
        clopen();
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        assertCount(1, tx.query().has("name", Text.CONTAINS, "Rubu").edges());
        assertCount(0, tx.query().has("name", Text.CONTAINS, "Hulu").edges());
        for (final Vertex u : tx.getVertices()) assertEquals("Marko", u.value("name"));
    }

    @Test
    public void testListUpdate() {
        if (!indexFeatures.supportsCardinality(Cardinality.LIST)) {
            return;
        }
        final PropertyKey name = makeKey("name", String.class);
        indexFeatures.supportsStringMapping(Mapping.TEXTSTRING);
        final PropertyKey alias = mgmt.makePropertyKey("alias") .dataType(String.class).cardinality(Cardinality.LIST).make();
        mgmt.buildIndex("namev", Vertex.class).addKey(name).addKey(alias, indexFeatures.supportsStringMapping(Mapping.TEXTSTRING) ?Mapping.TEXTSTRING.asParameter(): Mapping.DEFAULT.asParameter()).buildMixedIndex(INDEX);
        finishSchema();
        JanusGraphVertex v = tx.addVertex("name", "Marko Rodriguez");
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        clopen();
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        v = getOnlyVertex(tx.query().has("name", Text.CONTAINS, "marko"));
        v.property(VertexProperty.Cardinality.list, "alias", "Marko");
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
        clopen();
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
        v = getOnlyVertex(tx.query().has("name", Text.CONTAINS, "marko"));
        v.property(VertexProperty.Cardinality.list, "alias", "mRodriguez");
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "mRodriguez").vertices());
        clopen();
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "mRodriguez").vertices());
        if (indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) {
            assertCount(1, tx.query().has("alias", Cmp.EQUAL, "Marko").vertices());
            assertCount(1, tx.query().has("alias", Cmp.EQUAL, "mRodriguez").vertices());
        }
    }

    @Test
    public void testSetUpdate() {
        if (!indexFeatures.supportsCardinality(Cardinality.SET)) {
            return;
        }
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey alias = mgmt.makePropertyKey("alias").dataType(String.class).cardinality(Cardinality.SET).make();
        mgmt.buildIndex("namev", Vertex.class).addKey(name).addKey(alias, indexFeatures.supportsStringMapping(Mapping.TEXTSTRING) ?Mapping.TEXTSTRING.asParameter(): Mapping.DEFAULT.asParameter()).buildMixedIndex(INDEX);
        finishSchema();
        JanusGraphVertex v = tx.addVertex("name", "Marko Rodriguez");
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        clopen();
        assertCount(1, tx.query().has("name", Text.CONTAINS, "marko").vertices());
        v = getOnlyVertex(tx.query().has("name", Text.CONTAINS, "marko"));
        v.property(VertexProperty.Cardinality.set, "alias", "Marko");
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
        clopen();
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
        v = getOnlyVertex(tx.query().has("name", Text.CONTAINS, "marko"));
        v.property(VertexProperty.Cardinality.set, "alias", "mRodriguez");
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "mRodriguez").vertices());
        clopen();
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "mRodriguez").vertices());
        if (indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) {
            assertCount(1, tx.query().has("alias", Cmp.EQUAL, "Marko").vertices());
            assertCount(1, tx.query().has("alias", Cmp.EQUAL, "mRodriguez").vertices());
        }
    }

    @Test
    public void testListDeleteAddInOneTransaction() {
        if (!indexFeatures.supportsCardinality(Cardinality.LIST)) {
            return;
        }
        PropertyKey name = makeKey("name", String.class);
        PropertyKey aliasKey = mgmt.makePropertyKey("alias")
                .dataType(String.class)
                .cardinality(Cardinality.LIST)
                .make();
        mgmt.buildIndex("namev", Vertex.class).addKey(name).addKey(aliasKey,
                indexFeatures.supportsStringMapping(Mapping.TEXTSTRING) ? Mapping.TEXTSTRING.asParameter()
                        : Mapping.DEFAULT.asParameter()).buildMixedIndex(INDEX);
        finishSchema();

        JanusGraphVertex v = tx.addVertex("name", "Marko Rodriguez");
        clopen();

        v = getOnlyVertex(tx.query().has("name", Text.CONTAINS, "Marko Rodriguez"));
        v.property("alias", "Marko");
        clopen();
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());

        v = getOnlyVertex(tx.query().has("name", Text.CONTAINS, "Marko Rodriguez"));
        v.property("alias").remove();
        v.property("alias", "Marko1");
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko1").vertices());
        assertCount(0, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
        clopen();
        assertCount(1, tx.query().has("alias", Text.CONTAINS, "Marko1").vertices());
        assertCount(0, tx.query().has("alias", Text.CONTAINS, "Marko").vertices());
    }

    //A float removed from a key of several values is no longer found, also one whose decimal string changes when it is
    //widened to a double, as Lucene stores it: 0.1f as 0.10000000149011612
    @ParameterizedTest
    @ValueSource(strings = {"LIST", "SET"})
    public void testRemovedFloatsOfAKeyOfSeveralValuesAreNotFound(Cardinality cardinality) {
        if (!indexFeatures.supportsCardinality(cardinality)) return;

        final PropertyKey weights = mgmt.makePropertyKey("weights").dataType(Float.class).cardinality(cardinality)
            .make();
        final PropertyKey kind = makeKey("kind", String.class);
        makeLabel("knows");
        mgmt.buildIndex("mixed", Vertex.class).addKey(weights).buildMixedIndex(INDEX);
        mgmt.buildIndex("edges", Edge.class).addKey(weights).addKey(kind, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        //Each float but 1.5f has a decimal string other than the double's which it widens to
        final float[] removed = {0.1f, -0.3f, 3.14f, Float.MIN_VALUE, Float.MAX_VALUE, 1.5f};
        final JanusGraphVertex some = tx.addVertex();
        final JanusGraphVertex none = tx.addVertex();
        for (final float value : removed) {
            some.property(cardinality.convert(), "weights", value);
            none.property(cardinality.convert(), "weights", value);
        }
        some.property(cardinality.convert(), "weights", -2.5f);
        //The float of an edge is replaced, and that of another edge removed, which keeps its document by its kind
        final Object replaced = some.addEdge("knows", none, "weights", 0.1f).id();
        final Object cleared = some.addEdge("knows", none, "weights", 0.1f, "kind", "k").id();
        clopen();

        GraphTraversalSource g = tx.traversal();
        for (final float value : removed) {
            g.V(some.id(), none.id()).properties("weights").hasValue(value).drop().iterate();
        }
        g.E(replaced).property("weights", 3.14f).iterate();
        g.E(cleared).properties("weights").drop().iterate();
        clopen(option(FORCE_INDEX_USAGE), true);

        g = tx.traversal();
        for (final float value : removed) {
            assertFalse(g.V().has("weights", value).hasNext(), Float.toString(value));
            assertEquals(0L, g.V().has("weights", value).count().next(), Float.toString(value));
        }
        assertEquals(Collections.singletonList(some.id()), g.V().has("weights", -2.5f).id().toList());
        //A range of every finite float doesn't find the vertex whose floats were all removed
        assertEquals(Collections.singletonList(some.id()), g.V().has("weights", P.gte(-Float.MAX_VALUE)).id().toList());
        assertEquals(1L, g.V().has("weights", P.gte(-Float.MAX_VALUE)).count().next());
        assertFalse(g.E().has("weights", 0.1f).hasNext());
        assertEquals(0L, g.E().has("weights", 0.1f).count().next());
        assertEquals(Collections.singletonList(replaced), g.E().has("weights", 3.14f).id().toList());
        assertEquals(Collections.singletonList(replaced), g.E().has("weights", P.gte(-Float.MAX_VALUE)).id().toList());
        assertEquals(1L, g.E().has("weights", P.gte(-Float.MAX_VALUE)).count().next());
        assertEquals(Collections.singletonList(cleared), g.E().has("kind", "k").id().toList());
    }

    //A removed string of a key of several values is no longer found, also one with an unpaired surrogate, which UTF-8
    //has no encoding for: Lucene stores U+FFFD in its place
    @ParameterizedTest
    @ValueSource(strings = {"LIST", "SET"})
    public void testRemovedStringsWithUnpairedSurrogatesOfAKeyOfSeveralValuesAreNotFound(Cardinality cardinality) {
        if (!indexFeatures.supportsCardinality(cardinality)) return;

        final List<Object[]> keys = new ArrayList<>();
        for (final Object[] key : new Object[][]{{"defaultString", Mapping.DEFAULT}, {"text", Mapping.TEXT},
                {"string", Mapping.STRING}, {"textString", Mapping.TEXTSTRING}}) {
            if (key[1] == Mapping.DEFAULT || indexFeatures.supportsStringMapping((Mapping) key[1])) {
                keys.add(key);
            }
        }
        final JanusGraphManagement.IndexBuilder index = mgmt.buildIndex("mixed", Vertex.class);
        for (final Object[] key : keys) {
            index.addKey(mgmt.makePropertyKey((String) key[0]).dataType(String.class).cardinality(cardinality).make(),
                ((Mapping) key[1]).asParameter());
        }
        index.buildMixedIndex(INDEX);
        finishSchema();

        final String removed = "Ab\uD800c Removed";
        final JanusGraphVertex some = tx.addVertex();
        final JanusGraphVertex none = tx.addVertex();
        for (final Object[] key : keys) {
            some.property(cardinality.convert(), (String) key[0], removed);
            some.property(cardinality.convert(), (String) key[0], "Kept");
            none.property(cardinality.convert(), (String) key[0], removed);
        }
        clopen(option(FORCE_INDEX_USAGE), true);
        assertStringsFound(keys, "removed", "Ab", Sets.newHashSet(some.id(), none.id()));

        for (final Object[] key : keys) {
            tx.traversal().V(some.id(), none.id()).properties((String) key[0]).hasValue(removed).drop().iterate();
        }
        clopen(option(FORCE_INDEX_USAGE), true);
        assertStringsFound(keys, "removed", "Ab", Collections.emptySet());
        assertStringsFound(keys, "kept", "Kept", Collections.singleton(some.id()));
    }

    //The vertices found by a word, on a key mapped to the words of its strings, and by a prefix, on a key mapped to its
    //whole strings: eq of a string with an unpaired surrogate finds nothing on Elasticsearch and Solr
    private void assertStringsFound(List<Object[]> keys, String word, String prefix, Set<Object> expected) {
        final GraphTraversalSource g = tx.traversal();
        for (final Object[] key : keys) {
            final String name = (String) key[0];
            if (key[1] != Mapping.STRING) {
                assertEquals(expected, g.V().has(name, Text.textContains(word)).id().toSet(), name);
                assertEquals((long) expected.size(), g.V().has(name, Text.textContains(word)).count().next(), name);
            }
            if (key[1] == Mapping.STRING || key[1] == Mapping.TEXTSTRING) {
                assertEquals(expected, g.V().has(name, Text.textPrefix(prefix)).id().toSet(), name);
                assertEquals((long) expected.size(), g.V().has(name, Text.textPrefix(prefix)).count().next(), name);
            }
        }
    }

    @Test
    public void testIndexing() throws InterruptedException {

        final PropertyKey text = makeKey("text", String.class);
        createExternalVertexIndex(text, INDEX);
        createExternalEdgeIndex(text, INDEX);

        PropertyKey name = makeKey("name", String.class);
        mgmt.addIndexKey(getExternalIndex(Vertex.class,INDEX),name, Parameter.of("mapping", Mapping.TEXT));
        mgmt.addIndexKey(getExternalIndex(Edge.class,INDEX),name, Parameter.of("mapping", Mapping.TEXT));

        final PropertyKey location = makeKey("location", Geoshape.class);
        createExternalVertexIndex(location, INDEX);
        createExternalEdgeIndex(location, INDEX);

        final PropertyKey boundary = makeKey("boundary", Geoshape.class);
        if(supportsGeoShapePrefixTreeMapping()){
            mgmt.addIndexKey(getExternalIndex(Vertex.class,INDEX),boundary, Parameter.of("mapping", Mapping.PREFIX_TREE), Parameter.of("index-geo-dist-error-pct", 0.0025));
            mgmt.addIndexKey(getExternalIndex(Edge.class,INDEX),boundary, Parameter.of("mapping", Mapping.PREFIX_TREE), Parameter.of("index-geo-dist-error-pct", 0.0025));
        } else {
            mgmt.addIndexKey(getExternalIndex(Vertex.class,INDEX),boundary, Parameter.of("mapping", Mapping.BKD));
            mgmt.addIndexKey(getExternalIndex(Edge.class,INDEX),boundary, Parameter.of("mapping", Mapping.BKD));
        }

        final PropertyKey time = makeKey("time", Long.class);
        createExternalVertexIndex(time, INDEX);
        createExternalEdgeIndex(time, INDEX);

        final PropertyKey category = makeKey("category", Integer.class);
        mgmt.buildIndex("vcategory", Vertex.class).addKey(category).buildCompositeIndex();
        mgmt.buildIndex("ecategory", Edge.class).addKey(category).buildCompositeIndex();

        final PropertyKey group = makeKey("group", Byte.class);
        createExternalVertexIndex(group, INDEX);
        createExternalEdgeIndex(group, INDEX);

        makeVertexIndexedKey("uid", Integer.class);
        ((StandardEdgeLabelMaker) mgmt.makeEdgeLabel("knows")).sortKey(time).signature(location,boundary).make();
        finishSchema();

        clopen();
        final String[] words = {"world", "aurelius", "janusgraph", "graph"};
        final int numCategories = 5;
        final int numGroups = 10;
        double offset;
        int numV = 100;
        final int originalNumV = numV;
        for (int i = 0; i < numV; i++) {
            final JanusGraphVertex v = tx.addVertex();
            v.property(VertexProperty.Cardinality.single, "uid", i);
            v.property(VertexProperty.Cardinality.single, "category", i % numCategories);
            v.property(VertexProperty.Cardinality.single, "group", i % numGroups);
            v.property(VertexProperty.Cardinality.single, "text", "Vertex " + words[i % words.length]);
            v.property(VertexProperty.Cardinality.single, "name", words[i % words.length]);
            v.property(VertexProperty.Cardinality.single, "time", i);
            offset = (i % 2 == 0 ? 1 : -1) * (i * 50.0 / numV);
            v.property(VertexProperty.Cardinality.single, "location", Geoshape.point(0.0 + offset, 0.0 + offset));
            if (i % 2 == 0) {
                v.property(VertexProperty.Cardinality.single, "boundary", Geoshape.line(Arrays.asList(new double[][] {
                        {offset-0.1, offset-0.1}, {offset+0.1, offset-0.1}, {offset+0.1, offset+0.1}, {offset-0.1, offset+0.1}})));
            } else {
                v.property(VertexProperty.Cardinality.single, "boundary", Geoshape.polygon(Arrays.asList(new double[][]
                        {{offset-0.1,offset-0.1},{offset+0.1,offset-0.1},{offset+0.1,offset+0.1},{offset-0.1,offset+0.1},{offset-0.1,offset-0.1}})));
            }
            final Edge e = v.addEdge("knows", getVertex("uid", Math.max(0, i - 1)));
            e.property("text", "Vertex " + words[i % words.length]);
            e.property("name",words[i % words.length]);
            e.property("time", i);
            e.property("category", i % numCategories);
            e.property("group", i % numGroups);
            e.property("location", Geoshape.point(0.0 + offset, 0.0 + offset));
            if (i % 2 == 0) {
                e.property("boundary", Geoshape.line(Arrays.asList(new double[][] {
                        {offset-0.1, offset-0.1}, {offset+0.1, offset-0.1}, {offset+0.1, offset+0.1}, {offset-0.1, offset+0.1}})));
            } else {
                e.property("boundary", Geoshape.polygon(Arrays.asList(new double[][]
                        {{offset-0.1,offset-0.1},{offset+0.1,offset-0.1},{offset+0.1,offset+0.1},{offset-0.1,offset+0.1},{offset-0.1,offset-0.1}})));
            }
        }

        checkIndexingCounts(words, numV, originalNumV, true);

        //--------------

        // some indexing backends may guarantee only eventual consistency
        for (int retry = 0, status = 1; retry < RETRY_COUNT && status > 0; retry++) {
            clopen();
            try {
                checkIndexingCounts(words, numV, originalNumV, true);
                status = 0;
            } catch (final AssertionError e) {
                if (retry >= RETRY_COUNT-1) throw e;
                Thread.sleep(RETRY_INTERVAL);
            }
        }

        newTx();

        final int numDelete = 12;
        for (int i = numV - numDelete; i < numV; i++) {
            getVertex("uid", i).remove();
        }

        numV -= numDelete;

        checkIndexingCounts(words, numV, originalNumV, false);
    }

    private void checkIndexingCounts(String[] words, int numV, int originalNumV, boolean checkOrder) {
        for (final String word : words) {
            final int expectedSize = numV / words.length;
            assertCount(expectedSize, tx.query().has("text", Text.CONTAINS, word).vertices());
            assertCount(expectedSize, tx.query().has("text", Text.CONTAINS, word).edges());

            //Test ordering
            if (checkOrder) {
                for (final String orderKey : new String[]{"time", "category"}) {
                    for (final Order order : Order.values()) {
                        for (final JanusGraphQuery traversal : ImmutableList.of(
                            tx.query().has("text", Text.CONTAINS, word).orderBy(orderKey, order.getTP()),
                            tx.query().has("text", Text.CONTAINS, word).orderBy(orderKey, order.getTP())
                        )) {
                            verifyElementOrder(traversal.vertices(), orderKey, order, expectedSize);
                        }
                    }
                }
            }
        }

        assertCount(3, tx.query().has("group", 3).orderBy("time", asc).limit(3).vertices());
        assertCount(3, tx.query().has("group", 3).orderBy("time", desc).limit(3).edges());

        for (int i = 0; i < numV / 2; i += numV / 10) {
            assertCount(i, tx.query().has("time", Cmp.GREATER_THAN_EQUAL, i).has("time", Cmp.LESS_THAN, i + i).vertices());
            assertCount(i, tx.query().has("time", Cmp.GREATER_THAN_EQUAL, i).has("time", Cmp.LESS_THAN, i + i).edges());
        }

        for (int i = 0; i < numV; i += 5) {
            testGeo(i, originalNumV, numV);
        }

        //Queries combining mixed and composite indexes
        assertCount(4, tx.query().has("category", 1).interval("time", 10, 28).vertices());
        assertCount(4, tx.query().has("category", 1).interval("time", 10, 28).edges());

        assertCount(5, tx.query().has("time", Cmp.GREATER_THAN_EQUAL, 10).has("time", Cmp.LESS_THAN, 30).has("text", Text.CONTAINS, words[0]).vertices());
        final double offset = (19 * 50.0 / originalNumV);
        final double distance = Geoshape.point(0.0, 0.0).getPoint().distance(Geoshape.point(offset, offset).getPoint()) + 20;
        assertCount(5, tx.query().has("location", Geo.INTERSECT, Geoshape.circle(0.0, 0.0, distance)).has("text", Text.CONTAINS, words[0]).vertices());
        assertCount(5, tx.query().has("boundary", Geo.INTERSECT, Geoshape.circle(0.0, 0.0, distance)).has("text", Text.CONTAINS, words[0]).vertices());

        assertCount(numV, tx.query().vertices());
        assertCount(numV, tx.query().edges());

        assertCount(numV/words.length, tx.query().has("name", Cmp.GREATER_THAN_EQUAL, "world").vertices());
        assertCount(numV/words.length, tx.query().has("name", Cmp.GREATER_THAN_EQUAL, "world").edges());

        assertCount(0, tx.query().has("name", Cmp.GREATER_THAN, "world").vertices());
        assertCount(0, tx.query().has("name", Cmp.GREATER_THAN, "world").edges());

        assertCount(numV-numV/words.length, tx.query().has("name", Cmp.LESS_THAN, "world").vertices());
        assertCount(numV-numV/words.length, tx.query().has("name", Cmp.LESS_THAN, "world").edges());

        assertCount(numV, tx.query().has("name", Cmp.LESS_THAN_EQUAL, "world").vertices());
        assertCount(numV, tx.query().has("name", Cmp.LESS_THAN_EQUAL, "world").edges());
    }

    /**
     * A mixed index sorts by a Byte or a Short key, as by any other whole number, for a graph query and for a direct
     * index query. Elasticsearch failed such a sort, which JanusGraph gave an unmapped type of null.
     */
    @Test
    public void testMixedIndexOrdersByBytesAndShorts() {
        final PropertyKey tag = makeKey("tag", String.class);
        final PropertyKey small = makeKey("small", Byte.class);
        final PropertyKey medium = makeKey("medium", Short.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(tag, getStringMapping()).addKey(small).addKey(medium)
            .buildMixedIndex(INDEX);
        finishSchema();

        final Object min = tx.addVertex("tag", "t", "small", Byte.MIN_VALUE, "medium", Short.MIN_VALUE).id();
        final Object zero = tx.addVertex("tag", "t", "small", (byte) 0, "medium", (short) 0).id();
        final Object max = tx.addVertex("tag", "t", "small", Byte.MAX_VALUE, "medium", Short.MAX_VALUE).id();
        final Object minusOne = tx.addVertex("tag", "t", "small", (byte) -1, "medium", (short) -1).id();
        tx.commit();

        newTx();
        for (final String key : Arrays.asList("small", "medium")) {
            assertEquals(Arrays.asList(min, minusOne, zero, max),
                tx.traversal().V().has("tag", "t").order().by(key, asc).id().toList(), key);
            assertEquals(Arrays.asList(max, zero, minusOne, min),
                tx.traversal().V().has("tag", "t").order().by(key, desc).id().toList(), key);
            assertEquals(Arrays.asList(min, minusOne),
                tx.traversal().V().has("tag", "t").order().by(key, asc).limit(2).id().toList(), key);
            assertEquals(Arrays.asList(max, zero, minusOne, min),
                tx.indexQuery("mixed", "v.tag:t").orderBy(key, desc).vertexStream()
                    .map(result -> result.getElement().id()).collect(Collectors.toList()), key);
        }
    }

    /**
     * A comparison of decimals finds what it finds in memory, as Cmp.test has it, on every index: a bound at either
     * zero finds the same elements, as a comparison holds -0.0 and 0.0 equal and only equality tells them apart, while
     * the indexes order -0.0 below 0.0; NaN, which they order above positive infinity, equals NaN alone and compares to
     * no other value; and an infinity is beyond every other value. Elasticsearch, which holds neither NaN nor the
     * infinities, compares its values with them too.
     */
    @Test
    public void testComparisonsOfDecimalsFindWhatTheyFindInMemory() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey dbl = makeKey("dbl", Double.class);
        final PropertyKey flt = makeKey("flt", Float.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(dbl).addKey(flt)
            .buildMixedIndex(INDEX);
        finishSchema();

        final List<Double> values = new ArrayList<>(Arrays.asList(-0.0, 0.0, -1.5, 1.5));
        if (supportsNonFiniteDecimals()) {
            values.addAll(Arrays.asList(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, Double.NaN));
        }
        final Map<Object, Double> doubles = new HashMap<>();
        final Map<Object, Float> floats = new HashMap<>();
        for (final double value : values) {
            final Object id = tx.addVertex("kind", "k", "dbl", value, "flt", (float) value).id();
            doubles.put(id, value);
            floats.put(id, (float) value);
        }
        //A document without either key, which no comparison finds
        final Object without = tx.addVertex("kind", "k").id();
        doubles.put(without, null);
        floats.put(without, null);
        clopen();

        for (final double bound : new double[]{0.0, -0.0, 1.5, -1.5, Double.POSITIVE_INFINITY,
                Double.NEGATIVE_INFINITY, Double.NaN}) {
            for (final Cmp relation : Cmp.values()) {
                assertDecimalsFound(doubles, "dbl", relation, bound);
                assertDecimalsFound(floats, "flt", relation, (float) bound);
            }
        }
        //The mixed index answers them alone, without memory
        newTx();
        evaluateQuery(tx.query().has("dbl", Cmp.LESS_THAN, 0.0), ElementCategory.VERTEX,
            supportsNonFiniteDecimals() ? 2 : 1, new boolean[]{true, true}, "mixed");
    }

    //Whether the index holds the decimals which aren't finite, NaN and the infinities, which Elasticsearch rejects
    protected boolean supportsNonFiniteDecimals() {
        return true;
    }

    //The vertices which a comparison of the key finds, and their count, against those whose value passes it in memory
    private void assertDecimalsFound(Map<Object, ? extends Number> values, String key, Cmp relation, Number bound) {
        final Set<Object> expected = values.entrySet().stream().filter(e -> relation.test(e.getValue(), bound))
            .map(Map.Entry::getKey).collect(Collectors.toSet());
        final GraphTraversalSource g = tx.traversal();
        final String message = key + " " + relation + " " + bound;
        assertEquals(expected, g.V().has(key, new P<>(relation, bound)).id().toSet(), message);
        assertEquals((long) expected.size(), g.V().has(key, new P<>(relation, bound)).count().next(), message);
    }

    /**
     * Tests indexing boolean
     */
    @Test
    public void testBooleanIndexing() {
        final PropertyKey name = makeKey("visible", Boolean.class);
        mgmt.buildIndex("booleanIndex", Vertex.class).
                addKey(name).buildMixedIndex(INDEX);
        finishSchema();
        clopen();

        final JanusGraphVertex v1 = graph.addVertex();
        v1.property("visible", true);

        final JanusGraphVertex v2 = graph.addVertex();
        v2.property("visible", false);

        assertCount(2, graph.vertices());
        assertEquals(v1, getOnlyVertex(graph.query().has("visible", true)));
        assertEquals(v2, getOnlyVertex(graph.query().has("visible", false)));
        assertEquals(v2, getOnlyVertex(graph.query().has("visible", Cmp.NOT_EQUAL, true)));
        assertEquals(v1, getOnlyVertex(graph.query().has("visible", Cmp.NOT_EQUAL, false)));

        clopen();//Flush the index
        assertCount(2, graph.vertices());
        assertEquals(v1, getOnlyVertex(graph.query().has("visible", true)));
        assertEquals(v2, getOnlyVertex(graph.query().has("visible", false)));
        assertEquals(v2, getOnlyVertex(graph.query().has("visible", Cmp.NOT_EQUAL, true)));
        assertEquals(v1, getOnlyVertex(graph.query().has("visible", Cmp.NOT_EQUAL, false)));
    }


    /**
     * Tests indexing dates
     */
    @Test
    public void testDateIndexing() {
        final PropertyKey name = makeKey("date", Date.class);
        mgmt.buildIndex("dateIndex", Vertex.class).
                addKey(name).buildMixedIndex(INDEX);
        finishSchema();
        clopen();

        final JanusGraphVertex v1 = graph.addVertex();
        v1.property("date", new Date(1));

        final JanusGraphVertex v2 = graph.addVertex();
        v2.property("date", new Date(2000));


        assertEquals(v1, getOnlyVertex(graph.query().has("date", Cmp.EQUAL, new Date(1))));
        assertEquals(v2, getOnlyVertex(graph.query().has("date", Cmp.GREATER_THAN, new Date(1))));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("date", Cmp.GREATER_THAN_EQUAL, new Date(1)).vertices()));
        assertEquals(v1, getOnlyVertex(graph.query().has("date", Cmp.LESS_THAN, new Date(2000))));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("date", Cmp.LESS_THAN_EQUAL, new Date(2000)).vertices()));
        assertEquals(v2, getOnlyVertex(graph.query().has("date", Cmp.NOT_EQUAL, new Date(1))));

        clopen();//Flush the index
        assertEquals(v1, getOnlyVertex(graph.query().has("date", Cmp.EQUAL, new Date(1))));
        assertEquals(v2, getOnlyVertex(graph.query().has("date", Cmp.GREATER_THAN, new Date(1))));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("date", Cmp.GREATER_THAN_EQUAL, new Date(1)).vertices()));
        assertEquals(v1, getOnlyVertex(graph.query().has("date", Cmp.LESS_THAN, new Date(2000))));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("date", Cmp.LESS_THAN_EQUAL, new Date(2000)).vertices()));
        assertEquals(v2, getOnlyVertex(graph.query().has("date", Cmp.NOT_EQUAL, new Date(1))));


    }


    /**
     * Tests indexing instants
     */
    @Test
    public void testInstantIndexing() {
        final PropertyKey name = makeKey("instant", Instant.class);
        mgmt.buildIndex("instantIndex", Vertex.class).
                addKey(name).buildMixedIndex(INDEX);
        finishSchema();
        clopen();
        Instant firstTimestamp = Instant.ofEpochMilli(1);
        final Instant secondTimestamp = Instant.ofEpochMilli(2000);

        JanusGraphVertex v1 = graph.addVertex();
        v1.property("instant", firstTimestamp);

        final JanusGraphVertex v2 = graph.addVertex();
        v2.property("instant", secondTimestamp);

        testInstant(firstTimestamp, secondTimestamp, v1, v2);

        firstTimestamp = Instant.ofEpochSecond(0, 1);
        v1 = (JanusGraphVertex) graph.vertices(v1.id()).next();
        v1.property("instant", firstTimestamp);
        if (indexFeatures.supportsNanoseconds()) {
            testInstant(firstTimestamp, secondTimestamp, v1, v2);
        } else {
            clopen();//Flush the index
            try {
                assertEquals(v1, getOnlyVertex(graph.query().has("instant", Cmp.EQUAL, firstTimestamp)));
                fail("Should have failed to update the index");
            } catch (final Exception ignored) {

            }
        }

    }

    private void testInstant(Instant firstTimestamp, Instant secondTimestamp, JanusGraphVertex v1, JanusGraphVertex v2) {
        assertEquals(v1, getOnlyVertex(graph.query().has("instant", Cmp.EQUAL, firstTimestamp)));
        assertEquals(v2, getOnlyVertex(graph.query().has("instant", Cmp.GREATER_THAN, firstTimestamp)));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("instant", Cmp.GREATER_THAN_EQUAL, firstTimestamp).vertices()));
        assertEquals(v1, getOnlyVertex(graph.query().has("instant", Cmp.LESS_THAN, secondTimestamp)));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("instant", Cmp.LESS_THAN_EQUAL, secondTimestamp).vertices()));
        assertEquals(v2, getOnlyVertex(graph.query().has("instant", Cmp.NOT_EQUAL, firstTimestamp)));


        clopen();//Flush the index
        assertEquals(v1, getOnlyVertex(graph.query().has("instant", Cmp.EQUAL, firstTimestamp)));
        assertEquals(v2, getOnlyVertex(graph.query().has("instant", Cmp.GREATER_THAN, firstTimestamp)));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("instant", Cmp.GREATER_THAN_EQUAL, firstTimestamp).vertices()));
        assertEquals(v1, getOnlyVertex(graph.query().has("instant", Cmp.LESS_THAN, secondTimestamp)));
        assertEquals(Sets.newHashSet(v1, v2), Sets.newHashSet(graph.query().has("instant", Cmp.LESS_THAN_EQUAL, secondTimestamp).vertices()));
        assertEquals(v2, getOnlyVertex(graph.query().has("instant", Cmp.NOT_EQUAL, firstTimestamp)));
    }

    /**
     * Tests indexing boolean
     */
    @Test
    public void testUUIDIndexing() {
        final PropertyKey name = makeKey("uid", UUID.class);
        mgmt.buildIndex("uuidIndex", Vertex.class).
                addKey(name).buildMixedIndex(INDEX);
        finishSchema();
        clopen();

        final UUID uid1 = UUID.randomUUID();
        final UUID uid2 = UUID.randomUUID();

        final JanusGraphVertex v1 = graph.addVertex();
        v1.property("uid", uid1);

        final JanusGraphVertex v2 = graph.addVertex();
        v2.property("uid", uid2);

        assertCount(2, graph.query().vertices());
        assertEquals(v1, getOnlyVertex(graph.query().has("uid", uid1)));
        assertEquals(v2, getOnlyVertex(graph.query().has("uid", uid2)));

        assertEquals(v2, getOnlyVertex(graph.query().has("uid", Cmp.NOT_EQUAL, uid1)));
        assertEquals(v1, getOnlyVertex(graph.query().has("uid", Cmp.NOT_EQUAL, uid2)));

        clopen();//Flush the index
        assertCount(2, graph.query().vertices());
        assertEquals(v1, getOnlyVertex(graph.query().has("uid", uid1)));
        assertEquals(v2, getOnlyVertex(graph.query().has("uid", uid2)));

        assertEquals(v2, getOnlyVertex(graph.query().has("uid", Cmp.NOT_EQUAL, uid1)));
        assertEquals(v1, getOnlyVertex(graph.query().has("uid", Cmp.NOT_EQUAL, uid2)));

    }

    /**
     * UUIDs come in the order of their string forms, by which Elasticsearch, OpenSearch and Solr sort them: by their
     * bits as unsigned numbers, where UUID.compareTo compares them as signed numbers. So the transaction's new vertices
     * come where the index puts the others, a key which no index holds is sorted in the same order, and so are the
     * ranges of UUIDs, which JanusGraph checks itself, as no index answers them: keyset paging comes through them all.
     */
    @Test
    public void testUUIDsAreOrderedAsTheirStringForms() {
        final PropertyKey tag = makeKey("tag", String.class);
        final PropertyKey uid = makeKey("uid", UUID.class);
        makeKey("unindexedUid", UUID.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(tag, getStringMapping()).addKey(uid).buildMixedIndex(INDEX);
        finishSchema();
        //The first digit of either half of each UUID from 8 up, or below it
        final List<UUID> byString = Arrays.asList(UUID.fromString("00000000-0000-0000-0000-000000000001"),
            UUID.fromString("12345678-0000-0000-7fff-ffffffffffff"),
            UUID.fromString("12345678-0000-0000-8000-000000000000"),
            UUID.fromString("7fffffff-ffff-ffff-ffff-ffffffffffff"),
            UUID.fromString("80000000-0000-0000-0000-000000000000"),
            UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"));
        for (int i = 0; i < byString.size(); i += 2) {
            tx.addVertex("tag", "t", "uid", byString.get(i), "unindexedUid", byString.get(i));
        }
        clopen();
        final GraphTraversalSource g = tx.traversal();
        for (int i = 1; i < byString.size(); i += 2) {
            tx.addVertex("tag", "t", "uid", byString.get(i), "unindexedUid", byString.get(i));
        }
        final List<UUID> reversed = ImmutableList.copyOf(byString).reverse();
        for (final String key : Arrays.asList("uid", "unindexedUid")) {
            //Sorted by the index, with the new vertices merged in, or in memory, by a key which no index holds or which
            //the index can't sort by, as Lucene can't by a UUID key
            assertEquals(byString, g.V().has("tag", "t").order().by(key, asc).values(key).toList(), key);
            assertEquals(byString.subList(0, 3), g.V().has("tag", "t").order().by(key, asc).limit(3).values(key)
                .toList(), key);
            assertEquals(reversed.subList(0, 3), g.V().has("tag", "t").order().by(key, desc).limit(3).values(key)
                .toList(), key);
            //Ranges in the same order
            assertEquals(byString.subList(2, 6), g.V().has("tag", "t").has(key, P.gt(byString.get(1)))
                .order().by(key, asc).values(key).toList(), key);
            assertEquals(byString.subList(1, 3), g.V().has("tag", "t")
                .has(key, P.between(byString.get(1), byString.get(3))).order().by(key, asc).values(key).toList(), key);
            //Keyset paging, each page from the last UUID of the page before
            final List<UUID> paged = new ArrayList<>();
            List<UUID> page = g.V().has("tag", "t").order().by(key, asc).limit(2).<UUID>values(key).toList();
            for (int i = 0; !page.isEmpty(); i++) {
                assertTrue(i < 10, "pages without end: " + paged);
                paged.addAll(page);
                page = g.V().has("tag", "t").has(key, P.gt(page.get(page.size() - 1))).order().by(key, asc).limit(2)
                    .<UUID>values(key).toList();
            }
            assertEquals(byString, paged, key);
        }
    }

    /**
     * An index which sorts by a UUID key puts the elements without the key last, whichever the direction, as
     * JanusGraph does where it orders elements itself, so that the transaction's new vertices are merged in where they
     * belong. Solr put them first when ascending, as the uuid field type of its schema didn't sort them last. A graph
     * query keeps the elements without the key; a traversal is checked on the elements which have it.
     */
    @Test
    public void testOrderByUUIDPutsElementsWithoutTheKeyLast() {
        final PropertyKey tag = makeKey("tag", String.class);
        final PropertyKey uid = makeKey("uid", UUID.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(tag, getStringMapping()).addKey(uid).buildMixedIndex(INDEX);
        finishSchema();
        final Object first = tx.addVertex("tag", "t", "uid", UUID.fromString("00000000-0000-0000-0000-000000000001"))
            .id();
        final Object without = tx.addVertex("tag", "t").id();
        tx.commit();

        newTx();
        final Object last = tx.addVertex("tag", "t", "uid", UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"))
            .id();
        assertEquals(Arrays.asList(first, last),
            idsOfVerticesOf(tx.query().has("tag", "t").orderBy("uid", asc).limit(2)));
        assertEquals(Arrays.asList(first, last, without),
            idsOfVerticesOf(tx.query().has("tag", "t").orderBy("uid", asc)));
        assertEquals(Arrays.asList(last, first, without),
            idsOfVerticesOf(tx.query().has("tag", "t").orderBy("uid", desc)));
        final GraphTraversalSource g = tx.traversal();
        assertEquals(Arrays.asList(first, last),
            g.V().has("tag", "t").has("uid").order().by("uid", asc).id().toList());
        assertEquals(Arrays.asList(last, first),
            g.V().has("tag", "t").has("uid").order().by("uid", desc).id().toList());
    }

    private static List<Object> idsOfVerticesOf(JanusGraphQuery<?> query) {
        final List<Object> ids = new ArrayList<>();
        query.vertices().forEach(vertex -> ids.add(vertex.id()));
        return ids;
    }


    /**
     * Tests conditional indexing and the different management features
     */
    @Test
    public void testConditionalIndexing() {
        PropertyKey name = makeKey("name", String.class);
        PropertyKey weight = makeKey("weight", Double.class);
        PropertyKey text = makeKey("text", String.class);

        VertexLabel person = mgmt.makeVertexLabel("person").make();
        VertexLabel org = mgmt.makeVertexLabel("org").make();

        JanusGraphIndex index1 = mgmt.buildIndex("index1", Vertex.class).
                addKey(name, getStringMapping()).buildMixedIndex(INDEX);
        JanusGraphIndex index2 = mgmt.buildIndex("index2", Vertex.class).indexOnly(person).
                addKey(text, getTextMapping()).addKey(weight).buildMixedIndex(INDEX);
        JanusGraphIndex index3 = mgmt.buildIndex("index3", Vertex.class).indexOnly(org).
                addKey(text, getTextMapping()).addKey(weight).buildMixedIndex(INDEX);

        // ########### INSPECTION & FAILURE ##############
        assertTrue(mgmt.containsGraphIndex("index1"));
        assertFalse(mgmt.containsGraphIndex("index"));
        assertCount(3, mgmt.getGraphIndexes(Vertex.class));
        assertNull(mgmt.getGraphIndex("indexx"));

        name = mgmt.getPropertyKey("name");
        weight = mgmt.getPropertyKey("weight");
        text = mgmt.getPropertyKey("text");
        person = mgmt.getVertexLabel("person");
        org = mgmt.getVertexLabel("org");
        index1 = mgmt.getGraphIndex("index1");
        index2 = mgmt.getGraphIndex("index2");
        index3 = mgmt.getGraphIndex("index3");

        assertTrue(Vertex.class.isAssignableFrom(index1.getIndexedElement()));
        assertEquals("index2", index2.name());
        assertEquals(INDEX, index3.getBackingIndex());
        assertFalse(index2.isUnique());
        assertEquals(2, index3.getFieldKeys().length);
        assertEquals(1, index1.getFieldKeys().length);
        assertEquals(3, index3.getParametersFor(text).length);
        assertEquals(2, index3.getParametersFor(weight).length);

        try {
            //Already exists
            mgmt.buildIndex("index2", Vertex.class).addKey(weight).buildMixedIndex(INDEX);
            fail();
        } catch (final IllegalArgumentException ignored) {
        }
        try {
            //Already exists
            mgmt.buildIndex("index2", Vertex.class).addKey(weight).buildCompositeIndex();
            fail();
        } catch (final IllegalArgumentException ignored) {
        }
        try {
            //Key is already added
            mgmt.addIndexKey(index2, weight);
            fail();
        } catch (final IllegalArgumentException ignored) {
        }

        finishSchema();
        clopen();

        // ########### INSPECTION & FAILURE (copied from above) ##############
        assertTrue(mgmt.containsGraphIndex("index1"));
        assertFalse(mgmt.containsGraphIndex("index"));
        assertCount(3, mgmt.getGraphIndexes(Vertex.class));
        assertNull(mgmt.getGraphIndex("indexx"));

        name = mgmt.getPropertyKey("name");
        weight = mgmt.getPropertyKey("weight");
        text = mgmt.getPropertyKey("text");
        person = mgmt.getVertexLabel("person");
        org = mgmt.getVertexLabel("org");
        index1 = mgmt.getGraphIndex("index1");
        index2 = mgmt.getGraphIndex("index2");
        index3 = mgmt.getGraphIndex("index3");

        assertTrue(Vertex.class.isAssignableFrom(index1.getIndexedElement()));
        assertEquals("index2", index2.name());
        assertEquals(INDEX, index3.getBackingIndex());
        assertFalse(index2.isUnique());
        assertEquals(2, index3.getFieldKeys().length);
        assertEquals(1, index1.getFieldKeys().length);
        assertEquals(3, index3.getParametersFor(text).length);
        assertEquals(2, index3.getParametersFor(weight).length);

        try {
            //Already exists
            mgmt.buildIndex("index2", Vertex.class).addKey(weight).buildMixedIndex(INDEX);
            fail();
        } catch (final IllegalArgumentException ignored) {
        }
        try {
            //Already exists
            mgmt.buildIndex("index2", Vertex.class).addKey(weight).buildCompositeIndex();
            fail();
        } catch (final IllegalArgumentException ignored) {
        }
        try {
            //Key is already added
            mgmt.addIndexKey(index2, weight);
            fail();
        } catch (final IllegalArgumentException ignored) {
        }


        // ########### TRANSACTIONAL ##############
        weight = tx.getPropertyKey("weight");


        final int numV = 200;
        final String[] strings = {"houseboat", "humanoid", "differential", "extraordinary"};
        final String[] stringsTwo = new String[strings.length];
        for (int i = 0; i < strings.length; i++) stringsTwo[i] = strings[i] + " " + strings[i];
        final int modulo = 5;
        assertEquals(0, numV % (modulo * strings.length * 2));

        for (int i = 0; i < numV; i++) {
            final JanusGraphVertex v = tx.addVertex(i % 2 == 0 ? "person" : "org");
            v.property("name", strings[i % strings.length]);
            v.property("text", strings[i % strings.length]);
            v.property("weight", (i % modulo) + 0.5);
        }

        //########## QUERIES ################
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index2.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has(LABEL_NAME, Cmp.EQUAL, "person").orderBy("weight", desc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, weight, Order.DESC, index2.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[3]).has(LABEL_NAME, Cmp.EQUAL, "org"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index3.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[1]).has(LABEL_NAME, Cmp.EQUAL, "org").orderBy("weight", desc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, weight, Order.DESC, index3.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has("weight", Cmp.EQUAL, 2.5).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / (modulo * strings.length), new boolean[]{true, true}, index2.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[2]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true}, index1.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[3]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                0, new boolean[]{false, true}, index1.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index1.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[2]).has("text", Text.CONTAINS, strings[2]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index1.name(), index2.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]).has("text", Text.CONTAINS, strings[0]).has(LABEL_NAME, Cmp.EQUAL, "person").orderBy("weight", asc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, weight, Order.ASC, index1.name(), index2.name());

        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true});
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).orderBy("weight", asc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, false}, weight, Order.ASC);

        clopen();
        weight = tx.getPropertyKey("weight");

        //########## QUERIES (copied from above) ################
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index2.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has(LABEL_NAME, Cmp.EQUAL, "person").orderBy("weight", desc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, weight, Order.DESC, index2.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[3]).has(LABEL_NAME, Cmp.EQUAL, "org"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index3.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[1]).has(LABEL_NAME, Cmp.EQUAL, "org").orderBy("weight", desc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, weight, Order.DESC, index3.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has("weight", Cmp.EQUAL, 2.5).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / (modulo * strings.length), new boolean[]{true, true}, index2.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[2]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true}, index1.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[3]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                0, new boolean[]{false, true}, index1.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index1.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[2]).has("text", Text.CONTAINS, strings[2]).has(LABEL_NAME, Cmp.EQUAL, "person"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, index1.name(), index2.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]).has("text", Text.CONTAINS, strings[0]).has(LABEL_NAME, Cmp.EQUAL, "person").orderBy("weight", asc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, weight, Order.ASC, index1.name(), index2.name());

        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true});
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).orderBy("weight", asc), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, false}, weight, Order.ASC);
    }

    @Test
    public void testGraphCentricQueryProfiling() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey prop = makeKey("prop", String.class);
        final PropertyKey description = makeKey("desc", String.class);
        final PropertyKey pet = makeKey("pet", String.class);
        final PropertyKey height = makeKey("height", Integer.class);
        final PropertyKey weight = makeKey("weight", Float.class);
        mgmt.buildIndex("mixed", Vertex.class)
            .addKey(name, Mapping.STRING.asParameter())
            .addKey(prop, Mapping.STRING.asParameter())
            .addKey(height)
            .addKey(weight)
            .buildMixedIndex(INDEX);
        mgmt.buildIndex("mi", Vertex.class).addKey(description).addKey(pet).buildMixedIndex(INDEX2);
        finishSchema();

        tx.addVertex("name", "bob", "prop", "val", "desc", "he likes coding", "pet", "he likes dogs", "age", 20, "height", 170, "weight", 72.3);
        tx.addVertex("name", "bob", "prop", "val2", "desc", "he likes coding", "pet", "he likes cats", "age", 25, "height", 175, "weight", 102.5);
        tx.addVertex("name", "alex", "prop", "val", "desc", "he likes debugging", "pet", "he likes cats", "age", 20, "height", 190, "weight", 55.3);
        tx.commit();

        // satisfied by a single graph-centric query which is satisfied by a single mixed index query
        if (indexFeatures.supportNotQueryNormalForm()) {
            newTx();
            assertEquals(3, tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).count().next());
            assertEquals(3, tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).toList().size());
            assertEquals(190, tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).values("height").max().next());
            assertEquals(25, tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).values("age").max().next());
            assertEquals(170, tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).values("height").min().next());
            assertEquals(102.5, ((Number) tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).values("weight").max().next()).doubleValue(), 0.001);
            assertEquals(55.3, ((Number) tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).values("weight").min().next()).doubleValue(), 0.001);
            // since TinkerPop 3.8 sum() retains the number type of the stream (promoted by bulking), so compare the numeric value only
            assertEquals(535L, ((Number) tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).values("height").sum().next()).longValue());
            assertEquals(535.0/3, tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val")).values("height").mean().next());
            Metrics mMixedOr = tx.traversal().V().or(__.has("name", "bob"), __.has("prop", "val"))
                .profile().next().getMetrics(0);
            assertEquals("Or(JanusGraphStep([],[name.eq(bob)]),JanusGraphStep([],[prop.eq(val)]))", mMixedOr.getName());
            assertTrue(mMixedOr.getDuration(TimeUnit.MICROSECONDS) > 0);
            assertEquals(2, mMixedOr.getNested().size());
            Metrics nested = (Metrics) mMixedOr.getNested().toArray()[0];
            assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
            assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
            nested = (Metrics) mMixedOr.getNested().toArray()[1];
            assertEquals(QueryProfiler.GRAPH_CENTRIC_QUERY, nested.getName());
            assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
            Map<String, String> annotations = new HashMap() {{
                put("condition", "((name = bob) OR (prop = val))");
                put("orders", "[]");
                put("isFitted", "true");
                put("isOrdered", "true");
                put("query", "[((name = bob) OR (prop = val))]:mixed");
                put("index", "mixed");
                put("index_impl", "search");
            }};
            assertEquals(annotations, nested.getAnnotations());

            // multiple or clause satisfied by a single graph-centric query which is satisfied by a single mixed index query
            newTx();
            assertEquals(1, tx.traversal().V()
                    .or(__.has("name", "bob"), __.has("prop", "val2"))
                    .or(__.has("name", "alex"), __.has("prop", "val"))
                    .count().next());
            assertEquals(1, tx.traversal().V()
                    .or(__.has("name", "bob"), __.has("prop", "val2"))
                    .or(__.has("name", "alex"), __.has("prop", "val"))
                    .toList().size());
            final Metrics mMixedOr2 = tx.traversal().V()
                    .or(__.has("name", "bob"), __.has("prop", "val2"))
                    .or(__.has("name", "alex"), __.has("prop", "val"))
                    .profile().next().getMetrics(0);
            assertEquals("Or(JanusGraphStep([],[name.eq(bob)]),JanusGraphStep([],[prop.eq(val2)])).Or(JanusGraphStep([],[name.eq(alex)]),JanusGraphStep([],[prop.eq(val)]))", mMixedOr2.getName());
            assertTrue(mMixedOr2.getDuration(TimeUnit.MICROSECONDS) > 0);
            assertEquals(2, mMixedOr2.getNested().size());
            nested = (Metrics) mMixedOr2.getNested().toArray()[0];
            assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
            assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
            nested = (Metrics) mMixedOr2.getNested().toArray()[1];
            assertEquals(QueryProfiler.GRAPH_CENTRIC_QUERY, nested.getName());
            assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
            annotations = new HashMap() {{
                put("condition", "((name = bob OR prop = val2) AND (name = alex OR prop = val))");
                put("orders", "[]");
                put("isFitted", "true");
                put("isOrdered", "true");
                put("query", "[((name = bob OR prop = val2) AND (name = alex OR prop = val))]:mixed");
                put("index", "mixed");
                put("index_impl", "search");
            }};
            assertEquals(annotations, nested.getAnnotations());

            // multiple or clause satisfied by a single graph-centric query which is satisfied by union of two mixed index queries
            newTx();
            assertEquals(2, tx.traversal().V()
                    .or(__.has("name", "alex"), __.has("prop", "val2"))
                    .or(__.has("desc", Text.textContains("coding")), __.has("pet", Text.textContains("cats")))
                    .count().next());
            assertEquals(2, tx.traversal().V()
                    .or(__.has("name", "alex"), __.has("prop", "val2"))
                    .or(__.has("desc", Text.textContains("coding")), __.has("pet", Text.textContains("cats")))
                    .toList().size());
            final Metrics mMixedOr3 = tx.traversal().V()
                    .or(__.has("name", "alex"), __.has("prop", "val2"))
                    .or(__.has("desc", Text.textContains("coding")), __.has("pet", Text.textContains("cats")))
                    .profile().next().getMetrics(0);
            assertEquals("Or(JanusGraphStep([],[name.eq(alex)]),JanusGraphStep([],[prop.eq(val2)])).Or(JanusGraphStep([],[desc.textContains(coding)]),JanusGraphStep([],[pet.textContains(cats)]))", mMixedOr3.getName());
            assertTrue(mMixedOr3.getDuration(TimeUnit.MICROSECONDS) > 0);
            assertEquals(2, mMixedOr3.getNested().size());
            nested = (Metrics) mMixedOr3.getNested().toArray()[0];
            assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
            assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
            nested = (Metrics) mMixedOr3.getNested().toArray()[1];
            assertEquals(QueryProfiler.GRAPH_CENTRIC_QUERY, nested.getName());
            assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
            Map<String, Object> metricsAnnotations = nested.getAnnotations();
            assertEquals(5, metricsAnnotations.size());
            assertEquals("((name = alex OR prop = val2) AND (desc textContains coding OR pet textContains cats))", metricsAnnotations.get("condition"));
            assertEquals("[]", metricsAnnotations.get("orders"));
            assertEquals("true", metricsAnnotations.get("isFitted"));
            assertEquals("true", metricsAnnotations.get("isOrdered"));
            assertTrue(metricsAnnotations.get("query").equals("[mixed:[((name = alex OR prop = val2))]:mixed, mi:[((desc textContains coding OR pet textContains cats))]:mi]") ||
                metricsAnnotations.get("query").equals("[mi:[((desc textContains coding OR pet textContains cats))]:mi, mixed:[((name = alex OR prop = val2))]:mixed]"),
                metricsAnnotations.get("query").toString());
        }

        // satisfied by two graph-centric queries, one is mixed index query and the other one is full scan
        newTx();
        assertEquals(3, tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20)).count().next());
        assertEquals(3, tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20)).order().by("age").count().next());
        assertEquals(3, tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20)).toList().size());
        assertEquals(190, tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20)).values("height").max().next());
        assertEquals(170, tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20)).values("height").min().next());
        assertEquals(535L, ((Number) tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20)).values("height").sum().next()).longValue());
        assertEquals(535.0/3, tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20)).values("height").mean().next());
        Metrics mMixedOr = tx.traversal().V().or(__.has("name", "bob"), __.has("age", 20))
            .profile().next().getMetrics(0);
        assertEquals("Or(JanusGraphStep([],[name.eq(bob)]),JanusGraphStep([],[age.eq(20)]))", mMixedOr.getName());
        assertTrue(mMixedOr.getDuration(TimeUnit.MICROSECONDS) > 0);
        assertEquals(5, mMixedOr.getNested().size());
        Metrics nested = (Metrics) mMixedOr.getNested().toArray()[0];
        // it first tries constructing a single graph centric query but fails (no suitable index to cover the OR condition)
        assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        nested = (Metrics) mMixedOr.getNested().toArray()[1];
        assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        nested = (Metrics) mMixedOr.getNested().toArray()[2];
        assertEquals(QueryProfiler.GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        String nameKey = getStringField("name");
        Map<String, String> annotations = new HashMap() {{
            put("condition", "(name = bob)");
            put("orders", "[]");
            put("isFitted", "true");
            put("isOrdered", "true");
            put("query", String.format("[(%s = bob)]:mixed", nameKey));
            put("index", "mixed");
            put("index_impl", "search");
        }};
        assertEquals(annotations, nested.getAnnotations());
        nested = (Metrics) mMixedOr.getNested().toArray()[3];
        assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        nested = (Metrics) mMixedOr.getNested().toArray()[4];
        assertEquals(QueryProfiler.GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        annotations = new HashMap() {{
            put("condition", "(age = 20)");
            put("orders", "[]");
            put("isFitted", "false");
            put("isOrdered", "true");
            put("query", "[]");
        }};
        assertEquals(annotations, nested.getAnnotations());
        nested = (Metrics) nested.getNested().toArray()[0];
        final Map<String, String> fullScanAnnotations = new HashMap() {{
            put("query", "[]");
            put("fullscan", "true");
            put("condition", "VERTEX");
        }};
        assertEquals(fullScanAnnotations, nested.getAnnotations());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);

        // satisfied by a single graph-centric query which is satisfied by a single mixed index query
        newTx();
        assertEquals(1, tx.traversal().V().has("name", "bob").has("prop", "val").count().next());
        assertEquals(1, tx.traversal().V().has("name", "bob").has("prop", "val").toList().size());
        assertEquals(170, tx.traversal().V().has("name", "bob").has("prop", "val").values("height").max().next());
        assertEquals(170, tx.traversal().V().has("name", "bob").has("prop", "val").values("height").min().next());
        assertEquals(170L, ((Number) tx.traversal().V().has("name", "bob").has("prop", "val").values("height").sum().next()).longValue());
        assertEquals(170.0, tx.traversal().V().has("name", "bob").has("prop", "val").values("height").mean().next());
        assertEquals(174.8, (double)tx.traversal().V().has("name", "bob").values("weight").sum().next(), 0.001);
        Metrics mMixedAnd = tx.traversal().V().has("name", "bob").has("prop", "val")
            .profile().next().getMetrics(0);
        assertEquals("JanusGraphStep([],[name.eq(bob), prop.eq(val)])", mMixedAnd.getName());
        assertTrue(mMixedAnd.getDuration(TimeUnit.MICROSECONDS) > 0);
        assertEquals(2, mMixedAnd.getNested().size());
        nested = (Metrics) mMixedAnd.getNested().toArray()[0];
        assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        nested = (Metrics) mMixedAnd.getNested().toArray()[1];
        assertEquals(QueryProfiler.GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        String propKey = getStringField("prop");
        annotations = new HashMap() {{
            put("condition", "(name = bob AND prop = val)");
            put("orders", "[]");
            put("isFitted", "true");
            put("isOrdered", "true");
            put("query", String.format("[(%s = bob AND %s = val)]:mixed", nameKey, propKey));
            put("index", "mixed");
            put("index_impl", "search");
        }};
        assertEquals(annotations, nested.getAnnotations());

        // satisfied by a single graph centric query which is satisfied by union of two mixed index queries
        newTx();
        assertEquals(1, tx.traversal().V().has("name", "bob").has("prop", "val").count().next());
        assertEquals(1, tx.traversal().V().has("name", "bob").has("prop", "val").toList().size());
        assertEquals(170, tx.traversal().V().has("name", "bob").has("prop", "val").values("height").max().next());
        assertEquals(170, tx.traversal().V().has("name", "bob").has("prop", "val").values("height").min().next());
        assertEquals(170L, ((Number) tx.traversal().V().has("name", "bob").has("prop", "val").values("height").sum().next()).longValue());
        assertEquals(170.0, tx.traversal().V().has("name", "bob").has("prop", "val").values("height").mean().next());
        final Metrics mMixedAnd2 = tx.traversal().V().has("name", "bob").has("prop", "val")
            .has("desc", Text.textContains("coding")).profile().next().getMetrics(0);
        assertEquals("JanusGraphStep([],[name.eq(bob), prop.eq(val), desc.textContains(coding)])", mMixedAnd2.getName());
        assertTrue(mMixedAnd2.getDuration(TimeUnit.MICROSECONDS) > 0);
        assertEquals(2, mMixedAnd2.getNested().size());
        nested = (Metrics) mMixedAnd2.getNested().toArray()[0];
        assertEquals(QueryProfiler.CONSTRUCT_GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        nested = (Metrics) mMixedAnd2.getNested().toArray()[1];
        assertEquals(QueryProfiler.GRAPH_CENTRIC_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        String descKey = getTextField("desc");
        annotations = new HashMap() {{
            put("condition", "(name = bob AND prop = val AND desc textContains coding)");
            put("orders", "[]");
            put("isFitted", "true");
            put("isOrdered", "true");
            put("query", String.format("[mixed:[(%s = bob AND %s = val)]:mixed, mi:[(%s textContains coding)]:mi]", nameKey, propKey, descKey));
        }};
        assertEquals(annotations, nested.getAnnotations());
    }

    @Test
    public void testIndexSelectStrategy() {
        final PropertyKey name = makeKey("name", String.class);
        final JanusGraphIndex compositeNameIndex = mgmt.buildIndex("composite", Vertex.class).addKey(name).buildCompositeIndex();
        compositeNameIndex.name();

        final PropertyKey prop = makeKey("prop", String.class);
        final JanusGraphIndex mixedIndex = mgmt.buildIndex("mixed", Vertex.class)
            .addKey(name, Mapping.STRING.asParameter())
            .addKey(prop, Mapping.STRING.asParameter()).buildMixedIndex(INDEX);
        mixedIndex.name();
        finishSchema();

        // best combination is to pick up only 1 index (mixed index), however, greedy based approximate algorithm
        // picks up 2 indexes (composite index + mixed index)

        // use default config
        assertEquals(1, getIndexSelectResultNum());

        // use full class name
        assertEquals(1, getIndexSelectResultNum(option(INDEX_SELECT_STRATEGY),
            ThresholdBasedIndexSelectionStrategy.class.getName()));

        assertEquals(1, getIndexSelectResultNum(option(INDEX_SELECT_BRUTE_FORCE_THRESHOLD), 10,
            option(INDEX_SELECT_STRATEGY), ThresholdBasedIndexSelectionStrategy.NAME));

        assertEquals(2, getIndexSelectResultNum(option(INDEX_SELECT_BRUTE_FORCE_THRESHOLD), 0,
            option(INDEX_SELECT_STRATEGY), ThresholdBasedIndexSelectionStrategy.NAME));

        assertEquals(1, getIndexSelectResultNum(option(INDEX_SELECT_STRATEGY), BruteForceIndexSelectionStrategy.NAME));

        assertEquals(2, getIndexSelectResultNum(option(INDEX_SELECT_STRATEGY), ApproximateIndexSelectionStrategy.NAME));
    }

    private long getIndexSelectResultNum(Object... settings) {
        clopen(settings);
        GraphTraversalSource g = graph.traversal();
        Metrics metrics = g.V().has("name", "value")
            .has("prop", "value").profile().next().getMetrics(0);
        return getBackendQueriesNum(metrics);
    }

    private long getBackendQueriesNum(Metrics metrics) {
        if (metrics.getName().equals(QueryProfiler.BACKEND_QUERY)) return 1;
        int sum = 0;
        for (Metrics subMetrics : metrics.getNested()) {
           sum += getBackendQueriesNum(subMetrics);
        }
        return sum;
    }

    @Test
    public void testCompositeVsMixedIndexing() {
        clopen(option(FORCE_INDEX_USAGE), true);
        final PropertyKey intId = makeKey("intId", Integer.class);
        final PropertyKey intId2 = makeKey("intId2", Integer.class);
        final PropertyKey verboseId = makeKey("verboseId", Integer.class);

        mgmt.buildIndex("composite", Vertex.class).addKey(intId).addKey(verboseId).buildCompositeIndex();
        mgmt.buildIndex("mixed", Vertex.class).addKey(intId2).addKey(verboseId).buildMixedIndex(INDEX);
        finishSchema();

        tx.addVertex("intId", 123, "intId2", 234);
        newTx();

        // composite index requires all fields to be present
        Exception ex = assertThrows(JanusGraphException.class, () -> tx.traversal().V().has("intId", 123).hasNext());
        assertEquals("Could not find a suitable index to answer graph query and graph scans are disabled: [(intId = 123)]:VERTEX", ex.getMessage());

        // mixed index only needs some field(s) to be present
        assertTrue(tx.traversal().V().has("intId2", 234).hasNext());
    }

    @Test
    public void testSubsetReindex() throws Exception {

        clopen(option(FORCE_INDEX_USAGE), true);

        mgmt.makeVertexLabel("cat").make();
        mgmt.makeVertexLabel("dog").make();

        makeKey("id", Integer.class);
        makeKey("name", String.class);
        final PropertyKey typeKey = makeKey("type", String.class);

        String typeIndex = "searchByType";
        mgmt.buildIndex(typeIndex, Vertex.class)
            .addKey(typeKey)
            .buildCompositeIndex();
        mgmt.commit();

        //Cats
        int catsCount = 3;
        for (int i = 0; i < catsCount; i++) {
            Vertex v = tx.addVertex("cat");
            v.property("id", i);
            v.property("name", "cat_" + i);
            v.property("type", "cat");
        }

        //Dogs
        for (int i = 0; i < 5; i++) {
            Vertex v = tx.addVertex("dog");
            v.property("id", i);
            v.property("name", "dog_" + i);
            v.property("type", "dog");
        }

        tx.commit();

        //Select a subset of vertices to index
        clopen(option(FORCE_INDEX_USAGE), true);
        List<Vertex> cats = tx.traversal().V().has("type", "cat").toList();
        assertEquals(catsCount, cats.size());
        String excludedCat = cats.get(cats.size() - 1).value("name");
        List<Pair<Object, String>> catsSubset = cats.subList(0, cats.size() - 1).stream()
            .map(kitty -> new Pair<Object, String>(kitty.id(), kitty.value("name")))
            .collect(Collectors.toList());

        List<Vertex> dogs = tx.traversal().V().has("type", "dog").toList();
        assertEquals(5, dogs.size());
        tx.rollback();

        //Create new Index
        graph.getOpenTransactions().forEach(JanusGraphTransaction::rollback);
        mgmt = graph.openManagement();
        mgmt.getOpenInstances().stream().filter(i -> !i.contains("current")).forEach(i -> mgmt.forceCloseInstance(i));
        mgmt.commit();

        String catsNameIndex = "searchByName_CatsOnly";
        mgmt = graph.openManagement();
        mgmt.buildIndex(catsNameIndex, Vertex.class)
            .addKey(mgmt.getPropertyKey("name"))
            .indexOnly(mgmt.getVertexLabel("cat"))
            .buildCompositeIndex();
        mgmt.commit();

        //Make Index as REGISTERED
        mgmt = graph.openManagement();
        mgmt.updateIndex(mgmt.getGraphIndex(catsNameIndex), SchemaAction.REGISTER_INDEX).get();
        mgmt.commit();
        ManagementSystem.awaitGraphIndexStatus(graph, catsNameIndex).status(SchemaStatus.REGISTERED).call();

        //Reindex a given subset
        List<Object> reIndexOnlyIds = catsSubset.stream().map(Pair::getValue0).collect(Collectors.toList());
        mgmt = graph.openManagement();
        mgmt.updateIndex(mgmt.getGraphIndex(catsNameIndex), SchemaAction.REINDEX, reIndexOnlyIds).get();
        mgmt.commit();
        ManagementSystem.awaitGraphIndexStatus(graph, catsNameIndex).status(SchemaStatus.ENABLED).call();

        clopen(option(FORCE_INDEX_USAGE), true);
        catsSubset.forEach(kitty -> {
            List<Vertex> catsByName = tx.traversal().V().hasLabel("cat").has("name", kitty.getValue1()).toList();
            assertEquals(1, catsByName.size());
        });

        List<Vertex> catsByName = tx.traversal().V().hasLabel("cat").has("name", excludedCat).toList();
        assertEquals(0, catsByName.size());
        tx.rollback();
    }

    @Test
    public void testIndexInlineProperties() throws NoSuchMethodException {

        clopen(option(FORCE_INDEX_USAGE), true);

        final PropertyKey idKey = makeKey("id", Integer.class);
        final PropertyKey nameKey = makeKey("name", String.class);
        final PropertyKey cityKey = makeKey("city", String.class);

        mgmt.buildIndex("composite", Vertex.class)
            .addKey(idKey)
            .addInlinePropertyKey(nameKey)
            .buildCompositeIndex();

        finishSchema();

        String name = "Mizar";
        String city = "Chicago";
        tx.addVertex("id", 100, "name", name, "city", city);
        tx.commit();

        tx = graph.buildTransaction()
            .propertyPrefetching(false) //this is important
            .start();

        Method m = VertexCentricQueryBuilder.class.getSuperclass().getDeclaredMethod("constructQuery", RelationCategory.class);
        m.setAccessible(true);

        CacheVertex v = (CacheVertex) (tx.traversal().V().has("id", 100).next());

        verifyPropertyLoaded(v, "name", true, m);
        verifyPropertyLoaded(v, "city", false, m);

        assertEquals(name, v.value("name"));
        assertEquals(city, v.value("city"));
    }

    @Test
    public void testIndexInlinePropertiesReindex() throws NoSuchMethodException, InterruptedException {
        clopen(option(FORCE_INDEX_USAGE), true);

        PropertyKey idKey = makeKey("id", Integer.class);
        PropertyKey nameKey = makeKey("name", String.class);
        PropertyKey cityKey = makeKey("city", String.class);

        mgmt.buildIndex("composite", Vertex.class)
            .addKey(cityKey)
            .buildCompositeIndex();

        finishSchema();

        String city = "Chicago";
        for (int i = 0; i < 3; i++) {
            tx.addVertex("id", i, "name", "name" + i, "city", city);
        }

        tx.commit();

        tx = graph.buildTransaction()
            .propertyPrefetching(false) //this is important
            .start();

        Method m = VertexCentricQueryBuilder.class.getSuperclass().getDeclaredMethod("constructQuery", RelationCategory.class);
        m.setAccessible(true);

        List<Vertex> vertices = tx.traversal().V().has("city", city).toList();
        vertices.stream()
            .map(v -> (CacheVertex) v)
            .forEach(v -> verifyPropertyLoaded(v, "name", false, m));

        tx.commit();

        //Include inlined property
        JanusGraphIndex index = mgmt.getGraphIndex("composite");
        nameKey = mgmt.getPropertyKey("name");
        mgmt.addInlinePropertyKey(index, nameKey);
        finishSchema();

        //Reindex
        index = mgmt.getGraphIndex("composite");
        ScanJobFuture scanJobFuture = mgmt.updateIndex(index, SchemaAction.REINDEX);
        finishSchema();

        while (!scanJobFuture.isDone()) {
            Thread.sleep(1000);
        }

        //Try query now
        tx = graph.buildTransaction()
            .propertyPrefetching(false) //this is important
            .start();

        List<Vertex> vertices2 = tx.traversal().V().has("city", city).toList();
        vertices2.stream()
            .map(v -> (CacheVertex) v)
            .forEach(v -> verifyPropertyLoaded(v, "name", true, m));

        tx.commit();
    }

    @Test
    public void testIndexInlinePropertiesUpdate() {

        clopen(option(FORCE_INDEX_USAGE), true);

        final PropertyKey idKey = makeKey("id", Integer.class);
        final PropertyKey nameKey = makeKey("name", String.class);
        final PropertyKey cityKey = makeKey("city", String.class);

        mgmt.buildIndex("composite", Vertex.class)
            .addKey(idKey)
            .addInlinePropertyKey(nameKey)
            .buildCompositeIndex();

        finishSchema();

        String name1 = "Mizar";
        String name2 = "Alcor";

        String city = "Chicago";
        tx.addVertex("id", 100, "name", name1, "city", city);
        tx.addVertex("id", 200, "name", name2, "city", city);
        tx.commit();

        tx = graph.buildTransaction()
            .propertyPrefetching(false) //this is important
            .start();

        Vertex v = (tx.traversal().V().has("id", 100).next());
        assertEquals(name1, v.value("name"));

        //Update inlined property
        v.property("name", "newName");
        tx.commit();

        tx = graph.buildTransaction()
            .propertyPrefetching(false) //this is important
            .start();

        v = (tx.traversal().V().has("id", 100).next());
        assertEquals("newName", v.value("name"));
    }

    @Test
    public void testIndexInlinePropertiesLimit() throws NoSuchMethodException {

        clopen(option(FORCE_INDEX_USAGE), true);

        final PropertyKey nameKey = makeKey("name", String.class);
        final PropertyKey cityKey = makeKey("city", String.class);

        mgmt.buildIndex("composite", Vertex.class)
            .addKey(cityKey)
            .addInlinePropertyKey(nameKey)
            .buildCompositeIndex();

        finishSchema();

        String city = "Chicago";
        for (int i = 0; i < 10; i++) {
            String name = "name_" + i;
            tx.addVertex("name", name, "city", city);
        }
        tx.commit();

        tx = graph.buildTransaction()
            .propertyPrefetching(false) //this is important
            .start();

        Method m = VertexCentricQueryBuilder.class.getSuperclass().getDeclaredMethod("constructQuery", RelationCategory.class);
        m.setAccessible(true);

        List<Vertex> vertices = tx.traversal().V().has("city", city).limit(3).toList();
        assertEquals(3, vertices.size());
        vertices.stream().map(v -> (CacheVertex) v).forEach(v -> {
            verifyPropertyLoaded(v, "name", true, m);
            verifyPropertyLoaded(v, "city", false, m);
        });
    }

    private void verifyPropertyLoaded(CacheVertex v, String propertyName, Boolean isPresent, Method m) {
        VertexCentricQueryBuilder queryBuilder = v.query().direction(Direction.OUT);
        //Verify the name property is already present in vertex cache
        BaseVertexCentricQuery nameQuery = null;
        try {
            nameQuery = (BaseVertexCentricQuery) m.invoke(queryBuilder.keys(propertyName), RelationCategory.PROPERTY);
        } catch (IllegalAccessException | InvocationTargetException e) {
            throw new RuntimeException(e);
        }
        Boolean result = v.hasLoadedRelations(nameQuery.getSubQuery(0).getBackendQuery());
        assertEquals(isPresent, result);
    }

    @Test
    public void testCompositeAndMixedIndexing() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey weight = makeKey("weight", Double.class);
        final PropertyKey text = makeKey("text", String.class);
        makeKey("flag", Boolean.class);

        final JanusGraphIndex composite = mgmt.buildIndex("composite", Vertex.class).addKey(name).addKey(weight).buildCompositeIndex();
        final JanusGraphIndex mixed = mgmt.buildIndex("mixed", Vertex.class).addKey(weight)
                .addKey(text, getTextMapping()).buildMixedIndex(INDEX);
        mixed.name();
        composite.name();
        finishSchema();

        final int numV = 100;
        final String[] strings = {"houseboat", "humanoid", "differential", "extraordinary"};
        final String[] stringsTwo = new String[strings.length];
        for (int i = 0; i < strings.length; i++) stringsTwo[i] = strings[i] + " " + strings[i];
        final int modulo = 5;
        final int divisor = modulo * strings.length;

        for (int i = 0; i < numV; i++) {
            final JanusGraphVertex v = tx.addVertex();
            v.property("name", strings[i % strings.length]);
            v.property("text", strings[i % strings.length]);
            v.property("weight", (i % modulo) + 0.5);
            v.property("flag", true);
        }

        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true});
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, mixed.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has("flag"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true}, mixed.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]).has("weight", Cmp.EQUAL, 1.5), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{true, true}, composite.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]).has("weight", Cmp.EQUAL, 1.5).has("flag"), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{false, true}, composite.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[2]).has("weight", Cmp.EQUAL, 2.5), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{true, true}, mixed.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[2]).has("weight", Cmp.EQUAL, 2.5).has("flag"), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{false, true}, mixed.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[3]).has("name", Cmp.EQUAL, strings[3]).has("weight", Cmp.EQUAL, 3.5), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{true, true}, mixed.name(), composite.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[3]).has("name", Cmp.EQUAL, strings[3]).has("weight", Cmp.EQUAL, 3.5).has("flag"), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{false, true}, mixed.name(), composite.name());

        clopen();

        //Same queries as above
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true});
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{true, true}, mixed.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[0]).has("flag"), ElementCategory.VERTEX,
                numV / strings.length, new boolean[]{false, true}, mixed.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]).has("weight", Cmp.EQUAL, 1.5), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{true, true}, composite.name());
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, strings[0]).has("weight", Cmp.EQUAL, 1.5).has("flag"), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{false, true}, composite.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[2]).has("weight", Cmp.EQUAL, 2.5), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{true, true}, mixed.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[2]).has("weight", Cmp.EQUAL, 2.5).has("flag"), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{false, true}, mixed.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[3]).has("name", Cmp.EQUAL, strings[3]).has("weight", Cmp.EQUAL, 3.5), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{true, true}, mixed.name(), composite.name());
        evaluateQuery(tx.query().has("text", Text.CONTAINS, strings[3]).has("name", Cmp.EQUAL, strings[3]).has("weight", Cmp.EQUAL, 3.5).has("flag"), ElementCategory.VERTEX,
                numV / divisor, new boolean[]{false, true}, mixed.name(), composite.name());

    }


    private void setupChainGraph(int numV, String[] strings, boolean sameNameMapping) {
        clopen(option(INDEX_NAME_MAPPING, INDEX), sameNameMapping);
        final JanusGraphIndex vindex = getExternalIndex(Vertex.class, INDEX);
        final JanusGraphIndex eindex = getExternalIndex(Edge.class, INDEX);
        final JanusGraphIndex pindex = getExternalIndex(JanusGraphVertexProperty.class, INDEX);
        final PropertyKey name = makeKey("name", String.class);

        mgmt.addIndexKey(vindex, name, getStringMapping());
        mgmt.addIndexKey(eindex, name, getStringMapping());
        mgmt.addIndexKey(pindex, name, getStringMapping(), Parameter.of("mapped-name", "xstr"));
        final PropertyKey text = makeKey("text", String.class);
        mgmt.addIndexKey(vindex, text, getTextMapping(), Parameter.of("mapped-name", "xtext"));
        mgmt.addIndexKey(eindex, text, getTextMapping());
        mgmt.addIndexKey(pindex, text, getTextMapping());
        mgmt.makeEdgeLabel("knows").signature(name).make();
        mgmt.makePropertyKey("uid").dataType(String.class).signature(text).make();
        final PropertyKey number = makeKey("number", Integer.class);
        final PropertyKey flag = makeKey("flag", Boolean.class);
        final PropertyKey date = makeKey("date", Date.class);
        final PropertyKey geo = makeKey("geo", Geoshape.class);
        final PropertyKey uuid = makeKey("uuid", UUID.class);
        mgmt.addIndexKey(vindex, number);
        mgmt.addIndexKey(vindex, flag);
        mgmt.addIndexKey(vindex, date);
        mgmt.addIndexKey(vindex, geo);
        mgmt.addIndexKey(vindex, uuid);
        finishSchema();
        JanusGraphVertex previous = null;
        for (int i = 0; i < numV; i++) {
            final JanusGraphVertex v = graph.addVertex("name", strings[i % strings.length], "text", strings[i % strings.length]);
            v.addEdge("knows", previous == null ? v : previous,
                    "name", strings[i % strings.length], "text", strings[i % strings.length]);
            v.property("uid", "v" + i,
                    "name", strings[i % strings.length], "text", strings[i % strings.length]);
            previous = v;
        }
    }

    /**
     * Tests index parameters (mapping and names) and various string predicates
     */
    @Test
    public void testIndexParameters() {
        final int numV = 1000;
        final String[] strings = {"Uncle Berry has a farm", "and on his farm he has five ducks", "ducks are beautiful animals", "the sky is very blue today"};
        setupChainGraph(numV, strings, false);

        evaluateQuery(graph.query().has("text", Text.CONTAINS, "ducks"),
                ElementCategory.VERTEX, numV / strings.length * 2, new boolean[]{true, true}, VINDEX);
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "ducks").vertices());
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "farm").vertices());
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS, "beautiful").vertices());
        evaluateQuery(graph.query().has("text", Text.CONTAINS_PREFIX, "beauti"),
                ElementCategory.VERTEX, numV / strings.length, new boolean[]{true, true}, VINDEX);
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS_REGEX, "be[r]+y").vertices());
        assertCount(0, graph.query().has("text", Text.CONTAINS, "lolipop").vertices());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).vertices());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).vertices());
        assertCount(numV / strings.length * (strings.length - 1), graph.query().has("name", Cmp.NOT_EQUAL, strings[2]).vertices());
        assertCount(0, graph.query().has("name", Cmp.EQUAL, "farm").vertices());
        assertCount(numV / strings.length, graph.query().has("name", Text.PREFIX, "ducks").vertices());
        assertCount(numV / strings.length * 2, graph.query().has("name", Text.REGEX, "(.*)ducks(.*)").vertices());

        //Same queries for edges
        evaluateQuery(graph.query().has("text", Text.CONTAINS, "ducks"),
                ElementCategory.EDGE, numV / strings.length * 2, new boolean[]{true, true}, EINDEX);
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "ducks").edges());
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "farm").edges());
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS, "beautiful").edges());
        evaluateQuery(graph.query().has("text", Text.CONTAINS_PREFIX, "beauti"),
                ElementCategory.EDGE, numV / strings.length, new boolean[]{true, true}, EINDEX);
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS_REGEX, "be[r]+y").edges());
        assertCount(0, graph.query().has("text", Text.CONTAINS, "lolipop").edges());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).edges());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).edges());
        assertCount(numV / strings.length * (strings.length - 1), graph.query().has("name", Cmp.NOT_EQUAL, strings[2]).edges());
        assertCount(0, graph.query().has("name", Cmp.EQUAL, "farm").edges());
        assertCount(numV / strings.length, graph.query().has("name", Text.PREFIX, "ducks").edges());
        assertCount(numV / strings.length * 2, graph.query().has("name", Text.REGEX, "(.*)ducks(.*)").edges());

        //Same queries for properties
        evaluateQuery(graph.query().has("text", Text.CONTAINS, "ducks"),
                ElementCategory.PROPERTY, numV / strings.length * 2, new boolean[]{true, true}, PINDEX);
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "ducks").properties());
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "farm").properties());
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS, "beautiful").properties());
        evaluateQuery(graph.query().has("text", Text.CONTAINS_PREFIX, "beauti"),
                ElementCategory.PROPERTY, numV / strings.length, new boolean[]{true, true}, PINDEX);
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS_REGEX, "be[r]+y").properties());
        assertCount(0, graph.query().has("text", Text.CONTAINS, "lolipop").properties());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).properties());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).properties());
        assertCount(numV / strings.length * (strings.length - 1), graph.query().has(LABEL_NAME, "uid").has("name", Cmp.NOT_EQUAL, strings[2]).properties());
        assertCount(0, graph.query().has("name", Cmp.EQUAL, "farm").properties());
        assertCount(numV / strings.length, graph.query().has("name", Text.PREFIX, "ducks").properties());
        assertCount(numV / strings.length * 2, graph.query().has("name", Text.REGEX, "(.*)ducks(.*)").properties());


        clopen();
        /* =======================================
        Same queries as above but against backend */

        evaluateQuery(graph.query().has("text", Text.CONTAINS, "ducks"),
                ElementCategory.VERTEX, numV / strings.length * 2, new boolean[]{true, true}, VINDEX);
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "ducks").vertices());
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "farm").vertices());
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS, "beautiful").vertices());
        evaluateQuery(graph.query().has("text", Text.CONTAINS_PREFIX, "beauti"),
                ElementCategory.VERTEX, numV / strings.length, new boolean[]{true, true}, VINDEX);
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS_REGEX, "be[r]+y").vertices());
        assertCount(0, graph.query().has("text", Text.CONTAINS, "lolipop").vertices());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).vertices());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).vertices());
        assertCount(numV / strings.length * (strings.length - 1), graph.query().has("name", Cmp.NOT_EQUAL, strings[2]).vertices());
        assertCount(0, graph.query().has("name", Cmp.EQUAL, "farm").vertices());
        assertCount(numV / strings.length, graph.query().has("name", Text.PREFIX, "ducks").vertices());
        assertCount(numV / strings.length * 2, graph.query().has("name", Text.REGEX, "(.*)ducks(.*)").vertices());

        //Same queries for edges
        evaluateQuery(graph.query().has("text", Text.CONTAINS, "ducks"),
                ElementCategory.EDGE, numV / strings.length * 2, new boolean[]{true, true}, EINDEX);
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "ducks").edges());
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "farm").edges());
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS, "beautiful").edges());
        evaluateQuery(graph.query().has("text", Text.CONTAINS_PREFIX, "beauti"),
                ElementCategory.EDGE, numV / strings.length, new boolean[]{true, true}, EINDEX);
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS_REGEX, "be[r]+y").edges());
        assertCount(0, graph.query().has("text", Text.CONTAINS, "lolipop").edges());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).edges());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).edges());
        assertCount(numV / strings.length * (strings.length - 1), graph.query().has("name", Cmp.NOT_EQUAL, strings[2]).edges());
        assertCount(0, graph.query().has("name", Cmp.EQUAL, "farm").edges());
        assertCount(numV / strings.length, graph.query().has("name", Text.PREFIX, "ducks").edges());
        assertCount(numV / strings.length * 2, graph.query().has("name", Text.REGEX, "(.*)ducks(.*)").edges());

        //Same queries for properties
        evaluateQuery(graph.query().has("text", Text.CONTAINS, "ducks"),
                ElementCategory.PROPERTY, numV / strings.length * 2, new boolean[]{true, true}, PINDEX);
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "ducks").properties());
        assertCount(numV / strings.length * 2, graph.query().has("text", Text.CONTAINS, "farm").properties());
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS, "beautiful").properties());
        evaluateQuery(graph.query().has("text", Text.CONTAINS_PREFIX, "beauti"),
                ElementCategory.PROPERTY, numV / strings.length, new boolean[]{true, true}, PINDEX);
        assertCount(numV / strings.length, graph.query().has("text", Text.CONTAINS_REGEX, "be[r]+y").properties());
        assertCount(0, graph.query().has("text", Text.CONTAINS, "lolipop").properties());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).properties());
        assertCount(numV / strings.length, graph.query().has("name", Cmp.EQUAL, strings[1]).properties());
        assertCount(numV / strings.length * (strings.length - 1), graph.query().has(LABEL_NAME, "uid").has("name", Cmp.NOT_EQUAL, strings[2]).properties());
        assertCount(0, graph.query().has("name", Cmp.EQUAL, "farm").properties());
        assertCount(numV / strings.length, graph.query().has("name", Text.PREFIX, "ducks").properties());
        assertCount(numV / strings.length * 2, graph.query().has("name", Text.REGEX, "(.*)ducks(.*)").properties());

        //Test name mapping
        if (supportsLuceneStyleQueries()) {
            assertCount(numV / strings.length * 2, graph.indexQuery(VINDEX, "xtext:ducks").vertexStream());
            assertCount(0, graph.indexQuery(EINDEX, "xtext:ducks").edgeStream());
        }
    }

    private void checkMixedIndexCountProfiling(TraversalMetrics profile, Map<String, String> annotations) {
        Metrics metrics = profile.getMetrics(0);
        assertTrue(metrics.getDuration(TimeUnit.MICROSECONDS) > 0);
        assertTrue(metrics.getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        Metrics nested = (Metrics) metrics.getNested().toArray()[0];
        assertEquals(QueryProfiler.MIXED_INEX_COUNT_QUERY, nested.getName());
        assertTrue(nested.getDuration(TimeUnit.MICROSECONDS) > 0);
        assertEquals(annotations, nested.getAnnotations());
    }

    /**
     * Tests that if a given query can be satisfied by a single mixed index, and it is followed by a count step, then
     * a count query will be built
     */
    @Test
    public void testMixedIndexQueryFollowedByCount() {
        final int numV = 100;
        final String[] strings = {"Uncle Berry has a farm", "and on his farm he has five ducks", "ducks are beautiful animals", "the sky is very blue today"};
        setupChainGraph(numV, strings, true);
        clopen();

        /* ===================================================
        has(key, value) followed by count() can be optimized */

        // vertex
        long total = numV / strings.length * 2;
        assertEquals(total, graph.indexQuery(VINDEX, "v.text:ducks").vertexTotals());
        TraversalMetrics profile = graph.traversal().V().has("text", Text.textContains("ducks")).count().profile().next();
        final String xtextKey = "xtext";
        Map<String, String> annotations = new HashMap() {{
            put("query", String.format("[(%s textContains ducks)]:vsearch", xtextKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().V().has("text", Text.textContains("ducks")).count().next());

        // edge
        total = numV / strings.length * 2;
        assertEquals(total, graph.indexQuery(EINDEX, "e.text:ducks").edgeTotals());
        profile = graph.traversal().E().has("text", Text.textContains("ducks")).count().profile().next();
        final String textKey = getTextField("text");
        annotations = new HashMap() {{
            put("query", String.format("[(%s textContains ducks)]:esearch", textKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().E().has("text", Text.textContains("ducks")).count().next());

        /* =====================================================================
        has(key, value).has(key', value') followed by count() can be optimized */

        // vertex
        total = numV / strings.length;
        assertEquals(total, graph.indexQuery(VINDEX, "v.text:farm AND v.name:\"Uncle Berry has a farm\"").vertexTotals());
        profile = graph.traversal().V().has("text", Text.textContains("farm"))
            .has("name", "Uncle Berry has a farm").count().profile().next();
        final String nameKey = getStringField("name");
        annotations = new HashMap() {{
            put("query", String.format("[(%s textContains farm AND %s = Uncle Berry has a farm)]:vsearch", xtextKey, nameKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().V().has("text", Text.textContains("farm"))
            .has("name", "Uncle Berry has a farm").count().next());

        // edge
        total = numV / strings.length;
        assertEquals(total, graph.indexQuery(EINDEX, "e.text:farm AND e.name:\"Uncle Berry has a farm\"").edgeTotals());
        profile = graph.traversal().E().has("text", Text.textContains("farm"))
            .has("name", "Uncle Berry has a farm").count().profile().next();
        annotations = new HashMap() {{
            put("query", String.format("[(%s textContains farm AND %s = Uncle Berry has a farm)]:esearch", textKey, nameKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().E().has("text", Text.textContains("farm"))
            .has("name", "Uncle Berry has a farm").count().next());

        /* ==============================================================
        has(key, P.within(values)) followed by count() can be optimized */

        // vertex
        total = numV / strings.length * 2;
        assertEquals(total, graph.indexQuery(VINDEX, "v.name:(\"Uncle Berry has a farm\", \"ducks are beautiful animals\")").vertexTotals());
        profile = graph.traversal().V().has("name", P.within("Uncle Berry has a farm", "ducks are beautiful animals"))
            .count().profile().next();
        annotations = new HashMap() {{
            put("query", String.format("[((%s = Uncle Berry has a farm OR %s = ducks are beautiful animals))]:vsearch", nameKey, nameKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().V().has("name", P.within("Uncle Berry has a farm", "ducks are beautiful animals")).count().next());

        // edge
        total = numV / strings.length * 2;
        assertEquals(total, graph.indexQuery(EINDEX, "e.name:(\"Uncle Berry has a farm\", \"ducks are beautiful animals\")").edgeTotals());
        profile = graph.traversal().E().has("name", P.within("Uncle Berry has a farm", "ducks are beautiful animals"))
            .count().profile().next();
        assertTrue(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        assertEquals(total, graph.traversal().E().has("name", P.within("Uncle Berry has a farm", "ducks are beautiful animals")).count().next());


        /* ==========================================================================
        Or(has(key, value1), has(key, value2)) followed by count() can be optimized */

        // vertex
        total = numV / strings.length * 2;
        assertEquals(total, graph.indexQuery(VINDEX, "v.name:(\"Uncle Berry has a farm\", \"and on his farm he has five ducks\")").vertexTotals());
        profile = graph.traversal().V().or(__.has("name", "Uncle Berry has a farm"), __.has("name", "and on his farm he has five ducks"))
            .count().profile().next();
        annotations = new HashMap() {{
            put("query", String.format("[((%s = Uncle Berry has a farm OR %s = and on his farm he has five ducks))]:vsearch", nameKey, nameKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().V().or(__.has("name", "Uncle Berry has a farm"), __.has("name", "and on his farm he has five ducks"))
            .count().next());

        // edge
        total = numV / strings.length * 2;
        assertEquals(total, graph.indexQuery(EINDEX, "e.name:(\"Uncle Berry has a farm\", \"and on his farm he has five ducks\")").edgeTotals());
        profile = graph.traversal().E().or(__.has("name", "Uncle Berry has a farm"), __.has("name", "and on his farm he has five ducks"))
            .count().profile().next();
        assertTrue(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        assertEquals(total, graph.traversal().E().or(__.has("name", "Uncle Berry has a farm"), __.has("name", "and on his farm he has five ducks"))
            .count().next());

        /* ==========================================================================
        Or(has(key1, value1), has(key2, value2)) followed by count() can be optimized
        if both keys are included by a single index */
        if (indexFeatures.supportNotQueryNormalForm()) {
            total = numV / strings.length * 2;
            profile = graph.traversal().V().or(__.has("name", "Uncle Berry has a farm"), __.has("text", Text.textContains("and on his farm he has five ducks")))
                .count().profile().next();
            annotations = new HashMap() {{
                put("query", String.format("[((%s = Uncle Berry has a farm) OR (%s textContains and on his farm he has five ducks))]:vsearch", nameKey, xtextKey));
            }};
            checkMixedIndexCountProfiling(profile, annotations);
            assertEquals(total, graph.traversal().V().or(__.has("name", "Uncle Berry has a farm"), __.has("text", Text.textContains("and on his farm he has five ducks")))
                .count().next());
        }

        /* ==========================================================================
        has(key, neq(value)) followed by count() can be optimized */
        total = numV;
        // a vertex is indexed as long as it contains a property which is part of a mixed index
        graph.addVertex("text", "adhoc text", "number", 1, "flag", false, "date", new Date(),
            "geo", Geoshape.point(1.0, 0.0), "uuid", UUID.randomUUID());
        graph.tx().commit();
        profile = graph.traversal().V().has("name", P.neq("value")).count().profile().next();
        annotations = new HashMap() {{
            put("query", String.format("[(%s <> value)]:vsearch", nameKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        // "not have key = value" is semantically different from "have key != value"
        assertEquals(total + 1, graph.traversal().V().not(__.has("name", P.eq("value"))).count().next());
        assertEquals(total, graph.traversal().V().has("name", P.neq("value")).count().next());
        assertEquals(total, graph.traversal().V().has("name", P.not(P.eq("value"))).count().next());
        assertEquals(1, graph.traversal().V().has("number", P.neq(0)).count().next());
        assertEquals(1, graph.traversal().V().has("flag", P.neq(true)).count().next());
        assertEquals(1, graph.traversal().V().has("date", P.neq(new Date())).count().next());
        assertEquals(1, graph.traversal().V().has("geo", P.neq(Geoshape.point(0.0, 0.0))).count().next());
        assertEquals(1, graph.traversal().V().has("uuid", P.neq(UUID.randomUUID())).count().next());

        profile = graph.traversal().V().has("name", P.neq(null)).count().profile().next();
        annotations = new HashMap() {{
            put("query", String.format("[(%s <> null)]:vsearch", nameKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().V().has("name", P.neq(null)).count().next());
        graph.traversal().V().has("text", Text.textContains("adhoc")).drop().iterate();
        graph.tx().commit();

        /* ==========================================================================
        has(key) followed by count() can be optimized */

        total = numV;
        profile = graph.traversal().V().has("name").count().profile().next();
        annotations = new HashMap() {{
            put("query", String.format("[(%s <> null)]:vsearch", nameKey));
        }};
        checkMixedIndexCountProfiling(profile, annotations);
        assertEquals(total, graph.traversal().V().has("name").count().next());

        /* ==========================================================================
        has(key, value) followed by other steps and then count() cannot be optimized */

        total = numV / strings.length;
        profile = graph.traversal().V().has("name", "Uncle Berry has a farm").out().count().profile().next();
        assertFalse(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        assertTrue(profile.getMetrics(0).getName().contains(JanusGraphStep.class.getSimpleName()));
        assertEquals(total, graph.traversal().V().has("name", "Uncle Berry has a farm").out().count().next());

        /* ==========================================================================
        has(key, value) with composite index followed by count() cannot be optimized */

        final PropertyKey ageProperty = mgmt.makePropertyKey("age").dataType(Integer.class).make();
        mgmt.buildIndex("ageidx", Vertex.class).addKey(ageProperty).buildCompositeIndex();
        finishSchema();

        for (int i = 0; i < 10; i++) {
            tx.addVertex("age", i % 2, "name", "anonymous");
        }
        newTx();

        profile = graph.traversal().V().has("age", 0).count().profile().next();
        assertFalse(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        assertTrue(profile.getMetrics(0).getName().contains(JanusGraphStep.class.getSimpleName()));
        assertEquals(5, graph.traversal().V().has("age", 0).count().next());
        profile = graph.traversal().V().has("age").count().profile().next();
        assertFalse(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        assertTrue(profile.getMetrics(0).getName().contains(JanusGraphStep.class.getSimpleName()));
        assertEquals(10, graph.traversal().V().has("age").count().next());

        /* =============================================================================
        count() cannot be optimized if a single mixed index cannot meet all conditions */

        assertEquals(10, graph.traversal().V().has("name").has("age").count().next());
        profile = graph.traversal().V().has("name").has("age").count().profile().next();
        assertFalse(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        assertEquals(5, graph.traversal().V().has("name").has("age", 0).count().next());
        profile = graph.traversal().V().has("name").has("age", 0).count().profile().next();
        assertFalse(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        profile = graph.traversal().V().has("age").has("name").count().profile().next();
        assertFalse(profile.getMetrics(0).getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));

        /* ==========================
        verify other special cases */

        // cannot convert to JanusGraphMixedIndexAggStep if the first JanusGraphStep is not the start step
        assertEquals((numV + 10) * numV, graph.traversal().V().V().has("text").count().next());
        assertEquals(graph.traversal().withoutStrategies(JanusGraphMixedIndexCountStrategy.class).V().V().has("text").count().next(),
            graph.traversal().V().V().has("text").count().next());

        // count() step can be followed by another count step
        assertEquals(1, graph.traversal().V().has("name").count().count().next());
        assertEquals(graph.traversal().withoutStrategies(JanusGraphMixedIndexCountStrategy.class).V().has("name").count().count().next(),
            graph.traversal().V().has("name").count().count().next());

        // barrier() steps will be ignored
        assertEquals(numV, graph.traversal().V().barrier().has("text").count().next());
        assertEquals(graph.traversal().withoutStrategies(JanusGraphMixedIndexCountStrategy.class).V().barrier().has("text").count().next(),
            graph.traversal().V().barrier().has("text").count().next());

        // identity() steps will be ignored
        assertEquals(numV, graph.traversal().V().has("text").identity().count().barrier().identity().next());
        assertEquals(graph.traversal().withoutStrategies(JanusGraphMixedIndexCountStrategy.class).V().has("text").identity().count().barrier().identity().next(), graph.traversal().V().has("text").identity().count().barrier().identity().next());
    }

    /**
     * A count which a mixed index answers is exact past a thousand matches, beyond which the total hits of a Lucene
     * search are only a lower bound, and so is a mean which Lucene divides by it
     */
    @Test
    public void testMixedIndexCountsPastAThousandMatches() {
        final int vertices = 2500;
        final int matches = 2000;
        final PropertyKey age = makeKey("age", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(age).buildMixedIndex(INDEX);
        finishSchema();
        for (int i = 0; i < vertices; i++) {
            tx.addVertex("age", i);
        }
        tx.commit();
        // an update leaves the old document deleted, where Lucene can't count from the index statistics
        newTx();
        tx.traversal().V().has("age", 0).property("age", 1).iterate();
        tx.commit();

        // the ages 0 to matches - 1 sum up to matches * (matches - 1) / 2, plus the 1 of the update
        final double mean = ((long) matches * (matches - 1) / 2 + 1) / (double) matches;
        newTx();
        assertTrue(tx.traversal().V().has("age", P.lt(matches)).count().profile().next().getMetrics().stream()
            .anyMatch(metrics -> metrics.getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName())),
            "the count isn't answered by the index");
        assertEquals(matches, (long) tx.traversal().V().has("age", P.lt(matches)).count().next());
        assertEquals(matches, graph.indexQuery("mixed", "v.age:[0 TO " + (matches - 1) + "]").vertexTotals());
        assertEquals(mean, ((Number) tx.traversal().V().has("age", P.lt(matches)).values("age").mean().next()).doubleValue(), 0.0001);
    }

    /**
     * Tests index parameters (mapping and names) with raw indexQuery
     */
    @Test
    public void testRawQueries() {
        if (!supportsLuceneStyleQueries()) return;

        final int numV = 1000;
        final String[] strings = {"Uncle Berry has a farm", "and on his farm he has five ducks", "ducks are beautiful animals", "the sky is very blue today"};
        setupChainGraph(numV, strings, true);
        clopen();

        assertCount(numV / strings.length * 2, graph.indexQuery(VINDEX, "v.text:ducks").vertexStream());
        assertCount(numV / strings.length * 2, graph.indexQuery(VINDEX, "v.text:(farm uncle berry)").vertexStream());
        assertCount(numV / strings.length, graph.indexQuery(VINDEX, "v.text:(farm uncle berry) AND v.name:\"Uncle Berry has a farm\"").vertexStream());
        assertCount(numV / strings.length * 2, graph.indexQuery(VINDEX, "v.text:(beautiful are ducks)").vertexStream());
        assertCount(numV / strings.length * 2 - 10, graph.indexQuery(VINDEX, "v.text:(beautiful are ducks)").offset(10).vertexStream());
        long total = graph.indexQuery(VINDEX, "v.\"text\":(beautiful are ducks)").limit(Integer.MAX_VALUE).vertexStream().count();
        int limit = 10;
        long expectedLimitedCount = Math.min(total, limit);
        assertCount(expectedLimitedCount, graph.indexQuery(VINDEX, "v.\"text\":(beautiful are ducks)").limit(limit).vertexStream());
        assertEquals(expectedLimitedCount, (long) graph.indexQuery(VINDEX, "v.\"text\":(beautiful are ducks)").limit(limit).vertexTotals());
        assertCount(expectedLimitedCount, graph.indexQuery(VINDEX, "v.\"text\":(beautiful are ducks)").limit(limit).offset(10).vertexStream());
        assertEquals(expectedLimitedCount, (long) graph.indexQuery(VINDEX, "v.\"text\":(beautiful are ducks)").limit(limit).offset(10).vertexTotals());
        assertCount(0, graph.indexQuery(VINDEX, "v.\"text\":(beautiful are ducks)").limit(limit).offset(numV).vertexStream());
        assertEquals(0, (long) graph.indexQuery(VINDEX, "v.\"text\":(beautiful are ducks)").limit(limit).offset(numV).vertexTotals());
        //Test name mapping
        assertCount(numV / strings.length * 2, graph.indexQuery(VINDEX, "xtext:ducks").vertexStream());
        assertCount(0, graph.indexQuery(VINDEX, "text:ducks").vertexStream());
        //Test custom element identifier
        assertCount(numV / strings.length * 2, graph.indexQuery(VINDEX, "$v$text:ducks").setElementIdentifier("$v$").vertexStream());
        //assertCount(0, graph.indexQuery(VINDEX, "v.\"text\":ducks").setElementIdentifier("$v$").vertices()));

        //Same queries for edges
        assertCount(numV / strings.length * 2, graph.indexQuery(EINDEX, "e.text:ducks").edgeStream());
        total = graph.indexQuery(EINDEX, "e.text:ducks").limit(Integer.MAX_VALUE).edgeStream().count();
        expectedLimitedCount = Math.min(total, limit);
        assertEquals(total, (long) numV / strings.length * 2, graph.indexQuery(EINDEX, "e.text:ducks").edgeTotals());
        assertCount(numV / strings.length * 2, graph.indexQuery(EINDEX, "e.text:(farm uncle berry)").edgeStream());
        assertCount(numV / strings.length, graph.indexQuery(EINDEX, "e.text:(farm uncle berry) AND e.name:\"Uncle Berry has a farm\"").edgeStream());
        assertCount(numV / strings.length * 2, graph.indexQuery(EINDEX, "e.text:(beautiful are ducks)").edgeStream());
        assertCount(numV / strings.length * 2 - 10, graph.indexQuery(EINDEX, "e.text:(beautiful are ducks)").offset(10).edgeStream());
        total = graph.indexQuery(EINDEX, "e.\"text\":(beautiful are ducks)").limit(Integer.MAX_VALUE).edgeStream().count();
        assertCount(expectedLimitedCount, graph.indexQuery(EINDEX, "e.\"text\":(beautiful are ducks)").limit(limit).edgeStream());
        assertEquals(expectedLimitedCount, (long) graph.indexQuery(EINDEX, "e.\"text\":(beautiful are ducks)").limit(limit).edgeTotals());
        assertCount(expectedLimitedCount, graph.indexQuery(EINDEX, "e.\"text\":(beautiful are ducks)").limit(limit).offset(10).edgeStream());
        assertEquals(expectedLimitedCount, (long) graph.indexQuery(EINDEX, "e.\"text\":(beautiful are ducks)").limit(limit).offset(10).edgeTotals());
        assertCount(0, graph.indexQuery(EINDEX, "e.\"text\":(beautiful are ducks)").limit(limit).offset(numV).edgeStream());
        assertEquals(0, (long) graph.indexQuery(EINDEX, "e.\"text\":(beautiful are ducks)").limit(limit).offset(numV).edgeTotals());
        //Test name mapping
        assertCount(numV / strings.length * 2, graph.indexQuery(EINDEX, "text:ducks").edgeStream());

        //Same queries for properties
        assertCount(numV / strings.length * 2, graph.indexQuery(PINDEX, "p.text:ducks").propertyStream());
        total = graph.indexQuery(PINDEX, "p.text:ducks").limit(Integer.MAX_VALUE).propertyStream().count();
        expectedLimitedCount = Math.min(total, limit);
        assertEquals(total, (long) numV / strings.length * 2, graph.indexQuery(PINDEX, "p.text:ducks").propertyTotals());
        assertCount(numV / strings.length * 2, graph.indexQuery(PINDEX, "p.text:(farm uncle berry)").propertyStream());
        assertCount(numV / strings.length, graph.indexQuery(PINDEX, "p.text:(farm uncle berry) AND p.name:\"Uncle Berry has a farm\"").propertyStream());
        assertCount(numV / strings.length * 2, graph.indexQuery(PINDEX, "p.text:(beautiful are ducks)").propertyStream());
        assertCount(numV / strings.length * 2 - 10, graph.indexQuery(PINDEX, "p.text:(beautiful are ducks)").offset(10).propertyStream());
        total = graph.indexQuery(PINDEX, "p.\"text\":(beautiful are ducks)").limit(Integer.MAX_VALUE).propertyStream().count();
        assertCount(expectedLimitedCount, graph.indexQuery(PINDEX, "p.\"text\":(beautiful are ducks)").limit(limit).propertyStream());
        assertEquals(expectedLimitedCount, (long) graph.indexQuery(PINDEX, "p.\"text\":(beautiful are ducks)").limit(limit).propertyTotals());
        assertCount(expectedLimitedCount, graph.indexQuery(PINDEX, "p.\"text\":(beautiful are ducks)").limit(limit).offset(10).propertyStream());
        assertEquals(expectedLimitedCount, (long) graph.indexQuery(PINDEX, "p.\"text\":(beautiful are ducks)").limit(limit).offset(10).propertyTotals());
        assertCount(0, graph.indexQuery(PINDEX, "p.\"text\":(beautiful are ducks)").limit(limit).offset(numV).propertyStream());
        assertEquals(0, (long) graph.indexQuery(PINDEX, "p.\"text\":(beautiful are ducks)").limit(limit).offset(numV).propertyTotals());
        //Test name mapping
        assertCount(numV / strings.length * 2, graph.indexQuery(PINDEX, "text:ducks").propertyStream());
    }

    /**
     * Tests query parameters with raw indexQuery
     */
    @Test
    public void testRawQueriesWithParameters() {
        if (!supportsLuceneStyleQueries()) return;
        Parameter asc_sort_p = null;
        Parameter desc_sort_p = null;

        // ElasticSearch and Solr have different formats for sort parameters
        final String backend = readConfig.get(INDEX_BACKEND, INDEX);
        switch (backend) {
            case "elasticsearch":
                final Map<String, String> sortAsc = new HashMap<>();
                sortAsc.put("_score", "asc");
                asc_sort_p = new Parameter("sort", Collections.singletonList(sortAsc));
                final Map<String, String> sortDesc = new HashMap<>();
                sortDesc.put("_score", "desc");
                desc_sort_p = new Parameter("sort", Collections.singletonList(sortDesc));
                break;
            case "solr":
                asc_sort_p = new Parameter("sort", new String[]{"score asc"});
                desc_sort_p = new Parameter("sort", new String[]{"score desc"});
                break;
            case "lucene":
                return; // Ignore for lucene

            default:
                fail("Unknown index backend:" + backend);
                break;
        }

        final PropertyKey field1Key = mgmt.makePropertyKey("field1").dataType(String.class).make();
        mgmt.buildIndex("store1", Vertex.class).addKey(field1Key).buildMixedIndex(INDEX);
        mgmt.commit();

        final JanusGraphVertex v1 = tx.addVertex();
        final JanusGraphVertex v2 = tx.addVertex();
        final JanusGraphVertex v3 = tx.addVertex();

        v1.property("field1", "Hello Hello Hello Hello Hello Hello Hello Hello world");
        v2.property("field1", "Hello blue and yellow meet green");
        v3.property("field1", "Hello Hello world world");

        tx.commit();

        final List<JanusGraphVertex> vertices = graph.indexQuery("store1", "v.field1:(Hello)")
            .addParameter(asc_sort_p).vertexStream()
            .map(JanusGraphIndexQuery.Result::getElement)
            .collect(Collectors.toList());
        assertNotEmpty(vertices);
        final AtomicInteger idx = new AtomicInteger(vertices.size() - 1);
        // Verify this query returns the items in reverse order.
        graph.indexQuery("store1", "v.field1:(Hello)").addParameter(desc_sort_p).vertexStream()
            .map(JanusGraphIndexQuery.Result::getElement)
            .forEachOrdered(e -> assertEquals(vertices.get(idx.getAndDecrement()), e));
    }

    //A comparison of a TEXTSTRING key, a range or a not-equal, compares its strings whole, in the order the index
    //sorts them by, and not the words or phrases of its text, which are in lower case
    @Test
    public void testComparisonsOfADualMappedKeyCompareTheStringsWhole() {
        if (!indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) return;

        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, Mapping.TEXTSTRING.asParameter()).addKey(age)
            .buildMixedIndex(INDEX);
        finishSchema();

        final Map<Object, String> names = addNamedVertices();
        //Without a name, which no comparison of names finds
        tx.addVertex("age", 30);
        clopen();

        //The mixed index answers them alone, without memory
        evaluateQuery(tx.query().has("name", Cmp.LESS_THAN, "Long Zed"), ElementCategory.VERTEX,
            4, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Cmp.GREATER_THAN_EQUAL, "Long Little Lewis"), ElementCategory.VERTEX,
            4, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Cmp.NOT_EQUAL, "Long John Don"), ElementCategory.VERTEX,
            6, new boolean[]{true, true}, "mixed");
        assertNamesFound(names, P.lt("Long Zed"));
        assertNamesFound(names, P.lte("Middle Sister Mabel"));
        assertNamesFound(names, P.gt("Middle Sister Mabel"));
        assertNamesFound(names, P.gte("Long Little Lewis"));
        assertNamesFound(names, P.between("Long", "Middle"));
        assertNamesFound(names, P.neq("Long John Don"));
        assertEquals(Arrays.asList("Long John Don", "Long John Don Jr", "Long Little Lewis"), tx.traversal().V()
            .has("name", P.between("Long", "Middle")).order().by("name", asc).values("name").toList());
    }

    //The text predicates on a TEXTSTRING key which an index may leave to memory, the negated ones and
    //textContainsPhrase, find what they match either way
    @Test
    public void testNegatedAndPhraseTextPredicatesOfADualMappedKey() {
        if (!indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) return;

        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, Mapping.TEXTSTRING.asParameter()).addKey(age)
            .buildMixedIndex(INDEX);
        finishSchema();

        final Map<Object, String> names = addNamedVertices();
        tx.addVertex("age", 30);
        clopen();

        assertNamesFound(names, Text.textNotPrefix("Long"));
        assertNamesFound(names, Text.textNotRegex("Long.*"));
        assertNamesFound(names, Text.textNotFuzzy("Zod"));
        assertNamesFound(names, Text.textContainsPhrase("john don"));
        assertNamesFound(names, Text.textNotContains("long"));
        assertNamesFound(names, Text.textNotContainsPrefix("lit"));
        assertNamesFound(names, Text.textNotContainsRegex("lit.*"));
        assertNamesFound(names, Text.textNotContainsFuzzy("lewys"));
        assertNamesFound(names, Text.textNotContainsPhrase("john don"));
    }

    //Removing one value of a TEXTSTRING key of several values removes it from both of its fields: from the words, which
    //textContains reads, and from the whole strings, which equalities and ranges read
    @ParameterizedTest
    @ValueSource(strings = {"LIST", "SET"})
    public void testRemovedValueOfADualMappedKeyOfSeveralValuesIsNotFound(Cardinality cardinality) {
        if (!indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)
                || !indexFeatures.supportsCardinality(cardinality)) return;

        final PropertyKey alias = mgmt.makePropertyKey("alias").dataType(String.class).cardinality(cardinality).make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(alias, Mapping.TEXTSTRING.asParameter()).buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex vertex = tx.addVertex();
        vertex.property(cardinality.convert(), "alias", "Marko");
        final Object id = vertex.id();
        clopen();

        tx.traversal().V(id).properties("alias").hasValue("Marko").drop().iterate();
        tx.traversal().V(id).property(cardinality.convert(), "alias", "zed").iterate();
        clopen();

        assertFalse(tx.traversal().V().has("alias", Text.textContains("marko")).hasNext());
        assertFalse(tx.traversal().V().has("alias", P.lt("N")).hasNext());
        assertFalse(tx.traversal().V().has("alias", "Marko").hasNext());
        assertEquals(Collections.singletonList(id), tx.traversal().V().has("alias", "zed").id().toList());
    }

    //The values of a SET key which differ only in case have the same words, which the key holds for each of them:
    //removing one of the values leaves the words of the other, and a value put back is held once
    @ParameterizedTest
    @ValueSource(strings = {"DEFAULT", "TEXT", "TEXTSTRING"})
    public void testWordsOfASetValueStayWhenACaseVariantOfItIsRemoved(Mapping mapping) {
        if (!indexFeatures.supportsCardinality(Cardinality.SET)
                || (mapping != Mapping.DEFAULT && !indexFeatures.supportsStringMapping(mapping))) return;

        final PropertyKey alias = mgmt.makePropertyKey("alias").dataType(String.class).cardinality(Cardinality.SET)
            .make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(alias, mapping.asParameter()).buildMixedIndex(INDEX);
        finishSchema();

        final Object addedLater = tx.addVertex("alias", "zed").id();
        final JanusGraphVertex vertex = tx.addVertex("alias", "abc");
        vertex.property(VertexProperty.Cardinality.set, "alias", "ABC");
        final Object addedTogether = vertex.id();
        final Object putBack = tx.addVertex("alias", "qq").id();
        clopen();
        //A case variant added in a transaction of its own, and a value set again, which replaces its property
        tx.traversal().V(addedLater).property(VertexProperty.Cardinality.set, "alias", "Zed").iterate();
        tx.traversal().V(putBack).property(VertexProperty.Cardinality.set, "alias", "qq").iterate();
        clopen();
        tx.traversal().V(addedLater).properties("alias").hasValue("zed").drop().iterate();
        tx.traversal().V(addedTogether).properties("alias").hasValue("abc").drop().iterate();
        tx.traversal().V(putBack).properties("alias").drop().iterate();
        clopen();

        assertEquals(Collections.singletonList(addedLater),
            tx.traversal().V().has("alias", Text.textContains("zed")).id().toList());
        assertEquals(Collections.singletonList(addedTogether),
            tx.traversal().V().has("alias", Text.textContains("abc")).id().toList());
        assertFalse(tx.traversal().V().has("alias", Text.textContains("qq")).hasNext());
        if (mapping == Mapping.TEXTSTRING) {
            assertEquals(Collections.singletonList(addedLater), tx.traversal().V().has("alias", "Zed").id().toList());
            assertFalse(tx.traversal().V().has("alias", "zed").hasNext());
            assertFalse(tx.traversal().V().has("alias", "qq").hasNext());
        }
    }

    //Vertices with names of mixed case and several words, by their ids
    private Map<Object, String> addNamedVertices() {
        final Map<Object, String> names = new HashMap<>();
        for (final String n : Arrays.asList("Long John Don", "Don John Long", "Long John Don Jr", "Long Little Lewis",
                "Middle Sister Mabel", "big brother bob", "Zed")) {
            names.put(tx.addVertex("name", n).id(), n);
        }
        return names;
    }

    //The vertices which a predicate on names finds, against those whose names match it
    @SuppressWarnings("unchecked")
    private <V> void assertNamesFound(Map<Object, String> names, P<V> predicate) {
        final Set<Object> expected = names.entrySet().stream().filter(e -> predicate.test((V) e.getValue()))
            .map(Map.Entry::getKey).collect(Collectors.toSet());
        assertEquals(expected, tx.traversal().V().has("name", predicate).id().toSet(), predicate.toString());
    }

    @Test
    public void testDualMapping() {
        if (!indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) return;

        final PropertyKey name = makeKey("name", String.class);
        final JanusGraphIndex mixed = mgmt.buildIndex("mixed", Vertex.class).addKey(name, Mapping.TEXTSTRING.asParameter()).buildMixedIndex(INDEX);
        mixed.name();
        finishSchema();


        tx.addVertex("name", "Long John Don");
        tx.addVertex("name", "Long Little Lewis");
        tx.addVertex("name", "Middle Sister Mabel");

        clopen();
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, "Long John Don"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "Long"), ElementCategory.VERTEX,
                2, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "Long Don"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS_PREFIX, "Lon"), ElementCategory.VERTEX,
                2, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS_REGEX, "Lit*le"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        //The expression matches a word whole, not a part of it: "lit" none, "l.*e" only "little" and not "middle"
        evaluateQuery(tx.query().has("name", Text.CONTAINS_REGEX, "lit"), ElementCategory.VERTEX,
                0, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS_REGEX, "l.*e"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.REGEX, "Long.*"), ElementCategory.VERTEX,
                2, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.PREFIX, "Middle"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.FUZZY, "Long john Don"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS_FUZZY, "Midle"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().orderBy("name", asc), ElementCategory.VERTEX,
                3, new boolean[]{false, false}, tx.getPropertyKey("name"), Order.ASC);
        evaluateQuery(tx.query().orderBy("name", desc), ElementCategory.VERTEX,
                3, new boolean[]{false, false}, tx.getPropertyKey("name"), Order.DESC);
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "Long").orderBy("name", asc), ElementCategory.VERTEX,
                2, new boolean[]{true, true}, tx.getPropertyKey("name"), Order.ASC, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "Long").orderBy("name", desc), ElementCategory.VERTEX,
                2, new boolean[]{true, true}, tx.getPropertyKey("name"), Order.DESC, "mixed");

        for (final Vertex u : tx.getVertices()) {
            final String n = u.value("name");
            if (n.endsWith("Don")) {
                u.remove();
            } else if (n.endsWith("Lewis")) {
                u.property(VertexProperty.Cardinality.single, "name", "Big Brother Bob");
            } else if (n.endsWith("Mabel")) {
                u.property("name").remove();
            }
        }

        clopen();

        evaluateQuery(tx.query().has("name", Text.CONTAINS, "Long"), ElementCategory.VERTEX,
                0, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "Big"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.PREFIX, "Big"), ElementCategory.VERTEX,
                1, new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("name", Text.PREFIX, "Middle"), ElementCategory.VERTEX,
                0, new boolean[]{true, true}, "mixed");

    }

    /**
     * Strings come in the order of their code points, the order of their UTF-8 bytes in which the indexes sort them,
     * whether an index sorts them, the transaction's new vertices are merged into what it returns, or JanusGraph sorts
     * them in memory: U+E000 to U+FFFF come before the characters from U+10000 by code point, after them by UTF-16
     * unit.
     */
    @Test
    public void testStringsAreOrderedByCodePoint() {
        final PropertyKey tag = makeKey("tag", String.class);
        final PropertyKey name = makeKey("name", String.class);
        makeKey("unindexedName", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(tag, getStringMapping()).addKey(name, getStringMapping())
            .buildMixedIndex(INDEX);
        finishSchema();

        final List<String> stored = Arrays.asList("z", "\uE000", "\uFFFF", "\uD83D\uDE00a");
        for (final String s : stored) {
            tx.addVertex("tag", "t", "name", s, "unindexedName", s);
        }
        clopen();
        final GraphTraversalSource g = tx.traversal();
        assertEquals(stored, g.V().has("tag", "t").order().by("name", asc).values("name").toList());
        assertEquals(stored.subList(0, 2),
            g.V().has("tag", "t").order().by("name", asc).limit(2).values("name").toList());
        assertEquals(Arrays.asList("\uD83D\uDE00a", "\uFFFF"),
            g.V().has("tag", "t").order().by("name", desc).limit(2).values("name").toList());

        final List<String> byCodePoint = Arrays.asList("a", "z", "\uE000", "\uE000a", "\uFFFF", "\uD83D\uDE00",
            "\uD83D\uDE00a", "\uD83D\uDE01");
        for (final String s : Arrays.asList("a", "\uE000a", "\uD83D\uDE00", "\uD83D\uDE01")) {
            tx.addVertex("tag", "t", "name", s, "unindexedName", s);
        }
        final List<String> reversed = ImmutableList.copyOf(byCodePoint).reverse();
        //The new vertices merged into the order of the index
        assertEquals(byCodePoint, g.V().has("tag", "t").order().by("name", asc).values("name").toList());
        assertEquals(byCodePoint.subList(0, 5),
            g.V().has("tag", "t").order().by("name", asc).limit(5).values("name").toList());
        assertEquals(reversed.subList(0, 5),
            g.V().has("tag", "t").order().by("name", desc).limit(5).values("name").toList());
        //All of them sorted in memory, by a key which no index holds
        assertEquals(byCodePoint,
            g.V().has("tag", "t").order().by("unindexedName", asc).values("unindexedName").toList());
        assertEquals(byCodePoint.subList(0, 5),
            g.V().has("tag", "t").order().by("unindexedName", asc).limit(5).values("unindexedName").toList());
        assertEquals(reversed.subList(0, 5),
            g.V().has("tag", "t").order().by("unindexedName", desc).limit(5).values("unindexedName").toList());
    }

    /**
     * A condition on strings which JanusGraph checks itself compares them by code point, as the index which answers it
     * and the query's order do: on what the index returns where it doesn't answer the whole query, on the vertices the
     * transaction changed, which the index has as they were, and on those it added. By UTF-16 unit, U+1F600 and
     * U+1F601, whose first units are surrogates, come before U+E000.
     */
    @Test
    public void testConditionsCheckedInMemoryCompareStringsByCodePoint() {
        final PropertyKey tag = makeKey("tag", String.class);
        final PropertyKey name = makeKey("name", String.class);
        makeKey("unindexed", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(tag, getStringMapping()).addKey(name, getStringMapping())
            .buildMixedIndex(INDEX);
        finishSchema();

        for (final String s : Arrays.asList("a", "\uE000", "\uFFFF", "\uD83D\uDE00")) {
            tx.addVertex("tag", "t", "name", s, "unindexed", "u");
        }
        clopen();
        final GraphTraversalSource g = tx.traversal();
        //Answered by the index alone, and checked in memory as well, as the index doesn't hold the other key
        assertEquals(Arrays.asList("\uFFFF", "\uD83D\uDE00"), g.V().has("tag", "t").has("name", P.gt("\uE000"))
            .order().by("name", asc).values("name").toList());
        assertEquals(Arrays.asList("\uFFFF", "\uD83D\uDE00"), g.V().has("tag", "t").has("name", P.gt("\uE000"))
            .has("unindexed", "u").order().by("name", asc).values("name").toList());
        assertEquals(Arrays.asList("a", "\uE000", "\uFFFF"), g.V().has("tag", "t").has("name", P.lt("\uD83D\uDE00"))
            .has("unindexed", "u").order().by("name", asc).values("name").toList());

        //A stored vertex which the transaction changes, and new ones
        g.V().has("tag", "t").has("name", "\uD83D\uDE00").property("unindexed", "v").iterate();
        for (final String s : Arrays.asList("\uE000a", "\uD83D\uDE01")) {
            tx.addVertex("tag", "t", "name", s, "unindexed", "u");
        }
        final List<String> byCodePoint = Arrays.asList("a", "\uE000", "\uE000a", "\uFFFF", "\uD83D\uDE00",
            "\uD83D\uDE01");
        assertEquals(byCodePoint.subList(2, 6), g.V().has("tag", "t").has("name", P.gt("\uE000"))
            .order().by("name", asc).values("name").toList());
        //Keyset paging, each page from the last name of the page before
        final List<String> paged = new ArrayList<>();
        List<String> page = g.V().has("tag", "t").order().by("name", asc).limit(2).<String>values("name").toList();
        for (int i = 0; !page.isEmpty(); i++) {
            assertTrue(i < 10, "pages without end: " + paged);
            paged.addAll(page);
            page = g.V().has("tag", "t").has("name", P.gt(page.get(page.size() - 1))).order().by("name", asc).limit(2)
                .<String>values("name").toList();
        }
        assertEquals(byCodePoint, paged);
    }

    @Tag(TestCategory.BRITTLE_TESTS)
    @Test
    public void testIndexReplay() throws Exception {
        final TimestampProvider times = graph.getConfiguration().getTimestampProvider();
        final Instant startTime = times.getTime();
        clopen(option(SYSTEM_LOG_TRANSACTIONS), true
                , option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG), Duration.ofMillis(50)
                , option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250)
                , option(MAX_COMMIT_TIME), Duration.ofSeconds(1)
                , option(STORAGE_WRITE_WAITTIME), Duration.ofMillis(300)
                , option(TestMockIndexProvider.INDEX_BACKEND_PROXY, INDEX), readConfig.get(INDEX_BACKEND, INDEX)
                , option(INDEX_BACKEND, INDEX), TestMockIndexProvider.class.getName()
                , option(TestMockIndexProvider.INDEX_MOCK_FAILADD, INDEX), true
        );

        final PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        final PropertyKey age = mgmt.makePropertyKey("age").dataType(Integer.class).make();
        mgmt.buildIndex("mi", Vertex.class).addKey(name, getTextMapping()).addKey(age).buildMixedIndex(INDEX);
        finishSchema();
        final Vertex[] vs = new JanusGraphVertex[4];

        vs[0] = tx.addVertex("name", "Big Boy Bobson", "age", 55);
        newTx();
        vs[1] = tx.addVertex("name", "Long Little Lewis", "age", 35);
        vs[2] = tx.addVertex("name", "Tall Long Tiger", "age", 75);
        vs[3] = tx.addVertex("name", "Long John Don", "age", 15);
        newTx();
        vs[2] = getV(tx, vs[2]);
        vs[2].remove();
        vs[3] = getV(tx, vs[3]);
        vs[3].property(VertexProperty.Cardinality.single, "name", "Bad Boy Badsy");
        vs[3].property("age").remove();
        newTx();
        vs[0] = getV(tx, vs[0]);
        vs[0].property(VertexProperty.Cardinality.single, "age", 66);
        newTx();

        clopen(RECOVERY_LOG_READS);
        //Just to make sure nothing has been persisted to index
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy"),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "mi");
        /*
        Transaction Recovery
         */
        final TransactionRecovery recovery = JanusGraphFactory.startTransactionRecovery(graph, startTime);
        awaitRecoveredTransactions(recovery, 5, RECOVERY_SETTLING);

        recovery.shutdown();
        final long[] recoveryStats = ((StandardTransactionLogProcessor) recovery).getStatistics();

        clopen();

        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy"),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "long"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
//        JanusGraphVertex v = Iterables.getOnlyElement(tx.query().has("name",Text.CONTAINS,"long").vertices());
//        System.out.println(v.getProperty("age"));
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "long").interval("age", 30, 40),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("age", 75),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy").interval("age", 60, 70),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().interval("age", 0, 100),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "mi");


        assertEquals(1, recoveryStats[0]); //schema transaction was successful
        assertEquals(4, recoveryStats[1]); //all 4 index transaction had provoked errors in the indexing backend
    }

    @Test
    public void testRecoveryWaitsForAFinalStatusReadOnePollLater() throws Exception {
        final String userLogName = "recovery";
        //The commit spends 2.5 s in its index write before it writes its user-log event and its final status, which
        //leaves the rest of the commit 2.5 s to fit in max-commit-time on a slow index backend. Recovery, started as
        //the commit returns, reads the log up to 2 s back in its first poll, which takes in the commit's first entries
        //but not its final status, and reads that in its next poll, 6 s later
        clopen(option(SYSTEM_LOG_TRANSACTIONS), true
                , option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG), Duration.ofSeconds(2)
                , option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofSeconds(6)
                , option(MAX_COMMIT_TIME), Duration.ofSeconds(5)
                , option(KCVSLog.LOG_READ_LAG_TIME, USER_LOG), Duration.ofMillis(50)
                , option(LOG_READ_INTERVAL, USER_LOG), Duration.ofMillis(250)
                , option(LOG_SEND_DELAY, USER_LOG), Duration.ZERO
                , option(TestMockIndexProvider.INDEX_BACKEND_PROXY, INDEX), readConfig.get(INDEX_BACKEND, INDEX)
                , option(INDEX_BACKEND, INDEX), TestMockIndexProvider.class.getName()
                , option(TestMockIndexProvider.INDEX_MOCK_MUTATION_DELAY, INDEX), Duration.ofMillis(2500)
        );
        final PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        mgmt.buildIndex("mi", Vertex.class).addKey(name, getTextMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final Instant startTime = graph.getConfiguration().getTimestampProvider().getTime();
        final JanusGraphTransaction logged = graph.buildTransaction().logIdentifier(userLogName).start();
        logged.addVertex("name", "Sent Once");
        logged.commit();
        final TransactionRecovery recovery = JanusGraphFactory.startTransactionRecovery(graph, startTime);
        final AtomicInteger userLogEvents = new AtomicInteger();
        final LogProcessorFramework userLogs = JanusGraphFactory.openTransactionLog(graph);
        userLogs.addLogProcessor(userLogName).setStartTime(startTime).setRetryAttempts(1)
                .addProcessor((tx, txId, changes) -> userLogEvents.incrementAndGet()).build();
        try {
            //Not settled: with this test's slower reads a second count would come late, and the user-log event which
            //recovery sends again with it shows the same sooner
            final long[] recoveryStats = awaitRecoveredTransactions(recovery, 1, Duration.ZERO);
            //The commit's own event arrives within the user log's read interval, and one recovery had sent again
            //with the count above would arrive within another, so that gets a second to show
            final long eventDeadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (userLogEvents.get() < 1 && System.nanoTime() - eventDeadline < 0) {
                Thread.sleep(100L);
            }
            Thread.sleep(1000L);
            assertEquals(1, userLogEvents.get());
            assertArrayEquals(new long[]{1, 0, 0}, recoveryStats); //the transaction succeeded
        } finally {
            userLogs.shutdown();
            recovery.shutdown();
        }
    }

    @Test
    public void testRecoveryTimesATransactionByItsFirstEntryAndNotByItsCommitTime() throws Exception {
        final String userLogName = "backdated";
        clopen(option(SYSTEM_LOG_TRANSACTIONS), true
                , option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG), Duration.ofMillis(50)
                , option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250)
                , option(MAX_COMMIT_TIME), Duration.ofSeconds(1)
                , option(KCVSLog.LOG_READ_LAG_TIME, USER_LOG), Duration.ofMillis(50)
                , option(LOG_READ_INTERVAL, USER_LOG), Duration.ofMillis(250)
                , option(LOG_SEND_DELAY, USER_LOG), Duration.ZERO
        );
        final PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        mgmt.buildIndex("mi", Vertex.class).addKey(name, getTextMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final Instant startTime = graph.getConfiguration().getTimestampProvider().getTime();
        final TransactionRecovery recovery = JanusGraphFactory.startTransactionRecovery(graph, startTime);
        final AtomicInteger userLogEvents = new AtomicInteger();
        final LogProcessorFramework userLogs = JanusGraphFactory.openTransactionLog(graph);
        userLogs.addLogProcessor(userLogName).setStartTime(startTime).setRetryAttempts(1)
                .addProcessor((tx, txId, changes) -> userLogEvents.incrementAndGet()).build();
        try {
            //A commit time an hour back, as a job which backdates its writes sets one. The transaction's log entries
            //carry the times they were written at, and recovery has to time the transaction by those: timed by its
            //commit time, it would be given up on the moment its first entry is read
            final JanusGraphTransaction backdated = graph.buildTransaction().logIdentifier(userLogName)
                .commitTime(startTime.minus(Duration.ofHours(1))).start();
            backdated.addVertex("name", "Long Ago");
            backdated.commit();

            //Settled: timed by its commit time, the transaction would be counted once per entry, and the first of those
            //counts, from its first entry, comes before the others
            final long[] recoveryStats = awaitRecoveredTransactions(recovery, 1, RECOVERY_SETTLING);
            assertArrayEquals(new long[]{1, 0, 0}, recoveryStats); //the transaction succeeded, once
            assertEquals(1, userLogEvents.get());
        } finally {
            userLogs.shutdown();
            recovery.shutdown();
        }
    }

    /**
     * Waits until the recovery has counted the given number of transactions, succeeded or failed, and then for the
     * settling time on top, or until it counts more, so that a count above the expected one shows instead of being cut
     * short by the shutdown which follows. Returns its statistics.
     */
    private static long[] awaitRecoveredTransactions(TransactionRecovery recovery, long transactions,
                                                     Duration settling) throws InterruptedException {
        final StandardTransactionLogProcessor processor = (StandardTransactionLogProcessor) recovery;
        final long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
        long[] statistics = processor.getStatistics();
        while (statistics[0] + statistics[1] < transactions && System.nanoTime() - deadline < 0) {
            Thread.sleep(100L);
            statistics = processor.getStatistics();
        }
        assertTrue(statistics[0] + statistics[1] >= transactions, "recovery counted " + statistics[0] + " succeeded "
            + "and " + statistics[1] + " failed transactions within a minute, fewer than the " + transactions
            + " expected");
        final long settled = System.nanoTime() + settling.toNanos();
        while (statistics[0] + statistics[1] <= transactions && System.nanoTime() - settled < 0) {
            Thread.sleep(100L);
            statistics = processor.getStatistics();
        }
        return statistics;
    }

    @Tag(TestCategory.BRITTLE_TESTS)
    @Test
    public void testRecurringIndexReplay() throws Exception {
        final TimestampProvider times = graph.getConfiguration().getTimestampProvider();
        final Instant startTimeDay1 = times.getTime();
        clopen(option(SYSTEM_LOG_TRANSACTIONS), true
                , option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG), Duration.ofMillis(50)
                , option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250)
                , option(MAX_COMMIT_TIME), Duration.ofSeconds(1)
                , option(STORAGE_WRITE_WAITTIME), Duration.ofMillis(300)
                , option(TestMockIndexProvider.INDEX_BACKEND_PROXY, INDEX), readConfig.get(INDEX_BACKEND, INDEX)
                , option(INDEX_BACKEND, INDEX), TestMockIndexProvider.class.getName()
                , option(TestMockIndexProvider.INDEX_MOCK_FAILADD, INDEX), true
        );

        final PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        final PropertyKey age = mgmt.makePropertyKey("age").dataType(Integer.class).make();
        mgmt.buildIndex("mi", Vertex.class).addKey(name, getTextMapping()).addKey(age).buildMixedIndex(INDEX);
        finishSchema();

        // Simulating DAY 1 data ingestion when indexing backend is down
        final Vertex[] vs = new JanusGraphVertex[4];

        vs[0] = tx.addVertex("name", "Big Boy Bobson", "age", 55);
        newTx();
        vs[1] = tx.addVertex("name", "Long Little Lewis", "age", 35);
        vs[2] = tx.addVertex("name", "Tall Long Tiger", "age", 75);
        vs[3] = tx.addVertex("name", "Long John Don", "age", 15);
        newTx();
        vs[2] = getV(tx, vs[2]);
        vs[2].remove();
        vs[3] = getV(tx, vs[3]);
        vs[3].property(VertexProperty.Cardinality.single, "name", "Bad Boy Badsy");
        vs[3].property("age").remove();
        newTx();
        vs[0] = getV(tx, vs[0]);
        vs[0].property(VertexProperty.Cardinality.single, "age", 66);
        newTx();

        clopen(RECOVERY_LOG_READS);
        //Just to make sure nothing has been persisted to index
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy"),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "mi");

        // Simulating DAY 1 index recovery when indexing backend is up
        /*
        Transaction Recovery
         */
        final TransactionRecovery recoveryDay1 = JanusGraphFactory.startRecurringTransactionRecovery(graph, startTimeDay1);
        final long[] recoveryStatsDay1 = awaitRecoveredTransactions(recoveryDay1, 5, RECOVERY_SETTLING);
        recoveryDay1.shutdown();

        clopen();

        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy"),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "long"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "long").interval("age", 30, 40),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("age", 75),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy").interval("age", 60, 70),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().interval("age", 0, 100),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "mi");

        assertEquals(1, recoveryStatsDay1[0]); //schema transaction was successful
        assertEquals(4, recoveryStatsDay1[1]); //all 4 index transaction had provoked errors in the indexing backend
        assertEquals(0, recoveryStatsDay1[2]); //no exception happened while recovering the failed index transactions

        // wait for simulating some time between daily ingestions
        Thread.sleep(12000L);

        // Simulating DAY 2 data ingestion when indexing backend is down
        final Instant startTimeDay2 = times.getTime();
        clopen(option(SYSTEM_LOG_TRANSACTIONS), true
                , option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG), Duration.ofMillis(50)
                , option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250)
                , option(MAX_COMMIT_TIME), Duration.ofSeconds(1)
                , option(STORAGE_WRITE_WAITTIME), Duration.ofMillis(300)
                , option(TestMockIndexProvider.INDEX_BACKEND_PROXY, INDEX), readConfig.get(INDEX_BACKEND, INDEX)
                , option(INDEX_BACKEND, INDEX), TestMockIndexProvider.class.getName()
                , option(TestMockIndexProvider.INDEX_MOCK_FAILADD, INDEX), true
        );

        final Vertex[] vs2 = new JanusGraphVertex[4];

        vs2[0] = tx.addVertex("name", "Big Girl Betty", "age", 45);
        newTx();
        vs2[1] = tx.addVertex("name", "Short Little Lucy", "age", 25);
        vs2[2] = tx.addVertex("name", "Small Short Susan", "age", 65);
        vs2[3] = tx.addVertex("name", "Short Jolie Don", "age", 10);
        newTx();
        vs2[2] = getV(tx, vs2[2]);
        vs2[2].remove();
        vs2[3] = getV(tx, vs2[3]);
        vs2[3].property(VertexProperty.Cardinality.single, "name", "Bad Girl Barby");
        vs2[3].property("age").remove();
        newTx();
        vs2[0] = getV(tx, vs2[0]);
        vs2[0].property(VertexProperty.Cardinality.single, "age", 56);
        newTx();

        clopen(RECOVERY_LOG_READS);
        //Just to make sure nothing has been persisted to index
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "girl"),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "mi");

        // Simulating DAY 2 index recovery when indexing backend is up
        /*
        Transaction Recovery
         */
        final TransactionRecovery recoveryDay2 = JanusGraphFactory.startRecurringTransactionRecovery(graph, startTimeDay2);
        final long[] recoveryStatsDay2 = awaitRecoveredTransactions(recoveryDay2, 4, RECOVERY_SETTLING);
        recoveryDay2.shutdown();

        clopen();

        evaluateQuery(tx.query().has("name", Text.CONTAINS, "girl"),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "short"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "short").interval("age", 20, 30),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("age", 65),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "girl").interval("age", 50, 60),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "mi");
        evaluateQuery(tx.query().interval("age", 0, 100),
                ElementCategory.VERTEX, 4, new boolean[]{true, true}, "mi");

        assertEquals(0, recoveryStatsDay2[0]); //no transaction was successful
        assertEquals(4, recoveryStatsDay2[1]); //all 4 index transaction had provoked errors in the indexing backend
        assertEquals(0, recoveryStatsDay2[2]); //no exception happened while recovering the failed index transactions

        // wait for simulating some time between daily ingestions
        Thread.sleep(6000L);

        // Simulating DAY 3 data ingestion when indexing backend is down
        final Instant startTimeDay3 = times.getTime();

        clopen(option(SYSTEM_LOG_TRANSACTIONS), true
                , option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG), Duration.ofMillis(50)
                , option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250)
                , option(MAX_COMMIT_TIME), Duration.ofSeconds(1)
                , option(STORAGE_WRITE_WAITTIME), Duration.ofMillis(300)
                , option(TestMockIndexProvider.INDEX_BACKEND_PROXY, INDEX), readConfig.get(INDEX_BACKEND, INDEX)
                , option(INDEX_BACKEND, INDEX), TestMockIndexProvider.class.getName()
                , option(TestMockIndexProvider.INDEX_MOCK_FAILADD, INDEX), true
        );

        final Vertex[] vs3 = new JanusGraphVertex[1];

        vs3[0] = tx.addVertex("name", "Random Person", "age", 101);
        newTx();

        // Just to make sure nothing has been persisted to index
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "random"),
                ElementCategory.VERTEX, 0, new boolean[] { true, true }, "mi");

        clopen(option(SYSTEM_LOG_TRANSACTIONS), true, option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG),
                Duration.ofMillis(50), option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250),
                option(MAX_COMMIT_TIME), Duration.ofSeconds(1), option(STORAGE_WRITE_WAITTIME), Duration.ofMillis(300),
                option(TestMockIndexProvider.INDEX_BACKEND_PROXY, INDEX), readConfig.get(INDEX_BACKEND, INDEX),
                option(INDEX_BACKEND, INDEX), TestMockIndexProvider.class.getName(),
                option(TestMockIndexProvider.INDEX_MOCK_FAILADD, INDEX), true);

        // Simulating DAY 3 index recovery when indexing backend is still down
        /*
         * Transaction Recovery
         */
        final TransactionRecovery recoveryDay3_1 = JanusGraphFactory.startRecurringTransactionRecovery(graph, startTimeDay3);
        final long[] recoveryStatsDay3_1 = awaitRecoveredTransactions(recoveryDay3_1, 1, RECOVERY_SETTLING);
        recoveryDay3_1.shutdown();

        clopen(RECOVERY_LOG_READS);

        evaluateQuery(tx.query().has("name", Text.CONTAINS, "random"),
                ElementCategory.VERTEX, 0, new boolean[] { true, true }, "mi");

        assertEquals(0, recoveryStatsDay3_1[0]); //no transaction was successful
        assertEquals(1, recoveryStatsDay3_1[1]); //the single index transaction had provoked errors in the indexing backend
        assertEquals(1, recoveryStatsDay3_1[2]); //exception happened while recovering the failed index transaction

        // wait
        Thread.sleep(6000L);

        // Simulating DAY 3 index recovery when finally indexing backend is up again
        final TransactionRecovery recoveryDay3_2 = JanusGraphFactory.startRecurringTransactionRecovery(graph, startTimeDay3);
        final long[] recoveryStatsDay3_2 = awaitRecoveredTransactions(recoveryDay3_2, 1, RECOVERY_SETTLING);
        recoveryDay3_2.shutdown();

        clopen();

        // check if the recovery was indeed successful and the "Random Person" vertex can be retrieved via the index
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "random"),
                ElementCategory.VERTEX, 1, new boolean[] { true, true }, "mi");

        assertEquals(0, recoveryStatsDay3_2[0]); //no transaction was successful
        assertEquals(1, recoveryStatsDay3_2[1]); //the single index transaction had provoked errors in the indexing backend
        assertEquals(0, recoveryStatsDay3_2[2]); //no exception happened while recovering the failed index transaction
    }

    // this test is needed to make sure that recurring transaction recovery starts reading the write-ahead
    // log from the correct start time
    // testRecurringIndexReplay() test can't test this since it opens and closes the graph multiple 
    // times and when a graph is closed, the ReadMarker got deleted and recreated once the recovery
    // is started again.  testRecurringIndexReplay() test will pass even if the recurring ReadMarker's
    // start time is not changed to the correct start time
    @Tag(TestCategory.BRITTLE_TESTS)
    @Test
    public void testRecurringIndexReplayWithDifferentStartTime() throws Exception {
        final TimestampProvider times = graph.getConfiguration().getTimestampProvider();
        clopen(option(SYSTEM_LOG_TRANSACTIONS), true, option(KCVSLog.LOG_READ_LAG_TIME, TRANSACTION_LOG),
                Duration.ofMillis(50), option(LOG_READ_INTERVAL, TRANSACTION_LOG), Duration.ofMillis(250),
                option(MAX_COMMIT_TIME), Duration.ofSeconds(1), option(STORAGE_WRITE_WAITTIME), Duration.ofMillis(300),
                option(TestMockIndexProvider.INDEX_BACKEND_PROXY, INDEX), readConfig.get(INDEX_BACKEND, INDEX),
                option(INDEX_BACKEND, INDEX), TestMockIndexProvider.class.getName(),
                option(TestMockIndexProvider.INDEX_MOCK_FAILADD, INDEX), true);

        final PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        final PropertyKey age = mgmt.makePropertyKey("age").dataType(Integer.class).make();
        mgmt.buildIndex("mi", Vertex.class).addKey(name, getTextMapping()).addKey(age).buildMixedIndex(INDEX);
        finishSchema();

        final Instant startTimeBatch1 = times.getTime();

        // Simulating BATCH 1 data ingestion when indexing backend is down
        final Vertex[] vs = new JanusGraphVertex[4];

        vs[0] = tx.addVertex("name", "Big Boy Bobson", "age", 55);
        newTx();
        vs[1] = tx.addVertex("name", "Long Little Lewis", "age", 35);
        vs[2] = tx.addVertex("name", "Tall Long Tiger", "age", 75);
        vs[3] = tx.addVertex("name", "Long John Don", "age", 15);
        newTx();

        //Just to make sure nothing has been persisted to index
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy"),
                ElementCategory.VERTEX, 0, new boolean[] { true, true }, "mi");

        // Simulating BATCH 1 index recovery when indexing backend is still down
        /*
        Transaction Recovery
         */
        final TransactionRecovery recoveryBatch1 = JanusGraphFactory.startRecurringTransactionRecovery(graph,
                startTimeBatch1);
        final long[] recoveryStatsBatch1 = awaitRecoveredTransactions(recoveryBatch1, 2, RECOVERY_SETTLING);
        recoveryBatch1.shutdown();

        assertEquals(0, recoveryStatsBatch1[0]); //no transaction was successful
        assertEquals(2, recoveryStatsBatch1[1]); //the two index transactions had provoked errors in the indexing backend
        assertEquals(2, recoveryStatsBatch1[2]); //exception happened while recovering the two failed index transactions

        // Simulating BATCH 2 data ingestion when indexing backend is down
        final Instant startTimeBatch2 = times.getTime();
        final Vertex[] vs2 = new JanusGraphVertex[4];

        vs2[0] = tx.addVertex("name", "Big Girl Betty", "age", 45);
        newTx();
        vs2[1] = tx.addVertex("name", "Short Little Lucy", "age", 25);
        vs2[2] = tx.addVertex("name", "Small Short Susan", "age", 65);
        vs2[3] = tx.addVertex("name", "Short Jolie Don", "age", 10);
        newTx();

        //Just to make sure nothing has been persisted to index
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "boy"),
                ElementCategory.VERTEX, 0, new boolean[] { true, true }, "mi");
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "girl"),
                ElementCategory.VERTEX, 0, new boolean[] { true, true }, "mi");

        // Simulating BATCH 2 index recovery when indexing backend is still down
        /*
        Transaction Recovery
         */
        final TransactionRecovery recoveryBatch2 = JanusGraphFactory.startRecurringTransactionRecovery(graph,
                startTimeBatch2);
        final long[] recoveryStatsBatch2 = awaitRecoveredTransactions(recoveryBatch2, 2, RECOVERY_SETTLING);
        recoveryBatch2.shutdown();

        assertEquals(0, recoveryStatsBatch2[0]); //no transaction was successful
        assertEquals(2, recoveryStatsBatch2[1]); //the two index transactions had provoked errors in the indexing backend
        assertEquals(2, recoveryStatsBatch2[2]); //exception happened while recovering the two failed index transactions

        // Simulating BATCH 1 and 2 index recovery when indexing backend is still down
        /*
        Transaction Recovery
         */
        final TransactionRecovery recoveryBatch1_2 = JanusGraphFactory.startRecurringTransactionRecovery(graph,
                startTimeBatch1);
        final long[] recoveryStatsBatch1_2 = awaitRecoveredTransactions(recoveryBatch1_2, 4, RECOVERY_SETTLING);
        recoveryBatch1_2.shutdown();

        assertEquals(0, recoveryStatsBatch1_2[0]); //no transaction was successful
        assertEquals(4, recoveryStatsBatch1_2[1]); //the four index transactions had provoked errors in the indexing backend
        assertEquals(4, recoveryStatsBatch1_2[2]); //exception happened while recovering the four failed index transactions
    }

    // flaky test: https://github.com/JanusGraph/janusgraph/issues/2272
    @RepeatedIfExceptionsTest(repeats = 3)
    public void testIndexUpdatesWithoutReindex() throws InterruptedException, ExecutionException {
        final Object[] settings = new Object[]{option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ofMillis(0),
                option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
                option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250)
        };

        clopen(settings);
        final String defText = "Mountain rocks are great friends";
        final int defTime = 5;
        final double defHeight = 101.1;
        final String[] defPhones = new String[]{"1234", "5678"};

        //Creates types and index only two keys key
        mgmt.makePropertyKey("time").dataType(Integer.class).make();
        final PropertyKey text = mgmt.makePropertyKey("text").dataType(String.class).make();

        mgmt.makePropertyKey("height").dataType(Double.class).make();
        if (indexFeatures.supportsCardinality(Cardinality.LIST)) {
            mgmt.makePropertyKey("phone").dataType(String.class).cardinality(Cardinality.LIST).make();
        }
        mgmt.buildIndex("theIndex", Vertex.class).addKey(text, getTextMapping(), getFieldMap(text)).buildMixedIndex(INDEX);
        finishSchema();

        //Add initial data
        addVertex(defTime, defText, defHeight, defPhones);

        //Indexes should not yet be in use
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("time", 5),
                ElementCategory.VERTEX, 1, new boolean[]{false, true});
        evaluateQuery(tx.query().interval("height", 100, 200),
                ElementCategory.VERTEX, 1, new boolean[]{false, true});
        evaluateQuery(tx.query().interval("height", 100, 200).has("time", 5),
                ElementCategory.VERTEX, 1, new boolean[]{false, true});
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks").has("time", 5).interval("height", 100, 200),
                ElementCategory.VERTEX, 1, new boolean[]{false, true}, "theIndex");
        if (indexFeatures.supportsCardinality(Cardinality.LIST)) {
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "1234"),
                    ElementCategory.VERTEX, 1, new boolean[]{false, true});
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "5678"),
                    ElementCategory.VERTEX, 1, new boolean[]{false, true});
        }
        newTx();

        //Add another key to index ------------------------------------------------------
        finishSchema();
        final PropertyKey time = mgmt.getPropertyKey("time");
        mgmt.addIndexKey(mgmt.getGraphIndex("theIndex"), time, getFieldMap(time));
        finishSchema();
        newTx();

        //Add more data
        addVertex(defTime, defText, defHeight, defPhones);
        tx.commit();
        //Should not yet be able to enable since not yet registered
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.ENABLE_INDEX);
        assertFalse(ManagementSystem.awaitGraphIndexStatus(graph, "theIndex")
            .status(SchemaStatus.ENABLED)
            .call()
            .getSucceeded());
        //This call is redundant and just here to make sure it doesn't mess anything up
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REGISTER_INDEX).get();
        mgmt.commit();

        ManagementSystem.awaitGraphIndexStatus(graph, "theIndex").call();

        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.ENABLE_INDEX).get();
        finishSchema();

        //Add more data
        addVertex(defTime, defText, defHeight, defPhones);

        //One more key should be indexed but only sees partial data
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks"),
                ElementCategory.VERTEX, 3, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("time", 5),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().interval("height", 100, 200),
                ElementCategory.VERTEX, 3, new boolean[]{false, true});
        evaluateQuery(tx.query().interval("height", 100, 200).has("time", 5),
                ElementCategory.VERTEX, 2, new boolean[]{false, true}, "theIndex");
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks").has("time", 5).interval("height", 100, 200),
                ElementCategory.VERTEX, 2, new boolean[]{false, true}, "theIndex");
        if (indexFeatures.supportsCardinality(Cardinality.LIST)) {
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "1234"),
                    ElementCategory.VERTEX, 3, new boolean[]{false, true});
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "5678"),
                    ElementCategory.VERTEX, 3, new boolean[]{false, true});
        }
        newTx();

        //Add another key to index ------------------------------------------------------
        finishSchema();
        final PropertyKey height = mgmt.getPropertyKey("height");
        mgmt.addIndexKey(mgmt.getGraphIndex("theIndex"), height);
        if (indexFeatures.supportsCardinality(Cardinality.LIST)) {
            final PropertyKey phone = mgmt.getPropertyKey("phone");
            mgmt.addIndexKey(mgmt.getGraphIndex("theIndex"), phone, new Parameter("mapping", Mapping.STRING));
        }
        finishSchema();

        //Add more data
        addVertex(defTime, defText, defHeight, defPhones);
        tx.commit();
        mgmt.commit();

        ManagementUtil.awaitGraphIndexUpdate(graph, "theIndex", 10, ChronoUnit.SECONDS);

        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.ENABLE_INDEX);
        finishSchema();

        JanusGraphIndex index = mgmt.getGraphIndex("theIndex");
        for (final PropertyKey key : index.getFieldKeys()) {
            assertEquals(SchemaStatus.ENABLED, index.getIndexStatus(key));
        }

        //Add more data
        addVertex(defTime, defText, defHeight, defPhones);

        //One more key should be indexed but only sees partial data
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks"),
                ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("time", 5),
                ElementCategory.VERTEX, 4, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().interval("height", 100, 200),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().interval("height", 100, 200).has("time", 5),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks").has("time", 5).interval("height", 100, 200),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "theIndex");
        if (indexFeatures.supportsCardinality(Cardinality.LIST)) {
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "1234"),
                    ElementCategory.VERTEX, 2, new boolean[]{true, true}, "theIndex");
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "5678"),
                    ElementCategory.VERTEX, 2, new boolean[]{true, true}, "theIndex");
        }
        newTx();
        finishSchema();

        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REINDEX).get();
        mgmt.commit();

        finishSchema();

        //All the data should now be in the index
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks"),
                ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("time", 5),
                ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().interval("height", 100, 200),
                ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().interval("height", 100, 200).has("time", 5),
                ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks").has("time", 5).interval("height", 100, 200),
                ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
        if (indexFeatures.supportsCardinality(Cardinality.LIST)) {
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "1234"),
                    ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
            evaluateQuery(tx.query().has("phone", Cmp.EQUAL, "5678"),
                    ElementCategory.VERTEX, 5, new boolean[]{true, true}, "theIndex");
        }

        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.DISABLE_INDEX).get();
        tx.commit();
        mgmt.commit();

        ManagementUtil.awaitGraphIndexUpdate(graph, "theIndex", 10, ChronoUnit.SECONDS);
        finishSchema();

        index = mgmt.getGraphIndex("theIndex");
        for (final PropertyKey key : index.getFieldKeys()) {
            assertEquals(SchemaStatus.DISABLED, index.getIndexStatus(key));
        }

        newTx();
        //This now requires a full graph scan
        evaluateQuery(tx.query().has("time", 5),
                ElementCategory.VERTEX, 5, new boolean[]{false, true});

    }

    @Test
    public void testWriteOnlyEnabledMixedIndex() throws InterruptedException, ExecutionException {
        final Object[] settings = new Object[]{option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ofMillis(0),
                option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
                option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250)
        };
        clopen(settings);

        mgmt.makePropertyKey("text").dataType(String.class).make();
        finishSchema();

        //Add data before the index exists
        tx.addVertex("text", "mountain rocks are great friends");
        newTx();

        //Create the mixed index on the existing key and wait until it is registered
        finishSchema();
        final PropertyKey text = mgmt.getPropertyKey("text");
        mgmt.buildIndex("theIndex", Vertex.class).addKey(text, getTextMapping()).buildMixedIndex(INDEX);
        mgmt.commit();
        tx.commit();
        ManagementUtil.awaitGraphIndexUpdate(graph, "theIndex", 10, ChronoUnit.SECONDS);
        finishSchema();

        //Enable the index for writes only
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.ENABLE_WRITE_ONLY).get();
        finishSchema();
        JanusGraphIndex index = mgmt.getGraphIndex("theIndex");
        for (final PropertyKey key : index.getFieldKeys()) {
            assertEquals(SchemaStatus.WRITE_ONLY_ENABLED, index.getIndexStatus(key));
        }
        finishSchema();

        //Writes flow into the write-only index, but the index is not used to answer queries
        tx.addVertex("text", "hills are okay friends too");
        newTx();
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "friends"),
                ElementCategory.VERTEX, 2, new boolean[]{false, true});
        newTx();

        //Reindex without enabling: the index must keep its WRITE_ONLY_ENABLED status
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REINDEX).get();
        finishSchema();
        index = mgmt.getGraphIndex("theIndex");
        for (final PropertyKey key : index.getFieldKeys()) {
            assertEquals(SchemaStatus.WRITE_ONLY_ENABLED, index.getIndexStatus(key));
        }
        finishSchema();
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "friends"),
                ElementCategory.VERTEX, 2, new boolean[]{false, true});
        newTx();

        //Fully enable the index: reindexed data as well as data written while write-only must be queryable
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.ENABLE_INDEX).get();
        finishSchema();
        index = mgmt.getGraphIndex("theIndex");
        for (final PropertyKey key : index.getFieldKeys()) {
            assertEquals(SchemaStatus.ENABLED, index.getIndexStatus(key));
        }
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "friends"),
                ElementCategory.VERTEX, 2, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "hills"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "theIndex");
    }

    @Test
    public void testMixedIndexDisabledAtCreationReceivesNoWrites() throws InterruptedException, ExecutionException {
        final Object[] settings = new Object[]{option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ofMillis(0),
                option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
                option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250)
        };
        clopen(settings);

        mgmt.makePropertyKey("text").dataType(String.class).make();
        finishSchema();

        //Create a mixed index over an existing key and disable it within the same management transaction
        final PropertyKey text = mgmt.getPropertyKey("text");
        final JanusGraphIndex theIndex = mgmt.buildIndex("theIndex", Vertex.class).addKey(text, getTextMapping()).buildMixedIndex(INDEX);
        mgmt.updateIndex(theIndex, SchemaAction.DISABLE_INDEX);
        mgmt.commit();
        tx.commit();

        //The pending registration from the index creation must not resurrect the disabled index
        assertFalse(ManagementSystem.awaitGraphIndexStatus(graph, "theIndex").status(SchemaStatus.REGISTERED)
                .timeout(2, ChronoUnit.SECONDS).call().getSucceeded());
        finishSchema();
        JanusGraphIndex index = mgmt.getGraphIndex("theIndex");
        for (final PropertyKey key : index.getFieldKeys()) {
            assertEquals(SchemaStatus.DISABLED, index.getIndexStatus(key));
        }
        finishSchema();

        //Data written while the index is disabled must not reach the index backend
        tx.addVertex("text", "mountain rocks are great friends");
        newTx();

        //Re-register and enable: the index answers queries but contains no entry for the disabled-period data
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REGISTER_INDEX).get();
        mgmt.commit();
        tx.commit();
        assertTrue(ManagementSystem.awaitGraphIndexStatus(graph, "theIndex").status(SchemaStatus.REGISTERED)
                .call().getSucceeded());
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.ENABLE_INDEX).get();
        finishSchema();

        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks"),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "theIndex");
        newTx();

        //Reindex to bring the disabled-period data into the index
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REINDEX).get();
        finishSchema();
        clopen(settings);
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "rocks"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "theIndex");
    }

    private void addVertex(int time, String text, double height, String[] phones) {
        newTx();
        final JanusGraphVertex v = tx.addVertex("text", text, "time", time, "height", height);
        for (final String phone : phones) {
            v.property("phone", phone);
        }

        newTx();
    }



   /* ==================================================================================
                                     TIME-TO-LIVE
     ==================================================================================*/

    @Test
    public void testVertexTTLWithMixedIndices() throws Exception {
        if (!features.hasCellTTL() || !indexFeatures.supportsDocumentTTL()) {
            return;
        }

        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey time = makeKey("time", Long.class);
        final PropertyKey text = makeKey("text", String.class);

        final VertexLabel event = mgmt.makeVertexLabel("event").setStatic().make();
        final int eventTTLSeconds = (int) TestGraphConfigs.getTTL(TimeUnit.SECONDS);
        mgmt.setTTL(event, Duration.ofSeconds(eventTTLSeconds));

        mgmt.buildIndex("index1", Vertex.class).
                addKey(name, getStringMapping()).addKey(time).buildMixedIndex(INDEX);
        mgmt.buildIndex("index2", Vertex.class).indexOnly(event).
                addKey(text, getTextMapping()).buildMixedIndex(INDEX);

        assertEquals(Duration.ZERO, mgmt.getTTL(name));
        assertEquals(Duration.ZERO, mgmt.getTTL(time));
        assertEquals(Duration.ofSeconds(eventTTLSeconds), mgmt.getTTL(event));
        finishSchema();

        JanusGraphVertex v1 = tx.addVertex("event");
        v1.property(VertexProperty.Cardinality.single, "name", "first event");
        v1.property(VertexProperty.Cardinality.single, "text", "this text will help to identify the first event");
        final long time1 = System.currentTimeMillis();
        v1.property(VertexProperty.Cardinality.single, "time", time1);
        JanusGraphVertex v2 = tx.addVertex("event");
        v2.property(VertexProperty.Cardinality.single, "name", "second event");
        v2.property(VertexProperty.Cardinality.single, "text", "this text won't match");
        final long time2 = time1 + 1;
        v2.property(VertexProperty.Cardinality.single, "time", time2);

        evaluateQuery(tx.query().has("name", "first event").orderBy("time", desc),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, tx.getPropertyKey("time"), Order.DESC, "index1");
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "help").has(LABEL_NAME, "event"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "index2");

        clopen();

        final Object v1Id = v1.id();
        final Object v2Id = v2.id();

        evaluateQuery(tx.query().has("name", "first event").orderBy("time", desc),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, tx.getPropertyKey("time"), Order.DESC, "index1");
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "help").has(LABEL_NAME, "event"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "index2");

        v1 = getV(tx, v1Id);
        v2 = getV(tx, v1Id);
        assertNotNull(v1);
        assertNotNull(v2);

        Thread.sleep(TimeUnit.MILLISECONDS.convert((long) Math.ceil(eventTTLSeconds * 1.25), TimeUnit.SECONDS));

        clopen();

        Thread.sleep(TimeUnit.MILLISECONDS.convert((long) Math.ceil(eventTTLSeconds * 1.25), TimeUnit.SECONDS));

        evaluateQuery(tx.query().has("text", Text.CONTAINS, "help").has(LABEL_NAME, "event"),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "index2");
        evaluateQuery(tx.query().has("name", "first event").orderBy("time", desc),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, tx.getPropertyKey("time"), Order.DESC, "index1");


        v1 = getV(tx, v1Id);
        v2 = getV(tx, v2Id);
        assertNull(v1);
        assertNull(v2);
    }

    @Test
    public void testEdgeTTLWithMixedIndices() throws Exception {
        if (!features.hasCellTTL() || !indexFeatures.supportsDocumentTTL()) {
            return;
        }

        final PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        final PropertyKey text = mgmt.makePropertyKey("text").dataType(String.class).make();
        final PropertyKey time = makeKey("time", Long.class);

        final EdgeLabel label = mgmt.makeEdgeLabel("likes").make();
        final int likesTTLSeconds = (int) TestGraphConfigs.getTTL(TimeUnit.SECONDS);
        mgmt.setTTL(label, Duration.ofSeconds(likesTTLSeconds));

        mgmt.buildIndex("index1", Edge.class).
                addKey(name, getStringMapping()).addKey(time).buildMixedIndex(INDEX);
        mgmt.buildIndex("index2", Edge.class).indexOnly(label).
                addKey(text, getTextMapping()).buildMixedIndex(INDEX);

        assertEquals(Duration.ZERO, mgmt.getTTL(name));
        assertEquals(Duration.ofSeconds(likesTTLSeconds), mgmt.getTTL(label));
        finishSchema();

        JanusGraphVertex v1 = tx.addVertex(), v2 = tx.addVertex(), v3 = tx.addVertex();

        Edge e1 = v1.addEdge("likes", v2, "name", "v1 likes v2", "text", "this will help to identify the edge");
        final long time1 = System.currentTimeMillis();
        e1.property("time", time1);
        Edge e2 = v2.addEdge("likes", v3, "name", "v2 likes v3", "text", "this won't match anything");
        final long time2 = time1 + 1;
        e2.property("time", time2);

        tx.commit();

        clopen();
        final Object e1Id = e1.id();
        e2.id();

        evaluateQuery(tx.query().has("text", Text.CONTAINS, "help").has(LABEL_NAME, "likes"),
                ElementCategory.EDGE, 1, new boolean[]{true, true}, "index2");
        evaluateQuery(tx.query().has("name", "v2 likes v3").orderBy("time", desc),
                ElementCategory.EDGE, 1, new boolean[]{true, true}, tx.getPropertyKey("time"), Order.DESC, "index1");
        v1 = getV(tx, v1.id());
        v2 = getV(tx, v2.id());
        v3 = getV(tx, v3.id());
        e1 = getE(tx, e1Id);
        e2 = getE(tx, e1Id);
        assertNotNull(v1);
        assertNotNull(v2);
        assertNotNull(v3);
        assertNotNull(e1);
        assertNotNull(e2);
        assertNotEmpty(v1.query().direction(Direction.OUT).edges());
        assertNotEmpty(v2.query().direction(Direction.OUT).edges());


        Thread.sleep(TimeUnit.MILLISECONDS.convert((long) Math.ceil(likesTTLSeconds * 1.25), TimeUnit.SECONDS));
        clopen();

        // ...indexes have expired
        evaluateQuery(tx.query().has("text", Text.CONTAINS, "help").has(LABEL_NAME, "likes"),
                ElementCategory.EDGE, 0, new boolean[]{true, true}, "index2");
        evaluateQuery(tx.query().has("name", "v2 likes v3").orderBy("time", desc),
                ElementCategory.EDGE, 0, new boolean[]{true, true}, tx.getPropertyKey("time"), Order.DESC, "index1");

        v1 = getV(tx, v1.id());
        v2 = getV(tx, v2.id());
        v3 = getV(tx, v3.id());
        e1 = getE(tx, e1Id);
        e2 = getE(tx, e1Id);
        assertNotNull(v1);
        assertNotNull(v2);
        assertNotNull(v3);
        // edges have expired from the graph...
        assertNull(e1);
        assertNull(e2);
        assertEmpty(v1.query().direction(Direction.OUT).edges());
        assertEmpty(v2.query().direction(Direction.OUT).edges());
    }

   /* ==================================================================================
                            SPECIAL CONCURRENT UPDATE CASES
     ==================================================================================*/

    /**
     * Create a vertex with an indexed property and commit. Open two new
     * transactions; delete vertex in one and delete just the property in the
     * other, then commit in the same order. Neither commit throws an exception.
     * @throws BackendException
     */
    @Test
    public void testDeleteVertexThenDeleteProperty(TestInfo testInfo) throws BackendException {
        testNestedWrites("x", null, testInfo);
    }

    /**
     * Create a vertex and commit. Open two new transactions; delete vertex in
     * one and add an indexed property in the other, then commit in the same
     * order. Neither commit throws an exception.
     * @throws BackendException
     */
    @Test
    public void testDeleteVertexThenAddProperty(TestInfo testInfo) throws BackendException {
        testNestedWrites(null, "y", testInfo);
    }

    /**
     * Create a vertex with an indexed property and commit. Open two new
     * transactions; delete vertex in one and modify the property in the other,
     * then commit in the same order. Neither commit throws an exception.
     * @throws BackendException
     */
    @Test
    public void testDeleteVertexThenModifyProperty(TestInfo testInfo) throws BackendException {
        testNestedWrites("x", "y", testInfo);
    }

    @Test
    public void testIndexQueryWithScore() throws InterruptedException {
        final PropertyKey textKey = mgmt.makePropertyKey("text").dataType(String.class).make();
        mgmt.buildIndex("store1", Vertex.class).addKey(textKey).buildMixedIndex(INDEX);
        mgmt.commit();

        final JanusGraphVertex v1 = tx.addVertex();
        final JanusGraphVertex v2 = tx.addVertex();
        final JanusGraphVertex v3 = tx.addVertex();

        v1.property("text", "Hello Hello Hello Hello Hello Hello Hello Hello world");
        v2.property("text", "Hello abab abab fsdfsd sfdfsd sdffs fsdsdf fdf fsdfsd aera fsad abab abab fsdfsd sfdf");
        v3.property("text", "Hello Hello world world");

        tx.commit();

        final Set<Double> scores = graph.indexQuery("store1", "v.text:(Hello)").vertexStream()
            .map(JanusGraphIndexQuery.Result::getScore)
            .collect(Collectors.toSet());

        assertEquals(3, scores.size());
    }

    @Test
    // this tests a case when there as AND with a single CONTAINS condition inside AND(name:(was here))
    // which (in case of Solr) spans multiple conditions such as AND(AND(name:was, name:here))
    // so we need to make sure that we don't apply AND twice.
    public void testContainsWithMultipleValues() throws Exception {
        final PropertyKey name = makeKey("name", String.class);

        mgmt.buildIndex("store1", Vertex.class).addKey(name).buildMixedIndex(INDEX);
        mgmt.commit();

        final JanusGraphVertex v1 = tx.addVertex();
        v1.property("name", "hercules was here");

        tx.commit();

        final JanusGraphVertex r = Iterables.get(graph.query().has("name", Text.CONTAINS, "hercules here").vertices(), 0);
        assertEquals(r.property("name").value(), "hercules was here");
    }

    @Test
    // A CONTAINS condition of several words is, in Solr, a conjunction of its words, and a not-equal one requires the
    // key and excludes the value. Their clauses have to stay together within another condition: a conjunction ("++"
    // doesn't parse), or a disjunction, whose other alternatives they would restrict
    public void testConditionsOfSeveralClausesWithinOtherConditions() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey num = makeKey("num", Integer.class);
        mgmt.buildIndex("store1", Vertex.class).addKey(name).addKey(num).buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex redGreen = tx.addVertex("name", "red green", "num", 1);
        final JanusGraphVertex redBlue = tx.addVertex("name", "red blue", "num", 2);
        final JanusGraphVertex greenBlue = tx.addVertex("name", "green blue", "num", 3);
        final JanusGraphVertex redGreenBlue = tx.addVertex("name", "red green blue", "num", 4);
        final JanusGraphVertex yellow = tx.addVertex("name", "yellow", "num", 5);
        final JanusGraphVertex nameless = tx.addVertex("num", 6);
        newTx();

        // the index answers each condition whole
        evaluateQuery(tx.query().has("name", Text.CONTAINS, "red green").has("num", Cmp.LESS_THAN, 4),
            ElementCategory.VERTEX, 1, new boolean[]{true, true}, "store1");
        evaluateQuery(tx.query().has("name", new OrJanusPredicate(Arrays.asList(Text.CONTAINS, Text.CONTAINS)),
            Arrays.asList("red green", "yellow")), ElementCategory.VERTEX, 3, new boolean[]{true, true}, "store1");
        evaluateQuery(tx.query().has("num", new OrJanusPredicate(Arrays.asList(Cmp.NOT_EQUAL, Cmp.LESS_THAN)),
            Arrays.asList(3, 4)), ElementCategory.VERTEX, 6, new boolean[]{true, true}, "store1");

        final GraphTraversalSource g = tx.traversal();
        assertEquals(Collections.singletonList(redGreen),
            g.V().has("name", Text.textContains("red green")).has("num", P.lt(4)).toList());
        assertEquals(Arrays.asList(redGreen, redGreenBlue, yellow),
            g.V().has("name", Text.textContains("red green").or(Text.textContains("yellow"))).order().by("num")
                .toList());
        // 3 isn't excluded from all of the disjunction
        assertEquals(Arrays.asList(redGreen, redBlue, greenBlue, redGreenBlue, yellow, nameless),
            g.V().has("num", P.neq(3).or(P.lt(4))).order().by("num").toList());
    }

    /**
     * A text predicate of a value which the analyzer turns into no terms, such as punctuation, finds no element, as
     * JanusGraph finds none in memory: alone, next to another condition, counted and as an alternative to a condition
     * which finds elements, also where the key has a custom text analyzer, and its negation finds every element with a
     * value. Solr dropped such a condition, so it found what the other conditions found, and a count of it alone
     * counted every document. The results are those of a TinkerGraph which holds the same elements.
     */
    @Test
    public void testTextPredicatesOfAValueWithoutTermsFindNothing() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey title = makeKey("title", String.class);
        final PropertyKey text = makeKey("text", String.class);
        makeKey("uid", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(title, getTextMapping())
            .addKey(text, getTextMapping(), ParameterType.TEXT_ANALYZER.getParameter(getStandardAnalyzerName()))
            .buildMixedIndex(INDEX);
        finishSchema();
        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        addVerticesWithWords(reference, "title", "text");

        // the index answers the condition with the other one
        evaluateQuery(tx.query().has("kind", "p").has("title", Text.CONTAINS, "!!!"), ElementCategory.VERTEX, 0,
            new boolean[]{true, true}, "mixed");
        evaluateQuery(tx.query().has("kind", "p").has("text", Text.CONTAINS, "!!!"), ElementCategory.VERTEX, 0,
            new boolean[]{true, true}, "mixed");
        for (final String key : new String[]{"title", "text"}) {
            for (final Function<String, P<Object>> predicate : Arrays.<Function<String, P<Object>>>asList(
                    Text::textContains, Text::textContainsPhrase, Text::textNotContains, Text::textNotContainsPhrase)) {
                final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> traversals =
                    traversalsOfACondition(key, () -> predicate.apply("!!!"), () -> Text.textContains("Tom"));
                assertFindsAsTheReference(reference, traversals, traversals);
            }
        }
    }

    /**
     * A key with a custom string analyzer equals a value where it holds every term which the analyzer gives for the
     * value, in any order, as a text contains them, and a not-equal finds the other elements with a value: those which
     * lack one of the terms or more. So the equality of a value without terms, such as punctuation, finds no element,
     * and its not-equal every element with a value. Solr dropped such an equality, so it found what the other
     * conditions found, and its not-equal of several terms found only the elements which lack all of them. The results
     * are those which a TinkerGraph holding the same elements gives for textContains and textNotContains, which split
     * these strings into the same words as the standard analyzer.
     */
    @Test
    public void testEqualityOfAKeyWithAStringAnalyzerComparesTheTermsOfTheValue() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey words = makeKey("words", String.class);
        makeKey("uid", Integer.class);
        // Solr analyzes a field as its schema says, and the custom analyzer splits the value of a condition alone: the
        // field is that of a text key, which Solr's schema analyzes as the standard analyzer does
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(words, getStringMapping(),
            ParameterType.STRING_ANALYZER.getParameter(getStandardAnalyzerName()),
            ParameterType.MAPPED_NAME.getParameter(getTextField("words"))).buildMixedIndex(INDEX);
        finishSchema();
        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        addVerticesWithWords(reference, "words");

        // the index answers the condition with the other one
        evaluateQuery(tx.query().has("kind", "p").has("words", Cmp.EQUAL, "!!!"), ElementCategory.VERTEX, 0,
            new boolean[]{true, true}, "mixed");
        for (final String value : new String[]{"!!!", "Tom", "Jerry Tom", "Tom Spike"}) {
            assertFindsAsTheReference(reference,
                traversalsOfACondition("words", () -> Text.textContains(value), () -> Text.textContains("Spike")),
                traversalsOfACondition("words", () -> P.eq(value), () -> P.eq("Spike")));
            assertFindsAsTheReference(reference,
                traversalsOfACondition("words", () -> Text.textNotContains(value), () -> Text.textContains("Spike")),
                traversalsOfACondition("words", () -> P.neq(value), () -> P.eq("Spike")));
        }
    }

    //Commits vertices of a uid and a kind, "p" or "q", and the same words under each of the keys, which some lack, and
    //adds them to the reference graph
    private void addVerticesWithWords(GraphTraversalSource reference, String... keys) {
        final Object[][] vertices = {{1, "p", "Tom and Jerry"}, {2, "p", "Spike"}, {3, "p", null}, {4, "q", "Tom"},
            {5, "q", null}};
        for (final Object[] vertex : vertices) {
            onBoth(reference, g -> {
                final GraphTraversal<Vertex, Vertex> added = g.addV().property("uid", vertex[0])
                    .property("kind", vertex[1]);
                if (vertex[2] != null) {
                    for (final String key : keys) {
                        added.property(key, vertex[2]);
                    }
                }
                return added;
            });
        }
        tx.commit();
        newTx();
    }

    //Traversals of a condition on the key of the vertices of addVerticesWithWords: alone, next to a condition on their
    //kind, counted, and as an alternative to a condition on their kind or to another one on the key
    private static List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> traversalsOfACondition(String key,
            Supplier<P<Object>> condition, Supplier<P<Object>> alternative) {
        return Arrays.asList(
            g -> g.V().has(key, condition.get()),
            g -> g.V().has("kind", "p").has(key, condition.get()),
            g -> g.V().has(key, condition.get()).count(),
            g -> g.V().has("kind", "p").has(key, condition.get()).count(),
            g -> g.V().or(__.has(key, condition.get()), __.has("kind", "q")),
            g -> g.V().has(key, condition.get().or(alternative.get())));
    }

    //Each traversal finds in the transaction of the test, in any order, what the reference graph finds with the
    //reference traversal at the same position
    private void assertFindsAsTheReference(GraphTraversalSource reference,
                                           List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> references,
                                           List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> traversals) {
        for (int i = 0; i < traversals.size(); i++) {
            assertEquals(new HashSet<>(results(references.get(i).apply(reference))),
                new HashSet<>(results(traversals.get(i).apply(tx.traversal()))),
                traversals.get(i).apply(tx.traversal()).toString());
        }
    }

    private void testNestedWrites(String initialValue, String updatedValue, TestInfo testInfo) throws BackendException {
        // This method touches a single vertex with multiple transactions,
        // leading to deadlock under BDB and cascading test failures. Check for
        // the hasTxIsolation() store feature, which is currently true for BDB
        // but false for HBase/Cassandra. This is kind of a hack; a more robust
        // approach might implement different methods/assertions depending on
        // whether the store is capable of deadlocking or detecting conflicting
        // writes and aborting a transaction.
        try (Backend b = graph.getConfiguration().getBackend()) {
            if (b.getStoreFeatures().hasTxIsolation()) {
                log.info("Skipping " + getClass().getSimpleName() + "." + testInfo.getTestMethod().toString());
                return;
            }
        }

        final String propName = "foo";

        // Write schema and one vertex
        final PropertyKey prop = makeKey(propName, String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(prop, Mapping.STRING.asParameter()).buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex v = graph.addVertex();
        if (null != initialValue)
            v.property(VertexProperty.Cardinality.single, propName, initialValue);
        graph.tx().commit();

        final Object id = v.id();

        // Open two transactions and modify the same vertex
        final JanusGraphTransaction vertexDeleter = graph.newTransaction();
        final JanusGraphTransaction propDeleter = graph.newTransaction();

        getV(vertexDeleter, id).remove();
        if (null == updatedValue)
            getV(propDeleter, id).property(propName).remove();
        else
            getV(propDeleter, id).property(VertexProperty.Cardinality.single, propName, updatedValue);

        vertexDeleter.commit();
        propDeleter.commit();

        // The vertex must not exist after deletion
        // See https://github.com/JanusGraph/janusgraph/issues/2176. The vertex is deleted from storage backend, but
        // may not be deleted from index backend
        graph.tx().rollback();
        assertNull(getV(graph, id));
        assertTrue(verticesRemoved(graph.query().has(propName).vertices()));
        if (null != updatedValue)
            assertTrue(verticesRemoved(graph.query().has(propName, updatedValue).vertices()));
        graph.tx().rollback();
    }

    /**
     * Check whether given iterable does not contain any valid vertex
     * This function returns true if either of the following conditions holds:
     * 1) the iterable is empty
     * 2) all vertices in the iterable are phantom vertices
     * @param vertices An iterable of vertices
     * @return boolean indicating if given vertices do not exist
     */
    private boolean verticesRemoved(Iterable<JanusGraphVertex> vertices) {
        if (Iterables.isEmpty(vertices)) {
            return true;
        }
        StandardJanusGraphTx queryTx = (StandardJanusGraphTx) graph.newTransaction();
        for (JanusGraphVertex v : vertices) {
            if (!graph.edgeQuery(v.id(), graph.vertexExistenceQuery, queryTx.getTxHandle()).isEmpty()) {
                queryTx.rollback();
                return false;
            }
        }
        queryTx.rollback();
        return true;
    }

    //A string longer than 1,024 units with an unpaired high surrogate right before a surrogate pair, which Lucene's
    //stored fields wrote two bytes longer than they counted where the surrogate ended a window of 1,023 units, can be
    //read back, and keeps its words when an update of the element writes it again from what the index stored
    @Test
    public void testAStringWithAnUnpairedSurrogateBeforeAPairKeepsItsWordsAfterAnUpdate() {
        final PropertyKey text = makeKey("text", String.class);
        final PropertyKey name = makeKey("name", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(text).addKey(name, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final String value = "x".repeat(1022) + "\uD800\uD83D\uDE00 tail words";
        final Object alone = tx.addVertex("text", value).id();
        final Object named = tx.addVertex("text", value, "name", "first").id();
        clopen(option(FORCE_INDEX_USAGE), true);
        tx.traversal().V(alone, named).property("name", "second").iterate();
        clopen(option(FORCE_INDEX_USAGE), true);

        final GraphTraversalSource g = tx.traversal();
        assertEquals(Sets.newHashSet(alone, named), g.V().has("text", Text.textContains("words")).id().toSet());
        assertEquals(Sets.newHashSet(alone, named), g.V().has("name", "second").id().toSet());
    }

    /**
     * Tests indexing using _all virtual field
     */
    @Test
    public void testWidcardQuery() {
        if (supportsWildcardQuery()) {
            final PropertyKey p1 = makeKey("p1", String.class);
            final PropertyKey p2 = makeKey("p2", String.class);
            mgmt.buildIndex("mixedIndex", Vertex.class).addKey(p1).addKey(p2).buildMixedIndex(INDEX);

            finishSchema();
            clopen();

            final JanusGraphVertex v1 = graph.addVertex();
            v1.property("p1", "test1");
            v1.property("p2", "test2");

            clopen();//Flush the index
            assertEquals(v1, graph.indexQuery("mixedIndex", "v.*:\"test1\"").vertexStream().findFirst().orElseThrow(IllegalStateException::new).getElement());
            assertEquals(v1, graph.indexQuery("mixedIndex", "v.*:\"test2\"").vertexStream().findFirst().orElseThrow(IllegalStateException::new).getElement());
        }

    }


    /**
     * Tests indexing lists
     */
    @Test
    public void testListIndexing() {
        testIndexing(Cardinality.LIST);
    }

    protected abstract boolean supportsCollections();

    protected boolean supportsGeoCollections() {
        return true;
    }

    /**
     * Tests indexing sets
     */
    @Test
    public void testSetIndexing() {
        testIndexing(Cardinality.SET);
    }


    private void testIndexing(Cardinality cardinality) {
        if (supportsCollections()) {
            final PropertyKey stringProperty = mgmt.makePropertyKey("name").dataType(String.class).cardinality(cardinality).make();
            final PropertyKey intProperty = mgmt.makePropertyKey("age").dataType(Integer.class).cardinality(cardinality).make();
            final PropertyKey longProperty = mgmt.makePropertyKey("long").dataType(Long.class).cardinality(cardinality).make();
            final PropertyKey uuidProperty = mgmt.makePropertyKey("uuid").dataType(UUID.class).cardinality(cardinality).make();
            JanusGraphManagement.IndexBuilder indexBuilder =
                mgmt.buildIndex("collectionIndex", Vertex.class).addKey(stringProperty, getStringMapping()).addKey(intProperty).addKey(longProperty).addKey(uuidProperty);
            if (supportsGeoCollections()) {
                final PropertyKey geopointProperty = mgmt.makePropertyKey("geopoint").dataType(Geoshape.class).cardinality(cardinality).make();
                indexBuilder.addKey(geopointProperty);
            }
            indexBuilder.buildMixedIndex(INDEX);

            finishSchema();
            testCollection(cardinality, "name", "Totoro", "Hiro");
            testCollection(cardinality, "age", 1, 2);
            testCollection(cardinality, "long", 1L, 2L);
            if (supportsGeoCollections()) {
                testCollection(cardinality, "geopoint", Geoshape.point(1.0, 1.0), Geoshape.point(2.0, 2.0));
            }
            final String backend = readConfig.get(INDEX_BACKEND, INDEX);
            // Solr 6 has issues processing UUIDs with Multivalues
            // https://issues.apache.org/jira/browse/SOLR-11264
            if (!"solr".equals(backend)) {
                testCollection(cardinality, "uuid", UUID.randomUUID(), UUID.randomUUID());
            }
        } else {
            try {
                final PropertyKey stringProperty = mgmt.makePropertyKey("name").dataType(String.class).cardinality(cardinality).make();
                //This should throw an exception
                mgmt.buildIndex("collectionIndex", Vertex.class).addKey(stringProperty, getStringMapping()).buildMixedIndex(INDEX);
                fail("Should have thrown an exception");
            } catch (final JanusGraphException ignored) {

            }
        }
    }

    private void testCollection(Cardinality cardinality, String property, Object value1, Object value2) {
        clopen();

        Vertex v1 = graph.addVertex();

        //Adding properties one at a time
        v1.property(property, value1);
        clopen();//Flush the index
        assertEquals(v1, getOnlyElement(graph.query().has(property, value1).vertices()));

        v1 = getV(graph, v1.id());
        v1.property(property, value2);

        assertEquals(v1, getOnlyElement(graph.query().has(property, value1).vertices()));
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));
        clopen();//Flush the index
        assertEquals(v1, getOnlyElement(graph.query().has(property, value1).vertices()));
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));

        //Remove the properties
        v1 = getV(graph, v1.id());
        v1.properties(property).forEachRemaining(p -> {
            if (p.value().equals(value1)) {
                p.remove();
            }
        });

        assertFalse(graph.query().has(property, value1).vertices().iterator().hasNext());
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));
        clopen();//Flush the index
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));
        assertFalse(graph.query().has(property, value1).vertices().iterator().hasNext());

        //Re add the properties
        v1 = getV(graph, v1.id());
        v1.property(property, value1);
        assertEquals(v1, getOnlyElement(graph.query().has(property, value1).vertices()));
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));
        clopen();//Flush the index
        assertEquals(v1, getOnlyElement(graph.query().has(property, value1).vertices()));
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));

        //Add a duplicate property
        v1 = getV(graph, v1.id());
        v1.property(property, value1);


        assertEquals(Cardinality.SET.equals(cardinality) ? 2 : 3, Iterators.size(getOnlyVertex(graph.query().has(property, value1)).properties(property)));
        clopen();//Flush the index
        assertEquals(Cardinality.SET.equals(cardinality) ? 2 : 3, Iterators.size(getOnlyVertex(graph.query().has(property, value1)).properties(property)));


        //Add two properties at once to a fresh vertex
        graph.vertices().forEachRemaining(Element::remove);
        v1 = graph.addVertex();
        v1.property(property, value1);
        v1.property(property, value2);

        assertEquals(v1, getOnlyElement(graph.query().has(property, value1).vertices()));
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));
        clopen();//Flush the index
        assertEquals(v1, getOnlyElement(graph.query().has(property, value1).vertices()));
        assertEquals(v1, getOnlyElement(graph.query().has(property, value2).vertices()));

        //If this is a geo test then try a within query
        if (value1 instanceof Geoshape && supportsGeoCollections()) {
            assertEquals(v1, getOnlyElement(graph.query().has(property, Geo.WITHIN, Geoshape.circle(1.0, 1.0, 0.1)).vertices()));
            assertEquals(v1, getOnlyElement(graph.query().has(property, Geo.WITHIN, Geoshape.circle(2.0, 2.0, 0.1)).vertices()));
        }

        // Test traversal property drop Issue #408
        GraphTraversalSource g = graph.traversal();
        g.V().drop().iterate();
        clopen(); // Flush the index
        g = graph.traversal();
        v1 = g.addV().property(property, value1).property(property, value2).next();
        g.addV().property(property, value1).property(property, value2).next();
        clopen(); // Flush the index
        g = graph.traversal();
        assertEquals(2, g.V().has(property, value1).toList().size());
        g.V().properties().drop().iterate();
        clopen(); // Flush the index
        g = graph.traversal();
        assertFalse(g.V().has(property, value1).hasNext());
        assertFalse(g.V().has(property, value2).hasNext());
    }

    private void testGeo(int i, int origNumV, int numV) {
        final double offset = (i * 50.0 / origNumV);
        final double bufferKm = 20;
        final double distance = Geoshape.point(0.0, 0.0).getPoint().distance(Geoshape.point(offset, offset).getPoint()) + bufferKm;

        assertCount(i + 1, tx.query().has("location", Geo.WITHIN, Geoshape.circle(0.0, 0.0, distance)).vertices());
        assertCount(i + 1, tx.query().has("location", Geo.WITHIN, Geoshape.circle(0.0, 0.0, distance)).edges());
        assertCount(i + 1, tx.query().has("location", Geo.INTERSECT, Geoshape.circle(0.0, 0.0, distance)).vertices());
        assertCount(i + 1, tx.query().has("location", Geo.INTERSECT, Geoshape.circle(0.0, 0.0, distance)).edges());
        assertCount(numV-(i + 1), tx.query().has("location", Geo.DISJOINT, Geoshape.circle(0.0, 0.0, distance)).vertices());
        assertCount(numV-(i + 1), tx.query().has("location", Geo.DISJOINT, Geoshape.circle(0.0, 0.0, distance)).edges());
        assertCount(i + 1, tx.query().has("boundary", Geo.INTERSECT, Geoshape.circle(0.0, 0.0, distance)).vertices());
        assertCount(i + 1, tx.query().has("boundary", Geo.INTERSECT, Geoshape.circle(0.0, 0.0, distance)).edges());
        if (i > 0) {
            assertCount(i, tx.query().has("boundary", Geo.WITHIN, Geoshape.circle(0.0, 0.0, distance-bufferKm)).vertices());
            assertCount(i, tx.query().has("boundary", Geo.WITHIN, Geoshape.circle(0.0, 0.0, distance-bufferKm)).edges());
        }
        assertCount(numV-(i + 1), tx.query().has("boundary", Geo.DISJOINT, Geoshape.circle(0.0, 0.0, distance)).vertices());
        assertCount(numV-(i + 1), tx.query().has("boundary", Geo.DISJOINT, Geoshape.circle(0.0, 0.0, distance)).edges());

        if (indexFeatures.supportsGeoContains()) {
            assertCount(i % 2, tx.query().has("boundary", Geo.CONTAINS, Geoshape.point(-offset, -offset)).vertices());
            assertCount(i % 2, tx.query().has("boundary", Geo.CONTAINS, Geoshape.point(-offset, -offset)).edges());
        }

        final double buffer = bufferKm/111.;
        final double min = -Math.abs(offset);
        final double max = Math.abs(offset);
        final Geoshape bufferedBox = Geoshape.box(min-buffer, min-buffer, max+buffer, max+buffer);
        assertCount(i + 1, tx.query().has("location", Geo.WITHIN, bufferedBox).vertices());
        assertCount(i + 1, tx.query().has("location", Geo.WITHIN, bufferedBox).edges());
        assertCount(i + 1, tx.query().has("location", Geo.INTERSECT, bufferedBox).vertices());
        assertCount(i + 1, tx.query().has("location", Geo.INTERSECT, bufferedBox).edges());
        assertCount(numV-(i + 1), tx.query().has("location", Geo.DISJOINT, bufferedBox).vertices());
        assertCount(numV-(i + 1), tx.query().has("location", Geo.DISJOINT, bufferedBox).edges());
        if (i > 0) {
            final Geoshape exactBox = Geoshape.box(min, min, max, max);
            assertCount(i, tx.query().has("boundary", Geo.WITHIN, exactBox).vertices());
            assertCount(i, tx.query().has("boundary", Geo.WITHIN, exactBox).edges());
        }
        assertCount(i + 1, tx.query().has("boundary", Geo.INTERSECT, bufferedBox).vertices());
        assertCount(i + 1, tx.query().has("boundary", Geo.INTERSECT, bufferedBox).edges());
        assertCount(numV-(i + 1), tx.query().has("boundary", Geo.DISJOINT, bufferedBox).vertices());
        assertCount(numV-(i + 1), tx.query().has("boundary", Geo.DISJOINT, bufferedBox).edges());

        final Geoshape bufferedPoly = Geoshape.polygon(Arrays.asList(new double[][]
                {{min-buffer,min-buffer},{max+buffer,min-buffer},{max+buffer,max+buffer},{min-buffer,max+buffer},{min-buffer,min-buffer}}));
        if (i > 0) {
            final Geoshape exactPoly = Geoshape.polygon(Arrays.asList(new double[][]
                    {{min,min},{max,min},{max,max},{min,max},{min,min}}));
            assertCount(i, tx.query().has("boundary", Geo.WITHIN, exactPoly).vertices());
            assertCount(i, tx.query().has("boundary", Geo.WITHIN, exactPoly).edges());
        }
        assertCount(i + 1, tx.query().has("boundary", Geo.INTERSECT, bufferedPoly).vertices());
        assertCount(i + 1, tx.query().has("boundary", Geo.INTERSECT, bufferedPoly).edges());
        assertCount(numV-(i + 1), tx.query().has("boundary", Geo.DISJOINT, bufferedPoly).vertices());
        assertCount(numV-(i + 1), tx.query().has("boundary", Geo.DISJOINT, bufferedPoly).edges());
    }

    @Test
    public void shouldAwaitMultipleStatuses() throws InterruptedException, ExecutionException {
        final PropertyKey key1 = makeKey("key1", String.class);
        final JanusGraphIndex index = mgmt.buildIndex("randomMixedIndex", Vertex.class).addKey(key1).buildMixedIndex(INDEX);
        if (index.getIndexStatus(key1) == SchemaStatus.INSTALLED) {
            mgmt.updateIndex(mgmt.getGraphIndex("randomMixedIndex"), SchemaAction.REGISTER_INDEX).get();
            mgmt.updateIndex(mgmt.getGraphIndex("randomMixedIndex"), SchemaAction.ENABLE_INDEX).get();
        } else if (index.getIndexStatus(key1) == SchemaStatus.REGISTERED) {
            mgmt.updateIndex(mgmt.getGraphIndex("randomMixedIndex"), SchemaAction.ENABLE_INDEX).get();
        }
        final PropertyKey key2 = makeKey("key2", String.class);
        mgmt.addIndexKey(index, key2);
        mgmt.commit();
        //key1 now has status ENABLED, let's ensure we can watch for REGISTERED and ENABLED
        try {
            ManagementSystem.awaitGraphIndexStatus(graph, "randomMixedIndex").status(SchemaStatus.REGISTERED, SchemaStatus.ENABLED).call();
        } catch (final Exception e) {
            fail("Failed to awaitGraphIndexStatus on multiple statuses.");
        }
    }

    @Test
    public void testAndForceIndex() throws Exception {
        JanusGraph customGraph = null;
        try {
            customGraph = this.getForceIndexGraph();
            final JanusGraphManagement management = customGraph.openManagement();
            final PropertyKey nameProperty = management.makePropertyKey("name").dataType(String.class).cardinality(Cardinality.SINGLE).make();
            final PropertyKey ageProperty = management.makePropertyKey("age").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
            management.buildIndex("oridx", Vertex.class).addKey(nameProperty, getStringMapping()).addKey(ageProperty).buildMixedIndex(INDEX);
            management.commit();
            customGraph.tx().commit();
            final GraphTraversalSource g = customGraph.traversal();
            g.addV().property("name", "Hiro").property("age", 2).next();
            g.addV().property("name", "Totoro").property("age", 1).next();
            customGraph.tx().commit();
            assertCount(1, g.V().has("name", "Totoro"));
            assertCount(1, g.V().has("age", 2));
            assertCount(1, g.V().and(__.has("name", "Hiro"),__.has("age", 2)));
            assertCount(0, g.V().and(__.has("name", "Totoro"),__.has("age", 2)));
        } finally {
            if (customGraph != null) {
                JanusGraphFactory.close(customGraph);
            }
        }
    }

    @Test
    public void testOrForceIndexUniqueMixedIndex() throws Exception {
        JanusGraph customGraph = null;
        try {
            customGraph = this.getForceIndexGraph();
            final JanusGraphManagement management = customGraph.openManagement();
            final PropertyKey nameProperty = management.makePropertyKey("name").dataType(String.class).cardinality(Cardinality.SINGLE).make();
            final PropertyKey ageProperty = management.makePropertyKey("age").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
            final PropertyKey lengthProperty = management.makePropertyKey("length").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
            management.buildIndex("oridx", Vertex.class).addKey(nameProperty, getStringMapping()).addKey(ageProperty).addKey(lengthProperty).buildMixedIndex(INDEX);
            management.commit();
            customGraph.tx().commit();
            testOr(customGraph);
        } finally {
            if (customGraph != null) {
                JanusGraphFactory.close(customGraph);
            }
        }
    }

    @Test
    public void testOrForceIndexMixedAndCompositeIndex() throws Exception {
        JanusGraph customGraph = null;
        try {
            customGraph = this.getForceIndexGraph();
            final JanusGraphManagement management = customGraph.openManagement();
            final PropertyKey nameProperty = management.makePropertyKey("name").dataType(String.class).cardinality(Cardinality.SINGLE).make();
            final PropertyKey ageProperty = management.makePropertyKey("age").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
            final PropertyKey lengthProperty = management.makePropertyKey("length").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
            management.buildIndex("nameidx", Vertex.class).addKey(nameProperty, getStringMapping()).buildMixedIndex(INDEX);
            management.buildIndex("ageridx", Vertex.class).addKey(ageProperty).buildCompositeIndex();
            management.buildIndex("lengthidx", Vertex.class).addKey(lengthProperty).buildMixedIndex(INDEX);
            management.commit();
            customGraph.tx().commit();
            testOr(customGraph);
        } finally {
            if (customGraph != null) {
                JanusGraphFactory.close(customGraph);
            }
        }
    }

    @Test
    public void testOrPartialIndex() {
        final PropertyKey nameProperty = mgmt.makePropertyKey("name").dataType(String.class).cardinality(Cardinality.SINGLE).make();
        mgmt.makePropertyKey("age").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        final PropertyKey lengthProperty = mgmt.makePropertyKey("length").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex("otheridx", Vertex.class).addKey(nameProperty, getStringMapping()).addKey(lengthProperty).buildMixedIndex(INDEX);
        finishSchema();
        clopen();
        testOr(graph);
    }

    private void testOr(final Graph aGraph) {
        final GraphTraversalSource g = aGraph.traversal();
        final Vertex hiro = g.addV().property("name", "Hiro").property("age", 2).property("length", 90).next();
        final Vertex totoro = g.addV().property("name", "Totoro").property("age", 1).next();
        final Vertex john = g.addV().property("name", "John").property("age", 3).property("length", 110).next();
        final Vertex mike = g.addV().property("name", "Mike").property("age", 4).property("length", 130).next();
        aGraph.tx().commit();

        assertCount(1, g.V().has("name", "Totoro"));
        assertCount(1, g.V().has("age", 2));
        assertCount(1, g.V().or(__.has("name", "Hiro"),__.has("age", 2)));
        assertCount(2, g.V().or(__.has("name", "Totoro"),__.has("age", 2)));
        assertCount(2, g.V().or(__.has("name", "Totoro").has("age", 1),__.has("age", 2)));
        assertCount(2, g.V().or(__.and(__.has("name", "Totoro"), __.has("age", 1)),__.has("age", 2)));

        assertTraversal(g.V().has("length", P.lte(100)).or(__.has("name", "Totoro"),__.has("age", P.gte(2))), hiro);
        assertTraversal(g.V().or(__.has("name", "Totoro"),__.has("age", P.gte(2))).has("length", P.lte(100)), hiro);

        assertTraversal(g.V().or(__.has("name", "Totoro"),__.has("age", 2)).order().by(ORDER_AGE_DESC), hiro, totoro);
        assertTraversal(g.V().or(__.has("name", "Totoro"),__.has("age", 2)).order().by(ORDER_AGE_ASC), totoro, hiro);
        assertTraversal(g.V().or(__.has("name", "Hiro"),__.has("age", 2)).order().by(ORDER_AGE_ASC), hiro);

        //An or() checks each element against each of its branches on its own, as TinkerPop does, so an order() of a
        //branch doesn't order its results
        assertTraversalInAnyOrder(g.V().or(__.has("name", "Totoro"),
            __.has("length", P.lte(120)).order().by(ORDER_LENGTH_DESC)), totoro, john, hiro);
        assertTraversalInAnyOrder(g.V().or(__.has("name", "Totoro"),
            __.has("length", P.lte(120)).order().by(ORDER_LENGTH_ASC)), totoro, hiro, john);
        assertTraversalInAnyOrder(g.V().or(__.has("name", "John"),
            __.has("length", P.lte(120)).order().by(ORDER_LENGTH_ASC)), john, hiro);

        assertTraversalInAnyOrder(g.V().or(__.has("name", "Totoro"),
            __.has("length", P.lte(120)).order().by(ORDER_AGE_DESC)), totoro, john, hiro);
        assertTraversalInAnyOrder(g.V().or(__.has("name", "Totoro"),
            __.has("length", P.lte(120)).order().by(ORDER_AGE_ASC)), totoro, hiro, john);

        assertTraversal(g.V().or(__.has("name", "Totoro"), __.has("length", P.lte(120)).order().by(ORDER_LENGTH_DESC)).order().by(ORDER_AGE_ASC), totoro, hiro, john);
        assertTraversal(g.V().or(__.has("name", "Totoro"), __.has("length", P.lte(120)).order().by(ORDER_LENGTH_ASC)).order().by(ORDER_AGE_DESC), john, hiro, totoro);

        assertTraversal(g.V().or(__.has("name", "Totoro"), __.has("length", P.lte(120))).order().by(ORDER_AGE_ASC).limit(2), totoro, hiro);
        assertTraversal(g.V().or(__.has("name", "Totoro"), __.has("length", P.lte(120))).order().by(ORDER_AGE_ASC).range(2, 3), john);

        //and a limit() of a branch lets each element through, while a range() which skips one lets none through
        assertTraversalInAnyOrder(g.V().or(__.has("name", "Totoro"),
            __.has("length", P.lte(130)).order().by(ORDER_LENGTH_ASC).limit(1)), totoro, hiro, john, mike);
        assertTraversalInAnyOrder(g.V().or(__.has("name", "Hiro"),
            __.has("length", P.lte(130)).order().by(ORDER_LENGTH_ASC).limit(1)), hiro, john, mike);
        assertTraversal(g.V().or(__.has("name", "Totoro"),
            __.has("length", P.lte(130)).order().by(ORDER_LENGTH_ASC).range(1, 2)), totoro);
        assertTraversal(g.V().or(__.has("name", "Totoro"),
            __.has("length", P.lte(130)).order().by(ORDER_LENGTH_ASC).range(1, 3)).limit(2), totoro);

        assertTraversal(g.V().has("length", P.gte(130).or(P.lt(100))).order().by(ORDER_AGE_ASC), hiro, mike);
        assertTraversal(g.V().has("length", P.gte(80).and(P.gte(130).or(P.lt(100)))).order().by(ORDER_AGE_ASC), hiro, mike);
        if (indexFeatures.supportNotQueryNormalForm()) {
            assertTraversal(g.V().has("length", P.gte(80).and(P.gte(130)).or(P.gte(80).and(P.lt(100)))).order().by(ORDER_AGE_ASC), hiro, mike);
        }

    }

    @Test
    public void testOrForceIndexPartialIndex() throws Exception {
        JanusGraph customGraph = null;
        try {
            customGraph = this.getForceIndexGraph();
            final JanusGraphManagement management = customGraph.openManagement();
            final PropertyKey stringProperty = management.makePropertyKey("name").dataType(String.class).cardinality(Cardinality.SINGLE).make();
            management.makePropertyKey("age").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
            management.buildIndex("oridx", Vertex.class).addKey(stringProperty, getStringMapping()).buildMixedIndex(INDEX);
            management.commit();
            customGraph.tx().commit();
            final GraphTraversalSource g = customGraph.traversal();
            g.addV().property("name", "Hiro").property("age", 2).next();
            g.addV().property("name", "Totoro").property("age", 1).next();
            customGraph.tx().commit();
            g.V().or(__.has("name", "Totoro"),__.has("age", 2)).hasNext();
            fail("should fail");
        } catch (final JanusGraphException e){
            assertTrue(e.getMessage().contains("Could not find a suitable index to answer graph query and graph scans are disabled"));
        } finally {
            if (customGraph != null) {
                JanusGraphFactory.close(customGraph);
            }
        }
    }

    //The elements which the traversal returns, each once, in any order
    @SafeVarargs
    private static <E extends Element> void assertTraversalInAnyOrder(GraphTraversal<?, E> traversal, E... expected) {
        final List<E> results = traversal.toList();
        assertEquals(expected.length, results.size(), results.toString());
        assertEquals(new HashSet<>(Arrays.asList(expected)), new HashSet<>(results));
    }

    /**
     * TinkerPop runs each branch of an or() for each element on its own, so a limit() or range() in a branch lets the
     * element through, unless it skips it or its limit is 0, and an order() lets it through where each of its
     * by(key) modulators has a value. JanusGraph answers the or() by one query, which a mixed index answers, or by a
     * query of each branch where no index answers the or() as a whole, and returns what a TinkerGraph which holds the
     * same elements does
     */
    @Test
    public void testOrBranchesCheckEachElementAsTinkerGraphDoes() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        final PropertyKey ckind = makeKey("ckind", String.class);
        makeKey("uid", Integer.class);
        makeKey("tag", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(name, getStringMapping())
            .addKey(age).buildMixedIndex(INDEX);
        mgmt.buildIndex("byCkind", Vertex.class).addKey(ckind).buildCompositeIndex();
        finishSchema();

        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        //uid, kind, name and age; every vertex has a name, and some have no age
        final Object[][] vertices = {{1, "p", "c", 5}, {2, "p", "a", 3}, {3, "p", "f", null}, {4, "p", "e", null},
            {5, "p", "g", 1}, {6, "p", "b", 2}, {7, "q", "d", 7}, {8, "q", "h", null}, {9, "q", "i", 8},
            {10, "r", "j", 9}};
        for (final GraphTraversalSource g : Arrays.asList(tx.traversal(), reference)) {
            for (final Object[] vertex : vertices) {
                final GraphTraversal<Vertex, Vertex> added = g.addV().property("uid", vertex[0])
                    .property("kind", vertex[1]).property("ckind", vertex[1]).property("name", vertex[2])
                    .property("tag", "q".equals(vertex[1]) ? "u" : "t");
                (vertex[3] == null ? added : added.property("age", vertex[3])).iterate();
            }
        }
        tx.commit();
        newTx();

        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> unordered = Arrays.asList(
            g -> g.V().or(__.has("kind", "p").limit(1), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "q"), __.has("kind", "p").limit(1)),
            g -> g.V().or(__.has("kind", "p").limit(2), __.has("kind", "q").limit(1)),
            g -> g.V().or(__.has("kind", "p").range(1, 3), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "p").range(0, 3), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "p").limit(0), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "p").order().by("age").limit(1), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "p").order().by("age").order().by("name", desc), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "p").limit(1).has("age", 3), __.has("kind", "q")),
            g -> g.V().or(__.limit(1).has("kind", "p"), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "p").has("age"), __.has("kind", "q")),
            //Every element has an id and a label, which a branch's order by them needs
            g -> g.V().or(__.has("kind", "p").order().by(T.label), __.has("kind", "q")),
            g -> g.V().or(__.has("kind", "p").order().by(T.id, desc).limit(1), __.has("name", "d")),
            //TinkerPop merges ranges next to each other into one
            g -> g.V().or(__.has("kind", "p").range(0, 2).has("age").range(1, 2), __.has("kind", "q")),
            //No branch lets an element through
            g -> g.V().or(__.has("kind", "p").range(1, 3), __.has("kind", "q").limit(0)),
            //Two or() steps, with offsets and orders in branches, or a branch on a key which doesn't exist
            g -> g.V().or(__.has("kind", "p").range(1, 3), __.has("kind", "q"))
                .or(__.has("age", 1), __.has("name", "d")),
            g -> g.V().or(__.has("kind", "p").order().by("age").limit(1), __.has("kind", "q"))
                .or(__.has("age", 1), __.has("name", "d")),
            g -> g.V().or(__.has("nickname", "x"), __.has("kind", "p")).or(__.has("age", 1), __.has("name", "d")),
            //The step's has() is copied into each branch, so the second branch of the first or() repeats the within()
            g -> g.V().has("kind", P.within("p", "q")).or(__.has("name", "a"), __.has("kind", P.within("p", "q")))
                .or(__.has("age", 1), __.has("name", "b")),
            //A not-equal among the branches of an or() next to another or(), which Solr writes as two clauses
            g -> g.V().or(__.has("kind", P.neq("p")), __.has("name", "a")).or(__.has("age", 3), __.has("name", "d")),
            //No index answers these or() steps as a whole: a composite index, and a key which no index holds
            g -> g.V().or(__.has("ckind", "p").limit(1), __.has("ckind", "q")),
            g -> g.V().or(__.has("ckind", "p").order().by("age").range(0, 1), __.has("tag", "t").limit(1)),
            g -> g.V().or(__.has("tag", "u").range(1, 2), __.has("ckind", "q")),
            //The vertices of given ids, each checked against the branches
            g -> g.V().hasId(withUids(g, 1, 3, 7, 10)).or(__.has("kind", "p"), __.has("name", "d")),
            g -> g.V().hasId(withUids(g, 1, 3, 7, 10)).or(__.has("kind", "p").limit(1),
                __.has("kind", "q").has("age", 7)),
            g -> g.V().hasId(withUids(g, 1, 3, 7, 10)).or(__.has("kind", "p").order().by("age"), __.has("name", "d")),
            g -> g.V().hasId(withUids(g, 1, 3, 7, 10)).or(__.has("kind", "p").range(1, 2), __.has("name", "j")),
            g -> g.V().hasId(withUids(g, 1, 3, 7, 10)).has("age").or(__.has("kind", "p"), __.has("name", "j")),
            g -> g.V().hasId(withUids(g, 1, 3, 7, 10)).or(__.has("kind", "p").range(1, 3),
                __.has("kind", "q").limit(0)));
        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> ordered = Arrays.asList(
            g -> g.V().or(__.has("kind", "p").order().by("age", desc).limit(2), __.has("kind", "q")).order().by("name"),
            g -> g.V().or(__.has("kind", "p").limit(1), __.has("kind", "q")).order().by("name").limit(3),
            g -> g.V().or(__.has("kind", "p").limit(1), __.has("kind", "q")).order().by("name", desc).range(2, 5),
            g -> g.V().or(__.has("kind", "p").limit(1), __.has("kind", "q")).count(),
            g -> g.V().or(__.has("kind", "p").range(1, 3), __.has("kind", "q")).count(),
            g -> g.V().or(__.has("kind", "p").range(1, 3), __.has("kind", "q").limit(0)).count(),
            g -> g.V().or(__.has("kind", "p").range(1, 3), __.has("kind", "q").limit(0)).order().by("name"),
            g -> g.V().or(__.has("kind", "p").range(1, 3), __.has("kind", "q").limit(0)).order().by("name", desc)
                .limit(2),
            g -> g.V().or(__.has("tag", "u").range(1, 2), __.has("ckind", "p").limit(1)).order().by("name").limit(2));
        final Function<GraphTraversal<?, ?>, List<Object>> toUids = traversal -> traversal.toList().stream()
            .map(result -> result instanceof Element ? ((Element) result).value("uid") : result)
            .collect(Collectors.toList());
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : unordered) {
            final List<Object> expected = toUids.apply(traversal.apply(reference));
            final List<Object> actual = toUids.apply(traversal.apply(tx.traversal()));
            expected.sort(Comparator.comparing(uid -> (Integer) uid));
            actual.sort(Comparator.comparing(uid -> (Integer) uid));
            assertEquals(expected, actual, traversal.apply(reference).toString());
        }
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : ordered) {
            assertEquals(toUids.apply(traversal.apply(reference)), toUids.apply(traversal.apply(tx.traversal())),
                traversal.apply(reference).toString());
        }

        //A branch of the API's or() which every element holds, as one which asks for no value of a key which doesn't
        //exist, makes the or() hold for every element
        assertEquals(Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
            uidsOfOr(tx.query(), tx.query().hasNot("nickname"), tx.query().has("kind", "p")));
        assertEquals(Arrays.asList(7, 8, 9),
            uidsOfOr(tx.query().has("kind", "q"), tx.query().hasNot("nickname"), tx.query().has("name", "a")));
        //A not-equal among the sub-queries of an or() call next to a condition of the query
        assertEquals(Collections.singletonList(2), uidsOfOr(tx.query().has("age", 3),
            tx.query().has("kind", Cmp.NOT_EQUAL, "p"), tx.query().has("name", "a")));
        //The or() calls of a sub-query hold along with its own conditions
        assertEquals(Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9), uidsOfOr(tx.query(),
            withOr(tx.query(), tx.query().has("kind", "p"), tx.query().has("kind", "q")), tx.query().has("name", "a")));
        assertEquals(Arrays.asList(2, 5, 8), uidsOfOr(tx.query(),
            withOr(tx.query().has("kind", "p"), tx.query().has("age", 1), tx.query().has("age", 3)),
            tx.query().has("name", "h")));

        //A union() of traversals which start from V() takes the first elements of a branch, by a query of each branch,
        //which forced index usage allows
        clopen(option(FORCE_INDEX_USAGE), true);
        assertEquals(4L, (long) tx.traversal().union(__.V().has("kind", "p").limit(1), __.V().has("kind", "q"))
            .dedup().count().next());
        //and so does an or() with a branch ordered by the label
        assertEquals(9L, (long) tx.traversal().V().or(__.has("kind", "p").order().by(T.label), __.has("kind", "q"))
            .count().next());
        //The query's own conditions, and those of an or() call of one branch, are one conjunction, of which the
        //composite index answers a part
        assertEquals(Collections.singletonList(7), uidsOfOr(tx.query().has("uid", 7), tx.query().has("ckind", "q")));
        assertEquals(Collections.emptyList(), uidsOfOr(tx.query().has("uid", 5), tx.query().has("ckind", "q")));
        //An or() call of sub-queries of a single condition each joins that conjunction as a disjunction of those
        //conditions, which keeps it in the normal form which the composite index needs, also where one is a within()
        assertEquals(Arrays.asList(7, 8, 9),
            uidsOfOr(tx.query().has("ckind", "q"), tx.query().has("tag", "t"), tx.query().has("tag", "u")));
        assertEquals(Arrays.asList(7, 9),
            uidsOfOr(tx.query().has("ckind", "q"), tx.query().has("uid", 7), tx.query().has("uid", 9)));
        assertEquals(Arrays.asList(7, 8, 9), uidsOfOr(tx.query().has("ckind", "q"),
            tx.query().has("uid", Contain.IN, Arrays.asList(7, 8)),
            tx.query().has("name", "i")));
        //as is the disjunction of a sub-query's own or() call of such sub-queries
        assertEquals(Arrays.asList(7, 8, 9), uidsOfOr(tx.query().has("ckind", "q"),
            withOr(tx.query(), tx.query().has("tag", "t"), tx.query().has("tag", "u"))));
        //and the composite index answers such a disjunction on its key
        assertEquals(Arrays.asList(7, 8, 9),
            uidsOfOr(tx.query().has("tag", "u"), tx.query().has("ckind", "p"), tx.query().has("ckind", "q")));
    }

    //The uids of the vertices of the query and an or() call of the given branches, in the order of the uids
    private static List<Object> uidsOfOr(JanusGraphQuery<?> query, JanusGraphQuery<?>... branches) {
        final List<Object> uids = new ArrayList<>();
        withOr(query, branches).vertices().forEach(vertex -> uids.add(vertex.value("uid")));
        uids.sort(Comparator.comparing(uid -> (Integer) uid));
        return uids;
    }

    //The query with an or() call of the given branches
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static JanusGraphQuery<?> withOr(JanusGraphQuery<?> query, JanusGraphQuery<?>... branches) {
        ((JanusGraphQuery) query).or(Arrays.asList(branches));
        return query;
    }

    //The ids of the vertices of the given uids
    private static P<Object> withUids(GraphTraversalSource g, Object... uids) {
        return P.within(g.V().has("uid", P.within(uids)).id().toList());
    }

    @Test
    public void testIndexDataRetrievalWithLimitLessThenBatch() throws Exception {
        WriteConfiguration config = getConfiguration();
        config.set("index.search.max-result-set-size", 10);
        JanusGraph customGraph = getForceIndexGraph(config);
        final JanusGraphManagement management = customGraph.openManagement();
        final PropertyKey num = management.makePropertyKey("num").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        management.buildIndex("oridx", Vertex.class).addKey(num).buildMixedIndex(INDEX);
        management.commit();
        customGraph.tx().commit();
        final GraphTraversalSource g = customGraph.traversal();
        g.addV().property("num", 1).next();
        g.addV().property("num", 2).next();
        customGraph.tx().commit();
        assertEquals(2, customGraph.traversal().V().has("num", P.lt(3)).limit(4).toList().size());
        JanusGraphFactory.close(customGraph);
    }

    @Test
    public void testOrForceIndexComposite() throws Exception {
        JanusGraph customGraph = null;
        try {
            customGraph = this.getForceIndexGraph();
            final JanusGraphManagement management = customGraph.openManagement();
            management.makePropertyKey("name").dataType(String.class).cardinality(Cardinality.SINGLE).make();
            final PropertyKey ageProperty = management.makePropertyKey("age").dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
            management.buildIndex("ageridx", Vertex.class).addKey(ageProperty).buildCompositeIndex();
            management.commit();
            customGraph.tx().commit();
            final GraphTraversalSource g = customGraph.traversal();
            g.addV().property("name", "Hiro").property("age", 2).next();
            g.addV().property("name", "Totoro").property("age", 1).next();
            customGraph.tx().commit();
            g.V().has("age", P.gte(4).or(P.lt(2))).hasNext();
            fail("should fail");
        } catch (final JanusGraphException e){
            assertTrue(e.getMessage().contains("Could not find a suitable index to answer graph query and graph scans are disabled"));
        } finally {
            if (customGraph != null) {
                JanusGraphFactory.close(customGraph);
            }
        }
    }

    /**
     * This test builds a mixed index and tests index queries with order and range/limit.
     * It also tests if index query cache is utilised correctly.
     */
    @Test
    public void testOrderByWithRange() {
        final PropertyKey age = makeKey("age", Integer.class);
        final JanusGraphIndex mixed = mgmt.buildIndex("mixed", Vertex.class).addKey(age).buildMixedIndex(INDEX);
        finishSchema();

        for (int i = 0; i < 100; i++) {
            tx.addVertex("age", i);
        }
        tx.commit();

        Supplier<GraphTraversal> common = () -> graph.traversal().V().has("age", P.gte(0)).order();

        Supplier<GraphTraversal> traversal;

        // traverse with limit 30 (cache cold miss)
        traversal = () -> common.get().by(ORDER_AGE_ASC).limit(30).values("age");
        assertBackendHit((TraversalMetrics) traversal.get().profile().next());
        assertIntRange(traversal.get(), 0, 30);

        traversal = () -> common.get().by(ORDER_AGE_DESC).limit(30).values("age");
        assertBackendHit((TraversalMetrics) traversal.get().profile().next());
        assertIntRange(traversal.get(), 99, 69);

        // traverse with limit 30 (cache hit)
        traversal = () -> common.get().by(ORDER_AGE_ASC).limit(30).values("age");
        assertNoBackendHit((TraversalMetrics) traversal.get().profile().next());
        assertIntRange(traversal.get(), 0, 30);

        // traverse with limit followed by orderBy
        traversal = () -> graph.traversal().V().has("age", P.gte(0)).limit(30).order().by(ORDER_AGE_ASC).values("age");
        assertBackendHit((TraversalMetrics) traversal.get().profile().next());
        assertNoBackendHit((TraversalMetrics) traversal.get().profile().next());

        // traverse with range(10, 20) (cache hit)
        traversal = () -> common.get().by(ORDER_AGE_DESC).range(10, 20).values("age");
        assertNoBackendHit((TraversalMetrics) traversal.get().profile().next());
        assertIntRange(traversal.get(), 89, 79);

    }

    // flaky test: https://github.com/JanusGraph/janusgraph/issues/3976
    @RepeatedIfExceptionsTest(repeats = 3)
    public void shouldUpdateIndexFieldsAfterIndexModification() throws InterruptedException, ExecutionException {
        clopen(option(FORCE_INDEX_USAGE), true, option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(5000));
        String key1 = "testKey1";
        String key2 = "testKey2";
        String key3 = "testKey3";
        String vertexL = "testVertexLabel";
        String indexName = "mixed";

        PropertyKey p1 = mgmt.makePropertyKey(key1).dataType(Long.class).make();
        PropertyKey p2 = mgmt.makePropertyKey(key2).dataType(Long.class).make();
        mgmt.makeVertexLabel(vertexL).make();

        JanusGraphIndex index = mgmt.buildIndex(indexName, Vertex.class)
            .indexOnly(mgmt.getVertexLabel(vertexL))
            .addKey(mgmt.getPropertyKey(key1))
            .addKey(mgmt.getPropertyKey(key2))
            .buildMixedIndex(INDEX);
        if (index.getIndexStatus(p1) == SchemaStatus.INSTALLED) {
            mgmt.updateIndex(mgmt.getGraphIndex(indexName), SchemaAction.REGISTER_INDEX).get();
            mgmt.updateIndex(mgmt.getGraphIndex(indexName), SchemaAction.ENABLE_INDEX).get();
        } else if (index.getIndexStatus(p1) == SchemaStatus.REGISTERED) {
            mgmt.updateIndex(mgmt.getGraphIndex(indexName), SchemaAction.ENABLE_INDEX).get();
        }
        mgmt.commit();

        JanusGraphVertex vertex = graph.addVertex(vertexL);
        vertex.property(key1, 111L);
        vertex.property(key2, 222L);

        graph.tx().commit();
        //By default ES indexes documents each second. By sleeping here we guarantee that documents are indexed.
        // It is just for testing. A better approach is to use Refresh API.
        Thread.sleep(1500L);

        // we open an implicit transaction and do not commit/rollback it by intention, so that we can ensure
        // adding new property to the index wouldn't cause existing transactions to fail
        assertEquals(1, graph.traversal().V().hasLabel(vertexL).has(key1, 111L).count().next());
        assertEquals(1, graph.traversal().V().hasLabel(vertexL).has(key1, 111L).toList().size());

        JanusGraph graph2 = JanusGraphFactory.open(config);
        assertEquals(1, graph2.traversal().V().hasLabel(vertexL).has(key1, 111L).count().next());
        assertEquals(1, graph2.traversal().V().hasLabel(vertexL).has(key1, 111L).toList().size());

        mgmt = graph.openManagement();
        PropertyKey testKey3 = mgmt.makePropertyKey(key3).dataType(Long.class).make();
        mgmt.addIndexKey(mgmt.getGraphIndex(indexName), testKey3);
        mgmt.commit();

        ManagementSystem.awaitGraphIndexStatus(graph, indexName).status(SchemaStatus.REGISTERED, SchemaStatus.ENABLED).call();

        mgmt = graph.openManagement();
        mgmt.updateIndex(mgmt.getGraphIndex(indexName), SchemaAction.REINDEX).get();
        mgmt.commit();

        graph.addVertex(T.label, vertexL, key1, 1L, key2, 2L, key3, 3L);
        graph.tx().commit();
        assertTrue(graph.traversal().V().hasLabel(vertexL).has(key3, 3L).hasNext());

        try {
            graph2.addVertex(T.label, vertexL, key1, 1L, key2, 2L, key3, 3L);
            // this assertion might be flaky which is why we mark this test as RepeatedIfExceptionsTest.
            // the reason is, we cannot make sure when the schema update broadcast will be received by the graph2
            // instance.
            JanusGraphException ex = assertThrows(JanusGraphException.class, () -> graph2.tx().commit());
            assertEquals("testKey3 is not available in mixed index mixed", ex.getCause().getMessage());

            // graph2 needs some time to read from ManagementLogger asynchronously and updates cache
            // LOG_READ_INTERVAL is 5 seconds, so we wait for the same time here to ensure periodic read is triggered
            Thread.sleep(5000);
            graph2.tx().commit();
            assertTrue(graph2.traversal().V().hasLabel(vertexL).has(key3, 3L).hasNext());
        } finally {
            graph2.close();
        }
    }

    private void testMultipleOrClauses() {
        if (indexFeatures.supportNotQueryNormalForm()) {
            clopen(option(FORCE_INDEX_USAGE), true);
        }

        Vertex v1 = tx.traversal().addV("test").property("a", true).property("b", true).property("c", true).property("d", true).next();
        Vertex v2 = tx.traversal().addV("test").property("a", true).property("b", false).property("c", true).property("d", false).next();
        Vertex v3 = tx.traversal().addV("test").property("a", false).property("b", true).property("c", false).property("d", true).next();
        Vertex v4 = tx.traversal().addV("test").property("a", false).property("b", false).property("c", true).property("d", false).next();

        newTx();

        List<Vertex> vertices = tx.traversal().V()
            .or(__.has("a", true), __.has("b", true))
            .or(__.has("c", false), __.has("d", true))
            .toList();

        assertTrue(vertices.contains(v1));
        assertFalse(vertices.contains(v2));
        assertTrue(vertices.contains(v3));
        assertFalse(vertices.contains(v4));
        assertEquals(2, vertices.size());
    }

    @Test
    public void testMultipleOrClausesMixed() {
        final PropertyKey a = makeKey("a", Boolean.class);
        final PropertyKey b = makeKey("b", Boolean.class);
        final PropertyKey c = makeKey("c", Boolean.class);
        final PropertyKey d = makeKey("d", Boolean.class);

        mgmt.buildIndex("mixed", Vertex.class)
            .addKey(a)
            .addKey(b)
            .addKey(c)
            .addKey(d)
            .buildMixedIndex(INDEX);
        finishSchema();

        testMultipleOrClauses();
    }

    @Test
    public void testMultipleOrClausesMultipleMixed() {
        final PropertyKey a = makeKey("a", Boolean.class);
        final PropertyKey b = makeKey("b", Boolean.class);
        final PropertyKey c = makeKey("c", Boolean.class);
        final PropertyKey d = makeKey("d", Boolean.class);

        mgmt.buildIndex("mixed", Vertex.class)
            .addKey(a)
            .addKey(b)
            .buildMixedIndex(INDEX);

        mgmt.buildIndex("mi", Vertex.class)
            .addKey(c)
            .addKey(d)
            .buildMixedIndex(INDEX);
        finishSchema();

        testMultipleOrClauses();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testStaleGraphIndexForceRemoveVertex(boolean withLabelConstraint) throws BackendException {
        clopen();
        String namePropKeyStr = "name";
        String indexName = "mixed";
        String nameValue = "testValue";
        PropertyKey nameProp = mgmt.makePropertyKey(namePropKeyStr).dataType(String.class).cardinality(Cardinality.SINGLE).make();
        JanusGraphManagement.IndexBuilder indexBuilder = mgmt.buildIndex(indexName, Vertex.class)
            .addKey(nameProp, getStringMapping());
        String vertexLabelName;
        if(withLabelConstraint){
            vertexLabelName = "testVertexLabel";
            VertexLabel vertexLabel = mgmt.makeVertexLabel(vertexLabelName).make();
            indexBuilder = indexBuilder.indexOnly(vertexLabel);
        } else {
            vertexLabelName = null;
        }
        indexBuilder.buildMixedIndex(INDEX);
        finishSchema();

        if(vertexLabelName == null){
            tx.addVertex().property(namePropKeyStr, nameValue);
        } else {
            tx.addVertex(vertexLabelName).property(namePropKeyStr, nameValue);
        }
        newTx();

        Vertex testVertex = getV(namePropKeyStr, nameValue, vertexLabelName).next();

        ManagementSystem managementSystem = (ManagementSystem) graph.openManagement();
        JanusGraphIndex janusGraphIndex = managementSystem.getGraphIndex(indexName);
        JanusGraphSchemaVertex indexChangeVertex = managementSystem.getSchemaVertex(janusGraphIndex);
        MixedIndexType index = (MixedIndexType) indexChangeVertex.asIndexType();

        JanusGraphVertexProperty indexedProperty = (JanusGraphVertexProperty) testVertex.property(namePropKeyStr);
        long propertyId = indexedProperty.longId();
        PropertyKey propertyKey = indexedProperty.propertyKey();
        IndexRecordEntry[] record = new IndexRecordEntry[]{new IndexRecordEntry(propertyId, nameValue, propertyKey)};

        getV(namePropKeyStr, nameValue, vertexLabelName).drop().iterate();
        newTx();

        JanusGraphElement element = new CacheVertex((StandardJanusGraphTx) tx, testVertex.id(), ElementLifeCycle.New);

        IndexUpdate<String, IndexEntry> update = IndexRecordUtil.getMixedIndexUpdate(
            element,
            propertyKey,
            nameValue,
            index,
            IndexMutationType.ADD
        );

        BackendTransaction transaction = ((StandardJanusGraphTx) tx).getTxHandle();
        IndexTransaction indexTransaction = transaction.getIndexTransaction(index.getBackingIndexName());

        // Adds index entry of the non-existing vertex to the index. I.e. this line corrupts index.
        // This is a possible situation of a stale index being introduced.
        indexTransaction.add(index.getStoreName(), update.getKey(), update.getEntry(), true);
        newTx();

        assertFalse(tx.traversal().V(testVertex.id()).hasNext());
        assertTrue(getV(namePropKeyStr, nameValue, vertexLabelName).hasNext());

        // Check that if we try to remove non-existent vertex we receive an exception
        assertThrows(Exception.class, () -> getV(namePropKeyStr, nameValue, vertexLabelName).drop().next());

        newTx();
        assertFalse(tx.traversal().V(testVertex.id()).hasNext());
        // Check that even when we tried to remove vertex - it wasn't removed.
        // Thus, we got a stale index which won't be fixed by itself.
        assertTrue(getV(namePropKeyStr, nameValue, vertexLabelName).hasNext());

        StaleIndexRecordUtil.forceRemoveElementFromGraphIndex(
            element,
            record,
            graph,
            indexName
        );

        newTx();

        assertFalse(tx.traversal().V(testVertex.id()).hasNext());
        assertFalse(getV(namePropKeyStr, nameValue, vertexLabelName).hasNext());
    }

    @Test
    public void testStaleMixedIndexForceFullVertexRemove() throws BackendException {
        clopen();
        String namePropKeyStr = "name";
        String agePropKeyStr = "age";
        String indexName = "mixed";
        PropertyKey nameProp = mgmt.makePropertyKey(namePropKeyStr).dataType(String.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey ageProp = mgmt.makePropertyKey(agePropKeyStr).dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex(indexName, Vertex.class).addKey(nameProp, getStringMapping()).addKey(ageProp).buildMixedIndex(INDEX);
        finishSchema();

        tx.traversal().addV().property(namePropKeyStr, "vertex2").property(agePropKeyStr, 123).iterate();
        newTx();

        Vertex vertex2 = tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).next();

        ManagementSystem managementSystem = (ManagementSystem) graph.openManagement();
        JanusGraphIndex janusGraphIndex = managementSystem.getGraphIndex(indexName);
        JanusGraphSchemaVertex indexChangeVertex = managementSystem.getSchemaVertex(janusGraphIndex);
        MixedIndexType index = (MixedIndexType) indexChangeVertex.asIndexType();

        JanusGraphVertexProperty indexedNameProperty = (JanusGraphVertexProperty) vertex2.property(namePropKeyStr);
        PropertyKey namePropertyKey = indexedNameProperty.propertyKey();
        JanusGraphVertexProperty indexedAgeProperty = (JanusGraphVertexProperty) vertex2.property(agePropKeyStr);
        PropertyKey agePropertyKey = indexedAgeProperty.propertyKey();

        tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).drop().iterate();
        newTx();

        JanusGraphElement element = new CacheVertex((StandardJanusGraphTx) tx, vertex2.id(), ElementLifeCycle.New);

        IndexUpdate<String, IndexEntry> nameUpdate = IndexRecordUtil.getMixedIndexUpdate(
            element,
            namePropertyKey,
            "vertex2",
            index,
            IndexMutationType.ADD
        );
        IndexUpdate<String, IndexEntry> ageUpdate = IndexRecordUtil.getMixedIndexUpdate(
            element,
            agePropertyKey,
            123,
            index,
            IndexMutationType.ADD
        );

        BackendTransaction transaction = ((StandardJanusGraphTx) tx).getTxHandle();
        IndexTransaction indexTransaction = transaction.getIndexTransaction(index.getBackingIndexName());

        // Adds index entry of the non-existing vertex to the index. I.e. this line corrupts index.
        // This is a possible situation of a stale index being introduced.
        indexTransaction.add(index.getStoreName(), nameUpdate.getKey(), nameUpdate.getEntry(), true);
        indexTransaction.add(index.getStoreName(), ageUpdate.getKey(), ageUpdate.getEntry(), true);
        newTx();

        assertFalse(tx.traversal().V(vertex2.id()).hasNext());
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").hasNext());
        assertTrue(tx.traversal().V().has(agePropKeyStr, 123).hasNext());
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).hasNext());

        // Check that if we try to remove non-existent vertex we receive an exception
        assertThrows(Exception.class, () -> tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).drop().next());

        newTx();
        assertFalse(tx.traversal().V(vertex2.id()).hasNext());
        // Check that even when we tried to remove vertex - it wasn't removed.
        // Thus, we got a stale index which won't be fixed by itself.
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").hasNext());
        assertTrue(tx.traversal().V().has(agePropKeyStr, 123).hasNext());
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).hasNext());

        StaleIndexRecordUtil.forceRemoveElementFromMixedIndex(
            element.id(),
            graph,
            indexName
        );

        newTx();

        assertFalse(tx.traversal().V(vertex2.id()).hasNext());
        assertFalse(tx.traversal().V().has(namePropKeyStr, "vertex2").hasNext());
        assertFalse(tx.traversal().V().has(agePropKeyStr, 123).hasNext());
        assertFalse(tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).hasNext());
    }

    @Test
    public void testStaleMixedIndexForcePartialEdgeRemove() throws BackendException {
        clopen();
        String namePropKeyStr = "name";
        String agePropKeyStr = "age";
        String edgeKeyStr = "testEdge";
        String indexName = "mixed";
        PropertyKey nameProp = mgmt.makePropertyKey(namePropKeyStr).dataType(String.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey ageProp = mgmt.makePropertyKey(agePropKeyStr).dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        mgmt.makeEdgeLabel(edgeKeyStr).make();
        mgmt.buildIndex(indexName, Edge.class).addKey(nameProp, getStringMapping()).addKey(ageProp).buildMixedIndex(INDEX);
        finishSchema();

        Vertex vertex1 = tx.traversal().addV().next();
        Vertex vertex2 = tx.traversal().addV().next();

        tx.traversal().addE("testEdge").from(vertex1).to(vertex2)
            .property(namePropKeyStr, "vertex2").property(agePropKeyStr, 123).iterate();
        newTx();

        Edge edge = tx.traversal().E().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).next();

        tx.traversal().E().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).drop().iterate();
        newTx();
        graph.tx().rollback();

        ManagementSystem managementSystem = (ManagementSystem) graph.openManagement();
        JanusGraphIndex janusGraphIndex = managementSystem.getGraphIndex(indexName);
        JanusGraphSchemaVertex indexChangeVertex = managementSystem.getSchemaVertex(janusGraphIndex);
        MixedIndexType index = (MixedIndexType) indexChangeVertex.asIndexType();

        BackendTransaction transaction = ((StandardJanusGraphTx) tx).getTxHandle();
        IndexTransaction indexTransaction = transaction.getIndexTransaction(index.getBackingIndexName());

        String elementIndexId = IndexRecordUtil.element2String(edge.id());
        String nameIndexField = IndexRecordUtil.key2Field(index, managementSystem.getPropertyKey(namePropKeyStr));
        String ageIndexField = IndexRecordUtil.key2Field(index, managementSystem.getPropertyKey(agePropKeyStr));

        assertEquals(0, graph.indexQuery(indexName, nameIndexField+":vertex2").edgeTotals());
        assertEquals(0, graph.indexQuery(indexName, ageIndexField+":123").edgeTotals());
        assertEquals(0, graph.indexQuery(indexName, nameIndexField+":vertex2 AND "+ageIndexField+":123").edgeTotals());

        // Adds index entry of the non-existing vertex to the index. I.e. this line corrupts index.
        // This is a possible situation of a stale index being introduced.
        indexTransaction.add(index.getStoreName(), elementIndexId, nameIndexField, "vertex2", true);
        indexTransaction.add(index.getStoreName(), elementIndexId, ageIndexField, 123, true);
        newTx();
        graph.tx().rollback();

        assertFalse(tx.traversal().E(edge.id()).hasNext());
        assertEquals(1, graph.indexQuery(indexName, nameIndexField+":vertex2").edgeTotals());
        assertEquals(1, graph.indexQuery(indexName, ageIndexField+":123").edgeTotals());
        assertEquals(1, graph.indexQuery(indexName, nameIndexField+":vertex2 AND "+ageIndexField+":123").edgeTotals());

        // Check that if we try to remove non-existent edge we receive an exception
        assertThrows(Exception.class, () -> tx.traversal().E().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).drop().next());

        newTx();
        graph.tx().rollback();

        assertFalse(tx.traversal().E(edge.id()).hasNext());
        // Check that even when we tried to remove the edge - it wasn't removed.
        // Thus, we got a stale index which won't be fixed by itself.
        assertEquals(1, graph.indexQuery(indexName, nameIndexField+":vertex2").edgeTotals());
        assertEquals(1, graph.indexQuery(indexName, ageIndexField+":123").edgeTotals());
        assertEquals(1, graph.indexQuery(indexName, nameIndexField+":vertex2 AND "+ageIndexField+":123").edgeTotals());

        newTx();
        graph.tx().rollback();

        managementSystem = (ManagementSystem) graph.openManagement();
        nameProp = managementSystem.getPropertyKey(namePropKeyStr);
        IndexRecordEntry[] record = new IndexRecordEntry[]{
            new IndexRecordEntry(nameProp.longId(), "vertex2", nameProp)
        };

        StaleIndexRecordUtil.forceRemoveElementFromMixedIndex(
            edge.id(),
            record,
            graph,
            indexName
        );

        managementSystem.rollback();
        graph.tx().rollback();
        newTx();

        assertFalse(tx.traversal().E(edge.id()).hasNext());
        assertEquals(0, graph.indexQuery(indexName, nameIndexField+":vertex2").edgeTotals());
        assertEquals(0, graph.indexQuery(indexName, nameIndexField+":vertex2 AND "+ageIndexField+":123").edgeTotals());
        // Check that the age record wasn't removed
        assertEquals(1, graph.indexQuery(indexName, ageIndexField+":123").edgeTotals());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testStaleGraphIndexForcePartialVertexRemoveByPropertyMap(boolean useMixedIndexMethod) throws BackendException {
        clopen();
        String namePropKeyStr = "name";
        String agePropKeyStr = "age";
        String indexName = "mixed";
        PropertyKey nameProp = mgmt.makePropertyKey(namePropKeyStr).dataType(String.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey ageProp = mgmt.makePropertyKey(agePropKeyStr).dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex(indexName, Vertex.class).addKey(nameProp, getStringMapping()).addKey(ageProp).buildMixedIndex(INDEX);
        finishSchema();

        tx.traversal().addV().property(namePropKeyStr, "vertex2").property(agePropKeyStr, 123).iterate();
        newTx();

        Vertex vertex2 = tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).next();

        ManagementSystem managementSystem = (ManagementSystem) graph.openManagement();
        JanusGraphIndex janusGraphIndex = managementSystem.getGraphIndex(indexName);
        JanusGraphSchemaVertex indexChangeVertex = managementSystem.getSchemaVertex(janusGraphIndex);
        MixedIndexType index = (MixedIndexType) indexChangeVertex.asIndexType();

        JanusGraphVertexProperty indexedNameProperty = (JanusGraphVertexProperty) vertex2.property(namePropKeyStr);
        PropertyKey namePropertyKey = indexedNameProperty.propertyKey();
        JanusGraphVertexProperty indexedAgeProperty = (JanusGraphVertexProperty) vertex2.property(agePropKeyStr);
        PropertyKey agePropertyKey = indexedAgeProperty.propertyKey();

        tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).drop().iterate();
        newTx();

        JanusGraphElement element = new CacheVertex((StandardJanusGraphTx) tx, vertex2.id(), ElementLifeCycle.New);

        IndexUpdate<String, IndexEntry> nameUpdate = IndexRecordUtil.getMixedIndexUpdate(
            element,
            namePropertyKey,
            "vertex2",
            index,
            IndexMutationType.ADD
        );
        IndexUpdate<String, IndexEntry> ageUpdate = IndexRecordUtil.getMixedIndexUpdate(
            element,
            agePropertyKey,
            123,
            index,
            IndexMutationType.ADD
        );

        BackendTransaction transaction = ((StandardJanusGraphTx) tx).getTxHandle();
        IndexTransaction indexTransaction = transaction.getIndexTransaction(index.getBackingIndexName());

        // Adds index entry of the non-existing vertex to the index. I.e. this line corrupts index.
        // This is a possible situation of a stale index being introduced.
        indexTransaction.add(index.getStoreName(), nameUpdate.getKey(), nameUpdate.getEntry(), true);
        indexTransaction.add(index.getStoreName(), ageUpdate.getKey(), ageUpdate.getEntry(), true);
        newTx();

        assertFalse(tx.traversal().V(vertex2.id()).hasNext());
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").hasNext());
        assertTrue(tx.traversal().V().has(agePropKeyStr, 123).hasNext());
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).hasNext());

        // Check that if we try to remove non-existent vertex we receive an exception
        assertThrows(Exception.class, () -> tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).drop().next());

        newTx();
        assertFalse(tx.traversal().V(vertex2.id()).hasNext());
        // Check that even when we tried to remove vertex - it wasn't removed.
        // Thus, we got a stale index which won't be fixed by itself.
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").hasNext());
        assertTrue(tx.traversal().V().has(agePropKeyStr, 123).hasNext());
        assertTrue(tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).hasNext());

        if(useMixedIndexMethod){
            StaleIndexRecordUtil.forceRemoveElementFromMixedIndex(
                element.id(),
                Collections.singletonMap(namePropertyKey.name(), "vertex2"),
                graph,
                indexName
            );
        } else {
            StaleIndexRecordUtil.forceRemoveVertexFromGraphIndex(
                (Long) element.id(),
                Collections.singletonMap(namePropertyKey.name(), "vertex2"),
                graph,
                indexName
            );
        }

        newTx();

        assertFalse(tx.traversal().V(vertex2.id()).hasNext());
        assertFalse(tx.traversal().V().has(namePropKeyStr, "vertex2").hasNext());
        assertFalse(tx.traversal().V().has(namePropKeyStr, "vertex2").has(agePropKeyStr, 123).hasNext());
        // Check that the age record wasn't removed
        assertTrue(tx.traversal().V().has(agePropKeyStr, 123).hasNext());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRemoveStaleMixedIndexEntries(boolean multipleFields) throws InterruptedException, ExecutionException {
        final Object[] settings = new Object[]{option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ofMillis(0),
                option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
                option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250)
        };
        clopen(settings);

        PropertyKey name = mgmt.makePropertyKey("name").dataType(String.class).make();
        PropertyKey time = mgmt.makePropertyKey("time").dataType(Integer.class).make();
        PropertyKey scores = mgmt.makePropertyKey("scores").dataType(Integer.class).cardinality(Cardinality.LIST)
            .make();
        JanusGraphManagement.IndexBuilder indexBuilder = mgmt.buildIndex("theIndex", Vertex.class)
            .addKey(name, getStringMapping());
        if (multipleFields) {
            indexBuilder.addKey(time);
            //The documents are enumerated by an exists query on each field, also on one of a key of several values
            if (indexFeatures.supportsCardinality(Cardinality.LIST)) {
                indexBuilder.addKey(scores);
            }
        }
        indexBuilder.buildMixedIndex(INDEX);
        finishSchema();

        tx.addVertex("name", "stale", "time", 1, "scores", 1);
        tx.addVertex("name", "alive", "time", 2, "scores", 2);
        newTx();

        //Disable the index and delete a vertex while the index does not receive updates -> stale document
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.DISABLE_INDEX).get();
        finishSchema();
        tx.query().has("name", Cmp.EQUAL, "stale").vertices().iterator().next().remove();
        newTx();

        //Re-activate the index without reindexing
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REGISTER_INDEX).get();
        mgmt.commit();
        tx.commit();
        assertTrue(ManagementSystem.awaitGraphIndexStatus(graph, "theIndex").status(SchemaStatus.REGISTERED)
                .call().getSucceeded());
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.ENABLE_INDEX).get();
        finishSchema();

        //The stale document surfaces as a ghost vertex
        clopen(settings);
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, "stale"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "theIndex");
        newTx();

        //Remove the stale documents. A document indexed under several fields must be counted and removed once.
        finishSchema();
        ScanMetrics metrics = mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REMOVE_STALE_ENTRIES).get();
        finishSchema();
        assertEquals(1, metrics.getCustom(StaleIndexEntryRemoveJob.REMOVED_RECORDS_COUNT));

        //A second run must find nothing to remove: the stale document is physically gone
        ScanMetrics secondRun = mgmt.updateIndex(mgmt.getGraphIndex("theIndex"), SchemaAction.REMOVE_STALE_ENTRIES).get();
        finishSchema();
        assertEquals(0, secondRun.getCustom(StaleIndexEntryRemoveJob.REMOVED_RECORDS_COUNT));

        clopen(settings);
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, "stale"),
                ElementCategory.VERTEX, 0, new boolean[]{true, true}, "theIndex");
        evaluateQuery(tx.query().has("name", Cmp.EQUAL, "alive"),
                ElementCategory.VERTEX, 1, new boolean[]{true, true}, "theIndex");
        if (multipleFields) {
            evaluateQuery(tx.query().has("time", 2),
                    ElementCategory.VERTEX, 1, new boolean[]{true, true}, "theIndex");
        }
    }

    @Test
    public void testRemoveStaleEntriesMixedIndexActionApplicability() {
        clopen();
        mgmt.makePropertyKey("name").dataType(String.class).make();
        finishSchema();

        //A mixed index whose fields are all still INSTALLED must be rejected immediately instead of
        //failing asynchronously inside the background cleanup job
        PropertyKey name = mgmt.getPropertyKey("name");
        final JanusGraphIndex installedIndex = mgmt.buildIndex("theIndex", Vertex.class)
            .addKey(name, getStringMapping()).buildMixedIndex(INDEX);
        assertEquals(SchemaStatus.INSTALLED, installedIndex.getIndexStatus(name));
        assertThrows(IllegalArgumentException.class, () -> mgmt.updateIndex(installedIndex, SchemaAction.REMOVE_STALE_ENTRIES));
        mgmt.rollback();
        mgmt = graph.openManagement();
    }

    @Test
    public void testForceRemoveElementFromMixedIndexShouldFailOnCompositeIndex() {
        clopen();
        String namePropKeyStr = "name";
        String indexName = "mixed";
        PropertyKey nameProp = mgmt.makePropertyKey(namePropKeyStr).dataType(String.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex(indexName, Vertex.class).addKey(nameProp).buildCompositeIndex();
        finishSchema();

        assertThrows(IllegalArgumentException.class, () ->
            StaleIndexRecordUtil.forceRemoveElementFromMixedIndex(
                123L,
                graph,
                indexName
            )
        );
    }

    @Test
    public void testForceRemoveElementFromMixedIndexShouldFailOnWrongPropertiesUsed() throws BackendException {
        clopen();
        String fooPropKeyStr = "foo";
        String barPropKeyStr = "bar";
        String foobarPropKeyStr = "foobar";
        String indexName = "mixed";
        PropertyKey fooProp = mgmt.makePropertyKey(fooPropKeyStr).dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey barProp = mgmt.makePropertyKey(barPropKeyStr).dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        mgmt.makePropertyKey(foobarPropKeyStr).dataType(Integer.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex(indexName, Vertex.class).addKey(fooProp).addKey(barProp).buildMixedIndex(INDEX);
        finishSchema();

        // Tests force mixed index record removal works for indexed property
        StaleIndexRecordUtil.forceRemoveElementFromMixedIndex(
            123L,
            Collections.singletonMap(fooPropKeyStr, 123),
            graph,
            indexName
        );

        // Tests force mixed index record removal fails for non-indexed property
        assertThrows(IllegalArgumentException.class, () ->
            StaleIndexRecordUtil.forceRemoveElementFromMixedIndex(
                123L,
                Collections.singletonMap(foobarPropKeyStr, 123),
                graph,
                indexName
            )
        );

        // Tests force mixed index record removal works for indexed property
        StaleIndexRecordUtil.forceRemoveElementFromMixedIndex(
            123L,
            Collections.singletonMap(barPropKeyStr, 123),
            graph,
            indexName
        );
    }

    private GraphTraversal<Vertex, Vertex> getV(String propertyName, Object value, String vertexLabel){
        GraphTraversal<Vertex, Vertex> traversal = tx.traversal().V();
        if(vertexLabel != null){
            traversal = traversal.hasLabel(vertexLabel);
        }
        return traversal.has(propertyName, value);
    }

    @Test
    public void testDisableAndDiscardManuallyAndDropEnabledIndex() throws Exception {
        clopen(option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ZERO,
            option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
            option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250),
            option(FORCE_INDEX_USAGE), true
        );

        String indexName = "mixed";
        String propertyName = "prop";

        makeKey(propertyName, String.class);
        finishSchema();

        //Never create new indexes while a transaction is active
        graph.getOpenTransactions().forEach(JanusGraphTransaction::rollback);
        mgmt = graph.openManagement();

        registerIndex(indexName, Vertex.class, propertyName);
        enableIndex(indexName);
        disableIndex(indexName);
        markIndexDiscarded(indexName);
        dropIndex(indexName);

        // try to register index again to ensure that it was properly deleted
        registerIndex(indexName, Vertex.class, propertyName);
        enableIndex(indexName);
    }

    @Test
    public void testDiscardManuallyAndDropRegisteredIndex() throws Exception {
        clopen(option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ZERO,
            option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
            option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250),
            option(FORCE_INDEX_USAGE), true
        );

        String indexName = "mixed";
        String propertyName = "prop";

        makeKey(propertyName, String.class);
        finishSchema();

        //Never create new indexes while a transaction is active
        graph.getOpenTransactions().forEach(JanusGraphTransaction::rollback);
        mgmt = graph.openManagement();

        registerIndex(indexName, Vertex.class, propertyName);
        markIndexDiscarded(indexName);
        dropIndex(indexName);

        // try to register index again to ensure that it was properly deleted
        registerIndex(indexName, Vertex.class, propertyName);
        enableIndex(indexName);
    }

    @Test
    public void testDiscardAndDropRegisteredIndex() throws ExecutionException, InterruptedException {
        clopen(option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ZERO,
            option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
            option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250),
            option(FORCE_INDEX_USAGE), true
        );

        String indexName = "mixed";
        String propertyName = "prop";

        makeKey(propertyName, String.class);
        finishSchema();

        //Never create new indexes while a transaction is active
        graph.getOpenTransactions().forEach(JanusGraphTransaction::rollback);
        mgmt = graph.openManagement();

        registerIndex(indexName, Vertex.class, propertyName);
        discardIndex(indexName);
        dropIndex(indexName);

        // try to register index again to ensure that it was properly deleted
        registerIndex(indexName, Vertex.class, propertyName);
        enableIndex(indexName);
    }

    @Test
    public void testReenableDisabledIndex() throws ExecutionException, InterruptedException {
        clopen(option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ZERO,
            option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
            option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250),
            option(FORCE_INDEX_USAGE), true
        );

        String indexName = "mixed";
        String propertyName = "prop";
        String propertyValue = "value";

        makeKey(propertyName, String.class);
        finishSchema();

        //Never create new indexes while a transaction is active
        graph.getOpenTransactions().forEach(JanusGraphTransaction::rollback);
        mgmt = graph.openManagement();

        registerIndex(indexName, Vertex.class, propertyName);
        enableIndex(indexName);

        graph.addVertex(propertyName, propertyValue);
        graph.tx().commit();

        disableIndex(indexName);

        graph.addVertex(propertyName, propertyValue);
        graph.tx().commit();

        enableIndex(indexName);

        // verify that vertices are not picked up by the index when they are inserted while the index was disabled
        assertEquals(1, graph.traversal().V().has(propertyName, Text.textContains(propertyValue)).count().next());

        graph.addVertex(propertyName, propertyValue);
        graph.tx().commit();

        // verify that the index picks up vertices after re-enabling
        assertEquals(2, graph.traversal().V().has(propertyName, Text.textContains(propertyValue)).count().next());
    }

    @Test
    public void testCreateMixedIndexThatPreviouslyExisted() throws ExecutionException, InterruptedException {
        clopen(option(LOG_SEND_DELAY, MANAGEMENT_LOG), Duration.ZERO,
            option(KCVSLog.LOG_READ_LAG_TIME, MANAGEMENT_LOG), Duration.ofMillis(50),
            option(LOG_READ_INTERVAL, MANAGEMENT_LOG), Duration.ofMillis(250),
            option(FORCE_INDEX_USAGE), true
        );

        String indexName = "mixed";
        String propertyName = "prop";
        String propertyValue = "value";

        makeKey(propertyName, String.class);
        finishSchema();

        //Never create new indexes while a transaction is active
        graph.getOpenTransactions().forEach(JanusGraphTransaction::rollback);
        mgmt = graph.openManagement();

        registerIndex(indexName, Vertex.class, propertyName);
        enableIndex(indexName);

        // verify that no vertex is found initially
        assertFalse(graph.traversal().V().has(propertyName, Text.textContains(propertyValue)).hasNext());

        graph.addVertex(propertyName, propertyValue);
        graph.tx().commit();

        disableIndex(indexName);
        discardIndex(indexName);
        dropIndex(indexName);
        registerIndex(indexName, Vertex.class, propertyName);
        enableIndex(indexName);

        // verify that old vertex is not found anymore
        assertFalse(graph.traversal().V().has(propertyName, Text.textContains(propertyValue)).hasNext());

        // verify that index gets updated for new vertices
        graph.addVertex(propertyName, propertyValue);
        graph.tx().commit();
        assertTrue(graph.traversal().V().has(propertyName, Text.textContains(propertyValue)).hasNext());
    }

    protected void registerIndex(String indexName, Class<? extends Element> type, String... propertyNames) throws InterruptedException {
        JanusGraphManagement.IndexBuilder builder = mgmt.buildIndex(indexName, type);
        for (String prop : propertyNames) {
            builder.addKey(mgmt.getPropertyKey(prop));
        }
        builder.buildMixedIndex(INDEX);
        mgmt.commit();
        assertTrue(ManagementSystem
            .awaitGraphIndexStatus(graph, indexName)
            .status(SchemaStatus.REGISTERED)
            .call()
            .getSucceeded()
        );
        mgmt = graph.openManagement();
    }

    @Test
    public void testStaleEdgesAreSkippedFromMixedIndex() {
        clopen();
        String namePropKeyStr = "name";
        String edgeKeyStr = "testEdge";
        String indexName = "mixed";
        PropertyKey nameProp = mgmt.makePropertyKey(namePropKeyStr).dataType(String.class).cardinality(Cardinality.SINGLE).make();
        mgmt.makeEdgeLabel(edgeKeyStr).multiplicity(Multiplicity.MULTI).make();
        mgmt.buildIndex(indexName, Edge.class).addKey(nameProp, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();
        String nameValue = "NameTestValue";

        Vertex vertex1 = tx.traversal().addV().next();
        Vertex vertex2 = tx.traversal().addV().next();

        tx.traversal()
            .addE("testEdge").from(vertex1).to(vertex2).property(namePropKeyStr, nameValue)
            .iterate();
        newTx();

        Edge edge = tx.traversal().E().has(namePropKeyStr, nameValue).next();
        Object edgeId = edge.id();
        edge.remove();
        newTx();
        graph.tx().rollback();

        ManagementSystem managementSystem = (ManagementSystem) graph.openManagement();
        JanusGraphIndex janusGraphIndex = managementSystem.getGraphIndex(indexName);
        JanusGraphSchemaVertex indexChangeVertex = managementSystem.getSchemaVertex(janusGraphIndex);
        MixedIndexType index = (MixedIndexType) indexChangeVertex.asIndexType();

        BackendTransaction transaction = ((StandardJanusGraphTx) tx).getTxHandle();
        IndexTransaction indexTransaction = transaction.getIndexTransaction(index.getBackingIndexName());

        String elementIndexId = IndexRecordUtil.element2String(edgeId);
        String nameIndexField = IndexRecordUtil.key2Field(index, managementSystem.getPropertyKey(namePropKeyStr));

        assertEquals(0, graph.indexQuery(indexName, nameIndexField+":"+nameValue).edgeTotals());

        // Adds index entry of the non-existing vertex to the index. I.e. this line corrupts index.
        // This is a possible situation of a stale index being introduced.
        indexTransaction.add(index.getStoreName(), elementIndexId, nameIndexField, nameValue, true);
        newTx();
        graph.tx().rollback();

        // Add another edge, so that a new index record is applied after a stale index record
        tx.traversal()
            .addE("testEdge").from(tx.traversal().V(vertex1).next()).to(tx.traversal().V(vertex2).next())
            .property(namePropKeyStr, nameValue)
            .iterate();
        newTx();
        graph.tx().rollback();

        assertFalse(tx.traversal().E(edgeId).hasNext());
        // Check that direct mixed query returns a stale edge as well as a new edge
        assertEquals(2, graph.indexQuery(indexName, nameIndexField+":"+nameValue).edgeTotals());
        // Check that Gremlin query doesn't return a stale edge and doesn't skip edges after a stale one
        assertEquals(1, tx.traversal().E().has(namePropKeyStr, nameValue).toList().size());
        // Nor does a query whose limit the stale edge alone fills in the index: it reads on past it
        assertEquals(1, tx.traversal().E().has(namePropKeyStr, nameValue).limit(1).toList().size());
    }

    //The index still holds the edges which the transaction removed, and a query leaves them out of what the index
    //returns: one with a limit reads on past them, and a direct index query neither fails on them nor returns them
    @Test
    public void testLimitedQueriesOfEdgesReadPastTheEdgesWhichTheTransactionRemoved() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey weight = makeKey("weight", Long.class);
        mgmt.makeEdgeLabel("road").multiplicity(Multiplicity.MULTI).make();
        mgmt.buildIndex("edges", Edge.class).addKey(kind, getStringMapping()).addKey(weight).buildMixedIndex(INDEX);
        finishSchema();
        //The edges which the transaction removes have the lowest weights, which an index sorting by weight returns
        //first. They are also committed first, so an index which returns its hits in the order it got them, as one
        //which ranks them all alike may, returns them first without an order too. The assertions hold either way
        Vertex from = tx.addVertex();
        Vertex to = tx.addVertex();
        for (long w = 1; w <= 15; w++) {
            from.addEdge("road", to, "kind", "paved", "weight", w);
        }
        newTx();
        from = tx.traversal().V(from).next();
        to = tx.traversal().V(to).next();
        for (long w = 16; w <= 30; w++) {
            from.addEdge("road", to, "kind", "paved", "weight", w);
        }
        newTx();
        tx.traversal().E().has("weight", P.lte(12L)).toList().forEach(Edge::remove);

        assertEquals(Arrays.asList(13L, 14L, 15L, 16L, 17L, 18L, 19L, 20L, 21L, 22L),
            tx.traversal().E().has("kind", "paved").order().by("weight", asc).limit(10).values("weight").toList());
        assertEquals(Arrays.asList(13L, 14L, 15L, 16L, 17L, 18L, 19L, 20L, 21L, 22L),
            ImmutableList.copyOf(tx.query().has("kind", "paved").orderBy("weight", asc).limit(10).edges()).stream()
                .map(edge -> edge.<Long>value("weight")).collect(Collectors.toList()));
        final List<Edge> anyTen = tx.traversal().E().has("kind", "paved").limit(10).toList();
        assertEquals(10, anyTen.stream().distinct().count());
        for (final Edge edge : anyTen) {
            assertTrue(edge.<Long>value("weight") > 12);
        }
        final List<Long> found = tx.indexQuery("edges", "e.kind:\"paved\"").edgeStream()
            .map(result -> result.getElement().<Long>value("weight")).collect(Collectors.toList());
        assertEquals(18, found.size());
        for (final long w : found) {
            assertTrue(w > 12);
        }
    }

    //As above, for the vertex properties which a property index holds by their meta-properties
    @Test
    public void testLimitedQueriesOfPropertiesReadPastThePropertiesWhichTheTransactionRemoved() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey weight = makeKey("weight", Long.class);
        mgmt.makePropertyKey("tag").dataType(String.class).cardinality(Cardinality.LIST).make();
        mgmt.buildIndex("psearch", JanusGraphVertexProperty.class).addKey(kind, getStringMapping()).addKey(weight)
            .buildMixedIndex(INDEX);
        finishSchema();
        Vertex vertex = tx.addVertex();
        for (long w = 1; w <= 15; w++) {
            vertex.property(VertexProperty.Cardinality.list, "tag", "t" + w, "kind", "paved", "weight", w);
        }
        newTx();
        vertex = tx.traversal().V(vertex).next();
        for (long w = 16; w <= 30; w++) {
            vertex.property(VertexProperty.Cardinality.list, "tag", "t" + w, "kind", "paved", "weight", w);
        }
        newTx();
        tx.traversal().V(vertex).properties("tag").has("weight", P.lte(12L)).toList()
            .forEach(property -> property.remove());

        assertEquals(Arrays.asList(13L, 14L, 15L, 16L, 17L, 18L, 19L, 20L, 21L, 22L),
            ImmutableList.copyOf(tx.query().has("kind", "paved").orderBy("weight", asc).limit(10).properties()).stream()
                .map(property -> property.<Long>value("weight")).collect(Collectors.toList()));
        final List<JanusGraphVertexProperty> anyTen =
            ImmutableList.copyOf(tx.query().has("kind", "paved").limit(10).properties());
        assertEquals(10, anyTen.stream().distinct().count());
        for (final JanusGraphVertexProperty property : anyTen) {
            assertTrue(property.<Long>value("weight") > 12);
        }
        final List<Long> found = tx.indexQuery("psearch", "p.kind:\"paved\"").propertyStream()
            .map(result -> result.getElement().<Long>value("weight")).collect(Collectors.toList());
        assertEquals(18, found.size());
        for (final long w : found) {
            assertTrue(w > 12);
        }
    }

    /**
     * An ordered query which a mixed index answers without sorting it, as the index doesn't hold the order key, leaves
     * out the vertices which the transaction removed, which the index still returns, before JanusGraph sorts them, as
     * the order values of a removed vertex can't be read; the edges which it removed, whose ids turn into no element,
     * are left out as well
     */
    @Test
    public void testQueriesSortedInMemorySkipTheElementsWhichTheTransactionRemoved() {
        final PropertyKey kind = makeKey("kind", String.class);
        makeKey("name", String.class);
        mgmt.makeEdgeLabel("road").multiplicity(Multiplicity.MULTI).make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).buildMixedIndex(INDEX);
        mgmt.buildIndex("edges", Edge.class).addKey(kind, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();
        final Vertex from = tx.addVertex("kind", "q");
        for (final String name : Arrays.asList("a", "b", "c", "d")) {
            from.addEdge("road", tx.addVertex("kind", "p", "name", name), "kind", "p", "name", name);
        }
        newTx();
        final GraphTraversalSource g = tx.traversal();
        //The vertex named b, and with it its edge, and the edge named c
        g.V().has("kind", "p").has("name", "b").drop().iterate();
        g.E().has("kind", "p").has("name", "c").drop().iterate();
        assertEquals(Arrays.asList("a", "c", "d"), g.V().has("kind", "p").order().by("name").values("name").toList());
        assertEquals(Arrays.asList("d", "c"),
            g.V().has("kind", "p").order().by("name", desc).limit(2).values("name").toList());
        final List<Object> vertexNames = new ArrayList<>();
        tx.query().has("kind", "p").orderBy("name", asc).vertices().forEach(v -> vertexNames.add(v.value("name")));
        assertEquals(Arrays.asList("a", "c", "d"), vertexNames);
        assertEquals(Arrays.asList("a", "d"), g.E().has("kind", "p").order().by("name").values("name").toList());
        assertEquals(Collections.singletonList("d"),
            g.E().has("kind", "p").order().by("name", desc).limit(1).values("name").toList());
        final List<Object> edgeNames = new ArrayList<>();
        tx.query().has("kind", "p").orderBy("name", asc).edges().forEach(e -> edgeNames.add(e.value("name")));
        assertEquals(Arrays.asList("a", "d"), edgeNames);
        assertEquals(Arrays.asList("a", "d"),
            g.V(from).local(__.outE("road").order().by("name")).values("name").toList());
        tx.rollback();
    }

    //A query which removes the edges it reads, as it reads them, gets each of its edges once: a read under a larger
    //limit skips what the index returned before, rather than as many edges as were returned, which are removed by then
    @Test
    public void testLimitedQueriesOfEdgesWhichTheTransactionRemovesAsItReadsThem() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey weight = makeKey("weight", Long.class);
        mgmt.makeEdgeLabel("road").multiplicity(Multiplicity.MULTI).make();
        mgmt.buildIndex("edges", Edge.class).addKey(kind, getStringMapping()).addKey(weight).buildMixedIndex(INDEX);
        finishSchema();
        Vertex from = tx.addVertex();
        Vertex to = tx.addVertex();
        for (long w = 1; w <= 15; w++) {
            from.addEdge("road", to, "kind", "paved", "weight", w);
        }
        newTx();
        from = tx.traversal().V(from).next();
        to = tx.traversal().V(to).next();
        for (long w = 16; w <= 30; w++) {
            from.addEdge("road", to, "kind", "paved", "weight", w);
        }
        newTx();

        //Only the edges of weight 9 to 15 are left, which the query reads before it reads on and finds no more
        tx.traversal().E().has("weight", P.lte(8L)).toList().forEach(Edge::remove);
        tx.traversal().E().has("weight", P.gte(16L)).toList().forEach(Edge::remove);
        final AtomicInteger read = new AtomicInteger();
        for (final Edge edge : tx.query().has("kind", "paved").limit(10).edges()) {
            edge.remove();
            read.incrementAndGet();
        }
        assertEquals(7, read.get());
        assertFalse(tx.traversal().E().has("kind", "paved").hasNext());
        tx.rollback();
        newTx();

        tx.traversal().E().has("weight", P.lte(8L)).toList().forEach(Edge::remove);
        tx.traversal().E().has("weight", P.gte(16L)).toList().forEach(Edge::remove);
        tx.traversal().E().has("kind", "paved").limit(10).drop().iterate();
        assertFalse(tx.traversal().E().has("kind", "paved").hasNext());
        tx.rollback();
        newTx();

        //The first ten by weight of those left are those of weight 9 to 18, of which 16 to 18 come after a read on
        tx.traversal().E().has("weight", P.lte(8L)).toList().forEach(Edge::remove);
        tx.traversal().E().has("kind", "paved").order().by("weight", asc).limit(10).drop().iterate();
        assertEquals(Arrays.asList(19L, 20L, 21L, 22L, 23L, 24L, 25L, 26L, 27L, 28L, 29L, 30L),
            tx.traversal().E().has("kind", "paved").order().by("weight", asc).values("weight").toList());
    }

    @Test
    public void testMixedIndexAggregatedCountReturnsCorrectResult() {
        clopen();
        String namePropKeyStr = "name";
        String indexName = "mixed";
        PropertyKey nameProp = mgmt.makePropertyKey(namePropKeyStr).dataType(String.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex(indexName, Vertex.class).addKey(nameProp, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();
        String nameValue = "NameTestValue";
        int addedVerticesAmount = 10;

        for(int i=0; i<addedVerticesAmount; i++){
            tx.traversal().addV().property(namePropKeyStr, nameValue).iterate();
        }

        tx.commit();

        long countWithoutOptimization = graph.traversal().withoutStrategies(JanusGraphMixedIndexCountStrategy.class)
            .V().has(namePropKeyStr, nameValue).count().next();

        assertEquals(addedVerticesAmount, countWithoutOptimization);

        long countWithOptimization = graph.traversal().V().has(namePropKeyStr, nameValue).count().next();

        assertEquals(addedVerticesAmount, countWithOptimization);

        for(int i=0; i<addedVerticesAmount; i++){
            assertEquals(
                i,
                graph.traversal().V().has(namePropKeyStr, nameValue).limit(i).count().next()
            );
        }

        for(Long limit : Arrays.asList(
            (long)addedVerticesAmount,
            (long) (addedVerticesAmount+1),
            (long) (addedVerticesAmount+2),
            (long) (addedVerticesAmount*2),
            Long.MAX_VALUE,
            -1L)){
            assertEquals(
                addedVerticesAmount,
                graph.traversal().V().has(namePropKeyStr, nameValue).limit(limit).count().next()
            );
        }
    }

    /**
     * The aggregations which a mixed index answers are those TinkerPop computes from the values the matching elements
     * hold, with no result when there is no value. A traversal aggregates in memory what the index can't answer alike:
     * a minimum, maximum, sum or mean after a limit or an offset, as the index aggregates every match, the changes of
     * its transaction to the keys it reads, which the index doesn't hold, and a key the index doesn't hold the values of
     * yet
     */
    @Test
    public void testMixedIndexAggregationsOfTheValuesThereAre() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey height = makeKey("height", Integer.class);
        final PropertyKey weight = makeKey("weight", Double.class);
        final PropertyKey big = makeKey("big", Long.class);
        makeKey("length", Integer.class);
        final PropertyKey scores = mgmt.makePropertyKey("scores").dataType(Integer.class).cardinality(Cardinality.LIST).make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).addKey(height).addKey(weight).addKey(big)
            .addKey(scores).buildMixedIndex(INDEX);
        final PropertyKey code = makeKey("code", Integer.class);
        mgmt.buildIndex("codes", Vertex.class).addKey(code).buildCompositeIndex();
        finishSchema();

        final JanusGraphVertex first = tx.addVertex("name", "some", "height", 170, "weight", -10.5, "code", 1, "length", 30);
        first.property("scores", 3);
        first.property("scores", -7);
        tx.addVertex("name", "some", "height", 190, "scores", 10);
        tx.addVertex("name", "some");
        tx.addVertex("name", "none");
        // each vertex without the value before the one with it, which holds the value an index may sort a missing one as
        tx.addVertex("name", "greatest");
        tx.addVertex("name", "least");
        tx.commit();
        newTx();
        tx.addVertex("name", "greatest", "big", Long.MAX_VALUE);
        tx.addVertex("name", "least", "big", Long.MIN_VALUE);
        tx.commit();

        newTx();
        assertAggregations("some", "height", 170, 190, 360, 180.0);
        assertAggregations("some", "weight", -10.5, -10.5, -10.5, -10.5);
        assertAggregations("some", "scores", -7, 10, 6, 2.0);
        assertAggregations("none", "height", null, null, null, null);
        assertAggregations("nobody", "height", null, null, null, null);
        assertAggregation(Long.MAX_VALUE, true, g -> g.V().has("name", "greatest").values("big").min());
        assertAggregation(Long.MIN_VALUE, true, g -> g.V().has("name", "least").values("big").max());

        // the index aggregates every match: a count stops at the limit of the traversal and leaves out the offset of
        // a range, while the other aggregations aggregate in memory after a limit or an offset
        assertAggregation(2, true, g -> g.V().has("name", "some").limit(2).count());
        assertAggregation(2, true, g -> g.V().has("name", "some").range(1, 3).count());
        assertAggregation(0, true, g -> g.V().has("name", "some").range(5, 10).count());
        assertAggregation(170, false, g -> g.V().has("name", "some").order().by("height", asc).limit(1).values("height").sum());
        assertAggregation(190, false, g -> g.V().has("name", "some").order().by("height", asc).range(1, 2).values("height").min());

        // the index doesn't hold the changes of the transaction, which the traversal sees, to a key of the condition
        tx.addVertex("name", "some", "height", 200);
        assertAggregation(4, false, g -> g.V().has("name", "some").count());
        assertAggregation(200, false, g -> g.V().has("name", "some").values("height").max());
        tx.rollback();
        // or to the aggregated key; a change which can't change the result leaves it to the index
        newTx();
        tx.addVertex("length", 5);
        assertAggregation(3, true, g -> g.V().has("name", "some").count());
        assertAggregation(190, true, g -> g.V().has("name", "some").values("height").max());
        tx.addVertex("height", 300);
        assertAggregation(3, true, g -> g.V().has("name", "some").count());
        assertAggregation(190, false, g -> g.V().has("name", "some").values("height").max());
        tx.rollback();
        // a vertex removed in the transaction takes its properties with it
        newTx();
        tx.traversal().V().has("name", "some").has("height", 170).drop().iterate();
        assertAggregation(2, false, g -> g.V().has("name", "some").count());
        assertAggregation(190, false, g -> g.V().has("name", "some").values("height").max());
        tx.rollback();

        // nor the values of the elements it indexed before a key was added to it, until the key is enabled
        newTx();
        mgmt.addIndexKey(mgmt.getGraphIndex("mixed"), mgmt.getPropertyKey("length"));
        finishSchema();
        assertAggregation(30, false, g -> g.V().has("name", "some").values("length").max());

        // a key which doesn't exist leaves no mixed index query to aggregate on, and neither does a composite index
        assertFalse(tx.traversal().V().has("nokey", 1).values("height").max().hasNext());
        assertEquals(170, tx.traversal().V().has("code", 1).values("height").max().next());
        assertFalse(tx.traversal().V().has("code", 1).values("height").max().profile().next().getMetrics().stream()
            .anyMatch(metrics -> metrics.getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName())));

        // a count covers every match, where query.hard-max-limit only caps the index queries which fetch them
        clopen(option(HARD_MAX_LIMIT), 1);
        assertAggregation(3, true, g -> g.V().has("name", "some").count());
    }

    private void assertAggregations(String name, String key, Number min, Number max, Number sum, Number mean) {
        assertAggregation(min, true, g -> g.V().has("name", name).values(key).min());
        assertAggregation(max, true, g -> g.V().has("name", name).values(key).max());
        assertAggregation(sum, true, g -> g.V().has("name", name).values(key).sum());
        assertAggregation(mean, true, g -> g.V().has("name", name).values(key).mean());
    }

    // The result of the traversal, by the index when byIndex, and in memory, is the expected value, or none for null
    private void assertAggregation(Number expected, boolean byIndex, Function<GraphTraversalSource, GraphTraversal<Vertex, ?>> aggregation) {
        assertEquals(byIndex, aggregation.apply(tx.traversal()).profile().next().getMetrics().stream()
            .anyMatch(metrics -> metrics.getName().contains(JanusGraphMixedIndexAggStep.class.getSimpleName())));
        final List<?> optimized = aggregation.apply(tx.traversal()).toList();
        final List<?> inMemory = aggregation.apply(tx.traversal()
            .withoutStrategies(JanusGraphMixedIndexAggStrategy.class, JanusGraphMixedIndexCountStrategy.class)).toList();
        for (final List<?> result : Arrays.asList(inMemory, optimized)) {
            if (expected == null) {
                assertEquals(Collections.emptyList(), result);
            } else {
                assertEquals(1, result.size(), result.toString());
                if (expected instanceof Double) {
                    assertEquals(expected.doubleValue(), ((Number) result.get(0)).doubleValue(), 0.0001);
                } else {
                    // whole numbers exactly, as doubles can't tell those beyond 2^53 apart
                    assertEquals(expected.longValue(), ((Number) result.get(0)).longValue());
                }
            }
        }
    }

    /**
     * A mixed index orders the elements without the key last, whichever the direction, as JanusGraph does when it
     * orders them in memory, for a query which keeps them; a traversal's order().by(key) leaves them out
     */
    @Test
    public void testMixedIndexOrdersElementsWithoutTheKeyLast() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey height = makeKey("height", Integer.class);
        final PropertyKey weight = makeKey("weight", Double.class);
        final PropertyKey tag = makeKey("tag", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).addKey(height).addKey(weight)
            .addKey(tag, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final Object low = tx.addVertex("name", "x", "height", -10, "weight", -10.5, "tag", "a").id();
        final Object middle = tx.addVertex("name", "x", "height", 5, "weight", 5.5, "tag", "b").id();
        final Object without = tx.addVertex("name", "x").id();
        final Object high = tx.addVertex("name", "x", "height", 30, "weight", 30.5, "tag", "c").id();
        tx.commit();

        newTx();
        for (final String key : Arrays.asList("height", "weight", "tag")) {
            assertEquals(Arrays.asList(low, middle, high, without),
                ids(tx.query().has("name", "x").orderBy(key, asc).vertices()), key);
            assertEquals(Arrays.asList(high, middle, low, without),
                ids(tx.query().has("name", "x").orderBy(key, desc).vertices()), key);
            assertEquals(Arrays.asList(low, middle),
                ids(tx.query().has("name", "x").orderBy(key, asc).limit(2).vertices()), key);
            assertEquals(Arrays.asList(high, middle),
                ids(tx.query().has("name", "x").orderBy(key, desc).limit(2).vertices()), key);
            assertEquals(Arrays.asList(low, middle, high),
                tx.traversal().V().has("name", "x").order().by(key, asc).id().toList(), key);
            assertEquals(Arrays.asList(high, middle, low),
                tx.traversal().V().has("name", "x").order().by(key, desc).id().toList(), key);
        }
    }

    // A boolean sorts as an int in Lucene, and the elements without it come last in either direction as well
    @Test
    public void testMixedIndexOrdersElementsWithoutABooleanKeyLast() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey active = makeKey("active", Boolean.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).addKey(active).buildMixedIndex(INDEX);
        finishSchema();

        final Object off = tx.addVertex("name", "x", "active", false).id();
        final Object on = tx.addVertex("name", "x", "active", true).id();
        final Object without = tx.addVertex("name", "x").id();
        tx.commit();

        newTx();
        assertEquals(Arrays.asList(off, on, without),
            ids(tx.query().has("name", "x").orderBy("active", asc).vertices()));
        assertEquals(Arrays.asList(on, off, without),
            ids(tx.query().has("name", "x").orderBy("active", desc).vertices()));
        assertEquals(Arrays.asList(off), ids(tx.query().has("name", "x").orderBy("active", asc).limit(1).vertices()));
        assertEquals(Arrays.asList(on), ids(tx.query().has("name", "x").orderBy("active", desc).limit(1).vertices()));
        assertEquals(Arrays.asList(off, on),
            tx.traversal().V().has("name", "x").order().by("active", asc).id().toList());
        assertEquals(Arrays.asList(on, off),
            tx.traversal().V().has("name", "x").order().by("active", desc).id().toList());
    }

    private static List<Object> ids(Iterable<? extends JanusGraphElement> elements) {
        final List<Object> ids = new ArrayList<>();
        elements.forEach(element -> ids.add(element.id()));
        return ids;
    }

    /**
     * An order().by(key) which JanusGraph folds into its query leaves out the elements without a value of the key, as
     * TinkerPop leaves out an element for which a by() modulator has none: where a mixed index sorts the query, which
     * then skips them, where JanusGraph sorts it, among the elements a transaction added or changed, and where it
     * orders the edges of a vertex. The results are those of a TinkerGraph which holds the same elements.
     */
    @Test
    public void testOrderLeavesOutTheElementsWithoutAKeyItOrdersBy() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        final PropertyKey ckind = makeKey("ckind", String.class);
        final PropertyKey ekind = makeKey("ekind", String.class);
        final PropertyKey weight = makeKey("weight", Integer.class);
        final PropertyKey title = makeKey("title", String.class);
        makeKey("uid", Integer.class);
        makeKey("tag", String.class);
        mgmt.makeEdgeLabel("link").make();
        //A text predicate on the title, and an order by it, which a TEXTSTRING key takes
        final Parameter titleMapping = indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)
            ? Mapping.TEXTSTRING.asParameter() : getStringMapping();
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(name, getStringMapping())
            .addKey(age).addKey(title, titleMapping).buildMixedIndex(INDEX);
        mgmt.buildIndex("edges", Edge.class).addKey(ekind, getStringMapping()).addKey(weight).buildMixedIndex(INDEX);
        mgmt.buildIndex("byCkind", Vertex.class).addKey(ckind).buildCompositeIndex();
        finishSchema();

        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        //uid, kind, name and age, some without a name or an age, and a title with each name
        final Object[][] vertices = {{1, "p", "c", 5}, {2, "p", "a", 3}, {3, "p", null, 4}, {4, "p", "e", null},
            {5, "p", null, 1}, {6, "p", "b", 2}, {7, "q", "d", 7}, {8, "q", null, 6}};
        for (final Object[] vertex : vertices) {
            onBoth(reference, g -> {
                GraphTraversal<Vertex, Vertex> added = g.addV().property("uid", vertex[0]).property("kind", vertex[1])
                    .property("ckind", vertex[1]).property("tag", "t");
                if (vertex[2] != null) {
                    added = added.property("name", vertex[2]).property("title", "about " + vertex[2]);
                }
                return vertex[3] == null ? added : added.property("age", vertex[3]);
            });
        }
        //The edges of vertex 1 to the others, some without a weight
        final Integer[] weights = {3, null, 1, 2, null, 5};
        for (int i = 0; i < weights.length; i++) {
            final int to = i + 2;
            final int uid = i + 11;
            final Integer w = weights[i];
            onBoth(reference, g -> {
                final GraphTraversal<Vertex, Edge> added = g.V().has("uid", 1).addE("link")
                    .to(__.V().has("uid", to)).property("uid", uid).property("ekind", "e");
                return w == null ? added : added.property("weight", w);
            });
        }
        tx.commit();
        newTx();

        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> traversals = Arrays.asList(
            g -> g.V().has("kind", "p").order().by("name"),
            g -> g.V().has("kind", "p").order().by("name", desc),
            g -> g.V().has("kind", "p").order().by("name").limit(3),
            g -> g.V().has("kind", "p").order().by("name", desc).range(1, 3),
            g -> g.V().has("kind", "p").order().by("name").by("age"),
            g -> g.V().has("kind", "p").order().by("age", desc).by("name").limit(4),
            g -> g.V().has("kind", "p").order().by("age").order().by("name"),
            g -> g.V().has("kind", "p").order().by("name").count(),
            g -> g.V().has("kind", "p").has("age", P.gt(2)).order().by("age"),
            g -> g.V().has("kind", "p").has("age", P.within(1, 3, 4, 10)).order().by("age"),
            g -> g.V().has("kind", "p").or(__.has("age", P.lt(2)), __.has("age", P.gt(4))).order().by("age", desc),
            g -> g.V().or(__.has("kind", "q"), __.has("name", P.gt("b"))).order().by("name"),
            g -> g.V().has("kind", "p").has("age", (Object) null).order().by("age"),
            //A composite index, of which JanusGraph sorts the results, and a key which no index holds
            g -> g.V().has("ckind", "p").order().by("name").limit(3),
            g -> g.V().has("tag", "t").order().by("age", desc).limit(5),
            g -> g.E().has("ekind", "e").order().by("weight").limit(3),
            g -> g.E().has("ekind", "e").order().by("weight", desc),
            g -> g.V().has("uid", 1).local(__.outE("link").order().by("weight", desc).limit(3)),
            g -> g.V().has("uid", 1).local(__.outE("link").order().by("weight")));
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : traversals) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(tx.traversal())),
                traversal.apply(reference).toString());
        }
        //The mixed indexes skip the elements without the key, as a new transaction's profile shows
        tx.rollback();
        newTx();
        assertTrue(readsIndexWith(tx.traversal().V().has("kind", "p").order().by("name").limit(3), "name <> null"));
        assertTrue(readsIndexWith(tx.traversal().E().has("ekind", "e").order().by("weight"), "weight <> null"));
        //also next to another condition on the key, as an index may find that one in documents without the key: Solr
        //dropped the clause of a text predicate whose value its analyzer turns into no terms, where the other backends
        //find nothing
        final List<Vertex> titled = tx.traversal().V().has("kind", "p").has("title", Text.textContains("!!!"))
            .order().by("title").toList();
        assertTrue(titled.stream().allMatch(vertex -> vertex.property("title").isPresent()), titled.toString());
        assertTrue(readsIndexWith(tx.traversal().V().has("kind", "p").has("age", P.gt(2)).order().by("age"),
            "age <> null"));
        tx.rollback();

        //A transaction adds elements with and without the key, gives one a value of it and takes another one's
        newTx();
        onBoth(reference, g -> g.addV().property("uid", 9).property("kind", "p").property("ckind", "p")
            .property("tag", "t").property("name", "ab").property("age", 9));
        onBoth(reference, g -> g.addV().property("uid", 10).property("kind", "p").property("ckind", "p")
            .property("tag", "t").property("age", 10));
        onBoth(reference, g -> g.V().has("uid", 3).property("name", "bb"));
        onBoth(reference, g -> g.V().has("uid", 6).properties("name").drop());
        onBoth(reference, g -> g.V().has("uid", 2).properties("age").drop());
        onBoth(reference, g -> g.E().has("uid", 12).property("weight", 4));
        onBoth(reference, g -> g.E().has("uid", 14).properties("weight").drop());
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : traversals) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(tx.traversal())),
                "in a transaction: " + traversal.apply(reference));
        }
        tx.rollback();
    }

    //Applies the change to the transaction of the test and to the reference graph
    protected void onBoth(GraphTraversalSource reference, Function<GraphTraversalSource, GraphTraversal<?, ?>> change) {
        change.apply(tx.traversal()).iterate();
        change.apply(reference).iterate();
    }

    //The uids of the elements which the traversal returns, in its order, or its values which aren't elements
    protected static List<Object> results(GraphTraversal<?, ?> traversal) {
        final List<Object> results = new ArrayList<>();
        traversal.forEachRemaining(result -> results.add(result instanceof Element
            ? ((Element) result).value("uid") : result));
        return results;
    }

    /**
     * An order by a key of several values, which only an index that can sort by such a key answers, leaves out the
     * elements without a value of any of its keys, as an order by a key of one value does. JanusGraph compares the
     * elements which a transaction changed or added by such a key in memory as the index sorts them, by the greatest
     * value descending.
     */
    @Test
    public void testOrderByAKeyOfSeveralValuesLeavesOutTheElementsWithoutIt() {
        if (!supportsOrderingListProperty) {
            return;
        }
        final PropertyKey gender = makeKey("gender", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        final PropertyKey names = mgmt.makePropertyKey("names").dataType(String.class).cardinality(Cardinality.LIST)
            .make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(gender, getStringMapping()).addKey(age)
            .addKey(names, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex two = tx.addVertex("gender", "female", "age", 20);
        two.property(VertexProperty.Cardinality.list, "names", "a");
        two.property(VertexProperty.Cardinality.list, "names", "b");
        final JanusGraphVertex one = tx.addVertex("gender", "female");
        one.property(VertexProperty.Cardinality.list, "names", "c");
        tx.addVertex("gender", "female", "age", 10);
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        assertEquals(Arrays.asList(one.id(), two.id()),
            g.V().has("gender", "female").order().by("names", desc).id().toList());
        //A key of one value next to it leaves out the vertices without a value of that key as well
        assertEquals(Collections.singletonList(two.id()),
            g.V().has("gender", "female").order().by("names", desc).by("age").id().toList());
        //and so do the orders of the vertices which the transaction changed or added
        g.V(two.id()).property(VertexProperty.Cardinality.list, "names", "z").iterate();
        g.V(two.id()).property("age", 40).iterate();
        final Object added = g.addV().property("gender", "female").property("names", "y").next().id();
        g.addV().property("gender", "female").property("age", 30).iterate();
        assertEquals(Arrays.asList(two.id(), added, one.id()),
            g.V().has("gender", "female").order().by("names", desc).id().toList());
        assertEquals(Collections.singletonList(two.id()),
            g.V().has("gender", "female").order().by("names", desc).by("age").id().toList());
        tx.rollback();
    }

    /**
     * The value of each key which a traversal's order().by(key) requires takes part in choosing the indexes where no
     * index answers the traversal's conditions, as for one which has none: a single mixed index which answers them all
     * along with the order keys then answers it as it answers a has(key), sorted by the index, where JanusGraph read
     * every element and sorted them in memory, and counts and aggregates what it holds. An index restricted to a label
     * answers a traversal of that label. The traversal still reads every element where no such index answers it
     * whole: where no mixed index holds an order key, where a condition would be left to JanusGraph, as one on a key
     * which no index holds or a label which the index isn't restricted to, and where two mixed indexes hold the keys,
     * of which a joint query would read the second whole. An order of vertices by a key which an index of edges holds
     * reads every vertex too. A traversal whose conditions an index answers, as a
     * composite index does, reads the indexes it read before, also in each branch of an or() which no index answers
     * whole, while such a branch which no index answers reads every element, as do several or() steps, which make a
     * single query. The results are those of a TinkerGraph which holds the same elements, also in a transaction which
     * adds, changes and removes them.
     */
    @Test
    public void testOrderReadsAMixedIndexOfItsKeysWhereNoIndexAnswersTheConditions() {
        final GraphTraversalSource reference = loadElementsOrderedByMixedIndexKeys();
        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> traversals = Arrays.asList(
            g -> g.V().order().by("name").limit(3),
            g -> g.V().order().by("name", desc).limit(3),
            g -> g.V().order().by("name"),
            g -> g.V().order().by("name", desc).range(1, 4),
            g -> g.V().order().by("name").count(),
            //by two keys of the index, of which the second orders the ties of the first
            g -> g.V().order().by("age").by("name").limit(4),
            g -> g.V().order().by("age", desc).by("name", desc),
            //by a key of the index and one which no mixed index holds
            g -> g.V().order().by("name").by("tag").limit(3),
            //by a key which no mixed index holds, one which an index of edges holds, and one which an index holds for
            //the persons only
            g -> g.V().order().by("tag").limit(3),
            g -> g.V().order().by("weight").limit(3),
            g -> g.V().order().by("nick").limit(3),
            g -> g.V().hasLabel("person", "org").order().by("nick"),
            g -> g.V().hasLabel("org").order().by("nick"),
            //of the persons, which the index of the persons answers whole, and the index of every vertex in part
            g -> g.V().hasLabel("person").order().by("nick").limit(3),
            g -> g.V().hasLabel("person").order().by("nick", desc),
            g -> g.V().hasLabel("person").order().by("nick").count(),
            g -> g.V().hasLabel("person").order().by("name").limit(3),
            //of the persons by keys of both indexes
            g -> g.V().hasLabel("person").order().by("nick").by("name").limit(3),
            //conditions which no index answers
            g -> g.V().has("tag").order().by("name"),
            g -> g.V().has("tag", P.gt("t3")).order().by("age", desc).limit(3),
            //conditions which a composite index answers, also in each branch of an or()
            g -> g.V().has("ckind", "p").order().by("name").limit(3),
            g -> g.V().has("ckind", P.within("p", "q")).order().by("name").limit(3),
            g -> g.V().or(__.has("ckind", "p"), __.has("uid", 8)).order().by("name").limit(3),
            //an or() with a branch which no index answers, and two or() steps, which no index answers
            g -> g.V().or(__.has("tag", P.gt("t5")), __.has("ckind", "q")).order().by("name").limit(4),
            g -> g.V().or(__.has("ckind", "p"), __.has("tag", "t4")).or(__.has("age", P.gt(20)), __.has("nick", "n0"))
                .order().by("name").limit(3),
            //edges
            g -> g.E().order().by("weight").limit(3),
            g -> g.E().order().by("weight", desc),
            g -> g.E().hasLabel("link").order().by("weight").count());
        newTx();
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : traversals) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(tx.traversal())),
                traversal.apply(reference).toString());
        }
        tx.rollback();

        //A new transaction's profiles show what each query reads
        newTx();
        final GraphTraversalSource g = tx.traversal();
        assertReadsMixedIndex(g.V().order().by("name").limit(3), "[(name <> null)][ASC(name)]:mixed");
        assertReadsMixedIndex(g.V().order().by("name", desc).limit(3), "[(name <> null)][DESC(name)]:mixed");
        assertReadsMixedIndex(g.V().order().by("age").by("name").limit(4),
            "[(age <> null AND name <> null)][ASC(age), ASC(name)]:mixed");
        assertReadsMixedIndex(g.V().hasLabel("person").order().by("nick").limit(3),
            "[(nick <> null)][ASC(nick)]:vertices");
        assertReadsMixedIndex(g.E().order().by("weight").limit(3), "[(weight <> null)][ASC(weight)]:edges");
        //and the index counts and aggregates what it holds
        assertTrue(g.V().order().by("name").count().profile().next().getMetrics(0).getName()
            .contains(JanusGraphMixedIndexAggStep.class.getSimpleName()));
        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> aggregations = Arrays.asList(
            s -> s.V().order().by("name").values("age").min(),
            s -> s.V().order().by("name").values("age").max(),
            s -> s.V().order().by("name").values("age").sum(),
            s -> s.V().order().by("name").values("age").mean());
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> aggregation : aggregations) {
            final String message = aggregation.apply(reference).toString();
            assertTrue(aggregation.apply(g).profile().next().getMetrics(0).getName()
                .contains(JanusGraphMixedIndexAggStep.class.getSimpleName()), message);
            assertEquals(((Number) aggregation.apply(reference).next()).doubleValue(),
                ((Number) aggregation.apply(g).next()).doubleValue(), 0.0001, message);
        }
        //Every element is read where the index which holds the order keys would leave a condition to JanusGraph
        assertReadsEveryElement(g.V().order().by("name").by("tag").limit(3));
        assertReadsEveryElement(g.V().hasLabel("person").order().by("name").limit(3));
        assertReadsEveryElement(g.V().has("tag").order().by("name").limit(3));
        //and where only two indexes together hold them, or no index of the traversal's elements and label does
        assertReadsEveryElement(g.V().hasLabel("person").order().by("nick").by("name").limit(3));
        assertReadsEveryElement(g.V().order().by("tag").limit(3));
        assertReadsEveryElement(g.V().order().by("weight").limit(3));
        assertReadsEveryElement(g.V().order().by("nick").limit(3));
        assertReadsEveryElement(g.V().hasLabel("person", "org").order().by("nick"));
        assertReadsEveryElement(g.V().hasLabel("org").order().by("nick"));
        //A composite index which answers the conditions is read alone, also by each branch of an or() which no index
        //answers whole
        assertReadsOnly(g.V().has("ckind", "p").order().by("name").limit(3), "byCkind");
        assertReadsOnly(g.V().has("ckind", P.within("p", "q")).order().by("name").limit(3), "byCkind");
        assertReadsOnly(g.V().or(__.has("ckind", "p"), __.has("uid", 8)).order().by("name").limit(3), "byCkind",
            "byUid");
        //while a branch which no index answers reads every element, as do two or() steps, one query
        final List<Map<String, Object>> branches = graphCentricQueries(
            g.V().or(__.has("tag", P.gt("t5")), __.has("ckind", "q")).order().by("name").limit(4));
        assertEquals(2, branches.size());
        assertEquals("true", branches.get(0).get(QueryProfiler.FULLSCAN_ANNOTATION));
        assertEquals("byCkind", branches.get(1).get(QueryProfiler.INDEX_ANNOTATION));
        assertReadsEveryElement(g.V().or(__.has("ckind", "p"), __.has("tag", "t4"))
            .or(__.has("age", P.gt(20)), __.has("nick", "n0")).order().by("name").limit(3));
        tx.rollback();

        //A transaction adds vertices with and without the keys, a person and an organization with a nick, gives a
        //vertex a name and takes another one's, changes a name and a nick, takes a nick and removes a vertex, and
        //adds an edge, removes one, changes a weight, takes one and gives one
        newTx();
        onBoth(reference, s -> s.addV("person").property("uid", 10).property("name", "aa").property("age", 15)
            .property("nick", "n6").property("tag", "t9"));
        onBoth(reference, s -> s.addV().property("uid", 11).property("age", 50).property("tag", "t0"));
        onBoth(reference, s -> s.addV("org").property("uid", 12).property("name", "h").property("nick", "m"));
        onBoth(reference, s -> s.V().has("uid", 3).property("name", "ab"));
        onBoth(reference, s -> s.V().has("uid", 1).properties("name").drop());
        onBoth(reference, s -> s.V().has("uid", 9).property("name", "0"));
        onBoth(reference, s -> s.V().has("uid", 7).property("nick", "n"));
        onBoth(reference, s -> s.V().has("uid", 3).properties("nick").drop());
        onBoth(reference, s -> s.V().has("uid", 5).drop());
        onBoth(reference, s -> s.V().has("uid", 2).addE("link").to(__.V().has("uid", 9)).property("uid", 108)
            .property("weight", 0));
        onBoth(reference, s -> s.E().has("uid", 103).drop());
        onBoth(reference, s -> s.E().has("uid", 104).property("weight", 6));
        onBoth(reference, s -> s.E().has("uid", 107).properties("weight").drop());
        onBoth(reference, s -> s.E().has("uid", 102).property("weight", 7));
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : traversals) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(tx.traversal())),
                "in a transaction: " + traversal.apply(reference));
        }
        tx.rollback();
    }

    /**
     * With query.force-index, a traversal ordered by the keys of a mixed index which answers it is no longer refused
     * as one which reads every element, while one which still reads every element is
     */
    @Test
    public void testForceIndexAllowsAnOrderWhichAMixedIndexOfItsKeysAnswers() {
        final GraphTraversalSource reference = loadElementsOrderedByMixedIndexKeys();
        clopen(option(FORCE_INDEX_USAGE), true);
        final GraphTraversalSource g = tx.traversal();
        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> answered = Arrays.asList(
            s -> s.V().order().by("name").limit(3),
            s -> s.V().order().by("age", desc).by("name"),
            s -> s.V().order().by("name").count(),
            s -> s.V().hasLabel("person").order().by("nick").limit(3),
            s -> s.V().has("ckind", "p").order().by("name"),
            s -> s.E().order().by("weight").limit(3));
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : answered) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(g)),
                traversal.apply(reference).toString());
        }
        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> scans = Arrays.asList(
            s -> s.V().order().by("tag").limit(3),
            s -> s.V().order().by("nick").limit(3),
            s -> s.V().hasLabel("org").order().by("nick"),
            s -> s.V().has("tag").order().by("name"));
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : scans) {
            final JanusGraphException e = assertThrows(JanusGraphException.class,
                () -> traversal.apply(g).toList(), traversal.apply(reference).toString());
            assertTrue(e.getMessage().startsWith("Could not find a suitable index to answer graph query"),
                e.getMessage());
        }
    }

    /**
     * Where no index answers a traversal's conditions, an order reads a mixed index of its keys only where the index's
     * backend sorts by each of them as JanusGraph orders their values (IndexSerializer.supportsOrdering), and every
     * element otherwise, rather than an index which would sort the elements otherwise or fail the query, also after a
     * key which it sorts by. No backend sorts by a string which the index maps as a TEXT, as it maps a string by
     * default; Lucene doesn't sort by a UUID, which Elasticsearch and Solr sort by its string form, as JanusGraph
     * orders UUIDs; and Elasticsearch doesn't sort by a STRING key with a string analyzer, which Lucene and Solr sort
     * by its whole strings. Every backend sorts by a STRING key, and by a TEXTSTRING one by its whole strings rather
     * than their words or their lower case. An order by a key added to the index which isn't ENABLED yet, of which the
     * index lacks the values of the elements it held before, reads every element, also where a second index holds that
     * key and has the other one added in the same way, so that the two together answer the order: a query of several
     * indexes would read all but the first whole, and the first would sort the elements by a key which it lacks for
     * them. The results are those of a TinkerGraph which holds the same elements, of which the order of the texts by
     * their least words, as Solr sorts them, isn't; but the UUIDs come in the order of their string forms, where
     * TinkerPop compares them as UUID.compareTo does.
     */
    @Test
    public void testOrderReadsAMixedIndexOfItsKeysOnlyWhereItsBackendSortsByThem() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey text = makeKey("text", String.class);
        final PropertyKey words = makeKey("words", String.class);
        final PropertyKey title = makeKey("title", String.class);
        final PropertyKey analyzed = makeKey("analyzed", String.class);
        final PropertyKey code = makeKey("code", UUID.class);
        final PropertyKey rank = makeKey("rank", Integer.class);
        makeKey("uid", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).addKey(text)
            .addKey(words, Mapping.TEXT.asParameter()).addKey(title, Mapping.TEXTSTRING.asParameter())
            .addKey(analyzed, Mapping.STRING.asParameter(),
                ParameterType.STRING_ANALYZER.getParameter(getStandardAnalyzerName()))
            .addKey(code).buildMixedIndex(INDEX);
        mgmt.buildIndex("vertices", Vertex.class).addKey(rank).buildMixedIndex(INDEX);
        finishSchema();

        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        final String[] keys = {"uid", "name", "text", "words", "title", "analyzed", "code", "rank"};
        //The values of the keys, null where the vertex has none; the codes' first digit of either half from 8 up, or
        //below it, so that their string forms come in another order than UUID.compareTo's
        final Object[][] vertices = {
            {1, "d", "x a", "y z", "x a", "x a", "80000000-0000-0000-0000-000000000000", 2},
            {2, "c", "apple", null, "apple", "apple", "12345678-0000-0000-8000-000000000000", 4},
            {3, "b", null, "Mango", "Mango", "Banana", "12345678-0000-0000-7fff-ffffffffffff", 1},
            {4, "a", "Banana", "c b", null, null, null, 3}};
        for (final Object[] vertex : vertices) {
            onBoth(reference, g -> {
                GraphTraversal<Vertex, Vertex> added = g.addV();
                for (int i = 0; i < keys.length; i++) {
                    if (vertex[i] != null) {
                        added = added.property(keys[i],
                            keys[i].equals("code") ? UUID.fromString((String) vertex[i]) : vertex[i]);
                    }
                }
                return added;
            });
        }
        tx.commit();
        mgmt.addIndexKey(mgmt.getGraphIndex("mixed"), mgmt.getPropertyKey("rank"));
        mgmt.addIndexKey(mgmt.getGraphIndex("vertices"), mgmt.getPropertyKey("name"), getStringMapping());
        finishSchema();
        newTx();

        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> traversals = Arrays.asList(
            g -> g.V().order().by("text"),
            g -> g.V().order().by("text", desc).limit(2),
            g -> g.V().order().by("words").limit(2),
            g -> g.V().order().by("name").by("text"),
            g -> g.V().order().by("rank").by("name"),
            g -> g.V().order().by("name").by("rank"));
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : traversals) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(tx.traversal())),
                traversal.apply(reference).toString());
            assertReadsEveryElement(traversal.apply(tx.traversal()));
        }
        final GraphTraversalSource g = tx.traversal();
        assertEquals(results(reference.V().order().by("name", desc).limit(2)),
            results(g.V().order().by("name", desc).limit(2)));
        assertReadsMixedIndex(g.V().order().by("name", desc).limit(2), "[(name <> null)][DESC(name)]:mixed");
        assertEquals(results(reference.V().order().by("title")), results(g.V().order().by("title")));
        assertReadsMixedIndex(g.V().order().by("title"), "[(title <> null)][ASC(title)]:mixed");
        assertEquals(results(reference.V().order().by("title", desc).limit(2)),
            results(g.V().order().by("title", desc).limit(2)));
        assertReadsMixedIndex(g.V().order().by("title", desc).limit(2), "[(title <> null)][DESC(title)]:mixed");
        //As the backend sorts by a key or not
        assertEquals(results(reference.V().order().by("analyzed")), results(g.V().order().by("analyzed")));
        assertReadsMixedIndexWhereItSorts(indexSortsBy("mixed", "analyzed"), g.V().order().by("analyzed"),
            "[(analyzed <> null)][ASC(analyzed)]:mixed");
        assertEquals(Arrays.asList(3, 2, 1), results(g.V().order().by("code")));
        assertEquals(Arrays.asList(1, 2), results(g.V().order().by("code", desc).limit(2)));
        assertReadsMixedIndexWhereItSorts(indexSortsBy("mixed", "code"), g.V().order().by("code"),
            "[(code <> null)][ASC(code)]:mixed");
        assertReadsMixedIndexWhereItSorts(indexSortsBy("mixed", "code"), g.V().order().by("code", desc).limit(2),
            "[(code <> null)][DESC(code)]:mixed");
        tx.rollback();
    }

    //Whether the backend of the mixed index sorts by the key as JanusGraph orders its values
    private boolean indexSortsBy(String indexName, String keyName) {
        final MixedIndexType index = (MixedIndexType) ((ManagementSystem) mgmt)
            .getSchemaVertex(mgmt.getGraphIndex(indexName)).asIndexType();
        for (final ParameterIndexField field : index.getFieldKeys()) {
            if (field.getFieldKey().name().equals(keyName)) {
                return graph.getIndexSerializer().supportsOrdering(index, field);
            }
        }
        throw new IllegalArgumentException(indexName + " doesn't hold " + keyName);
    }

    //Asserts that the traversal reads a single mixed index with the given query, fitted and sorted by the index, where
    //the index sorts by the order keys, and every element otherwise
    private static void assertReadsMixedIndexWhereItSorts(boolean sorts, GraphTraversal<?, ?> traversal,
                                                          String indexQuery) {
        if (sorts) {
            assertReadsMixedIndex(traversal, indexQuery);
        } else {
            assertReadsEveryElement(traversal);
        }
    }

    /**
     * Where two mixed indexes of every vertex hold the key of an order, one as a TEXT, which no index backend sorts by
     * as JanusGraph compares strings, and the other one as a STRING, which every one does, the order reads the second
     * one, sorted by it. The brute-force choice of the default index selection strategy weighs the two alike where they
     * answer the presence of the key, and would take either, by the order in which it meets them, that of new
     * candidates in a hash set, which differs from one query to the next. The TEXT index is built first and named so
     * that it sorts first, so that a strategy which took the first of the two by either order would take it every
     * time. The results are those of a TinkerGraph which holds the same elements.
     */
    @Test
    public void testOrderByAKeyOfTwoMixedIndexesReadsTheOneWhichSortsByIt() {
        final GraphTraversalSource reference = loadNamesOfTwoMixedIndexes();
        //Each run builds the query anew
        for (int i = 0; i < 20; i++) {
            final GraphTraversalSource g = tx.traversal();
            assertEquals(results(reference.V().order().by("name").limit(3)),
                results(g.V().order().by("name").limit(3)));
            assertReadsMixedIndex(g.V().order().by("name").limit(3), "[(name <> null)][ASC(name)]:vertices");
        }
        tx.rollback();
    }

    /**
     * An index selection strategy may take an index which it wasn't given as a candidate, as one which collects indexes
     * of its own might: an order then reads every element rather than that index, which may hold an order key which
     * its backend doesn't sort by as JanusGraph orders its values, as the TEXT index which the strategy takes here
     * does. The results are those of a TinkerGraph which holds the same elements.
     */
    @Test
    public void testOrderReadsEveryElementWhereTheStrategyTakesAnIndexOutsideItsCandidates() {
        clopen(option(INDEX_SELECT_STRATEGY), CandidateIgnoringIndexSelectionStrategy.class.getName());
        final GraphTraversalSource reference = loadNamesOfTwoMixedIndexes();
        assertEquals(results(reference.V().order().by("name").limit(3)),
            results(tx.traversal().V().order().by("name").limit(3)));
        assertReadsEveryElement(tx.traversal().V().order().by("name").limit(3));
        tx.rollback();
    }

    /*
     * Vertices, one of them without a name, written into the graph and into the TinkerGraph which this returns, of
     * which two mixed indexes hold the name: "mixed" as a TEXT, built first, and "vertices" as a STRING.
     */
    private GraphTraversalSource loadNamesOfTwoMixedIndexes() {
        final PropertyKey name = makeKey("name", String.class);
        makeKey("uid", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, Mapping.TEXT.asParameter()).buildMixedIndex(INDEX);
        mgmt.buildIndex("vertices", Vertex.class).addKey(name, Mapping.STRING.asParameter()).buildMixedIndex(INDEX);
        finishSchema();
        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        final String[] names = {"x a", "apple", null, "Banana", "m"};
        for (int i = 0; i < names.length; i++) {
            final int uid = i + 1;
            final String value = names[i];
            onBoth(reference, g -> value == null ? g.addV().property("uid", uid)
                : g.addV().property("uid", uid).property("name", value));
        }
        tx.commit();
        newTx();
        return reference;
    }

    /*
     * The elements of the tests of orders by the keys of a mixed index, written into the graph and into the
     * TinkerGraph which this returns: persons, organizations and other vertices, most of them without some of the keys
     * name, age, nick, tag and ckind, and edges between them, some without a weight. The mixed index "mixed" holds the
     * names, ages and ckinds of every vertex, "vertices" the nicks of the persons only, and "edges" the weights;
     * composite indexes hold the uid and the ckind of the vertices, which a query of a ckind reads rather than "mixed",
     * and no index the tag.
     */
    private GraphTraversalSource loadElementsOrderedByMixedIndexKeys() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        final PropertyKey nick = makeKey("nick", String.class);
        final PropertyKey ckind = makeKey("ckind", String.class);
        final PropertyKey weight = makeKey("weight", Integer.class);
        final PropertyKey uid = makeKey("uid", Integer.class);
        makeKey("tag", String.class);
        final VertexLabel person = mgmt.makeVertexLabel("person").make();
        mgmt.makeVertexLabel("org").make();
        mgmt.makeEdgeLabel("link").make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).addKey(age)
            .addKey(ckind, getStringMapping()).buildMixedIndex(INDEX);
        mgmt.buildIndex("vertices", Vertex.class).addKey(nick, getStringMapping()).indexOnly(person)
            .buildMixedIndex(INDEX);
        mgmt.buildIndex("edges", Edge.class).addKey(weight).buildMixedIndex(INDEX);
        mgmt.buildIndex("byCkind", Vertex.class).addKey(ckind).buildCompositeIndex();
        mgmt.buildIndex("byUid", Vertex.class).addKey(uid).buildCompositeIndex();
        finishSchema();

        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        final String[] keys = {"uid", "name", "age", "nick", "tag", "ckind"};
        //The label, and the values of the keys, null where the vertex has none
        final Object[][] vertices = {
            {"person", 1, "c", 30, "n3", "t5", "p"},
            {"person", 2, "a", 20, null, null, "p"},
            {"person", 3, null, 25, "n1", "t7", "q"},
            {"org", 4, "e", null, "n2", "t8", "p"},
            {"org", 5, "b", 40, null, "t1", "q"},
            {"vertex", 6, "d", 10, "n0", "t4", null},
            {"person", 7, "f", 20, "n5", null, "p"},
            {"vertex", 8, null, null, null, "t3", "q"},
            {"person", 9, "g", 35, "n4", "t6", null}};
        for (final Object[] vertex : vertices) {
            onBoth(reference, g -> {
                GraphTraversal<Vertex, Vertex> added = g.addV((String) vertex[0]);
                for (int i = 0; i < keys.length; i++) {
                    if (vertex[i + 1] != null) {
                        added = added.property(keys[i], vertex[i + 1]);
                    }
                }
                return added;
            });
        }
        //The uid, the uids of the vertices which the edge links, and the weight, null where it has none
        final Integer[][] edges = {{101, 1, 2, 5}, {102, 1, 3, null}, {103, 2, 3, 1}, {104, 3, 4, 3},
            {105, 4, 5, null}, {106, 5, 6, 2}, {107, 6, 1, 4}};
        for (final Integer[] edge : edges) {
            onBoth(reference, g -> {
                final GraphTraversal<Vertex, Edge> added = g.V().has("uid", edge[1]).addE("link")
                    .to(__.V().has("uid", edge[2])).property("uid", edge[0]);
                return edge[3] == null ? added : added.property("weight", edge[3]);
            });
        }
        tx.commit();
        return reference;
    }

    //Asserts that the traversal runs a single query, which reads a single mixed index with the given query, fitted and
    //sorted by the index
    private static void assertReadsMixedIndex(GraphTraversal<?, ?> traversal, String indexQuery) {
        final String message = traversal.toString();
        final List<Map<String, Object>> queries = graphCentricQueries(traversal);
        assertEquals(1, queries.size(), message);
        final Map<String, Object> query = queries.get(0);
        assertEquals(indexQuery, query.get(QueryProfiler.QUERY_ANNOTATION), message);
        assertEquals("true", query.get(QueryProfiler.FITTED_ANNOTATION), message);
        assertEquals("true", query.get(QueryProfiler.ORDERED_ANNOTATION), message);
        assertNull(query.get(QueryProfiler.FULLSCAN_ANNOTATION), message);
    }

    //Asserts that the traversal runs a single query, which reads every element, as no index answers it
    protected static void assertReadsEveryElement(GraphTraversal<?, ?> traversal) {
        final String message = traversal.toString();
        final List<Map<String, Object>> queries = graphCentricQueries(traversal);
        assertEquals(1, queries.size(), message);
        assertEquals("true", queries.get(0).get(QueryProfiler.FULLSCAN_ANNOTATION), message);
    }

    //Asserts that the traversal runs a query for each of the given indexes, which reads that index alone, and which
    //the index doesn't sort
    private static void assertReadsOnly(GraphTraversal<?, ?> traversal, String... indexes) {
        final String message = traversal.toString();
        final List<Map<String, Object>> queries = graphCentricQueries(traversal);
        assertEquals(indexes.length, queries.size(), message);
        for (int i = 0; i < indexes.length; i++) {
            assertEquals(indexes[i], queries.get(i).get(QueryProfiler.INDEX_ANNOTATION), message);
            assertEquals("false", queries.get(i).get(QueryProfiler.ORDERED_ANNOTATION), message);
        }
    }

    //The annotations of each graph-centric query which the traversal runs, as its profile shows them, with the field
    //names of its index query without the suffix of a dynamic field, which Solr's carry, and without its limit, which
    //the assertions leave aside; and the annotation fullscan of the scan of every element which the query runs where
    //it reads no index
    private static List<Map<String, Object>> graphCentricQueries(GraphTraversal<?, ?> traversal) {
        final List<Map<String, Object>> queries = new ArrayList<>();
        for (final Metrics metrics : traversal.profile().next().getMetrics()) {
            collectGraphCentricQueries(metrics, queries);
        }
        return queries;
    }

    private static void collectGraphCentricQueries(Metrics metrics, List<Map<String, Object>> queries) {
        if (QueryProfiler.GRAPH_CENTRIC_QUERY.equals(metrics.getName())) {
            final Map<String, Object> annotations = new HashMap<>(metrics.getAnnotations());
            annotations.computeIfPresent(QueryProfiler.QUERY_ANNOTATION,
                (key, query) -> String.valueOf(query).replaceAll("\\b([a-z]+)_[a-z]+\\b", "$1")
                    .replaceAll("\\(\\d+\\):", ":"));
            for (final Metrics nested : metrics.getNested()) {
                if (nested.getAnnotations().containsKey(QueryProfiler.FULLSCAN_ANNOTATION)) {
                    annotations.put(QueryProfiler.FULLSCAN_ANNOTATION,
                        nested.getAnnotation(QueryProfiler.FULLSCAN_ANNOTATION));
                }
            }
            queries.add(annotations);
        }
        for (final Metrics nested : metrics.getNested()) {
            collectGraphCentricQueries(nested, queries);
        }
    }

    @Test
    public void testGetIndexInfo() throws DecoderException {

        clopen();

        mgmt.makeVertexLabel("cat").make();

        final PropertyKey idKey = makeKey("id", Integer.class);
        final PropertyKey nameKey = makeKey("name", String.class);
        final PropertyKey metaKey = makeKey("meta", Object.class);

        String searchByNameIndex = "searchByName";
        mgmt.buildIndex(searchByNameIndex, Vertex.class)
            .addKey(nameKey)
            .buildCompositeIndex();

        String searchByMetaIndex = "searchByMeta";
        mgmt.buildIndex(searchByMetaIndex, Vertex.class)
            .addKey(nameKey)
            .addKey(metaKey)
            .buildCompositeIndex();

        String inlinePropIndex = "inlineProp";
        mgmt.buildIndex(inlinePropIndex, Vertex.class)
            .addKey(nameKey)
            .addKey(metaKey)
            .addInlinePropertyKey(idKey)
            .buildCompositeIndex();

        mgmt.commit();

        mgmt = graph.openManagement();

        //Read index with single property
        Map<String, Object> fieldValues = new HashMap<>();
        fieldValues.put("name", "someName");

        String hexString = mgmt.getIndexKey(searchByNameIndex, fieldValues);
        CompositeIndexInfo indexInfo = mgmt.getIndexInfo(hexString);

        IndexField[] indexFields = new IndexField[1];
        indexFields[0] = IndexField.of(nameKey);

        assertEquals(searchByNameIndex, indexInfo.getIndexName());
        assertEquals(1, indexInfo.getCompositeIndexType().getFieldKeys().length);
        assertEquals("someName", indexInfo.getValues().get(nameKey));
        assertEquals(0, indexInfo.getCompositeIndexType().getInlineFieldKeys().length);

        //Read index with multi properties
        fieldValues = new HashMap<>();
        fieldValues.put("name", "name1");
        fieldValues.put("meta", "hello");

        hexString = mgmt.getIndexKey(searchByMetaIndex, fieldValues);
        indexInfo = mgmt.getIndexInfo(hexString);

        indexFields = new IndexField[2];
        indexFields[0] = IndexField.of(nameKey);
        indexFields[1] = IndexField.of(metaKey);

        assertEquals(searchByMetaIndex, indexInfo.getIndexName());
        assertEquals(2, indexInfo.getCompositeIndexType().getFieldKeys().length);
        assertEquals("name1", indexInfo.getValues().get(nameKey));
        assertEquals("hello", indexInfo.getValues().get(metaKey));
        assertEquals(0, indexInfo.getCompositeIndexType().getInlineFieldKeys().length);

        //Read index with inline properties
        fieldValues = new HashMap<>();
        fieldValues.put("name", "name2");
        fieldValues.put("meta", "bye");

        hexString = mgmt.getIndexKey(inlinePropIndex, fieldValues);
        indexInfo = mgmt.getIndexInfo(hexString);

        indexFields = new IndexField[2];
        indexFields[0] = IndexField.of(nameKey);
        indexFields[1] = IndexField.of(metaKey);

        assertEquals(inlinePropIndex, indexInfo.getIndexName());
        assertEquals(2, indexInfo.getCompositeIndexType().getFieldKeys().length);
        assertEquals("name2", indexInfo.getValues().get(nameKey));
        assertEquals("bye", indexInfo.getValues().get(metaKey));
        assertEquals(1, indexInfo.getCompositeIndexType().getInlineFieldKeys().length);
        assertEquals("id", indexInfo.getCompositeIndexType().getInlineFieldKeys()[0]);
    }

    @Test
    public void testOrderingListProperty() {
        PropertyKey name1 = mgmt.makePropertyKey("name1").dataType(String.class).cardinality(Cardinality.SINGLE)
                .make();
        PropertyKey name2 = mgmt.makePropertyKey("name2").dataType(String.class).cardinality(Cardinality.LIST)
                .make();
        PropertyKey gender = mgmt.makePropertyKey("gender").dataType(String.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey age1 = mgmt.makePropertyKey("age1").dataType(Double.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey age2 = mgmt.makePropertyKey("age2").dataType(Double.class).cardinality(Cardinality.LIST).make();
        PropertyKey birth1 = mgmt.makePropertyKey("birth1").dataType(Date.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey birth2 = mgmt.makePropertyKey("birth2").dataType(Date.class).cardinality(Cardinality.LIST).make();

        mgmt.buildIndex("listPropertyOrdering", Vertex.class)
                .addKey(name1, Mapping.STRING.asParameter())
                .addKey(name2, Mapping.STRING.asParameter())
                .addKey(gender, Mapping.STRING.asParameter())
                .addKey(age1)
                .addKey(age2)
                .addKey(birth1)
                .addKey(birth2)
                .buildMixedIndex(INDEX);
        finishSchema();

        Vertex v1 = tx.addVertex("gender", "male", "name1", "value1", "name2", "value1", "age1", 1, "age2", 1, "birth1", "2010-01-01T00:00:00", "birth2", "2010-01-01T00:00:00");
        Vertex v2 = tx.addVertex("gender", "female", "name1", "value2", "name2", "value2", "age1", 2, "age2", 2, "birth1", "2011-01-01T00:00:00", "birth2", "2011-01-01T00:00:00");
        Vertex v3 = tx.addVertex("gender", "male", "name1", "value3", "name2", "value3", "name2", "value8", "age1", 3, "age2", 3, "birth1", "2012-01-01T00:00:00", "birth2", "2012-01-01T00:00:00");
        Vertex v4 = tx.addVertex("gender", "female", "name1", "value4", "name2", "value4", "name2", "value7", "age1", 4, "age2", 4, "birth1", "2013-01-01T00:00:00", "birth2", "2013-01-01T00:00:00");
        Vertex v5 = tx.addVertex("gender", "male", "name1", "value5", "name2", "value5", "age1", 5, "age2", 5, "birth1", "2014-01-01T00:00:00", "birth2", "2014-01-01T00:00:00");
        Vertex v6 = tx.addVertex("gender", "female", "name1", "value6", "name2", "value6", "age1", 6, "age2", 6, "birth1", "2015-01-01T00:00:00", "birth2", "2015-01-01T00:00:00");
        tx.commit();

        clopen(option(FORCE_INDEX_USAGE), false);

        final GraphTraversalSource g = tx.traversal();
        org.apache.tinkerpop.gremlin.process.traversal.Order ORDER_DESC = org.apache.tinkerpop.gremlin.process.traversal.Order.desc;

        // ordering by a SINGLE cardinality property without a condition reads the index which holds the property, as
        // ordering after has() of the property does
        Supplier<GraphTraversal<?, Vertex>> tSingleWithoutCondition = () -> g.V().order().by("name1");
        assertTraversalAndIndexUsage(
            Arrays.asList(
                "_condition=(name1 <> null)",
                "_query=[(name1 <> null)][ASC(name1)]:listPropertyOrdering"
            ),
            tSingleWithoutCondition, v1, v2, v3, v4, v5, v6
        );

        // ordering by a LIST cardinality property with multiple values without a condition: where every mixed index
        // backend can sort by such a key, JanusGraph folds the order into its query, which the index answers, sorting
        // the vertices by the least of their values for an ascending order and the greatest for a descending one;
        // otherwise TinkerPop sorts them, and fails on a vertex with several values
        if (supportsOrderingListProperty) {
            assertTraversalAndIndexUsage(
                Arrays.asList(
                    "_condition=(name2 <> null)",
                    "_query=[(name2 <> null)][ASC(name2)]:listPropertyOrdering"
                ),
                () -> g.V().order().by("name2"), v1, v2, v3, v4, v5, v6
            );
            assertEquals(Arrays.asList(v3, v4, v6, v5, v2, v1), g.V().order().by("name2", ORDER_DESC).toList());
        } else {
            Exception exception = assertThrows(IllegalStateException.class, () -> {
                g.V().order().by("name2").toList();
            });
            assertTrue(exception.getMessage()
                .contains("Multiple properties exist for the provided key, use Vertex.properties(name2)"));
        }

        ///////////////////////////////////////////////////
        // ordering SINGLE cardinality properties
        // ordering SINGLE cardinality String property
        Supplier<GraphTraversal<?, Vertex>> tSingleString = () -> g.V().has("name1").order().by("name1", ORDER_DESC);
        assertTraversalAndIndexUsage(
            Arrays.asList(
                "_condition=(name1 <> null)",
                "_query=[(name1 <> null)][DESC(name1)]:listPropertyOrdering"
            ),
           tSingleString, v6, v5, v4, v3, v2, v1
        );

        // ordering SINGLE cardinality Double property
        Supplier<GraphTraversal<?, Vertex>> tSingleDouble = () -> g.V().has("age1").order().by("age1", ORDER_DESC);
        assertTraversalAndIndexUsage(
            Arrays.asList(
                "_condition=(age1 <> null)",
                "_query=[(age1 <> null)][DESC(age1)]:listPropertyOrdering"
            ),
            tSingleDouble, v6, v5, v4, v3, v2, v1
        );

        // ordering SINGLE cardinality Date property
        Supplier<GraphTraversal<?, Vertex>> tSingleDate = () -> g.V().has("birth1").order().by("birth1", ORDER_DESC);
        assertTraversalAndIndexUsage(
            Arrays.asList(
                "_condition=(birth1 <> null)",
                "_query=[(birth1 <> null)][DESC(birth1)]:listPropertyOrdering"
            ),
            tSingleDate, v6, v5, v4, v3, v2, v1
        );

        /////////////////////////////////////////////////
        // ordering SINGLE cardinality properties with filtering
        // ordering SINGLE cardinality String property
        Supplier<GraphTraversal<?, Vertex>> tSingleStringFilter = () -> g.V().has("gender", "female").has("name1").order().by("name1", ORDER_DESC);
        assertTraversalAndIndexUsage(
            Arrays.asList(
                "_condition=(gender = female AND name1 <> null)",
                "_query=[(gender = female AND name1 <> null)][DESC(name1)]:listPropertyOrdering"
            ),
            tSingleStringFilter, v6, v4, v2
        );

        // ordering SINGLE cardinality Double property
        Supplier<GraphTraversal<?, Vertex>> tSingleDoubleFilter = () -> g.V().has("gender", "female").has("age1").order().by("age1", ORDER_DESC);
        assertTraversalAndIndexUsage(
            Arrays.asList(
                "_condition=(gender = female AND age1 <> null)",
                "_query=[(gender = female AND age1 <> null)][DESC(age1)]:listPropertyOrdering"
            ),
            tSingleDoubleFilter, v6, v4, v2
        );

        // ordering SINGLE cardinality Date property
        Supplier<GraphTraversal<?, Vertex>> tSingleDateFilter = () -> g.V().has("gender", "female").has("birth1").order().by("birth1", ORDER_DESC);
        assertTraversalAndIndexUsage(
            Arrays.asList(
                "_condition=(gender = female AND birth1 <> null)",
                "_query=[(gender = female AND birth1 <> null)][DESC(birth1)]:listPropertyOrdering"
            ),
            tSingleDateFilter, v6, v4, v2
        );

        // certain mixed index backend specific part since Lucene does not support ordering for list properties
        if (supportsOrderingListProperty) {
            ///////////////////////////////////////////////////
            // ordering LIST cardinality properties
            // ordering LIST cardinality String property
            Supplier<GraphTraversal<?, Vertex>> tListString = () -> g.V().has("name2").order().by("name2", ORDER_DESC);
            assertTraversalAndIndexUsage(
                Arrays.asList(
                    "_condition=(name2 <> null)",
                    "_query=[(name2 <> null)][DESC(name2)]:listPropertyOrdering"
                ),
                tListString, v3, v4, v6, v5, v2, v1
            );

            // ordering LIST cardinality Double property
            Supplier<GraphTraversal<?, Vertex>> tListDouble = () -> g.V().has("age2").order().by("age2", ORDER_DESC);
            assertTraversalAndIndexUsage(
                Arrays.asList(
                    "_condition=(age2 <> null)",
                    "_query=[(age2 <> null)][DESC(age2)]:listPropertyOrdering"
                ),
                tListDouble, v6, v5, v4, v3, v2, v1
            );

            // ordering LIST cardinality Date property
            Supplier<GraphTraversal<?, Vertex>> tListDate = () -> g.V().has("birth2").order().by("birth2", ORDER_DESC);
            assertTraversalAndIndexUsage(
                Arrays.asList(
                    "_condition=(birth2 <> null)",
                    "_query=[(birth2 <> null)][DESC(birth2)]:listPropertyOrdering"
                ),
                tListDate, v6, v5, v4, v3, v2, v1
            );

            /////////////////////////////////////////////////
            // ordering LIST cardinality properties with filtering
            // ordering LIST cardinality String property
            Supplier<GraphTraversal<?, Vertex>> tListStringFilter = () -> g.V().has("gender", "female").has("name2").order().by("name2", ORDER_DESC);
            assertTraversalAndIndexUsage(
                Arrays.asList(
                    "_condition=(gender = female AND name2 <> null)",
                    "_query=[(gender = female AND name2 <> null)][DESC(name2)]:listPropertyOrdering"
                ),
                tListStringFilter, v4, v6, v2
            );

            // ordering LIST cardinality Double property
            Supplier<GraphTraversal<?, Vertex>> tListDoubleFilter = () -> g.V().has("gender", "female").has("age2").order().by("age2", ORDER_DESC);
            assertTraversalAndIndexUsage(
                Arrays.asList(
                    "_condition=(gender = female AND age2 <> null)",
                    "_query=[(gender = female AND age2 <> null)][DESC(age2)]:listPropertyOrdering"
                ),
                tListDoubleFilter, v6, v4, v2
            );

            // ordering LIST cardinality Date property
            Supplier<GraphTraversal<?, Vertex>> tListDateFilter = () -> g.V().has("gender", "female").has("birth2").order().by("birth2", ORDER_DESC);
            assertTraversalAndIndexUsage(
                Arrays.asList(
                    "_condition=(gender = female AND birth2 <> null)",
                    "_query=[(gender = female AND birth2 <> null)][DESC(birth2)]:listPropertyOrdering"
                ),
                tListDateFilter, v6, v4, v2
            );
        }
    }

    //The indexes hold what the vertices held before the transaction: a query in the transaction finds a vertex which a
    //change made match, whatever the order of its conditions and whichever index holds the changed key, and not under
    //its old values
    @Test
    public void testTransactionFindsVerticesWhichItsChangesMadeMatch() {
        makeKey("uid", String.class);
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        mgmt.buildIndex("byUid", Vertex.class).addKey(mgmt.getPropertyKey("uid")).buildCompositeIndex();
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).addKey(age).buildMixedIndex(INDEX);
        finishSchema();

        final Object changed = tx.addVertex("uid", "u1", "name", "a", "age", 20).id();
        final Object other = tx.addVertex("uid", "u2", "name", "c", "age", 40).id();
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        g.V(changed).property("name", "b").property("age", 30).iterate();
        assertEquals(Collections.singletonList(changed), g.V().has("uid", "u1").has("name", "b").id().toList());
        assertEquals(Collections.singletonList(changed), g.V().has("name", "b").has("uid", "u1").id().toList());
        assertEquals(Collections.singletonList(changed), g.V().has("age", P.between(25, 35)).id().toList());
        //Not counted: a count which the mixed index answers on its own counts what the index holds
        assertFalse(g.V().has("name", "a").hasNext());
        assertFalse(g.V().has("uid", "u1").has("name", "a").hasNext());
        //The index returns the changed vertex too, under its old age: it comes once
        assertEquals(Arrays.asList(changed, other), g.V().has("age", P.gt(10)).order().by("age").id().toList());
        tx.rollback();
    }

    //An index which sorts what it returns sorts the vertices by what they held before the transaction: a query in the
    //transaction orders the vertices whose order key it changed by what they hold now
    @Test
    public void testTransactionOrdersVerticesByWhatItChanged() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(age).buildMixedIndex(INDEX);
        finishSchema();

        final Object raised = tx.addVertex("kind", "x", "age", 1).id();
        final Object kept = tx.addVertex("kind", "x", "age", 30).id();
        final Object lowered = tx.addVertex("kind", "x", "age", 50).id();
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        g.V(raised).property("age", 100).iterate();
        g.V(lowered).property("age", 5).iterate();
        assertEquals(Collections.singletonList(raised),
            g.V().has("kind", "x").order().by("age", desc).limit(1).id().toList());
        assertEquals(Arrays.asList(raised, kept, lowered),
            g.V().has("kind", "x").order().by("age", desc).id().toList());
        assertEquals(Arrays.asList(lowered, kept, raised),
            g.V().has("kind", "x").order().by("age", asc).id().toList());
        tx.rollback();
    }

    //An index which sorts by a key of several values places a vertex by the values which it held before the
    //transaction: the least of them for an ascending order, the greatest for a descending one. The vertices whose
    //values of the key the transaction changed come where the values they hold now place them, which JanusGraph
    //compares in the same way, also where the transaction changed another order key of the query
    @Test
    public void testTransactionOrdersVerticesByTheValuesOfAKeyOfSeveralValuesWhichTheyHoldNow() {
        if (!supportsOrderingListProperty) {
            return;
        }
        final PropertyKey gender = makeKey("gender", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        final PropertyKey names = mgmt.makePropertyKey("names").dataType(String.class).cardinality(Cardinality.LIST)
            .make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(gender, getStringMapping()).addKey(age)
            .addKey(names, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex two = tx.addVertex("gender", "female", "age", 20);
        two.property(VertexProperty.Cardinality.list, "names", "a");
        two.property(VertexProperty.Cardinality.list, "names", "b");
        final JanusGraphVertex one = tx.addVertex("gender", "female", "age", 30);
        one.property(VertexProperty.Cardinality.list, "names", "c");
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        //The index has two, of a and b, after one, of c, descending, and before it ascending
        g.V(two.id()).property(VertexProperty.Cardinality.list, "names", "z").iterate();
        g.V(one.id()).property(VertexProperty.Cardinality.list, "names", "0").iterate();
        assertEquals(Arrays.asList(two.id(), one.id()),
            g.V().has("gender", "female").order().by("names", desc).id().toList());
        assertEquals(Arrays.asList(one.id(), two.id()),
            g.V().has("gender", "female").order().by("names", asc).id().toList());
        //An order key of one value which the transaction changed on a vertex with several values of the first
        g.V(two.id()).property("age", 40).iterate();
        assertEquals(Arrays.asList(two.id(), one.id()),
            g.V().has("gender", "female").order().by("names", desc).by("age").id().toList());
        tx.rollback();
    }

    /**
     * An order by a key of several values compares an element by the least of its values in an ascending order and by
     * the greatest in a descending one, as Elasticsearch, OpenSearch and Solr sort such a key. JanusGraph compares the
     * elements in the same way where it sorts them itself: the results of a composite index, or of a mixed index which
     * can't sort by such a key, as Lucene's can't, and the vertices which a transaction added or changed, which it
     * merges with those of the index, as it merges the results of the branches of an or(). An element without a value
     * of the key comes last in a query of the API, and a traversal's order leaves it out, as TinkerPop does.
     */
    @Test
    public void testOrderByAKeyOfSeveralValuesComparesItsLeastOrGreatestValue() {
        final PropertyKey gender = makeKey("gender", String.class);
        final PropertyKey uid = makeKey("uid", String.class);
        final PropertyKey names = mgmt.makePropertyKey("names").dataType(String.class).cardinality(Cardinality.LIST)
            .make();
        final PropertyKey scores = mgmt.makePropertyKey("scores").dataType(Integer.class).cardinality(Cardinality.SET)
            .make();
        mgmt.buildIndex("byUid", Vertex.class).addKey(uid).buildCompositeIndex();
        mgmt.buildIndex("mixed", Vertex.class).addKey(gender, getStringMapping()).addKey(names, getStringMapping())
            .addKey(scores).buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex two = tx.addVertex("gender", "female", "uid", "u2");
        two.property(VertexProperty.Cardinality.list, "names", "b");
        two.property(VertexProperty.Cardinality.list, "names", "d");
        two.property(VertexProperty.Cardinality.set, "scores", 5);
        two.property(VertexProperty.Cardinality.set, "scores", 1);
        final JanusGraphVertex one = tx.addVertex("gender", "female", "uid", "u1");
        one.property(VertexProperty.Cardinality.list, "names", "c");
        one.property(VertexProperty.Cardinality.set, "scores", 3);
        final JanusGraphVertex none = tx.addVertex("gender", "female", "uid", "u3");
        final JanusGraphVertex other = tx.addVertex("gender", "male", "uid", "u4");
        other.property(VertexProperty.Cardinality.list, "names", "a");
        other.property(VertexProperty.Cardinality.list, "names", "z");
        tx.commit();
        newTx();

        //two comes before one in either direction: by b before c, and by d before c; by 1 before 3, and by 5 before 3
        final List<Object> expected = Arrays.asList(two.id(), one.id(), none.id());
        final List<Object> withValues = expected.subList(0, 2);
        for (final org.apache.tinkerpop.gremlin.process.traversal.Order order : Arrays.asList(asc, desc)) {
            final String message = order.toString();
            assertEquals(expected, vertexIds(tx.query().has("gender", "female").orderBy("names", order)), message);
            assertEquals(expected, vertexIds(tx.query().has("gender", "female").orderBy("scores", order)), message);
            assertEquals(expected, vertexIds(tx.query().has("uid", Contain.IN, Arrays.asList("u1", "u2", "u3"))
                .orderBy("names", order)), message);
            if (supportsOrderingListProperty) {
                assertEquals(withValues,
                    tx.traversal().V().has("gender", "female").order().by("names", order).id().toList(), message);
                assertEquals(withValues, tx.traversal().V().or(__.has("uid", "u1"), __.has("uid", "u2"),
                    __.has("uid", "u3")).order().by("names", order).id().toList(), message);
            }
        }

        //The transaction makes other, of a and z, match the query, and gives one, of c, the value e
        tx.traversal().V(other.id()).property("gender", "female").iterate();
        tx.traversal().V(one.id()).property(VertexProperty.Cardinality.list, "names", "e").iterate();
        final List<Object> ascending = Arrays.asList(other.id(), two.id(), one.id(), none.id());
        final List<Object> descending = Arrays.asList(other.id(), one.id(), two.id(), none.id());
        assertEquals(ascending, vertexIds(tx.query().has("gender", "female").orderBy("names", asc)));
        assertEquals(descending, vertexIds(tx.query().has("gender", "female").orderBy("names", desc)));
        assertEquals(descending.subList(0, 2),
            vertexIds(tx.query().has("gender", "female").orderBy("names", desc).limit(2)));
        assertEquals(ascending, vertexIds(tx.query().has("uid", Contain.IN, Arrays.asList("u1", "u2", "u3", "u4"))
            .orderBy("names", asc)));
        if (supportsOrderingListProperty) {
            final GraphTraversalSource g = tx.traversal();
            assertEquals(ascending.subList(0, 3), g.V().has("gender", "female").order().by("names", asc).id().toList());
            assertEquals(descending.subList(0, 3),
                g.V().has("gender", "female").order().by("names", desc).id().toList());
            assertEquals(descending.subList(0, 2),
                g.V().has("gender", "female").order().by("names", desc).limit(2).id().toList());
        }
        tx.rollback();
    }

    /**
     * A mixed index isn't given an order by a key which its backend can't sort by, and JanusGraph sorts the results
     * itself: none of JanusGraph's index backends sorts by a string key of TEXT mapping, which DEFAULT is for strings,
     * as it holds the words of the strings rather than the strings. That holds for an order by such a key and by one
     * which the index can sort by, either way round, too. An order by a TEXTSTRING key is still sorted by the index, by
     * its whole strings. The traversals return what a TinkerGraph which holds the same vertices returns, also next to a
     * text predicate which the index answers, and in a transaction which changes the vertices.
     */
    @Test
    public void testOrderByATextKeyIsSortedByJanusGraph() {
        if (!indexFeatures.supportsStringMapping(Mapping.TEXT)) {
            return;
        }
        final boolean textString = indexFeatures.supportsStringMapping(Mapping.TEXTSTRING);
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey title = makeKey("title", String.class);
        final PropertyKey note = makeKey("note", String.class);
        final PropertyKey heading = makeKey("heading", String.class);
        makeKey("uid", Integer.class);
        //A title of TEXT mapping, a note of the DEFAULT one, and a heading, which holds the title, of TEXTSTRING
        final JanusGraphManagement.IndexBuilder mixed = mgmt.buildIndex("mixed", Vertex.class)
            .addKey(kind, getStringMapping()).addKey(title, Mapping.TEXT.asParameter()).addKey(note);
        if (textString) {
            mixed.addKey(heading, Mapping.TEXTSTRING.asParameter());
        }
        mixed.buildMixedIndex(INDEX);
        finishSchema();

        final GraphTraversalSource reference = TinkerGraph.open().traversal();
        //uid, kind, title and note: in mixed case, so that the order of the strings is none of the orders of their
        //words, which the index holds
        final Object[][] vertices = {{1, "p", "word of mouth", "some notes"}, {2, "p", "Zebra word", "More notes"},
            {3, "p", "a word apart", null}, {4, "p", null, "notes again"}, {5, "p", "big deal", "Notes on notes"},
            {6, "q", "another word", "extra notes"}, {7, "p", "word", "last notes"}};
        for (final Object[] vertex : vertices) {
            onBoth(reference, g -> {
                GraphTraversal<Vertex, Vertex> added = g.addV().property("uid", vertex[0]).property("kind", vertex[1]);
                if (vertex[2] != null) {
                    added = added.property("title", vertex[2]).property("heading", vertex[2]);
                }
                return vertex[3] == null ? added : added.property("note", vertex[3]);
            });
        }
        tx.commit();
        newTx();

        final List<Function<GraphTraversalSource, GraphTraversal<?, ?>>> traversals = new ArrayList<>(Arrays.asList(
            g -> g.V().has("kind", "p").order().by("title"),
            g -> g.V().has("kind", "p").order().by("title", desc),
            g -> g.V().has("kind", "p").order().by("title").limit(2),
            g -> g.V().has("kind", "p").order().by("title", desc).limit(2),
            g -> g.V().has("kind", "p").order().by("note").limit(3),
            g -> g.V().has("kind", "p").order().by("note", desc).range(1, 3),
            g -> g.V().has("kind", "p").order().by("title").by("note"),
            //by a key which the index can sort by and one which it can't, either way round
            g -> g.V().has("title", Text.textContains("word")).order().by("kind", desc).by("title"),
            g -> g.V().has("kind", "p").order().by("title", desc).by("kind").limit(3),
            g -> g.V().has("kind", "p").order().by("title").count(),
            g -> g.V().has("title", Text.textContains("word")).order().by("title"),
            g -> g.V().has("title", Text.textContains("word")).order().by("title", desc).limit(2),
            g -> g.V().has("note", Text.textContains("notes")).order().by("note", desc).limit(3)));
        if (textString) {
            traversals.addAll(Arrays.asList(
                g -> g.V().has("kind", "p").order().by("heading"),
                g -> g.V().has("kind", "p").order().by("heading", desc).limit(2),
                g -> g.V().has("heading", Text.textContains("word")).order().by("heading").limit(3)));
        }
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : traversals) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(tx.traversal())),
                traversal.apply(reference).toString());
        }
        //The index sorts only the order by the TEXTSTRING key, as a new transaction's profile shows
        tx.rollback();
        newTx();
        final GraphTraversalSource g = tx.traversal();
        assertFalse(indexSortsBy(g.V().has("kind", "p").order().by("title").limit(2), "title"));
        assertFalse(indexSortsBy(g.V().has("kind", "p").order().by("note", desc), "note"));
        assertFalse(indexSortsBy(g.V().has("title", Text.textContains("word")).order().by("title"), "title"));
        assertFalse(indexSortsBy(g.V().has("title", Text.textContains("word")).order().by("kind", desc).by("title"),
            "kind"));
        if (textString) {
            assertTrue(indexSortsBy(g.V().has("kind", "p").order().by("heading").limit(2), "heading"));
        }
        tx.rollback();

        //A transaction adds a vertex, gives one a title and takes another one's, and changes a title and a note
        newTx();
        onBoth(reference, g2 -> g2.addV().property("uid", 8).property("kind", "p").property("title", "Alpha word")
            .property("heading", "Alpha word").property("note", "new notes"));
        onBoth(reference, g2 -> g2.V().has("uid", 4).property("title", "word play").property("heading", "word play"));
        onBoth(reference, g2 -> g2.V().has("uid", 7).properties("title", "heading").drop());
        onBoth(reference, g2 -> g2.V().has("uid", 2).property("title", "zebra crossing")
            .property("heading", "zebra crossing"));
        onBoth(reference, g2 -> g2.V().has("uid", 5).property("note", "a note"));
        for (final Function<GraphTraversalSource, GraphTraversal<?, ?>> traversal : traversals) {
            assertEquals(results(traversal.apply(reference)), results(traversal.apply(tx.traversal())),
                "in a transaction: " + traversal.apply(reference));
        }
        tx.rollback();
    }

    //Whether a mixed index sorts the traversal's results by the key, as the order of its query in the profile shows
    protected static boolean indexSortsBy(GraphTraversal<?, ?> traversal, String key) {
        final List<String> queries = new ArrayList<>();
        for (final Metrics metrics : traversal.profile().next().getMetrics()) {
            collectBackendQueries(metrics, queries);
        }
        //Solr's field names may carry the suffix of a dynamic field
        final String pattern = "(?s).*\\b(ASC|DESC)\\(" + key + "(_[a-z]+)?\\).*";
        return queries.stream().anyMatch(query -> query.matches(pattern));
    }

    /**
     * An index selection strategy may hold an index to sort the results by a key which the index's backend can't sort
     * by, which the index then isn't given: a key of several values, as Lucene can't sort by one, or a string key of
     * TEXT mapping, as no backend can, as one which decides by the deprecated
     * IndexSelectionUtil.indexCoversOrder(MixedIndexType, OrderList) does. JanusGraph sorts the results itself.
     */
    @Test
    public void testResultsWhichAStrategyHoldsSortedByAnIndexWithoutTheOrderAreSortedInMemory() {
        clopen(option(INDEX_SELECT_STRATEGY), DeprecatedOrderCoverageIndexSelectionStrategy.class.getName());
        final PropertyKey gender = makeKey("gender", String.class);
        makeKey("uid", String.class);
        final PropertyKey names = mgmt.makePropertyKey("names").dataType(String.class).cardinality(Cardinality.LIST)
            .make();
        final PropertyKey title = makeKey("title", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(gender, getStringMapping()).addKey(names, getStringMapping())
            .addKey(title, getTextMapping()).buildMixedIndex(INDEX);
        finishSchema();
        tx.addVertex("gender", "female", "uid", "d");
        tx.addVertex("gender", "female", "uid", "c", "title", "a word")
            .property(VertexProperty.Cardinality.list, "names", "n");
        final JanusGraphVertex b = tx.addVertex("gender", "female", "uid", "b", "title", "about it");
        b.property(VertexProperty.Cardinality.list, "names", "b");
        b.property(VertexProperty.Cardinality.list, "names", "z");
        final JanusGraphVertex a = tx.addVertex("gender", "female", "uid", "a", "title", "Hello world");
        a.property(VertexProperty.Cardinality.list, "names", "m");
        a.property(VertexProperty.Cardinality.list, "names", "a");
        tx.commit();
        newTx();

        for (final org.apache.tinkerpop.gremlin.process.traversal.Order order : Arrays.asList(asc, desc)) {
            final List<Object> uids = new ArrayList<>();
            tx.query().has("gender", "female").orderBy("names", order).vertices()
                .forEach(v -> uids.add(v.value("uid")));
            //by a, b, n, and no name ascending; by z, n, m, and no name descending
            assertEquals(order == asc ? Arrays.asList("a", "b", "c", "d") : Arrays.asList("b", "c", "a", "d"), uids,
                order.toString());
            uids.clear();
            tx.query().has("gender", "female").orderBy("title", order).vertices()
                .forEach(v -> uids.add(v.value("uid")));
            //by the whole titles, and no title last
            assertEquals(order == asc ? Arrays.asList("a", "c", "b", "d") : Arrays.asList("b", "c", "a", "d"), uids,
                order.toString());
        }
    }

    /**
     * An index selection strategy may give the index which it holds to sort the results only part of the query's
     * order, as one which gives it only the first key of the order does: the index then sorts the ties of that key in
     * its own order. JanusGraph sorts such results itself.
     */
    @Test
    public void testResultsWhichAStrategyHoldsSortedByAnIndexGivenPartOfTheOrderAreSortedInMemory() {
        clopen(option(INDEX_SELECT_STRATEGY), PartialOrderIndexSelectionStrategy.class.getName());
        final PropertyKey gender = makeKey("gender", String.class);
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey age = makeKey("age", Integer.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(gender, getStringMapping()).addKey(name, getStringMapping())
            .addKey(age).buildMixedIndex(INDEX);
        finishSchema();
        for (final int years : new int[] {3, 1, 2}) {
            tx.addVertex("gender", "female", "name", "a", "age", years);
        }
        tx.addVertex("gender", "female", "name", "b", "age", 0);
        tx.commit();
        newTx();

        //The index holds the ties of the name a in an order of its own, which can't be both that of their ages and its
        //reverse
        for (final org.apache.tinkerpop.gremlin.process.traversal.Order order : Arrays.asList(asc, desc)) {
            final List<Object> ages = new ArrayList<>();
            tx.query().has("gender", "female").orderBy("name", asc).orderBy("age", order).vertices()
                .forEach(v -> ages.add(v.value("age")));
            assertEquals(order == asc ? Arrays.asList(1, 2, 3, 0) : Arrays.asList(3, 2, 1, 0), ages, order.toString());
            //also where the index answers a traversal's order without a condition, which requires the order keys
            assertEquals(ages, tx.traversal().V().order().by("name", asc).by("age", order).values("age").toList(),
                order.toString());
        }
    }

    /**
     * An edge holds one value of a key at most, also of one declared to hold several, so an order of edges by such a
     * key is folded into the query on every index backend, and sorted by JanusGraph where the index backend can't sort
     * by a key of several values, as Lucene's can't. Without a condition, the order reads the index where its backend
     * sorts by such a key, and every edge otherwise.
     */
    @Test
    public void testOrderOfEdgesByAKeyDeclaredToHoldSeveralValues() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey weights = mgmt.makePropertyKey("weights").dataType(Integer.class)
            .cardinality(Cardinality.LIST).make();
        mgmt.makeEdgeLabel("road").multiplicity(Multiplicity.MULTI).make();
        mgmt.buildIndex("edges", Edge.class).addKey(kind, getStringMapping()).addKey(weights).buildMixedIndex(INDEX);
        finishSchema();
        final Vertex from = tx.addVertex();
        final Vertex to = tx.addVertex();
        for (final int weight : new int[] {3, 1, 2}) {
            from.addEdge("road", to, "kind", "paved", "weights", weight);
        }
        from.addEdge("road", to, "kind", "paved");
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        assertEquals(Arrays.asList(1, 2, 3),
            g.E().has("kind", "paved").order().by("weights", asc).values("weights").toList());
        assertEquals(Arrays.asList(3, 2, 1),
            g.E().has("kind", "paved").order().by("weights", desc).values("weights").toList());
        assertEquals(Arrays.asList(1, 2, 3), g.E().order().by("weights", asc).values("weights").toList());
        assertEquals(Arrays.asList(3, 2, 1), g.E().order().by("weights", desc).values("weights").toList());
        assertReadsMixedIndexWhereItSorts(supportsOrderingListProperty, g.E().order().by("weights", asc),
            "[(weights <> null)][ASC(weights)]:edges");
        final List<Object> weightsOfEdges = new ArrayList<>();
        tx.query().has("kind", "paved").orderBy("weights", asc).edges()
            .forEach(edge -> weightsOfEdges.add(edge.valueOrNull(weights)));
        assertEquals(Arrays.asList(1, 2, 3, null), weightsOfEdges);
        weightsOfEdges.clear();
        tx.query().has("kind", "paved").orderBy("weights", desc).edges()
            .forEach(edge -> weightsOfEdges.add(edge.valueOrNull(weights)));
        assertEquals(Arrays.asList(3, 2, 1, null), weightsOfEdges);
    }

    private static List<Object> vertexIds(JanusGraphQuery<?> query) {
        final List<Object> ids = new ArrayList<>();
        query.vertices().forEach(vertex -> ids.add(vertex.id()));
        return ids;
    }

    //A disjunction, which an index that takes any condition is given whole, finds the vertices which the transaction's
    //changes made match too
    @Test
    public void testTransactionFindsVerticesOfADisjunctionWhichItsChangesMadeMatch() {
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey tag = makeKey("tag", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(name, getStringMapping()).addKey(tag, getStringMapping())
            .buildMixedIndex(INDEX);
        finishSchema();

        final Object bob = tx.addVertex("name", "bob").id();
        final Object renamed = tx.addVertex("name", "alice").id();
        tx.addVertex("name", "carol");
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        g.V(renamed).property("name", "bob").property("tag", "t2").iterate();
        final Object added = g.addV().property("tag", "t").next().id();
        assertEquals(new HashSet<>(Arrays.asList(bob, renamed, added)),
            new HashSet<>(g.V().or(__.has("name", "bob"), __.has("tag", "t")).id().toList()));
        assertEquals(new HashSet<>(Arrays.asList(renamed, added)),
            new HashSet<>(g.V().or(__.has("name", "bob").has("tag", "t2"), __.has("tag", "t")).id().toList()));
        tx.rollback();
    }

    //An index may answer a not-equal by leaving out the elements which hold the value, as the vertex did before the
    //transaction: a query in the transaction finds a vertex once the transaction removed the value
    @Test
    public void testTransactionFindsAVertexWhichARemovalMadeMatch() {
        if (!indexFeatures.supportsCardinality(Cardinality.SET)) {
            return;
        }
        final PropertyKey tags = mgmt.makePropertyKey("tags").dataType(String.class).cardinality(Cardinality.SET)
            .make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(tags, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex vertex = tx.addVertex();
        vertex.property(VertexProperty.Cardinality.set, "tags", "red");
        vertex.property(VertexProperty.Cardinality.set, "tags", "blue");
        final Object id = vertex.id();
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        g.V(id).properties("tags").hasValue("red").drop().iterate();
        assertEquals(Collections.singletonList(id), g.V().has("tags", P.neq("red")).id().toList());
        tx.rollback();
    }

    //Where the new elements of an ordered query in the transaction fill its limit, the index is read only for the
    //elements whose value of the first order key doesn't come after that of the last of them within the limit, as no
    //other element can come within it. Ties at that value are read, as a later order key decides between them. A query
    //whose new elements don't fill the limit reads the index whole, as does one whose last new element within the limit
    //has a string value which the indexes may compare otherwise than memory. A traversal leaves out the elements
    //without a value, which a query of the transaction keeps, last
    @Test
    public void testTransactionReadsTheIndexOnlyUpToItsLastNewValueWithinTheLimit() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey age = makeKey("age", Long.class);
        final PropertyKey name = makeKey("name", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(age)
            .addKey(name, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final List<Object> ids = new ArrayList<>();
        for (long i = 1; i <= 18; i++) {
            ids.add(tx.addVertex("kind", "x", "age", i, "name", "n" + i).id());
        }
        tx.addVertex("kind", "x", "name", "none");
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        g.V(ids.get(0)).property("age", 30L).iterate();
        g.V(ids.get(1)).property("age", 18L).iterate();
        g.V(ids.get(2)).property("age", 18L).iterate();
        //The three changed vertices fill the limit, the last of them at 18, as is a vertex which the index holds
        final Supplier<GraphTraversal<Vertex, Vertex>> byAgeDesc = () -> g.V().has("kind", "x").order().by("age", desc);
        assertTrue(readsIndexWith(byAgeDesc.get().limit(3), "age >= 18"));
        assertEquals(Arrays.asList(30L, 18L, 18L), values(byAgeDesc.get().limit(3), "age"));
        //A later order key decides between the ties: the index's vertex of 18 comes before the changed ones
        assertTrue(readsIndexWith(byAgeDesc.get().by("name", asc).limit(2), "age >= 18"));
        assertEquals(Arrays.asList("n1", "n18"), values(byAgeDesc.get().by("name", asc).limit(2), "name"));
        //An ascending order reads the elements up to the value
        assertTrue(readsIndexWith(g.V().has("kind", "x").order().by("age", asc).limit(3), "age <= 30"));
        assertEquals(Arrays.asList(4L, 5L, 6L), values(g.V().has("kind", "x").order().by("age", asc).limit(3), "age"));
        //Too few new elements for the limit
        assertFalse(readsIndexWith(byAgeDesc.get().limit(4), "age >= "));
        assertEquals(Arrays.asList(30L, 18L, 18L, 18L), values(byAgeDesc.get().limit(4), "age"));
        //New elements without a value, which the traversal leaves out, so that three new elements don't fill a limit of
        //5, while a query of the transaction places them after the others
        g.addV().property("kind", "x").iterate();
        g.addV().property("kind", "x").iterate();
        assertEquals(Arrays.asList(30L, 18L, 18L), values(byAgeDesc.get().limit(3), "age"));
        assertFalse(readsIndexWith(byAgeDesc.get().limit(5), "age >= "));
        assertEquals(Arrays.asList(30L, 18L, 18L, 18L, 17L), values(byAgeDesc.get().limit(5), "age"));
        final List<Object> ages = new ArrayList<>();
        tx.query().has("kind", "x").orderBy("age", desc).limit(21).vertices()
            .forEach(vertex -> ages.add(valueOf(vertex, "age")));
        assertEquals(Arrays.asList(30L, 18L, 18L, 18L, 17L), ages.subList(0, 5));
        assertEquals(Arrays.asList(4L, null, null, null), ages.subList(17, 21));
        //A string value, and one which memory compares otherwise than an index may
        g.V(ids.get(3)).property("name", "zz").iterate();
        g.V(ids.get(4)).property("name", "zy").iterate();
        final Supplier<GraphTraversal<Vertex, Vertex>> byNameDesc =
            () -> g.V().has("kind", "x").order().by("name", desc);
        assertTrue(readsIndexWith(byNameDesc.get().limit(2), "name >= zy"));
        assertEquals(Arrays.asList("zz", "zy"), values(byNameDesc.get().limit(2), "name"));
        g.V(ids.get(5)).property("name", "\uD800").iterate();
        assertFalse(readsIndexWith(byNameDesc.get().limit(1), "name >= "));
        assertEquals(Collections.singletonList("\uD800"), values(byNameDesc.get().limit(1), "name"));
        //A string from U+10000, an emoji, which memory places before a surrogate out of its pair of a lower unit: its
        //descending range starts at U+FFFD
        g.V(ids.get(6)).property("name", "\uD83D\uDE00").iterate();
        assertTrue(readsIndexWith(byNameDesc.get().limit(1), "name >= \uFFFD"));
        assertEquals(Collections.singletonList("\uD83D\uDE00"), values(byNameDesc.get().limit(1), "name"));
        tx.rollback();

        //A transaction whose queries the metrics of a group observe reads the index the same way
        final JanusGraphTransaction observed = graph.buildTransaction().groupName("bounded").start();
        try {
            final GraphTraversalSource og = observed.traversal();
            og.V(ids.get(0)).property("age", 30L).iterate();
            og.V(ids.get(1)).property("age", 18L).iterate();
            og.V(ids.get(2)).property("age", 18L).iterate();
            assertTrue(readsIndexWith(og.V().has("kind", "x").order().by("age", desc).limit(3), "age >= 18"));
            assertEquals(Arrays.asList(30L, 18L, 18L),
                values(og.V().has("kind", "x").order().by("age", desc).limit(3), "age"));
        } finally {
            observed.rollback();
        }
    }

    //The same for a query of edges, whose new ones fill its limit
    @Test
    public void testTransactionReadsTheEdgeIndexOnlyUpToItsLastNewValueWithinTheLimit() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey weight = makeKey("weight", Long.class);
        mgmt.makeEdgeLabel("link").make();
        mgmt.buildIndex("edges", Edge.class).addKey(kind, getStringMapping()).addKey(weight)
            .buildMixedIndex(INDEX);
        finishSchema();

        final JanusGraphVertex from = tx.addVertex();
        final JanusGraphVertex to = tx.addVertex();
        for (long i = 1; i <= 10; i++) {
            from.addEdge("link", to, "kind", "x", "weight", i);
        }
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        final Vertex newFrom = g.V(from.id()).next();
        final Vertex newTo = g.V(to.id()).next();
        for (long i = 20; i <= 24; i++) {
            newFrom.addEdge("link", newTo, "kind", "x", "weight", i);
        }
        //A changed edge comes once, where its new weight goes
        g.E().has("kind", "x").has("weight", 10L).property("weight", 22L).iterate();
        assertTrue(readsIndexWith(g.E().has("kind", "x").order().by("weight", desc).limit(4), "weight >= 22"));
        assertEquals(Arrays.asList(24L, 23L, 22L, 22L),
            values(g.E().has("kind", "x").order().by("weight", desc).limit(4), "weight"));
        assertEquals(Arrays.asList(24L, 23L, 22L, 22L, 21L, 20L, 9L),
            values(g.E().has("kind", "x").order().by("weight", desc).limit(7), "weight"));
        tx.rollback();
    }

    //An unordered query in the transaction takes the new elements which match it first: where they fill the limit, the
    //index isn't read at all; otherwise the rest comes from the index, which leaves out the elements that the new ones
    //stand for
    @Test
    public void testTransactionTakesItsMatchingElementsBeforeTheIndex() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey age = makeKey("age", Long.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(age).buildMixedIndex(INDEX);
        finishSchema();

        final List<Object> ids = new ArrayList<>();
        for (long i = 1; i <= 10; i++) {
            ids.add(tx.addVertex("kind", "x", "age", i).id());
        }
        final Object stored = tx.addVertex("kind", "x", "age", 45L).id();
        final Object restored = tx.addVertex("kind", "x", "age", 46L).id();
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        final Set<Object> matching = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            g.V(ids.get(i)).property("age", 50L + i).iterate();
            matching.add(ids.get(i));
        }
        //The index still returns this one, under its old age
        g.V(restored).property("age", 70L).iterate();
        matching.add(restored);
        matching.add(g.addV().property("kind", "x").property("age", 60L).next().id());
        final Supplier<GraphTraversal<Vertex, Vertex>> older = () -> g.V().has("kind", "x").has("age", P.gt(40L));
        assertNoBackendHit(older.get().limit(3).profile().next());
        final List<Object> three = older.get().limit(3).id().toList();
        assertEquals(3, three.size());
        assertTrue(matching.containsAll(three));
        matching.add(stored);
        assertBackendHit(older.get().limit(10).profile().next());
        final List<Object> all = older.get().limit(10).id().toList();
        assertEquals(matching.size(), all.size());
        assertEquals(matching, new HashSet<>(all));
        tx.rollback();
    }

    //The index is read whole, without a range on the first order key, where a range may leave out elements which
    //memory orders before the bound: in a descending order of decimals, which puts NaN first, where no range holds it,
    //and from a string with a surrogate out of its pair, which no index holds as it is, while memory places it after
    //U+FFFF. An ascending order of decimals takes the range
    @Test
    public void testTransactionReadsTheIndexWholeWhereItMayCompareOtherwise() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey score = makeKey("score", Double.class);
        final PropertyKey name = makeKey("name", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(score)
            .addKey(name, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        for (int i = 1; i <= 10; i++) {
            tx.addVertex("kind", "x", "score", (double) i, "name", "n" + i);
        }
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        g.addV().property("kind", "x").property("score", 20.0).iterate();
        g.addV().property("kind", "x").property("score", 30.0).iterate();
        assertFalse(readsIndexWith(g.V().has("kind", "x").order().by("score", desc).limit(2), "score >= "));
        assertEquals(Arrays.asList(30.0, 20.0),
            values(g.V().has("kind", "x").order().by("score", desc).limit(2), "score"));
        g.addV().property("kind", "x").property("score", -5.0).iterate();
        g.addV().property("kind", "x").property("score", -6.0).iterate();
        assertTrue(readsIndexWith(g.V().has("kind", "x").order().by("score", asc).limit(2), "score <= -5.0"));
        assertEquals(Arrays.asList(-6.0, -5.0),
            values(g.V().has("kind", "x").order().by("score", asc).limit(2), "score"));
        g.addV().property("kind", "x").property("name", "\uD800").iterate();
        assertFalse(readsIndexWith(g.V().has("kind", "x").order().by("name", desc).limit(1), "name >= "));
        assertEquals(Collections.singletonList("\uD800"),
            values(g.V().has("kind", "x").order().by("name", desc).limit(1), "name"));
        assertFalse(readsIndexWith(g.V().has("kind", "x").order().by("name", asc).limit(1), "name <= "));
        assertEquals(Collections.singletonList("n1"),
            values(g.V().has("kind", "x").order().by("name", asc).limit(1), "name"));
        tx.rollback();
    }

    //Strings from U+E000 and from U+10000, surrogate pairs which UTF-16 units put below U+E000, are ranged in the
    //order of their code points, in which memory and the indexes compare them: the ascending range of an emoji holds
    //U+FFFF, and the descending range of U+E000 holds an emoji. The descending range of a string with a character from
    //U+FFFD up starts at U+FFFD in place of the first of them
    @Test
    public void testTransactionReadsTheIndexUpToAStringBeyondTheSurrogatesInCodePointOrder() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey name = makeKey("name", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(name, getStringMapping())
            .buildMixedIndex(INDEX);
        finishSchema();

        tx.addVertex("kind", "x", "name", "\uFFFF");
        tx.addVertex("kind", "x", "name", "\uD83D\uDE01");
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        g.addV().property("kind", "x").property("name", "\uE000").iterate();
        g.addV().property("kind", "x").property("name", "\uD83D\uDE00").iterate();
        final Supplier<GraphTraversal<Vertex, Vertex>> byNameAsc = () -> g.V().has("kind", "x").order().by("name", asc);
        final Supplier<GraphTraversal<Vertex, Vertex>> byNameDesc =
            () -> g.V().has("kind", "x").order().by("name", desc);
        assertTrue(readsIndexWith(byNameAsc.get().limit(2), "name <= \uD83D\uDE00"));
        assertEquals(Arrays.asList("\uE000", "\uFFFF"), values(byNameAsc.get().limit(2), "name"));
        assertTrue(readsIndexWith(byNameDesc.get().limit(2), "name >= \uE000"));
        assertEquals(Arrays.asList("\uD83D\uDE01", "\uD83D\uDE00"), values(byNameDesc.get().limit(2), "name"));
        assertTrue(readsIndexWith(byNameDesc.get().limit(1), "name >= \uFFFD"));
        assertEquals(Collections.singletonList("\uD83D\uDE01"), values(byNameDesc.get().limit(1), "name"));
        tx.rollback();
    }

    //A string with a surrogate out of its pair isn't valid UTF-16, and no index holds such a surrogate as it is, while
    //memory places it after U+FFFF, by its unit among the characters from U+10000. Lucene and Solr hold it as U+FFFD,
    //below U+FFFE, U+FFFF and the characters from U+10000, so the descending range of a string with a character from
    //U+FFFD up starts at U+FFFD in place of the first of them: limit(1), which takes that range, returns what the query
    //without a limit returns first. There, memory places the stored string of U+DC00 before the new U+FFFE, and before
    //the new U+1F600, whose first unit comes below the surrogates of the stored strings. Elasticsearch 9.5 holds such
    //a surrogate as a question mark, below the letters, where the stored strings of the surrogates come after the rest
    @Test
    public void testTransactionRangeKeepsTheResultsOfADescendingOrderWithAStoredUnpairedSurrogate() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey name = makeKey("name", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(name, getStringMapping())
            .buildMixedIndex(INDEX);
        finishSchema();

        tx.addVertex("kind", "x", "name", "a");
        tx.addVertex("kind", "x", "name", "\uDBFF");
        tx.addVertex("kind", "x", "name", "\uDC00b");
        tx.commit();

        for (final String added : Arrays.asList("\uFFFE", "\uD83D\uDE00")) {
            newTx();
            final GraphTraversalSource g = tx.traversal();
            g.addV().property("kind", "x").property("name", added).iterate();
            final Supplier<GraphTraversal<Vertex, Vertex>> byNameDesc =
                () -> g.V().has("kind", "x").order().by("name", desc);
            assertTrue(readsIndexWith(byNameDesc.get().limit(1), "name >= \uFFFD"), codeUnits(added));
            final List<Object> all = values(byNameDesc.get(), "name");
            assertEquals(4, all.size(), codeUnits(all));
            assertEquals(codeUnits(all.subList(0, 1)), codeUnits(values(byNameDesc.get().limit(1), "name")));
            tx.rollback();
        }
    }

    //JanusGraph's Lucene backend, OpenSearch 2 and Elasticsearch 6 to 8 can't build a range from a lower bound of more
    //than 1,000 UTF-8 bytes up to the greatest string, and Solr takes a query in a URL of at most 8 KB. A range from a
    //last new value of 1,000 bytes takes it whole. The descending range from a longer one starts at its longest prefix
    //of whole characters within 1,000 bytes, and no ascending range is taken from it. Either way, the query returns
    //what it returns without a limit first
    @Test
    public void testTransactionRangesFromALastNewValueOfMoreThanAThousandBytes() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey name = makeKey("name", String.class);
        final PropertyKey title = makeKey("title", String.class);
        final boolean textString = indexFeatures.supportsStringMapping(Mapping.TEXTSTRING);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(name, getStringMapping())
            .addKey(title, textString ? Mapping.TEXTSTRING.asParameter() : getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final String stored = "w".repeat(1000) + "x";
        tx.addVertex("kind", "x", "name", stored, "title", stored);
        tx.addVertex("kind", "x", "name", "a", "title", "a");
        tx.commit();

        //1,000 bytes and more: ASCII, and characters of three bytes below and above the surrogates, 333 of which make
        //999 bytes
        for (final String added : Arrays.asList("w".repeat(1000), "w".repeat(1001), "\u4E2D".repeat(400),
                "\uE000".repeat(400))) {
            final boolean whole = added.length() == 1000;
            final String prefix = whole ? added : added.substring(0, added.charAt(0) == 'w' ? 1000 : 333);
            for (final String key : Arrays.asList("name", "title")) {
                newTx();
                final GraphTraversalSource g = tx.traversal();
                g.addV().property("kind", "x").property(key, added).iterate();
                final Supplier<GraphTraversal<Vertex, Vertex>> byKeyDesc =
                    () -> g.V().has("kind", "x").order().by(key, desc);
                final Supplier<GraphTraversal<Vertex, Vertex>> byKeyAsc =
                    () -> g.V().has("kind", "x").order().by(key, asc);
                final String message = key + ", " + added.length() + " of " + codeUnits(added.substring(0, 1));
                assertTrue(readsIndexWith(byKeyDesc.get().limit(1), key + " >= " + prefix), message);
                assertEquals(values(byKeyDesc.get(), key).subList(0, 1), values(byKeyDesc.get().limit(1), key),
                    message);
                assertEquals(whole, readsIndexWith(byKeyAsc.get().limit(1), key + " <= "), message);
                assertEquals(values(byKeyAsc.get(), key).subList(0, 1), values(byKeyAsc.get().limit(1), key),
                    message);
                tx.rollback();
            }
        }
    }

    //A key mapped as TEXTSTRING is ranged by the field of its whole strings, which the index sorts it by, rather than
    //by its text field, which holds its words in lower case: a range of words would find no stored title up to Long
    //Zed, and leave out ~Tilde Title, whose words come below zz top, from the range down to it
    @Test
    public void testTransactionReadsTheIndexOfADualMappedKeyOnlyUpToItsLastNewValueWithinTheLimit() {
        if (!indexFeatures.supportsStringMapping(Mapping.TEXTSTRING)) {
            return;
        }
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey title = makeKey("title", String.class);
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping())
            .addKey(title, Mapping.TEXTSTRING.asParameter()).buildMixedIndex(INDEX);
        finishSchema();

        for (final String stored : Arrays.asList("Long John Don", "Long Little Lewis", "Middle Sister Mabel",
                "big brother bob", "Zed", "~Tilde Title")) {
            tx.addVertex("kind", "x", "title", stored);
        }
        tx.commit();
        newTx();

        final GraphTraversalSource g = tx.traversal();
        for (final String added : Arrays.asList("Long Yan", "Long Zed", "zz top", "zz top 2")) {
            g.addV().property("kind", "x").property("title", added).iterate();
        }
        final Supplier<GraphTraversal<Vertex, Vertex>> byTitleAsc =
            () -> g.V().has("kind", "x").order().by("title", asc);
        final Supplier<GraphTraversal<Vertex, Vertex>> byTitleDesc =
            () -> g.V().has("kind", "x").order().by("title", desc);
        assertTrue(readsIndexWith(byTitleAsc.get().limit(2), "title <= Long Zed"));
        assertEquals(Arrays.asList("Long John Don", "Long Little Lewis"), values(byTitleAsc.get().limit(2), "title"));
        assertTrue(readsIndexWith(byTitleAsc.get().limit(4), "title <= zz top 2"));
        assertEquals(Arrays.asList("Long John Don", "Long Little Lewis", "Long Yan", "Long Zed"),
            values(byTitleAsc.get().limit(4), "title"));
        assertTrue(readsIndexWith(byTitleDesc.get().limit(2), "title >= zz top"));
        assertEquals(Arrays.asList("~Tilde Title", "zz top 2"), values(byTitleDesc.get().limit(2), "title"));
        tx.rollback();
    }

    //An unordered query checks the transaction's new elements only once it reaches them, by which time the caller may
    //have changed the transaction: the edges it had when the query started come once each, however many it added
    //meanwhile, changing the queried key of the vertices the query is still to reach doesn't disturb it, and the
    //vertices it removed meanwhile aren't returned, other than one which the query had fetched ahead
    @Test
    public void testTransactionChangesWhileAnUnorderedQueryRuns() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey age = makeKey("age", Long.class);
        mgmt.makeEdgeLabel("link").make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(age).buildMixedIndex(INDEX);
        mgmt.buildIndex("edges", Edge.class).addKey(kind, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();

        final Object hub = tx.addVertex().id();
        final List<Object> ids = new ArrayList<>();
        for (long i = 1; i <= 6; i++) {
            ids.add(tx.addVertex("kind", "x", "age", i).id());
        }
        tx.commit();
        newTx();

        //The edges in the transaction bound to the thread, whose container of added relations isn't copied when read
        final Vertex from = graph.traversal().V(hub).next();
        final Set<Object> edges = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            edges.add(from.addEdge("link", from, "kind", "x").id());
        }
        final List<Object> returnedEdges = new ArrayList<>();
        for (final JanusGraphEdge edge : graph.query().has("kind", "x").edges()) {
            //A few edges, then enough for the container to grow
            final int added = returnedEdges.isEmpty() ? 3 : returnedEdges.size() == 1 ? 2000 : 0;
            for (int i = 0; i < added; i++) {
                from.addEdge("link", from, "kind", "x");
            }
            returnedEdges.add(edge.id());
        }
        assertEquals(edges.size(), returnedEdges.size());
        assertEquals(edges, new HashSet<>(returnedEdges));
        //There, changing the queried key of the vertices which the query is still to reach doesn't disturb it either
        final GraphTraversalSource bound = graph.traversal();
        for (int i = 0; i < ids.size(); i++) {
            bound.V(ids.get(i)).property("age", 60L + i).iterate();
        }
        final List<Object> changedMeanwhile = new ArrayList<>();
        for (final JanusGraphVertex vertex
                : graph.query().has("kind", "x").has("age", Cmp.GREATER_THAN, 55L).vertices()) {
            for (int i = 0; i < ids.size(); i++) {
                bound.V(ids.get(i)).property("age", 100L * (changedMeanwhile.size() + 1) + i).iterate();
            }
            changedMeanwhile.add(vertex.id());
        }
        assertEquals(ids.size(), changedMeanwhile.size());
        assertEquals(new HashSet<>(ids), new HashSet<>(changedMeanwhile));
        //Nor does removing the vertices which the query is still to reach, whose properties of the queried value go
        final List<Object> returnedThere = removedMeanwhile(graph.traversal(), graph.query(), ids);
        assertTrue(returnedThere.size() <= 2, returnedThere::toString);
        graph.tx().rollback();

        final List<Object> returnedVertices = removedMeanwhile(tx.traversal(), tx.query(), ids);
        assertTrue(returnedVertices.size() <= 2, returnedVertices::toString);
        tx.rollback();
    }

    //Sets age 50 on the vertices, then runs a query for them whose first result drops the others: returns what the
    //query returned, which the caller checks for the one it read ahead at most
    private static List<Object> removedMeanwhile(GraphTraversalSource g, JanusGraphQuery<?> query, List<Object> ids) {
        for (final Object id : ids) {
            g.V(id).property("age", 50L).iterate();
        }
        final List<Object> returned = new ArrayList<>();
        for (final JanusGraphVertex vertex : query.has("kind", "x").has("age", 50L).vertices()) {
            if (returned.isEmpty()) {
                for (final Object id : ids) {
                    if (!id.equals(vertex.id())) {
                        g.V(id).drop().iterate();
                    }
                }
            }
            returned.add(vertex.id());
        }
        return returned;
    }

    //Ordered and unordered queries in transactions with random changes return what a scan of every element which the
    //transaction sees finds: new and removed vertices, values raised, lowered, tied or removed, vertices which stop or
    //start matching, and new and changed edges; with one or two order keys, which leave out the elements without a
    //value of them, limits and offsets
    @Test
    public void testTransactionQueriesAgreeWithAScanOfTheirElements() {
        final PropertyKey kind = makeKey("kind", String.class);
        final PropertyKey num = makeKey("num", Long.class);
        final PropertyKey str = makeKey("str", String.class);
        final PropertyKey dbl = makeKey("dbl", Double.class);
        //Strings from both sides of the surrogates, of a STRING key and of a TEXTSTRING key of words in mixed case, in
        //the order of their code points
        final PropertyKey txt = makeKey("txt", String.class);
        final PropertyKey ekind = makeKey("ekind", String.class);
        final PropertyKey weight = makeKey("weight", Long.class);
        mgmt.makeEdgeLabel("link").make();
        mgmt.buildIndex("mixed", Vertex.class).addKey(kind, getStringMapping()).addKey(num)
            .addKey(str, getStringMapping()).addKey(dbl)
            .addKey(txt, indexFeatures.supportsStringMapping(Mapping.TEXTSTRING) ? Mapping.TEXTSTRING.asParameter()
                : getStringMapping())
            .buildMixedIndex(INDEX);
        mgmt.buildIndex("edges", Edge.class).addKey(ekind, getStringMapping()).addKey(weight)
            .buildMixedIndex(INDEX);
        finishSchema();

        for (int seed = 1; seed <= 20; seed++) {
            new RandomTransactionCheck(seed).run();
        }
    }

    //The values of the key of the elements which the traversal returns, null where an element has none
    private static List<Object> values(GraphTraversal<?, ? extends Element> traversal, String key) {
        final List<Object> values = new ArrayList<>();
        traversal.forEachRemaining(element -> values.add(valueOf(element, key)));
        return values;
    }

    //The UTF-16 units of the values' string form, brackets and commas included, which a surrogate out of its pair
    //doesn't garble when printed
    private static String codeUnits(Object values) {
        return String.valueOf(values).chars().mapToObj(Integer::toHexString).collect(Collectors.joining(" "));
    }

    //The element's value of the key, null where it has none
    private static Object valueOf(Element element, String key) {
        final Iterator<? extends Property<Object>> properties = element.properties(key);
        return properties.hasNext() ? properties.next().value() : null;
    }

    //Whether the traversal read its mixed index with the given condition, which its profile shows; a query which the
    //transaction ran before may come from its cache instead, so this profiles a query's first run
    private static boolean readsIndexWith(GraphTraversal<?, ?> traversal, String condition) {
        final List<String> queries = new ArrayList<>();
        for (final Metrics metrics : traversal.profile().next().getMetrics()) {
            collectBackendQueries(metrics, queries);
        }
        //Solr's field names may carry the suffix of a dynamic field
        final String[] parts = condition.split(" ", 2);
        final String pattern = "(?s).*\\b" + parts[0] + "(_[a-z]+)? " + java.util.regex.Pattern.quote(parts[1]) + ".*";
        return queries.stream().anyMatch(query -> query.matches(pattern));
    }

    private static void collectBackendQueries(Metrics metrics, List<String> queries) {
        if (QueryProfiler.BACKEND_QUERY.equals(metrics.getName())) {
            queries.add(String.valueOf(metrics.getAnnotation(QueryProfiler.QUERY_ANNOTATION)));
        }
        for (final Metrics nested : metrics.getNested()) {
            collectBackendQueries(nested, queries);
        }
    }

    /*
     * One round of testTransactionQueriesAgreeWithAScanOfTheirElements: vertices of a kind of the round's own, edges
     * between a few vertices of another, stored; a transaction which runs random queries, changes the elements at
     * random and runs them again, each compared with the elements which a scan of every element the transaction sees
     * finds, in the order which the query asks for, without those which have no value of an order key
     */
    private final class RandomTransactionCheck {
        private final Random random;
        private final int seed;
        private final String kind;
        private final List<Object> ids = new ArrayList<>();
        private final List<Object> hubIds = new ArrayList<>();
        private final long range;
        private final int vertices;

        private RandomTransactionCheck(int seed) {
            this.seed = seed;
            this.random = new Random(seed);
            this.kind = "k" + seed;
            this.vertices = 5 + random.nextInt(random.nextInt(4) == 0 ? 100 : 40);
            this.range = random.nextBoolean() ? Math.max(3, vertices / 5) : vertices * 20L;
        }

        private void run() {
            for (int i = 0; i < vertices + vertices / 4 + 1; i++) {
                final JanusGraphVertex vertex = tx.addVertex();
                vertex.property("kind", i < vertices ? kind : kind + "n");
                setOrRemove(vertex, "num", randomNum());
                setOrRemove(vertex, "str", randomStr());
                setOrRemove(vertex, "dbl", randomDbl());
                setOrRemove(vertex, "txt", randomTxt());
                ids.add(vertex.id());
            }
            final List<JanusGraphVertex> hubs = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                hubs.add(tx.addVertex("kind", kind + "h"));
                hubIds.add(hubs.get(i).id());
            }
            for (int i = 0; i < vertices / 2; i++) {
                addEdge(hubs.get(random.nextInt(hubs.size())), hubs.get(random.nextInt(hubs.size())), false);
            }
            tx.commit();
            newTx();

            final List<Spec> specs = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                specs.add(new Spec());
            }
            for (final Spec spec : specs) {
                check(spec, "before the changes");
            }
            final int[] counts = {0, 1, 3, 10, vertices / 2, vertices, 2 * vertices};
            final int changes = counts[random.nextInt(counts.length)];
            for (int i = 0; i < changes; i++) {
                change();
            }
            for (final Spec spec : specs) {
                check(spec, "after " + changes + " changes");
            }
            tx.rollback();
            newTx();
        }

        private Long randomNum() {
            return random.nextInt(10) == 0 ? null : (long) random.nextInt((int) range);
        }

        //Characters from U+E000 to U+FFFF come below those from U+10000, surrogate pairs, by code point, and above them
        //by UTF-16 unit
        private String randomStr() {
            final String[] strings = {"a", "b", "c", "d", "aa", "ab", "ba", "bb", "abc", "cab", "dd", "z", "\uE000",
                "a\uE000", "\uFFFC", "\uFFFD", "\uFFFF", "\uFFFFa", "\uD83D\uDE00", "a\uD83D\uDE00",
                "\uD83D\uDE00a", "\uD83D\uDE01", "\uD800\uDC00", "\uDBFF\uDFFF"};
            return random.nextInt(10) == 0 ? null : strings[random.nextInt(strings.length)];
        }

        //Whole strings of words in mixed case, which a TEXTSTRING key also holds as words in lower case
        private String randomTxt() {
            final String[] strings = {"Long John", "long john", "Long Zed", "big Brother", "Zed", "zed b", "~Tilde",
                "Ab", "aB", "a\uE000 b", "\uFFFF x", "\uD83D\uDE00 Party"};
            return random.nextInt(10) == 0 ? null : strings[random.nextInt(strings.length)];
        }

        private Double randomDbl() {
            final double[] doubles = {-0.0, 0.0, 1.5, -1.5, 2.25, 100.0, -100.0};
            return random.nextInt(10) == 0 ? null : doubles[random.nextInt(doubles.length)];
        }

        //A value above, below or among the stored ones, or none
        private Object changedValue(String key) {
            final int how = random.nextInt(4);
            switch (key) {
                case "num":
                case "weight":
                    return how == 0 ? (Object) (range + random.nextInt((int) range + 1))
                        : how == 1 ? (Object) (-1L - random.nextInt((int) range + 1)) : how == 2 ? randomNum() : null;
                case "str":
                    return how == 0 ? (Object) ("\uDBFF\uDFFF" + random.nextInt(3))
                        : how == 1 ? (Object) ("0" + random.nextInt(3)) : how == 2 ? randomStr() : null;
                case "txt":
                    return how == 0 ? (Object) ("\uDBFF\uDFFF Top " + random.nextInt(3))
                        : how == 1 ? (Object) ("0 Low " + random.nextInt(3)) : how == 2 ? randomTxt() : null;
                default:
                    return how == 0 ? (Object) (1e6 + random.nextInt(100))
                        : how == 1 ? (Object) (-1e6 - random.nextInt(100)) : how == 2 ? randomDbl() : null;
            }
        }

        private void addEdge(Vertex from, Vertex to, boolean changed) {
            final Object weight = changed && random.nextBoolean() ? changedValue("weight") : randomNum();
            final String edgeKind = random.nextInt(8) == 0 ? kind + "n" : kind;
            if (weight == null) {
                from.addEdge("link", to, "ekind", edgeKind);
            } else {
                from.addEdge("link", to, "ekind", edgeKind, "weight", weight);
            }
        }

        private void change() {
            final GraphTraversalSource g = tx.traversal();
            final int op = random.nextInt(100);
            final Vertex vertex = g.V(ids.get(random.nextInt(vertices))).tryNext().orElse(null);
            if (op < 18) {
                final JanusGraphVertex added = tx.addVertex("kind", random.nextInt(5) == 0 ? kind + "n" : kind);
                for (final String key : Arrays.asList("num", "str", "dbl", "txt")) {
                    setOrRemove(added, key, random.nextBoolean() ? changedValue(key) : null);
                }
                ids.add(added.id());
            } else if (op < 55) {
                if (vertex == null) return;
                final String key = Arrays.asList("num", "str", "dbl", "txt").get(random.nextInt(4));
                final Object old = valueOf(vertex, key);
                setOrRemove(vertex, key, changedValue(key));
                if (random.nextInt(8) == 0) setOrRemove(vertex, key, old);
            } else if (op < 63) {
                if (vertex == null) return;
                vertex.property("kind", kind + "x");
                if (random.nextInt(6) == 0) vertex.property("kind", kind);
            } else if (op < 69) {
                final Object otherId = ids.get(vertices + random.nextInt(ids.size() - vertices));
                final Vertex other = g.V(otherId).tryNext().orElse(null);
                if (other != null) other.property("kind", kind);
            } else if (op < 75) {
                if (vertex != null) vertex.remove();
            } else if (op < 88) {
                final Vertex from = g.V(hubIds.get(random.nextInt(hubIds.size()))).next();
                addEdge(from, g.V(hubIds.get(random.nextInt(hubIds.size()))).next(), true);
            } else {
                final List<Edge> edges = g.V(hubIds.get(random.nextInt(hubIds.size()))).outE("link").toList();
                if (edges.isEmpty()) return;
                final Edge edge = edges.get(random.nextInt(edges.size()));
                if (random.nextInt(4) == 0) edge.property("ekind", random.nextBoolean() ? kind + "x" : kind);
                else setOrRemove(edge, "weight", changedValue("weight"));
            }
        }

        private void check(Spec spec, String when) {
            final List<Element> expected = scan(spec);
            final List<List<Object>> expectedValues = spec.values(
                expected.subList(Math.min(spec.low, expected.size()), Math.min(spec.high, expected.size())));
            final List<Element> actual = spec.run(tx.traversal());
            final String message = "seed " + seed + ", " + when + ": " + spec;
            assertEquals(expectedValues, spec.values(actual), message);
            assertEquals(actual.size(), new HashSet<>(actual).size(), message);
            for (final Element element : actual) {
                assertTrue(spec.matches(element) && spec.hasOrderValues(element), message + ": " + element);
            }
        }

        //Every element of the round which the transaction sees and which matches the spec, in its order
        private List<Element> scan(Spec spec) {
            final GraphTraversalSource g = tx.traversal();
            final List<Element> elements = new ArrayList<>();
            if (spec.edges) {
                for (final Object hub : hubIds) {
                    elements.addAll(g.V(hub).outE("link").toList());
                }
            } else {
                for (final Object id : ids) {
                    g.V(id).tryNext().ifPresent(elements::add);
                }
            }
            elements.removeIf(element -> !spec.matches(element) || !spec.hasOrderValues(element));
            elements.sort(spec.order());
            return elements;
        }

        private final class Spec {
            private final boolean edges = random.nextInt(4) == 0;
            private final String[] keys;
            private final boolean[] descending;
            private final int condition = random.nextInt(4);
            private final long numBound = random.nextInt((int) range + 1);
            private final double dblBound = random.nextInt(3) - 0.5;
            private final int high;
            private final int low;

            private Spec() {
                final int[] limits = {1, 1, 2, 3, 5, 10, 10, 20, 50, 1000};
                high = limits[random.nextInt(limits.length)];
                low = random.nextInt(5) == 0 ? random.nextInt(high + 1) : 0;
                final List<String> orderKeys = new ArrayList<>(edges
                    ? Collections.singletonList("weight") : Arrays.asList("num", "str", "dbl", "txt"));
                Collections.shuffle(orderKeys, random);
                final int size = edges ? 1 : random.nextInt(4) == 0 ? 0 : random.nextInt(3) == 0 ? 2 : 1;
                keys = orderKeys.subList(0, size).toArray(new String[0]);
                descending = new boolean[size];
                for (int i = 0; i < size; i++) {
                    descending[i] = random.nextBoolean();
                }
            }

            private List<Element> run(GraphTraversalSource g) {
                GraphTraversal<? extends Element, ? extends Element> traversal;
                if (edges) {
                    GraphTraversal<Edge, Edge> query = g.E().has("ekind", kind);
                    if (condition % 2 == 1) query = query.has("weight", P.gt(numBound));
                    traversal = order(query);
                } else {
                    final GraphTraversal<Vertex, Vertex> query;
                    switch (condition) {
                        case 0:
                            query = g.V().has("kind", kind);
                            break;
                        case 1:
                            query = g.V().has("kind", kind).has("dbl", P.gt(dblBound));
                            break;
                        case 2:
                            query = g.V().has("kind", kind).has("num", P.neq(numBound));
                            break;
                        default:
                            query = g.V().or(__.has("kind", kind).has("num", P.lt(numBound)),
                                __.has("kind", kind).has("dbl", P.gt(dblBound)));
                    }
                    traversal = order(query);
                }
                return new ArrayList<>(low > 0 ? traversal.range(low, high).toList() : traversal.limit(high).toList());
            }

            private <E extends Element> GraphTraversal<E, E> order(GraphTraversal<E, E> query) {
                if (keys.length == 0) {
                    return query;
                }
                GraphTraversal<E, E> ordered = query.order();
                for (int i = 0; i < keys.length; i++) {
                    ordered = ordered.by(keys[i], descending[i] ? desc : asc);
                }
                return ordered;
            }

            private boolean matches(Element element) {
                if (edges) {
                    final Long w = (Long) valueOf(element, "weight");
                    return kind.equals(valueOf(element, "ekind")) && (condition % 2 == 0 || w != null && w > numBound);
                }
                if (!kind.equals(valueOf(element, "kind"))) return false;
                final Long n = (Long) valueOf(element, "num");
                final Double d = (Double) valueOf(element, "dbl");
                switch (condition) {
                    case 0:
                        return true;
                    case 1:
                        return d != null && Double.compare(d, dblBound) > 0;
                    case 2:
                        return n != null && n != numBound;
                    default:
                        return n != null && n < numBound || d != null && Double.compare(d, dblBound) > 0;
                }
            }

            //Whether the element has a value of each order key, as an order().by(key) of TinkerPop leaves it out
            //otherwise
            private boolean hasOrderValues(Element element) {
                for (final String key : keys) {
                    if (valueOf(element, key) == null) return false;
                }
                return true;
            }

            @SuppressWarnings("unchecked")
            private Comparator<Element> order() {
                return (first, second) -> {
                    for (int i = 0; i < keys.length; i++) {
                        final Comparable<Object> a = (Comparable<Object>) valueOf(first, keys[i]);
                        final Comparable<Object> b = (Comparable<Object>) valueOf(second, keys[i]);
                        final int cmp = a == null || b == null ? (a == null ? (b == null ? 0 : 1) : -1)
                            : descending[i] ? compareValues(b, a) : compareValues(a, b);
                        if (cmp != 0) return cmp;
                    }
                    return 0;
                };
            }

            //Strings by their code points, as the indexes order them, and other values by their natural order
            @SuppressWarnings("unchecked")
            private int compareValues(Object a, Object b) {
                if (!(a instanceof String) || !(b instanceof String)) {
                    return ((Comparable<Object>) a).compareTo(b);
                }
                final String first = (String) a;
                final String second = (String) b;
                //Equal code points take as many units in both strings, so one index walks both
                int i = 0;
                while (i < first.length() && i < second.length()) {
                    final int c1 = first.codePointAt(i);
                    final int c2 = second.codePointAt(i);
                    if (c1 != c2) {
                        return Integer.compare(c1, c2);
                    }
                    i += Character.charCount(c1);
                }
                return Integer.compare(first.length(), second.length());
            }

            //The values of the order keys of each element, which are all that a result of ties may differ in
            private List<List<Object>> values(List<Element> elements) {
                final List<List<Object>> values = new ArrayList<>();
                for (final Element element : elements) {
                    final List<Object> row = new ArrayList<>();
                    for (final String key : keys) {
                        row.add(valueOf(element, key));
                    }
                    values.add(row);
                }
                return values;
            }

            @Override
            public String toString() {
                final StringBuilder order = new StringBuilder();
                for (int i = 0; i < keys.length; i++) {
                    order.append(keys[i]).append(descending[i] ? " desc " : " asc ");
                }
                return (edges ? "edges" : "vertices") + ", condition " + condition + " (" + numBound + ", " + dblBound
                    + "), order " + order + "range " + low + ".." + high;
            }
        }

        private void setOrRemove(Element element, String key, Object value) {
            if (value == null) {
                element.properties(key).forEachRemaining(Property::remove);
            } else {
                element.property(key, value);
            }
        }

    }

    private static final String SORT_KEY_LABEL = "calls";
    private static final String SORT_KEY_INDEX = "callsByTag";

    // A MULTI label sorted by the given keys, and a mixed edge index of its tag
    private void makeSortKeyedEdgeSchema(Order sortOrder, String... sortKeys) {
        mgmt.makePropertyKey("version").dataType(Long.class).cardinality(Cardinality.SINGLE).make();
        mgmt.makePropertyKey("region").dataType(String.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey tag = mgmt.makePropertyKey("tag").dataType(String.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey[] keys = Arrays.stream(sortKeys).map(mgmt::getPropertyKey).toArray(PropertyKey[]::new);
        ((StandardEdgeLabelMaker) mgmt.makeEdgeLabel(SORT_KEY_LABEL).multiplicity(Multiplicity.MULTI))
            .sortKey(keys).sortOrder(sortOrder).make();
        mgmt.buildIndex(SORT_KEY_INDEX, Edge.class).addKey(tag, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();
    }

    // The hits of the sort-key test index whose tag field equals the given value, with their sort keys
    private List<IndexHit> sortKeyIndexHits(String tagValue) throws BackendException {
        JanusGraphTransaction rawTx = graph.newTransaction();
        ManagementSystem managementSystem = (ManagementSystem) graph.openManagement();
        try {
            MixedIndexType index = (MixedIndexType) managementSystem
                .getSchemaVertex(managementSystem.getGraphIndex(SORT_KEY_INDEX)).asIndexType();
            String field = IndexRecordUtil.key2Field(index, managementSystem.getPropertyKey("tag"));
            IndexTransaction indexTx = ((StandardJanusGraphTx) rawTx).getTxHandle()
                .getIndexTransaction(index.getBackingIndexName());
            return indexTx.queryHits(new IndexQuery(index.getStoreName(),
                PredicateCondition.of(field, Cmp.EQUAL, tagValue)), true).collect(Collectors.toList());
        } finally {
            managementSystem.rollback();
            rawTx.rollback();
        }
    }

    // The edgestore entries which the lookup reads, in a transaction of its own
    private long edgestoreEntriesRead(String group, Function<JanusGraphTransaction, Object> lookup) {
        JanusGraphTransaction lookupTx = graph.buildTransaction().groupName(group).start();
        try {
            assertNotNull(lookup.apply(lookupTx));
        } finally {
            lookupTx.rollback();
        }
        return MetricManager.INSTANCE.getCounter(group, Backend.EDGESTORE_NAME,
            MetricInstrumentedStore.M_GET_SLICE, MetricInstrumentedStore.M_ENTRIES_COUNT).getCount();
    }

    // degree edges from one vertex, tagged "hay" but for the one with version 42, tagged "needle". More edges to the
    // needle's neighbour are told apart from it only by their sort key and relation id
    private void addSortKeyedEdges(int degree) {
        JanusGraphVertex source = tx.addVertex();
        JanusGraphVertex needleTarget = null;
        for (int i = 0; i < degree; i++) {
            JanusGraphVertex target = tx.addVertex();
            if (i == 42) needleTarget = target;
            source.addEdge(SORT_KEY_LABEL, target, "version", (long) i, "region", "r" + (i % 3),
                "tag", i == 42 ? "needle" : "hay");
        }
        source.addEdge(SORT_KEY_LABEL, needleTarget, "version", 1000L, "region", "r0", "tag", "hay");
        source.addEdge(SORT_KEY_LABEL, needleTarget, "version", 1001L, "region", "r0", "tag", "hay");
        newTx();
    }

    private boolean supportsEdgeSortKeyField() {
        return indexFeatures.supportsEdgeSortKeyField();
    }

    @ParameterizedTest
    @EnumSource(value = Order.class, names = {"ASC", "DESC"})
    public void testMixedIndexEdgeHitWithSortKeyReadsOneColumn(Order sortOrder) throws BackendException {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true, option(BASIC_METRICS), true,
            option(METRICS_MERGE_STORES), false);
        assumeTrue(supportsEdgeSortKeyField());
        makeSortKeyedEdgeSchema(sortOrder, "version");
        final int degree = 200;
        addSortKeyedEdges(degree);

        Edge needle = tx.traversal().E().has("tag", "needle").next();
        assertEquals(42L, (long) needle.value("version"));
        // the document id is the plain edge id, and the document carries the sort key
        List<IndexHit> hits = sortKeyIndexHits("needle");
        assertEquals(1, hits.size());
        assertEquals(needle.id().toString(), hits.get(0).getId());
        assertNotNull(hits.get(0).getSortKey());
        newTx();

        String group = "mixedSortKey" + sortOrder;
        assertEquals(1, edgestoreEntriesRead(group + "Hit", t -> t.traversal().E().has("tag", "needle").next()));
        assertEquals(1, edgestoreEntriesRead(group + "Raw",
            t -> t.indexQuery(SORT_KEY_INDEX, "e.tag:needle").edgeStream().findFirst().orElse(null)));
        long byId = edgestoreEntriesRead(group + "ById", t -> t.traversal().E(needle.id()).next());
        assertTrue(byId >= degree, "an edge id alone reads the label's adjacency: " + byId);
    }

    @Test
    public void testMixedIndexEdgeHitWithTwoKeySortKeyReadsOneColumn() throws BackendException {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true, option(BASIC_METRICS), true,
            option(METRICS_MERGE_STORES), false);
        assumeTrue(supportsEdgeSortKeyField());
        makeSortKeyedEdgeSchema(Order.ASC, "region", "version");
        addSortKeyedEdges(100);
        assertEquals(1, edgestoreEntriesRead("mixedTwoKeySortKey", t -> t.traversal().E().has("tag", "needle").next()));
        assertEquals(42L, (long) tx.traversal().E().has("tag", "needle").next().value("version"));
    }

    @Test
    public void testMixedIndexEdgeHitWithoutStoredSortKeyReadsTheAdjacency() throws BackendException {
        clopen(option(BASIC_METRICS), true, option(METRICS_MERGE_STORES), false);
        makeSortKeyedEdgeSchema(Order.DESC, "version");
        final int degree = 100;
        addSortKeyedEdges(degree);
        assertNull(sortKeyIndexHits("needle").get(0).getSortKey());
        long read = edgestoreEntriesRead("mixedNoSortKey", t -> t.traversal().E().has("tag", "needle").next());
        assertTrue(read >= degree, "without the option a hit reads the label's adjacency: " + read);
    }

    // The sort key of an edge changes with its sort-key property, and the document follows it
    @Test
    public void testMixedIndexEdgeHitAfterSortKeyChangeReadsOneColumn() throws BackendException {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true, option(BASIC_METRICS), true,
            option(METRICS_MERGE_STORES), false);
        assumeTrue(supportsEdgeSortKeyField());
        makeSortKeyedEdgeSchema(Order.DESC, "version");
        addSortKeyedEdges(100);
        String before = sortKeyIndexHits("needle").get(0).getSortKey();
        tx.traversal().E().has("tag", "needle").next().property("version", 4242L);
        newTx();

        String after = sortKeyIndexHits("needle").get(0).getSortKey();
        assertNotNull(after);
        assertNotEquals(before, after);
        assertEquals(1, edgestoreEntriesRead("mixedChangedSortKey", t -> t.traversal().E().has("tag", "needle").next()));
        assertEquals(4242L, (long) tx.traversal().E().has("tag", "needle").next().value("version"));
    }

    // A document whose sort key no longer matches its edge, as one an instance without the option left behind, finds
    // the edge all the same
    @Test
    public void testMixedIndexEdgeHitWithStaleSortKeyFindsTheEdge() throws BackendException {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true);
        assumeTrue(supportsEdgeSortKeyField());
        makeSortKeyedEdgeSchema(Order.ASC, "version");
        addSortKeyedEdges(50);
        String written = sortKeyIndexHits("needle").get(0).getSortKey();
        assertNotNull(written);

        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), false);
        tx.traversal().E().has("tag", "needle").next().property("version", 4242L);
        newTx();

        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true);
        // the document still carries the sort key of the version which the edge no longer has
        assertEquals(written, sortKeyIndexHits("needle").get(0).getSortKey());
        List<Edge> found = tx.traversal().E().has("tag", "needle").toList();
        assertEquals(1, found.size());
        assertEquals(4242L, (long) found.get(0).value("version"));
    }

    @Test
    public void testMixedIndexEdgeReindexStoresSortKey() throws Exception {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), false);
        makeSortKeyedEdgeSchema(Order.DESC, "version");
        tx.addVertex().addEdge(SORT_KEY_LABEL, tx.addVertex(), "version", 7L, "tag", "reindexed");
        newTx();
        assertNull(sortKeyIndexHits("reindexed").get(0).getSortKey());

        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true);
        assumeTrue(supportsEdgeSortKeyField());
        finishSchema();
        mgmt.updateIndex(mgmt.getGraphIndex(SORT_KEY_INDEX), SchemaAction.REINDEX).get();
        finishSchema();
        List<IndexHit> hits = sortKeyIndexHits("reindexed");
        assertEquals(1, hits.size(), hits.toString());
        assertNotNull(hits.get(0).getSortKey());
        assertEquals(7L, (long) tx.traversal().E().has("tag", "reindexed").next().value("version"));
    }

    // A hit of the mixed index carries its sort key, a hit of the composite one does not. The ids of a query of both
    // are read through the composite index and looked up among those of the mixed one, whose sort keys the edges are
    // read with all the same
    @Test
    public void testMixedAndCompositeEdgeIndexIntersection() throws BackendException {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true, option(BASIC_METRICS), true,
            option(METRICS_MERGE_STORES), false);
        assumeTrue(supportsEdgeSortKeyField());
        PropertyKey kind = mgmt.makePropertyKey("kind").dataType(String.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex("callsByKind", Edge.class).addKey(kind).buildCompositeIndex();
        makeSortKeyedEdgeSchema(Order.ASC, "version");
        JanusGraphVertex source = tx.addVertex();
        for (int i = 0; i < 20; i++) {
            source.addEdge(SORT_KEY_LABEL, tx.addVertex(), "version", (long) i, "tag", i % 2 == 0 ? "even" : "odd",
                "kind", i % 4 == 0 ? "quad" : "other");
        }
        newTx();
        assertEquals(5, tx.traversal().E().has("tag", "even").has("kind", "quad").count().next());
        assertEquals(5, tx.traversal().E().has("kind", "quad").has("tag", "even").count().next());
        assertEquals(0, tx.traversal().E().has("tag", "odd").has("kind", "quad").count().next());
        // one column for each of the five edges, rather than the twenty edges of their vertex
        assertEquals(5, edgestoreEntriesRead("mixedAndCompositeSortKey",
            t -> t.traversal().E().has("tag", "even").has("kind", "quad").toList()));
    }

    // The hits of two mixed indexes carry their sort keys both: the ids which are read through the one are found
    // among the ids of the other, which are compared without them
    @Test
    public void testMixedAndMixedEdgeIndexIntersection() throws BackendException {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true, option(BASIC_METRICS), true,
            option(METRICS_MERGE_STORES), false);
        assumeTrue(supportsEdgeSortKeyField());
        PropertyKey kind = mgmt.makePropertyKey("kind").dataType(String.class).cardinality(Cardinality.SINGLE).make();
        mgmt.buildIndex("callsByKind", Edge.class).addKey(kind, getStringMapping()).buildMixedIndex(INDEX);
        makeSortKeyedEdgeSchema(Order.DESC, "version");
        JanusGraphVertex source = tx.addVertex();
        for (int i = 0; i < 20; i++) {
            source.addEdge(SORT_KEY_LABEL, tx.addVertex(), "version", (long) i, "tag", i % 2 == 0 ? "even" : "odd",
                "kind", i % 3 == 0 ? "third" : "other");
        }
        newTx();
        // ten edges are even and seven are thirds, of which four are both
        assertEquals(4, tx.traversal().E().has("tag", "even").has("kind", "third").count().next());
        assertEquals(3, tx.traversal().E().has("tag", "odd").has("kind", "third").count().next());
        assertEquals(4, edgestoreEntriesRead("mixedAndMixedSortKey",
            t -> t.traversal().E().has("tag", "even").has("kind", "third").toList()));
    }

    @Test
    public void testMixedIndexEdgeOfForkLabelCarriesNoSortKey() throws BackendException {
        clopen(option(INDEX_STORE_EDGE_SORT_KEY, INDEX), true);
        PropertyKey version = mgmt.makePropertyKey("version").dataType(Long.class).cardinality(Cardinality.SINGLE).make();
        PropertyKey tag = mgmt.makePropertyKey("tag").dataType(String.class).cardinality(Cardinality.SINGLE).make();
        EdgeLabel forked = ((StandardEdgeLabelMaker) mgmt.makeEdgeLabel(SORT_KEY_LABEL).multiplicity(Multiplicity.MULTI))
            .sortKey(version).make();
        mgmt.setConsistency(forked, ConsistencyModifier.FORK);
        mgmt.buildIndex(SORT_KEY_INDEX, Edge.class).addKey(tag, getStringMapping()).buildMixedIndex(INDEX);
        finishSchema();
        tx.addVertex().addEdge(SORT_KEY_LABEL, tx.addVertex(), "version", 3L, "tag", "forked");
        newTx();
        assertNull(sortKeyIndexHits("forked").get(0).getSortKey());
        assertEquals(3L, (long) tx.traversal().E().has("tag", "forked").next().value("version"));
    }

    //The name only clashes where the sort-key field is written: Solr, for one, gives its field names a type suffix
    @Test
    public void testIndexFieldNamedLikeTheSortKeyFieldIsRejected() {
        assumeTrue(supportsEdgeSortKeyField());
        PropertyKey reserved = mgmt.makePropertyKey(IndexProvider.EDGE_SORT_KEY_FIELD).dataType(String.class).make();
        assertThrows(IllegalArgumentException.class,
            () -> mgmt.buildIndex("reservedField", Edge.class).addKey(reserved).buildMixedIndex(INDEX));
    }
}
