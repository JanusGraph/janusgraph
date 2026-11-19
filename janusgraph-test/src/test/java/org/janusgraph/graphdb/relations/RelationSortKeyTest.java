// Copyright 2026 JanusGraph Authors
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

package org.janusgraph.graphdb.relations;

import org.janusgraph.StorageSetup;
import org.janusgraph.core.EdgeLabel;
import org.janusgraph.core.JanusGraphEdge;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.core.JanusGraphTransaction;
import org.janusgraph.core.JanusGraphVertex;
import org.janusgraph.core.Multiplicity;
import org.janusgraph.core.PropertyKey;
import org.janusgraph.core.schema.ConsistencyModifier;
import org.janusgraph.core.schema.JanusGraphManagement;
import org.janusgraph.diskstorage.Backend;
import org.janusgraph.diskstorage.util.MetricInstrumentedStore;
import org.janusgraph.graphdb.database.StandardJanusGraph;
import org.janusgraph.graphdb.database.serialize.Serializer;
import org.janusgraph.graphdb.internal.InternalRelation;
import org.janusgraph.graphdb.internal.InternalRelationType;
import org.janusgraph.graphdb.internal.Order;
import org.janusgraph.graphdb.transaction.StandardJanusGraphTx;
import org.janusgraph.graphdb.types.StandardEdgeLabelMaker;
import org.janusgraph.util.stats.MetricManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;
import java.util.Collections;

import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.BASIC_METRICS;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.CLUSTER_MAX_PARTITIONS;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.METRICS_MERGE_STORES;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RelationSortKeyTest {

    private static final String SORTED = "calls";

    private StandardJanusGraph graph;
    private Serializer serializer;
    private StandardJanusGraphTx tx;

    @BeforeEach
    public void open() {
        graph = (StandardJanusGraph) JanusGraphFactory.open(StorageSetup.getInMemoryConfiguration()
            .set(BASIC_METRICS, true).set(METRICS_MERGE_STORES, false));
        serializer = graph.getDataSerializer();
    }

    @AfterEach
    public void close() {
        if (tx != null && tx.isOpen()) tx.rollback();
        graph.close();
    }

    // A MULTI label sorted by region, then version, one sorted by version alone, and labels whose edges carry no
    // sort key: one without a sort key, and one of FORK consistency, sorted by version too
    private void makeSchema(Order sortOrder) {
        final JanusGraphManagement management = graph.openManagement();
        final PropertyKey region = management.makePropertyKey("region").dataType(String.class).make();
        final PropertyKey version = management.makePropertyKey("version").dataType(Long.class).make();
        ((StandardEdgeLabelMaker) management.makeEdgeLabel(SORTED).multiplicity(Multiplicity.MULTI))
            .sortKey(region, version).sortOrder(sortOrder).make();
        ((StandardEdgeLabelMaker) management.makeEdgeLabel("versioned").multiplicity(Multiplicity.MULTI))
            .sortKey(version).sortOrder(sortOrder).make();
        management.makeEdgeLabel("unsorted").multiplicity(Multiplicity.MULTI).make();
        final EdgeLabel forked = ((StandardEdgeLabelMaker) management.makeEdgeLabel("forked")
            .multiplicity(Multiplicity.MULTI)).sortKey(version).make();
        management.setConsistency(forked, ConsistencyModifier.FORK);
        management.commit();
    }

    // The edge as a transaction reads it, once what the test added is committed. The transaction stays open
    private InternalRelation committed(JanusGraphEdge edge) {
        if (graph.tx().isOpen()) graph.tx().commit();
        if (tx == null) tx = (StandardJanusGraphTx) graph.newTransaction();
        return (InternalRelation) tx.getEdges((RelationIdentifier) edge.id()).iterator().next();
    }

    private Object[] decode(String encoded, InternalRelation relation) {
        return RelationSortKey.decode(encoded, (InternalRelationType) relation.getType(), tx, serializer);
    }

    @ParameterizedTest
    @EnumSource(value = Order.class, names = {"ASC", "DESC"})
    public void theSortKeyValuesAreEncodedInSortKeyOrderAndDecodedBack(Order sortOrder) {
        makeSchema(sortOrder);
        final JanusGraphVertex out = graph.addVertex(), in = graph.addVertex();
        final JanusGraphEdge added = out.addEdge(SORTED, in, "version", 42L, "region", "eu");
        final JanusGraphEdge laterVersion = out.addEdge(SORTED, in, "version", 43L, "region", "eu");
        final JanusGraphEdge otherRegion = out.addEdge(SORTED, in, "version", 42L, "region", "us");
        final InternalRelation edge = committed(added);

        final String encoded = RelationSortKey.encode(edge, serializer);
        assertNotNull(encoded);
        assertTrue(encoded.matches("([0-9a-f]{2})+"), encoded);
        assertArrayEquals(new Object[]{"eu", 42L}, decode(encoded, edge));
        final String ofLaterVersion = RelationSortKey.encode(committed(laterVersion), serializer);
        final String ofOtherRegion = RelationSortKey.encode(committed(otherRegion), serializer);
        assertNotNull(ofLaterVersion);
        assertNotNull(ofOtherRegion);
        assertNotEquals(encoded, ofLaterVersion);
        assertNotEquals(encoded, ofOtherRegion);
    }

    @Test
    public void relationsWithoutAUsableSortKeyAreNotEncoded() {
        makeSchema(Order.ASC);
        final JanusGraphVertex out = graph.addVertex(), in = graph.addVertex();
        out.property("region", "eu");
        final JanusGraphEdge versioned = out.addEdge("versioned", in, "version", 1L);
        final JanusGraphEdge unsorted = out.addEdge("unsorted", in, "version", 1L);
        final JanusGraphEdge forked = out.addEdge("forked", in, "version", 1L);
        final JanusGraphEdge withoutVersion = out.addEdge(SORTED, in, "region", "eu");
        final char[] longRegion = new char[RelationSortKey.MAX_ENCODED_BYTES + 1];
        Arrays.fill(longRegion, 'x');
        final JanusGraphEdge tooLong = out.addEdge(SORTED, in, "version", 1L, "region", new String(longRegion));

        // The sort key of the same value on a label which stores it
        final String ofVersion = RelationSortKey.encode(committed(versioned), serializer);
        assertArrayEquals(new Object[]{1L}, decode(ofVersion, committed(versioned)));
        for (final JanusGraphEdge edge : Arrays.asList(unsorted, forked)) {
            final InternalRelation relation = committed(edge);
            assertFalse(RelationSortKey.supports((InternalRelationType) relation.getType()), edge.label());
            assertNull(RelationSortKey.encode(relation, serializer), edge.label());
            // Nor is a value used which a document has from before the label's consistency became FORK, though it is
            // that of the label's sort key
            assertNull(decode(ofVersion, relation), edge.label());
        }
        assertTrue(RelationSortKey.supports((InternalRelationType) committed(withoutVersion).getType()));
        assertNull(RelationSortKey.encode(committed(withoutVersion), serializer));
        assertNull(RelationSortKey.encode(committed(tooLong), serializer));
        assertNull(RelationSortKey.encode((InternalRelation) tx.getVertex(out.id()).properties("region").next(),
            serializer));
    }

    @Test
    public void anEncodingWhichIsNotThatOfTheSortKeyDecodesToNothing() {
        makeSchema(Order.ASC);
        final JanusGraphVertex out = graph.addVertex();
        final InternalRelation edge = committed(out.addEdge(SORTED, graph.addVertex(), "version", 0xABCDEFL,
            "region", "eu"));
        final String encoded = RelationSortKey.encode(edge, serializer);
        assertArrayEquals(new Object[]{"eu", 0xABCDEFL}, decode(encoded, edge));

        assertNull(decode(null, edge));
        assertNull(decode("", edge));
        assertNull(decode("not hex", edge));
        // Half a byte, the upper case which the encoding never writes, values cut short, and bytes left over
        assertNull(decode(encoded.substring(1), edge));
        assertNotEquals(encoded, encoded.toUpperCase());
        assertNull(decode(encoded.toUpperCase(), edge));
        assertNull(decode(encoded.substring(0, encoded.length() - 2), edge));
        assertNull(decode(encoded.substring(0, 2), edge));
        assertNull(decode(encoded + "00", edge));
        // A byte which no string starts with, which the serializer reads into an assertion
        assertNull(decode("61", edge));
        // More bytes than are ever stored
        assertNull(decode(String.join("", Collections.nCopies(RelationSortKey.MAX_ENCODED_BYTES + 1, "61")), edge));
    }

    // The edgestore entries which finding the edge reads, in a transaction of its own
    private long entriesRead(String group, RelationIdentifier id, String sortKey) {
        final JanusGraphTransaction lookup = graph.buildTransaction().groupName(group).start();
        try {
            final JanusGraphEdge found = RelationIdentifierUtils.findEdge(id, sortKey, lookup);
            assertNotNull(found, group);
            assertEquals(id, found.id(), group);
        } finally {
            lookup.rollback();
        }
        return MetricManager.INSTANCE.getCounter(group, Backend.EDGESTORE_NAME,
            MetricInstrumentedStore.M_GET_SLICE, MetricInstrumentedStore.M_ENTRIES_COUNT).getCount();
    }

    // The slices of the edgestore which the transactions of the group read
    private long slicesRead(String group) {
        return MetricManager.INSTANCE.getCounter(group, Backend.EDGESTORE_NAME,
            MetricInstrumentedStore.M_GET_SLICE, MetricInstrumentedStore.M_CALLS).getCount();
    }

    // With its sort key an edge is read with its one column. A sort key which is not that of the stored edge, as a
    // document keeps it which an instance without the option updated, or one which can't be decoded, finds the edge
    // all the same, by reading the edges of the label as without one
    @ParameterizedTest
    @EnumSource(value = Order.class, names = {"ASC", "DESC"})
    public void anEdgeIsFoundWithItsSortKeyWithAnotherOneAndWithNone(Order sortOrder) {
        makeSchema(sortOrder);
        final int degree = 30;
        final JanusGraphVertex out = graph.addVertex(), in = graph.addVertex();
        JanusGraphEdge added = null, other = null;
        for (int i = 0; i < degree; i++) {
            final JanusGraphEdge edge = out.addEdge(SORTED, i % 2 == 0 ? in : graph.addVertex(), "version", (long) i,
                "region", i % 3 == 0 ? "eu" : "us");
            if (i == 12) added = edge;
            if (i == 13) other = edge;
        }
        final InternalRelation edge = committed(added);
        final RelationIdentifier id = (RelationIdentifier) edge.id();
        final String sortKey = RelationSortKey.encode(edge, serializer);
        final String otherSortKey = RelationSortKey.encode(committed(other), serializer);
        assertNotEquals(sortKey, otherSortKey);

        final String group = "relationSortKey" + sortOrder;
        assertEquals(1, entriesRead(group + "Own", id, sortKey));
        assertEquals(degree, entriesRead(group + "None", id, null));
        // nothing under the other sort key, then the edges of the label
        assertEquals(degree, entriesRead(group + "Other", id, otherSortKey));
        assertEquals(degree, entriesRead(group + "Malformed", id, "not hex"));

        // Nor does a sort key find an edge of another id, or one which the transaction removed
        final RelationIdentifier unknown = new RelationIdentifier(id.getOutVertexId(), id.getTypeId(),
            id.getRelationId() + 1000, id.getInVertexId());
        assertNull(RelationIdentifierUtils.findEdge(unknown, sortKey, tx));
        tx.getEdges(id).iterator().next().remove();
        assertNull(RelationIdentifierUtils.findEdge(id, sortKey, tx));
    }

    // An edge of a partitioned vertex is found with its sort key whichever of its vertices the lookup reads: the
    // edge between a partitioned vertex and another one is read at the other one, in either direction, and the edge
    // between two partitioned vertices at the representatives of the first, of which one holds it
    @Test
    public void edgesOfPartitionedVerticesAreFoundWithTheirSortKey() {
        graph.close();
        graph = (StandardJanusGraph) JanusGraphFactory.open(StorageSetup.getInMemoryConfiguration()
            .set(BASIC_METRICS, true).set(METRICS_MERGE_STORES, false).set(CLUSTER_MAX_PARTITIONS, 8));
        serializer = graph.getDataSerializer();
        makeSchema(Order.DESC);
        final JanusGraphManagement management = graph.openManagement();
        management.makeVertexLabel("group").partition().make();
        management.commit();

        final int degree = 10;
        final JanusGraphVertex group = graph.addVertex("group"), otherGroup = graph.addVertex("group");
        final JanusGraphVertex plain = graph.addVertex();
        JanusGraphEdge fromGroup = null, toGroup = null, betweenGroups = null;
        for (int i = 0; i < degree; i++) {
            fromGroup = group.addEdge(SORTED, plain, "version", (long) i, "region", "eu");
            toGroup = plain.addEdge(SORTED, group, "version", (long) i, "region", "us");
            betweenGroups = group.addEdge(SORTED, otherGroup, "version", (long) i, "region", "eu");
        }
        assertTrue(graph.getIDManager().isPartitionedVertex(group.id()));

        int lookups = 0;
        for (final JanusGraphEdge added : Arrays.asList(fromGroup, toGroup, betweenGroups)) {
            final InternalRelation edge = committed(added);
            final RelationIdentifier id = (RelationIdentifier) edge.id();
            final String metrics = "partitionedSortKey" + lookups++;
            assertEquals(1, entriesRead(metrics + "Own", id, RelationSortKey.encode(edge, serializer)));
            // one slice of the vertex which isn't partitioned, rather than one of each representative of the other
            if (added != betweenGroups) assertEquals(1, slicesRead(metrics + "Own"));
            assertTrue(entriesRead(metrics + "None", id, null) >= degree);
        }
    }
}
