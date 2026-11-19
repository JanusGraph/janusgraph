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

package org.janusgraph.diskstorage.indexing;

import com.google.common.base.Preconditions;
import org.apache.commons.lang3.StringUtils;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.BaseTransaction;
import org.janusgraph.diskstorage.BaseTransactionConfig;
import org.janusgraph.diskstorage.BaseTransactionConfigurable;
import org.janusgraph.graphdb.tinkerpop.optimize.step.Aggregation;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * External index for querying.
 * An index can contain an arbitrary number of index stores which are updated and queried separately.
 *
 * @author Matthias Broecheler (me@matthiasb.com)
 */

public interface IndexProvider extends IndexInformation {
    /*
     * An obscure unicode character (•) provided as a convenience for implementations of {@link #mapKey2Field}, for
     * instance to replace spaces in property keys. See #777.
     */
    char REPLACEMENT_CHAR = '\u2022';

    /**
     * Name of the retrieval-only field that holds the encoded sort-key values of an edge document. It is written
     * only to the stores of edge indexes with {@code index.[X].store-edge-sort-key} enabled, and only to providers
     * whose features report {@link IndexFeatures#supportsEdgeSortKeyField()}.
     * <p>
     * The field is not a key of the index, so it is never passed to {@link #register}: such a provider gets its
     * entries in {@link #mutate} and {@link #restore} among those of the index's keys, described by the
     * {@link KeyInformation} of a single-valued string, and prepares its store for them itself. It returns the
     * value with each hit of {@code queryHits}, and should not make the field searchable.
     */
    String EDGE_SORT_KEY_FIELD = "jg_system____sortkey";

    static void checkKeyValidity(String key) {
        Preconditions.checkArgument(!StringUtils.containsAny(key, new char[]{ IndexProvider.REPLACEMENT_CHAR }),
            "Invalid key name containing reserved character %c provided: %s", IndexProvider.REPLACEMENT_CHAR, key);
    }

    /**
     * This method registers a new key for the specified index store with the given data type. This allows the IndexProvider
     * to prepare the index if necessary.
     *
     * It is expected that this method is first called with each new key to inform the index of the expected type before the
     * key is used in any documents.
     *
     * @param store Index store
     * @param key New key to register
     * @param information Information on the key to register
     * @param tx enclosing transaction
     * @throws org.janusgraph.diskstorage.BackendException
     */
    void register(String store, String key, KeyInformation information, BaseTransaction tx) throws BackendException;

    /**
     * Mutates the index (adds and removes fields or entire documents)
     *
     * @param mutations Updates to the index. First map contains all the mutations for each store. The inner map contains
     *                  all changes for each document in an {@link IndexMutation}. A provider may remove from this map
     *                  the documents it knows to have applied before it throws a
     *                  {@link org.janusgraph.diskstorage.TemporaryBackendException}, so that the reattempt which
     *                  {@link IndexTransaction} makes resends only the rest; a caller must not rely on the map being
     *                  unchanged after a failure.
     * @param information Information on the keys used in the mutation accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @throws org.janusgraph.diskstorage.BackendException
     * @see IndexMutation
     */
    void mutate(Map<String,Map<String, IndexMutation>> mutations, KeyInformation.IndexRetriever information, BaseTransaction tx) throws BackendException;

    /**
     * Restores the index to the state of the primary data store as given in the {@code documents} variable. When this method returns, the index records
     * for the given documents exactly matches the provided data. Unlike {@link #mutate(java.util.Map, KeyInformation.IndexRetriever, BaseTransaction)}
     * this method does not do a delta-update, but entirely replaces the documents with the provided data or deletes them if the document content is empty.
     *
     * @param documents The outer map maps stores to documents, the inner contains the documents mapping document ids to the document content which is a
     *                  list of {@link IndexEntry}. If that list is empty, that means this document should not exist and ought to be deleted.
     * @param information Information on the keys used in the mutation accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @throws BackendException
     */
    void restore(Map<String,Map<String, List<IndexEntry>>> documents, KeyInformation.IndexRetriever information, BaseTransaction tx) throws BackendException;

    /**
     * Aggregates the documents which match the given query.
     *
     * @param query Query whose matching documents are aggregated
     * @param information Information on the keys used in the query accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @param aggregation The aggregation to compute, and the field whose values it aggregates
     * @return The number of matching documents for a count. The minimum, maximum, mean or sum of the values of the field
     * in them otherwise, or null when none of them holds a value of the field, as TinkerPop has no result for these
     * aggregations of no values either
     * @throws org.janusgraph.diskstorage.BackendException
     */
    Number queryAggregation(IndexQuery query, KeyInformation.IndexRetriever information, BaseTransaction tx, Aggregation aggregation) throws BackendException;

    /**
     * Executes the given query against the index.
     *
     * @param query Query to execute
     * @param information Information on the keys used in the query accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @return The ids of all matching documents
     * @throws org.janusgraph.diskstorage.BackendException
     * @see IndexQuery
     */
    Stream<String> query(IndexQuery query, KeyInformation.IndexRetriever information, BaseTransaction tx) throws BackendException;

    /**
     * Executes the given raw query against the index
     *
     * @param query Query to execute
     * @param information Information on the keys used in the query accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @return Results objects for all matching documents (i.e. document id and score)
     * @throws org.janusgraph.diskstorage.BackendException
     * @see RawQuery
     */
    Stream<RawQuery.Result<String>> query(RawQuery query, KeyInformation.IndexRetriever information, BaseTransaction tx) throws BackendException;

    /**
     * Executes the given query against the index like {@link #query(IndexQuery, KeyInformation.IndexRetriever, BaseTransaction)},
     * and also returns the {@link #EDGE_SORT_KEY_FIELD} value of each matching document which has one when
     * {@code withSortKey} is set. A provider which does not support that field returns the hits without it, as this
     * default does.
     *
     * @param query Query to execute
     * @param information Information on the keys used in the query accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @param withSortKey Whether the hits should carry the sort-key field of their documents
     * @return The hits of all matching documents, in the order of the ids {@code query} returns
     * @throws org.janusgraph.diskstorage.BackendException
     * @see IndexQuery
     */
    default Stream<IndexHit> queryHits(IndexQuery query, KeyInformation.IndexRetriever information, BaseTransaction tx,
                                       boolean withSortKey) throws BackendException {
        return query(query, information, tx).map(id -> new IndexHit(id, null));
    }

    /**
     * Executes the given raw query against the index like {@link #query(RawQuery, KeyInformation.IndexRetriever, BaseTransaction)},
     * and also returns the {@link #EDGE_SORT_KEY_FIELD} value of each matching document which has one when
     * {@code withSortKey} is set. A provider which does not support that field returns the hits without it, as this
     * default does.
     *
     * @param query Query to execute
     * @param information Information on the keys used in the query accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @param withSortKey Whether the hits should carry the sort-key field of their documents
     * @return Results objects for all matching documents (i.e. hit and score)
     * @throws org.janusgraph.diskstorage.BackendException
     * @see RawQuery
     */
    default Stream<RawQuery.Result<IndexHit>> queryHits(RawQuery query, KeyInformation.IndexRetriever information,
                                                        BaseTransaction tx, boolean withSortKey) throws BackendException {
        return query(query, information, tx).map(r -> new RawQuery.Result<>(new IndexHit(r.getResult(), null), r.getScore()));
    }

    /**
     * Executes the given raw query against the index and returns the total hits after specified offset and in limit scope if specified.
     *
     * @param query Query to execute
     * @param information Information on the keys used in the query accessible through {@link KeyInformation.IndexRetriever}.
     * @param tx Enclosing transaction
     * @return Long total hits for query
     * @throws org.janusgraph.diskstorage.BackendException
     * @see RawQuery
     */
    Long totals(RawQuery query, KeyInformation.IndexRetriever information, BaseTransaction tx) throws BackendException;

    /**
     * Returns a transaction handle for a new index transaction.
     *
     * @return New Transaction Handle
     */
    BaseTransactionConfigurable beginTransaction(BaseTransactionConfig config) throws BackendException;

    /**
     * Closes the index
     * @throws org.janusgraph.diskstorage.BackendException
     */
    void close() throws BackendException;

    /**
     * Clears the index and removes all entries in all stores.
     * @throws org.janusgraph.diskstorage.BackendException
     */
    void clearStorage() throws BackendException;

    /**
     * Clears a single field by removing all its entries.
     * @throws org.janusgraph.diskstorage.BackendException
     */
    void clearStore(String storeName) throws BackendException;

    /**
     * Checks whether the index exists.
     * @return Flag indicating whether index exists
     * @throws org.janusgraph.diskstorage.BackendException
     */
    boolean exists() throws BackendException;

}
