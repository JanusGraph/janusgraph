# Changelog

## Version Compatibility

The JanusGraph project is growing along with the rest of the graph and
big data ecosystem and utilized storage and indexing backends. Below are
version compatibilities between the various versions of components. For
dependent backend systems, different minor versions are typically
supported as well. It is strongly encouraged to verify version
compatibility prior to deploying JanusGraph.

Although JanusGraph may be compatible with older and no longer supported
versions of its dependencies, users are warned that there are possible
risks and security exposures with running software that is no longer
supported or updated. Please check with the software providers to
understand their supported versions. Users are strongly encouraged to
use the latest versions of the software.

### Version Compatibility Matrix

#### Currently supported

All currently supported versions of JanusGraph are listed below. 

!!! info
    You are currently viewing the documentation page of JanusGraph version {{ latest_version }}. To ensure that the information below is up to date, please double check that this is not an archived version of the documentation.

| JanusGraph | Storage Version | Cassandra | HBase | Bigtable | ScyllaDB | Elasticsearch | Solr | TinkerPop | Spark | Scala |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| 1.2.z | 2 | 3.11.z, 4.0.z, 5.0.z | 2.6.z | 1.3.0, 1.4.0, 1.5.z, 1.6.z, 1.7.z, 1.8.z, 1.9.z, 1.10.z, 1.11.z, 1.14.z | 6.y | 6.1-6.8.z, 7.y, 8.y, 9.y, OpenSearch 2.y, 3.y | 8.11.z, 9.y | 3.8.z | 3.2.z | 2.12.z |
| 1.1.z | 2 | 3.11.z, 4.0.z | 2.6.z | 1.3.0, 1.4.0, 1.5.z, 1.6.z, 1.7.z, 1.8.z, 1.9.z, 1.10.z, 1.11.z, 1.14.z | 6.y | 6.y, 7.y, 8.y | 8.y | 3.7.z | 3.2.z | 2.12.z |

!!! info
    Even so ScyllaDB is marked as `N/A` prior version 1.0.0 it was actually supported using `cql` storage option. 
    The only difference is that from version 1.0.0 JanusGraph officially supports ScyllaDB using `scylla` and `cql` 
    storage options and have extended test coverage for ScyllaDB. 

#### End-of-Life

The versions of JanusGraph listed below are outdated and will no longer receive bugfixes.

| JanusGraph | Storage Version | Cassandra | HBase | Bigtable | ScyllaDB | Elasticsearch | Solr | TinkerPop | Spark | Scala |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| 0.1.z| 1| 1.2.z, 2.0.z, 2.1.z| 0.98.z, 1.0.z, 1.1.z, 1.2.z| 0.9.z, 1.0.0-preZ, 1.0.0| N/A | 1.5.z| 5.2.z| 3.2.z| 1.6.z| 2.10.z| 
| 0.2.z | 1 | 1.2.z, 2.0.z, 2.1.z, 2.2.z, 3.0.z, 3.11.z | 0.98.z, 1.0.z, 1.1.z, 1.2.z, 1.3.z | 0.9.z, 1.0.0-preZ, 1.0.0 | N/A | 1.5-1.7.z, 2.3-2.4.z, 5.y, 6.y | 5.2-5.5.z, 6.2-6.6.z, 7.y | 3.2.z | 1.6.z | 2.10.z | 
| 0.3.z | 2 | 1.2.z, 2.0.z, 2.1.z, 2.2.z, 3.0.z, 3.11.z | 1.0.z, 1.1.z, 1.2.z, 1.3.z, 1.4.z | 1.0.0, 1.1.0, 1.1.2, 1.2.0, 1.3.0, 1.4.0 | N/A | 1.5-1.7.z, 2.3-2.4.z, 5.y, 6.y |  5.2-5.5.z, 6.2-6.6.z, 7.y | 3.3.z | 2.2.z | 2.11.z |
| 0.4.z | 2 | 2.1.z, 2.2.z, 3.0.z, 3.11.z | 1.2.z, 1.3.z, 1.4.z, 2.1.z | N/A | N/A | 5.y, 6.y | 7.y | 3.4.z | 2.2.z | 2.11.z |
| 0.5.z | 2 | 2.1.z, 2.2.z, 3.0.z, 3.11.z | 1.2.z, 1.3.z, 1.4.z, 2.1.z | 1.3.0, 1.4.0, 1.5.z, 1.6.z, 1.7.z, 1.8.z, 1.9.z, 1.10.z, 1.11.z, 1.14.z | N/A | 6.y, 7.y | 7.y | 3.4.z | 2.2.z | 2.11.z | 
| 0.6.z | 2 | 3.0.z, 3.11.z | 1.6.z, 2.2.z | 1.3.0, 1.4.0, 1.5.z, 1.6.z, 1.7.z, 1.8.z, 1.9.z, 1.10.z, 1.11.z, 1.14.z | N/A | 6.y, 7.y | 7.y, 8.y | 3.5.z | 3.0.z | 2.12.z |
| 1.0.z | 2 | 3.11.z, 4.0.z | 2.5.z | 1.3.0, 1.4.0, 1.5.z, 1.6.z, 1.7.z, 1.8.z, 1.9.z, 1.10.z, 1.11.z, 1.14.z | 5.y | 6.y, 7.y, 8.y | 8.y | 3.7.z | 3.2.z | 2.12.z |

## Release Notes

### Version 1.3.0 (Release Date: <month> <day>, <year>>)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>1.3.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:1.3.0"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.11.10, 4.0.6, 5.0.8
* Apache HBase 2.6.0
* Oracle BerkeleyJE 7.5.11
* ScyllaDB 6.2.0
* Elasticsearch 6.6.0, 7.17.8, 8.15.3, 9.5.4
* OpenSearch 2.19.6, 3.9.0
* Apache Lucene 9.12.3
* Apache Solr 8.11.4, 9.10.1
* Apache TinkerPop 3.8.2
* Java 11, 17, 21, 25 (OLAP with Apache Spark: Java 11 and 17 only)

**Installed versions in the Pre-Packaged Distribution:**

* Cassandra 5.0.9
* Elasticsearch 7.17.29

#### Changes

For more information on features and bug fixes in 1.3.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/31?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/1.3.0)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v1.3.0)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v1.3.0/janusgraph-1.3.0.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v1.3.0/janusgraph-full-1.3.0.zip)

#### Upgrade Instructions

##### Mixed index hits on edges of sort-keyed labels can be read with a single column lookup

An edge of a `MULTI` label with a sort key is stored under a column which starts with its sort-key values, ahead of
the adjacent vertex and the relation id. An edge id doesn't hold these values, so an edge which a mixed index
returns for such a label is found by reading every edge of that label on its vertex and looking through them: a hit
on a vertex with `d` edges of the label reads `d` edges, which the further hits of the same vertex in the transaction
are looked up in.

The new option `index.[X].store-edge-sort-key` (default `false`) stores the encoded sort-key values of each such edge
in a retrieval-only field of its mixed index document, `jg_system____sortkey`, and returns it with each hit, so that
the edge is read with a single column lookup. Edge ids, document ids and the composite index format are unchanged.
Edges of `FORK` labels, edges which lack a value of the sort key and edges whose encoded sort-key values exceed 256
bytes are indexed without the field and read as before, as is any hit whose sort key doesn't match its edge.

Each hit then takes a storage request of its own, where the hits of one vertex in a transaction otherwise share the
one read of its edges. The option pays off where vertices have many more edges of a sort-keyed label than a query
returns of them, and costs requests where a query returns most of the edges of its vertices; see
[Edge Sort Keys](index-backend/elasticsearch.md#edge-sort-keys).

The option is supported by the Elasticsearch backend; other index backends ignore it. Before enabling it:

* JanusGraph maps the field itself as a `keyword` which is neither indexed nor has doc values. An
  [external mapping](index-backend/elasticsearch.md#edge-sort-keys) with `"dynamic": "strict"` needs the field added.
  A mapping which can't hold the field, or which Elasticsearch doesn't add it to, has its edge documents
  written without it, and their edges are read as before; JanusGraph logs a warning.
* Documents written before the option was enabled don't have the field. Reindex the mixed edge indexes to add it;
  until then their hits are read as before.

A mixed index field can no longer be named `jg_system____sortkey`.

### Version 1.2.0 (Release Date: October 28, 2026)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>1.2.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:1.2.0"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.11.10, 4.0.6, 5.0.8
* Apache HBase 2.6.0
* Oracle BerkeleyJE 7.5.11
* ScyllaDB 6.2.0
* Elasticsearch 6.6.0, 7.17.8, 8.15.3, 9.5.4
* OpenSearch 2.19.6, 3.9.0
* Apache Lucene 9.12.3
* Apache Solr 8.11.4, 9.10.1
* Apache TinkerPop 3.8.2
* Java 11, 17, 21, 25 (OLAP with Apache Spark: Java 11 and 17 only)

**Installed versions in the Pre-Packaged Distribution:**

* Cassandra 5.0.9
* Elasticsearch 7.17.29

#### Changes

For more information on features and bug fixes in 1.2.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/30?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/1.2.0)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v1.2.0)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v1.2.0/janusgraph-1.2.0.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v1.2.0/janusgraph-full-1.2.0.zip)

#### Upgrade Instructions

##### Java 11 is now the minimum supported Java version, Java 17, 21 and 25 are supported

Starting from version 1.2.0 JanusGraph requires Java 11 or newer. Support for Java 8 has been dropped
for building and running JanusGraph, JanusGraph Server, the pre-packaged distribution and the Gremlin
Console. All JanusGraph artifacts are now compiled for Java 11, so applications embedding JanusGraph
must run on Java 11 or newer as well. This change is required by the upgrade to Apache TinkerPop 3.8,
which itself requires Java 11.

JanusGraph is now built and tested with Java 11, 17, 21 and 25. The exceptions are the OLAP modules
(`janusgraph-hadoop` and the Hadoop/Spark based graph computer of the storage backends): Apache Spark
3.3.x, which TinkerPop's `spark-gremlin` is based on, only runs on Java 8 through 17, so OLAP jobs are
only supported on Java 11 and 17. The pre-packaged distribution bundles Cassandra 5.0.9, which itself
only runs on Java 11 and 17, so the embedded Cassandra of the `janusgraph-full` distribution requires
Java 11 or 17 while an external Cassandra cluster can be used from JanusGraph running on any supported Java
version.

Java 17 and newer enforce strong encapsulation of the JDK internals. JanusGraph itself does not need
any `--add-opens` / `--add-exports` options, but some libraries which can be used with JanusGraph still
rely on deep reflection (most notably the Kryo serialization used by Gryo and OLAP), in which case the
options documented by TinkerPop for JDK 17 have to be passed to the JVM (JanusGraph's test suites pass
them on JDK 17 and newer, see the `jdk17-plus-tests` profile of the root `pom.xml`). The Hadoop client
artifacts pulled in by Spark (`hadoop-client-api`, `hadoop-client-runtime`) are aligned with the other
Hadoop 3.4.3 artifacts, because their 3.3.x versions still call `Subject.getSubject()`, which does not
work on Java 24 and newer (this affected the HBase client's user resolution).

Since the default build now targets Java 11, the separate Java 11 build variant has been removed:

* The `-Pjava-11` Maven profile no longer exists. Build JanusGraph with `mvn clean install` on Java 11+.
* The `janusgraph-java-11-<version>.zip` and `janusgraph-java-11-full-<version>.zip` distribution archives
  are no longer produced. Use `janusgraph-<version>.zip` and `janusgraph-full-<version>.zip` instead;
  they are built for Java 11.
* The `-java-11` Docker image tag suffix produced by that build variant is gone. The regular
  `janusgraph/janusgraph:<version>` images are the only ones built; they already use a Java 11 runtime
  (`eclipse-temurin:11-jre`).
* `conf/jvm-8.options` has been removed from the distribution. `bin/janusgraph-server.sh` now always
  reads `conf/jvm-11.options` unless `JAVA_OPTIONS_FILE` is set.

##### Upgrade to Apache TinkerPop 3.8.2

JanusGraph 1.2.0 upgrades Apache TinkerPop from 3.7.3 to 3.8.2. TinkerPop 3.8 is a new minor release
line with a number of breaking changes to Gremlin semantics that may affect existing traversals and
applications. The most notable ones are:

* `store()` was removed in favor of `local(aggregate())`, `aggregate(Scope, String)` was removed and
  `has(key, traversal)` / `has(T, traversal)` were removed (use `where()` instead).
* `none()` was renamed to `discard()`; `none(P)` is now a collection filtering step complementing
  `any(P)` and `all(P)`.
* `P.getOriginalValue()` was removed in favor of `P.getValue()`.
* `java.time.OffsetDateTime` replaces `java.util.Date` as the default date type: `asDate()`, `dateAdd()`
  and `dateDiff()` return `OffsetDateTime`, and `dateDiff()` returns milliseconds instead of seconds.
* The repeat traversal of `repeat()` now consistently uses global semantics: if it contains a barrier step
  (for example `barrier()`, `order()` or `aggregate()`), all traversers of a loop enter the repeat traversal
  at once instead of one at a time, which changes the ordering of results and lets barrier steps see all
  traversers of the loop. JanusGraph's own multi-query batching steps inserted into repeat traversals do
  not trigger this mode, so a `repeat()` without user-defined barriers keeps processing its traversers in
  bounded batches. `RepeatUnrollStrategy` only unrolls simple navigation and filter steps, and `cap()` /
  `inject()` inside `repeat()` are rejected by `StandardVerificationStrategy`.
* `valueMap()`, `propertyMap()`, `groupCount()`, `sack()`, `dedup()`, `sample()` and `aggregate()` reject
  more than one `by()` modulator.
* `property(key, value)` without an explicit cardinality now always resolves the cardinality through
  `Graph.Features.VertexFeatures.getCardinality(key)`. JanusGraph resolves it against the schema of the
  calling transaction (including property keys created but not yet committed in that transaction) and
  falls back to the default cardinality of the configured schema maker for unknown keys.
* Arithmetic in `sum()` and `sack()` promotes to the next wider numeric type on overflow, `split()` with
  an empty separator splits a string into its characters, and floating-point literals in `gremlin-lang`
  scripts are parsed as `Double` instead of `BigDecimal`.
* GraphSON 2.0 and 3.0 only deserialize `TraversalStrategy` implementations that are registered with
  `TraversalStrategies.GlobalCache` (all JanusGraph strategies are registered).
* GraphSON 1.0 with embedded types (`GraphSONMessageSerializerV1`, `TypeInfo.PARTIAL_TYPES`) only deserializes
  explicitly allowed `@class` type ids. GraphSON 1.0 mappers created through `JanusGraph.io()` allow JanusGraph's
  own types automatically. A manually configured `GraphSONMessageSerializerV1` needs
  `allowedTypeIdNames: [org.janusgraph.graphdb.relations.RelationIdentifier, org.janusgraph.core.attribute.Geoshape, org.janusgraph.graphdb.tinkerpop.io.JanusGraphP]`
  next to `ioRegistries` (see the commented examples in `conf/gremlin-server/*.yaml`), and a hand-built
  `GraphSONMapper` needs `JanusGraphIoRegistryV1d0.allowGraphSONTypeIds(builder)` (or
  `addAllowedTypeIdName(...)` with the names of `JanusGraphIoRegistryV1d0.GRAPHSON_ALLOWED_TYPE_ID_NAMES`).
* The `UnifiedChannelizer` of Gremlin Server has been deprecated.

Please review the TinkerPop upgrade documentation for
[3.8.0](https://tinkerpop.apache.org/docs/3.8.0/upgrade/#_tinkerpop_3_8_0),
[3.8.1](https://tinkerpop.apache.org/docs/3.8.1/upgrade/#_tinkerpop_3_8_1) and
[3.8.2](https://tinkerpop.apache.org/docs/3.8.2/upgrade/#_tinkerpop_3_8_2) before upgrading.

##### Updated third-party libraries

JanusGraph 1.2.0 updates its third-party libraries to their latest versions which are compatible with Java 11
and with the libraries JanusGraph builds on (TinkerPop 3.8, Spark 3.3 and Hadoop 3.4). Applications embedding
JanusGraph pick these versions up transitively. The most notable updates are:

* Google Cloud Bigtable HBase client 2.20.2 (from 1.24.0) in `janusgraph-bigtable`. The connection settings
  described in the [Bigtable documentation](storage-backend/bigtable.md) are unchanged.
* `janusgraph-cdc` (new in 1.2.0) uses the Apache Kafka 4.3.1 clients, which require Kafka brokers 2.1 or newer.
* Apache HBase client 2.6.6 (from 2.6.0), Apache ZooKeeper 3.9.6 (from 3.9.2), gRPC 1.84.0 (from 1.66.0),
  Guava 33.7.1 (from 33.3.0), Jackson 2.22 (from 2.17), Log4j 2.26.1 (from 2.23.1), HPPC 0.10.0 (from 0.9.1)
  and Vavr 1.0.1 (from 0.10.4).

##### Apache Cassandra 5.0 support

Starting from version 1.2.0 JanusGraph supports Apache Cassandra 5.0 as a storage backend.
The pre-packaged `janusgraph-full` distribution now bundles Cassandra 5.0.9 instead of Cassandra 4.0.6.
The embedded Cassandra runs on Java 11 and 17 (Cassandra 4.0 only ran on Java 8 and 11). Its
`cassandra/conf/cassandra.yaml` is regenerated from the stock Cassandra 5.0 configuration with the
JanusGraph settings (cluster name, `db/cassandra` data directories) applied; `num_tokens` stays at 256 so
data directories created by earlier `janusgraph-full` distributions keep working. Review the Cassandra
[5.0 upgrade notes](https://github.com/apache/cassandra/blob/cassandra-5.0/NEWS.txt) before reusing an
existing `db/cassandra` directory with the new distribution.

##### ElasticSearch 9 support

Starting from version 1.2.0 JanusGraph supports ElasticSearch 9.

The pre-packaged `janusgraph-full` distribution now bundles Elasticsearch 7.17.29 instead of Elasticsearch 7.17.8.
Elasticsearch 7.17 is the last Elasticsearch line whose JVM can be Java 11: the bundled Elasticsearch runs on the
JDK shipped in its Linux x86_64 tarball or, where that JDK cannot run (for example macOS or Linux on ARM), on the
JDK of the host through `JAVA_HOME`. Elasticsearch 8 requires Java 17 and Elasticsearch 9 requires Java 21 for
its JVM, and since 9.4 its launcher and native libraries are x86_64 only, so bundling them would have made the
embedded Elasticsearch Linux x86_64 only. The native machine learning binaries are no longer part of the
distribution (machine learning is disabled in the bundled `elasticsearch.yml`).

##### OpenSearch 2 and 3 support

Starting from version 1.2.0 JanusGraph supports OpenSearch 2 and 3 with the `elasticsearch` index backend.
OpenSearch provides the Elasticsearch 7 API, which JanusGraph now uses when the cluster reports an OpenSearch
version. Before, JanusGraph rejected OpenSearch versions as unsupported Elasticsearch versions, so OpenSearch 2 only
worked with `compatibility.override_main_response_version`, and OpenSearch 3, which removed that setting, didn't work
at all. JanusGraph rejects other OpenSearch versions, including OpenSearch 1, which reached its end of life, unless the
option below is set. When JanusGraph detects OpenSearch, it ignores `index.[X].elasticsearch.use-mapping-for-es7`,
because OpenSearch 2 removed mapping types.

The new option `index.[X].elasticsearch.major-version` sets the major version of the Elasticsearch API which the
cluster provides (`7` for OpenSearch). If it is set, JanusGraph doesn't ask the cluster for its version, and so
doesn't know whether the cluster is OpenSearch. See [OpenSearch](index-backend/elasticsearch.md#opensearch) for
details, including the settings Amazon OpenSearch Service needs.

##### Elasticsearch 6.0 is no longer supported

JanusGraph 1.2.0 no longer supports Elasticsearch 6.0, and its tests no longer run against it. Elasticsearch 6.0
reached its end of life in 2019, and unlike later versions it does not run the ingest pipeline of a bulk request on
the upsert of an update: a document which a mutation creates through an upsert, such as one an addition recreates
because it is missing from the index, skips the pipeline set with
`index.[X].elasticsearch.ingest-pipeline.[mixedIndexName]`. Upgrade Elasticsearch 6.0 clusters before upgrading
JanusGraph; the oldest Elasticsearch 6 release tested is 6.6.0.

##### Solr 9 support, Solr 8 is deprecated

JanusGraph 1.2.0 uses SolrJ 9.10.1 and supports Solr 9. Solr 8.11 is still supported and tested, but deprecated: Solr 8
reached its end of life, and a future JanusGraph version will drop it. SolrJ 10 requires Java 17 (and Solr 10 Java 21),
which is newer than JanusGraph's minimum Java version, so Solr 10 isn't supported yet.

JanusGraph can be upgraded before the Solr cluster. The configset in `conf/solr` now works with Solr 8.11 and 9.

Solr 9 removed `LatLonType` and the `LRUCache` and `FastLRUCache` caches, which the configset in `conf/solr` of earlier
JanusGraph distributions used, so Solr 9 can't load the collections created with that configset. Before upgrading the
Solr cluster to Solr 9, change the configset of these collections and upload it again (`bin/solr zk upconfig`; in the
HTTP mode, change the files in the `conf` directory of each core):

* Replace the `location` field type (JanusGraph doesn't use it) with
  `<fieldType name="location" class="solr.LatLonPointSpatialField" docValues="true"/>`. Changing only the class
  isn't enough, because `LatLonPointSpatialField` rejects the `subFieldSuffix` attribute of `LatLonType`.
* Change the class of the caches (`filterCache`, `queryResultCache`, `documentCache` and `perSegFilter`) to
  `solr.CaffeineCache`.

The data of these collections stays readable, because Solr 9 still supports the Trie field types of that configset,
although it deprecates them. Solr 9 can't open indexes which were created by Solr 7 or older.

The configset in `conf/solr` now uses the Point field types (with doc values) instead of the Trie field types,
`LatLonPointSpatialField`, `CurrencyFieldType` instead of `CurrencyField`, `CaffeineCache` and `luceneMatchVersion`
9.12. Use it for new collections. An existing collection can only switch to it by recreating the collection and
reindexing the mixed index (`SchemaAction.REINDEX`), because the field types of existing data can't change.

Solr 9 removed the `maxShardsPerNode` parameter of the collection creation, and SolrJ 9 no longer offers it. JanusGraph
still sends `index.[X].solr.max-shards-per-node` when it creates a collection on Solr 8, which puts at most 1 replica of
a new collection on a node by default. Before JanusGraph creates a collection, it asks Solr for its version. The new
option `index.[X].solr.major-version` (for example `8` or `9`) takes precedence over the version Solr reports and saves
that request. If neither is known, JanusGraph assumes Solr 8, because Solr 9 ignores the parameter.

`index.[X].solr.max-shards-per-node` is deprecated, and JanusGraph logs a warning when it is set for Solr 9. After
upgrading to Solr 9, remove this `GLOBAL_OFFLINE` option from the graph's configuration (for example with
`mgmt.remove("index.search.solr.max-shards-per-node")` and `mgmt.commit()` while only one JanusGraph instance is open)
and from the local configuration files.

JanusGraph keeps using the SolrJ clients based on Apache HttpClient (`CloudLegacySolrClient` for SolrCloud, since
SolrJ 9's `CloudSolrClient.Builder` builds the Jetty based HTTP/2 client), so the Kerberos configuration is
unchanged. In the HTTP mode, `index.[X].solr.http-connection-timeout` (5 seconds by default) now applies to the
requests; SolrJ 8's load balancing client connected with its own timeout of 15 seconds. On the Solr server, the
Kerberos authentication plugin (`org.apache.solr.security.hadoop.KerberosPlugin`) is part of Solr 9's `hadoop-auth`
module.

SolrJ 9 is built on Jetty 10, so JanusGraph now manages Jetty 10.0.26 instead of 9.4.58. Applications which embed
JanusGraph and use Jetty 9.4 themselves have to align their Jetty version.

The JanusGraph distribution no longer contains `noggit-0.8.jar`. SolrJ contains its own, newer copy of the `org.noggit`
classes, and when the `org.noggit:noggit` 0.8 artifact (a dependency of `janusgraph-driver` for Spatial4j's GeoJSON
reader) comes first on the classpath, SolrJ fails with
`NoSuchMethodError: 'java.lang.Object org.noggit.ObjectBuilder.getValStrict()'`. Applications which use
`janusgraph-solr` should exclude `org.noggit:noggit` as well: Spatial4j works with SolrJ's copy.

##### Solr keeps the clauses of each condition together

Solr's query parser takes the clauses of a condition's query within another condition as clauses of that one, so
JanusGraph has to group them. It didn't:

* A `textContains` of several words, which Solr gets as a conjunction of its words, failed together with another
  condition which the same mixed index answers, such as `g.V().has('name', textContains('red green')).has('num',
  lt(4))`, with `SyntaxError: Cannot parse '++name_t:(red) +name_t:(green) ...'`. So did an `eq` or `neq` whose value a
  custom `string-analyzer` splits into several terms.
* Within a disjunction of predicates on one key, such a condition, or a `neq`, restricted the other alternatives:
  `has('name', textContains('red green').or(textContains('yellow')))` didn't find a vertex named `yellow`, and
  `has('num', neq(3).or(lt(4)))` didn't find the vertices of `num` 3.
* In a condition which an application builds for the index provider API itself, a negation within a disjunction
  excluded its documents from the whole disjunction, and a negation of a negation matched every document.

Solr now gets each such condition as a group, and a group which starts with a negation starts from all documents
(`*:*`). The other queries are unchanged.

The precision of a shape (`distErrPct=0`), which JanusGraph wrote after the quotes of the query of a key mapped as
`PREFIX_TREE` and after a `geofilt` query, was a clause of its own as well: a term of the default field, `text`.

* The configset in `conf/solr` has no such field, so with it Solr rejected these queries with `undefined field text`:
  every geo condition on a `PREFIX_TREE` key other than a `geoIntersect` of a circle or a box, and a `geofilt` one
  together with another condition of the same mixed index, such as
  `g.V().has('location', geoWithin(Geoshape.circle(48.5, 0.5, 200))).has('num', 3)` on a key of the default mapping.
  A condition of a polygon fails earlier there, as before: that configset's geo field parses no polygons.
* Where the field exists, as in the configset of JanusGraph's tests, a document whose `text` held "0" matched such a
  query on a `PREFIX_TREE` key on its own, and a `geofilt` query within a disjunction.

The precision now goes within the quotes, where Solr reads it. So the query of a shape on a `PREFIX_TREE` key, which
every geo condition there gets but a `geoIntersect` of a circle (a `geofilt` query) or of a box (a range query),
compares the shape as precisely as the field's grid allows, rather than with the field's `distErrPct`. Where that is
larger than 0, such as 0.025 in Solr's sample `location_rpt` field, such a query may take longer, as it refines more
cells along the shape's edge; in the configset in `conf/solr`, it is 0 already, so nothing changes there. A `geofilt`
query takes no such option and gets none.

##### Solr no longer ignores a condition whose value has no terms

On Solr, a condition whose value the key's analyzer turns into no terms, such as punctuation or a stop word, matched
what the other conditions matched: JanusGraph sent no clause for it, or a clause which Solr's query parser dropped. So
`g.V().has('kind', 'p').has('title', textContains('!!!'))` found every vertex of kind `p`, also those without a title,
`g.V().has('title', textContains('!!!'))` alone found every element of the mixed index, and its `count()` counted them
all. `textContainsPhrase`, `textContains` of a key with a custom `text-analyzer` and `eq` of a key with a custom
`string-analyzer` found nothing alone, but what the other conditions found next to them. Now such a condition finds
nothing, as on Lucene, Elasticsearch and OpenSearch, and as the text predicates find in memory, while a `neq` of such a
value still finds every element with a value.

A `neq` of a value which a custom `string-analyzer` splits into several terms found only the elements which hold none of
the terms on Solr. It now finds the elements with a value which `eq` doesn't find, those which lack one of the terms or
more, as on Lucene, Elasticsearch and OpenSearch: with "Tom and Jerry" and "Spike" under the standard analyzer,
`neq('Tom Spike')` found neither of them, and now finds both.

JanusGraph splits the value of a condition with the key's `text-analyzer` or `string-analyzer`, or with the standard
tokenizer for a text key without one, while Solr analyzes the key's field as its schema says, so the two should agree.
Where they don't, a stop word which only the field's type drops, of a key without an analyzer parameter, is still
ignored. And a value which only JanusGraph's analysis drops, such as symbols which the field keeps, now matches nothing:
`textContainsPhrase`, and `textContains` and `eq` of a key with a custom analyzer, find nothing for it, where they found
the elements which hold it, and `neq` finds these elements too.

The `string-analyzer` or `text-analyzer` of a key on Solr may name a tokenizer, such as
`org.apache.lucene.analysis.core.WhitespaceTokenizer`, as the documentation of the field mappings says, as well as an
analyzer. Since JanusGraph 1.0, a tokenizer made `textContains`, `eq` and `neq` fail with a `ClassCastException`: it now
splits their values alone, as it did in JanusGraph 0.6.

No reindexing is needed: only the queries change.

##### Lucene counts more than a thousand matches exactly

A `count()` which a Lucene mixed index answers, such as `g.V().has('age', lt(2000)).count()`, and the totals of a direct
index query, `vertexTotals()`, `edgeTotals()` and `propertyTotals()`, took the total hits of a search for one document,
which Lucene computes exactly only up to 1000 hits: past that threshold it may skip the documents which can't make the
top, and the total is only a lower bound, so a count of more than a thousand matches could come out as low as 1001. A
`mean()` which the index answers divided its sum by that count, and could come out too high. Lucene now counts the
matches. Elasticsearch and Solr counted exactly already.

##### Apache Lucene 9

`janusgraph-lucene` now uses Apache Lucene 9.12.3 instead of 8.11. A JanusGraph installation can contain only one
Lucene version, and Solr 9 is built on Lucene 9 (Lucene 10 requires Java 21).

Lucene 9 opens indexes which were created by Lucene 8 (JanusGraph 0.6.0 to 1.1.x), so existing Lucene mixed indexes keep
working without a reindex. Once JanusGraph 1.2.0 has written to such an index, earlier JanusGraph versions can't open it
anymore. Lucene 9 can't open indexes created by Lucene 7 or older (JanusGraph 0.5.x and older), even if they were
written by Lucene 8 later. Delete the directories of such indexes and reindex the mixed indexes.

Minimum and maximum aggregations of `Float` properties which the Lucene index computes (for example
`g.V().has("name", "bob").values("weight").max()`) now return the right values: they used to read the indexed double
values as floats.

Custom analyzers (the `string-analyzer` and `text-analyzer` mapping parameters of the Lucene and Solr indexes) are
loaded by class name, so they have to exist in Lucene 9. Lucene 9 renamed the `lucene-analyzers-common` artifact to
`lucene-analysis-common` and moved a few analyzers to other packages, for example `ClassicAnalyzer` to
`org.apache.lucene.analysis.classic` and `UAX29URLEmailAnalyzer` to `org.apache.lucene.analysis.email`.

##### `has(key)` on Lucene finds the elements with a `LIST` or `SET` key of numbers, dates or booleans

On a Lucene mixed index, `has(key)` of a key of `LIST` or `SET` cardinality whose values are numbers, dates, instants or
booleans, such as `g.V().has("weights")`, found no elements in JanusGraph 0.6.0 to 1.1.x, on vertex, edge and vertex
property indexes alike, and its `count()` was 0. Lucene indexes such values as points alone, without the doc values or
norms which the exists query of `has(key)` read. That query now finds the elements which hold a value of such a key, by
reading all the values of the key in the index: roughly 1 ms a query per million values, also with a limit or a
selective condition beside it. No reindexing is needed, as Lucene writes these keys as before.

##### Names, dates and searched text no longer depend on the default locale

JanusGraph converts the case of the names it reads and writes in the root locale, and lower-cases the text it searches
case-insensitively one code point at a time, as the analyzers of the index backends do. Both followed the JVM's default
locale. In a Turkish or Azerbaijani locale `I` lower-cases to a dotless `ı` and `i` upper-cases to a dotted `İ`, so with
such a default locale JanusGraph didn't know a mapping given by its name in lower case (`string`), the type of a
geoshape built from a JTS geometry (`MultiPoint`), a time unit in upper case (`MINUTES`) or the shorthand of a storage
backend in upper case (`INMEMORY`), and it let a key or a label be named `ID`, a name which other JVMs reject as a
system name. It sent Elasticsearch geo queries with relations which Elasticsearch rejects (`wıthın`), named the
Elasticsearch index of a store whose name holds an `I` otherwise than other JVMs do, and didn't wait for Solr replicas
which were recovering. The dates sent to Solr are formatted in the root locale too, where a Thai default locale
formatted them in its own calendar.

Text predicates evaluated in memory, and the text values which JanusGraph lower-cases for Elasticsearch queries and for
Lucene, now turn the dotted capital `İ` into `i` and a capital sigma at the end of a word into `σ` in every locale, as
the analyzers do: `String.toLowerCase` made an `i` followed by a combining dot above, and a final sigma, `ς`. A Lucene
index needs a reindex for queries to find text values holding a dotted capital `İ` or a word-final capital sigma, or an
`I` written by a JVM with a Turkish or Azerbaijani default locale. A mixed index on Elasticsearch whose store name holds
an `I` or a dotted capital `İ`, and whose index such a JVM created, needs one too.

##### Strings longer than 16,000 UTF-16 units keep their unpaired surrogates

JanusGraph stores a string longer than 16,000 UTF-16 units compressed. It wrote each unpaired surrogate of such a
string, a unit from U+D800 to U+DFFF which isn't half of a surrogate pair, as a question mark, so the string came back
from storage with question marks in their place. Strings which differ only there were stored alike: the values of a
`SET` property became one, and a unique composite index took such strings for duplicates. Such strings now keep their
unpaired surrogates, as shorter strings do: an unpaired surrogate is compressed as the three bytes which UTF-8 would
give its code point (WTF-8). Every other string is stored byte for byte as before, and strings stored before read as
before:

* A string stored before keeps its question marks, and so does its composite index entry, which a lookup by the string
  as it reads back finds. A lookup by the string with its unpaired surrogates finds only the entries written since, and
  a unique index doesn't take the two for duplicates.
* JanusGraph versions before 1.2.0 read such a string which 1.2.0 wrote with U+FFFD in place of each unpaired surrogate.
  Where its bytes are part of a key, they can't remove it: a value of a `SET` property stays, and so does a composite
  index entry, which keeps a unique value taken. Upgrade every instance before such strings are written, or afterwards
  remove the leftover values with 1.2.0 and replace the composite indexes concerned with new ones: neither `REINDEX`
  nor `REMOVE_STALE_ENTRIES` removes the entry of an element which still exists.

##### Zombie instances auto-close during index status update operations

Starting from version 1.2.0 JanusGraph can automatically force-close JanusGraph instances that are unreachable
during index status update operations.

To enable this behavior, users can set the following configuration:
```
graph.management-auto-close-stale-instances=true
```

By default, an instance is considered stale if it is not reachable for more than 2 minutes. However, this 
threshold can be adjusted using the following configuration:
```
graph.management-ack-timeout=240000 ms
```
This is a breaking change for users who use the `JanusGraphIndexStatusUpdate` interface.

##### Lucene range queries reach zero, negative decimals, the infinities and the ends of `long`

A comparison of decimals on a Lucene mixed index, `lt`, `lte` or `neq`, didn't find zero or any negative value, as its
range started from the smallest positive double, and `gt`, `gte` or `neq` didn't find positive infinity: a vertex with
a score of 0 wasn't found by `has("score", lt(0.01))`. A strict comparison of whole numbers at an end of the range of
`long`, such as `neq(Long.MAX_VALUE)` or `lt(Long.MIN_VALUE)`, threw an `ArithmeticException`, and so did a raw query
such as `time:{9223372036854775807 TO *]`. Now these comparisons find what they should, a strict bound with nothing
beyond it finds nothing, and an open end of a raw range in an exclusive bracket, as in `{5 TO *}`, keeps the end of the
type. A comparison with a zero bound, such as `lt(0.0)` or `gte(-0.0)`, finds the same vertices whichever sign its zero
has, as it does without the index, whereas Lucene orders `-0.0` below `0.0`. A comparison with NaN, which Lucene
stores and orders above positive infinity, also finds what it does without the index: `eq`, `lte` and `gte` of NaN find
NaN, `lt` and `gt` of NaN nothing, and `neq` of any other value finds NaN as well. A raw range reaches NaN by a NaN
bound, as in `score:[5 TO NaN]`.

##### Vertex-centric ranges of `Float` and `Double` keys hold what their comparisons hold

Where a vertex-centric index sorts the edges or properties of a vertex by a `Float` or `Double` key, it holds them in an
order which puts `-0.0` before `0.0` and NaN after positive infinity, while the comparisons of a range take `-0.0` and
`0.0` as equal, and NaN as equal to NaN alone and comparable with no other value. A range of the key with an end
returned the relations which the index holds between its bounds, and the slice of a range from a start without an end,
which JanusGraph checked in memory, began at its start. So `outE('rated').has('score', lt(0.0d))` returned an edge with
a score of `-0.0`, `lte(-0.0d)` missed one of `0.0`, `lt(Double.NaN)` returned every edge with a score but NaN,
`lte(Double.NaN)` every edge with a score, and `gte(0.0d)` missed an edge with a score of `-0.0`, also up to an end, as
in `between(0.0d, 1.0d)`. Two conditions on such a key were combined in the order of the index too, also where no index
sorts by the key, and so were two of a `Float` or `Double` value on a key of type `Object`:
`has('score', gte(0.0d)).has('score', lte(-0.0d))` and `has('score', -0.0d).has('score', gte(0.0d))` returned nothing,
and `has('score', Double.NaN).has('score', gt(1.0d))` returned the edges scored NaN where an index sorts by the score.
These queries now return the relations whose values the comparisons hold, as a Lucene mixed index finds them (see
"Lucene range queries reach zero, negative decimals, the infinities and the ends of `long`"): a bound at either zero
holds both zeros where it is inclusive and neither where it is strict, `lte` and `gte` of NaN hold NaN, and `lt` and
`gt` of NaN nothing. An equality still tells `-0.0` from `0.0`, as it does without the index. The examples write their
decimals with a `d`, as Groovy, which the Gremlin Console runs, reads `-0.0` as a `BigDecimal`, which has no negative
zero.

The slice of a range from a start, such as `outE('rated').has('score', gt(1.0d))`, now ends before NaN, so that the
index answers such a range of a `Float` or `Double` key alone, where JanusGraph checked it in memory, as it answers a
range of a key of another type (see "Ordered traversals leave out the elements which have no value of an order key").
What the index holds doesn't change, so nothing needs to be reindexed.

##### Lucene no longer keeps the floats, and the strings with unpaired surrogates, removed from `LIST` and `SET` keys

On a Lucene mixed index, most floats (`Float`) removed from a key of `LIST` or `SET` cardinality stayed in the
element's document, as did the float which such a key of an edge held before it was set to another one, and `eq` and
the ranges kept finding the element by them: after `g.V(v).properties("weights").drop()`, `g.V().has("weights", 0.1f)`
and `g.V().has("weights", gt(0f))` still found `v`. Lucene stores a float as the double which it widens to, and
compared the removed float with the stored values by its own decimal string, which differs from the double's for most
floats: `0.1` against `0.10000000149011612`. Floats whose strings are the same, such as `1.5f` or `-2.5f`, were
removed. A string with an unpaired surrogate stayed likewise, whatever its mapping, as Lucene stores U+FFFD in place of
the surrogate. Lucene now compares a removed value with the stored ones in the form in which it stores them. What it
writes doesn't change. A string longer than 16,000 UTF-16 units is removed too where storage gives it back with its
unpaired surrogates, as it does from 1.2.0 on (see "Strings longer than 16,000 UTF-16 units keep their unpaired
surrogates"); one which an earlier version stored comes back with a question mark in place of each unpaired surrogate,
and stays in the index when it's removed.

In exchange, a `SET` key mapped as `STRING` or `TEXTSTRING` which holds two strings that Lucene stores alike, which
differ only in an unpaired surrogate, or in one and U+FFFD, holds one entry for both, whichever came first, so once one
of them is removed, the other isn't found either. Two instants of one millisecond share one entry in the same way, as
before.

What an earlier version left in an index stays there: the removed values, and a second copy of a value which a `SET`
key held when the value was set again, so that removing that value now takes out one of the two. A reindex writes the
document of each element which holds a value of the index anew, without them, but leaves the document of an element
which holds none as it is. To clear those too, stop the instances, delete the directory of each mixed index concerned,
`index.[X].directory/<index name>`, and reindex those indexes. They stay enabled meanwhile, so until the reindex has
finished, their queries miss the elements which it hasn't written yet.

##### Elasticsearch, OpenSearch and Solr compare decimals with zero, NaN and the infinities as JanusGraph does

A comparison of a `Float` or `Double` key with a bound at zero didn't find on an Elasticsearch, OpenSearch or Solr
mixed index what it finds without an index. These indexes order `-0.0` below `0.0`, while JanusGraph's comparisons
hold the two zeros equal, and only `eq` and `neq` tell them apart: `has("score", lt(0.0))` found the elements with a
score of `-0.0`, `gt(-0.0)` those with `0.0`, `gte(0.0)` missed those with `-0.0`, and `lte(-0.0)` those with `0.0`.
Now a bound at either zero finds the same elements whichever sign its zero has, as on Lucene.

These indexes also order NaN above positive infinity, while NaN equals NaN alone and compares to no other value. On
Solr, `lt` and `lte` of NaN found every value, and `gte` of NaN missed NaN. Now `eq`, `lte` and `gte` of NaN find NaN,
`lt` and `gt` of NaN nothing, and `neq` of NaN every other value, as on Lucene.

Elasticsearch and OpenSearch hold neither NaN nor the infinities: they reject the document, or the update of the
document, of an element with such a value of a `Float` or `Double` key, so that the mixed index misses a new element,
or keeps an existing element's document as it was before the change, and JanusGraph logs that the index mutation
failed. Yet `lt` and `lte` of NaN found every value of a `Double` key on Elasticsearch 7 and later and on OpenSearch,
and of a `Float` key on Elasticsearch 8 and later. And a comparison with NaN or an infinity failed with "Could not call
index" where the cluster rejected the query: `eq` and `neq` of a `Double` key on Elasticsearch 6 to 8 and on
OpenSearch, every comparison of a `Float` key on Elasticsearch 6 and 7 and on OpenSearch, and every comparison of either
key on Elasticsearch 6. Now such a comparison isn't sent to them: as every value they hold is finite, it finds every
element with a value of the key where any finite value passes it, as `lt` of positive infinity and `neq` of NaN do, and
none otherwise.

Only the queries change, so no reindexing is needed.

##### Ranges and not-equals of a `TEXTSTRING` key compare its strings whole

A key mapped as `TEXTSTRING` holds each string whole in a field of its own, which the index sorts the key by, and its
words in its text field. A range on such a key, `lt`, `lte`, `gt`, `gte` or `between`, compared its bound with the
words, which are in lower case, rather than with the string, on Lucene, Elasticsearch and OpenSearch: with names "Long
John Don", "Long Little Lewis", "Middle Sister Mabel", "big brother bob" and "Zed", `has("name", lt("Long Zed"))` found
none of them, and `gt("Middle Sister Mabel")` all five. A `neq` read the text field on Elasticsearch, OpenSearch and
Solr: `neq("Long John Don")` left out every element which holds all the words of its value, in any order and case, on
Elasticsearch and OpenSearch, such as "Don John Long", and every element which holds them as a phrase on Solr, such as
"Long John Don Jr". The comparisons now read the whole strings, in the order the key is sorted by, as `eq`,
`textPrefix`, `textRegex` and `textFuzzy` already did on every index, and as Solr's ranges did. The predicates on words,
such as `textContains`, still read the text field. No reindexing is needed for this: each index has written the whole
strings since it began to support `TEXTSTRING`.

Two more fixes on Lucene. Removing a value with upper-case letters from a `LIST` or `SET` key mapped as `TEXTSTRING`
left it in the field of the whole strings, where `eq`, `neq`, `textPrefix`, `textRegex` and `textFuzzy` still saw it,
and the ranges, which now read that field, would too. It's removed from there now; a value removed before this fix stays
there until the index is reindexed. And the negated text predicates and `textContainsPhrase` on a `TEXTSTRING` key
failed with "Could not call index", as Lucene accepted them but couldn't answer them. JanusGraph now checks them in
memory, as it does on keys of the other mappings.

On Lucene, Elasticsearch and OpenSearch, a `TEXTSTRING` key with a custom `string-analyzer` holds the terms of that
analyzer in the field of its whole strings, as a key mapped as `STRING` with that analyzer does: a range compares its
value, which isn't analyzed, with those terms, while `eq` and `neq` first split their value with that analyzer.

##### Fixes to text predicates and `SET` keys on Lucene and Solr

Lucene now finds the elements which Elasticsearch and OpenSearch find in three more cases.

`textContainsRegex` on a key mapped as `TEXTSTRING` matched its expression anywhere in a word, so
`textContainsRegex("lit")` found "Long Little Lewis", and `textContainsRegex("l.*e")` found "Middle Sister Mabel" too.
A word now matches when the expression matches it whole, as the predicate is defined. An expression which was valid
only within the `.*` around it now fails, as on Elasticsearch: one which ends in a backslash, or `abc|`, which matched
every word. The expression is put in lower case, as the words are, as before: `textContainsRegex("Lit*le")` finds "Long
Little Lewis", as on Elasticsearch and Solr, while the predicate checked in memory, as on the elements a transaction
changed, doesn't. Putting it in lower case also turns an escape such as `\W` into `\w`, as on Elasticsearch.

A `SET` key mapped as `DEFAULT`, `TEXT` or `TEXTSTRING` holds the words of each of its values in lower case, so two
values which differ only in case have the same words. A value added beside such a variant of it, in the same
transaction or a later one, took the place of the variant's words instead of adding its own, and once one of the two
values was removed, the other had no words left: with "zed" and "Zed", removing "zed" made `textContains("zed")` miss
the vertex. Lucene now replaces the words of an added value only where the document holds the value itself: as the
field of the whole strings of a `TEXTSTRING` key tells, and on a `DEFAULT` or `TEXT` key, which has no such field, where
a transaction puts the value back, as when a vertex property is replaced by one of the same value. An index provider
tells such an addition by the new `IndexMutation.isReAddition`. On a `DEFAULT` or `TEXT` key, a value which reaches the
index twice otherwise has its words twice, and they stay findable after the value is removed, until the element is
reindexed. That takes a reindex or the transaction recovery which writes the element between the storage commit of the
transaction which added the value and its index mutation, or a reattempt of a write whose commit failed after Lucene
wrote it (see below). Both are rare, and the values of `LIST` keys already behave so. Words lost before this fix stay
lost until the index is reindexed.

On Solr, a value of a `SET` or `LIST` key which a transaction removed and added back was held twice, as when a
transaction sets a value which a `SET` key holds and so replaces its property. The mutation drops such a removal and
keeps the addition, which Solr's atomic update `add` appended to the values the document holds, while a later removal,
Solr's `remove`, takes out one occurrence of a value. So once the value was removed, `textContains`, `eq` and the other
predicates still found the element, on every mapping. Solr now leaves out an addition which puts back a value the
mutation removed, as the document still holds it. Elasticsearch adds a value to a `SET` key only where the key doesn't
hold it already. A value of a `LIST` key which a transaction removes and adds back is still held twice on Lucene and
Elasticsearch.

A mutation which Lucene reattempts after a failure is now applied once, save where a store's commit failed after Lucene
wrote it. The stores which committed before the failure are left out of the reattempt, and the store which failed
discards what it wrote before it failed. Before, the reattempt applied those changes again: it added the values of
`LIST` keys a second time, and removed a second entry of a removed value of a `LIST` key, or the words of a case variant
of a removed value of a `SET` key. And what a store wrote before it failed, also in a restore, was made to last by the
next commit of the store, or by closing the index, where no reattempt followed. A commit which fails after Lucene wrote
it takes an I/O error at its very end, such as a missing file of the previous commit, and the reattempt then applies
its store again. A writer which a failure closed outside a write, such as a background merge which fails on a full
disk, is now replaced by the next write of its store, which failed before, and a failure to open a writer, such as too
many open files, is reattempted.

`eq`, `neq` and `textContains` of a value which the analyzer gives no terms for, such as punctuation or a stop word of a
custom analyzer, added no condition to the query: alone, they found every element in the index, with the key or
without it, and a count of them failed with "Query must not be null". (`eq` and `neq` split their value only on a key
with a custom `string-analyzer`.) Now `eq` and `textContains` find no element, and `neq` every element with a value.
A `neq` of a value of several terms found the elements which hold none of its terms, and the elements without a value,
instead of the elements with a value which `eq` doesn't find, which lack one of its terms or more: with "Tom and Jerry"
and "Spike" under the English analyzer, `neq("Tom Spike")` found neither of the two, only an element without a value.

##### Faster mixed-index reindex with batched document restores

Mixed-index reindex jobs (`SchemaAction.REINDEX` against an Elasticsearch, Solr or Lucene index) now
flush restored documents to the index backend in bounded batches while the storage scan is still
running, instead of buffering a whole scan segment and flushing it once. This reduces the number of
bulk requests, transaction commits and management-system reads per reindexed element and bounds worker
memory.

This behavior is **enabled by default**. Two new configuration options control it:
```
schema.reindex.mixed-index-batch-enabled=true
schema.reindex.mixed-index-batch-size=1000
```
`schema.reindex.mixed-index-batch-size` is the number of documents a reindex worker buffers before
issuing a single `restore` (bulk) call. A worker buffers up to this many documents in memory and a
reindex runs several workers in parallel, so peak heap grows with `mixed-index-batch-size` ×
reindex-threads × average-document-size — raise it only when documents are small and workers have
headroom.

Be aware of the following behavior changes when batching is enabled (the default):

-   Restored documents become visible in the index **incrementally**, as each batch is flushed, rather
    than once per scan segment. This is safe because a reindex is idempotent and rebuilds index state
    from the graph as the source of truth; a reindex interrupted partway leaves partially-populated
    index documents that a re-run deterministically completes.
-   The reindex flush cadence is now driven by `mixed-index-batch-size` rather than by the storage
    page size (`storage.page-size`).

To restore the previous storage-page-sized, flush-once-per-segment behavior, set
`schema.reindex.mixed-index-batch-enabled=false`. See the
[Elasticsearch reindex tuning guide](index-backend/elasticsearch.md#reindex-optimization) for tuning
the batch size, reindex threads and `index.[X].elasticsearch.bulk-refresh` together.

##### Lucene analyzes each field with the key information of the transaction at hand

The analyzer of a Lucene store kept the key information of the transaction which first wrote to or queried the store,
and resolved every field through it from then on. Once that transaction had closed, its key information could no
longer read the schema: when a schema change to the index, such as disabling or re-enabling it, had reached the
transaction after its last use of the store and before it closed, the store's next write or query failed, with an
`AssertionError` in `StandardJanusGraphTx.getSchemaVertex` where assertions are enabled and otherwise with
`Index with name [...] is unknown or not configured properly`. And a key added to the index after that transaction
had last read the index's keys was unknown to it, so its values were indexed with the standard analyzer instead of
the one configured for its mapping or its `TEXT_ANALYZER` or `STRING_ANALYZER` parameter. Text keys stayed
consistent between writes and queries until the instance restarted, after which the new instance's analyzer knew the
key and queries no longer found the values indexed before; string-mapped and UUID keys were missed within the same
instance already, as their exact, prefix, regex, fuzzy and range queries compare the raw value with what the
standard analyzer indexed. The analyzer now resolves each field through the key information of the transaction on
whose behalf the field is analyzed.

##### Lucene finds the words of a string which ends in an unpaired high surrogate

On a Lucene mixed index, a string value of a key mapped as `DEFAULT`, `TEXT` or `TEXTSTRING` which ended in an unpaired
high surrogate, a unit from U+D800 to U+DBFF without the low half of its pair after it, was indexed without the words
which Lucene's standard tokenizer read last along with the surrogate, all of them in a short value:
`textContains("words")` didn't find an element whose value was `"Tail Words\uD800"`. A later write of the element's
document found them, as it analyzed the string as Lucene had stored it, with U+FFFD in place of the surrogate. Such a
string is now analyzed with U+FFFD from its first write, and so is a query value: a `textContains` value which ended in
an unpaired high surrogate gave no words and found every element of the index, and a `textContainsPrefix` value found
none, where both now find the elements with its words. A value written before keeps its words missing until its
element's document is written again, as by a reindex or an update of another of its values in the index.

##### Faster OLAP scans (signal-based row hand-off)

The OLAP scan pipeline behind reindex and other scan jobs now hands rows between its internal threads
using blocking `take()` and sentinel markers instead of polling bounded queues on a fixed timer. On
fast backends (notably CQL/Cassandra) this removes per-row hand-off latency that could otherwise
dominate scan wall-clock time, speeding up single-node reindex and other full scans by a large factor.
No configuration or user action is required.

##### OLAP jobs end their transactions, and jobs which run at once create their compute keys

The OLAP jobs of `FulgoraGraphComputer` left transactions open until the graph closed: their scans started one for each
processor and work block of each iteration, which nothing closed, the job's thread kept the one in which it attached the
elements of the job's memory, and a new result graph is a transaction, which closing the job's `ComputerResult` didn't
end. An instance acknowledges a schema change only once the transactions which were open when the change arrived have
closed, so a graph which had run a job could no longer register a new index: the index stayed `INSTALLED`. A job now
ends the transactions of its scans and of its thread once it has ended, and closing a `ComputerResult` rolls back the
transaction of its new result graph, which can't be used afterwards. The vertices and edges among the values of a job's
memory, which the side effects of a traversal collect, are detached from the scans' transactions when the job ends, with
their properties, so that a later job of the traversal and the user can still read them; the elements of a traversal's
results are read in the reading thread's own transaction, which it opens on demand and should close. Close the
`ComputerResult` of a job whose result graph is new once done with `result.graph()`, as its transaction holds up the
acknowledgement of schema changes until then.

Of the jobs which ran at once and created the same compute key, all but one failed: the lock of the key's name failed
their commits, and an `IllegalArgumentException` saying that the transaction had already been closed hid that failure. A
job whose commit fails on such a lock, of JanusGraph's own locker, now waits twice `storage.lock.wait-time`, then twice
as long each time, and creates the keys which are still missing, making up to `storage.lock.retries` attempts.
`JanusGraphManagement.rollback()` no longer throws after a commit which failed.

##### OLAP traversals no longer fail or lose results when the processors of a scan clone their program at once

An OLAP traversal could fail with `Failed to process [N] vertices in vertex program iteration [K]`, where each vertex
which failed logged `The provided key is not a memory compute key` or a `NullPointerException`, or return too few
results without an error. The processors of a scan clone the job, and the traversal's `TraversalVertexProgram` with it,
for each work block of `10 × storage.buffer-size` vertices, 10,240 by default, so in a scan of more than two blocks on
several processors they may clone the program at the same time. Each clone numbers the steps of its own copy of the
traversal, and TinkerPop's copies of a traversal share the counter with which they are numbered: copies numbered at the
same time got mixed-up step ids, which the job's memory and the other clones didn't know, or knew as other steps. Vertex
programs are now cloned one at a time.

##### OLAP traversals no longer fail when some workers of an iteration add to a side effect which others read

An OLAP traversal which reads a side effect in the iteration in which it adds to it, as
`g.V().where(without("x")).aggregate("x")` does, could fail with `Failed to process [N] vertices in vertex program
iteration [K]`, where each vertex which failed logged a `ConcurrentModificationException`, or read some of the values
which other vertices added in the same iteration. The memory of a `FulgoraGraphComputer` job reduced each value which a
worker added to a key into the key's value at once, and the reducer of a collection, as that of `aggregate()`, adds to
the collection itself, which the other workers were reading. The values added to a key which the workers read, a
broadcast `MemoryComputeKey`, are now reduced with each other, into the first one, and join the key's value once the
iteration's workers have ended, where the key's reducer is `Operator.addAll` or isn't one of TinkerPop's `Operator`s.
`TinkerGraphComputer` and `SparkGraphComputer` likewise reduce each worker's (task's) additions into the first one.
TinkerPop's other operators change neither argument, so their keys still take each addition at once.

A vertex program which adds to such a key must therefore add values which are mutable, of the key's own kind, and which
it no longer uses, as the first value added decides how the iteration's additions combine: after an immutable
collection, as one of `Collections.singletonList()`, the vertices which add to the key fail, and sets added to a list
lose the elements which several of them share. A reducer of the program's own must be associative, and take two
additions.

So must the reducer of a traversal's side effect given to `withSideEffect(key, value, reducer)`. Unless it is
`Operator.addAll` or `Operator.assign`, `aggregate()` adds each element to the side effect on its own, and so does a
step which calls `Traverser.sideEffects(key, value)`, so the reducer now combines two elements where it took the side
effect's value and an element. A reducer which adds an element to the side effect's set, as
`(a, b) -> { ((Set) a).add(b); return a; }` does, fails, as on `TinkerGraphComputer`, where `Operator.addAll`, given a
collection to start from, collects the elements.

When the iteration ends, its additions are still held while they join the key's value, so a key which already holds
values holds the iteration's additions twice for a moment; a job close to its heap limit may run out of memory. Where
the key's value is an empty `BulkSet`, as the side effect of `aggregate()` is at first, the additions take its place
instead. `TinkerGraphComputer` reduces each worker's additions into the key's value as that worker ends, so it holds a
worker's share twice.

##### Opt-in parallel token-range scan for CQL full scans

CQL full-table scans (used by reindex and other OLAP jobs) can optionally be split into several
token-bounded queries instead of a single coordinator-funneled scan:
```
storage.cql.parallel-scan-token-ranges=1
```
The default value `1` preserves the previous single-query behavior. When set above `1` and the Murmur3
partitioner is in use, scan jobs (reindex and other jobs running through the scan-job framework) drain
each token range on its own row-collection pipeline — its own data-puller threads and merge thread —
so the storage scan runs fully in parallel across ranges and producer throughput scales with the range
count until the cluster saturates. Non-scan-job callers of a whole-table scan receive the ranges as
token-bounded queries streamed back-to-back in token order (bounded coordinator scans, without extra
parallelism). Each range adds concurrent scan queries against the cluster (one per scan-job query,
times the number of ranges), so very high values can overload the cluster; a small multiple of the
cluster's node count is a sensible starting point. The option is ignored for non-Murmur3 partitioners.

##### CQL scan-only page size

Full-table scans can use their own CQL page size instead of the OLTP-oriented `storage.page-size`:
```
storage.cql.scan-page-size=0
```
The default `0` keeps using `storage.page-size`. Since a full scan streams many rows per request, a
page size several times larger than the OLTP page size usually cuts scan round trips (and total scan
time) substantially; a few thousand rows per page is a reasonable value. Scan pages are additionally
fetched with a one-page lookahead, overlapping the network wait of the next page with client-side
processing of the current one — this pipelining is always on and needs no configuration.

##### PER PARTITION LIMIT pushdown for CQL scans

Scan queries now push their per-key entry limit into the CQL query as `PER PARTITION LIMIT`
(enabled by default):
```
storage.cql.scan-per-partition-limit-enabled=true
```
Scan jobs issue a grounding (key-existence) query with a per-key limit of 1; previously every cell of
every row slice was streamed to the client and discarded there, so the grounding query alone
transferred the whole table — including adjacency data irrelevant to the job. With the pushdown the
server stops after the per-key limit (one cell per key for the grounding query), which substantially
reduces scan time and network transfer on graphs with wide rows (many edges or properties per vertex).
Requires `PER PARTITION LIMIT` support in the backend (Apache Cassandra 3.6+, ScyllaDB). A
CQL-compatible service that rejects the clause (e.g. Amazon Keyspaces) automatically falls back to
plain scan statements — store open logs a warning and continues instead of failing; set the option
to `false` to skip the attempt entirely.

##### Scan jobs fail loudly on data-puller errors

Previously, when an internal scan data-puller thread died on a storage error, the scan completed
"successfully" with silently missing rows — for a reindex this could ENABLE an incomplete index. A
scan job now fails with a `TemporaryBackendException` describing the failed puller instead of
returning a partial result, and it fails fast: the error surfaces as soon as the dead puller's
end-of-data marker is observed rather than after the remaining key space has been streamed and
discarded.

##### OLAP jobs no longer drop the tasks which they run after their scans

The phases of a `FulgoraGraphComputer` job which run on a pool of workers after its scans could end with some of their
work missing, and without an error: the execution of the vertex program on the partitioned vertices, the reduce stage of
a map-reduce, and the writing of the computed properties into the graph. Once all of a phase's tasks were submitted, the
pool waited 10 s for them and then dropped those which hadn't started: on one worker, a program which took 100 ms on
each of 140 partitioned vertices ran on about 105 to 110 of them. A reduce which failed was lost as well, and so was a
batch of computed properties whose transaction couldn't start.

The pool now waits for all its tasks as long as they keep ending. Where none ends for `computer.task-progress-timeout`,
10 minutes by default, it interrupts the running tasks, drops the others and fails the job, whose failure is caused by
the pool's, which names the phase and the tasks left, as nothing else can stop a job whose task never ends: neither
cancelling its future nor closing the graph interrupts it. As for every duration, a value without a unit is in
milliseconds, and one of about 292 years or more, such as 9223372036854775807, waits indefinitely. A task which throws,
as a reduce which fails or a batch of computed properties whose transaction can't start, fails the job, and the tasks
which haven't started are then skipped. The execution on a partitioned vertex and the commit of a batch of properties
count their own failures, as before, which fail the job once all the tasks have run. A map-reduce's `workerStart()` now
runs before its reduces and `workerEnd()` after them, on the job's thread and also after a failure, where both ran as
tasks of their own, in any order with the reduces.

##### Scan merge no longer loses data on writes concurrent with the scan

The multi-query scan merge matches each secondary slice query's rows against the grounding
(key-existence) stream. A key written while the scan runs can appear only in a secondary stream —
the grounding puller had already passed its position — and such a row can never match. Previously
it permanently occupied the merge's single pending slot for that query, so every later key was
silently merged with empty results for the query: a reindex on a live graph produced documents
missing that query's data for the rest of the scan. On backends whose scans iterate keys in their
natural order the merge now classifies every row directly against the grounding key (a merge join),
so stale rows are dropped outright; on token-ordered backends (such as CQL with the Murmur3
partitioner), where that order is not computable client-side, a bounded per-query buffer of
unmatched rows recovers by dropping the rows the grounding stream has provably passed. Keys written
during the scan are unaffected either way: they are indexed by normal live-write index maintenance,
never by the scan itself. Because the merge join is only sound on a scan that really iterates keys
in their natural order, a multi-query scan now also verifies that promise against the stream as it
is consumed and fails the scan if the store violates its declared key order, instead of silently
dropping rows.

##### CQL scans under the Murmur3 partitioner use the lossless merge join

Cassandra's Murmur3 ring order — token first, key bytes among equal tokens — is now computed
client-side through the driver's token factory (the same code token-aware routing relies on) and
declared to the scan framework via the new `StoreFeatures#getScanKeyOrder()` hook. Multi-query CQL
scans, including the split-parallel pipelines of `storage.cql.parallel-scan-token-ranges`, therefore
merge with the lossless merge-join strategy instead of the bounded-buffer strategy, whose recovery
from keys written concurrently with the scan is capped (a burst of more than 32 such keys between
two matches of one query blanked that query's data for the keys behind the burst). The declared
order is verified against every scan as it is consumed — the same tripwire that guards natural-order
backends — so a client/server order mismatch fails the scan instead of silently dropping rows.
Disabling the driver's token metadata (`storage.cql.metadata-token-map-enabled = false`) removes the
declaration and restores the previous bounded-buffer merge; partitioners whose order the driver
cannot compute (RandomPartitioner, Amazon Keyspaces' DefaultPartitioner) keep using it automatically.

##### Scan progress logging

`StandardScannerExecutor` now logs a start line (job, query count, processor count, collector type,
queue capacity), a progress line every 30 seconds (rows produced by the storage scan, rows processed
by workers, current rates, row-queue fill) and a completion summary (total rows, elapsed, average
rate). The row-queue fill discriminates the bottleneck at a glance: a near-empty queue means the scan
is storage-bound, a near-full queue means processing/index writes are the bottleneck. Per-puller
counters are logged at `DEBUG` level, and mixed-index reindex jobs additionally report bulk-flush
count/size/time through the custom scan metrics `mixed-index-flushes`, `mixed-index-flushed-docs` and
`mixed-index-flush-time-ms`.

##### Whole-row deletion on vertex removal (super-node tombstone reduction)

Starting from version 1.2.0, when a vertex is removed JanusGraph deletes its entire storage row in a single
operation on backends that support it (CQL/Cassandra issues one partition-level delete instead of one
column delete per incident edge), drastically reducing tombstone pressure when removing super-nodes.

This behavior is enabled by default. To restore the previous per-column deletion behavior, set:

```
storage.drop-whole-row-on-vertex-removal=false
```

##### Write-only index state (`WRITE_ONLY_ENABLED`) and reindexing without automatic enablement

Starting from version 1.2.0 an index can be explicitly enabled for write operations only. A new schema status
`SchemaStatus.WRITE_ONLY_ENABLED` and a new schema action `SchemaAction.ENABLE_WRITE_ONLY` were added. An index in
the `WRITE_ONLY_ENABLED` state receives updates for all graph mutations but is not used to answer queries, and —
in contrast to a `REGISTERED` index — `SchemaAction.REINDEX` preserves its state instead of automatically enabling
the index. This enables the workflow *create index → reindex it (without enabling) → enable it later when necessary*
as well as demoting an `ENABLED` index to write-only and re-enabling it later without a reindex. See
[Index Lifecycle](schema/index-management/index-lifecycle.md) for the full state machine and workflows.

The following behaviors were extended or clarified. None of them change the behavior of existing workflows:

-   **Documentation clarification (no behavior change):** indexes in the `INSTALLED` and `REGISTERED` states have
    always received updates for graph mutations; queries only ever use `ENABLED` indexes. Previous documentation
    incorrectly stated that only `ENABLED` indexes receive updates. If you relied on the documented (incorrect)
    behavior and want an index that receives no updates, disable it or use the new create-then-disable workflow
    below.
-   `SchemaAction.DISABLE_INDEX` can now also be applied to an `INSTALLED` or `WRITE_ONLY_ENABLED` index. Disabling
    an index within the same management transaction that creates it yields an index definition that is known to the
    cluster but never receives any writes until activated.
-   `SchemaAction.REGISTER_INDEX` can now also be applied to a `DISABLED` index to re-activate it for writes.
    Reaching the `REGISTERED` status guarantees that all instances write to the index, which makes a subsequent
    reindex lossless.
-   A pending index registration no longer overwrites a status change that superseded it. Previously, disabling an
    index while its registration acknowledgment was still pending could result in the index being moved back to
    `REGISTERED` once all acknowledgments arrived.
-   `SchemaAction.REINDEX`, `SchemaAction.ENABLE_INDEX`, `SchemaAction.DISCARD_INDEX` and
    `SchemaAction.MARK_DISCARDED` also accept indexes in the `WRITE_ONLY_ENABLED` state.

Note for downgrades: the new status is persisted in the schema. Schemas containing indexes (or mixed-index keys) in
the `WRITE_ONLY_ENABLED` state cannot be read by JanusGraph versions older than 1.2.0. Only start using
`SchemaAction.ENABLE_WRITE_ONLY` after all JanusGraph instances of the cluster have been upgraded to 1.2.0 or newer.

##### New action to remove stale index entries (`REMOVE_STALE_ENTRIES`)

Starting from version 1.2.0 stale index entries — entries which reference graph elements that no longer exist, for
example because the element was deleted while an index status change was still propagating through the cluster or
while the index was disabled — can be removed with the new schema action `SchemaAction.REMOVE_STALE_ENTRIES`:

```groovy
mgmt = graph.openManagement()
mgmt.updateIndex(mgmt.getGraphIndex("myIndex"), SchemaAction.REMOVE_STALE_ENTRIES).get()
mgmt.commit()
```

The action complements `REINDEX`: a reindex restores missing entries for existing elements but never removes
entries, while `REMOVE_STALE_ENTRIES` removes entries of deleted elements but never adds entries. The index status
is not changed. The returned `ScanMetrics` report the number of removed entries under the custom metric
`stale-entries-removed`. Previously such entries could only be removed one-by-one with the low-level
`StaleIndexRecordUtil` helper (which required knowing the stale element ids and index record values upfront) or by
dropping and rebuilding the whole index.

Supported index types:

-   **Composite graph indexes**: the internal index store is scanned and every entry whose element no longer exists
    is deleted.
-   **Mixed graph indexes**: the documents are enumerated through exists-queries against the index backend. This
    requires at least one index field whose data type supports exists queries; fields that do not support them are
    skipped with a warning.
-   **Vertex-centric indexes** are not supported by this action.

If custom vertex ids are used, avoid deleting and re-creating vertices under the same custom id while a
`REMOVE_STALE_ENTRIES` job is running, because the job could remove the index entries of the re-created vertex
(run `REINDEX` afterwards to restore them). With automatically assigned ids this race cannot occur because ids are
never reused.

##### CDC-based mixed index synchronization

Starting from version 1.2.0, JanusGraph can keep mixed indexes (e.g. ElasticSearch) eventually consistent with the
graph via Change-Data-Capture instead of a synchronous index write during the transaction that can diverge on failure
(a cause of [permanent stale indexes](advanced-topics/stale-index.md)). This is opt-in and disabled by default.

With Apache Cassandra storage, set `storage.cql.cdc=true` to create the `edgestore` table with Cassandra CDC enabled,
mark the mixed index backend with `index.[X].cdc.enabled=true` (and `index.[X].cdc.synchronous=false` for cdc-only
mode, which skips synchronous index additions; the few relation-document deletions that change events cannot
identify remain synchronous), and run the new `janusgraph-cdc` worker. Like `storage.cql.cdc`, the
`index.[X].cdc.*` options are `MASKABLE`: they can be changed via `mgmt.set(...)` on a running cluster (instances and
the worker pick up the new value when they next open the graph) or overridden in the local configuration of a process.
The worker consumes the Cassandra change stream (e.g. via Debezium and Kafka) and reindexes affected elements from their
current graph state, which is idempotent and order-independent. See
[CDC Mixed Index Synchronization](advanced-topics/cdc-mixed-index.md) for the full setup.

##### Transient Elasticsearch failures are retried instead of dropping the index mutation

Previously every Elasticsearch failure except an interrupt was reported as a `PermanentBackendException`. Because
index mutations are applied after the storage mutations in a commit they cannot be rolled back, so a transient
failure — a rolling restart, a saturated write queue, a socket timeout during a GC pause — dropped the mutation with
a single ERROR log line and left the mixed index inconsistent with the graph until a reindex or a transaction-log
recovery repaired it. The Elasticsearch client did have a retry mechanism, but it was disabled by default
(`index.[X].elasticsearch.retry-limit=0` and an empty `index.[X].elasticsearch.retry-error-codes`), could only act
on a failure which produced an HTTP response, and once its attempts ran out the failure was still reported as
permanent.

Such a failure is now reattempted at two levels, both **enabled by default** and both governed by one definition of
what counts as transient:

```
index.[X].elasticsearch.retry-error-codes=429,502,503,504
index.[X].elasticsearch.retry-transport-failures=true
index.[X].elasticsearch.retry-limit=3
```

-   `retry-error-codes` lists the HTTP status codes considered transient, whether answered to a request or reported
    for an individual bulk item. Its default was previously empty.
-   `retry-transport-failures` (new) covers the failures which produce no HTTP response at all: connection refused,
    connection reset, socket timeout, a prematurely closed connection and a TLS failure — the last of which is what a
    rolling restart of a TLS secured cluster produces.
-   `retry-limit` is the number of attempts the Elasticsearch client makes. Its default was previously `0`.

The two levels are:

1.  **The Elasticsearch client** reattempts the request `retry-limit` times, with the short waits controlled by
    `retry-initial-wait` and `retry-max-wait`. For a bulk request it resends only the items which failed, so these
    attempts never resend an item which already succeeded. This level applies to queries as well as writes.
2.  **JanusGraph** classifies whatever survives those attempts. An index mutation which still failed transiently is
    reported as a `TemporaryBackendException`, which the retry loop already present in `BackendOperation` reattempts
    with exponential backoff for up to `storage.write-time` (default 100s) — the same contract that already applies
    to a temporary storage failure. A bulk request qualifies only when *every* item which failed did so transiently,
    since a batch containing a permanently failing item — a mapping conflict, for instance — cannot succeed on a
    reattempt.

Be aware of the following while the options are enabled:

-   The second level resubmits the mutation without the documents which are known to have applied: every store
    whose own bulk request had already returned, and in the bulk request which failed every document none of whose
    items failed or went unsent. A bulk request larger than `index.[X].elasticsearch.bulk-chunk-size-limit-bytes` is
    sent in chunks, and the documents of the chunks which were never sent are resubmitted. A failure which reports no
    item statuses — no response at all, or a status for the bulk request as a whole — leaves it unknown what that
    request applied, so after one the interrupted bulk is resubmitted whole, the chunks which went through before it
    included. Resubmission is idempotent for whole-document writes, deletions and `SET` cardinality properties, but
    the values of a `LIST` cardinality property are appended, so a document resubmitted after such a failure can hold
    them twice. The same holds for a document one of whose items failed while another item of it had succeeded: it
    is resubmitted whole. Within one bulk request Elasticsearch answers the items of one document, which share a shard
    request, alike for the statuses it reattempts by default, so this takes either a per-item status which the
    operator listed as transient, or a document whose items were split between two chunks. Neither can happen to the
    document of an existing element whose complete indexed content is at hand, which is updated by a single item (see
    *A missing Elasticsearch document is recreated whole* below).
-   During an Elasticsearch outage a commit which touches a mixed index now takes up to `storage.write-time` to
    report the failure instead of failing fast.
-   While `retry-transport-failures` is enabled every `SSLException` is treated as transient, not only an interrupted
    handshake, so a write against a persistently misconfigured or untrusted certificate is reattempted for the whole
    write time before it fails.
-   Set `index.[X].elasticsearch.retry-error-codes` to an empty list **and**
    `index.[X].elasticsearch.retry-transport-failures=false` if `LIST` values duplicated after such a failure are less
    acceptable than a dropped mutation; that restores the previous behavior at both levels. Setting `retry-limit=0`
    alone disables only the client level and keeps the JanusGraph level.

Deployments which set none of these options get the new behavior. Deployments which set `retry-limit` or
`retry-error-codes` explicitly keep their values, and those values now also decide what JanusGraph reattempts.

An interrupt is covered by neither option, and its handling changes regardless. Previously `convert` recognised an
`InterruptedException` only as the exception it was handed directly, and neither the Elasticsearch client nor
JanusGraph's own retry wait ever hands one over unwrapped, so a cancelled index write was in practice reported as a
`PermanentBackendException`. It is now recognised anywhere in the cause chain and reported as a
`TemporaryBackendException`, and the interrupt status of the thread is restored once the `InterruptedException` has
been consumed, so `BackendOperation` aborts its backoff wait immediately instead of reissuing the request for the
whole write time budget.

##### An Elasticsearch update which failed because the document is missing is now reported

A bulk request reports item level failures inside an otherwise successful HTTP response. JanusGraph previously treated
*every* item answered with HTTP 404 as a success, whatever mutation produced it. That is right for a mutation which
only takes content out of the index — a whole document deletion, or the script which deletes fields — because an
absent document already satisfies it. It is wrong for a mutation which adds content: there a 404 is a
`document_missing_exception`, and the write did not happen.

A transaction which takes content out of a document and puts other content in — a property removed and a different one
set on the same element, or a value of a `LIST` or `SET` cardinality property replaced — sends a field deletion and an
addition against the same document, and `mutate()` withholds the upsert from the addition once a mutation has deletions.
So if the Elasticsearch document was already missing, both items were answered with 404, both were discarded, and the
addition was never indexed. Nothing reported it: the mutation returned normally, so even the
`<prefix>.indexProvider.<INDEX-NAME>.mutate.exceptions` metric stayed at zero. Changing the value of a `SINGLE`
cardinality property is not this case: the deletion of the old value is consolidated away because the same field is
added, so that addition carries an upsert and recreates the document, from the changed field alone.

Such an item is now reported. A 404 is not among the transient status codes of
`index.[X].elasticsearch.retry-error-codes`, so the failure is classified permanent and the mutation is dropped rather
than reattempted — reattempting cannot recreate a document whose upsert was withheld. **What a deployment sees changes
on a graph whose mixed index has already diverged.** The graph commit itself still returns normally, because JanusGraph
commits the storage backend first and never aborts on a mixed index failure, but the commit now logs the dropped
mutation at ERROR, counts it in the `<prefix>.indexProvider.<INDEX-NAME>.mutate.exceptions` metric and, where the
transaction log is enabled, records `SECONDARY_FAILURE` for the transaction, from which transaction log recovery repairs
the document. That is the intent: the alternative is that the divergence stays invisible. `SchemaAction.REINDEX` repairs
the affected documents as well.

The same now holds for a removal against an Elasticsearch index which no longer exists. Elasticsearch answers a
deletion against a missing index with a 404 carrying `index_not_found_exception`, which used to be taken for a success
like every other 404 of a removal, so the commit passed silently although the index it was meant to update was gone.
A removal stays exempt from a 404 which says only that the document is missing, since an absent document is the state
it asked for.

##### UUIDs are compared as their string forms, as the indexes and the storage backend order them

JanusGraph now compares two UUIDs by their bits as unsigned numbers, the most significant half first, which is the
order of their string forms, in the orders and ranges of its own queries: where it orders the results of a graph query
or checks a range of UUIDs on them itself, and among the edges and properties of a vertex. It compared them with
`UUID.compareTo`, which compares each half as a signed number: where, in the first half in which two UUIDs differ, one
starts with a digit from `8` to `f` and the other with one from `0` to `7`, it put the first before the second.
Elasticsearch, OpenSearch and Solr sort UUIDs by their string forms, and the storage backend holds the UUIDs which are
the sort keys of a vertex's edges or properties, or the values of a key of `SET` cardinality, by their bytes, in that
order too. So UUIDs like these came out of order:

* in a graph query ordered by a UUID key, such as `g.V().has('kind', 'k').order().by('uid')`: the results of a query
  which no index sorts, which JanusGraph sorted unlike an index would, and on Solr the vertices and edges which a
  transaction had added or changed, merged into what the index returned;
* among the edges or properties of a vertex ordered by a UUID sort key, and among the values of a UUID key of `SET`
  cardinality: those which the transaction had added, merged into those which the storage backend returned.

Elasticsearch failed a graph query ordered by a UUID key which its index holds with "Could not call index", as
JanusGraph asked it to sort by the key with an `unmapped_type` of null, which it rejects. JanusGraph now gives
`keyword`, the type which it maps UUIDs to. Lucene doesn't sort by a UUID key, and failed such a query as well:
JanusGraph now sorts its results itself, as the section *Orders by a key which the index backend can't sort by are
sorted by JanusGraph* describes.

On Solr, an ascending order by a UUID key which keeps the elements without the key, such as that of
`graph.query().has('tag', 't').orderBy('uid', asc)`, put those elements first, where JanusGraph and Elasticsearch put
them last, as the `uuid` field type of the example `conf/solr/schema.xml` didn't declare `sortMissingLast="true"`, as
its other sortable types do. With the transaction's new vertices merged into such an order, a limit could leave out a
vertex which comes within it. The `uuid` type now declares the attribute. To have an existing collection order these
elements in the same way, add the attribute to its `uuid` type and reload the collection.

Ranges of UUIDs, such as `has('uid', gt(u))`, which no index answers, compared them as signed numbers too. In a graph
query they disagreed with the order of an index which sorts by the key, so that keyset paging with `gt()` could skip
UUIDs. On the edges of a vertex they disagreed with the storage backend, from which JanusGraph reads the stored edges in
a range of their sort key: `has('uid', gt(u))` found the stored edges which come after `u` both as unsigned and as
signed numbers, and the transaction's new ones which come after it as signed numbers, while a range from
`00000000-0000-0000-0000-000000000001` to `ffffffff-ffff-ffff-ffff-ffffffffffff` found none at all.

Where TinkerPop compares UUIDs, it still does so by `UUID.compareTo`, which now disagrees with JanusGraph's own orders
and ranges: in an `order()` which JanusGraph doesn't fold into its query, in `min()` and `max()`, and in a `has()`,
`is()` or `where()` which JanusGraph doesn't fold into a query, such as one after a `V()` of ids or a `hasId()`, or
`where(values('uid').is(gt(u)))`. So `g.V(ids).has('uid', gt(u))` can find other vertices than
`g.V().has('kind', 'k').has('uid', gt(u))` of the same vertices. After a `hasId()`, though, JanusGraph checks an `and()`
or `or()` of predicates, such as a `between()`, with `Cmp`, which compares UUIDs as their string forms, while TinkerPop
checks a single `gt()`, `gte()`, `lt()` or `lte()` there: `hasId(ids).has('uid', gte(a).and(lt(b)))` can find other
vertices than `hasId(ids).has('uid', gte(a)).has('uid', lt(b))`, where both compared by `UUID.compareTo` before.

Where no mixed index answers a query, its conditions compared UUIDs as an `order()` which JanusGraph doesn't fold does,
and now don't, so keyset paging with such an order can skip UUIDs. With a composite index on `kind`, paging with
`g.V().has('kind', 'k').has('uid', gt(last)).order().by('uid').by(T.id).limit(2)` over UUIDs on either side of `8`, such
as `00000000-0000-0000-0000-000000000001`, `7fffffff-ffff-ffff-ffff-ffffffffffff`,
`80000000-0000-0000-0000-000000000000` and `ffffffff-ffff-ffff-ffff-ffffffffffff`, returns `80000000-...` and
`ffffffff-...`, which that order puts first, and then nothing, as no UUID comes after `ffffffff-...` in the order of
their string forms; it returned all of them before. Keyset paging needs an order which JanusGraph folds, such as
`order().by('uid')`, which returns all of them in the order of their string forms. That is the trade-off of this change:
JanusGraph's own orders and ranges now agree with the indexes and the storage backend, and no longer with the orders
which TinkerPop sorts.

For code built on these classes: the ranges of `Cmp` and `AttributeUtils.compare` compare two UUIDs by their bits as
unsigned numbers, and `AttributeUtils.compareValues` and `AttributeUtils.compareUnsigned` are new.

##### Fixes to the aggregations and orders which a mixed index answers

JanusGraph answers a `count()`, `min()`, `max()`, `sum()` or `mean()` which follows a query that a single mixed index
answers, such as `g.V().has('name', 'x').values('age').max()`, from the index. A minimum, maximum, sum or mean now
covers the values the matching elements hold, every value of a `LIST` or `SET` key included, and when there is none,
because no element matches or none of those which do holds the key, the traversal has no result, as when TinkerPop
aggregates the values itself. Elasticsearch answered 0 there, Lucene and Solr a sum of 0 and a mean of NaN, or failed.
Code which takes such a result with `next()` now gets a `NoSuchElementException` in place of the 0, and `tryNext()` an
empty `Optional`.

The index aggregates every match it holds, so the traversal now aggregates in memory where the index can't give the
same answer: after a `limit()` or the offset of a `range()`, which a minimum, maximum, sum or mean ignored; in a
transaction whose uncommitted changes, which the index doesn't hold, add or remove a property of a key of the query's
condition or of the aggregated key, removing an element included, so that such a transaction fetches every match to
aggregate it, while changes of other keys leave the aggregation to the index; and for a key whose field in the index
isn't `ENABLED`, such as one added to an existing index and not yet reindexed, whose values the index may lack. A count still comes from the index
after a limit or a range, but now stops at the limit of the traversal and leaves out the offset of the range. It left
out no offset, and stopped at the limit of the query the index answered, which `query.hard-max-limit` and
`query.smart-limit` can make smaller than the number of matches. As before, an aggregation the index answers sees
committed changes only once the index has made them visible, which Elasticsearch does after its refresh interval with
the default `index.[X].elasticsearch.bulk-refresh` of `false`.

Lucene also failed with a `NullPointerException` when some matching elements lacked the key: always for a sum or a
mean, and for a minimum or a maximum when such an element came first in the index's order, which sorted it as 0. Its
minimum and maximum of a `LIST` or `SET` key failed with an `IllegalStateException`, and its sum and mean took only the
first value of each element. And on every backend, a minimum, maximum, sum or mean after a `has()` which names a key
that doesn't exist, or whose conditions a composite index answers, failed with an `IndexOutOfBoundsException` or a
`ClassCastException` while JanusGraph optimized the traversal; it now aggregates in memory. A sum keeps the number type
the index gives it, a `Long` for whole numbers and a `Double` for decimals, where TinkerPop keeps the type of the values
unless the sum outgrows it. As before, Elasticsearch and Solr aggregate in doubles, and Lucene sums in doubles, which
hold whole numbers exactly only up to 2^53.

Lucene, and Solr with the example schema of earlier versions, sorted the elements without the key of an ordered query
which the index answers among the others, such as those of `graph.query().orderBy('age', asc)`: as if their value were 0
for numbers and dates, and in Lucene for booleans too, while Lucene put strings without a value first when ascending.
JanusGraph places these elements last, whether the order is ascending or descending, when it orders elements itself, and
Elasticsearch does too. Lucene now places them last as well, except where they tie with the value they sort as, the
greatest `Long` or date value or positive infinity when ascending and the least ones or negative infinity when
descending, and except that they come before NaN when ascending. Solr places them as its schema says: the numeric and
date field types of the example `conf/solr/schema.xml` now declare `sortMissingLast="true"`, as its string and boolean
types did already. To have an existing collection order these elements in the same way, add the attribute to those types
in its schema and reload the collection. A traversal's `order().by(key)` now leaves these elements out, as the section
*Ordered traversals leave out the elements which have no value of an order key* describes.

For code built on these classes: `ElasticSearchClient.avg` returns a `Double`, and `RestAggValue.getValue()` and
`setValue()` give and take one; `ElasticSearchClient.min`, `max`, `avg` and `sum`, `IndexProvider.queryAggregation` and
`MixedIndexAggQuery.execute` return null when there is no value to aggregate; and Lucene's `SumCollector` is now
`StatsCollector`.

##### Ordered traversals leave out the elements which have no value of an order key

JanusGraph folds an `order().by(key)` of a traversal into its query, which an index sorts where it can, and the query
returned the elements which have no value of the key as well, after the others. TinkerPop leaves such an element out, as
a `by()` modulator which yields no value filters the traverser, and so does TinkerGraph. So
`g.V().has('kind', 'k').order().by('name')` returned the vertices of kind `k` without a `name` too, and now leaves them
out, and a `count()` after it no longer counts them. This holds wherever JanusGraph folds the order in: in a query which
a mixed index sorts, which now skips these elements itself, in one which JanusGraph sorts in memory, for the elements
which a transaction added or changed, and in an order of the edges or properties of a vertex, such as
`local(outE('knows').order().by('weight').limit(10))`. Several `order()` steps in a row, such as
`order().by('a').order().by('b')`, leave out the elements without `a` or `b`, and are now folded in together, ordering
by `b` and then by `a`, as TinkerPop's sorts, which keep the order of ties, do. JanusGraph dropped all but the last of
them. Where the index which sorts the query doesn't hold the key of an earlier step, as with only `b` indexed in
`order().by('a').order().by('b').limit(10)`, JanusGraph read the first ten by `b` from the index and left their ties
unordered; it now sorts every match in memory, as it sorts any query which no index sorts, which fails with a
`QueryException` where it reads a million elements or more. An order by the same key twice, such as
`order().by('name').by('name', desc)`, failed with an `IllegalArgumentException`, and now orders by the first.

To keep the elements without the key, order by a traversal which gives them a value, such as
`order().by(coalesce(values('name'), constant('')))`, which places them where the empty string sorts. JanusGraph doesn't
fold such an order into its query, and TinkerPop sorts the elements in memory. A query of JanusGraph's API, such as
`graph.query().has('kind', 'k').orderBy('name', asc).vertices()`, keeps them, last where JanusGraph sorts them and where
the section *Fixes to the aggregations and orders which a mixed index answers* says for a mixed index. An order of
vertices by a key of several values, `LIST` or `SET`, which JanusGraph folds in where every mixed index backend can sort
by such a key, as Elasticsearch and Solr can, leaves them out as well, and so the vertices without a value of its other
keys, as in `order().by('names').by('age')`.

Where a vertex-centric index sorts the edges or properties of a vertex by the key, the slice of the index which such an
order reads leaves out those without the key, and so do the slices of a `has(key)`, such as
`outE('knows').has('since')`, and of a range of the key which is open toward the larger values, such as
`outE('knows').has('since', gt(2020))`, which JanusGraph checked in memory before. The slice ends before them, as
JanusGraph writes a missing value after every value of the key, except for a key whose data type is `Class` or one with
a custom serializer which writes null itself, for which JanusGraph still checks them in memory. The slice of a range of
a `Float` or `Double` key from a start ends before NaN, which sorts after the other values and which the comparisons of
the range reject (see "Vertex-centric ranges of `Float` and `Double` keys hold what their comparisons hold"). A
`has(key)` of the edges or properties of a vertex now reads such an index, so that with a limit and no order it may
return other relations than before.

Some orders which JanusGraph folded in are now left to TinkerPop:

* `order().by(key, shuffle)`, which failed with an `AssertionError`;
* an order of the edges or properties of a vertex by several keys, such as
  `local(outE('knows').order().by('weight').by('time'))`, which failed with an `IllegalArgumentException`, as such a
  query takes a single key;
* an order whose `by()` modulator has a bypass traversal: the deprecated `ProductiveByStrategy` gives it one which
  yields null where the key has none, which TinkerPop places first when ascending, and `SubgraphStrategy` with a filter
  of vertex properties one which reads only the properties which the filter keeps;
* an order of other elements than the step's by an `ElementValueComparator`, such as
  `order().by(out('knows'), new ElementValueComparator('name', asc))`, which JanusGraph folded in as an order of the
  step's own elements;
* `order()` steps in a row of which one isn't by a key.

TinkerPop sorts these orders in memory, after reading every element which the steps before them match, where an index
sorted some of them before and a limit read only the first elements.

The edges or properties of a vertex which a traversal fetches in a batch, as `query.batch.enabled` has it by default,
could come in the order of the storage backend rather than the one which the traversal folded in, where no
vertex-centric index sorts them in that order; so could those of an ordered `JanusGraphMultiVertexQuery`. They are now
sorted.

##### Ordered traversals read a mixed index of their order keys which answers them whole

A traversal which orders by a key and has no condition that an index answers, such as
`g.V().order().by('name').limit(10)` with `name` mapped as `STRING` in a mixed index, read every vertex and sorted them
in memory, which fails with a `QueryException` where JanusGraph reads a million elements or more, and which
`query.force-index` refused. Such a traversal leaves out the elements without a value of an order key, as the section
*Ordered traversals leave out the elements which have no value of an order key* describes, so a mixed index which holds
the order keys can answer it, as it answers `g.V().has('name').order().by('name').limit(10)`. It now does where a single
mixed index holds every order key, which its backend sorts by, and answers every condition of the traversal: the index
returns the elements sorted, so that a limit reads only the first of them, and a `count()` right after the order, or a
`min()`, `max()`, `sum()` or `mean()` of a key which the index holds, comes from the index, as after a `has()`. An index
restricted to a label with `indexOnly()` answers such an order of the elements of that label, as in
`g.V().hasLabel('person').order().by('name').limit(10)`. `query.force-index` no longer refuses these traversals.

On Elasticsearch, such a traversal without a limit, as `g.V().order().by('name')`, reads all that the index returns in
pages of `index.[X].max-result-set-size` elements, 50 by default. In a test, ordering 31,846 vertices so took 51% longer
than a scan of the inmemory storage backend with pages of 50, and 57% less time with pages of 1,000: raise
`index.[X].max-result-set-size` for such traversals. Solr reads such a result in pages which grow up to
`index.[X].solr.max-page-size`, as the section *Solr reads a result larger than a page in growing pages* describes: in
the same test, ordering 31,846 vertices so took 51% less time than the scan.

These traversals now see what a `has(key)` sees, where the scan read what the storage backend holds. An element
committed moments before may be missing until the index shows it: Elasticsearch, with
`index.[X].elasticsearch.bulk-refresh` at its default of `false`, shows it once it refreshes the index, and Solr, with
`index.[X].solr.wait-searcher` at its default of `false`, once a commit opens a new searcher, which the `solrconfig.xml`
that JanusGraph ships does only where `solr.autoSoftCommit.maxTime` is set. The other way round, an element whose order
key was removed moments before may still come back, and so may a vertex removed moments before, and an element whose
value of the key changed may come in the order of its old value, as JanusGraph doesn't check in memory what an index
which answers every condition returns. Where a write to the index failed, the element may be missing, or come back as it
was. Elements which tie on the order keys may come in another order than before, the index's, so that a limit may take
others of them, and so may elements whose `Instant` values differ by less than a millisecond, as Elasticsearch and
Lucene keep instants by the millisecond, and Solr takes no finer one.

A traversal with a condition that an index answers, such as `g.V().has('kind', 'k').order().by('name')` with a
composite index on `kind`, reads that index as before, and so does each branch of an `or()` which no index answers as a
whole, which JanusGraph runs as a query of its own. Otherwise a traversal still reads every element where no single
mixed index answers it whole:

* where the mixed index which holds the order keys doesn't answer a condition, as one on a key which no index holds, in
  `g.V().has('tag', 't').order().by('name')`, or a label which the index isn't restricted to, in
  `g.V().hasLabel('person').order().by('name')` with `name` in an index of every vertex: JanusGraph would read the index
  in growing batches and look up each element which it returns to check the condition, which may take longer than the
  scan, depending on the index backend and on how many elements hold the condition;
* where no mixed index holds an order key, or holds it in a field which isn't `ENABLED`, as one added to the index and
  not yet reindexed;
* where only several mixed indexes together hold the order keys and answer the conditions, as for
  `g.V().hasLabel('person').order().by('nick').by('name')` with `nick` in an index of the persons and `name` in another
  one: a query of several indexes reads all but the first of them whole;
* where the backend of the index which holds the order keys doesn't sort by one of them as JanusGraph orders its
  values, as the section *Orders by a key which the index backend can't sort by are sorted by JanusGraph* describes: no
  backend sorts by a string key which the index maps as `TEXT`, as it maps a string key by default, Elasticsearch and
  OpenSearch don't by a string key with a custom `string-analyzer`, and Lucene doesn't by a `UUID` key; nor does Lucene
  sort by a key of `LIST` or `SET` cardinality, as in an order of edges by such a key, as the section *Orders by a key
  of several values compare its least or greatest value* describes;
* where the index holds an order key with custom parameters, which Elasticsearch takes into its mapping, and which may
  keep it from sorting by the key, as `doc_values` false does.

A single mixed index which holds every order key, which its backend sorts by, and answers the other conditions,
restricted to the traversal's label where it has one, answers such a traversal, also where another index which holds
the keys can't sort by them. To have an order by a string key read the index, map the key as `STRING`, or as
`TEXTSTRING` to search its words as well, without a custom `string-analyzer` on Elasticsearch and OpenSearch. A query of
JanusGraph's API, such as `graph.query().orderBy('name', asc).vertices()`, keeps the elements without the key, which no
index holds, and so still reads every element too. An index backend of another provider which keeps the default of
`IndexProvider.supportsOrdering`, true, is taken to sort by every key, so that such a traversal now reads its index,
also by a key which it can't sort by, such as `g.V().order().by('title')` of a key of `TEXT` mapping: such a provider
should implement `supportsOrdering`, as the section *Orders by a key which the index backend can't sort by are sorted by
JanusGraph* says.

##### The strings of an ordered graph query come in the order of their code points

A graph query ordered by a string key, such as `g.V().has('kind', 'k').order().by('name')`, now orders the strings by
their code points whoever sorts them: Elasticsearch, OpenSearch, Lucene and Solr sort strings by their UTF-8 bytes,
which is that order, while JanusGraph compared them by UTF-16 code unit, as `String.compareTo` does, where it ordered
elements itself. The two orders differ only where the first character in which two strings differ is one from U+10000
up, such as an emoji, in one of them and one from U+E000 to U+FFFF, such as a private use character or a halfwidth or
fullwidth form, in the other: by code point the first comes after the second, by UTF-16 unit before it. Strings like
these came out of order:

* the vertices and edges which a transaction had added or changed, merged into what an index returned for the query;
* in a query which no index sorts, such as one ordered by a key which the index doesn't hold, which sorted them unlike
  a query which an index sorts;
* in a traversal whose `or()` branches JanusGraph answers by queries of their own, as it does when no index answers
  the `or()` as a whole, as for branches which only a composite index or no index answers, which merged the results of
  those queries by UTF-16 unit. That merge also failed with an `IllegalStateException` when it compared an element
  without the order key with one of another branch; the traversal now leaves such an element out, as the section
  *Ordered traversals leave out the elements which have no value of an order key* describes.

An `order()` which JanusGraph doesn't fold into its query, such as one by a traversal, is TinkerPop's and still compares
strings by UTF-16 unit, and so does the order of a vertex's edges or properties by a key, in which the storage backend
holds them. A partitioned vertex put an edge without the key of a descending order of its edges, which a query of the
vertex keeps, out of place among the edges which its representatives hold, where a vertex which isn't partitioned puts
it first; it now merges them as each representative orders them.

For code built on these classes: `MultiDistinctOrderedIterator` takes the `Comparator` to merge by in place of a list
of `HasStepFolder.OrderEntry`.

##### The `limit()`, `range()` and `order()` steps of an `or()` branch apply to each element, as in TinkerPop

TinkerPop runs each branch of an `or()` for each element on its own. So a `limit()` or `range()` in a branch lets the
element through, unless it skips it or its limit is 0, and an `order()` there lets it through where each of its
`by(key)` modulators has a value. JanusGraph, which folds the `or()` into its query, took the first elements of such a
branch instead, and a branch's limit could become that of the whole query. With `kind` in a mixed index:

* `g.V().or(__.has('kind', 'p').limit(1), __.has('kind', 'q'))` returned a single vertex, and one of kind `p` with those
  of kind `q` where the branches came the other way round. It now returns every vertex of kind `p` or `q`, as
  TinkerGraph does.
* `g.V().or(__.has('kind', 'p').range(1, 3), __.has('kind', 'q'))` returned two vertices of kind `p` as well. A range
  from 1 lets no element through, so it now returns the vertices of kind `q`.
* `g.V().or(__.has('kind', 'p').order().by('age').limit(1), __.has('kind', 'q')).order().by('name')` returned a single
  vertex, and where no index answers the `or()` as a whole, the first vertex of kind `p` by its `name` rather than its
  `age` with those of kind `q`. It now returns the vertices of kind `p` which have an `age`, and those of kind `q`.

A branch's `limit()` no longer bounds what JanusGraph reads, so such an `or()` reads every element which matches it. To
take the first elements of a branch, use a `union()` of traversals which each start from `V()`, such as
`g.union(__.V().has('kind', 'p').limit(1), __.V().has('kind', 'q')).dedup()`, for which JanusGraph queries an index for
each branch. `g.V().union(...)` reads every vertex instead, and fails under `query.force-index`.

Each step of a branch is now a condition on the element, whatever their order. A `has(key)` after a `has()`, as in
`__.has('kind', 'p').has('age')`, was dropped, and a second one taken for a branch of its own; several `has()` steps
with a `limit()` between them, such as `__.has('kind', 'p').limit(1).has('age', 3)`, were taken for branches of their
own; a branch which began with a `limit()` was left out; and an `order()` by a traversal in a branch was dropped. A
branch's `order()` by the id or the label of the element, which every element has, lets each element through, and so
does one by a key under the deprecated `ProductiveByStrategy`, which makes it yield null where the key has none. An
`or()` of which no branch lets an element through now returns no element without reading any, also where the traversal
orders the elements. JanusGraph leaves an `or()` to TinkerPop where one of its branches orders by a traversal, such as
`__.has('kind', 'p').order().by(__.values('age').count())`, and folds in none of the `has()` steps after it either:
TinkerPop then checks every element which the query of the `has()` steps before the `or()` returns, every vertex where
there are none, which fails under `query.force-index`, where JanusGraph used the index before.

The vertices of ids which a traversal starts from, as in
`g.V().hasId(ids).or(__.has('kind', 'p'), __.has('name', 'd'))`, had to hold every branch of the `or()` at once; they
now need to hold one, as in TinkerPop. A traversal with two `or()` steps, of which one had a branch with an offset or an
order of its own, failed with a `NullPointerException`, and one with a branch on a key which doesn't exist next to
another `or()` returned nothing; both are fixed. Such a branch also made the `or()` of JanusGraph's API return nothing:
`tx.query().or([tx.query().has('nickname', 'x'), tx.query().has('kind', 'p')]).vertices()` now returns the vertices of
kind `p`.

That `or()` also left out the query's own conditions, so
`tx.query().has('kind', 'p').or([tx.query().has('name', 'd'), tx.query().has('age', 1)])` returned the vertices of other
kinds which held a sub-query too, and the `or()` calls of its sub-queries, so that a sub-query of only an `or()` call,
as the first of `tx.query().or([tx.query().or([...]), tx.query().has('name', 'a')])`, held for every vertex, for none
where a Lucene index answered the query, and made Elasticsearch fail. Both now hold, the sub-queries as they are when
the `or()` is called: a condition added to a sub-query afterwards no longer counts. The query's own conditions, and
those of an `or()` of a single sub-query, make one conjunction, which an `or()` of sub-queries of a single condition
each joins as a disjunction of those conditions, so that a composite index, or a Solr index, can answer the conditions
it holds. An `or()` of sub-queries of several conditions each takes the query's condition out of that form: it is
checked in memory, or scans, and fails under `query.force-index`, even where a composite index holds one of the query's
own conditions, unless an Elasticsearch or Lucene index answers the whole condition. The condition of a traversal with
several `or()` steps whose branches have a single condition each is written in the same way, so that a composite or a
Solr index can answer it too where it holds its keys, and `profile()` shows it flat, as
`((name = bob OR prop = val2) AND (name = alex OR prop = val))`. And `tx.query().or([])`, of no sub-queries, returned
every vertex, where it now returns none, as a disjunction of nothing holds for none.

A sub-query which every element holds, such as `tx.query().hasNot('nickname')` where no key is named `nickname`, now
makes the `or()` hold for every element. Where a mixed index answered the `or()`, such a sub-query became a conjunction
of no conditions: Lucene read it as one which no element holds, so
`tx.query().or([tx.query().hasNot('nickname'), tx.query().has('kind', 'p')])` returned only the vertices of kind `p`,
and Elasticsearch failed with `Could not call index`. Such an `or()` now reads every element, and so fails under
`query.force-index` with `Could not find a suitable index`. So does a traversal's `or()` with a branch such as
`__.has('nickname', null)` on a key which doesn't exist, which JanusGraph holds for every vertex, as it does
`g.V().has('nickname', null)`, where TinkerPop holds it for none:
`g.V().or(__.has('nickname', null), __.has('kind', 'p'))` now returns every vertex with a Lucene or Elasticsearch index
too, as it did without an index, where Lucene returned the vertices of kind `p` and Elasticsearch failed.

For code built on these classes: `HasStepFolder.localFoldInHasContainer` takes the step and the branch, as
`(HasStepFolder, Traversal.Admin)`. As the `limit()`, `range()` and `order()` steps of a branch are conditions on each
element, a branch no longer has limits or an order of its own: `HasStepFolder.localOrderBy`, `setLocalLimit`,
`getLocalLowLimit` and `getLocalHighLimit` are removed, with their implementations in `JanusGraphStep`,
`JanusGraphVertexStep` and `JanusGraphPropertiesStep`, and so are `QueryInfo` and the last parameter of
`HasStepFolder.foldInOrder` and `foldInRange`, which took the has containers of a branch. `foldInOrder` returns nothing.

##### Mixed index names on one backing index must now differ in more than case

An index backend derives its own index name from the JanusGraph index name case-insensitively — Elasticsearch
lowercases it, Lucene names a directory after it — so two mixed indexes on the same backing index whose names differed
only in case, such as `byName` and `byname`, shared one backend index: each other's documents and mappings, and a
`SchemaAction.DISCARD_INDEX` of one dropped the other's documents. Creating the second one is now rejected with an
`IllegalArgumentException` which names the existing index. Existing definitions are not touched: a graph which already
holds such a pair keeps working as before, and is repaired by discarding one of the two and recreating it under a
distinct name. Composite indexes have no backend index and are not affected.

##### Conditions on the strings of a graph query compare them by code point, as its order does

A condition on strings in a graph query, such as `has('name', gt('m'))` or a `gte()`, `lt()`, `lte()`, `between()`,
`inside()` or `outside()`, now compares two strings by their code points also where JanusGraph checks it itself, as
Elasticsearch, OpenSearch, Lucene and Solr compare them where they answer it, and as JanusGraph orders the query where
it folds the `order()` into it. JanusGraph compared them by UTF-16 code unit there, which differs where the first
character in which two strings differ is one from U+10000 up, such as an emoji, in one of them and one from U+E000 to
U+FFFF in the other. JanusGraph checks such a condition itself:

* in a query which no mixed index answers, such as one which reads a composite index or scans the graph;
* on what a mixed index returns where it doesn't answer the whole query, as when the query has a condition on a key
  which the index doesn't hold;
* on the vertices and edges which the transaction added or changed, which the indexes hold as they were before it.

So such a condition left out strings which an index returned, and disagreed with the order of the query: keyset paging
with `g.V().has('kind', 'k').has('name', gt(last)).order().by('name').limit(2)`, with a composite index on `kind` and
the names `a`, U+E000, U+FFFF and U+1F600, returned `a` and U+E000, then U+FFFF alone, and never U+1F600, which the
order puts last.

An `order()` which JanusGraph doesn't fold into the query is TinkerPop's and still compares strings by UTF-16 unit: one
with a tie-breaker which isn't a property key, such as `order().by('name').by(T.id)`, or one after a `dedup()`. Where no
mixed index answered the query, such an order agreed with these conditions, and now disagrees with them: keyset paging
with `order().by('name').by(T.id)` over the names above returns `a` and U+1F600, and then nothing. Keyset paging needs
an order which JanusGraph folds, such as `order().by('name')`: by property keys alone, right after the `has()` steps of
the query, and for vertices by keys of `SINGLE` cardinality, unless every mixed index backend of the graph can order by
a key of several values. That is the trade-off of this change: the conditions which JanusGraph checks itself now agree
with the mixed indexes and with the orders which JanusGraph folds, which compare strings by code point, and no longer
with the orders which TinkerPop sorts.

The conditions on the edges and properties of a vertex, such as `g.V(v).outE('link').has('name', gt('m'))`, still
compare strings by UTF-16 unit, as the storage backend holds them by their sort keys in that order. So does a `has()`
which JanusGraph doesn't turn into a graph query, such as one after an `out()`, a `V()` of ids or a `hasId()`, inside a
`not()`, or in a `g.withComputer()` traversal: TinkerPop's predicate checks it, or, after a `hasId()`, `Cmp` an `and()`
or `or()` of predicates, such as a `between()`, by UTF-16 unit either way.

For code built on these classes: `PredicateCondition` takes whether the ranges of `Cmp` compare strings by code point,
`QueryUtil.constraints2QNF` makes conditions which do unless it is asked for those of a vertex-centric query, and
`OrderList.compareByCodePoint` is public.

##### Index restores are reattempted after a transient failure

`IndexTransaction.restore`, through which `SchemaAction.REINDEX`, stale entry removal, CDC index updates and
transaction log recovery write their documents, called the index provider directly, so a failure the provider
classified as transient — for Elasticsearch a 429, a 503 or a dropped connection — failed the batch outright,
where the same failure during a commit is reattempted. It now runs through `BackendOperation` like a commit does:
reattempted with backoff for up to `storage.write-time`, and only then reported. A restore writes whole documents, so
a reattempt is idempotent.

##### Elasticsearch sorts by Byte and Short keys

A graph query which a mixed index on Elasticsearch answered in the order of a `Byte` or a `Short` key, such as
`g.V().has('tag', 't').order().by('small')`, failed with `Could not call index`, and an index query (`indexQuery`)
with `orderBy` on such a key failed too: JanusGraph gave the sort an `unmapped_type` of `null`, which Elasticsearch and
OpenSearch reject with a 400 (`[field_sort] unmapped_type doesn't support values of type: VALUE_NULL`). The sort now
names the `byte` or `short` type which JanusGraph maps such a key to.

A sort by a string key named the type `string`, which Elasticsearch 5 replaced with `text` and `keyword`. Where the
index had no mapping of the key, as under an external dynamic mapping
(`index.[X].elasticsearch.create.use-external-mappings` without `index.[X].elasticsearch.create.allow-mapping-update`)
before any document held the key, Elasticsearch 8 and 9 rejected the sort (`No mapper found for type [string]`), and
Elasticsearch 6 and 7 sorted by `keyword` in its place, with a deprecation warning. It now names `keyword`, the type
which JanusGraph maps the field a sort by a string key reads to, unless the key has a custom string analyzer.

##### Orders by a key which the index backend can't sort by are sorted by JanusGraph

A graph query which a mixed index answers, ordered by a key which the index holds, had the index sort the results by the
key whatever its mapping. None of JanusGraph's index backends sorts by the strings of a key of `TEXT` mapping, which is
the default for strings, as the index holds the words of each string rather than the string. So, for such a `title`,
the traversal `g.V().has('kind', 'p').order().by('title')` failed with `Could not call index` on Lucene, which reported
`unexpected docvalues type NONE for field 'title'`, and on Elasticsearch and OpenSearch, which don't sort by a text
field (`Text fields are not optimised for operations that require per-document field data`), while Solr ordered the
vertices by the least word of each title, ascending or descending, and a query of JanusGraph's API put those without a
title first when ascending. Elasticsearch and OpenSearch failed in the same way on a key of `STRING` mapping with a
custom `string-analyzer`, which JanusGraph maps to a text field, and on one of `TEXTSTRING` mapping with one, whose
whole strings, by which the index sorts the key, are then a text field too. And Lucene failed on a UUID key, by which it
doesn't sort (`Unsupported order specified on field [uid] with datatype [class java.util.UUID]`).

JanusGraph now gives the index an order only by the keys which its backend can sort by, and sorts the results of the
other orders itself, by the whole values. That holds for the queries of JanusGraph's API and for the orders which a
traversal folds into its query, also under a custom index selection strategy which decides by the deprecated
`IndexSelectionUtil.indexCoversOrder(MixedIndexType, OrderList)` whether the index sorts the results. As for any query
whose order no index covers, JanusGraph reads every match before it returns the first one, and fails with a
`QueryException` where there are 1,000,000 of them or more.

Solr answered these orders from the index, reading only up to the limit of the query, and gave a key of the `DEFAULT`
mapping, the default for strings, the right order but for the case of the letters where each of its values is a single
word. Such a query now reads every match, and so fails where there are 1,000,000 of them or more. To have the index
sort by a string key, on any backend, map it as `STRING`, or as `TEXTSTRING` to search its words as well, without a
custom `string-analyzer` on Elasticsearch and OpenSearch: the index sorts such a key by its whole strings. An index
keeps the mapping which it holds a key with, so that takes a new key, or a new index of the key and a reindex.

For code built on these classes: `IndexInformation`, and so `IndexProvider`, has a new method
`supportsOrdering(KeyInformation)`, which tells whether the index can sort by a key with the given information. It is
true by default, so that an index provider which doesn't implement it is given every order, as before. A provider which
can't sort by some keys should implement it, and one which hands its calls to another provider must forward it, as
`MetricInstrumentedIndexProvider` now does, or the index is given every order again.
`IndexSerializer.supportsOrdering(MixedIndexType, ParameterIndexField)` is new, and
`IndexSelectionUtil.indexCoversOrder(MixedIndexType, OrderList, IndexSerializer)` checks it for each key of the order.

##### Transient Elasticsearch read failures are reattempted

A mixed index query, count or aggregation against Elasticsearch wrapped every failure in a `PermanentBackendException`,
so a throttled or momentarily unreachable cluster failed the traversal outright — although `BackendTransaction` already
runs every index read through `BackendOperation`, which reattempts a `TemporaryBackendException` for up to
`storage.read-time`, as it does for a storage read. The read paths now classify a failure the way the write path has since the retry options were unified: a status
listed in `index.[X].elasticsearch.retry-error-codes` (`429`, `502`, `503`, `504` by default) and, with
`index.[X].elasticsearch.retry-transport-failures`, a connection or TLS failure are transient and reattempted with
backoff within `storage.read-time`; everything else remains permanent. The pages of a scroll are fetched while the
caller consumes the result stream, outside that budget, and are not covered.

##### A missing Elasticsearch document is recreated whole

When an element exists in the graph but its document is missing from the mixed index — an index write lost earlier, a
document removed by hand — the next mutation of the element recreated the document from the fields it touched alone, or,
if the mutation also removed content, could not recreate it at all and was reported as a lost write. The transaction now
hands the index provider the element's complete indexed content along with every mutation which updates an existing
document — a property change on an edge or a vertex property included, although it replaces the relation — and the
Elasticsearch provider sends every change of the document, its removals, its collection additions and its single-valued
fields, in one script update which carries that content as its upsert. A document which turns out to be missing is
therefore recreated whole in the same round trip, whichever shape the mutation has, and in a store with an ingest
pipeline it goes through the pipeline, as Elasticsearch runs the pipeline of a bulk request on the upsert of an update
whose document is missing. A document which exists is updated as before, except that a single-valued field is assigned
rather than merged, which replaces an object value such as a geo shape as a whole. Being one item, the update of a
document is also applied or rejected as a whole: a bulk request split into chunks can no longer separate a document's
changes, and a reattempt never replays a part of them which had applied. This has two costs. The content is read while
the transaction commits, so a commit which updates an existing element covered by a mixed index reads that element's
indexed properties, which are usually loaded already. And every update of an existing document carries that content
once, so bulk requests grow with the size of the documents they update; an update the content would make larger than
`index.[X].elasticsearch.bulk-chunk-size-limit-bytes` is sent without it, as before this change, rather than failing. A
mixed index on a cdc-only backend, whose documents are written asynchronously, is not affected.

##### The complete document of an updated element no longer takes two queries per field

The complete indexed content of an element, which a commit reads for every existing element it updates in a mixed index
and which reindexing, transaction recovery and CDC synchronization restore, was read with two queries for each field of
the index. It is now read with one query of the index's keys. A vertex in a transaction with property prefetching
(`query.fast-property`, on by default) is first accessed by a single key, which reads all its properties in one slice,
as before, and that slice answers the query of the keys. On in-memory storage, building the content of a vertex takes
about a fifth of the time it took with 20 indexed fields, and a quarter with 5, at a commit which changed the vertex,
and half when reindexing, recovering or synchronizing an unchanged one. With `query.fast-property` off, the query reads
a slice for each of the index's keys, as before, which CQL now reads together rather than one after the other.

##### Elasticsearch searches open a scroll context only for results larger than a page

Every mixed index query whose limit was at least `index.[X].max-result-set-size` (50 by default), and every query
without a limit, read its result through the scroll API in pages of that size. A query with a limit whose result had at
least as many hits also left its scroll context open until `index.[X].elasticsearch.scroll-keep-alive` expired, because
the result stream stopped at the limit before the last page. So a `limit(1000)` was 20 requests and a 60 s scroll
context, and a lookup without a limit was two requests, the scroll search and the one which released its context, both
waited for. Elasticsearch also had to count every match of these queries, as a scroll may not switch the total off.
JanusGraph now fetches a result whose offset and limit together are within 10,000 hits, Elasticsearch's default
`index.max_result_window`, in one request of exactly that size and without counting the total, and Elasticsearch
applies the offset of a direct index query in that request. A query without a limit, or beyond that size, first asks
for one hit more than a page after the offset, or for what is left up to the 10,000th hit if that is less; only when
the result is larger, or the offset is 10,000 or more, does a scroll take over, which costs such a result one request
more than before. The scroll context is released as soon as the result has been read to its end,
the limit is reached, or the traversal is closed, which JanusGraph Server does after every request; embedded code
should close a traversal it abandons before its end, otherwise the context expires after the keep-alive as before. The
release no longer waits for the cluster's answer, and a release which fails no longer fails the query; a release the
cluster rejects is logged as a warning once. Deployments which set
`index.[X].elasticsearch.setup-max-open-scroll-contexts` to `false`, such as Amazon OpenSearch Service, are therefore
far less likely to reach the cluster's limit of open scroll contexts.

##### Elasticsearch results larger than a page can be read through a point in time

A result larger than a page (`index.[X].max-result-set-size`, 50 by default) was read through a scroll. A scroll's
context counts against the cluster's `search.max_open_scroll_context`, its pages count the total number of hits
because Elasticsearch requires it, and it may skip a page when the request for one is sent again after a transient
failure. The new option `index.[X].elasticsearch.paging-mode` reads such results through a point in time and
`search_after` on Elasticsearch 7.12 and later where that pays: the point in time holds the state of the index while
the pages are read, each page is asked for after the last hit of the one before, and none counts the total.
`adaptive_point_in_time`, the default, reads through a point in time only the results for which that is about as fast
as a scroll or faster, and every other result through a scroll; `scroll` reads every result through a scroll, as
before; and `point_in_time` reads every result through a point in time. A graph query without a limit and without an order reads its pages in the order of the index; a limited one,
and a direct index query without a sort of its own, in the order of their scores, as a single request does. The point
in time is closed as soon as the result has been read, the limit is reached or the traversal is closed, as a scroll
context is, and `index.[X].elasticsearch.scroll-keep-alive` bounds its life as well. An older cluster, a cluster whose
version isn't asked for (`index.[X].elasticsearch.major-version` 7) or can't be, and OpenSearch, whose point in time
lacks the tiebreaker `search_after` needs, scroll in every mode.

On Elasticsearch 9.5.4, with 100,000 documents, a point in time read the pages of a graph query without a limit and
without an order up to 17% faster than a scroll with pages of 50, and about as fast with pages of up to 500, on an
index of one shard. In every other case it took longer: 3% to 6% for a query which sorts, 11% to 38% in the order of
scores, and 4% to 37% on an index of two or three shards. So `adaptive_point_in_time` reads through a point in time
only a graph query without a limit and without an order, on an index of at most
`index.[X].elasticsearch.adaptive-point-in-time-max-shards` shards (1 by default) and with pages of at most
`index.[X].elasticsearch.adaptive-point-in-time-max-page-size` hits (500 by default). A graph query is limited where its
traversal limits it, where `query.smart-limit` is on, and where `query.hard-max-limit` is lowered. Through a graph query
on an index of one shard, a result of 100,000 hits in the default pages of 50 takes 0.91 s in the adaptive mode, through
a point in time, against 1.13 s through a scroll, and in pages of 10,000, which the adaptive mode scrolls, 118 ms against
131 ms through a point in time.

##### Elasticsearch reads a limited result beyond 10,000 hits in larger pages

An index query whose offset and limit together go beyond 10,000 hits was read after its first request in pages of
`index.[X].max-result-set-size` (50 by default), like an index query without a limit. Index queries get such limits from
a traversal's own limit; from the offset and limit of a direct index query; from a lowered `query.hard-max-limit`, which
every traversal without a limit then takes as the limit of its index query; from `query.smart-limit`, under which the
index query of a traversal without a limit starts at 1,000 hits and doubles as the traversal reads on; from an order
which the index can't sort, which JanusGraph sorts in memory after reading up to 1,000,000 hits; and from JanusGraph
executing a limited query again with a doubled limit when it leaves out too many of the index's hits, for example those
of vertices which the transaction removed or changed so that they no longer match, which the index still holds as they
were. Each execution reads the hits from the first one on. Such a result is now read in as few pages as the new option
`index.[X].elasticsearch.limited-result-max-page-size` (250 by default) allows, all of one size, so that the last page
reads hardly more than the limit needs, and never in pages smaller than `max-result-set-size`. The first request still
asks for one hit more than a page, so a small result needs no scroll context or point in time, and an index query
without a limit keeps its pages of `max-result-set-size`. `index.[X].elasticsearch.scroll-keep-alive` must cover
consuming one page, as each page renews it: with its default of 60 s, a page of 250 hits leaves 240 ms for each hit, a
page of 1,000 hits 60 ms, and a page of 10,000 hits, the practical ceiling of the option, 6 ms. A consumer which takes
longer loses the scroll context or point in time, and the next page fails. A slower consumer can lower the option in
its local configuration, to `max-result-set-size` or below for the pages of earlier versions, or raise
`scroll-keep-alive`, which is GLOBAL_OFFLINE.

On Elasticsearch 9.5.4, with 50,000 vertices in an index of one shard, a
`has("kind", "k").order().by("updatedAt", desc).limit(10)` in a transaction which had changed the `kind` of 20,000 of
them took 155 requests and 0.57 s instead of 721 requests and 0.95 s, and of all 50,000 of them 399 requests and 1.21 s
instead of 1,937 and 2.14 s. A traversal limited to 100,000 which reads all 50,000 hits took 202 requests and 221 ms
instead of 1,002 and 864 ms, and one which stops after the first hit 1.7 ms against 1.8 ms. In the same session, pages
of up to 1,000 took 49 requests and 0.46 s, 111 and 0.97 s, 52 and 120 ms, and 2.7 ms, and pages of up to 10,000 took 17
and 0.37 s, 25 and 0.72 s, 7 and 67 ms, and 10.3 ms. Under load, with 16 threads at once, reads which stop after the
first hit ran at 3,879 a second instead of 4,197, and the reads after 20,000 changed vertices at 17.7 a second instead
of 9.9; with 32 threads, at 5,331 instead of 6,900, and at 18.3 instead of 11.7. Pages of up to 1,000 cost the reads
which stop early about half their rate or more there.

##### Solr reads a result larger than a page in growing pages

A result larger than a page (`index.[X].max-result-set-size`, 50 by default) was read from Solr in pages of that size,
each at its offset. For each page, Solr collects and sorts every hit before its offset again, so a result read whole
took time which grew with the square of its size: on Solr 9.10.1, `g.V().has('name').order().by('name')` read 31,846
hits in 5.9 s in pages of 50 and in 0.52 s in pages of 1,000, and its `range(20000, 20010)` took 2.9 s in pages of 50.
The first page of such a result still holds `max-result-set-size` hits, or the limit if that is less, and every page
after it now holds twice as many as the page before, up to the new option `index.[X].solr.max-page-size` (MASKABLE,
10,000 by default), but never more than the limit leaves. So `max-result-set-size` no longer needs raising for large
results to be read in good time. The pages only grow while a result is read on, so a read which stops early asks for no
more than twice the hits it takes, plus a first page. A result of many pages of `max-page-size` still costs each page
the hits before it; a larger `max-page-size` takes fewer pages, at the price of a larger response each. A
`max-page-size` no larger than `max-result-set-size` reads every result in pages of `max-result-set-size`, as before.

A query whose limit a page holds is one request, as before, and so is a result which a page holds. Graph queries and
direct index queries read their pages alike, a direct index query from its offset on, whatever parameters of its own it
has but `rows`. One with a `rows` parameter is read in pages of its `rows`, as before, but its later pages now ask for
no more hits than its limit leaves, where they asked for whole pages: `rows` 100 with a limit of 150 reads pages of 100
and 50 hits. A `start` which a parameter sets now carries over to the later pages, which were read at the query's offset
plus the pages before, and `totals` count the hits from it, where they counted from the offset. The requests are
otherwise those of earlier versions, with the same sort.

A read also waited forever where another transaction deleted some of its hits meanwhile: it read on until it had as many
hits as its first page had found, and asked for a page only where the hits read so far filled whole pages. It still
takes no more hits than its first page found, so that hits which other transactions add meanwhile can't keep it going,
and its last page now asks for no more; but it now also ends with a page which comes back empty, or after which Solr
found no more hits, as the count of hits of that page says. A direct index query which sets `minExactCount`, whose
counts may then be lower bounds, is read until such a page alone. As before, a deletion or an addition ahead of the hits
read moves the hits after it, so that a page may skip a hit or repeat one, and a read may leave out hits added
meanwhile.

##### An Elasticsearch read which only some shards answered now fails

A search, a page of a scroll or of a point in time, a count or an aggregation which Elasticsearch answered with the
results of only some shards was taken as complete. Elasticsearch answers a request which some shards fail with the
results of the others, and fails it only when every shard failed, but JanusGraph didn't check how many shards answered.
A page with fewer hits than its size is taken for the last, so a page which lacked the hits of some shards ended the
result early, and a count or an aggregation left those shards out, without an error. A shard fails where, for example,
its search context expired on its node but not on the others, as where a consumer takes longer over a page than
`index.[X].elasticsearch.scroll-keep-alive` and the index's shards sit on several nodes, where it isn't available, or
where it rejects the request. A shard which runs out of the time of a search, which a direct index query sets as its
`timeout` parameter or the cluster as `search.default_search_timeout`, answers with the hits it found until then, which
the answer to a count didn't even tell.

Such a read now fails, with the shard failures in its error. JanusGraph sends its searches, the first page of a scroll,
the pages of a point in time and counts among them, with `allow_partial_search_results=false` to Elasticsearch 7 and
later and to OpenSearch, which then fail them themselves. A count is now a search for no hits which counts them all,
which is what the count API runs, as the count API doesn't take that parameter; it also applies the parameters of a
direct index query, which the count API rejected. Every answer which reports shards that didn't answer or ran out of
time fails as well, the later pages of a scroll among them, which don't take the parameter. A search which Elasticsearch
fails because a shard isn't available is answered with status 503, which `index.[X].elasticsearch.retry-error-codes`
lists by default, so it is reattempted like other transient read failures before it fails. JanusGraph doesn't reattempt
a search which ran out of time, whatever its status, 429 on Elasticsearch 9.5.4 and 504 on 8.15.3, as it would run as
long again; where several hosts are configured, the Elasticsearch client still sends a request answered with 502, 503 or
504 to its next host. A page of a scroll which fails releases the scroll context, as one of a point in time closes the
point in time. Closing a traversal after a read of an index failed no longer asks the index whether the result ended,
which could fail again and throw that failure, wrapped, in place of the read's, and the transaction's cache of index
results no longer keeps the hits read before the failure as the whole result, which it could after a page of a point in
time failed. The new option `index.[X].elasticsearch.allow-partial-results` (MASKABLE, `false` by default) uses the
results of the shards which answered instead, and the hits found before a search ran out of time, as before.

##### Relations without properties are parsed once

A loaded relation is deserialized in two steps: its type, direction, id and other end first, and its properties only
once something asks for them. The deserialized form is cached on the entry, and whether the cache already held the
properties was told from whether it held any. So a relation without properties, which is the common case for a vertex
property without meta-properties and for an edge without properties, looked like it had never had its properties parsed,
and every read of them parsed the whole entry again: every `properties()` of a vertex property, every `property(key)` or
`has(key)` check on an edge, and every vertex which Gremlin Server returns with its properties, since its serializers
read the meta-properties of each of them. The cache now records whether the properties were parsed, so each loaded entry
of a relation is parsed with its properties at most once. Moreover, the first step now finds out when nothing follows
the header, which is the case for a relation without properties whose type has neither a signature nor a sort key, the
default, and whose entry carries no timestamp, TTL or visibility metadata. Such an entry is parsed exactly once, where
it was parsed twice by the first read of its properties before. A relation without properties whose type has a
signature, or which is read through a vertex-centric index, is still parsed twice by its first read, but no longer by
every later one. An entry with timestamp, TTL or visibility metadata, which the `storage.meta.*` options enable
(visibility only on a backend with cell-level visibility), is unaffected: the metadata is a property of the relation, so
its full parse was already kept. The property map is only allocated for a relation which has properties.

##### Reading one property of a vertex no longer preloads all of them each time

With `query.fast-property`, on by default, a query for one property key of a vertex first loads all the vertex's
properties in one slice, so that the keys read next come from the vertex's cache. The preload ran on every such query,
even on a vertex whose properties were loaded already, as a query of its own which built its slice, looked it up in the
cache and checked that it had a first entry, so reading one property of a loaded vertex took longer than reading all of
them. The preload now runs only while the vertex doesn't hold the slice of its properties. In addition, a query of one
type resolved the type's name three times, with a schema cache lookup and a vertex cache lookup each; it resolves it
once. On an inmemory graph, reading one property of a vertex with 20 loaded properties takes 361 ns instead of 628, and
reading its 20 properties one by one 7.7 µs instead of 13.0.

##### Composite index lookups of several values read their index rows together

A composite index lookup of several values, as `has(key, within(values))` makes, or as a composite index on more than
one key makes for every combination of the values given for its keys, read each of the index rows this gives only after
the previous one had arrived, so each row cost a round trip to the storage backend. Where the backend supports multi-key
queries, which the CQL backend (Cassandra, ScyllaDB) and HBase do, the rows are now read together, in calls of up to
1,000 rows which the backend executes concurrently. That happens without a limit, as every row is read then anyway, and
with a limit for a unique index, whose rows hold at most one element each, in calls of as many rows as the limit can
still take. The limits which JanusGraph adds itself count as limits: those of `query.smart-limit` and of a
`query.hard-max-limit` below its default, and the one an order the index can't serve brings. A lookup with a limit on an
index which isn't unique, and every lookup on a backend without multi-key queries, such as BerkeleyJE, still reads one
row after the other and stops at the limit. Either way a lookup asks the storage backend for no row which reading one
row after the other would not ask for. `query.batch.enabled=false` turns reading rows together off, as it turns off
batching for traversal steps. Building the condition of a `within()` or `without()` also compared each value with every
value before it to drop duplicates, so it grew with the square of the number of values; it now takes time in proportion
to them. `query.batch.max-keys-per-read` sets the most rows a call reads, 1,000 by default.

##### A vertex which gains relations in a transaction allocates about 2 KB less

Every vertex which gains a relation in a transaction keeps the relations it gained, and since JanusGraph 1.1.0 it sized
the set of its edges for 300 edges up front, about 2 KB (4 KB on heaps of 32 GB or more), whether it gained one relation
or hundreds. Once one of its existing relations was replaced by a copy, as setting a property of an existing edge or a
meta-property of an existing vertex property does, it also sized a table for 330 replaced relations, about 2 KB more.
Every transaction allocated such a set as well, read-only ones included. The sets and tables now start small and grow
with the relations added. On the inmemory backend, a transaction which adds 1,000 vertices with two properties and an
edge each allocates 9% less, one which sets a property of 1,000 existing vertices 24% less, and one which sets a
property of an edge of each 22% less.

##### Orders by a key of several values compare its least or greatest value

A graph query ordered by a key of several values, of `LIST` or `SET` cardinality, failed with an `IllegalStateException`
("Multiple properties exist for the provided key") wherever JanusGraph compared the elements by the key itself and met
one with several values: where it sorted the results in memory, as those of a composite index; where it merged the
vertices which the transaction added or changed with those of a mixed index, as a vertex which the transaction made
match the query; and where it merged the queries of the branches of an `or()`. JanusGraph now compares such an element
by the least of its values in an ascending order and by the greatest in a descending one, as Elasticsearch, OpenSearch
and Solr sort such a key, so that the elements which it places come where the index puts the others. An element without
a value of the key still comes last.

That holds for the queries of JanusGraph's API, such as
`graph.query().has('kind', 'k').orderBy('names', asc).vertices()`, and for the orders which a traversal folds into its
query. A traversal folds an order of vertices by such a key in only where the graph has mixed index backends and every
one of them can sort by it, as Elasticsearch, OpenSearch and Solr can: there, `g.V().order().by('names')` where no
mixed index holds the key, and the order of what a composite index returns, are now sorted where they failed; where a
mixed index holds it, that traversal reads the index, as the section *Ordered traversals read a mixed index of their
order keys which answers them whole* describes. Elsewhere, as on a graph with a Lucene index backend, or without a mixed
index backend, TinkerPop sorts the vertices, and fails on one with several values of the key, as before. A traversal
folds an order of edges, each of which holds one value of a key at most, in whatever the cardinality of the key.

Lucene can't sort by a key of several values: a query of JanusGraph's API, or a traversal's order of edges, by such a
key, which a Lucene index holding the key answered, failed with "Could not call index". JanusGraph now sorts the results
of such a query itself, which reads every match first, as for any query whose order no index covers, and fails with a
`QueryException` at 1,000,000 of them.

A vertex whose values of such a key a transaction changed kept the place which an index that sorts by the key gave it,
by its values before the transaction; it now comes where the values it holds place it, as for a key of one value. A
query which reads the index only up to the last new vertex within its limit does so only by a first order key of one
value, as before.

For a custom index backend or index selection strategy: JanusGraph gives an index an order by a key of several values
only where its backend declares `IndexFeatures.supportsOrderingListProperty`, and sorts the results of any other index
itself, reading every match; before, it gave such an order to any index which held the key. A backend which can sort by
such a key should declare it. `IndexSelectionUtil.indexCoversOrder(MixedIndexType, OrderList)` is deprecated in favour
of `indexCoversOrder(MixedIndexType, OrderList, IndexSerializer)`, which also checks that the backend of the index can
sort by such a key. Where a strategy holds an index to sort the results which wasn't given the query's order, as one
which decides by the old form may, or was given only part of it, JanusGraph sorts them itself.

##### Graph queries in a transaction find the vertices it changed, whatever the order of their conditions

A graph query in a transaction which had changed vertices could miss a vertex which those changes made match: with a
composite index on `name` and `age`, a transaction which changed a vertex's `age` from 1 to 2 found it with
`g.V().has("age", 2).has("name", "alice")` but not with `g.V().has("name", "alice").has("age", 2)`. The indexes hold
what the vertices held before the transaction, so the query adds the vertices which the transaction changed, and with an
equality on a composite-indexed key it added only those with the value of the first such equality, here `name`, which
the transaction hadn't changed. The same could happen with any query reading an index on a key whose change it didn't
look at, for example a composite index on `uid` and a mixed index on `name`, where a transaction which changed `name`
found the vertex in neither order. Such a query now adds the vertices which the transaction changed on a key of the
indexes it reads on which it has a condition, the only change which can make it match, for an equality those which
gained the asked value, and the new vertices with the values of one of its equalities. Two more cases are fixed. An
ordered query which an index sorts placed a vertex whose order key the transaction changed where its old value goes:
after the transaction raised a vertex's `age` above the others,
`g.V().has("kind", "x").order().by("age", desc).limit(1)` returned another vertex. It now places such a vertex by what
it holds, also by a key of several values, and returns a changed vertex once when the index returns it too. And a
query with a disjunction, such as `g.V().or(has("name", "bob"), has("tag", "t"))`, threw an `IllegalArgumentException`
in a transaction with any change on Lucene, Elasticsearch and OpenSearch, which are given such a condition whole.

The vertices changed by an added property come from an index of the properties which the transaction added, by key and
value, which a key gets on its first lookup. A query without an equality on a composite-indexed key, for example one on
a key of a mixed index, scanned every relation which the transaction had added, and a transaction which looked vertices
up that way before creating them was quadratic in its size: on an inmemory graph with a Lucene index on the key, 20,000
lookups, each followed by the creation of a vertex when it finds none, took 6.5 minutes in one transaction, and takes
1.7 s now. A range or other condition which isn't an equality still looks at the properties of its key which the
transaction added to existing vertices, and at every relation it removed for a negation, an absence or a predicate which
an index may answer by leaving out the elements of which a value matches its negation, such as a not-equal. An unordered
query returns the changed vertices which match first, checking each only once it reaches it, so that a limit which they
fill checks no more of them and doesn't read the index: on 50,000 vertices in an Elasticsearch index, ten
`has("kind", "k").has("updatedAt", gt(x)).limit(10)` queries take 11 ms instead of 1.4 s after the transaction changed
`updatedAt` of all of them. The first query of a key in a transaction indexes the properties of the key which the
transaction added, which takes about 9 ms for 50,000 of them, so a query which master answered from an index alone,
missing the vertices which the transaction made match, is slower by that much once: ten such queries with an equality on
a composite-indexed key take 11 ms instead of 4.9.

A query which an index sorts, whatever its keys, also looks at the properties of its order keys which the transaction
changed, and checks every vertex they changed against its condition, whatever its limit, to place it by what it holds.
Where those which match fill the limit, it reads from the index only the elements whose value of the first order key
doesn't come after that of the last of them within the limit, where every index compares that value as memory orders
it: a whole number, a date to the millisecond, a float or double in an ascending order, or a string below U+D800 of a
key mapped as `STRING` without an analyzer, on an index field without custom parameters. Ten
`order().by("updatedAt", desc).limit(10)` queries take 25 ms instead of 11 after the transaction raised `updatedAt` of
1,000 vertices, which they returned in the wrong order before, and 1.6 s instead of 63 ms after it raised all 50,000 of
them by as much. A transaction which moves the vertices that the index has first further down, or out of the query,
makes the query read the index past all of them: ten queries take 21 s after such a change of 50,000 vertices, in the
default pages of 50 hits, where master took 62 ms and returned the moved vertices first, or as long for vertices which
leave the query; #5071 reads such results in larger pages.
A query which needs only the committed graph can run in a transaction of its own, as the
[transactions](basics/transactions.md#queries-see-the-transactions-changes) page describes.

For code built on these classes: `IndexCache` looks up the properties which a transaction added by key, value and
whether their vertex is new, with `get(key, value, ofNewVertices)`, `count` and `getAll`, in place of `get(value, key)`,
and `SimpleIndexCache` and `ConcurrentIndexCache` take the transaction's added relations, from which they index a key
on its first lookup.

##### Ordered graph queries in a transaction read less of the index for more strings

An ordered query which an index sorts, in a transaction whose matching elements fill the query's limit, reads from the
index only the elements whose value of the first order key doesn't come after that of the last of them within the limit,
as the section above describes. For a string, it did so only below U+D800 and for a key mapped as `STRING`. It now does
so for any string of valid UTF-16, now that JanusGraph orders strings by code point as the indexes do, and for a key
mapped as `TEXTSTRING` as well, now that its ranges compare its whole strings, in either case for a key without a string
or text analyzer. After a transaction renamed 20,000 of 50,000 vertices to names from U+E000,
`g.V().has("kind", "k").order().by("name", desc).limit(10)` runs one Elasticsearch search instead of 155, and takes
about 90 ms instead of 1.2 s. On Solr, the range reads the field which the schema defines for the key's whole strings,
`<key>_s` with dynamic fields, as for a `STRING` key: a schema which makes that field analyzed breaks the range, as it
breaks the order.

A range from a long string could fail. JanusGraph's Lucene backend, OpenSearch 2 and Elasticsearch 6 to 8 can't build a
range from a lower bound of more than 1,000 UTF-8 bytes, and Solr takes a query in a URL of at most 8 KB, as JanusGraph
sends its queries to Solr as GET requests. So a descending query whose last new value was longer failed on the former
with "Could not call index", and so did a query in either direction on Solr whose value had about 8 KB, or 2.7 KB of
characters of three UTF-8 bytes, for a `STRING` key below U+D800 too. A descending range now starts at the value's
longest prefix of whole characters within 1,000 bytes, and no ascending range is taken from a value of more than 1,000
bytes, as an upper bound can't be cut.

A string with a surrogate without its pair isn't valid UTF-16. No index holds such a surrogate as it is: Lucene, Solr,
OpenSearch and Elasticsearch up to 8 hold U+FFFD, Elasticsearch 9.5 a question mark, while JanusGraph places it after
U+FFFF. A last new value with one still makes the query read the index whole. The descending range of a string with a
character from U+FFFD up starts at U+FFFD in place of that character and what follows it, so that where the index holds
U+FFFD, a descending query returns what it returns without the range also where the index holds such strings. On
Elasticsearch 9.5, a descending range from nearly any string, below U+D800 too, may leave out a stored string with such
a surrogate. And where the index holds U+FFFD, an ascending range may leave out a stored string of more than 16,000
UTF-16 units which storage holds with a question mark in place of such a surrogate, as it does where it compresses the
string from its UTF-8 bytes.

##### Storage operations no longer contend for one random generator

Nearly every storage operation, among them every read of a transaction and every mutation its commit writes, runs
through a loop which reattempts temporary failures after randomized waits. It drew its first wait before the first
attempt, from a random generator which all threads shared, although nearly every operation succeeds at once, and threads
which draw from one generator at the same time contend for its seed. The wait is now drawn only once an operation has
failed temporarily, from the random generator of its thread, and the waits are the same as before. On the inmemory
backend, reading a property of 1,000 vertices on each of eight threads takes 18% less time.

##### A commit reads the labels its index updates check together

An index restricted to a vertex label (`indexOnly`) applies to a vertex only if the vertex has that label, so a commit
which changes a property such an index covers checks the label of every vertex whose property changed. For an existing
vertex whose label the transaction hadn't loaded - as one which changes vertices it looked up by id hasn't - the check
read the label with a query of its own. On a storage backend with multi-key queries, such as CQL and HBase, the commit
now reads the labels of those vertices together before it computes its index updates, as many per read as the new
option `query.batch.max-keys-per-read` allows, 1,000 by default, which also bounds the reads of a composite index
lookup of several values. `query.batch.enabled`, or a transaction's own multi-query setting, turns this off, and a
backend without multi-key queries, such as BerkeleyJE, still reads each label on its own. On a single-node Cassandra, a
transaction which changes an indexed property of 1,000 vertices it looked up by id takes 29 ms instead of 282, and of
100 vertices 8 ms instead of 45; with the labels loaded already, or without an index restricted to a label, it takes as
long as before.

##### An index query result too large for the transaction's cache is no longer put into it

A transaction keeps the ids its index queries return in a cache, so that it answers the same query again without the
index, up to a weight of half of `cache.tx-cache-size`, where a result weighs 2 more than its number of ids: by default
10,000 in all, and 9,998 ids for a single result. A larger result was put into the cache all the same, which dropped it,
and with it the result the cache held for the same query under a smaller limit. And the ids a query streams from an
index were collected for the cache as they were read, however many there were, so a query which streamed more of them
held every one until its end. Such a result is no longer put into the cache, and its ids stop being collected as soon as
there are more than the cache keeps, which saves the memory they took where an index streams its results, as
Elasticsearch and Solr do: a query which streamed 500,000 ids from Elasticsearch held about 16 MB more by its end, some
31 bytes per id. The cache is also maintained by the thread which uses it, rather than in a task of the common pool
after every change, so that a hundred index queries of one result each in a transaction take 0.71 ms instead of 0.89 on
one thread, and 1.1 ms instead of 3.1 with eight threads running such transactions at once, on the inmemory backend.

##### Graph queries which JanusGraph sorts leave out the vertices which the transaction removed

A graph query ordered by a key which its index doesn't sort it by, such as one which a composite index answers, or a
mixed index which doesn't hold the order key, failed in a transaction which had removed one of the vertices it matched,
with an `IllegalStateException` that the vertex was removed: JanusGraph sorted what the index returned before it left
out the elements which the transaction had removed, and read the order key of the removed vertex. It now leaves out the
removed vertices before it sorts the others, as the query without an order leaves them out. So
`g.V().has('kind', 'p').order().by('name')`, with `kind` in a composite index, returns the vertices of kind `p` which
are left in a transaction which dropped one of them, as does
`graph.query().has('kind', 'p').orderBy('name', asc).vertices()`.

##### Graph queries read on past the edges and properties which the transaction removed

An index, mixed or composite, still holds the edges and vertex properties which the transaction removed, until it
commits. Their ids turn into no element, and a graph query leaves them out of what the index returns. A query which the
index answers under a limit, as one with `limit()` does, took a read of the index which came back with fewer elements
than its limit for the end of the result. So in a transaction which removed some of the edges or properties it asked
for, it could return fewer than it should: of 30 edges, after removing the 8 of the lowest `weight`,
`g.E().has("kind", "paved").order().by("weight").limit(10)` returned 7. An index entry of an edge which no longer exists
did the same in any transaction. The query now reads on with a larger limit as long as the index returns as many ids as
the limit allows, and the read under the larger limit skips the ids which the reads before went through, so a query
which removes the edges it reads, as `drop()` does, gets each of them once. That also fixes such a query in any
transaction where the index answers it under a limit it reads on past, as with `query.smart-limit`, or with a
`query.hard-max-limit` below the size of the result: it skipped as many elements as it had returned, and those it had
removed by then were no longer among them, so it left elements out. And a direct index query of edges or
properties (`indexQuery(...).edgeStream()` or `propertyStream()`) threw a `NullPointerException` on such an id; it now
leaves it out, though it doesn't read on, so with a limit it still returns fewer than its limit in such a transaction.
Vertices weren't affected.

##### Graph queries turn the ids which an index returns into elements faster

A graph query which an index answers checks each id the index returns against the other indexes of the query, if
any, and turns it into an element. It did that in the steps of a stream, and now does it in a loop of its own: on the
inmemory backend, a query which reads 100,000 vertices from a composite index takes 24.7 ms instead of 27.2 with the
steps of a stream, about 25 ns less for each id. Where reading the index takes most of the time, as on Elasticsearch, the gain was within the
noise of the measurement.

##### Queries of a vertex read only the relations of their types among those it gained in the transaction

A query of the relations of a vertex, such as its edges of some labels or its properties of some keys, reads the
relations which the vertex gained in the open transaction besides those that are stored. It read all of them and kept
those of the queried types, and in a transaction which isn't bound to a thread (`graph.newTransaction()`, which several
threads may share) it first copied all of them under a lock of the vertex. A vertex which gained many relations in a
transaction therefore made every query of it slower, and the threads which queried it waited for each other. A vertex
now keeps the edges it gains by label as well, once it has more than 32 of them: a query of some labels reads only the
new edges of those, and a query of some keys only the new properties of the vertex. On the inmemory backend, of a vertex
which gained 10,000 edges of one label and 10 of another in a transaction bound to its thread, the 10 edges are read in
7.7 µs instead of 273 and a property in 5.1 µs instead of 277; with eight threads querying the vertex in a transaction
they share, in 12 µs instead of 2.2 ms and 8.8 µs instead of 42 ms. The edges of the label with 10,000 are read 5 to 19%
faster, and the queries of a vertex which gained only a few relations 5 to 35% faster.

##### ID blocks of different partitions and namespaces are claimed in parallel

`ConsistentKeyIDAuthority` claimed one ID block at a time per JanusGraph instance, whatever the partition and the id
namespace, and on a distributed backend every claim holds that lock through its wait of `ids.authority.wait-time` plus a
tenth of it (330 ms by default) before it reads the claims back. Each transaction writes its vertices to one of the
`ids.num-partitions` (10 by default) partitions in use, with a pool of vertex ids and a pool of relation ids per
partition, so when transactions on several threads needed blocks at the same time, as they do when an instance starts
taking writes or when the pools renew their blocks, their claims queued behind one another and the last of N waited
about N times that wait. The lock has to keep two threads of one process from claiming the same block of one partition
and namespace at the same timestamp, where both would write the same claim and both take the block; claims on another
partition or namespace go to another row. The authority now locks per partition and namespace, so those claims run in
parallel, each with its own wait. On a store with locking of its own which isn't distributed, such as BerkeleyJE, the
claims of an instance still run one at a time: a BerkeleyJE transaction keeps the records it reads locked until it ends,
and a claim's read of a row with few claims, as on a new graph, reaches the newest claim of the next row, so claims in
parallel would wait for each other's commits and fail on a commit slower than the lock timeout. Such a store makes its
claims without the wait, so it has none to overlap. On Cassandra, 32 claims on 32 partitions at once take 0.35 s instead
of 11.2 s, and the first transactions of ten threads, 100 vertices each on a fresh graph, take 1.4 s instead of 7.0 s;
the first transaction of a single thread takes the same 6–7 s as before, its claims following one another.

##### Elasticsearch clients open up to 30 connections to a single host

The Elasticsearch client of an index backend opened at most 10 connections to each Elasticsearch host and 30 to all
hosts together, the defaults of the Elasticsearch REST client, which JanusGraph had no option for. A request waits for a
free connection, so an index backend had no more than 10 queries and bulk requests in flight at a single host, such as a
load balancer or the endpoint of a hosted cluster, however many threads issued them. The new option
`index.[X].elasticsearch.max-connections` sets the total, 30 by default, and
`index.[X].elasticsearch.max-connections-per-host` the connections to each host, by default the total divided evenly
among the hosts, but at least 10. So a single host now takes all 30 connections and two hosts 15 each, while three or
more hosts keep 10 each, which keeps a host that stops answering from holding every connection. With 32 threads issuing
mixed index queries, a single Elasticsearch 9 node on the same machine answers 22% more of them per second, and a host
which takes 20 ms to answer three times as many. The new option `index.[X].elasticsearch.io-threads` sets the number of
I/O threads of each client, which is otherwise the number of processors, for every index backend of every graph, and
`index.[X].elasticsearch.compression` compresses requests and responses with gzip.

##### Elasticsearch bulk requests take less memory

Without compression, the Elasticsearch client sends the body of a bulk request from the documents' serialized bytes as
they are. It used to copy them into one array first, through a buffer which grows by doubling, so that a chunk of a bulk
request, up to `index.[X].elasticsearch.bulk-chunk-size-limit-bytes` (100 MB by default), held up to three more copies
of its body on the heap, on every attempt. With `index.[X].elasticsearch.compression` the client still holds the
compressed body. A bulk request also asks Elasticsearch only for each item's status and error and for whether any item
failed (`filter_path`), about a seventh of the response, and writes the action line of each document without building
a map for it. A bulk of 50,000 documents of 1 KB each completes in a heap of 144 MB, where it needed 320 MB or more, and
allocates a third as much.

The action of a document is now named in the root locale. Under a Turkish default locale, the client named the
index action `ındex`, with a dotless i, and Elasticsearch rejected the whole bulk request which held it: every bulk
request with a new document, or with documents restored by a reindex, failed.

`RestBulkResponse.RestBulkItemResponse.getResult()` is deprecated. A bulk response no longer carries the result of an
item, so it returns `null`.

##### Conflicting Elasticsearch updates are reattempted

Transactions which change the same element concurrently also update its document in a mixed index concurrently, and
Elasticsearch fails an update which finds that the document changed after the update read it, with status 409.
JanusGraph treats that status as permanent, so the change was missing from the mixed index unless transaction recovery
repaired it. `index.[X].elasticsearch.retry_on_conflict` now defaults to 3, where it was not sent unless set, so
Elasticsearch reattempts such an update against the latest version of the document. Set it to 0 for the previous
behavior. The client's own reattempts of a request, after a backoff which starts at
`index.[X].elasticsearch.retry-initial-wait` and grows tenfold up to `index.[X].elasticsearch.retry-max-wait`, now wait
a random time between half of the backoff and all of it, so that requests which failed together don't all come back at
the same moment.

##### Elasticsearch counts and aggregations do less work

A count of the documents which a mixed index query matches, for `totals()` and for the `COUNT` aggregation behind
`count()`, counted every match, even where the caller only needed to know whether there were as many as its
offset and limit, to which it clamped the count afterwards. Such a count now tells each shard to stop at the offset plus
the limit (`terminate_after`), which keeps the count exact below that bound and at least the bound above it, so the
clamped result is what it was. The aggregations `min`, `max`, `avg` and `sum` fetched the first ten matching documents
with their sources along with the aggregation, and counted the matches; they now ask for the aggregation alone. The line
which `IndexSerializer` logged at INFO for every raw index query it converted is logged at DEBUG.

##### CQL reads more properties of a vertex per query

With `storage.cql.grouping.slice-allowed`, true by default, the CQL backend reads the properties of a vertex whose keys
have single cardinality, each one column, together: one query with `column1 IN ?` for up to
`storage.cql.grouping.slice-limit` of them, 20 by default. Once a vertex had filled such a query, each further property
was read with a query of its own, so 50 such properties of a vertex took 31 queries instead of 3. A full query is now
followed by another one. On Cassandra 5, reading 50 properties of each of 1,000 vertices in one batch takes half as
long.

##### CQL write batches are marked idempotent

The DataStax driver sends a request again, to the same node or another one, after a closed connection, an overloaded
node or a server error, asks its retry policy about a write which timed out, and runs speculative executions, only for
statements which are marked idempotent. The query builder with which JanusGraph prepares its statements marks them
idempotent, but JanusGraph sends its writes in batches, and a batch isn't idempotent unless it is marked. So every such
failure of a write reached JanusGraph, which reattempted a whole chunk of the mutations of a commit after a backoff of
at least 25 ms. While `graph.assign-timestamp` is `true`, the default, JanusGraph now marks its batches idempotent, as a
write sent again then writes the same cells with the same timestamp, and a speculative execution policy configured
through `storage.cql.internal.*` now applies to its writes too; it already applied to its reads. With the new option
`storage.cql.idempotent-writes=false`, or without assigned timestamps, writes keep the driver's default idempotence,
`basic.request.default-idempotence`, as every write did before.

##### The Gremlin pool of JanusGraph Server can run on virtual threads

JanusGraph Server evaluates requests in the Gremlin pool of Gremlin Server, `gremlinPool` platform threads, by default
one per processor, and a pool thread stays with its request while the request waits for the storage and index backends.
The pool therefore evaluated only as many requests per second as its threads could wait for, however idle the processors
were, and a larger pool meant as many platform threads. On Java 24 or later, the new JanusGraph Server setting
`gremlinPoolVirtualThreads: true` runs the pool on virtual threads. The pool keeps its bounds, `gremlinPool` requests
evaluated at once, `maxWorkQueueSize` more waiting and rejection beyond, but a request which waits for a
backend releases its platform thread, so `gremlinPool` can be raised to the wanted concurrency. With Cassandra on the
same 18-processor machine, 256 virtual threads answered 20,900 requests per second at 256 requests in flight, against
16,800 for 256 platform threads and 5,480 for the default pool, while the server kept about 90 platform threads instead
of 326. The setting is off by default, and JanusGraph Server refuses to start with it on Java versions older than 24,
where a virtual thread which waits inside `synchronized`, as JanusGraph transactions do while they commit, keeps its
platform thread.

##### Threads and Metrics reporters end with the graph or server they belong to

`JanusGraphFactory.drop()` clears the storage through a backend of its own, which never shut down the executor that
`storage.parallel-backend-ops` creates for storage backends without multi-key queries, such as BerkeleyJE and inmemory.
With `storage.parallel-backend-executor-service.class=cached`, which starts its core threads at once, every drop left as
many threads running for good as the core pool size, by default twice the number of processors. The backend now shuts
the executor down as it clears the storage.

The Metrics reporters a graph starts from its `metrics.*` options kept reporting after the graph closed, and every graph
opened with `metrics.graphite.*` options started a Graphite reporter of its own, while the earlier ones went on
reporting. A graph now starts its reporters when it opens, rather than when its configuration is read, graphs share a
Graphite reporter as they share the other reporters, and a reporter which graphs started stops once every graph which
uses it has closed; one which other code started keeps running. As a reporter reports the metrics of all graphs of the
JVM, those of a graph whose configuration asks for no reporter are no longer reported once the graphs which use it have
closed. A periodic reporter reports one last time as it stops, which the close of the last graph using it waits for, and
the Graphite reporter connects for that report without a timeout.

`JanusGraphManager` bound the graphs of the `ConfiguredGraphFactory` to Gremlin Server on a thread which never ended and
kept the JVM from exiting, and which idled from its first failed run on; every run fails without a
`ConfigurationManagementGraph`. It is now a daemon thread, which ends at its first run after Gremlin Server has stopped,
the runs starting 20 seconds after the previous one ended, and at a run which finds no `ConfigurationManagementGraph`; a
run under way opens no further graph once Gremlin Server stops, and a run which fails for another reason is logged, and
the next one tries again.

Closing a storage backend stops its executors through `ExecuteUtil.gracefulExecutorServiceShutdown`, which now restores
an interrupt that ends its wait instead of swallowing it. A backend closes its index providers before its storage
backend, and shuts its own executor down last, so that no step of the close runs on a thread which an earlier step has
interrupted. A `JanusGraphFactory.drop()` whose thread is interrupted while it closes the graph now fails on BerkeleyJE,
which can't open the storage again on an interrupted thread, and leaves the storage as it was, rather than clearing it.

##### `tx.max-commit-time` now defaults to 300 s and is checked against the least a commit may take

`tx.max-commit-time` is the time after which transaction recovery considers a transaction failed and restores the index
documents of the elements it changed from the storage backend, counted from the transaction's first log entry. A commit
reattempts its storage write and then each of its index writes in turn, each for up to `storage.write-time` (100 s by
default), so the option has to exceed `storage.write-time` multiplied by one plus the number of index backends. That is
only the minimum: the time a commit spends preparing its writes counts as well, a transaction with more than
`storage.buffer-size` mutations writes storage in several chunks, each reattempted on its own, a storage backend without
transaction isolation (Cassandra and HBase, or BerkeleyDB with `storage.transactions=false`) commits the schema elements
a transaction creates in a storage write of their own first, and the last attempt of each write can run past its write
time. Yet the option defaulted to 10 s, so recovery could restore the documents of a
transaction which was still committing, and the index writes that commit had yet to make then landed on documents
which already reflected it — appending the values of a `LIST` cardinality property twice, or removing an occurrence
which should have stayed. The default is now 300 s: the storage write and one index backend at the default write time,
with one write time to spare, for instance for a second storage chunk. JanusGraph logs a warning at graph open, when
transaction logging is enabled, whenever `tx.max-commit-time` does not exceed that minimum for the configured index
backends; the warning names the minimum and suggests a management system call, ready to paste, which sets one write
time more, so a graph with two or more index backends is told what to set, and a graph which commits large
transactions should allow more still. The default stops there because the transaction recovery
process keeps every transaction it reads, the content of its modifications included, until it has read the log
`tx.max-commit-time` past the transaction (see below): a recovery process of a write-heavy graph now holds thirty times
as much in memory as it did with the old default.

After an upgrade a graph which never set the option resolves the new default as soon as its instances are restarted;
the value of a `GLOBAL` option is only stored when it is set explicitly. A graph which did set it keeps its value, gets
the warning if that value is too short, and raises it with the management system call the warning suggests, for
two index backends at the default write time `mgmt.set("tx.max-commit-time", java.time.Duration.parse("PT6M40S"))`
followed by `mgmt.commit()`, which a transaction recovery processor picks up when it is next started. The recovery of
a transaction which really did fail starts correspondingly later. A transaction recovery process waits about 146 years
at most, half the nanoseconds a `long` holds, so that how far it has read past a transaction always compares correctly
with the wait; a longer `tx.max-commit-time` used to keep it from starting at all and now makes it wait up to that limit.

A transaction which writes a user log (`TransactionBuilder.logIdentifier`) is exposed for longer: its commit writes
the user-log event after the index writes and only then its final status, and a transaction which expires before
recovery has read that status gets its user-log event sent again. Such a transaction needs its user-log write (up to
`log.user.max-write-time` when `log.user.send-delay` is 0; by default the event is sent in the background) inside
`tx.max-commit-time` as well; the final status's own write does not count, since its log entry is timed from before
the write (see below). The log identifier is set per transaction, so the warning cannot take it into account.

##### Transaction recovery no longer gives up on a transaction before reading its final status

Transaction recovery gave up on a transaction `tx.max-commit-time` after it had read the transaction's first log entry.
It reads the transaction log in polls, though, every `log.tx.read-interval` (5 s by default), each of which can spend up
to `log.tx.max-read-time` on its reads and stops at the end of the 100 s long chunk of the log it is in, so it could
read a transaction's final status well after its first entry even when the commit took far less than
`tx.max-commit-time`. Whenever that came too late, recovery took a transaction which had succeeded for a failed one: it
restored the index documents of every element the transaction changed, sent its user-log event again, so that user-log
consumers received it twice, and counted the transaction once more when the final status arrived. The closer
`tx.max-commit-time` was to the read interval, the likelier this was: with both at 5 s, the least recovery waits, a
final status read one poll after the transaction's first entry arrived within milliseconds of the expiry, before or
after it.

Recovery now measures the time it gives a transaction by how far it has read the log rather than by how long it has
waited: it gives a transaction up once it has read and processed the log up to `tx.max-commit-time` past the first of
the transaction's entries it read, however far apart and however slowly its reads come, so by then it has read
everything a commit wrote within `tx.max-commit-time` and which became visible within `log.tx.read-lag-time`. A recovery
process catching up on a backlog no longer holds each transaction for `tx.max-commit-time` of waiting either, and gets
through the backlog with less in memory. A transaction whose commit does outlast `tx.max-commit-time`, or whose instance
fails between its user-log write and its final status, still gets its user-log event sent again, the repeat carrying the
transaction id of the original; the former is counted twice as well, once as failed and once as succeeded when its final
status arrives. A partition of the log whose reads fail holds the progress back, and with it every expiry, until they
succeed; one whose reads have failed for good, which stops being read, is left out of the progress once its messages are
processed, and an error is logged for it. Once that goes for every partition, nothing is read any more, and the progress
runs on with the clock from where reading stopped, so that recovery still gives the transactions it has in hand up
rather than hold them for good.

The second of the numbers `getStatistics()` returns, the transactions which failed and whose repair was attempted, now
counts a transaction once that attempt has finished rather than before it starts, so the repairs of the transactions it
counts are done and the third number already includes those which could not be repaired.

##### The first traversal no longer waits for a scan of the class path

JanusGraph's optimized steps tell whether a traverser counts loops by the traverser's class, which they used to look up
in sets filled by a scan of the class path for implementations of `Traverser`, when the first traversal in a JVM used
them: on a graph of the `inmemory` backend the first traversal in a JVM took 220–244 ms, and takes 35 ms now that a
class is looked at when one of its traversers is first seen. The sets were also written by any thread which saw a
traverser of a class the scan had missed, without synchronization, while other threads read them.

##### Schema changes committed by ordinary transactions reach the other instances

With `schema.constraints=true` and a schema maker which creates missing constraints, an ordinary transaction adds
property and connection constraints to the schema, and so do `addConnection(...)` and `addProperties(...)`, on a
transaction or on the management system, which sent no eviction either. Other JanusGraph instances used to keep the
definitions they had cached, and so created a second copy of a constraint the first time they used it themselves. Such a
commit now also sends a cache eviction for the schema elements it changed over the management log, like a management
commit does, but as one which nothing waits to see acknowledged: an acknowledged eviction registers a trigger which
waits for every instance to acknowledge once its open transactions have closed, and with
`graph.management-auto-close-stale-instances` could get an instance with a long-running transaction force-closed because
of an ordinary write. Every instance which reads the eviction, the sender included, expires the elements from its schema
cache and its open transactions. A management commit which changes definition edges and sends evictions of its own sends
both, and receivers expire the elements twice, at the cost of a re-read. Instances of earlier versions process the
eviction as well and acknowledge it; that acknowledgement is ignored, so a rolling upgrade needs no preparation. During
the upgrade, each such eviction costs an older instance the thread which waits for its open transactions to close before
it acknowledges, for up to a minute, and one with a transaction open for longer than that logs the stale-transaction
error it logs for any eviction it waited that long for.

##### A connection or property which the schema has already is not added again

`addConnection(edgeLabel, outLabel, inLabel)`, on a transaction or on the management system, wrote the connection, and a
link from the edge label to the outgoing vertex label, each time it was called, and `addProperties(label, keys...)`
wrote the property of a vertex or edge label on each call. `mappedConnections()` and `mappedProperties()` list each
copy, so a connection which was added twice was listed twice by both labels.

With `schema.constraints=true` and a schema maker which creates missing constraints, a transaction checks the
connections and properties of the committed schema, so it added a connection or a property which that schema lacked
for each edge or element of it: three such edges in one transaction left the connection listed three times by both
labels, and three vertices with a property new to their label left the property listed three times.

Now `addConnection` and `addProperties` write a connection, link or property only where the schema hasn't got it,
committed or written earlier by the same transaction. The copies which earlier versions wrote stay, and so do those
of two transactions which add the same constraint at the same time. Renaming an edge label renames each copy of its
connections.

##### Closing a graph no longer fails on a transaction which another thread closes meanwhile

Closing a graph rolls back the transactions which are still open. If another thread closed one of them after the graph
had listed it, the graph's rollback found it closed, and `close()` threw
`IllegalStateException: Unable to close transaction`, caused by `The transaction has already been closed`, although the
graph had closed. The reader of the management log is such a thread until the graph closes the log: when it applies a
schema eviction, which a commit that changes schema definitions sends, it reloads the definitions it expires through
short-lived transactions of its own, and while an eviction of this instance waits for acknowledgements, it opens a
management transaction on each poll. The graph now skips a transaction which closed before it could roll it back.

##### Closing a graph on BerkeleyJE no longer interrupts its log readers

`BackgroundThread.close()` could interrupt the thread's `action()` or `cleanup()`, which its contract rules out, when
the thread was between its checks. A log's send thread flushes its last messages in `cleanup()`, and BerkeleyJE
invalidates its whole environment when a thread is interrupted in the middle of a file operation, so every later use of
that environment in the JVM failed: that is how `BerkeleyGraphTest` lost most of its tests on some CI runs. `close()`
now decides to interrupt, and interrupts, under a lock which the thread holds while it turns its interruptibility off;
an interrupt pending before `action()` ends the loop instead of reaching it, and one pending before `cleanup()` is
cleared.

For the same reason, closing a log on a storage backend which does not support interruption, which is BerkeleyJE, no
longer interrupts the log's reader threads after a second. This covers `graph.close()` and the stop of a recurring
transaction recovery. The log waits for the readers to finish the pull under way and the messages they have in hand,
however long that takes, warning every `log.<name>.max-read-time` (a second at the least) after the first second, and it
does not give that wait up when the closing thread is interrupted. It holds no lock of the log, of its manager or of the
log processor framework meanwhile, so a reader which opens a log, registers or unregisters a reader, or adds or removes
a log processor while the log closes finishes. A `MessageReader` which never returns therefore holds `graph.close()` up
on BerkeleyJE, where it used to be interrupted after a second. A log closed from one of its own reader threads cannot
wait for them and keeps the second, and so do the logs of other storage backends. The reader threads of every log are
now named after it.

##### BerkeleyJE enforces `LOCK` consistency

BerkeleyJE claimed to lock keys itself, so JanusGraph didn't put its own locker in front of it, but it took no locks.
So a constraint whose consistency is `LOCK` didn't hold against concurrent transactions on BerkeleyJE, which all
committed:
- The names of schema elements always have `LOCK` consistency. Transactions which created the same type at once,
  explicitly or implicitly through the default schema maker, each created one, and the schema then returned one of them.
  The data of the others became invisible: of four transactions which each added a vertex with a value of a new
  property key `auto`, committing at once, all four committed, the schema had four keys named `auto`, and
  `g.V().has('auto').count()` returned 1. So did management systems and OLAP jobs which created the same type or compute
  key.
- Transactions which added the same value of a unique index each added a vertex of it, while the index kept one of them.
- Several transactions could each add an edge of a `ONE2ONE` label to the same vertex.
- Management systems which each read a global configuration option and changed it all committed, and the last one won,
  although a management system checks the option against the value it read when it commits.

A transaction now takes the locks of these keys when it commits, holds them in the JVM until it has committed or rolled
back, and checks before its first write that each key still has the value it read. Where concurrent transactions used to
commit together, all but one now fail with a `PermanentLockingException`: "Local lock contention" where another
transaction holds the lock, "Expected value mismatch" where another transaction changed the key. This includes
transactions which create the same type implicitly at once, even where no schema element was given `LOCK` consistency:
in the example above, one commits and three fail with "Local lock contention", leaving one key named `auto`. Of two
management systems which read and change the same global option, the second one to commit fails with "Expected value
mismatch".
Handle or retry these failures as on the other storage backends. The graph instances of a JVM which open the same
directory share the locks, which don't expire; the `storage.lock` options don't apply to them. With
`storage.transactions=false`, nothing is locked, as before.

Each locked key costs its transaction a read of its record before the first write. In a benchmark on a laptop SSD,
transactions which each locked 100 keys in 8 threads at once took 2.5% longer, about 0.22 ms, and 6.9%, about 0.29 ms,
where BerkeleyJE didn't sync commits to disk. Transactions of one locked key or of none, and schema changes, took no
measurably longer.

A constraint without `LOCK` consistency still doesn't hold against concurrent transactions on BerkeleyJE at its default
isolation level, as the documentation now says.

Two related fixes:
- On a storage backend without transaction isolation, such as Cassandra or HBase, a transaction commits its schema
  elements in a transaction of their own first. Where that commit failed, as when the name of a new type no longer had
  the value which the transaction had read, the locks of the schema stayed taken: in the JVM until
  `storage.lock.expiry-time` (5 minutes by default), during which the JVM's transactions which created or renamed a type
  of that name failed with "Local lock contention", and in the lock store. The failed commit now releases them.
- Opening a graph on BerkeleyJE with `graph.allow-custom-vid-types` set to `true` failed, as it should, but left the
  BerkeleyJE environment it had opened open in the JVM. It now closes it.

##### A graph runs its background work on fewer threads, which end with it

Each ID pool of a graph renewed its blocks of ids on a thread of its own, which it kept until the graph closed: one for
every partition and kind of id in use, up to 98 with the default 32 partitions. The renewals of a graph now share the
threads of one pool, which end after `ids.renew-keep-alive-time`, a minute by default, without renewals;
`ids.renew-pool-size` bounds the threads, and unset, which is the default, it allows as many as the graph can have
pools, so that every pool can renew at once. A pool still renews one block at a time, also while a renewal it gave up
waiting for goes on, and where the ID authority can't be interrupted, as on BerkeleyJE, its close still waits for that
renewal.

Every instance acknowledges a change of existing schema elements once the transactions open when the change arrived have
closed, and it started a thread for every such acknowledgement, which checked them every 100 ms for up to a minute. The
acknowledgements of a graph now share one thread, and the new option `graph.management-tx-close-wait-time` sets how long
they wait for the transactions, still a minute by default. Closing the graph waits for an acknowledgement which is being
sent, as long as one write of the log may take, and drops those still waiting for transactions, as the other instances
stop waiting for an instance which has closed; one for an eviction of the graph from the `JanusGraphManager` still
removes it there.

Transaction recovery repaired transactions on the JVM's common pool, holding one of its threads for as long as the
storage and index writes of a repair took, and unless `shutdown()` was called, its cleaning thread kept running after
the graph had closed and kept the JVM from exiting. Repairs now run on threads of the recovery's own,
`tx.recovery.repair-pool-size` of them, by default as many as the common pool has, which end after
`tx.recovery.repair-keep-alive-time` without a repair. `shutdown()` waits up to `storage.write-time` for the repairs it
has handed over, and recovery stops when its graph closes. A transaction which a stopped recovery gives up on while it
still reads the log, as one which isn't recurring does, is now logged and counted as not repaired, where it was
repaired.

The OLAP jobs of `FulgoraGraphComputer` ran on threads of the common pool for as long as they took, or each on a thread
of its own where the common pool has a single thread. They now run on threads of their graph's own, which end when it
closes or after `computer.job-keep-alive-time` without a job: `computer.job-pool-size` of them, by default as many as
the common pool has, or again a thread per job where it has a single one. As each graph has its own, several graphs of
one JVM can run that many jobs each, where they shared the common pool. A graph reports itself closed from the moment
its close begins, so a job which starts from the queue while it closes fails at once and a repair which starts then is
counted as not repaired, where both could start on a graph which still reported itself open and race the close of its
backend. The Hadoop input format for Cassandra computed the splits of the token ranges one range after the other on a
single thread, as its executor of up to 128 threads had no core threads and an unbounded queue; it now uses up to
`cassandra.input.split.threads` threads, 128 by default.

### Version 1.1.0 (Release Date: November 7, 2024)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>1.1.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:1.1.0"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.11.10, 4.0.6
* Apache HBase 2.6.0
* Oracle BerkeleyJE 7.5.11
* ScyllaDB 6.2.0
* Elasticsearch 6.0.1, 6.6.0, 7.17.8, 8.15.3
* Apache Lucene 8.11.1
* Apache Solr 8.11.1
* Apache TinkerPop 3.7.3
* Java 8, 11

**Installed versions in the Pre-Packaged Distribution:**

* Cassandra 4.0.6
* Elasticsearch 7.14.0

#### Changes

For more information on features and bug fixes in 1.1.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/27?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/1.1.0)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v1.1.0)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v1.1.0/janusgraph-1.1.0.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v1.1.0/janusgraph-full-1.1.0.zip)

#### Upgrade Instructions

##### Inlining vertex properties into a Composite Index

Inlining vertex properties into a Composite Index structure can offer significant performance and efficiency benefits.
See [documentation](./schema/index-management/index-performance.md#inlining-vertex-properties-into-a-composite-index) on how to inline vertex properties into a composite index.

!!! warning
    Important Notes on Compatibility. 
    1. Backward Incompatibility: 
       Once a JanusGraph instance adopts this new schema feature, it cannot be rolled back to a prior version of JanusGraph.
       The changes in the schema structure are not compatible with earlier versions of the system.
    2. Migration Considerations: 
       It is critical that users carefully plan their migration to this new version, as there is no automated or manual rollback process
       to revert to an older version of JanusGraph once this feature is used.

##### BerkeleyJE ability to overwrite arbitrary settings applied at `EnvironmentConfig` creation

The new namespace `storage.berkeleyje.ext` now allows to set custom configurations which were not directly exposed by 
JanusGraph.
The full list of possible setting is available inside the Java class `com.sleepycat.je.EnvironmentConfig`.
All configurations values should be specified as `String` and be formated the same as specified in the official sleepycat
[documentation](https://docs.oracle.com/cd/E17277_02/html/java/com/sleepycat/je/EnvironmentConfig.html).
Example: `storage.berkeleyje.ext.je.lock.timeout=5000 ms`

##### JSON schema initializer

For simplicity JSON schema initialization options has been added into JanusGraph.
See [documentation](./schema/schema-init-strategies.md) to learn more about JSON schema initialization process.

##### Batched Queries Enhancement: Introduction of `JanusGraphNoOpBarrierVertexOnlyStep`

In previous versions, when a query that could benefit from batch-query optimization (multi-query) was executed without
a user-defined barrier step, JanusGraph would inject a `NoOpBarrierStep` by default. This approach allowed batching
for edges and properties, which do not gain advantages from multi-query optimization.

Starting with JanusGraph 1.1.0, this behavior has been improved. The system now injects a
`JanusGraphNoOpBarrierVertexOnlyStep` instead of the standard `NoOpBarrierStep` when no barrier steps are detected.
This change ensures that batching is applied exclusively to vertices, which do benefit from batch queries,
while excluding edges and properties from the batching process.

If a user explicitly defines a `.barrier()` step in the query, the system will continue to use the `NoOpBarrierStep` as expected.

##### Batch Query Optimizations Now Support Traversals Containing the `drop()` Step

Starting with JanusGraph 1.1.0, batch optimizations for vertex removal have been introduced in the `drop()` step and
are enabled by default. Previously, any batch optimization would be skipped for queries containing at least one
`drop()` step. However, with this update, such queries are now eligible for batch query optimization (multi-query).

Please note that the `LazyBarrierStrategy` (a TinkerPop strategy) is disabled for any query that includes at least one `drop()` step.

To disable the `drop()` step optimization and maintain the previous behavior, users can set the following configuration:
```
query.batch.drop-step-mode=none
```

##### Lazy Loading for Relations

The new transaction configuration option is added `lazyLoadRelations()` which sets lazy-load for all properties and edges 
of the vertex. If enabled, then ids and values are deserialized upon demand.  
When enabled, it can lead to a performance improvement on large-scale read operations, if only certain types of relations are being read from the vertex.  
See performance comparison in [GitHub PR #4343](https://github.com/JanusGraph/janusgraph/pull/4343/#issuecomment-2079839853).

##### Text predicates support extended for remote connections

The following text predicates can now be used with remote connections:

* textNotContains
* textNotContainsFuzzy
* textNotContainsPrefix
* textNotContainsRegex
* textContainsPhrase
* textNotContainsPhrase
* textNotFuzzy
* textNotPrefix
* textNotRegex

##### Vertex mutation optimizations

The following improvements are made for adding new vertex or updating vertex properties:

* Improved operations to detect vertex changes during transaction-commit from O(N) to O(1);
* Optimizing properties search by key for newly-created vertex;
* Optimizing previous property/edge search during vertex update;

For more information see [GitHub PR #4292](https://github.com/JanusGraph/janusgraph/pull/4292)

### Version 1.0.1 (Release Date: November 6, 2024)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>1.0.1</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:1.0.1"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.11.10, 4.0.6
* Apache HBase 2.5.8
* Oracle BerkeleyJE 7.5.11
* ScyllaDB 5.1.4
* Elasticsearch 6.0.1, 6.6.0, 7.17.8, 8.15.3
* Apache Lucene 8.11.1
* Apache Solr 8.11.1
* Apache TinkerPop 3.7.3
* Java 8, 11

**Installed versions in the Pre-Packaged Distribution:**

* Cassandra 4.0.6
* Elasticsearch 7.14.0

#### Changes

For more information on features and bug fixes in 1.0.1, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/28?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/1.0.1)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v1.0.1)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v1.0.1/janusgraph-1.0.1.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v1.0.1/janusgraph-full-1.0.1.zip)

### Version 1.0.0 (Release Date: October 21, 2023)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>1.0.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:1.0.0"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.11.10, 4.0.6
* Apache HBase 2.5.0
* Oracle BerkeleyJE 7.5.11
* ScyllaDB 5.1.4
* Elasticsearch 6.0.1, 6.6.0, 7.17.8, 8.10.4
* Apache Lucene 8.11.1
* Apache Solr 8.11.1
* Apache TinkerPop 3.7.0
* Java 8, 11

!!! note
    Google Bigtable was removed from this list because there is no automatic testing in place specifically for that
    backend.
    Since the adapter for Bigtable is however just using the HBase adapter, it is also covered by the tests for HBase.

    We invite anyone who is interested in the Bigtable storage adapter to help with this by contributing so that the
    tests for HBase are also automatically executed for Bigtable.
    More information can be found in this GitHub issue:
    [janusgraph/janusgraph#415](https://github.com/JanusGraph/janusgraph/issues/415).

**Installed versions in the Pre-Packaged Distribution:**

* Cassandra 4.0.6
* Elasticsearch 7.14.0

#### Changes

For more information on features and bug fixes in 1.0.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/21?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/1.0.0)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v1.0.0)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v1.0.0/janusgraph-1.0.0.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v1.0.0/janusgraph-full-1.0.0.zip)

#### Upgrade Instructions

##### Upgrade TinkerPop from 3.5.x to 3.7.0 (breaking)

Some packages under `gremlin-driver` are moved to `gremlin-util` module. This means you need to change
some classnames of serializers, e.g. from `org.apache.tinkerpop.gremlin.driver.ser.*` to `org.apache.tinkerpop.gremlin.util.ser.*`.
See [this](https://tinkerpop.apache.org/docs/current/upgrade/#_creation_of_new_gremlin_util_module) for more detail.

GraphSON serializers are renamed, e.g. from `org.apache.tinkerpop.gremlin.driver.ser.GraphSONMessageSerializerV3d0` to `org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV3`.
See [this](https://tinkerpop.apache.org/docs/current/upgrade/#_serializer_renaming) for more detail.

##### String vertex ID support (breaking change)

Users now can use custom string vertex ids. See [Custom Vertex ID](advanced-topics/custom-vertex-id.md) documentation. Prior
to this change, JanusGraph automatically casts IDs of string type to long type if possible. Now this
auto conversion is disabled. If you have a vertex with ID 1234, `g.V("1234")` would no longer help you
find the vertex - you would have to do `g.V(1234)` now.

This feature brings about a breaking change to GraphBinary serializer. As such, users who use [GraphBinary](https://tinkerpop.apache.org/docs/3.7.0/dev/io/#graphbinary)
serialization format must update JanusGraph server and all clients at once, since the change is backward
incompatible.

!!! warning
    Even if you don't enable string vertex id feature, you are still impacted as long as you
    use GraphBinary serializer.

##### Upgrade of log4j to version 2

This change requires a new log4j configuration. You can find an example configuration in `conf/log4j2-server.xml`. As a result of the changed configuration format,
we clean up all configurations. This could lead to unexpected new log lines. Please open an issue, if you see any unwanted log line.

!!! note
    Log4j is only used for standalone server deployments and JanusGraph testing.

##### Removal of cassandra-all dependency

JanusGraph had a dependency on cassandra-all only for some Hadoop-related classes. We moved these few classes into
a new module cassandra-hadoop-util to reduce the dependencies of JanusGraph. If you are running embedded JanusGraph with
Cassandra, you have to exclude the `cassandra-hadoop-util` from `janusgraph-cql`.

##### Drop support for HBase 1

We are dropping support for HBase 1.

##### Drop support for Solr 7

We are dropping support for Solr 7.

##### Drop support for Gryo MessageSerializer

Support for Gryo MessageSerializer [has been dropped in TinkerPop 3.6.0](https://tinkerpop.apache.org/docs/3.6.1/upgrade/#_removed_gryo_messageserializers)
and we therefore also no longer support it in JanusGraph.
GraphBinary is now used as the default MessageSerializer.

##### Remove support for old serialization format of JanusGraph predicates

We are dropping support for old serialization format of JanusGraph predicates. The old predicates serialization format is only used by client older than 0.6.
The change only affects GraphSON.

##### Allow removal of configuration keys

Users can now remove configuration keys in the ConfiguredGraphFactory's configuration:

```groovy
ConfiguredGraphFactory.removeConfiguration("<graph_name>", Collections.singleton("<config_key>"))
```

Or the global configuration:
```groovy
mgmt = graph.openManagement()
mgmt.remove("<config_key>")
mgmt.commit()
```

Note that the above commands should be used with care. They cannot be used to drop an external index backend if it has mixed indexes for instance.

##### New index management

The index management has received an overhaul which enables proper index removal.
The schema action `REMOVE_INDEX` is no longer available and has been replaced by `DISCARD_INDEX`. See
[Index Lifecycle](schema/index-management/index-lifecycle.md) documentation for more details.

##### `totals` for direct index queries now applies provided offset and limit

Direct index queries which search count for totals (`vertexTotals`, `edgeTotals`, `propertyTotals` and direct execution of 
`IndexProvider.totals`) now apply provided `limit` and `offset`. Previously provided `limit` and `offset` were ignored.    
For example, previously the following query would return `500` if there were `500` indexed elements: 

```groovy
gremlin> graph.indexQuery("textIndex", "v.\"text\":fooBar").limit(10).vertexTotals()
```

Now the above query will return `10` elements because we limited the result to `10` elements only.
Same applies to `offset`. Previously the following query would return `500` if there were `500` indexed elements:

```groovy
gremlin> graph.indexQuery("textIndex", "v.\"text\":fooBar").offset(10).vertexTotals()
```

Now the above query will return `490` as a result because we skip count of the first `10` elements.    
`offset` provided with `limit` will apply `offset` first and `limit` last.  
For example, the above query will return `10` elements now if there were `500` indexed elements:

```groovy
gremlin> graph.indexQuery("textIndex", "v.\"text\":fooBar").limit(10).offset(10).vertexTotals()
```

The new logic is applied similarly to Direct Index Queries `vertexTotals()`, `edgeTotals()`, `propertyTotals()` as well 
as internal JanusGraph method `IndexProvider.totals`.

##### Add support for Java 11

JanusGraph now officially supports Java 11 in addition to Java 8. We encourage everyone to update to Java 11.

!!! note
    The pre-packaged distribution now requires Java 11.

##### Batch Processing enabled by default. Configuration changes.

`query.batch` is now a configuration namespace. Thus, previous `query.batch` configuration is replaced by `query.batch.enabled`.
`query.limit-batch-size` configuration option is changed to `query.batch.limited`.

`query.batch-property-prefetch` was replaced by a better configurable option. In case previous behaviour is desired then
use `query.batch.has-step-mode = none` as replacement for `query.batch-property-prefetch = false` or use
`query.batch.has-step-mode = all_properties` as replacement for `query.batch-property-prefetch = true`.

`query.fast-property` has no influence on `values`, `properties`, `valueMap`, `propertyMap`, `elementMap` anymore when 
`query.batch.enabled` is `true`. By default, those steps are configured to fetch only required properties 
(with separate query per property), but the behaviour can be changed with the configuration `query.batch.properties-mode`. 
In case previous behavior is desired, use `query.batch.properties-mode = required_properties_only` for `query.fast-property = false` 
or use `query.batch.properties-mode = all_properties` for `query.fast-property = true`. 

`label` step now uses pre-fetching strategy by default. Use `query.batch.label-step-mode = none` to disable pre-fetching 
optimization for `label` step.

[Batch processing](https://docs.janusgraph.org/operations/batch-processing/) allows JanusGraph to fetch a batch of
vertices from the storage backend together instead of requesting each vertex individually which leads to a high number
of backend queries.
This was however disabled by default in JanusGraph because these batches could become much larger than what was needed
for the traversal and therefore have a negative performance impact for some traversals.
That is why an improved batch processing mode was added in JanusGraph 0.6.0 that limits the size of these batches
retrieved from the storage backend, called
[_Limited Batch Processing_](https://docs.janusgraph.org/operations/batch-processing/#limited-batch-processing).
This mode therefore solves the problem of having potentially unlimited batch sizes.
That is why we now enable this mode by default as most users should benefit from this limited batch processing.

If you want to continue using JanusGraph without batch processing, then you have to manually disable it by setting
`query.batch.enabled` to `false`.

The size of the batches can be limited by using `barrier()` steps if limited batch processing is used (`query.batch.limited` set to `true`). 
A special strategy exists which already inserts `barrier()` steps by default for some steps, the `LazyBarrierStrategy`. 
A new configuration option `query.batch.limited-size` exists to configure default barrier step size for batch processing 
for batch cases when `LazyBarrierStrategy` not applied `.barrier` step and no user-provided barrier step exists for 
batchable query part. Notice, that `query.batch.limited-size` is only used when `query.batch.limited` is `true` (default in this version).  

##### Batch registration for nested batch compatible steps is changed for `repeat` step

Previously any batch compatible steps like `out`, `in`, `values`, etc. would receive vertices for batch registration 
from all `repeat` parent steps, but only for their starts in case of multi-nested repeat steps 
(skipping their subsequent iterations registration). 
With JanusGraph 1.0.0 batches registration for the subsequent iterations of multi-nested repeat steps are used as well.  

```groovy
g.V(startVertexId).emit().
    repeat(__.repeat(__.in("connects")).emit()).
    until(__.loops().is(P.gt(2)))
```
In the example above multi-nested `repeat` case would not register vertices returned from the inner `emit()` step
for the next outer iteration which would result in sequential calls of `in("connects")` for next outer iteration. The behaviour is
now changed to register these vertices for the next child `repeat` step start.

The behaviour can be controlled by `query.batch.repeat-step-mode` configuration option.  
In case the old behaviour is preferable then `query.batch.repeat-step-mode` should be set to `starts_only_of_all_repeat_parents`.

However, in cases when transaction cache is small and repeat step traverses more than one level 
deep, it could result for some vertices to be re-fetched again which would mean a waste of operation when it isn't necessary. 
In such situations `closest_repeat_parent` mode might be more preferable than `all_repeat_parents`.  
With `closest_repeat_parent` mode vertices for batch registration will be received from the start of the closest 
`repeat` step as well as the end of the closest `repeat` step (for the next iteration). Any other parent `repeat` steps 
will be ignored.

##### ConfiguredGraphFactory now creates separate indices per graph in Elasticsearch

If the ConfiguredGraphFactory is used together with Elasticsearch as the index backend, then the same Elasticsearch
index is used for all graphs (if the same index names were used across different graphs).
Now it is possible to let JanusGraph create the index names dynamically by using the `graph.graphname` if no
`index.[X].index-name` is provided in the template configuration. This is exactly like it was already the case for the
CQL keyspace name for example.

Users who don't want to use this feature can simply continue providing the index name via `index.[X].index-name` in the
template configuration.

##### Mixed index aggregation optimization

A new optimization has been added to compute aggregations (min, max, sum and avg) using mixed index engine (if the aggregation function follows an indexed query).
If the index backend is Elasticsearch, a `double` value is used to hold the result. As a result, aggregations on long numbers greater than 2^53 are approximate.
In this case, if the accurate result is essential, the optimization can be disabled by removing the strategy `JanusGraphMixedIndexAggStrategy`: `g.traversal().withoutStrategies(JanusGraphMixedIndexAggStrategy.class)`.

##### Add support for ElasticSearch 8

JanusGraph now supports ElasticSearch 8.   
Notice, `Mapping.PREFIX_TREE` mapping is no longer available for Geoshape mappings using new ElasticSearch 8 indices.  
`Mapping.PREFIX_TREE` is still supported in ElasticSearch 6, ElasticSearch 7, Solr, Lucene.     
For ElasticSearch the new Geoshape mapping was added `Mapping.BKD`.  
It's recommended to use `Mapping.BKD` mapping due to better performance characteristics over `Mapping.PREFIX_TREE`.   
The downside of `Mapping.BKD` is that it doesn't support Circle shapes. Thus, JanusGraph provides BKD Circle processors
to convert Circle into other shapes for indexing but use Circle at the storage level. More information about
Circle processors available under configuration namespace `index.[X].bkd-circle-processor`.    
ElasticSearch 8 doesn't allow creating new indexes with `Mapping.PREFIX_TREE` mapping, but the existing indices
using `Mapping.PREFIX_TREE` will work in ElasticSearch 8 after migration. See
[ElasticSearch 8 migration guide](https://www.elastic.co/guide/en/elasticsearch/reference/current/migrating-8.0.html#geo-shape-strategy).

##### Add support for ScyllaDB driver

A new module `janusgraph-scylla` provides ability to run JanusGraph with ScyllaDB Driver which is an optimized
fork version of DataStax Java Driver for ScyllaDB storage backend.   
For ScyllaDB storage backend you can use either `janusgraph-scylla` or `janusgraph-cql` (which is a general CQL storage
driver implementation). That said, it's recommended to use `janusgraph-scylla` for ScyllaDB due to the provided internal
optimizations (more about ScyllaDB driver optimizations can be found [here](https://docs.scylladb.com/stable/using-scylla/drivers/cql-drivers/scylla-java-driver.html)).

Notice that `janusgraph-cql` and `janusgraph-scylla` are mutually exclusive. Use only one module at a time and never
provide both dependencies in the same classpath. See [ScyllaDB Storage Backend documentation](storage-backend/scylladb.md) for more
information about how to make `scylla` `storage.backend` options available.

##### CQL ExecutorService purpose change

Previously CQL ExecutorService was used to control parallelism of both CQL IO operations and results deserialization. 
Starting from JanusGraph 1.0.0 CQL ExecutorService is now used for CQL results deserialization only. All CQL IO operations 
are now using internal async approach.  
The default pool size is now set to have a value of `number of cores multiplied by 2`. This ExecutorService is now 
mandatory and cannot be disabled. The default ExecutorService core pool size is not recommended to be changed as 
the default value is considered to be optimal unless users want to artificially limit parallelism of CQL results deserialization 
jobs.

##### A new multi-query method added into `KeyColumnValueStore` (affects storage adapters implementations only)

A new method `Map<SliceQuery, Map<StaticBuffer, EntryList>> getMultiSlices(MultiKeysQueryGroups<StaticBuffer, SliceQuery> multiKeysQueryGroups, StoreTransaction txh)` 
is added into `KeyColumnValueStore` which is now preferred for multi-queries (batch queries) with multiple slice queries.  
In case a multi-query executes more than one Slice query per multi-query execution then those Slice queries will be 
grouped per same key sets and the new `getMultiSlices` query will be executed with groups of different `SliceQuery` for the same sets of keys.  

Notice, if the storage doesn't have multiQuery feature enabled - the method won't be used. Hence, it's not necessary to implement it.  

In case storage backend has multiQuery feature enabled, then it is highly recommended to overwrite the default (non-optimized) implementation 
and optimize this method execution to execute all the slice queries for all the requested keys in the shortest time possible 
(for example, by using asynchronous programming, slice queries grouping, multi-threaded execution, or any other technique which 
is efficient for the respective storage adapter).  

##### Added possibility to group multiple slice queries together via CQL storage backend

Starting from JanusGraph 1.0.0 CQL storage implementation now groups queries which fetch properties with `Cardinality.SINGLE` together
into the same CQL query. The behaviour can be disabled by setting configuration `storage.cql.grouping.slice-allowed = false`. 

CQL storage implementation has also ability to group queries of different partition keys together if they belong to the same 
token range or same replicas set (grouping strategy is available via `storage.cql.grouping.keys-class` configuration option). 
This behaviour is disabled by default, but can be enabled via `storage.cql.grouping.keys-allowed = true`. 
Please note that enabling the key grouping feature can increase the return size of related queries. 
This is due to each row in a CQL query, which encompasses grouped keys, needing to return its specific key. 
Moreover, it could potentially lead to less balanced load on the storage cluster. However, it reduces the amount of CQL 
queries sent which may positively influence throughput in some cases as well as pricing point of some Serverless deployments. 
We recommend to benchmark each use-case before enabling keys grouping (`storage.cql.grouping.keys-allowed`).

Notice, keys grouping (`storage.cql.grouping.keys-allowed`) can be used only with storage backends which support `PER PARTITION LIMIT`. 
As such, this feature can't be used with Amazon Keyspaces because it doesn't support `PER PARTITION LIMIT`.

Different storage backends may also have restriction set on maximum keys which can be provided via `IN` operator (which is needed for grouping). 
It is required to ensure that `storage.cql.grouping.keys-limit` or `storage.cql.grouping.slice-limit` is less than or equal to the 
restriction provided via the storage backend.
On ScyllaDB it's possible to configure this restriction using [max-partition-key-restrictions-per-query](https://enterprise.docs.scylladb.com/branch-2022.2/faq.html#how-can-i-change-the-maximum-number-of-in-restrictions) 
configuration option (default to `100`).
On AstraDB side it is needed to be asked on AstraDB side to be changed via `partition_keys_in_select_failure_threshold` and `in_select_cartesian_product_failure_threshold` threshold 
configurations (https://docs.datastax.com/en/astra-serverless/docs/plan/planning.html#_cassandra_yaml) which are set to `20` and `25` by default.

See additional properties to control grouping configurations under the namespace `storage.cql.grouping`.

##### Removal of deprecated classes/methods/functionalities

###### Methods

* JanusGraphIndexQuery.vertices replaced by JanusGraphIndexQuery.vertexStream
* JanusGraphIndexQuery.edges replaced by JanusGraphIndexQuery.edgeStream
* JanusGraphIndexQuery.properties replaced by JanusGraphIndexQuery.propertyStream
* IndexQueryBuilder.vertices replaced by IndexQueryBuilder.vertexStream
* IndexQueryBuilder.edges replaced by IndexQueryBuilder.edgeStream
* IndexQueryBuilder.properties replaced by IndexQueryBuilder.propertyStream
* IndexTransaction.query replaced by IndexTransaction.queryStream

###### Classes/Interfaces

* EdgeLabelDefinition class
* PropertyKeyDefinition class
* RelationTypeDefinition class
* SchemaContainer class
* SchemaElementDefinition class
* SchemaProvider interface
* VertexLabelDefinition class
* JanusGraphId class
* AllEdgesIterable class
* AllEdgesIterator class
* ConcurrentLRUCache class
* PriorityQueue class
* RemovableRelationIterable class
* RemovableRelationIterator class
* ImmutableConfiguration class

### Version 0.6.4 (Release Date: October 14, 2023)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.6.4</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.6.4"
```
///


**Tested Compatibility:**

* Apache Cassandra 3.0.14, 3.11.10
* Apache HBase 1.6.0, 2.2.7
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.14.0
* Apache Lucene 8.9.0
* Apache Solr 7.7.2, 8.11.0
* Apache TinkerPop 3.5.7
* Java 1.8

#### Changes

For more information on features and bug fixes in 0.6.4, see the GitHub milestone:

- <https://github.com/JanusGraph/janusgraph/milestone/26?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/0.6.4)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v0.6.4)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.4/janusgraph-0.6.4.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.4/janusgraph-full-0.6.4.zip)

#### Upgrade Instructions

##### Default logging library changed to Reload4j

The default logging library used in the pre-packaged distribution has been changed in version 0.6.3 by accident from
Log4j to Logback.
While this change meant that some security issues of Log4j were avoided, it was also a breaking change that was not
intended.
This resulted in only warnings being logged by default and also that a Log4j config file was ignored.
To fix this breaking change, we change the default logging library in this release to [Reload4j](https://reload4j.qos.ch/)
which is completely compatible with Log4j, but fixes the security issues of Log4j.
This means that Log4j config files will continue to work with this version.

Note that this only applies to JanusGraph 0.6.
JanusGraph 1.0.0 uses Log4j2 by default.

### Version 0.6.3 (Release Date: February 18, 2023)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.6.3</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.6.3"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.0.14, 3.11.10
* Apache HBase 1.6.0, 2.2.7
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.14.0
* Apache Lucene 8.9.0
* Apache Solr 7.7.2, 8.11.0
* Apache TinkerPop 3.5.5
* Java 1.8

!!! note
    Google Bigtable was removed from this list because there is no automatic testing in place specifically for that
    backend.
    Since the adapter for Bigtable is however just using the HBase adapter, it is also covered by the tests for HBase.
    
    We invite anyone who is interested in the Bigtable storage adapter to help with this by contributing so that the
    tests for HBase are also automatically executed for Bigtable.
    More information can be found in this GitHub issue:
    [janusgraph/janusgraph#415](https://github.com/JanusGraph/janusgraph/issues/415).

#### Changes

For more information on features and bug fixes in 0.6.3, see the GitHub milestone:

- <https://github.com/JanusGraph/janusgraph/milestone/24?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/0.6.3)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v0.6.3)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.3/janusgraph-0.6.3.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.3/janusgraph-full-0.6.3.zip)

### Version 0.6.2 (Release Date: May 31, 2022)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.6.2</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.6.2"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.0.14, 3.11.10
* Apache HBase 1.6.0, 2.2.7
* Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0, 1.14.0
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.14.0
* Apache Lucene 8.9.0
* Apache Solr 7.7.2, 8.9.0
* Apache TinkerPop 3.5.3
* Java 1.8

#### Changes

For more information on features and bug fixes in 0.6.2, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/23?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/0.6.2)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v0.6.2)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.2/janusgraph-0.6.2.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.2/janusgraph-full-0.6.2.zip)

### Version 0.6.1 (Release Date: January 18, 2022)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.6.1</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.6.1"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.0.14, 3.11.10
* Apache HBase 1.6.0, 2.2.7
* Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0, 1.14.0
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.14.0
* Apache Lucene 8.9.0
* Apache Solr 7.7.2, 8.9.0
* Apache TinkerPop 3.5.1
* Java 1.8

#### Changes

For more information on features and bug fixes in 0.6.1, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/22?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/0.6.1)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v0.6.1)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.1/janusgraph-0.6.1.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.1/janusgraph-full-0.6.1.zip)

#### Upgrade Instructions

##### GraphManager changed to JanusGraphManager

A `GraphManager` is used to instantiate graph instances. JanusGraph Server has used the
`DefaultGraphManager` from TinkerPop for this by default if no other `GraphManager` was specified
in the JanusGraph Server YAML config file.
The behavior of this `DefaultGraphManager` was changed in TinkerPop 3.5.0 which is included in
JanusGraph 0.6.0 in how it parses config values, making it impossible to provide comma separated
values, e.g., to specify multiple hostnames for the storage backend. The `JanusGraphManager` does
not have this limitation which is why it is now configured as the `GraphManager` in the
JanusGraph Server config files:

```yaml
[...]
channelizer: org.apache.tinkerpop.gremlin.server.channel.WebSocketChannelizer
graphManager: org.janusgraph.graphdb.management.JanusGraphManager
graphs: {
  graph: conf/janusgraph-berkeleyje-es.properties
}
[...]
```

If you however want to continue using the `DefaultGraphManager`, then you can simply remove the
setting again or change it to the TinkerPop `GraphManager` that has been the default before:
`org.apache.tinkerpop.gremlin.server.util.DefaultGraphManager`.

### Version 0.6.0 (Release Date: September 3, 2021)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.6.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.6.0"
```
///

**Tested Compatibility:**

* Apache Cassandra 3.0.14, 3.11.10
* Apache HBase 1.6.0, 2.2.7
* Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0, 1.14.0
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.14.0
* Apache Lucene 8.9.0
* Apache Solr 7.7.2, 8.9.0
* Apache TinkerPop 3.5.3
* Java 1.8

#### Changes

For more information on features and bug fixes in 0.6.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/17?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/0.6.0)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v0.6.0)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.0/janusgraph-0.6.0.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v0.6.0/janusgraph-full-0.6.0.zip)

#### Upgrade Instructions

##### Experimental support for Amazon Keyspaces

[Amazon Keyspaces](https://aws.amazon.com/keyspaces/) is a serverless managed Apache Cassandra-compatible
database service provided by Amazon. See [Deploying on Amazon Keyspaces](https://docs.janusgraph.org/storage-backend/cassandra/#deploying-on-amazon-keyspaces-experimental)
for more details.

##### Breaking change for Configuration objects

Prior to JanusGraph 0.6.0, `Configuration` objects were from the Apache `commons-configuration` library.
To comply with the [TinkerPop change](http://tinkerpop.apache.org/docs/3.5.0/upgrade/#_versions_and_dependencies),
JanusGraph now uses the `commons-configuration2` library. A typical usage of configuration object is to
create configuration using `ConfigurationGraphFactory`. Now you would need to use the new configuration2 library.
Please refer to the
[commons-configuration 2.0 migration guide](https://commons.apache.org/proper/commons-configuration/userguide/upgradeto2_0.html)
for details. Note that this very likely does not affect gremlin console usage, since the new library
is auto-imported, and the basic APIs remain the same. For java code usage, you need to import
configuration2 library rather than the old configuration library.

##### Breaking change for gremlin server configs

`scriptEvaluationTimeout` is renamed to `evaluationTimeout`. You can refer to `conf/gremlin-server/gremlin-server.yaml`
for example.

##### Breaking change for gremlin EventStrategy usage

If you are using [EventStrategy](https://tinkerpop.apache.org/javadocs/current/full/org/apache/tinkerpop/gremlin/process/traversal/strategy/decoration/EventStrategy.html),
please note that now you need to register it every time you start a new transaction.
An example is available at [ThreadLocalTxLeakTest::eventListenersCanBeReusedAcrossTx](https://github.com/JanusGraph/janusgraph/blob/master/janusgraph-test/src/test/java/org/janusgraph/core/ThreadLocalTxLeakTest.java)
See more background of this breaking change in this
[pull request](https://github.com/JanusGraph/janusgraph/pull/2472).

##### Disable smart-limit by default and change HARD_MAX_LIMIT

Prior to 0.6.0, `smart-limit` is enabled by default. It tries to guess a small limit
for each graph centric query (e.g. `g.V().has("prop", "value")`) internally, and if more
results are required by user, it queries backend again with a larger limit, and repeats
until either results are exhausted or user stops the query. However, this is not the
same as paging mechanism. All interim results will be fetched again in next round, making
the whole query costly. Even worse, if your data backend does not return results in a consistent order,
then some entries might be missing in the final results. Until JanusGraph can fully utilize
the paging capacity provided by backends (e.g. Elasticsearch scroll), this option is
recommended to be turned off. The exception is when you have a large number of results
but you only need a few of them, then enabling `smart-limit` can reduce latency and memory
usage. An example would be:

```
Iterator<Vertex> iter = graph.traversal().V().has("prop", "value");
while (iter.hasNext()) {
    Vertex v = iter.next();
    if (canStop()) break;
}
```

Prior to 0.6.0, even if `smart-limit` is disabled, JanusGraph adds a `HARD_MAX_LIMIT` that
is equivalent to 100,000 to avoid fetching too many results at a time. This limit is now
configurable, and by default, it's Integer.MAX_VALUE which can be interpreted as no limit.

##### Add experimental support for Java 11

We started to work on support for Java 11. We would like to get feedback,
if everything is working as expected after upgrading to Java 11.

##### Removal of LoggingSchemaMaker

The `schema.default=logging` option is not valid anymore. Use `schema.default=default`
and `schema.logging=true` options together to make application behaviour unaltered,
if you are using `LoggingSchemaMaker`.

##### Replacing the server startup script is replaced

The `gremlin-server.sh` is placed by `janusgraph-server.sh`. The 
`janusgraph-server.sh` brings some new functionality such as easy 
configuration of Java options using the `jvm.options` file.

The `jvm.options` file contains some default configurations for JVM based 
on Cassandra's JVM configurations, Elasticsearch and the old gremlin-server.sh.

##### Serialization of JanusGraph predicates has changed

The serialization of JanusGraph predicates has changed in this version for both 
GraphSON and Gryo. The newest version of the JanusGraph Driver requires a JanusGraph 
Server version of 0.6.0 and above. The server includes a fallback for clients with an 
older driver to make the upgrade to version 0.6.0 easier. This means that the server 
can be upgraded first without having to update all clients at the same time. The 
fallback will however be removed in a future version of JanusGraph so clients should 
also be upgraded.

##### GraphBinary is now supported

[GraphBinary](http://tinkerpop.apache.org/docs/current/dev/io/#graphbinary) is a 
new binary serialization format from TinkerPop that supersedes Gryo and it will 
eventually also replace GraphSON. GraphBinary is language independent and has a 
low serialization overhead which results in an improved performance.

If you want to use GraphBinary, you have to add following to the `gremlin-server.yaml` 
after the keyword `serializers`. This will add the support on the server site. 

```yaml
    - { className: org.apache.tinkerpop.gremlin.driver.ser.GraphBinaryMessageSerializerV1, 
        config: { ioRegistries: [org.janusgraph.graphdb.tinkerpop.JanusGraphIoRegistry] }}
    - { className: org.apache.tinkerpop.gremlin.driver.ser.GraphBinaryMessageSerializerV1, 
        config: { serializeResultToString: true }}
```
!!! note 
    The java driver is the only driver that currently supports GraphBinary, 
    see [Connecting to JanusGraph using Java](basics/connecting/java.md).

!!! note
    Version 1.0.0 moves everything under `org.apache.tinkerpop.gremlin.driver.ser` package to
    `org.apache.tinkerpop.gremlin.util.ser` package.

!!! note
    Version 1.0.0 adds a breaking change to GraphBinary for Geoshape serialization,
    see [the 1.0.0 changelog for more information](#breaking-change-for-geoshape-graphbinary-serialization).

##### New index selection algorithm
In version 0.6.0, the index selection algorithm has changed. If the number of possible
indexes for a query is small enough, the new algorithm will perform an exhaustive search
to minimize the number of indexes which need to be queried. The default limit is set to 10.
In order to maintain the old selection algorithm regardless of the available indexes, set
the key `query.index-select-threshold` to `0`.
For more information, see [Configuration Reference](configs/configuration-reference.md#query)
    
##### Removal of Cassandra Thrift support

Thrift will be completely removed in Cassandra 4.
All deprecated Cassandra Thrift backends were removed in JanusGraph 0.6.0.
We already added support for CQL in JanusGraph 0.2.0 and we have been 
encouraging users to switch from Thrift to CQL since version 0.2.1.

This means that the following backends were removed: 
`cassandrathrift`, `cassandra`, `astyanax`, and `embeddedcassandra`.
Users who still use one of these Thrift backends should migrate to CQL.
[Our migration guide](operations/migrating-thrift.md) explains the 
necessary steps for this. The option to run Cassandra embedded 
in the same JVM as JanusGraph is however no longer supported with CQL.

!!! note 
    The source code for the Thrift backends will be moved into a 
    [dedicated repository](https://github.com/JanusGraph/janusgraph-cassandra).
    While we do not support them any more, users can still use them 
    if they for some reason cannot migrate to CQL.

##### Drop support for Cassandra 2

With the release of Cassandra 4, the support of Cassandra 2 will be dropped. 
Therefore, you should upgrade to Cassandra 3 or higher.

!!! note
    Cassandra 3 and higher doesn't support compact storage. If you have activated 
    or never changed the value of `storage.cql.storage-compact=true`, during the 
    upgrade process you have to ensure your data is correctly migrated.

##### Introduction of a JanusGraph Server startup class as a replacement for Gremlin Server startup

The `gremlin-server.sh` and the `janusgraph.sh` are configured to use the new JanusGraph startup class. 
This new class introduces a default set of TinkerPop Serializers if no serializers are configured in 
the `gremlin-server.yaml`. Furthermore, JanusGraph will log the version of JanusGraph and TinkerPop 
after a shiny new JanusGraph header.

!!! note
    If you have a custom script to startup JanusGraph, you propably would like to replace the Gremlin Server 
    class with JanusGraph Server class: 
    
    `org.apache.tinkerpop.gremlin.server.GremlinServer` => `org.janusgraph.graphdb.server.JanusGraphServer`

##### Drop support for Ganglia metrics

We are dropping Ganglia as we are using dropwizard for metrics. Dropwizard did drop Ganglia in the newest major version.

##### DataStax cassandra driver upgrade from 3.9.0 to 4.13.0

All DataStax cassandra driver metrics are now disabled by default. To enable DataStax driver metrics you need to provide 
a list of Session level metrics and / or Node level metrics you want to enable. To provide a list of enabled metrics, 
you can use the next configuration options: `storage.cql.metrics.session-enabled` and `storage.cql.metrics.node-enabled`. 
Notice, DataStax metrics are enabled only when basic metrics are enabled (i.e. `metrics.enabled = true`).
See configuration references `storage.cql.metrics` for additional DataStax metrics configuration.

An example configuration which enables some CQL Session level and Node level metrics reporting by JMX:
```properties
metrics.enabled=true
metrics.jmx.enabled=true
metrics.jmx.domain=com.datastax.oss.driver
metrics.jmx.agentid=agent
storage.cql.metrics.session-enabled=bytes-sent,bytes-received,connected-nodes,cql-requests,throttling.delay
storage.cql.metrics.node-enabled=pool.open-connections,pool.available-streams,bytes-sent,cql-messages
```

See `advanced.metrics.session.enabled` and `advanced.metrics.node.enabled` sections in 
[DataStax Metrics Configuration](https://docs.datastax.com/en/developer/java-driver/4.13/manual/core/configuration/reference/) 
for a complete list of available Session level and Node level metrics.

Due to driver upgrade the next cql configuration options have been removed:

* `local-core-connections-per-host`
* `remote-core-connections-per-host`
* `local-max-requests-per-connection`
* `remote-max-requests-per-connection`
* `cluster-name`

`storage.connection-timeout` is now used to control initial connection timeout to CQL storage and not request timeouts. 
Please, use `storage.cql.request-timeout` to configure request timeouts instead.

New cql configuration options should be used for upgrade:

* `max-requests-per-connection`
* `session-name`

`storage.cql.local-datacenter` is mandatory now and defaults to `datacenter1`.

See more new cql configuration options in configuration references under `storage.cql` section.

##### Automatic configurations of dynamic graph binding

If the JanusGraphManager is configured, dynamic graph binding will be setup automatically, 
see [Dynamic Graphs](operations/dynamic-graphs.md).

!!! note 
    Breaking changes in the config of the `gremlin-server.yaml`.

Following, classes are removed and have to be replaced by tinkerpop equivalent:

| removed class | replacement class|
| --- | --- |
| `org.janusgraph.channelizers.JanusGraphWebSocketChannelizer` | `org.apache.tinkerpop.gremlin.server.channel.WebSocketChannelizer` |
| `org.janusgraph.channelizers.JanusGraphHttpChannelizer` | `org.apache.tinkerpop.gremlin.server.channel.HttpChannelizer` |
| `org.janusgraph.channelizers.JanusGraphNioChannelizer` | `org.apache.tinkerpop.gremlin.server.channel.NioChannelizer` |
| `org.janusgraph.channelizers.JanusGraphWsAndHttpChannelizer` | `org.apache.tinkerpop.gremlin.server.channel.WsAndHttpChannelizer` |

##### Breaking change Lucene and Solr fuzzy predicates

The text predicates `text.textFuzzy` and `text.textContainsFuzzy` have been updated in both the Lucene and Solr indexing
backends to align with JanusGraph and Elastic. These predicates now inspect the query length to determine the Levenshtein
distance, where previously they used the backend's default max distance of 2:

- 0 for strings of one or two characters (exact match)
- 1 for strings of three, four or five characters
- 2 for strings of more than five characters

**Change Matrix:**

| text | query | previous result | new result |
| --- | --- | --- | --- |
| ah | ah | true | true |
| ah | ai | true | **false** |
| hop | hop | true | true |
| hop | hap | true | true |
| hop | hoop | true | true |
| hop | hooop | true | **false** |
| surprises | surprises | true | true |
| surprises | surprizes | true | true |
| surprises | surpprises | true | true |
| surprises | surpprisess | false | false |

### Version 0.5.3 (Release Date: December 24, 2020)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.5.3</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.5.3"
```
///

**Tested Compatibility:**

* Apache Cassandra 2.2.10, 3.0.14, 3.11.0
* Apache HBase 1.2.6, 1.3.1, 1.4.10, 2.1.5
* Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0, 1.14.0
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.6.2
* Apache Lucene 7.0.0
* Apache Solr 7.0.0
* Apache TinkerPop 3.4.6
* Java 1.8

#### Changes

For more information on features and bug fixes in 0.5.3, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/20?closed=1>

#### Assets

* [JavaDoc](https://javadoc.io/doc/org.janusgraph/janusgraph-core/0.5.3)
* [GitHub Release](https://github.com/JanusGraph/janusgraph/releases/tag/v0.5.3)
* [JanusGraph zip](https://github.com/JanusGraph/janusgraph/releases/download/v0.5.3/janusgraph-0.5.3.zip)
* [JanusGraph zip with embedded Cassandra and ElasticSearch](https://github.com/JanusGraph/janusgraph/releases/download/v0.5.3/janusgraph-full-0.5.3.zip)

### Version 0.5.2 (Release Date: May 3, 2020)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.5.2</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.5.2"
```
///

**Tested Compatibility:**

* Apache Cassandra 2.2.10, 3.0.14, 3.11.0
* Apache HBase 1.2.6, 1.3.1, 1.4.10, 2.1.5
* Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0, 1.14.0
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.6.2
* Apache Lucene 7.0.0
* Apache Solr 7.0.0
* Apache TinkerPop 3.4.6
* Java 1.8

For more information on features and bug fixes in 0.5.2, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/19?closed=1>

#### Upgrade Instructions

##### ElasticSearch index store names cache now enabled for any amount of indexes per store

In JanusGraph version `0.5.0` and `0.5.1` all ElasticSearch index store names are cached for efficient index store name 
retrieval and the cache is disabled if there are more than `50000` indexes available per index store. 
From JanusGraph version `0.5.2` index store names cache isn't limited to `50000` but instead can be disabled by using 
a new added parameter `enable_index_names_cache`. It is still recommended to disable index store names cache if more 
than `50000` indexes are used per index store.

### Version 0.5.1 (Release Date: March 25, 2020)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.5.1</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.5.1"
```
///

**Tested Compatibility:**

* Apache Cassandra 2.2.10, 3.0.14, 3.11.0
* Apache HBase 1.2.6, 1.3.1, 1.4.10, 2.1.5
* Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0, 1.14.0
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.6.1
* Apache Lucene 7.0.0
* Apache Solr 7.0.0
* Apache TinkerPop 3.4.6
* Java 1.8

For more information on features and bug fixes in 0.5.1, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/18?closed=1>

#### Upgrade Instructions

##### Two Distributed package is splitted into two version

The default version of the distribution package does no longer contain the `janusgraph.sh`. 
This includes a packaged version of cassandra and elasticsearch. If you want to have `janusgraph.sh`, 
you have to download distribution with the suffix `-full`.

##### Gremlin Server distributed with the release uses inmemory storage backend and no search backend by default

Gremlin Server is by default configured for the inmemory storage backend and no search backend when started with 
`bin/gremlin-server.sh`.  
You can provide configuration for another storage backend and/or search backend by providing a path to the appropriate 
configuration as a second parameter (`./bin/gremlin-server.sh ./conf/gremlin-server/[...].yaml`).

### Version 0.5.0 (Release Date: March 10, 2020)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.5.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.5.0"
```
///

**Tested Compatibility:**

* Apache Cassandra 2.2.10, 3.0.14, 3.11.0
* Apache HBase 1.2.6, 1.3.1, 1.4.10, 2.1.5
* Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0
* Oracle BerkeleyJE 7.5.11
* Elasticsearch 6.0.1, 6.6.0, 7.6.1
* Apache Lucene 7.0.0
* Apache Solr 7.0.0
* Apache TinkerPop 3.4.6
* Java 1.8

For more information on features and bug fixes in 0.5.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/13?closed=1>

#### Upgrade Instructions

##### Distributed package is renamed

The distribution has no longer the suffix `-hadoop2`.

##### Reorder dependency of Hadoop

Hadoop is now a dependency of supported backends. Therefore, `MapReduceIndexJobs` is now split up into different classes:

| Old Function | New Function |
| ------------ | ------------ |
|`MapReduceIndexJobs.cassandraRepair`|`CassandraMapReduceIndexJobsUtils.repair`| 
|`MapReduceIndexJobs.cassandraRemove`|`CassandraMapReduceIndexJobsUtils.remove`|
|`MapReduceIndexJobs.cqlRepair`|`CqlMapReduceIndexJobsUtils.repair`| 
|`MapReduceIndexJobs.cqlRemove`|`CqlMapReduceIndexJobsUtils.remove`| 
|`MapReduceIndexJobs.hbaseRepair`|`HBaseMapReduceIndexJobsUtils.repair`| 
|`MapReduceIndexJobs.hbaseRemove`|`HBaseMapReduceIndexJobsUtils.remove`| 

!!! note
    Now, you can easily support for any backend.

!!! warning
    `Cassandra3InputFormat` is replaced by `CqlInputFormat`

##### ElasticSearch: Upgrade from 6.6.0 to 7.6.1 and drop support for 5.x version
The ElasticSearch version has been changed to 7.6.1 which removes support for `max-retry-timeout` option. 
That is why this option no longer available in JanusGraph.
Users should be aware that by default JanusGraph setups maximum open scroll contexts to maximum value of `2147483647` with the parameter `setup-max-open-scroll-contexts` for ElasticSearch 7.y. 
This option can be disabled and updated manually in ElasticSearch
but you should be aware that ElasticSearch starting from version 7 has a default limit of 500 opened contexts 
which most likely be reached by the normal usage of JanusGraph with ElasticSearch.
By default deprecated mappings are disabled in ElasticSearch version 7. 
If you are upgrading your ElasticSearch index backend to version 7 from lower versions, 
it is recommended to reindex your JanusGraph indices to not use mappings. 
If you are unable to reindex your indices you may setup parameter `use-mapping-for-es7` to `true` 
which will tell JanusGraph to use mapping types for ElasticSearch version 7.
Due to the drop of support for 5.x version, deprecated multi-type indices are no more supported. 
Parameter `use-deprecated-multitype-index` is no more supported by JanusGraph.

##### BerkeleyDB

BerkeleyDB storage configured with [SHARED_CACHE](https://docs.oracle.com/cd/E17277_02/html/java/com/sleepycat/je/EnvironmentConfig.html#SHARED_CACHE) for better memory usage.

##### Default logging location has changed

If you are using `janusgraph.sh` to start your instance, the default logging has been changed from `log` to `logs`

##### In-Memory backend moved into dedicated module

The built-in in-memory backend has been moved into a dedicated module.
Users who use it for instance in tests, have to explicitly declare it as a dependency:

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-inmemory</artifactId>
    <scope>test</scope>
    <version>0.5.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
implementation 'org.janusgraph:janusgraph-inmemory:0.5.0'
```
///

### Version 0.4.1 (Release Date: January 14, 2020)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.4.1</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.4.1"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 1.2.6, 1.3.1, 1.4.10, 2.1.5
-   Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0
-   Oracle BerkeleyJE 7.5.11
-   Elasticsearch 5.6.14, 6.0.1, 6.6.0
-   Apache Lucene 7.0.0
-   Apache Solr 7.0.0
-   Apache TinkerPop 3.4.4
-   Java 1.8

For more information on features and bug fixes in 0.4.1, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/15?closed=1>

#### Upgrade Instructions

##### TinkerPop: Upgrade from 3.4.1 to 3.4.4

Adding multiple values in the same query to a new vertex property without explicitly defined type 
(i.e. using `Automatic Schema Maker` to create a property type) requires explicit usage of `VertexProperty.Cardinality` 
for each call (only for the first query which defines a property) if the `VertexProperty.Cardinality` is different than 
`VertexProperty.Cardinality.single`.

### Version 0.4.0 (Release Date: July 1, 2019)
Legacy documentation: <https://old-docs.janusgraph.org/0.4.0/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.4.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.4.0"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 1.2.6, 1.3.1, 1.4.10, 2.1.5
-   Google Bigtable 1.3.0, 1.4.0, 1.5.0, 1.6.0, 1.7.0, 1.8.0, 1.9.0, 1.10.0, 1.11.0
-   Oracle BerkeleyJE 7.5.11
-   Elasticsearch 5.6.14, 6.0.1, 6.6.0
-   Apache Lucene 7.0.0
-   Apache Solr 7.0.0
-   Apache TinkerPop 3.4.1
-   Java 1.8

For more information on features and bug fixes in 0.4.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/8?closed=1>

#### Upgrade Instructions

##### HBase: Upgrade from 1.2 to 2.1
The version of HBase that is included in the distribution of JanusGraph was upgraded from 1.2.6 to 2.1.5.
HBase 2.x client is not fully backward compatible with HBase 1.x server. Users who operate their own HBase version 1.x cluster may need to upgrade their cluster to version 2.x.
Optionally users may build their own distribution of JanusGraph which includes HBase 1.x from source with the maven flags -Dhbase.profile -Phbase1.

##### Cassandra: Upgrade from 2.1 to 2.2
The version of Cassandra that is included in the distribution of JanusGraph was upgraded from 2.1.20 to 2.2.13.
Refer to [the upgrade documentation of Cassandra](https://github.com/apache/cassandra/blob/174cf761f7897443080b8a840b649b7eab17ae25/NEWS.txt#L787)
for detailed instructions to perform this upgrade.
Users who operate their own Cassandra cluster instead of using Cassandra distributed together with JanusGraph are not affected by this upgrade.
This also does not change the different versions of Cassandra that are supported by JanusGraph (see <<version-compat>> for a detailed list of the supported versions).

##### BerkeleyDB : Upgrade from 7.4 to 7.5
The BerkeleyDB version has been updated, and it contains changes to the file format stored on disk 
(see [the BerkeleyDB changelog for reference](https://docs.oracle.com/cd/E17277_02/html/changelog.html)).
This file format change is forward compatible with previous versions of BerkeleyDB, so existing graph data stored with JanusGraph can be read in.
However, once the data has been read in with the newer version of BerkeleyDB, those files can no longer be read by the older version.
Users are encouraged to backup the BerkeleyDB storage directory before attempting to use it with the JanusGraph release.

##### Solr: Compatible Lucene version changed from 5.0.0 to 7.0.0 in distributed config
The JanusGraph distribution contains a `solrconfig.xml` file that can be used to configure Solr.
The value `luceneMatchVersion` in this config that tells Solr to behave according to that Lucene version was changed from 5.0.0 to 7.0.0 as that is the default version currently used by JanusGraph.
Users should generally set this value to the version of their Solr installation.
If the config distributed by JanusGraph is used for an existing Solr installation that used a lower version before (like 5.0.0 from a previous versions of this file), it is highly recommended that a re-indexing is performed.

### Version 0.3.3 (Release Date: January 11, 2020)

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.3.3</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.3.3"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.20, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 1.2.6, 1.3.1, 1.4.4
-   Google Bigtable 1.0.0, 1.1.2, 1.2.0, 1.3.0, 1.4.0
-   Oracle BerkeleyJE 7.4.5
-   Elasticsearch 1.7.6, 2.4.6, 5.6.5, 6.0.1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.3.3
-   Java 1.8

For more information on features and bug fixes in 0.3.3, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/14?closed=1>

### Version 0.3.2 (Release Date: June 16, 2019)
Legacy documentation: <https://old-docs.janusgraph.org/0.3.2/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.3.2</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.3.2"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.20, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 1.2.6, 1.3.1, 1.4.4
-   Google Bigtable 1.0.0, 1.1.2, 1.2.0, 1.3.0, 1.4.0
-   Oracle BerkeleyJE 7.4.5
-   Elasticsearch 1.7.6, 2.4.6, 5.6.5, 6.0.1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.3.3
-   Java 1.8

For more information on features and bug fixes in 0.3.2, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/10?closed=1>

### Version 0.3.1 (Release Date: October 2, 2018)
Legacy documentation: <https://old-docs.janusgraph.org/0.3.1/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.3.1</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.3.1"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.20, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 1.2.6, 1.3.1, 1.4.4
-   Google Bigtable 1.0.0, 1.1.2, 1.2.0, 1.3.0, 1.4.0
-   Oracle BerkeleyJE 7.4.5
-   Elasticsearch 1.7.6, 2.4.6, 5.6.5, 6.0.1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.3.3
-   Java 1.8

For more information on features and bug fixes in 0.3.1, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/7?closed=1>

### Version 0.3.0 (Release Date: July 31, 2018)
Legacy documentation: <https://old-docs.janusgraph.org/0.3.0/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.3.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.3.0"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.20, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 1.2.6, 1.3.1, 1.4.4
-   Google Bigtable 1.0.0, 1.1.2, 1.2.0, 1.3.0, 1.4.0
-   Oracle BerkeleyJE 7.4.5
-   Elasticsearch 1.7.6, 2.4.6, 5.6.5, 6.0.1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.3.3
-   Java 1.8

For more information on features and bug fixes in 0.3.0, see the GitHub milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/4?closed=1>


#### Upgrade Instructions

!!! important
    You should back-up your data prior to attempting an upgrade! Also please note that once an upgrade has been completed you will no longer be able to connect to your graph with client versions prior to 0.3.0.

JanusGraph 0.3.0 implements [Schema Constraints](./schema/index.md#schema-constraints) which made it necessary to also introduce the concept of a schema version. There is a check to prevent client connections that either expect a different schema version or have no concept of a schema version. To perform an upgrade, the configuration option `graph.allow-upgrade=true` must be set on each graph you wish to upgrade. The graph must be opened with a 0.3.0 or greater version of JanusGraph since older versions have no concept of `graph.storage-version` and will not allow for it to be set.

Example excerpt from `janusgraph.properties` file
```properties
# JanusGraph configuration sample: Cassandra over a socket
#
# This file connects to a Cassandra daemon running on localhost via
# Thrift.  Cassandra must already be started before starting JanusGraph
# with this file.

# This option should be removed as soon as the upgrade is complete. Otherwise if this file
# is used in the future to connect to a different graph it could cause an unintended upgrade.
graph.allow-upgrade=true

gremlin.graph=org.janusgraph.core.JanusGraphFactory

# The primary persistence provider used by JanusGraph.  This is required.
# It should be set one of JanusGraph's built-in shorthand names for its
# standard storage backends (shorthands: berkeleyje, cassandrathrift,
# cassandra, astyanax, embeddedcassandra, cql, hbase, inmemory) or to the
# full package and classname of a custom/third-party StoreManager
# implementation.
#
# Default:    (no default value)
# Data Type:  String
# Mutability: LOCAL
storage.backend=cassandrathrift

# The hostname or comma-separated list of hostnames of storage backend
# servers.  This is only applicable to some storage backends, such as
# cassandra and hbase.
#
# Default:    127.0.0.1
# Data Type:  class java.lang.String[]
# Mutability: LOCAL
storage.hostname=127.0.0.1
```

If `graph.allow-upgrade` is set to true on a graph `graph.storage-version` and `graph.janusgraph-version` will automatically be upgraded to match the version level of the server, or local client, that is opening the graph.
You can verify the upgrade was successful by opening the management API and validating the values of `graph.storage-version` and `graph.janusgraph-version`.

Once the storage version has been set you should remove `graph.allow-upgrade=true` from your properties file and reopen your graph to ensure that the upgrade was successful. 

### Version 0.2.3 (Release Date: May 21, 2019)
Legacy documentation: <https://old-docs.janusgraph.org/0.2.3/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.2.3</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.2.3"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.20, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 0.98.24-hadoop2, 1.2.6, 1.3.1
-   Google Bigtable 1.0.0
-   Oracle BerkeleyJE 7.3.7
-   Elasticsearch 1.7.6, 2.4.6, 5.6.5, 6.0.1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.2.9
-   Java 1.8

For more information on features and bug fixes in 0.2.3, see the GitHub
milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/9?closed=1>

### Version 0.2.2 (Release Date: October 9, 2018)
Legacy documentation: <https://old-docs.janusgraph.org/0.2.2/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.2.2</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.2.2"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.20, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 0.98.24-hadoop2, 1.2.6, 1.3.1
-   Google Bigtable 1.0.0
-   Oracle BerkeleyJE 7.3.7
-   Elasticsearch 1.7.6, 2.4.6, 5.6.5, 6.0.1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.2.9
-   Java 1.8

For more information on features and bug fixes in 0.2.2, see the GitHub
milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/6?closed=1>

### Version 0.2.1 (Release Date: July 9, 2018)
Legacy documentation: <https://old-docs.janusgraph.org/0.2.1/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.2.1</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.2.1"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.20, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 0.98.24-hadoop2, 1.2.6, 1.3.1
-   Google Bigtable 1.0.0
-   Oracle BerkeleyJE 7.3.7
-   Elasticsearch 1.7.6, 2.4.6, 5.6.5, 6.0.1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.2.9
-   Java 1.8

For more information on features and bug fixes in 0.2.1, see the GitHub
milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/5?closed=1>

#### Upgrade Instructions
##### HBase TTL

In JanusGraph 0.2.0, time-to-live (TTL) support was added for HBase
storage backend. In order to utilize the TTL capability on HBase, the
graph timestamps need to be MILLI. If the `graph.timestamps` property is
not explicitly set to MILLI, the default is MICRO in JanusGraph 0.2.0,
which does not work for HBase TTL. Since the `graph.timestamps` property
is FIXED, a new graph needs to be created to make any change of the
`graph.timestamps` property effective.

### Version 0.2.0 (Release Date: October 11, 2017)
Legacy documentation: <https://old-docs.janusgraph.org/0.2.0/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.2.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.2.0"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.18, 2.2.10, 3.0.14, 3.11.0
-   Apache HBase 0.98.24-hadoop2, 1.2.6, 1.3.1
-   Google Bigtable 1.0.0-pre3
-   Oracle BerkeleyJE 7.3.7
-   Elasticsearch 1.7.6, 2.4.6, 5.6.2, 6.0.0-rc1
-   Apache Lucene 7.0.0
-   Apache Solr 5.5.4, 6.6.1, 7.0.0
-   Apache TinkerPop 3.2.6
-   Java 1.8

For more information on features and bug fixes in 0.2.0, see the GitHub
milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/2?closed=1>

#### Upgrade Instructions

##### Elasticsearch

JanusGraph 0.1.z is compatible with Elasticsearch 1.5.z. There were
several configuration options available, including transport client,
node client, and legacy configuration track. JanusGraph 0.2.0 is
compatible with Elasticsearch versions from 1.y through 6.y, however it
offers only a single configuration option using the REST client.

##### Transport client

The `TRANSPORT_CLIENT` interface has been replaced with `REST_CLIENT`.
When migrating an existing graph to JanusGraph 0.2.0, the `interface`
property must be set when connecting to the graph:
```properties
index.search.backend=elasticsearch
index.search.elasticsearch.interface=REST_CLIENT
index.search.hostname=127.0.0.1
```

After connecting to the graph, the property update can be made permanent
by making the change with `JanusGraphManagement`:
```groovy
mgmt = graph.openManagement()
mgmt.set("index.search.elasticsearch.interface", "REST_CLIENT")
mgmt.commit()
```

##### Node client

A node client with JanusGraph can be configured in a few ways. If the
node client was configured as a client-only or non-data node, follow the
steps from the [transport client](#_transport_client) section to connect
to the existing cluster using the `REST_CLIENT` instead. If the node
client was a data node (local-mode), then convert it into a standalone
Elasticsearch node, running in a separate JVM from your application
process. This can be done by using the node’s configuration from the
JanusGraph configuration to start a standalone Elasticsearch 1.5.z node.
For example, we start with these JanusGraph 0.1.z properties:

    index.search.backend=elasticsearch
    index.search.elasticsearch.interface=NODE
    index.search.conf-file=es-client.yml
    index.search.elasticsearch.ext.node.name=alice

where the configuration file `es-client.yml` has properties:

    node.data: true
    path.data: /var/lib/elasticsearch/data
    path.work: /var/lib/elasticsearch/work
    path.logs: /var/log/elasticsearch

The properties found in the configuration file `es-client.yml` and the
`index.search.elasticsearch.ext.*` properties can be inserted into
`$ES_HOME/config/elasticsearch.yml` so that a standalone Elasticsearch
1.5.z node can be started with the same properties. Keep in mind that if
any `path` locations have relative paths, those values may need to be
updated appropriately. Once the standalone Elasticsearch node is
started, follow the directions in the [transport
client](#_transport_client) section to complete the migration to the
`REST_CLIENT` interface. Note that the `index.search.conf-file` and
`index.search.elasticsearch.ext.*` properties are not used by the
`REST_CLIENT` interface, so they can be removed from the configuration
properties.

##### Legacy configuration

The legacy configuration track was not recommended in JanusGraph 0.1.z
and is no longer supported in JanusGraph 0.2.0. Users should refer to
the previous sections and migrate to the `REST_CLIENT`.


### Version 0.1.1 (Release Date: May 11, 2017)
Documentation: <https://old-docs.janusgraph.org/0.1.1/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.1.1</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.1.1"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.9
-   Apache HBase 0.98.8-hadoop2, 1.0.3, 1.1.8, 1.2.4
-   Google Bigtable 0.9.5.1
-   Oracle BerkeleyJE 7.3.7
-   Elasticsearch 1.5.1
-   Apache Lucene 4.10.4
-   Apache Solr 5.2.1
-   Apache TinkerPop 3.2.3
-   Java 1.8

For more information on features and bug fixes in 0.1.1, see the GitHub
milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/3?closed=1>

### Version 0.1.0 (Release Date: April 11, 2017)
Documentation: <https://old-docs.janusgraph.org/0.1.0/index.html>

/// tab | Maven
```xml
<dependency>
    <groupId>org.janusgraph</groupId>
    <artifactId>janusgraph-core</artifactId>
    <version>0.1.0</version>
</dependency>
```
///

/// tab | Gradle
```groovy
compile "org.janusgraph:janusgraph-core:0.1.0"
```
///

**Tested Compatibility:**

-   Apache Cassandra 2.1.9
-   Apache HBase 0.98.8-hadoop2, 1.0.3, 1.1.8, 1.2.4
-   Google Bigtable 0.9.5.1
-   Oracle BerkeleyJE 7.3.7
-   Elasticsearch 1.5.1
-   Apache Lucene 4.10.4
-   Apache Solr 5.2.1
-   Apache TinkerPop 3.2.3
-   Java 1.8

**Features added since version Titan 1.0.0:**

-   TinkerPop 3.2.3 compatibility

    -   Includes update to Spark 1.6.1

-   Query optimizations: JanusGraphStep folds in HasId and HasContainers
    can be folded in even mid-traversal

-   Support Google Cloud Bigtable as a backend over the HBase interface

-   Compatibility with newer versions of backend and index stores

    -   HBase 1.2

    -   BerkeleyJE 7.3.7

-   Includes a number of bug fixes and optimizations

For more information on features and bug fixes in 0.1.0, see the GitHub
milestone:

-   <https://github.com/JanusGraph/janusgraph/milestone/1?closed=1>

#### Upgrade Instructions

JanusGraph is based on the latest commit to the `titan11` branch of
[Titan repo](https://github.com/thinkaurelius/titan).

JanusGraph has made the following changes to Titan, so you will need to
adjust your code and configuration accordingly:

1.  module names: `titan-*` are now `janusgraph-*`

2.  package names: `com.thinkaurelius.titan` are now `org.janusgraph`

3.  class names: `Titan*` are now `JanusGraph*` except in cases where
    this would duplicate a word, e.g., `TitanGraph` is simply
    `JanusGraph` rather than `JanusGraphGraph`

For more information on how to configure JanusGraph to read data which
had previously been written by Titan refer to [Migration from titan](operations/migrating-titan.md).
