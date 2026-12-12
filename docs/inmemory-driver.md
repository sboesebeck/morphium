# InMemory Driver

The InMemoryDriver provides a fully in-memory MongoDB-compatible database that runs embedded in your application. It's perfect for:

- **Unit Testing**: No MongoDB installation required
- **CI/CD Pipelines**: Fast, isolated test environments
- **Development**: Local development without Docker/MongoDB
- **Embedded Applications**: Ship with a built-in database
- **Microservices**: Lightweight in-process data storage

> **Note**: For running PoppyDB as a standalone MongoDB-compatible server, see [PoppyDB](./poppydb.md).

## Quick Start

Set the driver name to `InMemDriver`:
```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("testdb");
cfg.driverSettings().setDriverName("InMemDriver");

Morphium morphium = new Morphium(cfg);
```

Or use environment variable:
```bash
export MORPHIUM_DRIVER=inmem
mvn test
```

Or system property:
```bash
mvn test -Dmorphium.driver=inmem
```

## Supported Features (v6.0)

### Core Operations
- ✅ **CRUD Operations**: insert, find, update, delete, upsert
- ✅ **Queries**: $eq, $ne, $gt, $gte, $lt, $lte, $in, $nin, $exists, $regex
- ✅ **Logical Operators**: $and, $or, $not, $nor
- ✅ **Array Operators**: $elemMatch, $all, $size
- ✅ **Projections**: Field inclusion/exclusion, nested fields
- ✅ **Sorting & Pagination**: sort(), skip(), limit()

### Aggregation Pipeline
- ✅ **Basic Stages**: $match, $group, $sort, $limit, $skip, $project
- ✅ **Group Operators**: $sum, $avg, $min, $max, $first, $last, $push, $addToSet
- ✅ **MapReduce**: Full JavaScript-based MapReduce with GraalJS engine
- ✅ **Advanced Stages**: $lookup, $unwind, $facet, $graphLookup, $bucket, $mergeObjects

### JavaScript aggregation expressions

Use `$function` and `$accumulator` to test existing pipelines with trusted code and data.
[MongoDB deprecated both operators in 8.0](https://www.mongodb.com/docs/v8.0/reference/operator/aggregation/function/)
and logs a warning on use. Prefer native aggregation operators for new pipelines.

In-memory execution is **disabled by default**, including the list and zero-argument
overloads of `Expr.function`. Wrap the synchronous call that evaluates the pipeline in
`AggregationJavaScript.withEnabled`. Constructing or serializing expressions for a real
MongoDB server needs no opt-in. The server controls its own scripting settings.

```java
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.inmem.AggregationJavaScript;
import java.util.List;

var square = Expr.function("function(x) { return x * x; }", List.of(Expr.field("counter")));
aggregator.project("squared", square);
var rows = AggregationJavaScript.withEnabled(aggregator::aggregateMap);
```

The scope ends when the call returns or throws. It applies only to the current thread.
It does not enable async workers, PoppyDB connections, `$where` or MapReduce.
Keep unrelated work outside this scope.

* Supply a JavaScript function as a string or BSON Code without scope, with `lang` set to
  `"js"`. Arguments are evaluated as an array expression for each document. Strings,
  numbers, booleans, dates, nulls, lists and documents are passed as values. JavaScript numbers
  return as doubles. BSON-specific types and MongoDB shell helpers are outside this subset.
* Use `group.expr("result", Expr.accumulator(...))` in a `$group` or specify an
  `$accumulator` in bucket output. Each group and output field has its own state.
  `initArgs` defaults to an empty array and resolves fields against the group key document
  (empty for a scalar key). Use constant initializers for `$bucketAuto`. Each call to
  `accumulate` receives the state followed by `accumulateArgs`. Optional `finalize` runs
  once per result. The driver requires `merge` but never invokes it because there are no
  shards or disk spills. See [MongoDB's accumulator lifecycle](https://www.mongodb.com/docs/manual/reference/operator/aggregation/accumulator/).
* Each invocation uses a fresh GraalJS context with the
  [CONSTRAINED sandbox policy](https://www.graalvm.org/latest/security-guide/sandboxing/).
  Java host access, host class lookup and external I/O are disabled. The driver copies
  argument and result data and limits each call to 100,000 statements. A result can contain
  up to 100,000 values and 100 levels of nesting. The engine shares the
  JVM heap and provides no hard memory or wall-clock limit. **Never enable it for
  untrusted pipelines or data.** Script errors fail the operation.

To compare results and errors against a local mongod with server-side JavaScript enabled,
run the following command from the repository root. The test uses `$documents` (MongoDB
5.1+) and writes no collections. Without the URI the in-memory tests still run.

```sh
mvn -pl morphium-core -Dtest=AggregationJavaScriptTest \
  -Dmorphium.jsParityUri=mongodb://127.0.0.1:27017 test
```

### JavaScript aggregation expressions

Use `$function` and `$accumulator` to test existing pipelines with trusted code and data.
[MongoDB deprecated both operators in 8.0](https://www.mongodb.com/docs/v8.0/reference/operator/aggregation/function/)
and logs a warning on use. Prefer native aggregation operators for new pipelines.

In-memory execution is **disabled by default**, including the list and zero-argument
overloads of `Expr.function`. Wrap the synchronous call that evaluates the pipeline in
`AggregationJavaScript.withEnabled`. Constructing or serializing expressions for a real
MongoDB server needs no opt-in. The server controls its own scripting settings.

```java
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.inmem.AggregationJavaScript;
import java.util.List;

var square = Expr.function("function(x) { return x * x; }", List.of(Expr.field("counter")));
aggregator.project("squared", square);
var rows = AggregationJavaScript.withEnabled(aggregator::aggregateMap);
```

The scope ends when the call returns or throws. It applies only to the current thread.
It does not enable async workers, PoppyDB connections, `$where` or MapReduce.
Keep unrelated work outside this scope.

* Supply a JavaScript function as a string or BSON Code without scope, with `lang` set to
  `"js"`. Arguments are evaluated as an array expression for each document. Strings,
  numbers, booleans, dates, nulls, lists and documents are passed as values. JavaScript numbers
  return as doubles. `MorphiumId` and `ObjectId` values become immutable `ObjectId` objects with
  `str`, `toString()`, `valueOf()`, `equals()` and `getTimestamp()`, as in mongod's JavaScript.
  Scripts can also call `ObjectId()` or `ObjectId(hex)`. Returned ObjectIds come back as
  `MorphiumId`. Other BSON-specific types and MongoDB shell helpers are outside this subset.
* Use `group.expr("result", Expr.accumulator(...))` in a `$group` or specify an
  `$accumulator` in bucket output. Each group and output field has its own state.
  `initArgs` defaults to an empty array and resolves fields against the group key document
  (empty for a scalar key). Use constant initializers for `$bucketAuto`. Each call to
  `accumulate` receives the state followed by `accumulateArgs`. Optional `finalize` runs
  once per result. The driver requires `merge` but never invokes it because there are no
  shards or disk spills. See [MongoDB's accumulator lifecycle](https://www.mongodb.com/docs/manual/reference/operator/aggregation/accumulator/).
* Each invocation uses a fresh GraalJS context with the
  [CONSTRAINED sandbox policy](https://www.graalvm.org/latest/security-guide/sandboxing/).
  Java host access, host class lookup and external I/O are disabled. The driver copies
  argument and result data and limits each call to 100,000 statements. A result can contain
  up to 100,000 values and 100 levels of nesting. The engine shares the
  JVM heap and provides no hard memory or wall-clock limit. **Never enable it for
  untrusted pipelines or data.** Script errors fail the operation.

To compare results and errors against a local mongod with server-side JavaScript enabled,
run the following command from the repository root. The test uses `$documents` (MongoDB
5.1+) and writes no collections. Without the URI the in-memory tests still run.

```sh
mvn -pl morphium-core -Dtest=AggregationJavaScriptTest \
  -Dmorphium.jsParityUri=mongodb://127.0.0.1:27017 test
```

### Change Streams (v6.1+)
- ✅ **Event Types**: insert, update, delete, drop operations
- ✅ **Document Snapshots**: Immutable snapshots prevent dirty reads
- ✅ **Pipeline Filtering**: Filter events with aggregation pipelines
- ✅ **Full Document Support**: Access complete document in change events
- ✅ **Resume After**: Resume change streams from a token after reconnection (v6.2.2)
- ✅ **Drop-safe History**: Events from dropped collections are purged and cannot leak into resumed streams (v6.2.2)
- ✅ **Database-scoped Sharing**: Optional driver sharing for multiple Morphium instances (opt-in)
- ✅ **Database-level Watches**: Watch all collections in a database (v6.1.0)
- ✅ **PoppyDB Integration**: Full change stream support via wire protocol (v6.1.0)

### Messaging System (v6.1)
- ✅ **StandardMessaging**: Single-collection messaging with change streams
- ✅ **MultiCollectionMessaging**: Multi-collection messaging
- ✅ **Exclusive Messages**: Single-consumer message processing
- ✅ **Broadcast Messages**: Multi-consumer message distribution
- ✅ **Message Locking**: Proper lock collection support

### Indexes
- ✅ **Single Field Indexes**: Basic indexing support
- ⚠️ **Compound Indexes**: Limited support
- ✅ **Text Indexes**: Full text search support with MongoDB-compatible `$text` queries (v6.1)
- ❌ **Geospatial Indexes**: Limited geospatial support

### Transactions
- ✅ **Basic Transactions**: start, commit, abort (single-instance)
- ❌ **Multi-document ACID**: Limited to single instance
- ✅ **Replica Sets**: Real leader election, initial sync and automatic failover in `PoppyDB` (see [PoppyDB § Replica Set Behavior](poppydb.md#replica-set-behavior)); no replica set simulation within a single `InMemoryDriver` instance.

## V6.1 Improvements

Morphium 6.1 introduced the features that make PoppyDB a true **drop-in replacement** for MongoDB:

### Change Stream Enhancements
The v6.1 release significantly improved change stream reliability and feature parity:

**Deep Copy Snapshots**
```java
// Documents are deep-copied before change stream events are dispatched
// This prevents dirty reads where documents are modified before callbacks execute
morphium.watch(UncachedObject.class, evt -> {
    // evt.getFullDocument() contains an immutable snapshot
    // Safe to process without worrying about concurrent modifications
});
```

**Database-scoped Driver Sharing (Opt-in)**

By default, each Morphium instance gets its own separate InMemoryDriver. To enable sharing between instances with the same database name (crucial for messaging and cross-instance consistency), use `setInMemorySharedDatabases(true)`:

```java
// Enable driver sharing for multiple Morphium instances
MorphiumConfig cfg1 = new MorphiumConfig();
cfg1.connectionSettings().setDatabase("testdb");
cfg1.driverSettings().setDriverName("InMemDriver");
cfg1.driverSettings().setInMemorySharedDatabases(true);  // Enable sharing
Morphium m1 = new Morphium(cfg1);

MorphiumConfig cfg2 = new MorphiumConfig();
cfg2.connectionSettings().setDatabase("testdb");  // same database
cfg2.driverSettings().setDriverName("InMemDriver");
cfg2.driverSettings().setInMemorySharedDatabases(true);  // Enable sharing
Morphium m2 = new Morphium(cfg2);

// m1 and m2 share the same InMemoryDriver instance
// Change streams work correctly across both instances
// Driver is only closed when the last Morphium instance closes
```

**Without sharing (default behavior)**:
```java
// Each instance gets its own driver (default)
MorphiumConfig cfg1 = new MorphiumConfig();
cfg1.connectionSettings().setDatabase("testdb");
cfg1.driverSettings().setDriverName("InMemDriver");
// inMemorySharedDatabases is false by default

MorphiumConfig cfg2 = new MorphiumConfig();
cfg2.connectionSettings().setDatabase("testdb");
cfg2.driverSettings().setDriverName("InMemDriver");

try (Morphium m1 = new Morphium(cfg1);
     Morphium m2 = new Morphium(cfg2)) {
    // m1 and m2 have separate, isolated in-memory databases
    // Data written to m1 is NOT visible to m2
}
```

**Reference Counting (when sharing enabled)**
- Automatic reference counting prevents premature driver shutdown
- Each Morphium instance increments the ref count on creation
- Driver shuts down only when ref count reaches zero
- Solves issues with tests that create multiple Morphium instances

### Messaging Improvements

**No More Re-reads**
```java
// v5: messaging layer re-read documents from change stream events
// v6: uses evt.getFullDocument() directly - more efficient, no dirty reads
MorphiumMessaging msg = morphium.createMessaging();
msg.addListenerForTopic("events", (m, message) -> {
    // message is from the immutable snapshot, not a re-read
    return null;
});
```

**Better Multi-Instance Support**
```java
// Tests with multiple messaging instances now work correctly
Morphium m1 = new Morphium(cfg);
Morphium m2 = new Morphium(cfg);  // same database

MorphiumMessaging msg1 = m1.createMessaging();
MorphiumMessaging msg2 = m2.createMessaging();

// Both receive change stream events correctly
// Exclusive messages work as expected
// Broadcast messages delivered to all listeners
```

## MapReduce Support

The InMemory driver includes full MapReduce support using JavaScript (GraalJS engine).

### Basic MapReduce Example

```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.driverSettings().setDriverName("InMemDriver");
cfg.connectionSettings().setDatabase("testdb");

try (Morphium morphium = new Morphium(cfg)) {
    // Insert sample data
    for (int i = 0; i < 100; i++) {
        MyEntity entity = new MyEntity();
        entity.setCategory(i % 5);  // 5 categories
        entity.setValue(i);
        morphium.store(entity);
    }

    // Define map function (JavaScript)
    String mapFunction = """
        function() {
            emit(this.category, this.value);
        }
        """;

    // Define reduce function (JavaScript)
    String reduceFunction = """
        function(key, values) {
            return values.reduce((sum, val) => sum + val, 0);
        }
        """;

    // Execute MapReduce
    List<Map<String, Object>> results = morphium.mapReduce(
        MyEntity.class,
        mapFunction,
        reduceFunction
    );

    // Process results
    for (Map<String, Object> result : results) {
        System.out.println("Category: " + result.get("_id") +
                         ", Total: " + result.get("value"));
    }
}
```

### MapReduce with Query Filter

```java
// Only process documents matching a query
Map<String, Object> query = Doc.of("category", Doc.of("$gte", 2));

List<Map<String, Object>> results = morphium.mapReduce(
    MyEntity.class,
    mapFunction,
    reduceFunction,
    query
);
```

### MapReduce with Finalize

```java
String finalizeFunction = """
    function(key, reducedValue) {
        return {
            category: key,
            total: reducedValue,
            average: reducedValue / 20  // Assuming 20 docs per category
        };
    }
    """;

List<Map<String, Object>> results = morphium.mapReduceWithFinalize(
    MyEntity.class,
    mapFunction,
    reduceFunction,
    query,
    finalizeFunction
);
```

### Word Count Example

```java
// Classic MapReduce word count example
String mapFunction = """
    function() {
        var words = this.text.split(/\\s+/);
        words.forEach(function(word) {
            emit(word.toLowerCase(), 1);
        });
    }
    """;

String reduceFunction = """
    function(key, values) {
        return values.reduce((sum, val) => sum + val, 0);
    }
    """;

List<Map<String, Object>> wordCounts = morphium.mapReduce(
    Document.class,
    mapFunction,
    reduceFunction
);

// Results: [{_id: "hello", value: 5}, {_id: "world", value: 3}, ...]
```

### JavaScript Engine Details

- **Engine**: GraalJS (modern JavaScript engine)
- **Compatibility**: Supports ES6+ JavaScript features (arrow functions, destructuring, etc.)
- **Functions Available**:
  - `emit(key, value)` - Emit key-value pairs from map function
  - Standard JavaScript built-ins (Array methods, Math, Date, String, JSON, etc.)
  - ES6 features: `forEach`, `map`, `reduce`, `filter`, arrow functions, template literals

### Performance Considerations

MapReduce in InMemory driver is:
- ✅ **Fast**: All in-memory, no disk I/O
- ✅ **Single-threaded**: Simpler, predictable execution
- ⚠️ **Memory-bound**: Large datasets may consume significant RAM
- ⚠️ **No distribution**: Cannot scale across multiple nodes

For large-scale MapReduce, consider using real MongoDB with sharding.

## Text Search (v6.1)

The InMemory driver supports MongoDB-compatible full text search using the `$text` query operator.

### Creating a Text Index

```java
// Using annotations
@Entity
@Index(value = "title:text,content:text", options = "name:myTextIndex")
public class Article {
    @Id
    private MorphiumId id;
    private String title;
    private String content;
}

// Or programmatically
morphium.ensureIndicesFor(Article.class);
```

### Basic Text Search

```java
// MongoDB-compatible $text query syntax
Query<Article> query = morphium.createQueryFor(Article.class);
query.setRawQuery(Doc.of("$text", Doc.of("$search", "mongodb tutorial")));
List<Article> results = query.asList();
```

### Phrase Search

```java
// Search for exact phrase using quotes
Query<Article> query = morphium.createQueryFor(Article.class);
query.setRawQuery(Doc.of("$text", Doc.of("$search", "\"getting started\"")));
List<Article> results = query.asList();
```

### Excluding Terms (Negation)

```java
// Find articles about mongodb but NOT about sharding
Query<Article> query = morphium.createQueryFor(Article.class);
query.setRawQuery(Doc.of("$text", Doc.of("$search", "mongodb -sharding")));
List<Article> results = query.asList();
```

### Case-Sensitive Search

```java
// Case-sensitive search (default is case-insensitive)
Query<Article> query = morphium.createQueryFor(Article.class);
query.setRawQuery(Doc.of("$text", Doc.of(
    "$search", "MongoDB",
    "$caseSensitive", true
)));
List<Article> results = query.asList();
```

### Combining with Other Query Conditions

```java
// Text search with additional filters
Query<Article> query = morphium.createQueryFor(Article.class);
query.setRawQuery(Doc.of(
    "$text", Doc.of("$search", "tutorial"),
    "published", true,
    "category", "technology"
));
List<Article> results = query.asList();
```

### Supported Features

| Feature | Syntax | Example |
|---------|--------|---------|
| Word search | `word1 word2` | `"mongodb tutorial"` - matches docs with both words |
| Phrase search | `"phrase"` | `"\"getting started\""` - matches exact phrase |
| Negation | `-word` | `"mongodb -sharding"` - excludes docs with "sharding" |
| Case sensitivity | `$caseSensitive: true` | Case-sensitive matching |

### Not Yet Supported

- `$meta: "textScore"` for relevance scoring
- `$language` option for language-specific stemming
- `$diacriticSensitive` option

## Limitations

### Not Supported
- ❌ **Replica Sets**: No replica set simulation
- ❌ **Sharding**: No shard key or distributed queries
- ❌ **Advanced Geospatial**: Basic $near/$geoWithin only
- ❌ **GridFS**: No file storage support
- ❌ **Time Series Collections**: Not implemented
- ❌ **Authentication**: No user/role management
- ✅ **$lookup Joins**: Supported via aggregation pipeline
- ✅ **Full Text Search**: MongoDB-compatible `$text` queries supported (v6.1)

### Not suitable for on-disk format tests (#336)

A value that reaches a driver **unmapped** - a raw `LocalDate` handed to
`InsertMongoCommand`, a `$set` operand built by hand - is normalised on the wire path
and stored verbatim in memory. The wire drivers serialise every command through
`BsonEncoder`, so what lands on disk is whatever `decode(encode(v))` produces;
`InMemoryDriver` has no encoder in that path and keeps the Java object:

| written value | real mongod stores | `InMemoryDriver` stores |
|---|---|---|
| `LocalDate` / `LocalTime` | `Long` | `LocalDate` / `LocalTime` |
| `LocalDateTime` / `Instant` | sub-document | `LocalDateTime` / `Instant` |
| `Character` | `Integer` | `Character` |
| enum constant | `String` | enum object |
| `Short` / `Byte` | `Integer` | `Short` / `Byte` |
| `Float` | `Double` | `Float` |
| `int[]` | `List` | `int[]` |
| `Calendar` | `Date` | `GregorianCalendar` |
| `org.bson.types.ObjectId` | `MorphiumId` | `ObjectId` |

**This does not show up in query results.** The in-memory driver leaves the stored value
*and* the filter unnormalised, so equality still matches on both sides. A format test that
asserts on query outcomes therefore passes against `InMemoryDriver` for the wrong reason -
which is worse than failing, because nothing points at the gap. Only the raw persisted
shape reveals it.

So: pin on-disk shapes against a real MongoDB (or PoppyDB, which decodes off the wire and
is unaffected), not against `InMemoryDriver`. Everything written through the normal
Morphium API is unaffected - the ObjectMapper maps those values before they reach any
driver, and since #335 the update APIs (`set()`/`push()`/`addToSet()`) do too.

`InMemoryWireShapeParityTest` pins this; it is `@Disabled` until the normalisation lands
in 6.4.0.

### Performance Considerations
- **Memory Usage**: All data stored in memory
- **No Persistence**: Data lost when driver closes
- **Concurrency**: Uses ReadWriteLock for thread safety
- **Index Performance**: Limited compared to MongoDB's B-tree indexes

## Testing Strategies

### Unit Tests
```java
@Test
public void testWithInMemory() {
    MorphiumConfig cfg = new MorphiumConfig();
    cfg.driverSettings().setDriverName("InMemDriver");
    cfg.connectionSettings().setDatabase("unittest");

    try (Morphium morphium = new Morphium(cfg)) {
        // Test code here
        // No MongoDB required!
    }
}
```

### Shared Driver Tests
```java
@Test
public void testMultipleInstances() {
    String dbName = "shareddb";

    MorphiumConfig cfg1 = new MorphiumConfig();
    cfg1.driverSettings().setDriverName("InMemDriver");
    cfg1.driverSettings().setInMemorySharedDatabases(true);  // Enable sharing
    cfg1.connectionSettings().setDatabase(dbName);

    MorphiumConfig cfg2 = new MorphiumConfig();
    cfg2.driverSettings().setDriverName("InMemDriver");
    cfg2.driverSettings().setInMemorySharedDatabases(true);  // Enable sharing
    cfg2.connectionSettings().setDatabase(dbName);

    try (Morphium m1 = new Morphium(cfg1);
         Morphium m2 = new Morphium(cfg2)) {

        // Both share the same driver (sharing enabled)
        // Write with m1, read with m2
        MyEntity entity = new MyEntity("test");
        m1.store(entity);
        MyEntity found = m2.findById(MyEntity.class, entity.getId());

        // Works correctly!
    }
}
```

### Messaging Tests
```java
@Test
public void testMessaging() throws Exception {
    MorphiumConfig cfg = new MorphiumConfig();
    cfg.driverSettings().setDriverName("InMemDriver");
    cfg.connectionSettings().setDatabase("msgtest");

    try (Morphium morphium = new Morphium(cfg)) {
        MorphiumMessaging sender = morphium.createMessaging();
        MorphiumMessaging receiver = morphium.createMessaging();

        AtomicInteger count = new AtomicInteger(0);

        receiver.addListenerForTopic("test", (m, msg) -> {
            count.incrementAndGet();
            return null;
        });

        sender.start();
        receiver.start();

        sender.sendMessage(new Msg("test", "Hello", "World", 30000));

        Thread.sleep(500);
        assertEquals(1, count.get());
    }
}
```

## Monitoring

**Built-in Status Monitoring**: When using messaging with InMemory driver, all instances automatically respond to `morphium_status` queries. This provides JVM, messaging, and driver metrics without any setup.

```java
MorphiumMessaging sender = morphium.createMessaging();
sender.start();

// Query status from all instances
List<Msg> responses = sender.sendAndAwaitAnswers(
    new Msg(sender.getStatusInfoListenerName(), "status", "ALL"),
    5, 2000
);

// Check metrics
for (Msg r : responses) {
    Map<String, Object> stats = r.getMapValue();
    System.out.println("Heap: " + stats.get("jvm.heap.used"));
    System.out.println("Processing: " + stats.get("messaging.processing"));
}
```

See **[Messaging - Built-in Status Monitoring](./messaging.md#built-in-status-monitoring)** for complete documentation.

## Best Practices

1. **Use for Unit Tests Only**: Not intended for production
2. **Separate Database Names**: Different test classes should use different database names to avoid interference
3. **Clean Up**: Use try-with-resources to ensure proper cleanup
4. **Test Against Real MongoDB**: Always verify behavior against actual MongoDB before production
5. **Watch Memory Usage**: Large datasets can consume significant memory

## Troubleshooting

### Issue: Change streams not working
**Solution**: Ensure you're using v6.1+ with the deep copy snapshot fix

### Issue: Messages not received by all listeners
**Solution**: Use database-scoped sharing by ensuring all Morphium instances use the same database name

### Issue: NullPointerException in insert()
**Solution**: Upgrade to v6.1+ which includes index data structure initialization fix

### Issue: Driver shutdown too early
**Solution**: v6.1+ includes reference counting to prevent premature shutdown

## See Also

- [PoppyDB](./poppydb.md) - Standalone MongoDB-compatible server
- [Messaging](./messaging.md) - Messaging patterns with InMemory driver
- [Migration v5 to v6](./howtos/migration-v5-to-v6.md) - Upgrading to latest InMemory driver features
- [Configuration Reference](./configuration-reference.md) - Complete configuration options
