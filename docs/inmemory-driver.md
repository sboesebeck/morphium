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
- **Server-side JavaScript**: `$where` (mongod semantics, sandboxed), mapReduce and the Java-built `$function`
- ✅ **Array Operators**: $elemMatch, $all, $size
- ✅ **Projections**: Field inclusion/exclusion, nested fields
- ✅ **Sorting & Pagination**: sort(), skip(), limit()

### Aggregation Pipeline
- ✅ **Basic Stages**: $match, $group, $sort, $limit, $skip, $project
- ✅ **Group Operators**: $sum, $avg, $min, $max, $first, $last, $push, $addToSet
- ✅ **MapReduce**: Full JavaScript-based MapReduce with GraalJS engine
- ✅ **Advanced Stages**: $lookup, $unwind, $facet, $graphLookup, $bucket, $mergeObjects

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
- **Order**: the sequence of the events is the order of the writes, and events are delivered in that order (#607). A watch gets the events from its registration (or resume token) on

### Tailable Cursors
`Query.tail()` and a tailable `find` deliver the matching documents that exist and then every matching document that is inserted, in the order of the writes.
- Only inserts are delivered (an upsert that inserts is one). Updates, replaces and deletes are not.
- A capped collection evicts after the insert, as mongod does, and a change stream gets a `delete` event for every evicted document. An upsert does not evict, the next `insert` does.
- Documents that are inserted later are matched with the filter and collation of the query. The projection is applied to the first batch only.
- The first batch holds the whole result of the `find`, `batchSize` does not apply to it; `singleBatch` is refused as on mongod.
- A cursor holds at most 100000 unread documents (`InMemoryDriver.setTailCursorLimit`). With more it ends, and the `getMore` fails with code 136 (`CappedPositionLost`).
- A cursor ends with `killCursors`, `resetData`, a shutdown of the driver, or when the connection that opened it is released. A drop or rename does not end it: it goes on with a collection that is created again under the name.
- A `getMore` waits for documents for its `maxTimeMS`, within the read timeout of the caller; without one for the read timeout.
- In server mode (PoppyDB) the server owns the cursor; the driver runs its `find` and reports the later inserts to it (`openServerTail`), see [PoppyDB, Tailable Cursors](poppydb.md#tailable-cursors).

### Messaging System (v6.1)
- ✅ **StandardMessaging**: Single-collection messaging with change streams
- ✅ **MultiCollectionMessaging**: Multi-collection messaging
- ✅ **Exclusive Messages**: Single-consumer message processing
- ✅ **Broadcast Messages**: Multi-consumer message distribution
- ✅ **Message Locking**: Proper lock collection support

### Indexes
- ✅ **Single Field Indexes**: Basic indexing support
- ⚠️ **Compound Indexes**: Limited support
- **TTL indexes**: single-field, several per collection; a document expires with the earliest one that covers it (`partialFilterExpression`). A compound index with `expireAfterSeconds` is refused with error 67 as on mongod; one that a dump or a node of an older version brings along is created without TTL (WARN)
- ✅ **Text Indexes**: Full text search support with MongoDB-compatible `$text` queries (v6.1)
- **Geo indexes**: `2d` and `2dsphere` decide which geo queries are answered, see [Geo queries](#geo-queries) (they do not speed a query up)
- **Creating an index on keys that have one already** changes nothing, also with other options (mongod answers error 85 there, this driver answers ok and logs a WARN). To turn an index into a TTL index or to change `expireAfterSeconds`, drop it first

### Transactions
- **Transactions**: start, commit, abort (single instance), see [Transaction semantics](#transaction-semantics)
- ❌ **Multi-document ACID**: Limited to single instance
- ✅ **Replica Sets**: Real leader election, initial sync and automatic failover in `PoppyDB` (see [PoppyDB § Replica Set Behavior](poppydb.md#replica-set-behavior)); no replica set simulation within a single `InMemoryDriver` instance.

### Transaction semantics

A transaction belongs to the thread that started it. It reads and writes a private copy of the data taken at the
start, which never shows half of another commit.

- The commit applies what the transaction changed document by document, completely or not at all. Writes of
  others to other documents survive.
- It fails with code 112 (WriteConflict) and the label `TransientTransactionError`, applying nothing, if somebody
  else wrote a document that the transaction wrote, dropped a collection it wrote to, or holds a unique key it
  needs. Difference to mongod: there a write from outside waits for the transaction, here it succeeds and the
  transaction fails at the commit. No data is lost, but a much written document can starve transactions.
- Change streams see the changes at the commit, in the order of the writes, with a common `lsid` and
  `txnNumber` and are published as one block (consecutive resume tokens). An abort emits nothing. A message sent in a transaction is delivered after the commit, so
  waiting for its answer inside the transaction times out, as on mongod.
- A statement that fails leaves nothing behind in the transaction. An `insert` that reports write errors keeps
  the documents it reports as inserted; mongod would abort the transaction here.
- Refused with code 263, the transaction stays usable: `drop`, `dropDatabase`, `dropIndexes`, rename, clear, a
  new index on a collection with documents, inserting into or creating a capped collection, user and role
  commands, `$out`, `$merge`. `count`, `listCollections` and `listIndexes` are answered (mongod refuses them).
- A collection or index created in a transaction exists from the commit on; until then a unique index of this
  kind is not enforced, a duplicate fails the commit.
- Memory: `startTransaction()` copies every collection of every database, and the log holds up to two copies of
  each written document until the transaction ends. There is no limit on the size of a transaction.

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

The InMemory driver includes full MapReduce support using JavaScript (GraalJS engine). The scripts have no access to Java classes.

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

GraalJS is an optional dependency of Morphium (7.0 and later). To use `$where`, `$function` or
mapReduce, add it to your application:

```xml
<dependency>
  <groupId>org.graalvm.polyglot</groupId>
  <artifactId>polyglot</artifactId>
  <version>25.0.1</version>
</dependency>
<dependency>
  <groupId>org.graalvm.polyglot</groupId>
  <artifactId>js</artifactId>
  <version>25.0.1</version>
  <type>pom</type>
</dependency>
```

Without it everything else works, and these operations fail with `JavaScript is not available: add
org.graalvm.polyglot:js (GraalJS) to the classpath` (code 6108304 for `$where`, 31264 otherwise).

- **Engine**: GraalJS (modern JavaScript engine), one shared polyglot engine with host access,
  class lookup, IO, threads, processes, environment and other languages disabled; `load`,
  `print` and `console` are absent.
- **Lifetime**: one context per command scope; the context is created on first use, reused for
  all documents of that command and closed at the end (no per-document engine, no cross-command
  reuse).
- **Values are data**: documents, keys and values are copied into JavaScript values and back;
  they are never pasted into source text. MapReduce keeps `emit(key, value)` and one `ObjectId`
  shim shared by `$where`, mapReduce and `Expr.function`: `ObjectId()` creates a new id,
  `ObjectId(hex)` accepts exactly 24 hex characters (case-insensitive, normalized to lower
  case) and anything else is a script error (code 139, message `invalid object id`). The shim
  object has `.str` (lowercase hex), `valueOf()` (same string), `toString()`
  (`ObjectId("hex")`), `equals(other)` comparing ids, and is an `instanceof ObjectId`; it
  converts back to a `MorphiumId`, matching the wire driver. `NumberLong` is not shimmed (like
  `print`, `sleep`, `tojson` and `hex_md5`); the Java-built `Expr.function` takes copied
  arguments and returns a converted value.
- **Conversion and emit limits**: one converted value in either direction may take up to
  16 MB + 16 KB (16,793,600 bytes): strings count character length, numbers 8 bytes,
  booleans 1, dates 8, ObjectId/MorphiumId 12, object keys their length, and `byte[]`/binary
  its byte length without an element limit. There is no separate array element limit; an
  array whose `length` alone exceeds the remaining budget is refused before walking it.
  Nesting depth is limited to 100. mapReduce has no emit count cap; each emitted key/value
  obeys the single-value budget and one run may collect up to 256 MB by default, configurable
  with `InMemoryDriver.setServerSideJavascriptMaxEmitBytes(long)` (0 = unlimited; PoppyDB
  `--javascript-max-emit-bytes`). Exceeding any limit fails with code 139, naming the exceeded
  limit, the measured bytes, the option where configurable, and the document `_id` when known.
- **Host-side work is deadline-checked**: source scanning (leading/trailing whitespace and
  comments, trailing `;`, line-comment detection) is one linear pass with a
  deadline check every 1024 characters; document/argument/result conversion and mapReduce
  document/emitted/group loops check the deadline on every element and are additionally bounded
  by the byte budget and depth 100.
- **Call depth**: Script calls may be nested 300 deep; a deeper recursion fails with code 139 ("script calls are nested deeper than 300"), and the engine's own helper calls count as well. mongod allows deeper recursion. The count lowers the risk that an endless recursion reaches the end of the Java stack, where an overflow inside the engine could block every later script of the process. It does not bound the stack: a recursion through generators (`yield*`) is not counted per level, a recursion through built-ins (`forEach`, `sort`, `JSON.stringify` with `toJSON`) uses more stack per call, and on threads with less than about 1 MB of stack the stack ends before the count.
- **Built-ins are captured once**: the engine captures `Function`, `eval`,
  `Object.defineProperty`/`keys`/`getOwnPropertyDescriptor`/`create`/`hasOwnProperty`,
  `Array.isArray`, `Array.prototype.push` (avoided via index/define), `WeakMap` get/set and
  `WeakSet` add/has/delete methods, `Date.prototype.getTime`, `JSON`, `Reflect.apply` and the string/regex/date helpers
  when the context is created and never looks them up dynamically again; property descriptors
  use a null prototype. A client script that mutates a built-in therefore cannot corrupt the
  sandbox's own conversion/emit machinery: later documents of the *same* command see the
  client's own built-in mutations (normal JavaScript global sharing inside that command), but
  never another command, which gets a fresh context.
- **Time limit**: one setting per command scope, default 60000 ms, configurable with
  `InMemoryDriver.setJavascriptTimeoutMs(ms)` (0 = no limit) and bounded by a command's
  `maxTimeMS`. Exceeding the script limit fails with code 11601, `maxTimeMS` with code 50. The
  interrupt is retried; a built-in that does not call back into JavaScript cannot be
  interrupted while it runs and may run arbitrarily long (for example
  `Array.prototype.indexOf.call({length: 1e15}, 1)` and `BigInt` `toString` of a huge value,
  measured at 2075 ms). Disable server-side JavaScript if you need a hard bound.
- **Off switch**: `InMemoryDriver.setServerSideJavascriptEnabled(false)` makes `$where` fail
  with code 6108304 and mapReduce/`$function` with 31264 (mongod `--noscripting` codes).
- **`$where` semantics**: `this` and `obj` are the copied document (`this === obj`), top-level
  fields are not globals (`a == 5` is a script error; write `this.a == 5`), function text,
  expression text, statements and `return` text work, any truthy result matches, script errors
  and syntax errors are code 139, and `$where` is refused outside top-level filter positions
  (including aggregation `$match`, `$lookup`, validators, partial index filters, `$pull`,
  `arrayFilters`) with code 2.
- **Compatibility**: Supports ES6+ JavaScript features (arrow functions, destructuring, etc.)
- **Functions Available**:
  - `emit(key, value)` - Emit key-value pairs from map function
  - Standard JavaScript built-ins (Array methods, Math, Date, String, JSON, etc.)
  - ES6 features: `forEach`, `map`, `reduce`, `filter`, arrow functions, template literals

### Namespace rules

Commands sent to the InMemoryDriver (and to PoppyDB, which checks at the wire) follow mongod's
database and collection name rules; the measured table is
`morphium-core/src/test/resources/namespace-rules-measured.tsv` and is asserted by
`NamespaceRulesTest`. Level 1 applies to every command: database not empty, without `/`, `\`,
space, `"`, `.` or NUL, at most 63 UTF-8 bytes; collection not empty, without NUL, not starting
with `.`. Level 2 applies to `insert`, `update`, `delete`, `findAndModify`, `create`,
`createIndexes`, `bulkWrite` `nsInfo` and write targets: `$` in the database or collection,
`db.coll` over 255 UTF-8 bytes, unknown or protected `system.*` collections. `find` and
`distinct` also refuse `$` in the collection; `count`/`aggregate`/`drop`/`collStats`/`mapReduce`
accept it. `renameCollection`, `$out`, `$merge`, `$lookup`/`$graphLookup`/`$unionWith`,
`mapReduce.out`, `explain` and `getMore` follow their own rules; wrong-typed stage values
answer mongod's type/parse errors (`$out: 5` 16990, `$out: {}` 40414, `$merge: {}` 40414,
`$merge: {into: 5}` 51178, `$merge: {into: {coll missing}}` 5786801, `$lookup.from: 5` 9,
`$unionWith.coll: 5` 14, `getMore.collection: 5` 14) instead of 73 or a cast error.
The string form `{$merge: "coll"}` is accepted and executed like `{into: "coll"}`.
`$out` and `$merge` are only accepted as the last stage, with mongod's codes (40601; inside
`$facet` 40600, `$lookup` 51047, `$unionWith` 31441), also with the namespace checks off.
`mapReduce.out` checks `replace`/`merge`/`reduce` and a `db` override; a `system.*` rename
source is refused with 20 even when it exists. Deeply nested pipelines and `explain` of an
`explain` are refused with mongod's codes (15 and 20) without overflowing the stack. Refusals
are `MorphiumDriverException` with the code of mongod (73, 20, 2, 9, 14, 15, 72, 40414, 17385,
31319, 5786800).

The check runs in the four command entry points (`sendCommand`, the bulk context on `execute`,
the typed aggregation and `watch`). The public data methods and `runCommand(GenericCommand)`
are not checked, so callers that provide the encoded form or run replication/restore paths can
still reach existing data. `setNamespaceChecks(false)` switches the check off (PoppyDB does
this on its internal driver). Existing data under a now-invalid name stays reachable for
reads, lists, indexes, drops and `renameCollection` from an invalid source, as long as every
invalid name exists; the existence lookup reads the maps directly and creates nothing.
Reads never create a missing database or collection: `count`, estimated count, `distinct`,
`find`, aggregation (including `$lookup`, `$graphLookup`, `$unionWith` and the source),
`explain`, `listIndexes`, `collStats`, `dbStats`, `dbHash`, `listCollections`, `mapReduce`
and `validate` leave the maps untouched (they still return empty/zero/missing results, and a
transaction's reads see its snapshot; writes inside a transaction still create). The startup
WARN for restored or replicated namespaces uses the same rules and does not warn about
mongod's or PoppyDB's normal `system.*` collections.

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

## ObjectId and String

A String never equals an `ObjectId`/`MorphiumId`, as on MongoDB (#604): `{_id: "5f00..."}` does not find the document whose `_id` is the `ObjectId` of
these digits. `ObjectId` and `MorphiumId` are one BSON type and equal. The mapper converts the String for `@Id` and `@Reference` fields; a raw query has to
pass the stored type.

## Matching of arrays, types and bits

`$type`, array operands, dotted paths through arrays and the `$bits*` operators follow MongoDB (#401), including the errors: an unknown `$type` alias or an
unusable bit mask raises a `MorphiumDriverException` with MongoDB's code instead of answering an empty result.

`$size` and `$elemMatch` ask each array at the end of a dotted path. `$elemMatch` with operators does not open an element that is an array, and
`$all` is one condition per element. A null condition matches a missing field of a document on the path, not an array without documents.

## Timestamps and dates

`$currentDate` can store a BSON timestamp, and replies carry `operationTime` and `$clusterTime` as timestamps. Conversions and arithmetic on dates and
timestamps in aggregation expressions answer and refuse as on MongoDB (#401). Change events keep `clusterTime` as epoch milliseconds.

## Type conversions

`$convert` and `$toBool`, `$toDate`, `$toDecimal`, `$toDouble`, `$toInt`, `$toLong`, `$toObjectId`, `$toString`, `$toUUID`, `$toArray` and `$toObject`
answer as MongoDB 9.0, including `base`, `format`, `byteOrder`, the vector format (binData subtype 9) and the error codes (#629). An impossible
conversion is error 241, the only one `onError` catches.

Differences to MongoDB:

- A string is read as a date with the parser of `$toDate`: ISO-8601 with `T`. MongoDB also reads `2026-12-31 10:20:30` and `20261231`; here that is error 241.
- A number string of more than 10,000 characters is not converted to decimal (error 241).
- `$toString` of a document escapes a quote in a key; MongoDB writes it as it is.
- `$substr*` of a timestamp answers `Timestamp(t, i)`; MongoDB answers a date in the local time of the server.
- A binData of the old UUID subtype 3 is read as a `UUID` by a wire driver and counts as subtype 4.

## Geo queries

Supported as on MongoDB (#401):

- `$near`, `$nearSphere`: GeoJSON form (`$geometry`, metres, earth radius 6378100, needs a `2dsphere` index) and legacy pair (`$near` flat in the units
  of the coordinates and needs a `2d` index; `$nearSphere` in radians, `2d` or `2dsphere`). Without a usable index: error 291. The result is sorted by
  distance before skip and limit; an explicit sort wins; updates, deletes and `findAndModify` of one document take the nearest.
- `$geoWithin` (and `$within`): `$box`, `$polygon`, `$center`, `$centerSphere`, `$geometry` with a `Polygon` or `MultiPolygon` (edges are great circles).
  A document with several points matches if one is inside. No index needed.
- `$geoNear` as the first stage: `near`, `distanceField`, `key`, `spherical`, `maxDistance`, `minDistance`, `distanceMultiplier`, `query`, `includeLocs`.
- Stored points: GeoJSON `Point`, `[x, y]`, a sub-document with two numbers; with a `2d` index also arrays of pairs.

Refused with a `MorphiumDriverException`: polygons with holes, polygons that do not fit into a hemisphere, other coordinate reference systems
(big polygons), stored lines, polygons, multi points and geometry collections in a `$near` or a spherical `$geoWithin`, `$near` below `$or`, `$nor`,
`$not`, `$elemMatch` or in `$match`, and `$near` together with `$nearSphere` on one field.

Differences to MongoDB:

- With a `2d` index MongoDB does not wrap the date line in `$nearSphere`, a spherical `$geoNear` and `$centerSphere`, and can miss documents near the
  poles. The InMemoryDriver answers as MongoDB does with a `2dsphere` index (or without an index for `$geoWithin`).
- A point exactly on an edge of a `$geometry` polygon is inside; MongoDB includes some of these and not others.
- Documents at the same distance come in the order they are stored.
- A geo index does not refuse a document with an unusable location on insert; the `$near` that reads it raises instead.
- A partial geo index is used only if the query repeats the conditions of its filter.

`$geoIntersects` is not part of this list and unchanged.

## Limitations

### Not Supported
- ❌ **Replica Sets**: No replica set simulation
- ❌ **Sharding**: No shard key or distributed queries
- **Advanced Geospatial**: points only as stored values, see [Geo queries](#geo-queries)
- ❌ **GridFS**: No file storage support
- ❌ **Time Series Collections**: Not implemented
- ❌ **Authentication**: No user/role management
- ✅ **$lookup Joins**: Supported via aggregation pipeline
- ✅ **Full Text Search**: MongoDB-compatible `$text` queries supported (v6.1)

### The stored form: what a wire driver would read back (#336)

Since 7.0 the InMemoryDriver sends the values of a command through `BsonEncoder` and
`BsonDecoder` before it runs the command, after the java.time rule of
`useBsonDateForJavaTime`. What reaches the store, the matcher, the indexes and the
aggregation is the value a wire driver would read back from MongoDB for the same command.
Up to 6.x the driver kept the Java object it was handed.

| value in a raw command | stored, on MongoDB and on the InMemoryDriver | InMemoryDriver up to 6.x |
|---|---|---|
| `LocalDate` / `LocalTime` | `Long` | `LocalDate` / `LocalTime` |
| `LocalDateTime` / `Instant` | sub-document (a `Date` with `useBsonDateForJavaTime`) | `LocalDateTime` / `Instant` |
| `Character` | `Integer` (the code point) | `Character` |
| enum constant | `String` (`toString()`) | enum object |
| `Short` / `Byte` | `Integer` | `Short` / `Byte` |
| `Float` | `Double` | `Float` |
| `Set`, an array (`int[]`, `String[]`) | `List` | `Set`, array |
| `Calendar`, `java.sql.Timestamp` | `Date` | `GregorianCalendar`, `Timestamp` |
| `org.bson.types.ObjectId` | `MorphiumId` | `ObjectId` |
| `org.bson.types.Decimal128` | `BigDecimal` | `Decimal128` |

Everything written through the normal Morphium API was the same on every driver before: the
ObjectMapper maps those values before they reach a driver. The change concerns values that
reach the driver unmapped: a document handed to `InsertMongoCommand`, a `$set` operand or a
filter built by hand, a raw stage of an aggregation.

**The four entry points that normalise.** Your maps are not changed; the driver works on a
copy.

- `sendCommand`, which is what every command object uses (`InsertMongoCommand`,
  `UpdateMongoCommand`, `FindCommand`, `FindAndModifyMongoCommand`, `AggregateMongoCommand`,
  `GenericCommand`, ...), and with it everything Morphium does;
- the bulk context (`createBulkContext`), for the documents, queries and updates of its requests;
- the typed aggregation (`morphium.createAggregator(...)`): the stages, with the expression
  objects (`Expr`) of the builder methods left as they are;
- `watch`, for the pipeline of the subscription.

A document that `$out` or `$merge` writes is computed by the driver; it goes through the
encoder as well when it is stored.

**The direct methods take the encoded form.** The public methods of the driver itself
(`find`, `insert`, `store`, `update`, `delete`, `findAndOneAndUpdate`, `createIndex`,
`runCommand(...)` and the like) do not normalise: whoever calls them supplies values in the
form the decoder returns. PoppyDB does, it reads its commands from the wire. Application code
and tests should use the command objects or Morphium. The same holds for a value the driver
creates itself, and for the restore of a dump (`restoreAllFromDirectory` and its relatives): the
values go into the store as the dump parser read them.

**What is refused.** A value the encoder cannot write is refused as a wire driver refuses it,
with a `MorphiumDriverException` whose message starts with `Error sending Request: ` and whose
cause is the exception of the encoder, before anything runs. Up to 6.x the InMemoryDriver
accepted some of them, see the migration guide for the list.

**Where the round trip loses something.** These are properties of the encoder and the
decoder, the same on a wire driver, and not repaired by the InMemoryDriver:

- an enum is written with `toString()` (a dump writes `name()`);
- a `Float` comes back as a `Double`, a `Set` or an array as an `ArrayList`, a `Calendar` or a
  `java.sql.Timestamp` as a `Date`, a `Decimal128` as a `BigDecimal`, a `Character` as an `Integer`;
- a `MongoJSScript` with a scope is written with a length of one byte, so a script of more
  than a few characters with a scope does not survive;
- a `Pattern` keeps the flags that have a MongoDB option (`i`, `m`, `s`, `u`, `x`); a
  `Pattern` with another flag is refused.

A `MongoTimestamp` stays a `MongoTimestamp`, as it does when a wire driver reads it back.

A sub-document keeps the order of its keys and is equal to another only as a whole, in that order, numbers by value (the order part of
MOR-142, #401). **Not covered by this change**: a `Decimal128` compared with a double (MOR-143) still differs from MongoDB. A value that a read returns can be the stored
object itself (a `byte[]`, a `Date`): do not change it.

**The switch.** The property `inMemoryStoresEncodedForm` (with your prefix, e.g. `morphium.inMemoryStoresEncodedForm`; default `true`) switches the
round trip off and restores the behaviour of 6.x, including the narrower check of
unencodable values. It is a migration aid for test suites that relied on the Java objects: it
exists for the 7.x line, is deprecated from the start and is removed in 8.0. The rule belongs
to the driver: Morphium instances that share an InMemoryDriver (`inMemorySharedDatabases`)
must use the same value, an instance that disagrees is refused with an
`IllegalStateException`.

```java
cfg.driverSettings().setInMemoryStoresEncodedForm(false);   // deprecated, 7.x only
```

`InMemoryWireShapeParityTest`, `StoredFormEntryPointsTest` and the value parity matrix
(`ValueParityMatrixTest`) pin the stored form on both drivers.

### Performance Considerations
- **Memory Usage**: All data stored in memory
- **No Persistence**: Data lost when driver closes
- **Concurrency**: Uses ReadWriteLock for thread safety
- **Index Performance**: Limited compared to MongoDB's B-tree indexes
- **Collations and indexes**: a query with a real collation is always answered by a collection scan, also on an indexed
  field and on `_id`, and `explain` reports `COLLSCAN` for it (MOR-196). The index keys are compared binary, so an
  index cannot answer a comparison under a collation; that holds for an index that was created with the same
  collation, too. An empty collation document and `{locale: "simple"}` compare binary like no collation and may use
  an index again (`explain` reports `IXSCAN`, MOR-197). This applies to `find`, `count`, `update`, `delete`,
  `findAndModify`, `distinct` and the leading `$match` of an aggregation, and to PoppyDB, which runs the same code.
  `distinct` merges its values under the collation and keeps the first value in scan order (MOR-197). Inside `$expr`
  only top-level `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$cmp`, `$and`, `$or` and `$not` on String operands
  compare under the collation; everything else (`$cond`, `$switch`, arrays, sub-documents, set operators, ...) is
  still compared binary inside `$expr` (known gap). Only
  `Query.setCollation(...)` and the collation of a command put a collation into a query; `@Collation` on an entity
  and the `locale` of an `@Index` do not, so queries without `setCollation` keep using their indexes. A unique index
  with a collation is enforced binary ("a" and "A" are two values).

### Collations

A collation that a command names is applied to filters and sorts, to `$group`, `$sortByCount`, `$bucket`, `$lookup`,
`$graphLookup`, `$merge` and their accumulators `$addToSet`, `$setUnion`, `$min` and `$max`, and to the update
operators, `arrayFilters` and the positional `$`, also in `findAndModify` and `bulkWrite`. It is applied by MongoDB's
own rules only with ICU4J on the class path. It is an optional dependency:

```xml
<dependency>
  <groupId>com.ibm.icu</groupId>
  <artifactId>icu4j</artifactId>
  <version>57.1</version>
</dependency>
```

57.1 is the ICU of mongod 9.0, and against mongod 9.0.4 the two agree on all characters of the basic multilingual plane (measured for `en`, `de@collation=phonebook`, `zh` and `da`; the supplementary planes were not measured systematically). Only the options that the document names are set, the others keep the defaults of the locale, as on mongod.

Without ICU4J `java.text.Collator` approximates the collation, and one warning per JVM says so. It differs from MongoDB in many places: most case pairs of the basic multilingual plane still differ at strength 2, the sharp s and `ss` are equal at strength 2, hyphens and spaces are ignored at strength 1, and `numericOrdering`, `alternate`, `maxVariable`, `caseLevel`, `backwards`, `normalization` and the `@collation=` types have no effect.

Differences that remain with ICU4J:

- `caseLevel: true` with strength 1: mongod holds the sharp s and `ss` for equal, ICU4J 57.1 does not.
- A newer ICU4J (through the dependency management of the application) knows other data: 72.1 puts 591 characters of the basic multilingual plane into another class than 57.1 for `en`.
- These still compare binary: aggregation expressions outside the top level of `$expr` (also the stages of a
  pipeline-style update, whose query does use the collation), the accumulators `$minN`, `$maxN`, `$top`, `$bottom` and
  their N forms, `$bucketAuto` boundaries, `$setWindowFields` and the keys of `mapReduce`.
- The default collation of a collection (MOR-260) and collations of indexes are not applied, unique indexes compare binary.

### Options it accepts and ignores
`querySettings`, `allowPartialResults` and the write concern of an aggregation with `$out` or `$merge`. A `hint` is checked like MongoDB does (MOR-110) but
chooses no plan: a hint of a partial index does not limit the result, and `{$natural: -1}` reverses only a `find`.

### Known differences in matching
- The option `l` of a stored regular expression cannot be held by `java.util.regex.Pattern` and is lost when it is read and written back.
- Without icu4j a collation is only approximated, see [Collations](#collations).
- The default collation of a collection is used by its validator only, not by queries and indexes (MOR-260).
- `$sampleRate` is refused (MOR-261).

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
