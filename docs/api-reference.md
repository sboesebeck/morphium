# API Reference

Comprehensive reference for Morphium's core APIs, methods, and interfaces.

## Core Morphium API

### Morphium Class

The main entry point for all Morphium operations.

#### Constructor

```java
// Primary constructor
public Morphium(MorphiumConfig config)

// Convenience constructors (since V2.2.23)
public Morphium(String host, String database)
public Morphium(String host, int port, String database) 
```

#### Basic Operations

**Store Operations:**
```java
// Store single entity
public <T> void store(T entity)
public <T> void store(T entity, AsyncOperationCallback<T> callback)

// Store multiple entities
public <T> void storeList(List<T> entities)
public <T> void storeList(List<T> entities, AsyncOperationCallback<T> callback)

// Update using fields (partial updates)
public <T> void updateUsingFields(T entity, String... fields)
```

**Delete Operations:**
```java
// Delete single entity
public <T> void delete(T entity)
public <T> void delete(T entity, AsyncOperationCallback<T> callback)

// Delete by query
public <T> void delete(Query<T> query)
public <T> void delete(Query<T> query, AsyncOperationCallback<T> callback)
```

**Query Operations:**
```java
// Create query for type
public <T> Query<T> createQueryFor(Class<T> type)

// Get single entity by ID
public <T> T findById(Class<T> type, Object id)
```

#### Configuration and Lifecycle

```java
// Get configuration
public MorphiumConfig getConfig()

// Get driver
public MorphiumDriver getDriver()

// Close connection and cleanup
public void close()

// Check if closed
public boolean isClosed()
```

#### Index Management

```java
// Ensure all indexes for a type
public <T> void ensureIndicesFor(Class<T> type)

// Create index manually
public <T> void ensureIndex(Class<T> type, Map<String, Object> index)
public <T> void ensureIndex(Class<T> type, String... fields)
```

#### Transaction Support

```java
// Transaction management
public void beginTransaction()
public void commitTransaction() 
public void abortTransaction()

// Check transaction state
public boolean isTransactionInProgress()
public MorphiumTransactionContext getTransactionContext()
```

#### Per-Thread Behavior Overrides

Morphium allows overriding certain global settings on a per-thread basis. This is useful for temporarily disabling caching or auto-values within a specific request or task.

```java
// Disable/enable auto-values for the current thread
public void disableAutoValuesForThread()
public void enableAutoValuesForThread()
public boolean isAutoValuesEnabledForThread()

// Disable/enable read cache for the current thread
public void disableReadCacheForThread()
public void enableReadCacheForThread()
public boolean isReadCacheEnabledForThread()

// Disable/enable write buffer for the current thread
public void disableWriteBufferForThread()
public void enableWriteBufferForThread()
public boolean isWriteBufferEnabledForThread()

// Disable/enable async writes for the current thread
public void disableAsyncWritesForThread()
public void enableAsyncWritesForThread()
public boolean isAsyncWritesEnabledForThread()

// Reset ALL per-thread overrides back to defaults (= follow global config)
public void resetThreadLocalOverrides()
```

**Important:** These overrides are backed by `ThreadLocal` and are **not** automatically cleaned up. In thread-pool or virtual-thread environments, always call `resetThreadLocalOverrides()` at the end of a request or task to prevent state from leaking between threads.

> **Future improvement:** Once `java.lang.ScopedValue` ([JEP 487](https://openjdk.org/jeps/487)) is finalized (currently in preview as of JDK 24), these thread-local overrides should be replaced with scoped values. Scoped values provide automatic cleanup at scope exit and are inherently safe with virtual threads — eliminating the need for manual `resetThreadLocalOverrides()` calls.

## Query API

### Query Interface

**Field Selection:**
```java
// Select field for operations
public Query<T> f(String field)
public Query<T> f(Enum field) // Using field enums

// Field operations
public Query<T> eq(Object value)           // Equal
public Query<T> ne(Object value)           // Not equal  
public Query<T> lt(Object value)           // Less than
public Query<T> lte(Object value)          // Less than or equal
public Query<T> gt(Object value)           // Greater than
public Query<T> gte(Object value)          // Greater than or equal
public Query<T> in(Collection<?> values)   // In array
public Query<T> nin(Collection<?> values)  // Not in array
public Query<T> matches(String regex)      // Regex match
public Query<T> exists()                   // Field exists
public Query<T> notExists()               // Field doesn't exist
```

**Query Modifiers:**
```java
// Sorting
public Query<T> sort(String field)        // Ascending
public Query<T> sort(Map<String, Integer> sort) // Custom sort

// Pagination
public Query<T> skip(int skip)
public Query<T> limit(int limit)          // also caps updates and deletes, see the Javadoc of Query.limit

// Projection  
public Query<T> project(String... fields)
public Query<T> addProjection(String field, String projection)
```

**Query Execution:**
```java
// Get results
public List<T> asList()                    // All results as list
public T get()                             // Single result (first match)
public long countAll()                     // Count all matches

// Async execution
public void asList(AsyncOperationCallback<T> callback)
public void get(AsyncOperationCallback<T> callback)

// Iterator for large result sets
public MorphiumIterator<T> asIterable()
public MorphiumIterator<T> asIterable(int windowSize)
public MorphiumIterator<T> asIterable(int windowSize, int prefetch)

// Stream API for functional processing (cursor-backed, lazy)
public Stream<T> stream()
public Stream<T> stream(int batchSize)
```

**Stream API (since 6.2.1):**

`stream()` returns a `Stream<T>` backed by the MongoDB cursor — elements are fetched lazily, not loaded into memory all at once. Always use in try-with-resources to ensure cursor cleanup:

```java
try (Stream<User> s = morphium.createQueryFor(User.class)
        .f("age").gte(18)
        .sort("lastName")
        .stream()) {
    List<String> names = s.map(User::getLastName).toList();
}

// With explicit batch size (documents per cursor round-trip)
try (Stream<User> s = query.stream(500)) {
    long count = s.filter(u -> u.isActive()).count();
}
```

**Logical Operators:**
```java
// OR conditions
public Query<T> or(Query<T>... queries)

// NOR conditions  
public Query<T> nor(Query<T>... queries)

// Create sub-query
public Query<T> q() // New query instance
```

**Advanced Features:**
```java
// Text search
public Query<T> text(Query.TextSearchLanguages language, String... terms)
public Query<T> text(Query.TextSearchLanguages language, boolean caseSensitive, 
                     boolean diacriticSensitive, String... terms)

// Distinct values
public List<Object> distinct(String field)

// Complex query with raw MongoDB query
public List<T> complexQuery(Map<String, Object> query)
```

**Update Operations with arrayFilters (since 6.3.0):**

Filtered positional updates (`$[<identifier>]` paths) are available on all update
operations of a query — `set`, `inc`, `unset`, `push`, `pull`, ...:

```java
// Set every list element >= 90 to 100
morphium.createQueryFor(Measurement.class)
    .f(Measurement.Fields.sensor).eq("s1")
    .setArrayFilters(Doc.of("elem", Doc.of("$gte", 90)))
    .set("values.$[elem]", 100, false, true);
```

`setArrayFilters` accepts a `List<Map<String, Object>>` or varargs of filter documents;
each document defines one `$[<identifier>]` placeholder. Paths containing `$` bypass
property-name translation, so write the MongoDB field names in the path.

**Atomic update builder** (`Query.modify()`, incubating in 7.0):
```java
// lease: conditional upsert, a second contender gets a MorphiumDriverException with isDuplicateKey() == true
Query<Lease> q = morphium.createQueryFor(Lease.class).f(Lease.Fields.id).eq(leaseId);
q.or(morphium.createQueryFor(Lease.class).f(Lease.Fields.expiresAt).lt(now),
     morphium.createQueryFor(Lease.class).f(Lease.Fields.ownerName).eq(me));
try {
    Lease l = q.modify()
                .set(Lease.Fields.ownerName, me)           // Java names, stored names or dotted paths
                .set(Lease.Fields.expiresAt, now.plus(ttl)) // values are marshalled: embedded objects, enums, java.time, collections
                .setOnInsert(Lease.Fields.createdBy, me)
                .upsert()
                .findOneAndUpdate(ReturnDocument.AFTER);
} catch (MorphiumDriverException e) {
    if (e.isDuplicateKey()) { /* the lease is held */ } else { throw e; }
}

// counter
long hits = morphium.createQueryFor(Counter.class).f("id").eq(key).modify().inc("hits", 1).upsert()
                .findOneAndUpdate(ReturnDocument.AFTER).hits;
```
`set`, `setOnInsert`, `inc`, `unset`, `min`, `max`, `mul`, `rename`, `currentDate`, `push`, `pushEach`, `addToSet` and `addToSetEach` collect one update document; **nothing is written until `findOneAndUpdate(ReturnDocument)` is called**.
Field names are always translated to the stored names, values are marshalled at the call, a path and its child (or two operators on one path) are
rejected at the call, an empty update is rejected (it would replace the document), and an `@Version` field is incremented (an insert starts at 1) unless the
update touches it. `ReturnDocument` has no default: an upsert that inserts returns `null` for `BEFORE`. `@LastChange` is set by every update that modifies a document and `@CreationTime` by an insert (MOR-009),
the storage-listener update events (`preUpdate`, `postUpdate`) are fired once per call, skip, limit above 1, hint and projection are rejected. See the Javadoc of `UpdateBuilder` for the complete contract.

**Field references.** Every operator takes the field as a `String` and as an enum constant (`set(F.label, ..)`, `rename(F.oldName, F.newName)`, `pushEach(F.tags, ..)`; `unset` and `currentDate` take several), and all spellings
resolve to the same stored name. That covers the constants of Lombok's `@FieldNameConstants` in both forms (the `Fields` class of Strings and `asEnum = true`) and the `name()` of a static metamodel attribute
(`_Lease.expiresAt.name()`, the Java name of the field), so no overload for a metamodel type is needed and the core stays free of `jakarta.data`. Renames through `@Property` and camel case translation are applied
by the builder, not by the caller (MOR-012).

The array and number operators, with the shape of the element that `store()` writes:
```java
query.modify()
     .min("bestScore", 3).max("peak", 9).mul("factor", 2)             // BSON order, numbers by value; a missing field is seeded (min, max) or becomes 0 (mul)
     .rename("legacyName", "fullName")                                  // both names are translated; the new name must not collide with another path
     .currentDate("lastSeen")                                           // the date of the server
     .push("lines", new Line("a", 1))                                   // one element, marshalled
     .pushEach("scores", List.of(4, 5, 6), PushOptions.options().slice(-10).position(0).sortDescending())
     .addToSetEach("tags", List.of("x", "y"))                           // each element once; documents are equal with the same field order
     .findOneAndUpdate(ReturnDocument.AFTER);
```
`PushOptions` has `slice`, `position`, `sortAscending`, `sortDescending` and `sortBy(field, ascending)`; the sort field names are those of the stored elements and are used as given.
A `$rename` target counts as a path of the update, so renaming onto a field that the update sets, or onto itself, is rejected at the call.

`updateOne()` and `updateMany()` run the same update as one `update` command and return an `UpdateResult` (`getMatchedCount()`, `getModifiedCount()`, `getUpsertedId()`, `isAcknowledged()`):
```java
UpdateResult r = jobs.f("state").eq(PENDING).modify().set("state", RUNNING).unset("error").updateMany();
```
A lost conditional upsert raises a `MorphiumDriverException` with `isDuplicateKey()` on every driver; sort is rejected for the count terminals.

`tryFindOneAndUpdate(ReturnDocument)` is `findOneAndUpdate` with a typed result, `UpdateOutcome<T>`, instead of a document that is `null` for different reasons:
```java
UpdateOutcome<Lease> o = leaseFilter.modify().set("owner", me).set("expiresAt", until).upsert().tryFindOneAndUpdate(ReturnDocument.AFTER);
switch (o.getKind()) {
    case INSERTED, UPDATED -> use(o.getDocument());   // INSERTED also has getUpsertedId(); the document is null for BEFORE
    case DUPLICATE_KEY -> held();                     // the insert of the upsert collided with the existing document
    case NOT_MATCHED -> missing();                    // no match, no upsert
}
```
Only the duplicate key of an upsert is returned as a value (without `upsert()` it is thrown, a unique index on a modified field is not "held"); every other failure is thrown as by `findOneAndUpdate`.

`FindAndModifyOptions` bundles the options of the atomic find-and-modify for the raw map path and the builder:
```java
Plain p = query.findOneAndUpdate(Map.of("$set", Map.of("state", "RUNNING")),
        FindAndModifyOptions.options().upsert(true).returnDocument(ReturnDocument.AFTER).sort(Map.of("priority", -1)).projection(Map.of("state", 1)).hint("state_1"));
Plain q = query.modify().inc("attempts", 1).findOneAndUpdate(FindAndModifyOptions.options().returnDocument(ReturnDocument.BEFORE).maxTime(Duration.ofSeconds(5)));
```
`returnDocument` is required; an upsert that inserts returns `null` for `BEFORE` (no pre-image, use `tryFindOneAndUpdate` to tell it from no match). The projection keys may be Java names; the returned
entity is partial. The InMemoryDriver ignores `hint` and `maxTime` and does not support collations.

### Rejected writes raise

The `update` command reports a statement that the server rejects in its reply instead of failing. Morphium raises it (since 7.0, MOR-059): `Query.set/unset/inc/dec/push/pull/...`, the entity variants and the bulk context throw a
`MorphiumDriverException` (`getMongoCode()`, `isDuplicateKey()`, `getWriteErrors()`), `WriteConcernNotSatisfiedException` if the write was applied but missed its write concern, `BulkWriteException` for a bulk
(`getPartialResult()`, `getFailures()`).
```java
try {
    jobs.f("id").eq(id).set("code", code);
} catch (MorphiumDriverException e) {
    if (e.isDuplicateKey()) { /* somebody else has this code */ }
}
jobs.f("id").eq(id).setRaiseOnWriteErrors(false).set("code", code);   // best effort: the reply is returned, nobody looks at it
```
`Query.remove()` and `Morphium.remove(...)` raise the same way (MOR-065) for a delete the server rejects (an unknown query operator, an invalid collation) and with `WriteConcernNotSatisfiedException` for a delete that is applied but misses its write concern.
Documents that an ordered multi update changed before the error are not rolled back. There is no global switch: `Query.setRaiseOnWriteErrors(false)` is the override for one query.

`LeaseManager<T>` packages the lease recipe (a job, a relay, a command that only one node may run):
```java
LeaseManager<Lease> leases = LeaseManager.of(morphium, Lease.class, "ownerName", "expiresAt");   // owner: String, deadline: Instant or Date
LeaseResult<Lease> r = leases.tryAcquire("outbox-relay", nodeId, Duration.ofSeconds(30));         // acquires, takes over an expired lease, or renews
if (r.isAcquired()) { /* r.getLease() has the new deadline and, with @Version, a fencing token */ }
leases.release("outbox-relay", nodeId);                                                           // true if nodeId held it
```
One atomic conditional upsert on the `@Id`; `HELD` is the lost insert (duplicate key). The deadline is compared with the caller's clock (a lease is expired at its deadline), there is no heartbeat, and
it must not be called inside a real MongoDB transaction (a duplicate key aborts it).

A lease with a natural key, a generated `_id`, an acquisition time and a fencing token needs the builder (MOR-099):
```java
LeaseManager<JobLease> leases = LeaseManager.builder(morphium, JobLease.class)
        .keyField("leaseName")                       // unique index required: @Index(options = "unique:true"), checked by build(); assumeUniqueKey() if it is created elsewhere
        .ownerField("holder").expiresAtField("expiresAt")
        .acquiredAtField("acquiredAt")               // set by every grant, not by a renewal
        .fencingField("fencingToken")                // long or int; counted up by every grant
        .idGenerator(() -> UUID.randomUUID().toString())   // the _id of a lease that is created
        .build();
LeaseResult<JobLease> r = leases.tryAcquire("outbox-relay", nodeId, ttl);   // ACQUIRED (r.getFencingToken()) or HELD
LeaseResult<JobLease> k = leases.renew("outbox-relay", nodeId, r.getFencingToken(), ttl);   // ACQUIRED with the same token, or LOST
```
Every grant counts the token up: a new lease, a takeover, and the holder acquiring again. `renew` keeps the token and filters on it, so a lease that was taken over (or granted again) cannot be revived
with an old token; an expired lease that nobody took over can still be renewed. `release` expires the lease and keeps the counter. `LeaseResult.Status` is `ACQUIRED`, `HELD` (acquire) or `LOST` (renew).
The pattern behind this and its siblings (job claims, idempotency, optimistic locking, counters) is in [Conditional single-document writes](howtos/conditional-writes.md).

## Aggregation API

### Aggregator Interface

```java
// Create aggregator
public <T, R> Aggregator<T, R> createAggregator(Class<T> inputType, Class<R> resultType)
```

**Pipeline Operations:**
```java
// Match stage (filter)
public Aggregator<T, R> match(Query<T> query)

// Project stage (field selection/transformation)  
public Aggregator<T, R> project(String... fields)
public Aggregator<T, R> project(Map<String, Object> projection)

// Group stage
public Aggregator<T, R> group(String groupBy)
public Aggregator<T, R> group(Map<String, Object> groupBy)

// Group operations
public Aggregator<T, R> sum(String field, String source)
public Aggregator<T, R> avg(String field, String source)  
public Aggregator<T, R> min(String field, String source)
public Aggregator<T, R> max(String field, String source)
public Aggregator<T, R> first(String field, String source)
public Aggregator<T, R> last(String field, String source)
public Aggregator<T, R> count(String field)

// End group stage
public Aggregator<T, R> end()

// Sort stage
public Aggregator<T, R> sort(String... fields)
public Aggregator<T, R> sort(Map<String, Integer> sort)

// Skip/Limit stages
public Aggregator<T, R> skip(int skip)
public Aggregator<T, R> limit(int limit)

// Gap filling / window functions (since 6.3.0)
public Aggregator<T, R> documents(List<Map<String, Object>> documents)   // $documents
public Aggregator<T, R> densify(String field, Number step)               // $densify, "full" bounds
public Aggregator<T, R> densify(String field, Number step, Object bounds)
public Aggregator<T, R> densify(String field, Number step, Object bounds,
                                String unit, List<String> partitionByFields)
public Aggregator<T, R> fill(Map<String, Object> output)                 // $fill
public Aggregator<T, R> fill(Map<String, Object> sortBy, Map<String, Object> output)
public Aggregator<T, R> setWindowFields(Object partitionBy,              // $setWindowFields
                                        Map<String, Object> sortBy,
                                        Map<String, Object> output)

// Escape hatch for any other stage
public Aggregator<T, R> genericStage(String stageName, Object param)
```

**Execution:**
```java
// Execute aggregation
public List<R> aggregate()

// Get raw aggregation list
public List<Map<String, Object>> toAggregationList()
```

## Messaging API

### Messaging Interface

**Setup and Lifecycle:**
```java
// Initialize messaging
public void init(Morphium morphium)
public void init(Morphium morphium, MessagingSettings settings)

// Start/stop messaging
public void start()
public void terminate()

// Check state
public boolean isAlive()
```

**Message Operations:**
```java
// Send message
public void sendMessage(Msg message)

// Send and wait for responses
public Msg sendAndAwaitFirstAnswer(Msg message, long timeout)
public List<Msg> sendAndAwaitAnswers(Msg message, int expectedAnswers, long timeout)

// Send message to specific listener
public void sendDirectMessage(Msg message, String host, String listenerId)
```

**Listener Management:**
```java
// Add topic listener
public void addListenerForTopic(String topic, MessageListener listener)
public void addListenerForTopic(String topic, MessageListener listener, boolean multithreaded)

// Remove listener
public boolean removeListenerForTopic(String topic, MessageListener listener)

// Get registered listeners
public List<MessageListener> getListenersForTopic(String topic)
```

**Message Listener Interface:**
```java
@FunctionalInterface
public interface MessageListener {
    /**
     * Process incoming message
     * @param messaging The messaging instance
     * @param message The received message
     * @return Response message (null if no response)
     */
    Msg onMessage(Morphium messaging, Msg message);
}
```

### Msg Class

**Constructor:**
```java
public Msg(String topic, String message, String value)
public Msg(String topic, String message, String value, long ttl)
```

**Properties:**
```java
// Basic properties
public String getTopic()
public void setTopic(String topic)

public String getMsg()
public void setMsg(String message) 

public String getValue()
public void setValue(String value)

// Timing properties
public long getTtl()
public void setTtl(long ttl)

public long getTimestamp()
public void setTimestamp(long timestamp)

// Message routing
public boolean isExclusive()
public void setExclusive(boolean exclusive)

public String getInAnswerTo()  
public void setInAnswerTo(String inAnswerTo)

public String getSender()
public void setSender(String sender)

public String getRecipient()
public void setRecipient(String recipient)
```

**Map Values (for complex data):**
```java
// Store/retrieve complex objects as map
public Map<String, Object> getMapValue()
public void setMapValue(Map<String, Object> mapValue)

// Convenience methods
public void addAdditional(String key, Object value)
public Object getAdditional(String key)
```

## Configuration API

### MorphiumConfig

**Main Settings Access:**
```java
// Get nested settings objects
public ConnectionSettings connectionSettings()
public ClusterSettings clusterSettings()
public DriverSettings driverSettings()
public MessagingSettings messagingSettings()
public CacheSettings cacheSettings()
public ThreadPoolSettings threadPoolSettings()
public WriterSettings writerSettings()
public ObjectMappingSettings objectMappingSettings()
public EncryptionSettings encryptionSettings()
public CollectionCheckSettings collectionCheckSettings()
public AuthSettings authSettings()
```

**Logging Configuration:**

Logging in Morphium is handled by Log4j2. Configure logging in your `log4j2.xml` file:

```xml
<!-- Example log4j2.xml configuration -->
<Configuration>
    <Appenders>
        <Console name="Console">
            <PatternLayout pattern="%d{HH:mm:ss.SSS} [%t] %-5level %logger{36} - %msg%n"/>
        </Console>
        <File name="MorphiumLog" fileName="/var/log/morphium/app.log">
            <PatternLayout pattern="%d{yyyy-MM-dd HH:mm:ss.SSS} [%t] %-5level %logger{36} - %msg%n"/>
        </File>
    </Appenders>
    <Loggers>
        <!-- All Morphium components -->
        <Logger name="de.caluga.morphium" level="INFO" additivity="false">
            <AppenderRef ref="Console"/>
            <AppenderRef ref="MorphiumLog"/>
        </Logger>
        
        <!-- Driver-specific logging -->
        <Logger name="de.caluga.morphium.driver" level="DEBUG" additivity="false">
            <AppenderRef ref="MorphiumLog"/>
        </Logger>
    </Loggers>
</Configuration>
```

**Factory Methods:**
```java
// Create from different sources
public static MorphiumConfig createFromJson(String json)
public static MorphiumConfig fromProperties(Properties props)

// Export
public String toJson()           // readable by createFromJson; contains secrets in clear text
public String toString()         // for logs: secrets are masked, not a full configuration
public Properties asProperties() // contains secrets in clear text
```

## Annotation Reference

### Entity Annotations

**@Entity**
```java
@Entity(
    value = "collection_name",        // Custom collection name
    translateCamelCase = true,        // Convert camelCase to snake_case
    polymorph = false,                // Store class name for inheritance
    useFQN = false,                   // Use fully qualified class name
    nameProvider = NameProvider.class // Custom naming strategy
)
```

**@Embedded**
```java
@Embedded(
    polymorph = false,     // Store class name for polymorphism
    translateCamelCase = true // Convert field names
)
```

**Records and value objects** (MOR-035). A `record` annotated with `@Embedded` is an embedded value in a field, a list or a map, and it is read, written, set and queried like any other embedded document. The
final fields of a record are not set; the mapper collects the components and calls the canonical constructor, a component that is missing in the document is `null` (the zero of a primitive).
An `@Entity` record is only partly supported (MOR-273): it is read, written with a preset id, deleted and updated by queries, but nothing is written back into it. A write with a `null` id, with `@Version`,
`@LastChange` or an unset `@AutoSequence` field, `setInEntity`, `inc`, `push`, `reread` and a lazy `@Reference` to a record raise `IllegalArgumentException` (GitHub #116 stays open for write support,
see [migration guide, item 78](howtos/migration-v6-to-v7.md#78-entity-records-mor-273)). An `@Embedded` record has no such limits:
```java
@Embedded public record Money(String currency, long cents) {}
@Embedded public record Line(String sku, int quantity, Money price) {}
```
A value object with a single component is stored as that scalar instead of `{value: ...}`: register `SingleValueMapper` for the record.
```java
public record Email(String value) {}
morphium.getMapper().registerCustomMapperFor(Email.class, SingleValueMapper.of(Email.class));   // "a@example.org" in the document, also in queries and updates
```
A list of single-value objects is the case of GitHub #334 and still comes back wrapped.

**@Id**
```java
@Id // Mark field as MongoDB _id field
```

**@Property**
```java
@Property(
    fieldName = "custom_field_name"  // Custom field name in MongoDB
)
```

**@Version**
```java
@Version(
    fieldName = "."   // "." = derive MongoDB field name from Java field (camelCase convention)
                      // or set an explicit name, e.g. fieldName = "version"
)
```

Enables **optimistic locking**. Morphium automatically:
- Sets the field to `1L` on the first `store()` (INSERT path)
- Increments it by 1 on every subsequent `store()` (UPDATE path)
- Throws `de.caluga.morphium.VersionMismatchException` when another writer has already updated the document (stale-entity detection)

The exception carries `getExpectedVersion()` (the version the caller held) for diagnostic and retry logic. See `docs/howtos/optimistic-locking.md` for a complete guide.

**@Reference**
```java
@Reference(
    lazyLoading = false,    // Enable lazy loading via CGLib proxy
    fieldName = "ref_field", // Custom field name in MongoDB
    automaticStore = true,  // Auto-persist unreferenced objects on store
    targetCollection = ".", // Override target collection (default: derived from type)
    cascadeDelete = false,  // Delete referenced entities when parent is deleted
    orphanRemoval = false   // Delete dereferenced entities on parent update
)
```
See `docs/howtos/references-and-relationships.md` for a comprehensive guide.

**@CascadeAware**
```java
@CascadeAware // Required on entity classes using cascadeDelete or orphanRemoval
```

Marker annotation (analogous to `@Lifecycle`). Without `@CascadeAware`, cascade delete and orphan removal checks are skipped entirely for performance. Add this annotation to any `@Entity` class that has `@Reference(cascadeDelete = true)` or `@Reference(orphanRemoval = true)` fields.

### Index Annotations

**@Index (Field Level)**
```java
@Index(
    direction = IndexDirection.ASC,  // ASC or DESC
    options = {"unique:true"}        // MongoDB index options
)
```

**@Index (Class Level)**
```java
@Index({
    "field1",           // Simple ascending index
    "-field2",          // Descending index (note the minus)
    "field3,field4",    // Compound index
    "location:2d"       // Geospatial index
})
```

### Caching Annotations

**@Cache**
```java
@Cache(
    timeout = 60000,                    // Cache timeout in ms
    maxEntries = 10000,                 // Maximum cache entries
    strategy = Cache.ClearStrategy.LRU, // Eviction strategy
    syncCache = Cache.SyncCacheStrategy.CLEAR_TYPE_CACHE, // Cluster sync
    clearOnWrite = true                 // Clear cache on writes
)
```

**@NoCache**
```java
@NoCache // Disable caching for this entity
```

### Write Buffer Annotations

**@WriteBuffer**
```java
@WriteBuffer(
    size = 1000,                              // Buffer size
    timeout = 5000,                           // Flush timeout (ms)
    strategy = WriteBuffer.STRATEGY.WRITE_OLD // Strategy when full
)
```

A buffered `dropCollection` runs in the flush after the writes of the class queued before it for the same collection, and before the later ones; its callback is called once, after the drop. This does not order writes of another class, `@Version` entities (not buffered) or a flush running on another thread. A full buffer with `WRITE_NEW` can let the drop (or a later write) overtake queued operations, `IGNORE_NEW` and `DEL_OLD` can discard them, drops included.

**@AsyncWrites**
```java
@AsyncWrites // All writes are asynchronous
```

### Lifecycle Annotations

**@CreationTime**
```java
@CreationTime
private long createdAt; // Set on first save
```

**@LastChange**
```java
@LastChange  
private long lastModified; // Updated on each save
```
Supported types: `long`/`Long`, `Date`, `LocalDateTime`, `Instant`, `String` (formatted with `dateFormat`). The update methods of both writers set it, too.

**@LastAccess**
```java
@LastAccess
private long lastAccessed; // Updated on each read
```

**Lifecycle Callbacks:**
```java
@PreStore
public void beforeStore() {
    // Called before storing to database
}

@PostStore  
public void afterStore() {
    // Called after successful store
}

@PreLoad
public void beforeLoad() {
    // Called before loading from database
}

@PostLoad
public void afterLoad() {
    // Called after loading from database
}
```

### Validation Annotations

Morphium supports standard javax.validation annotations:

```java
@Entity
public class User {
    @NotNull
    @Size(min = 3, max = 50)
    private String username;
    
    @Email
    private String email;
    
    @Min(18)
    private int age;
    
    @Pattern(regexp = "^[A-Za-z]+$")
    private String firstName;
}
```

## Exception Handling

### Common Exceptions

**MorphiumException** (since 7.0) is the unchecked root of every error Morphium raises: `MorphiumDriverException` and its subclasses, `VersionMismatchException`,
`MorphiumAccessVetoException`, `CacheSyncVetoException`, `MessageRejectedException`. Morphium does not wrap one of them into a `RuntimeException`: catch the type you
mean, around any read or write method.
```java
try {
    List<User> users = query.asList();
} catch (MorphiumDriverException e) {
    // the database could not answer (connection, timeout, a refused command)
} catch (MorphiumException e) {
    // any other error from Morphium
}
```

**MorphiumDriverException:**
```java
// Thrown for driver-level issues
try {
    morphium.store(entity);
} catch (MorphiumDriverException e) {
    // Handle connection/driver errors
    logger.error("Driver error: " + e.getMessage(), e);
}
```

**MorphiumAccessVetoException:**
```java
// Thrown when access is denied by security rules
try {
    List<User> users = query.asList();
} catch (MorphiumAccessVetoException e) {
    // Handle security violations
    logger.warn("Access denied: " + e.getMessage());
}
```

## Utility Classes

### MorphiumIterator

**Large Dataset Processing:**
```java
// Create iterator
MorphiumIterator<Entity> iterator = query.asIterable(1000, 5);

// Navigation
public boolean hasNext()
public T next()
public void remove()

// Position information  
public long getCount()         // Total number of results
public int getCursor()         // Current position
public void ahead(int steps)   // Jump ahead
public void back(int steps)    // Jump back

// Buffer information
public List<T> getCurrentBuffer()     // Current buffer contents
public int getCurrentBufferSize()     // Current buffer size

// Threading
public void setMultithreaddedAccess(boolean enable)
```

### ObjectMapper

**Manual Object Mapping:**
```java
ObjectMapper mapper = morphium.getMapper();

// Object to BSON
Map<String, Object> bson = mapper.marshall(entity);

// BSON to Object  
Entity entity = mapper.unmarshall(Entity.class, bson);

// JSON support
String json = mapper.marshall(entity).toString();
Entity entity = mapper.unmarshall(Entity.class, json);
```

This API reference provides comprehensive documentation of all major Morphium APIs, including method signatures, parameters, and usage examples.