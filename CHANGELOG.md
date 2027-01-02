# Changelog

All notable changes to Morphium will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]


## [7.0.0] - 2027-01-02

### Highlights - read the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md) before upgrading
- **Writes fail loudly:** rejected writes and missed write concerns raise; a write whose reply is lost is repeated only where the server applies it once, otherwise it raises `MorphiumWriteStateUnknownException`; `retryReads`/`retryWrites` default to true.
- **Secure defaults:** Java serialization is off; PoppyDB enforces user roles with `--auth` and runs no server-side JavaScript unless enabled.
- **Removed:** deprecated `MorphiumConfig` setters/getters, JMS adapter, trust-all SSL context, legacy opcodes; GraalJS is optional, logback and json-simple are no longer dependencies.
- **Changed types:** `MorphiumException` is the root of all errors; BSON timestamps are `MongoTimestamp`; binaries other than subtype 0 and UUIDs are `Binary`; `short` and `ObjectId` are stored natively.
- **Updates:** values and field names are mapped like `store()`, a map without operators is a `$set`, and `dec` with a map now subtracts (6.x added).
- **InMemoryDriver and PoppyDB** behave much closer to MongoDB (tests that passed before may fail).
- **Performance:** `WAIT_FOR_ALL_SLAVES` on a replica set now waits for the journal.
- **New:** `Query.modify()` and `LeaseManager` (incubating), `arrayFilters` in findAndModify, ordinal enums, `@Embedded` records, zstd.
- **Jakarta Data:** `@Query` UPDATE/DELETE, `@AtomicUpdate`, `updateBy...`, `findFirst...`.
- **Quarkus:** requires Quarkus 4; named instances and a messaging bean.
- **Spring Boot:** the starter requires Spring Boot 4.1 or newer.
- **Transactions** work correctly on PoppyDB and the InMemoryDriver.

### Security

#### PoppyDB enforces stored user roles with `--auth`
**Breaking:** roles are evaluated on every command; a user with `roles: []` has no rights. Grant application users their roles first. Built-in and custom roles are supported (`docs/poppydb.md`); `system.*` needs `root` to read and only the cluster identity writes it; `getCmdLineOpts` needs `clusterMonitor`. `--authorization false` (deprecated, removed in 7.1) restores 6.x. See item 52 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### Untrusted documents and peers
**Breaking:** `objectSerializationEnabled` is `false` by default, also for reading; switched on, only `@JavaSerialized` classes are deserialized (`SerializedBlobs` migrates stored blobs). `class_name` is accepted only for `@Entity`/`@Embedded` classes, enums and classes with a custom mapper. PoppyDB takes `appendEntries`/`requestVote` only from its seed list. See item 10 of the migration guide.

#### Encrypted fields are encrypted on every write path (#593)
**Breaking:** `updateUsingFields()` encrypts like `store()`. Updates that would write plain text (dotted paths into embedded documents, raw maps, `inc`/`min`/`rename` and more) raise `IllegalArgumentException`. Data written by 6.3 stays readable. See item 28 of the migration guide. `set()` with an operator map and `currentDate()` are refused for such a field as well (#652).

#### A small message could make the driver allocate gigabytes (GitHub #503)
Message bodies are allocated as they arrive (refused above 512 MB); a compressed message must unpack to exactly the size it declares, at most 48 MB, on the driver and on PoppyDB.

#### The messaging status answer contained the MongoDB login in clear text
A status request with level `ALL` or `MORPHIUM_ONLY` stored `mongoPassword` and the `atlasUrl` userinfo in the message collection; secrets are masked now (`MorphiumConfig.asMaskedProperties()`). If such a status was ever requested, change the password. In 6.x: `messagingSettings().setMessagingStatusInfoListenerEnabled(false)`.

#### Server-side JavaScript runs in one sandbox with a time limit (#550)
`$where`, `mapReduce` and `$function` of the InMemoryDriver and PoppyDB run without host, IO, thread or environment access; the code-injection paths are closed. Default timeout 60000 ms per command, 256 MB per mapReduce; setters and `--javascript-timeout-ms`, `--javascript-max-emit-bytes` configure them. Memory is not limited: switch JavaScript off where it is not needed.

#### Netty 4.2.22 and individual Netty modules instead of `netty-all` (#553)
Includes the fixes for CVE-2026-42579, CVE-2026-55831 and CVE-2026-45416 (in codecs PoppyDB does not use). PoppyDB declares only `netty-common`, `netty-buffer`, `netty-transport`, `netty-handler`. An embedder whose BOM pins Netty 4.1 does not get these fixes.

#### snappy-java 1.1.10.13 (#557)
Update for CVE-2026-108104. No affected use in Morphium is established; Morphium uses only the raw block API.

#### No password in the log (#552)
`createFromJson()` no longer logs secrets at INFO, a JSON syntax error no longer quotes the input, and messages about `atlasUrl` redact the userinfo. Secrets in the query options of a URI are not redacted.

#### PoppyDB: no documents in the log (#647)
On DEBUG, PoppyDB logged every command with its documents, filters and, for `createUser`, the password; change stream events and `find` filters too. The log names command, database and collection now, on every level; error texts are cut off where they start to quote a value (the client still gets them whole). Look through old DEBUG logs, they can hold personal data and passwords.

#### PoppyDB / InMemoryDriver: a dump never leaves its dump directory (#551)
Unsafe database names are not dumped (see `getLastDumpSkippedDatabases()`, `dumpStatus`), and one unsafe or failed database no longer ends the pass; a failed write still raises `IOException` afterwards. Restore refuses a dump with an unsafe database name; remove that file before the restore counts as complete.

#### PoppyDB: deeply nested or very long input (#585)
A message with thousands of nested documents could leave the client without an answer and fill the log, before login; requests are limited to 200 levels (code 15). A small message with a very long dotted path could exhaust the heap or make a collection unreadable; both are refused. A message compressed twice closes the connection.

### Removed

#### The deprecated top-level setters and getters of `MorphiumConfig` (#172)
**Breaking:** 146 methods are gone; use the settings objects, e.g. `cfg.connectionSettings().setDatabase("mydb")`, `cfg.clusterSettings().addHostToSeed("localhost", 27017)`. Some names differ. Property and JSON keys are unchanged. `setDefaultReadPreferenceType(String)` stays (deprecated). See item 6 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### The experimental JMS adapter (#573, #540)
**Breaking:** package `de.caluga.morphium.messaging.jms` and the `javax.jms-api` dependency are gone; it did not work as JMS. Use `MorphiumMessaging`. See item 5 of the migration guide.

#### `SslHelper.createTrustAllSslContext()` (#554)
**Breaking:** use `SslHelper.createClientSslContext(truststorePath, password)`, or write your own trust manager in test code. `setSslInvalidHostNameAllowed` is unchanged. See item 7 of the migration guide.

#### The legacy opcodes `OpInsert`, `OpUpdate`, `OpDelete`, `OpGetMore`, `OpKillCursors` (#209)
**Breaking:** the classes and their `OpCode` entries are gone; `OpQuery`/`OpReply` remain for the handshake. Receiving a removed opcode raises `MorphiumDriverNetworkException`; PoppyDB now answers code 115 instead of skipping the message. See item 8 of the migration guide.

### Deprecated

#### Settings that have no effect (#594, #582, #577)
`setHeartbeatFrequency` of `clusterSettings()`/`connectionSettings()` and `setReplicaSetMonitoringTimeout` (use `driverSettings().setHeartbeatFrequency`), and `setUuidRepresentation` (a `UUID` is always binary subtype 4) are `@Deprecated(forRemoval = false)`, with their getters.

#### `MorphiumConfig.setDefaultReadPreferenceType(String)` is no longer marked for removal (#577)
It stays in 7.0 (`forRemoval = false`), because it throws for an unknown name.

#### `inMemoryStoresEncodedForm` (#336, MOR-127)
`driverSettings().setInMemoryStoresEncodedForm(false)` restores the 6.x stored form of the InMemoryDriver as a migration aid; `InMemoryDriver#setStoresEncodedForm` likewise. Deprecated with `forRemoval = true`, removed in 8.0.

### Changed

#### The Spring Boot starter needs Spring Boot 4 (#556)
**Breaking:** the starter is built on Spring Boot 4.2.1 (was 3.4.13) and needs 4.1 or newer. `spring-boot-starter-aop` is `spring-boot-starter-aspectj` now and comes with the starter: without it `@MorphiumTransactional` silently did nothing. The health classes come from `spring-boot-health`. On 3.x the health indicator is silently missing, and an application without the Boot BOM does not start. See item 77 of the migration guide.

#### TLS and credentials of the connection URL are used (#358)
**Breaking:** `tls=true`/`ssl=true` and `mongodb+srv://` now really use TLS. `mongodb+srv://` applies userinfo and options like `mongodb://`; credentials without `authSource` use the database of the path or `admin`, so a login happens. Instances with `sharedConnectionPool` share a driver only if TLS and login match too. A `+` in userinfo or an option stays a `+`. See item 59 of the migration guide.

#### One retry mechanism; a lost write reply is an unknown state (#293)
**Breaking:** `retryReads`/`retryWrites` now work and default to `true`. A write whose reply is lost is re-sent only as a retryable write (#568), otherwise it raises `MorphiumWriteStateUnknownException`; send and connection failures still retry. `RetryExecutor`/`RetryPolicy` replace `NetworkCallHelper`. See item 36 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### Retry settings are applied to the driver (#394)
**Breaking:** `connectionSettings().setRetriesOnNetworkError`/`setSleepBetweenNetworkErrorRetries` now control the driver; defaults change from 1/1000 ms to 5/100 ms. The ChangeStreamMonitor has its own `setChangeStreamReRegistrationPause` (1000 ms). See item 36 of the migration guide.

#### PoppyDB: `replication-flow-control-max-wait` defaults to 1s (#293)
**Breaking:** was 10s, longer than the client's default `maxWaitTime` of 2000 ms. PoppyDB warns at 2000 ms or more. See item 36 of the migration guide.

#### A rejected write is no longer silent (MOR-059, MOR-064, MOR-065, #408)
**Breaking:** updates, `store()`, deletes and bulk writes throw `MorphiumDriverException` (`isDuplicateKey()`, `getWriteErrors()`), bulks `BulkWriteException`; `storeList(list, collection, true)` reports `FailedStore`s. Also a versioned `store()` on a unique index raises this, not `VersionMismatchException`. `Query.setRaiseOnWriteErrors(false)` overrides per query. See item 19 of the migration guide.

#### A missed write concern raises on every write path (#408)
**Breaking:** a `writeConcernError` throws `WriteConcernNotSatisfiedException` (`getWriteResult()`, `getMongoCode()`) on insert, store, findAndModify and the rest. **The write was applied**: do not blindly retry a non-idempotent update. New stat `DriverStatsKey.WRITE_CONCERN_ERRORS`. See item 19 of the migration guide.

#### `findOneAndUpdate(Map)`: a map without operators is a `$set` (MOR-013, MOR-038)
**Breaking:** `{"status": "done"}` replaced the whole document; now it is a `$set`, also in `findOneAndUpdateEnums`. To drop fields use `store()`. An `Expr` value is replaced by what it describes. See item 20 of the migration guide.

#### Entities for `@Reference` and plain text for `@Encrypted` are refused (MOR-049)
**Breaking:** `Query.set`, `push`, `pushAll`, `pull` and `addToSet` throw `IllegalArgumentException`, as `findOneAndUpdate(Map)` already did. Write the id of the referenced entity; write encrypted fields with `store()`. See item 21 of the migration guide.

#### Update values are mapped like `store()` maps them (MOR-002, MOR-042, MOR-046, MOR-047, MOR-006, #335, #430)
**Breaking:** `findOneAndUpdate(Map)`, the builder, the writer methods, bulk `add*Request` and the buffered writer marshal embedded objects (with `class_name`), entities, enums (`name()`), `java.time` and containers. `BigDecimal` is written as double, `Character` as int; custom-mapped container elements are wrapped as `{value: ...}`. An invalid value throws `IllegalArgumentException` at the call. See item 22 of the migration guide.

#### Field names in update maps are translated to the stored names (MOR-041)
**Breaking:** keys such as `expiresAt` become `expires_at`, `id` becomes `_id`, also dotted through embedded fields. Switch off with `translateUpdateFieldNames` or `Query.setTranslateUpdateFieldNames(false)`. Stray fields written earlier stay. See item 22 of the migration guide.

#### `java.time` values in hand-built maps follow `useBsonDateForJavaTime` (MOR-120)
**Breaking:** with the flag on, raw commands and `rawQuery(Map)` send a BSON date like `store()` does, not a sub-document or long. Values written that way before no longer match a raw filter. See item 22 of the migration guide.

#### Instances that share a driver must agree on `useBsonDateForJavaTime` (MOR-128)
**Breaking:** an instance with another value on a shared connection pool or shared InMemory databases is refused at start with `IllegalStateException`. See item 22 of the migration guide.

#### Every update method sets `@LastChange` in the form `store()` writes (MOR-071, #583)
**Breaking:** the writer and buffered writer methods set it (the field annotation is enough) as `long`, `Date`, `LocalDateTime`, `Instant` or formatted `String`; other types raise `IllegalStateException`. `store()` writes an `Instant` now. `@Version` is still not touched by writer methods. See item 23 of the migration guide.

#### A query with `overrideDB` reads and writes that database (#580)
**Breaking:** `get`, `asList`, `delete`, `set`, `push` and the others use it; before, many used the configured database. Such queries skip the read cache; bulk contexts and `Aggregator.match` refuse them. Entity-based calls still use the configured database. See item 24 of the migration guide.

#### The limit of a query holds in every update and delete (#595)
**Breaking:** at most that many documents change, each once (not atomic); a negative limit throws `IllegalArgumentException`, with the buffered writer too (#653). See item 25 of the migration guide.

#### Buffered writer: a limit above 1 with `multiple` is refused (#590)
**Breaking:** the write methods of a `@WriteBuffer` class throw `IllegalArgumentException` (every `remove` without the flag too); before, the limit was ignored. See item 26 of the migration guide.

#### Buffered writer: failed flushes are kept, not dropped or retried
**Breaking:** they are held in memory, outside the buffer capacity, and reported to `onOperationError`. Inspect them with `BufferedMorphiumWriterImpl.getUnresolvedWrites()` and remove them with `discardUnresolvedWrite()`. See item 26 of the migration guide.

#### The write buffer count includes a flush in progress (MOR-176)
**Breaking:** `getWriteBufferCount()` and `WRITE_BUFFER_ENTRIES` reach 0 only after the flush, callbacks and cache clear. A callback of a buffered write must not wait for 0. See item 26 of the migration guide.

#### `updateUsingFields` writes references correctly and calls its callback (#606)
**Breaking:** with a callback it now runs asynchronously and calls it once; the field array you pass is not changed. **References changed with `updateUsingFields()` in 6.x hold the `_id` of the document itself: check them.** See item 27 of the migration guide.

#### The writer method `store(List, String, callback)` groups a mixed list by class (MOR-192)
**Breaking:** each class goes to its own writer: one callback per class, and with a callback the classes after a failing one are still written. See item 30 of the migration guide.

#### `saveList`/`storeList`/`store(list)` with a collection name throw (MOR-190)
**Breaking:** without a callback the writer's exception reaches the caller (it was logged and swallowed); the classes after the failing one are not written. See item 29 of the migration guide.

#### One post store call per entity, with the real `isNew` (MOR-188)
**Breaking:** an existing entity no longer gets a call with the serialized map or two calls; `onOperationSucceeded` comes once, after all listener calls; a rejected command gives its entities no call. See item 31 of the migration guide.

#### `Query.modify()`, `findOneAndUpdate(Map)`, `updateOne`, `updateMany` fire update events (MOR-072, MOR-073)
**Breaking:** a `preUpdate` veto now blocks them and the cache synchronizer clears other nodes. `push`, `pull`, `addToSet` and `pullAll` fire each event once, with their own type (was twice, or `PUSH`). See item 31 of the migration guide.

#### The buffered store of an existing entity goes through the object mapper (MOR-177)
**Breaking:** `store()`/`storeBuffered()` of a `@WriteBuffer` entity lost or corrupted maps, lists, dates, enums and nulls, stored `@Encrypted` Strings as plain text, overwrote `@ReadOnly` fields and embedded whole `@Reference` documents (also in 6.x). It writes what the direct writer writes now; check stored data. See item 33 of the migration guide.

#### Buffered writer behaves like the direct writer (MOR-184, MOR-185, #590)
**Breaking:** `@Version` entities are written directly (documents 6.x wrote through the buffer have version 0: set it to 1), single `store`/`insert` set auto values, `isNew` is `id == null`, list order and identity are kept, and immediate writes clear the cache. See item 33 of the migration guide.

#### `@WriteSafety(level = WAIT_FOR_ALL_SLAVES)` sends `j: true` on a replica set (MOR-202)
**Breaking:** majority reads from the primary now see the write, but each write waits for a journal sync (2000 single stores: about 1-2 s before, 28 s after). On the in-memory storage engine such writes raise; use `MAJORITY` there. See item 34 of the migration guide.

#### A read that cannot be executed raises; `countAll()` no longer answers 0 (MOR-139, #211)
**Breaking:** `countAll()`, `getCount()` and the like throw `MorphiumDriverException`; `countAll(callback)` calls `onOperationError`. The InMemoryDriver refuses unencodable filter values that matched nothing before. See item 35 of the migration guide.

#### One exception model with `MorphiumException` as root (#210)
**Breaking:** driver errors are no longer wrapped in `RuntimeException` by reads or writes, `CacheSyncVetoException` is unchecked, and some unsupported operations raise `UnsupportedOperationException`. See item 9 of the migration guide.

#### End of a transaction (#602)
**Breaking:** error 251 is no network exception; `commitTransaction` throws `WriteConcernNotSatisfiedException` on a write concern error; a commit without an answer is `UnknownTransactionCommitResult` and is not repeated; `abortTransaction` ignores 251. See item 37 of the migration guide.

#### InMemoryDriver: a transaction is applied per document and announced at commit (#601)
**Breaking:** events are emitted at commit only; concurrent writes of others are kept and a conflict fails with 112 `WriteConflict`. DDL, capped inserts, user commands, `$out` and `$merge` are refused (263). A `store` that violates a unique index keeps the old document. See item 37 of the migration guide.

#### Stored numbers are read as their value or refused (#589)
**Breaking:** fractions and out-of-range numbers raise instead of being truncated or wrapped (e.g. 3000000000 into `int`); `BigIntegerTypeMapper` reads a number as its value, not as hex. An unreadable message no longer stops the delivery of the others. See item 11 of the migration guide.

#### Number mappers read every number type, and refuse what does not fit (#578)
**Breaking:** `LocalDate`, `LocalTime`, `Timestamp`, `AtomicLong`, `AtomicInteger` (also in lists and maps) read any number; a fraction or out-of-range value raises `IllegalArgumentException`. See item 11 of the migration guide.

#### A `short`/`Short` is stored as a number everywhere (MOR-084, MOR-150, MOR-173)
**Breaking:** 6.x stored a serialization blob. Fields and container elements are int32 now; old blobs are still read but not found by filters. In a `Map<String, Object>` or `List<Object>` the value reads as `Integer`: cast to `Number`. A crafted blob in a `short` field can no longer exhaust the heap. See item 13 of the migration guide.

#### Entity fields of type `org.bson.types.ObjectId` are stored as BSON ObjectId (#581)
**Breaking:** 6.x wrote a serialization blob; old blobs are still read, `SerializedBlobs.apply()` converts them. `ObjectId` works as `@Id`, in containers, `@Reference` and `@Encrypted`; `idList()` returns the `@Id` type. See item 14 of the migration guide.

#### An enum in a raw map or command is written with `name()` (MOR-162)
**Breaking:** it was written with `toString()`; a constant with a body failed. See item 16 of the migration guide.

#### A BSON binary keeps its subtype (#626)
**Breaking:** only subtype 0 is read as `byte[]` (3 and 4 as `UUID`); every other subtype, vectors among them, is `org.bson.types.Binary` in raw documents, `Object` values and untyped maps and lists, and is written back with its subtype. `byte[]` fields keep working. PoppyDB stores the subtype; upgrade the secondaries first. See item 56 of the migration guide.

#### A BSON timestamp is read as `MongoTimestamp` (#576)
**Breaking:** raw documents and `Object` values are `MongoTimestamp`, not `Long` (casts fail); `long`, `Date`, `Instant` and `LocalDateTime` fields keep working. PoppyDB stores timestamps as timestamps; `Utils.toJsonString()` writes valid JSON. See item 17 of the migration guide.

#### `Query.f`: a dotted path is translated up to a List, Map or Object field (MOR-043)
**Breaking:** the leading segments are translated now, also with `@AdditionalData`, so a filter can hit another stored field than before. See item 40 of the migration guide.

#### `findOneAndUpdate(Map)` and `findOneAndDelete()` raise a failed command (MOR-129)
**Breaking:** `null` means no match only; the read cache of the type is cleared after a failure, and `findOneAndDelete()` no longer caches the deleted document. See item 19 of the migration guide.

#### `findOneAndDelete` does not use the read cache (#605)
**Breaking:** it always goes to the server; before, it could delete a cached document by id and hand it to two clients. `@CreationTime(checkForNew = true)` and orphan removal read from the server too. See item 32 of the migration guide.

#### The id cache holds the default collection only (#588, #592)
**Breaking:** `findById` could return the document of another collection. The default cache now expires cached `idList()` results, and `MorphiumCacheJCacheImpl` fills and cleans the id cache like the default cache. See item 41 of the migration guide.

#### Read cache keys carry the value type; `asMapList()` is not cached (#579)
**Breaking:** `eq("1")` and `eq(1)` no longer share an entry, exclusion projections no longer share the full query's, so more queries reach the server. See item 41 of the migration guide.

#### `Collation.toQueryObject()` emits wire values, not enum objects (MOR-197)
**Breaking:** compare with `getMongoValue()`/`getMongoText()`. `normalization` is now sent. See item 42 of the migration guide.

#### Members with priority 0 are used (#598)
**Breaking:** drivers read `hello.passives` too, so secondary reads and `WAIT_FOR_ALL_SLAVES` include them; hide members that should serve no reads. `HelloResult` has `passives`. See item 43 of the migration guide.

#### The configured login mechanism is honoured (#505)
**Breaking:** `SCRAM-SHA-1`/`SCRAM-SHA-256` are used as configured; other values except `MONGODB-X509` raise `IllegalArgumentException`; a configured mechanism without credentials is refused. `?authMechanism=` of `atlasUrl` is read. See item 44 of the migration guide.

#### Encryption settings are read from properties and JSON; copies keep the keys (#577)
**Breaking:** ignored entries such as `credentials_encrypted` take effect, a wrong class name stops the start, a wrong value type raises `IllegalArgumentException`. `createCopy()` keeps `@Transient` settings (keys, `SSLContext`), except cache and writers. See item 45 of the migration guide.

#### `Settings.equals` compares all fields (#577)
**Breaking:** it returned `true` as soon as one field was identical; `MorphiumConfig`s with different databases or logins were equal. `@Transient` fields stay out. See item 45 of the migration guide.

#### `toString()` of `MorphiumConfig` masks secrets; `toJson()` is the export (#552)
**Breaking:** feeding `toString()` back into `createFromJson()` connects with password `***`; use `toJson()`. `@Secret` marks masked settings. See item 6 of the migration guide.

#### GraalJS is an optional dependency of morphium-core (#553)
**Breaking:** declare `org.graalvm.polyglot:polyglot` and `js` to run `$where`, `$function` or mapReduce on the InMemoryDriver; `js-scriptengine` is removed. The jars shrink from 76 MB to 11 MB. See item 3 of the migration guide.

#### logback is no longer a transitive dependency of morphium-core (#553)
**Breaking:** add an SLF4J 2 provider yourself. PoppyDB keeps logback. See item 2 of the migration guide.

#### json-simple is replaced by an own JSON parser (#553)
**Breaking:** dependency gone; `ParseException` becomes the unchecked `JsonParseException`, parsed containers are no `JSONObject`/`JSONArray`, nesting is limited to 1000. 6.x dumps and `@Encrypted` values stay readable. See item 4 of the migration guide.

#### Quarkus: built against Quarkus 4.0.1; Quarkus 3.x is not supported (MOR-116)
**Breaking:** the extension uses Jackson 3 (`tools.jackson`) and no longer works with the Jackson 2 setup of Quarkus 3. It still uses `jakarta.data-api` 1.0.0. See item 1 of the migration guide.

#### InMemoryDriver / PoppyDB: `$set` and `$setOnInsert` store documents as they are (#401)
**Breaking:** they were evaluated as expressions; `{$set: {counter: {$add: 1}}}` now stores `{$add: 1}`. Use `$inc`, `$mul` or compute in code. See item 49 of the migration guide.

#### InMemoryDriver / PoppyDB: limits as on mongod (#585)
**Breaking:** stored documents at most 180 levels (code 15; deeper old documents stay readable and repairable), aggregation results 200, dotted paths 255 dots. See item 49 of the migration guide.

#### InMemoryDriver / PoppyDB: database and collection names follow mongod's rules (#551)
**Breaking:** invalid names are refused with mongod's codes; existing data stays readable and droppable only. Reads no longer create databases or collections. Switch: `InMemoryDriver.setNamespaceChecks(boolean)`. See item 50 of the migration guide.

#### PoppyDB: server-side JavaScript is off by default (#550)
**Breaking:** enable with `--server-side-javascript true` (`PoppyDB.setServerSideJavascriptEnabled(true)`) on every node; otherwise `$where` fails with 6108304, `mapReduce`/`$function` with 31264. The embedded InMemoryDriver keeps it on. See item 51 of the migration guide.

#### InMemoryDriver / PoppyDB: server-side JavaScript follows mongod (#550)
**Breaking:** write `this.a`, not `a`, in `$where`; truthiness is JavaScript's; script errors (code 139) fail the command, also in mapReduce; `$where` only at top level or in `$and`/`$or`/`$nor`; mapReduce results keep `Integer`/`Long`, `Map`, `List`, `Date`, `ObjectId`. See item 51 of the migration guide.

#### InMemoryDriver stores the encoded form of a command (#336, MOR-127, MOR-029)
**Breaking for tests:** raw commands are encoded and decoded like on a wire driver (enum to `String`, `Set` to `List`, `ObjectId` to `MorphiumId`); unencodable values are refused before anything changes. See item 47 of the migration guide.

#### InMemoryDriver / PoppyDB: geo queries answer as MongoDB (#401)
**Breaking:** `$near`/`$nearSphere` need a geo index (error 291), sort by distance and measure in metres (GeoJSON); `$geoWithin` knows `$geometry`; `$geoNear` as MongoDB. Holes and huge polygons are refused. See item 49 of the migration guide.

#### InMemoryDriver / PoppyDB: a document operand is equal as a whole only (#401, MOR-142)
**Breaking:** `{f: {a: 1}}` found `{f: {a: 1, b: 2}}`, `{f: {}}` found and deleted everything. Now same keys, same order, everywhere (also `$pull`, `distinct`, indexes). See item 49 of the migration guide.

#### InMemoryDriver: timestamps and date arithmetic as on MongoDB (#401)
**Breaking:** `$currentDate` `timestamp` stores `MongoTimestamp`; `$add`/`$subtract` with dates give dates or milliseconds; `$to*` convert or raise 241; a failed `aggregate` throws instead of returning nothing. See item 49 of the migration guide.

#### InMemoryDriver / PoppyDB: `$type`, array operands, dotted paths, `$bits*` as MongoDB (#401)
**Breaking:** arrays compare whole and by element, dotted paths look into arrays, `$size`/`$elemMatch`/`$all`/null/`$toBool` follow MongoDB, unknown `$type` aliases raise. Some filters return other documents now. See item 49 of the migration guide.

#### InMemoryDriver / PoppyDB: a String never equals an ObjectId (#604, #401, MOR-144)
**Breaking:** as on MongoDB; before, a delete by `ObjectId` could remove the document with the String `_id` of the same digits. Raw queries, `Object` and `List<MorphiumId>` fields queried with a hex String find nothing; `findById` and `eq` on a `MorphiumId` `@Id` are converted. See item 48 of the migration guide.

#### InMemoryDriver / PoppyDB: values are compared and sorted like mongod (MOR-151, MOR-137, MOR-085)
**Breaking:** mixed types sort in BSON order (no more cast errors), null/missing sorts last descending, `byte[]` compares by content, `BigDecimal` exactly, documents field by field; indexes no longer lose equal-ordered values. See item 49 of the migration guide.

#### InMemoryDriver: update statements are rejected like mongod does (MOR-051, MOR-053, MOR-054, MOR-058, MOR-097)
**Breaking:** unknown or conflicting operators, `$inc` on a string or `null`, `$push` on a non-array, `_id` changes and writes below a scalar raise mongod's codes; a statement is atomic per document. See item 49 of the migration guide.

#### InMemoryDriver: a matchless upsert raises E11000 instead of replacing a document (MOR-030)
**Breaking:** a conditional upsert (a held lease) no longer takes over a document the filter did not match. See item 49 of the migration guide.

#### InMemoryDriver: a unique index on an array field is unique per element (MOR-098)
**Breaking:** as on mongod, an element another document holds is a duplicate key (11000). See item 49 of the migration guide.

#### Regular expressions: flags are no longer lost, options are checked like mongod (MOR-133)
**Breaking:** unknown options raise 51108, a `Pattern` with `LITERAL`, `CANON_EQ` or `UNICODE_CHARACTER_CLASS` is refused, `i` folds Unicode, only `\n` ends a line; the stored option `l` is ignored, `x` is read. A `Pattern` now sends all of `i`, `m`, `s`, `u`, `x` and matches as a regex on the InMemoryDriver. See item 38 of the migration guide.

#### Buffered writes by query carry what the direct writer carries (#590)
Collation, array filters and sort are sent; the filter is copied at the call; `preRemove` fires on the calling thread; upserts set `@CreationTime`; dotted paths work in `inc`, `unset`, `pop`.

#### Wire compression is negotiated (#503, MOR-215)
Only the configured compressor is offered and used if the server accepts it; PoppyDB compresses replies only to compressed requests. See item 46 of the migration guide.

### Added

#### Retryable writes: a write whose reply was lost is sent again and applied once (#568, MOR-278, MOR-279, PR #708)
On a replica set, a mongos or a PoppyDB, `insert`, updates and deletes of one document and `findAndModify` carry a session id and a transaction number (`lsid`, `txnNumber`; `retryWrites`, default true). If the reply is lost - the primary dies, the connection breaks, the read times out - the driver sends the write again with the same number, also to a new primary, and the server applies it once. Measured with a MongoDB replica set whose primary was killed under load: no write with unknown outcome, every counter right; before, one per writer. Still `MorphiumWriteStateUnknownException`: writes of many documents, a standalone mongod, CosmosDB, `findAndModify` on a time series collection, `$merge`, `executeAsync()` and `GenericCommand`, a PoppyDB that failed over or restarted. New driver statistic `RETRIED_WRITES`. See item 36 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

PoppyDB keeps the reply of the latest write of a session: a repetition on any connection gets it and its own write concern, a lower number is refused with 225 (`TransactionTooOld`), one whose result is not known any more with 217 (`IncompleteTransactionHistory`). Bounds: 30 minutes without use, 10000 sessions, 64 MB of replies. The ledger is not replicated; `hello` says `poppyCapabilities.retryableWrites: "primary-only"` and names the `processId`, by which Morphium repeats on the same process only. `bulkWrite` is not deduplicated. Drivers of other languages with `retryWrites=true` profit as well. Details: `docs/poppydb.md`.

#### A build checks that a Quarkus application with morphium still builds as a native image (MOR-225)
`scripts/native/check-native-image.sh` builds the native image of a small application (`quarkus-morphium/native-smoke`), starts it twice and fails if it does not start or if two processes create ids that differ in the time only (#612). The workflow `native-image.yml` runs it weekly, for a release tag and for a change of the extension. What works in a native image and what does not is in `docs/howtos/native-image.md`: zstd-jni and GraalJS do not.

#### `Query.modify()`: a mapper-aware builder for one atomic update (MOR-006, MOR-007, MOR-012, incubating)
`query.modify().set(...).inc(...).setOnInsert(...).upsert().findOneAndUpdate(ReturnDocument.AFTER)`, plus `updateOne()`, `updateMany()`, `tryFindOneAndUpdate()` (returns `UpdateOutcome`). Operators include `min`, `max`, `mul`, `rename`, `currentDate`, `push`/`addToSet` with `$each` and `PushOptions`; enum and metamodel field names work. Nothing is written before the terminal call; field names and values are mapped, `@Version`, `@LastChange`, `@CreationTime` follow. `FindAndModifyOptions` also works with raw maps; `isDuplicateKey()` tells a lost conditional upsert.

#### `LeaseManager`: leases with fencing token (MOR-099, incubating)
`tryAcquire`, `renew` (returns `LOST` if taken over) and `release`; `builder(...)` allows a key with a unique index other than `@Id`, and a generated `_id`. A lease is expired at its deadline. See `docs/howtos/conditional-writes.md`.

#### `arrayFilters` for `findAndModify`
`FindAndModifyMongoCommand`, both `Query.findOneAndUpdate` overloads and the InMemoryDriver apply them; `$[identifier]` failed before.

#### Enums can be stored by ordinal (MOR-093)
`@Enumerated(EnumType.ORDINAL)` or `objectMappingSettings().setEnumType(...)` (`morphium.enum-type`, `quarkus.morphium.enum-type`); queries and updates use the stored form, also on a path into an embedded object (#654), reading accepts both. Existing documents are not rewritten.

#### `BigDecimal` can be stored exactly with `useBsonDecimal128` (MOR-122)
By default it is still a `double` and loses precision. `ObjectMappingSettings.useBsonDecimal128(true)` writes decimal128; both forms are read. The default flips in the next major. See item 15 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### `@Embedded` records and `SingleValueMapper` (MOR-035)
A `record` with `@Embedded` works in fields, lists and maps; `SingleValueMapper.of(Email.class)` stores a one-component record as a scalar. A record as `@Entity` is partly supported, see MOR-273 below.

#### `KeyRename`: rename stored keys of embedded documents (MOR-016)
`KeyRename.in(morphium, Owner.class).at("children").snakeToCamel().apply()`; it refuses to overwrite a key. See `docs/howtos/embedded-key-migration.md`.

#### Warning for camel case translation in an `@Embedded` class only (MOR-014)
Such a class is stored in snake_case inside a camelCase owner; the mapper logs a warning (`strictEmbeddedNaming` makes it an `IllegalStateException`). New `StoredDocumentKeys.snakeCaseKeys(document)`.

#### zstd wire compression (#503)
`CompressionType.ZSTD` and `--compressor zstd` work. `com.github.luben:zstd-jni` is optional for morphium, a dependency of PoppyDB.

#### Quarkus: `MorphiumMessaging` as CDI bean and `@MorphiumMessageListener` (MOR-033)
`@Inject MorphiumMessaging` (configured by `quarkus.morphium.messaging.*`); annotated `MessageListener` beans are registered per topic.

#### Quarkus: named Morphium instances (MOR-032)
`quarkus.morphium.named."name".*` and `@MorphiumInstance("name")`, with a readiness check. Migrations, Dev Services, metrics and transactions stay with the default instance.

#### Quarkus: update timer and testing support (MOR-031, MOR-034)
New timer `morphium.operations.duration` for update operations. The testing module has `MongoMorphiumTestProfile`, `MorphiumTestSupport` and `ResetMorphiumExtension`.

#### The showcase application is an optional module (MOR-113, MOR-115)
`quarkus-morphium-showcase` (until now a repository of its own, with its history) is behind the Maven profile `showcase`; the README and pages describe 7.0.

#### Jakarta Data: `@AtomicUpdate` (MOR-021, Morphium extension)
One atomic conditional update or upsert per repository method (`where`, `set`, `setOnInsert`, `inc`, `upsert`, `@Assign`); a number return is the count, an entity is a findAndModify. See `docs/jakarta-data.md`.

#### Jakarta Data: `updateBy...` derived updates (MOR-022, Morphium extension)
`updateByStatus(status, priority)`: conditions take the first parameters, the rest are fields to set (needs `-parameters` or `@Param`). Runs as one atomic update.

#### Jakarta Data: `@Query` UPDATE and DELETE (MOR-017, MOR-018)
`UPDATE` supports `=`, `NULL`, `+`, `-`, `*`, `/` (`f = f / n`) with a number result; `DELETE FROM` is one server-side delete without entity callbacks. Unsupported clauses fail the build or repository creation.

#### Jakarta Data: ordinal parameters `?1` in `@Query` (MOR-024)
`?n` is the n-th parameter that is not `Sort`, `Order`, `PageRequest` or `Limit`; styles cannot be mixed.

#### Jakarta Data: `findFirstBy...`, arrays, `countAll()` (MOR-079, MOR-080, MOR-076)
`findFirst3By...` returns at most three; repository methods may return an array; `countAll()` works as a derived query without `By`.

#### Jakarta Data: `IgnoreCase` before an operator, repositories without a primary entity (MOR-092, MOR-077)
`findByCodeIgnoreCaseBetween` and the like work. A `@Repository` may extend nothing; lifecycle methods have any name; `DELETE` and `UPDATE` may return `boolean`; literals like `7L`, `1e3` work.

### Fixed

#### InMemoryDriver and PoppyDB: an aggregation that starts with `$group` no longer copies the whole collection first (#355, MOR-284)
The input of every pipeline was a deep copy of all documents its leading `$match` selects, which on a large collection cost seconds and a second copy of the collection on the heap (an aggregation on PoppyDB ended in an `OutOfMemoryError` that way). When the first stage after the leading `$match` is a `$group` - it only reads documents and returns new ones - it runs over the stored documents under the read lock, and only what it returns is copied before the lock is given back (an accumulator such as `$push`, `$first` or `$$ROOT` may hold on to a value of a stored document). The read lock is now held while the `$group` runs, so a write to the same collection waits for it. The answers are the same, also the id of a group by `_id` (a `MorphiumId` for a stored `ObjectId`), and a result never aliases a stored document. Other pipelines are unchanged; the `$group` spec is still interpreted per document (the second half of #355, not part of this change).

#### InMemoryDriver and PoppyDB: `listIndexes` returns all options of an index (#716)
The listing left out `weights` (it always said 1 per field), `default_language`, `language_override`, `wildcardProjection`, `bits`, `min`, `max`, `2dsphereIndexVersion`, `storageEngine` and others. As secondaries and dumps build their indexes from it, after a failover or a restore the application could no longer create its own index (85 `IndexOptionsConflict`). A text index now lists what MongoDB fills in, and these defaults equal absent options in the comparison. A 2d index with fractional bounds keeps them in a restore, and `{"$**": "text"}` is accepted again. Weights that an older version already lost in a dump or on a secondary stay lost: drop such an index and create it again.

#### InMemoryDriver and PoppyDB: a dump keeps the type of numbers (#714)
After a restart from a dump an `int` came back as a `long`, a decimal as a `double` (or an `int`-like `long`, for a whole one) and `NaN`, `Infinity` and `-0` of a `Decimal128` as a string, so the types and `dbHash` of a node changed. A dump now has `"format" : 2`: an `int` is restored as `Integer`, a `long` as `Long` (in the `int` range it is written as `5e0`), a decimal as the class the store held, with all digits and the scale. Dumps without `format` are read as before; what came from such a dump stays `Long`, also in the next one. This version refuses a dump with a newer format. 6.3 reads a small `long` of a new dump as a `double` and a decimal as a sub-document.

#### PoppyDB: a primary that is stopped or steps down hands over first (#715)
A stopped primary went on taking writes until its connections were closed: `w: 1` writes could be lost and `w: "majority"` writes got a write concern error. The `shutdown` command and `replSetStepDown` did not wait for the secondaries either. All three now hold new writes back, wait for the secondaries to catch up, step down and answer the held writes with `NotWritablePrimary` (10107), so clients repeat them on the new primary. Writes stall for that time. `shutdown()` waits at most 5 s (`-Dmorphiumserver.shutdownCatchUpTimeoutMs`), `replSetStepDown` at most `secondaryCatchUpPeriodSecs` (default 10, capped at 60), the `shutdown` command at most `timeoutSecs`; members that make no progress for 2 s are not waited for. A second `replSetStepDown` while a handover runs is refused (117). A member that stops also ends the change streams of its clients before the final dump instead of after it, and a Morphium write that was refused is not sent to the old primary again. Details in `docs/poppydb.md`.

#### PoppyDB: a secondary no longer misses the first writes of a new set (#717)
A secondary that had synced before the first write of a set and lost its connection to the primary did not get what was written until it was back, but reported itself as up to date. It now asks for all events since its sync, or syncs again if the primary no longer has them.

#### PoppyDB: a member with older data no longer wins an election (#713)
A secondary that lagged behind could be elected after a failover, most easily one with a higher priority, and writes acknowledged with `w: "majority"` were gone. A voter now refuses a candidate whose data is older than its own, as far as both followed the same leader under the same term, and no longer refuses an up-to-date candidate for its lower priority. The refusal ends after five maximum election timeouts without a leader (20 s by default, WARN in the log), so such an election can take longer than before. It needs all members upgraded; limits in `docs/poppydb.md`.

#### Explicit collations match as on MongoDB (#709)
The InMemoryDriver approximated collations with `java.text.Collator`, so most case pairs outside ASCII, `numericOrdering`, `alternate`, `caseLevel`, `backwards` and the tailorings of a locale gave other results than MongoDB. With `com.ibm.icu:icu4j` (57.1, the ICU of mongod 9.0) on the class path it compares as mongod does; PoppyDB brings it, morphium-core declares it optional, and without it the old comparison stays and one warning says so. The collation of a command now also applies to `$group`, `$sortByCount`, `$bucket`, `$lookup`, `$graphLookup`, `$merge`, the accumulators `$addToSet`, `$setUnion`, `$min` and `$max`, the update operators, `arrayFilters` and the positional `$`, which compared binary before, with or without ICU4J. `caseFirst` and `backwards` are refused where mongod refuses them, and `distinct` under a collation no longer reports 1 and 1.0 as two values. `QueryHelper.getCollator`, `BsonOrder.compare`, `evaluateExprWithCollation` and `collationKey` take or return a `StringCollator` now.

#### InMemoryDriver and PoppyDB: `bulkWrite` uses `sort`, `arrayFilters` and pipelines of an update (#711)
An `update` operation of the `bulkWrite` command (MongoDB 8.0) ignored `sort` without an error and so changed another document than MongoDB, did not pass on `arrayFilters`, and refused a pipeline as `updateMods`. It takes all three now, with `constants` and `let` as variables of the pipeline; operations of the wrong shape fail the command before the first one runs, as on MongoDB.

#### zstd-jni works in a Quarkus native image (MOR-230)
A native image with zstd-jni built, but the first use failed with `UnsatisfiedLinkError`, because the native library was not in the image. The Quarkus extension now registers the library, the runtime initialization and the JNI access that zstd-jni needs. This holds for zstd-jni up to 1.5.7-17; from 1.5.7-18 on it uses the foreign function API on Java 22+, which is not supported, and the native build logs a warning.

#### Ranges on members of lists and values of maps compare both stored forms (MOR-270)
`lt`, `lte`, `gt` and `gte` on a member of a typed list, set or array or on a value of a map (`Query`, JDQL, derived Jakarta Data methods) found nothing that `store()` had written for `LocalDate`, `BigDecimal` and the other types stored as `{value: x}`, and `gt`/`lte` were wrong at the boundary for `Instant`/`LocalDateTime`. They are now an `$or` on `path` and `path.value` (index both; positional `$` no longer works with such a condition), or compare with the exact stored form for the two date-time types. A range on a member that a mapper of the application stores as a document raises `IllegalArgumentException`; containers declared as `Object` are unchanged.

#### `@Entity` records can be read, and a write that would change the record is refused (MOR-273)
Every read of a record with a stored `_id` failed with `could not set field _id`; it works now, and so does an `@Embedded` class or record as the type of the id (which failed for entity classes, too). Writes with a preset id work, everything that would have to write a value back into the record (a `null` id, `@Version`, `@LastChange`, an unset `@AutoSequence`, `setInEntity`, `inc`, `push`, `reread`, a lazy reference) raises `IllegalArgumentException` before anything happens; write support is GitHub #116. A buffered insert of any class no longer writes the document with a server generated id when it cannot set the id on the object.

#### Jakarta Data: a literal the field can never equal is refused (MOR-238)
`number = 'x'`, `date = '2020'` or `uuid = 1` matched nothing, their negation every document (also in a `DELETE`), and `SET date = '2020'` wrote a string into a `Date` field. Such literals in `WHERE`, `HAVING`, `SET` and `@Assign(value = ...)` raise an `IllegalArgumentException` that names the field, before anything runs; parameters and `null` are not checked. A one character string compared with or written to a `char` behind a path or in a list is that character now, and `LIKE` with an enum constant uses its name, not its `toString()`. See item 80 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### Jakarta Data: every path of a JDQL statement gets the stored names (MOR-237)
Behind a list, an array or a map, in `ORDER BY`, dynamic sorts, `SELECT`, aggregates, `GROUP BY` and `@AtomicUpdate`, a path went to MongoDB as written (an array even lost its segments), so the statement matched, sorted or changed nothing when a stored name differs; `SELECT address.city` answered null and a compound `GROUP BY` over a path failed. `id(this)` is the `@Id` field. An `UPDATE` or `@AtomicUpdate` through a list or array without a position is refused: MongoDB rejects it, or writes an embedded document where the list belongs.

#### Jakarta Data: `@Find`, `@Delete` and `@By` ask for the stored names (MOR-236)
A path (`address_City`, `address.city`, through lists, arrays and maps) was sent as written or refused by `Query.f()`, so it found and deleted nothing when a stored name differs from the Java name. The names are resolved like in derived methods (names written together, `addressCity`, are no path here), `@OrderBy` and `Sort` too, and an unknown name is refused before anything runs. The Quarkus build fails for a condition parameter that has neither `@By` nor a name (compiled without `-parameters`): it was left out, so a `@Delete` ran without that condition.

#### `Query.f()` dropped the segments of a path behind a Java array
`f("parts.name")` on a field declared as `Part[]` sent `{parts: ...}`: the query asked the array field itself for the value, so a condition on it matched other documents than asked for, also for `delete()`. The rest of the path is taken as written, as behind a `List`.

#### Jakarta Data: asking an `@Aliases` field for null matched, and deleted, documents that hold the value (#710)
A derived condition on a field with `@Aliases` combined the names with `$or`, so `IsNull`, equals null, `In` with a null and ranges with a null bound were true for every document that lacks one of the keys, and `deleteByNameIsNull` removed documents that have a name. Such a condition (also a range with `IgnoreCase` that a missing field satisfies) now has to hold under every name. `IsNotNull` and `Not` with null are true if one name holds a value (they required every name and matched next to nothing), and `NotIn` with a null excludes the listed values under every name and asks for a value under one.

#### InMemoryDriver and PoppyDB: a count no longer deep-copies the documents it counts (#355, MOR-277)
The `count` command copied every matching document to throw the copies away, and `countDocuments` of the mongo shell (the aggregation `[{$match: filter}, {$group: {_id: 1, n: {$sum: 1}}}]`, also `$count`) copied the whole collection as the input of the pipeline: on a large collection that cost seconds of CPU and a copy of the collection on the heap, and a plain `countDocuments({})` ended in an `OutOfMemoryError` on the read path. The `count` command reads the stored documents under the read lock without copying them, and a pipeline whose first stage after the leading `$match` only counts (`$count`, or a `$group` by a constant whose accumulators are `{$sum: <number>}`) gets one empty stand-in per match instead of the copies; every other pipeline is unchanged. The other two parts of #355 (streaming the source of all other pipelines, compiling the `$group` spec once) are not part of this change.

#### InMemoryDriver and PoppyDB: pipeline-style updates, and a statement of the wrong shape is refused with the code of mongod (#399, MOR-276)
An `update` whose `u` is an array of stages (`$set`, `$unset`, `$project`, `$addFields`, `$replaceRoot`, `$replaceWith`, MongoDB 4.2) failed with a raw `RuntimeException` ("Update document must be a Map"); so did a `u` or `q` of any other type. The stages run on every matched document (or on the document an upsert seeds) and replace it; `_id` stays immutable (66), a stage that selects, groups or joins is refused with 72, a stage that is no document with 14, `arrayFilters` with a pipeline with 9. A `u` that is neither document nor array is answered with 9 and a missing `u` or `q` with 40414, as mongod does, as a `MorphiumDriverException`.

`FindAndModifyMongoCommand.setPipeline(...)` did nothing on the InMemoryDriver (`getPipeline()` was not read) and was sent as a field `pipeline`, which mongod does not know. It is the `update` of the command on the wire now (an `update` that is an array is read back into the pipeline), and the InMemoryDriver runs it. Setting an update document and a pipeline together is refused.

`$replaceWith` of the in-memory aggregation read a document as `{newRoot: ...}`, so `{$replaceWith: {_id: 1, z: 1}}` failed with 40228; the spec of `$replaceWith` is the expression, only `$replaceRoot` names it `newRoot`.

PoppyDB runs pipeline-style updates of the `update` command too (they failed with a `ClassCastException`), with the constants `c` of a statement and the `let` of the command. As on mongod, the shape of every statement is checked before the first one runs, an unknown or malformed stage fails the whole command, and the other errors of a pipeline are write errors, also when no document matches. The values a pipeline writes share nothing with each other, and the change stream reports such an update as `update` with `updatedFields`, `removedFields` and `truncatedArrays`, or as `replace` if that delta is not smaller than the new document; every `update` event carries `truncatedArrays` now. `findAndModify` with `remove` and `update`, with neither of them or with an `update` of another type is refused with 9, and `count` applies `skip` and `limit` on the InMemoryDriver and on PoppyDB.

#### InMemoryDriver and PoppyDB: `$unionWith` works; `Aggregator.unionWith(Aggregator)` names the collection of the inner aggregator (#337)
`Aggregator.unionWith(...)` is part of the API, but the in-memory executor answered every `$unionWith` with "Unrecognized pipeline stage name" (40324). It appends the documents of the other collection, or the result of a sub-pipeline on it, to the stream as it is: the stages before it do not touch them, the stages after it see all of them; a collection that does not exist adds nothing, a malformed specification is refused with code 9 as on mongod. `unionWith(Aggregator)` wrote the collection of the *outer* aggregator into the stage, on every driver, so it united a collection with itself; it takes the collection of the inner aggregator now.

`$unionWith` refuses an unknown field (40415), a pipeline or stage of the wrong type (14) and a refused sub-pipeline with the code of mongod, also on empty collections, and `{pipeline: [{$documents: [...]}]}` works without `coll`. `$count` refuses the field names mongod refuses (40156 to 40160).

#### InMemoryDriver and PoppyDB: `explain` of a write, `findAndModify`, `distinct`, `aggregate` or `mapReduce` plans its filter (#584)
Only `find` and `count` were planned; `explain` of the others answered the plan of an empty query (`COLLSCAN`, `parsedQuery: {}`) whatever the filter was, and did not refuse a filter that mongod refuses. The filter of the first statement of a `delete` or `update` (one document unless `multi` or a limit other than 1), the `query` of `findAndModify`, `distinct` and `mapReduce` and a leading `$match` of an `aggregate` are planned now, with their collation, and `executionStats` runs that filter. A capped collection without `max` takes inserts (pinned by a test).

Over PoppyDB the `explain` of a `findAndModify` planned a collection named after its update. The `explain` of more than one `delete` or `update` statement is refused with 16, and that of a write reports `nReturned: 0`.

#### InMemoryDriver and PoppyDB: filters, regular expressions, collations, hints and `$pull` answer as MongoDB does (#697, #584)
- An invalid filter is refused with the code of MongoDB by every command, also for a missing collection. `$comment` is ignored (it matched nothing), `$alwaysTrue`
  and `$alwaysFalse` work, `$text` needs a text index (error 27) and `count` with `$text` works.
- A regular expression no longer matches numbers, dates or booleans; a stored one is matched by the same pattern and options. `$gt` and the like with a regex are
  refused, `$regexMatch` with options in both places is 51107 (MOR-156).
- `$pull` with `$elemMatch` no longer removes document elements, only arrays among the elements (MOR-183).
- A collation MongoDB does not accept is refused; `de_AT`, `zh_Hant` and the like no longer sort as the root locale (MOR-154).
- A `hint` that names no index is refused; `{$natural: -1}` returns a `find` in reverse order (MOR-110).
- `mapReduce` applies its `limit` (MOR-201).
- `{_id: {$in/$eq/range}}` uses the `_id` index and answers in the order of the `_id` (MOR-229).
- `BsonEncoder` encodes `MongoMaxKey`, which could not be sent before.

See item 73 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### The projection of `find` and the `fields` of `findAndModify` (GitHub #701, InMemoryDriver and PoppyDB)
**Breaking.** `find` with `{_id: 0, a: 1}` answered every field of the document, only without `_id`: an `_id: 0` turned the whole projection into an exclusion.
This is in every release from 6.0.0 to 6.3.18. In 6.3.18 `findAndModify` also ignored `fields`. Both projections now give what MongoDB gives: expressions, `$slice`,
`$elemMatch`, the positional `a.$`, dotted names and paths through arrays, the order of the fields, and the inserts of a tailable cursor. What MongoDB refuses is
refused with its codes, also on a missing collection. `Query.hideFieldInProjection("_id")` did nothing, on a MongoDB server too. Details: migration guide, item 75.

#### `createIndexes` refuses what MongoDB refuses (#702)
The InMemoryDriver and PoppyDB answered ok to index specifications that mongod refuses with 2, 9, 14, 67, 68, 85, 86 or 197. Two indexes on one key that differ in `unique`, `sparse`, filter or collation are both built now. Dumps and replication are not affected. PoppyDB names the indexes of messaging collections as Morphium does. See migration guide item 76.

#### Wildcard indexes are listed with their key (#703)
On the InMemoryDriver and PoppyDB `listIndexes` answered an index on `$**` without a key, and Morphium ended in a `NullPointerException`; the indexes could not be copied to a PoppyDB secondary either. `unique`, `sparse` and `expireAfterSeconds` on a wildcard index are refused as on MongoDB.

#### `dropIndexes` drops what MongoDB drops (#699)
The InMemoryDriver and PoppyDB dropped the `_id` index on `"*"` and `{_id: 1}`, did not find an index by its keys unless it had the generated name, and refused a list of names. They answer as mongod does now, errors and codes included, and call the index on `_id` `_id_` (before `_id_1`, which is still accepted).

#### A dropped database does not come back after a restart (#700)
The dump of the InMemoryDriver and PoppyDB left the file of a dropped database, and the restore read it. The next dump renames it to `<name>.dropped` now. A crash before that dump still brings it back.

#### PoppyDB: a replication cursor is bounded by bytes, not by the number of events
Many small events reached the cap of 100000 events and killed the cursor before the flow control braked any writer. The limit is now the larger of `replay-buffer-budget` and four times `cursor-queue-budget` in bytes; with `cursor-queue-budget 0` the event cap applies as before.

#### PoppyDB: broken wire messages (GitHub #585)
Lengths are checked against the message, not the receive buffer. A compressed message that cannot be decompressed is answered with code 17 and the connection is closed. Error answers carry `codeName`; the write concern timeout (64) is named `WriteConcernTimeout`, as mongod does (was `WriteConcernFailed`). An insert that fails without an error code is no longer reported as a duplicate key (11000).

#### InMemoryDriver and PoppyDB: refused writes and compound indexes
A refused insert, and an update that matches nothing, no longer leave a new empty collection behind. `{a:1,b:1}` and `{b:1,a:1}` are two indexes, and the order of the fields survives replication.

#### The single connection driver stays closed, and the election client restarts
A heartbeat tick or a waiting `getConnection()` could revive a closed `SingleMongoConnectDriver`. After `stop()` and `start()` PoppyDB's election client sends vote requests and heartbeats again.

#### `dropCollection` raises real errors
`dropCollection(cls, collection, null)` swallowed every failure. Without a callback it now throws; a missing collection is still no error. With a collection name the class need not be an entity (`Map.class`).

#### Conditions find the members of lists and the values of maps (MOR-125, MOR-126)
`eq`, `ne`, `in`, `nin` and `not()` on a member of a list, set or array and on a value of a map did not find a custom mapped value (`Instant`, `LocalDate`, `BigDecimal`, `BigInteger`, your own mapper) or an enum in a container of `Object` that `store()` wrote. They ask for every stored form now, also in JDQL and derived queries, so `ne`/`nin` exclude more documents. An `@Embedded` value in a condition and a range with a `BigInteger` raise `IllegalArgumentException`. What is written did not change.

#### A `Calendar` is read back (MOR-126)
An entity with a `Calendar` field was stored but could not be read. Calendars are read now, in the time zone of the JVM.

#### A failed read names class and field, and no value (MOR-186)
`deserialize` failures of one field name the entity class, the field and the stored type. Messages and causes no longer contain values of the document; some exception types and texts changed.

#### Dump files of databases that differ only by case or Unicode form (MOR-214)
The InMemoryDriver and PoppyDB wrote `shop` and `Shop` to one file, and one of them was lost. On a case-insensitive file system the other database of such a pair is already gone. Names that are not plain lower case ASCII get an escaped file name now; old files are restored and renamed, never deleted. An older version reads escaped files by their content and collides again after a downgrade.

#### Dotted field names, truth and missing values, missing accumulators (GitHub #698, InMemoryDriver and PoppyDB)
**Breaking:** dotted names in `$project`, `$addFields`/`$set` and `$unset` are paths (they built fields with a dot in their name); path collisions are
refused. Every numeric zero is false. `$eq`, `$lt` and the other comparisons tell a missing value from `null`. `$mergeObjects` refuses what is no
document (40400). Fixed: `$firstN`, `$lastN`, `$minN`, `$maxN`, `$top`, `$bottom`, `$topN`, `$bottomN`, `$median` and `$percentile` in `$group`,
`$bucket` and `$bucketAuto`; `$merge` with a missing `on` field; lost field order and error codes. Details: migration guide, item 74.
**Breaking:** what MongoDB refuses is refused with its codes: a wrong number of operands or wrong parameters of an expression operator (16020, 28667 and
the codes of the operator), `$project` mixing inclusion and exclusion (31254, 31253) or without a field (51272), `$merge` `on` fields without a unique
index (51183), a wrong `n` in `$bucketAuto`, `$setWindowFields` and `$firstN` and the like.

#### Aggregation: paths through arrays and more (GitHub #697, InMemoryDriver and PoppyDB)
**Breaking:** `"$a.b"` through an array is the array of the values of its elements (was `null`), also in `$group`, `$bucket`, `$sortByCount`, `$lookup`
`let` and `$expr`; a missing value is omitted or skipped where MongoDB does so. `$unwind` no longer goes through arrays. `$group`/`$bucket` refuse
what is no accumulator. New: `$count: {}` as accumulator, `$getField`, literal documents as operands. Codes: `$densify` limit 5897900, array in a
`$merge` `on` field 51185. Details: migration guide, item 74.

#### Collection validators are enforced by the InMemoryDriver and PoppyDB (#630)
`create` with `validator`, `validationLevel` (`strict`, `moderate`, `off`, `constraint`) and `validationAction` (`error`, `warn`, `errorAndLog`) was accepted and ignored.
`create` refuses what it used to drop silently: unknown options (40415), `viewOn`, `pipeline`, `clusteredIndex` and `encryptedFields` (115) and
`expireAfterSeconds` without time series (72). `collMod` changes the rule of an existing collection (it was answered with 59). The rule is now applied to every write: insert, update, upsert, findAndModify, bulkWrite, `$out`, `$merge` and writes in a transaction. A refused document is reported
with code 121 and an `errInfo`, `bypassDocumentValidation` is honoured and, on PoppyDB with `--auth`, needs the right of `dbAdmin`. The rule is listed by
`listCollections`, moves with a rename, is dumped and restored and reaches every member of a replica set. **Upgrade all members of a replica set before you create a
validator**: an older member does not keep the rule, and it is lost on a failover to it.

A validator that cannot be enforced is refused at `create` with the codes of mongod, also a `$jsonSchema` keyword this engine does not evaluate (`dependencies`).
Two fixes of `$jsonSchema` change `find` results as well: `additionalProperties: false` no longer allows an unlisted `_id`, and `bsonType` accepts `binData` and the
other aliases with upper case letters.

#### Jakarta Data: a derived method with an unknown property deleted every document (#695)
**Breaking:** the Spring repository passed a name that no field has to the database as written, so `deleteByStatsIsNull` or `deleteByStatsNot` (a typo of `status`) deleted the whole collection. An unknown name in a condition, `OrderBy`, `@OrderBy` or a `Sort` of a derived method is refused now: Spring when the repository is created (a `Sort` on the call), Quarkus at build time or on the first call. Names are matched ignoring case, and paths into embedded objects, lists and maps (`findByAddress_City`, `findByAddressCity`) work. On an `@AdditionalData` entity unknown names are still passed as written, also in a delete. See item 68 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### Jakarta Data: a JDQL literal takes the type of the field (#695)
Integer and decimal literals beyond a `long` or `double` work for `BigInteger` and `BigDecimal` fields, `fl = 0.1` finds a `Float` field, and enum constants work for the elements of lists, sets, arrays and maps. **Changed:** an integer literal that an `int`, `short` or `byte` field cannot hold is refused; `fl > 0.1` no longer matches a stored `0.1f`; a `BigInteger` literal is compared in the form Morphium stores, so it no longer matches a number that another writer stored.

#### Jakarta Data: messages of a derived update (#695)
A refused `updateBy...` method is reported as `<method> (derived update)`, not as `@AtomicUpdate`.

#### PoppyDB: `aggregate` with `explain: true` writes nothing (#690)
It ran the pipeline, so `$out` and `$merge` wrote their target. It is answered like the `explain` command now.

#### `merge(Class, ...)` uses the given `matchAction`, `distinct` the time limit (#694)
`Aggregator.merge(Class, let, pipeline, matchAction, ...)` always merged, also with `keepExisting`, `replace` or `fail`. `Query.distinct` and `explainDistinct` ignored `setMaxTimeMS` and `defaultQueryTimeoutMS`. `Morphium.distinct(key, collectionName, null)` raised a NullPointerException.

#### `$out` and `$merge` are sent with the write concern of the target class (#687)
An aggregation used the default of the server, `@WriteSafety` had no effect, and a read from a secondary right after it could miss the result. The concern of the class given to `out(Class)`/`merge(Class)`, else of the entity of the target collection, goes out now, and the reply is awaited for its `wtimeout` on top of `maxWaitTime`.
**Changed behaviour:** such an aggregation waits for its write concern, and one the server cannot satisfy raises `WriteConcernNotSatisfiedException` (the result is written); it was ignored. `aggregate(null)` of a writing pipeline waits for the reply. See item 66 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### `Aggregator.explain()` works on mongod (#689)
It sent `explain: false` inside the explained command, which mongod refuses (code 9). `explain` is only sent when set, and `AggregateMongoCommand.explain()` leaves it and `writeConcern` out of the explained command.

#### An aggregation with `defaultQueryTimeoutMS` works on mongod (#688)
The timeout went out as `maxWaitTime`, which mongod refuses (40415), so every aggregation failed. It is sent as `maxTimeMS`, also when set with `AggregateMongoCommand.setMaxWaitTime`. As with every `maxTimeMS`, mongod counts the working time of all batches of a cursor together.

#### The typed commands keep `querySettings`, `distinct.hint` and `allowPartialResults` (#631)
`FindCommand`, `DistinctMongoCommand` and `AggregateMongoCommand` dropped these fields. They have accessors now and are sent only when set (`querySettings` needs MongoDB 9.0, older servers refuse it; there is no Query API for it). `MorphiumCursor.isPartialResultsReturned()` and, after `execute()`, the command metadata `partialResultsReturned` report partial results of a sharded cluster; `allowPartialResults` of an aggregation is only set on the typed command (`getAggregateCmd().setAllowPartialResults(true)`). The InMemoryDriver and PoppyDB ignore all of these options.
**Changed behaviour:** `Query.distinct`, `explainDistinct` and `Morphium.distinct(key, query)` send the hint of the query. A server before MongoDB 7.1 does not know it; Morphium then repeats the command without it and logs one warning. From 7.1 on a hint that names no index fails with code 2. See item 65 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### InMemoryDriver / PoppyDB: `$setUnion` and `$concatArrays` in `$group` kept only the last array (#627)
As accumulators of `$group`, `$bucket`, `$bucketAuto` and `$setWindowFields` they collect the arrays of all documents now, as MongoDB 8.1 does. A missing field is skipped, `null` or a value that is no array is error 14, the list form is error 40237 in `$group` and `$bucket`.

#### `$$IDX`, `arrayIndexAs` and the names of `$reduce` (#628)
The expression engine knows the index variables of MongoDB 8.3 in `$map`, `$filter` and `$reduce`, and `as` and `valueAs` of `$reduce`; `Expr.map`, `Expr.filter` and `Expr.reduce` have overloads for them. A loop defines only the names it declares. `$$IDX`, `$$this` and `$$value` that no loop binds are error 17276, raised when the expression is evaluated: over an empty input the InMemoryDriver answers where MongoDB refuses.

#### `Expr.subtract()` and `Expr.anyElementTrue()` could not be used against MongoDB (#691)
They sent `$substract` and `$anyElementsTrue`.

#### InMemoryDriver / PoppyDB: nested operators and a raw `$filter` could not be parsed (#692)
`{$abs: {$add: [...]}}`, `{$size: {$setUnion: [...]}}` and every other operator whose only operand is an operator, a `$filter` document (with `limit`) and a `$let` document work now. `Expr.filter` binds `$$name`.

#### InMemoryDriver / PoppyDB: `$convert` and its short forms as MongoDB does them (#629)
**Changed behaviour**, see item 70 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md): `$convert` handed values it did not know on as they were, and `$toInt`, `$toDecimal` and the others had their own rules. Now one conversion covers all types of MongoDB, with `to` as name, number or `{type, subtype}`, `base`, `format`, `byteOrder`, `onError` and `onNull`; an impossible conversion is error 241. `$toUUID`, `$toArray` and `$toObject` are new, as is an `Expr.convert` with all arguments; `JsonParser.parseStrict` refuses missing and surplus commas.

#### InMemoryDriver / PoppyDB: `$range` with step 0 filled the heap, and more wrong or unbounded operators (#696)
**Changed behaviour**, see item 70 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md). On PoppyDB one `$range` could stop the server: step 0 is refused now, and a list over MongoDB's limit of 100 MB before it is built; `$round` and `$trunc` take a place from -20 to 100 only. `$range`, `$multiply`, `$split`, `$indexOfArray`, `$objectToArray`, `$sqrt`, the logarithms and `$substr*` answer and refuse as MongoDB does. A compound `_id` of `$group` reports the error of its expression, `$setUnion`/`$concatArrays` as accumulators follow a path through an array, and `$sum`/`$avg` of a decimal and an infinite or NaN double are infinite or NaN. `Expr.multiply(Expr...)` and the shorter forms of `Expr.range` and `Expr.indexOfArray` are new.

#### InMemoryDriver / PoppyDB: null operands, number types and grouping as on MongoDB (#693)
**Changed behaviour**, see item 67 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md): a null or missing operand gives what MongoDB gives instead of a Java exception or a skipped value; arithmetic, `$sum` and the accumulators keep int, long, double and decimal; `$arrayElemAt` counts a negative index from the end; `$allElementsTrue` and `$anyElementTrue` take one array; wrong types raise errors with MongoDB's codes; `$sortByCount` groups numbers by value; `$bucket` no longer counts a missing value as 1 in `$sum`. `$arrayElemAt` out of range answers `null` where MongoDB leaves the field out. `Expr.trunc(Expr)` is new.

`Expr.parse` no longer copies the list of its builder methods for every operator; a `$project` of ten operators runs several times faster in memory.

#### The heartbeat of `PooledDriver` goes on while the connections are borrowed (#679)
With `minConnections=1` (the default) and one connection held, by a watch for example, no hello was sent: the driver warned about silent heartbeat cycles and reseeded its topology every 30 of them. The heartbeat opens a connection of its own when the pool of a host stays empty, and does not count a host whose connections are all borrowed (`maxConnections`) as silent, for up to 300 cycles. Its connections count towards `maxConnections` now.
**Changed behaviour:** the last pooled connection of a host is not closed for being idle, so `minConnections=0` keeps one connection per host.

#### The choice of a secondary ends, and `localThreshold` works (#625)
With a `localThreshold` above 0 on the driver, a read with a secondary preference looped forever, at full CPU load, when no secondary was within that time of the fastest node, the primary included. The window starts at the fastest reachable secondary now, the whole selection ends within `serverSelectionTimeout`, a dead or busy secondary does not hide the others, a busy one is no longer counted as failed (which could remove it and close its connections) and a strict `SECONDARY` never gets the primary.
**Changed behaviour:** `driverSettings().setLocalThreshold(...)` reaches the driver, it had no effect before; its default is -1 (off) instead of 15. See item 62 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### An aggregation with `$merge` does not run twice (#667)
**Changed behaviour:** it was retried like a read. Now only a send that surely did not reach the server is repeated, a lost reply raises `MorphiumWriteStateUnknownException` and an error answer, a step-down among them, comes through with its code. `$out` is retried as before. A failed `executeIterable()` of an aggregation or a `find` gives its connection back now. See item 61 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).
A write concern set on an `AggregateMongoCommand` is sent under its right name; mongod refused every such command (40415). An aggregation with `explain` that is run with `execute()` gives its connection back.

#### A command takes a new connection when its own is closed (#661)
`executeAsync()` of the admin commands (`shutdown` among them), `DistinctMongoCommand.execute()` and `DropDatabaseMongoCommand.execute()` retried on the connection they had lost, so every retry failed. All commands give a closed connection back and borrow a new one now.

#### `Morphium.exists(db, collection)` looks for the exact name (#684)
Against a server it was true when the name of another collection contained the given one (`order` and `orders`). A buffered write into such a new collection created neither its indexes nor its capped options, and `dropCollection` waited 10 seconds for a collection that was gone. `listCollections(pattern)` finds the pattern anywhere in the name with the InMemoryDriver too, as a server does.

#### `listCollections` of the InMemoryDriver and PoppyDB takes any filter (#686)
Only equality on `name` worked. Regular expressions had to match the whole name, `$in`, `$ne` and `$regex` found nothing, and filters on `type`, `options` or with `$or` were ignored. The filter is now a query on the returned documents, as with mongod. `nameOnly: true` returns only `name` and `type`, the id index is called `_id_`, and `info` holds `readOnly`.

#### Closing Morphium lets a running flush of the write buffer finish (#685)
`close()` interrupted it, the buffered writes of that flush were lost. It now waits for up to 5 seconds.

#### A buffered `dropCollection` runs where it was queued (#674)
**Changed behaviour:** the drop of a `@WriteBuffer` class ran on another thread, beside the flush: it could delete documents written after it, or run before earlier writes, which then created the collection again. Its success was reported before it was done, and a failed drop reported success and error. The flush now writes what was queued before for the collection, drops on its own thread, then goes on; the callback is called once. The guarantee holds within the queue of one class and one flush.
An index that cannot be created for a new collection now fails the buffered write, as it fails a direct one (callback called once, entry kept in `getUnresolvedWrites()`); before, the write ran and the callback got an error as well as the success.
A buffered write into a `@Capped` collection that did not exist yet always failed: the buffered writer sent `create` without the collection name.
The log of a failed bulk no longer contains the server reply.

#### `Aggregator.getCount()` does not change the aggregator (#665)
It appended its `$count` stage to the pipeline of the aggregator: a second `getCount()` against a server returned 1, and `aggregate()` afterwards returned the count document. The InMemoryDriver kept the stage after a failed run.

#### A bulk update translates the names inside a dotted path (#664)
`MorphiumBulkContext` translated single names only: `child.plainColor` was written as a new key `plainColor` beside the stored `plain_color`. The typed `add...Request` methods now resolve dotted paths as `Query.set()` does, and `addRenameRequest` translates the new name too. `addCustomUpdateRequest` stays raw.

#### The configured maximum of the async operations pool had no effect (#644)
**Changed behaviour:** async reads (`Query` and aggregation with a callback) and `queueTask` ran one after the other. The pool has `min(max, max(core, maxConnections / 4))` threads now (62 with the defaults; `core` with the `SingleMongoConnectDriver`), and idle threads end. Set `threadPoolAsyncOpMaxSize` to 1 for the old serial behaviour. `getActiveThreads()` and `getNumberOfAvailableThreads()` return 0 after `close()` instead of raising a `NullPointerException`. The messaging pools behave as before; with `threadPoolMessagingCoreSize` above 0 their maximum has no effect, which is documented now.

#### `MultiCollectionMessaging` deleted direct messages whose listener was not registered yet (#683)
A direct message for a topic without a listener was removed, by the change stream listener and by the poll at every start: with `start()` before `addListenerForTopic()`, messages that waited for an instance with a fixed sender id were lost. It stays now, as with the other implementations, and is processed when the listener is registered, or expires.

#### `MultiCollectionMessaging`: direct messages had no fallback poll, answer callbacks ran again (#682)
With change streams, a direct message or answer that the stream of the direct messages missed stayed until that stream was set up anew. It is now also polled for every `messagingFallbackPollInterval`, for topics with a listener and for awaited answers.
An answer handed to a `sendAndAwaitAsync` callback was never marked as processed, so every poll of the direct messages ran the callback again (in polling mode: every `messagingPollPause`, until the timeout). Such answers are now marked.

#### `DualChannelMessaging`: a stalled direct message stream went unnoticed (#350)
One WARN is logged when the fallback poll keeps finding direct messages that the change stream, though live, never announced. The stream is not restarted.

#### Messaging: a listener waiting for an answer could starve the answer (#619)
The answer to `sendAndAwaitFirstAnswer`/`sendAndAwaitAnswers` needed a free listener thread (with `multithreadded=false`: the thread that was waiting). It timed out when a listener waited for it and no other thread was free. The thread that receives an awaited answer now hands it to the caller itself; the `processed_by` mark is written by separate `msg-persist-*` threads. Callbacks of `sendAndAwaitAsync` still need a listener thread, see `docs/messaging.md`.

#### Messaging: a listener added during or after `terminate()` left change stream monitors behind (#645)
After `terminate()` no monitor is started any more, and `addListenerForTopic`/`addListenersForTopics` are ignored with a WARN. `MultiCollectionMessaging.start()` on a terminated instance raises `IllegalStateException` (it failed half way with a `RejectedExecutionException`). `ChangeStreamMonitor.start()`/`startAsync()` do nothing on a terminated monitor; its listeners are gone, create a new one.

#### `Query.tail()` against a server does not end silently (#676)
**Changed behaviour:** `maxWait` was sent as `maxTimeMS` of the `find`; mongod added up its working time over all `getMore`s, ended the cursor with an error, and `tail()` returned as if nothing had happened, after polling without pause. `maxWait` is now the wait of one `getMore` on the server (at most 10000 ms, 0 or less: 10000), and the tail goes on until the callback vetoes, the server closes the cursor or Morphium is closed. An error answer raises `MorphiumDriverException`, a missing answer `MorphiumDriverNoReplyException`. `GetMoreMongoCommand` sends `maxTimeMS` (it sent `maxTimeMs`, which no server reads); the InMemoryDriver honours it. New: `Morphium.isClosed()`.

#### A tailable cursor of the InMemoryDriver delivers every inserted document (#675)
Documents written between two `getMore` calls were lost, updates of existing documents were delivered as new ones, and two tails on one driver could read each other's answers. A cursor now keeps one subscription from its `find` until it is killed or its connection is given back; with more than 100000 unread documents it ends with error code 136 (`CappedPositionLost`), see `docs/inmemory-driver.md`.
A change stream or tail that starts in the moment in which the last one on the same collection ends is registered now; it could get no events at all (InMemoryDriver and PoppyDB).
PoppyDB applies the whole filter and the collation of a tailable `find` to documents that are inserted later. It compared for equality only, so a filter with an operator (`$gt`, `$in`, `$or`, ...) got nothing after the first batch.

#### A tailable cursor of PoppyDB delivers exactly what was inserted (#677)
Documents inserted while the cursor was opened were lost; refused documents were delivered, and documents written by upsert, `findAndModify`, `bulkWrite`, `$merge` or replication were not. The cursor now subscribes to the inserts together with its `find`. A `getMore` honours `batchSize` and the maximum BSON size.
**Breaking:** a cursor the server ends (overflow 136, failed filter or re-sync 175) fails its `getMore` instead of looking exhausted; a waiting `getMore` fails with 237 after `killCursors` and with 11600 at the shutdown. `WatchCursorManager.createTailableCursor`, `registerTailableCursor`, `onTailableDocument` and `notifyTailableCursors` are gone; `openTailableCursor` replaces them.
The shutdown of a node no longer takes 5 seconds longer when a `getMore` with a long wait was open (change streams too).

#### `Aggregator.out(String)` and `out(Class)` work against MongoDB (#681)
They sent `{$out: {coll: "name"}}`; mongod requires a `db` in that form and refused every such aggregation (40414). They send `{$out: "name"}` now, the output goes into the database of the aggregation.

#### InMemoryDriver / PoppyDB: `$out` and `$merge` are only accepted as the last stage (#660)
A pipeline with one of them in the middle ran, and the later stages saw no documents. It is refused before the first stage now, `explain` too, with mongod's codes: 40601 (not the last stage), 40600 (in `$facet`), 51047 (in `$lookup`), 31441 (in `$unionWith`).

#### InMemoryDriver / PoppyDB: TTL indexes (#666)
Dropping an index that began with the same field could switch off the expiry, and only one TTL index per collection was used. All TTL indexes count now, a document expires with the earliest one that covers it. **Changed behaviour:** a compound index with `expireAfterSeconds` is refused with error 67 (`CannotCreateIndex`) as on mongod; one that a dump or an older node brings along is created without TTL. New: `InMemoryDriver.storeAsReceived()`.

#### PoppyDB: the first batch of a tailable cursor honours `batchSize` and the reply size (#680)
It held every matching document, above `maxMessageSizeBytes` for a large collection. It has at most `batchSize` documents (101 without one) and stays below the maximum BSON size; the rest comes with the `getMore`s, before later inserts. A tailable `find` with `singleBatch` is refused (PoppyDB and InMemoryDriver).

#### Capped collections of the InMemoryDriver and PoppyDB are capped on every member and report their evictions (#659)

A secondary of a PoppyDB replica set held a plain collection, which grew without limit. The options are replicated now (expanded `create` event, initial sync, index
sync) and are part of a dump. Evictions are `delete` events, as on mongod; secondaries apply them instead of evicting on their own. Eviction happens after the insert,
so documents of a batch that do not fit are reported as inserted and deleted. An upsert evicts too, it did not before. `create` answers as mongod: `capped` without `size` fails with 72 (it failed with a
`NullPointerException` on insert), another collection of the name with 48, the same capped collection is ok. `max` can be left out.

#### `$out` and `$merge` run on the primary only (#655)
An aggregation with `$out` or `$merge` goes to the primary, whatever read preference is configured. A PoppyDB secondary refuses it and `collMod` with `NotWritablePrimary` (10107); it used to write the result into its own data only.

#### InMemoryDriver / PoppyDB: an ignored index request has no effect (#656)
`createIndexes` with `expireAfterSeconds` for keys that already have an index created nothing, but documents were deleted all the same. Such a request changes nothing now and logs a WARN; drop the index first to change it.

#### Configuration: `messagingClass`, empty lists and JSON errors (#657)
`messagingSettings().setMessagingClass(...)` was ignored. A class other than the default is what `createMessaging()` returns now, and it is part of `toJson()` and `asProperties()`. **Check such an entry before you upgrade:** `SingleCollectionMessaging` and `MultiCollectionMessaging` nodes do not reach each other. `[]` or an empty value for a list such as `hostSeed` is an empty list, and `createFromJson()` throws `JsonParseException` for a syntax error.

#### Retries, transactions and `explain` (#658)
`PooledDriver.isCapped()` no longer multiplies its retries and gives its connection back once, not twice. A transaction statement that PoppyDB held back when the primary stepped down is answered with `TransientTransactionError`. `explain` on the InMemoryDriver and PoppyDB no longer fails while documents are written.

#### Java serialization blobs are read and written within limits (MOR-180)
With `objectSerializationEnabled` on, a blob of a few bytes could make Morphium allocate gigabytes. A blob is refused with an `IllegalArgumentException` if all its arrays together have more than `objectMappingSettings().setJavaSerializationMaxArrayLength(...)` elements (default 16 777 216), if its objects are nested deeper than `setJavaSerializationMaxDepth(...)` (default 200) or if it is larger than 16 MiB. Writing applies the same limits, so nothing is stored that could not be read again.

#### A `java.sql.Timestamp` written as a BSON date is read back (MOR-124)
The mapper stores a `java.sql.Timestamp` as a long, a raw map (`BsonEncoder`) writes it as a BSON date, and reading the raw-written document failed with "Deserialization failed for field". `TimestampMapper` reads both forms now (a BSON date, and every number type as before); the form the mapper writes does not change. A typed filter still does not find a raw-written date and a raw filter not a mapper-written long; which form to write is the open decision MOR-235, the gap stays in `known-gaps.tsv` for exactly those cells.

#### An `Optional` field is refused by the mapper with the class and the field (MOR-147)
`store()` of an entity whose field held an `Optional` failed in the driver with "Error sending Request: Unhandled Data type: java.util.Optional" and named neither class nor field. The mapper refuses `Optional`, `OptionalInt`, `OptionalLong` and `OptionalDouble` values now with an `IllegalArgumentException` that names both. An `Optional` field that is `null` is stored as before (not at all). `Optional` is listed as not supported in the developer guide; supporting it as a stored form is not part of this change.

#### The cache housekeeper no longer stops its expiry pass at an entry it cannot process (MOR-208, MOR-206)
The pass removes the objects of an expired cached result from the id cache one by one; an element without a readable id threw, the exception left the whole pass, and that entry and all entries after it stayed in the cache until the next pass, which failed at the same entry again. A failing element is logged now and the entry is removed anyway. `asMapList()` of a cached entity (MOR-206) was already served from the database and not from the cache since #579; a test pins that a write is seen.

#### `insert(List)` reports every entity as new, once per call, and the buffered writer splits a list by class (MOR-193)
The direct writer took `isNew` of the storage listeners from the id: an entity with a preset id was reported as not new in `preStore` and `postStore`, although an insert always creates. It is `true` for every entity now. `onOperationSucceeded` was called once per class of the list; it is called once per `insert(List)` call with the whole list. The buffered writer routed `insert(List, callback)` through `store` (so the same preset-id entity was reported as changed) and wrote a list of several classes into the collection of the first one; it inserts each class into its own collection now. **Breaking:** with an entity whose id is already stored, a buffered `insert(List)` is a duplicate key error like every other insert; it overwrote the stored document before. Use `store` for that.

#### InMemoryDriver and PoppyDB: a range with a sort and a limit reads only the entries it needs (MOR-161)
A find whose filter is a lookup or a range on the index that serves the sort first collected the whole range into a list and then read it again lazily: `counter > x`, sorted by `counter`, limit 10 read the tail of the index to its end (575 us at 40000 documents, growing with the collection). The range is read lazily now (107 us). A find or store by `_id` does not grow with the collection since MOR-181 (measured again: 11 us at 40000 documents).

#### InMemoryDriver: `distinct`, `$literal` and constants in `$addFields` answer like mongod (MOR-155)
`distinct` dropped a stored `null`; it is a value of its own now, a missing field is still none. `{$literal: v}` evaluated `v` (`"$f"` was read as a field, a document failed with "could not parse operation literal"); it is the value as it is now. A constant in `$addFields` / `$set` (a number, a text, a boolean, `null`, a list) was ignored; it is the value of the field now, and a dotted name writes into a document. The elements of a list in `$project`, `$addFields` and `$group` are expressions (`[1, "$f"]`). `createIndexes` with `unique` over duplicates is refused with code 11000 on both drivers; a test pins it.

#### `@Encrypted` fields of type `short` and `Short` (MOR-178, #651)
Such a field holds the encrypted number, as in 6.x. The other form that 7.0 snapshots wrote is still read.

#### Failures that were swallowed now reach the caller (MOR-157)
`Aggregator.aggregate(callback)` and `aggregateMap(callback)` on the wire drivers logged a failed command and never called the callback, so a caller that waited for the answer waited for ever; `onOperationError` is called now (the InMemoryDriver already did). `Query.complexQueryOne(Map)` raised a `NullPointerException` without a sort. `AtomicBooleanMapper` read anything but a boolean as `false`, `BsonGeoMapper` answered `null` or raised a `NullPointerException` for a value that is no GeoJSON document; both raise an `IllegalArgumentException` that names the value now.

#### JDQL: the literals `true` and `false` are operands everywhere (MOR-174, MOR-227)
`WHERE x >= true` (and `>`, `<`, `<=`) ignored the literal and compared with null, so it matched the rows whose field is null; `x IN (true)` and `x BETWEEN false AND true` were refused with "neither a parameter nor a literal". `true` and `false` are boolean operands in every place that takes an operand now, and a boolean is compared with booleans only, `false` before `true`, as mongod does: a string, number, enum or date field has no match. `x LIKE true` stays what it was (the pattern is the text `true`, as for the parameter `?1` with `true`). Test: `JdqlBooleanLiteralTest`; the version differential against 6.3.17 has no row without a reason.

#### `CREATE_ON_STARTUP` creates the indexes of collections that do not exist yet (#615)
Since 6.2.0 an entity whose collection did not exist was skipped, so a new database got no indexes, unique ones included. All entities with `@Index` now have them after the start, and `IndexCheck.CREATE_ON_WRITE_NEW_COL` with `CappedCheck.CREATE_ON_STARTUP` creates the indexes of the capped collections it creates. With `CappedCheck.CREATE_ON_WRITE_NEW_COL` collections with capped, validator, comment or collation settings are created at startup too. One failing index no longer costs the entity its others. See item 53 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### `dec` with a map subtracts; `inc` map keys and dotted paths are translated (MOR-060, MOR-061, MOR-062, #424)
**Breaking:** `dec(Query, Map)` and `dec(Map, Query)` added the amounts; remove negated workarounds. `inc` maps and `set`/`push` on dotted embedded paths wrote Java names; `Query.dec` with a `Number` keeps the type. See item 18 of the [migration guide](https://github.com/sboesebeck/morphium/blob/v7.0.0/docs/howtos/migration-v6-to-v7.md).

#### Jakarta Data: the JDQL parser refuses a bad operand (MOR-075)
**Breaking:** `id == :id`, `price >> 5` or `:id garbage` matched nothing and now raise `IllegalArgumentException`; `DELETE`/`UPDATE` statements require a parameter or literal. Bare enum constants (`status = PENDING`) still work. See item 39 of the migration guide.

#### Jakarta Data: `@Update` throws `OptimisticLockingFailureException` (MOR-025)
**Breaking:** for a missing entity or stale version, instead of `IllegalStateException` or `VersionMismatchException`. See item 39 of the migration guide.

#### Jakarta Data: dynamic sorts add to the static order (MOR-081, MOR-087, MOR-086)
**Breaking:** `Sort`/`Order` parameters no longer replace `ORDER BY`/`@OrderBy`; several count. Derived and `@Query` methods return working `CursoredPage`s. See item 39 of the migration guide.

#### Jakarta Data: derived queries convert a String id (MOR-132)
**Breaking:** `Not`/`NotIn` with a String id matched everything (`deleteByOwnerNot` deleted all). The id is converted now; legacy String values in a `MorphiumId` field are no longer found. See item 39 of the migration guide.

#### Jakarta Data: `@Is`, `Restriction` and `@First` are refused (MOR-019)
**Breaking:** with Data 1.1 they ran as an equality; the build or repository creation fails now. See item 39 of the migration guide.

#### `@Version(fieldName = ...)` uses one stored name (MOR-044)
**Breaking:** `store()` wrote the Java name, filters used `fieldName`. Old documents read version 0: rename the field or drop `fieldName`. See item 12 of the migration guide.

#### Query API: `nearSphere` maximum and `polygon(Polygon)` (#401)
**Breaking:** the maximum distance was dropped; it applies now. `polygon` sends the points of the one ring and throws for more than one. See item 40 of the migration guide.

#### Mapper: legacy container elements are read by their declared type (MOR-134)
**Breaking:** e.g. a `{type: "instant", ...}` element of `List<Instant>` came back as a map. An element the mapper cannot read now raises instead of staying raw. See item 22 of the migration guide.

#### Native images: ids are unique across processes (#612)
Processes started from the same native image could create the same `MorphiumId`s: machine id and counter start were determined when the image was built. They are determined with the first id of the process now.

#### Native images: a Quarkus application builds without GraalJS and zstd-jni (#613)
The build stopped at a static `SecureRandom` and at references to the optional libraries. `@Reference(lazyLoading = true)` still does not work in a native image.

#### `PooledDriver.close()` does not wait for a heartbeat cycle that is still to come (#614)
A first heartbeat cycle that finished very fast replaced its successor in the bookkeeping of the driver. `close()` then waited up to 10 seconds for the successor, and the driver could start a second heartbeat.

#### A running watch no longer blocks other watches and async queries (#618)
`watchAsync` and `watchDbAsync` ran the watch on the async operation pool, which effectively has one thread: the first watch blocked every further watch and async query. Each watch now runs on a daemon thread of its own (`morphium-watch-<n>`), so watches run side by side, and each holds one connection of the `PooledDriver` for as long as it runs. `getActiveThreads()` no longer counts them. `close()` ends the watches without waiting 5 seconds for them, and a watch started after `close()` throws `RejectedExecutionException`. `watchDbAsync(String, ...)` now applies its pipeline, and `watchDbAsync(boolean, AtomicBoolean, ...)` now stops with the flag passed in and returns it. See the [migration guide](docs/howtos/migration-v6-to-v7.md#54-async-watches-run-on-threads-of-their-own-618).

#### Jakarta Data: query corrections (MOR-082, MOR-083, MOR-088, MOR-089, MOR-090, MOR-091)
AND binds stronger than OR; quoted text is literal; `NOT BETWEEN`, `NOT LIKE`, `IN` lists work; `SELECT field` returns values; `COUNT(THIS)`; one-character literals match `char`; enums in `Not`/`In`/ranges; several ORs narrow each other.

#### The writer marshals nested values, `pullAll` pulls (MOR-042)
Nested sets, arrays and maps with embedded objects work; `pullAll` sent `$pull` of the whole list; `set(Enum, ...)` uses `name()`.

#### `or()` and `nor()` build the right query (MOR-067)
A query with both matched nothing.

#### Upserts keep repeated predicates and seed one-branch `$or` (MOR-037, MOR-056, MOR-057, #435)
Flattening `$and` no longer drops a predicate on a repeated key; the InMemoryDriver seeds a single-branch `$or` and no longer shares the caller's map.

#### InMemoryDriver: `$inc`, `$mul`, `$min`, `$max`, `$addToSet` follow mongod (MOR-055)
Overflow widens instead of wrapping, mixed types compare instead of throwing, numbers compare by value.

#### InMemoryDriver: `$pull` with a document condition matches like a query (MOR-179)
Conditions with operators or dotted keys matched nothing.

#### `Morphium.currentDate` and `setEnum` (MOR-004, MOR-048, #413)
`currentDate` was wrapped in `$set` and did nothing; `setEnum` wrote `null` to every field.

#### `findOneAndUpdate` upsert: `_id` inside `$and` (MOR-003)
No generated `_id` is added when the filter pins it, which failed with code 66.

#### Access time, `short` and `char` fields (MOR-052, MOR-078, MOR-150)
`@LastAccess` is stored in the field type; a `char` and a primitive `short` written by 6.x can be read back.

#### InMemoryDriver: `findOneAndDelete`, `$merge` and `explain` (#608)
`findOneAndDelete` and `$merge` are atomic per document. PoppyDB `explain` of `delete`, `update` and the like names the real collection.

#### Query and cache: `get()`, collation and clear races (MOR-200, MOR-203, MOR-207)
`get()` no longer gives a later `asList()` one document; the cache key contains the collation; `getFindCmd()` sends it (`get()`, iterators, `idList()` ignored it); a concurrent clear no longer yields `null`.

#### InMemoryDriver, PoppyDB: collations (MOR-196, MOR-197)
A query with a collation is a collection scan (slower, but complete: indexes missed documents); `aggregate`, `findAndModify`, `distinct`, `explain` and `mapReduce` use it. `$expr` honors it only for top-level comparisons.

#### Drivers: connections and primary (#586, #587, #487)
`maxConnections` 1 with `minConnections` 0 works; a primary read gets a second chance; a restarted primary of the same name is accepted and found again.

#### Driver: `wtimeout` above `maxWaitTime`, standalone, compression (#596, MOR-068)
The driver waits `maxWaitTime + wtimeout` for a write with a `w` other than 0 or 1; `SingleMongoConnectDriver` works with a standalone and releases its connection after a rejected bulk; a compressed `w: 0` write keeps `moreToCome`.

#### Idle connections and reporting once (#293, #394)
A dead idle connection is replaced before a write. A failed writer operation runs and is reported once (with `retriesOnNetworkError` above 1 it was repeated, possibly writing twice).

#### `Query.tail()` ends its cursor cleanly (#591)
Cursor killed on abort, id 0 ends tailing; the InMemoryDriver keeps a tailable cursor on timeout.

#### `driverClass` in `MorphiumConfig` selects the driver
It silently used the `PooledDriver`; an explicit `driverName` is now read with the config prefix.

#### `JavaScript` with scope, `@Encrypted` null and NaN (#603, #611)
Code with scope was encoded with a wrong length. Null list elements and NaN/Infinity in `@Encrypted` values are read; the InMemory dump marks NaN/Infinity.

#### OP_MSG checksum is verified (#504)
A wrong CRC-32C was accepted silently; it now raises `OpMsgChecksumException` and closes the connection.

#### Aggregation: operators with one operand no longer depend on the JVM
`{$max: "$arr"}`, `$avg` and similar gave the array, its largest element or a `ClassCastException`, depending on the JVM; now as on mongod.

#### Shutdown (#574)
`PoppyDB.shutdown()` waits 10 s at most; async tasks after `Morphium.close()` are refused with `RejectedExecutionException`, and `close()` is safe to call concurrently.

#### PoppyDB: write concern around startup and failover (#609, #597, #600)
A new primary no longer gives up after 100 ms, waits no longer skip `w > 1` (they end with `writeConcernError` 189), and a secondary acknowledges only after its initial sync.

#### PoppyDB: change events and transactions (#607, #599, #602)
Events are numbered in write order (secondaries could keep old state); in server mode a throwing subscriber ends its stream with `ChangeStreamHistoryLost`. A commit is applied as a whole on secondaries and waits for its write concern. Transactions belong to the session, not the connection, live 60 s, at most 32 (246).

#### InMemoryDriver / PoppyDB: watch performance (#607)
Writes with a watcher no longer wake every watch thread.

#### PoppyDB: replication cursor capacity (MOR-181)
Replication cursors use `replay-buffer-events` (100000), not `cursor-queue-events`; if you raised or lowered those, set `replay-buffer-events`. A lone `_id` index now serves `_id` equality. See item 52 of the migration guide.

#### PoppyDB and InMemoryDriver: `renameCollection` (#569)
It renames the given collection, across databases, refuses an existing target without `dropTarget`, and replicates. Do not rename while members run 6.x.

#### PoppyDB: errors are answered with codes (MOR-069, MOR-070)
Refused find, count, distinct, update and delete carry mongod's `code`/`writeErrors`; ordered writes stop at the first error.

#### InMemoryDriver / PoppyDB: dumps, restore, `$out` and too deep documents
A too deeply nested dump file no longer ends the restore, a refused `$out` keeps its target, a too deep reply is answered with code 15, and concurrent writes no longer lose a new database's collection.

#### PoppyDB: idle peer connections log no daily error (#502)
`SingleMongoConnectDriver.setHeartbeatEnabled(false)` redials on demand; no wire change.

#### PooledDriver: two connections with the same local port are both tracked (#617)
Borrowed connections were keyed by the local port, which two connections to different hosts may share: a connection in use could be handed out a second time, from the wrong host's pool. **Breaking:** `getBorrowedConnections()` returns `Map<MongoConnection, ConnectionContainer>`. Commands that swap their connection on a retry, and some error paths, now give back the connection they hold. See item 55 of the migration guide.
A write whose retry found no new primary, and a full sync of a PoppyDB secondary, gave their connection back twice; both do it once now. `explainMapReduce` gave its connection back before using it and always failed.

#### SingleMongoConnectDriver: only the holder gives the connection back (#623)
A late or second release could free the connection while another thread held it. `getConnection()` now ends its wait with `MorphiumDriverException` when the thread is interrupted, and keeps the interrupt flag.

#### Messaging: a failing poll ended the poll task of `MultiCollectionMessaging` for good (#620)
A throwable is logged (WARN once per failure period, without message contents) and the poll is repeated; claim and exclusive lock of an affected message are released, also when its listener was removed meanwhile.

#### Messaging: change stream monitors and threads survived `terminate()` (#621)
The lock monitor of `StandardMessaging` and `DualChannelMessaging` is terminated, also one that was started while `terminate()` ran, and so is the DM dispatcher of `DualChannelMessaging`.

#### Messaging: tasks rejected during shutdown were retried forever (#622)
A rejected task runs once for its cleanup. No listener or answer callback is started after `terminate()`, and `MultiCollectionMessaging` releases the exclusive locks of queued messages.

#### Messaging: callers waiting for answers ignored `terminate()` and interrupts (#624)
`sendAndAwaitFirstAnswer` and `sendAndAwaitAnswers` return the answers that have arrived, or throw `SystemShutdownException` if there is none; an interrupt ends the wait. `morphium.close()` ends the messaging instances, too. See item 57 of the migration guide.

#### InMemoryDriver, PoppyDB: a unique index on existing duplicates is refused (#616)
`createIndexes` succeeded, and every later read and write of the collection raised `E11000`. It now fails with 11000 (`DuplicateKey`) and registers nothing, none of the other indexes of the same command either; in a transaction the commit fails without `TransientTransactionError`. Such an index in a dump is not restored: create it again once the duplicates are removed. A secondary that cannot build an index creates the others and retries with every index sync. Log messages about such errors no longer quote values. **Breaking:** see item 58 of the migration guide.

## [6.3.18] - 2026-12-14

### Fixed

#### Expr / InMemoryDriver: the 15 MapOpExpr operators compute their result instead of returning their own JSON shape (#400)
`$reduce`, `$zip`, `$switch`, `$dateFromString`, `$dateToParts`, `$dateToString`, `$trim`/`$ltrim`/`$rtrim`, `$regexMatch`/`$regexFind`/`$regexFindAll`, `$replaceOne`/`$replaceAll` and the `$project` expression form inherited `ValueExpr.evaluate()`, so every in-memory pipeline or `$expr` query using them silently got the operator's query document as its value. Each now evaluates with mongod's semantics (null handling, `$$value`/`$$this` in `$reduce` without leaking into the caller's context, `useLongestLength`/`defaults` in `$zip`, `$switch` failing without a matching branch or default, mongod's whitespace set for the trims, code-point `idx` in `$regexFind*`, literal `$replaceOne`/`$replaceAll`, the `$dateToString` format specifiers and default format, `onError`/`onNull` of `$dateFromString`). `Expr.parse` now also reads mongod's named-parameter document form of these operators (`{$dateFromString: {dateString: ..., format: ..., timezone: ..., onError: ...}}`), which ended in "could not parse operation ..."; an absent parameter stays absent, an explicit `null` stays a value. Invalid regex options are rejected instead of ignored. `$dateToString` now writes its operand as `date` (was `dateString`). Pinned in `ExprMapOpOperatorTests` and `ExprNamedParameterTests`.

## [6.3.17] - 2026-11-24

### Fixed

#### PoppyDB: write-concern waits of a former primary no longer block the answers of all later writes
After a leader change back to the same node, every `w>=2` write on it timed out for minutes (prod bus, 2026-11-20 and 2026-11-23; ended only by a restart or once the queue had drained). A `w>=2` write waits for its acknowledgement on the fixed command pool (2 x cores) and keeps the `ReplicationCoordinator` it was written under. When the node lost leadership the coordinator was dropped but the waits were not: no secondary reports to that instance any more, so each one held a pool thread for its full timeout (10 s), counted from the moment it got a thread. The writes of the next leadership queued behind them and got their answers only after the backlog - 24 threads x 10 s = 144 timeouts per minute. `ReplicationCoordinator.close()` now ends all waits on a coordinator when the node steps down, and the timeout counts from the write, so a wait that expired in the queue returns at once. Pinned in `ReplicationCoordinatorCloseTest`.

#### PoppyDB: a write-concern wait no longer occupies a thread (#529)
The entry above removes one backlog, not its cause: every unacknowledged `w>=2` write held one of very few command-pool threads for its whole `wtimeout`, so any pause in acknowledgements (a slow or re-syncing secondary, a network hiccup) queued every other `w>=2` write behind it. The wait is now a registered callback, completed by a progress report, a single shared timer or the step-down, and the command pool is gone. A wait released by a step-down (or shutdown) is answered at once as `writeConcernError` code 189 (`PrimarySteppedDown`) with `ok: 1` - not a top-level not-primary error, because the write was applied and drivers re-send on those; the Morphium driver re-sends on neither 64 nor 189. Idle secondaries now report every 5 s once their initial sync is done, so the primary keeps counting them as live, and `serverStatus.writeConcernWaits` shows current waits and outcome counters that survive leader changes.

#### PoppyDB: replica-set members are no longer rejected by the client connection limit (#530)
Members connect to the same port as clients, so a node held at `--max-connections` by a client reconnect storm also turned away its own set (replication, progress reports, election traffic). Connections from the address of a seed host now count as member connections with their own cap of 256 (overflowing into free client slots, so a node never admits fewer connections than before); `--max-connections` applies to all others. The rejection log is rate-limited (one WARN, then a summary per 10 s), and `serverStatus.connections` adds `members` and `rejected`.

## [6.3.16] - 2026-11-04

### Fixed

#### Driver: a write re-sent after a lost reply no longer fails with E11000 on its own `_id` when stored through `Morphium.store()` (#487)
The lost-reply reconciliation from 6.3.10 (`InsertMongoCommand.reconcileWriteErrorsAfterNetworkRetry`) compared the document's `_id` with the `keyValue` of the duplicate-key error by `equals`. The object mapper serialises a `MorphiumId` field as a bson `ObjectId`, the reply decodes to a `MorphiumId` - two classes that never compare equal, so for every entity written through the writer the reconciliation was a no-op: a node that hangs for a few seconds (frozen process, `docker pause`) made the first write time out, the retry collided with the committed first attempt, and `store()` reported `Failed to write: 1 - ... E11000 duplicate key error` for a document that is in the collection. Only hand-built `InsertMongoCommand` documents with a `MorphiumId` (the unit test's shape) ever matched. Ids are now compared by their 12-byte value across `MorphiumId`, `ObjectId`, hex string and `byte[]`. The InMemoryDriver's (and therefore PoppyDB's) duplicate-`_id` write error now carries mongod's `keyPattern`/`keyValue` and names the index in `errmsg` (`... index: _id_ dup key: { _id: ... }`); an answer that only names the key in the message (older servers) is attributed by document position. Found while reproducing #487 with a SIGSTOPped single-node mongod and PoppyDB; pinned in `InsertRetryDuplicateKeyTest` and `InMemoryDriverOrderedInsertTest`.

#### Driver: a write queued for the primary that dies mid-wait is retried on the new primary instead of failing
`borrowConnection()` threw a plain `MorphiumDriverException` ("Host … was removed while waiting for a connection") when the heartbeat evicted the node a caller was queued for. A `store()` issued during a failover therefore failed a few hundred milliseconds after the new primary was elected (`FailoverTests.pooledDriverPrimaryChangeTest`). The exception is now `PooledDriver.HostRemovedException`, a `MorphiumDriverNetworkException`, and `selectPrimaryConnection` catches it, forgets the dead primary and re-selects within the same server-selection budget. The "No such host" case takes the same type; its message is unchanged because `ChangeStreamMonitor` classifies it by text.

## [6.3.15] - 2026-10-21

### Fixed

#### PoppyDB: a resume whose replay does not fit the cursor queue is answered `ChangeStreamHistoryLost` instead of looping kill/resume
A client that fell more than one queue (10,000 events or the byte budget) behind was killed, resumed with its last token, got the whole backlog replayed into the fresh cursor, overflowed again - one kill per second, no events delivered, the primary's heap spent on replays. The replay-backlog gate that answers 286 up front existed only for the replication watch and only checked bytes. `MongoCommandHandler.replayBacklogGate` now covers every resume by a PoppyDB `_data` token and checks events and bytes; a client stream is judged by its own namespace (`InMemoryDriver.estimateReplayBacklog`). Every gate reply's `errmsg` starts with `ChangeStreamHistoryLost:` so `ChangeStreamMonitor` discards the token and starts fresh. Pinned by the client cases in `ReplayBacklogGateTest`.

#### PoppyDB: cursor-kill log lines name namespace and client
`cursor 1174 (geniosMessageBus.msg client 10.101.6.13:51736)` instead of a bare cursor id, for the count-cap, byte-budget and global-budget kills; `replication watch of <member>` for a secondary.

### Added

#### PoppyDB: `cursor-queue-events`
The per-cursor event count cap (previously a constant 10,000) as an option: `--cursor-queue-events <n>` / config key `cursor-queue-events`, default 10000, `>= 1`. The replay-backlog gate uses the same value.

### Changed

#### `listDatabases()` throws when the driver is not connected instead of returning `null`
`DriverBase.listDatabases()` answered `null` for "not connected" - indistinguishable from "there are no databases". The method already declares `MorphiumDriverException`, so every call site was forced to null-check an API that can simply say what is wrong; `Morphium.listDatabases()` inherited the problem one layer up. Not being connected is a normal transient state (startup before primary discovery, a pool drained during a failover, connections the server just dropped), but it is not an empty result, and a caller that printed the list or counted it saw a plausible-looking nothing instead of the outage. It now throws `MorphiumDriverException("Not connected - cannot list databases, no connection to <seed> yet")`, and a reply that carries no document raises `MorphiumDriverNoReplyException` instead of NPE-ing on `res.get("databases")`. Callers that already treat the checked exception as an error (`BasicAdminTests.getDatabaseListTest` asserts non-null, the PoppyDB restore tests assert contents) need no change; code that relied on the null short-circuit must now catch the exception, which is the point of the change. Covered by `PooledDriverDroppedConnectionTest.listDatabasesOnADisconnectedDriverThrowsInsteadOfReturningNull`.

### Fixed

#### `WAIT_FOR_ALL_SLAVES` on a one-member replica set writes `w:majority`, so the entity's own majority reads see the write
`@WriteSafety(level = WAIT_FOR_ALL_SLAVES)` derives `w` from the members the driver can reach. On a one-node replica set that collapsed to a plain `w:1`, which the server acknowledges as soon as the write is applied in memory - *before* the majority commit point moves. `@Entity` defaults to `readConcernLevel = majority`, and `Query` sends it on find and count, so a read right after `store()` could legitimately miss the write: on the single-node `rs0` of the test matrix, `ListTests.listStoringTest` inserted 100 documents, `countAll()` 200 ms later answered 0, no error anywhere, and the documents were still there afterwards - the count had read a majority snapshot that the `w:1` write had not reached yet (visible only under load, when journaling lags). With three members `w` is 3 and therefore majority anyway, which is why only the single-node phase ever showed it. `Morphium.getWriteConcernForClass` now sends `w:"majority"` when the set *is* one member: that is the same member, journaled - what "all available copies" means there anyway, and the only acknowledgement a majority read is guaranteed to see. The substitution is keyed on the configured set size, not on the reachable count, via the new `MorphiumDriver.getReplicaSetSize()` (default: seed size; `PooledDriver`: the `hosts` list from the last hello, arbiters excluded, dead members included). A larger set that is temporarily down to one reachable member - PSA with the secondary gone, or the detection window after a member loss - keeps the documented "reachable count" behaviour: the server computes `majority` against its configuration, so it is unsatisfiable there, the write would only run into `wtimeout` (and, see #408, come back as a success), and the majority commit point does not move either, so nothing becomes more visible. Pinned by `WriteConcernStandaloneTest` with a stub driver that sets set size and reachable count independently (1/1 → `majority`, 3/1 → `w:1`, 3/3 → `w:3`).

#### `ok` is judged by value, not by Java type, at every remaining call site - `CommandStatus` replaces a dozen literal comparisons that read plain wrong
Servers encode a command reply's `ok` as a double (`1.0`/`0.0`) on most paths and as int32 on others, PoppyDB's own error paths included. A dozen call sites compared it literally, and both failure modes were live at once: `ret.get("ok").equals(0.0)` reads an int32 `ok: 0` as **success**, so `MorphiumWriterImpl` reported a failed update as done (seven call sites: `update`, `push`/`pull`, the chunked/bulk paths and `createIndex`), and `checkForError()`'s `!get("ok").equals(1.0)` read an int32 `ok: 1` as **failure**, inventing `Error: null - null` for a perfectly good read reply (`getAnswerFor()`, i.e. every find/`getMore`). The new `CommandStatus` (three-way `OK`/`FAILURE`/`UNKNOWN` - the only place that knows how `ok` is encoded) now decides at all of them: `MorphiumWriterImpl` (7), `ReadMongoCommand`'s error-batch check, `ListIndexesCommand`, `SingleMongoConnection.checkForError()`, `InMemoryDriver`'s bulkWrite per-op results and - already covered by the entry below - `readSingleAnswer()`; `SaslAuthCommand` is deliberately stricter than the read paths: the authentication handshake fails closed on an `UNKNOWN` status, while reads let an inconclusive reply's payload through (`checkForError` stays silent there instead of warning on every single read). Pinned by `CommandStatusTest` (every numeric representation of 1 and 0, plus the wrong types, `NaN`, `2` and a missing field) and `SingleMongoConnectionOkSemanticsTest` (int32 and `double` `ok: 0` is an error carrying its mongo code on both the single-answer and the read path, int32 `ok: 1` is accepted on both, a reply without a usable `ok` is handed up rather than thrown).

#### A missing reply is a retryable network error instead of `null` - no more NPEs (and no more silently empty results) on a connection the server dropped
A connection that sits idle in the pool until the *server* drops it (its own connection-pool expiry, a restart, a load balancer's idle timeout) still looks connected locally, so the next borrower's request goes out on a dead socket and no reply ever arrives. `SingleMongoConnection.readReplyFor()` returned `null` for that - and for a reply that missed the caller's deadline - which the command wrappers turned into NPEs on the answer: `listDatabases()` (`DriverBase`), `Morphium.getReplicaSetStatus()`, `currentOp`, `distinct`, the SASL handshake, and the explain variants all dereferenced `readSingleAnswer()`'s result unguarded. On plain reads it was worse than a crash: `getAnswerFor()` mapped "no reply" to an empty cursor, so a find or a `getMore` silently ended a result set that the server had answered fine a moment earlier. The read path now closes the connection and throws `MorphiumDriverNoReplyException`, a `MorphiumDriverNetworkException` subtype, so every caller gets the retryable-network-error treatment it already had for a broken pipe - the write path re-resolves a connection and re-sends (its own null check was the only one that ever existed and stays as a belt for non-wire drivers), and `NetworkCallHelper` retries. Two callers that legitimately read the transport layer directly keep the old contract and got an explicit null guard instead: `Query.tail()` (a tail now ends when its connection is gone instead of NPE-ing on `answer.getFirstDoc()`) and the legacy single-connection driver's `readBatches`/`getDbStats`, which throw the same exception for their `NetworkCallHelper` callers. `getHelloResult()`'s sleep-and-retry loop went with it - after a missing hello reply the socket is closed, so all it ever did was sleep a second before failing on the closed connection, which delayed dead-host detection by exactly that second. While there, `readSingleAnswer()`'s `ok` check became type-safe: it used to be `get("ok").equals(0.0)`, which NPE'd on a reply without `ok` and let an integer `0` pass as success - servers do produce an int32 `ok: 0` on error paths, e.g. PoppyDB's election commands when election is not enabled on the node or handling a vote/append-entries request threw (a merely *rejected* vote or append is `ok: 1` with `voteGranted`/`success: false`), and `ElectionNetworkClient` reads those replies through `readSingleAnswer()`; now any numeric zero is the error it is, and a reply with a missing or non-numeric `ok` is handed up as-is with a `WARN` naming the host, request id and keys instead of silently counting as success. Pinned by `SingleMongoConnectionNoReplyTest` (peer FIN, missed deadline, reply still delivered) and `PooledDriverDroppedConnectionTest` (a canned backend drops the pooled connections the way a server does: `listDatabases()` raises a network error instead of NPE-ing, a write recovers on a fresh connection, the pool refills).

## [6.3.14] - 2026-10-12

> There is no 6.3.13 - it was Halloween, and we didn't want to take any risks with a 13. 😉

### Added

#### `@Entity.validationLevel()` supports the MongoDB 9.0 `constraint` level
MongoDB 9.0 introduced a new schema-validation level, `constraint`, which applies the validation rules to all inserts and updates and additionally guarantees that every document already in the collection satisfies them (the older `strict`/`moderate` apply to writes only; `constraint` also flags collections whose existing documents violate the rules during collection creation). Morphium's `CreateCommand` already forwarded `validationLevel` as a free string, but the `ValidationLevel` enum in `@Entity` only exposed `off`, `strict` and `moderate`, so the new level could not be declared on the annotation. `constraint` is now an enum value.

#### InMemoryDriver and PoppyDB advertise maxWireVersion 29 (MongoDB 9.0) in their `hello` response
The driver returned `maxWireVersion: 21` (the 7.x-era value) and PoppyDB even `17` (6.0), even though their protocol capabilities track current MongoDB (the wire-protocol message format itself, `OP_MSG`, is unchanged in 9.0 - only the negotiated maxWireVersion bumped to 29 per DRIVERS-3435). The value is used by clients/drivers for feature negotiation, so advertising 21 understates what the in-memory backend supports. Both now advertise 29 to match MongoDB 9.0, so a client sees the same negotiated version whichever backend it talks to.

#### PoppyDB: replication flow control - a primary brakes writers while the slowest secondary is backed up, instead of killing its replication watch
Until now a primary accepted every write unconditionally; the only place a slow secondary showed up was the per-cursor byte budget killing its replication watch, and the only back-pressure a writer ever felt was a `w >= 2` write concern timing out. That is the chain of the 2026-10-09 ACC incident: 14 MB export answers flooded the bus, the secondaries' cursors overflowed and were killed, each kill forced a resume, the replay gate answered `ChangeStreamHistoryLost` and a full re-sync ran, and for 51 minutes every write with `w >= 2` failed with `WriteConcernFailed` after its wtimeout - as an error, long after the fact, never as a slower write. MongoDB has solved this since 4.2 with flow control (write tickets throttled while the majority-commit lag is above target), and PoppyDB now does the equivalent: the queued bytes of the replication watch cursors (the aggregates a secondary registers with the new `poppyReplicationWatch` marker, so a fresh secondary is recognised from its first registration on, not only from its first resume) are compared against `cursor-queue-budget`; above `replication-flow-control-high-water` (default 50%) the primary parks data writes (`insert`, `update`, `delete`, `findAndModify`, `bulkWrite`) before applying them and stops reading the connection's socket, so the writer simply sees a slower write; below `replication-flow-control-low-water` (default 25%) parked writes run in order. Everything queued behind a parked write on the same connection waits with it, reads included, so read-after-write on one connection stays intact. No write is held longer than `replication-flow-control-max-wait` (default 10s): after that it runs and the existing cursor kill remains the last resort for a secondary that really does not drain. Losing the primary role answers parked writes `NotWritablePrimary` (10107). Client change streams never trigger the brake - a hung client must not stall the database, so for client cursors budget, kill and `ChangeStreamHistoryLost` stay as they are. The feature is ON by default like mongod's and is switched off with `--replication-flow-control false` (or `--no-replication-flow-control`); `serverStatus` reports the gate under `poppyFlowControl`. This is a visible behaviour change for every writer on a replica set under replication back-pressure: higher write latency where there used to be an unthrottled write followed by a cursor kill and a re-sync. Separately, the dead-watch guard's snapshot discard and the resume marker now share one identification of replication cursors, which the replay gate will use next to close the remaining in-place-restart bypass (resume tokens without `poppyResumeSequence`). Pinned by `ReplicationFlowControlTest` (state machine), `ReplicationFlowControlWiringTest` and `FlowControlParkingTest` (manager and handler, EmbeddedChannel), `ReplicationWatchMarkerTest`/`ReplicationWatchMarkerSecondaryTest` (the marker) and `ReplicationFlowControlE2ETest` (real primary and secondary: writers braked with no cursor kill, a dead secondary released after max-wait, and the disabled switch keeping today's kill behaviour).

#### PoppyDB: a global byte budget (`global-cursor-budget`) caps the fleet total of buffered change-stream events across all watch cursors

The per-cursor `cursor-queue-budget` bounds what a single slow consumer can buffer but leaves the total over N open cursors unbounded - the acceptance bus's primary held ~124 change streams, so the fleet could pin N times one cursor's budget with no shared cap, memory the replay buffer cannot free because every queued event still references its payload. `global-cursor-budget` (same size syntax, default 0 = disabled) caps the sum of every live cursor's queued bytes; on overflow the cursor that actually holds the most buffered bytes is killed (not the cursor that happened to receive the triggering event - the replication watch receives them all), same slow-consumer policy as the per-cursor budget. Offer, drain and removal of a cursor's bytes are serialized per cursor, so the fleet counter is tracked exactly in step with the live cursors and cannot silently drift past the cap.

#### Documented: `useBsonDateForJavaTime` does not reach maps you build yourself
The flag works through the `java.time` custom mappers, so it covers `store()`, filters built with `query.f(...)` and the update APIs, but not a query or update map handed to the driver as-is. `BsonEncoder` writes `java.time` values in such maps in the legacy format regardless of the flag, which affects raw driver commands (`FindAndModifyMongoCommand#setQuery`/`#setUpdate`), the update map of `Query#findOneAndUpdate(...)` and `Query#rawQuery(Map)`. A `$lt`/`$lte` there compares a sub-document and misses fields written as native dates. The `ObjectMappingSettings#isUseBsonDateForJavaTime` javadoc, `docs/configuration-reference.md` and the Quarkus configuration docs now name these paths and the supported way around them: put a `java.util.Date` into the map, which the encoder always writes as a native BSON Date and every `java.time` mapper reads back. No code change.

### Changed

#### PoppyDB: replication flow control is ON by default - every writer on a replica set can now see a slower write where it used to see an immediate write followed by a cursor kill and a re-sync

The feature itself is described under Added. Called out here because it is the single most noticeable behaviour change of this release and it is active without any configuration: on a PoppyDB replica set whose slowest secondary's replication-watch queue passes 50% of `cursor-queue-budget`, the primary parks the next data writes (`insert`, `update`, `delete`, `findAndModify`, `bulkWrite`) until that queue drains below 25%, or until a single write has waited `replication-flow-control-max-wait` (10s), whichever comes first. Everything queued behind a parked write on the same connection waits with it - reads included - so read-after-write on one connection stays ordered; the far side is that an application which used to get an error (a `w >= 2` write concern timing out after the cursor was killed, the 2026-10-09 ACC incident) now gets a slow write instead. This is the intended trade and the mongod-4.2 precedent, but it is a latency change, not a transparent one: raise `replication-flow-control-max-wait` or disable the gate entirely with `--replication-flow-control false` (config: `replication-flow-control=false`) to keep the previous unthrottled behaviour. The gate's state is visible in `serverStatus` under `poppyFlowControl`. Client change streams never trigger it - a hung client cursor still gets the old budget/kill/`ChangeStreamHistoryLost` treatment, deliberately. One side note for operators reading the kill counters: `global-cursor-budget` and `cursor-queue-budget` are unchanged and still default as before; only the writer-side brake is new.

#### InMemoryDriver: a delete change-stream event no longer carries `fullDocument` - a visible behavior change for every InMemoryDriver consumer, not only PoppyDB

The spec-conformant fix described under Fixed below is called out separately because it changes observable behavior for anyone running `InMemoryDriver` directly (Heiko's modules and their teams test against it), not just for PoppyDB: a change stream over `InMemoryDriver` previously delivered the removed document as `fullDocument` on `operationType: "delete"` and now delivers `null`, with the identity in `documentKey` as mongod does. A consumer that read `fullDocument` on a delete event was relying on a divergence from the server it targets; that reliance now surfaces as a `null` at the call site instead of a silent value. The change matches mongod, so it is more likely to expose a latent consumer bug than to introduce one.

### Fixed

#### `@WriteSafety(level = WAIT_FOR_ALL_SLAVES)` follows the reachable member count again - after a node loss it no longer blocks every write in `wtimeout` until the member returns
`WAIT_FOR_ALL_SLAVES` is Morphium's "every available copy" level: `w` is derived per write from the number of replica-set members the driver can reach, so the concern is supposed to shrink when a member dies and grow back when it returns. The derivation read `getHostSeed().size()`, which stopped being a live count when the #330 fixes deliberately made the seed immutable (a dead member's address must survive so the client can reconnect to it). Since then a crashed or shut-down member left `w` at the full cluster size: unsatisfiable, every `store()` of such an entity waited out its `wtimeout` (10 s on the test suite's `UncachedObject`), the server logged `Write concern timeout ... w=3`, and nothing on the client side ever recovered. Surfaced by `FailoverTests.pooledDriverPrimaryChangeTest` on PoppyDB, but the mechanics are identical against MongoDB. `MorphiumDriver` now exposes `getNumReachableHosts()` (default: seed size; `PooledDriver`: members whose heartbeat answered at least once and whose last contact did not fail) and `getWriteConcernForClass` uses it. Counting the `hosts` map would not have done either: every member's hello re-advertises the full configured topology, dead members included, so an evicted host is re-added with a fresh failure counter on the very next hello - hence the per-host "last successful contact" marker on `Host`. The detection window (one heartbeat plus connect timeout, during which writes still carry the old `w`) is inherent and now documented in the developer guide together with the recommendation to prefer `MAJORITY` unless "all available copies" is really what is wanted. That a write which ran into `wtimeout` is still reported as success - the server answers `ok: 1` plus `writeConcernError`, which `morphium-core` never reads - is a separate defect, tracked as #408.

#### Index check: on MongoDB 9.0 indexes without a collation no longer count as missing
MongoDB 9.0 reports `collation: { locale: "simple" }` in `listIndexes` for every index created without a collation (SERVER-89953). The definition Morphium builds from `@Index` leaves the collation `null`, and `IndexDescription.equals()` compared the two maps literally, so `getMissingIndicesFor()`/`checkIndices()` reported every such index as missing. With `WARN_ON_STARTUP` that meant false warnings on each start, and with `CREATE_ON_STARTUP` a `createIndexes` call for every entity on each start. Nothing was dropped, unlike ODMs that sync indexes by drop-and-rebuild. The simple collation is the server default, so `equals()` and `hashCode()` now treat `{locale: "simple"}` the same as no collation; real collations are still compared in full. Pinned by `IndexDescriptionCollationTest`.

#### `@Index(locale = ...)` now puts the collation on the indexes it declares, instead of crashing or putting it on the wrong one
The collation from an `@Index` locale was appended as an extra entry to the options list, which is positional: `options[n]` belongs to `value[n]`. Without `options` this threw a NullPointerException in `ensureIndicesFor()` and `getIndexesFromEntity()`. With `options` the collation became the options of the index after the last one that had any, so it landed on the wrong index or on none. On field-level `@Index` the locale was ignored, and `numericOrdering` was never sent. The collation is now merged into the options of every index the annotation declares, field indexes included. The InMemoryDriver's `listIndexes` also dropped `collation`, as it once did with `partialFilterExpression`, so the index check reported every index with a locale as missing and PoppyDB secondaries recreated those indexes without collation. Collations are compared without the `version` and default `normalization: false` that MongoDB adds in `listIndexes`. **Upgrade note:** an index declared with a locale that was created without a collation is now reported as missing. MongoDB will not change the collation of an existing index with the same name, so drop such an index once and let Morphium recreate it. Pinned by `IndexLocaleTest`, `ListIndexesFidelityTest#listIndexesReportsCollation` and `IndexDescriptionCollationTest`.

#### PoppyDB: the replay-backlog gate also covers a replication watch that restarts in place, closing the resume bypass behind the testrunner kill storms
The replay gate (286 instead of admitting a replay that exceeds the cursor budget) only looked at resumes carrying `poppyResumeSequence`, which the ReplicationManager adds when it opens a session. A replication watch whose cursor dies restarts in place inside `SingleMongoConnection` with the last event's `_data` token and no marker, so every such restart bypassed the gate: the replay was admitted, overflowed the budget, the cursor was killed, the connection restarted - 39 and 44 kills in about three seconds in the two testrunner logs of 2026-10-09, until the restart backoff happened to outlast the backlog. The `poppyReplicationWatch` marker now identifies those watches on every registration (it is part of the command the connection re-sends), and for marked watches the gate reads the sequence from the `_data` token the primary minted itself. Unmarked client change streams resuming by `_data` keep their ungated behaviour. Pinned by three new cases in `ReplayBacklogGateTest`.

#### PoppyDB: a replication resume whose backlog exceeds the watch-cursor budget is answered 286 instead of admitted, killing the resume livelock

`canResumeChangeStream` only checks that the replay window is still contiguous - it never bounded the SIZE of the backlog. A secondary resuming from a sequence deep inside the window but far behind was therefore admitted, and `replayHistory` pushed the whole backlog into the cursor queue: past the per-cursor byte budget it was killed mid-replay ("slow/absent consumer"), and the same token was retried while the window was still contiguous - a livelock that cost minutes per attempt while a full re-sync is a seconds-long snapshot. Seen live on the acceptance bus (a stopped catch-up secondary looping on resynchronisations). The `poppyResumeSequence` gate now also sums the buffered bytes after the resume sequence (`InMemoryDriver.estimateReplayBacklogBytes`) and answers ChangeStreamHistoryLost (286) up front when that backlog exceeds the cursor budget, so the secondary falls back to the fast full re-sync instead of the doomed replay (bounded by the tighter of the per-cursor budget and the global-cursor headroom, so neither tier admits a replay the other would kill). The estimate is deliberately conservative and may slightly over-count for the served replication watch - it includes pre-images other subscribers buffered that the watch strips - so a rare false 286 near the budget edge costs an unnecessary full re-sync, which is the safe direction; a write racing in between the estimate and the replay's snapshot is a one-event margin the other way. Comparing the whole backlog against the budget is deliberately conservative: a live consumer can still drain while the replay runs, so a backlog that would in practice fit can trip the re-sync anyway. On the acceptance bus that costs about three seconds; on a multi-gigabyte dataset it is far more, and the node is not electable while it syncs - a false re-sync is the accepted price of never admitting a replay that would livelock instead. Pinned by `ReplayBacklogGateTest`; resuming at the newest sequence (empty backlog) and the disabled budget (0) still serve a live cursor as before.

#### InMemoryDriver: a delete change-stream event no longer carries the removed document as `fullDocument`, matching mongod and halving delete-event size

`buildChangeStreamEvent` attached `newDocument` unconditionally, and the delete path handed the removed document in as that document - so every delete event carried a full copy of the deleted document. MongoDB sends no `fullDocument` on delete (there is no after-image; identity travels in `documentKey`). On a delete-heavy workload - messaging's delete-after-processing, where every processed message is removed, several of them carrying payloads of 1 to 14 MB on the acceptance bus - that duplicates, in the replay buffer and in every watch cursor's queued bytes, bytes already buffered for the corresponding insert, tripping the byte budgets earlier than the payload warrants. The event now carries `fullDocument` only for insert/replace/update; delete events match mongod. The consumers are unchanged and safe: PoppyDB replication applies a delete through `documentKey` alone, `ChangeStreamMonitor` leaves `getFullDocument()` null on delete (listeners use `documentKey`), and messaging delivers messages on insert/update events, treating delete as cleanup. `DeleteChangeStreamEventShapeTest` pins the wire shape and the updated `ChangeStreamInMemTest.changeStreamDeleteTest` documents the changed expectation.

#### `morphium-jakarta-data`: derived queries (`findBy...`/`countBy...`/`existsBy...`/`deleteBy...`) map comparison-operator arguments through custom type mappers, same as `@Query`(JDQL) methods and the type-safe `Query<T>` API
`QueryExecutor.buildRawCondition` put a derived method's comparison argument (`args[cond.paramIndex()]`) into the filter map unchanged, reaching `BsonEncoder` without ever passing a custom mapper -- unlike `@Query`(JDQL) methods (`JdqlMethodBridge.applyCondition`, via `field.lt(value)` etc.) and the type-safe API (`MongoFieldImpl.checkValue`, via `marshallIfCustomMapped`), both of which already routed comparison values through the registered custom mappers. With `ObjectMappingSettings#setUseBsonDateForJavaTime(true)`, an entity's `Instant` field is stored as a native BSON Date via `store()`, but a derived method comparing against it (`findByStatusAndExpiresAtLessThan(Status, Instant)`) put the raw `Instant` into `$lt` unmapped, and `BsonEncoder` encodes an unmapped `Instant` in Morphium's legacy sub-document format regardless of the flag -- a different BSON type than the stored value, so the query silently matched nothing. The equivalent `@Query`(JDQL) method for the same field and operator matched correctly, because it never went through this path. `buildRawCondition` now maps every scalar comparison argument (`EQ`, `NE`, `GT`, `GTE`, `LT`, `LTE`, `BETWEEN`) through `Morphium#getMapper()`'s `marshallIfCustomMapped(Object)`, and `IN`/`NIN` map each collection element individually -- `marshallIfCustomMapped` only matches a value whose own runtime class is a registered custom mapper, and a `Collection` itself never is, so mapping the collection as a whole would have left every element unmapped. String-based operators (`LIKE`, `STARTS_WITH`, `CONTAINS`, ...) are unaffected; they already call `toString()` on the argument. Reproduced and pinned against a real MongoDB replica set, not `InMemoryDriver`: the in-memory driver does not normalise values on its write path (#336), so this exact discrepancy is invisible there regardless of whether the mapping gap is fixed.

#### Morphium: a failed `new Morphium(config)` releases its driver instead of leaking its heartbeat and pool threads (IM-951)
`PooledDriver.connect()` starts the heartbeat and the connection waiter before it waits for primary discovery, and when that wait times out it throws "No primary node found". The threads it started are non-daemon and nothing stopped them. That alone would be survivable - `close()` tears them down - but the throw came out of the `Morphium` constructor, so the caller never received the instance it would have to close, and the driver (plus its 1 `ConnectionWaiter` and up to 5 `MCon-` threads) was unreachable and ran for the life of the JVM. A service restarting against a bus outage (the IM-931 retry loop) leaked another ~6 threads per attempt, without bound: ~360 over the 90 minutes of the 2026-09-08 outage, ~1900 over eight hours. `setConfig()` now runs the normal close path when driver setup/connect/post-connect initialization fails after the driver exists, so a failed construction releases it. The driver teardown was split into `Morphium.releaseDriver()` so the retry-loop cleanup honors the shared-driver reference counts - a driver shared with other live `Morphium` instances (`sharedConnectionPool`, `inMemorySharedDatabases`) is only closed by the last instance to let go, not torn out from under them. Deliberately NOT changed: `PooledDriver.connect()` still leaves a failed driver alive rather than closing it itself. A driver whose `connect()` timed out is expected to keep probing and to recover once a primary appears - that is the #304 contract `PooledDriverHeartbeatResilienceTest` pins down - so the leak is fixed at the ownership boundary (the constructor that abandons the driver), not by changing `connect()`'s semantics. The read path's second "no primary" throw site (`selectPrimaryConnection`) runs on a live driver whose caller holds the reference and can close it, so it needs no cleanup.

#### Messaging: a broadcast is no longer lost when the topic change-stream monitor and the interval poll race over the broadcast marker (#405)
A broadcast message is deduplicated on two independent sets - the short-lived `processingMessages` claim and the permanent `locallyProcessedBroadcastIds` marker - and two delivery paths (the topic change-stream listener and the interval/fallback poll) checked them in opposite order. The monitor set the broadcast marker before trying to take the claim; when it lost the claim it logged "could not add ... already processing" and returned, leaving the marker behind. The poll had already won the claim, then saw that stale marker in `processMessage`, dropped its claim and returned - so no listener ever ran and the message sat until its TTL expired, surfacing as `AnsweringTests.sendAndWaitforAnswerTest` timing out after 125 s on the testrunner (inmem phase, 2026-10-09). Both paths are live even with `setUseChangeStream(false)`: `addListenerForTopic` always starts the topic monitor, which delivers insert events through its watch/catch-up loop. All three claim sites (topic change-stream listener, DM change-stream listener, and `processMessage(m,false)` used by the DM polls and `handleAnswer`) now take the `processingMessages` claim first and only set the permanent broadcast marker once the claim is held, so a path that loses the claim never leaves a marker that cancels the winner. On the poll path the marker release is unconditional: a broadcast processed twice (DM poll, `handleAnswer`) no longer leaks its id in `processingMessages`, which every DM poll otherwise carries as a `nin()` entry. Pinned by `BroadcastStressCollisionTest`.

#### ReplicationManager: a quiet replication watch is no longer declared stale after 30s, while a kill/restart livelock still is

`isContinued()` refreshed its staleness tracker only in `incomingData`, i.e. only when a real change-stream event arrived. A healthy-but-idle secondary therefore tripped the 30s `STALENESS_THRESHOLD_MS` check on a cluster with no writes and forced a reconnect every ~30 seconds - on the testrunner this showed up as 80+ "Watch connection appears stale (no response for ~30000ms)" lines on the idle PoppyDB secondaries, each followed by a watch teardown and re-registration, and it contributed to the reconnect churn around a replica-set election that made `CacheTests.idCacheTest` (poppydb_rs) fail on a 5s wait-for-stored assertion. The watch loop now reports idle liveness explicitly: `DriverTailableIterationCallback` gained a default-no-op `onIdleBatch()`, called for every empty getMore batch (the server answers within maxTimeMS even without events - the real heartbeat), and the ReplicationManager overrides it to refresh the staleness timer. The refresh is deliberately gated on a stable watch instance (`STABLE_WATCH_HEARTBEAT_GRACE_MS` since the last restart): a quiet cluster's watch is stable for minutes and stays alive, while a kill/restart livelock restarts every ~100ms, never reaches the grace, and keeps its 30s staleness backstop - so `ReplicationDeadWatchGateTest` (a snapshot over a cursor the primary killed for budget overflow must be discarded and redone under a fresh watch) still converges. A reader blocked inside `incomingData` by byte-budget backpressure never reaches the idle-batch path either, so a genuinely dead stream is still declared stale. Pinned by `ReplicationManagerStaleCheckTest`.

#### ReplicationManager: a discarded snapshot now retires its watch session explicitly instead of waiting out the 30s staleness timeout

The dead-watch guard (#322) throws a snapshot away when the primary reports its watch cursor killed, and relies on the next sync attempt running under a FRESH watch. But `discardDeadWatchSession()` only set `watchLive` false and bumped the session epoch - it never ended the watch loop. The reader restarts in place inside `SingleMongoConnection` on fresh cursor ids of the SAME `watchGeneration`, while the sync thread waits for a new registration - and the only thing that ever produced one was the 30s staleness watchdog. The guard had silently depended on an unrelated timer. Once the idle-batch heartbeat (above) removed that timer's false trip on a stable post-storm watch, `ReplicationDeadWatchGateTest` stopped converging (the initial sync never ran a second time). `discardDeadWatchSession()` now also sets a `retireWatchSession` flag that the watch callback reads in `isContinued()`, so the session ends on request and the loop registers a genuinely fresh watch (new generation) for the next attempt. The test drops from ~40s (30s of which were the timer) to under 5s. Pinned by `ReplicationDeadWatchGateTest`.

#### PoppyDB: a replication client recovers from a global-cursor-budget eviction - end-to-end test for the previously untested kill path

`WatchCursorByteBudgetTest` pins the manager-level eviction policy, and the `global-cursor-budget` changelog entry (above) states the killed replication watch recovers via resume + 286 + full re-sync. That recovery was never exercised end to end. `ReplicationGlobalCursorBudgetTest` runs a real PoppyDB primary with a tiny global budget and a well-behaved secondary, forces an eviction, and asserts replication converges to the exact document count - no livelock, no data loss.

#### PooledDriver: close() joins the ConnectionWaiter, and the failed-construction leak test waits for the teardown instead of sampling it (#406)
The failed-construction cleanup (IM-951, above) runs the normal close path, but `close()` only flagged the workers for shutdown: it set `running = false`, signalled the waiter, cancelled the heartbeat and awaited the executor, yet never joined the `ConnectionWaiter` nor the per-cycle `HeartbeatCheck-*` / `ConnectionCreator-*` one-shots. They exit asynchronously after `close()` returns, so `MorphiumConstructionFailureLeakTest.failedConstructionDoesNotLeakDriverThreads` - which asserted the driver threads were gone the instant the constructor rethrew - flaked under load, when a `HeartbeatCheck-*` thread was still inside its dead-host hello/logging at that moment (inmem phase, 2026-10-09). `close()` now interrupts and bounds-joins the `ConnectionWaiter` (its interrupt is handled as a clean-shutdown signal, so a normal close no longer surfaces a spurious error log with an ERRORS-stat bump), and the test waits with a deadline for the thread count to return to its baseline. An intermediate version made the helper threads daemon and had the test count only non-daemon ones; that was backed out because it made the test unable to fail - a leaked heartbeat keeps connecting to dead hosts and holding memory whether or not it could pin the JVM, and that accumulation is the leak IM-951 was about - and because daemon driver threads would have been a visible change for applications that keep their JVM alive through Morphium's threads alone. Driver threads stay non-daemon.

#### `ElectionManagerTest`: the leadership latches wait for the transition instead of assuming a fixed window
`testGetStats` started the manager, slept a fixed 200 ms and asserted `LEADER`. Under the full module run (five phases, the gate and the extension tests in parallel) the election timer of the `ScheduledExecutorService` can fire well past the configured 50-100 ms, so the check saw `FOLLOWER` and the class went red - while running it alone it was green every time. Every latch in the class now waits up to 5 s on the leadership/discovery callback (the same pattern the neighbouring `testSingleNodeAutoElect` already used); the bound only matters when the transition never happens, a healthy run still finishes in milliseconds.

#### `release.sh`: the signing step fails loudly instead of leaving a silent empty `.asc`
`sign_file()` ran `gpg --armor --detach-sign` with its stderr discarded and never checked the exit code, then logged "Signed" unconditionally. When the passphrase cannot be asked (no reachable pinentry in an unattended run), gpg does not fail fast - it waits - so the release hung, was killed, and left a 0-byte `.asc` behind; because a signature "existed", the upload failed far from the cause. The step now checks the exit code and the `.asc` size, runs gpg under a timeout so a missing pinentry surfaces in minutes, and aborts with a message naming the real problem. `release.sh` also gained `--yes` (or `RELEASE_ASSUME_YES=1`), which answers every confirmation prompt automatically: without it the script could only be driven from an interactive terminal and an unattended run stalled at the first prompt. The GPG passphrase is deliberately not covered - pinentry still asks for it, so signing stays with a human.

## [6.3.13]

_Never published - the version was skipped and its content shipped as [6.3.14]. The tag `v6.3.13` exists for the record only._

## [6.3.12] - 2026-09-22

### Security

#### SCRAM authentication: ongres scram upgraded from 2.1 to 3.4 - CVE-2025-59432 (timing side channel in the proof and signature comparison)
The pinned `com.ongres.scram:client:2.1` compared client proofs and server signatures with `Arrays.equals`, which short-circuits on the first mismatched byte: response timing leaks how many leading bytes of a guess matched, so an attacker who can measure authentication round trips closely enough can recover authentication material byte by byte (CVE-2025-59432, CVSS 7.5, fixed upstream by switching to the constant-time `MessageDigest.isEqual`). The fix is not a version bump: 3.x was a full API rewrite - `char[]` passwords, renamed artifacts (`com.ongres.scram:scram-client`, transitively `scram-common` and `saslprep` 2.4), a staged `ScramClient.builder()` instead of the old fluent setup, message objects instead of raw strings, and `StringPreparation` replacing `stringprep.StringPreparations` - so `SaslAuthCommand.execute()` was migrated to the new flow, `ScramCredentials` to the new normalize signature, and the four test classes that drive the client directly with it. The target is 3.4, not the advisory's 3.2 minimum: 3.3 fixes CVE-2026-53712 (a silent channel-binding downgrade through `TlsServerEndpoint` on certificates whose signature algorithm has no traditional WITH name, e.g. Ed25519), which 3.2 would have shipped. Wire behaviour is unchanged - `ChannelBindingPolicy.DISABLE` pins the gs2-cbind-flag to `n,,` exactly as `ChannelBinding.NO` did (mongod advertises no `-PLUS` mechanism), SCRAM-SHA-1 still feeds `md5Hex(user + ":mongo:" + password)` through `NO_PREPARATION` and SCRAM-SHA-256 the SASLprep'd password, and the password is now held as `char[]` and wiped after the client-final message is built. The server side (`ScramServerConversation`, used by InMemoryDriver/PoppyDB) never used the vulnerable comparison - it has always verified with `MessageDigest.isEqual` - and is untouched. Verified by the RFC 5802/7677 test vectors (exact wire bytes), the client/server round-trip tests, `InMemScramAuthTest` and PoppyDB's `AuthEnforcementTest`.

### Fixed

#### InMemoryDriver: six aggregation stages no longer answer wrongly or crash (#395)
`$skip` returned `size - 2*idx` documents and threw `IllegalArgumentException` once `idx` passed half the collection (`subList(idx, size - idx)`); it now drops the first `idx`. `$unwind` broke out of its outer input loop the moment one document had a missing path, so every document after it was lost, and it reassigned the stage spec inside that loop; it now drops only the affected document, supports `preserveNullAndEmptyArrays` and `includeArrayIndex`, treats a scalar operand as a one-element array and resolves dotted paths without mutating the source. `$lookup` joined with a raw `Map.get`, so dotted paths and array-valued join keys found nothing, and `let` without a `pipeline` fell into the advanced branch and joined the whole foreign collection for every input document; both now behave like mongod, and the `let`-without-`pipeline` combination is rejected. `$graphLookup` had `connectFromField` and `connectToField` swapped, ignored `depthField` and `restrictSearchWithMatch`, mutated the input document and returned nothing for `maxDepth: 0`; the traversal now matches `connectToField` against the current value and recurses through `connectFromField`. This is the one visible behaviour change: a pipeline written against the inverted semantics returns different documents now, and the in-memory suite's own graphLookup test had the two fields swapped and was corrected. `$sort` threw `NullPointerException` on a document missing the sort field, ignored dotted paths and collation; it now resolves paths and sorts a missing field as null. `$search` logged an Atlas-only warning and broke, which left the freshly initialised empty result in place and silently dropped every input document; it now fails loudly like the other unsupported stages. Dotted paths in `$lookup`, `$sort` and `$graphLookup` now walk through arrays of subdocuments (`items.sku` collects every element's value, as mongod does), `$sort` on an array-valued field compares its smallest element ascending and its largest descending, `$graphLookup` matches array-valued connect fields element-wise and emits each foreign document once, and `$unwind` with `preserveNullAndEmptyArrays` drops the field of an empty array like mongod.

#### InMemoryDriver: $jsonSchema in field position is rejected like mongod (#397)
The field-position `case "$jsonSchema"` only broke out of the switch and fell through to the method's unconditional `return true`, so `{field: {$jsonSchema: ...}}` matched every document. `$jsonSchema` is a top-level predicate (`{$jsonSchema: <schema>}`); in field position mongod rejects the query, and the driver now does too (`unknown operator: $jsonSchema`). The top-level form is unchanged. Note this deviates from the wording of #397, which suggested validating the field value: rejecting is what mongod does, and validating would have invented a semantics the server does not have.

#### InMemoryDriver: every top-level query predicate is ANDed again (#396)
`$and`, `$or`, `$nor`, `$not` and `$expr` returned the moment they were reached, so a query such as `{$and: [{b: 2}], a: 1}` never evaluated `a`, and `$where` overwrote the accumulated result instead of combining with it, so a failing `$where` could be undone by a later matching field and a passing one by a later failing field. Both depended on the key order, and the compiled fast path reproduced the divergence on purpose ("KNOWN-DIVERGENCE"). All top-level keys now AND in both paths: the interpreter sets `ret` and continues, and `CompiledQuery.SequenceNode` is a plain AND (the `Kind`/`KeyedNode` special-casing is gone), so the interpreter and the compiled path cannot drift apart again.

#### InMemoryDriver: a remove findAndModify that matches nothing answers {value: null} (#398)
`runCommand(FindAndModifyMongoCommand)` called `list.get(0)` on the result of its own find without checking whether there was a result, so `remove: true` on a query that matched nothing threw `IndexOutOfBoundsException` where mongod answers `{value: null, ok: 1}`. The update path already returned null for the no-match case; only the remove branch was missing the check. Lock and queue implementations that acquire optimistically and poll-release hit exactly this "nothing to remove" path.

#### PoppyDB: the ReplicationManager's retry budget is set on the driver it actually uses
The manager configured 3 retries and 500 ms between them on `connectionSettings()` for its connection to the primary and ran with the driver's own 5 and 100 ms: those two connection settings are read by the ChangeStreamMonitor (the pause before re-registering after a history-lost answer) and the SequenceGenerator, and are never copied onto the driver - the driver has its own pair with its own defaults, as `docs/configuration-reference.md` lists them. So every read the manager sent to a source that had already answered "not primary" was retried five times at the #393 pace ("retry 5/5" in the #364 logs). The budget is now set on the driver itself. The two-layer setting is left as it is for 6.3: copying the config values onto the driver would change the retry behaviour of every client in one direction or the other (the wiring was tried and reverted after `ChangeStreamMonitorHistoryLostBackoffTest` went from 5 to 46 registrations in 5 s), a cleanup for a major release.

#### PoppyDB: a follower whose sync source steps down mid-copy backs off with one warning instead of an error per attempt - the rest of #364
The replication loop had learnt in 6.3.11 to back off from a source that answers "not primary" (13435/10107/189) instead of reconnecting to it at full speed. Two paths still treated that answer as an ordinary failure. The initial-sync thread: a leader change while a follower is in the middle of its snapshot copy made every further read of the copy answer 13435, and the thread logged an ERROR with a full stack trace per attempt on its regular schedule - and, once the identical error had repeated often enough, escalated to "NODE STUCK IN RECOVERY", for a node that was neither stuck nor in error, merely waiting for an election. And the periodic index sync, which reported the same answer as "failed, will retry in 30000ms". Both now recognise the shape: the sync thread warns once per streak ("no longer the primary ... waits for the leadership change to re-target replication"), retries on the loop's 1s-doubling-to-10s backoff without touching the stuck-node counter, and the index sync says what it is waiting for. 13436 (NotPrimaryOrSecondary, the demoted node already re-syncing from the new leader) counts as the same answer on every path; the old code only knew the first three codes. Deliberately kept: the retry itself - the same host can become primary again through a priority takeover, and the leader-discovery callback does not fire for an unchanged address - and the driver's own re-resolution underneath each read, which is bounded by `retriesOnNetworkError` at about one attempt per heartbeat and ends the moment the leadership change replaces the manager. Measured on `StepdownReplicationTest` and `PrimaryReadStepdownRetryTest`: the manager itself no longer produces a single 13435 line in the stepdown window; what remains are the bounded per-read retries of the driver. `SyncSourceStepdownDuringInitialSyncTest` parks a follower's copy with the #323 seam, freezes the other two nodes so the set stays leaderless, steps the source down and releases the copy: one WARN and no ERROR across three further attempts (three ERRORs with stack traces before). Two things from the review of that change: the replication loop's own reaction to the stepped-down answer - close the connection and null the primary client - could hit the copy between two reads, and the copy's NullPointerException or closed-connection error carries no code, so it fell into the ERROR path after all; the sync thread now treats "the loop dropped the connection" as the same condition (second scenario of the test: the source is dropped mid-copy, one WARN, the copy completes after the reconnect). And the message-based recognition of the codes is anchored on the driver's `Error: CODE -` shape, since a random test port or a document count with the same digits must not read as a stepdown.

#### InMemoryDriver: the aggregation pipeline compares longs past 2^53 exactly - $bucket boundaries, window sorting and ranking, $sortArray/$maxN/$minN, set membership (#381)
#379 made the matcher and the index comparator exact past 2^53 and assumed the pipeline follows; it did not. Three comparators still routed every Number through `doubleValue()`: `InMemAggregator.compareValues` behind the `$bucket` boundary test and the `$bucketAuto` ordering, `InMemAggregator.compareSortValues` behind `$setWindowFields` (sortBy, `$rank`/`$denseRank`, the `$first`/`$last`/`$min`/`$max` windows), and `Expr.compareValues` behind `$sortArray`, `$maxN` and `$minN` - plus `Expr`'s set membership (`$setUnion`, `$setDifference`, `$setIsSubset`, ...), which merged 2^53 and 2^53+1 into one element. A pipeline could therefore `$match` a snowflake id exactly and then file it in the wrong bucket: 2^53 landed in [2^53+1, 2^53+2), two documents at 2^53 and 2^53+1 both got rank 1, `$maxN` over them answered 2^53. All of them now delegate to `QueryHelper.compareNumbers`, the #379 cascade (integral vs integral via `Long.compare`, integral vs double by exact value, double vs double as before), which is public for that. The pipeline `$sort` stage was never affected - it compares through `Comparable` - and `$graphLookup` keeps its double comparison, since it normalises its connect values to double for hashing anyway. `$densify` keeps its double comparison as well; its generated points are computed in double anyway. Review follow-up: the output accumulators of `$bucket`/`$bucketAuto` have their own `$min`/`$max`, apart from `$group`'s, and folded through double too - the boundary test was exact, the bucket's own `mx` was not, and a long field came back as a Double; they now keep the value and compare exactly. Values within +-2^53 are unchanged.

#### PoppyDB: a partial restore that hits every node identically no longer leaves the set without a primary (#391)
The #306 candidacy guard is right for one broken node: a node that could not restore all of its dump files holds back candidacy until an initial sync from a primary has given it a complete copy, so it can never push its incomplete state onto intact peers. But the guard's only release was that sync, and a sync needs a primary. When the SAME dump file failed on EVERY node - #390's regex token, a dump written by a newer version, a corrupted file replicated to all nodes - all three nodes held back, nobody could become primary, and nothing ever released the guard: on the test runner on 2026-09-21 the set stood without a primary for 25 minutes, until the file was moved out of every dump directory by hand and every node restarted. On the acceptance message bus the same failure would be a total outage that only hand work ends. Three changes. (1) A held-back node now asks its peers for their restore finding on every election timeout, over its own read-only admin command `poppyRestoreStatus` (the heartbeat cannot carry it - only a leader sends one, and the finding is needed precisely while there is none - and the PreVote is not sent by a held-back node at all); a peer answers with whether its data is complete, which dump files failed, its priority and whether it knows a leader. When EVERY peer - not a majority - has answered the current round with incomplete data and exactly the same failed-file set, none knows a leader, and this node has the highest priority among them (ties by the lower address), it lifts its guard with a WARN naming the files ("no peer holds a complete copy of [...]") and campaigns; the others keep their guard and take the new primary's state through the existing sync path. A peer with a complete copy or a different loss, a peer that does not answer (down, or an older version that does not know the command) and a node whose data is incomplete for another reason than a failed restore (store emptied for a sync) all keep the guard in place - fail closed, nothing changes for the one-broken-node case. (2) An operator command `poppyAcceptPartialRestore` (admin database) lifts the guard on that node at once, answering `ok:1` with `lifted` and the failed file names - for mixed-version sets where the exchange cannot complete, or to pick a specific node; refused (`lifted:false`) when the store was emptied for a sync. (3) The `holding back candidacy` WARN names the failed dump files instead of sending the operator back to the startup log, and repeats at most once a minute instead of on every election timeout (85 lines in the 100 seconds of the reproducing test before). `PartialRestoreClusterWideTest` restarts a three-node set with the same unreadable file in every dump directory and requires a primary within 30 s - the highest-priority node - and both other nodes synced; before the fix: "got 0 primaries". Its second scenario keeps one node's copy intact and requires that node to win as before.

#### Driver: a primary read answered "not primary" during a stepdown or priority takeover is retried on the new primary - as a write already was (#393)
`ReadMongoCommand` retried only network exceptions. When the node behind a primary connection answered with the not-primary family instead - mongod's 13435 `NotPrimaryNoSecondaryOk`, 10107 `NotWritablePrimary`, 189 `PrimarySteppedDown`, 11602 `InterruptedDueToReplStateChange`, 91/11600 at shutdown; PoppyDB's 13435 and 10107 from the same gate, plus 13436 `NotPrimaryOrSecondary` while a demoted node re-syncs - the exception went straight to the caller, although the driver's heartbeat would have known the new primary a few hundred milliseconds later. `WriteMongoCommand` had handled exactly this since its `isStepDownError`. Seen on the test runner in 3 of the last 4 `mongodb_rs` runs (2026-09-21/22), always as the first method of the class that runs right after `DriverFailoverProxyTest`: that test leaves mongo1 (priority 100) stepped down with mongo2 as interim primary, mongod schedules mongo1's priority takeover 10 s later, and the next class connected inside that window - its `dropCollection` polled `exists()` (`listCollections` on the primary) at the very moment mongo2 stepped down: `Error: 13435 - not primary and secondaryOk=false`. On a PoppyDB bus every rolling restart ends in the same takeover, so every client with a primary read in flight at that instant got one exception. The classification now lives in `StepDownErrors`, shared by both paths (13436 is new to the write path as well - a recovering node has refused the write before touching anything). A read that targets the primary (`ReadPreference.primary`/`primaryPreferred`, or a connection from `getPrimaryConnection`) and gets one of these answers is retried: the driver is asked to refresh its primary from the very node that rejected the read (`MorphiumDriver.refreshPrimaryAfterStepDown`: `PooledDriver` sends it a hello and handles the reply like a heartbeat's, so a stepped-down node that already names the winner switches the driver over at once, one that does not clears the primary and the retry waits for the heartbeat to find it), the connection is given back, and after `sleepBetweenErrorRetries` (at least 50 ms) the read goes out again on the re-resolved primary, at most `retriesOnNetworkError` times, one WARN per retry. A read with `secondaryPreferred`/`secondary`/`nearest` keeps the error - there it is the caller's read preference meeting a node that does not serve it, not a failover - and so does a read inside a transaction, which the transaction layer restarts as a whole. Only a cursor's first reply is covered: a getMore of a partially consumed cursor cannot move to another node, and re-running the query would repeat documents the caller has seen. Two things the PoppyDB replica-set test of this change turned up on the way: a stepped-down PoppyDB node still named *itself* as `primary` in its hello - #392 had cleared the ElectionManager's leader, but `MongoCommandHandler.getHelloResult` fell back to the cached `primaryHost`, so the driver's re-resolution ("re-resolved from its own hello") stayed on the demoted node for all five retries; in election mode the hello now names the ElectionManager's leader or nobody. And the driver no longer believes a hello that says `isWritablePrimary: false` together with `primary: <the node itself>`, from any server: a self-contradictory answer names nobody, and the heartbeat finds the winner. Until the winner is elected the *followers* still name the old primary in their hellos and the driver takes them at their word, so a retry can land on the demoted node once more per heartbeat interval; the budget therefore covers about `retriesOnNetworkError` heartbeat intervals of election (10 s with the defaults - in the PoppyDB test the fourth attempt, 2.9 s after the stepdown, reached the new leader). Not changed: `DriverFailoverProxyTest` still hands the shared set back mid-takeover; a passive wait-until-settled there is a separate follow-up.

#### PoppyDB: a stepped-down node no longer advertises itself as primary until the next leader's heartbeat (#392)
`ElectionManager.stepDown` went to FOLLOWER via `becomeFollower(term, null)`, and a null leader keeps the previous one - after a stepdown that is the node itself. Until the next leader's first heartbeat arrived (5 s on the test runner), `hello` on the stepped-down node answered `isWritablePrimary: false` together with `primary: <itself>`; the driver's recovery path took that at face value, retried the same node, met its recovering gate (13436, the full sync that follows a leader change) and looped: "Primary failover? 17018 -> 17018 (re-resolved from 17018's own hello)" seven times in 5 ms, then `Error: 13436 - node is recovering` in `AdvancedMessagingTests`, which had connected 3 s after a priority-takeover yield. Every stepdown and every takeover yield opened that window - on the acceptance bus every rolling restart. The stepdown now clears the known leader, as mongod reports no primary in that window; the driver waits for the real one instead.

#### InMemoryDriver/PoppyDB: a regex value in any document made that database's dump unrestorable - and took the whole replica set down with it (#390)
The dump writer (`writeDumpJson`) knew Date, UUID, ObjectId and byte[] and wrote everything else as a bare `toString()` token. A BSON regex is decoded into a `java.util.regex.Pattern` and stored as such, so a document with a regex field was dumped as `"pattern_value" : a*` - not JSON. On restore the parser failed the whole database file, and because every node of a replica set holds the same data, every node failed the same file: partial restore on all three, the #306 candidacy guard held all three back, and the set had no primary until the file was removed by hand. Seen on the test runner on 2026-09-21 after a rolling restart (the regex field of the wire-type test in `morphium_tests_2`), 25 minutes without a primary and every test of the phase failing with "No primary node found". Regex and `MongoTimestamp` values are now written as `class_name` markers and restored to their type (a regex keeps its flags); every other value the writer has no form for is written as a JSON string with a one-time WARN per type, so a database can lose a value's type but never its dump. The PoppyDB dump path also no longer runs the store through the entity mapper, which rejected a timestamp or MinKey/MaxKey value outright ("Cannot write object to db that is neither entity, embedded nor serializable") - no dump at all for that database, every interval. Dumps written by earlier versions with a bare regex token remain unreadable; recover by moving the broken file out of the dump directory before the restart.

#### PoppyDB: the priority takeover no longer yields to a node inside its stepdown block (#385)
`checkPriorityTakeover` picked its successor by priority, heartbeat freshness and replication lag - and could not see whether the peer was allowed to campaign at all. A follower's stepdown block (`replSetStepDown`, or a takeover yield of its own) was local state the heartbeat response did not carry, so a blocked node looked like a perfect successor: the leader yielded to it, the cluster went leaderless, the next survivor won and yielded to the same blocked node, and so on until the block expired. Seen as a three-node cascade with terms 2, 3 and 4 each held for one second; on a live cluster the deploy pipeline's `replSetStepDown 60` combined with the 30s takeover stability would hit the same window, unnoticed so far only because the pipeline restarts the stepped-down node in between. The heartbeat response now carries `electable` (false inside a stepdown block), the leader keeps it per peer next to `peerLastContact`, and the successor selection skips peers that reported false. Peers that do not send the field - nodes from before this release during a rolling upgrade - are treated as electable, i.e. as before.

#### PoppyDB: index builds and drops replicate as change stream events - an index created shortly before a leader change is no longer lost (#386)
Index replication (#258) was periodic only: a `createIndexes` on the primary ran locally, and followers picked it up by diffing `listIndexes` every 30s. The change stream carried no index DDL. A leader change inside that window - the priority takeover fires after 30s of leader stability, so it is built in whenever the preferred node does not win the first election - promoted a follower that had never received the index, and the remaining followers, the old primary among them, then dropped it while aligning to the new primary (`applyIndexDiff`: "dropped stale index"). Nothing recreated it: a lost TTL index stops data from expiring, a lost unique index drops the constraint, and neither produces an error anywhere. Seen twice in one day on `FullClusterRestartTest`, which fails whenever the lower-priority node wins the first election. The `InMemoryDriver` now emits MongoDB's expanded change stream events for index DDL - `createIndexes` and `dropIndexes`, with the full spec in `operationDescription.indexes` - through the same path as a write, so they get a sequence token, sit in the replay buffer and are dispatched in order with the surrounding data. As on mongod they only reach a watch that asked for them with `showExpandedEvents: true`; messaging, cache synchronisation and application change streams see nothing new. PoppyDB's replication asks for them and applies both in order with the data, idempotently, so a follower holds an index before it can be elected and a new primary has everything its predecessor committed. The periodic diff stays as the safety net for changes whose events fell out of the replay window, and its rule that the primary is always right is unchanged - with the event in place, an index the primary lacks is either one it dropped or one whose build never reached a majority before the failover, the w:1 write MongoDB rolls back in the same situation.

#### Driver: a change stream that dies right after every registration is restarted with backoff, not in a tight loop (#383)
During the 6.3.11 rolling restart a primary counted ~5,000 change stream registrations from ~250 connections inside 383 ms - ~20 per client, all with a resume token, none of them paced. `ChangeStreamMonitor` was not the loop: its history-lost branch discards the token and sleeps a second. The loop was one layer down, in `SingleMongoConnection.watch()`: PoppyDB ends a stream whose resume token is from a foreign sequence space (the previous primary's) asynchronously, right after answering the aggregate with a cursor id. Whether the client's first getMore still finds the ended stream parked (answer 286 - the monitor discards the token) or already removed (answer: an exhausted cursor, id 0) is a race, and the exhausted-cursor answer was handled by the watch loop itself - re-register in place, same dead token, immediately, without the monitor ever seeing an error. Reproduced against a stub server that answers every getMore with an exhausted cursor: 37,858 registrations in five seconds. The in-place restart is now paced once it repeats: the first restart stays immediate (a one-off exhaustion resumes exactly as before), every further one in a row waits 100 ms doubling up to 5 s, with jitter so that the clients of one failover do not re-register in lockstep; the counter resets as soon as a getMore reply proves the restarted stream alive. Same stub, same five seconds: 7 registrations. Not changed: the server's side of the race - a getMore for a cursor that was ended and removed still answers "exhausted" instead of 286.

#### PoppyDB: a late getMore on an ended change stream is answered 286, not as an exhausted cursor (#389)
The server half of the loop above. A change stream that PoppyDB ends - a resume token from a foreign sequence space (#361), or the store emptied for a full sync (#380) - was answered in two ways depending on a race: a getMore that was already parked got `ChangeStreamHistoryLost` (286); a getMore that arrived after the ended stream had been removed from the cursor registry fell through to the generic getMore path and got an exhausted cursor (`ok:1, cursor.id: 0`), i.e. "your stream ended normally". A raw probe against a live node showed the first round answered 286 and every later one an exhausted cursor. Nothing ended normally there, and the client cannot tell the two apart - it resumes in place with the same dead token and gets the same answer again. `WatchCursorManager` now remembers an ended stream's id and terminal reason after its removal, and a getMore on such an id is answered exactly like the parked branch: 286 with the `ChangeStreamHistoryLost` marker `ChangeStreamMonitor` keys its recovery on. The memory is bounded twice - entries expire after 10 s (a client's getMore follows its aggregate within milliseconds), and a hard cap of 10,000 entries evicts the oldest during a burst (#380: thousands of ended streams within a second); a `killCursors` drops the entry at once. Same probe against the fixed node: 286 in every round.

#### PoppyDB: the election timeout orders candidates by priority instead of merely biasing them (#387)
`ElectionConfig.randomElectionTimeout()` was `random(min..max) + range * (1 - priority/100)`: the random span was as wide as the whole priority delay, so any two priorities less than 100 apart drew overlapping windows - 100 vs 90 gave 2.0-4.0s against 2.2-4.2s - and the lower-priority node campaigned first in a sizeable share of elections (about one in five for 50 vs 10, far more for 100 vs 90). On the acceptance bus (100/50/25) node3 won against node2 whenever node1 was away, to be corrected by a priority takeover 30s later: two leader changes instead of one, each costing every client its resume tokens. The range `[min, max)` is now divided into `MAX_PRIORITY / electionPriorityStep` slots (step 10 by default, `morphiumserver.electionPriorityStep`); a node's slot is `(100 - priority) / step`, and it randomizes over the first half of its slot, the other half being the guaranteed gap. Priorities at least one step apart therefore never overlap - every timeout of the higher one is shorter than every timeout of the lower one - while equal priorities keep randomizing against each other. The formula scales with the configured min/max (2000..4000ms: 200ms slots, 100ms jitter; the test runner's 5000..10000ms: 500ms slots). Two visible timing changes: the highest priority times out at the minimum (2.0-2.1s instead of anywhere in 2.0-4.0s), and the lowest stays below the maximum instead of a full range above it (3.8-3.9s instead of 3.8-5.8s). `ElectionConfigTest` pins the ordering over thousands of draws; `PriorityOrderedElectionTest` steps a 100/50/40 set down twenty times and requires the highest-priority survivor to win every round (6 of 20 rounds wrong with the old formula).

#### PoppyDB: the priority takeover says why it withholds, learns a peer's position from its heartbeats, and judges "caught up" by a freshness window (#388)
With priorities 100/75/50, the preferred node electable and unfrozen for over a minute, the leader never yielded on the test runner (three scenarios, 0 `yielding leadership`) - and every reason for that was logged at DEBUG, so the field logs could not say which. Locally the picture was different: in the fifteen stepdowns of the report every leader term but one was ended by the test's own next stepdown before the 30s stability window had passed, and the one term that reached it yielded at exactly 30.0s. A reproduction with three nodes and a write load found the check withholding for a *legitimate* reason - at ~25.000 inserts/s the demoted node's full resync (forced by its non-replicated collections) never drained its backlog and it was genuinely 400.000 events behind - and yielding at the first check under a few hundred inserts/s. What the runner's leader saw remains unproven; three things change so the next occurrence is answerable and two known gaps are closed. (1) The reason a takeover is withheld is recorded per peer (`takeoverWithheld` in the election stats) and logged at INFO when it first appears or changes kind, once a minute otherwise. (2) The leader learned a follower's position only from `replSetProgress` acks, kept in a `ReplicationCoordinator` that is recreated on every leadership change and only fed by a follower whose position moved past what it last reported - to whichever primary that was - so a fully caught-up peer could stay unknown (`-1`, "no replication progress reported") on an idle set; the heartbeat response now also carries the follower's position (`appliedSequence`, in the leader's sequence space, from `ReplicationManager.getLastAppliedSequence()`) and the leader uses the better of both channels. As with `electable` (#385) the field is optional: a node from before this release omits it and the ack bookkeeping is used as before. (3) "Caught up" was `lag == 0` against the leader's sequence *of this very instant*, a condition that depends on where the 2s sample falls relative to the last write and the follower's 50ms ack; it is now a freshness window as in mongod - a peer counts as caught up once it has acknowledged everything the leader had at the *previous* takeover check, one check interval earlier - so a follower that keeps pace qualifies regardless of sampling luck, and one that has stopped applying still does not. Also: an AppendEntries arriving while the manager shuts down no longer runs `becomeFollower` into a `RejectedExecutionException` - callbacks are dispatched through a guard that skips a stopped scheduler.

## [6.3.11] - 2026-09-21

### Fixed

#### InMemoryDriver: comparison operators and the index comparator are exact past 2^53 (#379)
The operator path - `$eq`, `$ne`, `$lt`..`$gte`, the interpreted `$in` and whole-array equality - compared every Number via `doubleValue()`, Long against Long included. A double cannot tell neighbouring longs apart beyond 2^53, so `{$eq: 9007199254740993}` matched a stored `9007199254740992` and `{$lt: 9007199254740993}` did not find it; snowflake ids, nanosecond timestamps and long-stored hashes all live there. After #342 and #344 the split was inverted: the direct-equality path was exact, the operator path was not. Since the range operators need an ORDER and a Long against a Double past 2^53 has no common exact type, this is a cascade rather than a cast (`QueryHelper.compareNumbers`): integral wrappers compare via `Long.compare`, a Long against a Double by exact value (integer part first, then the fraction - no BigDecimal on the hot path), Double against Double via `Double.compare` as before, and every other Number type (`Float`, `BigDecimal` - #343) keeps the old `doubleValue()` comparison. Equality in the cascade is exactly #344's rule, so `-0.0` is the long 0: `{$eq: 0}` now hits a stored `-0.0` and `{$lt: 0}` no longer does, as in MongoDB. The `IndexKey` TreeMap comparator uses the same cascade - it filed 2^53 and 2^53+1 in one bucket, so a range query served by an index answered differently from the same query over an unindexed collection. Values within ±2^53 are unaffected: every long there is exactly a double, and the old comparison was already right.

#### PoppyDB: a node that empties its store for a full sync ends its client change streams (#380)
A stepped-down primary that falls back to a full sync drops every local database while its client connections stay open and their change streams stay registered. The wipe runs with change stream events suppressed, so those streams never saw the drop: they sat parked through the sync and would have continued on the re-synced data with a gap no consumer can detect. New registrations were already refused while the node re-syncs (13436 `NotPrimaryOrSecondary`, the RECOVERING gate of #356/#371); the streams registered before the wipe were not covered. The node now ends every open change stream the moment its store is emptied - a parked getMore is answered at once with `ChangeStreamHistoryLost` (286), the same answer clients already key their restart on - and logs one line with the count. Clients re-establish their streams once the sync is complete.

#### InMemoryDriver: a history-lost burst is throttled and no longer logged at ERROR (#380)
`failHistoryLost` logged every ended stream at ERROR, unthrottled. On the node above every resume attempt of the connected clients landed behind the drop, and the node wrote 186,465 identical ERROR lines (66 MB) in five seconds, burying everything else that happened in that window. The condition is an expected, client-handled one (the same reasoning as #331 and #361), so the line is now INFO, and a burst is reported at its powers of two only (1, 2, 4, 8, ... with the running count), the rest at DEBUG; the count resets after a minute of quiet. This is the throttling PoppyDB's `WatchCursorManager` already applied one layer up, where the same burst came out as 18 lines. The wire contract is unchanged: every ended stream still carries the `ChangeStreamHistoryLost` marker.

#### PoppyDB: change stream registrations are counted (#380)
What drove ~40,000 registration attempts per second at the re-syncing node is undecided: `ChangeStreamMonitor` paces its retries at one second, and the repetition was not paced by network round-trips either. Every change stream registration that reaches a node is now counted - ahead of the RECOVERING gate, so refused attempts count too - with the subset that carried a resume token. The lifetime totals are in `serverStatus.changeStreams` (`registrations`, `resumeRegistrations`, `open`) and in the CLI's `PoppyDB alive` line every ten seconds, so the rate at the next rolling restart is a delta between two lines.

## [6.3.10] - 2026-09-19

### Changed

#### Default read preference is `primaryPreferred`, no longer `nearest`
`DriverSettings` shipped with `nearest()`. On a replica set that was effective through node selection, on a mongos it never was: every command carried a hardcoded `primaryPreferred` (see below). Now that the read preference goes over the wire, an unconfigured sharded deployment would silently have switched to `nearest` and lost read-your-own-writes after a plain `store()`. The default is therefore `primaryPreferred`: a mongos sees exactly what it always saw, and on a replica set an unconfigured setup reads from the primary, as the official drivers do. Replica-set users who relied on the implicit `nearest` will see the read load move to the primary; set `driverSettings().setDefaultReadPreference(ReadPreference.nearest())` (or the `defaultReadPreferenceType` property) to keep it.

### Fixed

#### Lazy-loading proxies work on Java 25
Byte Buddy checks the class-file version of the running JVM when it builds a proxy class, and 1.15.11 did not know Java 25: every `@Reference(lazyLoading = true)` failed with `Failed to create lazy-loading proxy ... Java 25 (69) is not supported by the current version of Byte Buddy`, regardless of the JDK morphium was compiled with. Byte Buddy is now 1.18.14, and `Morphium.createLazyLoadedEntity` passes a fallback of Java 21 to `ClassFileVersion.ofThisVm`, so a JVM newer than the bundled Byte Buddy knows gets Java 21 proxy classes instead of an exception - the next JDK release does not repeat this.

#### The `$readPreference` on the wire is the one the caller asked for (#362)
`MongoCommand` sent a hardcoded `$readPreference: {mode: "primaryPreferred"}` with every command. On a replica set that was invisible, the driver picks the node itself; behind a mongos this field is the routing criterion, so `driverSettings().setDefaultReadPreference(...)` and `@DefaultReadPreference` were silently dropped on a sharded cluster, and a brief primary loss on a shard produced stale reads the application had explicitly asked to avoid. The connection a read is borrowed for is now stamped with the effective read preference - the requested one or the default, with the PRIMARY-forcing rules for transactions, the read-after-write window and PoppyDB applied - and the command sends that. The rules moved from `PooledDriver` to `DriverBase.effectiveReadPreference()`, so `SingleMongoConnectDriver` applies them too (it used to send `mode: "nearest"` inside a transaction). Being a direct connection, that driver follows the server selection spec: on a `SECONDARY`/`ANY` connection a primary read goes out as `primaryPreferred`, because mongod and PoppyDB use `$readPreference` for the secondaryOk decision and would answer 13435. Tags are not sent with `mode: "primary"` (MongoDB rejects them), a typeless `ReadPreference` counts as none instead of hitting a `switch` on null, and a read that re-borrows its connection after a network error asks for the preference the read had, not the driver default, so the retry is routed like the first attempt. Two behaviour changes worth knowing: a read with `mode: "primary"` that hits an ex-primary right after a step-down now gets 13435 instead of a silent, possibly stale read (the same on PoppyDB, whose secondaries reject primary reads), and `Morphium.reread()` always reads from the primary - its job is to return what is in the database, and a lagging secondary answered with an older version, or with `null` for a document that exists. Contributed by Bernhard Slominski.

#### PoppyDB: elections settle promptly after a failover that follows a priority-takeover yield
A leader that yields to a higher-priority peer refuses to seek election for `priorityTakeoverStepDownSecs` (10s) so the successor can win. When that successor died inside the window, the yielded node - still the best candidate - sat out the rest of it while also denying the remaining lower-priority peer on priority, so nobody could win until the #312 hold expired: 13-18s failovers in `FastResyncTest` on the loaded testrunner and in about one of five local runs (node2 wins the parallel start, yields to node1, node1 is shut down seconds after taking over). The yield's window is now released by the first heartbeat of the successor it made room for; an operator's `replSetStepDown` keeps its full window. A voter that cannot campaign itself (frozen, or inside a stepdown window) no longer denies lower-priority candidates on priority alone, in both the PreVote and the real vote.

#### PoppyDB: a peer's idle-closed election connection no longer costs an election round
A follower's peer connections idle whenever it is neither leader nor candidate, and the peer closes idle connections after its idle timeout. The driver did not notice: an EOF on the reply read came back as a plain `null` with the connection still marked connected, so the first vote request after a failover vanished ("Null response ... for vote request" for a peer that was up), the round was lost and the next election timeout paid for it. `SingleMongoConnection` now closes on EOF, the election client evicts a driver that returned no answer, and a request that failed over a cached connection is sent once more over a fresh one. The reply timeout for election RPCs is derived from the election config (the minimum election timeout, 2s by default) instead of a fixed 500ms that equalled the heartbeat interval and fired under load; at most one heartbeat per peer is in flight, and the "cannot reach peer" WARN waits for three consecutive misses instead of one.

#### PoppyDB: replication backs off from a sync source that answered "not primary" (#364, partial)
The replication loop treated 13435/10107/189 like any other error: reconnect to the same host, watch, fail, again. The host is up and keeps answering exactly that until the leadership change re-targets replication, so this was a CPU-burning loop right when the election needed the CPU. The loop now recognises the step-down shape, drops the connection (which also parks the periodic index sync) and retries with exponential backoff from 1s to a 10s cap, logged once per streak. It is deliberately not a permanent stop: the same host can become primary again, and the leader-discovery callback does not re-fire for an unchanged address. #364 stays open for the driver-level retries beneath the loop.

#### InMemoryDriver: `{x: 2}` matches a stored `2.0`, the same as `{x: {$eq: 2}}` already did (#344)
The two spellings of one equality query gave two answers: the operator path compared numbers via `doubleValue()`, the direct-equality path used wrapper `equals()`, so a stored Double `2.0` answered `{$eq: 2}` but not `{x: 2}`. #342 closed exactly this split for the integral wrappers and deliberately left floating point alone. MongoDB treats int32/int64/double as numerically comparable, so the direct path now follows the operator path - but with an exactness check rather than a cast: a Long equals a Double only when the double is an integer value that converts back to the very same long. `9007199254740993L` (2^53+1) has no exact double form and must not match `9007199254740992.0`; comparing through `doubleValue()` would have turned a missed match into a wrong match. Applied in both matchers (`QueryHelper` and the compiled one that `find` runs), in the compiled `$in`/`$nin` hash sets, in the multikey list branch, and in `IndexKey` canonicalisation, so an index built over doubles answers an integer probe and vice versa. `$all` had escaped #342 entirely: both matchers looked the operand members up in a raw `HashSet` of the stored list, so `{$all: [2]}` missed a stored `[2L]` as well as `[2.0]` while `$in` hit both; it now canonicalises both sides exactly like the `$in`/`$nin` sets. Double vs Double keeps plain `equals()`; BigDecimal remains the decimal128 question of #343.

#### InMemoryDriver: `aggregate` uses the index for a leading `$match` (#375)
`InMemAggregator` materialized the whole collection through a filterless `find()` and ran every stage, including a leading `$match`, over the copies. The `$match` was only handed to `IndexPlanner` to decide what the slow-query log should say: an aggregation with an indexed `$match` over 30.000 documents cost the same ~475ms as one without any `$match`, while the equivalent `find` took 8ms. A leading `$match` is now answered by the driver's own candidate selection (`findAggregationInput`), the same index path `find`/`count` use, and only the matching documents are deep-copied and handed to the remaining stages. The slow-aggregation log line reports the stage and `docsExamined` that actually ran (`stage=IXSCAN, docsExamined=1`) instead of a planner estimate flagged as "diagnostic only", and the aggregator's internal filterless `find` no longer emits a second `COLLSCAN` line next to it.

#### InMemoryDriver: `$project` with only computed fields is an inclusion projection (#377, #378)
`$project` ran in two modes, and a spec without any `{field: 1}` flag landed in the lenient one, which cloned the whole document and only knew `Expr` instances: a raw operator Map like `{flag: {$cond: [...]}}` was iterated by its operator keys as field names, logged `InMemoryAggregation only works with Expr` and never wrote the field. Adding any `{field: 1}` next to it made the very same expression work. mongod treats every computed field as an inclusion, so a computed-only `$project` now behaves like strict inclusion mode: `_id` plus the computed fields, evaluated through the one resolver (`projectComputedValue`) that handles literals, `"$field"` references, `Expr` and raw operator Maps. Exclusion mode is left for specs that consist of `{field: 0}` flags only; the unreachable `Expr`-only branch is gone, and the `$merge` `whenMatched` projection follows the same mode decision. Note for callers that relied on the old behaviour: `agg.project("avg", Expr...)` after a `$group` now returns only `_id` and `avg`, as it does on mongod. Mixing `{field: 0}` with a computed field, which mongod rejects, still ignores the exclusion rather than erroring - deliberately left as the open question in #378.

#### InMemoryDriver: `$group` accumulators evaluate expression operands (#376)
`{$sum: {$cond: [...]}}` silently produced 0, because `InMemAggregator`'s accumulators only recognised a literal or a `"$field"` reference as operand and fell through on a raw operator Map or an `Expr` built via the Java API. `$avg`, `$min`, `$max`, `$first`, `$last`, `$push` and `$addToSet` had the same gap. All eight now resolve the operand through the same evaluator `$project` uses for computed fields, with non-numeric results ignored by `$sum`/`$avg` and null never winning `$min`/`$max`, matching mongod. The `{$cond: {if, then, else}}` object form is now accepted by `Expr.parse` as well.

#### InMemoryDriver: `$sum` over a `"$field"` reference no longer fails on missing or non-numeric values
The field-reference fast path of `$sum` cast the document value to `Number` unchecked. One
document without the field (or with a string in it) took the whole aggregation down with a
`NullPointerException`, surfaced as `ok:0` to the caller. The expression path next to it
already skipped such values. Both paths now behave like mongod: missing and non-numeric
values simply do not add up.

## [6.3.9] - 2026-09-16

### Added

#### PoppyDB: `shutdown` over the wire actually stops the node (#356)
`{shutdown: 1}` fell through to the embedded driver and answered `ok:0`, so SIGTERM was the only way to stop a node - every rolling restart needed shell access. `MongoCommandHandler` now wires the command to `PoppyDB.shutdown()`: a primary steps down first (unless `force: true`) and refuses re-election for 60s, so a rolling restart hands off leadership instead of black-holing writes. No secondary catch-up wait yet, so unreplicated writes at that moment can still be lost. `PoppyDB.shutdown()` is now guarded by a compare-and-set so the CLI's SIGTERM hook, an embedding application and the wire command cannot run it twice.

#### PoppyDB: `getLog` answers from an in-memory ring buffer, `setParameter logLevel` at runtime (#356)
`getLog` returned an empty list for `startupWarnings` and `"unknown log"` for everything else, so the first diagnostic command an operator types gave nothing. `LogRingBuffer` is now a bounded Logback appender on the root logger (1024 lines, mongod's RamLog size), answering `getLog` in mongod's shape including real `startupWarnings`. Its companion, `setParameter: {logLevel: N}` (0-5), moves the root logger at runtime so a node can be raised to DEBUG without a restart, though Logback's fewer levels mean the value is quantized to 0, 1 or 3. Both the appender and the level change are JVM-wide and are not undone by `shutdown()`.

### Fixed

#### PoppyDB: maintenance commands survive RECOVERING, unsupported mongod commands are refused honestly (#356)
`dumpNow` and `dumpStatus` were not in the control-plane set, so a re-syncing secondary rejected them with 13436 - exactly the node you most want to dump or inspect mid-incident. Both are control plane now, as is `setParameter`. Commands like `logRotate`, `fsync`, `compact`, `profile`, `connPoolStats`, `replSetReconfig` and `top` used to fall into the generic path and answer a misleading `CommandNotFound`; they now get an explicit `CommandNotSupported` (115) and are left out of `listCommands`.

#### atlas-url accepts standard mongodb:// connection strings, not only mongodb+srv:// (#357)
`resolveAtlasUrlIfNeeded()` handled only `mongodb+srv://` and discarded any `mongodb://` URI, leaving the host seed empty and startup failing with a misleading "no server address specified" - this hit anyone on a managed service without SRV records, such as Azure Cosmos DB or DocumentDB. A `mongodb://` URI is now parsed: its comma-separated host list is taken literally, and userinfo credentials plus `tls`/`ssl`, `replicaSet` and `authSource` are applied as defaults so explicit config still wins. Honoring a connection string on every config path, and the SRV URI's own options, remains open as #358.

#### PoppyDB preserves the MongoDB error code on the generic command-error path (#373)
The generic dispatch catch-all in `MongoCommandHandler` built its `ok:0` failure response from the message alone, dropping any `MorphiumDriverException.getMongoCode()` so a client got a null mongo code it could not act on. The fast paths already kept the code; only this catch-all erased it. It now carries the deepest code from the cause chain, found while adding the client-side retry for `ExceededMemoryLimit` (146), which itself takes a different path but exposed the general trap for any command whose driver error carries a code.

#### Writes refused by the heap watermark (ExceededMemoryLimit 146) are retried instead of failing hard (#293)
`InMemoryDriver.checkMemoryWatermark` refuses document-creating writes with code 146 once heap occupancy crosses the reject watermark, a reading that is deliberately an upper bound the next collector cycle can correct - but `WriteMongoCommand` retried 112, 251, step-downs and network errors while letting a 146 fall through to a hard failure. On the testrunner this surfaced as a flaky `BasicJMSTests` failure, with `Producer.send` reporting an acknowledged message as unacknowledged. The refuse happens before any document is created, so retrying cannot double-insert, and all three shapes the wire carries (thrown from `readSingleAnswer`, thrown from `sendCommand`, and a direct-insert `writeErrors` entry) are now covered. Retries back off and give up after the usual attempt count, so a heap that really is full still surfaces to the caller.

#### The sync-completion release is reached under load: a high-water mark instead of "queue empty right now" (#370)
`localDataComplete` only flipped true when the batch processor found the event queue empty at a tick, but under sustained write load the queue is rarely empty, so a node whose sync had actually completed could stay unreleased indefinitely - and since #352 this flag also gates candidacy, so a replica set under load could end up with no eligible candidate after the primary died. The manager now records the highest sequence delivered when the snapshot finished and releases once the applied sequence has passed it, which is reachable under load rather than in spite of it. That mark is reset whenever a session is discarded, so a stale mark cannot leak into the next capture; the old empty-queue rule remains a fallback for streams with no sequence information.

#### A node no longer serves empty reads as SECONDARY between startup and its first sync (#371)
Between accepting connections and the start of its initial sync, a replica-set member reported `SECONDARY` and answered data reads successfully but empty, because both wire guards keyed on "the replication manager is syncing," which is false before the manager even exists - the same shape #352 addressed, reached through a different door. A member with peers now starts in an explicit "data not yet authoritative" state from process start until a sync completes or it becomes primary, honored by `hello`, `preDispatch` and `replSetGetStatus`; standalone nodes are exempt, but dump-restored nodes are deliberately not. Operationally, a member restarted into a set with no current primary now stays unavailable until one exists, unlike mongod's oplog-backed secondary reads. This required moving `saslStart`/`saslContinue`/`logout` to the control plane, since under `--auth` election clients must authenticate against peers before any leader exists.

#### Chaos harness: a probe that does not perturb the run, exact accounting, and a diverge scenario that fails when it cannot diverge (#372)
The once-a-second probe used `countDocuments()`, which this driver turns into a full-collection copy (#355), allocating heavily and even taking a node down with an OutOfMemoryError under the heavy profile - contaminating other failures in the same run. The probe is now `find().limit(1)`, a constant-cost check that still distinguishes data, no data and error. The dump-guard scenario's burst is now counted as acknowledged, and the diverge scenario injects its marker at the command level, persists it with `dumpNow`, and verifies it actually diverged before asserting on the restart.

#### A superseded ReplicationManager is refused at the write, not merely asked to stop (#323)
`stop()` joins the sync thread with a 5s bound against a 60s read timeout, so the join routinely loses and an abandoned thread can resurface with a completed read in hand, inserting documents from the old primary into data that now belongs to its successor - cooperative cancellation alone could not close this, since the thread can be descheduled between passing a check and reaching the write it guards. The ownership check now sits at every path that writes to the local driver: `runLocalApplyCommand`, the change-stream bulk insert, and the two admin-collection drops in `clearLocalDatabases()`. This shrinks the window rather than closing it - the check and the write are still two statements a thread can be descheduled between - but the window no longer spans a network read.

#### A node in the middle of a re-sync no longer dumps its empty state over the last good dump (#352, partial)
A resync drops the local databases before copying a fresh snapshot, leaving the store legitimately empty in between; the wire already refused commands in that window, but the in-process dump path did not, so a periodic tick or the final shutdown dump could rename an empty file over the last good dump. The periodic tick, both `dumpNow` paths and the shutdown dump now refuse while re-syncing, tracked via a flag on the node itself rather than the ReplicationManager, which `shutdown()` nulls before its final dump. Clearing the store also marks the node's data incomplete, which the candidacy guard already honors - without this, a mid-resync node could be promoted to primary while holding an empty store. In-process readers other than the dump path still see the empty phase, which remains open in #352.

#### `replSetGetStatus` no longer calls a node usable while it answers nothing (#356, partial)
A secondary re-running its initial sync rejects every data-plane command with 13436 and already advertises `secondary:false` in hello, but `replSetGetStatus` - the command an operator checks - still reported `stateStr: "SECONDARY"` regardless, so a rolling restart driven off that answer could walk through nodes that each held nothing while every check stayed green. It now reports STARTUP2 before a node has data of its own and RECOVERING while re-syncing, the same distinction mongod makes. The status document also gained real numbers (`date`, health, heartbeats, per-member progress) that `ReplicationCoordinator.getStats()` had computed all along but never surfaced, with PoppyDB's own write-sequence progress kept in a separate `poppyReplication` sub-document. Still open in #356: a working `shutdown` command, and `getLog`.

#### Memory watermarks no longer decide on an incoherent heap reading (#368)
`heapUsedAfterGcPercent` summed `MemoryPoolMXBean.getCollectionUsage()` across heap pools, but under G1 a young collection doesn't touch the old generation, so the sum blended a fresh reading with one that could be minutes old and reported wildly different percentages for the identical live dataset depending on GC timing - enough to trigger `ExceededMemoryLimit` on a heap that was actually 30% free. The reading now comes from a GC notification's `GcInfo`, capturing every pool as of one known instant, with only the most recent collection's reading kept as an upper bound on the live set. A write is refused only when this reading and the raw `used/max` gauge are both over the watermark, keeping the hot path cheap. This intentionally errs toward occasional false refusals (recoverable via retry) rather than forcing a blocking full GC at peak pressure to get a precise answer.

#### The restore reads a dump incrementally, so its size no longer has a ceiling (#366)
`restoreInternal` called `readAllBytes()` and decoded the result into a single `String` before parsing, capping any database near a `byte[]`'s 2GB limit or a `String`'s ~1GB character limit - a large PoppyDB 6.3.8 dump hit this and came back dead on restart, with the JVM staying up with nothing listening so systemd reported it healthy. The dump is now parsed straight off the gzip stream via json-simple's `parse(Reader)`, removing both buffers; streaming alone still left a full second copy of the database reachable during conversion, so `restoreDumpValue` now converts dump values in place through a custom `ContainerFactory`, replacing marker values (Date, UUID, ObjectId, byte[]) via `setValue`/`set` instead of allocating a parallel structure. On the dump that exposed this, restore went from an `OutOfMemoryError` to completing cleanly with zero full GCs.

#### A failed restore no longer leaves a running process with nothing listening (#366)
`PoppyDBCLI`'s restore-failure handler already logged the failure and called `setLocalDataComplete(false)` on `Exception`, but an `OutOfMemoryError` is not one - it walked past every catch block into `main`, leaving the process alive on its non-daemon threads with nothing bound to its port, which an init system reads as a healthy service. The handler now catches `Throwable`. One behaviour changed as a side effect: a legacy non-UTF-8 dump (#306) needs a rewindable stream for its ISO-8859-1 retry, so only the file-based entry points still support it; `restore(InputStream)` now fails with a message naming the entry point that can.

#### `dropDatabase` no longer leaves TTL and capped rules behind (#369)
Dropping a database cleared its documents and index definitions but left the per-collection TTL and capped registries in place, so a collection recreated under the same name inherited rules `getIndexes()` no longer reported - verified on PoppyDB 6.3.8, where reloaded documents were expired by a TTL index that had supposedly gone down with the database. `drop(db, collection, wc)` and `setDatabase()` already purged these registries; the whole-database drop was the only path that forgot. It now performs the same cleanup for `collectionsWithTtlIndex`, the expiry queues and the three capped bookkeeping maps.

#### A write retry after a lost reply no longer fails on its own insert
When a write's reply is lost, `WriteMongoCommand` re-sends the command on a re-resolved primary, but since Morphium assigns `_id` on the client, that retry could collide with its own first attempt if that attempt had actually committed, and mongod's `E11000` turned a successful write into a reported failure. This was seen on the production message bus repeatedly, mostly surfacing as an HTTP 500 for a message that had in fact been stored and processed normally. A duplicate-key error is now reconciled when the command was re-sent after a network error, the violated index is `_id`, and the reported id is from this batch; any other collision remains an error. Update and delete are untouched, since their lost-reply problem needs real `(lsid, txnNumber)` deduplication (#293).

### Changed

#### `$group` no longer re-derives its constant spec for every document
Counting a collection through the aggregation path cost far more than the scan underneath it, because `$group` copied each incoming document unnecessarily and re-interpreted its group spec - constant for the whole stage - on every single document, allocating a fresh `_id` string and accumulator pipeline each time. The non-Map `_id` spec is now interpreted once before the loop, and `$sum` binds its result map and operand once, eliminating the throwaway allocations. This measurably drops `$group`'s per-document cost and the counting pipeline end to end. The structural cost of materializing and deep-copying the entire collection for aggregation and `count` paths remains and is tracked separately.

## [6.3.8] - 2026-08-31

### Fixed

#### A healthy replica-set follower could wipe itself over a phantom hash mismatch
A healthy PoppyDB follower dropped its own database and re-synced from scratch even though it held the same data as the primary, because `handleDbHash` hashed BSON bytes verbatim while the insert and upsert replication paths could produce the same logical document with different key order. The consistency check misread the resulting hash mismatch as real divergence and fell back to a destructive full sync (drop then copy). The hash now canonicalizes key order recursively before encoding, while array order stays significant since it is part of BSON equality. The full sync path itself is still drop-then-copy, so a genuinely diverged follower still has a brief window with an empty collection.

#### The change stream stall watchdog no longer misreads normal idleness as a stalled cursor (#346)
The watchdog produced a flood of false alarms on the genios acceptance cluster, each discarding a healthy cursor and rebuilding it without a resume token, because its predicate treated "silent for two poll intervals AND the poll returned something" as a stall — neither half actually means the cursor fell behind. The real driver was messages nobody ever marks processed, which linger for their full TTL and keep the backlog flag permanently true. The watchdog now requires the timestamp of the oldest unprocessed message to hold steady for a full threshold instead of reacting to one poll observation. This makes detection traffic-gated: under very low traffic a silently dead cursor may not trip the watchdog, relying instead on the fallback poll or the separate suspect-path detection.

#### The poll no longer re-fetches answers nobody awaits, for their whole TTL (#348)
Answers to fire-and-forget requests are deliberately left without a `processed_by` mark so a listener registered later can still receive them, but the poll's relevance filter admitted every such answer and re-fetched it on every tick for its entire TTL. Because answers sort ahead of regular messages, this caused exactly the starvation the relevance filter was meant to prevent, and it also kept the backlog flag permanently true, feeding the false stall alarms fixed in #346. The poll now only admits answers this instance is actually waiting for, matching `inAnswerTo` against its own waiting sets rather than admitting any non-null value. The change stream still delivers every answer once; it is just no longer treated as backlog to re-fetch.

#### Poll and messaging tests: gaps closed alongside the fixes above
`DualChannelMessaging` had no test coverage for the #348 narrowing even though the change touched three of its query sites. Six new tests now cover the DM lane and main lane separately, for orphaned answers as well as answers awaited by queue and by callback. `awaitedAnswerIds()` also now logs a throttled warning once the awaited set passes 5000 entries, since that set ships as an `$in` list on every poll tick.

#### The answers-only poll branch threw a swallowed ClassCastException on every hit
The no-listener shortcut in `getMessagesForProcessing()` returned `idList()`, whose unbounded generic smuggled raw `MorphiumId`s into a list typed as `ProcessingQueueElement`, so the first non-empty result threw a `ClassCastException` that the poll loop's own catch swallowed. In the "no listeners registered, awaiting answers via sendAndAwait*" configuration this silently killed both the poll fallback and the stall watchdog, leaving the change stream as the only delivery path. Reachable only with the status info listener disabled, which is why no test ever hit it. Both branches now build their elements through one shared, type-tolerant mapper, and the shortcut sorts by `(priority, timestamp)` like the main branch instead of taking an arbitrary window.

#### PoppyDB: the messaging insert fast path would have hit the same missing-token bug (#347)
The #347 sweep found a second synthetic event without a resume token: the messaging insert fast path in `MessagingOptimizer` built its event with neither `_id` nor `clusterTime`. The path is currently dead code with no caller, so this was a latent trap for whoever enables it rather than an active bug, but it now carries a token like every other event. Since the real event has already been emitted by the time this fast path would run, it reuses the current sequence rather than minting a token no replay buffer would match. A full sweep of `poppydb` found no further producers of change stream documents without `_id`.

#### PoppyDB change stream events are now readable by spec-compliant drivers (#347)
Two wire defects made every official MongoDB driver abort a change stream against PoppyDB, though Morphium's own tolerant driver never noticed: the synthetic `lock_released` event carried no resume token at all (a document without `_id` makes spec-compliant drivers close the stream), and every event's `clusterTime` went out as a BSON int64 instead of a BSON timestamp, which typed decoders such as the official Java driver reject. Both are now fixed at the wire boundary in `WatchCursorManager`, leaving `morphium-core` and the `ChangeStreamEvent` API untouched: the synthetic event gets a token built from the current (non-replayable) sequence, and `clusterTime`/`operationTime` are now encoded as proper timestamps derived from the event's own sequence instead of a nonsense 1970 value. Note for consumers: `ChangeStreamEvent.getClusterTime()` against PoppyDB now returns the same raw timestamp encoding real MongoDB uses, not epoch millis, though nothing in Morphium itself reads it.

## [6.3.7] - 2026-08-26

### Added

#### Documented: `InMemoryDriver` is unsuitable for on-disk format tests (#336)
A value that reaches `InMemoryDriver` unmapped bypasses normalisation and is stored verbatim as a raw Java object, unlike the wire drivers which serialise every command through `BsonEncoder` — affecting far more than `java.time` (enums, `Character`, `Short`/`Byte`, `Float`, primitive arrays, `Calendar`, `ObjectId`). This is invisible from query results, since the in-memory driver leaves both the stored value and the filter unnormalised, so a format test asserting on query outcomes passes against `InMemoryDriver` for the wrong reason. Nothing written through the normal Morphium API is affected, since the ObjectMapper normalises those values first. `docs/howtos/inmemory-driver.md` now documents the full type table and recommends pinning on-disk shapes against a real MongoDB or PoppyDB instead; a new `@Disabled` test pins the divergence until the in-memory write path is normalised in 6.4.0.

#### Opt-in: `java.time` types can be stored as native BSON Date (`useBsonDateForJavaTime`)
`ObjectMappingSettings#setUseBsonDateForJavaTime(boolean)` (default `false`) makes `LocalDate`, `LocalTime`, `LocalDateTime` and `Instant` marshal to a native BSON Date instead of Morphium's own per-type formats, bit-compatible with the official MongoDB Java driver's jsr310 codecs. It applies only to scalar fields; container elements keep the existing `{"value": …}` wrapper with a native `Date` inside, so a native date query against a container still has to address `field.value`. The update APIs follow this flag too (per #335), though raw `Doc.of(...)` calls through `BsonEncoder` still write the legacy format regardless. With the flag off (the default) nothing changes on disk, and reading is tolerant of both shapes either way, so the flag can be toggled at runtime.

### Changed

#### `set()` / `push()` / `addToSet()` now write the same on-disk shape as `store()` for custom-mapped fields (#335)
The update APIs routed custom-mapped values through `marshallIfNecessary`, which had no custom-mapper branch, so such values reached the driver unmapped — unqueryable on the in-memory driver, and for container elements, written in a different shape than `store()` (`set("dateList", …)` wrote `[18997]` while `store()` wrote `[{"value": 18997}]`), so a query could silently miss half the matching documents. The update path now consults the custom mappers with exactly the shape `store()` produces, following `useBsonDateForJavaTime` dynamically, so both write paths are byte-shape-identical. Documents previously written via the update APIs into custom-mapped container fields keep the old flat shape and need a one-time re-save via `store()` to match. As a side effect, `BigDecimal` values written only via `set()`/`push()` now lose their extra precision, converging (deliberately) on `store()`'s long-standing lossy-`double` behaviour, tracked under #334.

### Fixed

#### Dump-restored TTL indexes no longer crash peers' initial sync - full-cluster restart recovers again (#340 follow-up)
The #340 restore recreated indexes using the JSON parser's number types, registering `expireAfterSeconds` and other numeric options as `Long` instead of `Integer`; when a peer's initial sync fetched those indexes via `listIndexes`, `IndexDescription.fromMap` threw on the type mismatch and the sync failed in an endless retry loop. This only surfaced after a full-cluster restart with no healthy peer left to sync from, leaving two of three nodes stuck in recovery and the cluster running on one node — a rolling restart hides the bug completely. It's fixed on both sides: the restore now normalizes the known Int32 option fields back to `Integer`, and `fromMap` now coerces numeric values against the declared field type instead of failing on a harmless wrapper mismatch. A node stuck in an identical sync failure now also escalates to an unmissable `NODE STUCK IN RECOVERY` log line after five consecutive failures.

#### InMemoryDriver: integral query values match across Integer/Long - a long field answers its own integer query again (#342)
`find({counter: 2})` returned nothing for a stored `2L` because equality compared by wrapper type, so a `long` field never matched an integer query literal; after a dump/restore this got worse since the JSON parser delivers every number as `Long`, so even `int` fields silently stopped answering integer queries — which made the #340 index fix only half effective. The comparison now happens in the matcher across every path that compared by wrapper type (interpreted and compiled matchers, `$in`/`$nin` sets, and the index equality path, where `IndexKey` now canonicalizes integral wrappers to `Long`), always exact via `longValue()` so values past 2^53 cannot collapse. The fix is deliberately scoped to integral wrapper types only; `Double`/`Float`/`BigDecimal` equality is unchanged, and the existing numeric operator paths (which already compared via `doubleValue()`) are unaffected.

#### setDatabase() no longer leaves stale index/TTL/capped bookkeeping of the replaced contents (#341)
`setDatabase()` swapped a database's collection map but left seven derived per-namespace structures (index definitions, index stores, TTL registration/queues, capped config and size caches) describing the data that had just been replaced. In the in-process PoppyDB restore case, this meant serving indexed reads from documents that no longer existed and listing TTL indexes that would never actually expire the restored data — invisible before because restoring into a fresh driver finds all seven structures empty anyway. The fix reuses the wholesale-invalidation contract already used by `drop()`/`resetData()`: the per-namespace structures are discarded and the index-store epoch is bumped before removing the stores, and TTL queues are removed rather than emptied in place so they get properly re-bootstrapped. Index definitions are deliberately not carried over, since `restore()` recreates the correct ones right after the swap (#340).

#### PoppyDB dump/restore carries index definitions - TTL indexes survive a full restart (#340)
Dump files held only documents, never indexes, so after a full cluster restart with no running peer to copy indexes from via initial sync, all indexes silently vanished — TTL indexes stopped expiring, letting a hot collection grow unbounded, and every query fell back to a collection scan. A rolling restart hid the loss entirely, since any surviving node lets initial sync rebuild indexes on restarted peers. Dumps now carry an optional `indexes` section per collection in the same wire shape initial sync already uses, and restore recreates indexes only after inserting the documents, since index creation seeds a TTL index's expiry queue from documents present at that moment. Old dumps without the section restore exactly as before, dumps with it remain readable by older versions (which ignore unknown keys), and a failed index recreation never costs data — it's reported via `getFailedIndexes()` and logged as an unmissable warning.

#### A read preference stored via asProperties() silently reverted to nearest on reload
`DriverSettings.defaultReadPreference` was `@Transient`, so a config written via `asProperties()` and reloaded via `fromProperties()` silently lost the setting and fell back to the class default `nearest()` — turning every read-after-write on a replica set into a coin flip against replication lag. Single-node deployments and the in-memory driver never showed the effect, and it stayed hidden further because an entity's own `@DefaultReadPreference` annotation takes precedence over the config. The read preference's type name is now a normal serializable field, rebuilt into the preference object whenever the two drift apart, fixing both the properties round trip and `createCopy()`. Tag sets are still not carried through the properties representation, so a tagged preference keeps its type but loses its tags across a round trip.

#### CHITSPERC/CMISSPERC reported NaN instead of 0 before any cached read had happened
`Statistics.java` computed `CHITS/(CHITS+CMISS)*100` unconditionally, so before any cached read happened the ratio was `0.0/0.0 = NaN`, which Prometheus/OTel exporters silently drop — making a fresh application's cache-hit-ratio metric appear entirely missing instead of a real 0%. Found while verifying the quarkus-morphium observability module against a live otel-collector/Prometheus stack. Both percentages are now guarded against the zero-denominator case and computed from one consistent snapshot of each `AtomicLong` instead of reading it three times.
#### PoppyDB: secondaries no longer leak ~800 bytes of heap per replicated event
`InMemoryDriver.runCommand()` stores every reply in an internal by-id map that is only cleared when the caller fetches it, but the `ReplicationManager` apply path and `WatchCursorManager`'s change-stream setup discarded the returned message id for most operations, so secondaries leaked one abandoned reply per replicated event forever (measured at roughly 0.8 GB/day at production rates) until the node hit its memory watermark. All apply sites now fetch their result like the bulk-insert path always did, which also surfaces write errors that were previously swallowed silently. As defense in depth, the driver's by-id result store now evicts entries older than a bounded window (`-Dinmemory.maxPendingCommandResults`, default 10,000 ids) with a rate-limited warning, and `resetData()` now clears the store too.
#### SingleMongoConnection: every heartbeat hello re-ran the full SASL handshake
`getHelloResult()` re-ran a complete SCRAM authentication on every heartbeat hello, even over connections that had already authenticated, though MongoDB auth state is bound to the socket for its lifetime — producing one full SASL exchange per second per client per pooled connection, measured at roughly 7,200 authentication log entries per hour per node with unchanged connection ids. Authentication state is now tracked per connection and re-run only on a fresh socket or after logout. `SingleMongoConnectDriver` was never affected, since its heartbeat uses a bare `HelloCommand` without the auth follow-up.

#### PooledDriver: idle long-lived clients no longer rebuild their connection pool every 30 seconds
A long-lived `PooledDriver` client with little traffic tore down and rebuilt its pooled connections continuously, because `lastUsed` is only refreshed by real application borrows, not by the per-second heartbeat hello, so the idle sweep declared every pooled connection of a quiet client idle after `maxConnectionIdleTime` (30s default) and the refill loop immediately recreated it. Measured in production on a 3-node replica set at roughly 1.5-4.3 new TCP connections per second per node, sustained for hours. The fix keeps idle eviction shrinking only the surplus above `minConnectionsPerHost`, while the base stock now recycles solely via `maxConnectionLifeTime` (10min default) instead of the idle timer. Secondaries were hit hardest, since primaries stay warm through real application borrows.

#### Container fields of scalar-mapped types (BigDecimal, Character, Atomic*, LocalDate, ...) now deserialize correctly (#334)
`List`/array/`Map` fields whose element type has a custom mapper with a scalar `marshall()` result are stored element-wise as a `{"value": <scalar>}` wrapper, but the read path had no branch recognizing this shape, so the raw wrapper `Map` survived into the loaded container and the first typed access threw a `ClassCastException` (or, for typed arrays, failed the whole entity read). The fix is deliberately read-side only — the on-disk write format is unchanged — since a write-side fix tried in PR #333 measurably changed the stored shape and broke rollback and mixed-version compatibility. Unwrapping is generic over registered custom mappers and narrowly scoped: a map is only treated as a wrapper if the declared element type has a registered mapper and the map carries exactly the key `value` (plus optionally `class_name`), so fields that legitimately contain a `value` key are left untouched.

## [6.3.6] - 2026-08-21

### Fixed

#### PoppyDB: ordinary client disconnects no longer flood the log with ERROR lines (#331)
All three Netty `exceptionCaught` handlers (decoder, encoder, command handler) logged every
exception unconditionally at ERROR, including plain client disconnects like `Connection reset by
peer` — a routine occurrence during deploys and restarts that flooded the log (140 ERROR lines in
40 minutes from one reconnect-looping client on ACC). The three sites now share one rule: the
IOException family (reset by peer, broken pipe, timeouts) logs at DEBUG, everything else stays at
ERROR with the full stack trace. Close behavior is unchanged.

#### PooledDriver: a rolling restart can no longer erode the topology into permanent silence (#330)
During a rolling restart, the membership-removal path compared normalized host keys against
un-normalized hello names, so a hello with different casing removed the very host it had just
added — eroding both the hosts map and the running host seed to empty, which turned
`reseedIfAllHostsEvicted` into a silent no-op and left the heartbeat cycling over nothing forever.
Fixed on four layers: the removal comparison now normalizes like the add path, membership removal
is only accepted from the PRIMARY's hello, the originally configured seed is restored when eroded
to empty, and the heartbeat is now self-rescheduling with a watchdog that detects silent cycles
and forces a reseed.

## [6.3.5] - 2026-08-21

### Fixed

#### ChangeStreamMonitor: a discarded resume token could be resurrected — clients hammered `ChangeStreamHistoryLost` resumes forever (#329)
When the server ended a stream with `ChangeStreamHistoryLost`, the monitor correctly discarded its
resume token and restarted fresh — but `run()`'s finally-block adoption then read the token back
off the dead `WatchCommand` and resurrected it, so every retry resumed with the token the server
had just declared dead. Against PoppyDB, whose sequence space used to reset on restart, this
turned every connected client into a resume-hammering loop the moment the server came back (the
2026-08-21 ACC bus outage). The deliberate discard now suppresses exactly that one
finally-adoption; ordinary errors keep the existing gap-protection adoption.

### Added

#### PoppyDB: the change-stream sequence survives restarts (`sequence-state.properties`) (#329)
A restarted server used to issue change-stream tokens from 0 again, which blinded the
destructive-resync guard's sequence comparison — a healthy restarted primary looked
indistinguishable from a stale one, so ACC secondaries livelocked in a refuse/re-register cycle
instead of resyncing. The sequence is now persisted alongside every dump (periodic, on-demand, and
shutdown) and restored monotonically with headroom for increments a crash may not have persisted.
Without a dump directory, nothing changes.

## [6.3.4] - 2026-08-21

> **Defective release — do not use in production, upgrade to 6.3.5.** The server-side strict
> resume-window guard added here, combined with the client-side resume-token resurrection bug
> (#329, present in 6.3.4 and every earlier version), turns every connected client into an
> endless `ChangeStreamHistoryLost` resume loop after a PoppyDB restart (or, on real MongoDB,
> once a consumer's resume point falls off the oplog). Fixed in 6.3.5.

### Added

#### PoppyDB: `dumpNow` returns immediately, and every dump write is crash-safe (#317)
`dumpNow` used to block the client (and the server's I/O thread) for the whole dump; it now
starts the dump and answers immediately with `status: "started"` or `"alreadyRunning"`, and one
shared guard now prevents the periodic scheduler, the on-demand command, and the shutdown dump
from ever overlapping. Separately, `InMemoryDriver` no longer writes straight into
`<db>.morphium.gz`, which truncated the last good dump the moment a new one started — each
database is now written to a temp file, fsynced, and atomically moved into place, so a crash
mid-write leaves the previous dump intact. The programmatic `PoppyDB.dumpNow()` stays synchronous
but returns `-1` when it skipped due to another dump running.

#### `sendMessages()` / `sendAnswers()` — genuine client-side batching for Messaging
Prompted by a batch-throughput benchmark, `@WriteBuffer` turned out to be the wrong tool for
messaging — a poll-and-wait mechanism that becomes a throughput ceiling under load rather than a
booster. `MorphiumMessaging` now offers `sendMessages(List<? extends Msg>)` as a first-class API,
sending a batch as one or more real bulk-insert wire calls grouped by target collection, with a
default `sendAnswers()` built on top for replying to many requests at once. The single-message
`sendMessage()` path is unchanged; both paths now share the same sender/senderHost/TTL-default
logic via factored-out helpers.

### Changed

#### `dumpNow` reply and completion semantics (#317) — **behavior change**
The `dumpNow` admin command used to answer `{ok: 1, databases: N}` only after the dump had
finished writing to disk. It now answers immediately with `{ok: 1, status:
"started"|"alreadyRunning"}`, and the `databases` count is gone since the command no longer knows
it at return time. Behavior change: anything that read `databases` or treated a successful reply
as "dump is on disk" must instead poll `dumpStatus.lastDumpMs` until it advances; the programmatic
`PoppyDB.dumpNow()` keeps its synchronous contract and count, but returns `-1` when it skipped
because another dump held the guard.

### Fixed

#### Change stream: a resume is now verified inside the replay, not just before it (#320)
`canResumeChangeStream` was validated at watch registration, but the actual replay ran later on
another thread while eviction runs concurrently on every write — so a resume that passed
validation could still silently lose events in that gap, and only PoppyDB's replication resumes
were checked at all (ordinary resumes via `ChangeStreamMonitor`/messaging were never gated).
`replayHistory` now verifies the window itself after the replay completes, checking that every
token was either still buffered or already delivered live, and fails loud with the existing
`ChangeStreamHistoryLost` marker instead of silently starting from now or missing a relevant
namespace drop. Both known consumers already key their recovery off that marker, so a silently
gapped stream no longer exists.

#### Change stream: live events can no longer overtake a resume's history replay (#319)
A resumed watch registers its subscription before replaying history, which let live dispatch race
the replay into the same consumer — a live event could arrive before the replayed events it
followed, and past the dedup window, even be delivered twice. For a PoppyDB secondary applying
updates as `_id`-keyed upserts with no already-applied check, that inversion silently overwrote
newer documents with older ones or resurrected deleted ones, triggered by any replication
reconnect under load. The subscription now carries an ordering barrier: live events are staged in
a bounded buffer during replay and drained in token order only once the replay completes; if live
writes outrun that buffer, the stream ends loud with `ChangeStreamHistoryLost` instead of
reordering silently.

#### PoppyDB: watch-cursor queues are byte-bounded - one slow consumer can no longer pin gigabytes (#321)
The per-cursor event queue was bounded by count only (10,000), but each queued event shares its
`fullDocument` payload with the replay buffer, so a single slow or stalled consumer could pin
gigabytes of memory that byte-based eviction elsewhere could never free — the same failure family
as the 2026-08-14 ACC incident, just one layer further along. Each cursor's queue now has a byte
budget (default 64m, `--cursor-queue-budget`), and overflow kills the cursor through the same
centralized path as the existing count cap, since delivery runs synchronously on the writer thread
and blocking or dropping-oldest are not viable options there. A single oversized event is still
delivered while the queue is empty, so the budget never imposes a hard document-size cap.

#### Messaging: the polling path no longer dies on int64 message fields
The poll path in `SingleCollectionMessaging` (and its twin in `DualChannelMessaging`) cast
`priority` hard to `Integer` and `timestamp` to `Long`, but a message whose numeric fields arrive
as the other boxed type — which demonstrably occurs after a PoppyDB failover — threw a
`ClassCastException` and silently killed every poll, exactly the path that recovers the backlog
after a changestream outage. The changestream path of the same class already handled this
tolerantly via `((Number) prio).intValue()`; both poll paths now follow the same rule.

#### PoppyDB: a stopped sync thread no longer writes into its successor's data (#323, part 1)
`ReplicationManager.stop()` joined its initial-sync thread with a 5s bound, but the sync
connection read with a 60s timeout that ignores `Thread.interrupt()` and the copy loop checked
neither `running` nor interruption anywhere — so the join lost routinely, and the abandoned thread
later inserted stale documents from the OLD primary into the replacement's own sync data. The copy
loop is now cooperatively cancellable at each database, collection, and crucially before the local
insert, and `stop()` closes the tracked in-flight connection to unblock a socket read stuck on a
slow primary. A remaining part of the issue (a generation check before every local write) stays
open.

#### PoppyDB: the initial sync no longer declares success over a dead watch (#322)
During a secondary's initial-sync snapshot, the primary kills the watch cursor on buffer overflow
rather than blocking, but the secondary's only thread tracking watch-health flags is the very
reader that's parked for backpressure — so the post-snapshot guard trusted a stale "watch is live"
signal and opened the apply gate over a provably dead stream with a real event gap, sometimes
causing a self-sustaining gap-resync-overflow loop. The guard now asks the primary directly via a
new `poppyCursorAlive` command whether the cycle's cursor still exists; if not, the snapshot is
discarded and redone under a fresh watch, and the dead session's buffered and late-arriving events
are dropped instead of applied as stale upserts. The probe runs unconditionally, fails open toward
an older primary that doesn't know the command, and fails closed if the primary is unreachable.

#### InMemoryDriver: the 21st change stream never started, and TTL expiry stopped with it (#325)
Server-side change streams parked a thread of the driver's shared scheduler (a
`ScheduledThreadPoolExecutor` capped at `max(20, 2*cores)`) for their entire lifetime — since that
pool never grows past its core size, the 21st concurrent watch's task simply never ran, silently
producing no history replay while looking healthy (live events still flowed on other threads).
Because the TTL sweep shared the same pool, expiry for the whole node stopped once enough watches
were open — significant for a PoppyDB node serving a message bus, where each client and
replicating secondary opens its own stream. Watch loops now get their own executor that grows with
the stream count, and TTL sweep runs on a dedicated scheduler; this costs one thread per open
stream, so memory use rises accordingly (removing the thread-per-stream shape entirely is tracked
as #328). A watch that failed to register within 5s used to silently return a normal-looking dead
cursor; it now logs the failure.

#### InMemoryDriver: two executor-lifecycle fixes found alongside #325
The TTL sweep was scheduled twice: `connect()` scheduled a new task each time without cancelling
the previous one, leaving the first task alive and unreferenced, sweeping in parallel with its
replacement forever. Separately, the change-stream event dispatcher's field was `final` and never
re-created on reconnect, so a driver that was shut down and reconnected (the documented test
cleanup path) silently dropped every client-mode change stream event afterward, logging one
warning per lost event.

#### PoppyDB never emitted `lock_released` — exclusive messages waited for the poll interval
`MultiCollectionMessaging` deliberately skips its own lock-monitor change stream on PoppyDB and
relies on the server emitting a synthetic `lock_released` event when a lock document is deleted —
but the only producer of that event sat in the generic command path, which direct dispatch
bypassed for deletes since March (16355e3c2). Releasing a lock therefore woke nobody: the freed
exclusive message was only picked up on the next poll round, capping throughput at poll cadence
and producing the msg_lck stall shape under contention. The notification now happens in the direct
`delete` path itself.

#### Replay-buffer accounting drifted, silently disabling the byte budget
An entry could be removed from the change-stream history by two independent parties at once (the
eviction loop and a drop's purge), and `ConcurrentLinkedDeque.removeIf` evaluates its predicate
before the CAS that actually unlinks the node — so a predicate that decremented the counters could
do so even when it lost the race. The counters drifted permanently below the buffer's real weight
(reproduced at -19), at which point `bytes > budget` stopped firing and the byte budget no longer
bounded memory at all. Every removal path now books through one exactly-once guard on the entry
itself, and new `getChangeStreamHistoryActual*()` accessors expose the buffer's real content for
diagnosis on a live node.

#### Watch-cursor bookkeeping leaked, and a failed watch start was answered `ok: 1` (#326)
Three related defects in the cursor delivery path: two of the five cursor-removal paths didn't
unregister the cursor's messaging registration, so terminated cursors leaked into that set forever
and each dead id cost a lookup on every later event-loop notification; `createWatchCursor`
swallowed a failure to start the watch and answered the client `ok: 1` with a dead cursor that
missed every event; and the parked-getMore fix from 6.3.3 had a race where a stream dying between
the terminal-state check and the parking left the request orphaned to return an empty,
successful-looking batch after the full `maxTimeMS`. All three are fixed: removals now go through
one path that also drops the registration, `createWatchCursor` now throws and fails the command,
and the terminal state is re-checked after parking.

#### The replication watermark could move backwards
`applyChangeEvent` advanced `lastAppliedSequence` with a plain `set` while the batch paths used
`Math.max`, but events don't always arrive in sequence order during a resume — an older event
arriving after a newer one dragged the watermark backwards, causing the node to resume from a
point already past and re-apply stale full documents over newer ones. Only non-insert events were
affected, since inserts go through the bulk path's `Math.max` flush. All advances are now
monotonic, except the deliberate reseed after a full sync, which stays a plain set.

#### Messages for topics without a listener starved the messaging poll window
`getMessagesForProcessing()` fetched candidates sorted by `(priority, timestamp)` with
`limit(windowSize)`, and a message for a topic this instance has no listener for is deliberately
skipped without a `processed_by` mark (so a later listener still receives it) — but that let it
re-enter every subsequent poll, sorting ahead of newer arrivals and permanently occupying a window
slot. Under moderate-to-high multi-topic traffic sharing one collection, enough such messages
could starve topics that do have a listener until the blockers expired via TTL. The poll query now
filters to only fetch messages whose topic currently has a registered listener (mirroring the
server-side change-stream relevance filter), while still leaving skipped messages unmarked so a
later `addListenerForTopic()` picks up the backlog. `MultiCollectionMessaging` is structurally
immune since it polls per-topic collections only for registered listeners.

#### PoppyDB change-stream cursors silently dropped events under burst load
`WatchCursorManager.drainEvents()` capped a batch at 100 events with
`while ((event = queue.poll()) != null && count < 100)` — when more than 100 events were pending,
the 101st was polled off the queue before the count check short-circuited the loop, and the
already-removed event was dropped on the floor. Under burst load (found via a benchmark
bulk-inserting 5000 documents in ~150ms) this silently lost roughly 1% of events per cursor,
affecting any bulk write into a watched collection, not just Messaging. Fixed by checking the
count bound before polling, so a 101st event stays in the queue for the next drain; since
`drainEvents()` backs both watch and tailable cursors, this likely also explains the long-standing
`TailableQueryTests` flakiness on PoppyDB previously written off as environmental.

#### GitHub releases carried neither the binaries nor a word of prose
`release.sh` only ever put the test-results table on a GitHub release body (via `--notes-file`)
and never uploaded any asset — the prose and `poppydb-*-cli.jar` on 6.3.0-6.3.2 were added by hand
afterward, a step that got forgotten for v6.3.3, which shipped with an empty description and no
downloadable artifact. Three fixes close the loop: the CHANGELOG's `[Unreleased]` section is now
stamped into `## [X.Y.Z] - <date>` at release time so it's quotable from the tag; the release body
is rebuilt from independent prose and test-report halves instead of being appended to, so
hand-written prose always wins and re-running is a no-op; and every module jar (including the CLI)
is now attached as a release asset, sourced from the local build, a zipped bundle, or Maven
Central. The Maven Central fallback also powers a new `./release.sh --github-assets [version]`
mode that retroactively repairs old releases, which is how v6.3.3 was fixed.

## [6.3.3] - 2026-08-18

### Fixed

#### Replica-set node cut off for good after a restart, with nothing in the leader's log
A restarted node could stay outside its replica set indefinitely: the leader never reopened a socket to it, so the node saw no leader and ran PreVote rounds forever without winning, while only restarting the leader (not the cut-off node) helped. The root cause was a stale cached driver per peer in `ElectionNetworkClient` — a closed `SingleMongoConnectDriver` handed out a wrapper around a `null` connection whose first use threw a plain `RuntimeException`, uncaught by the `MorphiumDriverException`-only eviction, and logged only at TRACE. Peer connections are now validated before reuse and evicted on any exception, with one dial attempt per tick and an unreachable peer reported at WARN.

#### SingleMongoConnectDriver could end up permanently dead (#310)
The same driver defect, fixed at its source since `Morphium` selects this driver whenever no driver name is configured: after a connection loss, the recovery path ran `close(); connect();`, but `close()` also cancels the driver's own heartbeat (interrupting the recovery thread itself), so a failed `connect()` left the driver with no connection and no scheduled repair, handing out unusable wrappers forever after. `getConnection()` no longer returns a wrapper around `null` — it reconnects or throws `MorphiumDriverException` — and the recovery path now closes only the connection while keeping the heartbeat scheduled, so it retries on every tick. Behaviour change: a closed driver is now revivable, since `getConnection()` reconnects instead of returning a broken wrapper.

#### Discarded drivers kept a scheduler thread and could revive themselves (#311)
`close()` never shut down a driver's private scheduler thread, so each discarded driver leaked one idle daemon thread; `close()` now shuts it down and a reused driver builds a fresh one. Peer connections in `ElectionNetworkClient` now run with the driver's own heartbeat switched off and their host seed pinned to the one peer they were dialed for, since a successful connect otherwise enlarges the seed to the whole replica set and a failed dial could silently attach to a different node than intended. In the 2026-08-18 incident this seed-drift bug let a candidate's own vote request get answered by itself under a peer's name, manufacturing a false majority that made an empty-log node primary against the only up-to-date node's explicit denial.

#### An election could deadlock with no electable node at all (#312)
The priority check in `ElectionManager` was an absolute veto, so combined with the log-recency veto a replica set could end up with every candidate permanently denied by someone — as happened on 2026-08-18, when the only node with real log state held the lowest priority while the higher-priority nodes were fresh restores at index 0. Since neither veto is a race, no retrying resolved it; only restarting all three nodes at once (so all report index 0) worked around it. Priority is now a preference with a time budget: after the cluster has been leaderless for three election timeouts, priority alone no longer denies a candidate, with the window re-arming on every heartbeat so repeated failovers each get the full preference.

#### Test-results report: skipped tests were invisible, and no record ever qualified for a tag
Two independent defects made the release table and README badge misleading. `test_report.py` rendered only `Tests` and `Passed`, omitting the `Skipped` column even though the record builder tracked it, so e.g. "2114 tests, 2100 passed" looked like 14 silently lost tests; a `Skipped` column now makes `Tests = Passed + Skipped` visible. Separately, no test record could ever qualify for a tag commit because `pom.xml` was not path-allowlisted as "does not change the released artifact," and the maven-release-plugin rewrites the version in every `pom.xml` on tagging — so every tag disqualified every record, leaving the badge permanently red and the "living report" never refreshing. `pom.xml` is now judged by content instead of path, blanking only the project/parent version and scm tag before comparison (a `<version>` inside a `<dependency>` or `<plugin>` still disqualifies), and anything unparsable still fails closed.

#### Coverage badge removed from the READMEs
It rendered as `custom badge | resource not found`, since `badges/coverage.json` is only written when a record carries coverage data and `runtests.sh` never passed `--coverage-xml`. The badge is removed from both READMEs until coverage is actually collected; the coverage plumbing itself is unchanged and ready for when data starts flowing.

## [6.3.2] - 2026-08-18

### Added

#### PoppyDB: byte budget for the secondary-side replication event queue (`--event-queue-budget`)
The secondary-side replication event queue was count-capped (100k events) but unbounded by bytes, the same failure family as the replay-buffer incident — large bulk-export messages on a busy bus could blow the heap well before hitting the count cap. Since queued events haven't been applied yet, evicting is not an option (that would be silent data loss), so the fix extends the existing count backpressure to bytes: once estimated queued bytes exceed the budget, the change-stream reader blocks until the apply side drains. Configured via `--event-queue-budget` with the same size syntax as `--replay-buffer` (default 256m); an oversized single event is still admitted into an empty queue so it can never block forever.

#### `usersInfo` — `db.getUsers()` now works against PoppyDB
Listing users in mongosh failed with "no such command: 'usersInfo'": the in-memory driver implemented `createUser`/`updateUser`/`dropUser`, but not the command every user-listing helper sends. `usersInfo` now reads the same `admin.system.users` documents and answers in mongod's shape, supporting all the argument forms mongod takes plus `forAllDBs`. Stored credentials are withheld unless `showCredentials` is requested; an unknown user yields an empty list rather than an error, matching mongod.

#### Decoupled test-results store, release report and badges
Test runs can now publish a JSON record of their results to the append-only `test-results` orphan branch via `runtests.sh --publish-results`, decoupled from the machine that produced them so any contributor can supply results without homelab infrastructure. `release.sh` aggregates the records per (commit, phase) and posts an honest result table to the GitHub release notes, missing or broken phases included, plus optional JaCoCo coverage. The report is a living one: `scripts/updateReleaseReport.sh` refreshes the marked section in the release notes and the README badges as new results come in, without cutting another release. This is a report, not a gate — `release.sh` never aborts on an incomplete or red matrix, though `test_report.py` still exits non-zero so a future CI job can build a gate on top if desired.

#### PoppyDB: honest capability advertisement in the hello reply (`poppyCapabilities`)
The hello reply advertises replica-set topology and logical sessions, which makes modern drivers enable retryable writes by default — a capability PoppyDB does not actually have (no `(lsid, txnNumber)` deduplication; real support is specced in #293). Since there's no standard hello field to say "sessions yes, retryable writes no", the reply now carries an explicit `poppyCapabilities` document listing the real limits (`retryableWrites: false`, `journal: false`, `durability: "snapshot"`, etc.). Non-Morphium clients should connect with `retryWrites=false`.

#### PoppyDB: mongodump/mongorestore work against PoppyDB (mongo-tools compatibility)
`mongorestore` against a PoppyDB used to die at the handshake, and dumps of real-world schemas could not be loaded at all, so the whole tool chain was fixed end-to-end; a full dump → restore → dump round trip including secondary indexes now passes. Fixes include: the legacy `isMaster` reply carried a `QueryFailure` flag that made strict drivers (mongo-tools' Go driver) drop the connection; `buildInfo` now reports a `versionArray` since mongorestore refuses servers announcing fewer than 3 version components; OP_MSG kind-1 document sequences (how mongo-tools ship bulk inserts) are now merged and written correctly; `OpMsg.parsePayload` now bounds parsing by the wire-header size instead of the buffer length, fixing a pipelining client running into the next message's bytes; BSON Decimal128 is now encoded/decoded; and a message that fails to decode gets an error reply instead of being silently dropped.

### Changed

#### Object mapper: type-id class resolution and no-arg-constructor lookup cached
Profiling found `ObjectMapperImpl` deserialization noticeably slower than the official driver's `PojoCodecProvider`, with the biggest avoidable cost in `AnnotationAndReflectionHelper.getClassForTypeId()` running `Class.forName()` on every call for each embedded object carrying a `class_name`. That lookup is now cached per helper instance, `deserialize()` caches the resolved no-arg constructor per class, and hot `customMappers` checks avoid a redundant `containsKey()`+`get()`. Behavior is unchanged; only the internal caching was added.

#### Test suite: timing-sensitive sleep+assert patterns replaced with condition waits (#292)
A `BulkInsertTest` flake on CI turned out to be one instance of a suite-wide pattern: `Thread.sleep` followed by an assertion on DB or messaging state. The nine files with the highest density now use bounded `TestUtils.waitForConditionToBecomeTrue` waits instead, while sleeps that are genuinely load-bearing (negative "must-NOT-arrive" windows, TTL waits, throughput measurements) were deliberately kept. No production code affected; remaining sleep+assert files are tracked in #292.

#### Test suite: retired the ncmessaging (polling-only) test package (#292)
The `ncmessaging` suites were aging, mostly `@Disabled` copies of the regular messaging tests with `setUseChangeStream(false)` hard-coded. Polling-only mode itself stays fully supported and tested (the MongoDB-Single CI phase runs the whole messaging suite in that mode); the one scenario without a counterpart, request/reply round trips forced to polling on a replica set, moved to `AnsweringTests.waitForAnswerPollingOnlyTest`.

#### Test suite: all bare `assert` statements migrated to JUnit assertions (#292)
Bare Java `assert` statements across the test files only ever ran because surefire enables `-ea` by default; they are now `assertTrue(...)` calls, independent of JVM flags and producing proper assertion errors. Messages and lazy evaluation are preserved. Behavior-preserving by construction, since assertions were already enabled in the test JVMs.

#### Messaging: "CHANGESTREAM DUPLICATE CAUGHT" dropped from WARN to DEBUG
The guard fires whenever the change stream and the fallback poll both find the same message, which at a 10s fallback interval is normal operation and was burying the handful of warnings that actually matter. Deduplication behavior is unchanged, only the log level.

### Fixed

#### PoppyDB election: a failed retry-persist forgot a durably granted vote (#306 review round 2)
The persist-failure rollback in `handleVoteRequest` reset `votedFor` to null unconditionally, so on a retry from a candidate the node had already durably voted for, a transient persist failure erased the earlier, still-durable vote from memory — letting a second candidate be granted the same term (two votes, two leaders). The rollback now restores the previous `votedFor` instead, so a failed persist denies the retry without forgetting the vote that actually stands.

#### PoppyDB election: a leader demoted by a straggling higher-term vote response went permanently silent (#306 review round 2)
The higher-term check in `handleVoteResponse` demoted a node with `resetTimer` only for candidates, so a node that had already won (its election timer cancelled by `becomeLeader()`) ended up as a follower with no heartbeats to receive and no election timer to fire — if the higher-term peer never made contact again, the node never campaigned again. Every other leader-demotion path re-arms the timer; this one now does too.

#### PoppyDB election: the partial-restore guard deadlocked peer-less nodes, and only the CLI ever armed it (#306 review round 2)
Two bugs. First, the guard's only release path is a completed initial sync from a primary, which a single-node replica set can never have — one broken dump file held back candidacy forever with no runtime override; a node without peers now skips the hold-back. Second, only `PoppyDBCLI` called `setLocalDataComplete(false)`, so an embedder following the documented restore pattern booted a gutted node that still considered itself electable, recreating the empty-node-wipe risk. `restoreFromDump()` itself now drops the guard on a partial result.

#### PoppyDB: the replication-manager field was assigned after start(), losing fast sync-complete notifications (#306 review round 2)
The one-shot initial-sync completion notification could fire before `startReplicationToLeader` assigned the new manager to its field — on a fast sync, the receiver then discarded the release as coming from a superseded manager, leaving the partial-restore guard stuck until some unrelated resync. The field is now assigned before `start()` (as the static-mode path already did), with the assignment rolled back if `start()` throws.

#### PoppyDB election: the state-file quarantine bricked every upgrade from a pre-checksum build (#306 follow-up)
The mandatory three-key state-file schema (currentTerm, votedFor, CRC32 checksum) quarantined every file written by the immediately preceding builds, which wrote no checksum at all — on upgrade, every node of an RS came up "holding back candidacy," so no candidate, no primary, every client failing with "No primary node found." A missing checksum key is now recognized as the legacy signature; such files are restored and immediately rewritten in the current format, closing the unprotected window. Empty files, files without currentTerm, checksum mismatches, and checksum-era files missing votedFor are still quarantined as before.

#### PoppyDB election: a vote could be granted without being durable, and a broken state file reset the node to term 0 (#306)
`persistElectionState()` swallowed every write failure, yet the voter confirmed the vote anyway despite the "votedFor must be durable before the response leaves" contract — a crash after such a phantom persist let the restarted node vote a second time in the same term (two leaders in one term). A failed persist now turns the grant into a denial and aborts the candidacy outright. Relatedly, `loadPersistedState()` treated an existing-but-unreadable state file like a missing one and restarted at term 0, which is safe for term inflation but not for double voting; a missing file still starts clean, while an unreadable one now keeps the node out of elections entirely until the operator restores or deletes it. The persisted state also gained a mandatory schema (currentTerm, votedFor, CRC32 checksum) with fsync on write, so a truncated or corrupted file is detected and quarantined instead of silently defaulting to "term 0, never voted."

#### PoppyDB election: the partial-restore candidacy guard was never released in election mode (#306)
A node with an incomplete dump restore is barred from candidacy until an authoritative initial sync replaces its local state, but the release of that guard lived only in the static-mode replication path — election mode replicates through `startReplicationToLeader()`, which had no sync-completion hook at all. So a guarded node synced fine and then stayed barred forever: with an intact primary A and partially-restored B and C, everything worked until A died, then B and C refused every candidacy despite holding full copies. `ReplicationManager` now exposes an `onInitialSyncComplete` hook wired by both replication paths, fired only once buffered change events have actually drained (not merely when the snapshot is copied) and only while that manager instance is still the current one.

#### PoppyDB election: vote responses from earlier rounds were credited to the current PreVote round (#306)
`handleVoteResponse()` tallied every incoming grant into whatever round happened to be open, with no round correlation or request-type check. In a three-node set, the self-vote plus one grant straggling in from an earlier PreVote round already formed a "majority," starting a real election that no current peer had agreed to — letting the exact livelock PreVote was built to prevent return through this side door. Every outgoing (Pre)Vote request now carries a sender-local round id, and responses that don't match the current round or request type are discarded; higher response terms are still honored before correlation, since discovering a higher term is authoritative news regardless of round.

#### InMemory dump restore: ORM-written documents made a whole database unrestorable (#306)
On the customer acceptance environment, exactly the databases containing ORM-written documents (carrying `class_name`) failed to restore from dumps: the restore path ran them through entity-aware `ObjectMapperImpl` deserialization, and any absent field of a dump-marked type (`Date`, `UUID`, `byte[]`, ids) NPE'd the entire database ("Parsing failed … 'd' is null"). The restore now converts the dump payload at the dump boundary itself without any entity resolution — documents stay plain maps with `class_name` preserved, and only the `{class_name, value}` marker maps are turned back into their storage types. Id markers are read tolerantly (both `ObjectId` and `MorphiumId` forms) and restore as `MorphiumId`, matching what the wire path delivers; restore failures now name the offending field path instead of a bare "Parsing failed".

#### PoppyDB replication: a freshly-synced node could report log index 0 forever (seed race)
On a loaded host, a secondary whose initial sync finished fast could permanently report replication position 0 to the election layer despite holding the primary's complete dataset. The root cause was a race between two one-shot reporters: the watch's registration callback flipped `watchLive` (releasing the initial-sync thread) before recording the primary's sequence seed, so a sync that outran that gap reported 0 and nothing ever re-reported the real position afterward. Since #306's candidacy restraint treats index 0 as "empty node, must not campaign," the raced node could lock itself out of every election even while holding full data. The position now catches up instead of being reported exactly once — the registration callback records the seed before flipping `watchLive`, and the batch processor's flush tick periodically reconciles the election view even with nothing to drain.

#### PoppyDB election: PreVote stops empty/syncing nodes from dethroning a healthy primary (#306)
A rolling upgrade on a 3-node replica set ended in a permanent leaderless livelock: a freshly restarted, still-empty node could never win an election, but it kept campaigning every timeout, and every higher-term RequestVote forced the healthy primary to step down — Raft's textbook "disruptive server" problem, where the vote veto prevents the wrong winner but not the disruption itself. The election now implements PreVote (Raft §4.2.3/§9.6): before any real election, a node asks peers "would you grant me a vote?" without touching any term, and only a pre-granted majority starts the real election, so an empty or log-behind candidate retries forever without inflating the term. Companion changes close related gaps: leader stickiness (a voter with a live lease or recent heartbeat ignores higher-term requests without adopting their term), candidacy-restraint hardening, and opt-in term/votedFor persistence via `morphiumserver.electionStatePath`. The PreVote probe rides as an extra field on the existing `requestVote` command, so old nodes remain wire-compatible and are never blocked from a cluster running the new code.

#### PoppyDB: restore-on-startup silently aborted on the first broken dump file, starting the node near-empty (#306)
During a rolling upgrade, a node that had correctly dumped all 8 databases came back with only 2: `restoreAllFromDirectory` looped over dump files with no per-file error handling, so the first file that failed to parse threw straight out of the loop, silently skipping everything after it and joining the replica set as a near-empty (and election-disrupting) member. The failure was invisible three times over — no logging of which file broke, a summary line that never ran, and a catch block that logged only `e.getMessage()`. Each dump file is now restored under its own try/catch, so a broken file is logged on ERROR while the rest are still attempted, and a summary line is always emitted (INFO when complete, WARN with names when partial).

#### InMemoryDriver/PoppyDB: dumps of any database with real data were unrestorable — "Parsing failed" (#306)
The fault-tolerant restore above immediately surfaced the bug it had been hiding: the dump writer (`Utils.writeJson`) never produced parseable JSON for real content — strings were written verbatim (breaking on any quote/backslash/control character) and `Date`/`UUID` values as bare unquoted `toString()` tokens, so a single timestamp field lost the whole database. `byte[]` also silently came back as `List<Long>` and ids as plain `String`s, and both sides of the roundtrip used the platform default charset, mojibaking umlauts across platforms. Dumps are now written as UTF-8 with proper JSON string escaping, with Date/UUID/ObjectId/byte[] as `class_name`-marked maps the restore converts back to exact storage types; existing legacy dumps restore as far as they structurally can, but content with quotes, backslashes, or Date/UUID values written by the old broken code cannot be recovered.

#### PoppyDB CLI: election-state persistence was silently inactive — dump directory was set after `configureReplicaSet()` (#306)
The term/votedFor persistence introduced for the #306 election churn never engaged on the customer environment: `configureReplicaSet()` derives the state-file path from the dump directory, but the CLI set the dump directory only afterwards, so the config never got a path and neither persisting nor loading ever ran. The CLI now sets the dump directory first, and `PoppyDB.setDumpDirectory()` logs an unmissable WARN if it's called after an election-enabled `configureReplicaSet()` without persistence, so embedders cannot fall into the same trap.

#### PooledDriver: a client could stay stuck on "No primary node found" forever after a replica-set restart sequence (#304)
Several service instances kept failing every operation for 30+ minutes after their PoppyDB replica set was restarted node by node, and only an application restart recovered them. Nothing but the heartbeat sets `primaryNode`, and two defects could stop it from probing permanently: the heartbeat cycle ran unguarded inside `scheduleWithFixedDelay`, which cancels the whole periodic task on any single unhandled exception; and a per-host check could register its bookkeeping entry after the check thread had already finished and removed it, leaving a stale entry that every later cycle skipped forever. The cycle is now wrapped so nothing escapes it, the claim is written before the thread starts, and a stale claim heals itself on the next cycle.

#### InMemoryDriver/PoppyDB: index buckets leaked every deleted document whose indexed array or sub-document had been updated (#303)
A PoppyDB message bus ran its heap over the watermark and rejected all writes for many hours; the dump showed a single `CollectionIndexStore` retaining gigabytes in long-deleted documents. The cause was an index key that kept changing after being filed: `IndexKey` stored the document's own `List`/`Map` instance directly, and the driver mutates documents in place (`$push`/`$addToSet`/dotted `$set`), so once a document was updated, the filed key no longer matched on removal and the bucket kept the document forever. Messaging was the perfect trigger, since every message's `processed_by` list gets pushed before deletion. Keys now snapshot mutable container values deeply when extracted, keeping hash and equals consistent for the key's whole lifetime.

#### Messaging listener registration could silently drop listeners (and throw an NPE)
`SingleCollectionMessaging` and `DualChannelMessaging` published their topic→listener map lock-free via unsynchronized clone-and-swap on a `volatile` field, so two writers cloning the same map concurrently could make the later swap discard the other's entry — visible as an NPE in `addListenerForTopic` (the flaky `MessagingRequeueEventTest`), but more dangerously as a listener silently vanishing with its messages never delivered. The map is now a `ConcurrentHashMap` of `CopyOnWriteArrayList`s mutated under the map's per-key lock, so concurrent registration composes safely. One behaviour change: installing the status-info listener now adds to whatever is registered under its name instead of replacing it, so an application listener sharing that name is no longer silently discarded on `start()`.

#### `MultiCollectionMessaging.removeListenerForTopic()` removed the wrong listener
The lookup walked the topic's entries with an index that kept counting when no match was found, so removing a listener never registered for that topic silently evicted the last one instead — including terminating its change stream monitor, leaving the topic subscribed-but-deaf. Removing from a topic with no listeners threw an NPE. The lookup now matches by identity or does nothing, and runs under the map's per-key lock like the other two messaging implementations.

#### PoppyDB: a restarted empty node could wipe the whole replica set
Reproduced kill chain: kill one node of a 3-node RS, restart it empty (fresh data dir), and it could both win the next election and cause the surviving, data-bearing followers to drop their local databases to match it. Two holes made this possible: `ElectionManager`'s log-recency check was vacuous since `lastLogIndex` had no production writer and stayed 0 on every node, so an empty candidate compared as "up to date" as a real voter; and a follower's fallback full resync trusted whatever the primary reported unconditionally, with no way to tell a legitimately empty primary from a stale one that had simply forgotten everything. The fix has three parts: vote safety (a candidate reporting index 0 never wins against a voter above 0), candidacy restraint (an empty node holds off campaigning while it can see a data-bearing peer), and a fail-closed resync (a follower refuses a destructive drop-to-match resync whenever the primary's replication sequence is behind what the follower's own data last reflected). This guarantees safety for the single-node-restart case; if a majority of nodes restart empty simultaneously, an empty node can still be elected, though the fail-closed resync still protects each surviving node's local data. If the last data-bearing node in a cluster dies permanently, surviving empty nodes deliberately hold back candidacy indefinitely — restarting any one of them clears its peer-index memory and lets the cluster elect again.

#### PoppyDB: j:true write concern no longer promises durability that does not exist
A `j: true` write concern was silently accepted and acknowledged although PoppyDB has no journal (persistence is periodic snapshots). The write still executes, but the answer now carries `writeConcernError` code 2 (`BadValue`), so clients relying on journal durability learn the truth instead of getting a hollow acknowledgement.

#### PoppyDB: secondaries no longer serve reads that defaulted to primary read preference
Only an explicit `mode: "primary"` was rejected on secondaries — a read without `$readPreference` was silently served, returning possibly-stale data even though MongoDB's default read preference is `primary`. Such reads now get `NotPrimaryNoSecondaryOk` (13435), matching mongod's handling of a direct secondary connection without `secondaryOk`. Morphium's own wire commands always send a read preference and are unaffected.

#### InMemoryDriver: MongoDB collation strength mapped to the wrong Java collator level
MongoDB collation strength (1=primary..5=identical) was passed straight to `java.text.Collator.setStrength()`, whose constants are 0-3, so every level was silently shifted by one and `strength: 4`/`5` threw an `IllegalArgumentException`. The values are now mapped explicitly; since Java has no quaternary level, 4 and 5 both map to IDENTICAL.

#### PoppyDB: find fast path ignored the client's collation (#252 follow-up)
The #252 fix wired `collation` through the update/delete/count/distinct wire fast paths but missed `find`, so a collation-aware find matched differently depending on internal dispatch path. The collation now reaches the driver on both the single-shot and cursor-window path, and the server-side find cursor carries it so `getMore` refills reuse the same collation as the first batch.

#### InMemoryDriver: bulk-insert writeErrors pointed at the wrong batch positions, n overcounted
The insert path removed failed documents from its working list between error-detection passes, so `writeErrors.index` values reported afterward referred to the shrunken working list instead of the batch clients actually sent. A parallel original-index list now keeps reported indexes stable. Separately, `n` was computed as `batchSize - writeErrors.size()`, correct only for unordered inserts — an ordered insert stops at the first error, so the never-attempted tail was counted as inserted; both paths now derive the committed count from the first error's batch index.

#### PoppyDB: commitTransaction/abortTransaction failures were swallowed
A `commitTransaction`/`abortTransaction` that threw was only logged — the client received an unconditional `ok:1` and believed its transaction was committed. Failures are now answered as a mongo-shaped error (code 8 `UnknownError`, or the driver's mongo code if it attached one). Commit/abort without an active transaction remains a lenient `ok:1` no-op.

#### Write buffer: remove-by-query deleted only a single document
`BufferedMorphiumWriterImpl.remove(Query, multiple, callback)` accepted the `multiple` flag but never passed it to the queued `DeleteBulkRequest`, whose default is `multiple = false` — so for any `@WriteBuffer` entity, `morphium.remove(query)` and `clearCollection()` silently deleted exactly one matching document. The bug was masked for years since the InMemoryDriver bypasses the buffered writer entirely, and only surfaced when the #292 sleep→condition hardening turned a tolerant settle sleep into a hard count assertion. The flag is now propagated, with a regression test covering partial and full remove-by-query. The dead `driver/wire/BulkContext` skeleton was removed in the same change.

#### Messaging: legacy documents with processed_by: null are deliverable again (#291)
A stored message whose `processed_by` is an explicit `null` made the pre-exec marking fail on mongod, and since 6.3.x requires exclusive messages to be marked before the listener runs, that turned into hard non-delivery (no listener call, no answer, `sendAndAwait` timeout). Morphium senders can't produce such documents, but foreign writers, raw-driver writers and restored dumps can — observed in production against a consumer upgraded from 6.2.4. All marking sites now fall back to an atomic repair (`{processed_by: null}` → `{$set: [own id]}`), and the InMemoryDriver now rejects explicit null for `$addToSet`/`$push` like mongod instead of masking the class of bugs. A related race was also closed: `getIndexStore()` builds could snapshot documents before a concurrent write invalidated the store and then publish a stale snapshot anyway, in the worst case admitting a duplicate `_id`. Every invalidation now bumps a per-collection epoch before removing the store, and a build whose epoch moved during snapshotting is not published.

#### InMemoryDriver: literal array queries support whole-array equality ({field: []} et al.)
A literal query with an array operand only ever matched via the multikey "array contains the operand as an element" rule, missing MongoDB's additional match when the document's array *is* the operand. Most visibly, `{processed_by: []}` — the empty-array form services use against messaging collections — matched nothing at all. Both query engines now check whole-array equality with the same id/number normalization as scalar comparison, on plain and dotted paths. Found during the mongorestore rehearsal for the acceptance drop-in test.

#### InMemoryDriver: unique+sparse indexes no longer throw false duplicate-key errors
A `unique: true, sparse: true` index (the classic optional-email pattern) rejected the second document lacking the indexed field with E11000, since both the index store and the insert-path pre-check treated the missing key as a colliding value. Per MongoDB semantics, documents missing all of a sparse index's fields are not part of the index and cannot collide; the uniqueness check now skips them. Also fixed in passing: decoding a BSON MaxKey threw "unknown data type" due to a missing `break`.

#### InMemoryDriver: unique partial indexes enforced uniqueness over the whole collection
A `unique` index with a `partialFilterExpression` was created and reported with its filter, but the filter was never evaluated — uniqueness was enforced against every document, so a schema like JEF's task queue rejected documents outside the filter with E11000 where mongod accepts any number of them. Documents outside the filter are not part of a partial index and cannot collide in it; the index store now honours that, including the cuts-both-ways case where a non-matching stored document no longer blocks an unrelated insert. A follow-up review closed three more gaps: a legacy O(collection)-scan unique pre-check that re-implemented (and got wrong) the same membership rule was deleted outright, an update moving a document into the partial filter now runs the uniqueness check too, and TTL expiry now honours `partialFilterExpression` instead of deleting uncovered documents.

## [6.3.1] - 2026-08-11

### Added

#### Messaging: implementation mismatches between queue participants are detected (#280)
All three messaging implementations use incompatible collection layouts, and a mixed queue used to fail *silently* in the worst direction: broadcasts kept flowing while answers landed in a collection the other side never reads. Every messaging instance now announces its implementation on startup in a layout-independent `<queue>_participants` collection and checks what the other participants run. On a mismatch the default is a WARN log; `MessagingSettings.ImplementationCheck.THROW` makes a mismatched instance refuse startup, `IGNORE` disables the check entirely. Detection and diagnostics only — no bridging between layouts.

### Changed

#### Messaging: the main change stream filters server-side (#283)
Every consumer's change-stream cursor used to receive every insert into the messaging collection — including messages addressed to other recipients — and under high traffic the cursor fell behind, degrading delivery to fallback-poll latency. The main change stream is now built with a server-side `$match` restricted to what the instance can actually process: messages addressed to it, broadcasts for topics with a registered listener, and answers. The stream is rebuilt when the registered topic set changes, and the filter still matches V5-legacy senders' `name` field.

#### PoppyDB: replication applies events on arrival
Replication events were applied on a 5 ms flush tick; they are now applied when they arrive,
noticeably reducing secondary lag.

### Fixed

- **Messaging: the lock-release change-stream callback no longer queries (#286).** It ran a
  `countAll` per deleted lock on the change-stream thread itself, so a burst of lock releases
  stalled the stream (`msg_lck` stalls). Replaced by a counter that coalesces any number of lock
  events into a single poll.
- **InMemoryDriver: equality queries on an indexed array field silently returned nothing (#289).**
  The index store does not implement multikey indexes, but the planner used such indexes anyway —
  an index-backed `find`/`count` on e.g. `processed_by == "X"` returned an empty result. Indexes
  are now flagged multikey as soon as a document stores a list in an indexed field — including
  arrays crossed *mid-path* (an index on `a.b` over `{a: [{b: …}]}`) — and excluded from query
  planning; such queries scan and evaluate MongoDB's array semantics correctly.
- **InMemoryDriver: change-stream events could arrive out of order under load.** Client-mode
  dispatch submitted each event as its own task to a cached thread pool, which preserves no
  submission order — two back-to-back events could reach a subscriber swapped, or even
  concurrently. Delivery now runs on a single dispatcher thread (unbounded queue, writers never
  block), restoring mongod's per-cursor ordering guarantee.
- **InMemoryDriver: `update` and `replace` change-stream types now match mongod (#288).** An
  update without `$` operators (a client's `replaceOne`) emitted no event at all — invisible to
  every watcher including PoppyDB replication; it now emits `replace` with the new `fullDocument`
  and no `updateDescription`. And `store()` of an existing document emitted `replace`, where the
  ORM's store goes out on the wire as a `$set` update that mongod reports as `update` — it now
  emits `update` with a computed `updateDescription`.
- **InMemoryDriver: collection and index-descriptor creation are atomic.** Two racing first
  writes (e.g. concurrent `createUser`) could both observe "collection absent" and both win.
- **Messaging: a failed main-change-stream rebuild is retried.** The topic-filter snapshot was
  committed before the new monitor had started; if starting it failed, the staleness check
  considered the filter current and the instance kept running without a main change stream.
- **Messaging: the listener registry is no longer mutated in place** (status-info listener
  toggles, `terminate()`) while the poll thread iterates it — a
  `ConcurrentModificationException` risk; the field is volatile now and all mutations
  clone-and-swap.
- **Build: the parent POM's `<scm><tag>` had regressed to `v6.2.7`**; development iterations
  point at `HEAD` again.

## [6.3.0] - 2026-08-09

### Added

#### `DualChannelMessaging` — a third messaging implementation, in beta (#265)
Load measurements showed that request/reply throughput on MongoDB is *delivery*-bound rather than write-bound: a single change-stream cursor hands out events at a fixed cadence regardless of the offered rate. `MultiCollectionMessaging` did better in those runs not because of its per-topic collection split, but because of its *second* cursor for answers and DMs — `DualChannelMessaging` ports exactly that one mechanism onto the Standard layout, keeping a single collection/cursor for broadcast/topic traffic plus a dedicated per-recipient collection with its own cursor and dispatcher for directed messages and answers. Select it with `cfg.messagingSettings().setMessagingImplementation("DualChannelMessaging")`. **Every participant on a given queue must run the same messaging implementation** — there is no bridge between collection layouts, and a mismatch fails silently (a WARN is logged on startup). Marked **beta**: the measured benefit is smaller and more nuanced than expected — better tail latency at some throughput cost past saturation — so it is opt-in while it gathers real-world mileage. See `docs/howtos/messaging-implementations.md`.

#### `dropUser` — the user lifecycle is complete (InMemoryDriver + PoppyDB)
The in-memory driver (and with it PoppyDB) now implements mongod-compatible `dropUser`: the user document is removed and a delete event is emitted on `admin.system.users` under the same ordering lock as `createUser`/`updateUser`, so PoppyDB secondaries replicate the drop like any other write. On a replica set the command is primary-only, like every other write. Previously the only way to remove a user was a raw delete on `admin.system.users`, which bypassed the event-ordering guarantee entirely.

#### `customData` support in `createUser`/`updateUser`
`createUser` stores an optional `customData` document on the user (mongod's shape);
`updateUser` accepts `customData` — replaced wholesale when given (including as the only field,
which previously returned `BadValue`), preserved when omitted. A password change no longer
silently discards stored `customData`. `authenticationRestrictions` remains unmodeled.

#### Driver: automated failover test via wire-rewriting proxy, replaces manual `FailoverReproTest`
`FailoverReproTest` reproduced the 6.2.6 failover regressions but required a hand-built replica set and manual process kills, so it was tagged `manual` and never ran in CI. `DriverFailoverProxyTest` reproduces the same client-visible failure modes — clean stepdown, hard kill, and the critical frozen-socket case — plus read/write/messaging recovery, through a reusable wire-level fault-injection proxy instead of killing processes. Tagged `wire-failover`, it now runs automatically against both MongoDB and PoppyDB replica sets in the normal test matrix, and `FailoverReproTest` is removed.

#### `morphium-jakarta-data` — optional Jakarta Data 1.0 runtime module
A new optional module, `morphium-jakarta-data`, brings a [Jakarta Data 1.0](https://jakarta.ee/specifications/data/1.0/) provider on top of Morphium's existing query engine: `@Repository`-based `CrudRepository`/`MorphiumRepository` interfaces with query derivation from method names, JDQL via `@Query`, `@Find`/`@Delete` with explicit `@By` parameter binding, and offset/cursor pagination. The dependency direction is strictly one-way — core has no knowledge of Jakarta Data and no dependency on this module, so `-DskipExtensions` still produces a core-only build. It is deliberately framework-agnostic, meant to be consumed transitively by `quarkus-morphium` and `spring-boot-morphium` rather than added directly by most applications. The code originates from [Bardioc1977/morphium-jakarta-data](https://github.com/Bardioc1977/morphium-jakarta-data), now archived in favor of this repository. See [Jakarta Data](docs/jakarta-data.md).

#### `quarkus-morphium` — optional Quarkus extension for CDI integration
A new optional module, `quarkus-morphium`, integrates Morphium into [Quarkus](https://quarkus.io) applications: a CDI producer for `Morphium`, type-safe `@ConfigMapping` configuration, declarative `@MorphiumTransactional` transactions, SmallRye health checks, Dev Services (an auto-started MongoDB container), build-time Jakarta Data `@Repository` implementations via Gizmo bytecode, and GraalVM native-image support. Like `morphium-jakarta-data`, core has zero dependency on this module, so `-DskipExtensions` still produces a core-only build; its integration tests need Docker and skip themselves when it's unavailable. **groupId migration:** this extension previously published as `io.quarkiverse.morphium`, although it never actually lived in the Quarkiverse GitHub organization — existing users of `io.quarkiverse.morphium:quarkus-morphium:1.2.0` must switch to `de.caluga:quarkus-morphium` at the adopted Morphium version; no package or API changes. The code originates from [Bardioc1977/quarkus-morphium](https://github.com/Bardioc1977/quarkus-morphium), now archived. See [Quarkus Extension](docs/quarkus-extension.md).

#### `spring-boot-morphium` — optional Spring Boot integration module
A new optional module, `spring-boot-morphium`, integrates Morphium into [Spring Boot](https://spring.io/projects/spring-boot) applications: `MorphiumAutoConfiguration` creates the application's `Morphium` bean from `morphium.*` properties, Jakarta Data `@Repository` interfaces are wired via a JDK dynamic proxy per repository (runtime reflection, unlike `quarkus-morphium`'s build-time Gizmo codegen), `@MorphiumTransactional` wraps the annotated method in a transaction via AspectJ, and an Actuator `HealthIndicator` reports live connection status. Publishes three artifacts including `morphium-spring-boot-test` (an end-user `@MorphiumTest` annotation wiring `InMemDriver` into a `@SpringBootTest`, no Docker needed). Core has zero dependency on this module, so `-DskipExtensions` is unaffected. **Two coordinate/naming corrections made pre-release, at zero breaking-change cost:** the modules were renamed from `spring-boot-morphium-*` to `morphium-spring-boot-*` (the `spring-boot-` prefix is reserved for Spring's own starters), and the property prefix from `spring.morphium.*` to `morphium.*`. Existing users of the pre-integration `de.caluga:spring-boot-morphium-starter:1.0.0-SNAPSHOT` must update their artifactId to `morphium-spring-boot-starter` and rename `spring.morphium.*` keys to `morphium.*` — no Java API changes. The code originates from [Bardioc1977/spring-boot-morphium](https://github.com/Bardioc1977/spring-boot-morphium), now archived. See [Spring Boot](docs/spring-boot.md).

#### PoppyDB: `--users-file` — declarative user provisioning (bootstrap, upsert, version-gated)
Builds on user replication: `--rootUser`/`--rootPassword` only ever provisioned one admin user, so any real application user set still had to be created by hand — not something you can put in version control. `--users-file <path>` now points at a JSON file (a bare array, or `{"version": N, "users": [...]}`) applied as an idempotent `createUser`/`updateUser` upsert wherever `ensureRootUser` already runs; a static-mode secondary never applies the file itself, receiving users instead through the same `admin.system.users` replication. An optional `version` field gates re-application against a small replicated meta document, preventing a straggler node from rolling credentials back on failback with an older copy of the file — though a node mid-resync can still be elected and apply a stale file, since the Raft log-freshness check is currently dead code (tracked as a follow-up). Unknown fields and duplicate `(user, db)` entries are now hard errors instead of silent last-entry-wins, and the file's POSIX permissions are checked like any other secret file. See [PoppyDB § Bootstrapping users](docs/poppydb.md#bootstrapping-users---users-file).

#### PoppyDB: `admin.system.users` replicates across the replica set — users survive failover
Users were node-local: `createUser` only ever wrote to whichever node's own `admin.system.users`, so a secondary never had the same login-able users as the primary, and a failover silently lost them. `admin.system.users` is now the one system collection that replicates, and it gained a proper `updateUser` command alongside `createUser`. Both commands, like all writes, are now primary-only — a secondary answers them with `NotWritablePrimary` instead of silently accepting a write that would only ever apply locally, which was the underlying cause of the gap. Two follow-up fixes round out the failover path: a demoted leader now resumes replication toward the new primary immediately, and an identical-data leader change (verified via `dbHash`) skips the full resnapshot. See [PoppyDB § Authentication — User replication](docs/poppydb.md#authentication---auth).

#### PoppyDB: configuration file support (`--cfg`/`-f`, `--no-config`), secrets kept off the command line
Production deployment needed a config file — every setting was CLI-only, and passwords on the command line are readable by any local user via `ps aux`/`/proc/<pid>/cmdline` for the life of the process. PoppyDB now optionally reads a `java.util.Properties`-format file, discovered in order from `--cfg`/`-f`, `$POPPYDB_CONF`, or a handful of default locations (`--no-config` skips them); precedence is uniform, command line wins over config file wins over built-in default, and `--no-ssl`/`--no-auth` close the precedence chain for the boolean flags. Keys are matched case/separator-insensitively, and an unknown key aborts startup with a "did you mean" suggestion instead of being silently ignored. `root-password`/`ssl-keystore-password` each gained a `*-file` counterpart for Docker/Kubernetes secret mounts, and any file carrying a secret has its POSIX permissions checked (world-writable refuses to start). `scripts/poppydb.sh`/`scripts/startPoppyDB.sh` always pass `--no-config` now, so a developer's private config can never silently change what a local test run connects to. See [PoppyDB § Configuration File](docs/poppydb.md#configuration-file) and the [Production Deployment Playbook](docs/howtos/poppydb-deployment.md).

#### PoppyDB: `--print-config`/`--check-config` CLI modes
`--print-config` prints the effective configuration (defaults + config file + command line, secrets redacted) as a reusable config file; `--check-config` validates syntax, semantics and deep checks (keystore loadable, dump-dir usable) without starting the server — exit code 0/1 like `nginx -t`. Startup itself now validates option ranges and cross-option consistency that were previously unchecked, reporting every configuration error at once instead of stopping at the first. See [PoppyDB § Inspecting and validating the configuration](docs/poppydb.md#inspecting-and-validating-the-configuration).

#### PoppyDB: DevOps command surface — live currentOp/killOp, rs.conf(), listCommands, hostInfo, real connection gauges
Closes the gaps that made mongosh's admin helpers fail against PoppyDB. A server-wide **op registry** tracks every command for the duration of its dispatch, backing `db.currentOp()` with mongod-shaped op documents and a cooperative `killOp` that interrupts the op's thread (never the Netty event loop). New commands: `listCommands`, `hostInfo`, `connectionStatus`, `whatsmyuri`, and `replSetGetConfig` (so `rs.conf()` now works, reconstructed from `--rs-seed`/`--rs-priorities`). `serverStatus.connections` reports the server's real client-socket gauges instead of the in-memory driver's internal connection borrows, and the embedded InMemoryDriver answers `$currentOp` with an honest empty set.

#### InMemoryDriver/PoppyDB: memory watermark — writes are rejected before the heap dies
An in-memory store dies of OOM when producers outrun consumers, and a replica set dies completely since replication copies the data volume to every node. Two watermarks (percent of max heap) now guard the write path: crossing **warn** (default 75%) logs once, and above **reject** (default 90%) document-creating writes are refused with a mongod-shaped `ExceededMemoryLimit` (146) that clients should treat as retryable backpressure — updates, deletes and TTL expiry stay allowed so the system can drain back under the watermark. Replication applies and the initial sync bypass the guard so a replica set fails together rather than diverging. Both stages decide on the **post-GC live set** rather than raw heap occupancy, since with `-Xms == -Xmx` the raw gauge routinely reads above 90% under load even when GC would free most of it. Configurable via `--memory-warn`/`--memory-reject` (100 = off); the counterpart per-collection LRU eviction is sketched for 7.0.

#### Driver/PoppyDB: `maxMessageSizeBytes` respected end-to-end — byte-aware write splitting, hello limits adopted, reply batches capped
The 48MB wire message bound was advertised but ignored: batching was count-based only, so 1000 × 1MB documents went out as one ~1GB OP_MSG that any real MongoDB — and PoppyDB's own decoder — answers by closing the connection. Three fixes: the PooledDriver now adopts `maxMessageSizeBytes`/`maxWriteBatchSize`/`maxBsonObjectSize` from the hello handshake instead of stale field defaults; write commands (`WriteMongoCommand`) split oversized `documents`/`updates`/`deletes` arrays into chunks and fold the per-chunk results into one mongod-shaped answer; and in server mode the InMemoryDriver caps reply batches by bytes like mongod, pushing the remainder back onto the cursor. Also fixed on the way: a `getDeclaredMethod` dispatch-lookup bug that broke generic command dispatch for subclassed drivers.

#### InMemoryDriver/PoppyDB: BSON document size limit enforced like mongod — configurable, default 16MB
The 16MB limit was only ever *advertised* (the embedded driver even claimed a fantasy 128MB), never enforced — updates could grow documents without bound, which no real MongoDB would accept. The InMemoryDriver now checks inserts/stores against the plain limit and update/replacement/upsert results against limit+16KB (matching mongod's `BSONObjectTooLarge` margin), rolling the mutation back atomically like a unique-violation. `hello` advertises the configured value so drivers enforce it client-side exactly as against mongod; configurable via `--max-bson-size` (0 = off). On the way, PoppyDB's `hello` no longer pays a ~30s reverse-DNS lookup when the RS seed list already names the member, and a subclass-breaking `getDeclaredMethod` lookup bug in command dispatch was fixed.

#### InMemoryDriver/PoppyDB: `dbHash` and `validate` — consistency checks with teeth; `top` fails explicitly
`dbHash` computes an MD5 per collection in **canonical document order**, so two replica-set members holding the same data produce the same hash even though initial sync and live replication materialize collections in different order — the one-command consistency check for failover/replication tests, answered on secondaries too. `validate` is a real check now: it walks every index and reports entries referencing documents no longer in the collection, and documents missing from an index, with `valid: false` when anything is off. `top` now fails with an explicit `CommandNotSupported` (115) instead of a generic CommandNotFound, since real mongod has the command.

#### PoppyDB: `--log-level` option — the server no longer logs everything at DEBUG
The CLI fat jar shipped no Logback configuration, so Logback fell back to its basic setup: **every logger at DEBUG on the console**, which produced enormous logs on long-running servers (one orphaned instance filled a test runner's disk). The fat jar now bundles a server configuration (root `INFO`, Netty `WARN`), and verbosity is adjustable at startup via `--log-level`, `-Dpoppydb.log.level=<level>`, or a full replacement via `-Dlogback.configurationFile=...`.

#### Driver: configurable `appName` in the connection handshake
New setting `DriverSettings.appName` (default `"Morphium"`), sent to MongoDB as `client.application.name` in the `hello` handshake. Set it per service to tell instances apart in `db.currentOp()`, server logs and profiler output (MongoDB truncates values over 128 bytes). Third-party `MorphiumDriver` implementations keep compiling — the new interface methods are defaults.

#### InMemoryDriver: aggregation stages `$documents`, `$densify`, `$fill`, `$setWindowFields`, `$collStats`, `$listSessions` — and a real `$out` (#254)
`$out` no longer pretends: it actually replaces the target collection through the driver's primitives, so index/capped/TTL bookkeeping and watchers stay intact. `$documents` provides literal document sources, `$densify` fills numeric and date gaps, `$fill` supports `value`/`locf`/`linear` with partitioning, and `$setWindowFields` implements partitionBy/sortBy with documents-windows for the core accumulators (remaining window functions and range windows followed in #255). `$collStats` returns real counts and `$listSessions` an honest empty set.

#### InMemoryDriver: remaining $setWindowFields window functions (#255)
`$setWindowFields` now covers the full window-function surface: the statistical accumulators (`$stdDevPop/Samp`, `$covariancePop/Samp`), the N-forms (`$firstN/$lastN/$minN/$maxN`, `$top/$bottom/$topN/$bottomN`), the time-series functions `$derivative`/`$integral`/`$expMovingAvg`, and the gap-fillers `$linearFill`/`$locf`. Range windows (`window: {range: [lo, hi], unit?}`) now work for the whole accumulator family, resolved against an ascending single-field sortBy. Invalid specs keep failing loudly with mongod-style error codes instead of returning silently wrong results.

#### Expr: ~40 aggregation expression operators implemented, three silent mis-calculations fixed (#255)
All stubbed operators are real now, including `$map`, `$arrayToObject`, the byte/codepoint string family, date/math operators like `$dateAdd`/`$dateTrunc`/`$round`, and new ones like `$sortArray` and `$median`/`$percentile`. Fixed on the way: `$asinh` computed **sinh** instead of its own inverse, `$setUnion` collected the arrays instead of their elements, and 2-arg `$atanh` silently returned 0 instead of erroring. `$function`/`$accumulator` still throw, since there's no server-side JS.

#### InMemoryDriver: positional update operators `$`, `$[]`, `$[<identifier>]` with `arrayFilters`, and `$bit` (#256)
Array element updates work now: `{$set: {"items.$.qty": 5}}` resolves the query's match position, `$[]` applies to all elements, `$[elem]` + `arrayFilters` filters them, all combinable with `$set/$inc/$mul/$min/$max/$push/$pull/...` and nested paths behind the positional segment. `arrayFilters` are read from the wire command (they were silently dropped before), validated upfront (unknown/unused/duplicate identifiers, replacement updates) and honored by `findAndModify` too. `$bit` supports and/or/xor on int/long. Error behavior matches MongoDB — no silent no-ops.

#### Query API: `arrayFilters` for update operations
`Query.setArrayFilters(...)` (list or varargs of filter documents) makes filtered positional updates reachable from the high-level API — previously `arrayFilters` existed only on the driver-level `UpdateMongoCommand`, so `$[<identifier>]` paths were unusable via `query.set/inc/unset/push/...`. The filters are applied to all update operations executed on that query, alongside the existing collation handling: `q.setArrayFilters(Doc.of("elem", Doc.of("$gte", 90))).set("values.$[elem]", 100, false, true)`. Paths containing `$` skip property-name translation as before, so positional segments pass through unchanged.

#### Aggregator: typed builder methods for `$documents`, `$densify`, `$fill` and `$setWindowFields`
The stages implemented in #254 were only reachable via `genericStage()`; the `Aggregator` interface now offers `documents(...)`, `densify(...)` (bounds/unit/partition overloads), `fill(...)` and `setWindowFields(partitionBy, sortBy, output)`. Field names in the specs are translated like in every other typed stage method (keys always, `$`-references with the opt-in `translateAggregationFieldNames`). Implemented in both `AggregatorImpl` and `InMemAggregator`.

#### InMemoryDriver/PoppyDB: `currentOp` shape, `serverStatus`, `bulkWrite` (#257)
`currentOp` returns mongod's `{inprog: [], ok: 1.0}` shape (and no longer NPEs on a plain `{currentOp: 1}` — a parse bug in `CurrentOpCommand.fromMap`), `serverStatus` provides the fields tooling commonly reads (host/version/process/uptime/connections/mem, JVM-backed), and the MongoDB-8.0-style top-level `bulkWrite` command maps onto the existing insert/update/delete primitives with `ordered`/`errorsOnly`, per-op results and proper write-error reporting. `saslContinue` from the same issue already shipped with the SCRAM work.

#### PoppyDB: replica-set replication now covers index definitions (#258)
Replication used to copy documents only — a secondary (and any node promoted after a failover) had **none** of the primary's user-defined indexes: unique constraints went unenforced, TTL indexes never expired anything, and index-backed queries fell back to full scans. The initial sync now replicates the primary's `listIndexes` output after the data snapshot (a failure here fails the sync), and a periodic 30s diff converges afterwards — missing indexes are created, dropped ones removed locally, and whatever a disconnected secondary missed is picked up (change streams carry no index DDL). On the way, InMemoryDriver's `listIndexes` learned to report `partialFilterExpression`, which it silently swallowed before.

#### PoppyDB: opt-in auth enforcement (`--auth`) with initial admin user
With `--auth`, a connection may only run the handshake, SASL, `logout`, `ping` and `buildInfo` commands until it completes a SCRAM exchange; everything else is rejected with code 13 Unauthorized. Authentication state is per connection (one wire handler per channel); `logout` locks the connection again. `--rootUser`/`--rootPassword` create an initial admin user at startup if absent — there is no localhost exception, so a fresh `--auth` server without them would be unreachable (a warning says so). The default remains completely open: without `--auth` nothing changes for existing setups. Combine with the existing `--ssl`/`--sslKeystore` options for encrypted, authenticated deployments.

#### InMemoryDriver/PoppyDB: real SCRAM authentication (verification) and a working `createUser` (#245)
The in-memory server now implements server-side SCRAM-SHA-1 and SCRAM-SHA-256, including MongoDB's specifics (MD5-digested password for SHA-1, SASLprep for SHA-256, the three-step exchange used by clients like mongosh). `createUser` actually creates users now, stored mongod-shaped in `admin.system.users`, so morphium's own SCRAM client authenticates against InMemoryDriver/PoppyDB exactly like against real MongoDB; wrong passwords and unknown users are rejected indistinguishably. Verification is always active when a client authenticates; **enforcement** is opt-in via PoppyDB's `--auth` switch. X.509 `authenticate` and `createRole` keep failing honestly, and authorization is authentication-only for now — roles are stored but not evaluated.

#### Messaging: configurable default TTL and fallback-poll cadence
Two new `MessagingSettings`: `messagingDefaultTtl` (default 30s — the historical hardcoded value) is applied on send to timing-out messages that carry no TTL, and `messagingFallbackPollInterval` (default 10s = default TTL / 3) controls the safety-net poll behind change-stream delivery. Applications using short message TTLs should tune the poll interval below their shortest TTL so a lost change-stream event is rescued before the message expires.

#### Messaging: requeued messages are delivered event-driven
Requeueing a message by clearing its `processedBy` via a plain DB update produces no insert event — such messages were only ever found by the interval fallback poll (up to `messagingFallbackPollInterval` latency, risky for short TTLs). The change-stream pipelines of both messaging implementations now additionally match update events whose `updateDescription` shows `processed_by` set to an *empty* array — the requeue signature; normal processing marks use positional keys (`processed_by.0`, …) and stay filtered out — and react with an immediate poll. Requeue latency drops from seconds to milliseconds; the fallback poll remains as safety net. Works on real MongoDB and the InMemoryDriver/PoppyDB event path alike.

#### Messaging: processing decision trace for answer-timeout diagnostics
`SingleCollectionMessaging` keeps a bounded trace (512 entries) of every per-message processing decision — change-stream skips, queue/dequeue, the silent bail-outs, answer matches — dumped only by answer-timeout diagnostics, so normal operation stays log-quiet. Added as a second diagnostics round for the recurring BasicJMSTests flaky, after a captured occurrence showed an answer queued for processing and then silently never processed; the trace now names the exact point where a message stops moving. Also exposed as `getProcessingDecisions(msgId)` for tests.

#### Messaging: skipped messages were wrongly marked "recently completed" (blocked requeues for 10s)
When the change-stream listener of `MultiCollectionMessaging` skipped a message *without* processing it (already processed by another instance, lock lost, reread failed), the cleanup path still recorded it in `recentlyCompletedMessages` — making both the listener and all polls ignore that message for the 10s retention. A message requeued during that window was invisible. Only messages that actually reached a listener are recorded now.

#### Messaging: change-stream liveness drives the fallback poll
The change-stream watch loop receives a server reply at least every `maxTimeMS`; that heartbeat is now stamped on the `WatchCommand` and exposed as `ChangeStreamMonitor.isStreamLive()`. Both messaging implementations use it to poll immediately when a stream falls silent, instead of waiting for the next interval — though the regular `messagingFallbackPollInterval` poll still always runs too, since messages can reappear without any matching stream event (e.g. a requeue via plain DB update). `SingleCollectionMessaging`, whose own counter-based gate previously polled only every ~25s, now honors the configurable interval and gets a catch-up poll on every watch (re-)establishment.

#### InMemoryDriver: the `$merge` aggregation stage is implemented (#241)
`$merge` previously reported success and wrote nothing at all — every persistence call was commented-out dead code — so pipelines materialising results (rollups, denormalised views, ETL-style flows) silently produced no data. It now works: `whenMatched` (`merge`/`replace`/`keepExisting`/`fail`) and `whenNotMatched` (`insert`/`discard`/`fail`) are both implemented, `on` defaults to `_id` and accepts a field list, and `into` accepts a collection name or `{db, coll}`. Writes go through the driver's `find()`/`store()`, so index maintenance, capped/TTL bookkeeping and watcher events all happen. `whenMatched` may also be a custom update pipeline (the stages mongod allows there, with `let` support), and undefined `$$variables` now fail up front instead of evaluating to null.

### Changed

#### InMemoryDriver: the change-stream before-image is no longer deep-copied twice per watched update (#274)
With a change-stream subscriber on the namespace, `updateInternal` already took a full `deepClone` of the document before mutating it, then handed that clone to `notifyWatchers`, which deep-copied it a *second* time when building the event — a redundant full recursive walk, since nothing in the update path reads or mutates that clone again once queued. The before-image is now adopted as-is on that path, with only `_id` normalization still applied, cutting allocation per update. This is deliberately narrow, gated by an explicit `beforeDocumentIsExclusiveCopy` flag: on every other path (deletes, `store()`'s replace branch, updates without subscribers) the before-image is not exclusively owned and keeps the real deep copy. The after-image keeps its unconditional deep copy everywhere, since it references the live, in-place-mutated stored document.

#### InMemoryDriver: insert's duplicate-`_id` pre-check is an O(1) index lookup instead of an O(N) collection scan
Every `insert()` call built a `HashSet` of all existing `_id`s by iterating the entire collection under the exclusive write lock — the dominant per-insert cost for single-document inserts into large collections (the messaging workload), and redundant since the per-collection `CollectionIndexStore` already carries a unique `_id_` index. The pre-check now asks that index directly via a single hash lookup; semantics (ordered throws, unordered collects a writeError) are unchanged. As a side effect the check now uses the index's id normalization, so a duplicate no longer slips past just because caller and store hold the same id in different wrapper types.

#### PoppyDB: dead `locked_by`/`locked` messaging index removed
`MessagingOptimizer` created a `msg_locked_by_1_locked_1` index on every registered messaging collection, but those fields no longer exist on `Msg` — locking moved to the separate `MsgLock` collection long ago. Nothing ever queried the index; it only added per-insert maintenance cost on the hottest collection. Removed.

#### Messaging: non-exclusive messages are processed from the change-stream `fullDocument` — one DB roundtrip less per message
`SingleCollectionMessaging` re-read every message by `_id` (PRIMARY read preference) before processing, although the insert event already carried the complete document. For the safe case — non-exclusive messages arriving via an insert event with a `fullDocument` — the change-stream handler now attaches the event snapshot to the processing queue element and the processing runnable deserializes it directly; all skip checks (listener existence, sender==self, processed-by, recipients, answer matching) run unchanged against the deserialized message. Everything with staleness risk deliberately keeps the re-fetch: exclusive messages (the `processed_by` re-check after claiming the lock is correctness, not overhead), requeue updates, poll pickups, and any snapshot that fails to deserialize. The decision trace records which path was taken.

#### InMemoryDriver/PoppyDB: dbStats and collStats report real sizes instead of zeros
`db.stats()` answered all byte-size fields with 0, and `collStats` reported jol's *shallow* `sizeOf` — the ArrayList object header, not the data (and NPE'd on a missing collection). Both now compute real values: `dataSize`/`size`/`storageSize`/`avgObjSize` from the actual BSON size of every document, and index sizes as estimates proportional to entry count. New fields `totalSize` and, on dbStats, `fsUsedSize`/`fsTotalSize` report the JVM heap as the "filesystem" an in-memory database lives on. `$collStats`'s `storageStats` uses the same computation, and a missing collection now answers zeros instead of failing.

#### PoppyDB: reports its real version instead of "5.0.0-ALPHA" / "PoppyDB V0.1ALPHA"
`buildInfo.version` and `serverStatus.version` were hardcoded to `5.0.0-ALPHA` (mongosh greeted every connect with `Using MongoDB: 5.0.0-ALPHA`), and the hello `msg` field still said `PoppyDB V0.1ALPHA (Netty)`. All three now carry the actual product version from the Maven build (via `MorphiumVersion`, shared constant `InMemoryDriver.REPORTED_SERVER_VERSION`) — PoppyDB releases in lockstep with morphium, so mongosh now shows `Using MongoDB: 6.3.0`. Deliberately the PoppyDB version, not a MongoDB compatibility version: protocol capabilities are negotiated via `maxWireVersion`, not this string.

#### InMemoryDriver: O(1) change-stream replay-buffer bound
The ring-buffer bound check in `notifyWatchers` used `ConcurrentLinkedDeque.size()` — O(n), ~200k node traversals per write at PoppyDB's 100k-event replay bound. The deque size is now tracked in an `AtomicInteger`; eviction semantics are unchanged.

### Fixed

#### InMemoryDriver: a single insert after a TTL-queue invalidation stopped every older document from ever expiring (#269)
The TTL sweep is queue-driven, and `invalidateTtlQueue()` discards a collection's queue outright at every structural change (drop, clear, rename, transaction commit/abort), relying on a lazy rebuild-on-miss. But only `sweepTtlQueue()` actually rebuilt from a full scan on miss — `ttlEnqueue()` instead put a fresh, otherwise-empty queue in place holding only the one document it was called for, so the sweep's bootstrap-on-miss never fired again and every older document permanently lost its expiry tracking. This matters beyond the in-memory driver because `Msg.deleteAt` uses this exact TTL mechanism for messaging cleanup, and PoppyDB runs on this driver — a messaging node starting against a PoppyDB that already holds messages hit this window directly, letting the `msg` collection grow without bound. `ttlEnqueue()` now bootstraps on miss exactly like the sweep does, guarded against double-enqueueing and reusing the write lock its call sites already hold.

#### InMemoryDriver: index-store provenance mismatch evicted the entry, causing a rebuild ping-pong between a transaction and concurrent readers
Follow-up to the provenance fix. On a mismatch, `getIndexStore()` evicted the offending entry before rebuilding, and a transaction whose entry got evicted then lost the race to publish its own store forever: the surviving entry kept winning `putIfAbsent`, so that transaction rebuilt its O(documents × indexes) index store on every single operation for its whole lifetime. The entry now changes owner atomically once the rebuild finishes, via a compare-and-swap keyed on the exact entry this call observed, instead of a remove-then-publish — so there is never a moment with no entry for the key, which also protects two lock-free callers that could otherwise publish a store built from a document list another thread is mutating.

#### Messaging: change-stream fullDocument fast path skipped `@PostLoad`, silently dropping V5-legacy messages that only carry a `name` field
The non-exclusive fast path introduced with the fullDocument optimization deserialized the change-stream snapshot via the raw `ObjectMapper`, which — unlike the query path — fires no entity lifecycle callbacks. `Msg.postLoad()` is exactly where the V5→V6 compatibility migration lives (`topic = name` when only the legacy `name` field is set), so a message inserted externally in V5 format arrived with `topic == null` and was silently discarded by the "no listener registered" check, on every backend. The fast path now fires `firePostLoadEvent()` right after deserializing, matching the query path, and falls back to the pre-existing re-fetch path if the callback throws.

#### InMemoryDriver: aborted/committed transactions could leave stale `CollectionIndexStore` entries, causing false duplicate-key errors on a provably empty collection
A persistent `CollectionIndexStore` lazily built while a transaction is open is built from the transaction's private snapshot — structurally-cloned document instances rather than the live ones — and those clones got registered into the store's unique-index buckets same as any real document. `commitTransaction()` already invalidated the store for every collection the transaction touched, but `abortTransaction()` did not, so on abort the store kept referencing the orphaned clones forever (removal matches only by reference identity, never a clone against its original). Every later insert under that same unique-index key was then rejected as a duplicate, even on a provably empty collection. Both methods now invalidate the index store and TTL queue for every collection whose store was built while the transaction was open, not merely the ones it wrote to.

#### InMemoryDriver: a `CollectionIndexStore` built before a transaction started stayed stale for the whole transaction, silently losing an update on commit
The previous fix only covered a store built *during* a transaction; a store built before one — the common case — was never touched by that invalidation. Such a store holds live document instances while a transaction's writes mutate a private cloned snapshot instead, so an index-backed read inside the transaction kept returning the pre-transaction instance, diverging from a full scan of the same collection. Worse, an update whose candidate document came from that stale lookup mutated the live object instead of the snapshot clone the commit actually merges back, silently losing the write after a transaction that reported success. `getIndexStore()` now records which transaction context each persistent store was built from and reuses a store only for the caller it was built for, keyed by context identity so concurrent, genuinely-overlapping transactions can no longer borrow each other's store.

#### PoppyDB: a re-syncing secondary broadcast its own initial-sync wipe as change-stream drop events, letting stale watchers destroy `admin.system.users` cluster-wide during a stepdown
The initial sync's `clearLocalDatabases()` wipe and snapshot copy ran as regular commands and therefore emitted live change-stream events on the syncing node — including `drop admin.system.users`. During a live stepdown that is catastrophic: the demoted ex-primary immediately starts re-sync attempts (each wiping again), while other nodes' old `ReplicationManager`s are still watching it and faithfully apply and re-emit those wipe-drops, so whether a user created on the new primary survived on any given node was pure timing — a real data-loss window on production failovers. Initial-sync writes are now performed inside a new `InMemoryDriver.suppressChangeStreamEvents()` scope, mirroring MongoDB where initial-sync writes are never oplogged, so the wipe and snapshot are invisible to change-stream watchers; steady-state replication still emits events as before.

#### Driver: failover read path could throw a raw NPE past every retry; stale `getLastConnectFailure()` after recovery
The read-preference fallback chain read the volatile `primaryNode` field multiple times, and the heartbeat nulls that field on stepdown or connection error exactly while the fallback code runs — so `hosts.get(null)` could throw a `NullPointerException` that, not being a `MorphiumDriverException`, escaped every retry-catch and aborted a read the fallback was built to save. Both fallback sites now work on a local snapshot instead. `getLastConnectFailure()` is also now cleared on a successful connect, so a caller polling after recovery no longer sees the pre-recovery error as current.

#### InMemoryDriver: `updateUser` reset the user's SCRAM mechanism set on every password change; malformed field types escaped as ClassCastException
A password change without an explicit `mechanisms` field rebuilt the credentials with the both-mechanisms default, silently re-arming SCRAM-SHA-1 for a user deliberately created SHA-256-only; mongod preserves the existing mechanism set, and now the in-memory driver does too. `mechanisms` without `pwd` is now supported with mongod's subset-only semantics, and all optional fields are shape-checked before casting, so malformed input produces a `BadValue` command error instead of an uncaught `ClassCastException`.

#### PoppyDB: demoted leader could keep `primary==true` forever after a rapid leadership flap
`onLeadershipChange` incremented the leadership epoch and then wrote the `primary` flag unsynchronized, so a preempted stale dispatch could re-assert its outdated flag value after a newer transition had written the current one — a node stuck with `primary==true` as a follower silently never replicates. Epoch bump and flag flip are now one atomic unit, making a stale overwrite structurally impossible. Related hardening: the replication liveness probe now checks "watch never registered" instead of the instantaneous live-state, so it no longer tears down a healthy `ReplicationManager` sampled during a routine reconnect gap.

#### PoppyDB: `rs.status()` reported a peer that died with the failover as SECONDARY forever
`becomeLeader()` clears the peer-contact map, and a peer with no contact entry was treated as
reachable indefinitely - so the classic crashed ex-primary, which never acks a single
heartbeat of the new leader, was never reported DOWN. A missing entry is now only treated as
reachable within a grace period (the heartbeat freshness window) measured from the moment
leadership was assumed; beyond that the peer reports `state: 8, stateStr: "DOWN"`.

#### `startPoppyDB.sh`: "port already in use, skipping node" did not actually skip
The busy-port check printed the skip message but started the node anyway - the new JVM could
not bind, but its PID had already overwritten the running node's PID file, which the failure
branch then deleted, orphaning the still-running original process for `stop`/`status`. The
skip is now real (and keeps the port sequence of the remaining nodes intact).

#### PoppyDB: `--auth`/`--ssl` now work on a replica set - the internal election/replication channel was always plaintext and unauthenticated
Each of `--auth` and `--ssl`, independently, made a multi-node PoppyDB replica set completely non-functional: `ElectionNetworkClient` and `ReplicationManager` connected to peers as a plain, unauthenticated, unencrypted client regardless of the server's own configuration, so with `--ssl` every internal connection was rejected by the peer's TLS-only listener, and with `--auth` the election RPCs weren't on the pre-auth whitelist — either way, no leader could ever be elected. Single-node PoppyDB was unaffected; the client-facing enforcement itself was never the problem. The internal channel now authenticates as the configured root user and, when TLS is on, trusts exactly the server's own configured certificate — no new config keys, no change to auth enforcement.

#### InMemoryDriver: `$sample` larger than the collection threw instead of returning all documents
`$sample` cut its shuffled copy with `subList(0, size)`, so a sample size exceeding the collection count failed with `IndexOutOfBoundsException: toIndex = N` instead of returning all documents in random order like mongod. Visible in every mongosh session against PoppyDB: tab completion samples schema documents with `$sample {size: 10}`, so completing on any collection with fewer than 10 documents printed a `Tab completion error: ... aggregate failed: toIndex = 10` stack trace.

#### InMemoryDriver/PoppyDB: unknown commands are answered like mongod instead of throwing
An unregistered command made `InMemoryDriver.runCommand` throw `IllegalArgumentException` — over the wire that meant an ERROR stack trace in the server log and a reply without an error code. mongosh probes `atlasVersion` on **every** connect (Atlas detection) and expects the mongod-shaped rejection, so every mongosh session logged a spurious exception. Unknown commands now return `{ok: 0, code: 59, codeName: "CommandNotFound", errmsg: "no such command: '...'"}`, which clients handle silently — for any unknown command, exactly like mongod.

#### PoppyDB: rs.status spoke Raft and mis-identified wildcard-bound nodes
Two defects in `replSetGetStatus`: the self member's `stateStr` reported the internal Raft enum name (`LEADER`/`FOLLOWER`/`CANDIDATE`) instead of MongoDB's nomenclature (`PRIMARY`/`SECONDARY`/`RECOVERING`), which clients and monitoring tools cannot parse. And with `--bind 0.0.0.0` the node used its bind address as member identity, so it failed to recognize itself in the seed list: rs.status showed the node **twice** (as `0.0.0.0:<port>` and again under its seed name, wrongly marked SECONDARY), the node requested election votes from itself as a "peer", and the `--rs-priorities` lookup missed. The member identity is now canonicalized to the unique seed entry matching the node's port (with a WARN when no unambiguous match exists), and hello's `me`, rs.status' `self` flag and the election identity all agree.

#### PooledDriver: expired connections were pooled on release instead of closed
`releaseConnection` returned connections to the pool even when they had exceeded their `maxConnectionLifetime`/`maxConnectionIdleTime` while borrowed — only the heartbeat's expiry sweep removed them, one sweep later. A borrow burst therefore parked a mountain of already-expired connections in the pool, and under load the sweep lagged behind, keeping the pool far above its per-host minimum for many seconds (the `testLotsConnectionPool` flaky). Expired connections are now closed on release, like the official MongoDB drivers do, so the pool converges within one lifetime window even after bursts.

#### BufferedMorphiumWriterImpl: NPE race between write-buffer users and the flusher
The flush paths removed a type's buffer via `opLog.remove()` without holding the `opLog` monitor, while other threads re-read `opLog.get(type)` between check and use — a concurrent flush in that window turned into an NPE (seen as a BufferedWriterTest failure under parallel-phase load). All check-then-re-get sequences now take a single snapshot reference instead of re-reading the map, closing the race.

#### Messaging: answers without an explicit TTL were stored already expired (the BasicJMSTests flaky)
`Msg.sendAnswer` computed `deleteAt = now + getTtl()` **before** any TTL defaulting ran, so an answer created with ttl 0 (the JMS ack pattern) was stored with `deleteAt = now`: the TTL sweeper occasionally raced the consumer for the freshly inserted document and won, deleting the answer before it could be read — the long-hunted BasicJMSTests answer-timeout flaky. `sendAnswer` now leaves `deleteAt` unset when no TTL was chosen, so the send path applies `messagingDefaultTtl` first and `preStore` derives `deleteAt` from the defaulted TTL. Explicit answer TTLs behave as before; root-caused via the new processing decision trace.

#### InMemoryDriver/PoppyDB: creating a time-series collection now fails loudly (#262 interim)
`create` with a `timeseries` spec used to log a WARN and silently create a **plain** collection instead — no `timeField` enforcement, no retention, wrong `listCollections` type. It now returns a proper `CommandNotSupported` (115) command error over the wire and raises a `MorphiumDriverException` embedded. On the way, `CreateCommand.execute()` was switched to `readSingleAnswer`, since the cursor-style read it used before silently swallowed cursor-less replies. Real time-series support is tracked in #261/#262 for 7.0.0.

#### InMemoryDriver/PoppyDB: resumed change streams could deliver an event twice
A watch resuming with `resumeAfter` registers its subscription before replaying the event history, since the reverse order would lose events written in between — but that meant an event written exactly in that window could be delivered twice, once by the live dispatch and once by the replay, in arbitrary order. Resumed subscriptions now suppress exact duplicates by resume token (a bounded recent-token window); fresh watches have no replay and are unaffected. Real MongoDB never had this problem since oplog-cursor resume is snapshot-consistent; this mainly protects custom `ChangeStreamListener`s, as morphium's own consumers were already idempotent.

#### PoppyDB: the wire fast path dropped `arrayFilters` (#256 follow-up)
`processUpdateDirect` — PoppyDB's direct dispatch for plain `update` commands — passed the request's per-update `collation` but not its `arrayFilters` to the driver, so a `$[<identifier>]` update sent over the wire (mongosh, any standard client) failed with "No array filter found" while the identical update worked against the InMemoryDriver directly. Third instance of the fast-path-drops-request-options bug class (#252: `ordered`/`collation`, createIndexes: index specs); covered by a `FastPathOptionsTest` seam test like the others.

#### InMemoryDriver/PoppyDB: auth commands no longer pretend to succeed (#245)
The entire server-side authentication surface — `saslStart`, X.509 `authenticate`, `createUser`, `createRole` — consisted of empty stubs that queued no result, which the command-dispatch machinery resolved to `{ok:1.0}`: every client "authenticated" successfully with any or no credentials, and `createUser`/`createRole` reported success while creating nothing. These commands now fail loudly (`AuthenticationFailed`/`NotImplemented` with an unmistakable message) until real SCRAM verification and a user/role store exist. InMemoryDriver/PoppyDB still perform **no** authentication — do not expose them to untrusted networks.

#### InMemoryDriver: `store()` failed with a duplicate-key error when replacing an existing document
`storeInternal` located the document to replace via `findByFieldValue`, which returns *copies*, while `CollectionIndexStore` removes index entries by *identity* — the copy never matched, so the old `_id` entry stayed in the index and the following insert reported a spurious `E11000 duplicate key`. The ordinary "find it, change it, store it back" round-trip threw for every existing document. The previous document is now resolved through the `_id` index instead, which yields the live reference; unnoticed until now because morphium's usual update path goes through `update()`, not `store()`.

#### PoppyDB: wire fast path dropped client options (#244, #252)
The hot-dispatch handlers bypass the generic command path and hardcoded several options to their defaults instead of reading them from the request, so whether an option was honoured depended on which internal path a request happened to take. `createIndexes` forwarded only `unique`/`name` and silently dropped `expireAfterSeconds` (a TTL index was created but never expired anything), `sparse`, `background`, `hidden` and `partialFilterExpression` — the whole index spec is now forwarded. `insert` hardcoded `ordered=true`, so `ordered:false` stopped at the first failing document instead of continuing; `update`/`delete`/`count`/`distinct` hardcoded `collation` to null, silently falling back to binary comparison. All are now read from the request.

#### InMemoryDriver: update-operator correctness cluster (#249)
Six update operators silently did nothing, crashed, or applied only part of the requested change while reporting success: `$pull` with `$elemMatch` never removed anything (each array element was wrapped as a pseudo-document, so the `$elemMatch` list check always failed); `$rename` with a dotted source never resolved it and destructively removed the *target* field instead; `$min`/`$max` threw a `NullPointerException` whenever the target field was absent; `$mul` was a no-op on a missing field (MongoDB creates it as `0`); `$currentDate` only ever wrote the first listed field; and `$push`'s `$sort` modifier was never implemented, so arrays kept insertion order.

#### InMemoryDriver: `$geoWithin` with `$center`/`$centerSphere`/`$polygon` matched every document (#242)
Only `$box` had an implementation; the other shapes matched no branch and fell through to an unconditional `return true`, so those queries silently returned the entire unfiltered collection. All three are now implemented (planar circle, great-circle central angle, ray-casting point-in-polygon), and an unknown shape now fails closed instead of matching everything.

#### InMemoryDriver: query-operator correctness cluster (#251)
`$size` matched documents whose field is entirely absent; `$all` with an empty array matched everything (MongoDB matches nothing) and `$all`+`$elemMatch` never matched at all; `$mod` threw a `ClassCastException` on array-valued fields instead of matching per element; `$type` ignored the array-of-types form; and the bits operators' `byte[]` mask decoder ran its loop backwards, throwing `ArrayIndexOutOfBoundsException` on multi-byte masks and silently decoding single-byte masks to zero. Fixed in both the interpreter and `CompiledQuery`, which carries its own copies of these operators.

#### Expr: date operators use UTC, 1-based `$month`, real ISO week fields (#250)
All date-component operators used the JVM's default timezone, so results depended on the deployment environment; they now evaluate in UTC as MongoDB documents. `$month` was 0-based, `$isoWeek` returned the week-of-*month*, `$isoWeekYear` returned a week number instead of a year, and `$isoDayOfWeek` used Java's Sunday=1 numbering instead of ISO Monday=1. `$week` additionally followed the JVM locale's week rules and now implements MongoDB's Sunday-based 0-53 definition.

#### Expr: `$dateFromParts` returned its JSON shape instead of a date (#260)
`$dateFromParts` was a `MapOpExpr`, which never overrides `evaluate()`, so evaluating it returned the operator's own `{"$dateFromParts": {...}}` map instead of a `Date` — silently, via both the JSON pipeline and the fluent builder. It now constructs the date (UTC by default, honouring an explicit `timezone`, with MongoDB's out-of-range rollover). The `isoDateFromParts(...)` builders, which mapped the ISO week to `month` and the ISO weekday to `day`, are fixed too.

#### InMemoryDriver: `$project` inclusion mode now restricts output to selected fields (#240)
`$project` inclusion (`{field: 1}`) was a no-op — only exclusion (`{field: 0}`) removed anything, so field selection (the most common use of `$project`) silently returned the whole document. An explicit inclusion flag now switches `$project` into strict inclusion mode (output starts empty, only `_id` plus listed/computed fields are kept); computed-only projections keep their historical lenient behaviour. Also live inside `$facet`.

#### InMemAggregator: `$indexStats` no longer silently runs `$geoNear` (#243)
`$indexStats` shared a `case` body with `$geoNear` (distance calc + sort) via mis-grouped labels — the same anti-pattern as #237. It is not implemented, so it now surfaces as a proper command error instead of silently running geoNear logic.

#### Expr: `$avg`/`$max`/`$min` single-arg forms reduce arrays; `$ln`/`$range`/`$reverseArray` fixes (#246, #253)
The single-argument forms of `$avg`/`$max`/`$min` returned an array argument unchanged instead of reducing it (unlike `$sum`); they now reduce to mean/largest/smallest. `$ln` computed `ln(1+x)` (now `ln(x)`), `$range` returned an empty list for descending ranges (now honours step direction), and `$reverseArray` mutated its source list in place (now copies first).

#### InMemoryDriver: `dbStats` per-database, `renameCollection` keeps index definitions (#247, #248)
`dbStats` ignored the requested database and returned a global database count; it now returns per-db `collections`/`objects`/`indexes` scoped to the requested db. `renameCollection` dropped all index definitions on the renamed collection (unique/compound/TTL/sparse) — they now migrate to the new name alongside the capped/TTL bookkeeping from #239.

#### InMemoryDriver: aggregation stages that silently ran `$bucket` now error (#237)
Several pipeline stages (`$planCacheStats`, `$redact`, `$unionWith`, `$currentOp`, `$listLocalSessions`, `$findAndModyfy`, `$update`) shared one `switch` body with `$bucket` via mis-grouped `case` labels, so issuing any of them silently ran `$bucket` logic (or returned an empty result) instead of a real implementation. They are not implemented by the in-memory driver and now surface as an "Unrecognized pipeline stage name" command error (code 40324). The sibling `$bucket`/`$bucketAuto` output-accumulator helper likewise returned `null` for an unknown accumulator operator; it now reports "unknown group operator" (15952).

#### InMemoryDriver: `$avg` leaked an internal `$_calc_` bookkeeping key (#238)
The `$group` `$avg` accumulator kept a running `$_calc_<field>` (sum/count) entry that was never removed, so it leaked into every group output document. A catch-all prefix sweep after the two-pass finalize now drops any residual `$_calc_` keys, covering `$avg` and any future single-pass accumulator using the same pattern.

#### InMemoryDriver: capped/TTL bookkeeping lost on `renameCollection`, stale after `dropIndexes` (#239)
`renameCollection` moved only the document list, leaving the capped config/byte-counter/size-cache and the TTL sweep registration under the origin name — a renamed capped collection silently stopped enforcing its limit and a renamed TTL collection stopped expiring. The bookkeeping now migrates to the target under both collections' write locks. Separately, `dropIndexes` removed the index definition but never cleared the TTL sweep registration, so the driver kept deleting documents by a dropped TTL index; the registration and expiry queue are now cleared when a TTL index is dropped.

#### PoppyDB: replication is now lossless and order-preserving
The secondary's replication pipeline had several correctness defects that could silently lose or reorder data: the initial sync copied the snapshot *before* opening the change-stream watch (losing writes made during the copy), replication batches applied all inserts before updates/deletes (so a delete-then-reinsert of the same document wrongly ended up deleted), failed bulk applies still acknowledged their sequences to the primary, and bulk-insert `writeErrors` were silently treated as success. All of this is fixed: the watch now starts before the snapshot with buffered events replayed afterwards, batches preserve global event order, sequences are acknowledged only after a successful apply, and failed bulks are replayed as idempotent per-document upserts. A secondary also now rejects data-plane traffic while its initial sync is running.

#### PoppyDB: election-mode followers never started replicating
`ElectionManager.handleAppendEntries` stored the incoming leader before the "only on actual change" check compared against it, so `onLeaderDiscovered` never fired and a follower brought up via `--rs-seed` never started its ReplicationManager. The primary consequently saw no secondaries and every `w>1` write failed with `writeConcernError: no secondaries available`. Present since the anti-flapping change (2026-03-30); it became visible only now that write concern is actually enforced (below). Followers now start replication on the first heartbeat from a new leader.

#### PoppyDB: primary/readPreference/transaction/write-concern semantics enforced on the command fast path
Direct-dispatched commands (insert/find/update/delete/count/distinct/createIndexes) bypassed the not-primary rejection, `$readPreference` check, transaction-context setup and the write-concern replication wait — a secondary silently accepted fast-path writes, and `w`/`wtimeout` were ignored for them. A shared `preDispatch()`/`postWrite()` pair now runs before/after every dispatch variant, the replication coordinator is resolved live instead of being frozen per connection (stale after elections), and the per-connection transaction context is cleared after each command.

#### PoppyDB: TLS support was non-functional
An explicitly configured `SSLContext` was ignored (warn-logged), after which the server tried to load the non-existent classpath resources `/server.crt`/`/server.key` and failed with an NPE — SSL-enabled PoppyDB could never start. The configured context is now honored (adapted via the non-deprecated `JdkSslContext` constructor), with a WARN-logged self-signed certificate as dev/test fallback.

#### PoppyDB: find cursors leaked on client disconnect
`channelInactive` never cleaned up open find cursors, and watch/tailable event queues were unbounded. Cursors are now cleaned up on disconnect, idle cursors expire via TTL, and event queues are bounded.

#### Driver: client-side wire compression (snappy/zlib) broke every connection
`SingleMongoConnection.sendQuery()` gave the `OP_COMPRESSED` envelope a *fresh* request id while the reply matcher waited for the inner message's id. Any server replying to the envelope id — per spec the requestID of the original message, which PoppyDB and real MongoDB both do — triggered `connection out of sync` on every reply, killing the connection and eventually removing the host from the pool (`No such host`). Client-side compression now works against PoppyDB and MongoDB; server-side-only compression was unaffected.

#### InMemoryDriver: transaction commit no longer clobbers concurrent writes
`commitTransaction` replaced the *entire* database with the transaction's start snapshot, silently discarding every write other threads committed to unrelated collections while the transaction was open. Commit now merges back only the collections the transaction actually touched.

#### PooledDriver: empty hosts map is re-seeded from the host seed — driver no longer permanently dead after a full replica-set outage (#233)
When every replica-set member was unreachable long enough (rolling restart with overlapping windows, short network partition), `onConnectionError` evicted all hosts and the driver had no way back: the heartbeat only iterates the hosts map, and `handleHelloResult` — the only place re-adding hosts — only runs from heartbeat threads. Every operation failed with `No primary node found - not connected yet?` until the application was restarted, even though the cluster was healthy again (observed in production on morphium 6.1.8, 2026-07-16; the defect existed unchanged on develop). The heartbeat now re-seeds the hosts map from the configured host seed when it finds it empty, restarting the normal discovery cycle.

#### InMemoryDriver: event dispatcher no longer uses virtual threads — JVM-wide logging deadlock under JDK 21 (#234)
The change-stream event dispatcher used a virtual-thread factory. Under load, dispatcher threads pinned to their carriers while parked on the logback appender lock could occupy every carrier of the common ForkJoinPool; the unmounted virtual thread holding the lock then never got scheduled again, freezing every thread that logs (observed as a 20+ minute hang of the InMem CI phase in `SingleCollectionMessaging.terminate()` → `log.info()`). This is the same JDK-21 pinning/starvation class that led to the earlier project-wide virtual-thread rollback; the dispatcher had been missed. It now uses daemon platform threads.

#### Expr: `$in` rejects a non-array second operand — matching MongoDB (error 40081)
The `$in` aggregation expression (also used in query `$expr`) silently returned `false` when its array operand resolved to null (e.g. a missing field path), a scalar or any other non-array — pipelines that fail on real MongoDB (`$in requires an array as a second argument`) passed against the in-memory evaluation. It now throws an `IllegalArgumentException` instead. **This reverts the lenient behavior introduced in 6.2.9**, which had replaced the previous `NullPointerException` with `false`; the clean error message stays. Java arrays are accepted as operand alongside `List`, and elements are compared null-safely.

#### InMemoryDriver: `$in` / `$nin` reject scalar and null operands — matching MongoDB (`$in needs an array`)
The 6.2.9 operand normalization went too far: besides accepting Java arrays and `Iterable`s (which stays), it silently wrapped scalars into single-element lists and turned `null` into an empty list — `{$in: "a"}` behaved like `{$in: ["a"]}`, hiding query bugs that real MongoDB rejects with `BadValue: $in needs an array`. Non-array operands now fail query validation (also on empty collections) with an `IllegalArgumentException`.

#### InMemoryDriver: `$unset` supports array-index path segments (e.g. `ratings.0.rating`)
The dotted-path `$unset` support added in 6.2.9 stopped at `List` intermediates, so valid paths through array indexes were a silent no-op. Numeric segments now index into arrays, matching MongoDB semantics: `ratings.0.rating` removes the field inside the first element, and `$unset` on an array element itself (`tags.1`) sets it to `null` instead of removing it. Non-numeric segments on arrays and out-of-range indexes remain a no-op.

#### Driver: handshake metadata sent the hardcoded version "6.2"
The `hello` client metadata reported `driver.version: "6.2"` regardless of the actual Morphium version, making the field useless for telling patch levels apart on the server side. The real version is now read at runtime from `morphium-version.properties`, a Maven-filtered classpath resource (`MorphiumVersion.getVersion()`, fallback `"unknown"`) — this also works in GraalVM native images, unlike the jar manifest. Additionally, the connect handshake built its `HelloCommand` without a connection, so `driver.name` was always reported as `Morphium V6/unknown`; the driver name is now resolved (`Morphium/PooledDriver` etc.). Verified end-to-end against a real replicaset via `db.currentOp()`.

## [6.2.10] - 2026-07-21

### Fixed

#### Driver: mid-message read timeouts desynchronized the wire stream
A socket timeout striking mid-reply left the TCP stream misaligned, and `readNextMessage` kept reading from it — parsing payload bytes as a message header (the `Illegal opcode` errors) and handing the half-read connection back to the pool for the next borrower to inherit. `parseFromStream` now distinguishes a timeout at a message boundary (still aligned, retryable as before) from a mid-message timeout, which is now surfaced as a fatal network error that closes the connection instead of pooling it. A deadline expiring without any reply also closes the connection, since a late reply could otherwise be delivered to the next borrower; `ChangeStreamMonitor` likewise closes rather than releases its connection after errors that leave stream state unknown.

#### Changestream: events written during a watch restart were lost; messaging could drop messages
When a change stream died and was re-established, a consumer with no resume token yet started the new stream at "now", silently skipping everything written during the retry gap — for messaging this meant lost broadcasts. `watch()` now captures and republishes the cursor's `postBatchResumeToken` on every exit, so `ChangeStreamMonitor` resumes where the dead stream stopped, and messaging additionally polls the affected topics once per (re-)established watch to deterministically catch up. The fallback poll, previously mis-gated to run only every ~125s instead of the documented one second, is now a proper time-based safety net running every 10 seconds — one third of the default message TTL, so a lost event is always rescued before the message expires.

## [6.2.9] - 2026-07-14

### Added

#### Aggregator: WARN when a renamed project(Map) key is referenced by its original spelling (#208)
`project(Map)` translates its keys through the entity's field-name mapping. When a later stage references such a key by the name the user wrote, the reference points at a non-existent field and MongoDB silently returns `$sum: 0` / `$push: []`. Both aggregator implementations now log a WARN (once per reference) naming both spellings. `$$`-variables and `$literal` subtrees are ignored; dot-paths are matched by their first segment.

#### Aggregator: opt-in consistent field-name translation (#208, #217)
New opt-in setting `translateAggregationFieldNames` (`ObjectMappingSettings`, overridable per aggregator) translates Java property names to Mongo field names when enabled; default off preserves the previous behavior exactly. Covered stages: `group` operator `$`-references and id values, `project(Map)`/`addFields`/`set` keys and values, `sort(Map)` keys, and `graphLookup` connect fields. Stages taking a raw `Expr` (`match(Expr)`, `sortByCount`, `replaceRoot`, `redact`, `bucket`, etc.) are not yet covered (#221). New helpers `Aggregator.ref(Enum)`/`Aggregator.name(Enum)` translate enum field references explicitly, independent of the flag.

#### PoppyDB: priority-based leader step-back after failover (#177)
A PoppyDB leader now voluntarily hands leadership back to a peer with higher election priority, mirroring MongoDB's priority takeover — previously a failover to a lower-priority node was permanent, even after the preferred primary recovered. The leader only yields once the higher-priority peer is caught up and has been stable for `priorityTakeoverMinStabilityMs` (default 30s), so a settling cluster does not flap; older nodes that don't report priority never trigger a takeover. Enabled by default and configurable via `ElectionConfig.priorityTakeoverEnabled`; clusters where all nodes share the default priority are unaffected.

### Deprecated

#### 7.0-removal candidates now carry `@Deprecated(since = "6.3", forRemoval = true)` (#218)
Members confirmed for removal in 7.0 (#172 et al.) are now annotated `@Deprecated(since = "6.3", forRemoval = true)`, and their Javadoc names the replacement — IDEs flag usages a full minor release before anything is removed. Covered groups: the flat `MorphiumConfig` setters/getters (use the `Settings` sub-objects via `connectionSettings()`, `objectMappingSettings()`, ... instead), the `MorphiumBase.set…`/`unsetQ…` variants, the legacy `SingleCollectionMessaging` constructors, `Query.complexQuery`/`getById`/`textSearch`, `Msg.name`, `MorphiumMessaging.setProcessMultiple`, `MongoBob` and `@UseIfnull` (use `@IgnoreNullFromDB`). Members that stay deprecated-but-kept, and the BSON-spec deprecations in `MongoType`, are unchanged. Pure annotation/Javadoc change, zero runtime impact.

### Changed

#### Messaging: unified `processed_by` field-name handling (#219)
The Mongo field name of `Msg.processedBy` is now resolved once per messaging instance via the object mapper instead of being hardcoded at ~15 call sites. The dual-name defensive read (`processed_by`/`processedBy`) in the exclusive-message path was removed — documents written with the non-canonical camelCase spelling (never produced by Morphium itself) are no longer recognized there.

#### Aggregator: `graphLookup` enum overload now translates connect fields (#217)
`graphLookup(Class, Expr, Enum, Enum, ...)` passed `connectFromField.name()` / `connectToField.name()` through untranslated — same defect family as the `lookup` enum overload fixed in 6.2.5 (#198). The enum overload now always translates both connect fields against the given from type, independent of the `translateAggregationFieldNames` flag. Code that relied on the raw enum name reaching the pipeline must use the String overload instead.

### Fixed

#### InMemAggregator: `$count` on empty input emitted `{field: 0}` — MongoDB emits no document (#228)
The in-memory `$count` stage always produced a result document; real MongoDB returns an empty result set when the stage input is empty. The stage now matches MongoDB, and `InMemAggregator.getCount()` gained the same empty-result guard `AggregatorImpl` already had.

#### MorphiumConfig: `getMaximumRetriesBufferedWriter()` returned the AsyncWriter value (#227)
The deprecated flat getter delegated to `WriterSettings.getMaximumRetriesAsyncWriter()` instead of `getMaximumRetriesBufferedWriter()` — callers silently got the async-writer retry count whenever the two settings differed (both default to 10, which is why it never surfaced). Found while writing the #218 replacement Javadoc.

#### Aggregator: `Group.stdDevSamp(String, Object)` emitted `stdDevSamp` without the `$` prefix (#222)
The operator map was built as `{stdDevSamp: ...}` instead of `{$stdDevSamp: ...}`, so the String-based `stdDevSamp` accumulator never worked. (The `$stdDevPop` sibling was correct.)

#### InMemoryDriver: `$unset` now supports dotted (nested) field paths
`$unset` only removed top-level keys via a flat `Map.remove(key)`, so unsetting a nested field such as `es_upload.acceptance.idx` was a silent no-op — the field stayed and the update reported `nModified: 0`. It now navigates the sub-documents and removes the leaf key, matching MongoDB (missing/non-document intermediate segments remain a no-op). Regression test in `InMemUnsetDottedPathTest`.

#### InMemoryDriver: `$in` / `$nin` accept Java-array operands, not just `List`
`$in`/`$nin` hard-cast their operand to `List`, throwing `ClassCastException` when a raw query supplied a Java array (e.g. a `String[]` passed into `rawQuery` as `{_id: {$in: ids}}`) — MongoDB/BSON serialization would deliver a list, but the in-memory driver sees the original array. The operand is now normalized (`List`, object/primitive arrays and other `Iterable`s all accepted). Regression test in `InMemInArrayOperandTest`.

#### Expr: `$in` expression no longer throws on a null/missing array operand
The `$in` aggregation expression (also used in query `$expr`) iterated its array operand unguarded, throwing a `NullPointerException` when it resolved to a missing field path (e.g. `$source_shortcuts`) or a non-list value. It now treats a null/non-list array as "not contained" and returns `false`, and compares elements null-safely.

## [6.2.8] - 2026-07-13

### Fixed

#### Driver: reply/request matching and watch cursor leak on `SingleMongoConnection`
A production incident (JEF runners, 2026-07-11/12) showed waves of `Error 43 - cursor id not found` on unrelated fresh queries, ending in a permanently stalled consumer. Two causes: watch `getMore`s used `maxTimeMS=maxWaitTime` while the client also waited only `maxWaitTime` for the reply and regularly lost that race, restarting the change stream in place and leaking the server-side cursor (hundreds of idle `$changeStream` cursors); and `readSingleAnswer()`/`getAnswerFor()` ignored the reply's `responseTo`, so once a connection was out of sync every caller got its predecessor's answer until one blocked forever. `readReplyFor()` now verifies `responseTo` against the request id and poisons/closes the connection on mismatch (retriable `MorphiumDriverNetworkException`, same pattern as the code-251 handling).

## [6.2.7] - 2026-07-10

### Fixed

#### Messaging: exclusive messages processed twice when the `MsgLock` was lost mid-processing
Exclusive messages relied solely on the `MsgLock` for exactly-once delivery — `processed_by` was written only *after* `onMessage` (unless the listener opted into `markAsProcessedBeforeExec`). If the lock vanished mid-processing (TTL, cleanup, failover) and the message was re-fetched via the poll path (active during change-stream stalls), a second instance re-locked it, saw an empty `processed_by` and processed it again (observed in production as 1 message → 2 JEF tasks → 2 invoices with the same number). Exclusive messages now mark `processed_by` *before* invoking the listener and roll the mark back (new helper `removeProcessedBy`) on rejection or listener failure, preserving retry semantics. New fault-injection test `ExclusiveOnceReproTest`.

## [6.2.6] - 2026-07-08

### Added

#### InMemoryDriver: `$setOnInsert` and upsert/`new` support in `findAndModify` (#203)
The `InMemoryDriver` now honors `$setOnInsert` and the `upsert`/`new` flags in `findAndModify`, matching MongoDB behavior. Includes a regression test for upsert via `$and`-nested `_id` filters (#202, #204).

### Changed

#### SequenceGenerator: duplicated lock lifecycle extracted (#171)
`getNextValue()` and `getNextBatch()` shared ~40 identical lines of insert-based lock acquisition (retry with jitter, proactive stale-lock clearing) and release. Both now run their critical section through a single `withSequenceLock(Supplier)` helper. No behavioral change.

#### Internal: legacy `Vector`/`Hashtable` replaced with concurrent collections (#173, #212)
`AbstractCacheSynchronizer`, `MorphiumCacheImpl`/`MorphiumCacheJCacheImpl` and `jms/Producer` now use `ConcurrentHashMap`/`CopyOnWriteArrayList` instead of `Hashtable`/`Vector`; `BufferedMorphiumWriterImpl` uses `Collections.synchronizedList` consistently. Thread-safety guarantees are unchanged or strengthened (listener iteration is now safe against `ConcurrentModificationException`); no API change. Remaining `printStackTrace()` calls in production code were routed through SLF4J.

### Fixed

#### Driver: replicaset failover repaired — bounded timeouts, write retries, changestream recovery
During a primary failure (crash, frozen VM, network partition) the driver effectively never recovered: writes failed or hung indefinitely and messaging never reconnected. Root causes ranged from `readNextMessage` multiplying its timeout on consecutive socket errors (a bounded deadline hung for over an hour) to dead step-down detection in `WriteMongoCommand`, a `ChangeStreamMonitor` that died permanently on a transient "No such host" during failover, and primary discovery breaking on host-key casing differences. All of these are now fixed: timeouts are hard deadlines, step-downs are detected via mongo error codes and retried on the new primary, the changestream monitor retries instead of dying, and dead-host eviction closes borrowed connections so in-flight operations fail fast and retry. Verified with unit tests plus a manual failover suite (`FailoverReproTest`) simulating SIGTERM/kill/freeze/restart scenarios against a local replicaset.

#### SingleMongoConnectDriver: `dropCollection` self-deadlock and `connectionInUse` race (#215)
Two related defects around the single connection's in-use flag. `MorphiumWriterImpl.dropCollection` held the drop connection while polling `morphium.exists()` — which borrows its own connection. With the `SingleMongoConnectDriver` (exactly one connection) the poll starved against the caller's own claim until `maxWaitTime * 5` (minutes), whenever the dropped collection actually existed. The connection is now released before polling. Additionally, `connectionInUse` was a plain non-volatile boolean with check-then-act races between `getConnection()` and the heartbeat; it is now an `AtomicBoolean` claimed via `compareAndSet`, and the `connection` field is `volatile`. Affects all users of the `SingleMongoConnectDriver`, including PoppyDB's Raft `ElectionNetworkClient`. CI only exercises the PooledDriver, so this never surfaced on the test runner.

#### Query: `findOneAndUpdate(Map)` deleted the matched document on a read-cache hit (#214)
The read-cache branch in `findOneAndUpdate(Map)` was copy/pasted from `findOneAndDelete()` and **deleted** the cached document instead of applying the update — silent, timing-dependent data loss for entities with `@Cache(readCache = true)`. A find-and-update always has a write side-effect, so it is never served from the read cache anymore: the `FindAndModifyMongoCommand` executes unconditionally, the pre-update document state is no longer written to the cache, and a successful modification invalidates the type's read cache (`clearCacheIfNecessary`).

#### InMemoryDriver: dotted field paths in queries
`find` no longer rewrites dotted query keys, so nested paths containing upper-case segments match correctly; `distinct` resolves dotted paths into the nested document instead of doing a flat lookup.

### CI / Tests

#### Test runner: retry classification fixed — failed retries were reported as "passed on retry"
`get_test_stats` parsed a hardcoded `test.log` directory; phase retries log to `test.log.<phase>.retries_log`, so retry statistics always came back empty and **every** retried test was classified as flaky, even when the retry failed identically. `stats.sh` now honors `MORPHIUM_TESTLOG`. Flaky classifications from earlier runs are unreliable.

#### Test tags: new `manual` tag — real failover tests never run in CI
`-Pexternal` cleared the surefire tag excludes entirely, so manual-only tests (hardcoded localhost replicaset, mongod process kills) leaked into the external CI phases. New semantics: `external` = needs a real MongoDB (CI-safe, enabled by `-Pexternal`); `manual` = process-killing/hardcoded-local tests, excluded by default, by `-Pexternal` and by `runtests.sh`. All real failover tests (`FailoverReproTest`, `SingleConnectDriverFailoverTests` incl. `testHeartbeat`, pool `FailoverTests`, `FailoverTest`) are tagged `manual`; the remaining `failover` tag only marks tests to skip on PoppyDB phases.

## [6.2.5] - 2026-06-26

### Added

#### ClassGraph: `preRegisterClassesWithAnnotation()` for build-time discovered classes (#200)
Adds a pre-registration hook to `ClassGraphCache` so frameworks that know all annotated classes at build time (e.g. the quarkus-morphium extension via Jandex) can inject them and skip the runtime ClassGraph scan — essential for Quarkus native images, where a live scan finds nothing. Pre-registrations live in a separate map that always wins over the scan cache and survives `invalidate()`; `clearPreRegistrations()` drops them explicitly. Empty lists are valid pins (skip the scan, return empty). Covers the name-based `getClassesWithAnnotation()` path.

#### DNS: resolve TXT seedlist options for `mongodb+srv://` (#169)
`mongodb+srv://` URLs previously resolved the SRV host list but ignored the companion TXT record, forcing Atlas users to set `authSource`/`replicaSet` by hand. `DnsSrvResolver` now also resolves and parses the TXT record (RFC 1035 length-prefixed character-strings, `k=v&k=v` options). `Morphium.resolveAtlasUrlIfNeeded()` applies `authSource → mongoAuthDb` and `replicaSet → requiredReplicaSetName`, but only when not already configured, so explicit user configuration always wins (per the DNS Seedlist spec). TXT resolution failures yield empty options and never block a connection.

### Changed

#### Messaging/ChangeStream: configurable change stream batch size
The change stream `getMore` batch size was hardcoded to `1`, capping stream throughput at one event per network round-trip — over a high-latency link (e.g. an SSH/SOCKS tunnel) a busy stream fell behind and delivered events, including awaited messaging answers, tens of seconds late. It's now configurable via `DriverSettings.changeStreamBatchSize` (default `100`), overridable per monitor through `ChangeStreamMonitor.setBatchSize()`. Since `awaitData` returns as soon as the first event is available, the larger batch adds no latency at low traffic but lets a single round-trip drain a backlog; the original reason for `batchSize=1` no longer applies after the change stream rewrite.

### Fixed

#### InMemoryDriver: seed upserted document from equality predicates nested in `$and` (#201)
On upsert the `InMemoryDriver` seeded the new document only from top-level non-`$` filter keys. With a filter like `{$and:[{_id:"lock"},{expires_at:{$lte:now}}]}` the `_id` equality was never seeded, so the upserted document got a generated `ObjectId` and a later `delete({_id:"lock"})` never matched (lock leak in the quarkus-morphium migration runner). `collectUpsertEqualityFields()` now seeds the document the way MongoDB does: scalar and `$eq` predicates are seeded, `$and` is recursed, dotted names become nested documents, and operator predicates / `$or` / `$nor` are not seeded. Verified against MongoDB 8.0.13.

#### DNS: only use public DNS as a last-resort fallback (#170)
`DnsSrvResolver.systemDnsServers()` appended `8.8.8.8`/`1.1.1.1` unconditionally, even when system name-servers were present. In split-DNS / private-Atlas setups this could resolve SRV records against public DNS (wrong results) and caused a per-server timeout when outbound UDP/53 is firewalled. Public DNS is now only added when no system name-server is configured (e.g. a minimal container without `/etc/resolv.conf`); an existing system resolver is treated as authoritative and fails fast.

#### Aggregation: field name translation in `unset(Enum...)` and `lookup` foreignField (#198)
Follow-up to #198: two remaining field-name translation gaps. `unset(Enum...)` in `AggregatorImpl` and `InMemAggregator` passed `Enum.name()` raw to the pipeline instead of translating via `tf()`, and `AggregatorImpl.lookup(Class, Enum, Enum, ...)` did not translate the `foreignField` with the lookup type. Both `Aggregator` implementations are now covered by explicit tests.

#### InMemoryDriver: `$expr` queries with aggregation operators no longer rejected
`QueryHelper.validateQuery` now only recurses into operators whose payload is a query document (`$and`, `$or`, `$nor`, `$not`, `$elemMatch`), so aggregation expression operators inside `$expr` (e.g. `$dateFromString`) are no longer misclassified as unknown query operators. Unknown top-level and field-level operators are still rejected.

#### ObjectMapping: `BigDecimalMapper.unmarshall` tolerates `Integer`/`Long`
`unmarshall` did `new BigDecimal((double) d)` and threw `ClassCastException` when MongoDB returned an integer-literal field as int32/int64. It now goes through `Number#doubleValue()` for any `Number` type, with a passthrough for already-decoded `BigDecimal`.

## [6.2.4] - 2026-05-08

### Added

#### `MorphiumDocumentTooLargeException` for BSON size limits
Introduced a dedicated `MorphiumDocumentTooLargeException` that is thrown when a document exceeds the 16MB BSON limit. This replaces generic `MorphiumDriverException` for these cases, allowing callers to programmatically handle oversized documents.

#### Messaging: Server-side recipient/sender filtering
`SingleCollectionMessaging` now uses a server-side `$match` stage in its change stream pipeline. This significantly reduces wire traffic and client-side decoding overhead by filtering out messages not intended for the current node directly on the MongoDB server.

#### Messaging: Passive liveness watchdog and cursor recovery
Added a watchdog that monitors the health of the messaging change stream. It can detect when a cursor has fallen behind or stalled and automatically restarts it to ensure timely message delivery.

#### Aggregator: Field name translation support (#198)
The `Aggregator` pipeline now supports field name translation, ensuring that Java camelCase field names are correctly mapped to their MongoDB snake_case counterparts during aggregation.

### Fixed

#### Messaging: Robustness against Errors in main loop
The messaging main loop now catches `Throwable` instead of just `Exception`. This prevents the messaging thread from dying silently due to `Error`s (like `OutOfMemoryError`), keeping the system more resilient.

#### Field translation in `Query.distinct()` (#197)
Fixed a bug where `Query.distinct()` and `explainDistinct()` did not translate Java field names, leading to incorrect results when using camelCase names.

#### Messaging: Thread liveness check
Added a FATAL log message when the messaging main thread terminates unexpectedly, improving visibility into component failures.

## [6.2.3] - 2026-04-20

### Added

#### `defaultQueryTimeoutMS` configuration (#182)
A new `defaultQueryTimeoutMS` setting decouples the query/operation timeout from the connection pool wait time. Previously both reused `maxWaitTime`, making it impossible to wait long for a connection while still timing out individual queries quickly. Applied as fallback to both `Query` execution and aggregation commands.

#### `storeList(..., continueOnError)` for partial-failure batch stores (#190)
New overload `storeList(List<T>, String collection, boolean continueOnError)` continues processing remaining entities when individual stores fail, mirroring MongoDB's `ordered: false` insert semantics. Successful entities are persisted; failures are reported via the returned result. As part of this work, entity classification logic was refactored into a shared helper using Java records instead of `Object[]`.

#### Batched versioned-entity updates in `store(List)` (#185)
Versioned-entity updates within a `store(List)` are now batched per connection instead of executing one round-trip per entity, reducing pool overhead noticeably for large lists.

### Fixed

#### Connection swap in `StoreMongoCommand` not propagated to caller (#191)
When `StoreMongoCommand` swapped to a fresh connection (e.g. after a network error), the new connection reference was not returned to the caller. The caller continued using the stale reference, leading to inconsistent connection state. The swap is now propagated back correctly.

#### Transient `WriteConflict` (error 112) not retried (#184)
Single-document writes hitting a transient `WriteConflict` outside a transaction were surfaced to the caller instead of being retried. `WriteMongoCommand` now retries on error 112 — except inside an explicit transaction, where the caller must own the retry decision.

#### `null` collation sent in write commands (CosmosDB compatibility) (#186)
Write commands serialized an explicit `collation: null` field when no collation was set. CosmosDB rejects this with a parse error. Null collations are now omitted from the command document.

#### Insert/upsert `writeErrors` not surfaced as structured errors (#187, #188)
- `InsertMongoCommand` and `WriteMongoCommand` failures now attach a structured `writeErrors` list to the thrown `MorphiumDriverException`, matching MongoDB's response format.
- `InMemoryDriver.insert()` now produces proper `writeError` documents (with `index`, `code`, `errmsg`) for duplicate-key failures.
- `FindAndModifyMongoCommand` now throws `MorphiumDriverException` with structured `writeErrors` on failure instead of returning a partial result.
- Dead `writeErrors` checks following `InsertMongoCommand.execute()` were removed (the command now throws instead of returning errors).

#### `InMemoryDriver` insert did not honor `ordered: false` (#189)
When `ordered=false` was requested, `InMemoryDriver.insert()` still aborted at the first failure like the ordered case. It now continues inserting remaining documents and returns all `writeErrors` together, matching MongoDB semantics.

#### Missing `return` in `save(T, String, AsyncOperationCallback)` (#183)
A missing `return` after the `saveList()` call caused execution to fall through and double-process the entity.

#### PoppyDB startup checks and `status` command
Stabilized PoppyDB startup checks and added the missing `status` command implementation.

## [6.2.2] - 2026-03-31

### Fixed

#### PoppyDB: Update operations now return correct matched/modified counts
The InMemoryDriver returned `"matched"` instead of the MongoDB-standard `"n"` key in update results. This caused all update-based operations (inc, set, sequence, bulk updates) to fail with "Update failed" or "Error - not updated" when running against PoppyDB over the wire protocol.

#### PoppyDB: Find queries now respect batchSize (server-side cursor support)
`processFindDirect` previously returned all matching documents in a single `firstBatch` regardless of the requested `batchSize`, with cursor ID always 0. This broke iterators and cursors that rely on batched fetching. PoppyDB now returns only the requested batch and registers a server-side cursor for `getMore` requests.

#### PoppyDB: Insert error response includes nModified field
Duplicate-key error responses from insert operations were missing the `nModified` field, causing a `NullPointerException` in `ThrowOnError` predicates that call `Number.intValue()` on the missing map entry.

#### Expr.arrayExpr() parse roundtrip
`ArrayExpr.toQueryObject()` used `Arrays.asList(stream.toArray())` which wrapped the result array as a single element instead of unpacking it. Also fixed `Expr.parse(List)` which returned `List<Expr>` objects instead of mapped query objects, and added proper `evaluate()` overrides for both `ArrayExpr` and parsed list expressions.

#### IndexDescription.equals() false mismatches
The comparison treated `null` and `false`/`0` as different values for boolean and integer fields (e.g., `background`, `sparse`, `unique`). Since MongoDB may return explicit `false` for fields that Java leaves `null`, this caused indices to appear "missing" on every startup, triggering repeated create-index attempts that fail with "Index already exists". Also removed a stale `log.info()` call inside `equals()` that logged every single index comparison at INFO level.

#### PoppyDB: Upsert operations now correctly report document count
Upserted documents were not included in the `"n"` count of update responses. MongoDB returns `n: 1` for a successful upsert (even though `matchedCount` is 0), but PoppyDB returned `n: 0`. This broke `storeMap()` assertions and any code that checks the update result count after an upsert.

#### PoppyDB: Wire protocol corruption on concurrent change stream responses
The `CompletableFuture.whenComplete()` callback for watch/tailable cursor `getMore` responses wrote directly to the Netty channel from a background thread. When a change stream event arrived while the I/O thread was writing another response on the same connection, the bytes were interleaved, producing corrupted wire protocol messages (`Illegal opcode 0`, `wrong section ID`). Responses are now dispatched back to the Netty event loop thread, serializing all writes per connection.

#### PoppyDB: writeErrors from InMemoryDriver not forwarded
`processUpdateDirect` in the Netty command handler silently dropped `writeErrors` returned by the InMemoryDriver (e.g., duplicate key errors on upsert). These errors are now included in the wire protocol response, matching MongoDB behavior.

#### Thread leak in PooledDriver.close() and ReplicationManager reconnect
`PooledDriver.close()` did not signal `waitCounterCondition`, leaving `ConnectionWaiter` threads blocked forever. Over time this accumulated thousands of leaked threads. Fixed by calling `signalAll()` before shutdown. Additionally, `ReplicationManager.replicationLoop()` now calls `disconnectFromPrimary()` before `connectToPrimary()` to prevent accumulating stale Morphium instances on repeated reconnects.

#### Change stream events lost after collection drop and resume
Several race conditions in the InMemoryDriver's change stream implementation could cause events to be lost or duplicated after a collection drop:
- **Stale async events**: Events dispatched by virtual threads after a collection drop could sneak into the change stream history with tokens from the pre-drop era. Fixed by advancing the sequence counter by 100 on drop and filtering events whose tokens fall below the drop boundary.
- **Resume-after replay**: `replayHistory()` now uses the maximum of the resume token and the drop boundary sequence, preventing stale events from being replayed.
- **History purge**: `drop()` now purges the change stream history for the dropped collection both before and after the drop notification, ensuring no stale events survive.

#### ChangeStreamMonitor race condition on startup
`running` was set to `true` after `Thread.start()`, creating a window where the `run()` method could see `running=false` and exit immediately. Fixed by setting `running=true` before calling `Thread.start()`.

#### PoppyDB: Tailable cursor events not delivered from direct insert path
The performance-optimized direct insert path (`processInsertDirect`) did not call `notifyTailableCursorsOnInsert()`. Only the generic command path had this notification. Tailable cursors on capped collections never received new documents, causing `TailableQueryTests` to fail on all PoppyDB phases.

#### PoppyDB: Hostname 0.0.0.0 in hello response breaks client connections
When PoppyDB binds to `0.0.0.0`, the `hello` response reported `hosts: ["0.0.0.0:17017"]`. Clients tried connecting to `0.0.0.0` which is unreachable from remote hosts. PoppyDB now resolves `0.0.0.0` to the actual hostname via `InetAddress.getLocalHost()`.

#### PoppyDB: Raft election flapping under load
Three nodes on the same host with equal priority (50) caused endless split-vote elections. Combined with `onLeaderDiscovered` firing on every heartbeat (not just on changes) and non-atomic `isLeader()`/`getCurrentLeader()` reads in `getHelloResult()`, the PooledDriver saw rapid primary flapping ("Primary failover?" multiple times per second). Fixed by:
- Election timer generation guard prevents stale timer callbacks from triggering spurious elections
- `cancel(true)` instead of `cancel(false)` for all timer tasks
- `getLeaderSnapshot()` provides atomic leader state reads
- `onLeaderDiscovered` only fires on actual leader changes
- RS nodes should use different priorities (e.g. `--rs-priorities 100,75,50`)

#### Wire protocol corruption: concurrent writes on shared connection
`SingleMongoConnection.sendQuery()` was not synchronized. When the PooledDriver gave the same connection to multiple threads, their bytes interleaved on the wire, producing corrupted messages (`Illegal opcode 0` with `responseTo=0x6B6C0000` — bytes from `$clusterTime` mid-stream). Fixed by synchronizing `sendQuery`, `sendCommand`, and `sendAndWaitForReply`.

#### Network retry on closed connection reuses dead connection
When a `MorphiumDriverNetworkException` closed the connection (e.g. corrupt stream), the `NetworkCallHelper` retried on the same dead connection — guaranteed to fail again. `MongoCommand.executeAsync()` and `WriteMongoCommand.execute()` now check `isConnected()` before each retry and get a fresh connection from the pool if needed.

#### MongoCommand.getLog() StackOverflow
`MongoCommand` had a `log` field initialized via `getLog()` which recursively called itself. Fixed to use `LoggerFactory.getLogger()` directly.

#### Count command Long/Integer cast
`processCountDirect` in InMemoryDriver returned `long` but `CountMongoCommand.getCount()` cast to `Integer`, causing a `ClassCastException`. Now returns as `int`.

### Changed

- `WriteSafety` downgrade message (standalone MongoDB) reduced from WARN to DEBUG
- Index creation message (`CREATE_ON_STARTUP`) reduced from WARN to INFO; `WARN_ON_STARTUP` remains WARN as intended
- `MultiCollectionMessaging` fallback poll interval reduced from 5000ms to 1000ms for faster message delivery when change streams are unavailable
- `SingleMongoConnectDriver` reconnect sleep reduced from 1000ms to 200ms for faster failover detection

### Performance

#### ClassGraphCache: 4.7x faster Morphium startup
Introduced a JVM-wide singleton cache for ClassGraph classpath scan results. Previously, each `new Morphium()` triggered 2–4 full classpath scans (~100–500ms each), which dominated test setup time and slowed down applications that create multiple Morphium instances. The scan now happens once per JVM; all subsequent instances reuse cached results. In tests, `BasicFunctionalityTest` dropped from 67s to 14s.

- Zero-copy BSON decoder, reduced BsonEncoder allocations per document
- Shallow copy instead of deep copy for change stream events
- Direct dispatch for hot-path commands (insert, update, delete, find, count, distinct)
- PoppyDB: fixed thread pool instead of virtual threads (prevented OOM under load)
- PoppyDB: orphaned cursor cleanup on client disconnect
- PoppyDB: 3x faster than MongoDB for individual operations (insert 0.74ms vs 4.48ms, find 0.45ms vs 1.95ms, update 0.66ms vs 5.19ms in local benchmarks)

## [6.2.0]

### Breaking Changes

#### PoppyDB: Server extracted into separate module (renamed from MorphiumServer)
The server component has been extracted into its own Maven module and renamed to **PoppyDB**.

**Why?** The server pulled in dependencies (Netty, etc.) that 90% of Morphium users don't need — most projects just use the core library to talk to MongoDB. By extracting PoppyDB into a separate module, `de.caluga:morphium` stays lean. Beyond testing, PoppyDB is a fully functional MongoDB-compatible server — particularly useful as a **messaging backend**, providing a lightweight messaging solution without requiring a full MongoDB deployment. Add it as a test dependency or use it standalone:

```xml
<dependency>
    <groupId>de.caluga</groupId>
    <artifactId>poppydb</artifactId>
    <version>6.2.0</version>
    <scope>test</scope>
</dependency>
```

This also makes standalone deployment and testing of PoppyDB much simpler.

**What changed:**
- **Module**: `de.caluga:poppydb` (was part of `de.caluga:morphium`)
- **Package**: `de.caluga.poppydb` (was `de.caluga.morphium.server`)
- **CLI JAR**: `poppydb-<version>-cli.jar` (was `morphium-<version>-server-cli.jar`)
- **Main classes**: `PoppyDB` / `PoppyDBCLI` (were `MorphiumServer` / `MorphiumServerCLI`)
- Netty handlers → `de.caluga.poppydb.netty`, election → `de.caluga.poppydb.election`
- Morphium core library (`de.caluga:morphium`) is **unaffected**
- Wire protocol backward compatible: server sends both `poppyDB: true` and `morphiumServer: true` in hello response

#### Multi-module Maven structure
The project is now a multi-module build:
- `morphium-parent` — parent POM (`de.caluga:morphium-parent`)
- `morphium-core` — the core library, artifactId stays `de.caluga:morphium`
- `poppydb` — the server (`de.caluga:poppydb`)

Dependency coordinates for the core library are unchanged: `de.caluga:morphium:6.2.0`

#### `MongoField.not()` return type changed from `Query<T>` to `MongoField<T>`
The `not()` method now returns `MongoField<T>` instead of `Query<T>`, enabling fluent chaining:

```java
// now compiles and works correctly
query.f("field").not().eq("val");
```

**Migration:** Any code that captured the return value of `not()` as a `Query<T>` must be updated to `MongoField<T>`. In practice `not()` was always intended to be chained with an operator (`.eq()`, `.gt()`, etc.), so no valid use of the old return type exists.

#### MorphiumDriverException is now unchecked (extends RuntimeException)
Aligns with MongoDB Java driver (`MongoException`), JPA, jOOQ, and Spring Data conventions.

**Migration:**
- `catch (MorphiumDriverException e)` blocks continue to work — no changes needed
- `catch (RuntimeException | MorphiumDriverException e)` must be simplified to `catch (RuntimeException e)`
- Code inspecting `getCause()` for wrapped exceptions must catch `MorphiumDriverException` directly

#### Entity instantiation: `ReflectionFactory` → `Unsafe.allocateInstance()`
Replaced `sun.reflect.ReflectionFactory` (progressively hidden since JDK 17) with `sun.misc.Unsafe.allocateInstance()` for creating entity instances without no-arg constructors. This matches what Spring, Jackson, Gson, and Hibernate use. Best practice: add a no-arg constructor to `@Entity` classes.

### Added

#### `@Reference` cascade features and cycle detection
- **`cascadeDelete = true`** — Referenced entities are automatically deleted when the parent is deleted. Supports single references, collections, and maps.
- **`orphanRemoval = true`** — References removed from a collection after update are automatically deleted.
- **Cycle detection** — Circular `@Reference` chains (A→B→A) are detected during serialization and deserialization. Objects with IDs return `{_id: ...}`; objects without IDs throw `IllegalStateException`.
- New `CascadeHelper` utility with `ThreadLocal`-based cycle detection.
- Documentation: `docs/howtos/references-and-relationships.md`

#### `@AutoSequence` annotation — zero-boilerplate sequence assignment
```java
@Entity
public class ImportRecord {
    @Id private MorphiumId id;
    @AutoSequence(name = "import_number", startValue = 1000, inc = 1)
    private Long importNumber;
}
```
- Supported field types: `long`, `Long`, `int`, `Integer`, `String`
- Explicit values are never overwritten — only `null` (or `0` for primitives) triggers assignment
- **Batch optimization:** `storeList()` allocates all sequence numbers in a single round-trip via `SequenceGenerator.getNextBatch()`

#### Automatic CosmosDB backend detection
- `BackendType` enum (`MONGODB`, `COSMOSDB`, `POPPY_DB`, `UNKNOWN`) in the driver layer
- Auto-detected from `hello` handshake response (CosmosDB: `msg` field, PoppyDB: `poppyDB` field)
- `morphium.isCosmosDB()` / `driver.isPoppyDB()` for application-level checks
- Supports Azure sovereign cloud domains

#### `@CreationTime` / `@LastChange` enhancements
- **`LocalDateTime` support** as a fourth field type (alongside `long`, `Date`, `String`)
- **Field-only usage** — class-level `@CreationTime` annotation is no longer required; the field annotation alone is sufficient
- **Preset values preserved** — explicitly set `@CreationTime` values are no longer overwritten on insert

#### `resetThreadLocalOverrides()`
New method to clean up all per-thread boolean overrides (`disableAutoValuesForThread()`, `disableReadCacheForThread()`, etc.) in a single call. Prevents state leaking between requests in thread-pool and virtual-thread environments.

#### `@Version` annotation — Optimistic Locking
Full optimistic locking via `@Version` on `Long` fields. On insert, version is initialized to `1`; on update, a version-match filter is added and the version incremented atomically. `VersionMismatchException` on concurrent modification.

#### Other additions
- **MONGODB-X509** client-certificate authentication
- **`mongodb+srv://`** connection string support for MongoDB Atlas (pure-Java DNS, no JNDI)
- **Configurable `LocalDateTimeMapper`** storage format (Date vs. ISO-8601 string)
- **`SequenceGenerator.getNextBatch(int)`** for bulk sequence allocation in a single round-trip

### Changed

#### Lazy-loading proxies: spring-cglib → ByteBuddy
Replaced `org.springframework:spring-core` (cglib) with `net.bytebuddy:byte-buddy` for lazy-loading proxy generation. ByteBuddy is actively maintained, has native Java 21 support, and requires no `--add-opens` JVM flags. Proxy classes are cached per entity type via `ConcurrentHashMap` to avoid Metaspace leaks. The new `MorphiumProxyMarker` interface replaces the fragile `$$EnhancerByCGLIB$$` string check for proxy detection.

#### DNS SRV resolver logging
`DnsSrvResolver` now logs SRV resolution at INFO (start/result), DEBUG (per-server queries), WARN (failures), and TRACE (raw hex dump) for diagnosing Atlas connectivity in containers.

### Fixed

#### PoppyDB: wrong BSON limits caused write failures
`maxBsonObjectSize` was reported as 10KB (should be 16MB) and `maxMessageSizeBytes` as 100KB (should be 48MB) in PoppyDB's hello response. The MongoDB driver uses these values to validate documents — the tiny limits caused BSON assertion errors and silent write failures under normal load.

#### PoppyDB: idle timeout killed change stream connections
Default idle connection timeout was 60 seconds. Change stream connections are idle by design between `getMore` polls — the short timeout killed them mid-wait, causing "Broken pipe" cascades. Increased to 300 seconds.

#### PoppyDB: stale primary status after elections
The `primary` boolean was a snapshot from connection init and became stale after replica set elections. Write-concern handling now uses the dynamic `isCurrentPrimary()` check via `ElectionManager`.

#### PoppyDB: aggressive connection close on parse errors
The wire protocol decoder closed the entire connection on unknown opcodes or payload parse errors. Now skips the malformed message (bytes are consumed so the stream stays in sync) and only closes on irrecoverable stream corruption or I/O errors. Prevents cascade failures where one bad message kills the connection.

#### Wire protocol: EOF handling and stream corruption
`WireProtocolMessage.parseFromStream()` could enter an infinite loop when `InputStream.read()` returned -1 (EOF) during header or body reads. Now returns null gracefully. Added message size validation and diagnostic logging (size, messageId, responseTo) on illegal opcodes.

#### Thread visibility: volatile running flags
`SingleMongoConnection`, `SingleCollectionMessaging`, `BufferedMorphiumWriterImpl`, `WatchingCacheSynchronizer`, and `CacheHousekeeper` used non-volatile `running` flags read by worker threads in while-loops. Without volatile, the JIT could cache the value and the worker thread would never see the stop signal. (`MultiCollectionMessaging` already used `AtomicBoolean`, `ChangeStreamMonitor` and `PooledDriver` already used volatile.)

#### `@CreationTime` not set on primitive `long` fields
`f.get(o)` on a primitive `long` field returns `Long(0)` (not null), so the "don't overwrite manually set" check always skipped setting the creation time. Now treats zero as "not set" for numeric types.

#### `MongoField.not()` produced wrong BSON structure
`not()` wrapped `$not` around the value instead of the operator, producing `{$regex: {$not: val}}` instead of the correct `{$not: {$regex: val}}`. Fixed operator grouping and `addSimple()` for `not().eq()`.

#### `QueryHelper.matchesQuery` short-circuit on multi-field queries
The for-loop over query keys returned on the first field match without checking remaining fields, breaking AND semantics. Also fixed the same short-circuit in the Map/array-index pre-loop.

#### Auto-detect single-node replica sets
When no RS name is configured but the server's hello response contains a `setName`, the driver now auto-upgrades to RS mode. Covers Docker/Testcontainers setups where the server runs as a single-node replica set.

#### Index and capped collection checks
- `setAutoIndexAndCappedCreationOnWrite()` now also sets `CappedCheck` (previously only `IndexCheck`)
- Missing indices no longer reported for collections that don't exist yet
- WriteConcern on standalone MongoDB: queries `driver.isReplicaSet()` instead of config flag; gracefully downgrades w>1 to w:1

#### Enum serialization/deserialization round-trip in untyped containers
Enums stored in untyped containers (`Object`, `List<Object>`, `Map<String, Object>`) were serialized as `{class_name, name}` maps, but the deserialization path never routed back through enum handling — causing `ClassCastException` on read. New `deserializeEnumValue()` method handles both String and Map formats (backwards-compatible with existing data). Also fixed: enums in typed `Map<String, SomeEnum>` or `List<SomeEnum>` were not converted back to their enum type.

#### Custom TypeMappers ignored in queries
Custom `MorphiumTypeMapper` implementations were not consulted when resolving field values in `MongoFieldImpl`. Queries now call `ObjectMapperImpl.marshallIfNecessary()` during value resolution.

#### WriteBuffer WAIT strategy lock starvation
The entire `switch(strategy)` block was wrapped in `synchronized(opLog)` — the WAIT strategy slept while holding the lock, preventing the flush thread from ever draining the buffer. Also fixed: missing `break` after WAIT (fall-through to JUST_WARN caused double-add), off-by-one in buffer limit check (`> size` vs `>= size`), TOCTOU race in WAIT branch, and `WRITE_OLD`/`DEL_OLD` creating plain `ArrayList` instead of `Collections.synchronizedList()`.

#### Transaction isolation with write buffer
`commitTransaction()` called `flush()`, which drained the shared write buffer from ALL threads into the committing thread's transaction — breaking cross-thread isolation. Fix: `startTransaction()` now saves and disables the per-thread write buffer, `commitTransaction()`/`abortTransaction()` restore the previous state in `finally`. Also fixed: `PooledDriver.markTransactionCommitted()` was in the `finally` block, updating the read-routing timestamp even after a failed commit.

#### Transient transaction error 251 (`NoSuchTransaction`) handling
After MongoDB aborts a transaction, the TCP connection's server-side session retains the poisoned state. Subsequent operations on the same pooled connection receive error 251, which was thrown as non-retriable `MorphiumDriverException`. Fix: detect error 251, close the poisoned connection, throw `MorphiumDriverNetworkException` (retriable), and retry with a fresh connection. Also fixed: `WireProtocolMessage.parseFromStream()` and `SingleMongoConnection.sendQuery()`/`readNextMessage()` were wrapping `MorphiumDriverNetworkException` in `RuntimeException`/`MorphiumDriverException`, destroying the type information that `NetworkCallHelper` needs for retry decisions.

#### RS auto-detect race condition
Concurrent heartbeat threads could race on `setReplicaSet()`/`setReplicaSetName()` when auto-detecting a replica set from hello responses. Wrapped in double-checked locking with `synchronized(primaryNodeLock)`.

#### Concurrent double-write in `BufferedMorphiumWriterImpl.flush()`
`flush()` used `opLog.get()` which returned a live reference. Concurrent calls would write the same entries, causing `E11000 duplicate key` errors. Fixed via `opLog.remove()` for atomic ownership transfer.

#### Quarkus / OSGi ClassLoader compatibility
All `Class.forName()` call sites now use a centralized helper preferring the thread context ClassLoader. Fixes `ClassNotFoundException` in Quarkus dev mode, OSGi, and JBoss.

#### Other fixes
- `@Version` hardening: initialized to `1L` on insert, `$and` filter in InMemoryDriver
- BufferedWriter: immediate execution for non-buffered entities (buffer size = 0)
- BufferedWriter: `setIdIfNull` support for `UUID` and `ObjectId` ID types
- Sequence `@WriteSafety`: changed to `BASIC` for standalone MongoDB compatibility
- `BsonEncoder` `java.time` type support
- InMemoryDriver: no-op handler for X509 auth command
- Multi-collection messaging bootstrapping speedup

### Code Quality
- Resolved all source and test compilation warnings
- Replaced deprecated `MorphiumConfig` API calls with new sub-object API
- `CascadeHelper` uses `@CascadeAware` marker annotation instead of `ConcurrentHashMap` caches

### Tests
- Increased timeouts for flaky messaging, changestream, and `LastAccessTest` tests
- Comprehensive failover tests for PoppyDB replica sets
- InMemory backend detection tests

### Dependencies
| Dependency | Previous | Updated |
|---|---|---|
| io.netty:netty-all | 4.1.100.Final | 4.2.9.Final |
| org.mongodb:bson | 4.7.1 | 4.11.5 |
| org.slf4j:slf4j-api | 2.0.0 | 2.0.17 |
| ch.qos.logback:logback-core | 1.5.24 | 1.5.25 |
| org.assertj:assertj-core | 3.23.1 | 3.27.7 |
| org.springframework:spring-core | 5.3.39 | **removed** |
| net.bytebuddy:byte-buddy | — | 1.15.11 |

## [6.1.8]

### Tests
- splitting long running tests for better maintainability 
- tuning some timeouts in tests in order to be more resiliant to load related slowdowns

### Fixed
#### Connection Pool counter drift
• PooledDriver: fixes counter drift / incorrect borrowed counter decrement under topology changes (prevents apparent pool exhaustion).
• ChangeStreamMonitor: fixes connection release fallback when watch exists but has no connection (prevents lingering borrowed counter of +1).

#### Heartbeat connection leak on error
• When `getHelloResult()` or `connect()` threw an exception during heartbeat, the connection container was polled from the pool but never returned or closed — invisible leak since it was not tracked in `borrowedConnections` either. Now properly closed in `finally`.

#### ReadPreference fall-through clarification
• Explicit fall-through comments for `NEAREST` → `PRIMARY_PREFERRED` → `SECONDARY` cascade in `getReadConnection()`. No behavioral change — documents the intentional degradation path.

#### Connection Pool Exhaustion due to Hostname Case Mismatch
- **Pool exhaustion when MongoDB reports hostnames with different casing**: When MongoDB's `hello` response reported hostnames with different casing than the seed list (e.g., `SERV-MSG1.example.com` vs `serv-msg1.example.com`), connections were being closed instead of returned to the pool. The borrowed connections counter was not decremented, causing the pool to fill up to `maxConnections` with all connections appearing "borrowed" but none available.
- **Root cause**: The `hosts` map was keyed by the hostname as reported by MongoDB, but `releaseConnection()` looked up by the hostname stored in the connection object (from the seed list). Case mismatch caused lookup failures.
- **Fix**: All hostname operations now normalize to lowercase:
  - `normalizeHostKey()` converts to lowercase and ensures port suffix
  - `SingleMongoConnection.getConnectedTo()/getConnectedToHost()` return lowercase
  - `addToHostSeed()/setHostSeed()` normalize on write
  - `getWaitCounterForHost()`, `getTotalConnectionsToHost()`, `onConnectionError()` normalize inputs
  - `ConnectionWaiter` thread normalizes before all host lookups

#### ChangeStreamHistoryLost
- forget resume token as it is invalid
- restart changestream
- might cause loss of a message or two, but is stable

#### Messaging Lock TTL Bug
- **Lock expires immediately when message has no timeout**: When a message had `timingOut=false`, the TTL was 0, causing the lock to be created with `deleteAt = now`. MongoDB's TTL monitor would delete the lock almost immediately, allowing duplicate message processing. Now uses 7 days as fallback TTL for messages without timeout.

#### ChangeStreamMonitor Stability
- **ChangeStreamMonitor dies on "connection closed"**: Previously, a "connection closed" exception would cause the ChangeStreamMonitor to stop permanently with no auto-recovery. This is often a transient error (network issues, MongoDB failover). Now the monitor will retry the connection instead of giving up.
- **Improved exit logging**: ChangeStreamMonitor now logs at WARN level when it stops, explaining the reason (config null, connection closed, no such host, etc.). Previously most exit conditions were logged at DEBUG level, making it hard to diagnose why messaging stopped working.
- **Resume token support for ChangeStreamMonitor**: ChangeStreamMonitor now tracks the resume token from each event and uses it when restarting the watch after connection issues. This prevents duplicate events and ensures no events are missed during reconnection. Also handles `ChangeStreamHistoryLost` errors gracefully by discarding the stale token and starting fresh.

## [6.1.0] 

### Added

#### PoppyDB Enhancements
- **Replica set support**: PoppyDB now supports replica set configuration with automatic primary election and failover
- **Server CLI**: New standalone `poppydb-cli.jar` for running PoppyDB from command line with `--help` option
- **Replication**: Data replication between PoppyDB instances in a replica set
- **Custom election protocol**: Implemented Raft-inspired election system for PoppyDB replica sets with:
  - Configurable election priorities per node
  - Heartbeat-based leader detection
  - Automatic leader election on primary failure
  - Vote request/response protocol for consensus
- **Netty-based wire protocol handler**: New `MongoCommandHandler` using Netty for improved performance and connection handling
- **Messaging optimization**: PoppyDB-specific optimizations for messaging workloads

#### Messaging
- **Topic Registry / Network Registry**: New `NetworkRegistry` implementation for discovering messaging topics across the network
- **MessagingSettings**: New configuration class for messaging-related settings

#### InMemoryDriver
- **Tailable cursor support**: InMemoryDriver now supports tailable queries
- **Shared InMemory databases**: Multiple Morphium instances can share the same InMemory database (configurable via `DriverSettings.setShareInMemoryDatabase()`)
- **MongoDB-compatible `$text` query support**: Full text search with MongoDB-standard query syntax
  - Root-level queries: `{ $text: { $search: "search terms" } }`
  - Phrase search: `{ $text: { $search: "\"exact phrase\"" } }`
  - Term negation: `{ $text: { $search: "include -exclude" } }`
  - Case sensitivity: `{ $text: { $search: "...", $caseSensitive: true } }`
  - Automatically searches fields defined in text indexes

#### Driver
- **Host class**: New `Host` class for improved readability in connection pool management
- **Shared connection pools**: Connection pool sharing between Morphium instances

#### PoppyDB
- **SSL/TLS support**: PoppyDB can now accept SSL/TLS encrypted connections
  - `server.setSslEnabled(true)` to enable SSL
  - `server.setSslContext(sslContext)` for custom SSL configuration
  - Automatic TLS 1.2/1.3 protocol selection
- **Periodic snapshots/persistence**: PoppyDB can now dump databases to disk and restore on startup
  - `--dump-dir <path>` CLI option to enable persistence
  - `--dump-interval <seconds>` for periodic dumps during runtime
  - Automatic restore from dump files on startup
  - Final dump on graceful shutdown
  - Programmatic API: `setDumpDirectory()`, `setDumpIntervalMs()`, `dumpNow()`, `restoreFromDump()`

### Fixed
- **MultiCollectionMessaging DM polling when change streams disabled**: When `setUseChangeStream(false)` is called on `MultiCollectionMessaging`, direct messages (DMs) are now also polled instead of using change streams. Previously, DMs were always using change streams regardless of the setting, causing inconsistent behavior. Added new `pollAndProcessAllDms()` method and updated the poll trigger handler to support "dm_all" triggers
- **Graceful thread pool shutdown in Morphium**: Changed `asyncOperationsThreadPool.shutdownNow()` to graceful shutdown to prevent abrupt task termination
- **PooledDriver NPE and race conditions**: Fixed null pointer exception for `primaryNode`, race condition with `primaryNodeLock`, and connection cleanup improvements
- **MorphiumWriterImpl graceful shutdown**: Added graceful shutdown in `close()` and `onShutdown()` methods
- **InMemoryDriver change stream race condition**: Fixed race condition in change stream handling (line 633-646)
- **Flaky IteratorTest.concurrentAccessTest**: Fixed race condition where multiple threads sharing a single iterator would call `hasNext()` and `next()` non-atomically, causing incorrect element counts (e.g., 29130 instead of 25000). The test now properly synchronizes the hasNext+next critical section
- **Parallel test database isolation**: Fixed race condition in MultiDriverTestBase where database cleanup would drop ALL databases matching the prefix pattern, including databases from other parallel tests that were still running. Now each test only drops its own database, preventing "expected X but was 0" failures in parallel execution
- **PoppyDB listDatabases**: Added explicit handler for `listDatabases` command in PoppyDB. Previously this command returned null when forwarded through GenericCommand, causing NullPointerException in tests that call `morphium.listDatabases()`
- **PoppyDB stepDown for standalone servers**: Standalone PoppyDB instances (no replica set configured) now immediately become primary again after receiving a `replSetStepDown` command. Previously, stepDown would leave the server in secondary state with no way to recover, causing "no primary" errors for subsequent operations
- **InMemoryDriver database-level change streams via PoppyDB**: Fixed change stream event delivery for database-level watches registered through PoppyDB. When a client creates a database-level watch via the wire protocol, MongoDB convention sets collection to "1". The InMemoryDriver now correctly delivers events to subscribers registered under the `db.1` namespace key
- **Message sending to self**: Fixed broken message sending when sender equals recipient
- **Deadlocks**: Fixed multiple deadlock scenarios in messaging and server components
- **Robust shutdown**: Improved shutdown handling across components
- **NPE in QueryHelper.matchesQuery**: Fixed null pointer exception when comparing MorphiumId/ObjectId fields against null query values
- **Flaky test fixes**: Replaced timing-dependent `Thread.sleep()` + assertion patterns with `TestUtils.waitForConditionToBecomeTrue()` polling in messaging and changestream tests
- **Pooled driver updates**: Updates now apply proper `writeConcern` consistently and single-document updates honor sort
- **Buffered writer bulk inserts**: Fixed a race where mutating a list after `storeList/insert(list)` could flush as "0 operations" and/or cause duplicate inserts
- **Change stream lifecycle**: `ChangeStreamMonitor` no longer misses early events as easily and terminates reliably (stops blocking watches on shutdown)
- **PoppyDB dropDatabase handling**: Added "dropdatabase" to WRITE_COMMANDS set so database drops are properly forwarded to primary instead of being rejected by secondaries
- **Test database cleanup**: Fixed `MultiDriverTestBase` to clean databases for ALL morphium instances (both PooledDriver and InMemoryDriver), not just the first one. Previously only one storage backend was cleaned, causing test isolation failures
- **GenericCommand key ordering**: Changed `cmdData` from `HashMap` to `LinkedHashMap` in `GenericCommand.fromMap()` to preserve key ordering, which is critical for MongoDB wire protocol where the command name must be the first key
- **Test configuration default hosts**: Changed `TestConfig` to default to single host (localhost:27017) instead of 3-host replica set for simpler test setup. Multi-node replica sets can still be configured via `morphium.hostSeed` property
- **PoppyDB getMore for regular query cursors**: Fixed `getMore` command to forward regular query cursors to InMemoryDriver instead of only handling change stream cursors. Previously, iterators would hang infinitely when fetching additional batches because non-change-stream cursors were returning empty batches with non-zero cursor IDs
- **PoppyDB replica set replication**: Extended change stream replication to handle `drop`, `dropDatabase`, `replace`, and `rename` operations. Previously only `insert`, `update`, and `delete` were replicated, causing collection drops and document replacements to not sync to secondaries
- **PoppyDB collection metadata forwarding**: Added forwarding of `listCollections` command to primary when running as secondary. This ensures `isCapped()` checks return correct results for capped collections created on primary
- **InMemoryDriver listCollections capped status**: Fixed `listCollections` response to include `capped`, `size`, and `max` options for capped collections. Previously the options field was always empty, causing `isCapped()` to return false even for capped collections
- **PoppyDB capped collection replication**: Added initial and periodic sync of capped collection metadata from primary to secondaries. Capped collections created on primary are now properly registered on secondaries, ensuring capped behavior is enforced during replication
- **InMemory backend detection for tests**: Added `isInMemoryBackend()` method to MorphiumDriver interface and `inMemoryBackend` field to hello response from PoppyDB. Tests that need to skip unsupported features (like Collation) can now correctly detect when connected to PoppyDB with InMemory backend, not just when using InMemoryDriver directly
- **PoppyDB changestream event delivery via wire protocol**: Fixed changestream events not being delivered to clients connecting via the wire protocol. Watch cursors are now properly created with callbacks, events are queued via `LinkedBlockingQueue`, and `getMore` requests correctly return queued events to clients. This enables reliable messaging when using PoppyDB as a messaging hub
- **PoppyDB killCursors command handler**: Added missing `killCursors` command handler to PoppyDB. Without this, watch cursors were never cleaned up when clients disconnected, causing virtual threads to accumulate and eventually block new watch thread creation. The fix properly removes cursors from `watchCursors` and `tailableCursors` maps
- **InMemoryDriver watch thread cleanup**: Modified `watchInternal()` to periodically check `callback.isContinued()` after each wait timeout (max 5 seconds). This ensures watch threads properly terminate when cursors are killed, preventing resource exhaustion when many clients connect/disconnect
- **PooledDriver connection leak**: Fixed connection leak in `releaseConnection()` where connections were removed from `inUse` set but not returned to the pool when the connection's host was no longer in the valid hosts set. Connections are now properly closed instead of being leaked
- **InMemoryDriver serverMode premature shutdown**: Fixed InMemoryDriver to not clear data or shut down when `serverMode=true` and `close()` is called. PoppyDB instances now properly maintain their data when client Morphium instances disconnect
- **SingleMongoConnection watch loop termination**: Fixed watch loop to check `isContinued()` after each individual event instead of only after processing the entire batch. This ensures watches terminate immediately when the callback returns false, matching InMemoryDriver behavior
- **ChangeStreamMonitor reconnection loop on shutdown**: Fixed ChangeStreamMonitor to stop gracefully when receiving "No such host" errors instead of endlessly retrying. Also added driver connectivity check before attempting to get connections. This prevents resource exhaustion when PoppyDB instances are shut down
- **PooledDriver parallel connection creation**: Changed connection creation from sequential to parallel (up to 10 virtual threads) to handle burst scenarios where many connections are needed simultaneously. This prevents connection timeouts when many async operations are queued at once
- **PoppyDB write concern handling with partial replica sets**: Fixed write concern handling when configuring a replica set programmatically before all secondaries are started. Previously, writes with `w > 1` would block for the full `wtimeout` (10 seconds) waiting for non-existent secondaries, causing client-side timeouts. The `ReplicationCoordinator` now fails fast (100ms grace period) when no secondaries have registered, returning a proper `writeConcernError` response instead of timing out. This enables tests to store documents on a primary before starting secondary nodes
- **Replication staleness detection**: Added staleness detection mechanism to ReplicationManager that detects when a secondary's change stream watch connection has gone stale (no response for 30+ seconds). When detected, the connection is forcibly closed and a new one is established. This prevents secondaries from falling behind when connections silently break
- **SingleMongoConnection socket timeout limit**: Modified `readNextMessage()` to limit consecutive socket timeout retries to 100 (approximately 10 seconds with 100ms timeout). After reaching this limit, it returns null to allow the calling code to check `isContinued()` and handle connection issues. Previously, the method would retry indefinitely, causing watch loops to never detect broken connections
- **Connection pool issues**: Fixed multiple connection pool problems including proper connection release, leak prevention, and handling of stale connections
- **Messaging stability**: Fixed various messaging issues including connection handling, message processing, and proper cleanup on shutdown
- **Server status on startup**: Fixed PoppyDB status reporting during initial startup phase
- **NPE fixes**: Fixed null pointer exceptions in various components during edge cases
- **Election priorities**: Fixed election priority handling to ensure highest-priority node becomes primary
- **Read preference on secondary**: Fixed read preference checks when operating on secondary nodes
- **Flaky CollationTest timing**: Added wait conditions for collation queries to handle replica set replication delay. Previously, tests would fail intermittently because collation queries were executed before data was fully replicated
- **Flaky ExclusiveMessageBasicTests timing**: Increased timing tolerance from 30s to 35s to account for timing variance in message processing
- **Flaky LastAccessTest assertions**: Added better error messages for debugging timing-related assertion failures
- **CacheTests write buffer timeout**: Increased write buffer flush timeout from 3s to 10s to handle PoppyDB latency

### Added (Tests)
- **Failover tests for PoppyDB replica sets**: Added comprehensive failover tests (`FailoverTest.java`) that verify:
  - Primary election based on configured priorities
  - Automatic failover when primary is terminated
  - Write operations succeed after failover
  - Rejoining nodes integrate correctly into the cluster
  - Tests cover both `PooledDriver` and `SingleMongoConnectDriver`

### Changed (Test Infrastructure)
- **Unified multi-driver test base**: Migrated 72 test classes from `MorphiumTestBase` to `MultiDriverTestBase`
  - Converted 356+ test methods from `@Test` to `@ParameterizedTest` with `@MethodSource`
  - Each test now declares driver compatibility via `@MethodSource`:
    - `getMorphiumInstancesNoSingle()` - pooled + inmem (default for most tests)
    - `getMorphiumInstances()` - all drivers including single connection
    - `getMorphiumInstancesPooledOnly()` - pooled driver only
    - `getMorphiumInstancesInMemOnly()` - inmem driver only
  - Tests receive `Morphium morphium` as parameter instead of using inherited field

- **Driver selection via runtests.sh**: Tests can now run against different backends:
  ```bash
  # InMemory only (fast, default without --external)
  ./runtests.sh --driver inmem

  # All drivers against external MongoDB
  ./runtests.sh --uri mongodb://host1,host2/db --driver all

  # Against PoppyDB (run separately from MongoDB tests)
  ./runtests.sh --poppydb --driver pooled
  ```

- **Multi-backend testing workflow**: To test against all backends:
  1. `./runtests.sh --driver inmem` - InMemory driver (fast, no dependencies)
  2. `./runtests.sh --uri mongodb://... --driver all` - Real MongoDB with all drivers
  3. `./runtests.sh --poppydb --driver pooled` - PoppyDB

- **External test tagging**: Added `@Tag("external")` to driver tests that require a real MongoDB connection (PooledDriverTest, PooledDriverConnectionsTests, SharedConnectionPoolTest). Fixed pom.xml to use correct `<excludedGroups>` parameter instead of invalid `<excludeTags>` for Maven Surefire plugin JUnit 5 tag filtering

- **Test script improvements**: Major refactoring of `runtests.sh` for:
  - Modular script architecture with separate utility scripts in `scripts/` directory
  - Better temporary file management and cleanup
  - Improved parallel test execution and slot management
  - Enhanced failure reporting and log management
  - Support for different test backends via `--driver`, `--uri`, and `--poppydb` options
  - Memory settings optimization for test execution

### Changed
- **Modernized concurrent collections**: Replaced legacy `Vector` with `CopyOnWriteArrayList` and `Hashtable` with `ConcurrentHashMap` for better performance
- **Optimized string operations**: Consolidated multiple `replaceAll()` calls into single regex patterns, replaced `replaceAll()` with `replace()` for literal string replacements
- **ChangeStream implementation**: Improved change stream handling and event delivery reliability

### Dependencies
- **logback-core**: Bumped from 1.5.13 to 1.5.19

### Performance

#### InMemoryDriver Optimizations
- **Removed global synchronization on `sendCommand()`**: Operations on different collections can now execute in parallel. Previously all commands were serialized through a single synchronized method, causing unnecessary contention.

- **Optimized `find()` deep copy behavior**: Documents are now only copied after query matching succeeds, and projection-aware copying avoids redundant work:
  - Non-matching documents: No copy (previously copied before match check)
  - Include projections: Only projected fields are copied (previously full document copied twice)
  - Exclude projections: Single copy (previously double copy)

- **Improved index lookups for equality queries**: Simple equality queries (e.g., `{field: value}`) now use fast `Objects.equals()` instead of full `matchesQuery()` evaluation. Operator queries (`$gt`, `$lt`, etc.) skip the index path entirely to avoid ineffective bucket scanning.

- **Rewrote TTL expiration checking**:
  - Collections without TTL indexes have zero overhead (previously all collections scanned every 10 seconds)
  - TTL index info is cached when indexes are created
  - No snapshot copy during expiration check - iterates directly on CopyOnWriteArrayList
  - Auto-cleanup of tracking when collections are dropped

- **`$in` operator optimization**: Changed from O(n*m) to O(n+m) using HashSet lookups

- **Aggregator reuse**: Aggregators are now reused to reduce object allocation

- **Subdocument projection support**: Improved projection handling for nested documents

- **Stats performance**: Improved performance for driver statistics collection

#### PoppyDB Optimizations
- **Buffered I/O**: Added 64KB buffered streams for socket read/write operations
- **ZLIB decompression buffer**: Increased from 100 bytes to 8KB with pre-sized output buffer
- **Reduced redundant serialization**: Avoid calling `bytes()` multiple times in logging paths

---

## [6.0.3] - 2025-11-28

### Fixed
- **NPE in MultiCollectionMessaging**: Fixed null pointer exception in `getLockCollectionName()` when building lock collection names

---

## [6.0.2] - 2025-10-16

### Fixed
- **NPE in Query.set() methods**: Changed from `Map.of()` to `Doc.of()` to allow null values in set operations
- **NPE in Msg.preStore()**: Initialize `processedBy` list if null before validation

### Changed
- **Default queue name handling**: Setting queue name to "msg" now resets to default (null) for backward compatibility
- **Build configuration**: Added `runOrder=filesystem` to surefire plugin for consistent test execution

---

## [6.0.1] - TBD

> 📖 **Detailed release notes**: [docs/releases/CHANGELOG-6.0.1.md](docs/releases/CHANGELOG-6.0.1.md)
> 📝 **Quick summary**: [docs/releases/RELEASE-NOTES-6.0.1.md](docs/releases/RELEASE-NOTES-6.0.1.md)

### Breaking Changes
- **Null Handling Behavior Change**: Default behavior now matches standard ORM conventions
  - **Previous behavior**: Null values were NOT stored in the database by default (fields omitted)
  - **New behavior**: Null values ARE stored as explicit nulls in the database by default
  - Fields WITHOUT annotation: Accept and store null values (standard ORM behavior)
  - Fields WITH `@IgnoreNullFromDB`: Reject nulls, field omitted when null
  - **Migration impact**: Existing code that relies on null values being omitted by default may need to add `@IgnoreNullFromDB` to those fields

- **@UseIfNull Deprecated**: Replaced with `@IgnoreNullFromDB` for clearer semantics
  - Old annotation had inverted logic that was confusing
  - `@UseIfNull` is now deprecated but still functional
  - Migration: Replace `@UseIfNull` with `@IgnoreNullFromDB` and remove the annotation (behavior is inverted)

### Added
- **New `@IgnoreNullFromDB` annotation**: Protects fields from null contamination
  - Prevents null values from being stored during serialization (field omitted)
  - Rejects null values during deserialization (preserves default value)
  - Distinguishes between "field missing from DB" vs "field present with null value"
  - Special handling for `@Id` fields: NEVER stored when null (MongoDB auto-generates)
  - Comprehensive documentation with behavior matrix and use cases
- Comprehensive test suites for null handling behavior
- Enhanced documentation for null handling with detailed examples

### Changed
- **Default null handling now matches standard ORMs**:
  - Serialization: Null values stored as explicit null in database
  - Deserialization: Null values from database accepted and set to null
  - This aligns with Hibernate, JPA, and other standard ORMs
- **@Id field handling**: Fields annotated with `@Id` are NEVER stored when null
  - Ensures MongoDB can auto-generate unique `_id` values
  - Prevents E11000 duplicate key errors from null `_id` values
- `runtests.sh`: Added local PoppyDB cluster convenience mode (`--poppydb-local`) with optional auto-start (`--start-poppydb-local`)
  - Auto-start logs now go to `.poppydb-local/logs/`
  - Auto-start is idempotent and keeps a locally started cluster running by default

### Fixed
- Socket timeout handling in `SingleMongoConnection` - automatic retry on timeout exceptions
- Better timeout detection in watch operations
- Multi-collection messaging error handling and lock release
- Connection management in message rejection handler
- PoppyDB: fix replica set startup to avoid ending up with no primary
- PoppyDB: support `aggregate` command over the wire (enables aggregation stage tests against PoppyDB)
- **Bulk operations now return proper operation counts**: `runBulk()` now returns statistics including `num_inserted`, `num_matched`, `num_modified`, `num_deleted`, `num_upserts`, and `upsertedIds`

### Performance
- Added collection name caching to reduce reflection overhead

### Known Issues

#### Messaging with PoppyDB Replicaset
- **ExclusiveMessageTests#exclusivityTest**: This test is flaky when running with multiple Morphium instances connecting to a PoppyDB replicaset. The test sometimes passes and sometimes times out due to slower message processing compared to real MongoDB. Change stream events ARE being delivered correctly, but processing throughput with PoppyDB is lower than with real MongoDB, causing occasional timeouts with the default test timeout.
  - Workaround: Increase test timeout or use InMemoryDriver directly for messaging tests, or use a real MongoDB replicaset
  - Status: Performance issue, not a correctness issue

#### Test Suite Notes
- **ShardingTests**: These tests require a sharded MongoDB cluster and will fail on standalone or replica set deployments
- **SharedConnectionPoolTest**: Infrastructure test that requires specific connection pool setup
- **TopicRegistryTest**: Network registry discovery tests may fail due to timing issues in some environments

#### Test Results Summary (v6.1.0)
| Backend | Tests Run | Passed | Errors | Skipped |
|---------|-----------|--------|--------|---------|
| InMemory Driver | 1046 | 929 | 0 | 105 |
| MongoDB (Replicaset) | 1046 | 933 | 0 | 105 |
| PoppyDB (Replicaset) | 1024 | 1024 | 0 | 92 |

## [6.0.0] - 2024-XX-XX

### Major Release
- Java 21+ requirement
- Significant architectural improvements
- Enhanced driver support
- **SSL/TLS support**: Added SSL/TLS support for secure connections to MongoDB
  - `driver.setUseSSL(true)` to enable SSL connections
  - `driver.setSslContext(sslContext)` for custom SSL configuration
  - `driver.setSslInvalidHostNameAllowed(true)` to disable hostname verification
  - New `SslHelper` utility class for creating SSLContext from keystores
- Improved documentation

---

For detailed release notes, see individual release documentation in [docs/releases/](docs/releases/).
