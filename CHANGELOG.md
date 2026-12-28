# Changelog

All notable changes to Morphium will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

#### zstd wire compression (GitHub #503)
`CompressionType.ZSTD` and `--compressor zstd` work (the latter failed on every reply before). The library `com.github.luben:zstd-jni` is an optional dependency of
morphium and a dependency of PoppyDB.

#### One retry mechanism: failures are classified by phase, a lost write reply is an unknown state (#293)
The driver had two hand-grown retry mechanisms: `NetworkCallHelper` (sleeping a fixed second, retrying every `MorphiumDriverNetworkException`, used by every read and admin call) and the loop in `WriteMongoCommand` (which re-sent a write whose reply was lost, so an `inc` could count twice). One `ErrorClassifier` maps every failure to a category by the phase the connection saw it in (`FailurePhase`, tagged by `SingleMongoConnection`: CONNECT, SENDING, AWAITING_REPLY, POST_REPLY): a rejection before the command ran (step-down codes, 112, 215, heap-watermark 146, 251 outside a transaction) is `REJECTED_TRANSIENT`; a failure while connecting or sending is `NETWORK_SEND_FAILED`; a failure while awaiting the reply is `REPLY_LOST`; 251/112 inside a transaction and the `TransientTransactionError` label are `TRANSIENT_TXN`; everything else is `FATAL`. The network codes 6, 7, 89, 9001 and 262 are classified by phase, never by code alone; at `POST_REPLY` (the server answered with such a code) they are `FATAL`. `RetryExecutor` with `RetryPolicy` (exponential backoff with jitter) replaces `NetworkCallHelper` at all read and admin call sites; the write loop keeps its reply-semantics retries (146, 215, 112, step-down) and takes its budget and the `retryWrites` gate from `RetryPolicy.forWrites`, so `retryWrites=false` really means one attempt. `retryReads`/`retryWrites` now work and default to `true`. A write whose reply is lost raises `MorphiumWriteStateUnknownException` instead of being blindly re-sent (decision 5; phase 2 makes the retry safe with `(lsid, txnNumber)`); a send failure or a connection failure still retries, and a 251 outside a transaction retries on a fresh connection for reads too (inside a transaction it goes to the transaction layer). The single-connection wrapper no longer retries a reply read on the same dead connection, which had turned a lost reply into "Connection closed". Tests: `ErrorClassifierTest`, `RetryExecutorTest`, `WriteCommandStepDownRetryTest`, `ReadCommandStepDownRetryTest`, `InsertRetryDuplicateKeyTest`, `PooledDriverDroppedConnectionTest`, `SingleMongoConnectDriverLostReplyTest`.

#### Test: the value parity matrix (MOR-121)
`ValueParityMatrixTest` crosses 31 value cases with six ways of writing and eight ways of comparing, on the InMemoryDriver and on MongoDB, with `useBsonDateForJavaTime` off and on (372 cells per driver), and pins the answer of every cell in `morphium-core/src/test/resources/value-parity/`. A wrong cell (a value that is written and not found, or not read back as written) must be explained by a line in `known-gaps.tsv` that names a ledger task, and a line that explains nothing fails: the matrix lists today's gaps (MOR-122 to MOR-127: BigDecimal, enum ordinal and `toString()`, `java.sql.Timestamp`, custom-mapped values in lists and maps, `@Embedded`/`BigInteger`/`Calendar`, the InMemoryDriver keeping live Java objects) instead of blessing them. It finds the order dependent defect that the tests of MOR-120 did not (a raw aggregate switched the setting off). Test code only; how to run and update it: `DEVELOPMENT_README.md`.

#### The showcase application is an optional module: `quarkus-morphium-showcase` (MOR-113)
The Quarkus + Qute demo of all Morphium features, until now the separate repository `Bardioc1977/quarkus-morphium-showcase`, is a module of this repository, with its history. It is behind the Maven profile `showcase` and not part of the default build: `mvn -Pshowcase -pl quarkus-morphium/deployment,quarkus-morphium-showcase -am install -DskipTests`, run with `quarkus:dev`, or as an image (`docker build -f quarkus-morphium-showcase/Dockerfile .` from the repository root). It uses the Morphium and Quarkus versions of `morphium-parent`, so it is built against what is in the checkout and not against a release. Its 92 tests pass against 7.0.0-SNAPSHOT. The docs hub shows `docs/` of the repository (copied at build time, no second copy; relative links and admonitions are rendered), including the new page `docs/howtos/migration-v6-to-v7.md`; the README and the pages say what holds for 7.0 and there is a page "Atomic Updates" (update builder, `LeaseManager`, derived `updateBy...` methods, a rejected write) (MOR-115). Not done yet (MOR-114): a CI job for the profile, the old repository.

#### Mapper: `@Embedded` records and `SingleValueMapper` for value objects (MOR-035)
A `record` annotated with `@Embedded` is an embedded value in a field, a list or a map: written through its components, read back through the canonical constructor (the mapper collects the component values, because the final fields of a record cannot be set; a missing component is `null`, a primitive is zero), and set, pushed and queried like any other embedded document. The deserialization of every other class is unchanged. `SingleValueMapper.of(Email.class)` is a custom mapper for a record with one component that stores the scalar instead of `{value: ...}`, in the field, in queries and in updates. Not covered: records as entities (no identity to write the generated `_id` back to, GitHub #116 stays open for it) and lists of single-value objects (GitHub #334). Tests: `RecordMappingTest` (InMemoryDriver and MongoDB 8).

#### `KeyRename`: rename the keys inside embedded documents that are already stored (MOR-016)
`KeyRename.in(morphium, Owner.class).at("children").snakeToCamel().apply()` renames the keys of an embedded document, or of every document of an embedded list, in the stored collection (also in the levels below; `rename(from, to)` names single keys; `_id` and `class_name` are kept) and returns the number of changed documents. It is the migration that goes with a change of the names an `@Embedded` class stores. A rename that would overwrite a key throws before anything is written. The howto `docs/howtos/embedded-key-migration.md` shows it as a `@MorphiumChangeUnit`. Tests: `KeyRenameTest` (InMemoryDriver and MongoDB 8).

#### Quarkus: `MorphiumMessaging` as a CDI bean and `@MorphiumMessageListener` (MOR-033)
`@Inject MorphiumMessaging messaging;` is the message queue of the default `Morphium` instance: created on first use, configured by the optional `quarkus.morphium.messaging.*` (`queue-name`, `window-size`, `poll-pause`, `multithreaded`, `use-change-stream`, `sender-id`, `auto-answer`; unset means Morphium's default), started, and terminated when the application stops. A CDI bean that implements `MessageListener` and carries `@MorphiumMessageListener(topic = "orders")` is registered as the listener of its topic(s) when the messaging is created, keeps its scope and is not removed as unused; such a bean makes the extension create the messaging at startup, so nobody has to inject it for the messages to be processed. Named instances (MOR-032) have no messaging bean: create it from the injected instance. Tests: `AbstractMorphiumMessagingCdiTest` with `MorphiumMessagingCdiInMemTest` and `MorphiumMessagingCdiRealMongoTest`.

#### Quarkus: named Morphium instances, `quarkus.morphium.named."name".*` and `@MorphiumInstance("name")` (MOR-032)
A second database no longer needs a second application. `quarkus.morphium.named."analytics".database=...` (with the same settings as the default instance: hosts, credentials, driver, pool, cache, ssl, index check, ...) is injected with `@Inject @MorphiumInstance("analytics") Morphium analytics;`; a plain `@Inject Morphium` stays the default instance. The names are read from the configuration keys at build time (one synthetic bean per name), an instance is created on first use by the same code as the default one and closed on shutdown. Migrations, Dev Services, the Micrometer metrics, the Dev UI card and `@MorphiumTransactional` stay with the default instance; the new readiness check "Morphium named instances readiness check" covers every named one. The settings of an instance are now the interface `MorphiumConnectionConfig`, which `MorphiumRuntimeConfig` extends: the properties and their keys are unchanged. Tests: `MorphiumNamedInstancesTest` (two instances with different databases, programmatic lookup, readiness), `NamedInstanceNamesTest`.

#### Jakarta Data: derived update methods `updateBy...` (MOR-022, Morphium extension)
`long updateByStatus(String status, int priority, Instant seenAt)` updates the documents with the status and sets `priority` and `seenAt`: the conditions of the name take the first parameters (the part after `updateBy` is parsed like a `deleteBy`), every parameter after them is a value to set and its name (the parameter name with `-parameters`, or `@Param`) is the field it sets. The method becomes one `@AtomicUpdate` (`DerivedUpdate` builds its spec), so field names are translated, values marshalled, `@Version` incremented and `@LastChange` set. `void`, `boolean`, `int` and `long` update every match and give the count; the entity or an `Optional` of it changes one document and returns it after the update. Equality, comparisons, `Between`, `In`, `NotIn`, `Like`, `Null`, `NotNull`, `True`, `False` with `And`/`Or` are supported; a method without a value to set, a value parameter without a name, an unknown field, `OrderBy` and conditions that a JDQL `WHERE` cannot say fail the Quarkus build or the creation of the Spring repository. The plain `update` stays the lifecycle method. Tests: `DerivedUpdateTest` (InMemoryDriver and MongoDB 8), `MorphiumRepositoryProxyTest` (Spring), `AbstractMorphiumAtomicUpdateTest` (Quarkus, InMemoryDriver and MongoDB 8).

#### Update builder: every operator takes an enum constant, a metamodel attribute name resolves like a String (MOR-012)
The builder had enum overloads for most operators; `rename(Enum, Enum)`, `pushEach(Enum, Collection[, PushOptions])` and `addToSetEach(Enum, Collection)` were missing and are added. All spellings of a field, a String, an enum constant (Lombok's `@FieldNameConstants(asEnum = true)`), the String constants of its class form and the `name()` of a Jakarta Data static metamodel attribute, resolve to the same stored name (`@Property`, camel case translation); documented in `docs/api-reference.md`. No overload for a metamodel type: `name()` is the Java name of the field, and the core stays free of `jakarta.data`. `rename` has no mixed `(Enum, String)` overloads: they would make `rename(null, "x")` ambiguous. Tests: `FieldReferenceTest` (InMemoryDriver and MongoDB 8), `MetamodelAttributeFieldReferenceTest` (with the attribute records of Jakarta Data 1.0).

#### `LeaseManager`: a key other than the `@Id`, a fencing token, a generated `_id` and `renew` (MOR-099, incubating)
`LeaseManager.builder(morphium, JobLease.class)` with `keyField`, `ownerField`, `expiresAtField`, `acquiredAtField`, `fencingField`, `idGenerator` and `assumeUniqueKey()`; `LeaseManager.of(...)` is unchanged. A key field other than the `@Id` needs a declared unique index (`build()` refuses it otherwise): the unique index is what makes the second contender lose. Every grant (a new lease, a takeover, the holder acquiring again) counts the fencing token up, `LeaseResult.getFencingToken()` returns it. `renew(key, owner, token, ttl)` only moves the deadline, keeps the token and the acquisition time, filters on the token and returns the new status `LeaseResult.Status.LOST` if the lease was taken over; `release` keeps the counter. A lease is now expired at its deadline (`expiresAt <= now`, it was `<`). New page: [Conditional single-document writes](docs/howtos/conditional-writes.md), the pattern behind leases, job claims, idempotency keys and optimistic locks.

#### Enums can be stored by their ordinal: `@Enumerated` and `objectMappingSettings().setEnumType(...)` (MOR-093)
An enum is stored by the name of its constant, as before. `@Enumerated(EnumType.ORDINAL)` on a field (also for the enums in a `List`, `Set` or `Map` value) stores the ordinal, and the setting
`objectMappingSettings().setEnumType(EnumType.ORDINAL)` (`morphium.enum-type` in Spring, `quarkus.morphium.enum-type` in Quarkus) does it for every field without the annotation; the annotation wins.
As an ordinal an enum sorts and compares in the order of its constants. Queries (`eq`, `in`, `gt`, ...), updates (`modify()`, `set()`, `push()`, the bulk and buffered writers, the partial store), JDQL and the
derived queries write the form that the field stores. Reading accepts both forms whatever is configured; an ordinal that is no constant fails with a message that names the field. Existing documents are not
rewritten: switch the setting together with a migration of the data. With `morphium.enum-type=ORDINAL` the Jakarta Data TCK passes all 73 tests.

#### Jakarta Data: `IgnoreCase` in front of an operator (MOR-092)
`findByCodeIgnoreCaseBetween`, `findByStatusIgnoreCaseNotIn`, `findByNameIgnoreCaseContains`, `...IgnoreCaseGreaterThan` compare without case, for their own condition only. `IgnoreCase` was only read as the last word of a condition
("equals ignoring case"); in front of an operator the field name was wrong and the query matched nothing.

#### Jakarta Data: repositories without a primary entity, lifecycle methods under any name (MOR-077)
A `@Repository` interface can extend nothing. Its `@Insert`, `@Save`, `@Update` and entity-taking `@Delete` methods have any name (the Spring module only knew `insert`, `save` and the like) and take one entity, a
collection, or an array or varargs; they return nothing, the entity, a list or an array, or a `boolean`, `int` or `long`. The primary entity is the entity of the lifecycle methods; a repository with several
entities works per method: a JDQL statement on the entity it names (`DELETE FROM Box`), a lifecycle method on the entity it takes, a query or find method on the entity it returns
(`AbstractMorphiumRepository.forEntity`). The Spring registrar picks up such repositories and `BasicRepository` ones, which it skipped. Also: `UPDATE ... SET f = f / n` (the multiplication by the inverse),
`boolean` as the result of a `DELETE` or `UPDATE` statement, and numeric literals with the suffix of Java and an exponent (`0.0d`, `7L`, `1e3`) in `@Query`.

#### Jakarta Data: a repository method may return an array of the entity (MOR-080)
`Product[] findByStatus(String status)`, `@Find` and `@Query` methods can return an array of the entity. The Quarkus build and the Spring proxy treat an array like a `List` and convert the
result with `ResultShapes.toArray`. Before, the method got a single entity or failed with a `ClassCastException`.

#### Jakarta Data: `findFirstBy...` and `findFirst3By...` (MOR-079)
A derived query can ask for the first result or the first n: `findFirstByStatusOrderByAmountDesc` returns the first match in the order of the name, `findFirst3By...` at most three.
For a single entity or an `Optional` more matches are no error, the first one is returned. `First` belongs to `find` only; `countFirstBy` and `findFirst0By` are refused.

#### Jakarta Data: `@AtomicUpdate`, one atomic update or find-and-modify with structured assignments (MOR-021, Morphium extension)
A repository method can be one atomic conditional update or upsert, without the driver API: `@AtomicUpdate(where = "...", set = ..., setOnInsert = ..., inc = ...,
upsert = true)` with `@Assign(field, param | value)`. The return type chooses the form: `void`/`boolean`/`int`/`long` is an `update` command and returns the number of
documents matched or inserted, the entity or an `Optional` of it is a `findAndModify` that returns the document (`returns = AFTER | BEFORE`, `@OrderBy` picks one). A lost
conditional upsert (a lease held by somebody else) is 0 / `false` / empty, not an exception. Values go through the update builder. Wrong fields, parameters, conditions and
return types fail the build in Quarkus and the creation of the repository in Spring. This is not portable Jakarta Data; it is documented as such in `docs/jakarta-data.md`.

The conditions of `DELETE` and `UPDATE` statements in `@Query` get a check that `JdqlParser` does not make: an operand must be a parameter or a literal. `WHERE id == :id`
is refused instead of becoming the condition `id = "= :id"`, which matches nothing without a word.

#### Jakarta Data: `@Query("UPDATE Entity SET ... [WHERE ...]")` as one update command (MOR-018)
A JDQL `UPDATE` statement works in `@Query` methods of the Quarkus and the Spring Boot module. It is one `update` command, built with the update builder, and the
result (`void`, `int`, `long`) is the number of matched documents. The SET items that map to a classic operator are supported: `f = value` (`$set`), `f = NULL`
(`$unset`), `f = f + n` / `f = f - n` (`$inc`) and `f = f * n` (`$mul`), with named or ordinal parameters or literals. Division, another field on the right side,
`||` and functions would need an aggregation pipeline update and fail the build (Quarkus) or the creation of the proxy (Spring), naming the item.

#### Jakarta Data: `@Query("DELETE FROM Entity [WHERE ...]")` (MOR-017)
A JDQL `DELETE` statement works in `@Query` methods of the Quarkus and the Spring Boot module. It runs as one server-side delete and returns the number of
deleted documents as `void`, `int` or `long`; the `WHERE` clause is the one of a query, with named or ordinal parameters. Another return type, a
`Sort`, `Order`, `PageRequest` or `Limit` parameter, `ORDER BY`, `GROUP BY`, `HAVING` and another entity name are refused. No entity lifecycle callbacks run
(there is no instance), the storage listeners get `preRemove(Query)` and `postRemove(Query)`. `UPDATE` is still not supported (MOR-018).

#### Jakarta Data: ordinal parameters (`?1`) in `@Query` (MOR-024)
A JDQL `@Query` can use ordinal parameters instead of named ones, as the specification allows. `?n` is the *n*-th method parameter that is not a
`Sort`, `Order`, `PageRequest` or `Limit`. `JdqlMethodBridge` rewrites the query to named parameters, so the Quarkus and the Spring Boot module both
get it. Mixing the two styles in one query, or an ordinal without a parameter, is rejected: at build time in Quarkus, on the first call in Spring.
Before, the Quarkus build refused every `@Query` with `?1`.

#### `Query.modify()`: a mapper-aware builder for one atomic update (MOR-006, incubating)
`query.modify().set("ownerName", me).set("expiresAt", at).inc("hits", 1).setOnInsert(...).unset(...).upsert().findOneAndUpdate(ReturnDocument.AFTER)` replaces the hand-built
`FindAndModifyMongoCommand` with raw `Map` updates for leases, counters and create-if-absent. New public types in `de.caluga.morphium.query`: `UpdateBuilder`, `ReturnDocument`.
**Nothing is written until the terminal `findOneAndUpdate(ReturnDocument)` is called.** Field names (Java names, stored names, dotted paths through single embedded fields) are always translated
to the stored names, independent of `translateUpdateFieldNames`; values are marshalled at the call (embedded objects and entities with `class_name`, enums by name, java.time by its mapper, collections copied);
an entity for a `@Reference` field and a write to an `@Encrypted` field are rejected at the call. The same field twice is merged if the values are equal and rejected otherwise, a path and its child
or one path in two operators are rejected (MongoDB answers such a document with error 40), `inc` of a field twice is rejected. An `@Version` field is incremented (an insert starts at 1; a `setOnInsert`-only update
sets it to 1 on insert and leaves an existing document alone) unless the update touches it, so a `store()` of an entity loaded before a builder write is rejected with a `VersionMismatchException`
and a `store()` after a builder upsert does not hit a duplicate key; `Query.disableAutoValues()` turns that off; an `@Version(fieldName=...)` works since MOR-044.
An empty builder (it would replace the document), `setOnInsert` without `upsert()`, skip, a limit above 1, a hint, a projection and entities with `@WriteBuffer` are rejected.
`@LastChange` is set by every update that modifies a document (and by an insert), `@CreationTime` only when the update inserts (`$setOnInsert`), with the types `store()` writes (long/Long milliseconds, `Date`, `LocalDateTime`, `String` with the `dateFormat` of the annotation) and `Instant`; a setOnInsert-only update sets the last change on insert and leaves an existing document alone, a field that the update touches itself is not overwritten, `Query.disableAutoValues()` and the thread switch turn it off, and any other field type is rejected (`store()` would write null). The storage-listener update events are fired (MOR-072); an upsert that inserts returns `null` for `ReturnDocument.BEFORE`.
`MorphiumDriverException.isDuplicateKey()` tells a lost conditional upsert (a held lease) from other errors on both drivers.
`updateOne()` and `updateMany()` run the same update as one `update` command and return an `UpdateResult` (final class: `getMatchedCount()` - an inserted document is not counted -, `getModifiedCount()`, `getUpsertedId()` converted to the type of the entity's `@Id`, `wasUpserted()`, `isAcknowledged()`); a sort, any limit on `updateMany` and a limit above 1 on `updateOne` are rejected. The update command reports errors in its reply instead of throwing, and a real MongoDB and the InMemoryDriver differ in how: the builder turns a `writeErrors` entry into a `MorphiumDriverException` with the code of the first error (so `isDuplicateKey()` works on every driver; the message names the counts of the reply, documents before the error stay updated) and a `writeConcernError` into an exception whose message says that the write was applied.
`tryFindOneAndUpdate(ReturnDocument)` is the typed form of `findOneAndUpdate`: it returns an `UpdateOutcome` (final class) whose `getKind()` is `INSERTED` (with `getUpsertedId()`; the document is `null` for `BEFORE`), `UPDATED`, `NOT_MATCHED` or `DUPLICATE_KEY` - the lost conditional upsert, "held by somebody else" -, so a caller no longer has to tell a `null` for an insert from a `null` for no match, nor classify an exception by its code. Only the duplicate key of an upsert becomes a value, every other failure is still thrown. `FindAndModifyMongoCommand.executeReply()` returns the whole reply including the `lastErrorObject` (`execute()` still returns only the value) and the InMemoryDriver now reports `lastErrorObject.updatedExisting` / `upserted` like mongod.
`LeaseManager<T>` is the lease recipe as a small typed primitive on top of it: `LeaseManager.of(morphium, Lease.class, "ownerName", "expiresAt")`, `tryAcquire(leaseId, owner, ttl[, now])` takes a free or expired lease and renews one the owner holds in one conditional upsert and returns a `LeaseResult` (`ACQUIRED` with the lease document - the `@Version` is a fencing token -, or `HELD`), `release(leaseId, owner)` expires the lease of the owner at once. The lease id is the `@Id`; the deadline is compared with the caller's clock.
`FindAndModifyOptions` is the options object of an atomic find-and-modify: `upsert`, `returnDocument` (required, no default), `sort`, `projection` (Java names are translated), `hint` (index name or key document), `collation`, `arrayFilters` and `maxTime`. `Query.findOneAndUpdate(Map, FindAndModifyOptions)` takes it on the raw map path (the `(Map, boolean, boolean)` overload delegates and is unchanged), `UpdateBuilder.findOneAndUpdate(FindAndModifyOptions)` and `tryFindOneAndUpdate(FindAndModifyOptions)` on the builder, where `upsert` is the OR of `upsert()` and the option. An unset option leaves what the query carries (sort, collation, array filters); the projection and the hint of the query itself stay ignored (rejected by the builder). `FindAndModifyMongoCommand` has a `maxTimeMS`; the InMemoryDriver applies the projection to the returned document and ignores the hint and `maxTimeMS`. An upsert that inserts returns `null` for `BEFORE` (no pre-image), now documented on `ReturnDocument` and the options.

#### `arrayFilters` for `findAndModify`
`FindAndModifyMongoCommand` has an `arrayFilters` field, both `Query.findOneAndUpdate` overloads pass the array filters of the query, and the InMemoryDriver applies them. An update with a
`$[identifier]` path used to fail with "No array filter found" (the one-argument overload returned `null`).

### Security

#### A small message could make the driver allocate gigabytes (GitHub #503)
The driver allocated the body of a message by the size in its header, and unpacked compressed messages without a limit. The body is now allocated as it arrives (refused
above 512 MB), and a compressed message has to unpack to exactly the size it declares, at most 48 MB, on the driver as on PoppyDB.

#### Encrypted fields are encrypted on every write path (#593)
`updateUsingFields()` (direct, buffered, async) encrypts the field as `store()` does (one method of the mapper, `encryptField`), and maps embedded documents so that their encrypted fields are encrypted. Updates that would write a plaintext value are refused with an `IllegalArgumentException` before anything is sent: dotted and positional paths into embedded documents, lists and maps, raw Maps that set an encrypted field, `inc`/`dec`/`min`/`max`/`mul`/`currentDate`, `$rename` of an unencrypted field to an encrypted one, upserts with an encrypted field in the filter, the same in bulk requests, and `storeMap`/`saveMaps` for a class. Reading: without a `keyName` the key `"."` is used when there is none of the class name; a missing key is reported with key name and field; fields of the types `MorphiumId`, enum, `Date`, `java.time`, `BigDecimal`, `byte[]`, `Short`, `char` and `Map` can be read, list elements have their declared type, and a String starting with `[` or `{` stays a String. A `Date` keeps its milliseconds. Data written by 6.3 stays readable. See item 37 of the migration guide and "Find values that were written in plain text" in the security guide. Tests: `EncryptedWritePathsTest`, `EncryptedFieldTypesTest`.

#### The status answer of the messaging contained the MongoDB login in clear text
A status request with the level `ALL` or `MORPHIUM_ONLY` is answered with the configuration of the instance, and the answer is a message, so it is stored in the messaging collection. The configuration came from `asProperties()`, with `mongoPassword` and the userinfo of `atlasUrl` in clear text, and with `ALL` also from every other `Morphium` instance of the same JVM. The status listener is on by default. The secrets are masked (`***`) now, see the new `MorphiumConfig.asMaskedProperties()`; `asProperties()` stays the complete export. In 6.x: `messagingSettings().setMessagingStatusInfoListenerEnabled(false)`. Whoever could read the messaging collection could see the login if a status with one of these levels was ever requested; change the password in that case.

#### Server-side JavaScript in the in-memory driver and PoppyDB runs in one sandbox with a time limit (#550)
`$where`, `mapReduce` and the Java-built `$function` all go through `JsSandbox` in `de.caluga.morphium.driver.inmem`: one lazy shared GraalJS engine, one context per command scope, no host class lookup, host access, IO, native access, threads, processes, environment or other languages, and `load`, `print` and `console` absent. Documents, mapReduce keys/values and `$function` arguments cross as copied JavaScript data values, never as source text; the mapReduce and `$function` code-injection paths are closed, documents are copied (a script cannot mutate stored documents), dates, ObjectId/MorphiumId and patterns are converted structurally and unsupported values are refused (opaque placeholders inside documents so `$where` still runs). The default per-command script timeout is 60000 ms (like mongod's `internalQueryJavaScriptFnTimeoutMillis`), enforced by a polyglot ExecutionListener plus a retrying `Context.interrupt` watchdog, and bounded by a command's `maxTimeMS`: exceeding maxTimeMS is code 50, the script limit code 11601; a stopped context is discarded. Script errors carry code 139, memory exhaustion code 139 with a message naming memory (GraalJS community still has no memory limit; the 16,793,600-character string limit is set), missing GraalJS on the class path fails with code 31264 instead of false/null, and the off switch answers mongod's `--noscripting` codes 6108304 (`$where`) and 31264 (mapReduce/`$function`). New options: `InMemoryDriver.setServerSideJavascriptEnabled(boolean)`, `setJavascriptTimeoutMs(long)` and `setServerSideJavascriptMaxEmitBytes(long)`, PoppyDB `--server-side-javascript <true|false>` / `--no-server-side-javascript`, `--javascript-timeout-ms <n>`, `--javascript-max-emit-bytes <n>`, config keys `server-side-javascript`, `javascript-timeout-ms` and `javascript-max-emit-bytes`. The sandbox captures the intrinsics it uses once per context and uses null-prototype descriptors, so client overrides of `Array.prototype.push`, `WeakMap.prototype.get`, `Object.prototype.get`, `globalThis.eval` or `ObjectId` cannot break conversion/emit; later documents of the same command see the client's own built-in mutations, another command gets a fresh context. Cold engine start is about 420-490 ms and is not warmed up at startup. Tests: `JsSandboxTest`, `WhereBoundedTest`, `WhereScopeTest`, `MapReduceSandboxTest`, `ExprFunctionSandboxTest`, `PoppyDBJavascriptWireTest`, `JsHardeningTest`, `JsSandboxLimitsTest`, plus the PoppyDB CLI/config tests.

Limits and shims: one value converted in either direction (a document, an emitted key or value, a function result) may be as large as a BSON document (16 MB + 16 KB; strings count their length, `byte[]` its bytes), nesting is limited to 100 levels, script calls may be nested 300 deep (a deeper recursion fails with code 139; the count lowers the risk that an endless recursion overflows the Java stack inside the engine, it does not bound the stack), and the data one mapReduce collects is limited to 256 MB by default (each emit counts its key, its value and 64 bytes); there is no limit on the number of emits. Every limit error has code 139 and names the limit, the measured size, the option where there is one and the document `_id` when known. `ObjectId()` and `ObjectId(hex)` are available in `$where`, mapReduce and `$function` (`.str`, `toString()`, `valueOf()`, `equals()`, `toJSON()`; anything but 24 hex characters is a script error); `print`, `sleep`, `tojson`, `hex_md5` and `NumberLong` are not. `$where` accepts the source forms mongod accepts (a function, a function body with `return`, an expression; comments before it and block comments after it), a function text of `$where`, mapReduce or `$function` that ends in a line comment (`function(){..} // c`) is a compile error (139) as on mongod, `$where` below `$in`/`$nin` is refused with code 2, and a `maxTimeMS` below 0 or above 2147483647 is refused with code 2 as on mongod. A built-in that does not call back into script code (for example `Array.prototype.indexOf.call({length: 1e15}, 1)`) cannot be stopped by the time limit; switch server-side JavaScript off where it is not needed.

#### Netty 4.2.22 and individual Netty modules instead of netty-all (#553)
Netty goes from 4.2.9.Final to 4.2.22.Final (security fixes of 4.2.13 and 4.2.16 included: CVE-2026-42579, CVE-2026-55831, CVE-2026-45416; they are in codecs PoppyDB does not use, which the fat jar no longer ships at all). PoppyDB no longer depends on `netty-all` but declares only `netty-common`, `netty-buffer`, `netty-transport` and `netty-handler`; the protocol codecs and native transport libraries are gone from the CLI fat jar. `netty-codec-base` is not declared directly: it comes through `netty-handler`, and declaring it would give an application that embeds PoppyDB under a BOM pinning Netty 4.1 (spring-boot-dependencies 3.4.13 imports netty-bom 4.1.130) handler/transport/codec 4.1 plus codec-base 4.2 with duplicate classes. Such an embedder runs PoppyDB on Netty 4.1 and does not get the fixes of this bump; whether PoppyDB runs on Netty 4.1 at all is unverified.

#### No trust-all SSL context in the main artifact (#554, breaking)
`SslHelper.createTrustAllSslContext()` is removed, so certificate validation can no longer be switched off with one call to a Morphium API (see "Removed").

#### snappy-java 1.1.10.13 (#557)
The managed `org.xerial.snappy:snappy-java` goes from 1.1.10.9 to 1.1.10.13 (CVE-2026-108104, fixed upstream in 1.1.10.10). Morphium calls the raw block API of the library (`Snappy.compress`, `uncompress`, `uncompressedLength`), not the framed stream API, so no affected use in Morphium is established; the update is there so the shipped version no longer matches the advisory. New `SnappyOnTheWireTest` shows with the server's `serverStatus` counters that requests and replies of a driver with `compressionType=SNAPPY` are really compressed on the wire to MongoDB (green with 1.1.10.9 and 1.1.10.13).

#### PoppyDB / InMemoryDriver: a dump never leaves its dump directory, restore refuses unsafe database names (#551)
A database name was used unchecked as the dump file name (`<db>.morphium.gz`), so any client that could create a database by a read on a name containing `../` made the next periodic dump, `dumpNow` or shutdown dump write into the parent of the dump directory; `a/b` created a subdirectory that restore never listed. `dumpAllToDirectory` now refuses unsafe database names (path separators, NUL, empty, `.`, `..`, over-long file names, anything that does not resolve directly inside the dump directory, and the Windows-forbidden characters on Windows) and resolves relative dump directories against the current directory before checking. Unsafe names are logged at ERROR, skipped and reported through `InMemoryDriver.getLastDumpSkippedDatabases()` and PoppyDB's `dumpStatus` (`skippedDatabases`). The remaining databases are still dumped when one database write fails, but a failed write still raises an IOException naming the failed databases after the pass; PoppyDB persists the change-stream sequence state in its `finally` block and does not advance `lastDumpMs` when the dump failed. A restore from a directory refuses a dump whose content database name is not a path-safe string (non-string values are refused as well) and counts that file as failed; it logs a WARN when the file name does not match the content database, and when several files carry the same content database the file named exactly `<db>.morphium.gz` wins regardless of order (otherwise the last file in sorted order wins), with every losing copy logged at WARN and ignored rather than counted as failed. An operator must remove such a refused dump file before the restore can count as complete again. `restore(InputStream)` stays unchanged: the caller chose that stream.

#### PoppyDB enforces stored user roles with `--auth` (breaking)
- **Breaking:** with `--auth`, PoppyDB now evaluates the stored roles on every command. Users with `roles: []` have no rights; grant every application user `readWrite` on its database (or set the roles in the users file and raise its `version`) before upgrading. See item 13 of the [migration guide](docs/howtos/migration-v6-to-v7.md).
- Built-in roles `read`, `readWrite`, `dbAdmin`, `userAdmin`, `dbOwner`, `*AnyDatabase`, `clusterMonitor`, `clusterAdmin` and `root` are supported (no `backup`/`restore`). Custom roles (`createRole`, `updateRole`, `dropRole`, `rolesInfo`, `grantRolesToUser`, `revokeRolesFromUser`) live in `admin.system.roles`, replicate and survive failover/resync/dump-restore; their action table, escalation rules and the `customRoles` block of the users file are documented in `docs/poppydb.md`. `system.*` collections including `admin.system.users` and `admin.system.roles` need `root` to read and are refused for everyone but the cluster identity to write; the configured `--rootUser` on `admin` is the cluster identity and always allowed.
- Deny by default over the whole command table, with multi-namespace checking (`$lookup`, `$graphLookup`, `$unionWith`, `$out`, `$merge`, `renameCollection`, `bulkWrite`, `mapReduce`, `explain`). No escalation: granting a role needs `userAdmin` on that role's database; `updateUser`/`dropUser` of the root user or a user with roles on another database or `admin` needs the cluster identity or `root`; unknown roles answer 31 `RoleNotFound` only to callers allowed to manage users there; database names with `.`, spaces, `/`, `\` or `$` are refused in user commands and `saslStart`. A user may read its own `usersInfo` entry, `showCredentials` needs `root`.
- `listDatabases` and `currentOp`/`$currentOp` are filtered by the caller's rights, `killOp` needs `clusterAdmin`, `getMore` of a change stream is re-checked on every call, and cursor ownership stays enforced. The check runs again after replication-flow-control parking, with the roles valid at that moment. Users-file entries are validated at startup: unknown roles and invalid database names abort startup. Startup warnings (also in `getLog: "startupWarnings"`) name users without an effective role and stored unknown roles.
- New `--authorization <true|false>` switch (config key `authorization`, default `true`): `false` restores the 6.x behaviour, logs a warning at every start and is deprecated; it is removed in 7.1. `getCmdLineOpts` is no longer a pre-auth command and needs `clusterMonitor` (mongod behaviour, verify). Tests: `AuthorizationEnforcementTest`, `AuthorizationE2ETest` and the existing auth/replication suites.

#### Untrusted documents, scripts and peers
- **Breaking:** `objectSerializationEnabled` is `false` by default and applies to reading too: a Java serialization blob (`_b64data`) is no longer deserialized. Switched on, it is limited to classes marked with the new annotation `@JavaSerialized`, checked before an object is created.
- `SerializedBlobs.in(morphium, Owner.class).allow(Price.class).apply()` migrates stored blobs to the normal format, `report()` lists them.
- A blob of a class that is `@Embedded` by now is refused; it was read as an empty object.
- **Breaking:** `class_name` in a document is only accepted for `@Entity`/`@Embedded` classes, enums and classes with a custom mapper.
- `mapReduce` of the InMemoryDriver and PoppyDB runs without access to the JVM.
- PoppyDB applies its 48 MB message limit to the unpacked size of compressed messages.
- PoppyDB takes `appendEntries` and `requestVote` only from members of its seed list.

See item 14 of the [migration guide](docs/howtos/migration-v6-to-v7.md).

#### No password in the log: connection URIs and configuration values are redacted (#552)
`MorphiumConfig.createFromJson()` logged every key with its value at INFO, the password included; the line is at DEBUG now and masks the secrets. A JSON syntax error no longer quotes the text it stopped at and carries no cause (the parser's message can contain a password). The messages about `atlasUrl` (unknown scheme, parse error, missing host, bad port, bad percent escape, failed SRV lookup) show the URI redacted: the userinfo is replaced with `***`; without an `@`, an authority that is not a clean list of hosts with numeric ports is replaced as a whole (`mongodb://user:password` shows as `mongodb://***`); a URI where the end of the userinfo is ambiguous (not percent encoded, or an `@` after the first `/`, `?` or `#`) is shown as `***` altogether. **Not redacted:** secrets in the query options of a URI. Tests: `MorphiumConfigSecretsTest`, `AtlasUrlRedactionTest`.

### Changed

#### Wire compression is negotiated (GitHub #503, MOR-215)
The driver offers only the configured compressor and compresses only if the server accepts it; before, it offered `snappy` and `zlib` whatever was configured and sent
compressed messages a server with that compressor disabled could not read. PoppyDB answers with what it shares with the client and compresses a reply only to a
compressed request. See the migration guide, item 50.

#### The configured login mechanism is honoured (#505)
`authMechanism` was only looked at for `MONGODB-X509`: every other value ran SCRAM with a mechanism chosen from the answer of the server, so `SCRAM-SHA-1`, `PLAIN`
or a typing error all "worked". Now `SCRAM-SHA-1` and `SCRAM-SHA-256` (any case) are used exactly as configured, a server that lists mechanisms without the configured
one is an error, and a configured SCRAM mechanism without login, password or auth database is refused instead of skipping the login. Any other value
(`PLAIN`, `GSSAPI`, `MONGODB-AWS`, `MONGODB-OIDC`, ...) is refused with an `IllegalArgumentException` before a connection is opened, also by the InMemoryDriver.
`null` or an empty string keep the choice from the server's answer. `?authMechanism=` of an `atlasUrl` is read now (a configured mechanism wins). See item 45 of the
migration guide.

#### InMemoryDriver and PoppyDB: geo queries answer as MongoDB (#401)
**Behaviour change.** `$near` and `$nearSphere` find GeoJSON points and coordinate pairs, sort by distance (before skip and limit, an explicit sort wins) and measure in metres for the GeoJSON form (before: kilometres, no order, GeoJSON points never found), in the units of the coordinates for legacy `$near` and in radians for legacy `$nearSphere`. They need a geo index as on MongoDB and raise error 291 without one; `$near` below `$or`/`$nor`/`$not`, in `$match`, a bad point or distance raise MongoDB's codes instead of finding nothing. `$geoWithin` knows `$geometry` (Polygon, MultiPolygon, great circle edges) besides `$box`, `$polygon`, `$center` and `$centerSphere`, and a document with several points matches if one of them is inside (before: all of them). `$geoNear` takes the parameters and distances of MongoDB (before: kilometres, no index, unknown parameters ignored). Refused with an error: holes, polygons larger than a hemisphere, stored lines and polygons. See `docs/inmemory-driver.md`.

#### InMemoryDriver and PoppyDB: a document operand is equal as a whole only (#401)
**A filter with a document as value matched every document that has at least those fields**, so `{f: {a: 1}}` found `{f: {a: 1, b: 2}}` and `{f: {}}` found (and deleted) every document. Now a document is equal only with the same keys in the same order, numbers by value at every depth, for the literal, `$eq`, `$ne`, `$in`, `$nin`, `$all`, `$elemMatch`, `$not`, `$expr`, `$pull`, `distinct`, `$group` and the indexes, as on MongoDB. Stored documents keep the order of their keys (the order part of MOR-142), and a `$set` that only reorders is a change. A document as `_id` and in a unique index is told apart by the key order too. Tests: `DocumentEqualityParityTest` (InMemoryDriver, MongoDB 9, PoppyDB).

#### InMemoryDriver: timestamps, and conversions and arithmetic on dates as on MongoDB (#401)
`$currentDate` with `{$type: "timestamp"}` stores a `MongoTimestamp` (before a `Date`), and another specification than `true`, `false`, `{$type: "date"}` or `{$type: "timestamp"}` is refused with code 2. `operationTime` and `$clusterTime.clusterTime` of a reply are timestamps (before `Long`; PoppyDB answered timestamps already, `ChangeStreamEvent.getClusterTime()` stays epoch millis). `$add` and `$subtract` with a date give a date (or the milliseconds between two dates), they and `$multiply` refuse a timestamp; `$toLong`, `$toInt`, `$toDouble`, `$toDecimal`, `$toBool`, `$toString` and `$convert` (with `onError`) convert dates and timestamps or raise code 241 (before 0, a double or the unchanged value). `$toString` answered null for every value. `$toLong`, `$toInt`, `$toDouble` and `$toDecimal` of null or a missing field are null. A failed `aggregate` command raises a `MorphiumDriverException` with its code instead of answering an empty result. Tests: `TimestampAndDateParityTest` (InMemoryDriver, MongoDB 9, PoppyDB).

#### InMemoryDriver and PoppyDB: `$type`, array operands, dotted paths and `$bits*` answer as MongoDB (#401)
`$type` knows the alias `number`, `array` (4) matches the array itself, an unknown alias or code is error 2, a value that is neither number nor string 14 and an empty list 9 (before: an empty result). `$eq`, `$ne`, `$in`, `$nin`, `$all`, `$gt` and its siblings with an array operand compare the whole array first and then the elements. On a dotted path `$regex`, a `Pattern` (also in `$in`, `$nin`, `$not`) and the comparison operators look into the arrays of the path; a numeric segment names a position, an array in an array is not opened, and a path below a plain value is missing. `$bitsAllSet` and its siblings take array elements, whole `Double` and `Decimal128` values and binaries (mask and value little-endian, before big-endian), other values never match, a negative or fractional mask is refused, positions above 63 follow the sign. Filters that were answered before can return other documents now. Tests: `QueryMatchingParityTest` (InMemoryDriver, MongoDB 9, PoppyDB), `CompiledQueryTest`. `$size` and `$elemMatch` on a dotted path look at each array at the end of the path (before at the values collected from all of them). `$elemMatch` with operators takes each element as it is (an element that is an array is not opened), `$elemMatch` with field names asks documents and arrays only. `$all` is one equality (or `$elemMatch`) per element, so `{$all: [[true]]}` no longer finds `true`. A null condition on a dotted path means a missing field of a document on that path (`{"f.a": null}` no longer finds `{f: [1]}`), `$gte`/`$lte` with null are that equality. `$toBool` is null for null, false for zero and true for any other value (before false for null and every number).

#### InMemoryDriver and PoppyDB: a String never equals an ObjectId (#604, #401)
The engine compared an id by its digits: a filter with the hex String of an `ObjectId`/`MorphiumId` found the id and the other way round, in the query operators, `$lookup` and the `_id` lookup. MongoDB keeps the two apart, and so does the engine now; `ObjectId` and `MorphiumId` stay equal to each other. **This was also data loss**: a delete by `ObjectId` removed the document whose `_id` is the String of the same digits when that one came first. Raw queries, `Object` and `List<MorphiumId>` fields queried with a hex String find nothing now, as on MongoDB (`findById` and `eq` on an `@Id` field are converted by the mapper and are not affected). `$all` on a field that is no array takes the value as its only element (it found nothing). Tests: `ObjectIdStringParityTest`, `InMemTtlObjectIdStringTest`. Migration guide, item 43.

#### json-simple is replaced by an own JSON parser (#553, breaking)
- **Breaking:** `com.googlecode.json-simple` is no longer a dependency. `de.caluga.morphium.json.JsonParser` accepts and reads the same texts as json-simple 1.1.1 (a differential test compares both), so dumps and `@Encrypted` values of 6.x stay readable. `org.json.simple.parser.ParseException` in public signatures is replaced by the unchecked `JsonParseException`, parsed containers are not `JSONObject`/`JSONArray` any more. Messages about broken JSON name the position and no longer quote the text, nesting is limited to 1000 levels, and a dump with a whole number beyond a long is restored instead of failing. Restoring a 95 MB dump takes about 0.7 s instead of 1.9 s and allocates half as much. See the migration guide, item 48.

#### GraalJS is an optional dependency of morphium-core (#553, breaking)
- **Breaking:** `org.graalvm.polyglot:polyglot` and `org.graalvm.polyglot:js` are `optional` in `morphium-core`; an application that runs `$where`, `$function` or mapReduce on the InMemoryDriver declares them itself. Without them these operations fail with `JavaScript is not available: add org.graalvm.polyglot:js (GraalJS) to the classpath`, everything else works. `org.graalvm.js:js-scriptengine` is removed. PoppyDB declares what it needs, its CLI jar is unchanged. The jars an application gets with Morphium shrink from 76 MB to 11 MB. See the migration guide, item 47.

#### A BSON timestamp is read as `MongoTimestamp` (#576, breaking)
- **Breaking:** the drivers and PoppyDB decode a BSON timestamp (type 0x11) as `MongoTimestamp`, no longer as `Long`. Raw documents, `Object` fields and untyped maps and lists hand it out as such, so `(Long) doc.get("x")` throws a `ClassCastException`. Typed targets keep their type: `long`/`Long` (and the getters of `ChangeStreamEvent`, `HelloResult` and `ReplicaSetStatus`) hold the raw 64 bit value, `Date` and `java.sql.Timestamp` fields get the seconds of the timestamp. `Instant` and `LocalDateTime` fields read one now, too. See the migration guide, item 34.
- PoppyDB stores a timestamp that arrives over the wire as a timestamp: it sorts after the dates, matches no number and matches `$type: "timestamp"`, as on mongod. Values an older version stored or dumped as `Long` stay `Long`.
- A `MongoTimestamp` can be stored in an entity field, a list, a map and an array, and `MongoTimestamp` is `Comparable`; new `getEpochMillis()`.
- InMemoryDriver: `$type` and the `bsonType` of `$jsonSchema` know the timestamp, and the date operators (`$toDate`, `$year`, `$dateToString`, ..., `$convert` to date) accept one.
- `Utils.toJsonString()` writes a timestamp as extended JSON (`{"$timestamp":{"t":...,"i":...}}`); it wrote invalid JSON before.
- `BsonDecoder#decodeDocumentKeepingTimestamps(byte[])`, never released, is gone: `decodeDocument` does the same.

#### Direct writer: the limit of a query holds in every update and delete (#595, breaking)
`query.limit()` was ignored by `inc` with a map and by `push`, `pull` and `addToSet`, applied to the same document several times by `set`, `inc` of one field, `unset`, `pushAll` and `pullAll`, and refused by MongoDB for `remove` above 1. All of them change at most that many documents now, each once. A limit of 1 without sort and skip is the single write; otherwise the ids are read on the primary (filter, sort, skip, collation, hint) and one statement per id is sent, which keeps the filter. Documents that stopped matching are replaced by further matches (not after 10,000 tried ids), the upsert happens only without a match, and the whole call is not atomic. A negative limit throws an `IllegalArgumentException`. See item 42 of the migration guide. The InMemoryDriver answers an `_id` equality next to `$and` or `$or` from its index and no longer compares every document of the collection when it removes one. Test: `DirectWriterLimitTest` (InMemoryDriver and MongoDB).

#### Buffered writer: a limit above 1 with `multiple` is refused (#590, breaking)
- **Breaking:** `set`, `inc`, `pushPull`, `pushPullAll`, `unset` and `remove` with a query that has a limit above 1 and `multiple` (every `remove` without the flag) throw an `IllegalArgumentException` on the calling thread for a `@WriteBuffer` class; nothing is queued. The buffered writer used to ignore the limit and wrote every match. A limit of 1 is the single write, including the upsert.

#### InMemoryDriver / PoppyDB: `$set` and `$setOnInsert` store a document as it is, like on mongod (breaking)
- **Breaking:** a document given as a value was evaluated as an aggregation expression. It is now stored literally: `{$set: {counter: {$add: 1}}}` stores `{$add: 1}`, and a `"$field"` string inside it stays a string. Code that used `$set` to compute a value from the document has to use the update operators (`$inc`, `$mul`, `$min`, `$max`, `$rename`) or read the document and write the result.

#### InMemoryDriver / PoppyDB: an aggregation does not answer with documents deeper than 200 (breaking)
- **Breaking:** an aggregation result with an element deeper than 200 is refused with code 15, like on mongod.

#### InMemoryDriver / PoppyDB: a dotted path may have at most 255 dots (breaking)
- **Breaking:** update keys (both sides of `$rename`), index keys, filters, the upsert seed, `arrayFilters`, sort, projection and field paths in pipelines with more than 255 dots are refused before the path is split. Code 10396001 for update and index keys, 5729100 for filters, 15 for the rest. This is one limit everywhere, it is not the same as mongod's limit in every place. `distinct` keys are not limited.

#### InMemoryDriver / PoppyDB: stored documents are limited to 180 levels of nesting, like on mongod (#585, breaking)
- **Breaking:** no element of a stored document may be deeper than 180, a top level field has depth 1. Every write is checked: insert, update, upsert, replacement, findAndModify, bulkWrite, store, `$out` and `$merge`. The refusal is code 15, reported per command as mongod 9.0.4 does it (`writeErrors`, for findAndModify, `$out` and `$merge` a command error), and nothing of the refused document is written.
- A document that is already deeper (written by an older version) can still be read and changed, as long as a change does not make it deeper, so it can be repaired with `$unset`. Replication and the initial sync of PoppyDB are not limited, a restore of a dump neither.

#### PoppyDB: server-side JavaScript is off by default (#550, breaking)
A PoppyDB server no longer runs `$where`, `mapReduce` and `$function` of its clients unless it is started with `--server-side-javascript true` (config key `server-side-javascript`, `PoppyDB.setServerSideJavascriptEnabled(true)`), on every node of a replica set. While it is off, `$where` fails with code 6108304 and `mapReduce`/`$function` with code 31264, like a mongod with `--noscripting`. The reason: a script runs on the event loop that serves other clients, and its memory cannot be limited. The embedded InMemoryDriver keeps JavaScript on.

#### InMemoryDriver / PoppyDB: server-side JavaScript behaviour changes (#550, breaking)
- **Breaking:** `$where` no longer exposes top-level document fields as JavaScript globals; `a == 5` now fails with code 139 like on mongod. Rewrite field references to `this.a` (done in `CompiledQueryTest`; `WhereTest` and `QueryCountDistinctTest` no longer skip in-memory/PoppyDB backends).
- **Breaking:** `$where` uses JavaScript truthiness instead of `equals(Boolean.TRUE)`: `1`, `"x"`, `{}` and `[]` match; `0`, `""`, `null`, `undefined` and `NaN` do not. A throwing script, unknown name or syntax error fails the command with code 139 instead of matching false; a non-string `$where` is code 2 (`$where got bad type`); syntax errors fail at compile time also on an empty collection (code 139 here; mongod answers 6108306 for that empty-collection case).
- **Breaking:** `$where` is refused with code 2 unless it is at the top level of a filter or inside `$and`/`$or`/`$nor`: under a field, in `$elemMatch`/`$not`, aggregation `$match`/`$lookup`, change-stream pipelines, validators, partial index filters, `$pull`, `arrayFilters` and `$elemMatch` projections it fails instead of evaluating; `{a:{b:{$where:1}}}` and `{a:{$eq:{$where:1}}}` stay literal field comparisons as on mongod. A failing `$where` in delete/update is reported in `writeErrors` with code 139 (unordered writes continue). `ObjectId()` (and `ObjectId(hex)` with 24 hex characters; `.str`, `valueOf()`, `toString()`, `equals()`, `instanceof ObjectId`, converting back to `MorphiumId`) is available in `$where`, mapReduce and `$function`; `NumberLong`, `print`, `sleep`, `tojson` and `hex_md5` are not added. Results and arguments converted in either direction are bounded (depth 100, single converted value 16 MB + 16 KB = 16,793,600 bytes by character/byte/field-size accounting, no separate array element limit; mapReduce has no emit count cap, each emitted key/value obeys the single-value budget and one run collects 256 MB by default via `--javascript-max-emit-bytes` / `InMemoryDriver.setServerSideJavascriptMaxEmitBytes(long)`, 0 = unlimited; errors carry code 139, the limit, measured size and the document `_id` when known) and a timeout during conversion keeps its code. `$where` function-body forms mongod accepts (`var x=1; return false`, `  ;return false`, `if (this.a) { return false }`) compile as bodies; `$where` nested under `$in`/`$nin` is refused with code 2 `cannot nest $ under $in`; `maxTimeMS` outside the int32 range is code 2; host-side scans and conversion/emit loops check the command deadline.
- **Breaking:** mapReduce map errors abort the command with their code instead of being logged and skipped; `runCommand(MapReduceCommand)` keeps the code and `MapReduceCommand.execute()` no longer turns an `ok:0` reply into an empty list. `mapReduce` and `$function` no longer concatenate values into source and no longer return null/false when GraalJS is missing: they fail with coded `MorphiumDriverException` (31264 without JavaScript). MapReduce result types changed from the old JSON round trip (comparison against the previous commit): numeric keys were always `Double` and now keep `Integer`/`Long`/`Double` by range, embedded documents/arrays were `JSONObject`/`JSONArray` and are now `Map`/`List`, and dates/ObjectId/MorphiumId were strings (or produced no row when stringification failed) and are now `Date`/`ObjectId`/`MorphiumId`; see item 28 of the migration guide.
- **Breaking:** `$function` map form and `$accumulator` behaviour are unchanged (still unsupported in the in-memory engine); `$where`/mapReduce/`$function` default timeout is 60000 ms per command (`javascript-timeout-ms`, 0 = no limit).

#### InMemoryDriver / PoppyDB: database and collection names follow mongod's namespace rules (#551, breaking)
- **Breaking:** commands sent to the InMemoryDriver and to PoppyDB are now validated against mongod's namespace rules (measured on mongod 9.0.4): level 1 for every command (database name not empty, without `/`, `\`, space, `"`, `.` or NUL, at most 63 UTF-8 bytes; collection name not empty, without NUL, not starting with `.`), and level 2 for insert, update, delete, findAndModify, create, createIndexes, bulkWrite `nsInfo` and write targets (`$` in the database or collection, a fully qualified namespace over 255 UTF-8 bytes, unknown or protected `system.*` collections). `find` and `distinct` also refuse `$` in the collection; count/aggregate/drop/collStats/mapReduce accept it. `renameCollection`, `$out`, `$merge`, `$lookup`/`$graphLookup`/`$unionWith`, `mapReduce.out`, `explain` and `getMore` follow their own rules. Refusals use mongod's codes (73, 20, 2, 14, 40414, 17385, 31319, 5786800); in the in-memory driver they raise `MorphiumDriverException` with that code. Entities whose `useFQN` collection name contains `$` (nested classes), messaging topics with `$` and names over 255 bytes are refused as on mongod; the names Morphium generates are not changed. User and role commands with an invalid `$db` now answer 73 instead of 2. Existing data under a now-invalid name stays readable through the existing-namespace rule only at the actual name check: a level-1 name violation (or `$` on `find`/`distinct`) is excused only for a read/drop command with no write stage, a String value, and exactly that existing database or collection; wrong types, missing fields, `system.*` protections and write targets are never excused (`find: 5`, `drop: 5`, `aggregate: {x: 1}`, bad `$unionWith`/`$lookup`/`$merge` values now answer their type/parse codes, never 73 or an internal error). `renameCollection` never excuses a `system.*` source, even when it exists. Wrong-typed stage values answer mongod's codes (`$out: 5` 16990, `$merge: {}` 40414, `$merge.into: 5` 51178, missing `$merge.into.coll` 5786801, `$lookup.from: 5` 9); the string form `{$merge: "coll"}` is accepted and executed, `mapReduce.out` checks `replace`/`merge`/`reduce` and a `db` override, deep nesting returns code 15 instead of overflowing the stack and `explain` of an `explain` returns 20. Reads (`count`, estimated count, `distinct`, aggregation and its lookups/unions, `explain`, `listIndexes`, `collStats`, `dbStats`, `dbHash`, `listCollections`, `mapReduce` source, `validate`) no longer create missing databases or collections, while transaction reads see the snapshot and transactional writes still create. PoppyDB checks at the wire (level 1 only before login, without the existence lookup), switches the check off on its internal driver so replication/restore can take over old data, and logs one WARN per restored or replicated invalid namespace at start using `NamespaceRules` (normal `system.*` collections do not warn). New option: `InMemoryDriver.setNamespaceChecks(boolean)` (default on); the rules live in `NamespaceRules`. Tests: `NamespaceRulesTest`, `NamespaceRulesParityTest`, `NamespaceRulesPoppyTest`, `NamespaceRulesReplicationPoppyTest`. See item 29 of the migration guide.

#### logback is no longer a transitive dependency of morphium-core (#553, breaking)
`morphium-core` declares `logback-core` and `logback-classic` in `test` scope now, so an application using Morphium no longer inherits a logging backend; it has to add any SLF4J 2 provider itself (without one SLF4J prints "No SLF4J providers were found" once and logs nothing). `poppydb` keeps logback in compile scope because its server uses logback directly. See item 27 of the migration guide.

#### `MorphiumConfig.toString()` masks secrets, `toJson()` is the export (#552, breaking)
- **Breaking:** `toString()` shows `mongo_password` as `***` and redacts `atlas_url` as described under Security (userinfo, unclean authority or ambiguous URI; not the query options). Code that fed the result of `toString()` back into `createFromJson()` would now connect with the password `***`: use the new `toJson()`, which returns what `toString()` returned before and contains the secrets in clear text. `asProperties()` is unchanged.
- The new annotation `@Secret` (package `de.caluga.morphium.config`) marks the settings that are masked.

#### Behaviour change: `Collation.toQueryObject()` emits the wire values, not enum objects (MOR-197)
`Collation.toQueryObject()` returned the enum constants for `strength`, `caseFirst`, `alternate` and `maxVariable` (`SECONDARY`, `UPPER`, `SHIFTED`, `SPACE`) and omitted `normalization`. Code that read the map got Java enums where MongoDB expects a number or its lower-case text, and anything that passed the map straight to the InMemoryDriver matcher failed with a `ClassCastException`. The map now holds `strength.getMongoValue()`, `caseFirst.getMongoText()`, `alternate.getMongoText()` and `maxVariable.getMongoText()`, plus `normalization` when it is set. The wire encoder already wrote exactly these values for the enums, so what mongod receives is byte for byte the same, except for `normalization`: it was never sent before and is sent now when it is set; `QueryHelper.getCollator` reads both forms defensively. Code that compares the map against enum constants has to compare against the wire values (`getMongoValue()`/`getMongoText()`).

#### The InMemoryDriver stores the encoded form of a command (#336, MOR-127, breaking for tests)
The InMemoryDriver kept the Java objects of a raw command: an enum, a `Character`, a `Float`, a `Set`, a `Calendar`, an `org.bson` `ObjectId` handed to `InsertMongoCommand`, a `$set` built by hand or a raw aggregation stage stayed what they were, while a wire driver sends the command through `BsonEncoder` and MongoDB stores BSON. A test on the InMemoryDriver could therefore pass on a shape that never exists on a server. The driver now sends the values of a command through the encoder and the decoder before it runs it, after the java.time rule: it stores, matches, indexes and aggregates what a wire driver would read back (an enum as its `String`, a `Character` as an `Integer`, a `Float` as a `Double`, a `Set` or an array as a `List`, a `Calendar` as a `Date`, an `ObjectId` as a `MorphiumId`, a `Decimal128` as a `BigDecimal`). Four entry points do this: `sendCommand` (every command object, and with it Morphium), the bulk context, the typed aggregation and `watch`. The direct public methods of the driver (`find`, `insert`, `store`, `update`, ..., `runCommand`) are unchanged: their caller supplies the encoded form, as PoppyDB does. Everything written through the normal Morphium API is unaffected, the mapper produced those values on every driver before.
- A value the encoder cannot write is refused like on a wire driver (`MorphiumDriverException` "Error sending Request: ", the cause kept), also where the InMemoryDriver accepted it before: a map with a key that is not a `String`, a `BigDecimal` with more than 34 digits, `MongoMaxKey`, and an unencodable value in an aggregate pipeline, in `createIndexes`, `hint`, `collation`, `let`, `min`/`max`, `mapReduce` or a generic command. The list is on the migration page (item 20).
- A raw insert without `_id` gets a `MorphiumId` (it was an `org.bson.types.ObjectId`), like `store()` and like the id a wire driver reads back.
- The bulk context of the InMemoryDriver applies `useBsonDateForJavaTime` to the documents, queries and updates of its requests, as the wire bulk does.
- `MongoCommand#applyJavaTimeAsBsonDate()` no longer swallows the `IllegalArgumentException` for an `Instant` outside of the range of a BSON date; the command was refused one step later before, by the same exception.
- New: `MongoCommand#transformValues(UnaryOperator)`.
- An `_id` of a mapped entity is stored as a `MorphiumId` now (the mapper hands the driver an `ObjectId`, which the round trip turns into what a wire driver reads back). The InMemoryDriver compares ids by their text for every document of a scan, so `MorphiumId#toString()` builds its 24 hex digits without intermediate Strings and the matcher builds the text of the filter value once per query; a find by `_id` over 10000 documents is faster than before the change.
- `InMemoryWireShapeParityTest` is enabled; the value parity matrix has the same stored shape on both drivers in every row.

#### A missed write concern raises on every write path (#408)
A write that the server applied but could not acknowledge under the requested write concern (`writeConcernError` in an `ok: 1` reply, e.g. code 64 `WriteConcernFailed` or 189 `PrimarySteppedDown`) used to be treated as success wherever the reply was read directly - especially `insert`, `store`, `storeMap`/`saveMap`, `findAndModify`, direct write commands and the writer's bulk insert. All write commands now turn `writeErrors` and `writeConcernError` into the exception of `WriteReplyErrors` in the command result handling, covering `PooledDriver`, `SingleMongoConnectDriver` and the `InMemoryDriver` alike: a missed concern throws `WriteConcernNotSatisfiedException` (a `MorphiumDriverException`) carrying the full applied reply in `getWriteResult()` and the code in `getMongoCode()`; the write **was applied**, so callers must not blindly retry non-idempotent updates. Every missed concern increments the new `DriverStatsKey.WRITE_CONCERN_ERRORS` driver stat even when a caller suppresses the exception (`Query.setRaiseOnWriteErrors(false)`, bulk contexts, writer/query paths that inspect the reply for cache and event ordering first). Bulk writes still wrap the failure in one `BulkWriteException` with the counts of what was applied. `docs/developer-guide.md` no longer says Morphium ignores this. Tests: `WriteConcernErrorToleranceTest` (no re-send, exception carries the reply, stat counter), `WriteReplyErrorsTest`, `WriteConcernSurfaceTest` (insert/store/storeMap/findOneAndUpdate/raw command paths and the per-query override), plus the existing replica-set and PoppyDB write-concern tests.

#### Retry settings: one pair on the config, applied to the driver (#394)
**Who is affected:** anyone who set `cfg.connectionSettings().setRetriesOnNetworkError(...)` / `setSleepBetweenNetworkErrorRetries(...)` expecting the driver to retry that many times - the pair was only read by the ChangeStreamMonitor and the SequenceGenerator, the driver ran its own 5/100 ms no matter what. It is now applied to the driver when the Morphium instance constructs it, with the config defaults changed from 1/1000 to **5/100 ms** (the values the driver already had), so no installation silently changes its retry behaviour by upgrading. The ChangeStreamMonitor's re-registration pause is its own setting now (`connectionSettings().setChangeStreamReRegistrationPause`, default 1000 ms) - a watch re-registering after history-lost is not a network retry and keeps its longer pause. The writer and the SequenceGenerator read the same pair for their own pause-between-attempts loops and keep doing so: an installation that never set the pair moves with the new defaults from 1 retry / 1000 ms to 5 retries / 100 ms there - more attempts, each after a shorter pause, which is the direction the driver already took. Directly setting the driver pair still works (PoppyDB's ReplicationManager and ElectionNetworkClient do). `RetrySettingsSingleSourceTest` pins the wiring, the defaults and the direct-setter path.

#### Behaviour change: `java.time` values in hand-built maps follow `useBsonDateForJavaTime` (MOR-120)
**Who is affected:** applications that set `useBsonDateForJavaTime = true` (`quarkus.morphium.use-bson-date-for-java-time=true`) AND put an `Instant`, `LocalDateTime`, `LocalDate` or `LocalTime` into a map of a driver command or into `Query#rawQuery(Map)`. Applications without the flag see no change. With the flag on, such a value is now sent as the BSON date that `store()` and the update builder write for the same value; before it was a sub-document (`Instant`, `LocalDateTime`) or a long (`LocalDate`, `LocalTime`), and a `$lt`/`$ne`/`$max`/`$setOnInsert` or an equality against dates written by the mapper compared a document with a date: no error, an empty result. It covers `FindAndModify`, `Find`, `Count`, `Distinct`, `Insert`, `Update`, `Delete` and `Aggregate` commands, in `$set`, `$setOnInsert`, `$max`, `$min`, `$push`, the comparison operators, `$in`, `$or` and `$and`, on the wire driver and on the InMemoryDriver; the maps of the caller are not changed.
**What to do:** nothing, if you wrapped the values by hand (`Date.from(instant)`): a `java.util.Date` is sent as it is, and you can drop the wrapping. If you wrote raw maps with `java.time` values under the flag, the documents that were written as sub-documents or longs are still read, but are no longer matched by a raw filter with that value (as they never were by `createQueryFor(...)`): set the field again for them. The precision is that of a BSON date (milliseconds, the rest is cut off, as in the mapper; a comparison value is cut the same way) and an `Instant` outside of its range is refused with an `IllegalArgumentException`. Elements of a raw list are bare dates, not `{"value": ...}` as `store()` writes a container field. Decision and limits: `docs/research/serialisation-decision.md`, `docs/configuration-reference.md`, `docs/howtos/update-pitfalls.md`. Tests: `RawJavaTimeFollowsMapperTest`, `RawWriteJavaTimeRepositoryTest` (a raw command writes and the mapper or a repository finds, and the other way round; real MongoDB 8 and the InMemoryDriver).

#### Behaviour change: `Query.findOneAndUpdate(Map)` (one argument) and `Query.findOneAndDelete()` raise a failed command (MOR-129)
**Who is affected:** code that calls one of the two and reads `null` as "the command did not work". Both caught the `MorphiumDriverException`, logged it and returned `null`, so a refused update (`$inc` on a text field, an operator the server does not know) could not be told from a filter that matched nothing. The three-argument overload, the update builder, the other update and delete paths and `get()` raised already.
**What to do:** catch `MorphiumDriverException` where the failure matters. `null` now means only that no document matched. The connection is released and no post-update event is fired for a command that failed. The read cache of the type is cleared after a command that failed (it may have been applied all the same, for example when a write concern was not met), in these two methods and in the three-argument overload. `findOneAndDelete()` no longer stores the document that it deleted in the read cache as the answer of the query, and clears the cache of the type after a successful delete. Nothing in this repository (messaging, Jakarta Data, the Quarkus and Spring Boot modules) called either method; the repository tests that did pass unchanged.

#### Behaviour change: a read that could not be executed raises, `Query.countAll()` no longer answers 0 (MOR-139, #211)
**Who is affected:** code that calls `Query.countAll()` (or `Morphium.getCount(Class)`, `QueryIterator.getCount()`, a Jakarta Data `count`/`exists` method, a page request with a total) and treats the answer as valid while the database is not reachable, the command times out, or the query cannot be sent. `countAll()` caught the `MorphiumDriverException`, logged it ("Error counting") and returned 0, so "there is no such document" and "the count failed" were the same answer; `get()`, `asList()`, `idList()` and `distinct()` raised for the same query. Unit tests on the InMemoryDriver are affected in a second way: a filter value that the wire encoder refuses (an `Optional`, a `BigInteger`, a POJO) matched nothing there, so `get()` answered `null`, `asList()` an empty list and `countAll()` 0, and an update or a delete with such a filter ran and changed nothing, where a real MongoDB raised.
**What to do:** catch `MorphiumDriverException` where the failure of a count matters; 0 now means only that no document matches. The contract of every read method is the same now: no match is `null` (single result) or an empty list, a driver or infrastructure error is the unchecked `MorphiumDriverException` (no longer wrapped in a `RuntimeException` by `asList()`, `asMapList()`, the iterators and `reread()`: see the exception model, #210, below). `countAll(AsyncOperationCallback)` calls `onOperationError` instead of reporting 0 as a success. The InMemoryDriver refuses a `find`, `count`, `distinct`, `delete` and `explain` whose filter the wire encoder refuses with the exception of the wire driver (`MorphiumDriverException` "Error sending Request: ", cause `RuntimeException` "Unhandled Data type: ..."), before anything is read or deleted; the filter of an `update` and of a `findAndModify` was checked already (MOR-029). A delete command with several statements is refused as a whole, as on the wire. A test that passed because such a query "found nothing" fails now: convert the value (`optional.orElse(null)`, `bigInteger.longValue()` or a `Decimal128`) before it goes into the query. The list of all read methods is in `docs/howtos/migration-v6-to-v7.md`, item 16. Inside Morphium two callers depended on the 0: the orphan sweep of `DualChannelMessaging` dropped a direct-message collection whose count had failed (it skips it now), and the buffered writer (`@WriteBuffer`) treated an entity whose existence check had failed as new (the check raises now).

#### Behaviour change: one exception model - `MorphiumException` as the root, driver errors are not wrapped, `CacheSyncVetoException` is unchecked (#210)
**Who is affected:** code that catches `RuntimeException` around `Query.asList()`, `asMapList()`, an iterator (`asIterable`, `asMapIterable`, `stream`, `iterateAll`), `Query.tail()`, `Morphium.reread()`, `Morphium.distinct(..., Collation)`, `ensureCapped`, `insertList` or a synchronous write and then looks at `getCause()` for the real error: these methods raised `new RuntimeException(e)`, so a `catch (MorphiumDriverException e)` around them never matched although the exception is unchecked since 6.2. They raise the exception itself now, and `getCause()` is one level deeper than it was. The same holds for the writer: an exception of a synchronous write that was neither a `MorphiumDriverException` nor a `VersionMismatchException` (an `IllegalArgumentException` of the mapper, a veto of a storage listener) arrived inside a `RuntimeException` and arrives as itself. Code that implements `CacheSyncListener`/`MessagingCacheSyncListener` or catches `CacheSyncVetoException`: the exception was checked and is unchecked.
**What changed:** `de.caluga.morphium.MorphiumException extends RuntimeException` is the common root. `MorphiumDriverException` (and with it `MorphiumDriverNetworkException`, `MorphiumDriverNoReplyException`, `MorphiumWriteStateUnknownException`, `MorphiumDocumentTooLargeException`, `WriteConcernNotSatisfiedException`, `BulkWriteException`, `FunctionNotSupportedException`, `OpMsgChecksumException`), `VersionMismatchException`, `MorphiumAccessVetoException`, `CacheSyncVetoException`, `MessageRejectedException`, `SingleCollectionMessaging.MessageTimeoutException` and `SystemShutdownException` extend it; `catch (RuntimeException e)` catches what it caught. `CacheEventVetoException` stays a JCache `CacheEntryListenerException`. A checked exception that Morphium cannot pass on (reflection, I/O) is the cause of a `MorphiumException` where it was the cause of a bare `RuntimeException`; `MorphiumException.unchecked(Throwable)` is the helper for that (a `RuntimeException` is returned as it is). The `throws CacheSyncVetoException` clauses of `CacheSyncListener.preClear`, `MessagingCacheSyncListener.preSendClearMsg`, `MessagingCacheSynchronizer.firePreSendEvent` and `AbstractCacheSynchronizer.firePreClearEvent` are removed. Unsupported operations raise `UnsupportedOperationException` instead of a bare `RuntimeException`: `Statistics.put/putAll/remove`, `loadAll`/`invoke`/`invokeAll` of the JCache `CacheImpl`, `$accumulator` on the InMemoryDriver, `SaslAuthCommand.executeAsync()`.
**What to do:** catch `MorphiumDriverException` (database) or `MorphiumException` (anything from Morphium) directly and remove the `getCause()` unwrapping; code that walks the whole cause chain works unchanged. A listener may keep its `throws CacheSyncVetoException`; a `catch (CacheSyncVetoException e)` behind a `catch (RuntimeException e)` of the same `try` no longer compiles and has to move in front of it or go. Nothing changes on the wire, in stored data or in the error documents PoppyDB sends. Details and the table of methods: `docs/howtos/migration-v6-to-v7.md`, item 17.

#### Behaviour change: regular expression options are read and checked like mongod does (MOR-133)
- **`BsonDecoder`**: the option `l` of a stored regular expression is ignored (it was read as `Pattern.LITERAL`, which is not what it means), the option `x` is read as `Pattern.COMMENTS` (it was dropped). A dump of the InMemoryDriver that holds a `Pattern` with `LITERAL` is restored without that flag.
- **A `Pattern` with `LITERAL`, `CANON_EQ` or `UNICODE_CHARACTER_CLASS`** (also set inline, `(?U)`) is refused: MongoDB has no option for these flags, and they were dropped without a word. `f(...).matches(pattern)` raises an `IllegalArgumentException` that names the flag at the call; in a raw filter or in a document the command fails with `MorphiumDriverException` "Error sending Request: " and that exception as its cause, on the wire drivers and on the InMemoryDriver alike. `UNIX_LINES` is accepted and sends no option: only `\n` ends a line on the server anyway.
- **InMemoryDriver, PoppyDB**: an option letter mongod does not know is refused with mongod's code 51108 "invalid flag in regex options: q" (in `$options` and in the `options` of `$regexMatch`, `$regexFind`, `$regexFindAll`), also on an empty collection; an upper-case letter and `l` are such letters (`$options: "I"` was read as `i`). `u` is accepted. `$options` that is not a String, `$options` without `$regex`, flags in a `$regex` Pattern together with `$options` (51075) and a Pattern as the operand of `$ne` are refused with the code and message of mongod; all four were answered before.
- **InMemoryDriver, PoppyDB**: a regular expression matches as on mongod: `i` folds case Unicode-wide (a lower-case a-umlaut with `i` finds the upper-case one, which Java's `CASE_INSENSITIVE` alone does not), and only `\n` ends a line (`a$` with `m` no longer matches before `\r\n`, the dot matches `\r`).

See item 19 of the [migration guide](docs/howtos/migration-v6-to-v7.md).

#### Behaviour change: Morphium instances that share a driver must agree on `useBsonDateForJavaTime` (MOR-128)
**Who is affected:** applications that start several `Morphium` instances on one shared driver (`driverSettings().setSharedConnectionPool(true)` or `setInMemorySharedDatabases(true)`, same hosts and database) with DIFFERENT values of `useBsonDateForJavaTime`. Since MOR-120 the instance that was created last silently decided for all of them how a `java.time` value in a hand-built command map is sent; now the instance that disagrees with those already using the driver is refused at start with an `IllegalStateException` that names the setting.
**What to do:** give every instance that shares a driver the same value, or do not share the driver. Closing one instance does not change what the others send. Changing the flag at runtime on one instance of a shared driver is not supported.

#### The writer methods set a `@LastChange` that is declared on the field only; `@Version` stays the business of `store()` and the builder (MOR-071)
`Query.set`, `inc`, `unset`, `push`, `pull`, `pop` and their `Morphium` variants (synchronous writer) set the `@LastChange` fields of the type only when the class carried `@LastChange` as well; a field-only annotation, which `store()` and the update builder accept, was ignored. The annotation on the field is enough now, and a value that the call sets for the field itself is kept. `@Version` is not touched by the writer methods: that is the documented contract of the writer path (`docs/howtos/update-pitfalls.md`, section 7), as is the fact that `findOneAndUpdate(Map)` maintains neither annotation. Use `modify()` where the version has to move. Tests: `UpdateEntryPointsLifecycleTest` (six cases, InMemoryDriver and MongoDB 8).

#### Breaking: `Query.set`, `push`, `pushAll` and `pull` refuse an entity for a `@Reference` field and a plaintext value for an `@Encrypted` field (MOR-049)
`findOneAndUpdate(Map)` and the update builder already refused both; the writer path (`Query.set`, `push`, `pushAll`, `pull`, `addToSet` and their entity and `Morphium` variants, synchronous and buffered) accepted them: an entity was embedded as a full document into a `@Reference` field, and a plaintext value was written into an `@Encrypted` field, where the encryption provider cannot read it back. Both are an `IllegalArgumentException` that names the field and the operator now, thrown on the calling thread before anything is written. The ids of referenced entities, `MorphiumReference`s and every other field are written as before. The rules sit in one place, `UpdateFieldGuards`, which the update document mapper uses as well. Code that relied on the embedding must write the id of the referenced entity; an encrypted field is written by `store()`. Tests: `WriterPathGuardTest` (InMemoryDriver and MongoDB 8).

#### Breaking: a map without operators in `findOneAndUpdate(Map)` is a `$set`, not a replacement document (MOR-013)
A map whose keys do not start with `$` (`{"status": "done"}`) was handed to the server as it was, which makes it a replacement document: every field that the map did not name was gone, and nothing marshalled its values. `Query.findOneAndUpdate(Map)`, its `upsert`/`returnNew` and `FindAndModifyOptions` overloads and `findOneAndUpdateEnums(Map)` wrap such a map in `$set` now, as Spring Data and Panache do, and marshal the values like those of `$set` (keys are translated, an `Instant` is a date, an embedded object an embedded document, a String id of a `MorphiumId` entity an id). A map with an operator at the top level is unchanged, mixed or not; an empty map stays as it is. Code that relied on the replacement (it had to name every field) must name the fields it wants to keep or use `store()`. Tests: `PlainMapUpdateTest` (InMemoryDriver and MongoDB 8).

#### Quarkus extension is built and tested against Quarkus 4.0.1; Quarkus 3.x is not supported (MOR-116)
`quarkus.version` is 4.0.1 (it was 3.40.1, MOR-096). What had to change: the `MorphiumId` Jackson module is written for Jackson 3 (`tools.jackson`, `JsonMapperBuilderCustomizer` instead of `ObjectMapperCustomizer`), so the extension no longer works with the Jackson 2 setup of Quarkus 3; the Dev Services processor asks `DockerStatusBuildItem.isContainerRuntimeAvailable()` (`isDockerAvailable()` is gone); the deployment test is a `QuarkusExtensionTest` (was `QuarkusUnitTest`); the extension modules take `junit-jupiter-params` 6.1.3 from the Quarkus BOM, because Quarkus 4 tests run on JUnit 6 and the 5.9.0 pin of `morphium-parent` (core tests) wins otherwise (`NoClassDefFoundError: ParameterizedClass`). Nothing changed in the runtime code of the CDI producer, the transactional interceptor, the health checks, the migration runner, the Jakarta Data processor and the showcase. The Quarkus 4.0.1 BOM manages `jakarta.data-api` 1.1.0-M4; Morphium stays on 1.0.0 (the showcase has 1.0.0 in `lib/`), and the BOM manages `scram-client` 3.3, so the pin of `docs/quarkus-extension.md` is not needed. Tests against 4.0.1: runtime 88, deployment 52, integration 323, showcase 110, all pass (InMemoryDriver; the integration tests were run with `-Dquarkus.http.test-port=18081` because port 8081 was taken on the machine). Not verified: a real MongoDB, the Docker image, `quarkus:dev`, an application that was migrated from Quarkus 3.

#### Quarkus extension is built and tested against Quarkus 3.40.1 (MOR-096)
The extension moved from Quarkus 3.32.3 to 3.40.1 (`quarkus.version` in the parent pom). Nothing in the extension had to change, and an application on Quarkus 3.32.3 still works with it (integration tests and the showcase were run on 3.32.3 and on 3.40.1): it compiles, and the 313 integration tests pass (the first full run had two failures in `MorphiumMigrationTest`, the lock heartbeat tests; they pass alone on 3.32.3 and on 3.40.1 and passed in the second full run, so they look load dependent: see MOR-074). The Quarkus 3.40 platform BOM manages `scram-client` 3.3, so an application on it no longer needs the `scram-client` pin (CVE-2026-53712 is fixed in 3.3). `quarkus update` does not apply to an extension (it migrates applications); it made no change.

#### `SingleMongoConnectDriver`: connects to a standalone server, releases its connection after a rejected bulk request (MOR-068)
Two defects of the driver that has one connection. `connect()` compared its host seed with the `hosts` of the answer to `hello`, which a standalone server does not send: a `NullPointerException`, reported as "max retries exceeded", so the driver could not be used with a standalone `mongod` at all (it worked with a replica set). And the bulk context claimed the connection per request and gave it back only on success: a rejected request throws from `execute()`, the connection stayed claimed, and the next call of the driver waited until its timeout. The bulk context releases the connection in a `finally` now, as the `PooledDriver` does. `MultiDriverTestBase.getMorphiumInstances()` takes the `SingleMongoConnectDriver` into the run with `-Dmorphium.includeSingle=true` (and `single` in `-Dmorphium.driver`), which is how both were found.

#### Warning for an `@Embedded` class that translates camel case inside a class that does not (MOR-014)
An `@Embedded` class with the default `translateCamelCase=true` that sits in an `@Entity(translateCamelCase=false)` (or in an `@Embedded(translateCamelCase=false)`) is stored in snake_case (`file_name`) while its owner keeps its names (`ownerName`). It reads back correctly, which is why it stays unnoticed until a raw query or an update uses the wrong name. The mapper now looks at an entity class once, the first time it is used (Morphium does that for every entity class it finds at startup), and logs a warning that names the owner, the field and the embedded class. Fields behind a List, Set, Map or array are included; `transient`, `@Transient` and `@Reference` fields are not. Nothing about the stored data changes. `ObjectMappingSettings.strictEmbeddedNaming` (default `false`) turns the warning into an `IllegalStateException`. New helper `StoredDocumentKeys.snakeCaseKeys(document)` lists the snake_case keys of a raw document, for tests. To keep camelCase keys, set `translateCamelCase=false` on the embedded class; that changes the stored keys of existing data, so it is not done by the check.

#### `Query.modify()`: `min`, `max`, `mul`, `rename`, `currentDate`, `push` and `addToSet` with `$each` (MOR-007)
The update builder knows the remaining everyday update operators now, with the same rules as `set` and `inc`: Java names are translated, values are marshalled (a pushed element has the shape `store()` writes for an element), a path and its child or one path in two operators are rejected at the call, and `@Version` and `@LastChange` follow every operator but `setOnInsert` (a `min`, `max`, `push` or `rename` only update is a modification and bumps the version).
- `min(field, value)`, `max(field, value)`: BSON order, numbers by value; `mul(field, factor)`: Integer, Long and Double like `inc`, a missing field becomes 0.
- `rename(from, to)`: both names are translated to the stored names; the new name counts as a path of the update, so renaming onto a field that the update sets, onto a child or parent path, or onto itself is rejected at the call.
- `currentDate(fields...)`: the date of the server as a BSON date.
- `push(field, element)`, `pushEach(field, elements[, PushOptions])` and `addToSet(field, element)`, `addToSetEach(field, elements)`. New public type `PushOptions` with `slice`, `position`, `sortAscending`, `sortDescending` and `sortBy(field, ascending)`; the sort field names are those of the stored elements and are used as given.
`$mul` on a field that holds an explicit `null` is refused by MongoDB (code 14), and by the InMemoryDriver since MOR-051; `store()` writes the null of an `Integer` field, so use `unset` first.

#### InMemoryDriver: a command with a value the encoder cannot encode fails like a wire driver (MOR-029)
A raw `update`, `findAndModify`, `insert` or `store` command with a POJO in it (alone, in a List, a Set, an array or a Map) failed on a real MongoDB with `Unhandled Data type` before anything was sent. The InMemoryDriver stored the live Java objects, or, for a Set or a single value, stored them and then failed with a `ClassCastException` out of the driver, which left a half-written document. It refuses the command now, before it changes anything, with the same exception: a `MorphiumDriverException` "Error sending Request: " whose cause is the `RuntimeException` "Unhandled Data type: <class>". The bulk context reports it as the failure of the rejected request. The check asks the `BsonEncoder` itself (`BsonEncoder.requireEncodable`), once per class, so it accepts exactly what the encoder accepts. Everything that Morphium writes goes through the mapper and is not affected; hand-built commands and test fixtures that put a POJO into a document are, and have to serialise it (`mapper.serialize`) as they have to against a real MongoDB.

#### `Query` with `or()` and `nor()` builds the right query object (MOR-067)
`Query.toQueryObject` built the `$or` list and the `$nor` list in the same list variable. A query with `or(A)` and `nor(B)` became `{$or: [A, B], $nor: [A, B]}`, which matches nothing, instead of `{$or: [A], $nor: [B]}`; with an `$and` condition the two lists inside the `$and` were the same list as well. The `$nor` queries get their own list now. A query with only `or()` or only `nor()` was not affected.

#### A repeated operator key no longer drops a predicate when an upsert flattens its `$and` (MOR-037)
`Morphium.simplifyQueryObject` turns a query that consists of one `$and` into a single map, so that the equalities can seed the document of an upsert (used by `Query.inc`, `push`, `pull` and their variants with `upsert`). It merged the branches with `putAll`, so a key that two branches share, such as two `$or` or two conditions on one field (`{k: {$gt: 1}}` and `{k: {$lt: 5}}`), replaced the earlier predicate and the update matched more than the query asked for. Branches that share a key with different predicates keep the `$and` now; branches with different keys, or with the same predicate, are flattened as before.

#### InMemoryDriver: an upsert seeds a single-branch `$or`, and an insert keeps its own copy of the document (MOR-056, MOR-057)
A real MongoDB collapses a `$or` with one branch to that branch, so its equalities seed the document of an upsert like those of an `$and`; the InMemoryDriver ignored it and inserted a document without the field. It seeds them now, also inside an `$and`. A `$or` with several branches and a `$nor` still seed nothing, as on a real MongoDB. The InMemoryDriver also stored the map that the caller passed to an insert: a later update through the driver changed the caller's own map, and a change of the caller's map changed the stored document. A wire driver serialises the document and can do neither. The collection keeps a copy now (with the order of the fields) and the generated `_id` is no longer written into the caller's map. `Morphium.store()` is not affected, the mapper creates a new map per call; raw command users and test fixtures are. With these two tasks the update contract suite has no pinned deviation of the InMemoryDriver left.

#### InMemoryDriver: `$inc`, `$mul`, `$min`, `$max` and `$addToSet` follow the number and comparison rules of mongod (MOR-055)
The update contract suite showed five differences that were silent or failed with an exception from the driver: `$inc` of an int that overflows wrapped around to a negative int (a real MongoDB widens to a long, and to a double if a long overflows), `$mul` of an int by a double failed with a `ClassCastException`, `$min` and `$max` across types (a number against a string) and against an equal number of another type failed with a `ClassCastException`, and `$addToSet` treated 1 and 1.0 as different values and a document with another field order as the same one. Now `$inc` and `$mul` give the result type of mongod (int stays int and widens to long on overflow, anything with a double is a double), a missing `$mul` target becomes zero of the type of the factor, `$min` and `$max` compare in the BSON type order with numbers by value across number types (an equal value of another number type keeps the old one), and `$addToSet` compares numbers by value and documents with their field order. A counter that wrapped silently in a test cannot do so any more. The pins of these cases are removed from the contract suite.

#### `Query.f`: a dotted path is translated up to a List, Map or Object field (MOR-043)
`Query.f("lineItems.label")` took the whole path as written as soon as a segment was a List, a Map or an `Object` field, the translated leading segment included, so the filter looked for `lineItems.label` while the field is stored as `line_items` and an update with `resolveFieldPath` had written `line_items.0.label`. The segments up to and including that field are translated now, the rest is taken as written, so a filter and an update on the same path address the same stored field. An entity with `@AdditionalData` took every path as written; a dotted path is translated now as far as it is known and the free-form rest is kept (a single name was translated before by the field operators and is unchanged). An unknown first segment of an entity without `@AdditionalData` is still rejected.

#### Bulk context: the update requests marshal their values (MOR-047)
The `add*Request` methods of `MorphiumBulkContext` handed their values to the driver as they were, so an embedded object, a Set or an enum in a bulk `set`, `min`, `max` or `push` failed on a real MongoDB with `Unhandled Data type` (the bulk was rejected), and the InMemoryDriver stored the live Java object or failed with a `ClassCastException`. `$set`, `$min` and `$max` take the shape of a whole field, `$push` the shape of an element, as `Query.set` and `Query.push` do, so custom-mapped values such as `java.time` are written like there, too. The numbers of `$inc` and `$mul`, `$unset`, `$currentDate`, `$pop` and `$rename` are unchanged. `addCustomUpdateRequest` still sends the command map as it is.

#### Buffered writer: `set`, `push`, `pushAll`, `addToSet` and `pull` marshal their values, `pullAll` pulls (MOR-046)
For an entity with `@WriteBuffer` on a real MongoDB the buffered writer handed the values of `Query.set`, `push`, `pushAll`, `addToSet` and `pull` to the driver as they were, so an embedded object or a Set failed with `Unhandled Data type` (the bulk of the flush was rejected) and enums and custom-mapped values were stored differently from the synchronous writer. `pullAll` sent a `$push` of every element instead of one `$pullAll`, which grew the list. The values are marshalled on the calling thread with the same update-value walk as the synchronous writer, and the field name is resolved to the stored name, dotted paths included (the buffered writer used the Java name for `push`, `pull` and `addToSet`). The `@WriteBuffer` entity stores what a synchronous one stores. `setInEntity` and the other entity variants of the buffered writer are not changed.

#### `Query.remove` and `Morphium.remove` raise a rejected delete (MOR-065)
The `delete` command reports a statement that the server rejects (an unknown query operator, an invalid collation) in the `writeErrors` of its reply, and a delete that is applied but misses its write concern in `writeConcernError`, exactly like `update`. `Query.remove()`, `Morphium.remove(Query)`, `remove(entity)` and `remove(List)` did not look at the reply. They throw the `MorphiumDriverException` (`getMongoCode()`, `getWriteErrors()`) or the `WriteConcernNotSatisfiedException` now, after the cache was cleared and the post-remove event fired for what was applied; an async callback gets `onOperationError`. The switch `WriterSettings.raiseOnWriteErrors` and `Query.setRaiseOnWriteErrors(Boolean)` apply here, too. The InMemoryDriver reports a query it cannot parse (an unknown operator) in the reply of a `delete` command as code 2, as `mongod` does, instead of throwing an `IllegalArgumentException` out of the driver.

#### `store()` and `storeList()` of an existing entity raise a rejected update (MOR-064)
`store()` of an entity that already exists is an update (a `$set` upsert by `_id`). A rejected one - a violated unique index - was ignored like the other writes of MOR-059; it throws the `MorphiumDriverException` (`isDuplicateKey()`) now, after the cache was cleared. `storeList(list, collection, true)` (continue on error) sends the update unordered and reports every rejected entity as a `FailedStore` (index in the original list, the exception of that entity), the others are stored and get their `postStore` event. `StoreMongoCommand` has an `ordered` flag; the InMemoryDriver reports a rejected statement of an unordered `update` command in the reply (with its index) and goes on, like `mongod`. The switch `WriterSettings.raiseOnWriteErrors` applies here, too.

#### A rejected write is no longer silent (MOR-059)
The `update` command reports a statement that the server rejects (duplicate key, a path below a scalar, `$pull` on a non-array, ...) in its reply and does not fail. Morphium ignored that reply, so `query.set(...)` that violated a unique index returned as if the write had happened. Now `Query.set/unset/inc/dec/push/pushAll/pull/pullAll`, `Morphium.addToSet/currentDate/inc/dec` (also the `Map` variants), `setInEntity/unsetInEntity/push(entity)/inc(entity)/dec(entity)/updateUsingFields`, the versioned `store()` paths and the bulk context throw a `MorphiumDriverException`: `getMongoCode()` is the code of the first error (`isDuplicateKey()` works), `getWriteErrors()` has all of them, and the message names the counts of the reply. Documents that an ordered multi update changed before the error are **not rolled back**. A write that was applied but did not satisfy the write concern throws the new `WriteConcernNotSatisfiedException` (do not retry a non-idempotent update because of it; GitHub #408). Caches are cleared and the post-update events are fired for what was applied before the exception is thrown. Async variants call `onOperationError` (once, never `onOperationSucceeded`).
- A unique index violation on the `store()` of a versioned entity used to surface as a `VersionMismatchException`; it is the `MorphiumDriverException` now. `inc(entity)` no longer says "Update failed" for it.
- The bulk context used to log the rejected request and return a result. Ordered contexts now stop at the first rejected request, unordered ones run every request; then one `BulkWriteException` (`getPartialResult()` has `num_matched`, `num_modified`, ..., `getFailures()` one exception per rejected request) is thrown. The post events fire in any case. The buffered writer reports the error to the callbacks of the failed collection and still writes the others; a buffered write without a write buffer (`size=0`) raises to the caller now.
- **Migration.** There is no global switch: `Query.setRaiseOnWriteErrors(false)` overrides raising for one query (a best-effort upsert that races on a unique index). Callers of `ThrowOnError.throwOnWriteError(reply)` catch `IllegalStateException`; the write methods throw `MorphiumDriverException` themselves now, so `throwOnWriteError` is only needed with the per-query override and for the expectation checks. Internal best-effort writes (the `deleteAt` mark of processed messages) do not raise. Applications that rely on a racing upsert being silent have to handle the exception or ask for the override.
- The InMemoryDriver stops an ordered `update` command at the first statement with a write error, like `mongod`.

#### Writer path and `findOneAndUpdate`: one convention for values (MOR-042)
- A single `@Embedded` value in `findOneAndUpdate` now carries `class_name` and a single `@Entity` keeps its `_id`, like on the writer path (the first version of the
  update-value walk left both out); the declared type of the field is not known to an update, so it always writes `class_name`. That is what makes the members of a `List<Object>` or `Map<String, Object>` read back typed, as they do after `store()`; a single `Object` field reads back as a Map after an update as after `store()`, the `class_name` is not used for it.
- Values are marshalled on the calling thread, before the write is submitted. An invalid value (a map key that is neither a `String` nor an enum, at any depth) throws an `IllegalArgumentException` from
  the call itself (it used to arrive wrapped in a `RuntimeException` from the writer task, or at the callback), fires no update event and is not retried; a collection the caller changes after
  the call (also with a callback or the async writer) is not seen by the write. `@WriteBuffer` entities use the buffered writer on a real MongoDB, which still does not marshal values.
- Enum constants inside Lists and Maps are written by `name()` (they were written by `toString()`, constants with a body failed); this differs only if `toString()` is overridden.
  Typed enum fields are unaffected; for `Object`-typed and `@AdditionalData` values the walk writes the plain name like the top-level enum did before, `store()` writes `{class_name, name}`.
- `null` elements in a list are kept (a `NullPointerException` before), Enum map keys are accepted, nested map keys that are not Strings are rejected on both drivers
  (the InMemoryDriver accepted them, a real MongoDB failed in the encoder).
- A `MorphiumId` inside a container, or as a single value, becomes an `ObjectId` (wire-identical on MongoDB; visible on the InMemoryDriver, where `$addToSet`/`$pull` now match the elements `store()` writes).
- `Set`, other collections and non-primitive arrays reach the InMemoryDriver as lists. `AtomicBoolean`/`AtomicInteger`/`AtomicLong`/`BigInteger` are written by their type mapper.
- `MorphiumWriterImpl.marshallIfNecessary` stays public and overridable and is used by `set`, `pushPull` and `pushPullAll`.

#### `Query.findOneAndUpdate`: the keys of the operator maps are translated to the stored field names (MOR-041)
`Query.f(...)` has always translated Java names, but the update side wrote the key as given: `{"$set": {"expiresAt": d}}` on an entity with
camel case translation created a stray field `expiresAt` next to the real `expires_at`, which is never read back, and `$unset` or `$rename`
on the Java name did nothing to the real field. All operators now resolve their keys (`$set`, `$setOnInsert`, `$inc`, `$mul`, `$min`, `$max`,
`$push`, `$addToSet`, `$pull`, `$pullAll`, `$pop`, `$currentDate`, `$bit`, and also the key of `$unset` and key and target of `$rename`) with the
new `AnnotationAndReflectionHelper.resolveFieldPath(Class, String)` / `resolveStoredFieldName(Class, String)`: a Java name becomes the stored name
(`expiresAt` to `expires_at`, `id` to `_id`, `@Property(fieldName)`/`@Reference(fieldName)` names), a name that is already a stored name stays,
and dotted keys are resolved segment by segment through single `@Embedded`/`@Entity` fields with the naming of each class. Never translated:
`@Aliases` names, unknown keys, positional keys (`$`, `$[]`, `$[x]`, numeric segments), keys starting with `$`, and everything behind a
collection, map, `Object` or `@Reference` segment. Two keys that denote the same field are merged if their values are equal and rejected with an
`IllegalArgumentException` otherwise. A write to an `@Encrypted` field is rejected (a plaintext value would bypass the encryption and break every
read); `$unset` and `$rename` are allowed. Enum constants are accepted as keys.

Kill switch: `ObjectMappingSettings.translateUpdateFieldNames` (default `true`; `false` writes the keys as given), per query
`Query.setTranslateUpdateFieldNames(Boolean)`; the override `false` is also the way to remove a stray field that an earlier version created.
Existing stray fields are not touched and stay in the documents. Consequences to be aware of: `{"$setOnInsert": {"id": x}}` now sets `_id` (and pins the id for an
upsert, so no generated `_id` is added); a `String` for the `_id` of an entity with a `MorphiumId` is not converted; `Query.f` still falls back to the raw string behind
a collection or map segment and for entities with `@AdditionalData`, so a filter and an update on such a path can differ; `Query.set`, `push` and the bulk
context keep their own key handling.

#### `AnnotationAndReflectionHelper`: the default constructor uses a thread safe `realClassCache`
`getRealClass` writes that map on the first use of a class from any thread; it was a plain `HashMap`.

#### Behaviour change: the write buffer count includes a flush in progress (MOR-176)
`Morphium.getWriteBufferCount()`, `getBufferedWriterBufferCount()`, `writeBufferCount()` and the statistics value `WRITE_BUFFER_ENTRIES`
dropped to 0 when the buffered writer STARTED a flush, because the queue leaves the buffer before it is written. A caller that waited for 0
went on while the bulk was still on its way, the callbacks were running and the cache clear after the bulk was still to come; a result it
cached in that gap was cleared a moment later (seen as a flaky `IdCacheTest`, where a flush took longer than the 1.5 s the test helper adds).
The entries of a flush now count until the flush has finished, including callbacks and the cache clear, and also when the flush fails. 0
means: nothing buffered and no flush in progress. Consequences: the count stays above 0 for the whole duration of a flush, so code that
waits for 0 waits longer than before; and a write callback or storage listener of a buffered entity must not wait for 0 itself, because it
runs inside the flush it would be waiting for (nothing in Morphium does). The cache of the type is also cleared before the success callbacks
of a bulk run (and again at the end of the flush), so a success callback of a buffered write means "written and cache cleared".

### Deprecated

#### Heartbeat frequency of the cluster and connection settings, `replicaSetMonitoringTimeout` (#594)
`clusterSettings().setHeartbeatFrequency`, `connectionSettings().setHeartbeatFrequency`, `clusterSettings().setReplicaSetMonitoringTimeout` and their getters are `@Deprecated(since = "7.0", forRemoval = false)`: nothing evaluates the values. Use `driverSettings().setHeartbeatFrequency`. Behaviour and properties are unchanged, so existing configurations keep working.

#### `uuidRepresentation` has no effect and is deprecated (#582, #577)
`driverSettings().setUuidRepresentation` / `getUuidRepresentation`, `MorphiumConfig.setUuidRepresentation` and the pair on `DriverBase` are `@Deprecated(since = "7.0", forRemoval = false)`. The setting was never passed to the encoder: a `UUID` is written as binary subtype 4, also in embedded documents and lists, and subtype 3 is read as Java legacy. The Javadoc that said the value must be set was wrong. Morphium logs one warning per instance for a configured value other than `STANDARD`; existing configurations start as before. The option of the same name in a connection URI is not evaluated either. Tests: `UuidRepresentationTest`, `UuidStoredFormTest` (MongoDB 8).

#### `MorphiumConfig.setDefaultReadPreferenceType(String)` is no longer marked for removal (#577)
It stays in 7.0 on purpose (it throws for an unknown name, the settings method does not), so it is `forRemoval = false` now, as rule 3 of the deprecation policy asks.

#### `DriverSettings#setInMemoryStoresEncodedForm` / `#isInMemoryStoresEncodedForm`, `InMemoryDriver#setStoresEncodedForm` / `#isStoresEncodedForm` (#336, MOR-127)
The switch that restores the stored form of the InMemoryDriver of 6.x (property `driverSettings.inMemoryStoresEncodedForm`, default `true`; `false` keeps the Java objects of a raw command and the narrower check of unencodable values). It is a migration aid for test suites that relied on the old behaviour and is deprecated with `forRemoval = true` from its first release: it exists for the 7.x line and is removed in 8.0. There is no replacement; make the tests expect what MongoDB stores. Instances that share an InMemoryDriver must use the same value.

### Removed

#### The experimental JMS adapter (#573)
- **Breaking:** the package `de.caluga.morphium.messaging.jms` is gone, and `morphium-core` no longer depends on `javax.jms:javax.jms-api`. The adapter was experimental
  and did not work as JMS: the receiver could not read the body of a typed message, queue and topic were swapped, and several settings were dropped silently. This also
  replaces the fix of #540 (delivery delay was refused). Use `MorphiumMessaging`; see item 46 of the migration guide.

#### `SslHelper.createTrustAllSslContext()` (#554, breaking)
The public method that returned an `SSLContext` accepting every certificate is gone from `morphium-core`. It was not deprecated in any 6.x release. Code that calls it does not compile any more: import the server certificate or its CA into a truststore and use `SslHelper.createClientSslContext(truststorePath, password)`; a test that really needs to skip validation writes its own trust manager into its test sources. `setSslInvalidHostNameAllowed` is unchanged. See item 26 of the [migration guide](docs/howtos/migration-v6-to-v7.md).

#### Test dependency `figlet4s-java`, and with it Scala (#560)
`figlet4s-java` only drew the banners in the test logs and pulled `scala-library` 2.13.3 (CVE-2022-36944) and `scala-reflect` into the test trees of `morphium-core` and `poppydb`. The banners are plain log lines now. Test scope only, no effect on users.

#### The deprecated top-level setters and getters of `MorphiumConfig` (#172, breaking)
`MorphiumConfig` holds its values in eleven settings objects since 6.0; the setters and getters on the config itself only passed the call on and are deprecated since 6.3 (`forRemoval = true`). 146 of them are removed: `setDatabase`, `getDatabase`, `setDriverName`, `addHostToSeed`, `setHostSeed`, `setMaxConnections`, `setRetriesOnNetworkError`, `setMongoLogin`, `enableReadCache` and all the others. Call the method on the settings object instead: `cfg.connectionSettings().setDatabase("mydb")`, `cfg.clusterSettings().addHostToSeed("localhost", 27017)`, `cfg.driverSettings().setDriverName("PooledDriver")`. These methods exist since 6.0, so the code can be changed before the upgrade. A chain ends at the settings object now (the old setters returned the config), and eleven methods have another name there (`setReplicasetMonitoring` is `clusterSettings().setReplicaset`, `enableReadCache()` is `cacheSettings().setReadCacheEnabled(true)`, ...). The complete old-to-new table and a way to find the calls: item 18 of [docs/howtos/migration-v6-to-v7.md](docs/howtos/migration-v6-to-v7.md).

Only Java calls are affected. The keys of a properties file, of `fromProperties`, `createFromJson`, `asProperties` and `toString` are resolved from the fields of the settings objects and never went through these setters: all 95 keys of 6.3 are read as before, in all spellings (`maxConnections`, `max_connections`, with a prefix), which `MorphiumConfigPropertyKeysTest` pins. `quarkus.morphium.*` and the Spring Boot `morphium.*` properties have their own mapping and are unchanged.

Still there: `MorphiumConfig.setDefaultReadPreferenceType(String)` stays deprecated, because it is not a pure delegation (it throws for an unknown type name, `driverSettings().setDefaultReadPreferenceType` logs it and keeps the previous value). The top-level members that were never deprecated stay as well (`setCursorBatchSize`, `setUseSSL`, `setSslContext`, `setSslInvalidHostNameAllowed`, `setAuthMechanism`, `setAutoIndexAndCappedCreationOnWrite` and their getters). `setUuidRepresentation` stays too, deprecated now (see below); its getter was a deprecated delegate and is `driverSettings().getUuidRepresentation()`.

#### The legacy wire-protocol opcode classes `OpInsert`, `OpUpdate`, `OpDelete`, `OpGetMore` and `OpKillCursors` (#209, breaking)
The classes for the opcodes OP_INSERT (2002), OP_UPDATE (2001), OP_DELETE (2006), OP_GET_MORE (2005) and OP_KILL_CURSORS (2007) in `de.caluga.morphium.driver.wireprotocol` are gone, with their entries in `WireProtocolMessage.OpCode` (`OP_INSERT`, `OP_UPDATE`, `OP_DELETE`, `OP_GET_MORE`, `OP_KILL_CURSORS`). Nothing in Morphium or PoppyDB used them beyond the opcode registry, and no supported server speaks these opcodes: MongoDB removed them on the server side in 6.0, and the drivers send every command as OP_MSG. `OpQuery` and `OpReply` stay, for the server side of the legacy handshake only: PoppyDB answers the `isMaster` that old drivers and tools send as OP_QUERY with an OP_REPLY. A peer that sends one of the removed opcodes is treated like one that sends an unknown opcode. `WireProtocolMessage.parseFromStream` throws a `MorphiumDriverNetworkException` ("Illegal opcode 2002 (OP_INSERT, a legacy opcode that is no longer supported; ...)") and the connection is closed, as for any network error. PoppyDB consumes the message, keeps the connection open and now answers `{ok: 0, code: 115, codeName: "CommandNotSupported", errmsg: "Unsupported opcode 2002: OP_INSERT is no longer supported. ..."}`; that holds for every opcode it has no class for, also inside OP_COMPRESSED. Before, a message with an unknown opcode was skipped without an answer, so a client that waited for a reply waited for its timeout. The reflection list of the Quarkus extension (`MorphiumProcessor`) names the four remaining classes. Tests: `RemovedLegacyOpcodeTest`, `UnknownOpcodeDecoderTest`, `LegacyOpcodeE2ETest` (which also covers the OP_QUERY handshake over a socket, untested until now); the round-trip tests of the five classes in `OpTests` went with them.

#### `WriterSettings.raiseOnWriteErrors` and its enable/disable methods (MOR-102)
The switch that restored the silent behaviour of rejected writes was introduced with MOR-059 as a temporary migration aid and was announced for removal in 7.0. It is removed before it was ever released: a rejected write raises a `MorphiumDriverException` (or `WriteConcernNotSatisfiedException`, `BulkWriteException`), always. `Query.setRaiseOnWriteErrors(false)` stays as the per-query override for a best-effort write. The property `writerSettings.raiseOnWriteErrors` of a configuration is not read any more.

#### `BigDecimal` fields are stored exactly with `useBsonDecimal128` (MOR-122)
The mapper wrote every `BigDecimal` as a `double`, so precision was gone at write time: `12.34` came back as `12.339999999999999857891452847979962825775146484375` (of 200 random two-decimal values, 191 changed). A precision loss nobody asked for is a defect, not the contract of 7.0 (MOR-140). With `ObjectMappingSettings.useBsonDecimal128(true)` the mapper now writes the exact BSON decimal128 that the raw encoder already supported; the default is `false` in 7.x so existing installations keep the write form they store today, and it flips to `true` in the next major (the switch then becomes the escape hatch). The read path accepts both whatever the flag says: a `BigDecimal` and a decoded `Decimal128` come back unchanged (NaN/Infinity has no `BigDecimal` counterpart and fails the field read with a named reason), and the doubles already on disk keep reading. Values decimal128 cannot hold (huge exponent, more than 34 digits) fall back to the double with a warning instead of failing the write. `BigDecimalRoundtripTest` pins the behaviour: the exact roundtrip, scale-insensitive equality (2.0 and 2.00 are the same number), a mixed collection of old double rows and new decimal128 rows, the out-of-range fallback and the NaN/Infinity read failure.

### Fixed

#### The checks at the start stop when there is no server (#587)
A `Morphium` that is created while its server is not reachable checked the indexes of every entity class against it. With the second chance of #587 each class waited about 6 seconds, minutes with many entities. The check of the indexes, and that of capped collections, ends at the first class that finds no server, with one error in the log.

#### A compressed fire-and-forget write lost its `moreToCome` flag
With compression the driver cleared all flags of the message, so the server answered a `w: 0` write and the answer stayed unread on the connection.

#### Test: `AggregationCountTest` reads its count from the primary (MOR-182)
The test inserted 1000 documents with `WAIT_FOR_ALL_SLAVES` and counted them with `NEAREST`. A majority read from a secondary directly after an acknowledged write may not
see it yet, also with the `j: true` of MOR-202, which covers reads from the primary only (see "WAIT_FOR_ALL_SLAVES" in the developer guide). Measured on a
primary-secondary-arbiter set under load: before MOR-202 4 of 86 counts from the secondary were stale, after it 20 of 113; counts from the primary 2 of 114 and 0 of 87.

#### BsonEncoder: what one value told about its class, and enums in raw maps (MOR-162)
`BsonEncoder.requireEncodable`, which the InMemoryDriver asks before a command changes anything, remembered per class whether a value can be encoded. For `BigDecimal` and
`MongoJSScript` the value decides: after one `BigDecimal` with more than 34 digits every `BigDecimal` was refused (and the other way round, too precise ones passed). An enum in
a raw map or a driver command was written with `toString()` and is now written with `name()` like an entity field; a constant with a body threw `Unhandled Data type`
(see the migration guide, item 49).

#### Query API: `nearSphere(x, y, min, max)` lost the maximum, `polygon(Polygon)` was refused (#401)
On every driver `nearSphere(x, y, minDistance, maxDistance)` (and `nearSphere(x, y, maxDistance)`) sent only `$minDistance`, so the query was not limited. `polygon(Polygon)` sent the rings of the GeoJSON polygon to `$polygon`, which MongoDB refuses; it sends the points of the one ring now and throws `IllegalArgumentException` for more than one.

#### `@Encrypted` lists lost their null elements, and NaN and Infinity could not be read back (#611)
`Utils.writeJson` left out a null element of a list or array (`[1, , 3]`), so `[a, null, c]` in an `@Encrypted` field was read as `[a, c]`. It writes `null` now. Values that 6.x stored are read with their null elements too, because the empty place is still in the text; only a list of a single null cannot be told from an empty one and is read as empty. A non-finite number in an `@Encrypted` list, map, array, embedded object or primitive field made the read fail; it is read as the number now, also from values that 6.x stored (the text is unchanged). The dump of the InMemoryDriver and PoppyDB wrote NaN and Infinity as strings and restored strings; it writes a `java.lang.Double` marker now, which older versions cannot read as a number. Markers in index definitions (a `Date` in a partial filter) are restored too. Closes #611.

#### PoppyDB: no write concern is given up after 100 ms directly after a start or failover (#609)
A new primary had no report of any secondary yet and ended a waiting write, or a commit, after 100 ms although its secondaries were
about to report. With elections the wait now runs until it is acknowledged, its `wtimeout` (default 10 s) or a step down. A replica set
without elections keeps the quick answer; its error message now says that no secondary has reported.

#### PooledDriver: a primary read gets the same second chance as a write (#587)
When the heartbeat evicted the primary (or the only node of a standalone) while a read with read preference `PRIMARY` waited for a connection, the read failed at once. It waits the same short grace as a write now and tries once more. Without a primary such a read waits as long as a write does, at least twice the heartbeat frequency, and reports "No primary node found". Test: `PooledDriverPrimaryReturnsTest`.

#### PooledDriver: `maxConnections` 1 with `minConnections` 0 gets a connection (#586)
A new connection was counted twice against the maximum, so a waiting caller never got the last slot of the pool: with a maximum of 1 and no minimum every operation failed, and against a healthy server the driver kept opening and closing connections until the caller gave up. Test: `PooledDriverPrimaryReturnsTest`.

#### Driver: end of a transaction (#602)
- Error 251 (NoSuchTransaction) is no `MorphiumDriverNetworkException` any more and no longer closes the connection; code and
  `errorLabels` reach the caller as with every server error.
- `commitTransaction` throws `WriteConcernNotSatisfiedException` (label `UnknownTransactionCommitResult`) when the reply carries a
  `writeConcernError`.
- A commit or abort that throws leaves no transaction on the thread.
- A commit without an answer of the server (network failure, lost reply) carries the label `UnknownTransactionCommitResult`.
  The driver does not repeat a commit on its own, on no node: the application decides.
- `abortTransaction` does not throw for 251: the server has aborted the transaction already.
- A transaction without a statement sends nothing (mongod refused the commit of one with 263).
- Commit and abort go to the node that ran the statements.
- A statement refused with `TransientTransactionError` is not sent again inside the transaction.

#### Performance of writes with a watcher (#607)
The InMemoryDriver woke the thread of every watch for every event although it only waits for the end of the stream, and `MorphiumId`
asked the runtime for the process id for every new id. Both are gone; on PoppyDB with 32 clients this regains most of what the ordered
event delivery had cost.

#### Secondaries apply a commit as a whole (#599)
A PoppyDB secondary applied the writes of a transaction one by one: a reader there could see part of it, and a failover could leave part of
it behind. The events of a commit are now published as one block, a replication watch is told their number, and the secondary applies them
in one step under the collection locks before it moves its position. `InMemoryDriver.applyReplicatedCommit` is that step. An old
secondary ignores the marker, an old primary sends none: there the events are applied one by one, as before.

#### Write concern of a commit (#599)
The commit of a transaction was answered at once, and Morphium removed its write concern. PoppyDB now waits for it up to the last write
of the transaction, majority if it names none, also for a repeated commit; a step down ends the wait with 189 and
`UnknownTransactionCommitResult`. A `writeConcern` on a statement inside a transaction is refused (72). `aggregate` with `$out`/`$merge`
and `collMod` wait for their write concern like other writes. The driver sends its `wtimeout` with the commit, and `w` only if one above
1 is configured.

#### PoppyDB: a transaction belongs to the session, not to the connection (#602)
A pooled client sends the statements and the commit of a transaction over any connection. PoppyDB bound the transaction to the connection,
so statements ran outside of it, a commit was answered `ok` without having committed anything, and aborted data stayed visible. The
transaction now belongs to the `lsid` (and its user) and the `txnNumber`. Commit and abort answer as mongod does (251, 225, 256, 117);
a commit of an unknown transaction, for example after a restart, is `UnknownTransactionCommitResult`. A write error aborts the transaction.
A closed connection no longer ends it; `killSessions` (new), a step down and the shutdown do. A transaction lives at most 60 seconds, at
most 32 are open at the same time (246 `SnapshotUnavailable`, retryable). `count`, `listCollections`, `listIndexes`, change streams and
tailable cursors are refused in a transaction with 263. Every transaction is a
copy of the data: starting one respects the reject memory watermark (146 `ExceededMemoryLimit`, `TransientTransactionError`), checked with an
estimate of the copy before it is made; this also holds for transactions of an embedded `InMemoryDriver`. Tests: `TransactionProtocolTest`, `TransactionLimitsTest`, `TransactionPinningTest`.

#### InMemoryDriver and PoppyDB: `findOneAndDelete` and `$merge` are atomic per document (#608)

Parallel `findOneAndDelete` calls (also `findAndModify` with `remove: true`) could return the same document to several clients:
the document was searched and deleted in two steps. Both now happen under one lock. The same gap let parallel `$merge` runs lose
updates of `whenMatched`. MongoDB does neither.

#### Change stream events are numbered and delivered in the order of the writes (#607)
With parallel writes to one document the events could get their sequence in another order than the writes were applied, because the sequence was taken after the collection lock had been released. A PoppyDB secondary then kept an older state of the document for good, without a log line, and a change stream consumer saw the wrong last state. This concerned every kind of write, and drops, renames and index changes as well. The sequence and the history entry are now assigned under the write lock of the collection. In server mode the events are delivered in that order by one thread at a time, after the locks of the write have been released; a write still returns only when its events are delivered. Also: a watch gets no event from before its registration or its resume token, no write runs beside `dropDatabase`, also not one into a collection that is just being created, and in server mode a subscriber whose callback throws has its stream ended with `ChangeStreamHistoryLost` instead of getting the following events. Tests: `InMemChangeStreamOrderTest`, `ReplicationWriteOrderTest`.

If the event of an applied write cannot be built, the streams that would have received it end with `ChangeStreamHistoryLost`, and no
resume from before it is accepted: a replication secondary resyncs instead of continuing without that write.

#### InMemoryDriver: a transaction is applied per document and announced at the commit (#601)
A change stream got the events of a transaction while it was open, also of one that was aborted afterwards (a PoppyDB secondary kept that data), and the commit replaced every written collection as a whole, so every write of another client to it since the start was lost. A transaction now keeps a log of what it changed. The commit applies it document by document, completely or not at all, and emits the events then, in the order of the writes, with a common `lsid` and `txnNumber`; an abort emits nothing. A commit over a write of somebody else (the same document, a unique key, a dropped collection) fails with 112 `WriteConflict` and `TransientTransactionError`. A transaction no longer starts on half of another commit, and a failed statement leaves nothing in it. `drop`, `dropIndexes`, a new index on a collection with documents, inserts into capped collections, user and role commands, `$out` and `$merge` are refused in a transaction with 263. `InMemoryDriver.commitTransaction(Runnable)` checks a precondition under the commit lock and returns the sequence of the last event. Also fixed: a `store` that violates a unique index no longer removes the document it was to replace. Migration guide item 40, `docs/inmemory-driver.md`. Tests: `InMemTransactionCommitApplyTest`.

#### JavaScript code with scope was encoded with a wrong length (#603)
`BsonEncoder` wrote a `MongoJSScript` with a context (BSON type 0x0f) with a one-byte length that left out the length fields and counted characters instead of UTF-8 bytes. The whole document was unreadable for a server and for `BsonDecoder`. It is written as int32 total length, string, scope document. Tests: `BsonEncoderCodeWithScopeTest`, `JavaScriptWithScopeStoreTest`.

#### Stored numbers are read as their value or refused (#589)
`BigIntegerTypeMapper` read a number that another client had stored as hexadecimal digits: 31 came back as 49, without a hint, and 31.0 raised a `NumberFormatException`. A number is now read as its value (a fraction, NaN and an infinity are refused); a String and the `{type, value}` document are still hexadecimal. `SingleValueMapper` wrapped or truncated a number that did not fit the component and could not read a record with a `short`, `byte`, `float` or `char` component; it converts them and refuses what does not fit. A `double` or `float` component rounds a decimal number as usual and refuses an integer it cannot hold exactly. `CharacterMapper` read 1.5 as the character 1, `InstantMapper` and `LocalDateTimeMapper` dropped the fraction of their stored members, `ByteMapper` raised a `ClassCastException` for the Integer that the decoder delivers. Plain `int`, `long`, `short` and `byte` fields, container elements, map values and record components were truncated or wrapped around in the same way (3000000000 was read into an `int` as -1294967296, 1.5 as 1, and a `List<Integer>` could keep an unconverted `Long`); they raise now, with the field, the class and the value in the message, and `float`/`double` targets refuse a finite number that would become an infinity. Messaging: a stored message that cannot be read (for this or any other reason) no longer stops the delivery of the others in any implementation, nor makes `start()` fail; it stays in its collection, is logged as an ERROR with collection and `_id` (the cause, which can quote content, on DEBUG only), and is tried again after a minute. Migration guide, item 36. Tests: `MapperNumberBoundsTest`, `PlainFieldNumberRangeTest`, `UnreadableMessageTest`.

#### `findOneAndDelete` was answered from the read cache (#605)
On a `@Cache` entity with a cached read of the same filter no `findAndModify` was sent: the cached document was deleted by id. Two clients could both get the same document, a query on another collection deleted from the default collection, and a cached empty result hid a new document. `findOneAndDelete` now always goes to the server and neither reads nor fills the read cache. For the same reason `@CreationTime(checkForNew = true)` (which could make an existing document look new, so that `store` failed with a duplicate key) and orphan removal (which compared with the cached instance and then removed nothing) now read from the server.

#### The JCache implementation filled and cleaned the id cache unlike the default cache (#592)
With `MorphiumCacheJCacheImpl`, `idList()` on a `@Cache` entity threw `IllegalArgumentException`, a read with a projection put incomplete entities into the id cache, a newer read did not replace an id cache entry, and the veto of a `CacheListener` did not stop the fill. In both implementations `removeEntryFromCache` threw when an `idList()` result was cached.

#### `findById` could return the document of another collection from the read cache (#588)
The id cache is keyed by class and id only. It was filled by reads of any collection and asked by `findById` for any collection, so `findById(type, id, "other")` returned the document of the default collection, and after a read of another collection `findById(type, id)` returned that one. The same happened after a dynamic `NameProvider` changed the default collection. The id cache is now read and filled only for the default collection of a class that uses the `DefaultNameProvider` (`Morphium.usesIdCache`). Also fixed: the default cache never expired cached `idList()` results.

#### `updateUsingFields` writes references correctly and calls its callback (#606)
A `@Reference` field written with `updateUsingFields()` got the id of the entity itself; lists and maps of references could not be written. Both writers now use the code of `store()` (`marshallReference`): single, list, map and lazy references, `null`, and referenced entities that are not stored yet (stored with `automaticStore`, refused otherwise). A callback passed to `updateUsingFields()` was never called; it is now called exactly once, on success and on error, by the direct and the buffered writer, so a direct write with a callback runs asynchronously (item 41 of the migration guide). The array of field names passed in is no longer changed. Test: `UpdateUsingFieldsReferenceCallbackTest`. **If you changed references with `updateUsingFields()`, check those documents:** they hold the `_id` of the document itself.

#### Entity fields of the type `org.bson.types.ObjectId` work (#581)
7.0 could not store a field of the type `ObjectId` ("Object is no entity: ObjectId"), could not read one back (the drivers hand out a `MorphiumId`) and returned `null` for the whole entity when its `@Id` was an `ObjectId`. An `ObjectId` is now stored as a BSON ObjectId in a field, as `@Id`, as element of a list, set or array, as map value, in embedded documents and records, and read back by the declared type; `Object` fields and untyped lists and maps behave as before. `@Reference` to and queries for such entities, `idList()` and `@Encrypted ObjectId` work too. A mapper that the application registered for `ObjectId` still wins. A hex String is still not converted for an `ObjectId` field. The Java serialization blobs that 6.x wrote for an `ObjectId` are read, also while serialization is switched off, by a filter that accepts nothing else. `SerializedBlobs.apply()` converts them to BSON ObjectIds without `allow(...)`, together with other blobs, and `report()` names them `org.bson.types.ObjectId`; it refused every collection that contained one. A blob as `_id` is still refused. `idList()` now returns the ids in the type of the `@Id` field. `InMemoryDriver.dump(morphium, ...)` no longer registers a mapper for `ObjectId` in the mapper of the `Morphium` instance (it stayed registered after the dump) and writes the dump without it. Tests: `ObjectIdFieldTest`, `InMemDumpObjectIdTest`.

#### The drivers ignored members with priority 0 (#598)
mongod reports data-bearing members with priority 0 in `hello.passives`, not in `hello.hosts`, and the drivers read `hosts` only: `PooledDriver` and `SingleMongoConnectDriver` did not add such a member, dropped it from the host seed on the word of the primary (with a warning that it is not part of the replica set anymore), sent no reads to it and did not count it for `WAIT_FOR_ALL_SLAVES`. Both now go by `hosts` and `passives`. Secondary reads can reach priority 0 members from now on, as with the official drivers; hide a member that should serve none (migration guide, item 33). Delayed and hidden members are in neither list and are handled as before. `HelloResult` has the new property `passives`. Tests: `PassiveMemberStubServerTest`.

#### PoppyDB: a write concern was silently skipped around a change of the primary (#597)
A new primary answered `isWritablePrimary` before its replication coordinator existed, so a `w > 1` write in that window was answered as a plain success without waiting for any secondary. The same happened when the node stepped down between applying the write and starting the wait. Every leadership now has a coordinator of its own, present before the node counts as leader and closed when the leadership ends, so a wait of an earlier leadership can no longer be acknowledged by progress reported in a later one. A `w > 1` write in a set of more than one member that can no longer be confirmed is answered at once with `writeConcernError` 189 (`PrimarySteppedDown`); `ok` stays 1, the write was applied.

#### A `wtimeout` longer than `maxWaitTime` takes effect (#596)
The driver waited `maxWaitTime` (default 2000 ms) for every reply. A write whose write concern could take longer on the server was abandoned before the server answered: the caller got `MorphiumWriteStateUnknownException` (a bulk context: `MorphiumDriverNoReplyException`) and the connection was closed, instead of `WriteConcernNotSatisfiedException`. For a write sent with `wtimeout > 0` and a `w` that is not a number up to 1, `SingleMongoConnection` now waits `maxWaitTime + wtimeout`. Unchanged: `wtimeout` 0 or missing, `maxWaitTime` 0 (no limit), writes in a transaction (no write concern is sent) and calls with an explicit timeout. A consequence: a host that goes silent without closing the connection can hold such a write for `maxWaitTime + wtimeout`; with `SingleMongoConnectDriver` the other callers of its one connection wait as well and give up after `5 * maxWaitTime`. Tests: `WriteConcernReplyDeadlineTest`, `WriteConcernTimeoutClientWaitTest` (PoppyDB).

#### PoppyDB: a secondary acknowledges writes only after its initial sync (#600)
At the registration of its change stream watch a secondary takes over the current sequence of the primary as its resume point, before the snapshot is copied. It reported that sequence as progress, so writes with `w: 2` or `w: "majority"` were confirmed while the secondary was still empty, during the first sync as well as during a resync. Nothing is reported now before the sync is complete. Test: `ProgressReportDuringInitialSyncTest`.

#### `Query.tail()` ends its cursor cleanly (#591)
After a callback had ended the tailing with a `MorphiumAccessVetoException`, `tail()` still sent a `getMore`, and the connection went back to the pool with an unread reply. It now sends nothing more, kills the cursor and returns. The cursor is also killed when the callback or the mapping of a document throws something else, and a cursor id 0 ends the tailing without a `getMore`.

InMemoryDriver: a `getMore` of a tailable cursor that times out answers an empty batch with the same cursor id, as mongod does (it answered id 0, and `tail()` never ended and got no further documents), and `killCursors` ends the watch behind the cursor.

#### Buffered writer: it writes what the direct writer writes, only later (#590)
For a `@WriteBuffer` class on a MongoDB connection the write methods that take a `Query` dropped most of what the query and the direct writer carry.
- Collation, array filters and the sort of a single `inc` are sent; `UpdateBulkRequest` has `collation`, `arrayFilters` and `sort`, `DeleteBulkRequest` has `collation`, in all drivers. The bulk context hands the collation and the array filters of its queries on.
- The filter is taken on the calling thread, with copies of the maps and lists: a query, field map or field array that is changed after the call does not change the write.
- `remove` fires `preRemove` on the calling thread before the filter is taken: a listener that narrows the query keeps its effect, a veto reaches the caller and nothing is queued (it failed the whole bulk of the flush).
- An upsert of `set`, `pushPull` and `pushPullAll` sets `@CreationTime` with `$setOnInsert`. Unlike the direct writer it does not write the fields of the filter again when the document exists.
- `$currentDate` and other operators inside `set()` work, `inc`, `unset` and `pop` translate dotted Java paths, and `pushPullAll` sends one request with `$each`, so an empty list creates the field and an upsert without `multiple` cannot hit different documents.
- InMemoryDriver and PoppyDB: the `sort` of an update statement is honoured (it was ignored); with `multi: true` it is refused with code 9, like on mongod. Bulk requests of the InMemoryDriver use their collation and array filters.

#### PoppyDB: `shutdown()` ends in bounded time (#574)
`PoppyDB.shutdown()` waited for its Netty event loop groups without a limit, so one hanging event loop thread kept it (and the process) from ending. It now waits 10 s for both groups together, then logs a WARN with the stack traces of the threads still alive and goes on with the remaining steps; writes still in flight in those threads may be acknowledged and lost. The event loop threads are daemon threads now. A follower also no longer takes 5 s to stop: the delayed replication liveness probe is dropped on shutdown instead of waited for. Tests: `ShutdownBoundedTest`.

#### PoppyDB: `explain` of a `delete`, `update`, `findAndModify`, `distinct` or `mapReduce` names the collection
The namespace in the answer was the text of the whole wrapped command (`db.{delete=coll, deletes=[...]}`), and the plan was looked up for a collection of that name.

#### `Settings.equals` answered `true` as soon as one field was identical (#577)
The comparison ended with `true` at the first field both objects held as the same instance (a shared enum, a small number, `null` on both sides), so two settings objects for different databases, hosts or logins were equal while their hash codes differed, and so were the `MorphiumConfig`s that hold them. All fields that are not `@Transient` are compared now. `@Transient` fields (keys, provider and messaging classes, `SSLContext`, cache, writers, the read preference object) stay out of `equals` and `hashCode` on purpose; the Javadoc says so. Code that relied on two different configurations being equal behaves differently. Tests: `SettingsEqualsTest`.

#### The encryption settings were not read from properties or JSON, and a copy lost the keys (#577)
`encryptionSettings()` was not in the list of settings objects `MorphiumConfig` reads and exports, so `credentialsEncrypted`, the two keys and the two provider classes could only be set in Java. They are read from properties, JSON and a resolver now, and `messagingClass` can be given as a class name. **Behaviour change:** entries such as `credentials_encrypted` or `credentials_encryption_key` that were ignored so far take effect, and a wrong class name stops the start with an exception that names the key and the class. A value of the wrong type for `sslContext`, `cache`, a writer or `defaultReadPreference` is an `IllegalArgumentException` that names the key (before: a raw one of `Field.set`). `asProperties()` and `toJson()` contain `credentialsEncrypted` and non-default provider class names, never the keys. `createCopy()` and `Settings.copy()` lost every `@Transient` setting (keys, classes, `SSLContext`, read preference tags); they carry them now, except the cache and the writers. `reconnectToDb` and the JMS connection factory use `createCopy()`, so they keep the providers, `credentialsEncrypted` and the `SSLContext`; the login passed to the factory stays plain text. See item 30 of [docs/howtos/migration-v6-to-v7.md](docs/howtos/migration-v6-to-v7.md). Tests: `EncryptionSettingsConfigTest`, `SettingsCopyTest`, `ReconnectKeepsConfigTest`, `MorphiumConfigPropertyKeysTest`.

#### Read cache: queries with different value types no longer share an entry (#579)
The cache key was built with `toString()` of the query, so `eq("1")` and `eq(1)` on an `Object` or `Map` field, `null` and `"null"`, an id and its hex String, patterns with
different flags, or `in(["a, b"])` and `in(["a","b"])` shared an entry and the second query got the documents of the first. The key now carries the type of every value. Numbers
of the same value still share an entry, as the server compares them across types. A query with a value of a type the key does not know is stored, but never found again.
The key text changed, its method signatures did not.
- A projection is left out of the key only if it includes exactly the fields of the class: an exclusion such as `{_id: 0, ...}` or a projection operator shared the entry of the
  full query. An entity read without its id is no longer a `NullPointerException` when it is cached.
- Behaviour change: `asMapList()` does not use the read cache any more. It threw `Object has no id defined` for a `@Cache` entity, and with a projection it kept returning the old
  documents after a write.

#### Behaviour change: a query with `overrideDB` reads and writes that database, in every operation (#580)
`asList`, `get`, `asIterable`, `asMapList`, `idList`, `complexQuery` and `tail` read the configured database (while `countAll` counted in the other one), and `delete`, `set`, `inc`,
`unset`, `push`, `pull`, `explainRemove` and `Morphium.distinct(key, query)` wrote or read the configured database, too: `query.overrideDB("other"); query.delete()` deleted in the
default database. All of them use the database of the query now, also the buffered writer of a `@WriteBuffer` class (`UnresolvedWrite.getDatabase()` names it), and `q()` keeps the override.
- A query for another database does not use the read cache: the cache key has no database, and `findOneAndDelete` answered from the cache deleted by id in the configured one.
- No index and capped creation for such a write: both work on the configured database only.
- `MorphiumBulkContext` and `Aggregator.match(query)`/`matchSubQuery(query)` work on the configured database and refuse a query for another one with an `IllegalArgumentException`
  (they ignored the override).
- Entity based calls (`store`, `delete(entity)`, `reread`, `set(entity, ...)`, `@Reference`) still use the configured database: an entity that was loaded with an override and
  stored again is written into the configured database.

#### Behaviour change: every update method of both writers sets `@LastChange`, in the form `store()` writes (#583)
The buffered writer of a `@WriteBuffer` entity set no `@LastChange` in any of its update methods (`updateUsingFields`, `set`, `inc`, `pop`, `push`, `pull`, `pushAll`, `unset`); it does now,
with the same code as the direct writer. What changes:
- The value has the type of the field: `long`/`Long`, `Date`, `LocalDateTime`, `Instant`, or a `String` formatted with the `dateFormat` of the annotation. The direct writer wrote a
  `long` into a `LocalDateTime` field (the entity could not be loaded afterwards) and ignored `dateFormat`. Any other field type is refused with an `IllegalStateException`.
  `store()` writes an `Instant` too now, it wrote `null`.
- `updateUsingFields` needs the annotation on the field only (it also needed it on the class), works for `Date` and `String` fields, honours the switched off auto values, and gives the
  entity the value it writes. The automatic value wins over the value in the entity, as with `store()`.
- A field that the update names itself (`inc`, `unset`, `set`, ...) is left to the caller: `inc` or `unset` on a `@LastChange` field failed with a path conflict (code 40).
- `unset(entity, field)` and `pop(entity, field)` of the direct writer set it (it was added to the update after it had been sent).
- The auto value switch of the calling thread decides, also for a write with a callback (the direct writer asked the thread that ran the write).
- Buffered writer: `set(entity, collection, ...)` writes to that collection (it wrote to the default collection of the class), and `pop` sends `1`/`-1` (it sent a boolean, which is
  rejected).

#### Mapper: `LocalDate`, `LocalTime`, `Timestamp`, `AtomicLong` and `AtomicInteger` read every number type (#578, behaviour change)
A document written by mongosh, by another driver or by a raw update can hold an int32 or a double where Morphium wrote an int64, and reading it raised a `ClassCastException`. The five mappers now read any number. A number that does not fit the target (a fraction, NaN, an infinity, outside the range) raises `IllegalArgumentException` ("The number 1.5 is no epoch day"), like the `Short` mapper does; nothing is truncated or wrapped around. For an epoch day or a nano of day outside the range of `java.time` that replaces the `DateTimeException`. A value that is no number (a string, a `Date` for a `Timestamp` field) raises the `ClassCastException` as before. What is written is unchanged. Test: `MapperNumberTypesTest`.

#### `AtomicLong` elements of a list or map are no longer truncated to int (#578, behaviour change)
The type conversion built an `AtomicLong` from the int value of the stored number: a `List<AtomicLong>` holding 3000000000 was read as -1294967296. It wrapped an `AtomicInteger` in the same silent way. It now follows the refusal rule of the mappers above: a value that was read as a wrapped or truncated number before (3000000000 or 1.5 for an `AtomicInteger`, 1.5 for an `AtomicLong`) now raises an exception.

#### PooledDriver: a write no longer fails when the evicted primary comes back under the same name (#487)
A caller that waited for a connection while the heartbeat evicted the primary waited for a successor with another name. With a single member replica set the restarted node always has the same name, so the caller sat out the grace beside a healthy primary and failed with "Host ... was removed while waiting for a connection (failover?)". The same host is accepted now once it has answered since the eviction, and a primary that has no host entry is no longer borrowed from. Still one retry and the same grace; if that retry fails on the same host, or the new primary is gone again before the borrow, the caller gets the network error of the eviction with the second failure as suppressed exception. A caller (write or read) whose host was evicted and added again within 100 ms no longer waits for the whole `serverSelectionTimeout` on the pool of the removed host. Tests: `PooledDriverPrimaryReturnsTest`.

#### PooledDriver: with `minConnections = 0` the driver finds the primary again after an eviction (#487)
The heartbeat sends a hello only over a pooled connection or while creating one, and with a minimum of zero it created one only for a waiting borrower. After the host was evicted the pool was empty and callers waited for a primary that nobody looked for, so every write failed with "No primary node found" although the node was back. While the replica set has no primary, or a host has never answered, the heartbeat now opens one connection to say hello; it is closed again, so a minimum of zero still keeps no connection. Tests: `PooledDriverPrimaryReturnsTest`.

#### InMemoryDriver / PoppyDB: one too deeply nested dump file ended the restore of a directory
A `StackOverflowError` while a dump file was read was not caught, so the following files were not restored. The database is now reported as failed like for any other error, and the others are restored.

#### PoppyDB: a too deeply nested document was answered with silence or an error without code
A reply that the encoder could not write, for a document stored by an older version, was dropped and the client waited until its timeout. It is now answered with code 15 and one log line, the same for a command that overflows the stack while it reads such a document.

#### InMemoryDriver / PoppyDB: a very long dotted path could exhaust the heap
The work on a dotted path grows with the square of its length: a path of some 20000 segments, a message of 40 KB, ended in an `OutOfMemoryError` with `-Xmx1g`. Such a path is now refused.

#### InMemoryDriver / PoppyDB: a refused `$out` emptied its target
`$out` removed the content of the target before it wrote the result, so a result document that was refused (too large, code 10334, or too deeply nested, code 15) left the target empty. All result documents are now checked first, and a refused `$out` keeps the old content.

#### InMemoryDriver / PoppyDB: a small message could create a document that made its collection unreadable
A dotted path (`$set: {"a.a.a...": 1}`), `$rename` below a long path or an aggregation pipeline could create a document of thousands of levels from a message of a few KB. It was stored, and everything that walked it later overflowed the stack: a later `find` on the collection got no answer. Writes are now checked for the nesting depth.

#### PoppyDB: a deeply nested message left the client without an answer and wrote a stack trace to the log, before the login (#585)
A message with some thousand nested documents or arrays overflowed the stack of the BSON decoder. The client got no answer, and each such message wrote about 80 KB of stack trace to the log. No login was needed, so any client that could reach the port could fill the disk. The decoder can be given a nesting limit now: PoppyDB accepts 200 levels in a request, like mongod, and answers more with code 15 (`Overflow`) on a connection that stays usable; a too deep OP_QUERY closes the connection. The limit is for requests only: clients and replication read deeper documents as before. Two related cases are fixed as well: the error answer to an unparsable message (code 22) was never sent, and an unparsable OP_QUERY left the client waiting (the connection is now closed). A message compressed twice closes the connection now: the second unpacking had no size limit. Every refused message is logged in one line. Tests: `BsonDecoderNestingTest`, `BsonNestingWireE2ETest`, `StackOverflowBackstopTest`.

#### PoppyDB: a follower's peer connections no longer log a daily "Connection error" (#502)
A node that had been leader or candidate once kept one connection per peer for the rest of its life. The server closes idle sockets after its idle timeout, and the driver's own heartbeat, set to one day because it could not be switched off, probed the dead socket once a day and logged an ERROR with a stack trace. `SingleMongoConnectDriver` now has `setHeartbeatEnabled(false)` (default: on; `PooledDriver` is unchanged): no heartbeat is scheduled, and `getConnection()` redials a connection known to be dead itself and throws if that fails. The election client uses the switch and closes peer drivers that were not used for 60 s; they are dialed again on demand. A request that is in flight when `stop()` or that cleanup closes its driver may revive the driver for the duration of the request; it closes it again when it ends. A `close()` that arrives while a `SingleMongoConnectDriver` is connecting now wins: the connect fails and leaves no socket open. A driver `connect()` that fails because of a heartbeat frequency of 0 or less no longer leaves its socket open. No wire change, so a replica set can be upgraded node by node. Tests: `SingleMongoConnectDriverDeadStateTest`, `ElectionNetworkClientIdleEvictionTest`, `ElectionNetworkClientReconnectTest`.

#### InMemoryDriver / PoppyDB: concurrent writes into a restored or newly created database could lose a collection
The `create` command and `setDatabase()`, which every restore of a dump goes through, stored the map of a database as a plain `HashMap`. That map is shared by all collections of the database and is not covered by the collection locks: while one thread created a collection, another one could get a `NullPointerException` or lose the collection it had just created. The map is a `ConcurrentHashMap` now, whoever creates the database, and `create` no longer replaces a collection that a concurrent write has just made.

#### An over-long database name no longer aborts the whole dump pass (#551)
A database name long enough to exceed the file-name limit made `dumpAllToDirectory` throw "File name too long" and end the pass, so the remaining databases - and in PoppyDB the change-stream sequence state - were not persisted. Such a name is now refused as an unsafe dump file name, logged at ERROR and listed in `getLastDumpSkippedDatabases`; the remaining databases are still dumped. A write failure of one database likewise leaves the remaining databases dumped, but after the loop `dumpAllToDirectory` throws an IOException naming the failed databases with the first cause attached. In PoppyDB the sequence state is persisted in a `finally` block even then.

#### Read cache: one lookup per read, no null answer when a clear races the lookup (MOR-207)
The read cache was asked twice for every query: `isCached(...)` followed by `getFromCache(...)` in `Query.asList()`, `asMapList()`, `idList()`, `get()`, `findOneAndDelete()`, the deprecated `complexQuery(...)` and `Morphium.listCollections()`, and two `getFromIDCache(...)` calls in `Morphium.findById()`. A clear between the two calls made the second call return null, so the query methods that promise a list returned null (callers got a `NullPointerException`), `listCollections(pattern)` threw a `NullPointerException` itself, `get()` and `findOneAndDelete()` answered "nothing matched" (the document was not deleted) and `findById()` answered null for a document that exists. Each call site reads the cache once now; a cached empty list stays a hit, and the statistics count one hit or one miss as before. The caches themselves read the entry into a local: `MorphiumCacheJCacheImpl.getFromCache()` called `get(k)` twice under a lock that `clearCachefor()` and the housekeeping do not take, its `getFromIDCache()` called `containsKey(id)` and then `get(id).getResult()`, and `MorphiumCacheImpl` read its maps several times per lookup (its `isCached()` repeated the reads behind a catch-all); the id cache methods and the remove methods use local map references as well, and `MorphiumCacheImpl.removeEntryFromCache()` no longer throws a `NullPointerException` for a type without an id map or a result map (for example after `resetCache()`). Null keys answer false or null in both implementations, and `listCollections()` with a null pattern bypasses the cache (it passed a null key before; `isCached()` of the default cache hid the exception, the `containsKey(null)` of the JCache behind `MorphiumCacheJCacheImpl` threw). Clearing a type can come from `clearCachefor()` on a writer thread (`clearOnWrite`) or from `Query`, from both cache synchronizers, from the `CacheHousekeeper` (timeout and max entries), from `resetCache()` (result map only) and from `Morphium.close()`; in the JCache implementation from `HouseKeepingHelper.housekeep()` and `clearCachefor()` (its JCache expiry listener is not registered). An entry cleared after the lookup may still be returned once; that is unchanged. With a user-supplied JCache a miss now costs a `get` instead of a `containsKey`. Tests: `CacheLookupRaceTest`.

#### `@WriteSafety(level = WAIT_FOR_ALL_SLAVES)` sends `j: true` on a replica set, so the entity's own majority reads see the write (MOR-202)
`Morphium.getWriteConcernForClass` turned `WAIT_FOR_ALL_SLAVES` on a replica set into `w: <reachable members>` and took `j` only from `waitForJournalCommit` (default `false`). `@Entity` reads with read concern `majority` by default, and with `writeConcernMajorityJournalDefault: true` (the mongod default) the majority commit point follows the journaled optime, so it moves after the `w: N` acknowledgement: a majority read directly after the acknowledged write could miss it, even on the primary. On a local primary-secondary-arbiter set, 1000 rounds of `store()` followed at once by `countAll()` gave 70, 73 and 88 stale counts with `{w: 2}` and 0 in five runs with `{w: 2, j: true}`. The write concern of such an entity now has `j: true` when the driver reports a replica set, the backend has a journal (`MorphiumDriver.hasJournal()`) and is not CosmosDB, in both branches (the numeric `w` and the `w: "majority"` of a one-member set), whatever `waitForJournalCommit` says. **Behaviour change:** writes of such entities now wait for a journal sync on the counted members (a write with `j: true` makes WiredTiger sync its journal instead of waiting for the next periodic flush, so the cost is that of the disk sync). On the same local set 2000 single stores took 1.0 to 2.2 s before and 28 s after (about 14 ms per write), which is about as slow as `MAJORITY`; an application that stores such entities one by one in a tight loop will notice, bulk writes pay the wait once per batch. What is promised is read-your-writes for majority reads from the primary while the reachable data-bearing members are at least a majority of the data-bearing voting members; a larger set reduced below that (primary-secondary-arbiter with the secondary gone: `w: 1, j: true`) still does not move the majority commit point, and a majority read from a secondary directly after the write may still miss it (no `afterClusterTime`). Covered are the entity writes routed through `getWriteConcernForClass(Class)` (store, insert, update, delete, findAndModify, typed bulk, buffered writer), outside a transaction; transactions, `createBulkRequestContext(String collection, ...)`, index, drop and admin commands are as before. Unchanged: every other level (`MAJORITY` already waits for the journal of a majority with `writeConcernMajorityJournalDefault: true`; `WAIT_FOR_SLAVE` keeps `w: 2` without `j` and with it the same gap), a standalone (`w: 1`, no implied `j`), the InMemoryDriver and PoppyDB (no journal, no implied `j`, and no MOR-111 warning for a flag the annotation did not ask for). Known limit: `hasJournal()` is derived from the backend type, so a mongod on the in-memory storage engine is not detected and now answers every write of such an entity with a `writeConcernError` (code 2); use `MAJORITY` there. New accessor `WriteConcern.isJ()`. Tests: `AllSlavesImpliesJournalTest` (derivation on every driver and with a stub topology, the `writeConcern` of the insert as the profiler of a MongoDB replica set recorded it, 1000 store-then-count rounds on a set with two data-bearing members).

#### `Query.get()` no longer answers a later `asList()` of the same query with one document (MOR-203)
On an entity with `@Cache(readCache = true)` (not on the InMemoryDriver, where the read cache is off), `get()` built its cache key with the limit of the caller, executed with limit 1 and stored the one-element list under that key - the key `asList()` of the same query uses. `q.get()` followed by `q.asList()` (same filter, sort, projection, collection, skip, limit and collation) returned one document although several matched, for every limit of the caller (`limit(5).get()` then `limit(5).asList()` returned one, not five). `get()` now warms and reads the limit-1 entry instead of the caller-limit entry: it shares it with `limit(1).asList()` of the same query, which holds the same document. Results are correct; the cache statistics change: unless the limit of the caller is 1, a `get()` after an `asList()` of the same query was a hit (`CHITS`) and is now a miss that executes a find with limit 1, and `get()` adds a cache entry of its own. The key format is unchanged. `get()` also no longer changes the query object: it set `limit(1)` on it and restored the limit afterwards, so the limit stayed 1 when the command threw, and a second thread using the same query object (`get(callback)` runs `get()` on the executor) saw limit 1 in `asList()` and in `getCacheKey(q)`; the limit 1 is now set on the find command only. `getById`, `get(callback)` and `Morphium.findById` (on a miss of the id cache) delegate to `get()` and are fixed with it. Tests: `GetAsListCacheKeyTest`.

#### The query cache key contains the collation (MOR-200)
`MorphiumCacheImpl.getCacheKey(Query)` and `MorphiumCacheJCacheImpl.getCacheKey(Query)` built the key without `Query.getCollation()`, so a cached query without a collation answered the same query with `{locale: "en", strength: 2}` and the other way round; on an entity with `@Cache`, `findOneAndDelete()` without a collation could delete the wrong document from the collated cached list. `Utils.getCacheKey` has an overload taking the wire map of `Collation.toQueryObject()`; a null or empty collation adds nothing, so existing keys are unchanged. The collation part is ` collation:{key=value,...}` with the keys sorted and the values through `String.valueOf`; for `idList()` the ` idlist` suffix stays last. `MorphiumCache` has a default method with the collation as an eighth argument that delegates to the seven-argument key and appends the collation part, so an implementation outside this repository keeps compiling, but it must include the collation in its own `getCacheKey(Query)`, which the query call sites use. The deprecated `complexQuery(...)` passes its collation to the new overload. Tests: `CacheKeyCollationTest`.

#### `Query.getFindCmd()` sends the collation of the query (MOR-200)
`getFindCmd()` built the find command without the collation, so `get()`, `idList()`, `asMapList()`, `asMapIterable()`, `explain()`, `getCursor()` and the `QueryIterator` behind `asIterable()` ignored `Query.setCollation(...)` on every driver, while `asList()` sent it. The command now carries `Doc.of(collation.toQueryObject())` when a collation is set. Tests: `CacheKeyCollationTest` (the four command rows run on the InMemoryDriver and on MongoDB).

#### InMemoryDriver, PoppyDB: remaining collation gaps closed (MOR-197)
`Collation.toQueryObject()` now emits the wire values (see Changed above), so the typed driver overloads and the typed aggregation run on the InMemoryDriver without a `ClassCastException`: `count(db, coll, query, Collation, rp)`, `initIteration`/`nextIteration` with a collation, direct `mapReduce(..., Collation)`, `InMemAggregator.collation(Collation)` for a leading `$match`, a later `$match`, `$sort` and the Morphium `createAggregator` path (whose `$expr` evaluation now honors the collation as well). `distinct` merges its values under the collation recursively (Strings through the collator, lists element-wise, maps by value) and keeps the first value in scan order, as mongod does; without a collation (and for the simple/empty collation) it stays binary. `runCommand(MapReduceCommand)` passes its collation to the query. The collation handling of an empty map and of `{locale: "simple"}` follows mongod: both compare binary and may use an index again (`explain` reports `IXSCAN`), while `{locale: "simple"}` returns no collator whatever other options it carries. `QueryHelper.getCollator` reads `strength` as any `Number` or `Collation.Strength` and `caseFirst` as text or enum. Known gap of the collated `$expr`: it covers only top-level `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$cmp`, `$and`, `$or` and `$not` on String operands; everything else inside `$expr` (`$cond`, `$switch`, arrays, sub-documents, set operators, ...) is still compared binary. Options the Java collator does not apply remain ignored: `caseLevel`, `numericOrdering`, `alternate`, `maxVariable`, `backwards`, `normalization` and `caseFirst` `LOWER`/`OFF`; a non-empty collation without a locale still gets the ROOT collator instead of being rejected. Tests: `InMemCollationGapsTest`, `InMemCollationIndexLookupTest`, `InMemIdIndexOnlyLookupTest`, `CollationTest` (all methods now run on the InMemoryDriver too).

#### InMemoryDriver, PoppyDB: a query with a collation is answered by the scan, not by an index (MOR-196)
On a collection with a second index, the index lookup ignored the collation of the query: the index compares its keys binary, the matcher applies the collation afterwards and cannot bring back the documents the prefilter left out. With `{locale: "en", strength: 2}` over `s` in "A", "a", "b", `{s: "a"}`, `{s: {$in: ["a"]}}` and `{s: {$lte: "A"}}` returned one document where mongod returns two, on the indexed field and on `_id` alike, for `find`, `count`, `update`, `delete`, `findAndModify` and the leading `$match` of an aggregation; `findAndModify` picked "a" where mongod picks the document it reaches first. `planQuery` now returns the scan for every query with a collation, and `explain` reports `COLLSCAN` for it. At the time of MOR-196 "with a collation" was `collation != null`, which also sent an empty collation document and `{locale: "simple"}` to the scan; MOR-197 corrected that against mongod: both compare binary and may use an index. An index created with the collation of the query is not used for a real collation either, its keys are not collation keys.

**Performance:** every query with a collation is a collection scan on the InMemoryDriver and on PoppyDB, also on an indexed field. Only `Query.setCollation(...)` and the collation of a command put a collation into a query; `@Collation` on an entity and the `locale` of an `@Index` do not, so queries without `setCollation` use their indexes as before.

Four commands dropped their collation before it reached the matcher and pass it on now: the `aggregate` command (to the leading `$match`, the later `$match` stages and `$sort`), `findAndModify` with `remove`, the `executionStats` of `explain` (`nReturned` was counted without the collation), and the filter of `distinct`. In `findAndModify` the update or delete of the document that was found, and the read of the document it returns for `new: true` (also after an upsert), are pinned to its `_id` without the collation, under which that `_id` could match a second document. The driver method `findAndOneAndDelete` did the opposite (no collation for its filter, the collation for the pinned delete) and follows the same rule now. Not changed in MOR-196 and closed in MOR-197: `distinct` merging and the `mapReduce` command's collation; a unique index with a collation is still enforced binary. Tests: `InMemCollationIndexLookupTest`, `CollationTest.collationOnAnIndexedFieldTest` (InMemoryDriver and MongoDB; MOR-197 removed the remaining skips of that class).

#### `Morphium.store(List, String, callback)` hands every class of the list to the writer of that class (MOR-192)
`Morphium.store(List<T>, String, AsyncOperationCallback<T>)` (the method the compiler binds a `List` with a callback of its element type to) gave the whole list to the writer of its **first** element. A list that mixed a class with `@WriteBuffer` and one without was therefore written directly as a whole (first element direct: the buffered class was in the database before any flush) or queued as a whole (first element buffered: the direct class was not written until the flush). The method keeps its guard (a `null` or empty list is ignored, no callback call) and is `saveList(list, collection, callback)` otherwise, as `storeList(list, collection)` and `store(list, collection)` already were: the list is grouped by class, and every class reaches the writer of that class, in the order of the first occurrence of the class in the list.

**Behaviour changes:**

- every class is an own call of its writer. With a callback there is one `onOperationSucceeded`/`onOperationError` **per class** (what the writer delivers: the direct writer reports the list of that class as the first `param`, the buffered writer no `param`; for an exception thrown in the calling thread `saveList` itself calls `onOperationError` with the `Class` as the last argument and no list), where there was one for the whole list; a class with `@WriteBuffer` reports after the flush, as before.
- with a callback, **the classes after a failing one are still written**. Before, the one call of the direct writer ended at the first error (and a stale `@Version` anywhere in the list failed before any insert), so the rest of the list was not written. Nothing is thrown, before and after: with a callback the direct writer runs on its executor and reports the error to `onOperationError`. New is only that an exception a writer throws in the calling thread (for example a rejected executor) is reported to `onOperationError` as well instead of being thrown, which is what `saveList` does since MOR-190.
- without a callback nothing changes for the error: it is thrown unchanged and the classes after the failing one are not written. The classes **before** it are written now, in list order; before, the versioned updates of the whole list ran first.
- a `@Version` class behind a buffered first element was written directly before as well (the buffered writer sends a list with a `@Version` element to the direct writer, MOR-184); the buffered class of such a list is queued now instead of being written directly with it.

There is no caller of this overload in Morphium, PoppyDB or the Jakarta Data, Quarkus and Spring modules; the test callers are unchanged. Tests: `StoreListOverloadWriterRoutingTest` (the routing rows run against MongoDB only: with the InMemoryDriver `getWriterForClass` always returns the direct writer).

#### PoppyDB: a replication watch cursor uses the replay-buffer event cap, not the client cursor cap (MOR-181)
One insert command of 25000 documents delivers its change events synchronously on the writer thread into the replication watch cursor; the `cursor-queue-events` cap of 10000 killed the cursor at the 10001st event although the byte budget was only a few percent full, and the resume was refused with `ChangeStreamHistoryLost` because the backlog did not fit the same cap. A replication cursor now gets a queue with the event capacity `replay-buffer-events` (default 100000, wired from `PoppyDB.setReplayBufferEvents`/`PoppyDBCLI`), while client cursors keep `cursor-queue-events` (default 10000). The capacity a cursor was created with is stored on its state, so the kill log and the failed-getMore message name the right value; the resume backlog gate compares a replication resume against the replication capacity and names `replay-buffer-events` in its message. Flow control is unchanged (bytes only); the byte budget stays the hard memory bound, and the docs state that an event below about 335 bytes can reach the count cap before the byte high-water mark. **Upgrade note:** the replication cursor cap no longer follows `cursor-queue-events`; a deployment that raised `cursor-queue-events` above `replay-buffer-events` to protect replication, or lowered `replay-buffer-events` below 10000, gets a smaller replication cap than before and should set `replay-buffer-events`. With `cursor-queue-budget = 0` a replication cursor can now hold ten times as many events. Tests: `ReplicationCursorCapacityTest`, `ReplicationCursorCapacityWiringTest`, `ReplicationBulkInsertResyncE2ETest`, and the replication rows in `ReplayBacklogGateTest`.

#### InMemoryDriver: an `_id` equality uses the built-in `_id` index when it is the only index (MOR-181)
On a collection with no second index (a very common case, e.g. a plain test or message collection), `getDataFromIndex` returned `null` for every query because the single built-in `_id` index was considered "not worth planning". Every `find`, `count`, `update`, `upsert`, `delete`, `findAndModify` and leading aggregation `$match` by `_id` therefore scanned the whole collection. A plain top-level `_id` equality (`{_id: v}` or `{_id: v, other: ...}`) now plans on the `_id` index even when it is the only plannable index. When the value is not a 24-hex String that the planner expands into String and ObjectId keys, the lookup yields at most one candidate, so the result cannot change; a 24-hex String can match two stored documents (an ObjectId and its String hex) and its index union order would differ from insertion order, so it keeps scanning. Everything else keeps scanning exactly as before: operator maps (`$eq`, `$in`, ranges), `$and`/`$or` forms, an embedded document or list as `_id`, `null`, and any collation, including an empty non-null map (the index lookup ignores the collation, while the matcher resolves a ROOT collator for an empty non-null map). `explain` reports `IXSCAN` for the same decision. Collections with a second index are unchanged. Tests: `InMemIdIndexOnlyLookupTest` (results for all id types and shapes, no-scan assertions on 25000 documents with the driver statistics, explain, aggregation, collation).

#### Direct writer: one post store call per entity, with the entity and the real `isNew` (MOR-188)
`MorphiumWriterImpl.store(List)` called the post store listeners (`MorphiumStorageListener.postStore` and `@PostStore`) from three places, and the single `store(T)` is a list of one, so every direct store of an entity that already existed was affected:

- an existing entity without `@Version` got a call with the **serialized map** instead of the entity and with `isNew == true`, and then a second call with the entity, again with `isNew == true`. A listener typed to an entity class (`MorphiumStorageAdapter<MyEntity>` that overrides `postStore`) failed on the map with a `ClassCastException`, which reached the caller of `store()` after the document was written;
- an existing entity with `@Version` got its call with `isNew == false` and a second one with `isNew == true`, so a `@PostStore` method ran twice;
- only a new entity got the one call it should get.

Now an entity gets its post store call once, with the entity and with the `isNew` of its pre store call, when its write is known to have succeeded: a versioned update right after its update; the existing entities of a class right after each update command that was not rejected (a class with more entities than `cursorBatchSize` is written in several commands, each with its own reply, and the entities of an accepted one keep their call when a later one is rejected); the new entities of a class right after their insert, which is one command, returned without a rejection. An entity whose write failed or was not reached gets none; entities written before a later failure keep theirs. **Approximation:** the reply of a rejected command is not read per document, so no entity of that command gets a call, although the documents before the rejected one may have been applied.

**Behaviour change, order of the callback:** `callback.onOperationSucceeded` is called once, after all writes and all post store calls. Before, the callback ran between the listener calls: a new entity got its one call after the callback; an existing entity without `@Version` got the call with the map before the callback and the call with the entity after it; a versioned update got the call with `isNew == false` before the callback and the one with `isNew == true` after it. A listener that threw in a call after the callback led to `onOperationSucceeded` followed by `onOperationError`; it is `onOperationError` alone now.

Also: `insert(List)` of the direct writer handed the listeners a `HashMap`, so two instances that are equal by `equals`/`hashCode` were one entry and the second one got no listener call and no `@PreStore`/`@PostStore`; the map now has one entry per instance in list order (`IdentityOrderMap`, shared with the buffered writer, MOR-185). `storeList(list, collection, true)` kept the rejected entities in a `HashSet`, so an entity that equals a rejected one lost its post store call; it is an identity set now. Not changed: `storeList(list, collection, false)` fires after all writes, so when it throws no entity gets a post store call, also the ones written before the failure. Tests: `DirectStoreListListenerTest` (InMemoryDriver and MongoDB).

#### `saveList`/`storeList`/`store(list)` with a collection name no longer swallow the exception of the writer (MOR-190)
`Morphium.saveList(list, collection, callback)` wrapped the call of the writer in a catch that logged "AWrite failed" and told a callback, if there was one. Without a callback the direct writer runs in the calling thread and throws (a `VersionMismatchException`, the `MorphiumDriverException` of a rejected update, what a listener throws), the catch swallowed it, and the caller saw a successful return for a list that was not stored. The methods that end there: `storeList(list, collection)`, `saveList(list, collection)`, `storeList(list, collection, callback)`, `saveList(list, collection, callback)`, and `store(o, collection)`, `store(o, collection, callback)`, `save(o, collection, callback)` when `o` is a `List` or another `Collection` (a `List` with a callback of the element type is bound by the compiler to `Morphium.store(List, String, callback)`, which called the writer of the first element directly and always threw; it ends in `saveList` as well since MOR-192, see above).

**Behaviour change:** without a callback the exception of the writer reaches the caller unchanged, with the type the store of a single entity throws. The classes of a mixed list are written in the order of their first occurrence in the list (it was the order of a `HashMap`), and **the classes after the failing one are not written**: a caller that relied on log-and-continue now gets the exception and has to store the rest itself. With a callback nothing changes: the direct writer reports the error to `onOperationError` once and nothing is thrown. A class with `@WriteBuffer` and `@Version` is written directly (MOR-184) and throws as well; a buffered class without `@Version` is queued as before. `store(list)`, `storeList(list)`, `saveList(list)` and `saveList(list, callback)` never went through this method and threw already. Tests: `SaveListErrorPropagationTest` (InMemoryDriver and MongoDB).

#### Buffered writer: `@Version` entities are written directly, the single store sets the auto values, the cache is cleared after an immediate write (MOR-184)
Three places where `BufferedMorphiumWriterImpl` still differed from the direct writer (`BufferedVersionAndAutoValuesTest`, on the InMemoryDriver and on MongoDB):

- **`@Version` was a plain field.** A class with `@WriteBuffer` and `@Version` had no optimistic locking: the version stayed 0, a stale copy overwrote the newer document without a `VersionMismatchException`, and `morphium.store(e)` twice on a new entity before the flush ended in a duplicate key inside the flush. The bulk of a flush has one result for all its requests and runs later on another thread, so it cannot report a mismatch per entity. An entity of a class with a `@Version` field is therefore no longer buffered: `insert(T)`, `store(T)`, `store(List)` and both `insert(List)` hand the call to the direct writer as their first statement, with the callback as it was received. Without a callback the write runs in the calling thread and the exception is raised there; with one, the callback gets `onOperationError`. A list with one such entity goes to the direct writer as a whole. `storeBuffered()` of a class with `@Version` is handed over too. `WRITES_CACHED` does not count a hand-over, and the first one per class logs a WARN. Nothing is flushed before the direct write, so an operation queued earlier for the class (`set`, `inc`, `remove`) may run after it. Documents such a class wrote through the buffer in 6.x have `version: 0` (or null, or no version field), which the direct writer takes for new; the migration guide (item 21) says how to set them: `updateMany({version: {$in: [0, null]}}, {$set: {version: 1}})`.
- **The single buffered `store(T)` and `insert(T)` did not set the auto values.** Only the list methods called `setAutoValues`, so `@CreationTime`, `@LastChange` and `@AutoSequence` of a `@WriteBuffer` entity stored one by one stayed unset. Both now set them in the calling thread before the write is queued, unless the auto values are off for the thread. The cost: a buffered single store of a class with `@AutoSequence` does the sequence round trip in the calling thread, and with `@CreationTime(checkForNew = true)` and a preset id a `findById`. `isNew` still comes from the id alone (MOR-185).
- **A write that the buffered writer executes immediately did not clear the cache.** With the default `@WriteBuffer` (no `size`) and with the strategies `WRITE_NEW` and `WRITE_OLD` the write is sent at once, and a store of an existing `@Cache` entity left the cached query results as they were: the same query kept answering the old entity (seen on MongoDB; the InMemoryDriver does not read from the cache). The cache is now cleared after the write was sent and before the callback, as the flush does it, also when the write failed: the outcome of a failed write is unknown.

#### Buffered writer: `isNew` from the id, list order and identity in `store(List)` and `insert(List)` (MOR-185)
`BufferedMorphiumWriterImpl.store(T)` decided whether an entity with a preset id that is not a `MorphiumId` was new with a count query on the default collection of its class. Storing such an entity into another collection counted there and inserted it, so the second store failed with a duplicate key; the count also ran inside the flush. `isNew` is now `id == null` alone, and an entity with a preset id goes through the upsert on `_id` in the collection of the write. This covers every preset id that is not a `MorphiumId` (a String, a primitive `long`, any other type): the listeners now get `isNew == false` for it on the buffered `store(T)`, as they already did on `store(List)`, even when the document is not stored yet. The writes of `store(List)` follow the list order, and the entities are told apart by identity instead of `equals`/`hashCode`: two equal instances are two documents, the same instance twice is one write and one listener call. The map handed to `firePreStore`/`firePostStore` by the buffered `store(List)` and `insert(List)` is identity based and iterates in list order, so a lookup with an equal but different instance finds nothing. Tests: `BufferedIsNewAndListIdentityTest`.

#### InMemoryDriver: `$pull` with a document condition matches like a query (MOR-179)
The in-memory engine (and PoppyDB, which runs the same update code) wrapped each element of a `$pull` array under a synthetic field and matched the condition through the map-field pre-pass, which treats the condition as literal field equalities. A condition with a query operator on a field of the elements (`{$pull: {items: {value: {$gte: 80}}}`) or with a dotted key (`{"a.b": 1}`) matched nothing, while mongod applies such a document condition to each element as a query. A condition without a top-level operator now matches map elements directly through `QueryHelper.matchesQuery`; scalars and arrays do not match it, so `{}` removes document elements only, as on mongod. An operator mixed with a field at the top level (`{a: 1, $gte: 5}`) is rejected with mongod's code 2 before matching. The `isInMemoryBacked` guard in `UpdateValueShapeParityTest` and the known-deviation entry in `docs/research/reproduction-results.md` are gone, and `ShortCollectionsTest` pulls wrapped elements with a condition again. Tests: `PullConditionParityTest`.

#### The buffered store of an existing entity goes through the object mapper (MOR-177)
`BufferedMorphiumWriterImpl.store()` inserted a new entity with `mapper.serialize()`, but for an entity that already had an id it built the `$set` field by field, with rules of its own (a loop from 2018, also in every 6.x release). It is reached by `store()` of a `@WriteBuffer` entity on a wire driver and by `storeBuffered()` on every driver; the InMemoryDriver routes `store()` to the direct writer, so tests on it never saw the loop. Compared with the direct writer, field by field (`BufferedStoreExistingEntityTest`, on the InMemoryDriver and on MongoDB):

- **Writes that never arrived.** A field with a `Map`, a `List<String>`, a `Set<Integer>`, a `List` of enums, a `String[]`, an `int[]`, a `Date` or an enum that was not null raised `IllegalArgumentException: Object is no entity: ...` inside the flush. On the 7.0 snapshots the whole write was retained as unresolved (the callback got `onOperationError`); without a callback nothing but a log line said so. 6.x logged `could not write` and sent the update with the fields the loop had reached before it failed (read from the source of 6.3.18, `flushQueueToMongo`; not run): part of the entity, in the forms below.
- **An `@Encrypted` String field was stored as the plaintext String.**
- **A field that was null was stored as an empty sub-document `{}`**, also in an `@IgnoreNullFromDB` field (the stored value was overwritten) and in an `@Encrypted` field. Such a document cannot be read afterwards if the field is a `String`, a number or a `Date` (`AnnotationAndReflectionException: could not set field ...`), a `List` (`ClassCastException`) or `@Encrypted` (`RuntimeException: Decryption not possible ...`); in a `Map` field it is read as an empty map, in an `@Embedded` field as an object with default values.
- **A `@ReadOnly` field was written**, over the value in the database. Storing the entity again does not repair that: `store()` leaves a `@ReadOnly` field out.
- **A `@Reference` was stored as the whole referenced document**, not as the id (single reference) or the reference document (list).
- **A `List<MorphiumId>` was stored as a list of `{"morphium id": "<hex>"}` documents**, which nothing reads.
- **Custom-mapped values**: a `List<Short>` as `[{value: n}]` (a number since MOR-173), `LocalDate` and `BigDecimal` fields as `{value: ...}`, an `Instant` with an extra `class_name`, the elements of a list of embedded objects without `class_name`.
- Unchanged before and after: `String`, numbers, `boolean`, a `MorphiumId` field, a single `@Embedded` object.

The existing entity is now stored as the direct writer stores it: `{$set: mapper.serialize(entity)}` on its `_id`, with upsert. Nothing is replaced and nothing is unset, so a `@ReadOnly` field, a null in an `@IgnoreNullFromDB` field and a key the class does not know keep their stored value.

`store(List)` of the buffered writer handed every existing entity of the list to `store(T)` again, from inside the flush. That wrote it to the default collection of the class instead of the `collectionName` of the call, queued it for the next flush instead of the running one, called the store listeners a second time for it (pre and post store twice per existing entity) and called the callback once more per existing entity (three times for a list with two of them). The existing entities are now part of the bulk of the list: the given collection, one flush, the listeners once per entity, the callback once.

**Still different from the direct writer** (not changed here): the buffered writer writes a `@Version` field as a plain field (no check, no increment, no `VersionMismatchException`); the single `store(T)` does not set the auto values (`@LastChange`, `@CreationTime`, `@AutoSequence`), `store(List)` does.

**Who is affected:** applications that store a `@WriteBuffer` entity again after it has an id, or call `storeBuffered()`. Documents the old code wrote stay as they are; how to find and repair them: migration guide, item 21. Tests: `BufferedStoreExistingEntityTest`, `ListTests.idListTest`, `SetsTests.idListTest`.

#### A `Short` in a list, a set, an array or a map is stored as a number (MOR-173)
MOR-084 made a `short`/`Short` FIELD a number. As a member of a container it was not: 6.x wrote the element of a `List<Short>` and the value of a `Map<String, Object>` as a Java-serialization blob (`{_b64data: ...}`), and the 7.0 snapshots wrote the wrapper `{value: 7}` that every scalar custom mapper gets in a container. `f("list").eq((short) 7)` asks with the number and found neither, 7.0 refused to read the blob of 6.x (`IllegalArgumentException`, Java serialization is off by default), and a `Short` that 7.0 itself stored in a `Map<String, Object>` came back as the map `{value=7}`. Found by `scripts/compat/version-differential.sh` (MOR-135).

A `Short` is an int32 now in every position: the element of a `List`, a `Set`, a `short[]` or a `Short[]`, the value of a `Map<String, Short>` and of a `Map<String, Object>`, nested containers, and through every update path (`push`, `addToSet`, `$each`, `set` of a whole list or map, positional targets, bulk requests, the buffered writer) and the parameters of an aggregation stage. An element query (`eq`, `in`, a range, an aggregation `$match`) finds it, and `addToSet` sees a number that another writer stored as the same element.

- **Read with a declared element type** (`List<Short>`, `Map<String, Short>`, `short[]`): the number, the blob of 6.x (whatever `objectSerializationEnabled` says, as for a field since MOR-150) and the wrapper `{value: n}` are read as a `Short`. A number that is no short (70000, 1.5) is refused as `ShortMapper` refuses it for a field; the type conversion wrapped it around before (70000 became 4464).
- **Read without a declared type** (`Map<String, Object>`, `List<Object>`): the number is an `Integer`. **This is a change for code that casts**: 6.x returned a `Short` there; BSON has no short. The blob of 6.x is still read as a `Short`, also with Java serialization switched off; every other blob keeps its refusal. A wrapper `{value: n}` stays a map, it cannot be told from the data of the application.
- **Documents of a 7.0 snapshot** that hold `{value: 7}` in a `List<Short>` are read, but an element query and a `pull` condition do not find that element (`pull` of the element removes both forms). No release wrote that form. Store such a document again.
- **Documents of 6.x**: a filter does not find the blob, as for a field (migration guide, item 8). Store the documents again or run `SerializedBlobs`, which writes the number now.
- Only `Short` changes. `Byte` was a number in a container before and is; `Character`, the `Atomic*` types, `Timestamp`, `LocalDate`, `LocalTime`, `BigDecimal`, `Instant`/`LocalDateTime` with `useBsonDateForJavaTime` and the mappers of an application keep the form `{value: ...}`, which 6.3 released (MOR-125). The number belongs to the built-in `ShortMapper`: a mapper that is registered for `Short` instead keeps the form it had in a container (`{value: ...}` for a scalar, a document with `class_name`) and is asked on read.
- **The filter of the `Short` blob has limits.** `ShortMapper` read a blob with a class filter (`java.lang.Short;java.lang.Number;!*`). A class filter leaves an array of a primitive type undecided, and the stream allocates an undecided array with the length the blob declares: a document with a crafted blob in a `short` field made the JVM run out of memory (`Java heap space`), also with Java serialization switched off. The filter now starts with `maxarray=0;maxdepth=2;maxrefs=8;maxbytes=256`, which rejects such a stream before anything is allocated; the blob of a `Short` has 77 bytes.

**Who is affected:** applications with a `Short` in a list, a set, an array or a map. Code that reads a `Short` out of a `Map<String, Object>` or a `List<Object>` has to take a `Number`. Migration guide, items 8 and 14; `docs/howtos/update-pitfalls.md`, section 9. Tests: `ShortCollectionsTest`, `UntrustedDocumentTest`, the cases `shorts[elem]` and `payload.sh` of `ValueParityMatrixTest`.

#### PoppyDB: a refused find, count or distinct is answered with the error code
A find, count or distinct that the engine refuses with a code of mongod (a `$regex` with an unknown option letter is 51108, a regular expression as the operand of `$ne` is 2) was answered `{ok: 0, errmsg: "Internal error: ..."}` without a `code`, so the client raised a `MorphiumDriverException` whose `getMongoCode()` was null. These commands take the direct dispatch of `MongoCommandHandler`, and what they raise was caught in `channelRead`, which only kept the message. The answer now carries `code` and the message without the `Internal error: ` prefix, as mongod sends it; the same holds for a command inside `OP_COMPRESSED`, for a command replayed after the replication flow control parked it, for a `getMore` and for the setup of a change stream. A failure without a code is answered as before. A refusal is logged at DEBUG, no longer at ERROR with a stack trace. Tests: `ReadErrorCodeWireE2ETest`, `GenericErrorCodePreservationTest`.

#### Aggregation: `{$max: "$arr"}` and the other operators with one operand no longer depend on the JVM
`Expr.parse` looks the builder of an operator up with `getDeclaredMethods()`, whose order is not defined and changes from one JVM to the next. `avg`, `max`, `min`, `sum`, `stdDevPop`, `stdDevSamp` and `mergeObjects` have a builder for one operand, which walks into an array, and a varargs builder, which takes an array as one value; for one operand (`{$max: "$arr"}` or `{$max: ["$arr"]}`) the parser took whichever came first. On a PoppyDB server `{$project: {hi: {$max: "$arr"}}}` answered the whole array, on the InMemoryDriver of another JVM the largest element; `$avg` of an array could end in a `ClassCastException`. The builder for one operand is now always taken, which is what mongod does for one operand (checked against mongod 9.0.4); the varargs builder is used when there is no other. Test: `ExprParsingTests`.

#### Jakarta Data: a derived query with the String form of an id finds the document on MongoDB (MOR-132)
A derived query (`findByOwner(String)`, `findByOwnerIn`, `countBy`, `existsBy`, `deleteBy`) sent a String argument for a field declared as `MorphiumId` to the server as a String, while `Query.f(...)` and JDQL turn it into the id. On MongoDB the equality and `In` found nothing, `Not` and `NotIn` matched EVERY document, the one to exclude included, so `deleteByOwnerNot(String)` deleted all of them; the ranges found nothing. The InMemoryDriver hid this, it matches a String against an ObjectId (MOR-144). The rule of `Query.f(...)` is now one public method of the mapper, `MorphiumObjectMapper.convertIdValue(Object value, Field field)` (a default method, an implementation of the interface keeps compiling): a String for a `MorphiumId` field becomes the id when it is the hex form of one and stays the String otherwise, a `MorphiumId` for a `String` field becomes its String form. `MongoFieldImpl` calls it (`Query.f(...)` answers as before) and `QueryExecutor` applies it to the arguments of the equality, `Not`, `In`, `NotIn` (every element of a List or Set) and of the ranges, also in every branch of a field with `@Aliases`; a `MorphiumId` argument for a String field, which found nothing on either driver, is converted too. Not converted, as with `f().eq`: a field declared as `org.bson.types.ObjectId`, and an array for `In`. One consequence: if a `MorphiumId` field holds legacy String values in the database, a derived query with a String argument found them until now and no longer does, as `f().eq` already behaves. Tests: `QueryExecutorIdStringTest` (InMemoryDriver and, with `MORPHIUM_TEST_MONGO`, MongoDB; only the MongoDB run shows the defect), `ConvertIdValueTest`.

#### Mapper: a container element in the legacy form of a custom-mapped type is read as that type (MOR-134)
`store()` writes an element of a `List<Instant>` with a `class_name` (`useBsonDateForJavaTime` off) or as `{value: date}` (on), and both were read. The form without `class_name` was not: the sub-document `{type: "instant", seconds, nanos}` that a `$push` through `findOneAndUpdate(Map)` of 6.3.17 left in existing collections and that a raw command writes came back as a `HashMap` inside the typed list, the epoch-day long of a `LocalDate` as a `Long`, and the application got a `ClassCastException` far from the read. An element of a `List`, a `Set`, an array or a `Map<String, T>` (also nested: `List<List<T>>`, `Map<String, List<T>>`, and in the result class of an aggregation) whose declared type has a custom mapper is now read through that mapper: a map without `class_name` directly, a scalar when the type conversion that was there before cannot read it (a `Long` for `LocalDate` and `LocalTime`; a `Double`, `Integer` or `Long` for `BigDecimal`). Values that were read before keep their path and their result (a `Date` in a `List<Instant>`, an `Integer` in a `List<AtomicLong>`, elements with `class_name`, the `{value: x}` wrapper, a `_b64data` blob). A container without a declared element type (`List<Object>`, a raw `List`, `Map<String, Object>`) is not touched (MOR-125). `InstantMapper` and `LocalDateTimeMapper` read `seconds`/`nanos` and `sec`/`n` through `Number`: a map that mongosh or a Java `int` literal wrote (int32, double) raised a `ClassCastException`, also for a field. **Accepted before, refused now:** an element that the mapper of its declared type cannot read (an `Instant` map without `seconds`, a string that is no date in a `List<LocalDate>`, an int32 in a `List<LocalDate>` or `List<LocalTime>`, whose mappers expect the long) used to stay in the typed container as the raw `HashMap` or scalar; the read now raises, as it does for a field of that type: `Deserialization failed for field 'x' element [1] (element type java.time.Instant) of ...`, with the index or the key of the element. A mapper that answers `null` leaves `null` at that position, the list keeps its length.
#### The flags of a regular expression are no longer lost (MOR-133)
`BsonEncoder` wrote one option at most for a `java.util.regex.Pattern` (`m`, else `i`, else `s`), so `Pattern.compile("^AB", CASE_INSENSITIVE | MULTILINE)` as a filter value or in a document reached the server as `/^AB/m`; `f(...).matches(Pattern)` knew `i` and `m` and dropped `DOTALL`, `COMMENTS` and `UNICODE_CASE`. No error in either case, the query just found less. One mapping, `RegexOptions`, is now used by the encoder, the decoder, `matches(Pattern)` and the query evaluation of the InMemoryDriver: `CASE_INSENSITIVE` i, `MULTILINE` m, `DOTALL` s, `UNICODE_CASE` u, `COMMENTS` x, written alphabetically. A `Pattern` survives encoder and decoder with every combination of the five.

On the InMemoryDriver (and so on PoppyDB for a client that sends a BSON regex as a filter value) a raw `Pattern` was never a predicate: `{field: Pattern}` was compared as a value and matched nothing, an index on the field made it an equality lookup, and `$not: Pattern` failed with a `ClassCastException`. `{field: Pattern}`, a Pattern in `$in`, `$nin` and `$all`, and `$not: Pattern` match as a regular expression now, as on mongod; `$eq: Pattern` stays a value comparison. `{$regex: Pattern, $options: "..."}` applies the options when the Pattern has no flags (they were ignored).

#### InMemoryDriver, PoppyDB: `renameCollection` renames the collection it was given, and replicates (#569)
`renameCollection` cut the namespace at every dot and ignored the target database, and answered `ok: 1`: `db.a.b` to `db.c` renamed the collection `a`, and a rename into another database stayed in the old one. A namespace is split at the first dot now, another target database receives the collection with its indexes, cap and TTL. An existing target with content is only replaced with `dropTarget: true` (48 otherwise, it was overwritten silently), a missing source answers 26, a rename to itself 20, an invalid namespace 73, as on mongod. An empty target without indexes is replaced without `dropTarget`: a read creates one on this driver. In a PoppyDB replica set a rename did not reach the secondaries, which kept the old name: there is a `rename` change event now that the secondaries apply, a write concern waits for it, and a secondary refuses the command as a write (10107). With custom roles `dropTarget` needs `dropCollection` on the target. Members on 6.x ignore the event, so do not rename while a set runs mixed versions. `RenameCollectionCommand.setToDb` names another database. Tests: `RenameCollectionContractTest` (also on MongoDB), `RenameReplicationTest`.

#### PoppyDB flow control: default max-wait under the client's maxWaitTime (#293)
Replication flow control's default `replication-flow-control-max-wait` was 10s, while a Morphium client with the default `connectionSettings.maxWaitTime` gives up after 2000 ms; since #293 a write whose reply is lost is no longer silently re-sent and ends in `MorphiumWriteStateUnknownException`, so `ReplicationFlowControlE2ETest` failed. The default is now 1s, leaving time for execution, and the write still runs after max-wait (the primary stays writable with a dead secondary). Starting PoppyDB warns when max-wait is 2000 ms or more. `docs/poppydb.md` states the new default and the rule "max-wait below maxWaitTime". The E2E tests use the new default values; a new case keeps the default on both sides and asserts a parked write returns without an exception. Note: a write that takes longer on the server than the client's maxWaitTime has the same unknown state - the server may execute it after the client gave up.

#### Idle pooled connections closed by the server are replaced before the write (#293)
A pooled connection only checked its local `isConnected()` flag on borrow; after a server restart, idle timeout or load balancer close the caller got a dead socket and a write ended in `MorphiumWriteStateUnknownException` although it never ran. `PooledDriver.borrowConnection` and `SingleMongoConnectDriver.getConnection()` now probe a connection that has been idle for 1 s (a 1 ms read timeout: timeout means alive, EOF/IOException/unexpected data means discard) before handing it out, reading the socket InputStream and restoring the previous timeout. Discarding a stale connection registers the waiter and signals `waitCounterCondition` so replacements are created promptly and the counters stay balanced. No retry was added after sending: a connection that dies between probe and reply still yields exactly one send and `MorphiumWriteStateUnknownException`. Tests: `PooledDriverDroppedConnectionTest` (idle drop replaced, exactly one insert; connection dies after insert -> state unknown, one send) and `SingleMongoConnectDriverLostReplyTest` (single-connection idle probe). The TLS path is covered as well, for TLS 1.2 and 1.3: closed with and without a `close_notify`, and a healthy idle connection that has to survive the probe.

#### Writer: a failed operation is reported once, not repeated five times (#394)
The callback path of `MorphiumWriterImpl.submitAndBlockIfNecessary` retried every exception except `VersionMismatchException` while the attempt count stayed below `connectionSettings.retriesOnNetworkError` - and `insert(List)` reported the error to the callback before rethrowing it. With the old default of 1 that condition was never true; since #394 raised the default to 5, a duplicate key or a lost reply ran the task up to five times and `onOperationError` fired up to six times, which can write twice when the reply of an `inc` or a store was lost. Both paths now run the task once: `VersionMismatchException` and `MorphiumDriverException` go out as they are, anything else is wrapped in a `RuntimeException`, and retrying a network error stays the driver's job. Test: `WriterRetryIsolationTest`.

#### OP_MSG: the CRC-32C checksum is checked for real, over the whole message (#504)
The `checksumPresent` flag was verified with a Java `assert`, which is off outside tests - in production a message with a corrupted checksum was accepted silently, by the driver and by PoppyDB alike. The check now throws `OpMsgChecksumException` on a mismatch, and it covers what mongod covers: the whole message - the 16-byte header plus every byte before the trailing 4 (the old code covered the payload only, so a wrong `responseTo` in the header would have passed). On the driver the exception travels through `parseFromStream` unwrapped and the connection is closed; PoppyDB closes the connection on a mismatch instead of answering - the OP_MSG spec requires abandoning the connection when crc validation fails (mongod does, SERVER-28964), because an answer would be built on an untrusted stream. A message wrapped in `OP_COMPRESSED` no longer carries its own checksum (the compressed payload excludes the header a header-covering crc32c covers - the flag is dropped before the payload is built, in the driver and in PoppyDB's encoder). Pinned by `OpTests` (roundtrip with assertions off, a changed body byte, a changed header byte, and a message checksummed the way a reference implementation writes it) and `OpMsgChecksumDecoderTest` (valid checksum passes, a mismatch closes the connection without an error reply, also for a compressed message). PoppyDB also drops the bytes still buffered behind a corrupt message (or an unusable message length): closing the channel does not stop Netty's decode loop, so a valid message that arrived in the same read would have been decoded and executed on the already untrusted stream (`aCorruptMessageDiscardsTheMessagesBehindIt`).

#### A primitive `short` field reads a document that 6.x wrote (MOR-150)
6.x stored a `short` as a Java-serialization blob (`{_b64data: ...}`); `ShortMapper` reads it. The mapper was looked up by the declared type of the field, so a `Short` field was read and a primitive `short` field failed with "Field has type short got type Doc". A primitive `short` field is read by the mapper of `Short` now (other primitive fields keep their lookup), so a number that is no short (40000, 1.5) is refused in a primitive field as it is in a `Short` field. A filter and a sort still do not see a document that holds the blob (a sub-document is compared with a number): store the document again, see item 8 of `docs/howtos/migration-v6-to-v7.md`. Test: `PrimitiveShortOldDocumentTest`.

#### Migration page: what is stored for `java.time`, `short` and `BigDecimal` (MOR-130)
`docs/howtos/migration-v6-to-v7.md` said that an `Instant` is a BSON date and that `Date.from(...)` can be deleted (true with `useBsonDateForJavaTime = true` only), that nothing is to do for `short`, and had no word on `BigDecimal` in update maps. Item 5 has the form per setting, what to do with documents that a `Date.from` workaround wrote and that raw maps follow the setting; item 8 says that documents of 6.x with a `short` blob are read, not found and sorted last; the new item 9 names the change of the update paths from Decimal128 to a double, the precision that is lost and MOR-122. Every statement is checked against the value parity matrix or executed on MongoDB 8. Documentation only.

#### Tests: `UpdateDocumentMapperKeyTest` and `WriterMarshallingDifferentialTest` no longer error in every server phase (MOR-041)
Both classes extend `MultiDriverTestBase` but never touch a database - it hands operator maps to `UpdateDocumentMapper` and checks the keys it produced. It was parameterised by `getMorphiumInstancesInMemOnly`, which returns an EMPTY stream whenever the run requested another driver, and JUnit does not read an empty `@MethodSource` as "skip": all 12 methods fail with `Configuration error: You must configure at least one set of arguments for this @ParameterizedTest`. Green under `--driver inmem`, 12 errors in each of the four server phases (`--driver pooled`, `--driver single`, MongoDB and PoppyDB) - the "it is green locally" trap, and the reason the four server runs of 2026-11-12 were red in one class while `inmem` was clean. `MultiDriverTestBase.getMorphiumInstanceForOfflineTests()` creates the in-memory instance regardless of the requested driver, so the classes run once per phase without a backend (the differential test had the same empty source, 4 errors per server phase). Reproduced with `mvn -pl morphium-core surefire:test -Dtest=UpdateDocumentMapperKeyTest -Dmorphium.driver=single` (12 errors before, 12 green after).

#### Write concern: `j:true` is dropped for a backend without a journal (MOR-111)
`MsgLock` is annotated `@WriteSafety(waitForJournalCommit = true, level = MAJORITY)`, so every lock write of an exclusive message asked for `j:true`. PoppyDB - and the InMemoryDriver, which is the same engine - has no journal and answers such a write with a `writeConcernError` (code 2, BadValue) *after* applying it, the way mongod does on its in-memory storage engine. Since MOR-065 an update or delete raises that concern, so `SingleCollectionMessaging.deleteLock` threw a `WriteConcernNotSatisfiedException` on every lock release although the lock document was gone (`ExclusiveOnceReproTest` in both PoppyDB phases of the run of 2026-11-12). `Morphium.getWriteConcernForClass` drops the journal flag when the backend reports no journal (`MorphiumDriver.hasJournal()`, false for PoppyDB and the InMemoryDriver; a mongod on its own in-memory storage engine reports no journal either, but its handshake carries no such flag and it is not detected yet), with one warning per Morphium instance and only when the annotation asked for it; the `w` of the annotation is untouched (a standalone still downgrades it, as before). Pinned by `JournalWriteConcernTest` (embedded PoppyDB, store and delete of a `MsgLock`) and two cases in `WriteConcernStandaloneTest`.

#### Tests: a guard for a pinned InMemoryDriver deviation covers PoppyDB too (MOR-066, MOR-110)
PoppyDB runs the in-memory engine behind the wire protocol, so it shares the deviations pinned in `docs/research/reproduction-results.md` - but the tests guarded on `m.getDriver() instanceof InMemoryDriver`, and a PoppyDB backend reaches them as `PooledDriver` or `SingleMongoConnectDriver`. Two guards were no-ops in the PoppyDB phases of the run of 2026-11-12: `ModifyOptionsTest.anUnknownHintIsRejectedByAMongoDB` (PoppyDB reads `hint` on no path and accepts an unknown one) and `UpdateValueShapeParityTest.pullRemovesAnElementAndMatchesConditions` (the `$pull` operator condition of the pinned deviation MOR-066). New `MultiDriverTestBase.isInMemoryBacked(m)` is true for the InMemoryDriver and for a PoppyDB server, so such a guard skips both. The hint gap itself is not fixed here - it is ledger task MOR-110; the collation guard of `ModifyOptionsTest` stays on the InMemoryDriver only because PoppyDB passes that case.

#### Update documents: an `Expr` as a value is replaced by what it describes, and the values inside are marshalled (MOR-038)
An `Expr` in the operand of an update (`{"$set": {"inner": Expr.parse(pojo)}}`) reached the encoder as a Java object: a document expression (`Expr.mapExpr`) was stored as nothing and a POJO inside an `Expr` failed with `Unhandled Data type`. The update-value walk replaces an `Expr` by its `toQueryObject()` and marshals the result like every other value (embedded objects with `class_name`, enums, `java.time`). The other two paths of the task are covered by MOR-013: a map without operators is a `$set` and goes through the same walk, and so does `findOneAndUpdateEnums`. Tests: `ExprValueUpdateTest` (InMemoryDriver and MongoDB 8).

#### Update documents: a String id for an entity with a `MorphiumId` is an id (MOR-045)
The key `id` of a `findOneAndUpdate(Map)` update becomes `_id`. A String value for an entity whose `@Id` is a `MorphiumId` (or an `ObjectId`) was written as a String `_id`, which the mapper cannot read back. A String of 24 hexadecimal digits becomes the id now (`$set`, `$setOnInsert`); any other String is refused with an `IllegalArgumentException` that names the value, before anything is written. Ids of other types and values that already are ids are left alone.

#### `@Version(fieldName = ...)`: store, filter and update builder use the same stored name (MOR-044)
`getFields` honoured only the field names of `@Reference` and `@Property`, so `store()` wrote a `@Version(fieldName = "rev")` field under its Java name (`revision`) while `getMongoFieldName` and the filters used `rev`. `getFields` and `getField` honour `@Version(fieldName)` now: the version is stored under `rev`, read back from it and found by a filter on the Java name. The update builder, which rejected such an entity because of this, increments the field under its stored name (an insert starts at 1). Documents of an entity with `@Version(fieldName)` that were stored under the Java name before keep that name: they read back with a version of 0 and are not found by a filter on the stored name; migrate them (rename the field) or remove the `fieldName`.

#### `Morphium.setEnum` stores the value of each entry (MOR-048)
`setEnum(query, Map<Enum, Object>, upsert, multiple)` built the update map with `values.get(est.getValue())`: the value of an entry was looked up in the map as if it were a key, so every field was set to `null`. Each value is stored under the name of its constant now.

#### The access time is stored in the type of the field (MOR-052)
`@LastAccess` is written by a second update command after a read. It wrote the milliseconds into the document whatever the type of the field was: a `Date` field held a number in the document and a `String` field with a `dateFormat` too, while the entity that was read carried the date and the text. The document gets what the entity gets now: a date, the formatted text or the milliseconds. (The name was already the stored name; the ledger had assumed the Java name.)

#### PoppyDB: the delete fast path answers a rejected delete with writeErrors and honours ordered (MOR-070)
`processDeleteDirect` caught every exception of the driver, logged a warning and answered `ok` with the count of what was deleted: a delete with a query that mongod refuses (an unknown operator) looked like a delete of nothing to the client. It answers a `writeErrors` entry with the code of the driver (BadValue, 2, for an unknown operator) now; an ordered delete (the default) stops at the first rejected statement, `ordered: false` goes on.

#### Jakarta Data: the JDQL parser refuses an operand that is neither a parameter nor a literal (MOR-075)
`WHERE id == :id` was the condition `id = "= :id"`, `WHERE price >> 5` was `price > "> 5"` and `WHERE id = :id garbage` an operand `id garbage`: each matched nothing and nobody told, a `SELECT` returned an empty list. `JdqlParser.parse` throws an `IllegalArgumentException` with the position and the operand now (also for `BETWEEN`, `IN` and `LIKE`); the build-time check of `@AtomicUpdate`, `DELETE` and `UPDATE` reports the same message.

#### Jakarta Data: an unquoted enum constant in a condition, `status = PENDING` (MOR-119)
MOR-075 made the parser refuse every operand that is no parameter and no literal, which includes the unquoted constant of an enum: `WHERE status = PENDING` failed with "neither a parameter nor a literal" where 6.x read it as the text `PENDING`, and with an enum field matched. A single unquoted name is accepted by the parser again, and bound when the query runs: for an enum field it is the constant of that enum (also in `IN (PENDING, SENT)`, next to parameters and quoted names), for a name that the enum does not have, and for a field that is not an enum, the call fails with a message that names the operand and the constants (or says to quote a string); it is never taken as text. What the parser refuses is unchanged (`==`, `>>`, `:id garbage`, `two words`). The build-time check of `@Query`, `@AtomicUpdate`, `DELETE` and `UPDATE` cannot know the field, so it lets a bare name pass; `UPDATE ... SET status = SENT` still needs a parameter, a quoted name or the qualified constant. Tests: `JdqlBareEnumConstantTest`.

#### InMemoryDriver: a unique index on an array field is unique per element (MOR-098)
The index store filed an array as ONE key, so a unique index on an array field only rejected a second document with the very same array. Like on mongod, an element that another document holds (in its array or as a scalar) is a duplicate key (11000) now for an insert, a store, an index build over existing documents and an update (`$push`, `$addToSet`, `$each`), and the update changes nothing. The same value twice in one document is allowed. This covers an array of sub documents on the way of a dotted path (`items.sku`), sparse and partial unique indexes, and compound unique indexes (the product of the elements). It affects unique indexes only; lookups, ordered scans and the planner are unchanged (an index that holds an array is still left out of query planning).

#### InMemoryDriver: `$inc`, `$mul` and `$currentDate` below a scalar value are rejected (MOR-097)
`{$inc: {"a.sub": 1}}` on a document whose `a` is the number 7 turned `a` into a sub document; `$set` was rejected already. mongod answers PathNotViable (28, "Cannot create field 'sub' in element {a: 7}") and changes nothing, and so does the InMemoryDriver (and PoppyDB) now. A missing field on the path is still created; a field that is stored as an explicit null is a value, too: `{$inc: {"a.sub": 1}}` on `{a: null}` is rejected like on mongod (an application that relied on the silent overwrite on the InMemoryDriver sees the error that a real MongoDB gives).

#### PoppyDB: the update fast path keeps the code of the driver and an ordered update stops at the first error (MOR-069)
`processUpdateDirect` answered every rejected statement with the code 11000 (duplicate key), although the driver sets the code of mongod (2, 9, 14, 40, 52, 56, 66, ...), and it applied the statements behind a rejected one also for an ordered update (the default). It reports the code of the driver now (a failure without a code is a BadValue, 2), and an ordered update stops at the first rejected statement, `ordered: false` goes on, like mongod.

#### Quarkus: the migration lock recognises a held lock by `isDuplicateKey()`, a write concern error no longer aborts the run with the lock held (MOR-063)
`MorphiumMigrationRunner.acquireLock()` took a lost upsert for a held lock only when the message contained the text "duplicate key". It asks `MorphiumDriverException.isDuplicateKey()` now (the code of the exception or of one of its write errors), so the wording of the message does not matter. A `WriteConcernNotSatisfiedException` while taking the lock means the lock document IS written: the run goes on (and releases the lock at its end) instead of failing with the lock held for its whole TTL. Any other failure of the write is thrown as before.

#### Jakarta Data: several ORs in one query narrow each other (MOR-091)
`Query.or(...)` adds its branches to the one list of or-queries of the query. So `(a OR b) AND (c OR d)`, an OR group next to `NOT BETWEEN`, and the condition that continues after a cursor on
a query with an OR (`WHERE a = 1 OR b = 2` as `a OR b OR (cursor branches)`) all became ONE OR of every branch: the result was wider than the query and a next page showed rows of earlier pages
again. Every OR is a filter of its own now (`OrFilter`), ANDed with the rest.

#### Jakarta Data: an enum in `Not`, `In`, `NotIn` and range operators of a derived query (MOR-090)
`findByKindNot(Kind.PRIME)` returned every document and `findByKindIn(Set.of(...))` none: only a plain equality encoded the enum by its name, a value inside `{$ne: ...}`, `{$in: [...]}` or
`{$gt: ...}` was not converted. The derived-query conditions convert an enum to its name in every operator.

#### Jakarta Data: a one-character string literal compares with a `char` field as the character (MOR-089)
`letter = 'b'`, `letter IN ('a', 'c')` and `letter BETWEEN 'a' AND 'b'` compared the text with the number that a character is stored as and matched nothing, so `NOT IN ('E', 'G')` excluded nothing.
The literal is read by the type of the field: a `char` or `Character` field gets the character, every other field keeps the text.

#### Jakarta Data: `COUNT(THIS)` in upper case (MOR-088)
Only the lower case `this` was the keyword in an aggregate: `SELECT COUNT(THIS) WHERE ...` counted a field named `THIS`, which no document has, and answered 0. The keyword is case-insensitive in the
`SELECT` and in `HAVING`.

#### Jakarta Data: the keyset of a `@Query` that returns a `CursoredPage` includes the dynamic sorts (MOR-087)
The cursor of a `@Query` method was made from the `ORDER BY` of the query (or `@OrderBy`) only, so a query without `ORDER BY` and with an `Order` or `Sort` parameter had no keyset and failed with
"No values were provided". The keyset is the `ORDER BY` of the query (or `@OrderBy`), then every dynamic `Sort`, `Sort...` and `Order`.

#### Jakarta Data: a derived query may return a `CursoredPage` (MOR-086)
`findByStatusOrderByAmountAsc(String status, PageRequest request)` with a `CursoredPage` return type answered an offset `Page`, which the generated code could not cast. The keyset is the order of
the method name, then `@OrderBy`, then every dynamic `Sort`, `Sort...` and `Order`; a cursor request without any order fails with a message. The three places that built a cursored page
(`@Find`, `@Query`, derived) share one implementation now (`CursorHelper.page`).

#### A `short` or `Short` field is stored as a number (MOR-084)
`ShortMapper` existed but was never registered, so a `short` or `Short` field was written as a Base64 Java-serialization blob (`{_b64data: ...}`): the database could not compare, sort or
increment it. It is written as a number like an int now; documents that were written as a blob are still read (the blob may only hold a `Short`, any other class is refused).

#### InMemoryDriver: a missing value or null sorts last when descending (MOR-085)
MongoDB sorts a missing value or null before every number, so it comes first in an ascending sort and last in a descending one; the InMemoryDriver put it first in both. Found by the TCK of
the Jakarta Data module.

#### A `short` or `Short` field is stored as a number (MOR-084)
`ShortMapper` existed but was never registered, so a `short` or `Short` field was written as a Base64 Java-serialization blob (`{_b64data: ...}`): the database could not compare, sort or
increment it. It is written as a number like an int now; documents that were written as a blob are still read (the blob may only hold a `Short`, any other class is refused).

#### Jakarta Data: `SELECT field` answers the values when the method returns them (MOR-083)
`@Query("SELECT name WHERE ...")` on a method that returns `List<String>`, `Optional<Integer>`, `Stream<...>`, `Page<...>` or a single `String` answered partly filled entities, so the caller got a
`ClassCastException`. The Quarkus build and the Spring proxy now pass the class of one result to the bridge; when it is neither the entity nor a record, the values of the selected field are
returned (converted to the declared type). The Spring proxy also passes a record for `GROUP BY` queries now, which it did not before. A method that returns the entity still gets the entity.

#### Jakarta Data: JDQL, AND binds stronger than OR, literals are text, NOT before BETWEEN/IN/LIKE, IN lists of literals (MOR-082)
`a OR b AND c` was split at the OR and the part `b AND c` was parsed as one condition, so it failed or matched nothing; AND now binds stronger than OR, also inside parentheses. The keywords
and operators were searched in the raw text, so an `ORDER BY`, an `IN`, a comma or a parenthesis inside a string literal broke the query (`'it''s'` was read as `'it'` and `'s'`); they are searched
with the content of the literals masked now, and `''` is a quote. `field NOT BETWEEN` and `field NOT LIKE` are read as the negated operator, `IN` and `NOT IN` take a list of literals and parameters
(`IN ('a', 'b', :p)`), and the qualified constant of an enum (`kind = com.example.Kind.PRIME`) compares by the name of the constant when the field is an enum. The write statements accept the same operands.

#### Jakarta Data: the static order stays, several `Sort` parameters and `Sort...` count (MOR-081)
A dynamic `Sort` or `Order` replaced the order of the method name or of `@OrderBy`, and of several `Sort` parameters only the last one counted; a `Sort...` varargs parameter was bound as a
condition. The order is now the static one first, then every dynamic sort in the order of the parameters (`Sort`, several `Sort`, `Sort...`, `Order`); a property that is sorted by already keeps its
first position. The same list is the keyset of a `CursoredPage`. A method that relied on the dynamic sort replacing the static one sorts by both now.

#### A `char` or `Character` field is read back (MOR-078)
A character is written as its number, as `store()` always did, but reading it back into a `char` field failed with "Field has type char got type class java.lang.Integer": an entity
with a `char` could be written and not read. The number is converted to the character now, also after an update.

#### Jakarta Data: `@Is`, `Restriction` and `@First` are refused instead of being run as an equality (MOR-019)
Every parameter of a `@Find` or `@Delete` method is bound as an equality condition. With Jakarta Data 1.1 on the classpath, `@Is(AtLeast.class) int min` would have
run as `price = min`, and a `Restriction` parameter as a field of that name. The Quarkus build now fails for a parameter with `@Is`, for a parameter of a
`jakarta.data.constraint` type or a `Restriction`, and for `@First` on a `@Find`, `@Delete` or `@Query` method, naming the method; the Spring repository fails when
its proxy is created. Use a derived query or `@Query` instead. The check works on class names and needs no 1.1 API.

#### The update builder, `findOneAndUpdate(Map)`, `updateOne` and `updateMany` fire the storage-listener update events (MOR-072)
`MorphiumStorageListener.preUpdate` and `postUpdate` were fired by the writer path (`Query.set`, `inc`, `push`, ...), the bulk context and the buffered
writer, but not by `Query.modify()`, `findOneAndUpdate(Map)`, `updateOne` and `updateMany`. They fire them now, one pair per call, with the type of the operator
(`SET`, `INC`, `PUSH`, ...) or `CUSTOM` for an update with several operators; `postUpdate` comes after the cache was cleared, `preUpdate` before anything is sent.

This changes what listeners see: a listener that vetoes `preUpdate` with a `MorphiumAccessVetoException` now blocks these updates too, and
the `MessagingCacheSynchronizer`, which clears the caches of the other nodes in `postUpdate`, now does so for them (before, a builder update left the
caches of the other nodes stale). The Quarkus timer `morphium.operations.duration` includes them.

#### Jakarta Data `@Update`: `OptimisticLockingFailureException` for a missing entity and a stale version (MOR-025)
`@Update` threw an `IllegalStateException` when the entity did not exist, and the `VersionMismatchException` of Morphium when its version was
stale. Both are now `jakarta.data.exceptions.OptimisticLockingFailureException`, as the specification says. An entity with a `@Version` field is
written by the versioned `store()` alone, so the check is atomic and the extra `findById` is gone; an entity without a version is still looked up
first. Code that caught `IllegalStateException` or `VersionMismatchException` around an `@Update` has to catch the new exception.

#### `Query.push`, `pull`, `addToSet` and `pullAll` fire their update events once, with the type of the call (MOR-073)
`push`, `pull` and `addToSet` fired `preUpdate` and `postUpdate` twice, and the `postUpdate` of `pull`, `addToSet` and `pullAll` was always
`PUSH`. A `MorphiumStorageListener` counted every push twice and could not pair a pull with its end. Each call fires one `preUpdate` and one
`postUpdate`, both with `PUSH`, `PULL` or `ADD_TO_SET` as called. A listener that relied on the extra events or on `PUSH` after a pull sees the
change.

#### Update values take the shape `store()` writes at their position (reconciles #335)
Upstream 6.3.10 made `Query.set/push/addToSet` write custom-mapped values (`java.time`, `BigDecimal`, `Character`, `Timestamp`, `Atomic*`, `BigInteger`) in the shape `store()` writes: the bare
mapper output for a whole field, `serialize()`'s shape for a member of a container (`{"value": scalar}` for a scalar mapper, a map with `class_name` for a map-returning one). The update paths
of this release (`Query.findOneAndUpdate(Map)`, the update builder, the writer path) use that rule through ONE update-value walk of the mapper
(`MorphiumObjectMapper.marshallUpdateValue` for a whole field, `marshallUpdateElement` for an element, `marshallUpdatePullOperand` for the operand of `$pull`):
- the position follows the operator (`$push`, `$addToSet`, `$pullAll`: element; `$set`, `$setOnInsert`, `$inc`, `$min`, `$max`, ...: whole field) and a positional target (`list.$`, `list.0`, `list.$[x]`: element);
- the members of Lists, Sets, arrays and Maps are elements; types the mapper writes natively (`String`, numbers, `Date`, `UUID`, ...) are not mapped, an entity/embedded value is a document with `class_name`
  (an entity keeps its `_id`): an update does not know the declared type of the field, so - unlike `store()` - a non-polymorphic single embedded value carries `class_name` too;
- `$pull` of an element removes it in the flat shape that older versions and update paths before this release wrote AND in the wrapped shape; a `$pull` condition on the elements of a container of mapped scalars
  (`{$gte: date}`) is rewritten to `{"value": {$gte: ...}}` so that it matches, a condition on the fields of embedded documents keeps its values as fields.

Behaviour changes: `BigDecimal` is written as a double and `Character` as an int, as `store()` does (the wire encoder wrote Decimal128 and a string), `Timestamp` as a long; the output of `findOneAndUpdate(Map)`
for a `List<LocalDate>` and friends changes from flat elements to wrapped ones. Documents written flat by an earlier version are not read back typed until they are stored once with `store()`
(a flat element reaches a `List<LocalDate>` as a raw number), and `$addToSet` does not recognise a flat element as equal to a wrapped one. `useBsonDateForJavaTime` now reaches `findOneAndUpdate(Map)` and the builder, which
supersedes the note "Documented: `useBsonDateForJavaTime` does not reach maps you build yourself" of 6.3.14 for these two methods (a map handed to a driver command is still not mapped).
#### Write paths: Map variants of `inc`/`dec`, dotted paths and `dec` amounts (MOR-060, MOR-061, MOR-062)
`Morphium.inc(Query, Map)`, `inc(Map<Enum,Number>, Query)` and `dec(Query, Map)` wrote the Java names of the map into `$inc` (a field `counterValue` next to the stored `counter_value`); the keys are now translated.
`Query.set`, `Query.inc`, `Query.unset`, `push`/`pushAll` and `Morphium.currentDate` translated only the first segment of a dotted path through an `@Embedded` document (`box.innerValue` was written next to the
stored `box.inner_value`); the whole path is resolved now, as the update builder does. `dec(Query, Map)` and `dec(Map<Enum,Number>, Query)` added the amounts instead of subtracting them. `dec` with a
`Number` amount (`Query.dec(field, Integer)` resolves to it) turned an int or long field into a double; the amount keeps its type now, as with `inc`.

#### java.time values in update documents (MOR-006)
An `Instant`, `LocalDateTime`, `LocalDate` or `LocalTime` in a `findOneAndUpdate` or `Query.set` document was stored as the live object by the InMemoryDriver, which then could not read it back
(the mapper expects the Map shape `store()` writes). They are now written by their registered type mapper. On a real MongoDB with the default configuration the stored shape is unchanged; with a
mapper configured with `useBsonDate` the update now stores what `store()` stores.

#### InMemoryDriver: update statements are rejected like mongod does, and a rejected statement changes nothing (MOR-051, MOR-053, MOR-054, MOR-058)
The update contract suite (MOR-028) found statements that mongo:8 refuses and the InMemoryDriver applied, ignored or failed with an exception without an error code. Raw `update` and
`findAndModify` statements now raise a `MorphiumDriverException` with the code of mongod, before any document is changed where mongod checks at parse time (also if nothing matches):
unknown operator or an operator mixed with fields (9; a field in front of an operator 52), a modifier that is not a document (9), an empty field name (56), `$inc`/`$mul` with a
non-numeric operand (14), `$rename` onto itself, onto a path of its own or with a target that is no string (2), an `arrayFilters` identifier the update does not use (9), and two paths of
one statement where one is the other or its parent, in one or in two operators, `$rename` source and target included, or an index of an array next to a `$[]` / `$[id]` of it (40);
`$pop` with an operand other than 1 or -1 (9). While the statement is applied: `$inc`/`$mul` on a string
or null (14), `$push`/`$addToSet` on a field that is not an array, `null` included (2), `$pull` on a non-array (2), `$pop` on a non-array (14), and a change of the `_id` by an operator or a
replacement document (66; an upsert that inserts is bound to the `_id` its filter names). A statement is atomic per document: whatever fails restores the document, where the operators before the failing one used to stay applied. A multi update stops
at the first error and keeps the documents it changed before, like mongod, and their change stream events are delivered. `findAndModify` on the InMemoryDriver now raises the errors the
`update` command reports in its result (a field name with a leading dollar sign 52, a field below a scalar or below an array with a non-numeric segment 28) instead of reporting success,
and an upsert with such an error inserts nothing. Behaviour change for raw maps: `$inc` and `$mul` on a field that is explicitly `null` used to treat it as 0 and now fail, as on a real
MongoDB.

#### InMemoryDriver: an upsert that matches nothing raises E11000 instead of replacing an existing document (MOR-030)
The document of an upsert whose filter matched nothing is inserted. The InMemoryDriver did that with the `store()` logic, which replaces a document with the same `_id`: when the
`_id` came from the filter (an equality on `_id`) or from `$setOnInsert`, a conditional upsert such as `_id = X AND (expiresAt < now OR owner = me)` silently took over a document
that the filter did not match, so a second contender "stole" a held lease in every InMemoryDriver test. It now throws a `MorphiumDriverException` with the numeric Mongo code 11000
(`E11000 duplicate key error collection: db.coll index: _id_ dup key: { _id: ... }`) before anything is written, exactly like `findAndModify` on a real MongoDB, and the
existing document is untouched. A filter that matches updates in place, a filter that seeds no `_id` still inserts a new document with a generated id, and `store()` of an existing
`_id` still replaces. Divergence that remains: the update command path (`Query.set` with `upsert`) throws on the InMemoryDriver (as it already did for unique index violations),
a real MongoDB reports `writeErrors` with code 11000 in the returned map there.

#### `Morphium.currentDate` sets the date (MOR-004)
`currentDate(query, field, ...)` delegated to `set(query, {"$currentDate": {field: 1}})`, so the operator ended up INSIDE a `$set` (`{"$set": {"$currentDate": {...}}}`).
A real MongoDB rejected that with code 52 in `writeErrors` of the returned map (no exception, the field stayed unchanged), and the InMemoryDriver reported
`n=1, nModified=1` without changing anything. `Query.set` now treats a map entry whose key starts with `$` and whose value is a map as an update operator of its own
(it can be mixed with plain fields and is not sent as an empty `$set` if it is the only entry), and `currentDate` sends `true` instead of `1` (MongoDB rejects an int).
The InMemoryDriver now rejects a `$`-prefixed field name under `$set` with code 52 like MongoDB (it counts the matched document in `n`, MongoDB reports `n=0`).

#### Writer path: `Query.set`, `push`, `pushAll`, `addToSet`, `addAllToSet`, `pull`, `pullAll` marshal nested values (MOR-042)
A `Set`, an array, a `Map` inside a `Map` or a `List` inside a `List` that contained `@Embedded`/`@Entity` values failed on a real MongoDB with
`Unhandled Data type`, and the InMemoryDriver stored the live Java objects or failed with a `ClassCastException` after a partial write; a `$each`
map with embedded values failed the same way. The writer now uses the update-value walk of `findOneAndUpdate`
(`MorphiumObjectMapper.marshallUpdateElement(Object)`, new default method; `push`/`addToSet`/`pull`/`pullAll` marshal their elements, `set` the whole field). Output that worked before is unchanged (verified by a differential test
against the previous implementation): a single embedded value and a single entity still carry `class_name` (an entity keeps its `_id`), keys keep the strict
`getMongoFieldName` handling, `currentDate` is unchanged.

Also fixed in the same change: `Query.pullAll(String, List)` (and the `Enum` and `Morphium.pullAll(Query, String/Enum, List, upsert, multiple)` variants) sent `$pull`
of the list as ONE element instead of `$pullAll`; `Query.set(String, null, ...)` threw a `NullPointerException`; `Query.set(Enum, ...)` used `toString()` of the constant as the field name
instead of `name()`; a `Class` value was treated as an entity by the update-value walk.

#### `Query.findOneAndUpdate`: embedded objects, entities and enums in update documents (MOR-002)
The update document was handed to the driver as it was, so an `@Embedded`/`@Entity` object in a `List`, `Set`, array,
single value or `Map` of a `$set`, `$setOnInsert`, `$push` or `$addToSet` failed on a real MongoDB with
`Unhandled Data type` (and the legacy one-argument overload swallowed the error and returned `null`), while the
InMemoryDriver stored live Java objects or failed with a `ClassCastException` after a partial write. Both overloads now
marshal the values of every operator map (new `MorphiumObjectMapper.marshallUpdateValue(Object)` and `marshallUpdateElement(Object)`):
entities and embedded objects become documents carrying `class_name` (an update does not know the declared type of the field; a single
entity keeps its `_id`), enums become their constant name (`name()`, not `toString()`), a `MorphiumId` becomes an `ObjectId`,
and custom-mapped values (`java.time`, `BigDecimal`, `Character`, `Timestamp`, `AtomicBoolean`/`AtomicInteger`/`AtomicLong`, `BigInteger`) take the shape `store()` writes at their position, see
"Update values take the shape `store()` writes" below. Sets and
non-primitive arrays reach the InMemoryDriver as lists, like on a real MongoDB. Documents which are already serialised
are not changed again, the caller's map is never modified and an update document without a `$`-operator (a replacement
document) is sent as it is. An entity for a `@Reference` field is rejected with an
`IllegalArgumentException` instead of being embedded. A map key that is neither a `String` nor an enum is rejected.
Not covered: `Expr` values and `findOneAndUpdateEnums` (a replacement document). The writer path (`Query.set`, `push`, ...) is covered by the next entry.

#### `Query.findOneAndUpdate` upsert: `_id` inside `$and` no longer collides with a generated id (MOR-003)
A filter such as `_id = X AND (expiresAt < now OR owner = me)` is wrapped in `$and`; the generated `$setOnInsert._id`
that is added for upserts without a pinned id then contradicted the `_id` the server seeds from the filter, and MongoDB
rejected the insert with code 66 (immutable field `_id`). The id now counts as pinned if it is reachable by an equality
(plain value, `$eq`, one-element `$in`) through `$and` or a single-branch `$or`, or by a dotted `_id.x` key; shapes the
server does not seed from (multi-valued `$in`, several `$or` branches, range operators, regex, `$nor`) still get the
generated id. A top-level `_id` key is pinned as before. A held document now raises a duplicate key error on the InMemoryDriver, too (MOR-030, see below).

#### `AnnotationAndReflectionHelper`: field-name cache is thread safe (MOR-040)
The per-class inner map of the field-name cache was a plain `HashMap` inside a `ConcurrentHashMap`.

#### MorphiumConfig: `driverClass` / `driver_class` selects that driver instead of silently using the PooledDriver
A properties based config with `<prefix>.driverClass=de.caluga.morphium.driver.inmem.InMemoryDriver` called the driver's `getName()` statically via reflection. On every bundled driver `getName()` is an instance method, so this always failed, logged "Cannot set driver class - using default driver instead!" and used the `PooledDriver` - a config meant to run in memory then tried to reach a real MongoDB. The driver name is now read from the class's `public static String driverName` (or a static `getName()`). An explicit `driverName`/`driver_name` is now looked up with the config's prefix, so a driver name meant for another prefix no longer overrides `driverClass`. Pinned in `MorphiumConfigDriverClassTest`.

#### InMemoryDriver / PoppyDB: values compared like mongod does (`byte[]`, `BigDecimal`, documents)
`ValueParityMatrixTest` pinned the answers of mongod and PoppyDB disagreed in 76 cells, so PoppyDB is not the drop-in replacement it is meant to be. The matcher (`QueryHelper`, `CompiledQuery`) now follows mongod in four places: a `byte[]` is compared by content, not by object identity (also in `$in`/`$nin`/`$all` and index keys); a `BigDecimal`/`Decimal128` compares by its exact value against every other number (`2.5 == 2.5d`, `0.1 != 0.1d`, never through `doubleValue()`); two documents compare field by field for the range operators (`$gte`/`$lte` on a `BigInteger`, for example, which the mapper stores as `{type: biginteger, value: hex}`); and a query value that is a map without a `$`-key is the literal document `{field: {...}}` matches, not an operator map - which also fixes `Instant` in a list or in a `Map<String, Object>` being found by value. A stored map with `class_name` no longer equals a query map without it, because two maps are now documents and not chronological values. PoppyDB now answers every cell of the matrix as mongod does; the InMemoryDriver expectations moved 72 cells (56 of them now equal mongod, none away from it).

#### InMemoryDriver / PoppyDB: a sort over values of different types follows the BSON type order (MOR-151)
A sort over a field that holds a number in one document and a string or a sub-document in another failed with `internal error` (`InMemoryDriver.compareSortValues` cast one value to the class of the other: `LinkedHashMap cannot be cast to Integer`), also when the filter excluded one of them, because a sort without a limit sorted the collection before it filtered. That is the case of a `short` field that 6.x wrote as `{_b64data: ...}` next to the number 7.x writes. Values of different types are ordered as mongod orders them now: MinKey, null and a missing field, numbers (int, long, double and decimal by value), strings, documents, arrays, binaries, ObjectIds, booleans, dates, timestamps, regular expressions, MaxKey; two documents field by field (the type of the value, then the name, then the value). The order lives in one class, `BsonOrder`, that every comparing part of the driver asks, where there were about a dozen comparators that disagreed: the sort of a find (full sort, the top-N heap of a limit, an index that serves the sort), the `$sort` stage, `$push` with `$sort`, the order of an index, `$min`/`$max` (update operator, accumulator, expression, window), `$sortArray`, `$maxN`/`$minN`, `$bucket`, `$setWindowFields` and the range operators of the matcher. What else is different: a find sorts an array field by its smallest element, descending by its largest, and an empty array before null (it raised `ArrayList cannot be cast to Comparable`; `$sort` did this already, with the empty array equal to null); a find without an index for the sort sorts on a dotted path (`sub.k` was ignored, the result came back in insertion order); a find with a collation applies it to strings only (it compared the `toString()` of numbers and dates); `$push` with `$sort` and `$sortArray` order elements of different types instead of leaving them in place or ordering them by class name; `$gt`, `$gte`, `$lt`, `$lte` and `$cmp` in an expression compare values of different types by the type (they compared everything that is no number as 0, and raised a NullPointerException for a missing field); an index orders an ObjectId as an ObjectId and not as its hex string; a range on a sub-document compares the type of a value before the name of its field; a range with an enum or a `Calendar` in a raw query finds the string or the date it is stored as (32 cells of the value parity matrix move to the answer of MongoDB). A sort without a limit filters first and sorts the matching documents only. An index lost documents when two values had the same place in its order without being the same key: the ordered half of the index kept one bucket per place and replaced it, so with an index on the field a `Decimal128` 1 next to a long 1, a live `Instant` or `LocalDateTime` next to the document the mapper stores, a float next to a double of the same value, or any two sub-documents were not both in a range or an index-served sort, and deleting the one took the other out of them (this was so before MOR-151 for those pairs; the BSON order adds a `Date` next to a `Calendar` and an enum next to its name). A place in the order holds the buckets of every key that belongs to it now, and a `Decimal128`, `BigInteger`, `Float`, `AtomicLong` and `AtomicInteger` are keyed as the number they hold, so that an equality served by the index finds what the collection scan finds. A unique index no longer refuses the string of the 24 hex digits of an ObjectId that is stored (two values for mongod); a filter with that string still finds the id, with and without an index, as the matcher of this driver always did. A live `Instant` or `LocalDateTime` is ordered as the document that is stored for it, which makes the order total; a raw range with a live `Instant` therefore no longer finds a custom-mapped `Instant` in a list or a `Map<String, Object>` whose stored document has other keys (8 more cells of the matrix, again the answer of MongoDB). An `AtomicLong` is compared as its long (exact past 2^53). Tests: `MixedTypeSortParityTest` (10 tests; before the fix 2 failures and 7 errors on the InMemoryDriver, 0 on mongod 8), `IndexEqualKeysParityTest` (null and a missing field, and every such pair, with seven kinds of index and without one, on both drivers), `IndexOrderConsistencyTest` (the comparator of an index is a total order, and every pair of a corpus of values that compares equal under two keys lives through insert, scan, update and remove), `BsonSortOrderTest`; `PrimitiveShortOldDocumentTest` no longer skips its sort test on the InMemoryDriver, `ByteArrayValueParityTest` sorts the string and the number in one collection. `IndexHotPathBenchmark` (tag `benchmark`) measures inserts, lookups by `_id`, range scans and an index-served sort.

#### InMemoryDriver / PoppyDB: a `byte[]` is a value everywhere, not only in the matcher (MOR-137)
The matcher has compared a `byte[]` by content since the entry above; everything around it still took the array for an object. With two documents that hold an equal `byte[]` (or one document and a filter with an equal array) the InMemoryDriver answered differently from mongod in these places, all fixed: a sort on the field failed with `class [B cannot be cast to class java.lang.Comparable` (also a sort by a `byte[]` `_id`, and `$sort` in a pipeline left the binaries unordered); a range served by an index on the field ordered the keys with `ByteBuffer.compareTo`, lexicographically over signed bytes, so `{$gt: ...}` lost every longer array and every array with a byte above `0x7f`, where the same query without the index was right; `distinct` and the accumulator `$addToSet` returned an equal array once per document, `$group` made one group per document; the update operators `$addToSet` and `$pullAll` added a second equal array and pulled none; `$min` and `$max` (update operator and accumulator) compared the identity hash of the arrays or failed with a `ClassCastException`; `$expr` with `$eq`/`$ne`/`$gt`/`$gte`/`$lt`/`$lte`/`$cmp`/`$in`, `$indexOfArray`, `$max`/`$min` and the set expressions never found an equal array; and a `$set` of an equal array counted as a modification (`nModified: 1`, and the field in `updateDescription.updatedFields` of the change event). Binaries are ordered as mongod orders them, by length first and then by the bytes as unsigned values, in one method (`QueryHelper.compareBytes`) that the matcher, the index, the sort, the update operators and the aggregation share; a binary against a value of another type sorts by the BSON type. `$pullAll` now uses the BSON equality `$addToSet` has used since MOR-055, so it also pulls `1` for `1.0` and no longer pulls a sub-document whose fields are in another order, as on mongod. `ByteArrayValueParityTest` runs the same assertions against the InMemoryDriver and a real MongoDB.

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

#### A repeated operator key no longer drops a predicate when an upsert flattens its `$and` (MOR-037, from Heiko Kopp's #435)
`Morphium.simplifyQueryObject` turns a query that consists of one `$and` into a single map, so that the equalities can seed the document of an upsert (used by `Query.inc`, `push`, `pull` and their variants with `upsert`). It merged the branches with `putAll`, so a key that two branches share, such as two `$or` or two conditions on one field (`{k: {$gt: 1}}` and `{k: {$lt: 5}}`), replaced the earlier predicate and the update matched more documents than the query asked for. Branches that share a key with different predicates are not flattened any more. Cherry-picked from the 7.0 update-path stack for the next 6.x release; pinned by `SimplifyQueryObjectTest`.

#### Buffered writer: `pullAll` pulls instead of pushing, `push`/`pull`/`addToSet` use the stored field name, update values take the writer's shape (MOR-046, from Heiko Kopp's #430)
For an entity with `@WriteBuffer`, `pullAll` queued a `$push` of every element, so the elements to remove were appended instead; `push`, `pull` and `addToSet` sent the Java field name instead of the stored one; and `set`, `push`, `pushAll`, `addToSet` and `pull` handed embedded objects and enums to the driver unmarshalled (rejected by a real MongoDB with "Unhandled Data type", stored as Java objects by the InMemoryDriver). The buffered writer now sends one `$pullAll`, translates the field name and marshals the values on the calling thread with the synchronous writer's `marshallIfNecessary`. Independently of the buffer, `Query.pullAll(field, list)` and `Morphium.pullAll(query, field, list, upsert, multiple)` went through `pull` with the whole list as ONE value (`$pull: {field: [a, c]}`) and removed nothing; they call `pushPullAll` now. Ported from the 7.0 update-path stack (`29651b94a`; the `pullAll` entry points from `a81be2a4b`). Pinned by `BufferedWriterUpdateValuesTest`.

#### `Morphium.dec` with a Map or a `Number` amount subtracts, in the number's own type; the Map variants of `inc`/`dec` write the stored field names (MOR-060/061/062, from Heiko Kopp's #424)
`dec(Query, Map)` and `dec(Map<Enum, Number>, Query)` handed the amounts to `inc` unchanged and therefore added instead of subtracting. `dec` with a `Number` amount (`Query.dec(field, Integer)`, `dec(entity, field, Number)`) negated through `doubleValue()` and turned an int counter into a double on the server. The Map variants of `inc`/`dec` wrote the Java field names into `$inc`, so an entity with translated names got a stray field instead of its counter changed. The amount is now negated in its own number type and the keys are translated like every other update path. Ported from the 7.0 update-path stack (`fa03a4142`) without the dotted-path resolution, which needs the key-translation layer of that stack. Pinned by `DecIncMapVariantsTest`.

#### `Morphium.currentDate` sets the date instead of failing silently (MOR-004, from Heiko Kopp's #413)
`currentDate(query, field, ...)` delegated to `set(query, {"$currentDate": {field: 1}})`, so the operator ended up INSIDE a `$set` (`{"$set": {"$currentDate": {...}}}`). A real MongoDB rejected that with code 52 in the `writeErrors` of the returned map (no exception, the field stayed unchanged), and the InMemoryDriver reported `n=1, nModified=1` without changing anything. `Query.set` now treats a map entry whose key starts with `$` and whose value is a map as an update operator of its own (it can be mixed with plain fields and is not sent as an empty `$set` if it is the only entry), and `currentDate` sends `true` instead of `1` (MongoDB rejects an int). The InMemoryDriver rejects a `$`-prefixed field name under `$set` with code 52 like MongoDB. Cherry-picked from the 7.0 update-path stack for the next 6.x release.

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
