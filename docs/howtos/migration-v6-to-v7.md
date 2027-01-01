# Migrating from Morphium 6 to 7

**Compile first: items 1 to 9 and 77 can break the build.** Then go through the rest. The six changes with the highest risk of silently wrong data or an outage are
[`dec` with a map](#18-dec-with-a-map-subtracts), [serialization blobs](#10-data-and-clients-that-are-not-trusted), [numbers that do not fit](#11-stored-numbers-that-do-not-fit-are-refused-589), [the limit of an update or delete](#25-the-limit-of-an-update-or-delete-595), [`overrideDB`](#24-overridedb-of-a-query-is-honoured-everywhere-580) (deletes can hit another database than before) and, for PoppyDB with `--auth`, [user roles](#52-poppydb-enforces-user-roles-with---auth).

Morphium 7.0 keeps the storage format of 6.x apart from a few field types, and changes behaviour mainly in the **write path**: a rejected write is no longer silent, update documents are mapped
like `store()` maps, a few things that used to run wrongly are refused. On the read side a count that failed is no longer 0 (item 35).
Every item names what changed, how to find the code that is affected, and what to do. The list of all changes is the `CHANGELOG.md` ("7.0.0").

Come from 6.2 or older? Do [6.2 to 6.3](migration-v6_2-to-v6_3.md) first.

You run PoppyDB servers? The order of the nodes and the way back are in [Upgrading PoppyDB from 6.3 to 7.0](poppydb-upgrade-v6-to-v7.md).

## At a glance

**Build breaks**

| # | Change | You are affected if | Do |
|---|---|---|---|
| [1](#1-versions) | The Quarkus extension needs Quarkus 4 | you build or run the Quarkus extension | move the application to Quarkus 4.0 |
| [77](#77-the-spring-boot-starter-needs-spring-boot-4-556) | The Spring Boot starter needs Spring Boot 4.1 or newer | your application uses `morphium-spring-boot-starter`, `morphium-spring-boot-autoconfigure` or `morphium-spring-boot-test` | move the application to Spring Boot 4; on 3.x use the core without the starter, or stay on 6.3 |
| [2](#2-morphium-core-no-longer-brings-a-logging-backend) | morphium-core no longer brings logback | you rely on the logging backend that came with Morphium, or your Spring Boot application uses `morphium-spring-boot-starter` or `morphium-spring-boot-autoconfigure` without another Boot starter | add any SLF4J 2 provider (e.g. `logback-classic` 1.5.37) or a Boot logging starter; PoppyDB still brings logback, do not exclude it there |
| [3](#3-graaljs-is-optional) | GraalJS is an optional dependency of morphium-core, `js-scriptengine` is gone | you run `$where`, `$function` or mapReduce on the InMemoryDriver, or use `javax.script` "js" or `org.graalvm` classes that came with Morphium | declare `org.graalvm.polyglot:polyglot` and `org.graalvm.polyglot:js` (and `org.graalvm.js:js-scriptengine` for `javax.script`) |
| [4](#4-json-simple-is-replaced) | json-simple is replaced by `de.caluga.morphium.json.JsonParser`; `JsonParseException` instead of `ParseException`; parse errors no longer quote the text | your code catches or declares `org.json.simple.parser.ParseException`, uses `org.json.simple` classes that came with Morphium, or reads them from a parsed result | catch `JsonParseException`, declare json-simple yourself if your own code needs it |
| [4](#your-own-morphiumobjectmapper) | `MorphiumObjectMapper` has two new methods without a default | you implement the interface yourself instead of using or extending `ObjectMapperImpl` | implement `marshallEnum(Field, Enum<?>)` and `marshallUpdateValue(Object)`, or extend `ObjectMapperImpl` |
| [5](#5-the-jms-adapter-is-removed-573) | The JMS adapter and the `javax.jms` dependency are gone | you use `de.caluga.morphium.messaging.jms`, or `javax.jms` through Morphium | use `MorphiumMessaging`; declare the JMS API yourself |
| [6](#6-the-deprecated-top-level-setters-and-getters-of-morphiumconfig-are-removed) | The deprecated top-level setters and getters of `MorphiumConfig` are removed (146 methods, deprecated since 6.3) | your code calls `cfg.setDatabase(...)`, `cfg.addHostToSeed(...)`, `cfg.setDriverName(...)` and the like on the config itself | call the same method on the settings object: `cfg.connectionSettings().setDatabase(...)`. Properties, JSON, Quarkus and Spring configuration are not affected |
| [6](#tostring-masks-secrets-552) | `toString()` of `MorphiumConfig` masks secrets | you read a configuration back from `toString()` | use `toJson()` |
| [7](#7-sslhelpercreatetrustallsslcontext-is-removed) | `SslHelper.createTrustAllSslContext()` is removed | your code calls it | trust the certificate through a truststore with `SslHelper.createClientSslContext(...)`; for tests only, write the trust-all context into your test sources |
| [8](#8-the-legacy-opcode-classes-are-removed) | The classes `OpInsert`, `OpUpdate`, `OpDelete`, `OpGetMore`, `OpKillCursors` are removed | your code names these classes or the `WireProtocolMessage.OpCode` constants for them (a tool that reads the wire protocol) | drop that code: no supported server speaks these opcodes |
| [9](#9-one-exception-model-morphiumexception-no-wrapping-unchecked-vetoes) | One exception model: `MorphiumException` is the root, a `MorphiumDriverException` is never wrapped into a `RuntimeException`, `CacheSyncVetoException` is unchecked | you catch `RuntimeException` and look at `getCause()` for the driver error; you compare `getClass()` with `RuntimeException.class`; a `catch (RuntimeException ...)` stands before a `catch (CacheSyncVetoException ...)` | catch `MorphiumDriverException` (or `MorphiumException`) directly; reorder or drop the catch blocks the compiler names |

**Stored data: check before the first start**

| # | Change | You are affected if | Do |
|---|---|---|---|
| [10](#10-data-and-clients-that-are-not-trusted) | Java serialization blobs (`_b64data`) are neither written nor read by default, and with the setting on only for classes with `@JavaSerialized`; `class_name` is only accepted for mapped types; PoppyDB members must spell each other as in `rs-seed` | you store objects that are neither `@Entity` nor `@Embedded`, or run a PoppyDB replica set | map the classes and migrate the documents with `SerializedBlobs` **before** the application runs on them; use one seed list on all nodes |
| [11](#11-stored-numbers-that-do-not-fit-are-refused-589) | A stored number that does not fit raises when it is read | documents hold a fraction, NaN or a too large number where an entity declares `int`, `long`, `short`, `byte` (or a container or record of them), or a plain number in a `BigInteger` field, or a fraction where an `AtomicInteger`, `AtomicLong`, `LocalDate`, `LocalTime` or `Timestamp` is declared | find and correct them before the upgrade |
| [12](#12-versionfieldname--) | `@Version(fieldName)` is stored under that name | an entity has `@Version(fieldName = ...)` | migrate the field |
| [13](#13-short-and-char-fields) | `short` is stored as a number (as a field and in a list, a set, an array or a map), `char` is read back | an entity has such a field or container and documents of 6.x; code reads a `Short` out of a `Map<String, Object>` | store those documents again or run `SerializedBlobs`, a filter and a sort do not see the old form; read the value of an untyped map as a `Number` |
| [14](#14-orgbsontypesobjectid-fields-581) | `ObjectId` fields are stored as BSON ObjectId, 6.x wrote a serialization blob | your entities have fields of the type `org.bson.types.ObjectId` | convert with `SerializedBlobs`, if you query them |
| [15](#15-bigdecimal-fields) | Every update path writes a `BigDecimal` as a double, like `store()` (`findOneAndUpdate(Map)` of 6.3: Decimal128) | an entity has a `BigDecimal` field | switch on `useBsonDecimal128`, or keep exact amounts as `String` or `long`; store old documents again |
| [16](#16-an-enum-in-a-raw-map-is-written-with-its-name-mor-162) | An enum in a raw map is written with its `name()` | you put enums that override `toString()` into maps or driver commands | change the stored strings, or put the string you want into the map |
| [17](#17-a-bson-timestamp-is-read-as-mongotimestamp-576) | A BSON timestamp is read as `MongoTimestamp`, not as `Long` | code casts such a value of a raw document, an `Object` field or an untyped map to `Long` | use `MongoTimestamp.getValue()` |
| [56](#56-a-binary-keeps-its-subtype-626) | A BSON binary of a subtype other than 0, 3 and 4 is read as `org.bson.types.Binary` | a raw document, an `Object` field or an untyped map or list holds such a value (vectors, for example), or you have a `MorphiumTypeMapper` that reads it | use `Binary.getData()` and `getType()`, or declare the field as `byte[]` |

**Writes**

| # | Change | You are affected if | Do |
|---|---|---|---|
| [18](#18-dec-with-a-map-subtracts) | `dec` with a `Map` subtracts; 6.x **added** the amounts | you call `dec(Query, Map)` or `dec(Map<Enum,Number>, Query)`, above all with negative amounts | pass positive amounts, check the data |
| [19](#19-a-rejected-write-raises) | A rejected write raises | a unique index, `$pull` on a non-array or a path below a scalar was ignored before; `findOneAndUpdate(Map)` or `findOneAndDelete()` returned `null` for a failed command | catch `MorphiumDriverException`, or `query.setRaiseOnWriteErrors(false)` |
| [20](#20-a-map-without-operators-in-findoneandupdatemap-is-a-set) | A map without operators in `findOneAndUpdate(Map)` is a `$set` | you passed a whole document to replace | name the fields to keep, or `store()` |
| [21](#21-entities-for-reference-plaintext-for-encrypted) | `Query.set/push/pushAll/pull` refuse an entity for `@Reference`, plaintext for `@Encrypted` | you pushed entities into reference fields | write the id, or `store()` |
| [22](#22-update-values-are-mapped-like-store-maps) | Update values are mapped like `store()` does; raw maps follow `useBsonDateForJavaTime` for `java.time`; `findOneAndUpdate(Map)` also translates keys and maps values; a container element that cannot be read by its declared type raises | you built `Date.from(...)` or maps by hand, or a typed list, set or map holds elements of another form | pass the value, remove the workaround, set the field again in documents it wrote (setting off); correct such elements |
| [23](#23-lastchange-on-updates-583) | `@LastChange` is set by every update method, in the type of the field | a `@LastChange` field on a class without the annotation, of type `String`, `LocalDateTime`, `Instant` or another type, or on a `@WriteBuffer` class | check the timestamps, use a supported type |
| [24](#24-overridedb-of-a-query-is-honoured-everywhere-580) | A query with `overrideDB` reads and writes that database in every operation | your code calls `query.overrideDB(...)` | check every caller: deletes and updates that went to the configured database go to the other one now |
| [25](#25-the-limit-of-an-update-or-delete-595) | `limit()` of an update or delete holds in every method of the direct writer | you set `limit()` on a query you update or delete with | check what the call is meant to change |
| [26](#26-the-buffered-writer-writes-by-query-failed-writes-and-the-count-590) | A buffered write by query with a limit above 1 and `multiple` is refused; the query is read at the call; failed buffered writes are kept as unresolved; the buffer count includes a running flush | a `@WriteBuffer` class with `limit()` on a writing query, or a query changed after the call, or wait for the buffer count to be 0, or rely on the success callback | build a new query per write, drop the limit; read `getUnresolvedWrites()` |
| [27](#27-updateusingfields-with-a-callback-calls-it-606) | `updateUsingFields` calls its callback, and then runs asynchronously | you pass a callback to `updateUsingFields` or changed references with it | do not rely on the write being done, or on an exception, when the call returns; repair references written by it |
| [28](#28-encrypted-fields-no-update-writes-plain-text-593) | No update writes an `@Encrypted` field in plain text: it is encrypted or refused | you change `@Encrypted` fields with `updateUsingFields()`, or with updates of a path or a raw map | use `updateUsingFields()` or `store()`, and look for values stored in plain text |
| [29](#29-list-stores-into-a-named-collection-throw) | `storeList(list, collection)`, `saveList(list, collection)` and `store(list, collection)` throw what the writer throws; the classes of a mixed list are written in list order and not after a failure | you store lists into a named collection without a callback and never saw an exception there (6.x logged "AWrite failed" and returned) | catch `VersionMismatchException` and `MorphiumDriverException` there as around a single `store()`; do not rely on the rest of a mixed list being written |
| [30](#30-storelist-collection-callback-groups-a-mixed-list-by-class) | `store(list, collection, callback)` with a `List` and a callback of its element type groups the list by class: every class goes to the writer of that class, with one callback call per class | such a list mixes classes, above all a class with `@WriteBuffer` and one without, or the callback counts its calls | flush before you read a buffered class of such a list; expect one `onOperationSucceeded` or `onOperationError` per class |
| [31](#31-storage-listeners-store-events-and-update-events) | The post store listeners of `store()` and `store(List)` are called once per entity, with the entity and the real `isNew`, and before `onOperationSucceeded`; `modify()`, `findOneAndUpdate(Map)`, `updateOne`, `updateMany` fire update events | a `MorphiumStorageListener.postStore` or a `@PostStore` method reacts to the store of an entity that already exists, counts calls, checks `isNew` or the type of its argument; a callback relies on running before the listeners, or vetoes or counts `preUpdate`/`postUpdate` | remove the workarounds (a filter for `Map` arguments, a guard against the second call); read `isNew == false` as "updated" |
| [32](#32-findoneanddelete-does-not-use-the-read-cache-605) | `findOneAndDelete` always goes to the server | you call it on a `@Cache` class and rely on remove callbacks, cascades or cache clear messages | see the item |
| [33](#33-the-buffered-store-of-an-existing-entity) | The buffered store of an existing entity writes what `store()` writes; before, it stored an `@Encrypted` String in plaintext, a null as `{}`, a reference as the whole document, a `List<MorphiumId>` as `{"morphium id": ...}` documents, and lost writes with a `Map`, a list of Strings, a `Date` or an enum. An entity with `@Version` is written directly instead of buffered, and the single buffered store sets the auto values | an entity has `@WriteBuffer` and is stored again after it has an id, or you call `storeBuffered()`; an entity has `@WriteBuffer` and `@Version` | look for the old forms in those collections and store the documents again; set the version of documents with `version` 0, null or missing to 1 and check the ordering limit |
| [34](#34-wait_for_all_slaves-waits-for-the-journal) | `WAIT_FOR_ALL_SLAVES` sends `j: true` on a replica set | you write many entities of that level one by one, or use the in-memory storage engine of mongod | write lists, or choose another level |
| [78](#78-entity-records-mor-273) | `@Entity` records are readable; a write that would have to change the record is refused | you declare a `record` with `@Entity` | set the id before writing, use query based updates, no `@Version`/`@LastChange` |

**Reads, errors, connection, configuration**

| # | Change | You are affected if | Do |
|---|---|---|---|
| [35](#35-a-read-that-could-not-be-executed-raises) | A read that could not be executed raises: `Query.countAll()` no longer answers 0 for a failed command; the InMemoryDriver refuses a filter the wire encoder refuses | you read 0 from `countAll()`, `getCount()` or a repository `count`/`exists` as "nothing there" during an outage; unit tests put an `Optional`, a `BigInteger` or a POJO into a query | catch `MorphiumDriverException`; convert the value before it goes into the query |
| [36](#36-retries-follow-the-error-phase-a-lost-reply-is-an-unknown-write-state) | A write whose reply is lost is sent again only if the server applies it once (retryable writes); otherwise it raises `MorphiumWriteStateUnknownException`; retries follow the error phase; slower server replies, PoppyDB flow control and idle dead connections count here too; the retry settings reach the driver (default 5 / 100 ms) | you retry a write after a network error or timeout, wait on the server longer than `maxWaitTime`, run PoppyDB flow control, or set `retryReads`/`retryWrites` to false, or set `retriesOnNetworkError` | reconcile or make the write idempotent; keep `replication-flow-control-max-wait` below the client's `maxWaitTime`; set the flags to false for single attempts |
| [37](#37-transactions-599-601-602) | Transactions are applied by the commit, as a whole, with conflicts and a write concern | you use transactions, on the InMemoryDriver, PoppyDB or (commit errors in the driver) MongoDB | rerun on `TransientTransactionError`, see the item |
| [38](#38-regular-expressions-accepted-before-refused-now) | Regular expressions: a `Pattern` flag without a MongoDB option is refused; the InMemoryDriver refuses the `$options` mongod refuses | a `Pattern` with `LITERAL`, `CANON_EQ` or `UNICODE_CHARACTER_CLASS` in a query or a document; tests on the InMemoryDriver with `$options: "I"` or another unknown letter | `Pattern.quote(...)` instead of `LITERAL`; lower-case option letters |
| [39](#39-jakarta-data-refused-queries-sort-order-and-ids) | JDQL: `AND` binds stronger than `OR`, `@Is`/`Restriction`/`@First` are refused; static and dynamic sort are combined, String ids are converted | `@Query` with `OR`, Jakarta Data 1.1 types, a method with a static order and a `Sort`, derived queries with id Strings | check the queries, use `@Query` |
| [40](#40-query-api-dotted-paths-in-queryf-nearsphere-and-polygon) | On MongoDB too: `Query.f` translates dotted paths up to a `List`, `Map` or `Object` field; `nearSphere(...)` applies its maximum distance; `polygon(Polygon)` takes one ring | you filter with a dotted Java name through such a field or on an entity with `@AdditionalData`, call `nearSphere` with a maximum, or `polygon(Polygon)` | check which stored field the filter hits and the maximum distance |
| [41](#41-the-read-cache-588-579) | The id cache is used for the default collection of a class only; `asMapList()` is not cached, keys carry the value type | a `@Cache` class has its own `NameProvider`, or you have your own `MorphiumCache` | expect more queries; leave keys with `NO_ID_CACHE_SUFFIX` out of the id cache |
| [42](#42-collationtoqueryobject-returns-the-wire-values) | `Collation.toQueryObject()` returns the wire values (a number for `strength`, lower-case text for `caseFirst`/`alternate`/`maxVariable`, plus `normalization`) instead of enum objects | you read the map or compare it against enum constants | compare against `getMongoValue()`/`getMongoText()` |
| [43](#43-members-with-priority-0-are-used-598) | The drivers treat members with priority 0 as members of the set: secondary reads can reach them, and `WAIT_FOR_ALL_SLAVES` counts them | your replica set has a data-bearing member with priority 0 that should serve no reads | hide that member |
| [44](#44-the-login-mechanism-is-used-as-configured-505) | The login mechanism is used as configured, an unknown one is refused | you set `authMechanism`, also in an `atlasUrl` | remove it, or make sure the server and the user support it |
| [45](#45-the-encryption-settings-are-read-from-properties-json-and-a-resolver) | The encryption settings are read from properties, JSON and a resolver; class names are resolved; `equals` compares all fields | your configuration has entries such as `credentials_encrypted`, `credentials_encryption_key` or `encryption_key_provider_class`, which were ignored so far, or you set `messaging_class`, or compare configurations with `equals` | check these entries: they take effect now, and a wrong class name stops the start |
| [46](#46-wire-compression-is-negotiated-github-503) | Wire compression is negotiated; `zstd` works | you set a compression type on the client, or `--compressor` on PoppyDB | configure the client too if replies should be compressed; add `zstd-jni` for zstd |
| [53](#53-create_on_startup-creates-the-collections-and-indexes-of-a-new-database-615) | `CREATE_ON_STARTUP` creates the indexes of a new database | you use `IndexCheck.CREATE_ON_STARTUP` | check the log of the first start, remove duplicates |
| [54](#54-async-watches-run-on-threads-of-their-own-618) | `watchAsync`/`watchDbAsync` run on threads of their own, in parallel; pipeline and running flag of `watchDbAsync` take effect | you start async watches, above all several, with the `SingleMongoConnectDriver`, with a pipeline or your own flag, or read `getActiveThreads()` | size the connection pool for one connection per watch, see the item |
| [55](#55-borrowed-connections-of-the-wire-drivers-617-623) | `PooledDriver.getBorrowedConnections()` is keyed by the connection, not by the local port; an interrupted `SingleMongoConnectDriver.getConnection()` raises | you read that map, or interrupt threads that wait for the single connection | use the map's values; handle the `MorphiumDriverException` |
| [59](#59-the-connection-url-is-applied-completely-358) | TLS, credentials and `authSource` of `atlasUrl` are used; `+` stays a `+`; an unusable value is refused | you set `atlasUrl` | check TLS and login of the URL against the server |
| [60](#60-querytail-goes-on-while-the-collection-is-quiet-and-raises-errors-676) | `Query.tail()` goes on while the collection is quiet, and raises errors instead of returning | you call `Query.tail()` against MongoDB or PoppyDB | end it from the callback or by closing Morphium; catch the exceptions and start it again |
| [61](#61-an-aggregation-with-merge-is-retried-like-a-write-667) | An aggregation with `$merge` is retried like a write; a lost reply raises `MorphiumWriteStateUnknownException` | you run aggregations with `$merge` | reconcile, or make the `$merge` idempotent, before you run it again |
| [62](#62-localthreshold-takes-effect-625) | `driverSettings().setLocalThreshold(...)` reaches the driver; the default is -1 (off) instead of 15 | your configuration sets `localThreshold` | check the value, or remove it to keep the load distribution of 6.x |
| [64](#64-async-operations-run-in-parallel-644) | Async reads and `queueTask` run in parallel, up to a quarter of `maxConnections` | your callbacks rely on running one at a time | synchronize, or set `threadPoolAsyncOpMaxSize` to 1 |
| [65](#65-distinct-sends-the-hint-of-the-query-631) | `distinct` sends the hint of the query | you set a hint on queries that call `distinct` | the hint has to name an index |
| [66](#66-an-aggregation-with-out-or-merge-waits-for-the-write-concern-and-can-throw-687) | `$out`/`$merge` carry the write concern of the target class | you aggregate into an entity with `@WriteSafety` | set a `timeout`, handle `WriteConcernNotSatisfiedException` |
| [68](#68-jakarta-data-unknown-property-names-of-derived-methods-are-refused-jdql-literals-take-the-field-type-695) | A derived repository method, `@OrderBy` or `Sort` with an unknown property is refused; JDQL literals take the type of the field | you use repositories of Spring Boot or Quarkus | start the application once, build the Quarkus application once, correct the refused names |
| [80](#80-jakarta-data-find-delete-and-jdql-ask-for-the-stored-names-literals-of-the-wrong-type-are-refused) | `@Find`, `@Delete` and JDQL translate paths; literals of the wrong type, unknown names and updates through a list are refused; null conditions on `@Aliases` fields changed | you use `@Find`, `@Delete`, `@Query`, `@AtomicUpdate`, or `@Aliases` with derived methods | run the repository tests, check deletes on paths |
| [72](#72-conditions-on-lists-and-maps-and-what-a-failed-read-throws-mor-125-mor-126-mor-186) | Conditions on members of lists and values of maps find both stored forms; `@Embedded` values and `BigInteger` ranges are refused; a failed read raises other exceptions and texts | you use `ne`/`nin` on lists or maps, or inspect the exceptions of a read | check the conditions and the exception handling |
| [79](#79-ranges-on-members-of-lists-and-values-of-maps-mor-270) | Ranges on typed lists and maps compare both stored forms and are exact at the boundary; a range on a member that an own mapper stores as a document is refused | you use `lt`, `lte`, `gt`, `gte`, `Between` or `GreaterThan` on list members or map values | check the results; index `path.value`, no positional `$` with such a range |

**Messaging**

| # | Change | You are affected if | Do |
|---|---|---|---|
| [57](#57-waiting-for-answers-ends-with-terminate-or-an-interrupt-624) | Waiting for answers ends with `terminate()` or an interrupt | you terminate messaging while threads wait for answers, or interrupt such threads | handle `SystemShutdownException` and the interrupt flag |

**Tests with the InMemoryDriver**

| # | Change | You are affected if | Do |
|---|---|---|---|
| [47](#47-the-inmemorydriver-stores-what-a-wire-driver-reads-back) | The InMemoryDriver stores what a wire driver reads back: a raw enum is a `String`, a `Set` a `List`, a `Float` a `Double`, an `ObjectId` a `MorphiumId`; values the wire encoder refuses are refused | tests on the InMemoryDriver hand raw maps to driver commands, `rawQuery` or raw aggregation stages and assert the Java type they read back, or rely on an unencodable value being accepted | expect what MongoDB stores; `driverSettings().setInMemoryStoresEncodedForm(false)` (deprecated, 7.x only) buys time |
| [48](#48-a-hex-string-is-not-an-objectid-inmemorydriver-poppydb-604) | InMemoryDriver and PoppyDB: a hex String no longer equals an `ObjectId`/`MorphiumId` | a raw query, an `Object` field or a `List<MorphiumId>` is queried with the String of an id, or the other way round | pass the id type that is stored |
| [49](#49-operators-and-strictness-of-the-inmemorydriver-and-poppydb-401) | InMemoryDriver and PoppyDB are as strict as mongod and answer like it: documents as operands match whole documents only; geo queries answer in metres and need a geo index; `$set` stores documents literally; new nesting and path limits | unit tests run on them, or a PoppyDB client relies on `$type`, `$bits*`, array or document operands, `$currentDate` with a timestamp, date arithmetic, geo queries, or a failed `aggregate` answering nothing | fix the test data, the update or the query; expect what MongoDB answers |
| [50](#50-database-and-collection-names-follow-mongods-namespace-rules-551) | InMemoryDriver and PoppyDB refuse database and collection names that mongod refuses | an entity with `useFQN` is a nested class, a messaging topic contains `$`, or a name is very long | give the entity a `collectionName`, rename the topic |
| [51](#51-server-side-javascript-sandbox-time-limit-mongod-semantics-and-mapreduce-result-types) | Server-side JavaScript in the InMemoryDriver/PoppyDB is sandboxed, time-limited and follows mongod; mapReduce result types are BSON values instead of JSON strings/JSON objects | you run `$where`, `$function` or mapReduce on the in-memory driver or PoppyDB, read field names as `$where` globals, catch script errors as false/null, or read mapReduce results as `JSONObject`/`JSONArray`/strings | write `this.a` instead of `a`; catch the coded `MorphiumDriverException`; expect `Map`/`List`/Date/id types and numeric keys of their real type |
| [58](#58-a-unique-index-on-existing-duplicates-is-refused-616) | A unique index on existing duplicates is refused (InMemoryDriver, PoppyDB) | you create unique indexes over documents that may hold duplicates | remove the duplicates, then create the index |
| [63](#63-capped-collections-report-their-evictions-and-create-checks-what-is-there-659) | A capped collection reports evicted documents as `delete` events; `create` refuses other options for an existing collection (InMemoryDriver, PoppyDB) | you watch capped collections, or create a collection twice with different options | handle `delete` events; handle error 48 of `create` |
| [67](#67-aggregation-expressions-answer-as-mongodb-does-693) | Expressions of the InMemoryDriver and PoppyDB: null operands, number types, errors with codes, also in `find` with `$expr`; `Expr.allElementsTrue(a, b)` sends one array | you use aggregation expressions on the InMemoryDriver or PoppyDB, or `allElementsTrue`/`anyElementTrue` with several arguments | correct expectations of types and null results |
| [69](#69-collection-validators-are-enforced-630) | InMemoryDriver and PoppyDB enforce the validator of a collection and refuse unsupported `create` options | you use `schemaDef` or create collections with a `validator` | correct the documents or the rule; upgrade every PoppyDB member before you create a validator |
| [70](#70-more-operators-and-conversions-answer-as-mongodb-does-696) | InMemoryDriver and PoppyDB: `$range`, `$split`, `$objectToArray`, `$substr*`, roots and logarithms and more answer and refuse as MongoDB does | you use these operators on the InMemoryDriver or PoppyDB | check expectations and error handling |
| [71](#71-errors-and-limits-that-show-up-now-dropcollection-indexes-poppydb-wire-and-replication) | `dropCollection` raises real errors; compound index order counts; PoppyDB limits a replication cursor by bytes and names code 64 `WriteConcernTimeout` | you call `dropCollection` without a callback, or run PoppyDB | handle the exception; check the PoppyDB heap |
| [73](#73-filters-regular-expressions-collations-hints-and-pull-answer-as-mongodb-does-697) | InMemoryDriver and PoppyDB refuse invalid filters, unknown collations and hints; regular expressions, `$pull` with `$elemMatch` and `_id` queries answer as MongoDB does | you use the InMemoryDriver or PoppyDB | run your tests; correct filters, collations and hints |
| [74](#74-aggregation-paths-through-arrays-missing-values-and-accumulators-697) | InMemoryDriver and PoppyDB: `"$a.b"` through an array gives the values of the elements, `$unwind` does not go through arrays, `$group` refuses what is no accumulator, dotted names are paths, a missing field is not `null` in `$expr` | your pipelines or `$expr` filters read paths through arrays or use other expressions as accumulators | check the results; use an accumulator in every `$group`/`$bucket` field |
| [75](#75-the-projection-of-find-and-findandmodify-701) | InMemoryDriver and PoppyDB: an inclusion with `_id: 0` no longer answers every field, projections MongoDB refuses are refused | your tests use projections | ask for every field the code reads |
| [76](#76-createindexes-refuses-what-mongodb-refuses-702) | InMemoryDriver and PoppyDB refuse index definitions MongoDB refuses; two indexes on one key are possible; PoppyDB names messaging indexes as Morphium does | your tests create indexes on the InMemoryDriver, or PoppyDB holds messaging collections of 6.x | correct the definitions; drop the old `msg_*` indexes |
| [81](#81-explicit-collations-match-as-on-mongodb-inmemorydriver-poppydb-709) | Explicit collations match as on MongoDB with icu4j, and stages and update operators use them; `caseFirst` and `backwards` are refused where mongod refuses them | you use a collation with the InMemoryDriver or PoppyDB | add `com.ibm.icu:icu4j` to an application that uses the InMemoryDriver, check tests that assert collated results |

**PoppyDB operators**

| # | Change | You are affected if | Do |
|---|---|---|---|
| [52](#52-poppydb-enforces-user-roles-with---auth) | PoppyDB enforces the stored user roles with `--auth` (`--authorization` defaults to `true`); `system.*` needs `root`, `netty-all` is gone, the replication cursor cap follows `replay-buffer-events` | you run PoppyDB with `--auth` and users still have `roles: []` or the wrong roles | list users, give every application user the roles it needs (or set them in the users file and raise its `version`), and use `--authorization false` only as the temporary fallback (removed in 7.1) |

## Build breaks

### 1. Versions

The Quarkus extension is built and tested against **Quarkus 4.0.1**; Quarkus 3.x is not supported any more. The `MorphiumId` JSON module of the extension is written for Jackson 3 (`tools.jackson`, `JsonMapperBuilderCustomizer`), which comes with Quarkus 4.
Do the [Quarkus 4.0 migration](https://github.com/quarkusio/quarkus/wiki/Migration-Guide-4.0) of your application first (Java 21 stays the minimum). Two points that touch Morphium applications:

- Quarkus 4 runs its tests on JUnit 6. An application that pins `junit-jupiter-params` (Morphium's parent pom does, for the core tests) has to take the version of the Quarkus BOM for the Quarkus tests (`QuarkusUnitTest` is `QuarkusExtensionTest` for extension authors).
- The Quarkus 4.0.1 BOM manages `jakarta.data-api` 1.1.0-M4. Morphium builds and tests its Jakarta Data support against 1.0; the extension, its integration tests and the showcase run on 1.0 (pinned). Jakarta Data 1.1 features are refused at build time (item 39). Pin 1.0 in your application's `dependencyManagement` if you use Jakarta Data repositories.
- The `scram-client` pin of `docs/quarkus-extension.md` is not needed on the Quarkus 4.0.1 BOM (it manages 3.3).
- The `MorphiumId` hex serialization is registered for the Jackson 3 mapper of Quarkus only; a Jackson 2 `ObjectMapper` that a library builds itself does not get it.
- On Quarkus 3 the extension fails with a `NoSuchMethodError` or a missing class (Dev Services, the Jackson module) and not with a message: move the application to Quarkus 4 first.

### 77. The Spring Boot starter needs Spring Boot 4 (#556)

The starter of 6.x is built on Spring Boot 3. The starter of 7.0 is built and tested with Spring Boot 4.2.1 and needs 4.1 or newer (3.x and 4.0 have no open source support any more).

- `spring-boot-starter-aop` is `spring-boot-starter-aspectj` in Boot 4. It comes with the Morphium starter now: remove a `spring-boot-starter-aop` of your own. In 6.x `@MorphiumTransactional` silently did nothing in an application without it; such methods now run in a transaction.
- The health classes moved from `org.springframework.boot.actuate.health` to `org.springframework.boot.health.contributor`. An own `morphiumHealthIndicator` bean implements the new `HealthIndicator`.
- Import the Spring Boot parent or BOM: without it the starter brings `spring-boot-autoconfigure` 4.2.1.

On Spring Boot 3.5 with the Boot BOM the 7.0 starter starts, but the `morphium` health indicator is silently missing; without the BOM the application does not start.

**Affected:** applications that use `morphium-spring-boot-starter`, `morphium-spring-boot-autoconfigure` or `morphium-spring-boot-test`. The Morphium core does not depend on Spring.

**Do:** follow the [Spring Boot 4.0 migration guide](https://github.com/spring-projects/spring-boot/wiki/Spring-Boot-4.0-Migration-Guide), then move to 4.1 or newer. If you must stay on 3.x, use `de.caluga:morphium` without the starter and declare the `Morphium` bean yourself (the Boot 3 BOM manages Commons Lang 3.17.0: set `commons-lang3.version` to 3.18.0 or later), or stay on Morphium 6.3.

### 2. morphium-core no longer brings a logging backend

`morphium-core` used to declare `ch.qos.logback:logback-core` and `logback-classic` in compile scope, so every application using Morphium got Logback transitively. Both are in `test` scope now: Morphium calls SLF4J and any SLF4J 2 provider works, it just no longer chooses one for you. Without a provider SLF4J prints its "No SLF4J providers were found" warning once and logs nothing.

**Affected:** applications that relied on Logback coming with Morphium. Add a provider of your choice, for example:

```xml
<dependency>
    <groupId>ch.qos.logback</groupId>
    <artifactId>logback-classic</artifactId>
    <version>1.5.37</version>
</dependency>
```

Keep the version explicit: your application does not inherit the dependency management of Morphium's parent POM, so use the current Logback 1.5.x release or another SLF4J 2 provider.

Two special cases:

- **PoppyDB still brings Logback.** The `poppydb` module is an application and keeps `logback-core` and `logback-classic` in compile scope: `LogRingBuffer` extends a Logback appender and the server installs it at startup. Embedding PoppyDB therefore still adds Logback, and excluding it breaks the PoppyDB server.
- **Spring Boot applications:** `morphium-spring-boot-starter` does not depend on `spring-boot-starter`, and `morphium-spring-boot-autoconfigure` got Logback only through Morphium so far. An application without any other Boot starter (which would bring `spring-boot-starter-logging`) must add a logging backend itself, for example `spring-boot-starter-logging` or `logback-classic`. Quarkus applications are not affected; Quarkus provides its own SLF4J provider (JBoss LogManager).

### 3. GraalJS is optional

`morphium-core` declares `org.graalvm.polyglot:polyglot` and `org.graalvm.polyglot:js` as optional, so an
application no longer gets GraalJS and Truffle (about 65 MB of jars) with Morphium. Everything except JavaScript
works without them. `$where`, `$function` and mapReduce on the InMemoryDriver fail with `JavaScript is not
available: add org.graalvm.polyglot:js (GraalJS) to the classpath` (code 6108304 for `$where`, 31264 otherwise).
Against MongoDB nothing changes: the server runs the scripts. PoppyDB depends on GraalJS itself.

**Do:** if you need one of these operations on the InMemoryDriver (often only in tests, then in `test` scope), add:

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

`org.graalvm.js:js-scriptengine` (the `javax.script` engine "js") is not a dependency of Morphium any more. If your
own code asked a `ScriptEngineManager` for "js" and relied on getting it through Morphium, declare that artifact
yourself; without it `getEngineByExtension("js")` returns `null`.

### 4. json-simple is replaced

Morphium reads JSON (dumps of the InMemoryDriver, `@Encrypted` documents and lists, `createFromJson`, `deserialize(cls, json)`,
`matchesJsonSchema`, schema definitions of `@Entity`, the PoppyDB users file) with its own parser and no longer depends on
`com.googlecode.json-simple`. What is accepted and what it is read as does not change, so dumps and encrypted values written by 6.x stay
readable. The differences:

- `org.json.simple.parser.ParseException` is gone from the signatures of `MorphiumConfig.createFromJson`,
  `MorphiumObjectMapper.deserialize(cls, String)` and `InMemoryDriver.restore`, `restoreFromFile` and `restoreAllFromDirectory`. They name
  `de.caluga.morphium.json.JsonParseException` now, which is unchecked (a `MorphiumException`). `Query.matchesJsonSchema` throws it
  as it is.
- Parsed objects and arrays are not `org.json.simple.JSONObject` and `JSONArray` any more. They are `Map` and `List` as before, their
  keys keep the order of the text, and `toString()` is JSON.
- A message about broken JSON names the position and does not quote the text.
- Objects and arrays may be nested 1000 deep, a dump or a text that is deeper is refused.
- A dump with a whole number beyond a long (a large `BigInteger`) could not be restored; it is restored now.
- `Utils.toJsonString` and `Utils.writeJson` write `null` for a null element of a list or array, where they left the place empty (#611).
- A dump holds NaN and Infinity as `{"class_name": "java.lang.Double", "value": "NaN"}`, not as a string. A 6.x process that is rolled back onto
  such a dump reads this as a document, and an entity with a `double` field there cannot be read.
- A dump keeps the type of numbers (#714): after a restore on the InMemoryDriver or PoppyDB an `int` is an `Integer` again, 6.x gave a `Long`, and a
  decimal is a `BigDecimal` (or `Decimal128`), not a `Double`. Dumps of 6.x are read as before. A 6.x process reads a small `long` of a new dump as a
  `Double` and a decimal as a document.

**Do:** replace `catch (ParseException e)` with `catch (JsonParseException e)`; if your own code uses `org.json.simple`, add
`com.googlecode.json-simple:json-simple:1.1.1` to your application.

#### Your own `MorphiumObjectMapper`

A class that implements the interface `MorphiumObjectMapper` directly has to add two methods. A class that extends `ObjectMapperImpl` inherits them.

- `Object marshallEnum(Field field, Enum<?> value)`: the stored value of an enum, its name or its ordinal, as the `@Enumerated` of the field or the enum type of the settings says. `field` can be `null`.
- `Object marshallUpdateValue(Object value)`: the value of a whole field in an update document, in the shape `store()` writes for it (item 22). It must not modify its argument.

The other new methods of the interface have a default. `deserialize(cls, String)` must not declare `ParseException` any more, see above.

### 5. The JMS adapter is removed (#573)

`de.caluga.morphium.messaging.jms` (`JMSConnectionFactory`, `Context`, `Producer`, `Consumer`, the message classes) is gone, and `morphium-core` no longer brings
`javax.jms:javax.jms-api`. The adapter was experimental and did not work as JMS: the receiver could not read the body of a text, map, bytes or object message, and queue
and topic were swapped (a queue message went to every consumer, a topic message to one).

**Do:** use `MorphiumMessaging` directly. A queue is an exclusive message (one listener gets it), a topic is a normal message (every messaging instance with a
listener for the topic gets it):

```java
MorphiumMessaging receiver = morphium.createMessaging();
receiver.start();
receiver.addListenerForTopic("orders", (messaging, msg) -> {
    process(msg.getValue());
    return null; // or an answer
});

MorphiumMessaging sender = morphium.createMessaging();
sender.start();
// queue: exactly one of the listening instances
sender.sendMessage(new Msg("orders", "new order", "4711").setExclusive(true));
// topic: every listening instance
sender.sendMessage(new Msg("orders", "new order", "4711"));
```

`sendAndAwaitFirstAnswer` replaces a send that waits for an acknowledgement. An application that used the `javax.jms` API which came with Morphium declares that
dependency itself.

### 6. The deprecated top-level setters and getters of `MorphiumConfig` are removed

`MorphiumConfig` is a holder of eleven settings objects since 6.0 (`connectionSettings()`, `clusterSettings()`, `driverSettings()`, `authSettings()`, `cacheSettings()`,
`writerSettings()`, `threadPoolSettings()`, `objectMappingSettings()`, `collectionCheckSettings()`, `messagingSettings()`, `encryptionSettings()`). The old setters and getters
on the config itself only passed the call on. They are deprecated since 6.3 and removed in 7.0 (#172): 146 methods, the complete list is in the [appendix](#appendix-removed-morphiumconfig-methods).

```java
// 6.x
MorphiumConfig cfg = new MorphiumConfig();
cfg.setDatabase("mydb");
cfg.addHostToSeed("localhost", 27017);
cfg.setDriverName("PooledDriver");
cfg.setMaxConnections(50).setRetriesOnNetworkError(3);
int window = morphium.getConfig().getMessagingWindowSize();

// 7.0
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("mydb");
cfg.clusterSettings().addHostToSeed("localhost", 27017);
cfg.driverSettings().setDriverName("PooledDriver");
cfg.connectionSettings().setMaxConnections(50).setRetriesOnNetworkError(3);
int window = morphium.getConfig().messagingSettings().getMessagingWindowSize();
```

The methods of the settings objects exist since 6.0, so the code can be changed on 6.3 first and compiles on both.

**Only Java calls are affected.** The keys of a properties file, of `MorphiumConfig.fromProperties(...)`, `createFromJson(...)`, `asProperties()`, `toJson()` and `toString()` are the names
of the fields of the settings objects (`maxConnections`, `max_connections`, also with a prefix), not names of setters: every key of 6.3 is read as before.
`quarkus.morphium.*` and the `morphium.*` properties of the Spring Boot starter are unchanged as well.

Three things differ from a plain "put the settings object in between":

- **A chain ends at the settings object.** The old setters returned the `MorphiumConfig`, the setters of a settings object return that settings object (a few return `void`).
  `cfg.setDatabase("x").setDriverName("y")` becomes two statements, because the two values live in different settings objects.
- **Eleven methods have another name:** `setReplicasetMonitoring(b)` is `clusterSettings().setReplicaset(b)`, `isAutoValuesEnabled()` / `setAutoValuesEnabled(b)` are
  `objectMappingSettings().isAutoValues()` / `setAutoValues(b)`, and the `enable...()` / `disable...()` pairs are the setter with `true` / `false`.
- **`heartbeatFrequency` exists three times.** `setHeartbeatFrequency(int)` on the config set the one of `driverSettings()`; `connectionSettings()` and `clusterSettings()`
  have a field of the same name. Take `driverSettings()` to keep the behaviour.

**Stays deprecated:** `MorphiumConfig.setDefaultReadPreferenceType(String)` is the one deprecated delegate that is still there, now with `forRemoval = false`. It is not a pure delegation: it throws a
`RuntimeException` for an unknown type name, `driverSettings().setDefaultReadPreferenceType(String)` logs the name and keeps the previous read preference. Move to the settings
method where a wrong name cannot occur (a constant), and keep in mind that the check is gone where the name comes from outside.

**Deprecated in 7.0:** `setUuidRepresentation` on `MorphiumConfig` and on `driverSettings()`, `driverSettings().getUuidRepresentation()` and the same pair on the drivers
(`DriverBase`), all `@Deprecated(since = "7.0", forRemoval = false)`. The setting has no effect and never had one: a `UUID` is written as binary subtype 4, subtype 3 is read
as Java legacy. They stay so that existing configurations start; a value other than `STANDARD` is named in one warning at start. Drop the calls and the property.

**Not deprecated, still on the config:** `getCursorBatchSize()` / `setCursorBatchSize(int)`, `getSslContext()` / `setSslContext(SSLContext)`, `isUseSSL()` / `setUseSSL(boolean)`,
`isSslInvalidHostNameAllowed()` / `setSslInvalidHostNameAllowed(boolean)`, `getAuthMechanism()` / `setAuthMechanism(String)`,
`isAutoIndexAndCappedCreationOnWrite()` / `setAutoIndexAndCappedCreationOnWrite(boolean)`, `getRestoreData()` / `setRestoreData(Map)`.

**Find it:** compile. Every call is a `cannot find symbol ... location: class MorphiumConfig`, and the [table in the appendix](#appendix-removed-morphiumconfig-methods) names the replacement. To see the size of the job before the
upgrade, compile on 6.3 with `-Xlint:removal -Xmaxwarns 10000` (every call is a warning "... in MorphiumConfig has been deprecated and marked for removal"), or search with

```
grep -rnE '(getConfig\(\)|[cC]onfig|[cC]fg)\.(set|get|is|add|enable|disable)[A-Z][A-Za-z]*\(' --include='*.java' src
```

which finds the calls on a variable or field whose name ends in `config` or `cfg` and on `getConfig()`. It also finds the methods that stay and calls on other classes with such
a name, and it misses a config held in a variable of another name; the compiler does not.

#### `toString()` masks secrets (#552)

`toString()` of the configuration shows the password as `***`, replaces the userinfo of `atlasUrl`, masks an authority that is not a clean host list as a whole and an ambiguous URI entirely; secrets in query options are not redacted. To export a configuration and read it back with `createFromJson(...)`, use `toJson()` instead of `toString()`; it contains the secrets in clear text.

### 7. `SslHelper.createTrustAllSslContext()` is removed

The method returned an `SSLContext` that accepts every certificate. It was meant for tests, but it was public API of the
main artifact and easy to pick up by accident. It is gone in 7.0 and was not deprecated in a 6.x release before.

**Affected:** code that calls `SslHelper.createTrustAllSslContext()`; it does not compile any more.

**In 7** import the server certificate, or the CA that signed it, into a truststore and use it:

```java
// keytool -importcert -noprompt -alias server -file server.pem -keystore truststore.jks -storepass changeit
cfg.connectionSettings()
   .setUseSSL(true)
   .setSslContext(SslHelper.createClientSslContext("truststore.jks", "changeit"));
```

A test that cannot do that keeps its own trust-all context in the test sources; the snippet is under
[Testing with Self-Signed Certs](../ssl-tls.md#testing-with-self-signed-certs). `setSslInvalidHostNameAllowed(true)` is
unchanged; it only switches the hostname check off.

### 8. The legacy opcode classes are removed

`OpInsert`, `OpUpdate`, `OpDelete`, `OpGetMore` and `OpKillCursors` in `de.caluga.morphium.driver.wireprotocol` do not exist any more, and neither do the constants
`OP_INSERT`, `OP_UPDATE`, `OP_DELETE`, `OP_GET_MORE` and `OP_KILL_CURSORS` of `WireProtocolMessage.OpCode`. Morphium never sent these messages in 6.x: every command is an OP_MSG.
No supported server speaks the opcodes either, MongoDB removed them on the server side in 6.0. An application is only affected if it names the classes itself, which a tool
that reads or writes the wire protocol might do.

`OpQuery` and `OpReply` stay, for one purpose: PoppyDB answers the legacy `isMaster` handshake that old drivers and tools open a connection with.

A peer that still sends one of the removed opcodes gets an error: `WireProtocolMessage.parseFromStream` throws a `MorphiumDriverNetworkException` that names the opcode, and
PoppyDB answers `{ok: 0, code: 115, errmsg: "Unsupported opcode ..."}` and keeps the connection open.

**Find it:** `import de.caluga.morphium.driver.wireprotocol.Op(Insert|Update|Delete|GetMore|KillCursors)`, `OpCode.OP_(INSERT|UPDATE|DELETE|GET_MORE|KILL_CURSORS)`.

### 9. One exception model: `MorphiumException`, no wrapping, unchecked vetoes

Up to 6.x the exceptions of Morphium had no common type, some read methods hid the driver error inside a `RuntimeException`, and of the two veto exceptions one was checked
and one was not (#210). In 7.0:

**A common root.** `de.caluga.morphium.MorphiumException extends RuntimeException`. `MorphiumDriverException` (with `MorphiumDriverNetworkException`,
`MorphiumDriverNoReplyException`, `MorphiumWriteStateUnknownException`, `MorphiumDocumentTooLargeException`, `WriteConcernNotSatisfiedException`, `BulkWriteException`,
`FunctionNotSupportedException`, `OpMsgChecksumException`), `VersionMismatchException`, `MorphiumAccessVetoException`, `CacheSyncVetoException`, `MessageRejectedException`
and `SingleCollectionMessaging.MessageTimeoutException`/`SystemShutdownException` extend it. All of them were `RuntimeException`s before (apart from
`CacheSyncVetoException`, see below) and still are, so `catch (RuntimeException e)` and `catch (Exception e)` catch what they caught. Errors in the arguments of a call stay
`IllegalArgumentException`, `NullPointerException` and `UnsupportedOperationException`; `CacheEventVetoException` stays a JCache `CacheEntryListenerException`.

**No wrapping.** These methods raised `new RuntimeException(e)` with the real exception as the cause; they raise the exception itself now:

| Method | 6.x | 7.0 |
|---|---|---|
| `Query.asList()` and what calls it (`Morphium.find(Query)`, `readAll(...)`, `findByField(...)`) | `RuntimeException`, cause `MorphiumDriverException` | `MorphiumDriverException` |
| `Query.asMapList()` | `RuntimeException`, cause `MorphiumDriverException` | `MorphiumDriverException` |
| `QueryIterator` (`asIterable(...)`, `asMapIterable()`, `stream(...)`, `Morphium.iterateAll(...)`): `hasNext()`, `next()`, `nextMap()`, `available()` | `RuntimeException` around everything, also around a `MorphiumAccessVetoException` of a `@PostLoad` method | the exception itself |
| `Query.tail(...)` | `RuntimeException` "Error running command" | the exception itself |
| `Morphium.reread(...)` | `RuntimeException` | the exception itself; a checked one (or an `Error`) as the cause of a `MorphiumException` |
| `Morphium.distinct(String, Class, Collation)`, `distinct(String, String, Collation)` | `RuntimeException` | `MorphiumDriverException` |
| `Morphium.ensureCapped(...)`, `Morphium.insertList(List, String, callback)`, `MorphiumWriter.remove(List, callback)` without a callback | `RuntimeException` | the exception itself |
| `Morphium.insertList(List)`, `Morphium.insert(...)` with a list and what calls them (the Jakarta Data `insertAll`) on a duplicate key; `insert(...)` of a single object already raised the exception itself in 6.3 | the `MorphiumDriverException` as the cause of a wrapping exception | the `MorphiumDriverException` itself, `isDuplicateKey()` is `true`; code that unwraps with `getCause()` or `rootCause()` must also look at the exception itself |
| every synchronous write, for an exception that is neither a `MorphiumDriverException` nor a `VersionMismatchException` (an `IllegalArgumentException` of the mapper, a `MorphiumAccessVetoException` of a storage listener, ...) | `RuntimeException` with that exception as the cause | the exception itself |
| reading a document that cannot be mapped (`ObjectMapper.deserialize`), a lazy reference that cannot be loaded | `RuntimeException` around the cause | a `RuntimeException` of the mapper or the driver itself; a checked cause inside a `MorphiumException` |

A checked exception that Morphium cannot pass on (reflection, I/O, an interrupt) is the cause of a `MorphiumException` where it was the cause of a bare `RuntimeException`.

```java
// 6.x
try {
    orders = query.asList();
} catch (RuntimeException e) {
    if (e.getCause() instanceof MorphiumDriverException mde && mde.isDuplicateKey()) { ... }   // 7.0: e IS the MorphiumDriverException, getCause() is something else
}

// 7.0
try {
    orders = query.asList();
} catch (MorphiumDriverException e) {
    ...
}
```

**Vetoes are unchecked.** `CacheSyncVetoException` extends `MorphiumException` like `MorphiumAccessVetoException`; it was a checked `Exception`. The `throws` clauses of
`CacheSyncListener.preClear(Class)` and `MessagingCacheSyncListener.preSendClearMsg(Class, Msg)` (and of `MessagingCacheSynchronizer.firePreSendEvent`,
`AbstractCacheSynchronizer.firePreClearEvent`) are gone. A listener that declares `throws CacheSyncVetoException` still compiles, and so does a `catch
(CacheSyncVetoException e)`. What does not compile any more: a `catch (CacheSyncVetoException e)` that stands **behind** a `catch (RuntimeException e)` of the same `try`
("exception has already been caught"). And a `catch (RuntimeException e)` around your own call of a listener now catches the veto, too.

**Unsupported operations** raise `UnsupportedOperationException` instead of a bare `RuntimeException`: `Statistics.put/putAll/remove`, `loadAll`, `invoke` and `invokeAll` of
the JCache `CacheImpl`, `$accumulator` in a `$group` on the InMemoryDriver, `SaslAuthCommand.executeAsync()`.

**Find it:** `getCause()` near a call of Morphium, especially `getCause() instanceof MorphiumDriverException`; `e.getClass() == RuntimeException.class` and
`assertEquals(RuntimeException.class, ...)` or `hasCauseInstanceOf(...)` in tests; `catch (CacheSyncVetoException`.
**What to do:** catch `MorphiumDriverException` for "the database could not do it", `MorphiumException` for "Morphium could not do it". Code that walks the whole cause
chain for a `MorphiumDriverException` works unchanged. Nothing changes on the wire or in stored data: no exception is stored or sent as a serialized object.

## Stored data: check before the first start

### 10. Data and clients that are not trusted

- **`objectMappingSettings().objectSerializationEnabled` is `false`** (6.x: `true`), and it applies to reading as well. 6.x stored an object that is neither `@Entity` nor `@Embedded` and has no custom mapper as a Java
  serialization blob (`{_b64data: ...}`) and deserialized every blob it found, whatever the setting said. 7.0 throws an `IllegalArgumentException` in both directions. That includes sets inside lists and maps, which old
  versions wrote as a blob. Two blobs of 6.x are still read with the setting off: a `short` (item 13) and an `ObjectId` (item 14).
- **A blob is read and written within limits, with the setting on as well** (MOR-180): refused with an `IllegalArgumentException` are a blob whose arrays have more than
  `objectMappingSettings().setJavaSerializationMaxArrayLength(...)` elements in total (default 16 777 216, all arrays of the blob added up), objects nested deeper than
  `objectMappingSettings().setJavaSerializationMaxDepth(...)` (default 200) and a stream of more than 16 MiB. The array is refused before it is allocated; a blob of 60 bytes could
  declare an `int[Integer.MAX_VALUE - 8]` and use 8 GB. Writing checks the same: Morphium reads the new blob back (the `readObject` and `readResolve` methods of the classes run)
  and stores nothing if that fails. A legitimate blob beyond a limit (a `long[]` of 20 million values, a chain of 300 linked objects) needs the setting raised first;
  `SerializedBlobs` uses the same settings.

  **Migrate the documents** (recommended):

  1. Annotate the class with `@Embedded`, or register a `MorphiumTypeMapper`. Keep `implements Serializable` and change nothing else yet: without a fixed `serialVersionUID`, a new field or method makes the blobs unreadable.
     The annotation does not.
  2. Look at what is there, then convert it, while no instance writes to the collection. The setting stays off:

     ```java
     SerializedBlobs.in(morphium, Owner.class).report();                   // {com.example.Price=1200, java.util.HashSet=3}, writes nothing
     SerializedBlobs.in(morphium, Owner.class).allow(Price.class).apply(); // number of changed documents
     ```

     `allow(...)` names the classes that may be created from a blob in this run, with their superclasses and the types of their fields. Enums and the usual JDK types (strings, numbers, dates, collections) need no entry, and neither does an `ObjectId` (item 14).
     Every blob is converted before the first write: if one fails, the exception names the document and nothing is written. The documents of the collection are held in memory. A second run finds nothing to do.
  3. Remove `Serializable` if nothing else needs it.

  Until a document is migrated, reading it fails, also when its class is `@Embedded` by now. It never becomes an empty object.

  **Keep the blobs** only if there is no other way: `objectMappingSettings().setObjectSerializationEnabled(true)`, and `@JavaSerialized` on every class in the blob that is not an enum or a usual JDK type. Any other class is refused when it is
  written and when it is read, before an object of it is created. A `jdk.serialFilter` of the JVM applies in addition.
- **`class_name` in a document** is only accepted for `@Entity` and `@Embedded` classes, enums and classes with a custom mapper. Any other class of the classpath is refused.
- **`mapReduce` on the InMemoryDriver and PoppyDB** runs without access to Java: `Java.type(...)` fails.
- **PoppyDB** refuses compressed messages that unpack to more than 48 MB, and takes heartbeats and vote requests only from members of its own `rs-seed`. All nodes must use the same spelling of the host names, a node
  that is listed differently is logged as `not in the seed list of this node`.

**Find it:** `db.collection.find({"field._b64data": {$exists: true}})`, and fields whose type has no Morphium annotation.

### 11. Stored numbers that do not fit are refused (#589)

- `BigInteger`: 6.x read a plain number as hexadecimal digits (a stored 31 came back as 49) and failed on a double. It is read as its value now; a fraction, NaN
  and an infinity are refused. A String and the `{type, value}` document that Morphium writes are still hexadecimal.
- `Instant`, `LocalDateTime` in the form `{seconds, nanos}` / `{sec, n}`: a member with a fraction, or out of range, is refused.
- `int`, `long`, `short` and `byte`, primitive or boxed, as field, record component, array or collection element and map value: 6.x truncated a fraction (1.5
  was read as 1), wrapped a number out of range (3000000000 in an `int` was -1294967296, 300 in a `byte` 44) and read NaN as 0. All of these raise now. A whole
  number of another type is still converted (`1.0` is 1). A BSON timestamp in such a field counts with its raw 64 bit value (item 17), so it does not fit an `int`.
- `AtomicInteger`, `AtomicLong` (also as list and map elements), `LocalDate`, `LocalTime` and `java.sql.Timestamp` (#578): any number type is read now. A fraction or a number out of range raises an `IllegalArgumentException`;
  an `AtomicInteger` or `AtomicLong` element of a list or map was truncated or wrapped before.
- `java.sql.Timestamp` (MOR-124): a BSON date is read as well, so a document written by a raw map (`BsonEncoder` writes a `Timestamp` as a date) can be read back; it raised "Deserialization failed for field" before. The mapper still *writes* a long, so a typed filter does not find the raw-written date and a raw filter does not find the mapper-written long (decision: MOR-235).
- `float` and `double` round as before, large integers too. A finite number that would become an infinity is refused.
- `Date`, `Boolean` and `String` fields convert a stored number as before (`Date` drops a fraction, `Boolean` is true for a number whose `int` value is 1).
- The `SingleValueMapper`, new in 7, refuses a number that does not fit its component.

**What an application sees:** a plain field raises an `IllegalArgumentException` ("Cannot read field 'count' of com.example.Order from the value 1.5: The
number 1.5 is no int"), a record component the same ("Cannot read component ..."), a container element a `RuntimeException` that names field and position; the
cause is an `IllegalArgumentException` in every case. The read that hits the document fails as a whole: **one such document makes `asList()`, an iteration or an
aggregation over it fail**, not only the read of that document.

**Do:** look for such values before the upgrade. MongoDB (mongosh), for a field `count`; replace the bounds for the other types (`byte` -128 to 127, `short`
-32768 to 32767, `long` `Long("-9223372036854775808")` to `Long("9223372036854775807")`):

```javascript
const bad = v => ({$cond: [{$isNumber: v},
    {$or: [{$lt: [v, -2147483648]}, {$gt: [v, 2147483647]}, {$ne: [v, {$trunc: v}]}]},
    false]});

db.orders.find({$expr: bad("$count")})

// a list, set or array field "counts" (the field is an array or missing)
db.orders.find({$expr: {$anyElementTrue: [{$map: {input: {$ifNull: ["$counts", []]}, as: "v", in: bad("$$v")}}]}})

// a float field: finite values beyond its range
db.orders.find({$and: [{price: {$type: "number"}}, {price: {$nin: [Infinity, -Infinity]}},
    {$or: [{price: {$gt: 3.4028235e38}}, {price: {$lt: -3.4028235e38}}]}]})
```

For a field inside an embedded document use its path (`"$inner.count"`). If code relied on the hexadecimal reading of a number that another writer stored in a
`BigInteger` field, store the value as a String.

### 12. `@Version(fieldName = ...)`

The version is stored under the name of `fieldName` now (6.x wrote it under the Java name while filters used `fieldName`). Documents written before keep the Java name: they read back with a version of 0
and are not found by a filter on the stored name. Rename the field in those documents, or remove the `fieldName`.

### 13. `short` and `char` fields

A `short`/`Short` field was written as a Base64 Java-serialization blob (`{_b64data: ...}`) and is a number now. A document that 6.x wrote is **read** for a `short` and for a `Short` field, but a
filter does not find it and a sort puts it behind every number (on MongoDB and, since MOR-151, on the InMemoryDriver, which raised an error for such a sort before): MongoDB compares a sub-document with a number, and a sub-document is after a number. `f("sh").eq((short) 7)` finds the new documents only.
Store those documents again (load, `store()`), or migrate the field in the database. A field that you queried by hand as a blob has to be queried as a number. `char`/`Character` is read back.

**A `Short` in a container** (MOR-173) follows the field: the element of a `List<Short>`, a `Set<Short>`, a `short[]` or a `Short[]` and the value of a `Map<String, Short>` or of a
`Map<String, Object>` is stored as a number (an int32), by `store()` and by every update (`push`, `addToSet`, `$each`, `set` of a whole list or map, a positional target, bulk requests, the buffered
writer). 6.x wrote each of them as the blob.

- **What is read.** With a declared element type (`List<Short>`, `Map<String, Short>`, `short[]`, ...) the number and the blob of 6.x are read as a `Short`, the blob whatever
  `objectSerializationEnabled` says (item 10). A number that is no short (70000, 1.5) is refused, as it is for a field.
- **Without a declared type** (`Map<String, Object>`, `List<Object>`) the number is read as an **`Integer`**: BSON has no short, and nothing says that the value was one. 6.x returned a `Short` there,
  so `(Short) map.get("k")` fails with a `ClassCastException` for a document that 7.0 wrote; read it as `((Number) map.get("k")).shortValue()`, which is right for both. The blob of 6.x is still read
  as a `Short` in such a position, so a collection holds both until the documents are stored again.
- **What a filter finds.** `f("list").eq((short) 7)`, `in`, a range and an aggregation `$match` find the number. They do not find the blob of 6.x, as for a field: store those documents again, or run
  `SerializedBlobs.in(morphium, Entity.class).apply()` (item 10), which writes the number in place of every `Short` blob.
- `pull("list", (short) 7)` removes the number; it does not remove a blob.
- Every other type keeps the form it had in a container (a `Character` or a `LocalDate` element is still `{value: ...}`, see the [update pitfalls](update-pitfalls.md), section 9).

### 14. `org.bson.types.ObjectId` fields (#581)

Fields, `@Id`, list and set elements, map values and array elements of the type `ObjectId` are stored as a BSON ObjectId. A `MorphiumTypeMapper` of your own for
`ObjectId` keeps winning, there is nothing to change.

6.x stored such a value as a Java serialization blob (`{_b64data: ...}`). 7 reads that blob, also while Java serialization is switched off, and writes the value as
an ObjectId at the next store of the document. Until then a query by the `ObjectId` does not match it.

**Do:**
- Convert the blobs with `SerializedBlobs.in(morphium, Owner.class).apply()` (item 10), if you query these fields. It handles fields, list elements, map values
  and embedded documents and needs no `allow(...)` for an `ObjectId`. `SerializedBlobs` refuses a collection with a blob as `_id` and writes nothing.
- A blob as `_id` is not replaced by `store()`: the `_id` is part of the filter, so a second document with the native `_id` is written. Copy such documents and
  delete the old ones (raw commands), and update what refers to the old `_id`.

A hex String is not converted: a document that holds a String where the entity declares an `ObjectId` cannot be read, and `f("field").eq(hex)` does not match an
ObjectId on a server. Pass `new ObjectId(hex)`. One exception: in an update, a hex String given for an `ObjectId` or `MorphiumId` `_id` in `$set` or `$setOnInsert`
is turned into the id.

### 15. `BigDecimal` fields

The mapper (`store()`) writes a `BigDecimal` as a **double**, in 6.x and in 7. 7.0 changes the update paths (`Query.set/push`, `findOneAndUpdate(Map)`, `Query.modify()`, the writers), of which `findOneAndUpdate(Map)` wrote a Decimal128 in 6.3 (through the wire encoder),
and all write the same double as `store()` now. **To store the exact value, set `objectMappingSettings().setUseBsonDecimal128(true)`:** every typed path then
writes a Decimal128. It is off by default in 7.x and becomes the default in the next major. Documents that hold a double stay readable; store them again if a
filter has to find them by the exact decimal value. With the setting off:

- **Precision is lost.** `0.1` reads back as `0.1000000000000000055511151231257827...`, a 29 digit value (`12345678901234567890.123456789`) as `12345678901234567168`. A value that an update path wrote as a Decimal128 kept its digits. Keep exact amounts as a
  `String`, or as a `long` of the smallest unit.
- **A document written as a Decimal128 (`findOneAndUpdate(Map)` of 6.3, a raw map) stays one.** It is read back, but `f("bd").eq(new BigDecimal("0.1"))` does not find it. Store those documents again.
- A `BigDecimal` in a raw map stays a Decimal128 and is found by a raw filter. `f(...)` finds it only when the value has an exact double (`2.5`, not `0.1`), on MongoDB and on the InMemoryDriver alike.

### 16. An enum in a raw map is written with its name (MOR-162)

An enum that reaches the BSON encoder as it is (a value in a `Map`, in a document of a driver command, or in a list there) was written with `toString()`; entity fields
were always written with `name()`. 7.0 writes `name()` in both places. A constant with a body (`A { ... }`) was refused with `Unhandled Data type` and is written now.

This changes what is stored only for enums that override `toString()`. Documents written by 6.x keep the `toString()` value: update them if you filter or sort by it, or
put the string itself into the map (`value.toString()`) to keep writing the old form.

### 17. A BSON timestamp is read as `MongoTimestamp` (#576)

Up to 6.x the drivers returned the 64 bit value of a BSON timestamp (type 0x11) as a `Long`, which could not be told from an int64, and PoppyDB stored that `Long`.
In 7 a timestamp is read as `de.caluga.morphium.driver.bson.MongoTimestamp`: in raw documents (commands, aggregations, change stream documents), in `Object` fields
and in untyped maps and lists. `(Long) doc.get("x")` throws a `ClassCastException` there.

**Do:** use `((MongoTimestamp) v).getValue()` for the 64 bit value, or `getTime() & 0xFFFFFFFFL` for the seconds (`getTime()` is a signed int).

- Typed `long`/`Long` fields, `long[]`, `List<Long>` and `Map<String, Long>` still hold the raw 64 bit value, and so do the getters of `ChangeStreamEvent`
  (`getClusterTime()`), `HelloResult` (`getOperationTime()`) and `ReplicaSetStatus`. Storing such a field writes an int64, as before.
- `Date` and `java.sql.Timestamp` targets get the seconds of the timestamp (up to 6.x they got a meaningless date); `Instant` and `LocalDateTime` can read it now.
- A custom `MorphiumTypeMapper` of your own gets the `MongoTimestamp` where it got a `Long`.

**PoppyDB:** a timestamp that arrives over the wire is stored as a timestamp. It sorts after the dates, matches no number and matches `$type: "timestamp"`, as on
mongod. Values that an older version stored or dumped as `Long` stay `Long`. In a rolling upgrade a secondary that still runs the old version stores a `Long`; it can
need a full resync after it has been upgraded.

### 56. A binary keeps its subtype (#626)

Up to 6.x the decoder returned every binary except a UUID as a `byte[]`, and the encoder wrote a `byte[]` with subtype 0. A document that was read and written back
lost the subtype: a vector (subtype 9) was no vector any more. In 7 only the generic subtype 0 is a `byte[]`; every other one is read as `org.bson.types.Binary`,
which holds the subtype and the unchanged data, and is written back with that subtype.

| BSON subtype | Java type in 6.x | Java type in 7.0 |
|---|---|---|
| 0 (generic) | `byte[]` | `byte[]` |
| 1 (function) | `byte[]` | `Binary` |
| 2 (old binary; the data starts with its inner length) | `byte[]` | `Binary` |
| 3, 4 (UUID), 16 bytes | `UUID` | `UUID` |
| 3, 4 with another length | broken (the decoder read 16 bytes) | `Binary` |
| 5 (MD5) | `byte[]` | `Binary` |
| 6 (encrypted), 7 (column), 8 (sensitive), 9 (vector) | `byte[]` | `Binary` |
| 0x80 to 0xFF (user defined) | `byte[]` | `Binary` |

- A field declared as `byte[]` still gets the `byte[]` for every subtype, also as `@Id`, `@Encrypted`, in a record, in `List<byte[]>` and `Map<String, byte[]>`,
  in a projection, a distinct of that field and an aggregation that is mapped to an entity.
- What changes: raw documents (commands, aggregations to a `Map`, change stream documents), `Object` fields, untyped maps and lists, and the input of a custom
  `MorphiumTypeMapper`. A field declared as `Binary`, `Object` or `Map` keeps the subtype when it is stored again.
- **Writing an entity with a `byte[]` field back stores subtype 0**, as 6.x did. Declare the field as `Binary` to keep the subtype.
- **`@Id byte[]`** of a stored id with another subtype: reading works, but `store()` sends subtype 0, which is another `_id`, and creates a second document. A real
  MongoDB behaves the same with 6.x. Declare the id as `Binary`.
- A query or update operand that is a `byte[]` is subtype 0 and does not match a value of another subtype, as on mongod. Use a `Binary` of that subtype.
- **InMemoryDriver:** the dump format has a new marker for a binary with a subtype. 7.0 loads old dumps; an older version cannot load a new dump that holds one.
- **PoppyDB:** upgrade the secondaries first, so that no old secondary drops the subtype of what a new primary replicates. Values that an older version stored have
  already lost their subtype.

## Writes

### 18. `dec` with a map subtracts

`Morphium.dec(Query, Map<String, Number>, ...)` and `Morphium.dec(Map<Enum, Number>, Query, ...)` **added** the amounts in 6.x: they handed the map to `inc` unchanged. 7.0 negates the amounts,
as `dec` of one field always did (MOR-062). No error is raised in either direction.

The keys of the map variants of `inc` and `dec` are translated to the stored names now (`counterValue` becomes `counter_value`); 6.x wrote them as given.

**Affected:** callers of one of the two map forms of `dec`. Code that passed negative amounts to get a decrement **increments** now.
**Find it:** `dec(` with a `Map` as an argument. **Do:** pass positive amounts, and check the documents where 6.x added what was meant to be subtracted.

### 19. A rejected write raises

The server reports a statement that it rejects (duplicate key, `$pull` on something that is no array, a path below a scalar) in the **reply** of the
`update` command and does not fail. Morphium used to ignore that reply, so `query.set(...)` that violated a unique index returned as if it had written.
In 7 these throw a `MorphiumDriverException`: `Query.set/unset/inc/dec/push/pushAll/pull/pullAll`, `Morphium.addToSet/currentDate/inc/dec`, the entity variants,
the versioned `store()` paths, `store()` of an existing entity, `Query.remove()` and the bulk context.

Two more raise that were forgotten when the rest was changed (MOR-129): `Query.findOneAndUpdate(Map)` with **one** argument and `Query.findOneAndDelete()` caught the failure of the
command, logged it and returned `null`, so a refused update (`$inc` on a text field) looked like "no document matched". They raise the `MorphiumDriverException` now, as
`findOneAndUpdate(Map, boolean, boolean)` always did; `null` still means that no document matched. A caller that read `null` as "it did not work" and went on has to catch the
exception instead.

- `getMongoCode()` is the code of the first error, `isDuplicateKey()` tells the common case, `getWriteErrors()` has all of them.
- A write that was applied but missed the write concern throws `WriteConcernNotSatisfiedException` (`getMongoCode()`, `getWriteResult()` with the applied reply); this now covers `insert`, `store`, `storeMap`, `findOneAndUpdate` and the update/delete paths alike, and increments the driver's `WRITE_CONCERN_ERRORS` counter even if the exception is swallowed. Do not blindly retry a non-idempotent write after it. A bulk context throws one `BulkWriteException`
  (`getPartialResult()`, `getFailures()`). Documents that an ordered multi update changed before the error are **not rolled back**.
- A unique index violation on `store()` of a **versioned** entity used to be a `VersionMismatchException`. It is the `MorphiumDriverException` now:

```java
try {
    morphium.store(account);
} catch (VersionMismatchException e) {          // somebody else changed it: reload and retry
    ...
} catch (MorphiumDriverException e) {
    if (e.isDuplicateKey()) { ... }              // the unique index, 6.x reported this as a version mismatch
}
```

**Find it:** `catch (VersionMismatchException` around entities with a unique index; code that "tries" a write and ignores the result (a racing upsert).
**Best effort on purpose:** `query.setRaiseOnWriteErrors(false)` for one query.

There is no global switch for the silent behaviour: `WriterSettings.raiseOnWriteErrors` existed only in snapshot builds of the 7.0 work, so the property `raiseOnWriteErrors` of such a configuration is not read any more.

### 20. A map without operators in `findOneAndUpdate(Map)` is a `$set`

```java
query.findOneAndUpdate(Map.of("status", "done"));   // 6.x: replaced the document (every other field gone); 7: $set status
```

A map with an operator at the top level is unchanged, `findOneAndUpdateEnums(Map)` follows the same rule. **Find it:** `findOneAndUpdate(` with a map whose keys do not start with `$`.
If you relied on the replacement, name the fields you want to keep, or `store()` the entity.

### 21. Entities for `@Reference`, plaintext for `@Encrypted`

`Query.set/push/pushAll/pull` throw an `IllegalArgumentException` (before anything is written) for an entity in a `@Reference` field, which would have been embedded as a full
document, and for a plaintext value in an `@Encrypted` field, which cannot be read back. `findOneAndUpdate` and the builder refused both already. Pass the **id** of the referenced entity
(or a `MorphiumReference`); an encrypted field is written by `store()`.

### 22. Update values are mapped like `store()` maps

`Query.set`, `findOneAndUpdate(Map)`, `Query.modify()`, the buffered writer and the bulk context map embedded objects, entities, enums, `java.time`, collections the way `store()` does,
and **translate the keys** to the stored names (`expiresAt` becomes `expires_at`, `child.plainColor` becomes `child.plain_color`, also as the new name of a bulk rename).

A `java.time` value takes the form that `store()` writes, and that depends on `useBsonDateForJavaTime` (default `false`):

| `useBsonDateForJavaTime` | `Instant` | `LocalDateTime` | `LocalDate`, `LocalTime` |
|---|---|---|---|
| `false` | sub-document `{type: "instant", seconds, nanos}` | map | long |
| `true` | BSON date | BSON date | BSON date |

A `java.util.Date` is a BSON date with both settings. Embedded values carry `class_name`. `store()`, the update paths, filters built with `f(...)` and, since 7.0, the `java.time` values in the maps of raw
commands use the form of the setting for a field that holds one value. **A list or map is the exception** (MOR-125): `store()` writes an element in another form than an update on a dotted path or a raw command does.
Conditions built with `f(...)` ask for both forms, `eq`, `ne`, `in`, `nin` (item 72) and `lt`, `lte`, `gt`, `gte` (item 79); a filter written by hand sees only the form it names.

#### Reading container elements (MOR-134)

Reading accepts every stored form with both settings, also inside a container: an element of a `List<Instant>`, a `Set<LocalDateTime>` or a `Map<String, LocalDate>` that is stored in the legacy form without
`class_name` (the sub-document or the long, as a `$push` through `findOneAndUpdate(Map)` of 6.x or a raw command wrote it) is read through the mapper of the declared element type (MOR-134) and no longer
handed back as a `HashMap` or a `Long` inside the typed list. An element the mapper cannot read (a sub-document without `seconds`, a string that is no date) now makes the read raise with the
field and the index or key of the element, as an unreadable field does, instead of staying in the list as it is.

#### What to do

- Remove workarounds such as `Date.from(instant)` and hand-written snake_case keys in updates that go through these entry points.
- **A document that a `Date.from(...)` workaround wrote holds a BSON date.** It is read back as the `Instant`. With the setting **off**, `f("at").eq(instant)` and `lte(...)` do not find it, because MongoDB
  compares the sub-document of the filter with a date: set the field again with the `Instant` for those documents. With the setting **on** it is found. The reverse holds for documents that hold the
  sub-document or the long: they are read, and with the setting on a filter does not find them until the field is set again.
- **Raw driver commands** (`FindAndModifyMongoCommand`, `UpdateMongoCommand`) get no key translation and no value mapping, except that a `java.time` value in their maps is sent in the form of the setting
  (since 7.0; 6.x always sent the sub-document or the long). Everything else stays as you wrote it. Prefer `query.modify()`.
- Instances that share a driver (`sharedConnectionPool`, `inMemorySharedDatabases`) must use the same value of the setting; an instance that starts with another value is refused with an `IllegalStateException`.
- A stray field next to the real one (a key that was written as given, `expiresAt` next to `expires_at`) was a bug of 6.x; existing documents keep it, a migration can merge it.

**What `findOneAndUpdate(Map)` does in addition.** 6.x sent the map as written. Now:

- A `String` that is not 24 hex digits, given for a `MorphiumId` or `ObjectId` `_id` in the update, is an `IllegalArgumentException`.
- The values take the form of `store()`: a `BigDecimal` is a double (item 15), a `Character` an int, a `java.sql.Timestamp` a long, and the elements of a list of such custom-mapped types are wrapped (`{value: ...}`).
  `$addToSet` does not see a flat element that `findOneAndUpdate(Map)` of 6.x wrote as equal to a wrapped one. An `Instant` element is the sub-document `{type, seconds, nanos, class_name}` (setting off) or `{value: <date>}` (setting on),
  as `store()` writes it; `findOneAndUpdate(Map)` of 6.3.17 pushed it without `class_name`. `f("list").eq(instant)` finds the flat form of 6.3.17 and no document that 7.0 wrote, by `store()` or by an update (MOR-125).
- The translation of the keys can be switched off: `objectMappingSettings().setTranslateUpdateFieldNames(false)`, or `query.setTranslateUpdateFieldNames(false)` for one query. The values are mapped all the same.

### 23. `@LastChange` on updates (#583)

This concerns every writer, not only the buffered one:

- **The annotation on the field is enough** for `set`, `inc`, `unset`, `push`, `pull` and the other update methods of a writer. 6.x set the field there only if the class carried `@LastChange` as well. Such documents get a new
  timestamp now where they got none.
- **The value has the type of the field.** The direct writer of 6.x wrote a `long` into a `LocalDateTime` field (the entity could not be loaded afterwards) and `Date.toString()` into a `String` field; a `String` field is formatted
  with the `dateFormat` of the annotation now. A field of another type than `long`, `Long`, `Date`, `LocalDateTime`, `Instant` or `String` raises an `IllegalStateException` in an update (6.x wrote a `long`).
- **`store()` writes an `Instant` field** too now; 6.x wrote null.

**The buffered writer.** Its update methods (`set`, `inc`, `push`, `pull`, `unset`, `updateUsingFields`, ...) set the `@LastChange` fields
now, as the direct writer does; in 6.x they did not. In both writers the value has the type of the field (`long`, `Date`, `LocalDateTime`, `Instant`, or a `String` in the
`dateFormat` of the annotation; other types are refused), `updateUsingFields` needs the annotation on the field only and replaces the value in the entity, and a field that the
update itself names keeps the value of the caller. If you relied on an unchanged timestamp, switch the auto values off for the thread (`morphium.disableAutoValuesForThread()`).
`set(entity, collection, ...)` of the buffered writer writes to that collection, not to the default one.

**Find it:** `@LastChange` on fields, especially of a class without the annotation, of a type not in the list above, or with code that parses the `String` value.

### 24. `overrideDB` of a query is honoured everywhere (#580)

In 6.x only some operations used the database of `query.overrideDB("other")` (`countAll`, `distinct`, `findOneAndUpdate`, `findOneAndDelete`, text search). `asList`, `get`, the
iterators, `tail`, `delete`, `set`, `inc`, `unset`, `push`, `pull` and `Morphium.distinct` used the configured database. In 7 they all use the database of the query. **Check every
caller of `overrideDB`: a write that went to the configured database now goes to the other one.**

- Such a query does not use the read cache, and no indexes or capped collections are created for its writes.
- `MorphiumBulkContext` and `Aggregator.match(query)` throw an `IllegalArgumentException` for it, both work on the configured database.
- Calls that take an entity (`store`, `delete(entity)`, `reread`, `set(entity, ...)`, `@Reference`) still use the configured database. Loading with an override and calling `store` copies
  the document into the configured database.

### 25. The limit of an update or delete (#595)

Up to 6.x `query.limit()` meant something different from method to method: `inc` with a map and `push`, `pull` and `addToSet` ignored it and changed every match;
`set`, `inc` of one field, `unset`, `pushAll` and `pullAll` sent the single update N times, so a document that still matched afterwards was changed N times; `set`
and `pushAll` dropped the upsert; `remove` with a limit above 1 was refused by MongoDB. In 7 all of them change at most N documents, each of them once:

| `multiple` | `limit` | what is written |
|---|---|---|
| false | any | one document |
| true | 0 | every match |
| true | 1, without sort and skip | one document, one statement |
| true | above 1, or 1 with sort or skip | the ids are read first, then one statement per id |
| any | negative | `IllegalArgumentException` |

The third and fourth case honour `sort` and `skip`. With a limit above 1 the call reads on the primary before it writes and is not atomic as a whole: each statement
keeps the filter, so a document that stopped matching is left alone, and further ids are read until the limit is reached or a read finds
fewer than asked for (without a skip, at most 10 times, and not after 10,000 ids were tried). An upsert happens only if the first read finds nothing. `explainRemove` explains a delete of one document for a limit of 1 and of every match
otherwise. Writes of `@WriteBuffer` classes keep their own rule (item 26).

**Do:** remove `limit()` where the whole result was meant, and use `multiple` false for "one of them".

### 26. The buffered writer: writes by query, failed writes and the count (#590)

#### Writes by query

**A limit is refused.** A bulk request cannot limit the number of documents. For a class with `@WriteBuffer` a query with a limit above 1 and `multiple` (every `remove`
without the flag) throws an `IllegalArgumentException` in `set`, `inc`, `push`, `pull`, `pushAll`, `addToSet`, `unset` and `remove`; nothing is queued. Up to 6.x the
limit was ignored and every match was written. A limit of 1 is the single write. A negative limit is refused as by the direct writer
(item 25), with and without `multiple`.

**The query is read at the call.** Up to 6.x the filter was taken at the flush, so a query that was changed after the call wrote with the changed filter. In 7 the filter,
collation, array filters and sort are those of the call. `preRemove` is fired at the call as well, so a veto is thrown to the caller.

**Do:** build a new query for every write, and remove `limit()` from queries of buffered writes, or write them directly.

The sort of a single `inc` is sent now. MongoDB knows `sort` in an update since 8.0; an older server refuses the statement, as it does for the direct writer, and the
entry ends in `onOperationError` and `getUnresolvedWrites()`.

#### Failed writes are kept

6.x called `onOperationSucceeded` before the bulk was sent, and a bulk that failed was only logged. 7.0 reports after the bulk: a write that failed, or whose outcome is unknown, goes to `onOperationError` and is kept
in memory. It is **not** retried. `((BufferedMorphiumWriterImpl) morphium.getConfig().writerSettings().getBufferedWriter()).getUnresolvedWrites()` lists these entries; check the database, then remove each with
`discardUnresolvedWrite(...)`.

A buffered `dropCollection` runs on the flushing thread, between the writes of its class that were queued before and after it, and its callback is called once, after the drop (#674). 6.x ran it
beside them on another thread. A flush can therefore take as long as the drop (up to 10 s if another client creates the collection again).

#### The buffer count includes a flush in progress (MOR-176)

`getWriteBufferCount()`, `writeBufferCount()` and `WRITE_BUFFER_ENTRIES` count the entries of a flush until it has finished, including callbacks and the cache clear. A caller that waits for 0 waits longer.
A callback or storage listener of a buffered entity that waits for 0 waits for itself.

### 27. `updateUsingFields` with a callback calls it (#606)

6.x accepted an `AsyncOperationCallback` in `updateUsingFields` and never called it: the write ran on the calling thread and errors were thrown. 7 hands the callback to
the writer, as `store()` does: the call can return before the document is written, an error goes to `onOperationError` and is not thrown, and `onOperationSucceeded`
is called once after the write. Calls without a callback (or with `null`) behave as before.

**Do:** where you pass a callback and rely on the write being done, or on the exception, when the call returns, pass `null` or move that code into the callback.

6.x also wrote a single `@Reference` field wrongly with `updateUsingFields`: it stored the `_id` of the document itself. Check and repair documents whose references were changed this way.

### 28. `@Encrypted` fields: no update writes plain text (#593)

6.x wrote the plain text of an `@Encrypted` field with `updateUsingFields()`, with updates of a dotted path into an
embedded document, and with bulk requests. Now these encrypt or throw an `IllegalArgumentException`:

- encrypted: `updateUsingFields()` (direct and buffered, also of fields that hold embedded documents), and updates with an entity or
  embedded object as the value.
- refused: an update of the field or of a path into it (`set("sub.secret", v)`, `inc`, `dec`, `min`, `max`, `push`, `currentDate`, also in
  bulk requests), a raw `Map` that sets it (`set("sub", Map.of("secret", v))`, `storeMap(Class, ...)`), `$rename` of an unencrypted field to
  it, and an upsert with such a field in its filter.

Reading: fields of the types `MorphiumId`, enum, `Date`, `Instant`, `LocalDate`, `LocalDateTime`, `LocalTime`, `BigDecimal`, `byte[]`,
`Short`, `char` and `Map` can be read now, and lists hold elements of the declared type (ids, embedded objects, enums) instead of Strings
and Maps. A `Date` is written with its milliseconds; what 6.x wrote is read without them (it never stored them).

Without a `keyName`, reading falls back to the key `"."` if there is no key of the class name. A missing key is reported with its name and
the field.

**Do:** look for values that were written in plain text and encrypt them: [security guide](../security-guide.md), "Find values that were
written in plain text". Replace updates that are refused now by `updateUsingFields()` or `store()`.

### 29. List stores into a named collection throw

In 6.x `saveList(list, collection, callback)` caught whatever the writer threw, logged it (`AWrite failed for ...`) and returned (MOR-190). Without a callback
nobody was told: a stale `@Version`, a unique index violation on an update (item 19) or a listener that threw ended in a normal return, and the list was not
stored or stored in part.

**Affected:** the calls without a callback that end in that method:

- `storeList(list, collection)`, `saveList(list, collection)`, and both with a `null` callback;
- `store(o, collection)` when `o` is a `List` or another `Collection`, and `store(o, collection, null)`, `save(o, collection, null)` for such an `o`.

Not affected, they threw in 6.3 already: `store(list)`, `storeList(list)`, `saveList(list)`, `saveList(list, callback)`, `storeList(list, collection,
continueOnError)`, and `store(list, collection, callback)` with a `List` and a callback of its element type (the compiler binds it to another method,
see item 30).

**In 7** the exception of the writer reaches the caller unchanged, with the type a single `store()` throws: `VersionMismatchException`,
`MorphiumDriverException`, or what a post store listener throws (item 31). A list with entities of several classes is written class by class, in the order in
which the classes first occur in the list (6.x: the order of a `HashMap`); when a class fails, the classes after it are **not** written, where 6.x went on
with them. With a callback nothing changes: `onOperationError` once, no exception. A class with `@WriteBuffer` and `@Version` throws as well (item 33); a
buffered class without `@Version` is queued as before.

**Do:** handle the exception at these calls as around a single `store()`. Where the old behaviour was wanted (store what can be stored), use
`storeList(list, collection, true)` and read the returned `FailedStore` list.

### 30. `store(list, collection, callback)` groups a mixed list by class

A `List` with a callback of its element type (or a typed `null`) is bound by the compiler to `Morphium.store(List<T>, String, AsyncOperationCallback<T>)`.
In 6.x that method handed the whole list to the writer of its **first** element (MOR-192). In a list that mixed a class with `@WriteBuffer` and one
without, the first element decided: direct first, and the buffered class was written at once; buffered first, and the direct class waited in the write buffer
for the next flush.

**Affected:** calls of this overload with entities of more than one class, and callbacks that count their calls. A list of one class behaves as before. No
code in Morphium or its modules calls the overload.

**In 7** the method is `saveList(list, collection, callback)` behind its guard for a `null` or empty list:

- every class reaches the writer of that class, in the order in which the classes first occur in the list;
- with a callback there is one `onOperationSucceeded` or `onOperationError` per class (6.x: one for the whole list). The direct writer reports shortly after
  the call from its executor, a class with `@WriteBuffer` after the flush, as before;
- with a callback nothing is thrown, as in 6.x for the errors of the direct writer (it reports them to `onOperationError`). New: the classes after a failing
  one are still written (6.x: the one writer call ended at the first error), and an exception thrown in the calling thread is reported to `onOperationError`
  instead of being thrown, as in `saveList` (item 29);
- without a callback the exception is thrown unchanged and the classes after the failing one are not written (item 29). The classes before it are written;
  6.x ran the versioned updates of the whole list first.

**Do:** call `flush()` before you read a buffered class of such a list, or use `@WriteBuffer` on none of its classes. In a callback, count per class, not
per call of `store`.

### 31. Storage listeners: store events and update events

#### Post store listeners of `store()` and `store(List)`

In 6.x the direct writer called the post store listeners of `store(List)` from three places (MOR-188). The single `store()` is a list of one, so this is every
`store()` of an entity that is not buffered, and on the InMemoryDriver every `store()`.

**What a listener saw in 6.x** for an entity that already existed (`MorphiumStorageListener.postStore(morphium, o, isNew)` and the `@PostStore` method):

| entity | 6.x | 7 |
|---|---|---|
| new | one call, the entity, `isNew == true` | the same |
| existing, without `@Version` | a call with the serialized document (a `Map`) and `isNew == true`, then a call with the entity and `isNew == true` | one call, the entity, `isNew == false` |
| existing, with `@Version` | a call with the entity and `isNew == false`, then a second one with `isNew == true`; `@PostStore` ran twice | one call, the entity, `isNew == false` |

A listener that is typed to an entity class and overrides `postStore(Morphium, MyEntity, boolean)` could not take the `Map`: the call failed with a
`ClassCastException`, for the store of an existing entity of any class, and the caller of `store()` got that exception after the document was written.

In 7 an entity gets one call, when its write succeeded: a versioned update right after its update, the existing entities of a class after each update
command that was not rejected, the new entities of a class after their insert was not rejected. A class with more existing entities than `cursorBatchSize` is written
in several update commands with one reply each: the entities of an accepted command keep their call when a later one is rejected. The insert of a class is one
command. An entity whose write failed or was not reached gets none. The reply of a rejected command is not read per document: no entity of that command gets a
call, although the documents before the rejected one may be applied.

**The callback** of `store(list, callback)`: `onOperationSucceeded` is called once, after all writes and all post store calls. In 6.x the callback ran
between the calls of the table above: a new entity got its call after the callback; an existing entity without `@Version` got the `Map` call before the callback and
the call with the entity after it; a versioned update got the call with `isNew == false` before and the one with `isNew == true` after it. A listener that throws
now leads to `onOperationError` alone; in 6.x one that threw in a call after the callback led to `onOperationSucceeded` followed by `onOperationError`.

**`insert(List)`** on the direct writer: two instances that are equal by `equals`/`hashCode` are two entries of the map the listeners get
(`preStore(morphium, Map)`, `postStore(morphium, Map)`), in list order. In 6.x they were one entry, and the second instance got no call.

**Do:** remove code that skipped `Map` arguments or the second call. A listener that took `isNew == true` in `postStore` for "inserted" now sees `false` for an
update; one that counted calls sees half of them for updates.

#### Update events (MOR-072, MOR-073)

`Query.modify()`, `findOneAndUpdate(Map)`, `updateOne` and `updateMany` fire `preUpdate` and `postUpdate` now; in 6.x they did not. A listener that vetoes `preUpdate` blocks these updates too, and
`MessagingCacheSynchronizer`, which is such a listener, sends its cache clear messages for them. `Query.push`, `pull` and `addToSet` fire each event once, with the type of the call; 6.x fired them twice, and the
`postUpdate` of `pull` and `addToSet` had the type `PUSH`.

**Do:** check `preUpdate`/`postUpdate` implementations that veto, count or look at the type.

### 32. `findOneAndDelete` does not use the read cache (#605)

It always sends `findAndModify`. Up to 6.x a cached read of the same filter made it call `delete(entity)` instead, so for a `@Cache` entity these depended on the cache state
and no longer happen (they never happened without a cached read):

- `@PreRemove`, `@PostRemove` and the remove events of a `MorphiumStorageListener`, and so a veto from them;
- the cache clear messages of `MessagingCacheSynchronizer`, which is such a listener: other nodes keep their cached results;
- cascade deletes (`@Reference(cascadeDelete = true)`);
- the cache of the own instance is cleared according to `clearOnWrite`; before, it was always cleared.

`postLoad` is now called for every returned document.

**Do:** if you rely on one of these, read the entity and call `delete(entity)`, which is not atomic, or do the work after `findOneAndDelete` yourself.

### 33. The buffered store of an existing entity

Up to 6.x the buffered writer inserted a new entity through the object mapper, but built the update of an entity that already had an id field by field, with rules of its own
(MOR-177). In 7 it sends what the direct writer sends: `{$set: <the serialized entity>}` on the `_id`, with upsert. Nothing changes in the API.

**Affected:** `store()` of an entity with `@WriteBuffer` that already has an id, on a wire driver (the InMemoryDriver always used the direct writer for `store()`), and
`storeBuffered()` on every driver. The first store of an entity without an id was an insert through the mapper and is not affected. Storing an entity with a preset id that is not a `MorphiumId` into a collection other than its default collection no longer inserts on the second store and fails with a duplicate key (MOR-185).

**Writes that were lost.** If the entity had a `Map`, a `List<String>`, a `Set<Integer>`, a list of enums, a `String[]`, an `int[]`, a `Date` or an enum that was not null, the
update raised `IllegalArgumentException: Object is no entity: ...` inside the flush. 6.x logged it (`could not write`) and sent the update with the fields the loop had reached
before the failing one, so such a document holds a mix: some fields of the second store, in the forms of the table below, and the rest as the insert wrote them. Which fields
depends on the order of the fields in the class. The log of the application shows the affected writes. Store the entity again.

**Forms the old code left in the database**, and what reading them does in 7. The column "read" is pinned in `BufferedStoreExistingEntityTest`
(`theOtherFormsOfTheOldCodeAreReadAsTheMigrationGuideSays` and the two tests next to it); the column "stored as" is what the test showed while it ran against the old writer.
`AnnotationAndReflectionException` is a `MorphiumException`.

| field | stored as | read |
|---|---|---|
| `@Encrypted` String | the plaintext String | fails: `AnnotationAndReflectionException: could not set field ...: Illegal base64 character` (a String in an encrypted field is taken for Base64 of the encrypted bytes) |
| `@Encrypted` field that was null | `{}` | fails: `AnnotationAndReflectionException: ...: Decryption not possible, value is no byte array or base64 string!` |
| a `String`, number or `Date` field that was null | `{}` | fails: `AnnotationAndReflectionException: could not set field ...` |
| a `List` field that was null | `{}` | fails: `AnnotationAndReflectionException: could not set field ...` |
| a `Map` field that was null | `{}` | an empty map, not null |
| an `@Embedded` field that was null | `{}` | an object with default values, not null |
| `@IgnoreNullFromDB` String field that was null | `{}`, over the stored value | fails: `AnnotationAndReflectionException: could not set field ...`; the value that was stored before is gone |
| `@ReadOnly` field | the value of the entity, over the stored one | read as stored (nothing in the document says that it was overwritten) |
| `@Reference` | the whole referenced document | the field is null, without an error |
| `@Reference` list | the whole referenced documents | fails: `AnnotationAndReflectionException: could not set field ...` |
| `List<MorphiumId>` | `[{"morphium id": "<hex>"}]` | the list holds maps; the first use of an element as a `MorphiumId` is a `ClassCastException` |
| `LocalDate`, `BigDecimal` field | `{value: ...}` | fails: `RuntimeException: Deserialization failed for field ...: custom mapper could not unmarshall value of type ...` |
| `List<Short>` | `[{value: n}]` | read as a list of `Short`; an element query (`f("list").eq((short) n)`) does not find the document |
| `Instant` field | the sub-document with an extra `class_name` | read as the `Instant` |
| list of `@Embedded` | the elements without `class_name` | read as the embedded objects |

**Find it** (mongosh; use the stored field names, `id_list` for `idList`; each query was run against documents in the old form):

```javascript
db.coll.find({secret: {$type: "string"}})                  // @Encrypted in plaintext: an encrypted value is binary
db.coll.find({secret: {$type: "object"}})                  // @Encrypted that was null
db.coll.find({name: {$type: "object"}})                    // {} in a field that is no map and no embedded object
db.coll.find({"local_date.value": {$exists: true}})        // LocalDate or BigDecimal as {value: ...}
db.coll.find({"id_list.morphium id": {$exists: true}})     // List<MorphiumId> of the old code
db.coll.find({ref: {$type: "object"}})                     // a reference stored as the whole document
db.coll.find({"ref_list._id": {$exists: true}})            // a reference list stored as whole documents
```

**Repair.** A document that can be read (the rows that do not say "fails", except `@ReadOnly` and `@Reference`) is repaired by storing the entity again with 7: the `$set`
overwrites the old form (a `Map` or `@Embedded` field that was null is then stored empty, not as null, unless you set it to null first). A document that cannot be read has to be corrected in the database first. The statements below were run in mongosh against documents in the old form,
and the entity was read through the mapper afterwards:

- `{}` for a null, also in an `@IgnoreNullFromDB` field: `db.coll.updateMany({name: {}}, {$set: {name: null}})` per affected field, or `$unset` it. The value an
  `@IgnoreNullFromDB` field had before is not in the document any more.
- `@Encrypted` that was null: `db.coll.updateMany({secret: {}}, {$unset: {secret: ""}})`.
- `@Encrypted` in plaintext: read the plaintext with the type query above, `db.coll.updateOne({_id: ...}, {$set: {secret: null}})`, read the entity, set the value and `store()`
  it (the last three steps are part of the test). `Query.set` refuses a plaintext for an encrypted field (item 21). Treat the value as disclosed to everyone who could read the
  collection.
- `LocalDate`, `BigDecimal` as `{value: ...}`: `db.coll.updateMany({"local_date.value": {$exists: true}}, [{$set: {local_date: "$local_date.value"}}])`.
- `List<MorphiumId>`: `db.coll.updateMany({"id_list.morphium id": {$exists: true}}, [{$set: {id_list: {$map: {input: "$id_list", as: "e", in: {$toObjectId: {$getField:
  {field: "morphium id", input: "$$e"}}}}}}}])`, or in Java: read the entity, replace each map by `new MorphiumId((String) map.get("morphium id"))`, `store()`.
- a single reference stored as a document: `db.coll.updateMany({ref: {$type: "object"}}, [{$set: {ref: "$ref._id"}}])`. The read does not fail here, but the field is null, so
  a `store()` of the entity as it was read would write null over the reference.
- a reference list stored as documents: `db.coll.updateMany({"ref_list._id": {$exists: true}}, [{$set: {ref_list: {$map: {input: "$ref_list", as: "r", in:
  {referenced_class_name: {$literal: "com.example.Target"}, collection_name: null, lazy: false, refid: "$$r._id"}}}}}])` with the class name of the referenced entity. This is
  the form `store()` wrote in the test for a list of references without `lazyLoading`; if yours differ (compare with a document that was only inserted), `$unset` the list
  instead, read the entity, set the references and `store()` it.
- `@ReadOnly`: `store()` never writes such a field, so storing the entity again does **not** restore it. Write the right value in the database:
  `db.coll.updateOne({_id: ...}, {$set: {read_only: <value>}})`. The value the field had before the old code overwrote it is not in the document; it has to come from the
  system that owns the field.

**`@Version` with `@WriteBuffer`** (MOR-184). In 6.x the buffered writer wrote the version as a plain field: it stayed 0, nothing was checked or incremented, no
`VersionMismatchException` was raised, and two `store()` calls of a new entity before the flush were two inserts with the same id (the second one a duplicate key inside the
flush). In 7 an entity of a class with a `@Version` field is not buffered: `store()`, `insert()`, `storeList()`/`store(List)`, `insert(List)` and `storeBuffered()` hand it to
the direct writer in the calling thread, so the version is initialised to 1, checked and incremented, and a stale copy raises `VersionMismatchException` there (with a callback:
`onOperationError`), as without `@WriteBuffer`. A list with one such entity is written directly as a whole. The first write per class logs a WARN that says so.

- The write happens at once and costs its round trip in the calling thread; `@WriteBuffer` no longer delays or batches the stores of such a class. The other buffered
  operations (`set`, `inc`, `remove`, ...) of the class are still buffered.
- **Ordering limit:** nothing is flushed before the direct write. An operation that is still in the write buffer for the class (a `set`, an `inc`, a `remove` queued earlier)
  runs after a store that was called later. Call `morphium.flush(Entity.class)` first where the order matters, or take `@WriteBuffer` off the class.
- Documents that 6.x wrote through the buffer have `version: 0`, with a `Long` field `version: null`, and a document from before the class had the field has none. The
  direct writer reads all three as version 0, takes an entity with an id and version 0 for new and inserts it, which ends in a duplicate key for a document that exists.
  Set the version of those documents once: `db.coll.updateMany({version: {$in: [0, null]}}, {$set: {version: 1}})` (use the stored name of the version field; `null` in
  `$in` matches a stored null and a missing field). `BufferedVersionAndAutoValuesTest.aStoredDocumentWithVersionZeroHasToBeSetToOneFirst` and
  `aStoredDocumentWithoutAVersionHasToBeSetToOneFirst` pin the duplicate key and the repair, on the InMemoryDriver and on MongoDB.

**Auto values on the single buffered store** (MOR-184). In 6.x only the buffered `store(List)` and `insert(List)` set `@CreationTime`, `@LastChange` and `@AutoSequence`; a
single `store()` or `insert()` of a `@WriteBuffer` entity stored them as they were (0 or null for a new entity). In 7 the single calls set them as well, in the calling thread
before the write is queued, unless the auto values are off for the thread. With `@AutoSequence` that is the round trip to the sequence in the calling thread, with
`@CreationTime(checkForNew = true)` and a preset id a `findById`. `@LastAccess` is written on read, by no writer.

**The cache** of a `@Cache` class is cleared after the write was sent, also when it failed (its outcome is unknown then): after the bulk of a flush, and in 7 also after a write the buffered writer executes
immediately (the default `@WriteBuffer` without `size`, the strategies `WRITE_NEW` and `WRITE_OLD`). In 6.x a store of an existing entity that was executed immediately left
the cache as it was, and a cached query kept answering the old entity.

### 34. `WAIT_FOR_ALL_SLAVES` waits for the journal

On a replica set, the write concern of an entity with `@WriteSafety(level = WAIT_FOR_ALL_SLAVES)` has `j: true` now, whatever `waitForJournalCommit` says (MOR-202). Without it a majority read directly after the
acknowledged write could miss it. A backend without a journal (PoppyDB, InMemoryDriver) and CosmosDB are not changed.

- Every such write waits for a journal sync, so many single writes one after another are much slower (2000 single stores on a local replica set: 1 to 2 s before, 28 s now).
- A `mongod` with the in-memory storage engine answers `j: true` with a `writeConcernError` (code 2), so these writes raise a `WriteConcernNotSatisfiedException` (item 19).

**Do:** write such entities as a list, or choose another level. Use `MAJORITY` on the in-memory storage engine.

### 78. `@Entity` records (MOR-273)

A `record` annotated with `@Entity` could not be read in 6.x and in the 7.0 snapshots (`could not set field _id`), and some writes failed with raw reflection errors, some changed the database and left
the object behind. Reading works now, and so does an `@Embedded` class or record as the type of the id. Records as entities are **partly** supported: nothing is ever written back into a record (GitHub
#116 stays open).

**Works:** reading, `store`/`insert`/`storeList` with a preset id (also with a preset `@AutoSequence` value, and with `@CreationTime` without `checkForNew`, which then stays as set), `delete`,
`unsetInEntity`, `updateUsingFields` and all query based updates.

**Refused** with `IllegalArgumentException`, before anything is written or a sequence number is taken, also with a callback and with `continueOnError`, for the whole list:

- a write of a record whose id is `null`. A buffered `store`/`insert` wrote it with a server generated id that the application never learned, check for such documents;
- every write of a record class with a `@Version` field, and of one with `@LastChange` while auto values are enabled. Some of these writes went through before (with a stale value), they are refused now;
- a write with an unset `@AutoSequence` field, or of a class with `@CreationTime(checkForNew = true)` while `isCheckForNew()` is on;
- `setInEntity`, `inc`/`dec` with an entity, `push(entity, ...)` and `reread`: use the query based update, or `findById`;
- `@Reference(lazyLoading = true)` to a record (the proxy is a subclass, and a record is final).

A `@PreStore` method or a listener cannot change a record component, that is Java; nothing checks it.

**Find it:** `@Entity` on a `record`.


## Reads, errors, connection, configuration

### 35. A read that could not be executed raises

The contract of every read method (#211): **no match** is `null` for a method with a single result and an empty list for a method with a list, as before. **A driver or
infrastructure error** (no connection, a timeout, a command the server refuses, a query that cannot be encoded) reaches the caller as the unchecked `MorphiumDriverException`.
It is not logged and turned into `null`, an empty list or 0.

Most read methods did that in 6.3 already. What changes in 7:

- **`Query.countAll()`** caught the exception, logged "Error counting" and returned 0. It raises now, the exception `get()` raises for the same query. This reaches
  `Morphium.getCount(Class)`, `QueryIterator.getCount()`, the `count...`/`exists...` methods and the page totals of Jakarta Data repositories, and
  `countAll(AsyncOperationCallback)`, which calls `onOperationError` instead of reporting the count 0 as a success.
- **`Query.findOneAndDelete()` and `Query.findOneAndUpdate(Map)`** returned `null`; see item 19 (MOR-129).
- **The InMemoryDriver** does not encode a command, so a filter value the wire encoder refuses (an `Optional`, a `BigInteger`, a POJO, also an `@Embedded` object passed to `f(...).eq(...)`) simply matched nothing: `get()` answered `null`,
  `asList()` an empty list, `countAll()` 0, and `query.set(...)` or `query.delete()` ran and changed nothing. On a real MongoDB the same calls raised (apart from `countAll()`).
  The InMemoryDriver now refuses the filter of a `find`, `count`, `distinct`, `delete` and `explain` like the filter of an `update` and a `findAndModify` (MOR-029): a
  `MorphiumDriverException` "Error sending Request: " whose cause is the `RuntimeException` "Unhandled Data type: ...", before anything is read or written. A delete command with
  several statements is refused as a whole.

The read methods that behave differently than in 6.3, for a read that could not be executed. "wrapped" means a
`RuntimeException` whose cause is the `MorphiumDriverException`; 7.0 removes that wrapping, see item 9.

| Method | 6.3 | 7.0 | No match |
|---|---|---|---|
| `Query.countAll()` | logged, returned 0 | raises `MorphiumDriverException` | 0 |
| `Query.countAll(callback)` | `onOperationSucceeded` with 0 | `onOperationError` | 0 |
| `Morphium.getCount(Class)`, `QueryIterator.getCount()` | 0 (they call `countAll()`) | raises `MorphiumDriverException` | 0 |
| `Query.findOneAndDelete()` | logged, returned `null` (6.3) | raises `MorphiumDriverException` (MOR-129) | `null` |
| `Query.findOneAndUpdate(Map)`, one argument | logged, returned `null` (6.3) | raises `MorphiumDriverException` (MOR-129) | `null` |
| `Query.asList()`, `Morphium.find(Query)`, `Morphium.readAll(...)`, `Morphium.findByField(...)` | raised, wrapped | raises `MorphiumDriverException` itself (item 9) | empty list |
| `Query.asMapList()` | raised, wrapped | raises `MorphiumDriverException` itself (item 9) | empty list |
| `Morphium.distinct(String, Class, Collation)`, `Morphium.distinct(String, String, Collation)` | raised, wrapped | raises `MorphiumDriverException` itself (item 9) | empty list |
| `Query.asIterable(...)`, `asMapIterable()`, `stream(...)`, `Morphium.iterateAll(...)`: `hasNext()`, `next()`, `nextMap()`, `available()` | raised on the first access, wrapped | raises `MorphiumDriverException` itself (item 9) | `hasNext()` is `false` |
| `Query.tail(...)` | raised, wrapped ("Error running command") | raises `MorphiumDriverException` itself (item 9) | returns when the cursor ends |
| `Morphium.reread(...)` | raised, wrapped | raises `MorphiumDriverException` itself (item 9) | `null` |

**Unchanged** (they raised a `MorphiumDriverException` or called `onOperationError` in 6.3 and still do); in parentheses the answer for "no match":

- `Query.findOneAndUpdate(Map, boolean, boolean)`, `findOneAndUpdate(Map, FindAndModifyOptions)`, `modify()...findOneAndUpdate(...)` (`null`)
- `Query.get()`, `Query.getById(Object)`, `Morphium.findById(...)` (`null`)
- `Query.idList()` (empty list)
- `Query.distinct(String)`, `Morphium.distinct(String, Query)` (empty list)
- `QueryIterator.ahead(int)`, `back(int)`, `Query.getCursor()` (an empty cursor)
- `Query.complexQuery(...)`, `complexQueryOne(Map, Map)`, `complexQueryOne(Map, Map, int)`, `complexQueryCount(Map)` (empty list, `null`, 0)
- `Query.textSearch(...)` (empty list)
- `Query.explain(...)`, `explainCount(...)`, `explainDistinct(...)` (the plan)
- the asynchronous variants `asList(callback)`, `get(callback)`, `getById(id, callback)`, `idList(callback)`, `Morphium.findById(..., callback)` (`onOperationSucceeded` with the empty answer)

On the InMemoryDriver every line of the table and of the list answered with its "no match" value when the filter held a value the wire encoder refuses; they raise there now as the table says.

```java
long open;

try {
    open = morphium.createQueryFor(Order.class).f(Order.Fields.state).eq(State.OPEN).countAll();
} catch (MorphiumDriverException e) {
    // 6.x: open == 0 here, and the code below "saw" no open orders
    throw new IllegalStateException("cannot tell whether there are open orders", e);
}
```

**Find it:** `countAll()`, `getCount(` and repository `count`/`exists` calls whose 0 or `false` starts something (a seeding, a cleanup, "nothing to do"); unit tests that put an
`Optional`, a `BigInteger` or an own class into `f(...).eq(...)` or a `rawQuery`.
**What to do:** catch `MorphiumDriverException` where "the count failed" needs an answer of its own. In the query pass a value the encoder takes: `optional.orElse(null)`,
`bigInteger.longValue()` or a `Decimal128`, the id instead of the object.

### 36. Retries follow the error phase; a lost reply is an unknown write state

7.0 has one classification of a failure (`ErrorClassifier`, #293) and one retry executor for reads and admin commands. `retryReads`/`retryWrites` (default **true**)
are now read by the driver: `false` means one attempt, the error goes out at once.

- **A write whose reply is lost is sent again if the server applies it only once** (retryable writes, #568). On a MongoDB replica set or a mongos, and on a PoppyDB
  7.0 while the same server process answers, `insert`, an update of one document, a delete of one document and `findAndModify` carry a session id and a
  transaction number. The repetition has the same number, the server applies the write once and answers as it did the first time.
- **Any other write whose reply is lost raises `MorphiumWriteStateUnknownException`** (`MorphiumDriverException`): the connection failed after the request was sent or
  the reply did not arrive in time. The write **may or may not** have been applied and is **not** sent again (6.x repeated it at least once, which could apply an
  `inc` twice). Reconcile, or make the operation idempotent, before you send it again. This holds for updates and deletes of many documents, on a standalone
  mongod and CosmosDB, for a write with `w: 0` or to `admin`, `config` and `local`, for `$merge`, for `findAndModify` on a time series collection, for
  `executeAsync()` and a `GenericCommand`, with `retryWrites=false`, when a PoppyDB fails over or restarts, and when the repetitions get no answer either. A
  write inside a transaction is not repeated, the transaction is.
- **Rejected or never sent:** a failure while connecting or sending, a step-down rejection, a database that is being dropped, a heap-watermark refuse, and a
  WriteConflict or NoSuchTransaction outside a transaction are retried. A missed write concern is never repeated.
- **251 outside a transaction** is retried on a fresh connection (poisoned session), inside a transaction it propagates to the transaction layer like 112.
- **The writer no longer repeats a failed task.** Whatever the task raises is reported once and as it is (no `RuntimeException` around it, item 9); retrying a
  network error is the driver's job.
- **A write that takes longer on the server than the client's `connectionSettings.maxWaitTime`** (default 2000 ms) counts as a lost reply: a retryable write is sent
  once more and waits as long again, then, and for any other write at once, `MorphiumWriteStateUnknownException` is thrown; the server may still execute the write.
  Set `maxWaitTime` above your slowest write. A write with a write concern `wtimeout` is different: the client waits `maxWaitTime + wtimeout` for its reply, so such a call may block longer than
  `maxWaitTime`.
- **PoppyDB replication flow control** parks writes while the slowest secondary lags. Its `replication-flow-control-max-wait` default dropped from `10s` to `1s`
  so a parked write is released and answered **before** the client's default `maxWaitTime` (2000 ms) expires. **Keep `replication-flow-control-max-wait` below
  `maxWaitTime`**; with a value at or above 2000 ms PoppyDB warns at startup and clients with the default configuration see `MorphiumWriteStateUnknownException`.
- **The result ledger of PoppyDB lives in the process and is not replicated** (`poppyCapabilities.retryableWrites: "primary-only"` in `hello`). Morphium compares the
  `processId` and repeats only on the same process; drivers of other vendors do not, their repetition is executed again on a new primary.
- **Idle pooled connections that the server closed** (restart, idle timeout, load balancer) are now detected before they are handed out (`PooledDriver` and
  `SingleMongoConnectDriver`): the connection is discarded and a fresh one is used, so the write is sent once and succeeds. A connection that dies *after* the
  request was sent is a lost reply, see above.

**Find it:** `catch (MorphiumDriverException` around writes that followed a timeout, and configurations that set `retryReads`/`retryWrites` or
`replication-flow-control-max-wait`.

**The retry settings reach the driver now (#394).** `connectionSettings().setRetriesOnNetworkError(...)` and `setSleepBetweenNetworkErrorRetries(...)` were not applied to the driver in 6.x, which ran with 5 retries and 100 ms.
The defaults of the two settings changed from 1 / 1000 ms to **5 / 100 ms** and they are applied to the driver: an application that sets nothing keeps the behaviour of the driver, a value it set now takes effect
(for example `1` means far fewer retries than before). The pause before a change stream is registered again is its own setting, `connectionSettings().setChangeStreamReRegistrationPause` (default 1000 ms).

### 37. Transactions (#599, #601, #602)

In 6.x the InMemoryDriver announced a write of a transaction at once, also if the transaction was aborted
afterwards, and the commit replaced every written collection as a whole, so that writes of others to it since
the start were lost. In 7.0:

- A change stream sees nothing while a transaction is open, everything in the order of the writes after the
  commit, and nothing after an abort.
- The commit applies the written documents one by one. If somebody else wrote one of them, or took a unique key
  the transaction needs, `commitTransaction()` throws a `MorphiumDriverException` with code 112 (WriteConflict)
  and the label `TransientTransactionError`; nothing is applied. Run the transaction again. Difference to
  mongod: there the other writer waits, here it succeeds and the transaction fails, so a much written document
  can starve transactions.
- A failed update or store leaves nothing of itself in the transaction.
- Refused in a transaction with code 263 (OperationNotSupportedInTransaction), the transaction stays usable:
  `drop` (also of a missing collection), `dropDatabase`, `dropIndexes`, rename, clear, a new index on a
  collection with documents, inserting into a capped collection, creating a capped collection, user and role
  commands, `$out` and `$merge`. A test that drops a collection inside a transaction has to drop it outside.
  `count`, `listCollections` and `listIndexes` are still answered.
- An index or a collection created in a transaction exists from the commit on.

PoppyDB (#602): a transaction belongs to the session, not to the connection. A `commitTransaction` or
`abortTransaction` for a transaction the server does not know is an error now (251) where 6.x answered `ok`; after a
restart or a failover the label of such a commit is `UnknownTransactionCommitResult`. A closed connection does not end
a transaction. A transaction lives at most 60 seconds and at most 32 are open at the same time. `count`,
`listCollections` and `listIndexes` are refused in a transaction, as on MongoDB (263).

In the driver, error 251 (`NoSuchTransaction`) is a plain `MorphiumDriverException` with its code and error labels, no longer a
`MorphiumDriverNetworkException`: change a `catch` that relied on that. `commitTransaction` now also throws for a
`writeConcernError`. A commit whose outcome is unknown (network failure, lost reply) carries the label
`UnknownTransactionCommitResult`; Morphium does not repeat it on its own. `abortTransaction` no longer throws when the server had
aborted the transaction already.

The commit waits for its write concern, on PoppyDB too (#599). Morphium sends the driver's `wtimeout` (default 10 s) with it and names
no `w` unless the driver has one above 1, so the default of the server applies: majority. In 6.x the write concern was removed from the
commit, and PoppyDB answered at once. With a secondary down or lagging a commit can now fail with a `WriteConcernNotSatisfiedException`
(`UnknownTransactionCommitResult`) although the primary has the writes. On PoppyDB a `writeConcern` on a statement inside a transaction
is refused with 72, as on MongoDB.

PoppyDB secondaries apply a commit as a whole (#599). Upgrade all nodes of a replica set before you rely on it: an older secondary, or a
secondary of an older primary, applies the writes one by one.

### 38. Regular expressions: accepted before, refused now

The flags of a `java.util.regex.Pattern` are sent completely now (MOR-133; before, at most one of them reached the server). What cannot be sent is refused instead of dropped:

- **A `Pattern` with `LITERAL`, `CANON_EQ` or `UNICODE_CHARACTER_CLASS`** (also inline, `(?U)`): MongoDB has no option for them. `f(...).matches(pattern)` raises an
  `IllegalArgumentException` that names the flag; in a raw filter or in a document that is written, the command fails with `MorphiumDriverException` "Error sending Request: "
  and that exception as its cause, on every driver. The other flags map to `i`, `m`, `s`, `u`, `x`; `UNIX_LINES` needs no option.
- **On the InMemoryDriver and PoppyDB**, what mongod always refused: an unknown or upper-case letter in `$options` (code 51108; `$options: "I"` was read as `i`), also in
  the `options` of `$regexMatch`, `$regexFind` and `$regexFindAll`; `$options` that is not a String; `$options` without `$regex`; flags in a `$regex` Pattern together with
  `$options`; a Pattern as the operand of `$ne`.

Two things match differently on the InMemoryDriver, as they always did on MongoDB: `i` folds case Unicode-wide, and only `\n` ends a line (`a$` with `m` does not match
before `\r\n`). A raw `Pattern` as a filter value, in `$in`, `$nin`, `$all` and `$not` is a predicate there now; it matched nothing before.

**Find it:** `Pattern.LITERAL`, `Pattern.CANON_EQ`, `Pattern.UNICODE_CHARACTER_CLASS`, `(?U)`; `$options` and `matches(` with a second argument that is not lower case.
**What to do:** `Pattern.compile(Pattern.quote(text))` instead of `LITERAL`; write the option letters `i`, `m`, `s`, `x`, `u` in lower case.

### 39. Jakarta Data: refused queries, sort order and ids

- `AND` binds stronger than `OR` in JDQL, keywords inside string literals are text, `IN` takes lists of literals. A query that was written for the old precedence changes its meaning.
- `@Is`, a `jakarta.data.constraint` parameter, a `Restriction` and `@First` on `@Find`, `@Delete`, `@Query` fail the Quarkus build (naming the method) and the creation of the Spring repository:
  they ran as an equality before. Use a derived query or `@Query`.
- `@Update` raises `OptimisticLockingFailureException` for a missing entity and a stale version.
- An operand has to be a parameter (`:status`, `?1`), a literal (`'PENDING'`, `5`, `true`) or the constant of an enum. 6.x took anything after the operator as the operand, so `status = PENDING` (unquoted)
  worked for an enum field, and `id == :id` silently matched nothing. 7.0 refuses the typos (`==`, `>>`, `:id garbage`, `two words`) with the position. A single unquoted name is accepted
  for an enum field that has the constant; for any other field, or a name the enum does not have, the query fails when it runs. To be independent of that, write the constant as a parameter
  (`status = :status`), quoted (`status = 'PENDING'`) or qualified (`status = com.example.Status.PENDING`). `UPDATE ... SET status = PENDING` takes only those three forms.

**Sort order (MOR-081).** A dynamic `Sort` or `Order` replaced the order of the method name or of `@OrderBy` in 6.x, of several `Sort` parameters only the last one counted, and `Sort...` was bound as a condition.
Now the static order comes first, then every dynamic sort in the order of the parameters; a property keeps its first position. A method that relied on the dynamic sort replacing the static one sorts by both now.

**Ids in derived queries (MOR-132).** The `String` form of an id is converted to a `MorphiumId` for a field declared as `MorphiumId` (also for `In` and `NotIn`), and a `MorphiumId` to its `String` for a `String` field.
6.x sent the String to MongoDB: `findByOwner(String)` found nothing and `deleteByOwnerNot(String)` matched every document. A `String` that is stored in a `MorphiumId` field (legacy data) is not found by it any more.

### 40. Query API: dotted paths in `Query.f`, `nearSphere` and `polygon`

All three are part of the query API and hold on **every driver**, MongoDB included.

#### Dotted paths

A dotted path in `f(...)` that goes through a `List`, `Map` or `Object` field was taken **as written** as a whole in 6.x. 7.0 translates the segments up to and including that field to the stored names and takes the rest
as written (MOR-043): `f("lineItems.label")` with `lineItems` a `List` filters on `line_items.label` now, not on `lineItems.label`. A dotted path of an entity with `@AdditionalData` is translated, too. The filter can
hit another stored field than before, without an error.

**Do:** search `f(` with a dot in the name. If the documents really hold the Java name, write it with a `rawQuery` or migrate the field.

#### `nearSphere` with a maximum distance, `polygon(Polygon)` (#401)

- `nearSphere(x, y, minDistance, maxDistance)` and `nearSphere(x, y, maxDistance)` sent only `$minDistance` in 6.x: **the maximum was lost**, so the query was not limited. It is sent now and fewer documents are found.
  The location is a pair of coordinates, so MongoDB reads both distances in radians.
- `polygon(Polygon)` handed the list of rings to `$polygon`. It sends the points of the one ring now, and throws an `IllegalArgumentException` for more than one ring (use `geoWithin()` for a polygon with holes).

**Do:** search `nearSphere(` with a third or fourth argument and check that the maximum is the one you mean, in the right unit.

### 41. The read cache (#588, #579)

The read cache keeps a second map by class and id, which `findById` asks. It is now used only for the default collection of a class, and only if the class uses the
`DefaultNameProvider`. `findById` of another collection, or of a class with its own `NameProvider`, is answered by a query and the result cache.

**Do:**
- A class with its own `NameProvider` costs one query per new `findById` key; before, a document that any query had read was found without one.
- A `MorphiumCache` of your own: do not copy the result of a key that ends with `MorphiumCache.NO_ID_CACHE_SUFFIX` into the id cache.
- With `MorphiumCacheJCacheImpl`: a `CacheListener` whose `wouldAddToCache` returns `null` now keeps the result out of the cache, as with the default cache (#592).

**What is cached (#579).** `asMapList()` does not use the read cache any more. The cache key carries the type of every value, so `eq("1")` and `eq(1)`, `null` and `"null"`, or an id and its hex String no longer share
an entry. More queries reach the server.

### 42. `Collation.toQueryObject()` returns the wire values

`Collation.toQueryObject()` returned the enum constants `Strength`, `CaseFirst`, `Alternate` and `MaxVariable` as Java
objects and left out `normalization` (MOR-197). The wire encoder already turned those enums into the MongoDB text or
number, so documents sent to mongod were unchanged except for `normalization`, which was never sent before and is sent
now when it is set; code that read the map saw `SECONDARY` where mongod expects `2`, and passing the map to the
InMemoryDriver failed with a `ClassCastException`.

**Affected:** code that calls `Collation.toQueryObject()` directly, for example to build a command document or to
compare a collation, and tests that assert enum values in the map.

**In 7** the map contains `strength.getMongoValue()` (a number), `caseFirst.getMongoText()`, `alternate.getMongoText()`
and `maxVariable.getMongoText()` (lower-case strings), and `normalization` when it is set. Compare against those values
or against a hand-written collation document. `QueryHelper.getCollator` accepts both forms.

### 43. Members with priority 0 are used (#598)

A mongod lists a data-bearing member with priority 0 in `hello.passives`, not in `hello.hosts`. Up to 6.x the drivers read `hosts` only and dropped such a member,
also out of the seed list. In 7 it is an ordinary secondary: reads with `secondary`, `secondaryPreferred` and `nearest` can reach it, as with the official drivers,
and `WAIT_FOR_ALL_SLAVES` counts it. It is never the primary. A set of one primary and one such member counts as two members.

**Do:** if a member should serve no reads (a backup or reporting node), hide it (`hidden: true`); the server does not list hidden or delayed members.

### 44. The login mechanism is used as configured (#505)

Up to 6.x only `MONGODB-X509` was looked at. Every other value of `authMechanism` ran SCRAM with the mechanism chosen from the answer of the server, so a wrong value
worked by accident.

| `authMechanism` | 7.0 |
|---|---|
| `null`, empty | SCRAM, chosen from the server's answer (SHA-256 if it offers it or lists nothing), as before |
| `SCRAM-SHA-1`, `SCRAM-SHA-256` (any case) | exactly this one; an error if the server lists mechanisms without it |
| the same without login, password or auth database | `IllegalArgumentException` (was: no login at all) |
| `MONGODB-X509` | as before |
| anything else | `IllegalArgumentException` before a connection is opened |

`?authMechanism=` in `atlasUrl` was ignored and is read now; a mechanism set in the configuration wins.

**Do:** remove the setting unless you want to force a mechanism, and check connection strings for `authMechanism`. A forced `SCRAM-SHA-256` fails for users that only
have SHA-1 credentials.

### 45. The encryption settings are read from properties, JSON and a resolver

`MorphiumConfig` did not read the settings of `encryptionSettings()` from properties, JSON or a `MorphiumConfigResolver`, and `asProperties()` and `toJson()` did not write them (#577). They are read now:

| Key (also `snake_case`, all lower case and with a prefix) | Value |
|---|---|
| `credentialsEncrypted` | `true` if `mongoLogin`, `mongoPassword` and `mongoAuthDb` are encrypted (Base64) |
| `credentialsEncryptionKey`, `credentialsDecryptionKey` | the key is the UTF-8 bytes of the string |
| `encryptionKeyProviderClass`, `valueEncryptionProviderClass` | a class name (a resolver may also return the `Class`) |

`messagingSettings().messagingClass` is read from a class name as well, and it takes effect now (#657): a class other than the default `SingleCollectionMessaging`
is what `createMessaging()` returns, and it wins over `messagingImplementation`. 6.x ignored the setting, set in code as well. `SingleCollectionMessaging` and
`MultiCollectionMessaging` nodes do not reach each other, so check an entry that was ignored so far before you upgrade: remove it, or roll the change out to all nodes of the
queue at once. A value for `sslContext`, `cache`, a writer or `defaultReadPreference` that is not an instance of that type (only a resolver can return one) is an `IllegalArgumentException` that names the key.

**What to do:** look at your configuration for these keys. An entry that was ignored so far takes effect, for example `credentials_encrypted=true` makes Morphium decrypt the login, and a class that does not exist or has the wrong type stops the start.

`asProperties()` and `toJson()` contain `credentialsEncrypted` and the provider class names if they are not the default. They never contain the two keys: set them again after reading such an export back. `createCopy()` carries them, and so does `reconnectToDb(String)`, which also keeps the `SSLContext` now.

**`equals` compares all fields (#577).** `Settings.equals` and with it `MorphiumConfig.equals` answered `true` as soon as one field was identical in 6.x, so configurations for different databases or hosts could be equal.
All fields that are not `@Transient` are compared now; keys, provider and messaging classes, `SSLContext`, cache, writers and the read preference object stay out. Code that relied on two different configurations being
equal behaves differently.

### 46. Wire compression is negotiated (GitHub #503)

| | up to 6.x | 7.0 |
|---|---|---|
| compressors in the client's `hello` | always `snappy`, `zlib` | the configured one, nothing with `NONE` |
| client compresses | whenever configured | only if the server's answer lists the compressor; else plain, with one warning per host |
| PoppyDB compresses replies | all of them, to every client, when `--compressor` was set | only to requests that came compressed with that compressor |
| compressors | snappy, zlib | snappy, zlib, zstd (`CompressionType.ZSTD`); `--compressor zstd` failed on every reply before |
| what a compressed message may unpack to | client: no limit | 48 MB, and exactly the declared size |

`ZSTD` needs `com.github.luben:zstd-jni` in the application; morphium declares it optional, PoppyDB brings it. PoppyDB still reads compressed messages whatever
`--compressor` says, so 6.x clients keep working.

**Do:** with PoppyDB, set the compression type on the clients too if you set `--compressor` to save bandwidth: a client that does not compress gets plain replies now.
With MongoDB, a compressor its `net.compression.compressors` does not list is not used any more (6.x sent messages the server could not read). If you switch over an
`enum CompressionType` value in your code, add `ZSTD`.

### 53. `CREATE_ON_STARTUP` creates the collections and indexes of a new database (#615)

**Affected:** applications with `IndexCheck.CREATE_ON_STARTUP` (the default of `spring-boot-morphium`). Since 6.2.0 an entity whose collection did not exist got no indexes until
the next restart.

Every entity with `@Index` on the classpath now has its collection and indexes after the start, also one the application never uses; with `CappedCheck.CREATE_ON_WRITE_NEW_COL` so
does every entity with `@Capped`, a `schemaDef`, a `comment` or a `@Collation`. Unique indexes take effect from the first write. The user needs the right to create collections
and indexes. A `NameProvider` is asked once, at startup; collections it names later get indexes only with `CREATE_ON_WRITE_NEW_COL`.

**Do:** look for errors about indexes at the first start. A database that was filled without them can contain duplicates, for which the unique index cannot be created.

### 54. Async watches run on threads of their own (#618)

| | up to 6.x | 7.0 |
|---|---|---|
| where a watch of `watchAsync`/`watchDbAsync` runs | on the async operation pool, one after the other in effect | on a daemon platform thread `morphium-watch-<n>` of its own |
| `getActiveThreads()`, `getNumberOfAvailableThreads()` | counted the watches | do not count them |
| `close()` with a running watch | waited 5 seconds, then interrupted | stops the watches, normally within `maxWaitTime` |
| `watchAsync`/`watchDbAsync` after `close()` | `NullPointerException` | `RejectedExecutionException` |
| pipeline of `watchDbAsync(dbName, ...)` and `watchDbAsync(updateFull, pipeline, ...)` | ignored | filters the events |
| flag of `watchDbAsync(updateFull, runningFlag, listener)` | ignored, another one returned | stops the watch and is returned |

**Do:**

- Every running watch holds one connection. With the `PooledDriver`, count the watches into `maxConnections`.
- The `SingleMongoConnectDriver` has one connection, so it serves one watch at a time and nothing else while that watch runs. A second watch fails after five times `maxWaitTime` with an ERROR in the log (6.x queued it without a word). Use the `PooledDriver`.
- Listeners of different watches run at the same time now: make shared state thread safe.
- If you pass your own flag, it has to be `true` for the watch to run.

### 55. Borrowed connections of the wire drivers (#617, #623)

`PooledDriver.getBorrowedConnections()` returned `Map<Integer, ConnectionContainer>`, keyed by the local port. Two connections to different hosts can have the same
local port, so the map is `Map<MongoConnection, ConnectionContainer>` now. Code that only reads `values()` or `size()` compiles and behaves as before.

`SingleMongoConnectDriver.getConnection()` ignored an interrupt while it waited for its one connection. It now throws a `MorphiumDriverException` and leaves the
interrupt flag set. Releasing a connection twice no longer frees it for a second caller.

**Do:** replace look-ups by port in the borrowed map.

### 59. The connection URL is applied completely (#358)

**Affected:** applications that set `clusterSettings().setAtlasUrl(..)` and no host seed.

| In the URL | 6.x | 7.0 |
|---|---|---|
| `tls=true`, `ssl=true`, `mongodb+srv://` | connected without TLS | TLS is used; `mongodb+srv://...?tls=false` switches it off |
| `user:password@` with `mongodb+srv://` | ignored | used |
| credentials without `authSource` | no login | login against the database of the path, else `admin` |
| `+` in user, password or an option | a space | a `+` |
| `authSource`, `replicaSet` with `mongodb+srv://` | ignored | used, before the TXT record |
| any other option | ignored | ignored, one warning names it |

A value that cannot be used (broken percent escape, `tls=yes`, `tls` against `ssl`) raises `IllegalArgumentException`, and so do plain text credentials of the URL with
`credentialsEncrypted`. With `sharedConnectionPool`, instances with different TLS, login, auth database or mechanism no longer share a driver.

**Do:** make sure the server speaks TLS where the URL asks for it (for a certificate with another host name: `tlsAllowInvalidHostnames=true`) and that the credentials
in the URL are valid; write `%20` where a `+` meant a space. Explicit configuration wins over the URL.

### 60. `Query.tail()` goes on while the collection is quiet and raises errors (#676)

**Affected:** applications that call `Query.tail()` against MongoDB or PoppyDB.

| | 6.x | 7.0 |
|---|---|---|
| quiet collection | returned after about `maxWait` of server time (mongod) | goes on; `maxWait` is one wait of the server, at most 10000 ms |
| error answer (collection not capped, cursor killed, `CappedPositionLost` 136) | a warning, then a normal return | `MorphiumDriverException` with the code |
| connection lost, no answer in time | a normal return | `MorphiumDriverNoReplyException` |
| `Morphium.close()` | a normal return | a normal return |

**Do:** end a tail with a `MorphiumAccessVetoException` from the callback or by closing Morphium, not by waiting for `maxWait`; catch the exceptions and start the tail again where
it has to survive a failover. A tail on an empty capped collection still ends at once on mongod, which closes such a cursor.

### 61. An aggregation with `$merge` is retried like a write (#667)

**Affected:** aggregations with a `$merge` stage, except with `explain`.

6.x retried them like a read: after a lost reply or a step-down answer the pipeline was sent again, and `$merge` could apply twice (`whenMatched` with a pipeline that
adds up, for example). Now only a send that surely did not reach the server is repeated (`retryWrites`, retry budget of the writes). A lost reply raises
`MorphiumWriteStateUnknownException`, an error answer of the server comes through with its code. This holds for `aggregate()`, `aggregateMap()`, `getCount()` and
`aggregateIterable()`; the iterable one is not repeated at all. `$out` is retried as before, a second run leaves the same result.

**Do:** catch the exception where a `$merge` must not be lost, and check the target before you run it again.

### 62. `localThreshold` takes effect (#625)

**Affected:** configurations with `localThreshold` (code, properties, JSON).

6.x did not hand the value to the driver, so every secondary was used whatever it said. 7.0 does: for `SECONDARY` and `SECONDARY_PREFERRED` (and where `NEAREST` or
`PRIMARY_PREFERRED` fall back to a secondary) only secondaries within `localThreshold` ms of the fastest reachable secondary are used. The default changed from 15,
which had no effect, to -1 (off); 0 or less is off.

The selection of a secondary also ends within `serverSelectionTimeout` now, and a strict `SECONDARY` read raises when there is no secondary (6.x could hand out the
primary when the seed list had one host).

**Do:** check a configured value, or remove it.

### 64. Async operations run in parallel (#644)

Reads with a callback (`Query` and aggregation) and `Morphium.queueTask` ran one after the other on one thread: the pool never grew beyond its core size of 1. It has `min(max, max(core, maxConnections / 4))` threads now, 62 with the defaults, and they end when idle. With the `SingleMongoConnectDriver` it keeps the core size.

**Affected:** callbacks that rely on running one at a time, or that share state without synchronization.

**Do:** `threadPoolSettings().setThreadPoolAsyncOpMaxSize(1)` for the old serial behaviour.

### 65. `distinct` sends the hint of the query (#631)

`Query.distinct`, `explainDistinct` and `Morphium.distinct(key, query)` dropped `setHintString`/`setHintMap`. From MongoDB 7.1 on the server applies the hint, and a hint that names no
index fails with code 2 where it was ignored before. Before 7.1 the server refuses the field; Morphium repeats the command without the hint and logs one warning per instance. A
`DistinctMongoCommand` with `setHint` that you build yourself is never repeated.

**Do:** check the hints of queries that are used for `distinct`.

### 66. An aggregation with `$out` or `$merge` waits for the write concern and can throw (#687)

**Affected:** pipelines that write into a collection of an entity with `@WriteSafety`. 6.x sent no write concern, and a `writeConcernError` in the reply was dropped. 7.0 sends the
one of the target class, waits for it, and raises `WriteConcernNotSatisfiedException` if the server cannot satisfy it. The result **is** written then.

**Do:** set a `timeout` in `@WriteSafety`, expect a longer run time with `WAIT_FOR_ALL_SLAVES`, and handle the exception without repeating a `$merge` that is not idempotent.

### 67. Aggregation expressions answer as MongoDB does (#693)

The expression engine of the InMemoryDriver and PoppyDB (pipelines, `find` with `$expr`, change stream matching, `$merge` and `$lookup`) follows MongoDB where it differed:

- A null or missing operand: `{$add: [1, null]}` is `null` (was 1.0); math, string, date and array operators answer `null`, `""` or the error of MongoDB instead of a Java exception. `$toLower`/`$toUpper`/`$substr` of null are `""`, `$concat` with null is `null`. This changes the result of the same `Expr` builder calls.
- Numbers keep their type: `$add`, `$subtract`, `$multiply`, `$mod`, `$pow`, `$abs`, `$ceil`, `$floor`, `$trunc`, `$sum` answer int, long, double or decimal as MongoDB does (they answered double); `$avg` answers double or decimal, `null` without a number.
- Errors carry codes where a value was answered before: wrong types in arithmetic (14) and `$concat` (16702), `$divide` by zero (2), `$mod` by zero (16610). `find` with `$expr` fails now where it matched or did not match.
- `$allElementsTrue` and `$anyElementTrue` take one array. The builders send several arguments as one array; a pipeline with several operands is refused (16020).
- `Expr.subtract` and `Expr.anyElementTrue` send `$subtract` and `$anyElementTrue`.

**Affected:** tests that assert `Double` results or the old null results; application code that casts an aggregation result to `Double`, for example the sum of an int field.

**Do:** read numbers as `Number`.

**Still different:** `$arrayElemAt` out of range, `$first`/`$last` of an empty array answer `null` (MongoDB leaves the field out); NaN and `-0` are not equal to their decimal counterparts.

### 70. More operators and conversions answer as MongoDB does (#696)

On the InMemoryDriver and PoppyDB:

- `$objectToArray` answers `[{k, v}, ...]` (a flat list of keys and values before).
- `$split` takes the separator as a text (a regular expression before) and keeps empty parts at the end.
- `$range` no longer turns the sign of a step that points away from the end: `[5, 1, 1]` is `[]`. Step 0, fractions, a wrong number of arguments and a list over 100 MB are errors.
- `$round` and `$trunc` take a whole place from -20 to 100; `$multiply` takes any number of operands.
- `$indexOfArray` honours start and end and compares numbers by value.
- `$sqrt`, `$ln`, `$log`, `$log10` raise the errors of MongoDB where they answered NaN or -Infinity.
- `$substr*` take numbers and dates, `$substr` counts UTF-8 bytes; errors carry MongoDB's codes (a split character was an `IllegalArgumentException`).
- `$group`: the error of an expression in a compound `_id` is raised; `$setUnion`/`$concatArrays` follow a path through an array; `$sum`/`$avg` of a decimal and an infinite or NaN double are infinite or NaN.

`$convert` and the `$to...` operators (#629):

- A value of another type is converted now, or refused with error 241: `{$convert: {input: "42", to: "int"}}` is `42` (the string before), an int to `date` or `objectId` is an error.
- `$toInt`, `$toLong`, `$toDouble` answered `0` for a type they did not know and failed with a Java exception for `"1.5"`; `$toDecimal` answered a `Double`, it answers a decimal (`BigDecimal`) now.
- `$toString` writes numbers as MongoDB does (`1e+20`, `1`), documents and arrays as JSON, binData as UUID or base64 (a Java `toString()` before).
- `onError: null` answers `null` (the error was raised before).

**Do:** check expectations of these operators and catch `MorphiumDriverException`.

### 71. Errors and limits that show up now: `dropCollection`, indexes, PoppyDB wire and replication

**Affected:** code that calls `dropCollection` without a callback; tests on the InMemoryDriver and PoppyDB; PoppyDB operators.

- `dropCollection(cls, collection, null)` and `dropCollection(cls, null)` swallowed every failure. They throw now, except when the collection does not exist. A collection name is enough, the class need not be an entity.
- InMemoryDriver and PoppyDB: `{a:1,b:1}` and `{b:1,a:1}` are two different indexes, as on MongoDB. A refused insert and an update without a match create no collection.
- PoppyDB: the replication cursor is limited by bytes, the larger of `replay-buffer-budget` (default 256 MB) and four times `cursor-queue-budget`, no longer by 100000 events. A lagging secondary can now hold up to that many bytes: check the heap.
- PoppyDB: error answers carry `codeName`; code 64 is named `WriteConcernTimeout` (was `WriteConcernFailed`). A message that cannot be decompressed is answered with code 17 and the connection is closed. An insert that failed without an error code is not reported as 11000 any more.

**Do:** handle `MorphiumDriverException` where a drop may fail, for example during shutdown or a failover. Check code that compares the `codeName` text.

### 72. Conditions on lists and maps, and what a failed read throws (MOR-125, MOR-126, MOR-186)

**Conditions.** `store()` writes a custom mapped value (`Instant`, `LocalDate`, `BigDecimal`, `BigInteger`, your own mapper) in a list, set, array or map as `{value: x}`, an enum in a `List<Object>` or `Map<String, Object>` as `{class_name, name}`; an update on a dotted path writes the bare value. `eq`, `ne`, `in`, `nin` and `not()` ask for both forms now. Conditions on a field are sent as before, and nothing that is written changed.

**Affected:** `ne`, `nin` and negated conditions on such members leave out the documents that hold the `{value: x}` form, which they returned before. Counts change, and `delete` or `update` with such a condition touch a different set of documents. Filters you write by hand (`{"list.value": x}`, raw commands) are unchanged.

**Newly refused** with `IllegalArgumentException`: a value of an `@Embedded` class in `eq`, `ne`, `in`, `nin` or a range (query its fields, or pass a `Map` with exactly the stored keys), and `lt`, `lte`, `gt`, `gte` with a `BigInteger` (it is stored as a document).

Ranges on list members and map values are item 79. **Still open:** a container that is declared as `Object` (`List<Object>`, `Map<String, Object>`): a range sees one form only, and such a map does not know the type of a value: an `Instant` is read back as stored. Declare `Map<String, Instant>` or convert in the application.

**A failed read** of one field raises a `MorphiumException` that names class, field and stored type, and neither message nor cause holds a value of the document. A cause is a stand-in that names the class of the original exception: code that tests for the class of a cause (`IllegalArgumentException`, `ClassCastException`) or parses the message has to change.

**Do:** check `ne`/`nin` conditions on lists and maps, and exception handling around reads.

### 79. Ranges on members of lists and values of maps (MOR-270)

`store()` writes a member of a typed list, set or array and a value of a typed map as `{value: x}` (`LocalDate`, `LocalTime`, `BigDecimal`, `Character`, `Timestamp`, `AtomicInteger`/`AtomicLong`/`AtomicBoolean`,
`Instant` and `LocalDateTime` with `useBsonDateForJavaTime`, your own mapper that returns a scalar), an update on a dotted path writes `x`. `lt`, `lte`, `gt`, `gte` of `Query`, of JDQL and of derived
Jakarta Data and Spring Data methods (`GreaterThan`, `LessThanEqual`, `Between`, ...) compare both now.

**Affected:**

- Such a range found nothing that `store()` had written. Now it does: results and counts change, and `delete` or `update` with it touch a different set of documents.
- `Instant` and `LocalDateTime` as documents (the default): `gt` returned elements equal to the bound and `lte` left them out. Both are exact now.
- A range on a member that a mapper of yours stores as a document (`Map`) raises `IllegalArgumentException`: use `eq`/`in`.
- Integers, Strings, `Date`, plain fields and containers declared as `Object` are unchanged.

**Index.** For the `{value: x}` types the filter is `{$or: [{path: {$gt: v}}, {"path.value": {$gt: v}}]}` (`not()`: `$nor`). An index on `path` alone does not serve it (a collection scan), create
indexes on `path` **and** on `path.value`.

**Positional `$`.** MongoDB (and the InMemoryDriver) refuses `set("path.$", ...)` when the only condition on the array is such a range ("The positional operator did not find the match needed from the
query"). Nothing is written. Add an equality on the array, or use `arrayFilters`.

**Do:** check ranges on lists and maps, create the `path.value` index where the query has to be fast, and look for positional updates with such a range.

### 73. Filters, regular expressions, collations, hints and `$pull` answer as MongoDB does (#697)

**Affected:** InMemoryDriver and PoppyDB. MongoDB behaved like this already.

- A filter that MongoDB refuses is refused with its code, also for a missing collection: among others an empty `$and`/`$or`/`$nor`, `$size: "x"`, `$all: 5`,
  `$elemMatch: 5` and an unknown operator in a later aggregation stage.
- `$text` needs a text index (error 27). Without one all string fields were searched.
- A regular expression matches strings and a stored regular expression with the same pattern and options. It matched the `toString()` of numbers, dates and booleans.
- `$pull: {results: {$elemMatch: {...}}}` looks into elements that are arrays, so it removes no document element. Write `$pull: {results: {score: 8, item: "B"}}`.
- An unknown collation locale is refused, `de_DE` and `en-US` among them (MongoDB wants `de`, `de_AT`, `en_US`). The ids `de_AT`, `fr_CA` or `zh_Hant` now sort as
  their locale, not as the root locale. The JDK has no tailoring for most `@collation=` types (`phonebook` and the like), their order differs from MongoDB.
- A `hint` has to name an index, by name or by the key in its order. The engine still chooses its plan itself, so a hint of a partial index does not limit the result
  to the indexed documents, and `{$natural: -1}` reverses only a `find`.
- A query on `_id` with `$in`, `$eq` or a range answers in the order of the `_id`.
- `mapReduce` applies its `limit`.

A dump or a replica set member with a validator, partial filter or index collation that is refused now still restores and replicates.

**Do:** run your tests; correct filters, locales and hints.

### 68. Jakarta Data: unknown property names of derived methods are refused, JDQL literals take the field type (#695)

**Affected:** repositories with derived methods (`findBy...`, `countBy...`, `existsBy...`, `deleteBy...`). Spring Boot passed any name to the database, where `deleteBy<typo>IsNull` or `deleteBy<typo>Not` matched every document. Spring now fails when the repository is created, Quarkus at build time or on the first call; a wrong `Sort` fails on the call.

Newly refused, in conditions, `OrderBy`, `@OrderBy` and `Sort` of derived methods:

- a name that no persistent field has, also `static`, `transient` and `@Transient` fields
- a name that can be read as several paths (`addressCityName`): write `_` between the names
- a path with `_` between some of its names only
- a path through a `@Reference` or `@Encrypted` field, or through a map whose keys are no Strings
- a field whose name ends in an operator word and is read as the operator (`findByCheckIn` reads `check` + `In`): the message says how it was read
- `updateBy...` (new in 7): a condition through a list or map

A name that only differs in case from a field is found now. That changes results: `findByZipcodeNot` on a field `zipCode` returned everything and now leaves out the matches. On an `@AdditionalData` entity unknown names are still passed as written.

In JDQL an integer literal that an `int`, `short` or `byte` field cannot hold is refused for `=`, `<>`, `IN` and writes; `fl > 0.1` on a `Float` field no longer matches `0.1f`; a `BigInteger` literal matches the form Morphium stores, not a number written by others; a String id behind a dotted path is converted.

**Do:** start the application and build the Quarkus application once, correct the refused names, and check `Sort` properties that come from outside.

### 80. Jakarta Data: `@Find`, `@Delete` and JDQL ask for the stored names, literals of the wrong type are refused

**Affected:** repositories with `@Find`, `@Delete`, `@Query` or `@AtomicUpdate`, and derived methods on fields with `@Aliases`.

Statements that change their result, because a name is translated now:

- a path in `@Find`, `@Delete`, `@By` or JDQL (conditions, `ORDER BY`, dynamic `Sort`, `SELECT`, aggregates, `GROUP BY`, `SET`) whose stored names differ from the Java names; before, it matched, sorted and changed nothing
- `id(this)` in JDQL is the `@Id` field; before, it asked for a field of that name
- `SELECT` of a path answers the values instead of `null`
- derived methods on an `@Aliases` field: `IsNull`, equals null, `In` with a null and ranges with a null bound are true only if every name is null or missing (a `deleteBy...` removed documents that hold a value); `IsNotNull` and `Not` with null are true if one name holds a value

Newly refused:

- an unknown name of a `@Find` / `@Delete` parameter, `@By`, or of a `Sort` / `@OrderBy` of a `@Find` method (`IllegalArgumentException` on the call); names written together (`addressCity` for `address.city`) are no path for a parameter
- a condition parameter with neither `@By` nor a name (compiled without `-parameters`): the Quarkus build fails
- an `UPDATE` or `@AtomicUpdate` through a list or array without a position (`items.name`); write `items.0.name`
- a literal the field can never equal, in `WHERE`, `HAVING`, `SET` and `@Assign(value = ...)`: a string against a number, date, boolean, UUID or enum (if it is no constant), a number against a date, `Calendar`, `Instant`, `LocalDateTime`, UUID, boolean or a name-stored enum, and `LIKE` on anything but a String or a name-stored enum. Parameters are not checked

`@Find`, `@Delete` and `@Query` ask for the current stored name of an `@Aliases` field only, as before.

**Do:** run the tests of your repositories, check `@Delete` and `DELETE` statements on paths before they run on production data (they can match documents now), and replace refused literals by parameters of the type of the field.

### 74. Aggregation: paths through arrays, missing values and accumulators (#697)

On the InMemoryDriver and PoppyDB:

- A field path through an array gives the values of its elements: with `arr: [{b: 1}, {b: 2}, {c: 3}]`, `"$arr.b"` is `[1, 2]` (was `null`). Elements without the field are left out, numbers in the path are no index (`"$arr.0.b"` is `[]`), arrays in arrays are not entered. This applies to expressions, also in `find` with `$expr`, and to `$group`, `$bucket`, `$bucketAuto`, `$sortByCount`, `$lookup` `let` and `$graphLookup` `startWith`. `$$ROOT` and `$$CURRENT` paths work now (they were `null`).
- A missing value is not `null` where MongoDB keeps them apart: `$project`, `$addFields` (the field is removed) and document literals omit it, `$push` and `$addToSet` skip it, `$type` answers `"missing"`, a compound `_id` omits the key.
- `$unwind: "$a.b"` over an array of documents gives nothing (it unwound through the array before).
- `$setWindowFields` and `$fill` refuse an array as `partitionBy` (14), `$replaceRoot` a value that is no document (40228).
- `$group`, `$bucket` and `$bucketAuto` take one accumulator per field: an expression such as `$abs`, a constant, or two operators are refused (15952, 40234, 40238), dotted and `$` names too (40235, 40236), also without documents. The `output` map of `Aggregator.bucket`/`bucketAuto` needs accumulators as well: `Expr.intExpr(1)` or `Expr.field("x")` there is refused.
- New: `$count: {}` as accumulator, `$getField`, literal documents as the operand of an operator.
- Error codes: more than 500000 documents generated by `$densify` is 5897900 (was 5733201), an array in a `$merge` `on` field is 51185.

Also from #698:

- Dotted names in `$project`, `$addFields`/`$set` and `$unset`, and in the pipeline of `$merge` `whenMatched`, are paths: they build nested documents and apply to each element of an array, arrays in arrays included. Before, `$project` and `$addFields` created a field with the dot in its name. Conflicting paths are refused (31249, 31250, in `$addFields` 40176).
- Every numeric zero (`0`, `0L`, `0.0`, decimal zero) is false in `$cond`, `$and`, `$or`, `$not`, `$switch`, `$filter` and `$expr`. In `find` with `$expr` every other value is true (it had to be `true`, `1` or `"true"` in places).
- `$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte`, `$cmp` and `$in` tell a missing field from `null`: `{$expr: {$eq: ["$f", null]}}` no longer finds documents without `f`. Use `{$lte: ["$f", null]}` to find both. `$arrayElemAt`, `$first` and `$last` out of range give a missing value.
- `$firstN`, `$lastN`, `$minN`, `$maxN`, `$top`, `$bottom`, `$topN`, `$bottomN`, `$median` and `$percentile` work in `$group`, `$bucket` and `$bucketAuto`. `$mergeObjects` refuses a value that is no document (40400, as accumulator 5911200), an unknown operator is error 168.
- A missing `on` field of `$merge` is `null` (was error 51132), unless the unique index is sparse.
- The order of the fields is kept in documents built by `$addFields`, `$project`, `$mergeObjects` and a compound `_id`.

Refused now, as MongoDB refuses it:

- A wrong number of operands of an expression operator (16020, 28667 for a range, 50723 for `$toInt` and the like) and unknown or missing parameters of the operators that take a document (`$cond`, `$filter`, `$dateToString`, `$switch` and so on, each with its own code). `{$eq: ["$a"]}` answered `true` before. The Java API builders `Expr.eq/ne/lt/lte/gt/gte` with one argument and `Expr.atanh` with two build such expressions.
- `$project` mixing inclusion and exclusion (31254, 31253, 31310, 31252; only `_id` may go the other way) and `$project: {}` (51272).
- `$merge` whose `on` fields have no unique index on exactly these fields (51183), also when the target collection does not exist. Partial and hashed indexes and another collation do not count. Create the index before the pipeline runs.
- `n` of `$firstN`, `$lastN`, `$minN`, `$maxN`, `$topN`, `$bottomN` that is no positive integer outside of `$group`/`$bucket` (5787902, 5787903, 5787908), and a reference in `n` in `$bucketAuto` (4544714).

**Affected:** tests that expect `null` for such paths or for missing fields, or field names with dots from `$project`/`$addFields`; `$expr` filters that compare with `null`; pipelines that used an expression as accumulator; `$merge` on fields other than `_id` without a unique index; pipelines MongoDB refuses that ran in tests.

**Do:** compare the results with a real MongoDB; wrap expressions in `$first`, `$sum` or another accumulator.

### 75. The projection of `find` and `findAndModify` (#701)

In 6.x (6.0.0 to 6.3.18) the InMemoryDriver and PoppyDB answered every field for `{_id: 0, a: 1}`, only without `_id`. A test that reads a field it did not ask for passed there and failed on a MongoDB server. In 6.3.18 `findAndModify` ignored `fields` altogether.

On the InMemoryDriver and PoppyDB now, as on MongoDB:

- An inclusion answers only the fields asked for, and `_id` unless it is `0`. They come in the order of the document, computed fields follow in the order of the projection.
- Expressions (`{z: "$b"}`, `{z: {$add: [...]}}`, literals) are computed. `$slice` and `$elemMatch` work, also in `findAndModify`; `$elemMatch` without a match leaves the field out (it was an empty array). The positional `a.$` works.
- Dotted names and their nested form go through arrays.
- A tailable cursor projects the documents inserted later too (it delivered them whole).

Refused, also when there is no document or no collection:

- Inclusion mixed with exclusion (31254, 31253; only `_id` may go the other way), an expression in an exclusion (31252, 31310), colliding paths (31249, 31250), names with `$` or empty names (16410, 40352, 40353, 15998), an empty sub-document (51270), an unknown operator (31325).
- A wrong `$slice` (28667, 28724), `$elemMatch` on a nested field (31275) or without a document (31274), a wrong positional projection (31394, 31395, 31276, 31256, 31308, 31271, and for a matching document 51246 or 51247; 2 in `findAndModify` with `new: true`).
- `$meta` that is unknown (17308), no string (17307) or needs a score the query has none of (40218, sortKey without sort 2).

Not provided: the values of `$meta` (`textScore`, `recordId`, `sortKey` and the others). The field is left out. Variables of the command's `let` are not known in the projection (17276).

On every driver: `Query.hideFieldInProjection("_id")` leaves `_id` out now. Before, Morphium dropped the flag again.

**Affected:** tests that read fields a projection did not ask for; projections MongoDB refuses.

**Do:** ask for every field the code reads.

### 76. createIndexes refuses what MongoDB refuses (#702)

The InMemoryDriver and PoppyDB answered `ok` and kept the existing index, or built an index MongoDB would not. They answer as mongod does now:

- The same key under another name, or another `expireAfterSeconds` or `hidden`: 85. The same name on another key, or with another `unique`, `sparse`, `partialFilterExpression` or collation: 86.
- The same key with another `unique`, `sparse`, `partialFilterExpression` or collation under another name is a second index. A unique index beside a plain one is built and enforced now. `dropIndexes` by a key two indexes have answers 181.
- `_id` indexes with a descending key or the name `_id_` on another key: 2; options on the `_id` index and unknown options: 197; bad key values and a bad `expireAfterSeconds`: 67; `unique` or `sparse` that is no boolean or number: 14.
- The createIndexes command needs a name (9) and at least one index (2). `CreateIndexesCommand.addIndex(IndexDescription)` sends the description as it is, so set a name; `addIndex(key, options)`, `morphium.ensureIndex` and `@Index` generate one.
- All indexes of one command are built or none; naming one twice is refused (68).

Check tests that run against the InMemoryDriver only: they can contain index definitions MongoDB refuses. `ensureIndicesFor` logs error 85 and goes on, and throws error 86, as with MongoDB. Indexes of dump files and of a replication primary are built without these checks.

PoppyDB creates the indexes of messaging collections under the default names (`timestamp_1` instead of `msg_timestamp_1`). Data that has the old names keeps them, and `ensureIndicesFor` logs 85 for those keys; drop the `msg_*` index to end that.


## Tests with the InMemoryDriver

### 47. The InMemoryDriver stores what a wire driver reads back

Up to 6.x the InMemoryDriver kept the Java objects of a raw command, while a wire driver sends every command through the BSON encoder and MongoDB stores BSON (#336). A test
on the InMemoryDriver could pass on a shape that no server ever holds. In 7 the driver sends the values of a command through the encoder and the decoder before it runs it:
commands (`sendCommand`, so everything Morphium and the command objects do), the bulk context, the typed aggregation and the pipeline of `watch`.

**Not affected:** everything written through the normal Morphium API (`store()`, the type-safe query API, the update APIs). The mapper produced those values on every driver
before. Affected is what reaches the driver unmapped: a document in `InsertMongoCommand`, a `$set` or a filter built by hand, `Query#rawQuery(Map)`, a raw stage of an
aggregation.

What such a test reads back now, on the InMemoryDriver as on MongoDB:

| raw value | reads back as |
|---|---|
| enum constant | `String` (`name()`, item 16) |
| `Set`, an array | `List` |
| `Float` | `Double` |
| `Short`, `Byte`, `Character` | `Integer` |
| `Calendar`, `java.sql.Timestamp` | `Date` |
| `org.bson.types.ObjectId` (also the `_id` the driver generates for a raw insert) | `MorphiumId` |
| `org.bson.types.Decimal128` | `BigDecimal` |
| `Instant`, `LocalDateTime` | sub-document (a `Date` with `useBsonDateForJavaTime`) |
| `LocalDate`, `LocalTime` | `Long` (a `Date` with `useBsonDateForJavaTime`) |

A filter goes the same way, so a raw filter with an enum still finds the document that was written with the enum; a filter with the `String` finds it too now, as on MongoDB.

**Accepted before, refused now** (on the InMemoryDriver; a wire driver always refused them). Each fails with a `MorphiumDriverException` whose message starts with
`Error sending Request: ` and whose cause is the exception of the encoder, before the command runs:

- a map with a key that is not a `String` (`Map<Integer, ...>`), anywhere in a command;
- a `BigDecimal` that does not fit a Decimal128 (more than 34 digits). 6.x refused it or not depending on which `BigDecimal` the driver had checked first in that JVM;
- `MongoMaxKey` as a value (the encoder cannot write it), outside of the documents of an insert or update, where it was refused already;
- a value the encoder cannot write (a POJO, `new Object()`) in a part of a command that was never checked: the pipeline of an aggregate, `partialFilterExpression` and the
  other options of `createIndexes`, `hint`, `collation`, `let`, `min` and `max` of a find, the `scope` of a `mapReduce`, the data of a `GenericCommand`. An aggregate with such
  a value raises instead of answering `ok: 0`.

The bulk context applies `useBsonDateForJavaTime` now, as the wire bulk always did.

**Find it:** run the tests on the InMemoryDriver. A test that is affected fails on an assertion about a type (`instanceof`, `assertSame`, a cast: `ClassCastException` from
`ObjectId`, `Set`, `Float` or an enum) or on `Error sending Request`. Search the tests for `InsertMongoCommand`, `UpdateMongoCommand`, `rawQuery(`, `addOperator(` and
`getDriver()` next to enums, sets, floats, `ObjectId` and `Calendar`.
**What to do:** assert what MongoDB stores; the test then holds on both drivers. Code that calls the public methods of the driver directly (`driver.insert(...)`,
`driver.find(...)`) is not normalised and has to supply the encoded form itself: use the command objects.
**Buying time:** `cfg.driverSettings().setInMemoryStoresEncodedForm(false)` (property `inMemoryStoresEncodedForm`, with your prefix, e.g. `morphium.inMemoryStoresEncodedForm`) restores the behaviour of 6.x. The switch is
deprecated from the start, exists for the 7.x line and is removed in 8.0. Instances that share an InMemoryDriver must use the same value. Details:
[InMemory Driver](../inmemory-driver.md).

### 48. A hex String is not an ObjectId (InMemoryDriver, PoppyDB, #604)

Up to 6.x the InMemoryDriver and PoppyDB compared an id by its 24 hex digits: `{ref: "5f00..."}` found a stored `ObjectId`, `{ref: ObjectId("5f00...")}`
found a stored String, in the query operators, `$all`, `$elemMatch`, `$lookup` and the `_id` lookup. MongoDB never did, and in 7 the engine does not
either. `ObjectId` and `MorphiumId` are one type and stay equal. (In 6.x a delete by `ObjectId` could even remove the document whose `_id` is the String
of the same digits.)

Not affected: `findById(hex)` and `f(idField).eq(hex)` where the `@Id` is a `MorphiumId`, the mapper converts those. For an `ObjectId` id (item 14) and for a `@Reference` field pass the id object or the entity, not the hex String.
Also affected: `rawQuery` and raw driver commands,
fields of the type `Object`, and `List<MorphiumId>` fields that are queried with Strings. Such a query finds nothing now, as it always did against MongoDB.

**Do:** pass `new MorphiumId(hex)` (or the String, if a String is what is stored). Data written with both types has to be made uniform.

### 49. Operators and strictness of the InMemoryDriver and PoppyDB (#401)

Filters and expressions that were answered before can give another result or an error now, the same as on MongoDB:

- **A document as operand is no subset match any more.** `{f: {a: 1}}` finds a document equal to `{a: 1}` (or an array with such an element) only:
  not `{a: 1, b: 2}`, and `{a: 1, b: 2}` does not find `{b: 2, a: 1}`. `{f: {}}` finds the empty document, before it found everything (also in a
  delete). To ask for some fields, use dotted paths (`{"f.a": 1}`) or `$elemMatch`. Stored documents keep the order of their keys now.
  A `Map` field is stored in the order of a `HashMap`: a query with the whole map has to send that order, as on MongoDB.
- `$type` with an unknown type, `$bits*` with a negative or fractional mask and `$currentDate` with another specification are errors. A byte mask of
  `$bits*` is read little-endian (the first byte holds bits 0 to 7).
- A comparison with an array compares the whole array too; a dotted path looks into its arrays.
- `$size`, `$elemMatch`, `$all` and null conditions on arrays find what MongoDB finds, which is often less than before.
- `$toBool` of null is null, of a number other than 0 true.
- `$currentDate: {$type: "timestamp"}` stores a `MongoTimestamp`, the reply of a command has timestamps.
- `$add`/`$subtract` with a date give a date, not a number; converting a timestamp to a number is an error.
- A failed `aggregate` command raises instead of answering an empty list.
- A compound index with `expireAfterSeconds` is refused (error 67, `CannotCreateIndex`), and all TTL indexes of a collection count, not only one (#666).

Geo queries answer as on MongoDB as well: distances of the GeoJSON form and of `$geoNear` are metres (before kilometres), `$near` returns the nearest first
and raises error 291 without a `2d`/`2dsphere` index. Morphium creates no index with the default `WARN_ON_STARTUP`, so a test with `$near` has to create it
(`morphium.ensureIndicesFor(Entity.class)`). See [Geo queries](../inmemory-driver.md#geo-queries).

#### As strict as mongod

The InMemoryDriver rejects what mongod rejects: unknown operators, mixed operators and fields, `$inc` on a non-number, paths below a scalar, a conflicting pair of paths, a unique index on an array field is
unique **per element**, a filter with a value the wire encoder refuses is refused (item 35), an upsert whose insert collides with an existing document raises E11000 instead of replacing it, `$inc/$mul/$min/$max` follow the number rules of mongod. A unit test that passed on a wrong update fails earlier. Fix the update, not the test.

#### `$set` stores a document literally

`$set` and `$setOnInsert` store a document that is given as a value as it is, as mongod does: `{$set: {counter: {$add: 1}}}` stores the document `{$add: 1}`. 6.x evaluated it as an expression. Use the update operators
(`$inc`, `$mul`, `$min`, `$max`), or read the document and write the result.

#### Sort order

Values of different types, `null`, missing fields and arrays are sorted in the BSON order of mongod (MOR-085, MOR-151). A descending sort puts a missing value and `null` last.

#### Indexes

`dropIndexes` answers as mongod does (#699): the index on `_id` is never dropped (error 72, also with `"*"`, which keeps it), an index is found by its name or by its keys, a list of names is accepted, an unknown name or key is no error, and a wrong argument or a missing collection raise errors 14, 40414 and 26. The index on `_id` is called `_id_` now (it was `_id_1`); `_id_1` is still taken for the same index. `{a: 1}` and `{a: 1.0}` are the same keys.

**Do:** replace `_id_1` in code that compares index names, and drop an expectation of an error for an unknown index.

#### Indexes

`dropIndexes` answers as mongod does (#699): the index on `_id` is never dropped (error 72, also with `"*"`, which keeps it), an index is found by its name or by its keys, a list of names is accepted, an unknown name or key is no error, and a wrong argument or a missing collection raise errors 14, 40414 and 26. The index on `_id` is called `_id_` now (it was `_id_1`); `_id_1` is still taken for the same index. `{a: 1}` and `{a: 1.0}` are the same keys.

**Do:** replace `_id_1` in code that compares index names, and drop an expectation of an error for an unknown index.

#### Limits

- A stored document may be nested at most 180 levels (#585), an aggregation result at most 200.
- A dotted path (update and index keys, filters, sort, projection, pipelines) may have at most 255 dots.
- PoppyDB also refuses a request that is nested deeper than 200.

### 50. Database and collection names follow mongod's namespace rules (#551)

The InMemoryDriver and PoppyDB now validate database and collection names like mongod (measured on 9.0.4). Level 1 applies to every command: database not empty, without `/`, `\`, space, `"`, `.` or NUL, at most 63 UTF-8 bytes; collection not empty, without NUL, not starting with `.`. Level 2 applies to writes and creates (`insert`, `update`, `delete`, `findAndModify`, `create`, `createIndexes`, `bulkWrite` `nsInfo`, `$out`/`$merge` targets): `$` in the database or collection, a fully qualified namespace over 255 UTF-8 bytes, and unknown or protected `system.*` collections are refused. `find` and `distinct` also refuse `$`; `count`/`aggregate`/`drop`/`collStats`/`mapReduce` accept it. `renameCollection`, `$out`, `$merge`, `$lookup`/`$graphLookup`/`$unionWith`, `mapReduce.out`, `explain` and `getMore` have their own rules; wrong-typed stage values carry mongod's type/parse codes (`$out: 5` 16990, `$merge: {}` 40414, `$merge.into: 5` 51178, missing `$merge.into.coll` 5786801, `$lookup.from: 5` 9, `$unionWith.coll: 5` 14, `getMore.collection: 5` 14), the string form `{$merge: "coll"}` is accepted and executed, and deep nesting (code 15) and `explain` of an `explain` (code 20) are refused without overflow. Refusals carry mongod's codes (73, 20, 2, 9, 14, 15, 72, 40414, 17385, 31319, 5786800).

**What breaks.** Entities mapped with `useFQN` whose class is nested keep `$` in the collection name (the default class name is `Outer$Inner`); writes to such a collection are refused as on mongod. Messaging topics with `$` and any name over 255 bytes are refused too. Morphium does not change how it builds these names. User and role commands with an invalid `$db` now answer 73 instead of 2.

**Existing data stays reachable.** A command that names an invalid database or collection is accepted when the violation is a level-1 name (or `$` on `find`/`distinct`), the command is a read/list/index/drop/rename-source operation (`find`, `count`, `distinct`, `aggregate` without `$out`/`$merge`, `listCollections`, `listIndexes`, `getMore`, `killCursors`, `dbHash`, `validate`, `collStats`, `dbStats`, `explain` of these, `drop`, `dropDatabase`, `dropIndexes`, `renameCollection` with only the source invalid), the value is a String and every invalid name it mentions already exists. Wrong types, missing fields, `system.*` protections and write targets are never excused; `renameCollection` accepts an existing source with any invalid name (also `$` and over 255 bytes), but refuses a `system.*` source with 20 even when it exists. `drop` of a missing collection creates nothing, and reads never create a missing database or collection (`count`, estimated count, `distinct`, aggregation, `explain`, `listIndexes`, `collStats`, `dbStats`, `dbHash`, `listCollections`, `mapReduce` source, `validate`), while transaction reads see the snapshot and transactional writes still create. PoppyDB keeps its internal driver unchecked so replication and restore can take over old data, and logs one WARN per restored/replicated invalid database or collection using the same rules (normal `system.*` collections do not warn). A database with a dot cannot be addressed by `renameCollection`; read the data, copy it to a valid name and drop the old one.

**Do:** rename nested entity collections or give them an explicit valid `@Entity(collectionName=...)` before re-storing; fix messaging topic names containing `$`; on PoppyDB, check the startup warnings for restored databases or collections with invalid names and migrate their data.

### 51. Server-side JavaScript: sandbox, time limit, mongod semantics and mapReduce result types

The InMemoryDriver and PoppyDB now run `$where`, mapReduce and the Java-built `$function` in
one sandbox (`JsSandbox`) with one lazy GraalJS engine and one context per command. There is no
host access, IO, thread, process, environment or other-language access; `load`, `print`,
`console`, `sleep`, `tojson` and `hex_md5` are absent. `print`/`sleep`/`tojson`/`hex_md5`
exist on mongod but are deliberately not added; `NumberLong` is likewise not shimmed.
`ObjectId()` is provided by one shim shared by `$where`, mapReduce and `Expr.function`:
`ObjectId()` creates a new id, `ObjectId(hex)` accepts exactly 24 hex characters
(case-insensitive, normalized to lowercase) and rejects other input as a script error (code
139, `invalid object id`); the object has `.str`, `valueOf()`, `toString()`, `equals(other)`
and `instanceof ObjectId`, and converts back to a `MorphiumId`. Documents, keys, values and
arguments cross as copied JavaScript data, never as source text.

**Behaviour changes in `$where`:** top-level document fields are no longer JavaScript globals
(`a == 5` now fails with code 139 like on mongod; write `this.a == 5`), truthiness follows
JavaScript (`1`, `"x"`, `{}`, `[]` match; `0`, `""`, `null`, `undefined`, `NaN` do not), and a
throwing script, unknown name or syntax error fails the command with code 139 instead of
matching false. Function-body forms such as `var x=1; return false`, `  ;return false` and
`if (this.a) { return false }` are compiled as bodies like on mongod (a function source whose
expression compilation fails with a return SyntaxError falls back to the body); rejected
syntax stays code 139. `$where` is refused with code 2 unless it is at the top level of a
filter or inside `$and`/`$or`/`$nor`: under a field, in `$elemMatch`/`$not`, aggregation
`$match`/`$lookup`, change-stream pipelines, validators, partial index filters, `$pull`,
`arrayFilters` and `$elemMatch` projections it fails. `$where` nested under `$in`/`$nin` is
refused with code 2 `cannot nest $ under $in` like mongod. `{a: {b: {$where: 1}}}` and
`{a: {$eq: {$where: 1}}}` are literal field comparisons (no error, as on mongod). A failing
`$where` in delete/update is reported in `writeErrors` with code 139; an unordered write
continues with the next statement.

**PoppyDB has it off by default:** a PoppyDB server answers `$where` with code 6108304 and
mapReduce/`$function` with code 31264 until you start it with `--server-side-javascript true`
(config key `server-side-javascript = true`, `PoppyDB.setServerSideJavascriptEnabled(true)`), on
every node of a replica set. The embedded InMemoryDriver keeps it on.

**Time limit and off switch:** each command has its own `javascript-timeout-ms` (default 60000,
0 = no limit) and is bounded by its `maxTimeMS`; exceeding the script limit is code 11601,
`maxTimeMS` code 50. `maxTimeMS` outside mongod's int32 range (`< 0` or `> 2147483647`) is
rejected with code 2 instead of wrapping. Host-side loops over client input (source scanners
every 1024 characters, conversion and mapReduce loops per element) check the deadline. A
built-in that does not call back into JavaScript cannot be interrupted while it runs and may
run arbitrarily long (`Array.prototype.indexOf.call({length: 1e15}, 1)`, a huge `BigInt`
`toString`; measured 2075 ms); disable server-side JavaScript if you need a hard bound.
The off switch of the embedded driver is
`setServerSideJavascriptEnabled(false)`, with the same codes as on PoppyDB. Missing GraalJS on the class
path now fails with a coded error instead of false/null.

**Limits:** one converted value in either direction (a document, an emitted key or value, a
function result) is limited to 16 MB + 16 KB (16,793,600 bytes): strings count character
length, numbers 8, booleans 1, dates 8, ids 12, keys their length, and `byte[]`/binary its byte
length. Arrays have no element limit of their own; an array whose `length` alone exceeds the
remaining budget is refused before walking. Values may be nested 100 deep. Script calls may be nested 300 deep; a deeper recursion fails with code 139 ("script calls are nested deeper than 300"), and the engine's own helper calls count as well. mongod allows deeper recursion. The count lowers the risk that an endless recursion reaches the end of the Java stack, where an overflow inside the engine could block every later script of the process. It does not bound the stack: a recursion through generators (`yield*`) is not counted per level, a recursion through built-ins (`forEach`, `sort`, `JSON.stringify` with `toJSON`) uses more stack per call, and on threads with less than about 1 MB of stack the stack ends before the count.
mapReduce has no limit on the number of emits; each emitted key/value is a single-conversion
value (plus 64 bytes per emit) and the total collected bytes per run default to 256 MB,
configurable with
`InMemoryDriver.setServerSideJavascriptMaxEmitBytes(long)` or PoppyDB
`--javascript-max-emit-bytes` (0 = unlimited). Exceeding any limit is code 139 and names the
limit, measured size, the option where configurable and the document `_id` when known. The
sandbox captures the intrinsics it uses once at context creation and uses null-prototype
descriptors, so overriding `Array.prototype.push`, `WeakMap.prototype.get`,
`Object.prototype.get`, `globalThis.eval` or `ObjectId` cannot break engine conversion/emit
code; later documents of the same command see the client's own built-in mutations, another
command does not.

**MapReduce result types changed** (verified with a comparison probe against the previous
commit): the old implementation round-tripped values through `JSON.stringify` and a JSON
parser. Numeric emitted keys were always `Double`; they now keep `Integer`, `Long` or `Double`
by range. Embedded documents and arrays were `JSONObject`/`JSONArray`; they are now
`Map`/`List`. Dates, ObjectId and MorphiumId were strings (or a document whose value could not
be stringified produced no row because map errors were swallowed); they now stay `Date`,
`ObjectId`/`MorphiumId` and a map error aborts the command with its code. `$function` and
mapReduce no longer concatenate values into source text and no longer return null/false when
GraalJS is missing. The `$function` map form and `$accumulator` remain unsupported in the
in-memory engine.

**Do:** rewrite `$where` field references to `this.field`, catch `MorphiumDriverException`
for script errors, read mapReduce results as BSON-compatible Java values, and switch
server-side JavaScript on for the PoppyDB servers whose clients need it (`--server-side-javascript true`).

### 58. A unique index on existing duplicates is refused (#616)

**Affected:** InMemoryDriver and PoppyDB. A unique index over documents with duplicate keys was accepted, and the collection raised `E11000` on every access after that.
`createIndexes` now fails with 11000, as on mongod, and creates none of the indexes of that command.

**Do:** remove the duplicates, then create the index. An index of this kind in an existing dump is not restored.

### 63. Capped collections report their evictions and `create` checks what is there (#659)

**Affected:** InMemoryDriver and PoppyDB. A capped collection evicted its oldest documents silently. A change stream now gets a `delete` event for each of them, after the
inserts that pushed them out, as on mongod. `create` of a collection that is there with other options, or of a plain one as capped, fails with 48, `capped` without `size`
with 72. The newest document of a capped collection stays even if it is larger than the cap, and a unique key of a document is free only after it has been evicted.

**Do:** let watchers of a capped collection handle `delete` events. In a replica set the capped collections that existed before the upgrade get their options on the
secondaries with the next index sync, no action is needed.

### 69. Collection validators are enforced (#630)

**Affected:** InMemoryDriver and PoppyDB. `create` accepted a `validator` and ignored it. Writes that do not satisfy it now fail with code 121, as on mongod. This
also applies to an entity with `@Entity(schemaDef = ...)` and a `validationLevel` other than `off` (the default). `create` of a collection that exists with another
rule, or of a plain collection with documents and a validator, fails with 48. A validator with an operator or `$jsonSchema` keyword the engine cannot enforce is
refused (`dependencies` among them), and `$jsonSchema` with `additionalProperties: false` rejects a document whose `_id` is not listed in `properties`, also in `find`.

**Do:** run your tests and fix the documents or the schema. With PoppyDB, upgrade all members of a replica set before you create validators. A user who writes with
`bypassDocumentValidation` needs `dbAdmin` in addition to `readWrite`.
`create` also refuses options it used to ignore (`viewOn`, `pipeline`, `clusteredIndex`, `encryptedFields`, `expireAfterSeconds` without time series, unknown ones):
remove them from raw commands.

### 81. Explicit collations match as on MongoDB (InMemoryDriver, PoppyDB, #709)

A collation that a command names was approximated with `java.text.Collator`. With ICU4J on the class path it is the collator of mongod now, so filters, sorts, updates, deletes, `findAndModify`, `distinct` and `count` under a collation can hit other documents than before: `ss` and the sharp s are equal at strength 1 only, upper and lower case are equal at strength 2 in every script, `ab` and `a-b` differ, `numericOrdering`, `alternate`, `maxVariable`, `caseLevel`, `caseFirst`, `backwards` and the defaults of a locale (`da` sorts upper case first, `th` ignores punctuation, `fr_CA` is backwards) take effect.

PoppyDB brings ICU4J. An application that uses the InMemoryDriver with collations adds it itself; without it nothing changes in the comparison and one warning is logged:

```xml
<dependency>
  <groupId>com.ibm.icu</groupId>
  <artifactId>icu4j</artifactId>
  <version>57.1</version>
</dependency>
```

A newer ICU4J from your own dependency management is used, and then some results differ from MongoDB.

With and without ICU4J:

- The collation of a command applies where it was ignored before. `$group` and `$sortByCount` make one group of `a` and `A` (the `_id` is the first value seen); `$bucket`, `$lookup`, `$graphLookup` and the accumulators `$addToSet`, `$setUnion`, `$min` and `$max` compare under it.
- `$pull`, `$pullAll`, `$addToSet`, `$min`, `$max`, `$push` with `$sort`, `arrayFilters` and the positional `$` compare under it, in `update`, `findAndModify` and `bulkWrite`: `$pull: {a: "a"}` removes `A` too, and an update that found its document by the collation only no longer fails with "The positional operator did not find the match needed from the query". Whether a document was modified is still decided binary.
- `$merge` matches under it and needs a unique index with the same collation on the `on` fields; with `on: "_id"` and a collation other than `simple` it is refused with 51183 when the target exists.
- `caseFirst` `upper` or `lower` with strength 1 or 2 and without `caseLevel` is refused with code 2 (before: only `upper` with strength 1), and so is `backwards` with strength 1. With ICU4J the defaults of the locale count too: `{locale: "da", strength: 2}` needs `caseFirst: "off"`, and `{locale: "fr_CA", strength: 1}` needs `backwards: false`. With the locale `simple` neither is refused.
- `distinct` under a collation reports 1 and 1.0 as one value.
- `QueryHelper.getCollator` returns `de.caluga.morphium.driver.inmem.StringCollator` instead of `java.text.Collator` (use `equal(a, b)` for `equals(a, b)`), and `BsonOrder.compare`, `evaluateExprWithCollation` and `collationKey` take one.

## PoppyDB operators

### 52. PoppyDB enforces user roles with `--auth`

With `--auth`, users need roles from 7.0 on: PoppyDB evaluates the stored roles
(`read`, `readWrite`, `dbAdmin`, `userAdmin`, `dbOwner`, the `*AnyDatabase` roles,
`clusterMonitor`, `clusterAdmin`, `root`) on every command and answers 13 `Unauthorized`
when the role is missing. Users with `roles: []` have **no rights**, exactly as on mongod.
The configured `--rootUser` on `admin` is the cluster identity and always allowed, whatever
the stored document says. `--authorization false` restores the 6.x behaviour (any logged-in
user may run any command), logs a warning at every start and is deprecated; it goes away in 7.1.

Before upgrading:

1. List the users: `db.getSiblingDB("admin").runCommand({usersInfo: 1, forAllDBs: true})`.
2. Give every application user `readWrite` on its database with `updateUser`, or set the roles in
   the users file **and raise its `version`**: without a higher version the file is not applied
   again.
3. Upgrade. If something is missing: `--authorization false`, repair the roles, switch it on
   again.

This works on 6.x beforehand, because 6.x already stores roles. A startup warning names users
without an effective role and points to this page; `getLog: "startupWarnings"` has the same list.
The same matrix of commands and roles is documented in [PoppyDB, Authorization](../poppydb.md#authorization).

7.0 also supports custom roles (`createRole`, `updateRole`, `dropRole`, `rolesInfo`,
`grantRolesToUser`, `revokeRolesFromUser`) stored in `admin.system.roles`. Members on 6.x do **not**
replicate `admin.system.roles`: create custom roles only after the whole replica set runs 7.0.
`admin.system.roles` survives failovers, initial sync and dump/restore like the users.

#### Also for PoppyDB operators

- `system.*` collections, `admin.system.users` among them, need `root` to read, and only the `--rootUser` may write them. `getCmdLineOpts` is no longer answered before login and needs `clusterMonitor`.
- `netty-all` is gone: PoppyDB declares `netty-common`, `netty-buffer`, `netty-transport` and `netty-handler` only. An application that embeds PoppyDB and used other Netty classes through it declares them itself.
- The event cap of a replication watch cursor follows `replay-buffer-events`, no longer `cursor-queue-events`. If you raised `cursor-queue-events` to protect replication, or lowered `replay-buffer-events` below 10000, set `replay-buffer-events`.
- Read also: stored data and `rs-seed` (item 10), lost replies and flow control (item 36), transactions (item 37), compression (item 46), database and collection names (item 50), server-side JavaScript (item 51).

## Messaging

### 57. Waiting for answers ends with `terminate()` or an interrupt (#624)

Up to 6.x a caller of `sendAndAwaitFirstAnswer` or `sendAndAwaitAnswers` kept waiting until its timeout when messaging was terminated, and an interrupt was swallowed or ignored.

| Situation | 7.0 |
|---|---|
| `terminate()` while waiting, answers have arrived | they are returned, also if fewer than `numberOfAnswers` |
| `terminate()` while waiting, no answer yet | `SystemShutdownException`, whatever `throwExceptionOnTimeout` says |
| `sendAndAwaitAnswers` on a terminated or not started instance | `SystemShutdownException` (was: an empty list) |
| the waiting thread is interrupted | the wait ends, the interrupt flag stays set, returned is what has arrived (empty list or `null`), no `MessageTimeoutException` |
| `morphium.close()` | started messaging instances end, waiting callers are woken |

No listener or answer callback is started after `terminate()`; one that is running may finish.

**Do:** catch `SystemShutdownException` where you wait for answers during a shutdown, and check `Thread.currentThread().isInterrupted()` where an empty result must be told apart from a timeout.

## What does not change

- Deprecated in 7.0, without effect as before: the heartbeat frequency of `clusterSettings()` and `connectionSettings()` and `replicaSetMonitoringTimeout` (#594). The heartbeat is set with `driverSettings().setHeartbeatFrequency`.
- The storage format, apart from items 10, 12, 13, 14, 15, 16, 17, 22, 23, 28 and 56: enums by **name** (ordinal only as opt-in: `@Enumerated(ORDINAL)` or `enum-type`), `_id`, `class_name`, the names of the stored fields.
- `store()`, queries, the cache, messaging and the drivers behave as in 6.3 apart from the points above. A query that matches nothing still answers `null`, an empty list or 0 (item 35).

## New in 7 (opt in)

`Query.modify()` (atomic update builder), `LeaseManager` and the [conditional writes](conditional-writes.md) pattern, `@AtomicUpdate` and `updateBy...` in Jakarta Data repositories, `@Query` with `UPDATE` and `DELETE`,
`@Embedded` records and `SingleValueMapper`, `@Entity` records with a preset id (item 78), `KeyRename` ([migrating key names](embedded-key-migration.md)), named Quarkus instances, `MorphiumMessaging` as a CDI bean, the optional showcase module (its page "Atomic Updates" runs the update builder, a lease, `updateBy...` and a rejected write). Read
[update pitfalls](update-pitfalls.md) before you touch update code.

## Checklist

**Build breaks**

- [ ] (1) Quarkus: migrate the application to Quarkus 4.0 first.
- [ ] (77) Spring Boot starter: move the application to Spring Boot 4 first and remove `spring-boot-starter-aop`; `@MorphiumTransactional` always works now.
- [ ] (2) If you relied on the logging backend that came with Morphium, add an SLF4J 2 provider (e.g. `logback-classic`); a Spring Boot application without another Boot starter needs one, too.
- [ ] (3) Search for `$where`, `where(`, `Expr.function`, `mapReduce` and `getEngineBy` and add the GraalJS dependencies where the InMemoryDriver or your own code runs JavaScript.
- [ ] (4) Search for `org.json.simple` in your code and replace the `ParseException` catch blocks.
- [ ] (5) Search for `de.caluga.morphium.messaging.jms` and for `javax.jms`: the adapter and the API dependency are gone.
- [ ] (6) Compile: every removed `MorphiumConfig` setter or getter is a compile error, the appendix names the replacement. Search for `createFromJson(` that is fed by `toString()` and use `toJson()`.
- [ ] (7) Search for `createTrustAllSslContext(`: replace it with a truststore, or move a trust-all context into your test sources.
- [ ] (8) Search for the removed opcode classes if you have code on the wire-protocol level.
- [ ] (9) Search for `getCause()` behind a `catch (RuntimeException` around Morphium calls and catch `MorphiumDriverException` directly; let the compiler show the `catch (CacheSyncVetoException` blocks that are unreachable now.

**Stored data: check before the first start**

- [ ] (10) Look for `_b64data` in the stored documents and for field types without annotation, and migrate them; compare `rs-seed` on all PoppyDB nodes.
- [ ] (11) Run the queries of item 11 for numeric fields, and look for numbers that another writer stored in `BigInteger` fields.
- [ ] (12) Search for `@Version(fieldName` and rename the field in the documents of 6.x.
- [ ] (13) Store documents with `short` fields of 6.x again where a filter or a sort has to see them; search for `(Short)` casts on untyped maps.
- [ ] (14) Search for fields of the type `ObjectId` in entities with data of 6.x.
- [ ] (15) Decide on `useBsonDecimal128` for `BigDecimal` fields, and store old documents again where a filter or a sort has to see them.
- [ ] (16) Search for enums that override `toString()` and are put into maps or driver commands without the mapper.
- [ ] (17) Search for casts to `Long` or `Number` on values of raw documents, `Object` fields and maps that hold a BSON timestamp.
- [ ] (56) Search for `(byte[])` casts and `instanceof byte[]` on values of raw documents, `Object` fields and maps.

**Writes**

- [ ] (18) Search for `dec(` with a map and remove negated amounts.
- [ ] (19) Search for `catch (VersionMismatchException` and for writes whose failure was ignored.
- [ ] (20) Search for `findOneAndUpdate(` with a map without `$` keys.
- [ ] (21) Search for entities pushed or set into `@Reference` fields and plaintext written to `@Encrypted` fields.
- [ ] (22) Delete `Date.from(...)` and hand-translated keys in update calls; with `useBsonDateForJavaTime` off set the field again in the documents that the workaround wrote; check typed containers for elements that cannot be read by their declared type.
- [ ] (23) Search for `@LastChange` fields: unsupported types, `String` values that are parsed, classes without the class annotation.
- [ ] (24) Search for `overrideDB(`: reads, deletes and updates of such a query go to that database now.
- [ ] (25) Search for `limit(` on queries that are updated or deleted, also `push`, `pull` and `inc` with a map, which ignored it.
- [ ] (26) Search for queries with `limit()` that write to `@WriteBuffer` classes, for queries changed after a buffered write, and for code that waits for the buffer count; handle failed buffered writes.
- [ ] (27) Search for `updateUsingFields(` with a callback, and check documents whose references were written with it: they can hold their own `_id` (#606).
- [ ] (28) Look for plain text in `@Encrypted` fields.
- [ ] (29) Search for `storeList(`, `saveList(` and `store(` with a list and a collection name and no callback: they throw now.
- [ ] (30) Search for `store(list, collection, callback)` with mixed classes.
- [ ] (31) Search for `postStore(`, `preUpdate(`, `postUpdate(` in your `MorphiumStorageListener` implementations and for `@PostStore`.
- [ ] (32) Search for `findOneAndDelete` on `@Cache` classes.
- [ ] (33) For every entity with `@WriteBuffer` (and every `storeBuffered()` call): look for the old forms in its collection and store those documents again. Search for classes with `@WriteBuffer` and `@Version`: set the version of their documents of 6.x to 1 (`{version: {$in: [0, null]}}`).
- [ ] (34) Search for `WAIT_FOR_ALL_SLAVES`: batch single writes, or choose another level.
- [ ] (78) Search for `record` classes with `@Entity`: set the id before every write, remove `@Version`/`@LastChange`, replace entity based updates, and look for documents a buffered store wrote with an id the application does not know.

**Reads, errors, connection, configuration**

- [ ] (35) Search for `countAll()`, `getCount(` and repository `count`/`exists` calls whose 0 starts something, and catch the `MorphiumDriverException` there.
- [ ] (36) Find writes that are retried after an error and handle `MorphiumWriteStateUnknownException`; check `maxWaitTime` against slow writes and `replication-flow-control-max-wait`; check the values of the retry settings.
- [ ] (37) Check the code around `startTransaction()`: rerun on `TransientTransactionError`, handle `UnknownTransactionCommitResult`, no `drop` inside a transaction.
- [ ] (38) Search for `Pattern.LITERAL`, `Pattern.CANON_EQ`, `Pattern.UNICODE_CHARACTER_CLASS` and for regex options that are not lower case.
- [ ] (39) Check `@Query` strings with `OR`, any `@Is`/`Restriction`, methods with a static order and a `Sort`, and derived queries that take id Strings.
- [ ] (40) Search for `f(` with a dotted name through a `List`, `Map` or `Object` field, and for `nearSphere(` with a maximum distance and `polygon(`.
- [ ] (41) Check `@Cache` classes with their own `NameProvider` and an own `MorphiumCache`.
- [ ] (42) Search for `toQueryObject()` of a `Collation` and compare against the wire values.
- [ ] (43) Check the replica set for priority 0 members that must not serve reads, and hide them.
- [ ] (44) Search your settings and connection strings for `authMechanism`: a value Morphium does not implement stops the start now.
- [ ] (45) Check the configuration for `credentials*`, `*ProviderClass`/`*_provider_class` and `messagingClass` (it takes effect now), and for comparisons of configurations with `equals`.
- [ ] (46) If you use `--compressor` on PoppyDB, set the same compression type on the clients that should get compressed replies; with zstd add `com.github.luben:zstd-jni`.
- [ ] (53) With `CREATE_ON_STARTUP`, check the log of the first start for index errors and check for duplicates under unique indexes.
- [ ] (54) Search for `watchAsync` and `watchDbAsync`: check the connection pool size, the driver, the pipeline and the flag.
- [ ] (55) Search for `getBorrowedConnections()`: the keys are connections now, not ports.
- [ ] (59) `atlasUrl`: check that the server speaks TLS where the URL asks for it, and that the credentials of the URL are valid.
- [ ] (60) Search for `.tail(`: end it with a veto or by closing Morphium, catch the exceptions and restart it after a failover.
- [ ] (61) Search for `.merge(` on aggregators: handle `MorphiumWriteStateUnknownException` and check the target before you run the pipeline again.
- [ ] (62) Search the configuration for `localThreshold`: the value takes effect now.
- [ ] (64) Check the callbacks of async reads and tasks given to `queueTask` for shared state without synchronization.
- [ ] (65) Search for `setHintString(`/`setHintMap(` on queries that call `distinct`: the hint has to name an existing index.
- [ ] (66) Search for `.out(` and `.merge(` on aggregators whose target class has `@WriteSafety`.
- [ ] (68) Check the names in derived repository methods, `@OrderBy` and `Sort`, and integer and `Float` literals in `@Query`.
- [ ] (80) Check `@Find`, `@Delete` and `@Query` statements on paths, `UPDATE` through lists, literals in `@Query` and `@Assign`, and derived null conditions on `@Aliases` fields.
- [ ] (71) Search for `dropCollection(` with a `null` callback; with PoppyDB check the heap against `replay-buffer-budget`, and code that reads `codeName`.

**Tests with the InMemoryDriver**

- [ ] (47) Run the tests on the InMemoryDriver and correct the ones that assert the Java type of a raw value or relied on an unencodable value.
- [ ] (48) Search for queries that pass the hex String of an id where an `ObjectId`/`MorphiumId` is stored, or the reverse.
- [ ] (49) Run the tests on the InMemoryDriver **and** on a real MongoDB; check the ones that use the operators of item 49, and updates the InMemoryDriver now rejects.
- [ ] (50) Check entity collection names with `$` (nested `useFQN`), messaging topics with `$`, names over 255 bytes and user/role commands with an invalid `$db`; on PoppyDB check the startup WARNs for invalid namespaces.
- [ ] (51) Search `$where` scripts for bare field names (use `this.field`), look for code that expects mapReduce JSON objects/strings or treats script errors as false, and start PoppyDB with `--server-side-javascript true` if its clients need scripts.
- [ ] (72) Check `ne`/`nin` conditions on members of lists and values of maps, conditions with `@Embedded` values, `BigInteger` ranges and code that inspects the exceptions of a failed read.
- [ ] (79) Search for ranges (`lt`, `lte`, `gt`, `gte`, `Between`) on list members and map values: check counts, deletes and updates, index `path` and `path.value`, and look for positional `$` updates with them.
- [ ] (69) Search for `schemaDef` and for `validator`: invalid writes are now refused by the InMemoryDriver and PoppyDB.
- [ ] (74) Check pipelines that read paths through arrays or unwind them, `$group`/`$bucket` fields without an accumulator, dotted names in `$project`/`$addFields`, `$expr` comparisons with `null`, and `$merge` `on` fields without a unique index.
- [ ] (75) Check `find` and `findAndModify` projections: code that reads fields it did not ask for, and projections MongoDB refuses.
- [ ] (76) Run the tests that create indexes; on PoppyDB drop the `msg_*` indexes of old messaging collections if error 85 in the log bothers you.
- [ ] (81) Search for `setCollation(` and `collation` in tests and code that run on the InMemoryDriver or PoppyDB: add icu4j, check the results (also of `$group`, `$lookup`, `$merge` and the update operators), and `caseFirst`/`backwards` with strength 1 or 2.
- [ ] (58) Check for errors when indexes are created on the InMemoryDriver or PoppyDB, and for duplicates under unique indexes.
- [ ] (63) Search for watchers on capped collections and for repeated `create` with other options.
- [ ] (67, 70) Search for casts to `Double` on aggregation results and for expressions that relied on null being skipped.
- [ ] (73) Search for `hint`, collation locales, `$pull` with `$elemMatch`, `$text` without a text index and regular expressions on values that are no strings.

**PoppyDB operators**

- [ ] Upgrade the servers as described in [Upgrading PoppyDB from 6.3 to 7.0](poppydb-upgrade-v6-to-v7.md): secondaries first, step the primary down before you stop it.
- [ ] (52) PoppyDB with `--auth`: list the users and assign the roles they need; check `replay-buffer-events` and the Netty dependencies of an embedded PoppyDB.

**Messaging**

- [ ] (57) Search for `sendAndAwaitFirstAnswer` and `sendAndAwaitAnswers`: handle `SystemShutdownException` during a shutdown, and interrupts.

## Appendix: removed `MorphiumConfig` methods

For [item 6](#6-the-deprecated-top-level-setters-and-getters-of-morphiumconfig-are-removed).

| Removed from `MorphiumConfig` | Use instead |
|---|---|
| **`connectionSettings()`** | |
| `getRetriesOnNetworkError()` | `connectionSettings().getRetriesOnNetworkError()` |
| `setRetriesOnNetworkError(int)` | `connectionSettings().setRetriesOnNetworkError(int)` |
| `getSleepBetweenNetworkErrorRetries()` | `connectionSettings().getSleepBetweenNetworkErrorRetries()` |
| `setSleepBetweenNetworkErrorRetries(int)` | `connectionSettings().setSleepBetweenNetworkErrorRetries(int)` |
| `getConnectionTimeout()` | `connectionSettings().getConnectionTimeout()` |
| `setConnectionTimeout(int)` | `connectionSettings().setConnectionTimeout(int)` |
| `getMaxWaitTime()` | `connectionSettings().getMaxWaitTime()` |
| `setMaxWaitTime(int)` | `connectionSettings().setMaxWaitTime(int)` |
| `getMaxConnections()` | `connectionSettings().getMaxConnections()` |
| `setMaxConnections(int)` | `connectionSettings().setMaxConnections(int)` |
| `getDatabase()` | `connectionSettings().getDatabase()` |
| `setDatabase(String)` | `connectionSettings().setDatabase(String)` |
| `setMinConnections(int)` | `connectionSettings().setMinConnections(int)` |
| `getMinConnections()` | `connectionSettings().getMinConnections()` |
| **`clusterSettings()`** | |
| `isReplicaset()` | `clusterSettings().isReplicaset()` |
| `setReplicasetMonitoring(boolean)` | `clusterSettings().setReplicaset(boolean)` |
| `setHostSeed(List)` | `clusterSettings().setHostSeed(List)` |
| `setHostSeed(List, List)` | `clusterSettings().setHostSeed(List, List)` |
| `getHostSeed()` | `clusterSettings().getHostSeed()` |
| `setHostSeed(String...)` | `clusterSettings().setHostSeed(String...)` |
| `setHostSeed(String)` | `clusterSettings().setHostSeed(String)` |
| `setHostSeed(String, String)` | `clusterSettings().setHostSeed(String, String)` |
| `addHostToSeed(String, int)` | `clusterSettings().addHostToSeed(String, int)` |
| `addHostToSeed(String)` | `clusterSettings().addHostToSeed(String)` |
| `getRequiredReplicaSetName()` | `clusterSettings().getRequiredReplicaSetName()` |
| `setRequiredReplicaSetName(String)` | `clusterSettings().setRequiredReplicaSetName(String)` |
| **`driverSettings()`** | |
| `getCompressionType()` | `driverSettings().getCompressionType()` |
| `setCompressionType(CompressionType)` | `driverSettings().setCompressionType(CompressionType)` |
| `getDriverName()` | `driverSettings().getDriverName()` |
| `setDriverName(String)` | `driverSettings().setDriverName(String)` |
| `getServerSelectionTimeout()` | `driverSettings().getServerSelectionTimeout()` |
| `setServerSelectionTimeout(int)` | `driverSettings().setServerSelectionTimeout(int)` |
| `getDefaultReadPreference()` | `driverSettings().getDefaultReadPreference()` |
| `setDefaultReadPreference(ReadPreference)` | `driverSettings().setDefaultReadPreference(ReadPreference)` |
| `getDefaultReadPreferenceType()` | `driverSettings().getDefaultReadPreferenceType()` |
| `getHeartbeatFrequency()` | `driverSettings().getHeartbeatFrequency()` |
| `setHeartbeatFrequency(int)` | `driverSettings().setHeartbeatFrequency(int)` |
| `getLocalThreshold()` | `driverSettings().getLocalThreshold()` |
| `setLocalThreshold(int)` | `driverSettings().setLocalThreshold(int)` |
| `getMaxConnectionIdleTime()` | `driverSettings().getMaxConnectionIdleTime()` |
| `setMaxConnectionIdleTime(int)` | `driverSettings().setMaxConnectionIdleTime(int)` |
| `getMaxConnectionLifeTime()` | `driverSettings().getMaxConnectionLifeTime()` |
| `setMaxConnectionLifeTime(int)` | `driverSettings().setMaxConnectionLifeTime(int)` |
| `getReadTimeout()` | `driverSettings().getReadTimeout()` |
| `setReadTimeout(int)` | `driverSettings().setReadTimeout(int)` |
| `isRetryReads()` | `driverSettings().isRetryReads()` |
| `setRetryReads(boolean)` | `driverSettings().setRetryReads(boolean)` |
| `isRetryWrites()` | `driverSettings().isRetryWrites()` |
| `setRetryWrites(boolean)` | `driverSettings().setRetryWrites(boolean)` |
| `getUuidRepresentation()` | `driverSettings().getUuidRepresentation()` (deprecated, see item 6) |
| `getIdleSleepTime()` | `driverSettings().getIdleSleepTime()` |
| `setIdleSleepTime(int)` | `driverSettings().setIdleSleepTime(int)` |
| **`authSettings()`** | |
| `getMongoAuthDb()` | `authSettings().getMongoAuthDb()` |
| `setMongoAuthDb(String)` | `authSettings().setMongoAuthDb(String)` |
| `getMongoLogin()` | `authSettings().getMongoLogin()` |
| `setMongoLogin(String)` | `authSettings().setMongoLogin(String)` |
| `getMongoPassword()` | `authSettings().getMongoPassword()` |
| `setMongoPassword(String)` | `authSettings().setMongoPassword(String)` |
| **`cacheSettings()`** | |
| `getCache()` | `cacheSettings().getCache()` |
| `setCache(MorphiumCache)` | `cacheSettings().setCache(MorphiumCache)` |
| `getWriteCacheTimeout()` | `cacheSettings().getWriteCacheTimeout()` |
| `setWriteCacheTimeout(int)` | `cacheSettings().setWriteCacheTimeout(int)` |
| `getHousekeepingTimeout()` | `cacheSettings().getHousekeepingTimeout()` |
| `setHousekeepingTimeout(int)` | `cacheSettings().setHousekeepingTimeout(int)` |
| `getGlobalCacheValidTime()` | `cacheSettings().getGlobalCacheValidTime()` |
| `setGlobalCacheValidTime(int)` | `cacheSettings().setGlobalCacheValidTime(int)` |
| `isReadCacheEnabled()` | `cacheSettings().isReadCacheEnabled()` |
| `setReadCacheEnabled(boolean)` | `cacheSettings().setReadCacheEnabled(boolean)` |
| `disableReadCache()` | `cacheSettings().setReadCacheEnabled(false)` |
| `enableReadCache()` | `cacheSettings().setReadCacheEnabled(true)` |
| `isAsyncWritesEnabled()` | `cacheSettings().isAsyncWritesEnabled()` |
| `setAsyncWritesEnabled(boolean)` | `cacheSettings().setAsyncWritesEnabled(boolean)` |
| `disableAsyncWrites()` | `cacheSettings().setAsyncWritesEnabled(false)` |
| `enableAsyncWrites()` | `cacheSettings().setAsyncWritesEnabled(true)` |
| `isBufferedWritesEnabled()` | `cacheSettings().isBufferedWritesEnabled()` |
| `setBufferedWritesEnabled(boolean)` | `cacheSettings().setBufferedWritesEnabled(boolean)` |
| `disableBufferedWrites()` | `cacheSettings().setBufferedWritesEnabled(false)` |
| `enableBufferedWrites()` | `cacheSettings().setBufferedWritesEnabled(true)` |
| **`writerSettings()`** | |
| `getWriteBufferTimeGranularity()` | `writerSettings().getWriteBufferTimeGranularity()` |
| `setWriteBufferTimeGranularity(int)` | `writerSettings().setWriteBufferTimeGranularity(int)` |
| `getWriteBufferTime()` | `writerSettings().getWriteBufferTime()` |
| `setWriteBufferTime(int)` | `writerSettings().setWriteBufferTime(int)` |
| `getBufferedWriter()` | `writerSettings().getBufferedWriter()` |
| `setBufferedWriter(MorphiumWriter)` | `writerSettings().setBufferedWriter(MorphiumWriter)` |
| `getWriter()` | `writerSettings().getWriter()` |
| `setWriter(MorphiumWriter)` | `writerSettings().setWriter(MorphiumWriter)` |
| `setThreadConnectionMultiplier(int)` | `writerSettings().setThreadConnectionMultiplier(int)` |
| `getThreadConnectionMultiplier()` | `writerSettings().getThreadConnectionMultiplier()` |
| `getAsyncWriter()` | `writerSettings().getAsyncWriter()` |
| `setAsyncWriter(MorphiumWriter)` | `writerSettings().setAsyncWriter(MorphiumWriter)` |
| `getMaximumRetriesBufferedWriter()` | `writerSettings().getMaximumRetriesBufferedWriter()` |
| `setMaximumRetriesBufferedWriter(int)` | `writerSettings().setMaximumRetriesBufferedWriter(int)` |
| `getMaximumRetriesWriter()` | `writerSettings().getMaximumRetriesWriter()` |
| `setMaximumRetriesWriter(int)` | `writerSettings().setMaximumRetriesWriter(int)` |
| `getMaximumRetriesAsyncWriter()` | `writerSettings().getMaximumRetriesAsyncWriter()` |
| `setMaximumRetriesAsyncWriter(int)` | `writerSettings().setMaximumRetriesAsyncWriter(int)` |
| `getRetryWaitTimeBufferedWriter()` | `writerSettings().getRetryWaitTimeBufferedWriter()` |
| `setRetryWaitTimeBufferedWriter(int)` | `writerSettings().setRetryWaitTimeBufferedWriter(int)` |
| `getRetryWaitTimeWriter()` | `writerSettings().getRetryWaitTimeWriter()` |
| `setRetryWaitTimeWriter(int)` | `writerSettings().setRetryWaitTimeWriter(int)` |
| `getRetryWaitTimeAsyncWriter()` | `writerSettings().getRetryWaitTimeAsyncWriter()` |
| `setRetryWaitTimeAsyncWriter(int)` | `writerSettings().setRetryWaitTimeAsyncWriter(int)` |
| **`threadPoolSettings()`** | |
| `getThreadPoolAsyncOpCoreSize()` | `threadPoolSettings().getThreadPoolAsyncOpCoreSize()` |
| `setThreadPoolAsyncOpCoreSize(int)` | `threadPoolSettings().setThreadPoolAsyncOpCoreSize(int)` |
| `getThreadPoolAsyncOpMaxSize()` | `threadPoolSettings().getThreadPoolAsyncOpMaxSize()` |
| `setThreadPoolAsyncOpMaxSize(int)` | `threadPoolSettings().setThreadPoolAsyncOpMaxSize(int)` |
| `getThreadPoolAsyncOpKeepAliveTime()` | `threadPoolSettings().getThreadPoolAsyncOpKeepAliveTime()` |
| `setThreadPoolAsyncOpKeepAliveTime(long)` | `threadPoolSettings().setThreadPoolAsyncOpKeepAliveTime(long)` |
| **`objectMappingSettings()`** | |
| `isWarnOnNoEntitySerialization()` | `objectMappingSettings().isWarnOnNoEntitySerialization()` |
| `setWarnOnNoEntitySerialization(boolean)` | `objectMappingSettings().setWarnOnNoEntitySerialization(boolean)` |
| `isCheckForNew()` | `objectMappingSettings().isCheckForNew()` |
| `setCheckForNew(boolean)` | `objectMappingSettings().setCheckForNew(boolean)` |
| `isAutoValuesEnabled()` | `objectMappingSettings().isAutoValues()` |
| `setAutoValuesEnabled(boolean)` | `objectMappingSettings().setAutoValues(boolean)` |
| `enableAutoValues()` | `objectMappingSettings().setAutoValues(true)` |
| `disableAutoValues()` | `objectMappingSettings().setAutoValues(false)` |
| `isCamelCaseConversionEnabled()` | `objectMappingSettings().isCamelCaseConversionEnabled()` |
| `setCamelCaseConversionEnabled(boolean)` | `objectMappingSettings().setCamelCaseConversionEnabled(boolean)` |
| `isObjectSerializationEnabled()` | `objectMappingSettings().isObjectSerializationEnabled()` |
| `setObjectSerializationEnabled(boolean)` | `objectMappingSettings().setObjectSerializationEnabled(boolean)` |
| **`collectionCheckSettings()`** | |
| `getIndexCheck()` | `collectionCheckSettings().getIndexCheck()` |
| `setIndexCheck(IndexCheck)` | `collectionCheckSettings().setIndexCheck(IndexCheck)` |
| `getCappedCheck()` | `collectionCheckSettings().getCappedCheck()` |
| `setCappedCheck(CappedCheck)` | `collectionCheckSettings().setCappedCheck(CappedCheck)` |
| **`messagingSettings()`** | |
| `isMessagingStatusInfoListenerEnabled()` | `messagingSettings().isMessagingStatusInfoListenerEnabled()` |
| `setMessagingStatusInfoListenerEnabled(boolean)` | `messagingSettings().setMessagingStatusInfoListenerEnabled(boolean)` |
| `getMessagingStatusInfoListenerName()` | `messagingSettings().getMessagingStatusInfoListenerName()` |
| `setMessagingStatusInfoListenerName(String)` | `messagingSettings().setMessagingStatusInfoListenerName(String)` |
| `getMessagingWindowSize()` | `messagingSettings().getMessagingWindowSize()` |
| `setMessagingWindowSize(int)` | `messagingSettings().setMessagingWindowSize(int)` |
| `getThreadPoolMessagingCoreSize()` | `messagingSettings().getThreadPoolMessagingCoreSize()` |
| `setThreadPoolMessagingCoreSize(int)` | `messagingSettings().setThreadPoolMessagingCoreSize(int)` |
| `getThreadPoolMessagingMaxSize()` | `messagingSettings().getThreadPoolMessagingMaxSize()` |
| `setThreadPoolMessagingMaxSize(int)` | `messagingSettings().setThreadPoolMessagingMaxSize(int)` |
| `getThreadPoolMessagingKeepAliveTime()` | `messagingSettings().getThreadPoolMessagingKeepAliveTime()` |
| `setThreadPoolMessagingKeepAliveTime(long)` | `messagingSettings().setThreadPoolMessagingKeepAliveTime(long)` |
| **`encryptionSettings()`** | |
| `getValueEncryptionProviderClass()` | `encryptionSettings().getValueEncryptionProviderClass()` |
| `setValueEncryptionProviderClass(Class)` | `encryptionSettings().setValueEncryptionProviderClass(Class)` |
| `getEncryptionKeyProviderClass()` | `encryptionSettings().getEncryptionKeyProviderClass()` |
| `setEncryptionKeyProviderClass(Class)` | `encryptionSettings().setEncryptionKeyProviderClass(Class)` |
| `getCredentialsEncryptionKey()` | `encryptionSettings().getCredentialsEncryptionKey()` |
| `setCredentialsEncryptionKey(String)` | `encryptionSettings().setCredentialsEncryptionKey(String)` |
| `getCredentialsDecryptionKey()` | `encryptionSettings().getCredentialsDecryptionKey()` |
| `setCredentialsDecryptionKey(String)` | `encryptionSettings().setCredentialsDecryptionKey(String)` |
| `getCredentialsEncrypted()` | `encryptionSettings().getCredentialsEncrypted()` |
| `setCredentialsEncrypted(Boolean)` | `encryptionSettings().setCredentialsEncrypted(Boolean)` |
