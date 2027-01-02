# Configuration Reference

Complete reference for all Morphium configuration options.

## Overview

`MorphiumConfig` uses nested settings objects for different subsystems:

```java
MorphiumConfig cfg = new MorphiumConfig();

// Access nested settings
cfg.connectionSettings().setDatabase("myapp");
cfg.clusterSettings().addHostToSeed("localhost", 27017);
cfg.driverSettings().setDriverName("PooledDriver");
// ... other settings
```

## Connection Settings

Configure database connection parameters.

```java
cfg.connectionSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setDatabase(String)` | required | Database name to connect to |
| `setConnectionTimeout(int)` | 0 | Connection timeout in milliseconds |
| `setMinConnections(int)` | 1 | Minimum connections per host. `PooledDriver` keeps one pooled connection per host also with 0, for its heartbeat |
| `setMaxConnections(int)` | 250 | Maximum connections per host |
| `setMaxWaitTime(int)` | 2000 | Max wait time for connection from pool (ms) |
| `setRetriesOnNetworkError(int)` | 5 | Number of retries on network error - copied to the driver when it is constructed from this config (#394) |
| `setSleepBetweenNetworkErrorRetries(int)` | 100 | Sleep between network error retries (ms) - copied to the driver (#394) |
| `setChangeStreamReRegistrationPause(int)` | 1000 | Pause before the ChangeStreamMonitor re-registers a watch after a transient failure (#394) |
| `setUseSSL(boolean)` | false | Enable SSL/TLS connections |
| `setSslContext(SSLContext)` | null | Custom SSL context |
| `setSslInvalidHostNameAllowed(boolean)` | false | Allow invalid host names (self-signed certs) |

## Cluster Settings

Configure MongoDB cluster/replica set connection.

```java
cfg.clusterSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `addHostToSeed(String, int)` | required | Add host:port to seed list |
| `setRequiredReplicaSetName(String)` | null | Replica set name (auto-detected if null) |
| `setReplicaset(boolean)` | true | Enable replica set monitoring |

### Example
```java
// Single host
cfg.clusterSettings().addHostToSeed("localhost", 27017);

// Replica set
cfg.clusterSettings().addHostToSeed("mongo1", 27017);
cfg.clusterSettings().addHostToSeed("mongo2", 27017);
cfg.clusterSettings().addHostToSeed("mongo3", 27017);
cfg.clusterSettings().setRequiredReplicaSetName("myReplicaSet");
```

> ⚠️ **IPv6 Limitation**: The current hostname normalization assumes IPv4 addresses or DNS hostnames. IPv6 addresses (e.g., `[2001:db8::1]:27017`) are **not fully supported** and may cause connection pool issues. Use DNS hostnames instead of raw IPv6 addresses when configuring MongoDB connections.

### Connection URL (`atlasUrl`)

`cfg.clusterSettings().setAtlasUrl(..)` takes a `mongodb://` or `mongodb+srv://` connection string. It is used only if no host seed is configured; otherwise nothing of
it is read. `mongodb+srv://` gets the hosts from the DNS SRV record and default options from the TXT record. Precedence for every value: explicit configuration, URL,
TXT record, default.

| Part of the URL | Effect |
|---|---|
| hosts | the host seed |
| `user:password@` | login and password. The password is only used together with the user of the URL |
| `authSource` | auth database. Without it, for a login of the URL: the database of the path, else `admin` (no default with `MONGODB-X509`) |
| `/database` | only the default for `authSource`; the database of Morphium is `connectionSettings().setDatabase(..)` |
| `replicaSet`, `authMechanism` | the corresponding settings |
| `tls`, `ssl` | `true` switches TLS on. `mongodb+srv://` switches it on unless one of them is `false`. `false` never switches off TLS of the configuration |
| `tlsAllowInvalidHostnames=true` | `connectionSettings().setSslInvalidHostNameAllowed(true)` |

Every other option has no effect and must be set in the `MorphiumConfig`; one warning names them. User, password and option values are percent encoded
(`%40` for `@`); a `+` is a `+`. With `encryptionSettings().setCredentialsEncrypted(true)` the URL must not supply login, password or `authSource`, as they are plain text.

## Driver Settings

Configure the MongoDB driver implementation.

```java
cfg.driverSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setDriverName(String)` | "PooledDriver" | Driver implementation to use |
| `setIdleSleepTime(int)` | 20 | Sleep time between idle checks (ms) |
| `setSharedConnectionPool(boolean)` | false | Share driver/connection pool across Morphium instances with same hosts+database |
| `setInMemorySharedDatabases(boolean)` | false | Share InMemoryDriver instance across Morphium instances with same database |
| `setInMemoryStoresEncodedForm(boolean)` | true | InMemoryDriver: store and compare the values of a command in the form a wire driver reads back from MongoDB (7.0, #336). `false` restores the behaviour of 6.x. Deprecated from the start: a migration aid for the 7.x line, removed in 8.0. Instances that share an InMemoryDriver must agree. See [InMemory Driver](./inmemory-driver.md) |
| `setServerSelectionTimeout(int)` | 30000 | Server selection timeout (ms) |
| `setHeartbeatFrequency(int)` | 1000 | Heartbeat frequency (ms) |
| `setRetryReads(boolean)` | true | Retry read operations (7.0) |
| `setRetryWrites(boolean)` | true | Retry write operations; on a replica set also after a lost reply (retryable writes, 7.0) |
| `setLocalThreshold(int)` | -1 (off) | Latency window in ms for `SECONDARY` and `SECONDARY_PREFERRED` (also when `NEAREST` or `PRIMARY_PREFERRED` fall back to a secondary): only secondaries whose average ping is within this much of the fastest reachable one are used. 0 or less: off. Before 7.0 the value had no effect |
| `setMaxConnectionIdleTime(int)` | 30000 | Max connection idle time (ms) |
| `setMaxConnectionLifeTime(int)` | 600000 | Max connection lifetime (ms) |
| `setCursorBatchSize(int)` | 1000 | Default batch size for cursors |
| `setChangeStreamBatchSize(int)` | 100 | `getMore` batch size for change stream cursors (messaging, watch). See note below. |
| `setUuidRepresentation(String)` | null | Deprecated, has no effect. See [UUID representation](#uuid-representation). |
| `setCompressionType(CompressionType)` | `NONE` | Wire compression: `NONE`, `SNAPPY`, `ZLIB` or `ZSTD` (property `compressionType`). See [Wire compression](#wire-compression). |

### Wire compression

```java
cfg.driverSettings().setCompressionType(MorphiumConfig.CompressionType.ZSTD);
```

The driver offers the configured compressor in the `hello` of each connection and compresses only if the server lists it in the answer; otherwise it sends plain
messages and logs one warning per host. A server compresses a reply only to a compressed request. `hello`, the authentication commands, `createUser` and
`updateUser` are never compressed. Without a compressor nothing is offered.

`ZSTD` needs the library in your application (it is an optional dependency of morphium, `SNAPPY` needs none):

```xml
<dependency>
  <groupId>com.github.luben</groupId>
  <artifactId>zstd-jni</artifactId>
  <version>1.5.7-6</version>
</dependency>
```

Without it, starting Morphium with `ZSTD` fails with an `IllegalStateException`. A message that unpacks to more than 48 MB is refused, and a larger one is sent
uncompressed.

### UUID representation

The drivers always write a `UUID` as binary **subtype 4** (standard), also in embedded documents and lists, and they always read binary subtype 3 as **Java legacy**.
`driverSettings().setUuidRepresentation(...)` (property `uuidRepresentation`) has no effect and never had one; it is deprecated and stays so that existing configurations
start. A value other than `STANDARD` is named in one warning when Morphium starts. The option `uuidRepresentation` of a connection URI (`atlasUrl`) is not evaluated either,
without a warning. Data another application has to read as a legacy representation cannot be written by Morphium as a `UUID` field.

### Change Stream Batch Size

`setChangeStreamBatchSize(int)` controls the `getMore` batch size of change stream
cursors (used by messaging and `watch()`). It defaults to `100`.

A batch size of `1` delivers exactly one event per `getMore` round-trip, capping
stream throughput at roughly one event per network round-trip. On localhost this is
unnoticeable, but over a high-latency link (e.g. an SSH/SOCKS tunnel with tens of
milliseconds RTT) a busy stream cannot keep up: it drains its backlog at only ~1/RTT
events per second and falls behind, delivering events — including messaging answers
awaited by `sendAndAwaitAnswers()` — up to tens of seconds late, until traffic drops
and the cursor catches up. A larger batch adds no latency at low traffic (the cursor
returns as soon as the first event is available) but lets a single round-trip drain
many backlogged events. The effective batch is still bounded by MongoDB's ~16MB
per-reply limit regardless of the configured count.

The value can be overridden per monitor via `ChangeStreamMonitor.setBatchSize(int)`
before `start()`; an unset monitor inherits `driverSettings().getChangeStreamBatchSize()`.

```java
// raise for high-latency links / busy streams
cfg.driverSettings().setChangeStreamBatchSize(500);
```

### Available Drivers
- **`PooledDriver`** (default): Connection pooling with replica set support
- **`SingleMongoConnectDriver`**: Single connection driver
- **`InMemDriver`**: In-memory driver for testing

## Authentication Settings

Configure MongoDB authentication.

```java
cfg.authSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setMongoLogin(String)` | null | MongoDB username |
| `setMongoPassword(String)` | null | MongoDB password |
| `setAuthMechanism(String)` | null | `null` or empty: SCRAM, chosen from the server's answer. `"SCRAM-SHA-1"` / `"SCRAM-SHA-256"`: exactly this one (needs login, password, auth database). `"MONGODB-X509"`: certificate-based auth (requires SSL). Anything else is refused (#505) |

### Example — password authentication
```java
cfg.authSettings().setMongoLogin("appuser");
cfg.authSettings().setMongoPassword("secret123");
```

### Example — MONGODB-X509 (certificate-based, no password)
```java
// SSL + mTLS must be configured (see docs/ssl-tls.md)
cfg.authSettings().setAuthMechanism("MONGODB-X509");
// no setMongoLogin / setMongoPassword needed
```

## Encryption Settings

Keys and providers for `@Encrypted` fields and for encrypted login credentials.

```java
cfg.encryptionSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setCredentialsEncrypted(Boolean)` | null | `mongoLogin`, `mongoPassword` and `mongoAuthDb` are encrypted (Base64) |
| `setCredentialsEncryptionKey(String)` | null | Encryption key for the credentials |
| `setCredentialsDecryptionKey(String)` | null | Decryption key for the credentials |
| `setEncryptionKeyProviderClass(Class)` | `DefaultEncryptionKeyProvider` | Source of the encryption keys |
| `setValueEncryptionProviderClass(Class)` | `AESEncryptionProvider` | Encrypts and decrypts values |

All five are read from properties, JSON and a `MorphiumConfigResolver` (field name, `snake_case` or all lower case, also with a prefix), the classes by their full name:

```properties
credentials_encrypted=true
credentials_encryption_key=1234567890123456
credentials_decryption_key=1234567890123456
value_encryption_provider_class=com.example.MyValueProvider
```

The keys are used as the UTF-8 bytes of the string. A class that does not exist or has the wrong type stops the start.

`asProperties()` and `toJson()` write `credentialsEncrypted` and the class names (if not the default). The **two keys are never exported**: a configuration with `credentialsEncrypted=true` that was read back from such an export needs them to be set again. `createCopy()` carries everything.

## Cache Settings

Configure the global caching behavior.

```java
cfg.cacheSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setGlobalCacheValidTime(int)` | 5000 | Global cache TTL in milliseconds |
| `setHousekeepingTimeout(int)` | 5000 | Cache housekeeping interval (ms) |

## Messaging Settings

Configure the messaging system.

```java
cfg.messagingSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setMessageQueueName(String)` | "msg" | Base name for message collections |
| `setMessagingWindowSize(int)` | 100 | Number of messages to process per batch |
| `setMessagingMultithreadded(boolean)` | true | Enable multithreaded message processing |
| `setUseChangeStream(boolean)` | true | Use MongoDB Change Streams for messaging |
| `setMessagingPollPause(int)` | 250 | Pause between message polls (ms) |
| `setProcessMultiple(boolean)` | true | Process multiple messages if available |
| `setAutoAnswer(boolean)` | false | Automatically answer messages |
| `setMessagingImplementation(String)` | "StandardMessaging" | Implementation class alias |
| `setMessagingClass(Class)` | `SingleCollectionMessaging` | The class `createMessaging()` returns. Any other class than the default wins over `messagingImplementation`; with the default the name decides |
| `setThreadPoolMessagingCoreSize(int)` | 0 | Number of listener threads. 0: as many as the maximum; above 0: exactly that many |
| `setThreadPoolMessagingMaxSize(int)` | 100 | Number of listener threads if the core size is 0; without effect otherwise |
| `setThreadPoolMessagingKeepAliveTime(long)` | 2000 | Thread keep-alive time (ms) |

## Thread Pool Settings

Configure async operation thread pools.

```java
cfg.threadPoolSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setThreadPoolAsyncOpCoreSize(int)` | 1 | Lower bound of the pool size |
| `setThreadPoolAsyncOpMaxSize(int)` | 1000 | Upper bound of async operations running at the same time (1: one after the other) |
| `setThreadPoolAsyncOpKeepAliveTime(long)` | 1000 | Idle time after which a thread ends (ms) |

The pool has `min(max, max(core, maxConnections / 4))` threads (at least 1), 62 with the defaults. With the `SingleMongoConnectDriver` it has `core` threads.

## Writer Settings

Configure write operation behavior.

```java
cfg.writerSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setWriteBufferTime(int)` | 1000 | Buffer flush timeout (ms) |
| `setWriteBufferTimeGranularity(int)` | 100 | Time granularity for buffer checks (ms) |
| `setMaximumRetriesWriter(int)` | 10 | Max retries for direct writer |
| `setMaximumRetriesBufferedWriter(int)` | 10 | Max retries for buffered writer |
| `setMaximumRetriesAsyncWriter(int)` | 10 | Max retries for async writer |
| `setRetryWaitTimeWriter(int)` | 200 | Wait between writer retries (ms) |
| `setRetryWaitTimeBufferedWriter(int)` | 200 | Wait between buffered writer retries (ms) |
| `setRetryWaitTimeAsyncWriter(int)` | 200 | Wait between async writer retries (ms) |
| `setThreadConnectionMultiplier(int)` | 5 | Multiplier for connections per thread |

## Object Mapping Settings

Configure object mapping behavior.

```java
cfg.objectMappingSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setCheckForNew(boolean)` | true | Check if entity is new before store |
| `setAutoValues(boolean)` | true | Enable automatic value generation (@LastChange, etc.) |
| `setObjectSerializationEnabled(boolean)` | false | Store and read objects of classes marked with `@JavaSerialized` as Java serialization blob (before 7.0: `true`, and for every class). See item 10 of the [migration guide](howtos/migration-v6-to-v7.md) |
| `setJavaSerializationMaxArrayLength(int)` | 16777216 | The total length of all arrays in one Java serialization blob; a blob that exceeds it is refused before the array is allocated, on reading and on writing (MOR-180). The stream size has a fixed limit of 16 MiB |
| `setJavaSerializationMaxDepth(int)` | 200 | The deepest nesting of objects in one Java serialization blob, checked on reading and on writing (MOR-180). A chain of linked objects is as deep as it is long |
| `setCamelCaseConversionEnabled(boolean)` | true | Convert camelCase to snake_case in MongoDB |
| `setWarnOnNoEntitySerialization(boolean)` | false | Warn if no entity serialization is available |
| `setUseBsonDateForJavaTime(boolean)` | false | Store `Instant`, `LocalDate`, `LocalTime` and `LocalDateTime` as native BSON Date instead of Morphium's legacy formats. Mapper path only, see below |
| `setUseBsonDecimal128(boolean)` | false | Store `BigDecimal` exactly as BSON decimal128 instead of a double. Both forms are read whatever the setting says (7.0) |
| `setTranslateAggregationFieldNames(boolean)` | false | Translate Java property names in aggregation stages to stored field names (overridable per aggregator) |
| `objectMappingSettings().setEnumType(EnumType)` | `STRING` | How an enum is stored in a field without `@Enumerated`: `STRING` (the name of the constant) or `ORDINAL` (its position, so a sort and a range query follow the order of the constants). Existing documents are not rewritten, reading takes both forms. The ordinal changes when a constant is inserted or moved: add new constants at the end. See "Enums" below |
| `setTranslateUpdateFieldNames(boolean)` | true | Translate the field names in the operator maps of `Query.findOneAndUpdate` (`$set`, `$unset`, `$rename`, ... incl. dotted keys through single embedded fields) to the names the fields are stored under. Kill switch: `false` writes the keys exactly as given. Overridable per query with `Query.setTranslateUpdateFieldNames(Boolean)`. Aliases, unknown, positional and `$`-prefixed keys are never translated |
| `setStrictEmbeddedNaming(boolean)` | false | An `@Embedded` class with the default `translateCamelCase=true` inside a class with `translateCamelCase=false` is stored in snake_case while its owner keeps its names. The mapper logs a warning once per entity class that names owner, field and embedded class; with `true` it throws an `IllegalStateException` at the first use of the entity instead. The stored data is the same either way. Set `translateCamelCase=false` on the embedded class if camelCase keys are intended |

### Enums

An enum is stored by the name of its constant. Two ways to store the ordinal instead:

- `@Enumerated(EnumType.ORDINAL)` on a field (also for a `List` or `Set` of enums and the values of a `Map`), like `@Enumerated` of JPA. `@Enumerated(EnumType.STRING)` keeps a field on the name when the setting says otherwise.
- `objectMappingSettings().setEnumType(EnumType.ORDINAL)` (`morphium.enum-type` in Spring, `quarkus.morphium.enum-type` in Quarkus) for all fields without the annotation.

As an ordinal an enum sorts and compares in the order of its constants (`sort`, `gt`, `lte`, `BETWEEN`); stored by name it sorts alphabetically. Queries, updates (`modify()`, `set()`, `push()`, JDQL `UPDATE`)
and the derived and JDQL queries of the Jakarta Data module write the form that the field stores. Reading accepts both forms whatever is configured, so the setting can be changed without a migration, but
the documents that were written before keep their form, and a query finds only the form it writes: change the setting together with a migration of the data. The keys of a map are always names.

### `useBsonDateForJavaTime`: where it applies

With the flag on, a `java.time` value is a BSON date wherever it is written or compared, whichever way it gets there:

- through the object mapper: entity persistence (`store()`), filters of the type-safe query API (`query.f("field").lt(instant)`), the update APIs (`set()`, `push()`, `addToSet()`, `Query#findOneAndUpdate(Map)`, the update builder `Query#modify()`), derived and JDQL queries of Jakarta Data repositories;
- in the maps of **driver commands that you build yourself** (since MOR-120): `FindAndModifyMongoCommand#setQuery` / `#setUpdate`, `FindCommand#setFilter`, `CountMongoCommand`, `DistinctMongoCommand`, `InsertMongoCommand`, `UpdateMongoCommand`, `DeleteMongoCommand`, `AggregateMongoCommand`, and a filter set with `Query#rawQuery(Map)`. The driver converts `Instant`, `LocalDateTime`, `LocalDate` and `LocalTime` with the same mappers before it sends the command (the InMemoryDriver before it runs it). Your map is not changed.

```java
var query = Map.<String, Object>of("expiresAt", Map.of("$lte", Instant.now()));
var update = Map.<String, Object>of("$set", Map.of("expiresAt", Instant.now().plus(leaseDuration)));
```

**Shared drivers.** The rule for the maps above belongs to the driver. Instances that share a driver (`sharedConnectionPool`, `inMemorySharedDatabases`) must use the same value of `useBsonDateForJavaTime`: an instance that starts with another value than the instances that already use the driver is refused with an `IllegalStateException`. Set the flag in the configuration of every instance, and do not change it at runtime on one of them.

The same holds for `inMemoryStoresEncodedForm` (the stored form of the InMemoryDriver, #336): it is one rule per driver, and an instance that starts with another value than the instances that already use a shared InMemoryDriver is refused with an `IllegalStateException`.

With the flag off (the default) a raw map stays raw: `Instant` and `LocalDateTime` are sub-documents, `LocalDate` and `LocalTime` longs, as before. The flag is read for every command, so it can be changed at runtime.

What the conversion does and does not do:

- **Precision.** A BSON date has milliseconds, an `Instant` nanoseconds. The rest is cut off (towards the past), as in the mapper, for a value that is written and for a comparison value. A comparison with the cut value can therefore match a stored date that is a fraction of a millisecond before the `Instant`: `$gte 10:00:00.123456789` matches a stored `10:00:00.123` (the mapper's `query.f(...).gte(...)` does the same).
- **Range.** An `Instant` outside of the range of a BSON date (`Instant.MAX`) is refused with an `IllegalArgumentException` before anything is sent, like in the mapper.
- **Lists and maps.** In a raw map an element of a list (`$push`, `$in`, a list value) is a bare BSON date. `store()` writes the elements of a **list or map field** of an entity as `{"value": <date>}`; a raw `$push` does not, so a native date query on `list` finds the raw elements and one on `list.value` finds the mapper's. Reading is not affected: the mapper reads both.
- **Documents in the old shape** (written without the flag, or by 6.x) are read as before, and are **not** found by a query with a date, by a raw filter as little as by `query.f(...)`: mongod compares a sub-document with a sub-document. Set the field again (an update that writes the value, or a one-off migration that reads and stores the documents) before you switch the flag on for a collection that holds them.
- **`java.util.Date`** in a raw map is sent as it is. `morphium.getMapper().marshallIfCustomMapped(value)` still produces a `Date` only while the flag is on.
- **Everything else stays raw.** Only the four `java.time` types are converted; POJOs, enums and key names in a raw map are not (see [Updates: pitfalls](howtos/update-pitfalls.md)).

## Error Handling Settings

Configure retry and error handling behavior.

```java
cfg.connectionSettings()
```

| Method | Default | Description |
|--------|---------|-------------|
| `setRetriesOnNetworkError(int)` | 5 | Number of retries on network errors - copied to the driver when the Morphium instance constructs it (#394) |
| `setSleepBetweenNetworkErrorRetries(int)` | 100 | Sleep between error retries (ms) - copied to the driver (#394) |
| `setChangeStreamReRegistrationPause(int)` | 1000 | Pause before the ChangeStreamMonitor re-registers a watch after a transient failure (#394) |

Retry flags live on `driverSettings()`: with `setRetryReads(false)` or `setRetryWrites(false)` an operation gets exactly one attempt and the error goes out at once (both default to `true` since 7.0, #293). A write whose reply is lost is re-sent if it carries a session and a transaction number, so that the server applies it once (retryable writes: single-document writes on a replica set, a mongos or a PoppyDB, #568). Any other raises `MorphiumWriteStateUnknownException`: the write may or may not have been applied.

## Configuration Sources

Morphium supports multiple configuration sources:

### 1. Programmatic Configuration
```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("myapp");
// ... other settings
```

### 2. Properties File
```java
Properties props = new Properties();
props.load(new FileInputStream("morphium.properties"));
MorphiumConfig cfg = new MorphiumConfig(props);
```

Example `morphium.properties`:
```properties
database=myapp
hosts=mongo1:27017,mongo2:27017,mongo3:27017
required_replica_set_name=myReplicaSet
driver_name=PooledDriver
max_connections=50
mongo_login=appuser
mongo_password=secret123
```

### 3. JSON Configuration
```java
String json = Files.readString(Paths.get("morphium-config.json"));
MorphiumConfig cfg = MorphiumConfig.createFromJson(json);
```

`createFromJson` throws a `JsonParseException` (a `RuntimeException`) for a syntax error and for a JSON text that is not an object; it holds the position, never the text. In
properties and JSON, `[]` or an empty value for a list such as `hostSeed` is an empty list, and blank entries between commas are dropped.

To write such a file from an existing configuration use `cfg.toJson()`. It contains the password and the userinfo of `atlasUrl` in clear text, so protect the file.
`cfg.toString()` is meant for logs: it shows the password as `***` and redacts `atlasUrl`, and is therefore not accepted back as a full configuration.
Of `atlasUrl`, the userinfo is replaced with `***`; without an `@`, an authority that is not a clean list of hosts with numeric ports is masked as a whole; a URI where the end of the userinfo is ambiguous is masked entirely. Secrets in the query options of the URI are **not** redacted.

Example JSON:
```json
{
  "database": "myapp",
  "hosts": ["mongo1:27017", "mongo2:27017", "mongo3:27017"],
  "requiredReplicaSetName": "myReplicaSet",
  "driverName": "PooledDriver",
  "maxConnections": 50,
  "mongoLogin": "appuser",
  "mongoPassword": "secret123"
}
```

## Environment-Specific Configurations

### Development
```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("myapp_dev");
cfg.clusterSettings().addHostToSeed("localhost", 27017);
cfg.driverSettings().setDriverName("PooledDriver");
cfg.connectionSettings().setMaxConnections(10); // Lower for dev
```

### Testing
```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("myapp_test");
cfg.driverSettings().setDriverName("InMemDriver"); // In-memory for tests
```

### Production
```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("myapp_prod");
cfg.clusterSettings().addHostToSeed("mongo1", 27017);
cfg.clusterSettings().addHostToSeed("mongo2", 27017);
cfg.clusterSettings().addHostToSeed("mongo3", 27017);
cfg.connectionSettings().setMaxConnections(100);
cfg.connectionSettings().setMaxWaitTime(10000);
cfg.authSettings().setMongoLogin("produser");
cfg.authSettings().setMongoPassword(System.getenv("MONGO_PASSWORD"));
```

## Common Configuration Patterns

### High Throughput
```java
cfg.connectionSettings().setMaxConnections(200);
cfg.connectionSettings().setMaxWaitTime(5000);
cfg.messagingSettings().setMessagingWindowSize(500);
cfg.messagingSettings().setMessagingMultithreadded(true);
```

### Low Latency
```java
cfg.connectionSettings().setMinConnections(20);
cfg.connectionSettings().setConnectionTimeout(500);
cfg.connectionSettings().setMaxWaitTime(1000);
```

### High Availability
```java
cfg.connectionSettings().setRetriesOnNetworkError(10);      // reaches the driver (#394)
cfg.connectionSettings().setSleepBetweenNetworkErrorRetries(200);
cfg.driverSettings().setServerSelectionTimeout(5000);
cfg.driverSettings().setMaxConnectionIdleTime(300000);
```