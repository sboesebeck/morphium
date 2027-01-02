# Morphium task ledger

As of 2026-10-15. Generated from `docs/tasks/ledger.yaml` with `python3 scripts/ledger/ledger_md.py`, do not edit by hand.

Sources: [reproduction](../research/reproduction-results.md), [jakarta-data](../research/jakarta-data-1.1.md), [other-clients](../research/other-clients.md)

Status: open 30, blocked 2, done 217

## Overview

| ID | Status | Prio | Type | Title | Effort | Ticket | Depends on |
|---|---|---|---|---|---|---|---|
| MOR-219 | open | 2 | implementation | Server-side JavaScript: run scripts on worker threads with a large stack and give up on a wedged evaluation | L | GitHub #550 |  |
| MOR-232 | open | 2 | infrastructure | Tests: invariant harness for change streams and replication under load instead of counting assertions | L |  |  |
| MOR-015 | blocked | 3 | implementation | Option D: opt-in INHERIT mode for @Embedded translateCamelCase | L |  | MOR-001, MOR-014 |
| MOR-020 | blocked | 3 | implementation | Jakarta Data 1.1: @Is, constraints, @First and attribute-only Restriction | L |  | MOR-019, MOR-023 |
| MOR-104 | open | 3 | verification | Test the guard calls of the buffered writer | S |  |  |
| MOR-107 | open | 3 | implementation | KeyRename: large collections | M |  |  |
| MOR-109 | open | 3 | verification | Quarkus named instances: real MongoDB, native image and dev mode | M |  |  |
| MOR-112 | open | 3 | implementation | hasJournal() reads the journal capability from the handshake instead of the PoppyDB brand | S |  | MOR-111 |
| MOR-114 | open | 3 | implementation | Showcase module: CI, the docs hub from docs/, the old repository | M |  |  |
| MOR-123 | open | 3 | defect | Enum: @Enumerated(ORDINAL) and an overridden toString() differ between the mapper and a raw map | M |  |  |
| MOR-145 | open | 3 | verification | RawJavaTimeFollowsMapperTest: a Set and an array in a raw map are not tested | S |  |  |
| MOR-146 | open | 3 | verification | Value parity matrix: the buffered writer, the bulk context, the element operators and the Single driver | M |  |  |
| MOR-149 | open | 3 | analysis | Plan: one place that computes the stored form of a value for every way | L |  |  |
| MOR-158 | open | 3 | cleanup | Exception model: the remaining bare RuntimeExceptions and IllegalArgumentExceptions | M |  |  |
| MOR-164 | open | 3 | infrastructure | Test runner: it kills every surefire of the user at start, the module suite counts 147 of 155 classes | S |  |  |
| MOR-165 | open | 3 | cleanup | InMemoryDriver stored form: follow-ups of MOR-127 | M |  |  |
| MOR-191 | open | 3 | defect | AutoSequenceAnnotationTest.storeList_fasterThanNIndividualStores compares two single wall clock measurements and is flaky under load | S |  |  |
| MOR-194 | open | 3 | defect | PoppyDB: a replay batch with duplicate ids replays all 100 events per document instead of only the duplicates | M |  | MOR-181 |
| MOR-198 | open | 3 | implementation | InMemoryDriver: indexes know no collation - a unique index with a collation is binary, and every query with a collation scans | L | GitHub #584 |  |
| MOR-199 | open | 3 | implementation | InMemoryDriver collation: $expr beyond comparisons, collator options that are not applied, locales mongod knows and Java does not | L | GitHub #584 |  |
| MOR-209 | open | 3 | defect | ObjectMapperImpl: getElementClass/getKeyClass return the reflection class for a wildcard type | M |  |  |
| MOR-211 | open | 3 | clarification | Write concern gaps left open by MOR-202: transactions, WAIT_FOR_SLAVE, an arbiter in the seed list, mongod on the in-memory storage engine | M |  |  |
| MOR-220 | open | 3 | implementation | Server-side JavaScript: cheaper object construction for $where, off the Netty event loop, memory limit, $function over the wire | M | GitHub #550 |  |
| MOR-221 | open | 3 | defect | Server-side JavaScript: small differences to mongod left after #550 | S | GitHub #550 |  |
| MOR-222 | open | 3 | infrastructure | Tests: election tests still use fixed ports | S |  |  |
| MOR-231 | open | 3 | cleanup | Tests: replace the remaining sleep and assert pairs with condition waits | M |  |  |
| MOR-233 | open | 3 | cleanup | One place that formats and parses the change stream resume token | S |  |  |
| MOR-234 | open | 3 | defect | InMemoryDriver: the insert and the replace path store the same document with another field order | S |  |  |
| MOR-235 | open | 3 | clarification | Decide the stored form of java.sql.Timestamp: a long (mapper) or a BSON date (raw map) | S |  | MOR-124 |
| MOR-260 | open | 3 | defect | InMemoryDriver: the default collation of a collection applies to no query or index | M |  |  |
| MOR-261 | open | 3 | implementation | InMemoryDriver: $sampleRate is not implemented | S |  |  |
| MOR-283 | open | 3 | defect | InMemoryDriver: small differences of updates to mongod, found by comparing 105 probes | M |  |  |
| MOR-001 | done | 1 | analysis | Decide the serialisation approach for update operator maps (options A to E) | S |  |  |
| MOR-002 | done | 1 | defect | Option B: marshal every operator map in Query.findOneAndUpdate | M |  | MOR-001 |
| MOR-003 | done | 1 | defect | findOneAndUpdate with a compound filter and upsert collides on _id (code 66) | S |  |  |
| MOR-004 | done | 1 | defect | MorphiumBase.currentDate sends $set: {$currentDate: ...} and fails silently | S |  |  |
| MOR-006 | done | 1 | implementation | Option A core: mapper-aware update builder (set, setOnInsert, inc, unset) with findOneAndUpdate terminal | L |  | MOR-001, MOR-002 |
| MOR-027 | done | 1 | documentation | Documentation page: raw commands, embedded objects and lifecycle contract | S |  |  |
| MOR-028 | done | 1 | infrastructure | Contract tests InMem vs real MongoDB for all update paths | M |  |  |
| MOR-030 | done | 1 | defect | InMemoryDriver: honour the filter in conditional upsert and raise E11000 | M |  |  |
| MOR-059 | done | 1 | defect | Query, entity and bulk write paths swallow the writeErrors of the update reply | M |  |  |
| MOR-116 | done | 1 | implementation | Quarkus extension and showcase on Quarkus 4.0.1 | M |  |  |
| MOR-128 | done | 1 | defect | java.time in raw maps: on a shared driver the Morphium instance that was created last decides for all | S |  |  |
| MOR-129 | done | 1 | defect | Query.findOneAndUpdate(Map) with one argument and Query.findOneAndDelete() swallow a failed command and return null | S |  |  |
| MOR-130 | done | 1 | documentation | Migration page 6 to 7: an Instant is a BSON date only with useBsonDateForJavaTime, old short documents, BigDecimal in update maps | S |  |  |
| MOR-131 | done | 1 | infrastructure | CI runs the value parity matrix and the value tests against a real MongoDB | S |  |  |
| MOR-150 | done | 1 | defect | A primitive short field cannot read a document that 6.x wrote | S |  |  |
| MOR-187 | done | 1 | defect | CI: StoredFormEntryPointsTest watch test fails on the standalone MongoDB of the value step | S |  |  |
| MOR-224 | done | 1 | defect | Eight PoppyDB test classes are disabled as flaky and run in no full run; two of them fail when they are run | L |  |  |
| MOR-226 | done | 1 | defect | DumpGuardTest fails under load: it looks for a gap between two dumps that does not exist | S |  |  |
| MOR-279 | done | 1 | implementation | Retryable writes, client half: lsid pool, txnNumber on single-document writes, one retry after a lost reply | L | GitHub #568 | MOR-278 |
| MOR-005 | done | 2 | verification | Audit Query.set/inc/push write paths for swallowed writeErrors and missing name translation | S |  |  |
| MOR-007 | done | 2 | implementation | Option A extension: min, max, mul, rename, currentDate, addToSet/push with each | M |  | MOR-006 |
| MOR-008 | done | 2 | implementation | Options object for findAndModify and a defined result for upsert without returnNew | S |  | MOR-006 |
| MOR-009 | done | 2 | implementation | Lifecycle handling in the builder: @LastChange, @CreationTime, @Version | M |  | MOR-006 |
| MOR-010 | done | 2 | implementation | Typed duplicate-key exception and typed result for a lost conditional upsert | M |  | MOR-006 |
| MOR-014 | done | 2 | implementation | Option E: startup guard for @Embedded under @Entity(translateCamelCase=false) | S |  | MOR-001 |
| MOR-017 | done | 2 | implementation | Jakarta Data: JDQL DELETE FROM | M |  |  |
| MOR-018 | done | 2 | implementation | Jakarta Data: JDQL UPDATE ... SET ... WHERE as one atomic update | L |  | MOR-006, MOR-007 |
| MOR-019 | done | 2 | defect | Jakarta Data: reject unsupported @Find/@Delete parameter styles at build time | S |  |  |
| MOR-021 | done | 2 | implementation | Morphium extension: atomic update and find-and-modify repository annotations | L |  | MOR-008, MOR-010 |
| MOR-024 | done | 2 | defect | Jakarta Data: support ordinal parameters (?1) in @Query | S |  |  |
| MOR-025 | done | 2 | defect | Jakarta Data: @Update is not atomic and throws IllegalStateException | M |  |  |
| MOR-026 | done | 2 | infrastructure | Run the Jakarta Data TCK against morphium-jakarta-data | M |  |  |
| MOR-029 | done | 2 | defect | InMemoryDriver: reject values BsonEncoder cannot encode | M |  |  |
| MOR-031 | done | 2 | implementation | Quarkus: Micrometer / OpenTelemetry metrics for pool and update paths | M |  |  |
| MOR-034 | done | 2 | implementation | Quarkus testing module: real MongoDB test resource, data reset and fixtures | M |  |  |
| MOR-036 | done | 2 | verification | Re-run the reproduction on other topologies and server versions | S |  |  |
| MOR-037 | done | 2 | defect | Morphium.simplifyQueryObject loses predicates for repeated operator keys | S |  |  |
| MOR-040 | done | 2 | defect | fieldNameCache: inner HashMap is not thread safe | S |  |  |
| MOR-041 | done | 2 | implementation | Key translation for operator maps in findOneAndUpdate | M |  | MOR-002 |
| MOR-043 | done | 2 | defect | Query.f should resolve field paths with resolveFieldPath | M |  | MOR-041 |
| MOR-046 | done | 2 | defect | BufferedMorphiumWriterImpl does not marshal update values and emits push for a pull of a list | M |  | MOR-042 |
| MOR-050 | done | 2 | implementation | Update builder: updateOne, updateMany and UpdateResult | M |  | MOR-006 |
| MOR-053 | done | 2 | defect | InMemoryDriver: type checks of the update operators ($inc, $mul, $push, $addToSet, $pull, $pop) | M |  |  |
| MOR-054 | done | 2 | defect | InMemoryDriver: validate the shape of an update document (unknown operator, mixed fields, _id, names) | S |  |  |
| MOR-055 | done | 2 | defect | InMemoryDriver: number and BSON comparison semantics of $inc, $mul, $min, $max and $addToSet | M |  |  |
| MOR-058 | done | 2 | defect | InMemoryDriver: findAndModify does not reject what the update command rejects | S |  |  |
| MOR-060 | done | 2 | defect | Write paths that write the Java field name: inc/dec with a Map and dotted paths through embedded documents | S |  |  |
| MOR-062 | done | 2 | defect | Morphium.dec(Query, Map) and dec(Map, Query) increment instead of decrement | S |  |  |
| MOR-063 | done | 2 | defect | quarkus-morphium migration lock: recognise a held lock by isDuplicateKey() | S |  |  |
| MOR-064 | done | 2 | defect | store() of an existing entity swallows a rejected update (StoreMongoCommand) | M |  |  |
| MOR-067 | done | 2 | defect | Query.toQueryObject puts the or queries into the $nor list when both are used | S |  |  |
| MOR-068 | done | 2 | defect | SingleMongoConnectDriver: cannot connect to a standalone server, and a rejected bulk request keeps its only connection | S |  |  |
| MOR-069 | done | 2 | defect | PoppyDB: the update fast path reports every error as 11000 and ignores the ordered flag | S |  |  |
| MOR-076 | done | 2 | defect | Jakarta Data: derived queries without By (countAll and similar) are unsupported | S |  |  |
| MOR-077 | done | 2 | verification | Jakarta Data: repositories without a single primary entity are unsupported | M |  |  |
| MOR-078 | done | 2 | defect | A char or Character field cannot be read back | S |  |  |
| MOR-079 | done | 2 | defect | Jakarta Data: findFirstBy and findFirstNBy are unsupported | S |  |  |
| MOR-080 | done | 2 | defect | Jakarta Data: a repository method that returns an array of the entity is unsupported | S |  |  |
| MOR-081 | done | 2 | defect | Jakarta Data: the static order comes first, and every dynamic Sort, Sort... and Order counts | S |  |  |
| MOR-082 | done | 2 | defect | Jakarta Data: JDQL — AND binds stronger than OR, literals are text, NOT before BETWEEN/IN/LIKE, IN lists of literals | S |  |  |
| MOR-083 | done | 2 | defect | Jakarta Data: SELECT field answers the values of the field when the method returns them | S |  |  |
| MOR-084 | done | 2 | defect | A short or Short field is stored as a number, not as a Java-serialization blob | S |  |  |
| MOR-085 | done | 2 | defect | InMemoryDriver: a missing value or null sorts last when descending | S |  |  |
| MOR-086 | done | 2 | defect | Jakarta Data: a derived query may return a CursoredPage, one cursor paging for all four callers | S |  |  |
| MOR-087 | done | 2 | defect | Jakarta Data: the keyset of a cursored @Query includes the dynamic sorts | S |  |  |
| MOR-088 | done | 2 | defect | Jakarta Data: COUNT(THIS) is the keyword in any case | S |  |  |
| MOR-089 | done | 2 | defect | Jakarta Data: a one-character string literal compares with a char field as the character | S |  |  |
| MOR-090 | done | 2 | defect | Jakarta Data: an enum in Not, In, NotIn and range operators of a derived query is its name | S |  |  |
| MOR-091 | done | 2 | defect | Jakarta Data: several ORs in one query narrow each other | S |  |  |
| MOR-093 | done | 2 | implementation | Enums can be stored by their ordinal: @Enumerated and an opt-in setting | M |  |  |
| MOR-094 | done | 2 | documentation | README: the Jakarta Data TCK result and our modules added to the entry page, release history of 6.2 and older moved out | S |  |  |
| MOR-095 | done | 2 | verification | Verification: the showcase against this version, and two findings (scram-client pinned by the Quarkus BOM, no LICENSE file) | S |  |  |
| MOR-096 | done | 2 | infrastructure | Quarkus extension: build and test against Quarkus 3.40.1 (was 3.32.3) | S |  |  |
| MOR-099 | done | 2 | implementation | LeaseManager: a key other than the @Id, a fencing token, a generated _id, an acquisition time and renew | M |  |  |
| MOR-102 | done | 2 | implementation | Release 7.0: remove the global raiseOnWriteErrors switch and bring the version statements of our changes in line | S |  |  |
| MOR-119 | done | 2 | defect | JDQL: an unquoted enum constant in a condition (status = PENDING) is accepted again | S |  |  |
| MOR-120 | done | 2 | defect | java.time values in hand-built maps are stored and compared like the same value through the mapper | M |  |  |
| MOR-121 | done | 2 | implementation | Value parity matrix: every value type, written and asked for by every way, on every driver | M |  |  |
| MOR-132 | done | 2 | defect | Jakarta Data: a derived query with a String for a MorphiumId field finds nothing on MongoDB | S |  |  |
| MOR-133 | done | 2 | defect | Regular expression flags are lost: BsonEncoder writes one flag at most, Query.matches(Pattern) knows two | S |  |  |
| MOR-134 | done | 2 | defect | A list element of a custom-mapped type without class_name is read back as a Map | M |  |  |
| MOR-135 | done | 2 | infrastructure | Version differential: the previous release and the candidate answer the same generated inputs and read the same data | M |  |  |
| MOR-136 | done | 2 | verification | Value parity matrix for the Jakarta Data ways: derived query, JDQL parameter, JDQL literal | M |  |  |
| MOR-137 | done | 2 | defect | InMemoryDriver: a byte[] is found only by the same array object | S |  |  |
| MOR-138 | done | 2 | clarification | Decide: a read that fails raises in 7.0 or in the next major (#211) | S |  |  |
| MOR-139 | done | 2 | defect | Read side fail-open: Query.countAll() answers 0 for a command that failed, and the InMemoryDriver accepts a filter the wire encoder refuses | S |  | MOR-138 |
| MOR-140 | done | 2 | clarification | Decide: is a BigDecimal stored as a double the contract of 7.0, or a defect (blocks MOR-122) | S |  |  |
| MOR-141 | done | 2 | clarification | Decide: may the InMemoryDriver change what it stores inside 7.x (blocks MOR-127) | S |  |  |
| MOR-151 | done | 2 | defect | InMemoryDriver: a sort over a sub-document and a number raises a ClassCastException | S |  |  |
| MOR-152 | done | 2 | defect | BsonDecoder returns a BSON timestamp as a Long, so PoppyDB stores and sorts it as a number | M | GitHub #576 |  |
| MOR-155 | done | 2 | defect | InMemoryDriver: commands that answer differently from mongod (createIndexes, distinct, $literal, aggregation $match) | M | GitHub #584 |  |
| MOR-157 | done | 2 | defect | Failures that are still swallowed: aggregate with a callback, complexQueryOne, messaging reread, two mappers | M |  |  |
| MOR-159 | done | 2 | defect | Settings: equals answers true early, encryptionSettings are not read from properties or JSON, documentation names a method that does not exist | M | GitHub #577 |  |
| MOR-160 | done | 2 | defect | Mappers: a cast to Long fails for an int32 | M | GitHub #578 |  |
| MOR-161 | done | 2 | implementation | InMemoryDriver: a find by _id is a collection scan, and a one-sided range with sort and limit collects the whole index tail | M |  |  |
| MOR-162 | done | 2 | verification | BsonEncoder: check the per-class cache of requireEncodable, the length of a MongoJSScript with scope, enum toString() against name() | S |  |  |
| MOR-173 | done | 2 | defect | A Short in a List or in a Map<String, Object> is stored as {value: 7}, and the form 6.x wrote is refused on read | M |  |  |
| MOR-175 | done | 2 | clarification | Decide the remaining UNREVIEWED rows of the version differential: created >= 2, and the pushed Instant that eq does not find | S |  |  |
| MOR-176 | done | 2 | defect | IdCacheTest is flaky: the buffered writer clears the cache after the test has cached its query | S |  |  |
| MOR-177 | done | 2 | defect | Buffered store() of an existing entity maps the fields by hand instead of through the object mapper | M |  |  |
| MOR-179 | done | 2 | defect | InMemoryDriver: $pull with an operator condition removes nothing from a list of wrapped elements | S |  |  |
| MOR-181 | done | 2 | defect | PoppyDB RS: a secondary that loses the resume window replays the bulk load so slowly that writes with w:all time out | M |  |  |
| MOR-182 | done | 2 | defect | AggregationCountTest is flaky on the MongoDB replica set: the aggregation sees 489 of 1000 documents right after the insert returned | M |  |  |
| MOR-184 | done | 2 | defect | Buffered writer: @Version is written as a plain field and store(T) sets no auto values | M |  |  |
| MOR-185 | done | 2 | defect | Buffered writer: isNew is decided on the default collection, and store(List) collapses equal entities | S |  |  |
| MOR-188 | done | 2 | defect | Direct writer: store(List) calls the post store listeners with isNew true for every entity and twice for updated ones | M |  |  |
| MOR-190 | done | 2 | defect | Morphium.saveList with a collection and no callback seems to log and swallow the exception of the writer | S |  |  |
| MOR-192 | done | 2 | defect | Morphium.store(List, String, callback) hands the whole list to the writer of the first element | S |  |  |
| MOR-196 | done | 2 | defect | InMemoryDriver: an index lookup ignores the collation, so a case-insensitive equality on an indexed String loses matches | M |  |  |
| MOR-197 | done | 2 | defect | InMemoryDriver: what still ignores or breaks on a collation (distinct values, the mapReduce command, a typed Collation with a strength, locale simple) | M |  |  |
| MOR-200 | done | 2 | defect | The query cache key does not contain the collation: two queries that differ only in their collation share a cache entry | S |  |  |
| MOR-202 | done | 2 | defect | No read-your-writes on a MongoDB replica set with the defaults: WAIT_FOR_ALL_SLAVES acknowledges without j, the entity reads with read concern majority | M |  |  |
| MOR-203 | done | 2 | defect | Read cache: get() and asList() share a cache key, but get() caches a one-element list | S |  |  |
| MOR-207 | done | 2 | defect | Read cache: isCached() followed by getFromCache() returns null when another thread clears the cache in between | M |  |  |
| MOR-212 | done | 2 | defect | PoppyDB election: after a priority takeover the lower-priority node wins the next term 235 ms later | M | GitHub #575 |  |
| MOR-213 | done | 2 | defect | PoppyDB tests pick a free port by closing a ServerSocket and binding later: "Address already in use" under load | M |  |  |
| MOR-217 | done | 2 | defect | PoppyDB does not exit on SIGTERM: shutdown() waits forever for the worker event loop group | M | GitHub #574 |  |
| MOR-225 | done | 2 | infrastructure | No build checks that a Quarkus application with morphium still builds as a native image | M |  |  |
| MOR-227 | done | 2 | defect | JDQL: >, >=, < and <= with the literal true compare with null | S |  | MOR-174 |
| MOR-282 | done | 2 | defect | Query.f() drops the segments of a path behind a Java array | S |  |  |
| MOR-011 | done | 3 | implementation | Typed lease / try-acquire primitive | M |  | MOR-010 |
| MOR-012 | done | 3 | implementation | Builder accepts type-safe field references | M |  | MOR-006 |
| MOR-013 | done | 3 | implementation | findOneAndUpdate(Map) accepts a plain field map (auto $set) | S |  | MOR-002 |
| MOR-016 | done | 3 | implementation | Migration tooling for changed key names | M |  | MOR-015 |
| MOR-022 | done | 3 | implementation | Jakarta Data: derived update methods (updateByX) | M |  | MOR-006 |
| MOR-023 | done | 3 | verification | Verify which Jakarta Data providers implement the 1.1 features | S |  |  |
| MOR-032 | done | 3 | implementation | Quarkus: named Morphium instances | M |  |  |
| MOR-033 | done | 3 | implementation | Quarkus: CDI integration for Morphium messaging | M |  |  |
| MOR-035 | done | 3 | implementation | Records and value objects in the mapper | L |  |  |
| MOR-038 | done | 3 | defect | Replacement documents, findOneAndUpdateEnums and Expr values still fail with POJOs in update maps | M |  | MOR-002 |
| MOR-039 | done | 3 | documentation | Document pitfalls of update maps: $pull condition keys and mixed element shapes | S |  | MOR-027 |
| MOR-042 | done | 3 | implementation | Writer path: marshal values with the shared update-value walk and use one convention for single values | L |  | MOR-002 |
| MOR-044 | done | 3 | defect | Version annotation with fieldName: store and filter disagree on the stored name | S |  |  |
| MOR-045 | done | 3 | defect | Update documents: a String value for _id of a MorphiumId entity is not coerced | S |  | MOR-041 |
| MOR-047 | done | 3 | defect | MorphiumBulkContext.createUpdateRequest does not marshal update values | S |  | MOR-042 |
| MOR-048 | done | 3 | defect | MorphiumBase.setEnum looks the value up by the map value instead of the key | S |  |  |
| MOR-049 | done | 3 | implementation | Writer path has no guard for @Reference and @Encrypted fields | M |  | MOR-042 |
| MOR-051 | done | 3 | defect | InMemoryDriver: reject path conflicts in update documents like MongoDB | S |  |  |
| MOR-052 | done | 3 | defect | updateLastAccess writes the untranslated Java field name | S |  |  |
| MOR-056 | done | 3 | defect | InMemoryDriver: upsert seeds the equalities of a single-branch $or | S |  |  |
| MOR-057 | done | 3 | defect | InMemoryDriver: an inserted document is stored by reference | S |  |  |
| MOR-061 | done | 3 | defect | Query.dec(field, Integer) turns an int counter into a double | S |  |  |
| MOR-065 | done | 3 | defect | Delete paths ignore the writeErrors of the delete reply | S |  |  |
| MOR-070 | done | 3 | defect | PoppyDB: the delete fast path swallows errors | S |  |  |
| MOR-071 | done | 3 | defect | Query.set and findOneAndUpdate(Map) maintain neither @Version nor a field-only @LastChange | S |  |  |
| MOR-072 | done | 3 | defect | The update builder, findOneAndUpdate(Map), updateOne and updateMany fire no storage-listener update events | M |  |  |
| MOR-073 | done | 3 | defect | Query.push, pull and addToSet fire the update events twice, and the post event is always PUSH | S |  |  |
| MOR-074 | done | 3 | verification | MorphiumMigrationTest (2) and MultithreaddedMessagingTests (1) fail on this machine, with and without the latest changes | S |  |  |
| MOR-075 | done | 3 | defect | JdqlParser accepts an operand that is neither a parameter nor a literal | S |  |  |
| MOR-092 | done | 3 | defect | Jakarta Data: IgnoreCase before Between, NotIn and the comparison operators | M |  |  |
| MOR-097 | done | 3 | defect | InMemoryDriver: $inc, $mul and $currentDate below a scalar value are applied instead of rejected (PathNotViable) | S |  |  |
| MOR-098 | done | 3 | defect | InMemoryDriver: a unique index on an array field is not enforced per element (multikey unique index) | M |  |  |
| MOR-100 | done | 3 | documentation | Documentation: conditional single-document writes as the pattern behind leases, claims, idempotency keys and optimistic locks | S |  |  |
| MOR-101 | done | 3 | analysis | WorkClaim: a recipe for claiming a unit of work (state, allowed from-states, visibility timeout, attempts) | S |  |  |
| MOR-103 | done | 3 | defect | Writer path: guard the numeric operators on an @Encrypted field | S |  |  |
| MOR-105 | done | 3 | cleanup | Derived update: the messages of the spec check name the method, not @AtomicUpdate | S |  |  |
| MOR-106 | done | 3 | verification | PooledDriver: re-check the write that fails after stop/start of the only replica set member | S | GitHub #487 |  |
| MOR-108 | done | 3 | defect | Quarkus: MorphiumMigrationTest heartbeat tests are timing sensitive | S |  |  |
| MOR-110 | done | 3 | defect | PoppyDB: an unknown hint is accepted and ignored, mongod rejects it | M | GitHub #584 |  |
| MOR-111 | done | 3 | defect | Messaging without a journal: MsgLock asks for waitForJournalCommit | S |  |  |
| MOR-113 | done | 3 | implementation | The showcase application becomes an optional module of the repository | M |  |  |
| MOR-115 | done | 3 | documentation | Showcase: the pages say what holds for 7.0, a page for atomic updates, a migration page 6 to 7 | M |  |  |
| MOR-122 | done | 3 | defect | BigDecimal: the mapper stores a double, a raw map a Decimal128 | M |  | MOR-140 |
| MOR-124 | done | 3 | defect | java.sql.Timestamp: the mapper stores a long, a raw map a date | S |  |  |
| MOR-125 | done | 3 | defect | Custom-mapped values in a list and in a Map<String, Object> cannot be found by their value | M |  |  |
| MOR-126 | done | 3 | defect | Values that cannot be found by value or read back: @Embedded equality, BigInteger, Calendar | M |  |  |
| MOR-127 | done | 3 | defect | InMemoryDriver stores and compares live Java objects where the wire driver stores the encoded form (#336) | L |  | MOR-137, MOR-141 |
| MOR-142 | done | 3 | defect | InMemoryDriver: a sub-document is equal whatever its key order, and ranges on sub-documents differ from mongod | M | GitHub #584 |  |
| MOR-143 | done | 3 | defect | InMemoryDriver: a Decimal128 and a double are not compared by value | S | GitHub #584 |  |
| MOR-144 | done | 3 | defect | InMemoryDriver: a String filter matches a stored ObjectId, and a range on an ObjectId finds nothing | S | GitHub #584 |  |
| MOR-147 | done | 3 | defect | An Optional field is refused by the driver with Error sending Request instead of by the mapper with the field | S |  |  |
| MOR-148 | done | 3 | defect | driverSettings().setUuidRepresentation(...) has no effect | S | GitHub #582 |  |
| MOR-153 | done | 3 | defect | PoppyDB: malformed wire messages get no answer, and the InvalidBSON answer may never reach the client | M |  |  |
| MOR-154 | done | 3 | defect | PoppyDB and the InMemoryDriver accept an unknown collation locale | S | GitHub #584 |  |
| MOR-156 | done | 3 | defect | Regular expressions and array ranges: remaining differences between the InMemoryDriver and mongod | M | GitHub #584 |  |
| MOR-163 | done | 3 | defect | PoppyDB: dropCollection through Morphium did not drop, role documents differ between primary and secondary | M |  |  |
| MOR-166 | done | 3 | defect | PoppyDB error answers: no codeName, and an uncoded engine failure from a compressing client is labelled as a decompression failure | S |  |  |
| MOR-167 | done | 3 | defect | Expr.allElementsTrue treats its one array argument as a single boolean operand | S | GitHub #584 |  |
| MOR-168 | done | 3 | defect | Expr.avg and Expr.sum with one operand answer another type than mongod | S | GitHub #584 |  |
| MOR-169 | done | 3 | defect | JDQL: an integer literal beyond the range of a long is refused, also for a BigInteger field | S |  |  |
| MOR-170 | done | 3 | defect | JDQL: a fraction literal without a suffix is not brought to the type of a Float field | S |  |  |
| MOR-171 | done | 3 | defect | JDQL: an enum constant as a literal for a List<Enum> field is refused (bare) or finds nothing (qualified) | S |  |  |
| MOR-172 | done | 3 | defect | Jakarta Data: a derived method that names a path into an embedded object or a map returns nothing, without an error | M | GitHub #695 |  |
| MOR-174 | done | 3 | defect | JDQL: the boolean literal true is refused in IN, BETWEEN and LIKE | S |  |  |
| MOR-178 | done | 3 | defect | @Encrypted: a Short field cannot be read back, a List<Short> comes back as raw JSON values | S |  |  |
| MOR-180 | done | 3 | defect | JavaSerialization.read sets no array or size limits: a blob can declare a huge primitive array | S |  |  |
| MOR-183 | done | 3 | defect | InMemoryDriver: $pull with a top-level $elemMatch removes document elements, mongod does not | S | GitHub #584 |  |
| MOR-186 | done | 3 | implementation | Reading a document with a wrong stored form fails without naming the field | M |  |  |
| MOR-189 | done | 3 | defect | Buffered writer: set and updateUsingFields do not set @LastChange, the direct writer does | S | GitHub #583 |  |
| MOR-193 | done | 3 | defect | Direct insert(List) reports isNew false for a preset id and calls onOperationSucceeded once per class | S |  |  |
| MOR-195 | done | 3 | defect | PoppyDB flow control measures bytes only: small events reach the event cap of a replication cursor before the writers are braked | M |  | MOR-181 |
| MOR-201 | done | 3 | defect | InMemoryDriver: distinct merges sub-documents with another key order and keeps 1, 1L and 1.0 apart; the mapReduce command ignores its limit | S | GitHub #584 |  |
| MOR-204 | done | 3 | defect | Read cache: the cache key loses value types, eq("1") and eq(1) share an entry | S | GitHub #579 |  |
| MOR-205 | done | 3 | defect | Read cache: overrideDB is not part of the cache key, and Query.getFindCmd() ignores it | S | GitHub #580 |  |
| MOR-206 | done | 3 | defect | Read cache: asMapList() entries live under Map.class and are never cleared by clearCachefor(entity) | S |  |  |
| MOR-208 | done | 3 | defect | CacheHousekeeper: one cached asMapList() result aborts the whole expiry pass | S |  | MOR-206 |
| MOR-210 | done | 3 | defect | An entity field of the type org.bson.types.ObjectId cannot be stored or read | M | GitHub #581 |  |
| MOR-214 | done | 3 | defect | Dump files of databases whose names differ only by case or Unicode normalization overwrite each other | M |  |  |
| MOR-215 | done | 3 | defect | Wire compression: hello advertises snappy and zlib whatever is configured, and the driver compresses without looking at what the server accepted | M |  |  |
| MOR-216 | done | 3 | defect | SingleMongoConnectDriver and ElectionNetworkClient: two lifecycle gaps left by GitHub #502 | S |  |  |
| MOR-218 | done | 3 | defect | JMS adapter: sends with a Map, byte[] or Serializable body send nothing, most setProperty overloads drop the value, setJMSExpiration looks reversed | M | GitHub #573 |  |
| MOR-223 | done | 3 | cleanup | Wire protocol: small leftovers of the nesting limit | S | GitHub #585 |  |
| MOR-228 | done | 3 | defect | InMemoryDriver expressions: $add with a null operand and $arrayElemAt with a negative index | S |  | MOR-155 |
| MOR-229 | done | 3 | implementation | InMemoryDriver: _id with an operator map ($in, $eq, a range) is a collection scan when only the _id index exists | S |  | MOR-161 |
| MOR-230 | done | 3 | defect | Native image: zstd-jni builds but cannot be used (UnsatisfiedLinkError at the first call) | M |  | MOR-225 |
| MOR-236 | done | 3 | defect | Jakarta Data: @Find/@Delete parameter names and @By with _ do not resolve a path | S |  |  |
| MOR-237 | done | 3 | defect | JDQL: a path behind a list or map is sent untranslated and finds nothing | S |  |  |
| MOR-238 | done | 3 | defect | JDQL: refuse a literal that the field can never equal | S |  |  |
| MOR-270 | done | 3 | defect | Ranges on list members and map values of custom mapped types see one stored form only | M |  |  |
| MOR-271 | done | 3 | defect | InMemoryDriver: an update without upsert that matches nothing creates the database | S |  |  |
| MOR-273 | done | 3 | defect | An @Entity record with an @Id cannot be read back | S |  |  |
| MOR-274 | done | 3 | defect | InMemoryDriver: explain of a delete, update, findAndModify, distinct, aggregate or mapReduce ignores its filter | S | GitHub #584 |  |
| MOR-275 | done | 3 | defect | InMemoryDriver: $unionWith is not executed, and Aggregator.unionWith(Aggregator) names the wrong collection | S | GitHub #337 |  |
| MOR-276 | done | 3 | defect | InMemoryDriver: pipeline-style updates (u as an array) and findAndModify pipeline; mongod-shaped errors for a wrong update or query | M | GitHub #399 |  |
| MOR-277 | done | 3 | defect | InMemoryDriver: count and countDocuments copy every matching document | S | GitHub #355 |  |
| MOR-278 | done | 3 | implementation | PoppyDB: result ledger (lsid, txnNumber) -> reply, a retryable write runs once | M | GitHub #568 |  |
| MOR-284 | done | 3 | defect | InMemoryDriver: an aggregation that starts with $group copies the whole collection first | M | GitHub #355 |  |

## Details

### MOR-001 Decide the serialisation approach for update operator maps (options A to E)

Status **done**, priority 1, type analysis, effort S

Compare options A (mapper-aware update builder), B (marshal operator maps in findOneAndUpdate), C (POJO fallback hook in BsonEncoder), D (embedded inherits translateCamelCase) and E (startup guard) using the reproduced results. Expected outcome: B as immediate fix, A as target API, E as guard, D only as opt-in tri-state, C rejected or deferred (driver layer would depend on the mapper, InMemoryDriver would still differ). Record the decision as a short ADR-style note in docs/research/ and adjust the dependent tasks. Also consider that no other client makes embedded naming depend on the owner (other-clients.md pattern 15) and that Spring maps update documents idempotently (pattern 4).

Evidence: docs/research/serialisation-decision.md: verdicts for options A-E, each naming its task.

Acceptance:

- A decision note in docs/research/ lists each option with the evidence from reproduction-results.md (hypotheses 1, 2, 4) and a verdict (adopt / opt-in / reject)
- Every verdict names the ledger task that implements it or states that none is planned

Source: docs/research/reproduction-results.md, docs/research/other-clients.md, docs/research/reproduction-results.md (serialisation analysis)

Commits: ee834df0a

### MOR-002 Option B: marshal every operator map in Query.findOneAndUpdate

Status **done**, priority 1, type defect, effort M

Query.findOneAndUpdate(Map, upsert, returnNew) hands the raw map to FindAndModifyMongoCommand; an @Embedded POJO in a List, Set, array, single value, Map or Map-in-Map fails client-side with 'Unhandled Data type' (hypothesis 1 confirmed). Marshal the values of every operator map ($set, $setOnInsert, $inc, $addToSet, $push, ...) through the mapper and translate field names. Make MorphiumWriterImpl.marshallIfNecessary handle any Iterable, array and nested Map; this also fixes Query.set with a Set, an array or a Map-in-Map (same hole, reproduced). Expose ObjectMapperImpl.marshallIfNecessary on MorphiumObjectMapper if that is the clean way. Marshalling must be idempotent for already serialised documents (Spring UpdateMapper pattern); watch class_name on non-polymorphic embeddeds. Scope of this task is values only (PR 1 of 3): key translation is MOR-041 and the writer path is MOR-042. The new mapper method is abstract on the interface, @Reference targets are not serialised inline, and the fieldNameCache inner map is made thread safe (MOR-040).

Evidence: PojoInSetOperatorReproductionTest.rawPojoShapesInSet flipped (6 shapes, both drivers); UpdateValueMarshallingTest 28 invocations on PooledDriver (mongo:8, v8.3.11) and InMemoryDriver, 0 failures, 1 skipped (replacement document on InMem, GitHub #399); regression subset of 32 classes: 523 tests on Mongo + InMem and 353 on InMem, only ReferenceCascadeTest fails (Byte Buddy does not support Java 25, the JDK used for the run; unrelated). Acceptance 'Query.set with a Set' moved to MOR-042.

Acceptance:

- PojoInSetOperatorReproductionTest assertions are flipped to the positive expectation for List, Set, array, single value, Map and Map-in-Map on a real MongoDB and on the InMemoryDriver
- A test passes the output of mapper.serialize() through the new path and the stored document is unchanged (double marshalling is stable)
- No class_name is added to non-polymorphic embedded elements beyond the existing serializeIterable behaviour, documented by a test
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-001

Source: docs/research/reproduction-results.md hypothesis 1, docs/research/reproduction-results.md (serialisation analysis)

Commits: c884c64a4

### MOR-003 findOneAndUpdate with a compound filter and upsert collides on _id (code 66)

Status **done**, priority 1, type defect, effort S

addGeneratedIdOnInsertIfNeeded only looks for _id at the top level of the filter. A compound filter (_id = X AND (a OR b)) is wrapped in $and, so a generated _id is added via $setOnInsert and MongoDB rejects the first insert with code 66 ('would modify the immutable field _id'). The InMemoryDriver silently stores the document under the generated id and inserts another document on every call. Found by the reproduction. A probe on a real MongoDB showed that the server seeds _id from an equality on _id reachable through $and and single-branch $or, from a one-element $in, and from a dotted _id.x key.

Evidence: UpsertFilterInspectorTest 10 tests; ConditionalUpsertReproductionTest.conditionalUpsertViaQueryKeepsFilterId and FindOneAndUpdateCompoundFilterUpsertTest (first acquire inserts under the filter id, held lease gives E11000 on a real MongoDB, 8 contenders: exactly one winner) green on mongo:8 and InMem. Rule derived from the server probe docs/research/upsert-id-seeding-probe.md; multi-branch $or stays out of scope because the server does not seed there.

Acceptance:

- An upsert whose filter contains an equality on _id reachable through $and or a single-branch $or, a one-element $in, or a dotted _id.x key inserts the document with the _id from the filter, on a real MongoDB
- Filters that the server does not seed from (multi-valued $in, multi-branch $or, range operators, regex, $nor) still receive the generated _id and insert without error
- ConditionalUpsertReproductionTest.conditionalUpsertViaQueryGeneratesConflictingId is flipped accordingly

Source: docs/research/reproduction-results.md hypothesis 5, docs/research/upsert-id-seeding-probe.md

Commits: c884c64a4, 2ab9da751

### MOR-004 MorphiumBase.currentDate sends $set: {$currentDate: ...} and fails silently

Status **done**, priority 1, type defect, effort S

currentDate(query, field, upsert, multiple) delegates to set(...), so the wire command is {"$set":{"$currentDate":{"lastSeen":1}}}. MongoDB answers with code 52 in writeErrors (n=0) and NO exception is thrown; the field is unchanged. The InMemoryDriver reports n=1, nModified=1 and changes nothing. Send a real $currentDate operator (raw $currentDate through findOneAndUpdate and the bulk addCurrentDateRequest already work). Both enum and String overloads. Related: the silent writeErrors are covered by MOR-005.

Evidence: CurrentDateReproductionTest flipped and extended (12 invocations: field name, enum, upsert that inserts, operator mixed with a plain field, operator only, $-prefixed field under $set), green on PooledDriver (mongo:8) and InMemoryDriver. Cause was twofold: the operator was nested under $set, and the value was the int 1, which MongoDB rejects for $currentDate; both fixed. The InMemoryDriver now rejects a $-prefixed field name under $set with code 52 (it still counts the matched document in n, MongoDB reports n=0). Regression: inmem package suite and the writer/mapper subset, 769 tests on the InMemoryDriver, 0 failures and 2 ReferenceCascadeTest errors (Byte Buddy does not support Java 25, the JDK of the run; unrelated); WriterPathWiringTest, WriterPathMarshallingTest and WriterMarshallingDifferentialTest green on a real MongoDB.

Acceptance:

- currentDate by field name and by enum updates the field on a real MongoDB and on the InMemoryDriver, with and without upsert
- The InMemoryDriver rejects a $currentDate nested under $set like MongoDB does (no false n=1)
- CurrentDateReproductionTest assertions are flipped to the positive expectation
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: docs/research/reproduction-results.md hypothesis 3

Commits: a4885dcfc

### MOR-005 Audit Query.set/inc/push write paths for swallowed writeErrors and missing name translation

Status **done**, priority 2, type verification, effort S

The currentDate reproduction shows that a writeErrors entry (code 52) does not raise an exception on the Query.set path. Check which update paths (set, inc, dec, push, pull, addToSet, unset, bulk) ignore writeErrors, and fix or file the confirmed ones. Also verify the unconfirmed claim that MorphiumWriter.inc(Query, Map) puts keys into $inc without field-name translation (MorphiumWriterImpl ~line 2025). Do not duplicate GitHub #408 (writeConcernError ignored); link it. Finding from MOR-042: MorphiumWriterImpl.inc(Query, Map) puts the keys of the map into $inc without name translation (around line 2025), unlike the single-field inc; verify with a test on a real MongoDB.

Evidence: WritePathAuditContractTest (4 tests, 7 invocations) and docs/research/audit-write-paths.md: 37 write paths of Query, Morphium and the bulk context measured on mongo:8 (v8.3.x, PooledDriver) for raising on a rejected write and for name translation, translation also on the InMemoryDriver. Result: only Morphium.inc(entity) and dec(entity) raise, every other path swallows the writeErrors (MOR-059, priority 1; GitHub #408 is the same family); Morphium.inc(Query, Map), inc(Map<Enum,Number>, Query) and dec(Query, Map) write the Java name, confirming the MOR-042 finding, and dotted paths through an embedded document are translated only in the first segment by Query.set, Query.inc and currentDate (MOR-060); dec with a Map increments (MOR-062); Query.dec(field, Integer) stores a double (MOR-061). Every no has a ledger task; the current behaviour is pinned in the test with the task id and UpdateContractLedgerTest fails when such a task is done. Not covered: writeConcernError (GitHub #408), the async callback variants (same implementation), the Morphium.set/store paths of whole entities, replica sets.

Acceptance:

- A table in docs/research/ lists each update path with: raises on writeErrors yes/no, translates field names yes/no, proven by a test on a real MongoDB
- Every 'no' has a fix task in the ledger or a fix in the same change

Source: docs/research/reproduction-results.md hypothesis 3, docs/research/jakarta-data-1.1.md section 4, GitHub #408

Commits: 0e83869cb

### MOR-006 Option A core: mapper-aware update builder (set, setOnInsert, inc, unset) with findOneAndUpdate terminal

Status **done**, priority 1, type implementation, effort L

Query.modify() returns an UpdateBuilder with set, setOnInsert, inc, unset and upsert and the terminal findOneAndUpdate(ReturnDocument). Each call is mapped immediately through the UpdateDocumentMapper (keys always translated with resolveFieldPath, values in the element form, @Reference and @Encrypted guards), merged per operator and checked for path conflicts. The terminal injects the @Version field (inc when the update modifies, setOnInsert when it only creates; an explicit touch wins; honours isAutoValuesEnabled), rejects an empty builder, setOnInsert without upsert, skip, limit, hint and projection, and runs the existing findOneAndUpdateMapped. Also in this task: arrayFilters support in FindAndModifyMongoCommand and InMemoryDriver.findAndOneAndUpdate, MorphiumDriverException.isDuplicateKey(), and an Instant spike for update documents on the InMemoryDriver. @LastChange and @CreationTime are not applied (MOR-009); updateOne, updateMany and UpdateResult are MOR-050.

Evidence: New: JavaTimeInUpdateDocumentTest 6 (the spike: an Instant in an update document was not readable on the InMemoryDriver, fixed by routing the java.time types through their mappers, shapes equal store() on both drivers), FindOneAndUpdateArrayFiltersAndSortTest 8 (6 failed before the arrayFilters wiring), UpdateOperationsTest 16, MorphiumDriverExceptionDuplicateKeyTest 4, ModifyLeaseAndCounterTest 32, ModifyValuesAndKeysTest 26, ModifyValidationTest 34; all green on PooledDriver (mongo:8, v8.3.11) and InMemoryDriver. Lease: first acquire under the filter _id, held lease isDuplicateKey on both drivers with the document untouched, 8 racing threads on a fresh and on an expired lease have exactly one winner, store() after a builder upsert works and a stale store() is rejected. Mutation check: with the version injection disabled 10 of the new tests fail. Regression subset (63 classes): 851 tests on the InMemoryDriver with 2 errors (ReferenceCascadeTest, Byte Buddy does not support Java 25, the JDK of the run); on a real MongoDB plus InMem 992 tests with ReferenceCascadeTest (4), ExclusiveMessageTests.exclusiveTest/exclusivityTest (fail identically on the commit before PR 3, see MOR-042), CoreFunctionalityTests.cachedObjectOperationsTest (timing, passes when repeated, see MOR-042) and WriterPathWiringTest.currentDateStillDoesNotSetTheField, which pinned the MOR-004 defect and was turned into the positive expectation. Not covered: updateOne/updateMany (MOR-050), @LastChange/@CreationTime (MOR-009), PoppyDB, SingleMongoConnectDriver, replica sets, the Quarkus and Spring modules.

Acceptance:

- A lease acquisition (conditional upsert) with Java field names, an Instant field and an @Version Long field works on a real MongoDB and on the InMemoryDriver: first acquire inserts under the filter _id, a held lease raises an exception for which isDuplicateKey() is true and leaves the document untouched, 8 racing threads have exactly one winner
- A counter with inc and upsert creates on insert and adds on update, 8 x 50 concurrent increments give 400
- Create-if-absent with setOnInsert never overwrites an existing document and does not bump its version
- A store() after a builder upsert does not hit a duplicate key, and a store() with a stale version after a builder update is rejected
- Embedded lists, sets, single values, maps, enums and Instant values need no manual conversion
- An empty builder, setOnInsert without upsert, conflicting paths, skip, limit, hint and projection are rejected before any command is sent and the document stays intact
- arrayFilters work with findOneAndUpdate on both drivers
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-001, MOR-002

Source: docs/research/plan-mor-001-002-003.md, docs/research/plan-mor-006.md

Commits: c84172c12, 3549acf79, 4e889b715, 792cc3924

### MOR-007 Option A extension: min, max, mul, rename, currentDate, addToSet/push with each

Status **done**, priority 2, type implementation, effort M

Close the update-operator gaps (no setOnInsert, no each, no min/max/mul/rename on Query) in the builder: typed min/max/mul/rename, a correct currentDate, addToSet(...).each(...) and push(...).each(...) (with PushOptions-like slice/sort/position). Today $each needs a hand-built Map and min/max/mul/rename only exist in the bulk context (MorphiumBulkContext).

Evidence: ModifyOperatorsTest (19 tests, 38 invocations) on mongo:8 and the InMemoryDriver, all reading the raw document: min, max and mul write the stored names and leave no stray field, min and max keep a value that is not beyond, max seeds a missing field and mul makes it 0, rename moves the stored field with both names translated, currentDate sets a BSON date (also in an upsert, also with the enum overload), push and pushEach store the same raw element as Query.push, pushEach with slice, position and sort (whole array and by a field of the elements) gives the arrays mongod gives, addToSetEach stores each element once and marshalled and recognises an element that store() wrote, the update document shows the operators, conflicts (push and addToSet on one field, min and set, a rename onto a set field or onto itself) are rejected at the call, and a max-only update bumps the version and the last change. Mutation check: with the old definition of a modifying operator the version test fails. The builder tests of earlier tasks (262 invocations) stay green. Regression: 1527 test methods (core and messaging) on the InMemoryDriver, all passed. Not covered: pull, pullAll and pop, $bit, array filters inside the builder, and the translation of the field names inside the sort of PushOptions (used as given, documented).

Acceptance:

- Each operator has a test on a real MongoDB that checks the stored document
- addToSet with each of embedded values stores each element once and marshalled
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-006

Source: docs/research/reproduction-results.md (update API gaps), docs/research/other-clients.md pattern 5

Commits: 4617f9763

### MOR-008 Options object for findAndModify and a defined result for upsert without returnNew

Status **done**, priority 2, type implementation, effort S

Replace findOneAndUpdate(Map, boolean upsert, boolean returnNew) by findOneAndUpdate(update, FindAndModifyOptions) with upsert, returnDocument(BEFORE/AFTER), sort, projection, arrayFilters, hint, collation, maxTime. Keep the old signature as a delegating overload. Document and define the result for an upsert that inserts with returnDocument BEFORE (null today, reproduced on both drivers). The arrayFilters wiring of FindAndModifyMongoCommand and InMemoryDriver.findAndOneAndUpdate is done by MOR-006; this task keeps the options object, projection and hint, which the InMemoryDriver currently drops in findAndModify (InMemoryDriver.java around line 4129).

Evidence: ModifyOptionsTest 34 invocations (17 tests, 2 skipped on the InMemoryDriver: unknown hint rejected, collation) and FindAndModifyOptionsTest 5, green on PooledDriver (mongo:8, v8.3.x) and InMemoryDriver: upsert with BEFORE returns null for an insert and the document for AFTER, sort of the options overrides the query sort, projection (include, exclude, Java names translated, _id kept, stored document complete), hint by name and by key document, unknown hint rejected by mongod, array filters, maxTime, collation on mongod, returnDocument required, legacy overload equals the options form, builder terminals (projection and hint through the options, builder upsert wins over upsert(false), the option can request the upsert, tryFindOneAndUpdate(options) tells insert from update), count terminals still reject projection and hint. Mutation check: without the projection in the command the projection tests fail. ConditionalUpsertReproductionTest passes unchanged. Regression (update, upsert, builder, lease, contract and reproduction classes, 521 invocations) green on both drivers. The InMemoryDriver applies the projection (inclusion, exclusion, dotted paths; no $slice/$elemMatch) and ignores hint and maxTimeMS. Not covered: findOneAndReplace/findOneAndDelete options, PoppyDB, SingleMongoConnectDriver.

Acceptance:

- The options object is available for the builder and the raw Map path
- The null result of an inserting upsert with BEFORE is documented in the Javadoc and covered by a test on a real MongoDB
- ConditionalUpsertReproductionTest.upsertInsertWithReturnNewFalseReturnsNull still passes or is flipped deliberately
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-006

Source: docs/research/reproduction-results.md hypothesis 5, docs/research/other-clients.md pattern 6

Commits: 35f991906

### MOR-009 Lifecycle handling in the builder: @LastChange, @CreationTime, @Version

Status **done**, priority 2, type implementation, effort M

@LastChange and @CreationTime in the builder: findOneAndUpdate through the builder (MOR-006) skips pre/post update events, @LastChange and @CreationTime; Query.set applies them. Add them to the builder on the mapped document, honouring isAutoValuesEnabled. The @Version injection is done by MOR-006. State the event contract in the Javadoc.

Evidence: ModifyAutoValuesTest 22 invocations (11 tests, PooledDriver mongo:8 and InMemoryDriver): last change refreshed by update, inc and unset; creation time only on insert and never changed by an update; an upsert that inserts sets both from one clock reading; a setOnInsert-only update sets both on insert and touches nothing (also not the version) on an existing document; explicit touches win (incl. an explicit unset); Query.disableAutoValues and the thread switch skip both; Long/long, Date, String (dateFormat), LocalDateTime and Instant fields; an unsupported field type is rejected and nothing is written; toUpdateDocument shows the injection; store() afterwards works. Mutation check: with the injection disabled 10 of the 11 tests fail on the InMemoryDriver. Regression subset (64 classes): 862 tests on the InMemoryDriver with 2 errors (ReferenceCascadeTest, Byte Buddy does not support Java 25); on a real MongoDB plus InMem 1014 tests with ReferenceCascadeTest, ExclusiveMessageTests.exclusiveTest/exclusivityTest and CoreFunctionalityTests.cachedObjectOperationsTest (all known, see MOR-042) and LastAccessTest.testLastAccessInc, which is intermittent: it failed 2 of 3 repetitions on this branch and 1 of 4 on a clean develop worktree (it exercises setInEntity, not the builder).

Acceptance:

- A builder write on an entity with @LastChange sets the field, and an upsert on an entity with @CreationTime sets it only on insert, on a real MongoDB
- isAutoValuesEnabled false skips both

Depends on: MOR-006

Source: docs/research/reproduction-results.md hypothesis 5, docs/research/other-clients.md patterns 7, 8

Commits: 814dcac7c

### MOR-010 Typed duplicate-key exception and typed result for a lost conditional upsert

Status **done**, priority 2, type implementation, effort M

A conditional upsert on an existing but non-matching document throws MorphiumDriverException with mongoCode 11000 (Integer, writeErrors null); a store() duplicate reports the code inside writeErrors with mongoCode null. Add a typed exception or flag for duplicate key independent of the path, and a typed outcome (acquired / held) for the conditional upsert so callers need not parse getMongoCode(). Align with the exception model work in GitHub #210 and #211. MorphiumDriverException.isDuplicateKey() is added by MOR-006; this task adds the lastErrorObject to the findAndModify result (FindAndModifyMongoCommand.execute drops it today) and the typed outcome.

Evidence: ModifyOutcomeTest 28 invocations (14 tests, one skipped on the InMemoryDriver), FindAndModifyLastErrorObjectTest 10 and UpdateOutcomeTest 5, green on PooledDriver (mongo:8) and InMemoryDriver: lastErrorObject (updatedExisting, upserted, n) in the reply for update, inserting upsert with BEFORE and AFTER, and no match; INSERTED with BEFORE has no document but the upserted id; a lost conditional upsert is DUPLICATE_KEY without any code inspection and leaves the holder untouched; a duplicate key without upsert (unique index) and other failures are still thrown; a race of eight contenders yields exactly one INSERTED and seven DUPLICATE_KEY; findOneAndUpdate unchanged. The depends_on on MOR-008 was dropped: the typed outcome needs neither the options object nor the projection; arrayFilters came with MOR-006. Regression subset (72 classes plus the inmem package): 919 tests on the InMemoryDriver with the 2 known ReferenceCascadeTest errors (Byte Buddy does not support Java 25); on mongo:8 716 tests with the same ReferenceCascadeTest errors and the known flaky ExclusiveMessageTests x2; UpdateDocumentMapperKeyTest and WriterMarshallingDifferentialTest need both drivers in one run and pass with pooled,inmem. Known difference not addressed: the InMemoryDriver does not enforce the immutability of _id nor reject $inc on a string field. Not covered: PoppyDB, SingleMongoConnectDriver, replica sets.

Acceptance:

- A single predicate/exception recognises duplicate key for both the findAndModify path and the writeErrors path, tested on a real MongoDB
- The conditional upsert returns or throws a typed 'held' outcome that tests assert without inspecting codes
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-006

Source: docs/research/reproduction-results.md hypothesis 5, docs/research/other-clients.md pattern 9, GitHub #210, #211

Commits: ae5bba8ae

### MOR-011 Typed lease / try-acquire primitive

Status **done**, priority 3, type implementation, effort M

Applications implement the same lease pattern by hand (job lease, outbox relay lease, command outcome): conditional upsert with filter (expiresAt < now OR owner = me), E11000 meaning 'held'. Offer a small typed primitive or documented recipe built on MOR-010.

Evidence: LeaseManagerTest 22 invocations (11 tests) and LeaseResultTest 4, green on PooledDriver (mongo:8) and InMemoryDriver: acquire inserts, a held lease is HELD and untouched, renewal moves the deadline and the version, takeover after expiry, release frees it for another owner, a stranger or an unknown id cannot release, Instant and Date deadline fields, invalid definitions and arguments are rejected, eight contenders on a fresh lease (five rounds) and on an expired lease have exactly one winner on both drivers. Mutation check: without the owner branch of the filter the renewal test fails. Builder, outcome, lease and upsert suites together (256 invocations) were rerun on both drivers without a failure. Not covered: natural-key leases (not the @Id), PoppyDB, SingleMongoConnectDriver, replica sets, clock skew between hosts.

Acceptance:

- A documented primitive or recipe with a concurrency test (two contenders, one winner) on a real MongoDB
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-010

Source: update-path research, 2026-10-15

Commits: 8dfd9f71b

### MOR-012 Builder accepts type-safe field references

Status **done**, priority 3, type implementation, effort M

Applications commonly use Lombok @FieldNameConstants. The builder should accept Java field names, enum constants and the generated static metamodel and resolve Mongo names (incl. rename annotations) itself.

Evidence: FieldReferenceTest (4 cases: value operators with Lombok class constants, enum constants and an attribute name; rename; pushEach/addToSetEach; unset/currentDate) green on the InMemoryDriver and MongoDB 8 (PooledDriver); MetamodelAttributeFieldReferenceTest in morphium-jakarta-data green on the InMemoryDriver; ModifyOperatorsTest unchanged. Only the missing enum overloads are new code.

Acceptance:

- Field references from an enum and from the metamodel resolve to the same Mongo name as the String variant, tested

Depends on: MOR-006

Source: update-path research, 2026-10-15

Commits: 38f9356eb

### MOR-013 findOneAndUpdate(Map) accepts a plain field map (auto $set)

Status **done**, priority 3, type implementation, effort S

Spring and Panache wrap a plain field map in $set when no top-level key starts with '$'. Adopt this rule for the raw Map overloads without changing behaviour for maps that already contain operators.

Evidence: PlainMapUpdateTest (4 cases: $set keeps the other fields, upsert, a map with operators is unchanged, findOneAndUpdateEnums) and UpdateEntryPointsLifecycleTest green on the InMemoryDriver and on MongoDB 8 (PooledDriver).

Acceptance:

- A map without operators is applied as $set on a real MongoDB; a map with operators is unchanged
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-002

Source: docs/research/other-clients.md pattern 3

Commits: e444b7ad7

### MOR-014 Option E: startup guard for @Embedded under @Entity(translateCamelCase=false)

Status **done**, priority 2, type implementation, effort S

Flag an @Embedded class with default translateCamelCase that is nested in an @Entity with translateCamelCase=false. Reproduced: nested keys silently become snake_case (file_name, item_version_id, ...). Non-breaking: warn (and offer a strict mode) at entity registration; also expose a test helper that asserts no snake_case key in a stored document.

Evidence: EmbeddedNamingGuardTest (7 tests, 14 invocations) on mongo:8 and the InMemoryDriver: the analysis names owner, field and embedded class; an embedded with translateCamelCase=false, a translating owner and transient, @Transient and @Reference fields give no finding; fields behind a List, a Map and an array and a mismatch nested in an embedded owner are found; a fresh mapper warns exactly once per entity class with a message that names both classes and the field; the stored keys of such an entity are unchanged (owner keeps ownerName, the embedded is stored as file_name) and the document reads back; strictEmbeddedNaming throws an IllegalStateException with the same names and is off by default. StoredDocumentKeysTest (3) covers the helper, MorphiumConfigTest the setting through properties and copy. EmbeddedCamelCaseReproductionTest keeps documenting the unchanged storage. Mutation check: without the call of the check 4 of the 14 invocations fail. Two details found on the way: Morphium looks at every entity class of the classpath at startup, so the warning is logged then, and the analysis skips interfaces (the mapper checks internal classes in its constructor). Regression: 1538 test methods (core and messaging) on the InMemoryDriver, all passed. Not covered: the opposite combination (a translating owner with an embedded that opts out), which the research documents but the task does not flag, and a check at registration of classes that are not used.

Acceptance:

- Registering such an entity logs a warning naming both classes, tested
- An embedded with its own translateCamelCase=false produces no warning
- EmbeddedCamelCaseReproductionTest keeps documenting the unchanged storage behaviour

Depends on: MOR-001

Source: docs/research/reproduction-results.md hypothesis 2, docs/research/reproduction-results.md (option E)

Commits: dfe3f118c

### MOR-015 Option D: opt-in INHERIT mode for @Embedded translateCamelCase

Status **blocked**, priority 3, type implementation, effort L

Tri-state INHERIT/TRUE/FALSE on @Embedded with the current behaviour as default, owner setting threaded through serialize and deserialize (fieldNameCache and getFields are per class today, deserialisation has no owner context). Never change the default: stored data would change.

Blocked by: Deferred for 7.0 (decision of 2026-10-24). The owner setting would have to reach serialize, deserialize, the path resolution of queries and updates (resolveFieldPath, getMongoFieldName) and the per-class caches (fieldNameCache, getFields), so more than six places of the mapper change for a case that the existing means cover: the warning and strictEmbeddedNaming (MOR-014) find it, @Embedded(translateCamelCase=false) fixes it for an embedded class that has one kind of owner, and KeyRename (MOR-016) migrates stored data. INHERIT only adds something when the same embedded class is held by owners of both kinds. Build it when somebody has that case; the default must stay as it is.

Acceptance:

- With INHERIT an embedded under a non-translating entity stores camelCase keys and reads them back, on a real MongoDB
- Default behaviour is byte-identical to before, shown by the existing and the reproduction tests
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-001, MOR-014

Source: docs/research/reproduction-results.md hypothesis 2, docs/research/other-clients.md pattern 15

### MOR-016 Migration tooling for changed key names

Status **done**, priority 3, type implementation, effort M

If option D or an application-side fix changes stored key names, provide a @MorphiumChangeUnit based helper that renames nested keys in existing documents.

Evidence: KeyRenameTest (3 cases: snake_case to camelCase in an embedded list, a single embedded document and two levels, with the fixed entity reading the migrated data; explicit renames and a repeated run; the refused overwrite writes nothing) green on the InMemoryDriver and on MongoDB 8 (PooledDriver). The change unit in the howto was not run as a change unit, the helper it calls was. NOT verified: collections too big to read into memory at once (the documents of the path are read in one query).

Acceptance:

- A change-unit example renames nested snake_case keys to camelCase in an embedded list on a real MongoDB
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-015

Source: update-path research, 2026-10-15

Commits: 9e7262350

### MOR-017 Jakarta Data: JDQL DELETE FROM

Status **done**, priority 2, type implementation, effort M

DELETE FROM is part of Jakarta Data 1.0 (not 1.1). JdqlParser only accepts SELECT/WHERE/GROUP BY/HAVING/ORDER BY. Add DELETE FROM [WHERE] returning void/int/long (matched count) in JdqlParser, the Spring proxy path and MorphiumDataProcessor. Query.delete() already returns n. State whether lifecycle callbacks run (derived deleteBy skips them).

Evidence: JdqlDeleteTest (11 invocations: statement recognition, entity name and WHERE clause split, malformed statements, then on the InMemoryDriver and on mongo:8 with the pooled driver: delete by named parameters returns the count and removes only the matches, no WHERE removes all, ordinal parameters work, zero matches, another entity name and ORDER BY are refused and delete nothing). Quarkus: the build generates the method for void, int and long and refuses boolean, Long, another entity name, a Sort parameter, ORDER BY and an ordinal without a parameter (MorphiumDataProcessorJdqlDeleteTest, 3 tests); AbstractMorphiumDataJdqlDeleteTest (long, int with ordinals, void) runs on the InMemoryDriver and on a real mongo:8 from Dev Services. Spring: three proxy tests (long, int with ordinals, void) in MorphiumRepositoryProxyTest, a wrong return type fails when the proxy is created. Whole suites: jakarta-data 118, Quarkus runtime 83, deployment 34, integration 278, Spring 28. Lifecycle: the delete runs no @PreRemove/@PostRemove callbacks of the entities (there is no instance), the storage listeners get preRemove(Query) and postRemove(Query); documented in docs/jakarta-data.md and the Javadoc. Not covered: the Spring tests run on the InMemoryDriver only (the bridge runs on mongo:8 in the jakarta-data module), async (CompletionStage) DELETE methods are refused by the return type rule, UPDATE statements (MOR-018), the listener events were not asserted by a test.

Acceptance:

- A @Query("DELETE FROM Entity WHERE ...") method works in the Quarkus and the Spring module against a real MongoDB
- Return types void, int and long are supported; other types are rejected at build time
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: docs/research/jakarta-data-1.1.md section 1

Commits: 8b3b80eda

### MOR-018 Jakarta Data: JDQL UPDATE ... SET ... WHERE as one atomic update

Status **done**, priority 2, type implementation, effort L

UPDATE is part of 1.0. SET items are field = expression or NULL; no increment operator, an increment is x = x + ?1. Map to one atomic command: assignment to $set, NULL to $unset, x = x + :n to $inc, x = x * :n to $mul, built through the builder so names and values are mapped. Return the matched count (n, not nModified). Arithmetic on other fields, '||' and string functions need pipeline updates (FindAndModifyMongoCommand has a pipeline field that Query does not expose): reject them at build time with a clear message, or handle in a follow-up. JNoSQL rejects arithmetic entirely, so this goes beyond it.

Evidence: JdqlUpdateTest (16 tests with the driver variants, 21 invocations): the parser recognises UPDATE, splits entity, items and WHERE (also ordinals, no WHERE, no entity name, a comma and a keyword inside a string literal) and refuses another field on the right side, division, ||, functions, a non-number operand, a field set twice and an empty SET, naming the item; then on the InMemoryDriver and on mongo:8 with the pooled driver: SET a = :x, n = n + 1 WHERE ... changes exactly the matching documents, returns the matched count (also for a document that already has the value), minus, times, a literal and NULL work, no WHERE updates all, zero matches is zero, a wrong entity name, a non-number for + and a missing argument are refused and change nothing, and @Version grows by one. On the real MongoDB a statement with four operators (SET, $inc, $mul, $unset) raises opcounters.update by exactly 1: one update command. Quarkus: the build generates void, int and long and refuses an item that is not one update command, boolean, another entity (MorphiumDataProcessorJdqlDeleteTest, 3 more tests); AbstractMorphiumDataJdqlUpdateTest (set and increment with the matched count, multiply with ordinals and int, literal and NULL with void) runs on the InMemoryDriver and on a real mongo:8 from Dev Services. Spring: three proxy tests (long, int with ordinals, void). Found on the way: the build and the proxy check the statement as written, so the parser has to accept ?n operands. Whole suites: jakarta-data 134, Quarkus runtime 83, deployment 37, integration 284, Spring 31. Not covered: the Spring tests run on the InMemoryDriver only, a replica set, UPDATE with a pipeline (refused by design), a SET on an embedded path was not tried, the unset of a primitive field reads back as its default.

Acceptance:

- A method with SET a = :x, n = n + 1 WHERE id = :id issues exactly one update command on a real MongoDB
- Return value equals the matched count
- Unsupported expressions fail at build time
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-006, MOR-007

Source: docs/research/jakarta-data-1.1.md sections 1, 4, docs/research/other-clients.md pattern 12

Commits: a7920d6a2

### MOR-019 Jakarta Data: reject unsupported @Find/@Delete parameter styles at build time

Status **done**, priority 2, type defect, effort S

FindMethodBridge and MorphiumDataProcessor turn every @Find/@Delete parameter into an equality. With Jakarta Data 1.1 an @Is(AtLeast.class) parameter would silently run as eq and a Restriction parameter would be treated as an attribute. Reject @Is, Constraint, Restriction and @First usage with a clear build error until MOR-020 supports them.

Evidence: UnsupportedParameterStyles (morphium-jakarta-data) checks class names, so it needs no Jakarta Data 1.1 API: @Is on a parameter, a parameter of a jakarta.data.constraint or jakarta.data.restrict type, @First on a method (UnsupportedParameterStylesTest, 2 tests). Quarkus: MorphiumDataProcessor.rejectUnsupportedParameterStyles runs for every @Find, @Delete and @Query method and fails the build with a message that names the method and the way out; MorphiumDataProcessorJdqlDeleteTest has a test with @Is on a @Find and on a @Delete, a Restriction on a @Find and @First on a @Query (each names the method) and one that a plain @Find is generated. The 1.1 types do not exist in the 1.0 API of the build, so the tests use stand-in annotations and types with the same names in the test sources. Spring: the repository is checked when its invocation handler is created, not at the first call (UnsupportedParameterStylesTest in the Spring module, 4 tests: @Is on @Find and @Delete, Restriction, @First on @Query, and a repository without them is fine). Whole suites: jakarta-data 118 (without the MongoDB variants), Quarkus runtime 83, deployment 38, integration 284, Spring 35. Docs: docs/jakarta-data.md and CHANGELOG. Not covered: derived query methods (findBy...) with such parameters are not checked, the stand-in types would clash with the real ones once the build uses Jakarta Data 1.1 (they can then be deleted), and the Spring check covers the methods of the interface that carry @Find, @Delete or @Query.

Acceptance:

- A repository with an @Is or Restriction parameter fails the Quarkus build with a message naming the method (processor test)
- The Spring proxy path throws at startup with the same message

Source: docs/research/jakarta-data-1.1.md section 4

Commits: 39b01aed2

### MOR-020 Jakarta Data 1.1: @Is, constraints, @First and attribute-only Restriction

Status **blocked**, priority 3, type implementation, effort L

Adopt the 1.1 query features once 1.1 is final (latest is 1.1.0-M4, no final date known). @Is, jakarta.data.constraint.*, @First and attribute-only Restriction need no new core API (operators exist in QueryExecutor); arithmetic/function restrictions need $expr. Bump jakarta.data.version, keep 1.0 compatibility decisions explicit. Do not duplicate GitHub #302 (lifecycle CDI events); link it.

Blocked by: Waits for Jakarta Data 1.1 final (checked 2026-10-24: latest is 1.1.0-M4). Quarkus 3.x manages jakarta.data-api 1.0.1, so an extension built against a 1.1 milestone breaks for applications at run time (the BOM wins); only Hibernate ORM 8.0 betas, Eclipse JNoSQL 1.2.0-M2 and Micronaut Data 5.2 have the features, all on milestones (docs/research/jakarta-data-1.1.md, section 6). Until then MOR-019 refuses @Is, constraints, Restriction and @First at build time with a message that names the method, so nothing runs wrongly. Scope when 1.1 is final: unchanged.

Acceptance:

- Methods using @Is with each constraint type and a Restriction parameter return correct results on a real MongoDB
- @First(n) limits results; combining it with Limit/PageRequest is rejected
- The dependency is bumped and the module builds against it
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-019, MOR-023

Source: docs/research/jakarta-data-1.1.md, GitHub #302

### MOR-021 Morphium extension: atomic update and find-and-modify repository annotations

Status **done**, priority 2, type implementation, effort L

The Jakarta Data spec has no upsert or find-and-modify annotation, so this is a vendor extension. Provide an annotation pair in morphium-jakarta-data and MorphiumDataProcessor: a count-returning update and a document-returning find-and-modify with upsert, returnDocument and sort, using structured set / setOnInsert / inc arrays of field and parameter pairs (compile-time field-name check) instead of JSON strings. Return-type convention: numeric, boolean or void gives the count form, entity or Optional gives the find-and-modify form, collections are rejected. Parameters are bound through the builder (MOR-006).

Evidence: AtomicUpdateTest (11 invocations on the InMemoryDriver and on mongo:8 with the pooled driver): the lease of the task is ONE conditional upsert that acquires (fencing token 1, createdBy set on insert only), loses against the holder (empty, nothing changed), renews (token 2) and takes over after the expiry (token 3, createdBy stays); BEFORE returns the old state and null for an upsert that inserts; without upsert nothing is created; an order picks the document; the count form returns matched or inserted, 0 for a lost upsert, and many updates all matches; a missing argument and a non-number for inc are refused and change nothing. Quarkus: the build generates both forms with void, boolean, int, long, the entity and Optional, and refuses Collection, Long, Stream, an unknown field, a parameter that does not exist (assignment and condition), a condition that is not valid JDQL, ordinals in the condition, no assignment, param and value together, a text for inc, setOnInsert without upsert, many on the document form, an order on the count form and a Sort parameter, each naming the method (MorphiumDataProcessorAtomicUpdateTest, 5 tests). AbstractMorphiumAtomicUpdateTest (lease lifecycle through Optional, the boolean and int count forms, the entity with BEFORE) runs on the InMemoryDriver and on a real mongo:8 from Dev Services. Spring: two proxy tests and a test that a wrong @AtomicUpdate refuses the repository when it is created. Documented as non-portable in docs/jakarta-data.md, the Quarkus README and the CHANGELOG. Found on the way: JdqlParser takes whatever stands after the operator as the operand, so WHERE id == :id is the condition id = "= :id" and matches nothing silently; JdqlOperands now refuses that for @AtomicUpdate and for DELETE and UPDATE statements (JdqlOperandsTest), the parser itself is MOR-075. Whole suites: jakarta-data 149 (with the MongoDB variants), Quarkus runtime 83, deployment 43, integration 290, Spring 38. Later checks: the declared lease answers like the LeaseManager step by step (AtomicUpdateTest), atomic updates on a user object work (counter, guarded state change, create if absent), parameters are bound by name without @Param (Quarkus integration test, the build keeps the names), and on a replica set (mongo:8, AtomicUpdateTransactionTest, needs MORPHIUM_TEST_MONGO_RS) a conditional update without upsert runs INSIDE a Morphium transaction: an abort takes it back, a commit keeps it, a stale token is false and leaves the transaction usable, and a takeover from another instance waits for the commit. Not covered: sort for the count form (refused by design), @AtomicUpdate on a derived-query name, ordinals in the condition (refused), the Spring tests run on the InMemoryDriver only.

Acceptance:

- A repository method acquires a lease with one atomic upsert on a real MongoDB without touching the driver API
- Invalid return types fail at build time
- Documented as non-portable in docs/jakarta-data.md
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-008, MOR-010

Source: docs/research/jakarta-data-1.1.md section 3, docs/research/other-clients.md patterns 10, 13

Commits: cdb6f5153

### MOR-075 JdqlParser accepts an operand that is neither a parameter nor a literal

Status **done**, priority 3, type defect, effort S

Found by MOR-021. JdqlParser takes whatever stands after the operator as the operand: WHERE id == :id is the condition id = "= :id", WHERE price >> 5 is price > "> 5", WHERE id = :id garbage is an operand "id garbage" that fails at the call. Such a condition matches nothing and nobody tells; in a SELECT it returns an empty list. JdqlOperands (MOR-021) refuses it for @AtomicUpdate, DELETE and UPDATE at build time; a plain @Query SELECT and the parser itself still accept it. Make the parser throw a JDQL parse error with the position, like it does for a condition it cannot split.

Evidence: JdqlParserOperandTest (6 tests): the three examples of the task, the position of the failing condition in a longer clause, BETWEEN/IN/LIKE operands, and parameters, ordinals, string, number, boolean, null and enum constants still parse; 5 of them failed before the change. JdqlOperandsTest now reads the message of the parser. The jakarta-data module (204 tests) and the Jakarta Data TCK in the Spring module pass.

Acceptance:

- JdqlParser.parse throws a parse error with the position for the three examples above
- The existing JdqlParserTest cases still pass

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlOperands.java, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlParser.java

Commits: 766e4d161

### MOR-022 Jakarta Data: derived update methods (updateByX)

Status **done**, priority 3, type implementation, effort M

Micronaut turns update(@Id id, int pages) and updateByTitle(...) into $set at compile time. Fit this into MethodNameParser, returning a long, built on the builder.

Evidence: DerivedUpdateTest (4 cases, spec derivation, count and find-and-modify form, refusals) green on the InMemoryDriver and MongoDB 8 (PooledDriver); MorphiumRepositoryProxyTest (Spring, incl. the new derived update case) green; Quarkus integration test derivedUpdate in AbstractMorphiumAtomicUpdateTest green on the InMemoryDriver and on MongoDB 8 (MORPHIUM_TEST_HOSTS), MorphiumDataProcessorAtomicUpdateTest green. NOT covered: a Quarkus deployment unit test for the refusals of a derived update (the spec check is covered by DerivedUpdateTest).

Acceptance:

- updateByX(value, ...) issues one $set for non-criteria parameters on a real MongoDB
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-006

Source: docs/research/other-clients.md pattern 11

Commits: b11942cd8

### MOR-023 Verify which Jakarta Data providers implement the 1.1 features

Status **done**, priority 3, type verification, effort S

Not verified in the research: whether Hibernate 7.4/8.x, Eclipse JNoSQL or Micronaut implement @Is, Restriction and @First, whether the 1.1.0-M4 jar differs from main in more than the file set, and whether TCK 1.1 contains update tests beyond UPDATE ... SET. Check before MOR-020 fixes its scope.

Evidence: docs/research/jakarta-data-1.1.md section 6: provider table with sources checked at named tags (Hibernate ORM 7.4.13 no; 8.0.0.Beta3 and main yes, on API 1.1.0-M3/M4; Eclipse JNoSQL 1.1.20 no, 1.2.0-M2 yes on M4; Micronaut Data 5.2.4 yes on M4), what the TCK on main exercises for @Is, Restriction, @First (RestrictionTests, ConstraintTests, FirstTests), update tests in the TCK are only UPDATE ... SET statements (11 simple ones plus two arithmetic ones, no upsert or find-and-modify), and a correction: 1.1.0-M4 and main differ in more than Javadoc (new @Fetching annotation, widened attribute generics in the SPI, a TemporalLiteralRecord fix). NOT verified: that the providers pass the 1.1 TCK tests for these features (source and build files were read, no TCK was run).

Acceptance:

- docs/research/jakarta-data-1.1.md gets a verified provider table with sources

Source: docs/research/jakarta-data-1.1.md 'could not be verified'

Commits: e73b63fbd

### MOR-024 Jakarta Data: support ordinal parameters (?1) in @Query

Status **done**, priority 2, type defect, effort S

MorphiumDataProcessor rejects ordinal parameters, but the spec and TCK use them (SET length = length + ?1).

Evidence: JdqlOrdinalParametersTest (7: detection, rewrite, string literals are skipped, binding skips Sort/Order/PageRequest/Limit, out-of-range and ?0 rejected, mixed styles, highest ordinal) and JdqlOrdinalParametersQueryTest (4 tests, 8 invocations: ?1/?2 bound by position, one ordinal used twice and out of order, BETWEEN, IN and LIKE, a Limit before the first parameter is not counted, a missing argument and mixed styles rejected) on the InMemoryDriver and on mongo:8 with the pooled driver. Quarkus: the build no longer refuses ?1 (MorphiumDataProcessor.validateJdqlSyntax now rejects mixed styles and an ordinal without a parameter, Sort/Order/PageRequest/Limit not counted); AbstractMorphiumDataOrdinalQueryTest in the integration tests (4 tests: ?1/?2, BETWEEN, a Sort parameter is not counted, ordinals out of order) runs on the InMemoryDriver and on a real mongo:8 from Dev Services. Spring: two proxy tests (ordinals by position, Sort skipped) in MorphiumRepositoryProxyTest; the Spring module (25) passes. Whole suites: jakarta-data 107, Quarkus runtime 82, deployment 31, integration 272. Docs: docs/jakarta-data.md, the Quarkus README, CHANGELOG. Decision to confirm: ordinal n counts the method parameters without Sort, Order, PageRequest and Limit; the Jakarta Data text was not available offline, so this is not checked against the TCK. Not covered: the Spring tests run on the InMemoryDriver only (they use the same bridge that runs on mongo:8 in the jakarta-data module), and ordinals in UPDATE statements (MOR-018: the parser has no UPDATE yet).

Acceptance:

- @Query methods with ?1 style parameters work in the Quarkus and Spring module against a real MongoDB
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: docs/research/jakarta-data-1.1.md section 4

Commits: 69581ba25

### MOR-025 Jakarta Data: @Update is not atomic and throws IllegalStateException

Status **done**, priority 2, type defect, effort M

@Update does findById then store(): an extra round trip, not atomic, and a missing entity or version mismatch raises IllegalStateException instead of jakarta.data.exceptions.OptimisticLockingFailureException (AbstractMorphiumRepository ~line 324). Align the exception type with the spec and use a versioned filter update if the entity has @Version.

Evidence: AbstractMorphiumRepositoryOptimisticLockingTest (5 tests, 10 invocations) on the InMemoryDriver and on mongo:8 with the pooled driver (MORPHIUM_TEST_MONGO): a versioned entity is updated and its version grows, a stale version is an OptimisticLockingFailureException that changes nothing, a versioned entity that was deleted is one too and is not created again, an unversioned missing entity is one and is not created, updateAll rejects a batch with a missing unversioned entity before it stores any and raises the same exception for a stale version. Against the old code 8 of the 10 fail. AbstractMorphiumRepositoryUpdateTest now expects the new exception; the whole jakarta-data module (92) passes with the mongo:8 variant, and the Quarkus runtime (82), deployment (31) and integration suites (264) pass (one run had two timing failures in MorphiumMigrationTest, which passed alone and in the repeated full run). Fix in AbstractMorphiumRepository: a versioned entity goes to the versioned store() alone and its VersionMismatchException becomes the Jakarta exception, so the extra findById is gone for it; an unversioned entity is still looked up first, which stays non-atomic (documented in docs/jakarta-data.md and the Javadoc). Not covered: updateAll with a stale version leaves the entities stored before it updated, a replica set, the async repository variants.

Acceptance:

- A stale-version @Update throws OptimisticLockingFailureException, tested on a real MongoDB
- A missing entity behaves as the spec describes, tested
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: docs/research/jakarta-data-1.1.md sections 3, 4

Commits: 998dda853

### MOR-026 Run the Jakarta Data TCK against morphium-jakarta-data

Status **done**, priority 2, type infrastructure, effort M

No jakarta.data-tck dependency exists in any pom. Micronaut Data has a jakarta-data-tck/mongodb module as a model. Add the TCK matching the implemented API version and run it against a real MongoDB and PoppyDB/InMemoryDriver.

Evidence: JakartaDataTckTest (Spring module, replaces the spike) runs the 73 standalone assertions of jakarta.data-tck 1.0.0 without Arquillian and fails when a test that is not excluded fails or an excluded test passes. all 73 pass on the InMemoryDriver and on a real mongo:8 (PooledDriver, port 27099), with morphium.enum-type=ORDINAL (MOR-093) for the four tests that sort an enum by its ordinal; there are no exclusions. The test is part of the normal test run of the Spring module, so CI runs it wherever that module is built. Documented in docs/jakarta-data.md (Conformance). Fixed on the way, one task per cause: MOR-076, 078 to 091.

Acceptance:

- A documented command runs the TCK; the list of excluded tests has a reason per entry
- The TCK runs in CI or a task for CI is added to this ledger
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: docs/research/other-clients.md pattern 14

Commits: 1a5ef1ca5

### MOR-076 Jakarta Data: derived queries without By (countAll and similar) are unsupported

Status **done**, priority 2, type defect, effort S

Found by the TCK spike of MOR-026. The Jakarta Data TCK repository NaturalNumbers declares long countAll() without an annotation, and its tests call it in @BeforeEach, so every standalone TCK test fails on it. MethodNameParser only knows find/count/exists/delete followed by By; the Quarkus processor and the Spring handler throw "Unsupported repository method" for countAll. Check which no-By forms the specification names (countAll, findAll, existsAll, deleteAll) and support them in both modules.

Evidence: The TCK repositories were searched for derived names without By: countAll() is the only one that is not annotated (findAll and deleteAll are CRUD names, the others carry @Query or @Find). MethodNameParser.parse("countAll") is a count without conditions (MethodNameParserTest, red without the change); the Quarkus processor and the Spring handler route countAll to the derived-query generation. Quarkus: OrderRepository.countAll() counts all documents on the InMemoryDriver and on a real mongo:8 (AbstractMorphiumDataOrdinalQueryTest, 5 tests each); Spring: countAllHasNoByAndCountsEveryDocument. Suites: jakarta-data 129, Quarkus runtime 83, deployment 43, integration 294 (one failure, MorphiumMigrationTest.renewLockBetweenChangeUnitsAdvancesExpiry, which fails the same without this change on a busy machine, see MOR-074), Spring 41. Only countAll is supported, not existsAll or other invented forms.

Acceptance:

- countAll() and the other no-By forms the specification names work in the Quarkus and the Spring module

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/MethodNameParser.java

Commits: c39dbab99

### MOR-077 Jakarta Data: repositories without a single primary entity are unsupported

Status **done**, priority 2, type verification, effort M

Found by the TCK spike of MOR-026. RepositoryMetadata holds one entity class per repository. The TCK repositories MultipleEntityRepo (lifecycle methods for Box and Coordinate, no BasicRepository) and CustomRepository (no generic parameters) have no primary entity, and the Spring factory refuses them. The specification allows such repositories (the primary entity is determined from the lifecycle methods). Decide: support them, or list them as excluded in MOR-026 with this reason.

Evidence: Decision: supported. Three gaps were behind it: the Spring module knew @Insert/@Save/@Update/@Delete(entities) only by the names insert, save and so on, and its registrar skipped BasicRepository and repositories that extend nothing; a repository without type arguments had no entity; a repository with several entities had one entity for all methods. Now LifecycleBridge runs the lifecycle methods in every shape (one entity, collection, array or varargs; nothing, entity, list, array, boolean, int, long), the primary entity of a repository that extends nothing is the one of its lifecycle methods, and RepositoryEntities / JandexEntities give every method its entity (statement, parameter, result) with AbstractMorphiumRepository.forEntity. The TCK tests needed also: UPDATE ... SET f = f / n (as $mul by the inverse), boolean as the result of DELETE and UPDATE statements, numeric literals with the suffix 0.0d, 7L. Tests: RepositoryEntitiesTest, LifecycleBridgeTest, JdqlUpdateDivisionTest, JandexEntitiesTest, NoPrimaryEntityRepositoryTest (Spring), MorphiumNoPrimaryEntityInMemTest and MorphiumNoPrimaryEntityRealMongoTest (Quarkus, mongo:8). JakartaDataTckTest: 68 of 73, the three exclusions of this task are gone.

Acceptance:

- A decision, and either support or an entry in the TCK exclusion list

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/RepositoryMetadata.java

Commits: 501128543, 2d5f46f47, 0b620126a, c878f62d7, 9aec21b91, 8d3be2673, 869760159

### MOR-027 Documentation page: raw commands, embedded objects and lifecycle contract

Status **done**, priority 1, type documentation, effort S

Write a page (docs/howtos/) on the pitfalls reproduced so far: POJOs in raw update maps, embedded translateCamelCase default, the @Version trap, E11000 on a conditional upsert, null result of an inserting upsert, findOneAndUpdate skipping lifecycle events, raw Maps staying raw by contract. Add it to mkdocs nav. Also correct quarkus-morphium/README.md which names M3 as the latest Jakarta Data milestone (M4 exists) and docs/jakarta-data.md where needed.

Evidence: docs/howtos/update-pitfalls.md (seven pitfalls: raw commands stay raw, POJOs in a raw $set, @Embedded naming under translateCamelCase=false, the @Version trap after $setOnInsert, the duplicate key of a lost conditional upsert, null for BEFORE on an inserting upsert, lifecycle of the query-based updates), each with its reproduction test, in the mkdocs nav; the Quarkus README names M4. New UpdateEntryPointsLifecycleTest (5 tests) on mongo:8 and the InMemoryDriver pins which entry point calls the callbacks and maintains @Version and @LastChange; it found that Query.set and findOneAndUpdate(Map) maintain neither the version nor a field-only @LastChange (MOR-071). docs/jakarta-data.md needed no change (it names no milestone). NOT verified: mkdocs is not installed here, so the build was not run; the nav entry points to an existing file.

Acceptance:

- The page exists, is in the mkdocs nav and each pitfall links to a reproduction test or ledger task
- mkdocs build succeeds

Source: docs/research/reproduction-results.md, update-path research, 2026-10-15

Commits: ef135f9ae

### MOR-028 Contract tests InMem vs real MongoDB for all update paths

Status **done**, priority 1, type infrastructure, effort M

Turn the reproduction tests into a maintained contract suite that runs the same update paths ($set with embedded lists/sets, $setOnInsert, $inc, $addToSet, $currentDate, conditional upsert, raw key names) against both drivers and declares divergences explicitly. The repo has no known-defect annotation; introduce a small one or an assumption convention so divergences are tracked, not hidden. Move the tests out of the repro package when the defects are fixed.

Evidence: Contract suite (FieldOperator, ArrayOperator, UpsertAndError, StatementIsolation and UpdateContractLedgerTest, 26 invocations) with 125 statements run as update command and as findAndModify: green on PooledDriver (mongo:8, v8.3.x) with no pinned deviation, and on the InMemoryDriver with the deviations pinned. The expectations were written from the MongoDB semantics and all matched mongo:8 on the first run. The suite found 31 InMemoryDriver deviations, tracked as MOR-051, MOR-053 to MOR-058; each pin names its task and UpdateContractLedgerTest fails when the task is done or unknown (mutation checked: marking MOR-058 done fails it). Harness mutation check: a wrong expectation fails with the case name. Default build (InMemoryDriver only) stays green. Not covered: $currentDate, $bit, pipeline updates, collation, hint, transactions, the Morphium write paths above the raw statement layer.

Acceptance:

- One test class family runs every update path on PooledDriver and InMemDriver via MultiDriverTestBase
- Each divergence references the ledger task that removes it
- The default build stays green
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: docs/research/reproduction-results.md, update-path research, 2026-10-15

Commits: 98a063ac9

### MOR-029 InMemoryDriver: reject values BsonEncoder cannot encode

Status **done**, priority 2, type defect, effort M

The InMemoryDriver stores POJOs in $set as live Java objects (List, array, Map, Map-in-Map) and, for a Set or a single POJO, stores them and then fails with a ClassCastException wrapped in RuntimeException, leaving a half-written document. A real MongoDB fails with 'Unhandled Data type' up front. Make the InMemoryDriver fail the same way before changing anything. Related to GitHub #336 (unmapped values stored verbatim); link it. After MOR-002 only hand-built commands reach the encoder or the InMemoryDriver with POJOs.

Evidence: UnencodableValuesTest (6 tests, 12 invocations) on mongo:8 and the InMemoryDriver: an update command with a POJO in the six shapes (single value, List, Set, array, Map, Map in Map), a push, addToSet and setOnInsert operand, a findAndModify, an insert and a store fail with a MorphiumDriverException Error sending Request: caused by the RuntimeException Unhandled Data type: and the document is unchanged; the values the encoder takes (Set of strings, LocalDate, Date, UUID, Pattern, byte array, nested lists) are accepted on both drivers. Before the change the five refusal tests failed on the InMemoryDriver only. BsonEncoderRequireEncodableTest (6 tests) checks that requireEncodable agrees with encodeDocument, including the message. The reproduction note for hypothesis 4 is updated. Regression: 1508 test methods (core and messaging) on the InMemoryDriver, all passed. Not covered: Map keys that are not strings, and the update-with-pipeline form of u, which the check walks as a list of documents but no test covers.

Acceptance:

- Update with a POJO inside $set fails identically in type and message prefix on both drivers and leaves the document unchanged
- Reproduction assertions for hypothesis 4 are flipped

Source: docs/research/reproduction-results.md hypothesis 4, GitHub #336

Commits: b3d7d9340

### MOR-030 InMemoryDriver: honour the filter in conditional upsert and raise E11000

Status **done**, priority 1, type defect, effort M

On an existing document whose conditional filter does not match, MongoDB throws E11000 (held lease). The InMemoryDriver silently overwrites the document, so contender B steals the lease of A; with a compound filter it also inserts a new document per call (see MOR-003). Fix the upsert semantics and the error. Related to GitHub #399 (InMemoryDriver update documents); link it.

Evidence: InMemUpsertDuplicateKeyTest 9 tests (findAndModify path, update command path, id pinned by $setOnInsert, matching filter, filter without id, store() still replaces, 8 racing threads with exactly one winner); the pins that documented the overwrite were flipped to the duplicate key expectation (ConditionalUpsertReproductionTest, FindOneAndUpdateCompoundFilterUpsertTest, UpdateKeyTranslationTest) and now hold for PooledDriver (mongo:8) and InMemoryDriver alike. Before the fix 11 of these tests failed on the InMemoryDriver only. Regression: inmem package suite and the writer/mapper/messaging subset, 778 tests, 0 failures, 2 ReferenceCascadeTest errors (Byte Buddy does not support Java 25, the JDK of the run; unrelated). Remaining divergence: the update command path throws on the InMemoryDriver while a real MongoDB returns writeErrors code 11000 (MOR-005).

Acceptance:

- Held-lease scenario: second contender gets the E11000 MorphiumDriverException on both drivers
- ConditionalUpsertReproductionTest conditionalUpsertOnHeldLease asserts the same outcome for both drivers

Source: docs/research/reproduction-results.md hypothesis 5, GitHub #399

Commits: e2a1167a8

### MOR-031 Quarkus: Micrometer / OpenTelemetry metrics for pool and update paths

Status **done**, priority 2, type implementation, effort M

Applications currently write their own connection pool metrics. Provide connection pool metrics and counters/timers for update paths in quarkus-morphium, building on docs/monitoring-metrics-guide.md.

Evidence: The pool, cache and write-buffer meters existed (MorphiumMetricsBinder). New: the timer morphium.operations.duration (MorphiumOperationMetrics, tags database, operation, update_type, entity) for the update operations of the writer path, the switch quarkus.morphium.observability.include-storage-listener-metrics, the section Metrics in docs/quarkus-extension.md and the extension CHANGELOG. MorphiumOperationMetricsTest (7 unit tests: pairing, a failed write does not distort the next one, bounded pending starts, close removes the timers, the binder adds and removes the listener) and MorphiumOperationMetricsWithMorphiumTest (a real Morphium; Query.inc, set and push appear as timers) run on the InMemoryDriver and on mongo:8 (PooledDriver; the server counted the updates). MorphiumMetricsEndpointTest in the integration tests starts a mongo:8 through Dev Services, writes through Query.inc and Query.set and reads /q/metrics: the pool gauges are there and the timer counts exactly 3 inc and 1 set (the dependency quarkus-micrometer-registry-prometheus was added to the integration tests). The whole runtime (82), deployment (31) and integration-tests (256) suites pass. Not covered, filed: the builder, findOneAndUpdate(Map), updateOne and updateMany fire no storage-listener events (MOR-072), push, pull and addToSet fire them twice (MOR-073, the push count in the real-Morphium test is therefore asserted as at least 1). Not done: OpenTelemetry metrics (Micrometer only), the per-host connection tags and the transaction counters of the plan.

Acceptance:

- Metrics appear on the Quarkus metrics endpoint in an integration test against a real MongoDB
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: review of quarkus-morphium

Commits: cf98386fd, ba295b3e7

### MOR-032 Quarkus: named Morphium instances

Status **done**, priority 3, type implementation, effort M

quarkus-morphium supports a single Morphium instance. Add named instances with qualifier injection, config under quarkus.morphium."name".*, health checks per instance.

Evidence: MorphiumNamedInstancesTest (3 cases) green in a @QuarkusTest on the InMemDriver (default it-db and named it-second-db side by side); NamedInstanceNamesTest (2 cases); all 321 tests of the Quarkus modules run, 319 pass, the 2 failures (MorphiumMigrationTest heartbeat tests inFlightHeartbeatAdvancesExpiryDuringSingleUnit and renewLockBetweenChangeUnitsAdvancesExpiry) fail identically on the unchanged base. NOT verified: two named instances against a real MongoDB (the test uses the InMemDriver for the named one), native image, dev-mode hot reload with a named instance.

Acceptance:

- Two instances with different databases can be injected and used in an integration test

Source: review of quarkus-morphium

Commits: a9fa079b5

### MOR-033 Quarkus: CDI integration for Morphium messaging

Status **done**, priority 3, type implementation, effort M

No CDI integration exists for MorphiumMessaging in quarkus-morphium (producer, lifecycle, listener annotation).

Evidence: A @QuarkusTest sends a message through the injected MorphiumMessaging (sendMessageToSelf) and an annotated CDI bean receives it, on the InMemDriver and on MongoDB 8 (MORPHIUM_TEST_HOSTS); no other test of the Quarkus modules was rerun after the last change of the producer (321 tests before MOR-033 passed except the 2 known migration heartbeat tests). NOT verified: native image, dev-mode hot reload, answers (return value of onMessage), several listeners on one topic.

Acceptance:

- A @QuarkusTest sends and receives a message through an injected messaging bean

Source: review of quarkus-morphium

Commits: 5f207d820

### MOR-034 Quarkus testing module: real MongoDB test resource, data reset and fixtures

Status **done**, priority 2, type implementation, effort M

The testing module offers only InMemMorphiumTestProfile. Add a MongoDB test resource (container or URI), a reset helper between tests and simple fixtures, so applications can run the contract-style tests of MOR-028.

Evidence: quarkus-morphium-testing now has MongoDB test profile MongoMorphiumTestProfile (pooled driver; a mongo container from Dev Services, or the server named by MORPHIUM_TEST_HOSTS; own database, hooks database() and replicaSet()), MorphiumTestSupport.reset (deletes the documents of all collections, keeps the collections and their indexes, clears the cache) and load (fixtures through Morphium.store), and the JUnit extension ResetMorphiumExtension. AbstractMorphiumTestSupportTest in the integration tests is an application-style test: two tests that leave data behind both start with an empty database, fixtures get ids and are queryable, reset keeps the collections. It runs on the in-memory driver (MorphiumTestSupportInMemTest) and on a real mongo:8 started by Dev Services (MorphiumTestSupportRealMongoTest), 8 tests. Mutation check: with the delete of reset commented out four of the eight fail. The whole runtime (82), deployment (31) and integration-tests (264) suites pass. Docs: section Testing against a real MongoDB in docs/quarkus-extension.md and the extension CHANGELOG. Not verified: MORPHIUM_TEST_HOSTS against an existing server (only the container path ran), a replica set profile, and the reset against a database with unique indexes.

Acceptance:

- An application-style test uses the resource and resets data between tests
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: review of quarkus-morphium

Commits: ce8c34616

### MOR-035 Records and value objects in the mapper

Status **done**, priority 3, type implementation, effort L

Applications keep scalars in entities to avoid {"value": ...} sub-documents. Add record and single-value converter support. Do not duplicate GitHub #116 (records as entities) and #334 (container fields of custom mappers); link them and reuse their scope.

Evidence: RecordMappingTest (3 cases: a record in a field, a list and a map with nested records, enums and Instant; set, push and a dotted query; a single-value record as a bare string in the document, in a query and in an update) green on the InMemoryDriver and on MongoDB 8 (PooledDriver); the object mapping tests (CollectionMappingTest, CustomMapperTest, ObjectMapper*Test, ObjectMappingTests, ScalarCustomMapperContainerTest, EncryptedObjectMappingTests, BigDecimalMapperTest) and the 401 unit tests of the package tree pass except the known HeapReadingFreshnessTest. NOT covered: records as entities, lists of single-value objects, a record with @Reference or @AdditionalData components.

Acceptance:

- A record and a single-value converter round-trip as embedded and scalar values on a real MongoDB
- Verified against a real MongoDB (not only the InMemoryDriver).

Source: update-path research, 2026-10-15, docs/research/other-clients.md pattern 16, GitHub #116, #334

Commits: e59b44b8e

### MOR-036 Re-run the reproduction on other topologies and server versions

Status **done**, priority 2, type verification, effort S

The reproduction ran on a standalone mongo:8 with PooledDriver only. Re-run on a replica set, with auth, with SingleMongoConnectDriver, on PoppyDB and on an older MongoDB (error wording and $-field handling differ), and re-check hypothesis 1 with @Entity and @Reference values.

Evidence: The update path suite (41 classes, 338 invocations, listed in docs/research/reproduction-results.md) ran against the InMemoryDriver, mongo:7.0.45, mongo:8.3.11 and mongo:9.0.4 standalone, mongo:8 with SCRAM authentication, single node replica sets of mongo:8 and mongo:9, and a single node PoppyDB, with the PooledDriver and the SingleMongoConnectDriver. Result: 0 failures on every MongoDB and on the InMemoryDriver, 14 failing methods on PoppyDB with either driver. The matrix is in reproduction-results.md. Findings: the SingleMongoConnectDriver could not connect to a standalone server and kept its connection after a rejected bulk request (MOR-068, fixed); PoppyDB answers all rejections of the update path with error 11000 and ignores ordered (MOR-069), and swallows the errors of a delete (MOR-070); hypothesis 1 for @Entity and @Reference values: findOneAndUpdate and the builder reject an entity for a @Reference field, Query.set and push embed it and the document cannot be read back (MOR-049, pinned in EntityAndReferenceValueReproductionTest). Not run: a replica set with authentication, a three node PoppyDB replica set, TLS, sharded clusters, Atlas, MongoDB before 5.0.

Acceptance:

- reproduction-results.md has a matrix of topology x result

Source: docs/research/reproduction-results.md 'could not verify'

Commits: 2fe674707

### MOR-037 Morphium.simplifyQueryObject loses predicates for repeated operator keys

Status **done**, priority 2, type defect, effort S

Morphium.java simplifyQueryObject merges the operator maps of a query with putAll, so a repeated key such as $or or $and overwrites an earlier predicate and the query silently matches too much. The merge has to combine repeated keys instead of replacing them.

Evidence: SimplifyQueryObjectTest (5 tests, 10 invocations) on mongo:8 and the InMemoryDriver: two $or conditions and two conditions on one field keep the $and, branches with different keys and equal predicates are still flattened, and an upsert-flag inc with two $or conditions updates only the documents that match both and inserts nothing. Without the change 6 of the 10 invocations fail, with it all pass. Regression: 1492 test methods (core and messaging) on the InMemoryDriver; 5 test classes failed (ChangeStreamMonitorHistoryLostBackoffTest, ReadCommandStepDownStubServerTest, SingleMongoConnectionTimeoutTest, WatchResumeTokenTest, DnsSrvResolverTest) and every one of them with Operation not permitted when it opens a server socket or resolves DNS, which the sandbox of that run did not allow; none touches the query object. They are expected to pass without the sandbox restriction and were not rerun. The acceptance names a real MongoDB; the integration case runs on it. Found on the way and filed as MOR-067: Query.toQueryObject puts the or queries into the $nor list when both are used. Not covered: the other writer methods that do not simplify the query (set).

Acceptance:

- A query that adds two $or conditions returns only documents matching both, shown by a test on a real MongoDB

Source: docs/research/plan-mor-001-002-003.md

Commits: 96ac49921

### MOR-038 Replacement documents, findOneAndUpdateEnums and Expr values still fail with POJOs in update maps

Status **done**, priority 3, type defect, effort M

After MOR-002 the operator maps are marshalled, but a replacement document, the values passed to findOneAndUpdateEnums and the values inside an Expr still reach the encoder with POJOs. Route these three paths through the same value walk.

Evidence: ExprValueUpdateTest (embedded object in an Expr, embedded objects in a document Expr) green on the InMemoryDriver and MongoDB 8 (PooledDriver); 53 related update and Expr tests unchanged on the InMemoryDriver.

Acceptance:

- A replacement document, a findOneAndUpdateEnums call and an Expr containing an @Embedded POJO store the serialised value on a real MongoDB

Depends on: MOR-002

Source: docs/research/plan-mor-001-002-003.md

Commits: 484e3093d

### MOR-039 Document pitfalls of update maps: $pull condition keys and mixed element shapes

Status **done**, priority 3, type documentation, effort S

Document that the keys inside a $pull condition are raw field names and are not translated, and what happens with mixed element shapes in $addToSet and $push, including when class_name is added to elements.

Evidence: docs/howtos/update-pitfalls.md section 9: the keys of a $pull condition are sent as given (pinned by UpdateDocumentMapperKeyTest), elements of push, addToSet and pull are written as store() writes container members (probe on the InMemoryDriver: store, addToSet of an equal element, push and pull by element agree, class_name on every element), what happens with an array of mixed shapes and how to pull by a condition. NOT verified on a real MongoDB: the equality rules of $addToSet and $pull for mixed shapes are MongoDB semantics, not measured here.

Depends on: MOR-027

Source: docs/research/plan-mor-001-002-003.md

Commits: 328b864d4

### MOR-040 fieldNameCache: inner HashMap is not thread safe

Status **done**, priority 2, type defect, effort S

AnnotationAndReflectionHelper keeps the fieldNameCache as a map of plain HashMap instances that is read and filled from several threads. Replace the inner map with a ConcurrentHashMap.

Evidence: AnnotationAndReflectionHelper field-name cache uses ConcurrentHashMap per class; the lease race test (8 threads, real MongoDB) exercises the lookup concurrently and is green. No dedicated unit test for the cache itself.

Acceptance:

- A concurrent test resolving field names for the same class from many threads passes without exceptions

Source: docs/research/plan-mor-001-002-003.md

Commits: c884c64a4

### MOR-041 Key translation for operator maps in findOneAndUpdate

Status **done**, priority 2, type implementation, effort M

Translate the keys of operator maps in findOneAndUpdate to the Mongo field names for every operator, including the key of $unset and the key and target of $rename, dotted keys through a lenient resolveFieldPath and the single-segment resolver, never through @Aliases. The translation is always on, with a kill switch (translateUpdateFieldNames, default true) and a per-query override. Two keys that resolve to the same name throw only if their values differ. An update that would write a plaintext value into an @Encrypted field is rejected. The one-argument AnnotationAndReflectionHelper constructor gets a thread safe realClassCache.

Evidence: New tests: StoredFieldNameResolverTest 19, ResolveFieldPathTest 8, UpdateDocumentMapperKeyTest 12, UpdateKeyTranslationTest 48 invocations (1 skipped: cross-operator path conflict on InMem), MorphiumConfigTest 16; all green on PooledDriver (mongo:8, v8.3.11) and InMemoryDriver. The raw-document reads of UpdateKeyTranslationTest bypass the projection to known fields that Query adds, so stray fields are really detected (the first run with asMapList was vacuous for strays). Regression subset of 38 classes: 672 tests on Mongo + InMem and 470 on InMem, 0 failures, only ReferenceCascadeTest errors (Byte Buddy does not support Java 25, the JDK of the run; unrelated). Scope kept to the decisions in docs/research/plan-mor-041.md; Query.f is unchanged (MOR-043). Correction 2026-11-12: the "all green on PooledDriver" claim held for the other classes only. UpdateDocumentMapperKeyTest was parameterised by getMorphiumInstancesInMemOnly, which yields an empty stream in a server phase, and JUnit counts that as a configuration error - 12 errors per server phase, green under --driver inmem. It uses getMorphiumInstanceForOfflineTests (in-memory instance regardless of the requested driver) now; verified with -Dmorphium.driver=single (12 errors before, 12 green after).

Acceptance:

- $set, $inc, $push and the other value operators with a Java-named key (translateCamelCase entity) are stored under the Mongo name, on a real MongoDB and on the InMemoryDriver, without a stray field
- $unset of a Java name removes the real field and $rename translates key and target
- A dotted key through a single embedded field uses the embedded class's own naming; positional, $-prefixed, unknown and @Aliases keys pass through verbatim
- With translateUpdateFieldNames=false, or the per-query override false, keys are written verbatim as in the previous release
- A collision of two keys with equal values is merged and with differing values rejected; an update of an @Encrypted field is rejected
- Resolver names match serialize() for a corpus of entities and the resolver is idempotent
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-002

Source: docs/research/plan-mor-001-002-003.md, docs/research/plan-mor-041.md

Commits: c0a2aede1, f9391c0d2

### MOR-042 Writer path: marshal values with the shared update-value walk and use one convention for single values

Status **done**, priority 3, type implementation, effort L

Query.set, push, pushAll, pull, pullAll, addToSet and addAllToSet marshal their values with the shared update-value walk, eagerly on the caller thread, in the element form, so Set, array, Map-in-Map and nested containers of @Embedded/@Entity values no longer fail on a real MongoDB or get stored as live objects by the InMemoryDriver. Output that works today stays identical (single embedded values keep class_name, a single entity keeps its _id); enum constants inside containers become name(), null list elements are kept and Enum map keys are accepted. The same PR changes findOneAndUpdate so that single values also carry class_name (one convention for update paths), fixes pullAll sending $pull, Query.set with a null value (NPE) and Query.set(Enum, ...) using toString(), and stops treating a Class value as an entity. Keys keep the strict getMongoFieldName semantics of the writer; currentDate (MOR-004), inc keys and swallowed write errors (MOR-005) are not part of this task. The marshalling covers Collection, not every Iterable.

Evidence: New: WriterMarshallingDifferentialTest 4 (KEEP rows equal a verbatim copy of the previous function, SWITCH rows asserted), WriterPathWiringTest 34 (1 skipped), WriterPathMarshallingTest 30, the repro pins of PojoInSetOperatorReproductionTest flipped (6); all green on PooledDriver (mongo:8) and InMemoryDriver. With the writer, Query and MorphiumBase changes reverted, 25 of the 34 new tests of the last two classes fail, so they test real behaviour. Regression subset of 52 classes: 564 tests on the InMemoryDriver with 2 errors (ReferenceCascadeTest: Byte Buddy does not support Java 25, the JDK of the run); on a real MongoDB plus InMem 853 tests, the failures were environmental: the Docker VM disk was full (Mongo refused writes, 14031), and after moving the data directory to tmpfs ExclusiveMessageTests.exclusiveTest and exclusivityTest still fail identically on the commit before the change (4e378f261), CoreFunctionalityTests.cachedObjectOperationsTest passed in 3 of 3 repetitions and on the baseline. Follow-ups filed: MOR-046 to MOR-049; the inc(Query, Map) finding is noted in MOR-005.

Acceptance:

- Query.set with a Set, an array, a Map-in-Map, nested lists and an enum list of @Embedded/Enum values stores the serialised value on a real MongoDB and on the InMemoryDriver
- A differential test shows that the new writer function equals a verbatim copy of the previous one for every input whose output must not change
- push, addToSet, pushAll, addAllToSet, pull and pullAll store documents with class_name for embedded elements, and pullAll with a list sends $pullAll, on a real MongoDB
- Query.set(field, null, ...) and Query.set(Enum, ...) work and use the constant name
- An invalid value throws an IllegalArgumentException directly from the call, fires no store event, and a collection mutated after the call does not change the write
- findOneAndUpdate of a single embedded value carries class_name
- The MorphiumMigrationRunner shaped upsert (Map.of(String, Date) with a @Property entity) behaves as before on a real MongoDB
- Verified against a real MongoDB (not only the InMemoryDriver).

Depends on: MOR-002

Source: docs/research/plan-mor-001-002-003.md, docs/research/plan-mor-042.md

Commits: 508f64686, ffc8ba05c

### MOR-043 Query.f should resolve field paths with resolveFieldPath

Status **done**, priority 2, type defect, effort M

Query.f returns the raw whole path after a List or Map segment (even the first segment) and the raw string for entities with @AdditionalData, so a filter on a dotted path can miss the stored name while the update, which translates the leading segments, hits it. Use resolveFieldPath for the dotted branch and decide the AdditionalData behaviour.

Evidence: QueryFieldPathTranslationTest (6 tests, 12 invocations) on mongo:8 and the InMemoryDriver: a filter on a path behind a List (lineItems.label), behind a Map (labelMap.color) and through a single embedded field, a filter and a findOneAndUpdate on the same dotted path address the same stored field, an unknown first segment is still rejected, and an entity with @AdditionalData translates a known name and a known dotted path and takes a free-form key as written. Before the change 8 of the 12 invocations failed. Regression: 1486 test methods (core and messaging) on the InMemoryDriver with only the known flaky MultithreaddedMessagingTests, and the query, key translation and shape parity tests on mongo:8 and the InMemoryDriver. Decision on AdditionalData: free-form keys cannot be rejected, so the known part of a dotted path is resolved leniently with resolveFieldPath. Not covered: a Map key with a dot, and the field operators of MongoFieldImpl, which resolve a name again.

Acceptance:

- A filter and an update on the same dotted path address the same stored field, on a real MongoDB
- Existing Query field tests stay green

Depends on: MOR-041

Source: docs/research/plan-mor-041.md

Commits: f966c6c76

### MOR-044 Version annotation with fieldName: store and filter disagree on the stored name

Status **done**, priority 3, type defect, effort S

getFields honours only @Reference and @Property field names, so serialize writes a @Version(fieldName=...) field under its Java name, while getMongoFieldName honours the annotation. This was read in the code but not reproduced.

Evidence: VersionFieldNameTest (1 test, InMemoryDriver and mongo:8 with the PooledDriver): store writes rev and not revision, the entity reads back with revision 1, a filter on the Java name finds it, a second store gives 2 and a builder update gives 3 without a second field; it failed before the change (stored under revision). ModifyValidationTest: the former rejection test now shows the builder working with the field name (insert at 1, update at 2). The version, optimistic locking and object mapper test classes pass on the InMemoryDriver (29 plus the mapper classes).

Acceptance:

- A test shows the stored name and the filter name of an @Version(fieldName=...) field, and one of the two is changed so that they agree

Source: docs/research/plan-mor-041.md

Commits: cf5cb79a7

### MOR-045 Update documents: a String value for _id of a MorphiumId entity is not coerced

Status **done**, priority 3, type defect, effort S

With key translation an id key of the update becomes _id and pins the id; a String value for an entity whose @Id is a MorphiumId is written as a String _id that the mapper cannot read back. Coerce the value or reject it.

Evidence: IdValueCoercionTest (3 tests, InMemoryDriver and mongo:8 with the PooledDriver): an upsert with $setOnInsert id as a 24 digit String stores an id that reads back through the mapper, a String that is no id is refused and nothing is written, a MorphiumId is stored as it is; two failed before the change (a String _id, no refusal). UpdateValueMarshallingTest, ModifyValuesAndKeysTest, FindOneAndUpdateUpsertTest and UpdateContractLedgerTest pass.

Acceptance:

- An upsert with $setOnInsert id as a String for a MorphiumId entity either stores an ObjectId _id that reads back or fails with a clear message, on a real MongoDB

Depends on: MOR-041

Source: docs/research/plan-mor-041.md

Commits: 4a3e489a5

### MOR-046 BufferedMorphiumWriterImpl does not marshal update values and emits push for a pull of a list

Status **done**, priority 2, type defect, effort M

For entities with @WriteBuffer on a real MongoDB the buffered writer passes the values of set, pushPull and pushPullAll to the driver raw, so embedded values, Sets and enums fail or are stored differently from the synchronous writer, and pushPullAll for PULL emits $push (BufferedMorphiumWriterImpl around lines 631-658, 944-985 and 988-1030). It is selected on a real MongoDB only, so the InMemoryDriver tests never see it.

Evidence: BufferedWriterUpdateValuesTest (5 tests, 10 invocations) on mongo:8 and the InMemoryDriver: set with an embedded object, an enum and a Set, push and addToSet of an embedded object, pushAll of embedded objects, pull of an element and pullAll of elements on a @WriteBuffer entity store the documents the synchronous writer stores. Before the change 4 of the 5 failed on mongo:8 (the three embedded cases with Unhandled Data type, pullAll grew the list from [a, b, c] to [a, b, c, a, c]); the InMemoryDriver uses the synchronous writer and passed before. BufferedWriteIsolationTest, WriteBufferCountTest, BufferedWriterConcurrentFlushTest, RaiseOnWriteErrorsTest and the writer path tests are green. Not covered: setInEntity and the other entity variants of the buffered writer, the bulk context (MOR-047).

Acceptance:

- Query.set, push, pushAll and pull on a @WriteBuffer entity store the same documents as on a synchronous entity, on a real MongoDB
- pullAll on a @WriteBuffer entity removes the elements

Depends on: MOR-042

Source: docs/research/plan-mor-042.md

Commits: 29651b94a

### MOR-047 MorphiumBulkContext.createUpdateRequest does not marshal update values

Status **done**, priority 3, type defect, effort S

The bulk context hands the values of its update requests to the driver as given (bulk/MorphiumBulkContext.java around lines 56-64), so embedded values, Sets and enums in a bulk update fail on a real MongoDB or are stored as live objects by the InMemoryDriver.

Evidence: BulkUpdateValuesTest (5 tests, 10 invocations) on mongo:8 and the InMemoryDriver: a bulk set of an embedded object, an enum and a Set, the Map variant of addSetRequest, a push of an embedded object (the same raw document as Query.push), a java.time value (the same raw document as Query.set) and set plus unset stay as expected. Before the change 8 of the 10 invocations failed on both drivers (Unhandled Data type on mongo:8, ClassCastException and live objects on the InMemoryDriver). BulkRaiseOnWriteErrorsTest, WritePathAuditContractTest, BulkOperationTest, CurrentDateReproductionTest and BufferedWriterUpdateValuesTest are green. SendMessagesBulkTest fails on a standalone mongo:8 as before (messaging needs a replica set) and passes on the InMemoryDriver. Not covered: addCustomUpdateRequest, which sends the command map as given.

Acceptance:

- A bulk update with an embedded value, a Set and an enum stores the same documents as Query.set, on a real MongoDB

Depends on: MOR-042

Source: docs/research/plan-mor-042.md

Commits: 32215e4a2

### MOR-048 MorphiumBase.setEnum looks the value up by the map value instead of the key

Status **done**, priority 3, type defect, effort S

MorphiumBase.setEnum builds the field map with values.get(est.getValue()) around line 1215, which looks up the value as if it were a key, so the value written is null unless a value equals a key. Read in the code, not reproduced.

Evidence: SetEnumTest (1 test, InMemoryDriver and mongo:8 with the PooledDriver): setEnum with an int and a String value stores 5 under counter_value and the text under label; it failed before the change (the field was not stored).

Acceptance:

- setEnum with a map of constants and values stores each value under the name of its constant, on a real MongoDB

Source: docs/research/plan-mor-042.md

Commits: d79de7ed2

### MOR-049 Writer path has no guard for @Reference and @Encrypted fields

Status **done**, priority 3, type implementation, effort M

UpdateDocumentMapper rejects an entity for a @Reference field and any write to an @Encrypted field in findOneAndUpdate; Query.set, push and pull accept both and embed the entity or store a plaintext value. Adding the guard would be a breaking change for callers who rely on it, so it needs a decision and a CHANGELOG entry.

Evidence: WriterPathGuardTest (set and push/pushAll of an entity into @Reference fields, set of plaintext into @Encrypted, ids and other fields still written) green on the InMemoryDriver and MongoDB 8 (PooledDriver); mapper key test and 29 related update and marshalling tests unchanged.

Acceptance:

- Query.set of an entity into a @Reference field and of a plaintext value into an @Encrypted field fail with a clear message, or the decision to keep the behaviour is documented in the Javadoc and the CHANGELOG

Depends on: MOR-042

Source: docs/research/plan-mor-042.md

Commits: 86dc10302

### MOR-050 Update builder: updateOne, updateMany and UpdateResult

Status **done**, priority 2, type implementation, effort M

Add the count terminals to the update builder: updateOne and updateMany through the update command, with a package-private Query.updateMapped that turns writeErrors into a MorphiumDriverException (counts in the message, writeConcernError handled, no int cast of n). UpdateResult is a final class with getMatchedCount (n minus upserted), getModifiedCount, getUpsertedId converted to the @Id type, and isAcknowledged. Sort on updateOne is rejected until the InMemoryDriver honours it and the server capability is checked. Serves the Jakarta Data UPDATE count (MOR-018).

Evidence: ModifyCountTest 32 invocations (16 tests) and UpdateResultTest 5, green on PooledDriver (mongo:8, v8.3.11) and InMemoryDriver: counts for updateMany/updateOne, a no-op update modifies 0, upsert that inserts (matched 0, upserted id converted to String and MorphiumId, filter id kept), a lost conditional upsert and a unique index violation in a multi update are duplicate keys on both drivers (isDuplicateKey), arrayFilters, version incremented on every matched document, cache cleared, rejected options. Mutation check: with the writeErrors normalisation disabled the two duplicate key tests fail on mongo:8. Regression subset (66 classes): 883 tests on the InMemoryDriver with 2 errors (ReferenceCascadeTest, Byte Buddy does not support Java 25); on a real MongoDB plus InMem 1051 tests, the same eight known failures as before (ReferenceCascadeTest, ExclusiveMessageTests x2, CoreFunctionalityTests.cachedObjectOperationsTest, intermittent LastAccessTest.testLastAccessInc, see MOR-042/MOR-009), no new one. Not covered: unacknowledged write concerns (w:0) are only unit tested through UpdateResult, PoppyDB, SingleMongoConnectDriver, replica sets.

Acceptance:

- updateMany reports matched and modified counts, a second identical call reports modified 0, on a real MongoDB and on the InMemoryDriver
- An upsert reports the upserted id and matched 0
- A duplicate key raises an exception with isDuplicateKey() true on both drivers
- arrayFilters work with updateMany

Depends on: MOR-006

Source: docs/research/plan-mor-006.md

Commits: 07e929f6f

### MOR-051 InMemoryDriver: reject path conflicts in update documents like MongoDB

Status **done**, priority 3, type defect, effort S

A real MongoDB rejects an update document that touches the same path twice or a path and its child (set a and set a.b, set and inc on one field) with code 40. The InMemoryDriver accepts them, so raw-map users get a different result per driver.

Evidence: Contract suite (FieldOperator, ArrayOperator, UpsertAndError, StatementIsolation, UpdateContractLedgerTest; 26 invocations, 149 statements, each as update command and as findAndModify) green on PooledDriver (mongo:8) and on the InMemoryDriver; the pins of this task are gone, only MOR-055 and MOR-056 are still pinned. Before the driver change (pins removed, 24 cases added, all of them green on mongo:8) 46 distinct cases failed on the InMemoryDriver. The harness now also compares the collection after an error (.unchanged(), multi update: the documents before the error). Conflict cases (40): set a plus set a.b, set plus inc, set plus unset, parent set plus child unset, push plus pull, set plus setOnInsert, rename target plus set, and an upsert with a conflict inserts nothing. Paths are compared segment by segment on the literal statement. An index of an array next to a $[] or $[id] of the same array (a.$[] against a.0 or a.1.x) conflicts too (40, probed on mongo:8); two positional paths of one array and $ against an index do not. Not detected: two $[id] paths that address the same element (40 at runtime). Added in d017357da. InMemoryDriver, runtests.sh --driver inmem --parallel 8: 2337 test methods; failures only in ReferenceCascadeTest, LazyLoadingTest and ReferenceTest (Byte Buddy does not support Java 25, the JDK of the run), TtlCappedTest.updatingTheTtlFieldPushesOutTheOldExpiryNotJustTheNewOne (fails the same way on the base commit 70b0bce71) and MultithreaddedMessagingTests (timing: another method fails per run on the base commit too, the method that failed here passes alone 3 of 3). No new failure.

Acceptance:

- The InMemoryDriver rejects set a plus set a.b, set plus inc, set plus unset, a parent set plus a child unset and push plus pull on one path with code 40, like mongo:8
- The pinned deviations in the update contract suite that name this task are removed

Source: docs/research/plan-mor-006.md

Commits: 247a3f1d1, 302718c42

### MOR-052 updateLastAccess writes the untranslated Java field name

Status **done**, priority 3, type defect, effort S

Query.findOneAndUpdateMapped ends with updateLastAccess, a second non-atomic update command for @LastAccess entities that sets the Java field name with a Long. With camel case translation the real field is not updated. Read in the code, not reproduced.

Evidence: LastAccessStoredNameTest (1 test, InMemoryDriver and mongo:8 with the PooledDriver): an entity with @LastAccess fields of the types Date, long and String reads back and the raw document holds a Date under last_seen_at, a number under access_millis and the formatted text under access_text, and no field under the Java names; it failed before the change (the Date field held a number). LastAccessTest and AutoVariableTest pass. The assumption of the task, the Java field name, was wrong for these entities: getFields already returns the stored names; the defect was the type of the value.

Acceptance:

- After a findOneAndUpdate on an @LastAccess entity the stored last-access field is updated under its stored name, on a real MongoDB

Source: docs/research/plan-mor-006.md

Commits: ec1aeeec1

### MOR-053 InMemoryDriver: type checks of the update operators ($inc, $mul, $push, $addToSet, $pull, $pop)

Status **done**, priority 2, type defect, effort M

Found by the update contract suite (MOR-028). A real MongoDB rejects $inc and $mul on a string or null and with a non-numeric operand (code 14), $push and $addToSet on a field that is not an array (code 2), $pop on a non-array (code 14) and $pull on a non-array (code 2), and a failing statement changes nothing. The InMemoryDriver ignores $inc, $mul and $pull on the wrong type without an error, applies the other operators of the statement before the failing one, and fails $push, $addToSet and $pop with an exception that is not a MorphiumDriverException. Tests that run on the InMemoryDriver therefore pass with updates that a real MongoDB refuses.

Evidence: Contract suite (FieldOperator, ArrayOperator, UpsertAndError, StatementIsolation, UpdateContractLedgerTest; 26 invocations, 149 statements, each as update command and as findAndModify) green on PooledDriver (mongo:8) and on the InMemoryDriver; the pins of this task are gone, only MOR-055 and MOR-056 are still pinned. Before the driver change (pins removed, 24 cases added, all of them green on mongo:8) 46 distinct cases failed on the InMemoryDriver. The harness now also compares the collection after an error (.unchanged(), multi update: the documents before the error). Type cases: $inc and $mul on a string, on null and with a non-numeric operand (14), $mul of null, $push/$addToSet on a non-array and on null (2), $push with an $each that is no array (2), $pull on a non-array and on null (2), $pop on a non-array and on null (14), a failing statement after a successful operator and a failing multi update (documents before the error kept). UpdateAtomicityTest: the document is restored, a failing multi update still delivers the change stream events of the documents it changed (mutation checked: dispatching the events after the unlock outside the finally block fails the test). Behaviour change: $inc/$mul on an explicit null used to count as 0 and now fails like on mongo:8. InMemoryDriver, runtests.sh --driver inmem --parallel 8: 2337 test methods; failures only in ReferenceCascadeTest, LazyLoadingTest and ReferenceTest (Byte Buddy does not support Java 25, the JDK of the run), TtlCappedTest.updatingTheTtlFieldPushesOutTheOldExpiryNotJustTheNewOne (fails the same way on the base commit 70b0bce71) and MultithreaddedMessagingTests (timing: another method fails per run on the base commit too, the method that failed here passes alone 3 of 3). No new failure.

Acceptance:

- The InMemoryDriver raises a MorphiumDriverException with the same code as mongo:8 for each of these cases, before any change of the document (a multi update stops at the first error without a rollback of earlier documents)
- The pinned deviations in the update contract suite that name this task are removed

Source: docs/research/plan-mor-028.md

Commits: 247a3f1d1

### MOR-054 InMemoryDriver: validate the shape of an update document (unknown operator, mixed fields, _id, names)

Status **done**, priority 2, type defect, effort S

Found by the update contract suite (MOR-028). A real MongoDB rejects an unknown operator and operators mixed with plain fields (code 9), a change of _id (code 66), an empty field name (code 56), $rename onto itself or with a non-string target (code 2) and an arrayFilters identifier that the update does not use (code 9). The InMemoryDriver applies a change of _id, stores a field with an empty or numeric name, ignores a rename onto itself, and fails the other cases with an exception that is not a MorphiumDriverException.

Evidence: Contract suite (FieldOperator, ArrayOperator, UpsertAndError, StatementIsolation, UpdateContractLedgerTest; 26 invocations, 149 statements, each as update command and as findAndModify) green on PooledDriver (mongo:8) and on the InMemoryDriver; the pins of this task are gone, only MOR-055 and MOR-056 are still pinned. Before the driver change (pins removed, 24 cases added, all of them green on mongo:8) 46 distinct cases failed on the InMemoryDriver. The harness now also compares the collection after an error (.unchanged(), multi update: the documents before the error). Shape cases: unknown operator and operators mixed with fields (9, also if nothing matches), a field in front of an operator (52), a modifier that is no document (9), a change of the _id by $set of another value, $unset, $rename and a replacement (66; $set of the same value works), empty field name, empty path segment and trailing dot (56), $rename onto itself, into a child of the source and with a non-string target (2), unused arrayFilters identifier (9). Probed against mongo:8 with mongosh first (codes and the cases without a match). Also: $pop with an operand other than 1 or -1, a fraction or a string (9; 1.0 works), an upsert whose update changes the _id named by the filter (66, also with $setOnInsert, $inc and a replacement; a double for an int is another value). Added in d017357da. InMemoryDriver, runtests.sh --driver inmem --parallel 8: 2337 test methods; failures only in ReferenceCascadeTest, LazyLoadingTest and ReferenceTest (Byte Buddy does not support Java 25, the JDK of the run), TtlCappedTest.updatingTheTtlFieldPushesOutTheOldExpiryNotJustTheNewOne (fails the same way on the base commit 70b0bce71) and MultithreaddedMessagingTests (timing: another method fails per run on the base commit too, the method that failed here passes alone 3 of 3). No new failure.

Acceptance:

- The InMemoryDriver raises a MorphiumDriverException with the same code as mongo:8 for each of these cases and changes nothing
- The pinned deviations in the update contract suite that name this task are removed

Source: docs/research/plan-mor-028.md

Commits: 247a3f1d1, 302718c42

### MOR-055 InMemoryDriver: number and BSON comparison semantics of $inc, $mul, $min, $max and $addToSet

Status **done**, priority 2, type defect, effort M

Found by the update contract suite (MOR-028). $inc on an int that overflows wraps around to a negative int in the InMemoryDriver, a real MongoDB widens to a long. $mul of an int by a double and $min / $max across types (a number against a string) or with an equal value of another number type fail with an exception, a real MongoDB follows the BSON comparison order. $addToSet treats 1 and 1.0 as different values and a document with another field order as equal, a real MongoDB does the opposite. A wrapped counter is silent data corruption in tests.

Evidence: The seven pins of this task are removed from FieldOperatorContractTest and ArrayOperatorContractTest, and the contract suite (83 invocations including the ledger test) passes on mongo:8 and on the InMemoryDriver. Without the driver change 3 of the 6 contract methods fail on the InMemoryDriver. The cases: inc of an int that overflows becomes a long, mul of an int by a double is a double, max and min across types follow the BSON order, max of an equal value of another number type keeps the old value, addToSet treats 1 and 1.0 as equal and a document with another field order as different. Regression: 1486 test methods (core and messaging) on the InMemoryDriver with only the known flaky MultithreaddedMessagingTests. Not covered: Decimal128 and BigInteger operands, the comparison of binary data, ids and regular expressions beyond their type order, and the operators of aggregation expressions.

Acceptance:

- The InMemoryDriver gives the results of mongo:8 for the cases of the update contract suite that name this task
- The pinned deviations in the update contract suite that name this task are removed

Source: docs/research/plan-mor-028.md

Commits: c60b7348a

### MOR-056 InMemoryDriver: upsert seeds the equalities of a single-branch $or

Status **done**, priority 3, type defect, effort S

Found by the update contract suite (MOR-028). A real MongoDB seeds the document of an upsert from the equality of a $or with a single branch, the InMemoryDriver ignores it, so the inserted document lacks the field.

Evidence: The contract case upsert seeds a single-branch $or passes on mongo:8 and the InMemoryDriver (pin removed), and InMemInsertCopyAndOrSeedTest covers a single-branch $or inside an $and and that a multi-branch $or still seeds nothing. Without the driver change 3 of the 5 tests of that class fail. Regression: 1487 test methods (core and messaging) on the InMemoryDriver with only the known flaky MultithreaddedMessagingTests. Not covered: null equalities, which the InMemoryDriver still drops (documented divergence).

Acceptance:

- An upsert with a single-branch $or inserts the seeded field on the InMemoryDriver, like mongo:8
- The pinned deviation in the update contract suite is removed

Source: docs/research/plan-mor-028.md

Commits: de3ca1859

### MOR-057 InMemoryDriver: an inserted document is stored by reference

Status **done**, priority 3, type defect, effort S

Found by the update contract suite (MOR-028). InsertMongoCommand on the InMemoryDriver stores the map the caller passed, so a later update through the driver changes the caller's own map (and a change of the map changes the stored document). A wire driver serialises the document and cannot do either. Morphium.store() is not affected because the mapper creates a new map per call; raw command users and test fixtures are.

Evidence: The contract case anInsertedDocumentIsNotKeptByReference now expects the unchanged document of the caller on every driver (pin removed), and InMemInsertCopyAndOrSeedTest covers a change of the caller map and of a nested document and list after the insert, that the generated _id is not written into the caller map, and that the field order of the stored document is kept. UpdateContractLedgerTest accepts a suite without pinned deviations and tests its pin pattern. Regression as for MOR-056. Not covered: the stored copy of documents inserted through the bulk context, which goes through the same insert method.

Acceptance:

- After an insert and an update on the InMemoryDriver the document the caller passed to the insert is unchanged
- The pinned deviation in StatementIsolationContractTest is replaced by the common expectation

Source: docs/research/plan-mor-028.md

Commits: de3ca1859

### MOR-058 InMemoryDriver: findAndModify does not reject what the update command rejects

Status **done**, priority 2, type defect, effort S

Found by the update contract suite (MOR-028). The InMemoryDriver update command rejects a field name with a leading dollar sign (code 52) and setting a field below a scalar or below an array with a non-numeric segment (code 28), like a real MongoDB. The findAndModify path of the InMemoryDriver, which the lease and counter use cases run through, silently accepts all three: it stores nothing, or leaves the document unchanged, and reports success.

Evidence: Contract suite (FieldOperator, ArrayOperator, UpsertAndError, StatementIsolation, UpdateContractLedgerTest; 26 invocations, 149 statements, each as update command and as findAndModify) green on PooledDriver (mongo:8) and on the InMemoryDriver; the pins of this task are gone, only MOR-055 and MOR-056 are still pinned. Before the driver change (pins removed, 24 cases added, all of them green on mongo:8) 46 distinct cases failed on the InMemoryDriver. The harness now also compares the collection after an error (.unchanged(), multi update: the documents before the error). findAndModify cases: dollar prefixed field name (52), field below a scalar and below an array with a non-numeric segment (28), now also unchanged afterwards, plus UpdateAtomicityTest.findAndModifyFailsWithTheCodeAndInsertsNothingOnUpsert (public findAndOneAndUpdate raises the code, an upsert with an error inserts nothing). A statement without a match is validated too. InMemoryDriver, runtests.sh --driver inmem --parallel 8: 2337 test methods; failures only in ReferenceCascadeTest, LazyLoadingTest and ReferenceTest (Byte Buddy does not support Java 25, the JDK of the run), TtlCappedTest.updatingTheTtlFieldPushesOutTheOldExpiryNotJustTheNewOne (fails the same way on the base commit 70b0bce71) and MultithreaddedMessagingTests (timing: another method fails per run on the base commit too, the method that failed here passes alone 3 of 3). No new failure.

Acceptance:

- findAndModify on the InMemoryDriver raises the same error as mongo:8 for these cases and changes nothing
- The pinned deviations in the update contract suite that name this task are removed

Source: docs/research/plan-mor-028.md

Commits: 247a3f1d1

### MOR-059 Query, entity and bulk write paths swallow the writeErrors of the update reply

Status **done**, priority 1, type defect, effort M

Found by the write path audit (MOR-005), measured on mongo:8. The update command reports a rejected statement (duplicate key, a path below a scalar, a pull on a non-array) in the reply and does not throw. Every path through MorphiumWriterImpl and the bulk context ignores that reply and returns normally: Query.set, set(Map), setEnum, unset, inc and dec (all number types, enum variants), push, pushAll, pull, pullAll, Morphium.addToSet, currentDate, inc/dec with a Map, setInEntity, unsetInEntity, push(entity) and the bulk requests. The caller sees success while nothing was written. Only Morphium.inc(entity) and dec(entity) raise. Related to GitHub #408 (writeConcernError ignored). Query.updateMapped (MOR-050) already normalises the reply and is the model: a writeErrors entry becomes a MorphiumDriverException with the code of the first error, isDuplicateKey() works.

Evidence: Every write path of the audit table raises: WritePathAuditContractTest (4 tests, probes of 37 paths) asserts on mongo:8 (v8.3.x) a MorphiumDriverException with the server code (11000 / 28 / 2), isDuplicateKey() for the unique violations, the write errors and an unchanged document for Query.set/set(Map)/setEnum/unset/inc/dec/push/pushAll/pull/pullAll, Morphium.addToSet/currentDate/inc(Map)/dec(Map), setInEntity/unsetInEntity/push/inc/dec(entity) and the bulk requests (BulkWriteException); RaiseOnWriteErrorsTest (13 tests) and BulkRaiseOnWriteErrorsTest (6): the per-query override and the configuration switch bring the old behaviour back (real MongoDB), an async callback gets onOperationError once and never onOperationSucceeded, a multi update keeps the documents before the error and says so, the post-update event still fires, updateUsingFields and the versioned store paths raise the duplicate key instead of a VersionMismatchException, an ordered bulk stops at the first rejected request and an unordered one runs all of them (partial counts on the exception), a rejected bulk insert raises; WriteReplyErrorsTest (7, pure) for the normaliser including WriteConcernNotSatisfiedException. Regression: 1377 test methods (tags core and messaging) on the InMemoryDriver with only the known failures (LazyLoadingTest, ReferenceCascadeTest, ReferenceTest: Byte Buddy does not support Java 25; MultithreaddedMessagingTests: timing) plus CurrentDateReproductionTest, which pinned the old silent behaviour and was flipped; 1229 invocations of the update, upsert, builder, lease, contract, bulk and reproduction classes on mongo:8 and the InMemoryDriver with the known failures only (ExclusiveMessageTests x2, ReferenceCascadeTest). Follow-up on a single-node mongo:8 replica set (commit 161e9f9a3): WriteConcernErrorTest (4) - Query.set and inc(entity) raise WriteConcernNotSatisfiedException with the data applied, the query override returns the reply with the writeConcernError, a bulk wraps it in a BulkWriteException with the counts; BufferedWriteIsolationTest (2, both drivers, mutation checked) - a rejected collection of the buffered flush does not keep the other one from being written and reports to its callbacks; TransactionTest, ExclusiveMessageTests, ExclusiveMessageBasicTests, AnsweringBasicTests, AdvancedMessagingTests, RaiseOnWriteErrorsTest and BulkRaiseOnWriteErrorsTest are green there. Not covered: a failing statement inside a real transaction beyond TransactionTest, the store() and delete paths (MOR-064, MOR-065).

Acceptance:

- Each path of the audit table in docs/research/audit-write-paths.md raises a MorphiumDriverException when the server rejects the statement, on a real MongoDB
- The pinned deviation MOR-059 in WritePathAuditContractTest is removed
- The behaviour change is in the CHANGELOG (a rejected write used to be silent)

Source: docs/research/audit-write-paths.md, GitHub #408

Commits: c0efc3677, 7d444f31c, 94baaeaa8, 5ebfd40b9, 89011678e, a9451e74b, 6ba62ac72

### MOR-060 Write paths that write the Java field name: inc/dec with a Map and dotted paths through embedded documents

Status **done**, priority 2, type defect, effort S

Found by the write path audit (MOR-005), measured on mongo:8 and on the InMemoryDriver. Morphium.inc(Query, Map), inc(Map<Enum,Number>, Query) and dec(Query, Map) put the keys of the map into $inc without translation (MorphiumWriterImpl.inc(Query, Map) copies the map), so counterValue is written next to the stored counter_value. Query.set, Query.inc and Morphium.currentDate with a dotted path through an @Embedded document (box.innerValue) translate the first segment but write the second as given, next to the stored box.inner_value; the update builder (resolveFieldPath) translates the same path correctly.

Evidence: WritePathAuditContractTest (translation probes, 37 paths) green on PooledDriver (mongo:8, v8.3.x) and InMemoryDriver with no pinned deviation left: inc(Query, Map), inc(Map<Enum,Number>, Query), dec(Query, Map) and the dotted paths through an embedded document of Query.set, Query.inc and Morphium.currentDate write the stored name. Regression (1166 invocations on both drivers) shows only the known failures (ReferenceCascadeTest, ExclusiveMessageTests x2, TransactionTest needs a replica set).

Acceptance:

- The three Map variants and the dotted paths of Query.set, Query.inc and currentDate write the stored name, on both drivers
- The pinned deviation MOR-060 in WritePathAuditContractTest is removed

Source: docs/research/audit-write-paths.md

Commits: fa03a4142

### MOR-061 Query.dec(field, Integer) turns an int counter into a double

Status **done**, priority 3, type defect, effort S

Found by the write path audit (MOR-005). Query.dec(String, Integer) resolves to the Number overload of Morphium.dec, which subtracts amount.doubleValue(), so a decrement of an int or long field stores a double (5 becomes 5.0). dec(field, int) and dec(field, long) keep the type; inc has no such asymmetry.

Evidence: decKeepsTheNumberTypeOfTheAmount on mongo:8 and the InMemoryDriver: dec with an Integer amount keeps an int field an int, a Long amount makes it a long as inc does, a Double amount a double; the Number overloads of Query, Morphium and the entity variants negate in the type of the amount.

Acceptance:

- dec with an Integer or Long amount keeps the number type of the field, on a real MongoDB

Source: docs/research/audit-write-paths.md

Commits: fa03a4142

### MOR-062 Morphium.dec(Query, Map) and dec(Map, Query) increment instead of decrement

Status **done**, priority 2, type defect, effort S

Found by the write path audit (MOR-005), measured on mongo:8 and on the InMemoryDriver. MorphiumBase.dec(Query, Map<String,Number>) and dec(Map<Enum,Number>, Query) pass the amounts to the writer's inc(Query, Map) without negating them, so dec(query, {counter: 1}) adds 1. The single-field dec variants negate.

Evidence: decWithAMapDecrements on mongo:8 and the InMemoryDriver: dec(Query, Map) and dec(Map<Enum,Number>, Query) subtract the amounts and write the stored name; the audit probe that provoked a collision with dec by -1 is raised/unchanged as before.

Acceptance:

- dec with a Map subtracts the amounts, on a real MongoDB and on the InMemoryDriver
- The pinned deviation MOR-062 in WritePathAuditContractTest is removed

Source: docs/research/audit-write-paths.md

Commits: fa03a4142

### MOR-063 quarkus-morphium migration lock: recognise a held lock by isDuplicateKey()

Status **done**, priority 2, type defect, effort S

MorphiumMigrationRunner.acquireLock (quarkus-morphium/runtime) takes the lock with an upsert (Query.set(update, true, false)) and recognises a held lock only by e.getMessage().contains("duplicate key"). Since MOR-059 the write raises a MorphiumDriverException for the lost upsert; the message of the normaliser contains the server text, so the check still matches, but it is fragile, and a WriteConcernNotSatisfiedException (the lock IS written) is rethrown as a failure of the run while the lock stays held for its TTL. Use MorphiumDriverException.isDuplicateKey() and treat WriteConcernNotSatisfiedException as acquired (or release the lock).

Evidence: MorphiumMigrationRunnerLockTest (5 tests, runtime module, Mockito): a duplicate key code or a duplicate key in the write errors is reported as a held lock whatever the message says, a message that only sounds like one is thrown as it is, another failure is thrown as it is, a WriteConcernNotSatisfiedException is an acquired lock; 4 of the 5 failed before the change. MorphiumMigrationLockRealMongoTest (3 tests, mongo:8): a lock of another instance is reported as held and left untouched, an expired lock is taken over, a second runner is told that the lock is held while the first runs on and releases the lock. The runtime unit tests (88) and MorphiumMigration* (12 with the new ones) pass. Not covered: a real write concern error on a replica set (needs a single-node replica set and a lock entity with w:2); that the run proceeds when the later writes of the run (renewal, changelog) fail with the same write concern error as well.

Acceptance:

- A held lock is reported as "lock held" through isDuplicateKey(), tested against a real MongoDB with two runners
- A write concern error while taking the lock does not leave a lock held by an aborted run

Source: docs/research/plan-mor-059.md

Commits: 01504fbb0

### MOR-064 store() of an existing entity swallows a rejected update (StoreMongoCommand)

Status **done**, priority 2, type defect, effort M

Follow-up of MOR-059, not covered by it: StoreMongoCommand.execute() delegates to UpdateMongoCommand, and the store paths of MorphiumWriterImpl (store, storeList, the non-versioned update half) do not look at the writeErrors of the reply. A unique index violation on the store() of an existing entity is presumably silent (the versioned paths raise since MOR-059). Verify on a real MongoDB, then raise like the other paths (switch, async callbacks, FailedStore for storeList with continueOnError).

Evidence: StoreRaisesOnRejectedUpdateTest (5 tests, 10 invocations, 1 skipped) on mongo:8 and the InMemoryDriver: store() of an existing entity raises the duplicate key and changes nothing, storeList raises and fires no postStore for the rejected entity, storeList(list, collection, true) reports exactly the rejected entity as a FailedStore (index in the original list, MorphiumDriverException with isDuplicateKey) and stores the entities before AND after it (unordered), a successful store still works, with WriterSettings.raiseOnWriteErrors off the rejection is ignored as before (real MongoDB). Regression: 1382 test methods (core and messaging tags) on the InMemoryDriver with only the known failures (LazyLoadingTest, ReferenceCascadeTest, ReferenceTest: Byte Buddy on Java 25; MultithreaddedMessagingTests: timing) plus WriteConcernErrorTest, whose provider was empty in an inmem-only run and now skips; 1263 invocations of the update, store, bulk, contract and reproduction classes on mongo:8 and the InMemoryDriver with the known failures only (ReferenceCascadeTest x2, CoreFunctionalityTests.cachedObjectOperationsTest, timing). The InMemoryDriver reports a rejected statement of an unordered update command in the reply (with its index) and goes on. Not covered: the async-callback store variants (the callback variant rethrows a RuntimeException as before), a write concern error during store.

Acceptance:

- store() and storeList() of an existing entity raise a MorphiumDriverException (isDuplicateKey) for a unique index violation, on a real MongoDB; with continueOnError the FailedStore carries it

Source: docs/research/plan-mor-059.md

Commits: 2209bb92e

### MOR-065 Delete paths ignore the writeErrors of the delete reply

Status **done**, priority 3, type defect, effort S

Follow-up of MOR-059: DeleteMongoCommand is the same hole as the update command; Query.remove and Morphium.delete do not look at the reply (the bulk context does since MOR-059). Verify which server errors a delete can report (a write concern error, a failing collation) and raise them like the update paths.

Evidence: DeleteRaisesOnRejectedDeleteTest (8 tests, 16 invocations, 2 skipped: the write concern tests on the InMemoryDriver) on a single-node replica set (mongo:8) and the InMemoryDriver: a delete with an unknown query operator raises the MorphiumDriverException with code 2 and deletes nothing (Query.remove and Morphium.remove), the async callback gets onOperationError once, the per-query override and the configuration switch bring the reply back, a successful remove of a query, an entity and a list still works, and a delete that misses its write concern (w:2 on one node) raises WriteConcernNotSatisfiedException with the data deleted, for a query and for an entity. The InMemoryDriver now reports an unparsable delete query as code 2 in the reply, like mongod. Regression: 1480 test methods (core and messaging) on the InMemoryDriver, only the known flaky MultithreaddedMessagingTests failed. Not covered: the delete of the bulk context (raises since MOR-059), cascade deletes and the TTL index.

Acceptance:

- A rejected delete raises a MorphiumDriverException, on a real MongoDB

Source: docs/research/plan-mor-059.md

Commits: 0026ad543

### MOR-067 Query.toQueryObject puts the or queries into the $nor list when both are used

Status **done**, priority 2, type defect, effort S

Found while testing MOR-037. Query.toQueryObject builds the $or list and then the $nor list from the same list variable without resetting it when the query has no $and expression: a query with one or() and one nor() becomes {$or: [A, B], $nor: [A, B]}, which matches nothing, instead of {$or: [A], $nor: [B]}. With an $and expression the or branch is fine and the nor branch has the same problem. Reproduced on the InMemoryDriver; the query object is built on the client, so every driver is affected.

Evidence: QueryOrNorTest (4 tests, 8 invocations) on mongo:8 and the InMemoryDriver: a query with or() and nor() builds {$or: [own queries], $nor: [own queries]}, with an $and condition both stay inside the $and, a query with only or() or only nor() is unchanged, and the documents that the query returns from mongo:8 and from the InMemoryDriver are the ones that match the or and not the nor. Without the change 5 of the 8 invocations fail (the query object contained the or and the nor queries in both lists). Regression: 1496 test methods (core and messaging) on the InMemoryDriver, all passed.

Acceptance:

- A query with or() and nor() produces an $or with its own queries and a $nor with its own queries, shown by a test on a real MongoDB

Source: morphium-core/src/main/java/de/caluga/morphium/query/Query.java

Commits: 92455e3fd

### MOR-068 SingleMongoConnectDriver: cannot connect to a standalone server, and a rejected bulk request keeps its only connection

Status **done**, priority 2, type defect, effort S

Found by the topology matrix of MOR-036. (1) connect() compared the host seed with HelloResult.getHosts(), which a standalone server does not send: a NullPointerException, reported as max retries exceeded, so the driver could not be used with a standalone mongod at all. (2) The bulk context of the driver claimed its one connection per request and released it only on success; a rejected insert throws from execute(), the connection stayed claimed and the next call of the driver waited until its timeout (MOR-059 made rejections throw more often). Not seen before because the test base excludes the SingleMongoConnectDriver unless it is asked for.

Evidence: SingleConnectDriverTopologyTest (connect, store, inc, set, read) passes with the SingleMongoConnectDriver on a standalone mongo:8, a single node replica set and a mongo:8 with authentication; before the change it failed on the standalone server with the NullPointerException in connect(). BulkRaiseOnWriteErrorsTest, RaiseOnWriteErrorsTest and BufferedWriterUpdateValuesTest pass with the driver (before, aRejectedInsertIsRaisedToo ran into the 5 minute timeout because the next query waited for the connection that the rejected insert kept). The update path suite (41 classes, 338 invocations) with the SingleMongoConnectDriver: green on mongo:8 standalone. Found on the way and fixed in the tests: RaiseOnWriteErrorsTest kept the only connection of the driver while it queried, and two buffered writer tests called dropCollection for a @WriteBuffer entity, which is queued and runs asynchronously, so a late drop could delete the document of the test. Not covered: a replica set with authentication (the topology matrix has authentication on a standalone server only).

Acceptance:

- The SingleMongoConnectDriver connects to a standalone server, to a replica set and to a server with authentication, and writes and reads
- A rejected bulk request does not block the next call of the driver

Source: docs/research/reproduction-results.md (topology matrix)

Commits: 23754ea9b

### MOR-069 PoppyDB: the update fast path reports every error as 11000 and ignores the ordered flag

Status **done**, priority 2, type defect, effort S

Found by the topology matrix of MOR-036 (update contract suite against a single node PoppyDB, PooledDriver). MongoCommandHandler.processUpdateDirect catches every exception of driver.update and writes writeErrors with the fixed code 11000, although the driver sets the code of mongod (2, 9, 14, 40, 52, 56, 66): all 56 rejection cases of the contract suite come back as duplicate key errors. The statements ARE rejected, only the code is wrong. The loop also goes on after the first error, so an ordered update (the default) applies the statements behind it, which mongod does not. processInsertDirect uses the code of the exception when it has one; the update path should do the same, and stop at the first error unless ordered is false.

Evidence: FastPathOptionsTest (11 tests, 4 new): a rejected statement keeps the code of the driver (66 for a changed _id), an untyped failure ($pullAll on a string) is a BadValue (2), an ordered update stops at the first rejected statement, ordered:false goes on; the first two and the ordered stop failed before the change. The contract suites (*Contract*, 20 tests) against a single node PoppyDB with the PooledDriver: 19 pass; WritePathAuditContractTest.aRejectedWriteIsRaised no longer reports a wrong code (the pullAll(field) case was one) but 9 statements that mongod rejects are accepted by PoppyDB (MOR-097). poppydb module: 693 tests, 12 fail (ForeignResumeTokenRegistrationBurstTest, ServerRestartResumeTest, PriorityTakeoverUnderLoadTest, FailoverTests, MessagingInsertFastPathTest, AuthTlsWireE2ETest, RsInternalAuthTlsTest, PoppyDBCLIConfigIntegrationTest); the same 12 fail again when the classes are run alone, and five of the classes (6 tests) fail the same way without this change; the other three were not run on the baseline (messaging indexes not built within 5s and similar environment symptoms). The generic path of MongoCommandHandler (update through the wire command classes) is not changed.

Acceptance:

- The update contract suite passes against PoppyDB with the PooledDriver except for the cases that depend on the query planner
- An ordered update stops at the first rejected statement

Source: poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java

Commits: ff9e3d5c5

### MOR-070 PoppyDB: the delete fast path swallows errors

Status **done**, priority 3, type defect, effort S

Found by the topology matrix of MOR-036. MongoCommandHandler.processDeleteDirect catches every exception of driver.delete, logs a warning and answers ok with the count of what was deleted, without writeErrors. A delete with a query mongod refuses (an unknown operator) looks successful to the client; DeleteRaisesOnRejectedDeleteTest fails against PoppyDB for this reason (the InMemoryDriver reports the rejection in its own command path since MOR-065).

Evidence: FastPathOptionsTest (14 tests, 3 new): a delete with an unknown operator is answered with writeErrors (index 0, code 2) and deletes nothing, an ordered delete stops at the first rejected statement while ordered:false runs the next one, a successful delete still answers the count; the first two failed before the change. DeleteRaisesOnRejectedDeleteTest against a single node PoppyDB with the PooledDriver: 8 tests, 0 failures, 2 skipped (it failed for this reason before).

Acceptance:

- A delete with an unparsable query is answered with a writeErrors entry (code 2) by PoppyDB, like by mongod

Source: poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java

Commits: 5c96f6fe8

### MOR-071 Query.set and findOneAndUpdate(Map) maintain neither @Version nor a field-only @LastChange

Status **done**, priority 3, type defect, effort S

Found while writing docs/howtos/update-pitfalls.md (MOR-027). The builder (MOR-009) increments @Version and sets @LastChange also when the annotation sits on the field only. The writer path (Query.set, push, ... and findOneAndUpdate(Map)) does not touch the version, and handleLastChange in MorphiumWriterImpl looks for the annotation on the class, so a field-only @LastChange (which store() and the builder accept) is not set. UpdateEntryPointsLifecycleTest pins the current behaviour on mongo:8 and the InMemoryDriver. Decide: bring the writer path to the builder rule, or document the difference as the contract.

Evidence: UpdateEntryPointsLifecycleTest (pins flipped: Query.set sets a field-only @LastChange and keeps the version; an explicit value for the field is kept; findOneAndUpdate(Map) unchanged) green on the InMemoryDriver and MongoDB 8 (PooledDriver); AutoVariableTest, LastAccessTest, ModifyAutoValuesTest, ModifyOperatorsTest, WriterPathMarshallingTest, QueryUpdateOperatorsTest unchanged on the InMemoryDriver. The buffered writer does not call handleLastChange and is not changed.

Acceptance:

- Query.set and findOneAndUpdate(Map) set a field-only @LastChange, or the contract page says why not
- The pins in UpdateEntryPointsLifecycleTest flip to the decision

Source: morphium-core/src/main/java/de/caluga/morphium/writer/MorphiumWriterImpl.java handleLastChange, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/UpdateEntryPointsLifecycleTest.java

Commits: e64af8242

### MOR-072 The update builder, findOneAndUpdate(Map), updateOne and updateMany fire no storage-listener update events

Status **done**, priority 3, type defect, effort M

Found by MOR-031. MorphiumStorageListener.preUpdate/postUpdate (Morphium.firePreUpdateEvent) are fired by the writer path (Query.set, inc, push, ...), the bulk context and the buffered writer, but not by Query.modify() (UpdateBuilder), Query.findOneAndUpdate(Map, ...), updateOne and updateMany. Listeners and metrics (morphium.operations.duration in quarkus-morphium) do not see the newest update path. Decide whether they fire the events (a veto from preUpdate then blocks them) or the contract says why not.

Evidence: UpdateEventsTest now has 12 tests (6 more): the builder fires one preUpdate/postUpdate pair with the type of its operator (inc, push, set, also through tryFindOneAndUpdate) and CUSTOM for several operators, updateOne and updateMany fire one pair, findOneAndUpdate(Map) in all three overloads fires one pair (SET, CUSTOM), an invalid builder fires nothing, and a MorphiumAccessVetoException from preUpdate stops the builder, updateOne and the map update with nothing written. Red before (5 failures), green after on the InMemoryDriver and on mongo:8. Fix in Query: findAndModifyReply, the legacy findOneAndUpdate(Map) and updateMapped fire preUpdate before anything is sent and postUpdate after the cache was cleared (before the reply of an update command is turned into an exception, like the writer path); the type is the single operator of the update document or CUSTOM. Consequences, in the CHANGELOG: a vetoing listener blocks these updates now, and MessagingCacheSynchronizer sends its clear message for them. The Quarkus timer includes them (test with builder, updateMany, findOneAndUpdate(Map) and a CUSTOM update, on the InMemoryDriver and mongo:8; docs and changelog adjusted). Regression core and messaging on the InMemoryDriver: 1561 of 1562 passed, the one failure (MultithreaddedMessagingTests) also fails without this change on the same machine, see MOR-074. The Quarkus integration run has two failures in MorphiumMigrationTest that also fail without the change, MOR-074. Not covered: findOneAndDelete (not an update), a buffered writer.

Acceptance:

- A listener sees preUpdate and postUpdate for the builder terminals, findOneAndUpdate(Map) and the count terminals, or the contract page says they are not fired

Source: morphium-core/src/main/java/de/caluga/morphium/query/UpdateBuilder.java, quarkus-morphium/runtime/src/main/java/de/caluga/morphium/quarkus/observability/MorphiumOperationMetrics.java

Commits: d1654434b

### MOR-074 MorphiumMigrationTest (2) and MultithreaddedMessagingTests (1) fail on this machine, with and without the latest changes

Status **done**, priority 3, type verification, effort S

Seen on 2026-10-20 while verifying MOR-072. The Quarkus integration tests MorphiumMigrationTest.inFlightHeartbeatAdvancesExpiryDuringSingleUnit and renewLockBetweenChangeUnitsAdvancesExpiry (timing based, 300 to 900 ms windows; the log says the collection still exists 10 s after dropCollection, so the test runs slowly) and the core test MultithreaddedMessagingTests (NullPointerException: Morphium.getDriver() is null in worker threads after close) failed, also on a checkout without the MOR-072 change (stashed). All three passed in earlier runs of the same stack (MOR-073, MOR-034). One earlier run of MorphiumMigrationTest failed in the full suite and passed alone. Find out whether the machine (about 25 leftover testcontainers, OrbStack just restarted) or a real race is the cause, and make the timing tests robust.

Evidence: Not reproducible after the machine was rebooted (it had been up for days, with about 25 leftover testcontainers and OrbStack just restarted; load averages up to 18 on 12 cores while the three tests failed, free memory was about 90 MB). On the rebooted machine MorphiumMigrationTest passes 9 of 9 in 7.5 s in four runs (the failing runs took 40 s and logged "Collection ... still exists 10s after drop" from dropCollection) and MultithreaddedMessagingTests passes 3 of 3 in 27.7 s in four runs (the failing runs took 46 s). Artificial CPU load is not the cause: MorphiumMigrationTest also passes with 16 busy loops running (load average above 40). The cause is therefore a state of the host, probably memory pressure or the container runtime, not a race in the code; this was not proven. If it comes back, the sign is the dropCollection warning and a test time several times the usual one. Not done: no change to the tests.

Acceptance:

- The three tests pass reliably on a quiet machine, or the cause is documented and the tests no longer depend on it

Source: quarkus-morphium/integration-tests/src/test/java/de/caluga/morphium/quarkus/it/MorphiumMigrationTest.java, morphium-core/src/test/java/de/caluga/test/morphium/messaging/MultithreaddedMessagingTests.java

### MOR-073 Query.push, pull and addToSet fire the update events twice, and the post event is always PUSH

Status **done**, priority 3, type defect, effort S

Found by MOR-031 (a timer count of 2 for one push). MorphiumWriterImpl.pushPull fires firePreUpdateEvent(type) and pushIt fires it again, pushIt fires the post event and pushPull fires it a second time, with UpdateTypes.PUSH hard-coded, so a pull or an addToSet is followed by a post event of type PUSH. A listener counts every push, pull and addToSet twice and cannot pair a pull. Fire each event once, with the real type.

Evidence: UpdateEventsTest (6 tests) records the events of a MorphiumStorageListener: push, pull, addToSet, pushAll, pullAll, set and inc each fire exactly one preUpdate and one postUpdate with the type of the call. Before the fix four of them failed (push and addToSet fired pre/post twice, pull and pullAll ended with post PUSH). Fix in MorphiumWriterImpl: pushIt no longer fires the pre event and fires the post event with the real type, pushPull no longer fires a second post event, pushPullAll fires post with its type. Runs on the InMemoryDriver and on mongo:8; the quarkus timer test now asserts exactly 1 for a push. Regression: 1556 test methods (core and messaging) on the InMemoryDriver, all passed.

Acceptance:

- A listener sees one preUpdate and one postUpdate per Query.push, pull and addToSet, with the type of the call

Source: morphium-core/src/main/java/de/caluga/morphium/writer/MorphiumWriterImpl.java pushPull and pushIt

Commits: 1358b433d

### MOR-078 A char or Character field cannot be read back

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: 18 of its 73 tests failed with 'could not set field thisCharacter: Field has type char got type class java.lang.Integer'. A character is written as its number (store(), the update-value walk), AnnotationAndReflectionHelper.convertType had no branch for char and Character, so the document could not be read. 18 TCK tests are this cause.

Evidence: CharacterFieldTest (3 tests: read back after store, after Query.set and the update builder, and a query on a char) on the InMemoryDriver and on mongo:8; red before the change (could not set field letter), green after. Regression and the TCK spike run are listed with the series.

Acceptance:

- A char and a Character field are read back after store() and after an update, on the InMemoryDriver and on a real MongoDB

Source: docs/research/jakarta-data-1.1.md, morphium-core/src/main/java/de/caluga/morphium/AnnotationAndReflectionHelper.java convertType

Commits: 32d0ceca7

### MOR-079 Jakarta Data: findFirstBy and findFirstNBy are unsupported

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: AsciiCharacters declares findFirst3ByNumericValueGreaterThanEqualAndHexadecimalEndsWith and findFirstByHexadecimalStartsWithAndIsControlOrderByIdAsc; the name was not routed to the derived-query code (4 TCK tests). The first n results are returned in the order of the name; more matches are no error for a single entity or an Optional; First belongs to find only; First with a Limit or PageRequest parameter is refused, at build time in Quarkus.

Evidence: MethodNameParserTest (findFirst, derived names; red before), Quarkus integration test findFirst on the InMemoryDriver and on a real mongo:8 (AbstractMorphiumDataOrdinalQueryTest), Spring proxy tests (findFirstLimitsTheResult, findFirstCannotBeCombinedWithALimitParameter), Quarkus deployment test for First with Limit. Reviewed in three passes until no finding was left (a lost limit with a PageRequest, a duplicated name regex, the refusal only at the first call in Quarkus).

Acceptance:

- findFirstBy and findFirst3By work in the Quarkus and the Spring module
- One derived-name check serves both modules

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/MethodNameParser.java

Commits: 3c2cd7e13

### MOR-080 Jakarta Data: a repository method that returns an array of the entity is unsupported

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: NaturalNumbers.findByIdLessThan(...) returns NaturalNumber[]. The Quarkus build and the Spring proxy took an array for a single entity: ClassCastException of the entity to the array (3 TCK tests). An array is now answered like a List and converted by ResultShapes.toArray.

Evidence: ResultShapesTest (List, Stream, single value, empty, array stays, null, primitive component); Quarkus integration test arrays (derived, @Find, @Query; empty result) on the InMemoryDriver and on a real mongo:8; Spring proxy test aMethodMayReturnAnArray. Reviewed in two passes until no finding was left that could be fixed; the branch for a primitive component (long[]) is not covered by a test because no repository can return such an array yet (skipped, noted in the review).

Acceptance:

- A derived query, @Find and @Query method may return an array of the entity in the Quarkus and the Spring module

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/ResultShapes.java

Commits: e1870e2c3

### MOR-081 Jakarta Data: the static order comes first, and every dynamic Sort, Sort... and Order counts

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: a method with a static order (@OrderBy, ORDER BY, derived OrderBy) and a dynamic Sort lost the static part or the second Sort, and Sort[] and several Sort parameters were rejected or ignored. SortPlan now merges the static order first and then every dynamic Sort, Sort... and Order in parameter order (first occurrence of a property wins) for derived queries, @Find, @Query and keyset pagination in the Quarkus and the Spring module.

Evidence: SortPlanTest; JdqlMethodBridgeTest.orderByThenDynamicSorts; Spring proxy tests (several Sorts, static order first); Quarkus integration test sorts on the InMemoryDriver and a real mongo:8. Reviewed in two passes: the first found a duplicated sort map in applySorting and a missing JDQL ORDER BY plus Sort test (both fixed), the second had no finding.

Acceptance:

- The static order is applied first, then every dynamic Sort, Sort[] and Order parameter in parameter order
- A property named twice is sorted once, by its first occurrence
- JDQL ORDER BY plus a dynamic Sort works

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/SortPlan.java

Commits: 4ba59d0da, ca6cdab43

### MOR-082 Jakarta Data: JDQL — AND binds stronger than OR, literals are text, NOT before BETWEEN/IN/LIKE, IN lists of literals

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: a mixed AND/OR condition was split at the OR and the AND part failed, a keyword or operator inside a string literal (ORDER BY, IN, a quote written as two quotes) broke the query, NOT BETWEEN and NOT LIKE put the NOT into the field name, and IN took no list of literals. The parser now searches keywords, operators and parentheses in a text whose string literals are masked, AND binds stronger than OR, NOT may stand before BETWEEN/LIKE, IN takes a list of literals and parameters, and a qualified enum constant compares by its name for an enum field. Also fixes the operand typos for the common case of MOR-075 only where the literal handling touches it; MOR-075 stays open.

Evidence: JdqlParserLiteralsTest (7), JdqlLiteralsExecutionTest (6, on the InMemoryDriver; red before the change), JdqlOperandsTest.listsAndConstants, all existing Jdql tests green. Reviewed in two passes: the first found a dotted-name-as-enum by shape, an untested collection parameter in a list and a changelog overstatement (all fixed), the second had no finding.

Acceptance:

- a OR b AND c is a OR (b AND c), also inside parentheses
- a keyword, operator, comma or parenthesis inside a string literal is text, and two quotes are one quote
- NOT BETWEEN, NOT LIKE and NOT IN (...) work, IN takes a list of literals and parameters
- a qualified constant compares by the name of the constant for an enum field only

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlParser.java, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlLiterals.java

Commits: 6b339657b, f95bdae97

### MOR-083 Jakarta Data: SELECT field answers the values of the field when the method returns them

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: @Query("SELECT name WHERE ...") on a method that returns List<String>, Optional<Integer>, Stream, Page or a single value answered partly filled entities (ClassCastException for the caller). The Quarkus build and the Spring proxy now pass the class of one result to the bridge, which returns the values of the selected field (converted to the declared type) when that class is neither the entity nor a record. A CursoredPage of values is refused with a message. The Spring proxy passes the record of a GROUP BY result now, which it did not before.

Evidence: JdqlProjectionTest (5, red before the change); Spring proxy test selectFieldAnswersTheValuesWhenTheMethodReturnsThem; Quarkus integration test selectedValues on the InMemoryDriver. Reviewed in three passes: the second found a duplicated class loading and the silent CursoredPage of values (both fixed), the third had no finding.

Acceptance:

- A single-field SELECT returns List, Optional, Stream, Page and single values of the field
- A method that returns the entity still gets the entity
- A CursoredPage of values fails with a clear message

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java

Commits: f3f4330ae, 10db59964

### MOR-084 A short or Short field is stored as a number, not as a Java-serialization blob

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026 (sorting by a Short field failed inside the InMemoryDriver). ShortMapper existed but was never registered, so a short or Short field was written as a Base64 Java-serialization blob ({_b64data: ...}) that the database cannot compare, sort or increment. It is registered now and writes a number; documents written as a blob are still read (filtered to Short), a number that does not fit is refused instead of wrapping around.

Evidence: ShortFieldTest (6) on the InMemoryDriver and on a real mongo:8, ShortCollectionsTest (list, map, set, arrays). Reviewed in two passes: the first found a silent wrap-around and untested collections (both fixed), the second had no finding.

Acceptance:

- A Short field is stored as a number and read back as a Short
- It can be compared, sorted and updated in the database
- A blob that was written before is still read, a blob of another class and a number that is no short are refused

Source: morphium-core/src/main/java/de/caluga/morphium/objectmapping/ShortMapper.java

Commits: a826fd7f3, d8b4a609b

### MOR-085 InMemoryDriver: a missing value or null sorts last when descending

Status **done**, priority 2, type defect, effort S

Found while fixing MOR-084. MongoDB sorts a missing value or null before every number, so it is first in an ascending and last in a descending sort; the InMemoryDriver put it first in both directions. buildSortComparator now applies the direction to the null comparison.

Evidence: SortNullOrderTest (2) on the InMemoryDriver and on a real mongo:8 (the real server confirms the expected order); red before the change. The aggregation $sort already applied the direction.

Acceptance:

- Ascending: nulls first, descending: nulls last, on the InMemoryDriver as on mongod
- A second sort field still breaks the tie between nulls

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

Commits: 606a59ab7

### MOR-086 Jakarta Data: a derived query may return a CursoredPage, one cursor paging for all four callers

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: findBy...OrderBy...(args, PageRequest) with a CursoredPage return type answered an offset Page (ClassCastException in the generated code). The derived-query bridge builds the keyset from the order of the method name, then @OrderBy, then every dynamic Sort/Order and returns a CursoredPage; a CursoredPage without a PageRequest parameter fails the build (Quarkus) or the first call (Spring). The cursor paging existed three times (@Find, @Query, the repository base class) and is one implementation now: CursorHelper.page.

Evidence: QueryMethodBridgeCursoredTest (5), Spring proxy test aDerivedQueryMayReturnACursoredPage and UnsupportedParameterStylesTest.aCursoredPageWithoutAPageRequestRefusesTheRepository, Quarkus integration test derivedCursoredPage and deployment test cursoredPageNeedsAPageRequest; the existing cursor tests (CursorHelperTest, MorphiumDataCursoredPageTest) stay green after the refactor. Reviewed in three passes (reuse, validation and async findings fixed, no open finding).

Acceptance:

- A derived query with PageRequest can return a CursoredPage in the Quarkus and the Spring module, also asynchronously
- The keyset is name order, @OrderBy, dynamic sorts
- A CursoredPage without a PageRequest parameter is refused with a message that names the method

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/CursorHelper.java, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/QueryMethodBridge.java

Commits: e5e3e642d, af008022b

### MOR-087 Jakarta Data: the keyset of a cursored @Query includes the dynamic sorts

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: a @Query without ORDER BY and with an Order or Sort parameter that returns a CursoredPage had no keyset (the cursor was made from the ORDER BY of the query or @OrderBy only) and failed with "No values were provided". The keyset is the ORDER BY of the query (or @OrderBy), then every dynamic Sort, Sort... and Order.

Evidence: JdqlCursoredSortTest (2, red before the change); the other Jdql and cursor tests stay green. Reviewed in one pass without finding.

Acceptance:

- A dynamic Order is the keyset when the query has no ORDER BY
- A dynamic Sort comes after the ORDER BY of the query

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java

Commits: 5c5059479

### MOR-088 Jakarta Data: COUNT(THIS) is the keyword in any case

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: SELECT COUNT(THIS) WHERE ... counted a field named THIS and answered 0, because only the lower case this was the keyword. The argument is normalized in the SELECT, in HAVING and in the lookups of ORDER BY and HAVING.

Evidence: JdqlLiteralsExecutionTest.countWithLiterals and orderAndHavingWithUpperCaseThis, JdqlParserLiteralsTest.thisInAnyCase. Reviewed in one pass: the ORDER BY lookup was still case-sensitive (fixed).

Acceptance:

- COUNT(THIS) and COUNT(this) answer the same, in SELECT, HAVING and ORDER BY

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlParser.java

Commits: c87b162ae

### MOR-089 Jakarta Data: a one-character string literal compares with a char field as the character

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: letter NOT IN (E, G) in JDQL (written with quotes) excluded nothing, because the text was compared with the number that a character is stored as. resolveValue reads a literal by the type of the field now: char and Character get the character, every other field keeps the text, an enum field gets the constant (MOR-082).

Evidence: JdqlCharLiteralTest (2, red before the change). Reviewed in one pass without finding.

Acceptance:

- Equality, IN, NOT IN and BETWEEN with one-character literals work on char and Character fields
- A string field keeps comparing strings

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java

Commits: b1249bf11

### MOR-090 Jakarta Data: an enum in Not, In, NotIn and range operators of a derived query is its name

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026: findByKindNot(PRIME) returned every document and findByKindIn(Set.of(...)) none. Only a plain equality encoded the enum by its name; a value inside $ne, $in or $gt was not converted. QueryExecutor.mapValue converts an enum to its name in every operator.

Evidence: QueryExecutorEnumTest (red before the change). Reviewed in one pass without finding.

Acceptance:

- Equality, Not, In, NotIn and a comparison with an enum work in a derived query

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/QueryExecutor.java

Commits: 12b162db2

### MOR-091 Jakarta Data: several ORs in one query narrow each other

Status **done**, priority 2, type defect, effort S

Found by the TCK of MOR-026 (the second page of a cursored query with an OR showed the first page again) and by the review of that fix. Query.or(...) adds its branches to the one list of or-queries of the query, so (a OR b) AND (c OR d), an OR group next to NOT BETWEEN and the cursor condition on a query with an OR all became one OR of every branch. OrFilter adds every OR as a filter of its own, ANDed with the rest; JDQL, derived queries and the cursor condition use it.

Evidence: JdqlCursoredSortTest.orInTheQueryAndTheCursor and JdqlLiteralsExecutionTest.severalOrsAreAnded (both red before the change); Spring module and the Quarkus query integration tests stay green. Reviewed in one pass: the JDQL group merge was found and fixed.

Acceptance:

- The next page of a cursored query with an OR continues after the cursor
- Two OR groups in an AND chain, and an OR group next to NOT BETWEEN, narrow each other

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/OrFilter.java

Commits: 9a94434d3

### MOR-092 Jakarta Data: IgnoreCase before Between, NotIn and the comparison operators

Status **done**, priority 3, type defect, effort M

Found by the TCK of MOR-026 (testIgnoreCase): findByHexadecimalIgnoreCaseBetweenAndHexadecimalNotIn(min, max, set, sorts) answers nothing. IgnoreCase is parsed as an operator of its own (equals ignoring case); in the specification it is a modifier that applies to the operator after it (Between, NotIn, Like, Contains and so on). A case-insensitive range needs a collation of strength 2 on the query or a comparison of the lower-cased values; check what the InMemoryDriver supports before choosing.

Evidence: IgnoreCaseModifierTest (parser, ranges, sets, text operators, a NotIn next to it stays exact) on the InMemoryDriver; the Quarkus integration test ignoreCaseModifier on the in-memory driver and on a real mongo:8; JakartaDataTckTest 69 of 73, testIgnoreCase leaves the exclusion list. Condition has the flag ignoreCase; QueryExecutor builds a regex with the option i for equality, text operators, In and NotIn, and $expr with $toLower for the ranges.

Acceptance:

- IgnoreCase before Between, In, NotIn, Like, Contains, StartsWith, EndsWith and the comparison operators compares without case
- testIgnoreCase of the TCK passes and leaves the exclusion list of JakartaDataTckTest

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/MethodNameParser.java

Commits: e02ec8a43, 4d532da30

### MOR-093 Enums can be stored by their ordinal: @Enumerated and an opt-in setting

Status **done**, priority 2, type implementation, effort M

Requested by the maintainer after the TCK (four tests sort an enum by the order of its constants). An enum was always stored by its name. Now @Enumerated(EnumType.STRING|ORDINAL) on a field decides, like @Enumerated of JPA, and objectMappingSettings().setEnumType(...) (morphium.enum-type in Spring, quarkus.morphium.enum-type in Quarkus) is the default for fields without it; the default of the setting is STRING, so nothing changes unless it is asked for. Reading accepts both forms. Queries, updates (UpdateBuilder, set/push/pull, bulk and buffered writers, partial store), JDQL and the derived queries write the form of the field.

Evidence: EnumStorageTest (7: fields, setting, reading both forms, queries, sort, updates, bad ordinal) on the InMemoryDriver and on a real mongo:8; QueryExecutorEnumTest (derived queries and JDQL in both modes, UPDATE ... SET enum); Quarkus MorphiumEnumTypeTest for quarkus.morphium.enum-type; JakartaDataTckTest with morphium.enum-type=ORDINAL: 73 of 73 on the InMemoryDriver and on mongo:8.

Acceptance:

- An enum field is stored by name by default, by ordinal with @Enumerated(ORDINAL) or with the setting; the annotation wins over the setting
- Queries, updates, JDQL and derived queries match the stored form; sorts and range queries follow the order of the constants for an ordinal field
- Reading takes both forms; an ordinal that is no constant is refused with the field name
- The setting is available in the Spring and the Quarkus module

Source: morphium-core/src/main/java/de/caluga/morphium/annotations/Enumerated.java, morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java

Commits: 8dc2017ee, 72aec1d28

### MOR-094 README: the Jakarta Data TCK result and our modules added to the entry page, release history of 6.2 and older moved out

Status **done**, priority 2, type documentation, effort S

The README is the project page of Morphium, whose focus is the message queue and PoppyDB, so those keep the front: tagline, feature list, the comparison table, the full PoppyDB section and the quick start are unchanged. Added: the Jakarta Data TCK result in the feature list, as a badge and as one compact section (a repository example, what is covered, the TCK result with scope and command, Quarkus and Spring Boot, enums by ordinal), and links in the documentation list. The release highlights of 6.2, 6.1 and 6.0 moved to docs/releases/whats-new-v6.md (6.3 stays). The TCK result is stated as available with the release after 6.3.14. It is also on the Jakarta Data, Quarkus, Spring Boot and hub pages and in the two module READMEs.

Evidence: Links checked with a script (all resolve except LICENSE, which does not exist in the repository: see MOR-095). The examples were checked against the code (sort("-field"), derived IgnoreCase, CursoredPage, JDQL UPDATE with arithmetic, record results of GROUP BY). README.de.md is NOT updated and still has the old structure.

Acceptance:

- The README states the TCK result with its scope and the command
- Examples for the ODM, a Jakarta Data repository, Quarkus, Spring Boot, enums, messaging and testing
- Release history is kept in docs/releases/whats-new-v6.md
- Relative links of the README resolve

Source: README.md, docs/releases/whats-new-v6.md

Commits: eb722ce92, d492947fe

### MOR-095 Verification: the showcase against this version, and two findings (scram-client pinned by the Quarkus BOM, no LICENSE file)

Status **done**, priority 2, type verification, effort S

The Quarkus Morphium Showcase (92 tests) was run against 6.3.15-SNAPSHOT of all modules: all pass. Two findings. (1) The Quarkus platform BOM (3.32.3) manages com.ongres.scram:scram-client to 3.2 and wins over the 3.4 that Morphium manages (security: ongres scram 2.1 -> 3.4, CVE-2025-59432 and CVE-2026-53712), so an application on the Quarkus BOM gets 3.2 unless it pins 3.4 itself; the showcase had to pin it to resolve. Check that 3.2 is safe for SaslAuthCommand and whether it carries the CVEs, then document the pin in the Quarkus guide (and in the showcase pom). (2) The repository has no LICENSE file at the root, though README, README.de and the pom point to it.

Evidence: docs/quarkus-extension.md has a section that explains the pin and gives the dependencyManagement entry; the file LICENSE has the unmodified text of the Apache License 2.0 (11358 bytes, the size of the original), taken from a jar of Apache Commons Lang that was already in the local repository; the README links it. The showcase pom still has to get the pin (its own repository).

Acceptance:

- Decision whether scram-client 3.2 works and is safe; the pin is documented where the extension is described
- A LICENSE file with the Apache License 2.0 text at the root of the repository

Source: quarkus-morphium/README.md

Commits: db4f125a9, 417dfbedb

### MOR-096 Quarkus extension: build and test against Quarkus 3.40.1 (was 3.32.3)

Status **done**, priority 2, type infrastructure, effort S

The extension was built against Quarkus 3.32.3. quarkus.version in the parent pom moved to 3.40.1. quarkus update (3.32.3 to 3.40.1, recipes 3.37, 3.38, 3.39) was run as asked; it migrates applications and changed nothing in this extension, so the version was set by hand.

Evidence: Runtime and deployment tests pass; the integration tests (313) failed twice in the first full run (MorphiumMigrationTest, lock heartbeat tests, known from MOR-074), pass alone on 3.32.3 and 3.40.1, and all 313 passed in a second full run. The 3.40.1 BOM manages scram-client 3.3 (3.2 in 3.32.3), so the pin of MOR-095 is only needed for 3.4 or on older Quarkus. Checked at both ends: the extension jars built on 3.40.1 were run in the integration tests with the Quarkus version set to 3.32.3 in the pom (311 of 313, the same two migration tests fail as on 3.40.1) and in the showcase (92 of 92 on 3.32.3 and on 3.40.1). A -D override of the Quarkus version on the command line does not reach the test JVM (the bootstrap reads the pom) and gives a mixed class path: change the property in the pom. Not checked: Quarkus 3.33 to 3.39.

Acceptance:

- All four Quarkus modules build and their tests pass on 3.40.1
- The documentation states the Quarkus version and what the 3.40.1 BOM manages for scram-client

Source: pom.xml, quarkus-morphium/README.md, docs/quarkus-extension.md

Commits: 02ae7b5bd, 0e4599de9

### MOR-097 InMemoryDriver: $inc, $mul and $currentDate below a scalar value are applied instead of rejected (PathNotViable)

Status **done**, priority 3, type defect, effort S

Found with MOR-069: WritePathAuditContractTest.aRejectedWriteIsRaised against a single node PoppyDB with the PooledDriver reported nine statements that mongod rejects and PoppyDB (the InMemoryDriver) accepted. Three of them are a dotted path through a scalar (Query.inc, Morphium.currentDate, Bulk.addCurrentDateRequest): the scalar became a sub document, while $set was rejected already (code 28). The other six are the unique index on an array field: MOR-098. (The first version of this entry described the six as a push on a non-array; the contract table shows that they collide with a unique index on tag_list.)

Evidence: UpdateRejectionTest (7 tests, InMemoryDriver): $set (control), $inc, $mul and $currentDate below a scalar raise 28 and leave the document as it was, $inc below an existing document and into a missing one still works, below an explicit null and below a scalar array element it is rejected; $inc, $mul and $currentDate failed before the change. WritePathAuditContractTest against a single node PoppyDB with the PooledDriver: the three dotted path cases pass now, the six of MOR-098 remain. Regression: tags core and inmemory on the InMemoryDriver, 2589 tests, 4 classes unsuccessful (InMemUpsertAndExtractionTest.orBranchesDoNotSeedUpsert and WireWriteSplittingTest fail the same way without the change; HeapReadingFreshnessTest fills the heap and InMemAggregationTests ended with a build failure of the runner, not run on the baseline). Not changed: $min, $max, $push, $addToSet, $bit and $rename below a scalar (not measured).

Acceptance:

- $inc, $mul and $currentDate below a scalar raise a MorphiumDriverException with the code 28 and change nothing
- A missing field on the path is still created

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/contract/WritePathAuditContractTest.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

Commits: fb95aec0b

### MOR-098 InMemoryDriver: a unique index on an array field is not enforced per element (multikey unique index)

Status **done**, priority 3, type defect, effort M

Found with MOR-097. CollectionIndexStore stores an array as ONE index key (IndexKey: per-element multikey indexing is a Phase B follow-up, #289), so a unique index on an array field only rejects a second document with the SAME array. mongod enforces it per element: $push, $addToSet, $push with $each, an insert and a store of a value that another document already holds are a duplicate key (11000). WritePathAuditContractTest.aRejectedWriteIsRaised against PoppyDB: Query.push(field), Query.push(enum), Query.pushAll(field), Morphium.addToSet, Morphium.push(entity) and Bulk.addPushRequest do not raise. Needs a design decision: per-element index keys in the store (also gives the planner multikey lookups) or a unique-only check for array fields.

Evidence: MultikeyUniqueIndexTest (12 tests, InMemoryDriver): $push, $push with $each and $addToSet of a value that another document holds raise 11000 and change nothing, a free value works and is then held, a pulled element and a deleted document free their elements, an insert with a held element and an insert of a scalar that an array holds raise 11000, the same value twice in one document is allowed, a store build over overlapping arrays is rejected and registers nothing, an array of sub documents (items.sku) is unique per element for insert and update; 7 of the first 11 failed before the change; the 12th (a rejected first array leaves no phantom elements behind) was written for a defect found in review, the element buckets were built from the changed document of an update that is rolled back (the sub document test passed for the wrong reason, both documents were MISSING; it now also inserts a free sku). Implementation: IndexKey.elementKeys (element keys incl. dotted paths through arrays and the product for a compound index) and an element bucket map per unique index other than _id_, built when the first array turns up. UniqueIndexTest, CollectionIndexStoreTest, IndexKeyTest, UpdateRejectionTest pass. Regression, tags core and inmemory on the InMemoryDriver: 2630 tests, 3 classes unsuccessful, all three known (InMemUpsertAndExtractionTest, WireWriteSplittingTest fail without the change, HeapReadingFreshnessTest fills the heap). All contract suites (*Contract*, 20 tests) against a single node PoppyDB with the PooledDriver pass, WritePathAuditContractTest 5 of 5 (the six push cases of this entry pass); the PoppyDB CLI jar of that run was built before the review fix. Note: runtests.sh --poppydb rebuilds the PoppyDB CLI jar only when poppydb/src is newer than the jar, so a change in morphium-core needs a mvn package -pl poppydb -am first. Not covered: the index is not used by the planner for lookups per element (an index that holds an array is still left out of planning); parallel arrays in a compound index are taken as a product (mongod rejects them with 171).

Acceptance:

- A unique index on an array field rejects a value, in an insert, a store and an update ($push, $addToSet, $each), that another document holds, with 11000 and no change
- The six push cases of WritePathAuditContractTest pass against PoppyDB

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/IndexKey.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/CollectionIndexStore.java

Commits: 04add0076

### MOR-099 LeaseManager: a key other than the @Id, a fencing token, a generated _id, an acquisition time and renew

Status **done**, priority 2, type implementation, effort M

The leases of a consuming application are keyed by a field with its own unique index (a lease name), have a generated UUID _id and count a fencing token with $inc on every grant; a renewal keeps the token and filters on it. LeaseManager keyed the lease by the @Id and had no token, so the application built these leases with the update builder by hand. The builder gets keyField (unique index required, checked), fencingField, acquiredAtField, idGenerator and assumeUniqueKey(); renew(key, owner, token, ttl) is a separate operation that filters on the token and never counts; LeaseResult gets getFencingToken() and the status LOST. The semantics follow what the application does: tryAcquire counts also for the holder acquiring again, renew never.

Evidence: KeyedLeaseManagerTest (14 tests) and LeaseManagerTest (11, unchanged) pass, together with ConditionalWritesRecipesTest (3), on the InMemoryDriver and against mongo:8 with the PooledDriver (28 of 28 on both): generated UUID _id, first token 1, held lease untouched, the holder acquiring again counts, expiry at the deadline, renew keeps token and acquisition time, a stale token or owner is LOST and changes nothing, an expired lease that nobody took over can be renewed, release keeps the counter, eight contenders on five fresh keys have one winner and one document each, release with a token gives up only that grant, without an id generator the database assigns the id, validation (types, missing unique index, id generator without key field, token required for renew). Changed behaviour of the existing of(...): a lease is expired at its deadline (<= now, was <). Not covered: the two-step acquire that avoids the failed upsert on contention (a possible strategy), a heartbeat, the server clock.

Acceptance:

- A lease keyed by another field is acquired, held, taken over and released; one document per key under eight contenders
- The fencing token grows with every grant, stays with a renewal, survives a release; a renewal with a stale token or another owner is LOST
- A key field without a declared unique index is refused unless assumeUniqueKey() is used
- LeaseManager.of(...) keeps working

Source: morphium-core/src/main/java/de/caluga/morphium/query/LeaseManager.java, morphium-core/src/main/java/de/caluga/morphium/query/LeaseResult.java

Commits: 78741299b

### MOR-100 Documentation: conditional single-document writes as the pattern behind leases, claims, idempotency keys and optimistic locks

Status **done**, priority 3, type documentation, effort S

The lease, the job claim, the run-once marker, the optimistic lock and the rate limit are one operation: an atomic compare-and-set on one document (key, guard, effect, typed outcome). The update builder with UpdateOutcome is already that primitive; LeaseManager is one policy on it. docs/howtos/conditional-writes.md says so, with a recipe table and two examples, and states the limits (one document, no transaction for the upsert forms, caller clock, unique index).

Evidence: The page is in mkdocs.yml and linked from the LeaseManager section of the API reference. ConditionalWritesRecipesTest (3 tests, InMemoryDriver and mongo:8) runs the recipes of the page, among them create-or-join with a partial unique index (eight contenders, three rounds: one OPEN case, every request joined, a loser repeats once on DUPLICATE_KEY; the lesson of a consuming application whose create-or-join turned the lost insert race into an exception): run once (INSERTED, then UPDATED with nothing changed - the review found that the first draft said DUPLICATE_KEY, which a filter without a guard never produces), a job claim (UPDATED, then NOT_MATCHED) and an OPEN to CLOSED transition that is a no-op the second time.

Acceptance:

- A howto page with the concepts, the recipe table, examples and limits; linked from the API reference and the mkdocs navigation

Source: docs/howtos/conditional-writes.md

Commits: 78741299b

### MOR-101 WorkClaim: a recipe for claiming a unit of work (state, allowed from-states, visibility timeout, attempts)

Status **done**, priority 3, type analysis, effort S

The fetch-state, ingest and process repositories of a consuming application (about 36 sites with a raw FindAndModifyMongoCommand) claim work with a conditional update. If they were a state IDLE (or an expired claim) to RUNNING with attempts up and a deadline, that would be a lease with another guard, not a LeaseManager. Collect 2-3 representative sites from the application (state field, from-states, visibility timeout, attempts counter, treatment of a lost race), then decide whether a typed recipe (WorkClaim) is worth having or whether the howto on conditional writes is enough.

Evidence: Decision: no WorkClaim. The consuming application was searched for a claim of the shape state A to RUNNING with a visibility timeout and an attempts counter (claim, RUNNING, IN_PROGRESS, lockedUntil, $inc, attempt) over its ~36 raw find-and-modify sites and four representative ones were read: there is none. The sites are atomic upserts with a due clock (exclusivity comes from a job lease and its fencing token), conditional transitions (OPEN to CLOSED, a missing result means lost; a conditional upsert that joins an open case with $addToSet), a raw upsert whose attempts and state exist only as model fields, and a three step array update. The leases were the only counter-like claim and are covered by MOR-099. The two real shapes, the conditional transition and the conditional upsert that joins, are covered by the howto on conditional writes (MOR-100, with the OPEN to CLOSED and the create-or-join example). Reopen if a second consumer shows a claim with a visibility timeout.

Acceptance:

- A decision with the examples it is based on; if yes, a WorkClaim with tests on the InMemoryDriver and a real MongoDB

Source: docs/howtos/conditional-writes.md

### MOR-102 Release 7.0: remove the global raiseOnWriteErrors switch and bring the version statements of our changes in line

Status **done**, priority 2, type implementation, effort S

The stack of changes now lands on release/7.x (7.0.0-SNAPSHOT, based on v6.3.15). WriterSettings.raiseOnWriteErrors (with isRaiseOnWriteErrors, setRaiseOnWriteErrors, enableRaiseOnWriteErrors, disableRaiseOnWriteErrors) was a temporary migration switch of MOR-059, announced as deprecated and removed in 7.0, and it was never released: it is removed. A rejected write always raises; Query.setRaiseOnWriteErrors(false) stays as the per-query override; the entity paths and the bulk context always raise. The statements about 6.4, "incubating until 6.3" and "the release after 6.3.14/6.3.15" are replaced by 7.0 (the incubating APIs stay incubating in 7.0).

Evidence: RaiseOnWriteErrorsTest, BulkRaiseOnWriteErrorsTest, DeleteRaisesOnRejectedDeleteTest, StoreRaisesOnRejectedUpdateTest, QueryRaiseOnWriteErrorsTest, MorphiumConfigTest and FindAndModifyWriteErrorTest pass on the InMemoryDriver and against mongo:8 with the PooledDriver; the tests of the switch (bulk, store, config) were removed, the delete and query tests use the per-query override; all modules build. Not changed: the research notes under docs/research (history).

Acceptance:

- No reference to WriterSettings.raiseOnWriteErrors in main code, tests, API reference and configuration reference
- The tests of the rejected-writes behaviour pass on the InMemoryDriver and on a real MongoDB

Source: morphium-core/src/main/java/de/caluga/morphium/config/WriterSettings.java, morphium-core/src/main/java/de/caluga/morphium/query/Query.java

Commits: 99a6a56db

### MOR-103 Writer path: guard the numeric operators on an @Encrypted field

Status **done**, priority 3, type defect, effort S

UpdateDocumentMapper refuses $inc, $mul, $min, $max and $bit on an @Encrypted field (ENCRYPTION_CHECKED_OPERATORS), but UpdateFieldGuards.guardWriterUpdate (MOR-049) covers only set, push, addToSet and pull. Query.inc/dec/mul/min/max on such a field is still accepted by the writer path. Found in the review of MOR-049, skipped there.

Evidence: The guard exists since a88384d19 (GH-593) in the writer and the buffered writer; this adds the evidence: EncryptedWritePathsTest (4 tests) refuses modify().inc/mul/min/max on an @Encrypted field and finds nothing written, green on the InMemoryDriver and MongoDB 9.0.4.

Acceptance:

- Query.inc and the other numeric writer methods on an @Encrypted field fail with the message of the mapper, nothing is written, on the InMemoryDriver and a real MongoDB

Source: morphium-core/src/main/java/de/caluga/morphium/query/UpdateFieldGuards.java

Commits: 108a66f9e

### MOR-104 Test the guard calls of the buffered writer

Status **open**, priority 3, type verification, effort S

BufferedMorphiumWriterImpl calls UpdateFieldGuards in set, pushPull and pushPullAll (MOR-049); WriterPathGuardTest runs the synchronous writer only, so a dropped call in the buffered writer would not fail a test.

Acceptance:

- A test with a buffered writer shows that an entity for a @Reference field and plaintext for an @Encrypted field are refused on the calling thread and nothing is queued

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/contract/WriterPathGuardTest.java

### MOR-105 Derived update: the messages of the spec check name the method, not @AtomicUpdate

Status **done**, priority 3, type cleanup, effort S

AtomicUpdateSpec.validate prefixes every message with '@AtomicUpdate on <method>'; for a derived updateBy... method (MOR-022) that names an annotation the user never wrote. Pass the kind of method to validate, or let DerivedUpdate catch and reword.

Evidence: ['DerivedPropertyCheckTest.theMessagesOfADerivedUpdateSaySo: unknown condition field, unknown value field and wrong return type start with the class and method and say derived update']

Acceptance:

- An unknown field in a derived update fails with a message that starts with the method name and says 'derived update'

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/AtomicUpdateSpec.java

Commits: c39eccf8f

### MOR-106 PooledDriver: re-check the write that fails after stop/start of the only replica set member

Status **done**, priority 3, type verification, effort S

Issue #487 was withdrawn for the freeze case (the probe thawed too late), but the stop/start case remains: with the only member stopped for 6 s one write fails after about 5.8 s with 'removed while waiting for a connection (failover?)'. Stephan fixed related paths on develop (aa345ba2e, 297d7dc1c). Rerun the probe (.local/probe-pooled-outage/exp) on release/7.x after the merge of develop and report or close.

Evidence: Reproduced on develop with real mongod restarts (single member, 6 s outage): 6 of 6 rounds failed with 'removed while waiting'. After the fix 0 of 10 rounds, also with minConnections 0. PooledDriverPrimaryReturnsTest 13 tests. Full run on d2ff4cce4: InMem 522/522, MongoDB RS 384/384, PoppyDB RS 380/380, MongoDB single 384/384, PoppyDB single 380/380, extensions 139/139, poppydb module 1070 tests without failure. Issue closed.

Acceptance:

- The probe is run on a tree that contains the develop fixes; the result is posted on issue 487 and the issue is closed or a defect is filed

Source: https://github.com/sboesebeck/morphium/issues/487

Ticket: GitHub #487

Commits: e773c12da, 761d9da90, 06bfe63d7

### MOR-107 KeyRename: large collections

Status **open**, priority 3, type implementation, effort M

KeyRename (MOR-016) reads the documents of the path in one query and plans all renames before the first write. A very large collection needs batches by _id range and a restartable run; the refusal of an overwrite must still happen before the first write, so it needs a first pass that only checks.

Acceptance:

- A rename over a collection that does not fit into memory runs in batches and can be repeated after an interruption; a conflict is reported before the first write

Source: morphium-core/src/main/java/de/caluga/morphium/migration/KeyRename.java

### MOR-108 Quarkus: MorphiumMigrationTest heartbeat tests are timing sensitive

Status **done**, priority 3, type defect, effort S

inFlightHeartbeatAdvancesExpiryDuringSingleUnit and renewLockBetweenChangeUnitsAdvancesExpiry failed in two full runs of the Quarkus modules, on the unchanged base as well, and passed in a later full run. Make the expiry assertions independent of the wall clock or the load.

Evidence: ['MorphiumMigrationTest, InMemDriver, four busy threads of load: ten runs in a row, 9 tests each, 0 failures']

Acceptance:

- Both tests pass ten times in a row under load on the InMemDriver

Source: quarkus-morphium/integration-tests/src/test/java/de/caluga/morphium/quarkus/it/MorphiumMigrationTest.java

Commits: c0bd57757

### MOR-109 Quarkus named instances: real MongoDB, native image and dev mode

Status **open**, priority 3, type verification, effort M

MOR-032 is tested with two InMemDriver instances in a @QuarkusTest. Not verified: a named instance against a real MongoDB, native image (the synthetic beans are runtime-init), dev-mode hot reload with a named instance, a MorphiumMessaging for a named instance (MOR-033 wires the default instance only).

Acceptance:

- A @QuarkusTest with a named instance on a real MongoDB; a note in docs/quarkus-extension.md for native image and hot reload, verified or marked unsupported

Source: quarkus-morphium/runtime/src/main/java/de/caluga/morphium/quarkus/NamedMorphiumRegistry.java

### MOR-110 PoppyDB: an unknown hint is accepted and ignored, mongod rejects it

Status **done**, priority 3, type defect, effort M

mongod answers a findAndModify (and a find, update or delete) whose hint names no index of the collection with BadValue (code 2) and changes nothing. PoppyDB reads hint on no path - processFindDirect says it explicitly ("hint stays unread: the InMemoryDriver has no hint support on any path") - and answers as if the hint were not given, so a misspelled index name silently runs unplanned. ModifyOptionsTest.anUnknownHintIsRejectedByAMongoDB is green against mongod and failed in both PoppyDB phases of the run of 2026-11-12; the test skips the PoppyDB backend like it skips the InMemoryDriver until this is done.

Evidence: HintParityTest (names, keys in order, hidden/text/sparse, $natural, every command, missing collection), green on mongod 9.0.4 and the InMemoryDriver, red 3 of 3 before; the skip in ModifyOptionsTest is removed. A hint chooses no plan: a partial index hint does not restrict the result and {$natural: -1} reverses only a find (both in the migration guide, item 73). The stored form of an index keeps the field order.

Acceptance:

- A findAndModify with a hint that names no index of the collection raises a MorphiumDriverException with code 2 and changes nothing; the same for find, update and delete
- A hint by index name and by key document is accepted; whether the planner uses it is not part of this task
- The backend skip for the hint test in ModifyOptionsTest is removed

Source: poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ModifyOptionsTest.java

Ticket: GitHub #584

Commits: 80ba12795

### MOR-111 Messaging without a journal: MsgLock asks for waitForJournalCommit

Status **done**, priority 3, type defect, effort S

MsgLock carries @WriteSafety(waitForJournalCommit = true, level = MAJORITY), so every lock write asked for j:true. PoppyDB has no journal and answers such a write with a writeConcernError (code 2, BadValue): the write is applied and then reported as unsatisfied. Since MOR-065 an update or delete raises that concern, so SingleCollectionMessaging.deleteLock threw on every lock release although the lock was gone (ExclusiveOnceReproTest failed in both PoppyDB phases of the run of 2026-11-12). Not the insert was the problem - the lock insert ignores a writeConcernError - but the delete. Fixed where the concern is built: Morphium.getWriteConcernForClass drops j:true for a backend that reports no journal (MorphiumDriver.hasJournal(), false for PoppyDB and the InMemoryDriver), with one warning per Morphium instance; the w of the annotation is untouched. Scope of the detection: hasJournal() is !isPoppyDB(). A mongod on its in-memory storage engine reports no journal too but its hello carries no such flag, so it still gets j:true and runs into the same error - reading poppyCapabilities.journal from the PoppyDB handshake (MongoCommandHandler) would make the check capability-based instead of brand-based and is the natural follow-up.

Evidence: JournalWriteConcernTest (embedded PoppyDB, tag server): aLockWriteConcernCarriesNoJournalFlagOnPoppyDB and aLockCanBeStoredAndDeletedOnPoppyDB, both green with the fix and both red without it (j=true and a WriteConcernNotSatisfiedException from the lock delete). WriteConcernStandaloneTest 13 green, among them aBackendWithoutJournalGetsNoJournalFlag and aBackendWithJournalKeepsTheJournalFlag. The PoppyDB documentation (docs/poppydb.md, "Capabilities document and driver settings") now says that Morphium drops the flag and what a missing journal means for a lease and for exactly-once messaging.

Acceptance:

- A backend that reports no journal gets write concerns without j:true when the entity asks for it, with one warning per Morphium instance; a backend with a journal keeps the flag
- A MsgLock can be stored and released against PoppyDB (JournalWriteConcernTest)
- Documented in the PoppyDB howto: what a missing journal means for leases and for exactly-once messaging

Source: morphium-core/src/main/java/de/caluga/morphium/messaging/MsgLock.java, poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java

### MOR-112 hasJournal() reads the journal capability from the handshake instead of the PoppyDB brand

Status **open**, priority 3, type implementation, effort S

Follow-up of MOR-111. MorphiumDriver.hasJournal() is a default method that returns !isPoppyDB(): the check is brand-based. PoppyDB already advertises the fact in its hello answer - MongoCommandHandler.helloAnswer() puts poppyCapabilities.journal = false next to the identity flags - but no driver in morphium-core reads the poppyCapabilities document. PooledDriver and SingleMongoConnectDriver should keep the journal value of the handshake and answer hasJournal() from it, falling back to the brand when the document or the key is missing (an older PoppyDB), so a later PoppyDB with a journal is recognised without a client change. Out of scope, but to be stated in the result: a mongod on its in-memory storage engine has no journal either and its hello carries no such flag (serverStatus.storageEngine.persistent would tell); it still gets j:true.

Acceptance:

- Against a PoppyDB whose hello carries poppyCapabilities.journal = false, hasJournal() of the PooledDriver and of the SingleMongoConnectDriver is false and comes from the handshake value, not from isPoppyDB()
- A hello with poppyCapabilities.journal = true gives hasJournal() = true although isPoppyDB() is true; a PoppyDB hello without the capabilities document falls back to false; a mongod hello stays true
- JournalWriteConcernTest and WriteConcernStandaloneTest stay green

Depends on: MOR-111

Source: morphium-core/src/main/java/de/caluga/morphium/driver/MorphiumDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/wire/PooledDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/wire/SingleMongoConnectDriver.java, poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java

### MOR-113 The showcase application becomes an optional module of the repository

Status **done**, priority 3, type implementation, effort M

Bardioc1977/quarkus-morphium-showcase is a Quarkus + Qute demo of all Morphium features. Maintaining it as a separate repository does not pay off: it is built against a released version, so every change of the 7.x line needs a second pass. It moves into the repository as the module quarkus-morphium-showcase, with its history, behind the profile showcase (not part of the default build), using the versions of morphium-parent.

Evidence: mvn -Pshowcase -pl quarkus-morphium/deployment,quarkus-morphium-showcase -am install -DskipTests builds on JDK 21; the 92 tests of the module pass against 7.0.0-SNAPSHOT (mvn -Pshowcase -pl quarkus-morphium-showcase test, InMem through the testing module); the default build does not contain the module. Not verified: the Docker image build, quarkus:dev, a CI run.

Acceptance:

- mvn -Pshowcase -pl quarkus-morphium/deployment,quarkus-morphium-showcase -am install builds it and its 92 tests pass against 7.0.0-SNAPSHOT
- The default build and -DskipExtensions do not build it

Commits: c7ec09d94

### MOR-114 Showcase module: CI, the docs hub from docs/, the old repository

Status **open**, priority 3, type implementation, effort M

Follow-ups of MOR-113. (1) CI: build.yml does not build the profile showcase; add a job or step (the image of the showcase is built by a workflow of the maintainer's fork, polling release/7.x, see Bardioc1977/morphium#26). (2) DONE in this change: the docs hub copies docs/ at build time (antrun, docs-index.txt generated), the copies in the module are gone, relative links and admonitions are rendered; the page docs/howtos/migration-v6-to-v7.md is new. (3) The old repository Bardioc1977/quarkus-morphium-showcase gets a README that points here, and is archived. (4) The Quarkus version badge and the sections for 6.3.1 in the module README are out of date.

Acceptance:

- A CI run builds the profile showcase and runs its tests
- The docs hub shows the files of docs/ without a second copy in the module

### MOR-115 Showcase: the pages say what holds for 7.0, a page for atomic updates, a migration page 6 to 7

Status **done**, priority 3, type documentation, effort M

The showcase is written for the 7.0 state and has a page for the migration from 6 to 7. Step 1: the docs hub shows docs/ (MOR-114 part 2) and docs/howtos/migration-v6-to-v7.md is new. Step 2: README and two version statements. Step 3: the page Atomic Updates (Query.modify(), LeaseManager, derived updateBy methods, a rejected write) with tests.

Evidence: DocsHubTest and MarkdownServiceTest (hub, links, admonitions), AtomicServiceTest (8 cases) and the existing tests of the module pass against 7.0.0-SNAPSHOT on the InMemDriver. Not verified: a real MongoDB, the Docker image, quarkus:dev, a look at the pages in a browser.

Acceptance:

- The docs hub lists the migration page and the pages of docs/ without a copy in the module
- The page /atomic claims a ticket exactly once for two workers, holds a lease, assigns by a derived update and shows a duplicate key as a rejected write

Commits: 7b88542d6

### MOR-116 Quarkus extension and showcase on Quarkus 4.0.1

Status **done**, priority 1, type implementation, effort M

quarkus.version is 4.0.1. Ported: the MorphiumId Jackson module to Jackson 3, the Dev Services processor to isContainerRuntimeAvailable(), the deployment test to QuarkusExtensionTest, junit-jupiter-params 6.1.3 for the extension modules. Quarkus 3.x is not supported any more. Docs, CHANGELOG and the migration page 6 to 7 say so.

Evidence: Against 4.0.1: runtime 88, deployment 52, integration tests 323, showcase 110 tests pass (InMemoryDriver, -Dquarkus.http.test-port=18081 because port 8081 was taken locally). The built showcase has jakarta.data-api 1.0.0 and scram-client 3.4 in lib/. Not verified: a real MongoDB, the Docker image, quarkus:dev, an application migrated from Quarkus 3, the Qute pages in a browser.

Acceptance:

- The extension (runtime, deployment, testing, integration tests) and the showcase compile and their tests pass against Quarkus 4.0.1
- README, docs/quarkus-extension.md, the migration page and the CHANGELOGs name Quarkus 4.0 as the supported version and the Jakarta Data pin

Commits: 8daf29dde

### MOR-119 JDQL: an unquoted enum constant in a condition (status = PENDING) is accepted again

Status **done**, priority 2, type defect, effort S

MOR-075 refuses every operand that is neither a parameter nor a literal, which includes status = PENDING for an enum field: an application that wrote its @Query conditions that way (about thirty tests of an outbox) fails with "neither a parameter nor a literal" on 7.x. The parser accepts a single unquoted name and the binding resolves it against the enum of the field: the constant if it exists, otherwise an error that names the constants (and, for a field that is not an enum, says to quote the string). It is never taken as text, so the silent no-match of MOR-075 does not come back.

Evidence: JdqlBareEnumConstantTest (5 tests, InMemoryDriver): equals and not equals, IN and NOT IN with a parameter and a quoted name, a typo, a bare name for a String field, and the build-time check. The jakarta-data module passes. Not covered: UPDATE ... SET status = PENDING (refused as before), the Quarkus and Spring build-time check cannot tell a bare name from a typo.

Acceptance:

- WHERE kind = PRIME and kind IN (PRIME, ONE) select the documents with that constant
- A name that is no constant of the enum, and a bare name for a non-enum field, fail with a message that names the operand
- The refusals of JdqlParserOperandTest still hold
- The migration page and docs/jakarta-data.md say what is accepted and what to write to be independent of it

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlOperands.java

### MOR-120 java.time values in hand-built maps are stored and compared like the same value through the mapper

Status **done**, priority 2, type defect, effort M

With useBsonDateForJavaTime the mapper writes an Instant as a BSON date, while a map that is given to a driver command (FindAndModifyMongoCommand#setQuery/#setUpdate and the other commands) reached BsonEncoder unmapped and became the sub-document {type: instant, seconds, nanos}. One way wrote the sub-document, the other asked with a date, and mongod compared a document with a date: an empty result, no error. An application converted by hand (Date.from) in 114 places. Decision (docs/research/serialisation-decision.md): the raw path follows the flag, so nothing changes without it; the driver converts Instant, LocalDateTime, LocalDate and LocalTime with the mappers (MongoCommand#asMap for the wire driver, InMemoryDriver#sendCommand for the in-memory one), a java.util.Date is left as it is, precision and range are those of the mapper.

Evidence: RawJavaTimeFollowsMapperTest (15 tests) on the pooled driver against mongo:8 and on the InMemoryDriver, RawWriteJavaTimeRepositoryTest (4: inmem and mongo, derived and JDQL queries); 11 of the 15 fail on both drivers when the driver is not told the setting. The jakarta-data module (238 tests) passes against mongo:8, the related existing tests of the core (JavaTime*, UpdateValueShapeParity, CustomMapperUpdateShapeTest, FindAndModify*) pass on both. Found on the way: without the flag the InMemoryDriver keeps the Instant object itself where the wire driver stores the sub-document (#336), unchanged. Not covered: a replica set with transactions, the Single driver, a Quarkus application.

Acceptance:

- A raw upsert / conditional update with an Instant in $set, $setOnInsert, $max, $min, equality, $ne, $lt, $lte, $gt, $gte, $in, $or and $and writes and matches like the mapper, on a real MongoDB and on the InMemoryDriver
- What a raw command writes, createQueryFor and a repository (derived and JDQL) find; what store() and the update builder write, a raw filter finds
- A java.util.Date stays as it is; without the flag nothing changes
- Find, Count, Distinct, Insert, Update, Aggregate and Query#rawQuery take the same rule
- The documentation that said raw maps stay raw is changed, the decision is written down, the change is in the CHANGELOG as a behaviour change

Source: morphium-core/src/main/java/de/caluga/morphium/driver/JavaTimeBsonDates.java, morphium-core/src/main/java/de/caluga/morphium/driver/commands/MongoCommand.java, docs/research/serialisation-decision.md

### MOR-121 Value parity matrix: every value type, written and asked for by every way, on every driver

Status **done**, priority 2, type implementation, effort M

A value can be stored in one form by one way and asked for in another by the next, and nothing says so: MongoDB compares different types without an error and the answer is an empty result (MOR-120 was one case). ValueParityMatrixTest writes 31 value cases with six ways (store, Query.set, the update builder, findOneAndUpdate(Map), a raw update, a raw insert) and asks with eight ways (f().eq, in, range, rawQuery, a raw find, a raw range, Aggregator.match, a raw $match), with useBsonDateForJavaTime off and on, and reads back through the mapper. The answers are pinned per driver in src/test/resources/value-parity/expectations-<driver>.tsv; every wrong cell must be explained by a gap in known-gaps.tsv that names a ledger task (MOR-122 to MOR-127), and a gap that explains nothing fails.

Evidence: ValueParityMatrixTest on mongo:8 (PooledDriver) and on the InMemoryDriver, 372 cells per driver. Negative control: with the driver not told the java.time setting the java.time cells go wrong on both drivers (MOR-120). The matrix found the order dependent defect of the raw aggregate (a raw aggregate on the InMemoryDriver switched the java.time rule off) that RawJavaTimeFollowsMapperTest did not. Mutations that the matrix catches (checked): the java.time setting not passed to the driver (34 cells change on both drivers), the raw aggregate defect put back (34 cells on the InMemoryDriver), a gap removed (12 wrong cells without a gap), a gap that explains nothing. Not covered: the Single driver, a replica set, transactions, the buffered and bulk writer, Jakarta Data, the messaging runtime, lifecycle and field names.

Acceptance:

- The matrix runs on the InMemoryDriver by default and on MongoDB with -Dmorphium.driver=pooled -Dmorphium.uri=...
- A changed answer, a wrong cell without a gap, a gap without a cell, and a gap naming an unknown ledger task each fail the test
- The asked-for value is a new object for every question (a byte[] is found by identity on the InMemoryDriver)

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, docs/research/value-parity-and-tightening-options.md

### MOR-122 BigDecimal: the mapper stores a double, a raw map a Decimal128

Status **done**, priority 3, type defect, effort M

DECIDED and IMPLEMENTED (MOR-140 decision, 2026-12-21): the loss is a defect. The mapper now writes the exact BSON decimal128 (0x13) when ObjectMappingSettings.useBsonDecimal128 is set (default false in 7.x, the double form installations store today; flips to true in the next major) and keeps the lossy double otherwise. The read path accepts both whatever the flag says. BigDecimalMapper unmarshalls BigDecimal/Decimal128/Integer/Long/BigInteger exactly and fails loudly for Decimal128 NaN/Infinity (no BigDecimal representation). The index key canonicalisation already strips BigDecimal trailing zeros, so 2.0 and 2.00 share a bucket. Acceptance: a BigDecimal written by the mapper is found by a raw filter with the same value and read back exactly (BigDecimalRoundtripTest); the known-gaps.tsv cells stay until the default flips, because the matrix still runs the flag off. Edge cases decided: existing double data keeps reading, index keys compare by value, out-of-range values fall back to double with a warning.

Evidence: BigDecimalRoundtripTest (6 tests, both drivers), BigDecimalMapperTest (12 tests), UpdateValueShapeParityTest (8 tests), ValueParityMatrixTest unchanged (flag off = old form, matrix cells do not move); ValueParityMatrixTest green on InMem and Pooled/PoppyDB.

Acceptance:

- A BigDecimal written by the mapper is found by a raw filter with the same BigDecimal and the other way round, and is read back with the same value
- The cells of known-gaps.tsv for MOR-122 are removed

Depends on: MOR-140

Source: docs/research/value-parity-handover.md (MOR-140, MOR-122), morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, docs/research/value-parity-and-tightening-options.md G4

### MOR-123 Enum: @Enumerated(ORDINAL) and an overridden toString() differ between the mapper and a raw map

Status **open**, priority 3, type defect, effort M

The mapper stores an enum with @Enumerated(ORDINAL) as its ordinal, a raw map stores and compares the name. An enum that overrides toString() is stored by name() by the mapper and by toString() by BsonEncoder: a raw-written document is not found by the typed filter and cannot be read back (No enum constant). The driver has no field, so a normalisation at the command boundary cannot know the storage form; the encoder should at least write name(). State on 2026-12-29: BsonEncoder writes name() (718fa3756, MOR-162), the toString() cells are right on both drivers; the ORDINAL difference is left.

Acceptance:

- BsonEncoder writes name() for an enum
- The ORDINAL difference is documented in update-pitfalls.md, or a raw map is mapped for an @Enumerated field
- The cells of known-gaps.tsv for MOR-123 are removed

Source: docs/research/value-parity-handover.md (the tasks that already existed), morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, docs/research/value-parity-and-tightening-options.md G2, G3, morphium-core/src/main/java/de/caluga/morphium/driver/bson/BsonEncoder.java

### MOR-124 java.sql.Timestamp: the mapper stores a long, a raw map a date

Status **done**, priority 3, type defect, effort S

TimestampMapper stores a java.sql.Timestamp as a long, BsonEncoder writes it as a date (it is a java.util.Date). Not found across the ways, and a raw-written document cannot be read back (Deserialization failed for field).

Evidence: TimestampReadsBothFormsTest red before (Deserialization failed for field ts, a BSON date), green after on pooled and inmem; the raw-written cells of the value parity matrix read back (back=same, 4 cells per driver). The difference that remains (the mapper writes a long, a raw map a date, so the ways do not find each other) is documented on the migration page and kept as a narrowed gap line in known-gaps.tsv; which form to write is MOR-235.

Acceptance:

- A Timestamp written by the mapper is found by a raw filter and the other way round, or the difference is documented
- The cells of known-gaps.tsv for MOR-124 are removed

Source: docs/research/value-parity-handover.md (the tasks that already existed), morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, docs/research/value-parity-and-tightening-options.md G5

Commits: 694457821

### MOR-125 Custom-mapped values in a list and in a Map<String, Object> cannot be found by their value

Status **done**, priority 3, type defect, effort M

store() writes an element of a List<Instant> or List<BigDecimal> as a sub-document ({value: x}, or with class_name), and f("list").eq(x) sends the whole-field shape: no hit, also for the derived query and for JDQL. The values of a Map<String, Object> (the payload of a message) change shape with the setting: an Instant comes back as a Map {value: Date} with the flag on, an enum is {class_name, name} when store() writes it and a string when an update writes it. docs/howtos/update-pitfalls.md section 9 describes the element shape for updates, not for queries.

Evidence: ContainerValueQueryTest (5 tests, InMemoryDriver and MongoDB 9.0.4; red before: 4 failures) and QueryExecutorContainerValueTest (3 tests, red before: 2 failures); ValueParityMatrixTest and JakartaValueParityMatrixTest green on both drivers with the narrowed gaps. Ranges on list members and map values: MOR-270.

Acceptance:

- f("list").eq(x) finds an element that store() wrote, or the query side is documented
- Decided: a Map<String, Object> does not know the type of a value, this is documented (migration guide item 72)
- The lines of known-gaps.tsv for MOR-125 name only the columns that stay wrong by decision

Source: docs/research/value-parity-handover.md (the tasks that already existed), morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, docs/research/value-parity-and-tightening-options.md G6, G7

Commits: 6a66dcb86

### MOR-126 Values that cannot be found by value or read back: @Embedded equality, BigInteger, Calendar

Status **done**, priority 3, type defect, effort M

An @Embedded value is not found by f("emb").eq(value) with any way (the stored sub-document has other keys than the filter). A BigInteger is stored as {type, value} by the mapper and refused by the encoder in a raw map. A Calendar is stored as a date but the entity cannot be read back (could not set field: Field has type class java.util.Calendar got type class java.util.Date); with the update builder and findOneAndUpdate the date is written and the call then fails on the wire driver while it reads the returned document. Each is a decision (support it, or refuse it up front) that is not written down.

Evidence: @Embedded equality and BigInteger ranges are refused with a text (ContainerValueQueryTest), BigInteger eq/in work, Calendar is read back (CalendarReadBackTest, red before: 2 errors); documented in migration guide item 72. The matrix gaps of @Embedded and BigInteger are the decided refusals.

Acceptance:

- Each of the three is supported or refused with a clear message, and documented
- The lines of known-gaps.tsv for MOR-126 name only the decided refusals

Source: docs/research/value-parity-handover.md (the tasks that already existed), morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, docs/research/value-parity-and-tightening-options.md

Commits: c5912c044, 6a66dcb86

### MOR-127 InMemoryDriver stores and compares live Java objects where the wire driver stores the encoded form (#336)

Status **done**, priority 3, type defect, effort L

The InMemoryDriver does not encode a raw map: an enum, a Character, a byte[], a java.time value (without the setting) is stored as the Java object and compared with equals(), so a raw filter and a typed filter disagree with what mongod does (a byte[] is found by identity, a Decimal128 never equals a stored double, an enum written raw is not read as the string that the mapper wrote). A test that is green on the InMemoryDriver says little about the stored form. Send every command through BsonEncoder and BsonDecoder (option C of docs/research/value-parity-and-tightening-options.md), behind a switch at first.

Evidence: Full run on a37a65723: InMem 486/486, MongoDB RS 363/363, MongoDB single 363/363, PoppyDB RS 359/359, PoppyDB single 359/359, 0 flaky, 0 broken. The InMemoryDriver passes every command through encode and decode (driver/inmem/EncodedForm.java); expectations-InMemDriver.tsv is identical to expectations-PooledDriver.tsv (372 rows), known-gaps.tsv has no MOR-127 line and no InMem-only line left. StoredFormEntryPointsTest and StoredFormRefusalsTest run on both drivers and are part of the CI value step. Deviation from the first plan: a MongoTimestamp stays a MongoTimestamp on the InMemoryDriver, as on mongod. The switch DriverSettings.inMemoryStoresEncodedForm (default true) is deprecated for removal; migration guide item 20.

Acceptance:

- The shape of a stored value is the same on both drivers for every case of the matrix
- The cells of known-gaps.tsv for MOR-127 are removed

Depends on: MOR-137, MOR-141

Source: docs/research/value-parity-handover.md (MOR-141, MOR-127), morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, docs/research/value-parity-and-tightening-options.md option C, G9, GitHub #336

Commits: d37f34e6e, 754df8a16, 94a7084dd, adec6a2d2, 67d1e444e

### MOR-128 java.time in raw maps: on a shared driver the Morphium instance that was created last decides for all

Status **done**, priority 1, type defect, effort S

Follow-up of MOR-120 (PR #533, fix it before that is merged or stack on it). The driver asks a supplier for useBsonDateForJavaTime, and every Morphium that is initialised replaces that supplier (Morphium.java:451). A driver can belong to several instances: driverSettings().setSharedConnectionPool(true) shares a wire driver per host list and database, setInMemorySharedDatabases(true) an InMemoryDriver per database (Morphium.java:347-372). Executed on 6217204a9, mongo:8 with the PooledDriver and the InMemoryDriver: instance A with the setting on stores a raw-inserted Instant as a BSON date; after instance B with the setting off is created on the same driver (A.getDriver() == B.getDriver()), the same insert through A stores the legacy sub-document (wire) or the Instant object (in memory) and A.getDriver().isJavaTimeAsBsonDate() is false. No error, and a raw filter of A stops matching the dates that its mapper writes. Commit a9121e8ba repaired this only for the internal instance of the raw aggregate path (InMemoryDriver.getAggregationMorphium). A raw command is built from a connection and does not know its Morphium, so either a second instance with a different setting is refused at start, or the setting travels with the connection an instance hands out; decide in the task and record the reason in docs/research/serialisation-decision.md.

Evidence: RawJavaTimeSharedDriverTest (5 tests per driver) on the pooled driver against mongo:8 and on the InMemoryDriver: same setting on and off, an instance with another setting refused with a message that names useBsonDateForJavaTime while the first one keeps sending dates, closing the first and the last created instance, a new instance after all are closed; the refusal test fails before the change. Related tests pass on both (RawJavaTimeFollowsMapperTest 32, JavaTimeBsonDateOptInFormatTest, UpdateValueShapeParityTest, CustomMapperUpdateShapeTest, InMemoryDriverShareTest, MessagingImplementationMismatchTest, JavaTimeQueryFilterBsonDateTest). Decision: the instances that share a driver must agree and the one that disagrees is refused at start (reason in docs/research/serialisation-decision.md). Not covered: changing the flag of one instance at runtime while others share the driver (documented as unsupported), the Single driver.

Acceptance:

- Two instances with the same setting on one shared driver behave as before, on a real MongoDB and on the InMemoryDriver
- With different settings either every raw command follows the setting of the instance that issued it, or the second instance is refused at start with a message that names the setting; the first instance never changes its behaviour silently
- Closing one of the instances does not change what the other one sends
- A test with two instances per driver (same setting, different setting, one closed) runs on MongoDB and on the InMemoryDriver
- docs/configuration-reference.md (useBsonDateForJavaTime, where it applies) and docs/research/serialisation-decision.md say what holds for a shared driver

Source: docs/research/value-parity-handover.md (MOR-128), docs/research/value-parity-and-tightening-options.md D1, morphium-core/src/main/java/de/caluga/morphium/Morphium.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/RawJavaTimeFollowsMapperTest.java

Commits: 0b33f4303

### MOR-129 Query.findOneAndUpdate(Map) with one argument and Query.findOneAndDelete() swallow a failed command and return null

Status **done**, priority 1, type defect, effort S

Both catch the MorphiumDriverException, log it and go on (Query.java:533-535 and Query.java:385-386), so the caller gets null and cannot tell a command that failed from a filter that matched nothing. Executed on mongo:8 and on the InMemoryDriver: query.f("_id").eq(id).findOneAndUpdate(Map.of("$inc", Map.of("name", 1))) on a String field returns null, while the three-argument overload and the update builder throw (mongod: code 14, Cannot apply $inc to a value of non-numeric type); findOneAndDelete() with a filter value the wire encoder refuses returns null where get() throws. The CHANGELOG calls the first one the legacy one-argument overload (entry of MOR-002); it was never changed. MOR-059 and MOR-065 made the other update and delete paths raise; these two were left.

Evidence: FindOneAndFailuresRaiseTest (8 test methods, 16 runs on the pooled driver against mongo:8 and on the InMemoryDriver, 14 executed: the two read cache tests are skipped on the InMemoryDriver, which does not use the read cache): the one-argument findOneAndUpdate(Map) raises what the three-argument overload raises ($inc on a String field), no post-update event and the document unchanged after a failed update, no match still gives null and a match gives the document as it was before, findOneAndDelete() raises the MorphiumDriverException of a command that the server refuses (an unknown operator; the InMemoryDriver raises its own IllegalArgumentException, which was never swallowed) and still gives null for no match, no connection stays borrowed after 105 failing calls (driver stat CONNECTIONS_IN_USE), a deleted document is not served from the read cache, a failed update clears the read cache. Before the change the two failing update tests (both drivers) and the delete test on the pooled driver were red; mutations that the tests catch: the cache not cleared after a delete, the cache not cleared after a failed update, the connection of findOneAndDelete not released. The related update tests (UpdateEntryPointsLifecycleTest, UpdateValueShapeParityTest, EntityAndReferenceValueReproductionTest, PlainMapUpdateTest, ExprValueUpdateTest, IdValueCoercionTest, QueryFieldPathTranslationTest, FindOneAndUpdate*, UpdateKeyTranslationTest, RawJavaTime*) pass on both drivers, CacheTests (16) too; the Jakarta Data module passed against mongo:8 for the first version of the change (243 tests; the cache change came after and is covered by CacheTests and the new tests). No production caller of either method exists in messaging, morphium-jakarta-data, quarkus-morphium or spring-boot-morphium. Not covered: the Single driver, a replica set, and a write that is applied while the command fails (the cache is cleared in that case; no test makes the server do it).

Acceptance:

- The one-argument findOneAndUpdate(Map) raises what the three-argument overload raises for the same update, on a real MongoDB and on the InMemoryDriver
- findOneAndDelete() raises a failed command; a filter that matches nothing still returns null
- The connection is released in both cases, and no post-update event is fired for a command that failed
- The callers inside the repository (messaging, morphium-jakarta-data, quarkus-morphium, spring-boot-morphium) that read null as nothing matched are listed in the pull request and still pass their tests
- CHANGELOG (Changed, behaviour change) and docs/howtos/migration-v6-to-v7.md name both methods

Source: docs/research/value-parity-handover.md (MOR-129), morphium-core/src/main/java/de/caluga/morphium/query/Query.java, docs/research/value-parity-and-tightening-options.md G8

Commits: 8baede876

### MOR-130 Migration page 6 to 7: an Instant is a BSON date only with useBsonDateForJavaTime, old short documents, BigDecimal in update maps

Status **done**, priority 1, type documentation, effort S

Three statements of docs/howtos/migration-v6-to-v7.md lead to data that is silently not found. (1) Line 72 says an Instant is a BSON date and the checklist (line 126) says delete Date.from(...): true with useBsonDateForJavaTime = true only. Executed with the default configuration on both drivers: set("at", Date.from(i)) stores a BSON date, set("at", i) the sub-document {type, seconds, nanos}; f("at").eq(i) and f("at").lte(i.plusSeconds(60)) find only the second document, both read back as i. (2) Section 8 says nothing to do for short: a document stored by 6.3.17 holds {_b64data: ...}, is read by 7.x and is not found by f("sh").eq((short) 7) (executed, 6.3.17 wrote and 7.x read on mongo:8). (3) BigDecimal: findOneAndUpdate(Map) of 6.3.17 stored a Decimal128, 7.x stores a double on the same call; the old document is not found by f("bd").eq(new BigDecimal("12.34")) and 12.34 reads back as 12.339999999999999857891452847979962825775146484375 (executed; the CHANGELOG has the change, the migration page does not). Also check whether the behaviour changes of MOR-053 and MOR-099 need a line. The JDQL operand paragraph comes with PR #532 (MOR-119), do not write it twice.

Evidence: Page docs/howtos/migration-v6-to-v7.md rewritten (items 5, 8, new item 9, table, checklist, "What does not change"). java.time per setting executed on mongo:8 (PooledDriver): with the setting off f("at").eq(i) and lte(i+60s) find only the document written with an Instant, not the Date.from(i) one, both read back as the Instant; with it on both are found. Short executed on mongo:8: the 6.x blob is read for Short, a filter finds only the new document, a sort puts the blob document behind a number (PrimitiveShortOldDocumentTest, 8 runs, 2 skipped on the InMemoryDriver). BigDecimal: matrix rows bd and bdBig, rawUpdate and rawInsert versus store on both drivers. The probe found that a primitive short field failed to read the old blob: MOR-150. MOR-053 is item 10 already, MOR-099 (LeaseManager) is under "New in 7"; no further line.

Acceptance:

- Item 5 and the checklist say what store() and the update paths write for java.time with the setting off and with it on, and what to do with documents that a Date.from workaround wrote
- Section 8 says that documents with a short field written by 6.x have to be stored again to be found by a filter or sorted
- A BigDecimal item names the change of the update paths from Decimal128 to double, the precision that is lost and MOR-122
- Every sentence about a stored form is backed by a cell of ValueParityMatrixTest or by the evidence in the handover note
- MOR-053 and MOR-099 are on the page, or the task says why they need no line

Source: docs/research/value-parity-handover.md (MOR-130), docs/research/value-parity-and-tightening-options.md section 1.5, G12, section 4.5, docs/howtos/migration-v6-to-v7.md

Commits: 104e51b03

### MOR-131 CI runs the value parity matrix and the value tests against a real MongoDB

Status **done**, priority 1, type infrastructure, effort S

The Build workflow runs mvn -B verify without a MongoDB (.github/workflows/build.yml:48), and without a URI the classes that extend MultiDriverTestBase offer the InMemoryDriver only (MultiDriverTestBase.java:374). The expectations of ValueParityMatrixTest for the PooledDriver are therefore never checked in CI, and a green run says nothing about a stored form (#336). Mutation runs of the note: a drift of the legacy sub-document in BsonEncoder is caught on the wire driver only; the wire driver not normalising java.time is caught by one test instead of eleven without a MongoDB. Add a mongo:8 service container and one more step that runs ValueParityMatrixTest, RawJavaTimeFollowsMapperTest, UpdateValueShapeParityTest, JavaTimeBsonDateOptInFormatTest, CustomMapperUpdateShapeTest, JavaTimeInUpdateDocumentTest and EnumStorageTest with -Dmorphium.driver=pooled -Dmorphium.uri=..., and the Jakarta Data classes that read MORPHIUM_TEST_MONGO. Locally the first two classes take 46 seconds on both drivers including the Maven start. Trap: MultiDriverTestBase.isExternalEnabled() also reads the environment variables MONGODB_URI and MORPHIUM_URI, so the URI must reach the extra step only, not the job.

Evidence: Workflow build.yml starts mongo:8 as a service (port 27117) and runs 7 core classes on the PooledDriver (44 tests) and 7 Jakarta Data classes with MORPHIUM_TEST_MONGO (69 tests; 42 run without the variable) in the step Value tests against MongoDB; the main step is unchanged. Proof of red: run 51430761847 on a20c3c9c3 (one deliberately wrong line in expectations-PooledDriver.tsv) failed in that step naming the cell false/instant/store while Build and test passed; run 51445746464 on the revert 496e65574 is green. Added run time: 46 s (two Maven runs of 23 s and 21 s). DEVELOPMENT_README.md has the section What CI checks against a real MongoDB. Pull request #571.

Acceptance:

- The workflow starts mongo:8 and runs the named classes on the PooledDriver against it; the main mvn verify step keeps its present drivers
- A deliberately wrong line in expectations-PooledDriver.tsv turns the new step red (shown in the pull request, then reverted)
- The Jakarta Data tests that are skipped without MORPHIUM_TEST_MONGO run in CI
- The added run time is stated in the evidence; DEVELOPMENT_README.md says what CI runs against MongoDB and what it does not (no replica set, no Single driver)

Source: docs/research/value-parity-handover.md (MOR-131), docs/research/value-parity-and-tightening-options.md option J, .github/workflows/build.yml, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/MultiDriverTestBase.java

Commits: 94fc44fce, 77b76d0d7

### MOR-132 Jakarta Data: a derived query with a String for a MorphiumId field finds nothing on MongoDB

Status **done**, priority 2, type defect, effort S

Query.f(...) and a JDQL parameter turn a String into the id when the field is a MorphiumId (MongoFieldImpl.java:163-169); the derived query path does not, QueryExecutor.mapValue knows no field (QueryExecutor.java:398-405). Executed for an entity with a MorphiumId field owner and the argument "64f0000000000000000000ab": f("owner").eq(string) 1, JDQL WHERE owner = ?1 1, derived findByOwner (QueryExecutor.execute with Condition("owner", EQ, 0)) 0 on mongo:8. On the InMemoryDriver all three answer 1, because it matches a String against an ObjectId (MOR-144), so a test on the InMemoryDriver cannot see this defect.

Evidence: QueryExecutorIdStringTest runs in memory and with MORPHIUM_TEST_MONGO against mongod 9.0.4 (27020): the derived query finds the document for EQ, NE, IN and NIN; the InMemoryDriver run alone proves nothing here, it compared the id text before. The class is part of the CI value step (89 tests of the Jakarta list green against MongoDB on 965c25b22). Jakarta module suite in the full run on a37a65723: extensions 138/138.

Acceptance:

- A derived query (EQ, NE, IN, NIN) with the String form of an id for a MorphiumId or ObjectId field finds what f().eq and JDQL find, on a real MongoDB
- A MorphiumId argument for a String field is converted the other way, as MongoFieldImpl.checkValue does
- The test runs with MORPHIUM_TEST_MONGO; the evidence says that the InMemoryDriver run alone proves nothing here

Source: docs/research/value-parity-handover.md (MOR-132), docs/research/value-parity-and-tightening-options.md G10, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/QueryExecutor.java, morphium-core/src/main/java/de/caluga/morphium/query/MongoFieldImpl.java

Commits: 6387a34ec, 67af5efc5

### MOR-133 Regular expression flags are lost: BsonEncoder writes one flag at most, Query.matches(Pattern) knows two

Status **done**, priority 2, type defect, effort S

BsonEncoder turns the flags of a java.util.regex.Pattern into options with an else-if chain (BsonEncoder.java:329-345), so a Pattern with CASE_INSENSITIVE and MULTILINE is sent as m only. MongoFieldImpl.buildPatternOptions (MongoFieldImpl.java:226-236) knows i and m and drops DOTALL, COMMENTS and UNICODE_CASE. BsonDecoder reads i, m, l, s and u. Executed on mongo:8 and on the InMemoryDriver: document {txt: "x\nab"}, raw filter {txt: Pattern.compile("^AB", CASE_INSENSITIVE | MULTILINE)} 0 hits where {txt: {$regex: "^AB", $options: "im"}} has 1; document "a\nb", f("name").matches(Pattern.compile("a.b", DOTALL)) 0 hits on both; the raw Pattern with DOTALL 1 on mongo:8 and 0 on the InMemoryDriver. No error in any of them.

Evidence: One mapping of Java flags to the options i, m, s, x, u in BsonEncoder and Query.matches, written in alphabetical order; a flag without a MongoDB option (LITERAL, CANON_EQ, UNICODE_CHARACTER_CLASS) is refused with a message. UNIX_LINES is accepted and written without an option: it changes no match on MongoDB. RegexTests green on all five phases of the full run on a37a65723 (0 flaky, 0 broken), including PoppyDB after the error code fix afcb7e75d.

Acceptance:

- One mapping from the Java flags to the options i, m, s, x and u is used by BsonEncoder and by Query.matches; the options are written in alphabetical order
- The three queries of the description find the document on a real MongoDB and on the InMemoryDriver
- A Pattern survives BsonEncoder and BsonDecoder with every flag and with combinations of them
- A flag that MongoDB has no option for is refused with a message, not dropped

Source: docs/research/value-parity-handover.md (MOR-133), docs/research/value-parity-and-tightening-options.md G13, morphium-core/src/main/java/de/caluga/morphium/driver/bson/BsonEncoder.java, morphium-core/src/main/java/de/caluga/morphium/query/MongoFieldImpl.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/QueryHelper.java

Commits: f48332b07, a37a65723

### MOR-134 A list element of a custom-mapped type without class_name is read back as a Map

Status **done**, priority 2, type defect, effort M

store() writes an element of a List<Instant> as {type, seconds, nanos, class_name} (setting off) or {value: date} (setting on) and reads both. An element in the legacy form without class_name is not given to the type mapper: executed on mongo:8 and on the InMemoryDriver, a raw insert {instants: [{type: "instant", seconds: 1600000000, nanos: 0}]} into an entity with List<Instant> instants reads back with a HashMap {type=instant, nanos=0, seconds=1600000000} as the element, although the declared element type is Instant. That is the form a $push through findOneAndUpdate(Map) of 6.3.17 left in existing collections (executed: 6.3.17 wrote, 7.x read) and what a raw command writes with the setting off. The application gets a ClassCastException far from the read. ObjectMapperImpl unwraps only the {value: x} wrapper for container elements (around ObjectMapperImpl.java:2242 and :2491).

Evidence: ContainerElementLegacyFormTest runs on both drivers and both settings of useBsonDateForJavaTime, part of the CI value step (92 tests of the core list green against mongod 9.0.4 on 965c25b22). An element that cannot be read through its mapper raises a MorphiumException instead of being handed back as a Map. Criterion 4: the two rows instants[elem] rawUpdate and rawInsert of expectations-PooledDriver.tsv changed from back=DIFF to back=same, and the MOR-125 line in known-gaps.tsv is narrowed to the ways store, query.set, builder.set and findOneAndUpdate; those cells stay with MOR-125 because the value is still not found by value. Full run on a37a65723: all phases green.

Acceptance:

- An element or a map value whose declared type has a custom mapper and that is a Map without class_name (and not the value wrapper) is read through that mapper: Instant, LocalDateTime, LocalDate, LocalTime, BigDecimal, BigInteger in a List, a Set and a Map<String, T>
- Both settings of useBsonDateForJavaTime, a real MongoDB and the InMemoryDriver
- A Map<String, Object> is not touched (no declared type, MOR-125)
- The cells of the column back that this fixes are taken out of the gap line of MOR-125 in known-gaps.tsv

Source: docs/research/value-parity-handover.md (MOR-134), docs/research/value-parity-and-tightening-options.md section 4.5, morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java

Commits: 1c7e123de, 67af5efc5

### MOR-135 Version differential: the previous release and the candidate answer the same generated inputs and read the same data

Status **done**, priority 2, type infrastructure, effort M

MOR-075 refused inputs that 6.x accepted (MOR-119), although it had a positive list of operands: the list came from the grammar, not from what the previous version did. A hand-kept corpus would not have helped either: the 116 JDQL texts in the sources of 6.3.17 contain no bare word operand. Executed prototype: one test file that compiles against v6.3.17 and 7.x ran 66 JDQL texts against five documents (InMemoryDriver): 14 returned rows on 6.3.17 and were refused on 80f9411e7 (13 with a bare enum constant, restored by MOR-119, and WHERE name = PENDING, which stays refused and is documented by MOR-119), 8 returned nothing and are refused now (the purpose of MOR-075), 8 returned nothing and return rows now, 1 returns other rows (operator precedence, MOR-082), 10 were refused before, 25 are identical. Data written by 6.3.17 and read by 7.x on mongo:8 (30 cells) showed the short blob, the Decimal128 of findOneAndUpdate(Map) and the list element without class_name (MOR-130, MOR-134). Build it as a tool: a generator test for JDQL (operand shape x field type x operator) in morphium-jakarta-data, a write/read data test in morphium-core, a script that checks the previous tag out into a worktree under /tmp, runs both sides with mvn -o test (never install) and prints four classes (accepted before and refused now, refused before and accepted now, both accept with a different result, identical), and a checked-in file of accepted differences.

Evidence: scripts/compat/version-differential.sh with the recorders VersionDifferentialJdqlTest and VersionDifferentialDataTest (tag compat, excluded from the normal suites in pom.xml and runtests.sh). Run against v6.3.17 with --mongo 127.0.0.1:27020 (mongod 9.0.4): exit 0, 838 JDQL texts (530 identical, 308 different), 34 data cases (21 differences); of 328 differences 307 carry a proven reason in scripts/compat/accepted-differences.tsv and 21 are UNREVIEWED, tracked as MOR-173, MOR-174 and MOR-175. Against the parent of cd9773918 (MOR-119) the script exits 1 and lists the 12 bare enum constants on the enum field as returned rows before, refused now: it finds the regression it was built for. Full run on 2e76f842b: no phase ran a compat class, all phases passed (1 flaky, MOR-176, unrelated).

Acceptance:

- scripts/compat/version-differential.sh <tag> (or a name the task chooses) runs both sides and prints the four classes; a difference that is not in the accepted file makes it exit with 1
- Against v6.3.17 it reports the bare enum constants for a checkout without MOR-119 and only WHERE name = PENDING of that class with it
- The data part reports the three known differences on a real MongoDB
- DEVELOPMENT_README.md has the command next to the rule that a pull request that refuses an input shows the list accepted before, refused now
- The tests use only API that both versions have; the evidence names what the generator does not produce

Source: docs/research/value-parity-handover.md (MOR-135), docs/research/value-parity-and-tightening-options.md option F, section 4.5, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java, DEVELOPMENT_README.md

Commits: b5c11eb1c, 374355adf, ead5d3c3a

### MOR-136 Value parity matrix for the Jakarta Data ways: derived query, JDQL parameter, JDQL literal

Status **done**, priority 2, type verification, effort M

ValueParityMatrixTest (MOR-121) does not cover Jakarta Data. A probe for a stored document and 13 field types (Instant, LocalDate, enum by name and by ordinal, UUID, BigDecimal, BigInteger, Character, Short, Timestamp, MorphiumId, List<Instant>, List<enum>) on mongo:8 and on the InMemoryDriver: derived EQ, IN and BETWEEN, JDQL = ?1, IN ?1 and BETWEEN, and JDQL literals agree with f().eq on MongoDB except for a String argument for a MorphiumId field (MOR-132) and the list of Instant (MOR-125); on the InMemoryDriver BETWEEN on a BigInteger and on a MorphiumId finds nothing where MongoDB finds the document (MOR-142, MOR-144). PR #403 and MOR-090 were defects of exactly this kind (operator arguments of a derived query not mapped). Build the matrix with the mechanics of MOR-121 (an expectation file per driver, a gap file whose lines name ledger tasks) in morphium-jakarta-data, driven by MORPHIUM_TEST_MONGO.

Evidence: JakartaValueParityMatrixTest: 858 cells per driver (40 value cases, derived queries, JDQL parameters and JDQL literals, both settings of useBsonDateForJavaTime), green on the InMemoryDriver and against mongod 9.0.4 (MORPHIUM_TEST_MONGO), expectations identical on both drivers. 103 wrong cells are explained by known-gaps.tsv: MOR-125, MOR-126 and three new defects MOR-169, MOR-170, MOR-171. With QueryExecutor.mapValue and mapCollection switched off 38 cells per driver turn red (BigDecimal, Timestamp, BigInteger). The class is part of the CI step Value tests against MongoDB (91 tests of the Jakarta list green on 2e76f842b). Full run on 2e76f842b: extensions 139/139.

Acceptance:

- Every value case of the core matrix that a repository can ask for is asked by a derived query (EQ, NE, IN, BETWEEN, a range), a JDQL parameter and, where JDQL has one, a literal, for a document written by store()
- It runs on the InMemoryDriver by default and on MongoDB with MORPHIUM_TEST_MONGO; a changed answer and a wrong cell without a gap fail
- With the argument mapping of QueryExecutor (mapValue, mapCollection) switched off cells move (stated in the evidence)

Source: docs/research/value-parity-handover.md (MOR-136), docs/research/value-parity-and-tightening-options.md section 2.1, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/QueryExecutor.java

Commits: 095eb500c, 1eeddf8c8, 2e76f842b

### MOR-137 InMemoryDriver: a byte[] is found only by the same array object

Status **done**, priority 2, type defect, effort S

The InMemoryDriver compares a stored byte[] with the byte[] of a filter by identity. Executed: store() an entity with bytes = {1, 2, 3}; f("bytes").eq(new byte[] {1, 2, 3}) and a raw find with a new equal array answer 0 on the InMemoryDriver and 1 on mongo:8; a range ($gte and $lte with the value) 0 against 1. A test that asks with the array it stored passes for the wrong reason. With every command sent through the encoder (the prototype of MOR-127) the stored array is always a copy and every comparison of a byte[] fails, so MOR-127 depends on this task. QueryHelper special-cases byte[] in two places only (QueryHelper.java:2257 and :3220); the comparison is in matchesQuery (:286) and compareValues (:2906).

Evidence: ByteArrayValueParityTest (13 tests: equality, $ne, $in, $nin, range, sort, distinct, unique index, $addToSet, $pullAll, $group, $expr, $min/$max) and ValueParityMatrixTest are green on the InMemoryDriver and on a real MongoDB; bytes is out of the MOR-127 gap line. Full test runner on integration/7.0-wave1 (7c951b499, 2026-12-23): InMem 473/473, MongoDB replica set 352/352, MongoDB single 352/352, PoppyDB replica set 348/348, PoppyDB single 348/348, 0 flaky, 0 broken, gate passed, extension modules 137/137.

Acceptance:

- Equality, $ne, $in, $nin and a range on a byte[] field answer on the InMemoryDriver what mongo:8 answers, for an array that is equal and not the same object
- distinct and a unique index treat equal arrays as one value
- The case bytes is removed from the gap line of MOR-127 in known-gaps.tsv and the InMemoryDriver expectations are regenerated

Source: docs/research/value-parity-handover.md (MOR-137), docs/research/value-parity-and-tightening-options.md G9, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/QueryHelper.java

Commits: 65f9195d9, 2fa8db309

### MOR-138 Decide: a read that fails raises in 7.0 or in the next major (#211)

Status **done**, priority 2, type clarification, effort S

Query.countAll() returns 0 when the driver fails (Query.java:1582-1583), get() and asList() throw for the same query; #211 (open) asks for one error contract for all read methods. 7.0 already made the write side raise (MOR-059, MOR-064, MOR-065, MOR-129). Raising on the read side is a tightening too: code that relies on 0 after a failure breaks. Recommendation of the note: do it in 7.0 with one item on the migration page, because doing it later means a second round of the same migration for every application. A maintainer decides; an agent may prepare the list of read methods with what each does today.

Evidence: Decision (maintainer, 2026-12-23): the read side raises in 7.0, not in the next major. Scope: Query.countAll() and what is built on it, and the InMemoryDriver pre-check for find, count, distinct, delete and explain; the table of every read method is item 16 of docs/howtos/migration-v6-to-v7.md. Recorded on GitHub #211 and implemented as MOR-139.

Acceptance:

- The decision (7.0 or next major, and which methods) is recorded in this task
- #211 is updated with it

Source: docs/research/value-parity-handover.md (MOR-138, MOR-139), docs/research/value-parity-and-tightening-options.md question 5, GitHub #211

Commits: 2fa8db309

### MOR-139 Read side fail-open: Query.countAll() answers 0 for a command that failed, and the InMemoryDriver accepts a filter the wire encoder refuses

Status **done**, priority 2, type defect, effort S

Executed with query.f("opt").eq(Optional.of("x")), a value BsonEncoder refuses: on mongo:8 countAll() returns 0 (the exception is logged, Query.java:1582-1583) while get() and asList() throw MorphiumDriverException; a rawQuery with a BigInteger behaves the same. On the InMemoryDriver countAll, asList and get all answer 0 or null, because a filter is not checked for encodability (MOR-029 added BsonEncoder.requireEncodable for update documents only). An empty answer for a query that could not be sent is the reason a wrong value form stays unnoticed. Do after MOR-138 is decided; it is a tightening, so run the version differential (MOR-135) first if it exists.

Evidence: ReadErrorContractTest (6 tests) is green on the InMemoryDriver and on a real MongoDB: countAll() raises the MorphiumDriverException that get() raises; the InMemoryDriver refuses an unencodable filter, sort or projection of find, count, distinct, delete and explain before anything is read or written; 36 cells per expectation file moved from 0 to EX[RuntimeException]. The read methods of #211 with their behaviour before and after are the table of item 16 of docs/howtos/migration-v6-to-v7.md; CHANGELOG has the entry. Full test runner on integration/7.0-wave1 (7c951b499, 2026-12-23): all five phases 0 flaky, 0 broken, extension modules 137/137.

Acceptance:

- countAll() raises what get() raises for the same query, on a real MongoDB
- The InMemoryDriver refuses a filter (find, count, distinct, the filter of an update and of a delete) that the wire encoder refuses, with the same exception, before anything is read or written
- The other read methods of #211 are listed in the task with what they do after the change
- CHANGELOG and the migration page have the change

Depends on: MOR-138

Source: docs/research/value-parity-handover.md (MOR-138, MOR-139), docs/research/value-parity-and-tightening-options.md G8, morphium-core/src/main/java/de/caluga/morphium/query/Query.java, GitHub #211

Commits: d9ad8e389, 35146255b, 6c766def5, 2fa8db309

### MOR-140 Decide: is a BigDecimal stored as a double the contract of 7.0, or a defect (blocks MOR-122)

Status **done**, priority 2, type clarification, effort S

DECIDED (2026-12-21, maintainer): the loss is not explainable, so it is a defect, not the contract of 7.0. A stored form that silently changes 12.34 into 12.339999999999999857891452847979962825775146484375 has no client behind it. BigDecimalMapper writes doubleValue() (BigDecimalMapper.java:7-9); of 200 random values with two decimals (seed 42) that store() wrote, 9 read back with the same numeric value and 191 changed. 7.0 aligned Query.set, findOneAndUpdate(Map) and the builder with store(), so the update paths that wrote an exact Decimal128 in 6.x are lossy now. A raw map writes a Decimal128 (BsonEncoder.java:205-213). Implement as MOR-122 suggests: a setting in 7.x (as useBsonDateForJavaTime did for dates), the default in the next major, both forms read. The 5 microseconds a Decimal128 roundtrip costs are not an argument; MongoDB parity is the product.

Evidence: docs/research/plan-mor-122.md: defect confirmed (200 values, 191 changed), option chosen (decimal128 write path, both read forms, switch pattern), edge cases decided.

Acceptance:

- docs/research/plan-mor-122.md lists the options with what each changes for stored data, filters and the update operators
- The decision is recorded in this task and MOR-122 is updated to it

Source: docs/research/value-parity-handover.md (MOR-140, MOR-122), docs/research/value-parity-and-tightening-options.md G4, question 1, morphium-core/src/main/java/de/caluga/morphium/objectmapping/BigDecimalMapper.java

### MOR-141 Decide: may the InMemoryDriver change what it stores inside 7.x (blocks MOR-127)

Status **done**, priority 2, type clarification, effort S

DECIDED (2026-12-21, maintainer): yes, inside 7.x, with a switch that is on by default and can be turned off for one release. The 5 microseconds a 626-byte roundtrip costs do not matter; MongoDB parity is the product. MOR-127 sends every command of the InMemoryDriver through BsonEncoder and BsonDecoder, so tests that pass today because the driver keeps a Java object will fail. Executed prototype (a hook at the start of InMemoryDriver.sendCommand): InMemoryWireShapeParityTest without @Disabled turns green; of 360 matrix cells 116 still differ between the drivers instead of 174; the core tag of morphium-core on the InMemoryDriver has 6 failures in 1591 tests with the prototype and 0 without (UnencodableValuesTest 5, WriterPathMarshallingTest 1). The switch covers those two tests: they may either go through the encoder or stay behind a setting. Not run with the prototype: morphium-jakarta-data, quarkus-morphium, spring-boot-morphium, poppydb.

Evidence: docs/tasks/ledger.yaml (decision text in MOR-141), GitHub #336 comment 2026-12-21: switch on by default, off for one release; the 5 microsecond roundtrip cost is not an argument.

Acceptance:

- The decision (in 7.x or not, the default of the switch, how long the switch stays) is recorded in this task
- The suites of the other modules were run with the prototype and the failures are listed

Source: docs/research/value-parity-handover.md (MOR-141, MOR-127), docs/research/value-parity-and-tightening-options.md option C, section 4.4, question 3, GitHub #336

### MOR-142 InMemoryDriver: a sub-document is equal whatever its key order, and ranges on sub-documents differ from mongod

Status **done**, priority 3, type defect, effort M

mongod compares sub-documents field by field in order. Executed: {sub: {a: 1, b: 2}} stored, filter {sub: {b: 2, a: 1}}: 1 hit on the InMemoryDriver, 0 on mongo:8. The driver also returns the keys of a stored sub-document in another order than they were written ({seconds, type, nanos} for the {type, seconds, nanos} the mapper wrote), so making the comparison order-sensitive needs the order to be kept first. Ranges: $gte and $lte with the same value on a sub-document ({type, value} of a BigInteger) find the document on mongo:8 and not on the InMemoryDriver; on a list or a map of Instant elements that store() wrote the InMemoryDriver finds and mongo:8 does not. Start with an analysis: commit 3b39901fe made dbHash ignore field order on purpose (#353), and tests may lean on the lenient equality.

Evidence: Stored documents keep the order of their keys and are equal only as a whole in that order. Measured on 2026-12-29, InMemoryDriver against mongod on 127.0.0.1:27020: 23 of 23 literal cases the same (equality and ranges on sub-documents, on a list and on a map of dates, distinct), and 0 of 7200 random queries with documents differ, with and without an index. DocumentEqualityParityTest covers it. The PoppyDB module suite (replication, dbHash) is green. Full run on 15ab02c38 on 2026-12-29: 578 InMem, 430 and 430 MongoDB, 426 and 426 PoppyDB classes, module and extension stages, 0 failures, 0 flaky.

Acceptance:

- A note in the task or in docs/research says where the driver loses the key order and how many tests of the core suite fail with an order-sensitive comparison
- Equality of a sub-document and the range comparisons of the description answer on the InMemoryDriver what mongo:8 answers, or each remaining difference is a line in docs/inmemory-driver.md and a cell of the matrix
- dbHash and the replication of PoppyDB behave as before

Source: docs/research/value-parity-handover.md (MOR-142, MOR-143, MOR-144), docs/research/value-parity-and-tightening-options.md G9, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/QueryHelper.java

Ticket: GitHub #584

Commits: 50d0f2731, 08cc324c5

### MOR-143 InMemoryDriver: a Decimal128 and a double are not compared by value

Status **done**, priority 3, type defect, effort S

mongod compares numbers of different BSON types by their exact value. Executed: a stored double 2.5 and a raw filter with BigDecimal 2.5: 0 hits on the InMemoryDriver, 1 on mongo:8. A stored Decimal128 0.1 and a typed range with the double 0.1: 1 hit on the InMemoryDriver, 0 on mongo:8 (0.1 has no exact double). Equality never crosses the two types, a range compares through doubleValue(). #342 and #344 fixed the same family for int, long and double.

Evidence: Values fixed by 8d296648b, no bdExact line is left in known-gaps.tsv; DecimalExactValueParityTest (find, $in, ranges, sort, index, distinct, $group) passed before and after on InMemoryDriver, MongoDB 9.0.4, InMemoryDriver and PoppyDB, 31 tests with TimestampAndDateParityTest, 0 failures on each; in-memory run of the aggregation, expression, query and change stream classes 1470 tests, 0 failures, 17 skipped. NaN and -0 stay different, they are not about exactness.

Acceptance:

- Equality, $ne, $in and the range operators between BigDecimal or Decimal128 and Integer, Long or Double answer on the InMemoryDriver what mongo:8 answers, for 2.5, 0.1 and a value beyond 2^53
- The case bdExact is removed from the gap line of MOR-127 in known-gaps.tsv and the InMemoryDriver expectations are regenerated

Source: docs/research/value-parity-handover.md (MOR-142, MOR-143, MOR-144), docs/research/value-parity-and-tightening-options.md G9, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/QueryHelper.java

Ticket: GitHub #584

Commits: 8d296648b, a359a617f

### MOR-144 InMemoryDriver: a String filter matches a stored ObjectId, and a range on an ObjectId finds nothing

Status **done**, priority 3, type defect, effort S

QueryHelper compares a stored MorphiumId or ObjectId with the filter value through toString() (QueryHelper.java:1537-1542). Executed: an entity with a MorphiumId field, raw filter with the String form of the id: 1 hit on the InMemoryDriver, 0 on mongo:8 (a string never equals an ObjectId). A range with the same MorphiumId on both ends ($gte and $lte): 0 on the InMemoryDriver, 1 on mongo:8. The lenient match hides MOR-132 from every test that runs on the InMemoryDriver only. Count the tests that need it before changing it.

Evidence: A String matches the stored String only, a MorphiumId the ObjectId only, also in $in, $ne and delete; $gte and $lte with the same id find it, $gt and $lt answer as mongod. Measured on 2026-12-29: 8 of 8 literal cases on ids the same on the InMemoryDriver and on mongod. Full run on 15ab02c38 on 2026-12-29: 578 InMem, 430 and 430 MongoDB, 426 and 426 PoppyDB classes, module and extension stages, 0 failures, 0 flaky.

Acceptance:

- A String does not match an ObjectId on the InMemoryDriver unless the caller converted it, as on mongo:8; the tests that relied on it are fixed or listed
- Range operators on an ObjectId compare as mongod does
- The Jakarta Data matrix (MOR-136), if it exists, shows the same answer on both drivers for the MorphiumId case

Source: docs/research/value-parity-handover.md (MOR-142, MOR-143, MOR-144), morphium-core/src/main/java/de/caluga/morphium/driver/inmem/QueryHelper.java

Ticket: GitHub #584

Commits: 5a4330102

### MOR-145 RawJavaTimeFollowsMapperTest: a Set and an array in a raw map are not tested

Status **open**, priority 3, type verification, effort S

Mutation run of the note on 660de8e3f: with the Set and the Object[] branch of JavaTimeBsonDates.normalize disabled, all 66 tests of RawJavaTimeFollowsMapperTest, UpdateValueShapeParityTest, JavaTimeBsonDateOptInFormatTest, CustomMapperUpdateShapeTest and JavaTimeInUpdateDocumentTest stayed green on mongo:8 and on the InMemoryDriver. The two branches of MOR-120 can break without a test noticing.

Acceptance:

- Tests with a Set<Instant> and with an Instant[] in a raw document and in a raw filter ($in) on a real MongoDB and on the InMemoryDriver
- With each of the two branches disabled at least one test fails on both drivers (stated in the evidence, the branch restored)

Source: docs/research/value-parity-handover.md (MOR-145), docs/research/value-parity-and-tightening-options.md section 4.1, morphium-core/src/main/java/de/caluga/morphium/driver/JavaTimeBsonDates.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/RawJavaTimeFollowsMapperTest.java

### MOR-146 Value parity matrix: the buffered writer, the bulk context, the element operators and the Single driver

Status **open**, priority 3, type verification, effort M

MOR-121 names what the matrix does not cover. Most incidents of the kind same value, two ways, two forms in the ledger were between typed ways that are not in it: the buffered writer and the bulk context against the synchronous writer (MOR-046, MOR-047), push and addToSet against store() (#335). Add them as ways of writing: the buffered writer (it has a path that is taken on a real MongoDB only, see MOR-046), the bulk context, push, addToSet and pull for the list cases (with a question that asks for the element), and run the matrix on the SingleMongoConnectDriver too.

Acceptance:

- The new ways are columns of the matrix with expectations for every driver they exist on
- A wrong cell is explained by a gap line with a ledger task, as for the existing ways
- Putting the defect of MOR-046 back (the buffered writer does not marshal) moves cells (stated in the evidence)

Source: docs/research/value-parity-handover.md (MOR-146), morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ValueParityMatrixTest.java, morphium-core/src/main/java/de/caluga/morphium/writer/BufferedMorphiumWriterImpl.java

### MOR-147 An Optional field is refused by the driver with Error sending Request instead of by the mapper with the field

Status **done**, priority 3, type defect, effort S

Executed on mongo:8 and on the InMemoryDriver: store() of an entity with Optional<String> opt = Optional.of("x") throws MorphiumDriverException: Error sending Request: caused by RuntimeException: Unhandled Data type: java.util.Optional, and nothing is stored. The message names neither the entity nor the field, and the value passed the mapper untouched. The same value as a query argument is MOR-139.

Evidence: OptionalFieldIsRefusedTest (pooled and inmem): red before (Error sending Request / Unhandled Data type: java.util.Optional, no class or field named), green after; the mapper refuses Optional, OptionalInt, OptionalLong, OptionalDouble with class and field; a null Optional field still stores. Listed as not supported in docs/developer-guide.md.

Acceptance:

- An entity with an Optional field is refused when it is mapped (or when the class is first used) with a message that names the class and the field
- The documentation of the object mapper lists Optional as not supported
- Supporting Optional as a stored form is not part of this task

Source: docs/research/value-parity-handover.md (MOR-147), morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java

Commits: e8ad33279

### MOR-148 driverSettings().setUuidRepresentation(...) has no effect

Status **done**, priority 3, type defect, effort S

Read, not executed: DriverSettings takes the setting (DriverSettings.java:80-85), DriverBase.setUuidRepresentation is empty and getUuidRepresentation returns STANDARD (DriverBase.java:274-279), although BsonEncoder implements STANDARD, JAVA_LEGACY, C_SHARP_LEGACY and PYTHON_LEGACY (BsonEncoder.java:219-245) and BsonDecoder reads subtype 3 and 4. An application that sets a legacy representation to read data of another driver gets subtype 4 written and no hint. Confirm it with a test first.

Evidence: Second option of the acceptance: the setting is deprecated, warns once, and the documentation says that the driver always writes subtype 4. Full run 2026-12-27 on 5b029b17d: InMemoryDriver 534, MongoDB replica set 396, MongoDB single 396, PoppyDB replica set 392, PoppyDB single 392 test classes, 0 failures, 0 flaky; PoppyDB module 1070 tests, 0 failures.

Acceptance:

- A test on a real MongoDB shows which binary subtype is written for a UUID with the setting JAVA_LEGACY
- Either the setting reaches the encoder of the wire drivers (and the InMemoryDriver answers the same queries), or it is deprecated and docs/configuration-reference.md says that the driver always writes subtype 4
- A UUID written with a legacy representation is found by a filter with the same UUID under that setting

Source: docs/research/value-parity-handover.md (MOR-148), docs/research/value-parity-and-tightening-options.md G14, morphium-core/src/main/java/de/caluga/morphium/driver/wire/DriverBase.java, morphium-core/src/main/java/de/caluga/morphium/config/DriverSettings.java, morphium-core/src/main/java/de/caluga/morphium/driver/bson/BsonEncoder.java

Ticket: GitHub #582

Commits: 666bb1eaa

### MOR-149 Plan: one place that computes the stored form of a value for every way

Status **open**, priority 3, type analysis, effort L

The stored form of a value is computed in at least six places: ObjectMapperImpl.serialize (store), marshallUpdateValue and marshallUpdateElement (updates), MongoFieldImpl.checkValue (queries), QueryExecutor.mapValue (derived queries), BsonEncoder (raw maps, with its own tables for java.time, enums, BigDecimal and Timestamp) and JavaTimeBsonDates (MOR-120). Every defect of the kind same value, two ways, two forms inside the typed API (#335, MOR-046, MOR-090, MOR-125, MOR-132) is two of these places disagreeing. Write the plan for one function, the stored form of this value at this position for this field, that all of them call. Plan only: it changes stored forms (the element wrappers), so it is not for 7.x, and it should not start before the matrices (MOR-121, MOR-136, MOR-146) guard it.

Acceptance:

- docs/research/plan-mor-149.md names the function, its callers, the stored forms that would change and the migration each needs
- It says which open tasks (MOR-122 to MOR-127, MOR-134) it would make unnecessary and which it would not
- No code

Source: docs/research/value-parity-handover.md (MOR-149), docs/research/value-parity-and-tightening-options.md option H

### MOR-150 A primitive short field cannot read a document that 6.x wrote

Status **done**, priority 1, type defect, effort S

ShortMapper reads the 6.x blob {_b64data: base64(Java serialization of a Short)}. ObjectMapperImpl looked the mapper of a field up by fld.getType(), which is short.class for a primitive field, and only Short.class is registered, so a primitive short field raised "could not set field sh: Field has type short got type Doc" while a Short field was read. Found while executing the claims of the migration page (MOR-130).

Evidence: PrimitiveShortOldDocumentTest fails without the change (2 errors, one per driver: could not set field primitive: Field has type short got type Doc) and passes with it (10 runs, 1 skipped on the InMemoryDriver: the sort, MOR-151); 186 tests of CharacterFieldTest, ShortFieldTest, ShortCollectionsTest, ObjectMapper*Test, ObjectMappingTests, CustomMapperTest, ValueParityMatrixTest, StoredDocumentKeysTest, BigDecimalMapperTest and RecordMappingTest are green on mongo:8 and on the InMemoryDriver.

Acceptance:

- A document with the blob in a primitive short field and in a Short field is read on the wire driver and on the InMemoryDriver
- A new document with numbers in both fields (-32768, 32767) is read as before
- The tests of the mapper, of char and short fields and the value parity matrix are green

Source: morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/PrimitiveShortOldDocumentTest.java

Commits: 946b366cc

### MOR-151 InMemoryDriver: a sort over a sub-document and a number raises a ClassCastException

Status **done**, priority 2, type defect, effort S

A collection with a number and a sub-document in the same field (a short field that 6.x wrote as {_b64data: ...} next to a number) cannot be sorted on the InMemoryDriver: InMemoryDriver.compareSortValues casts a LinkedHashMap to Integer and the query fails with "internal error". mongod sorts by the order of the BSON types (a sub-document after a number). Found while writing PrimitiveShortOldDocumentTest (MOR-150); the sort test is skipped on the InMemoryDriver until this is fixed.

Evidence: MixedTypeSortParityTest compares the sort order of mixed BSON types on all drivers; green on InMem, MongoDB RS, MongoDB single, PoppyDB RS and PoppyDB single in the full run on a37a65723. The assumption in PrimitiveShortOldDocumentTest.aDocumentOf6xSortsAfterEveryNumber is removed. One difference is pinned in the test and tracked as MOR-152: PoppyDB sorts a timestamp that arrived over the wire as a number.

Acceptance:

- sort("boxed") over a document with a number and a document with a sub-document in that field returns the number first on the InMemoryDriver, as on mongod
- The assumption in PrimitiveShortOldDocumentTest.aDocumentOf6xSortsAfterEveryNumber is removed

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/PrimitiveShortOldDocumentTest.java

Commits: 19e692002, 9dc066488, a37a65723

### MOR-152 BsonDecoder returns a BSON timestamp as a Long, so PoppyDB stores and sorts it as a number

Status **done**, priority 2, type defect, effort M

BsonDecoder (case 0x11 falls through to the int64 case) hands a BSON timestamp back as a Long. A client cannot tell it from an int64, and the PoppyDB server, which decodes the wire with the same decoder, stores a Long: on PoppyDB a timestamp sorts among the numbers and matches a number, on mongod it sorts after the dates and matches no number. MOR-127 added BsonDecoder.decodeDocumentKeepingTimestamps for the InMemoryDriver; the PoppyDB server path does not use it. MixedTypeSortParityTest pins the PoppyDB order with a branch that names this task. Changing what a client reads is a breaking change and needs a decision. Decided on 2026-12-27: a client reads a BSON timestamp as MongoTimestamp.

Evidence: BsonDecoder returns MongoTimestamp for type 0x11 everywhere; typed long fields and the getters of ChangeStreamEvent and HelloResult keep the raw value (migration guide item 34). MongoTimestampParityTest gives the same results on InMemoryDriver, MongoDB 9.0.4 and PoppyDB, the PoppyDB branch in MixedTypeSortParityTest is gone, MongoTimestampReplicationTest covers replication and dump. Full run on 3dccacf82 on 2026-12-28: InMem 543, MongoDB 404 and 404, PoppyDB 400 and 400 classes, extension modules 139, 0 failures, 0 flaky; PoppyDB module 1096 tests, 0 failures, 2 skipped on 06999c73c (one test corrected: ReplicationStatsTest).

Acceptance:

- PoppyDB stores a timestamp that arrives over the wire as a MongoTimestamp and sorts it after the dates
- The PoppyDB branch in MixedTypeSortParityTest is removed
- It is decided and documented what a client reads for a BSON timestamp

Source: morphium-core/src/main/java/de/caluga/morphium/driver/bson/BsonDecoder.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/MixedTypeSortParityTest.java

Ticket: GitHub #576

Commits: d51ce240a

### MOR-153 PoppyDB: malformed wire messages get no answer, and the InvalidBSON answer may never reach the client

Status **done**, priority 3, type defect, effort M

Found in the review of #209 (legacy opcodes). Not reproduced in a test yet. (1) The InvalidBSON answer of the wire decoder is probably never written to the channel. (2) A malformed OP_QUERY or OP_COMPRESSED gets no answer, the client waits for its timeout. (3) OpQuery.getPayload() does not write what parsePayload reads (not round-trippable).

Evidence: WireRobustnessE2ETest (raw socket) and core MessageBoundsTest, red before. Broken OP_MSG is answered and the connection stays; an OP_COMPRESSED that cannot be unpacked is answered with 17 and closed; a malformed OP_QUERY is closed without an answer, as mongod does (acceptance changed accordingly). OpQuery.getPayload writes what parsePayload reads. Point 1 (InvalidBSON answer not written) was already fixed.

Acceptance:

- A test sends a malformed OP_MSG and OP_COMPRESSED to PoppyDB and reads an error answer for each; a malformed OP_QUERY is closed without an answer, as mongod does
- OpQuery is round-trippable or the method is removed

Source: poppydb/src/main/java/de/caluga/poppydb/netty/MongoWireProtocolDecoder.java

Commits: ff9362c84

### MOR-154 PoppyDB and the InMemoryDriver accept an unknown collation locale

Status **done**, priority 3, type defect, effort S

mongod refuses a command with a collation whose locale it does not know. The InMemoryDriver and PoppyDB accept every locale. ExceptionModelTest.aFailedDistinctWithACollationRaisesTheDriverExceptionItself asserts the refusal against MongoDB only for that reason.

Evidence: CollationRefusalParityTest (values and every command, also missing collection), green on mongod 9.0.4 and the InMemoryDriver, red 2 of 2 before; the condition in ExceptionModelTest is removed. Locales are the measured list of mongod. Dump and replication keep stored collations (DumpOldFilterRulesTest). Not the same as mongod: the JDK has no tailoring for most @collation= types (docs/inmemory-driver.md).

Acceptance:

- find, count, distinct, aggregate, update and delete with an unknown collation locale are refused on the InMemoryDriver and on PoppyDB with the code mongod answers
- The condition in ExceptionModelTest is removed

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ExceptionModelTest.java

Ticket: GitHub #584

Commits: 135ab2855

### MOR-155 InMemoryDriver: commands that answer differently from mongod (createIndexes, distinct, $literal, aggregation $match)

Status **done**, priority 2, type defect, effort M

Collected in the reviews of the 7.0 waves, each seen in code or in a run, none fixed. (1) createIndexes with unique over existing duplicates is not refused. (2) distinct drops null. (3) InMemAggregator does not know $literal (could not parse operation literal), and a top-level constant in $addFields/$set that is no map, no Expr and no $-string is silently ignored. (4) The expression parser does not accept every literal form mongod accepts. (5) A Character next to numbers and similar cases are covered by MOR-127 and are not part of this task.

Evidence: InMemCommandParityTest (10 cases, pooled and inmem): 4 of the 5 cases were red on the InMemoryDriver before the fixes (distinct without the stored null, $literal of a text with a dollar and of a document, constants in $addFields and $set, a list with a field reference in $project) and are green now, all 10 green on MongoDB 8. Wide related run (aggregation, expression, parity, InMem, query tests; both drivers, standalone MongoDB 8): 1259 run, 4 failures that are the same on the base commit (change stream, transaction and cluster time tests of the pooled driver need a replica set), 0 caused by the change. Point 1 (createIndexes unique over duplicates) was already refused with 11000 by checkUniqueIndexes on both drivers: pinned by a test, no change. Point 4 is narrowed to what was found: $literal and the list elements; two more expression differences found on the way are MOR-228.

Acceptance:

- One parity test per point, green on the InMemoryDriver and on MongoDB

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemAggregator.java

Ticket: GitHub #584

Commits: 9cc97cfeb

### MOR-156 Regular expressions and array ranges: remaining differences between the InMemoryDriver and mongod

Status **done**, priority 3, type defect, effort M

Left over from MOR-133 and MOR-151. (1) $eq with a Pattern compares by identity on the InMemoryDriver. (2) $regex on a value that is no String matches its toString(). (3) $regex over a dotted path through arrays differs. (4) Expr.compileRegex combines the flags of the pattern and of options, mongod refuses that (51107). (5) MongoFieldImpl.matches(String, String) does not check the options. (6) The flag l of a stored regex is lost in a read-modify-write. (7) The matcher never compares whole arrays in a range.

Evidence: RegexParityTest, green on mongod 9.0.4 and the InMemoryDriver, red 2 of 3 before (ranges over whole arrays were already equal). Point 5 (client builder): no check there, the server answers 51108. Point 6 (flag l): java.util.regex.Pattern cannot hold it, a line in docs/inmemory-driver.md.

Acceptance:

- One parity test per point, green on the InMemoryDriver and on MongoDB, or a line in known-gaps with the reason

Source: morphium-core/src/main/java/de/caluga/morphium/driver/bson/RegexOptions.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/CompiledQuery.java

Ticket: GitHub #584

Commits: 68838b4fa

### MOR-157 Failures that are still swallowed: aggregate with a callback, complexQueryOne, messaging reread, two mappers

Status **done**, priority 2, type defect, effort M

Found while implementing the read error contract (MOR-139) and the exception model (#210). (1) AggregatorImpl.aggregate(callback) swallows the exception of the command. (2) Query.complexQueryOne(Map) raises a NullPointerException without a sort. (3) MultiCollectionMessaging: a failed reread is swallowed since the re-wraps were removed. (4) AtomicBooleanMapper and BsonGeoMapper answer silently for a value they cannot read. (5) On the InMemoryDriver an aggregation $match with a value the encoder refuses answered empty; check after MOR-127.

Evidence: AsyncAggregationFailureTest (pooled and inmem) and SwallowedFailuresTest (inmem): red on the unfixed code: the two callback tests on the pooled driver, and complexQueryOne, AtomicBoolean and geo mapper tests (5 of 9 cases), green with the fixes; related tests (aggregation, mappers, geo, query, exception model) 298 run, 0 failures. Point 3 (MultiCollectionMessaging reread) is correct as it is: the failure is logged at error with its cause and LegacyProcessedByRepair only acts on a null field. Point 5 (InMem aggregation match with a value the encoder refuses) is correct after MOR-127: pooled and inmem both raise MorphiumDriverException (probed, no test needed).

Acceptance:

- Each point raises a MorphiumException with the cause, with a test, or is shown to be correct as it is

Source: morphium-core/src/main/java/de/caluga/morphium/aggregation/AggregatorImpl.java, morphium-core/src/main/java/de/caluga/morphium/query/Query.java

Commits: c7fc9ab93

### MOR-158 Exception model: the remaining bare RuntimeExceptions and IllegalArgumentExceptions

Status **open**, priority 3, type cleanup, effort M

Left over from #210. Bare RuntimeExceptions remain in main code; the JMS classes throw IllegalArgumentException for not implemented; Morphium.java raises the wrong type for Cannot check indices. ExceptionModelTest scans the types that exist, not the throw sites.

Acceptance:

- A scan of the throw sites in morphium-core main code lists no new RuntimeException(...) outside a documented list

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ExceptionModelTest.java

### MOR-159 Settings: equals answers true early, encryptionSettings are not read from properties or JSON, documentation names a method that does not exist

Status **done**, priority 2, type defect, effort M

Found while removing the deprecated MorphiumConfig delegates (#172). (1) Settings.equals has an early return true. (2) encryptionSettings are not read from properties or JSON. (3) The documentation calls connectionSettings().addHost(...), which does not exist. (4) setDefaultReadPreferenceType is marked forRemoval against the deprecation policy. (5) setUuidRepresentation has no getter (see MOR-148).

Evidence: equals compares every setting, the encryption settings are read, exported and copied, 58 wrong method calls in the docs are corrected and guarded by DocsConfigMethodsTest, setDefaultReadPreferenceType is no longer forRemoval, the getter exists as driverSettings().getUuidRepresentation(). Full run 2026-12-27 on 5b029b17d: InMemoryDriver 534, MongoDB replica set 396, MongoDB single 396, PoppyDB replica set 392, PoppyDB single 392 test classes, 0 failures, 0 flaky; PoppyDB module 1070 tests, 0 failures.

Acceptance:

- Each point is fixed with a test, or closed with the reason

Source: morphium-core/src/main/java/de/caluga/morphium/config/Settings.java

Ticket: GitHub #577

Commits: 79b31caec, 2b7245571, 666bb1eaa, f564e2589, 65464f355

### MOR-160 Mappers: a cast to Long fails for an int32

Status **done**, priority 2, type defect, effort M

Found in MOR-132 and MOR-134. (1) The mappers of LocalDate, LocalTime, Timestamp and AtomicLong cast the stored value to Long and fail for an int32 (InstantMapper and LocalDateTimeMapper read a Number since MOR-134). (2) getElementClass/getKeyClass resolve a wildcard type wrongly. (3) An entity field of the type org.bson.types.ObjectId cannot be stored, and f().eq does not convert for it. After the spec review of 2026-12-25 this task covers point (1) only, including AnnotationAndReflectionHelper.convertType, which truncates a long to int for an AtomicLong in a container; point (2) is MOR-209, point (3) is MOR-210. The spec with binding v2 corrections is written and reviewed, the implementation has not started.

Evidence: The mappers and convertType read every number type through NumberRead; a fraction or a value out of range raises an exception. MapperNumberTypesTest 15 of 15 on the InMemoryDriver and on MongoDB. Full run 2026-12-27 on 5b029b17d: InMemoryDriver 534, MongoDB replica set 396, MongoDB single 396, PoppyDB replica set 392, PoppyDB single 392 test classes, 0 failures, 0 flaky; PoppyDB module 1070 tests, 0 failures.

Acceptance:

- The mappers of LocalDate, LocalTime, Timestamp, AtomicLong and AtomicInteger read every number type, with a test; a value with a fraction or out of range raises an exception instead of being truncated

Source: morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java

Ticket: GitHub #578

Commits: 2c6609c1c, 0e79382f3

### MOR-161 InMemoryDriver: a find by _id is a collection scan, and a one-sided range with sort and limit collects the whole index tail

Status **done**, priority 2, type implementation, effort M

Measured in MOR-127 and MOR-151. The InMemoryDriver has no index on _id: every find by id and every upsert of store() scans the collection (about 0.4 ms at 10000 documents). A find with a one-sided range, a sort and a limit collects the whole tail of the index before it cuts. PoppyDB inherits both. Since MOR-181 a plain top-level _id equality uses the _id index (not for a 24-hex String, an operator map or a query with a collation); the rest of this task is open.

Evidence: Measured per call through Morphium on the InMemoryDriver at 2000, 10000 and 40000 documents. Find by id (MorphiumId, _id eq, 24-hex String in the query) and store of an existing entity are flat with only the _id index (find by id 14 us at 10000, 11 us at 40000; store 21 and 19 us), since MOR-181. The one-sided range with sort and limit was not: counter > x, sort counter, limit 10 took 119 us at 2000 and 575 us at 40000 documents, because find collected the whole range into a list (selectIndexCandidates) before the lazy index iterator read it again. Fixed: when the plan is a lookup or range on the index that serves the sort, the candidates are not collected; 107 us at 40000. InMemoryDriverIndexPlanningTest.aOneSidedRangeWithSortAndLimitReadsOnlyAsManyEntriesAsItNeeds was red before (scanned 49911 entries for skip 2, limit 10) and is green (at most 20 entries up, 10 down). InMemoryDriverIndexPlanningTest 28 tests green; related run on the InMemoryDriver (index, InMem, sort, query, explain, limit, slow query, iterator, parity, cursor, aggregation tests) 1185 run, 0 failures, 15 skipped. Not done: _id with an operator map ($in, $eq, a range) still scans when only the _id index exists (549 us for $in of one id at 40000): MOR-229.

Acceptance:

- StoredFormBenchmark: find by id and store do not grow with the size of the collection
- IndexHotPathBenchmark: range with sort and limit reads no more index entries than the limit needs

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/test/java/de/caluga/morphium/driver/inmem/StoredFormBenchmark.java

Commits: 7c7a8a395

### MOR-162 BsonEncoder: check the per-class cache of requireEncodable, the length of a MongoJSScript with scope, enum toString() against name()

Status **done**, priority 2, type verification, effort S

Read in the code during MOR-127, not reproduced. (1) BsonEncoder.requireEncodable caches whether a leaf class is encodable; for BigDecimal the first value seen would decide for every later one (a 40 digit value first would refuse all, a small one first would accept all). (2) A MongoJSScript with a scope is written with a one byte length. (3) An enum in a raw map is written with toString(), the mapper uses name() (see MOR-123).

Evidence: (1) was a defect: the first BigDecimal or script decided for its class, now the value decides. (2) was a defect, fixed before as GitHub #603. (3) was a defect: an enum in a raw map is written by name() now, 12 cells of the value matrix changed from wrong to right on MongoDB and on the InMemoryDriver. Tests: BsonEncoderLeafValuesTest, BsonEncoderCodeWithScopeTest, ValueParityMatrixTest. Full run on 15ab02c38 on 2026-12-29: 578 InMem, 430 and 430 MongoDB, 426 and 426 PoppyDB classes, module and extension stages, 0 failures, 0 flaky.

Acceptance:

- A test per point shows the defect or shows that there is none; defects get their own task or are fixed

Source: morphium-core/src/main/java/de/caluga/morphium/driver/bson/BsonEncoder.java

Commits: 718fa3756, f95f62b5c

### MOR-163 PoppyDB: dropCollection through Morphium did not drop, role documents differ between primary and secondary

Status **done**, priority 3, type defect, effort M

Seen during MOR-127, not analysed. (1) m.dropCollection(Map.class, name, null) against PoppyDB left the collection (duplicate _id in the next round of StoredFormPoppyDbBenchmark, which uses DropMongoCommand instead). (2) createUserInternal writes role sub-documents as Map.of/JSONObject past insert into admin.system.users on the primary, the secondaries hold Doc. (3) createIndex keeps index definitions in a HashMap (key order).

Evidence: Point 1: DropCollectionErrorTest, red before (Map.class was refused and the error swallowed without a callback). Point 2: stored users are deep copies (RefusedWriteCollectionTest); role documents were already copied by buildRoleDocument. Point 3: CompoundIndexKeyOrderTest and IndexReplicationTest, the key order is part of the index.

Acceptance:

- A test reproduces point 1 or shows the mistake in the benchmark
- Points 2 and 3 are fixed or closed with the reason

Source: poppydb/src/main/java/de/caluga/poppydb/PoppyDB.java

Commits: 092490e45, 59dcc0137

### MOR-164 Test runner: it kills every surefire of the user at start, the module suite counts 147 of 155 classes

Status **open**, priority 3, type infrastructure, effort S

run-morphium-tests.sh runs pkill -f surefire at start and kills Maven test runs of other sessions and agents. The PoppyDB module suite reports 147 of 155 classes done in a passed run; the gap is not explained. The Jakarta alias test takes about 10 s on MongoDB.

Acceptance:

- The runner kills only its own processes
- The counter is explained or corrected

Source: ci/run-morphium-tests.sh

### MOR-165 InMemoryDriver stored form: follow-ups of MOR-127

Status **open**, priority 3, type cleanup, effort M

Left open by MOR-127 on purpose. (1) Values inside an Expr of a typed pipeline are not normalised. (2) GenericCommand.cmdData is not reached by the java.time rule on any driver. (3) Results alias stored documents; restore from a dump does not normalise. (4) createBulkContext is not covered by the reflective guard test. (5) The migration page does not say that a raw insert without _id no longer puts the generated _id into the map of the caller.

Acceptance:

- Each point is fixed with a test or closed with the reason

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/EncodedForm.java, docs/howtos/migration-v6-to-v7.md

### MOR-166 PoppyDB error answers: no codeName, and an uncoded engine failure from a compressing client is labelled as a decompression failure

Status **done**, priority 3, type defect, effort S

Seen while fixing the error code parity of PoppyDB (MongoCommandHandler.errorAnswer). (1) A coded answer carries code and errmsg but no codeName; mongod sends all three, and some clients print the codeName. (2) When a command of a client that uses compression fails in the engine without a code, the answer reads "Failed to decompress message: ...", although the message was decompressed and the command failed afterwards. Neither is covered by a test: the OP_COMPRESSED path and the parked-replay path were not run with a coded error either.

Evidence: codeName from netty/ErrorCodeNames for every coded error answer, code 64 is WriteConcernTimeout as measured on mongod 9.0.4. The decompression label was already fixed; WireRobustnessE2ETest sends a failing command compressed, FlowControlParkingTest reads code and codeName of a parked write. An uncoded insert failure is no longer answered as 11000 (FastPathOptionsTest, red before).

Acceptance:

- An error answer of PoppyDB carries the codeName that mongod sends for the code, for the codes Morphium raises
- An engine failure of a command that arrived compressed is answered with the message of the failure, not with a decompression message
- A test sends a failing command compressed and one through the parked path and reads code and message

Source: poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java

Commits: ff9362c84

### MOR-167 Expr.allElementsTrue treats its one array argument as a single boolean operand

Status **done**, priority 3, type defect, effort S

{$allElementsTrue: ["$arr"]} evaluates to false for arr = [2, 4, 9] on the InMemoryDriver and on PoppyDB: the varargs builder treats the array as one boolean operand. mongod takes one array argument and answers true. Seen while writing the parser test for the varargs fallback in Expr.parse; $anyElementTrue is built the same way and has to be checked with it.

Evidence: ExprElementsAndElemAtParityTest (red before: false for an array of true values), MongoDB 9.0.4, InMemoryDriver and PoppyDB, 31 tests with TimestampAndDateParityTest, 0 failures on each; in-memory run of the aggregation, expression, query and change stream classes 1470 tests, 0 failures, 17 skipped.

Acceptance:

- $allElementsTrue and $anyElementTrue over a field that holds an array answer what mongod answers, in a test that runs against MongoDB and the InMemoryDriver

Source: morphium-core/src/main/java/de/caluga/morphium/aggregation/Expr.java

Ticket: GitHub #584

Commits: 408d6a642

### MOR-168 Expr.avg and Expr.sum with one operand answer another type than mongod

Status **done**, priority 3, type defect, effort S

Expr.avg(Expr) on an operand that is not an array returns the value itself: an int stays an int, a string stays a string; mongod answers a double, or null for a value that is not a number. Expr.sum(Expr) answers a double for an array of ints where mongod answers an int. Since the fix of the overload choice in Expr.parse both are reached deterministically; before, it depended on the order in which the JVM listed the methods.

Evidence: ExprNumberTypesParityTest (red before: double for int sums, int returned by $avg), MongoDB 9.0.4, InMemoryDriver and PoppyDB, 31 tests with TimestampAndDateParityTest, 0 failures on each; in-memory run of the aggregation, expression, query and change stream classes 1470 tests, 0 failures, 17 skipped.

Acceptance:

- $avg and $sum with one operand (a number, a string, an array of ints, an array of mixed numbers) answer the value and the BSON type mongod answers, in a test that runs against MongoDB and the InMemoryDriver

Source: morphium-core/src/main/java/de/caluga/morphium/aggregation/Expr.java

Ticket: GitHub #584

Commits: 5c4a2a6fe

### MOR-169 JDQL: an integer literal beyond the range of a long is refused, also for a BigInteger field

Status **done**, priority 3, type defect, effort S

JdqlLiterals.number() parses an integer literal with Long.parseLong, so WHERE bi = 12345678901234567890 is refused with a NumberFormatException although the field is a BigInteger and Query.f() finds the value. Pinned by JakartaValueParityMatrixTest (case bi, jdql.literal.EQ) on both drivers.

Evidence: ['JdqlLiteralTypeTest on InMemoryDriver and MongoDB; the known-gaps line is removed and JakartaValueParityMatrixTest is green']

Acceptance:

- An integer literal beyond the range of a long finds the document for a BigInteger field, and is refused with a message that names the literal for a field that cannot hold it
- The line of this task in morphium-jakarta-data/src/test/resources/value-parity/known-gaps.tsv is removed

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java, morphium-jakarta-data/src/test/java/de/caluga/morphium/data/JakartaValueParityMatrixTest.java

Commits: ea6c95439

### MOR-170 JDQL: a fraction literal without a suffix is not brought to the type of a Float field

Status **done**, priority 3, type defect, effort S

A fraction literal without a suffix becomes a Double; JdqlMethodBridge.resolveValue coerces a literal only for enum and char fields. WHERE fl = 0.1 on a Float field finds nothing, WHERE fl = 0.1f finds the document, and so does Query.f(). Pinned by JakartaValueParityMatrixTest (case fl, jdql.literal.EQ) on both drivers.

Evidence: ['JdqlLiteralTypeTest on InMemoryDriver and MongoDB; the known-gaps line is removed and JakartaValueParityMatrixTest is green']

Acceptance:

- WHERE fl = 0.1 finds the document whose Float field holds 0.1f, on MongoDB and on the InMemoryDriver
- The line of this task in known-gaps.tsv of the Jakarta matrix is removed

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java

Commits: ea6c95439

### MOR-171 JDQL: an enum constant as a literal for a List<Enum> field is refused (bare) or finds nothing (qualified)

Status **done**, priority 3, type defect, effort S

JdqlMethodBridge.resolveValue and bareEnumConstant test fieldType.isEnum(); for a List<Enum> field the type is the list. The bare constant is refused with an IllegalArgumentException, the qualified constant finds nothing, only the quoted name finds the document. Why the qualified name finds nothing is not traced yet. Pinned by JakartaValueParityMatrixTest (case ens[elem]) on both drivers.

Evidence: ['JdqlLiteralTypeTest on InMemoryDriver and MongoDB; the two known-gaps lines are removed and JakartaValueParityMatrixTest is green']

Acceptance:

- A bare and a qualified enum constant find the document for a List<Enum> field, as the quoted name does
- The two lines of this task in known-gaps.tsv of the Jakarta matrix are removed

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java

Commits: ea6c95439

### MOR-172 Jakarta Data: a derived method that names a path into an embedded object or a map returns nothing, without an error

Status **done**, priority 3, type defect, effort M

Seen in a throwaway probe while building the Jakarta matrix (MOR-136), not pinned by a test: findByCellAndEmb_Name, findByCellAndEmbName and findByCellAndPayload_U return 0 rows and raise nothing, where the JDQL path emb.name finds the document. A method name that cannot be resolved to a field should be refused, and the underscore form of the Jakarta Data specification should resolve.

Evidence: ['Red: three Spring derived deletes with a typo deleted all 3 documents (DerivedPropertyCheckTest); green since the refusal', 'DerivedPathTest on InMemoryDriver and MongoDB: underscore and camel case paths find the document, unknown names are refused with the property']

Acceptance:

- A derived method with the underscore path of an @Embedded field finds the document, in a test on both drivers
- A derived method whose property cannot be resolved is refused with a message that names the property

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/QueryMethodBridge.java

Ticket: GitHub #695

Commits: 4ebd45d9b, 63226f3bf, 570f4296d, 369acad86

### MOR-173 A Short in a List or in a Map<String, Object> is stored as {value: 7}, and the form 6.x wrote is refused on read

Status **done**, priority 2, type defect, effort M

Found by the version differential (MOR-135) against v6.3.17 on mongod. MOR-084 made a Short field an int32, but not an element: store() of a List<Short> writes [{value: 7}] and of a Short in a Map<String, Object> writes {sh: {value: 7}}; 6.3.17 wrote the _b64data blob of Java serialization for both. (1) The candidate refuses a document 6.3.17 wrote with an IllegalArgumentException for both shapes; 6.3.17 read them. (2) The candidate reads its own List<Short> back, but its own Short in a Map<String, Object> comes back as Map{value=7}. The migration guide (item 8) speaks of fields only. Rows data-read-typed, data-stored and data-own-typed of store.shorts[elem] and store.payload.sh in scripts/compat/accepted-differences.tsv are UNREVIEWED because of this.

Evidence: Agent: ShortCollectionsTest red on the base (15 failures and 2 errors of 27), after the fix and the review follow-up 78 tests green on the InMemoryDriver and on MongoDB (ShortCollectionsTest 30, UntrustedDocumentTest, value matrix with shorts[elem] and payload.sh); version-differential.sh v6.3.17 exits 0 with the Short differences decided in accepted-differences.tsv. Own rerun of the wide mapper set against mongod 9.0.4: 377 tests, 0 failures, 4 skipped. Full run on db349ce3a: all five phases passed, extensions 139/139. Not fixed here and tracked: buffered store of an existing entity (MOR-177), @Encrypted Short (MOR-178), array limits with Java serialization on (MOR-180).

Acceptance:

- A Short (and a Byte, if it behaves the same: check) as a list element and as a map value is stored as an int32 and read back as what was stored
- A document of 6.x with the _b64data blob in a list or a map is read, or the migration guide says how to convert it and the read refusal names the field
- The UNREVIEWED rows of store.shorts[elem] and store.payload.sh in accepted-differences.tsv have a reason or are gone

Source: morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java, morphium-core/src/test/java/de/caluga/test/compat/VersionDifferentialDataTest.java, scripts/compat/accepted-differences.tsv

Commits: 9dbe85911, e6eae18c9, dae696a92

### MOR-174 JDQL: the boolean literal true is refused in IN, BETWEEN and LIKE

Status **done**, priority 3, type defect, effort S

Found by the version differential (MOR-135). WHERE active IN (true) is refused on develop with "the operand true is neither a parameter nor a literal", although the migration guide names true as a literal and active = true works. Against the parent of cd9773918 (MOR-119) the same text is accepted, so MOR-119 is the likely cause; not investigated further. BETWEEN true AND true and LIKE true are refused the same way; 6.3.17 accepted them (12 UNREVIEWED rows in scripts/compat/accepted-differences.tsv). For LIKE a refusal may be the right answer, with another message.

Evidence: JdqlBooleanLiteralTest (5 tests) is red on the unfixed code (3 failures, 2 errors: x >= true matched the null rows, IN (true) and BETWEEN false AND true refused as a bare name) and green with the fix; 175 tests of the jakarta data module green on the InMemoryDriver. scripts/compat/version-differential.sh v6.3.17 --mongo: 331 differences, 331 with a reason, 0 UNREVIEWED, 0 NOT ACCEPTED, exit 0 (before: 18 rows that differed after the fix, all decided in accepted-differences.tsv). mongod answers for a boolean operand executed on mongo:8: a string or date field answers nothing for >, >=, <, <= and = true. LIKE true was left as 6.3.17 had it: the text true is the pattern, as for the parameter.

Acceptance:

- active IN (true), NOT IN (true) and BETWEEN false AND true answer what the same query with parameters answers
- LIKE with a boolean literal is either answered or refused with a message that says why; the rows in accepted-differences.tsv have a reason

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java, scripts/compat/accepted-differences.tsv

Commits: 057570952

### MOR-175 Decide the remaining UNREVIEWED rows of the version differential: created >= 2, and the pushed Instant that eq does not find

Status **done**, priority 2, type clarification, effort S

Two differences against v6.3.17 in scripts/compat/accepted-differences.tsv have no proven reason. (1) JDQL WHERE created >= 2 (a date field against a number) returned every row on the InMemoryDriver of 6.3.17 and returns none now; this is probably MOR-127 (mongod compares within a type) and then right, but nobody has proven it. (2) findOneAndUpdate with $push of an Instant onto an empty list: 6.3.17 stored the element without class_name, the candidate stores it with class_name, and eq with the Instant finds the element in the old form but not in the form the candidate writes itself. The second one looks like a regression in what a query finds and belongs next to MOR-125.

Evidence: scripts/compat/version-differential.sh v6.3.17 --mongo localhost:27099 on develop: UNREVIEWED rows 16 before and 0 after. (1) WHERE created >= 2: mongod answers nothing for a number against a date field (mongosh on mongo:8: {created: {$gte: 2}} on dates answers [], on mixed types only the number) and the InMemoryDriver of 6.3.17 answered every row: intended (MOR-127). (2) $push of an Instant: executed on mongo:8 (pooled) and the InMemoryDriver, flag off and on: store(), Query.push, findOneAndUpdate(Map) and the update builder write the same element (with class_name, or {value: date} with the flag on) and f(list).eq(instant) finds none of them, so 6.3.17 found only the flat form its own push wrote: the element form is the one of store() (CHANGELOG, reconciles #335), the query side is MOR-125; a sentence on the migration page, item 5. (3) the 12 BETWEEN true and LIKE true rows belong to MOR-174. New: the rerun found three NOT ACCEPTED rows (WHERE name/status/created >= true answer j5 now): the literal true compares with null, MOR-227, executed against the code and mongod.

Acceptance:

- Each of the rows has a reason with a commit or a ledger task in accepted-differences.tsv, or a defect task of its own
- scripts/compat/version-differential.sh v6.3.17 --mongo reports no UNREVIEWED row that is not named in an open ledger task

Source: scripts/compat/accepted-differences.tsv, scripts/compat/version-differential.sh

Commits: ecddfd1cc

### MOR-176 IdCacheTest is flaky: the buffered writer clears the cache after the test has cached its query

Status **done**, priority 2, type defect, effort S

Flaky in the full run on 2e76f842b, phase MongoDB single, pass 1: IdCacheTest.idTest:74 "Object differ?" (findById returned another instance than the cached query result); green in the retry and in the four other phases. Root cause from the code and the pass-1 log, not reproduced on purpose yet: CachedObject is @WriteBuffer and @Cache. BufferedMorphiumWriterImpl executes the bulk and clears the cache of the type afterwards (the loop over localQueue behind context.execute()). The test waits until countAll() is 99, which is true as soon as the last bulk is executed, and queries at once; the pass-1 log shows the buffer being flushed entry by entry while the test polls (count 92 to 98 in 13 ms steps). The clear of the last flush then arrives after q.asList() has filled the cache, and findById 1.1 s later reads a new instance. For the product the order is the harmless one (a reader loses a cache entry, it never keeps a stale one); the test has no signal for "the writer is done including its cache clear". The merge that showed it (wave 4) changed test code and scripts only. Pass-1 report: /tmp/claude-pass1-w4/mongodb_single on gandalf.

Evidence: Agent: reproduced 5 of 5 red with a 900 ms delay in the flush (IdCacheTest.idTest Object differ), 20 of 20 green with the fix, with and without the delay; BufferedWriterInFlightCountTest (5 tests) green; 399 tests green on the InMemoryDriver and on MongoDB. Full run on db349ce3a: InMem 487/487, MongoDB RS 363/363, MongoDB single 363/363, PoppyDB RS 359/359, PoppyDB single 359/359, extensions 139/139; IdCacheTest not retried in any phase. Two other classes were flaky in that run and are tracked as MOR-181 and MOR-182.

Acceptance:

- The race is reproduced on purpose (a delay before the cache clear in the buffered writer, or a test hook) and the test fails with the same message
- The test waits for a signal that the buffered writer has finished including the cache clear, not for a sleep; if the writer has no such signal, it gets one
- IdCacheTest is green 20 times in a row against a standalone MongoDB with the reproduction switched on

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/base/IdCacheTest.java, morphium-core/src/main/java/de/caluga/morphium/writer/BufferedMorphiumWriterImpl.java

Commits: bf97c8e93

### MOR-177 Buffered store() of an existing entity maps the fields by hand instead of through the object mapper

Status **done**, priority 2, type defect, effort M

BufferedMorphiumWriterImpl.store(T, String, AsyncOperationCallback) builds the $set of an entity that is not new field by field (the loop over getFields and handleList), not with the object mapper. Seen while implementing and reviewing MOR-173: (1) a Map field ends in mapper.serialize(map) and raises IllegalArgumentException "Object is no entity: LinkedHashMap" on mongod; the write is retained as unresolved and never arrives (the same test passed on the InMemoryDriver, which bypasses the buffered writer). (2) handleList writes a MorphiumId element as {"morphium id": text} and every other element through serialize(), so a Short element is {value: n} here although MOR-173 made it a number everywhere else, and enum, java.time and custom-mapped elements follow none of the mapper rules. (3) A field of a type outside java.lang (a custom-mapped scalar, an embedded object) goes through serialize() as well. ShortCollectionsTest.theBufferedWriterWritesAnInt32 covers only the insert of a new entity.

Evidence: Full run on c1d312eac: InMem 489/489, MongoDB RS 365/365, MongoDB single 365/365, PoppyDB RS 361/361, PoppyDB single 361/361, extensions 139/139, 0 flaky, 0 broken. BufferedStoreExistingEntityTest 12/12 on the InMemoryDriver and on mongod; before the fix 10 of 13 red on mongod and 8 of 13 on the InMemoryDriver.

Acceptance:

- The buffered store of an existing entity writes for every field what the direct writer writes for the same entity: compared document by document for an entity with scalar, Map, List, Set, array, enum, java.time, MorphiumId, Short and embedded fields, on a real MongoDB
- The hand-written field loop and handleList are gone or delegate to the object mapper
- A test stores an existing @WriteBuffer entity with a Map field and with a List<Short> field against MongoDB and reads both back

Source: morphium-core/src/main/java/de/caluga/morphium/writer/BufferedMorphiumWriterImpl.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ShortCollectionsTest.java

Commits: 4cd1c42a0, cb660bde8

### MOR-178 @Encrypted: a Short field cannot be read back, a List<Short> comes back as raw JSON values

Status **done**, priority 3, type defect, effort S

Seen while implementing MOR-173, present before it. An @Encrypted Short field is written as the JSON of the mapper wrapper and cannot be read ("custom mapper could not unmarshall value"). An @Encrypted List<Short> is read back as the raw JSON values (Strings of the wrapper before MOR-173, Longs after it), not as Shorts. Probably every custom-mapped type behaves like this in an encrypted field; check before fixing one type.

Evidence: EncryptedCustomMappedTypesTest (pooled and inmem): an @Encrypted field of Short, short, List<Short>, Set<Short>, Short[], Map<String,Short>, BigDecimal, List<BigDecimal>, Map<String,BigDecimal>, Instant, List<Instant>, List<LocalDate>, AtomicBoolean, List<Long> and List<Float> is read back as written. On the unfixed code every case but the primitive short was already green (checked with the short field removed from the test); the primitive short failed with Could not instantiate short, because deserialize(Class, Map) looked up the mapper of short and not of Short. Fixed with the lookup of MOR-150. The report of the task (Short unreadable, List<Short> raw) was fixed by MOR-173 and GH-593 before. Related tests (encryption, custom mappers, short) 195 run, 0 failures, 2 skipped.

Acceptance:

- An @Encrypted field of Short, List<Short> and of one other custom-mapped type (BigDecimal or Instant) is read back equal to what was stored, on both drivers
- Documents written before the fix are still read, or the migration guide says what to do

Source: morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java

Commits: 77a9b737d

### MOR-179 InMemoryDriver: $pull with an operator condition removes nothing from a list of wrapped elements

Status **done**, priority 2, type defect, effort S

For a list whose elements are stored as the wrapper {value: scalar} (every scalar custom-mapped type in a container, MOR-125), the object mapper sends a $pull with an operator condition as {value: {$gte: n}}. mongod removes the matching elements, the InMemoryDriver removes nothing. Seen twice while implementing MOR-173 (on the base for Short, and with a replaced scalar Short mapper); the test there was changed to a pull by element, so nothing pins it yet.

Evidence: Full run on c1d312eac: InMem 489/489, MongoDB RS 365/365, MongoDB single 365/365, PoppyDB RS 361/361, PoppyDB single 361/361, extensions 139/139, 0 flaky, 0 broken. PullConditionParityTest 15/15 on the InMemoryDriver and on mongod; before the fix 7 of 15 red on the InMemoryDriver.

Acceptance:

- $pull with {value: {$gte: n}} and with a condition over two keys of a sub-document removes the same elements on the InMemoryDriver as on mongod, in a test that runs on both

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/ShortCollectionsTest.java

Commits: db512629c

### MOR-180 JavaSerialization.read sets no array or size limits: a blob can declare a huge primitive array

Status **done**, priority 3, type defect, effort S

Found by the review of MOR-173. With objectSerializationEnabled switched on, a _b64data blob is read by JavaSerialization.read, whose filter strips the array dimensions and lets every primitive array through, without maxarray, maxdepth or maxbytes. A small blob that declares int[Integer.MAX_VALUE - 8] is allocated before anything refuses it. MOR-173 closed the same hole for the path that is open while serialization is off (ShortMapper filter with limits; UntrustedDocumentTest.aBlobThatDeclaresAHugeArrayIsRefusedWithoutAllocatingIt). Whoever switches Java serialization on trusts the documents more, but an allocation of 8 GB from a 60 byte blob is still not what the allow list promises.

Evidence: UntrustedDocumentTest (13 runs, 3 new: aBlobThatDeclaresAHugeArrayIsRefusedWithSerializationSwitchedOn, theLongestArrayIsConfigurable, objectsNestedTooDeepAndTooLongAStreamAreRefused). With the array check switched off the huge-array test dies with java.lang.OutOfMemoryError: Java heap space; with it, int[], long[], byte[], Short[] and Object[] of Integer.MAX_VALUE - 8 elements are refused before the allocation with an IllegalArgumentException that names setJavaSerializationMaxArrayLength. Defaults: array 10 000 000 (setting objectMappingSettings().setJavaSerializationMaxArrayLength), depth 200 and stream 16 MiB (fixed); documented in docs/configuration-reference.md, item 10 of the migration page and the CHANGELOG. MorphiumConfigPropertyKeysTest takes the new key (98). 205 tests of the mapper, config, SerializedBlobs and short/blob classes are green on the InMemoryDriver. Not covered: a blob of the SerializedBlobs migration that is run against a real MongoDB. Follow-up (4dd2ea6d6): the limit counts all arrays of a blob together (190 nested Object[10 000 000] in 2580 characters were an OutOfMemoryError), default 16 777 216; the depth is a setting (setJavaSerializationMaxDepth, default 200); write reads the blob back with the same limits. UntrustedDocumentTest 21 runs, 0 failures.

Acceptance:

- JavaSerialization.read refuses an array whose declared length exceeds a configurable limit before it is allocated, and limits depth and stream size; the defaults are documented
- UntrustedDocumentTest has the huge-array case with serialization switched on

Source: morphium-core/src/main/java/de/caluga/morphium/objectmapping/JavaSerialization.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/inmem/UntrustedDocumentTest.java

Commits: b19448e26, 4dd2ea6d6

### MOR-181 PoppyDB RS: a secondary that loses the resume window replays the bulk load so slowly that writes with w:all time out

Status **done**, priority 2, type defect, effort M

Flaky in the full run on db349ce3a, phase PoppyDB RS, pass 1: IteratorTest had 4 errors (iteratorByIdTest, iteratorRepeatTest, iteratorBoundaryTest, expectedBehaviorTest), each a WriteConcernNotSatisfiedException "waiting for replication timed out (code 64)" after the 10 s of @WriteSafety on UncachedObject; green in the retry. Root cause from the node logs (~/poppydb/logs, 2026-12-24 08:49:16 to 08:50:18): concurrentAccessTest of the same class loads 25000 documents into test_uc. Both secondaries log "replication cannot keep up" and "Primary signalled resume window lost at sequence 155729 - falling back to full re-sync (#2)" (the second resync within 6 s). After the full sync the change stream replays inserts that the sync already copied: every batch of 100 hits "Duplicate _id" (99 batches on rs2) and falls back to the per-document replay, which takes about 300 ms per batch; the node logs a slow query "stage=COLLSCAN, docsExamined=25000, filterShape={_id: ?}" there, so the lookup by _id on the secondary is a collection scan. The primary reports the secondaries 3000 to 7000 sequences behind for 52 s ("Write concern timeout: seq=195231, w=3 ... 127.0.0.1:17018 seq=188415"), and every write with w:3 of the following tests times out. Not a regression of the commits under test (they do not touch poppydb or the InMemoryDriver); the same pattern is in the logs of 2026-12-21 (62 duplicate batches on test_uc, 10 write concern timeouts). Three separate questions: why the flow control of the primary does not keep the secondaries inside the resume window under this load; why the replay after a full sync starts before the position the sync covered; why the per-document replay scans the collection for an _id. Seen again in the full run on d4a0a1b92 (2026-12-24, phase PoppyDB RS, pass 1): the same class, 5 errors (iteratorByIdTest, iteratorRepeatTest, iteratorBoundaryTest, expectedBehaviorTest, iterableTest), each code 64 after 10 s; green in the retry.

Evidence: Full run on b380864ec: InMem 494, MongoDB RS 369, MongoDB single 369, PoppyDB RS 365, PoppyDB single 365, extensions 139/139, 0 flaky, 0 broken. Node logs of the 3 node PoppyDB replica set during that run: 0 replication cursor kills (exceeded max buffer size), the only 2 resume window lost lines belong to the deliberate failover test, 13 duplicate batches (12 on the lease collection, 1 failover). Acceptance: IteratorTest 5 times against the PoppyDB replica set, 15 tests each, 0 failures, 0 WriteConcernNotSatisfied, 0 resync or duplicate lines in the node logs. Scope: InMemoryDriver uses the _id index for plain top level id lookups, replication cursors get their own queue capacity (default 100000). Limits: ReplicationBulkInsertResyncE2ETest is red on the old code only with 1 worker thread; why node replay was slow is not explained (100 upserts on 25000 docs take 5 to 6 ms locally) and moved to MOR-194; flow control by count is MOR-195.

Acceptance:

- The cause of the collection scan for an _id lookup in the per-document replay is found and the lookup uses the _id index; measured on a collection of 25000 documents
- A test or a script loads 25000 documents the way IteratorTest.concurrentAccessTest does against a three node PoppyDB replica set and shows whether a secondary loses the resume window; if it does, the flow control or the window is corrected so that it does not
- After a full sync the replay starts behind the position the sync covered, or the duplicates are skipped without the per-document path; no "Duplicate _id" batch in the node log for the load above
- IteratorTest is green 5 times in a row against the PoppyDB replica set with the other slots of the run under load

Source: poppydb/src/main/java/de/caluga/poppydb/ReplicationManager.java, poppydb/src/main/java/de/caluga/poppydb/ReplicationCoordinator.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/IteratorTest.java

Commits: 1b814489f, 27502e79c, 4c0e4c46e

### MOR-182 AggregationCountTest is flaky on the MongoDB replica set: the aggregation sees 489 of 1000 documents right after the insert returned

Status **done**, priority 2, type defect, effort M

Flaky in the full run on db349ce3a, phase MongoDB RS (primary, secondary, arbiter on 127.0.0.1:27017 to 27019), pass 1: AggregationCountTest.testCount:34 "expected: <989> but was: <489>"; green in the retry and not reproduced in 15 repeats against the idle replica set. From the pass-1 log: createUncachedObjects reports "created 1000 objects, total now 1000" at 08:31:53.945 and the aggregation answers 30 ms later with 489 documents. UncachedObject is @DefaultReadPreference(NEAREST) and @WriteSafety(WAIT_FOR_ALL_SLAVES, timeout 10000); the count of the helper and the aggregation both take a read connection by that preference, so they can land on different members. The aggregation therefore read a secondary that did not show an acknowledged write yet. NOT established which of these it was: (a) the write concern was w:1 for that instance because Morphium.getWriteConcernForClass derives w from PooledDriver.getNumReachableHosts and a heartbeat under load had marked the secondary unreachable (on the idle set a probe shows reachable=2 and rsSize=2 from the first millisecond after connect, so this is not a plain startup gap); (b) the write was acknowledged with w:2, but the aggregation sends the read concern of the class and the snapshot of the secondary for that read concern had not advanced yet. Not a regression of the commits under test (mapper and buffered writer only). The helper waits with a count that may be served by the primary, so it proves nothing about the member the test then reads.

Evidence: The test is at fault, not the product: a read on the secondary directly after an acknowledged insert was behind in 20 of 113 tries on MongoDB, a read on the primary in 0 of 87. The test counts on the primary now, 0 of 100 repeats failed. Full run on 15ab02c38 on 2026-12-29: 578 InMem, 430 and 430 MongoDB, 426 and 426 PoppyDB classes, module and extension stages, 0 failures, 0 flaky.

Acceptance:

- The failure is reproduced on purpose (load on the replica set, or a delayed secondary) and the log shows the write concern that was sent and the member that served the count and the aggregation
- It is decided and written down whether the product is at fault (w derived from a momentary reachable count, read concern on a secondary) or the test helper (waits on another member than the test reads)
- AggregationCountTest is green 20 times in a row against the replica set under the load that reproduced the failure

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/base/AggregationCountTest.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/MultiDriverTestBase.java, morphium-core/src/main/java/de/caluga/morphium/Morphium.java, morphium-core/src/main/java/de/caluga/morphium/driver/wire/PooledDriver.java

Commits: fca209c15

### MOR-183 InMemoryDriver: $pull with a top-level $elemMatch removes document elements, mongod does not

Status **done**, priority 3, type defect, effort S

Measured while implementing MOR-179 on mongod 9.0.4: {$pull: {arr: {$elemMatch: {score: 8, item: "B"}}}} applies $elemMatch to the elements of arr, so it matches elements that are arrays themselves; a document element {score: 8, item: "B"} is NOT removed. The InMemoryDriver (path of GitHub #249 in the $pull case of the update code) removes the matching document element, and UpdateOperatorTest depends on that. MOR-179 left the path unchanged on purpose; PullConditionParityTest.row10 only pins criteria that match nothing, where both agree. PoppyDB runs the same code.

Evidence: PullOperatorParityTest, green on mongod 9.0.4 and the InMemoryDriver, red before. GitHub #249 asked that $pull with $elemMatch removes matching document elements; mongod does not ($elemMatch looks into elements that are arrays), the test in UpdateOperatorTest pinned the wrong expectation and is adapted.

Acceptance:

- A parity test pins what mongod does for a top-level $elemMatch in $pull on document elements and on nested array elements, and runs green on mongod, the InMemoryDriver and PoppyDB
- It is checked what GitHub #249 asked for and whether the test in UpdateOperatorTest pins a behaviour mongod does not have; the decision is written down

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/PullConditionParityTest.java

Ticket: GitHub #584

Commits: 0f1f29bc4

### MOR-184 Buffered writer: @Version is written as a plain field and store(T) sets no auto values

Status **done**, priority 2, type defect, effort M

Left out of MOR-177 on purpose. BufferedMorphiumWriterImpl stores an entity with @Version without the check and the increment of the direct writer: the version is written as a plain field and no VersionMismatchException can occur. The buffered store(T) does not call setAutoValues (@LastChange, @CreationTime and the like), while the buffered store(List) does. The cache clear in store(T) is commented out; the flush clears the cache afterwards, and it was not verified whether a gap remains.

Evidence: Agent: red before the fix 13 (InMemoryDriver) and 15 (MongoDB) of 18 rows, among them E11000 duplicate key on the second store through the public API and a stale cache entry; after the fix and the review follow-up BufferedVersionAndAutoValuesTest 21 tests green on both, regression set 293 tests green per driver. Own run on the merged tree: 213 tests, 0 failures, 0 errors on the InMemoryDriver and on MongoDB. Full run on d4a0a1b92: InMem 491/491, MongoDB RS 367/367, MongoDB single 367/367, PoppyDB RS 363/363, PoppyDB single 363/363, extensions 139/139. Two classes were retried in that run, neither on a path of this change: IteratorTest on PoppyDB RS (MOR-181) and AutoSequenceAnnotationTest on the InMemoryDriver (MOR-191).

Acceptance:

- A test stores an entity with @Version and @WriteBuffer twice and shows what happens to the version today; then either the buffered writer handles @Version like the direct writer or the combination is refused with a message that says so, and the migration guide names it
- The buffered store(T) and store(List) set the auto values the same way the direct writer does, compared field by field for @CreationTime, @LastChange and @LastAccess on a real MongoDB
- It is shown by a test whether a cached read between the queued store and the flush can return the old entity; the result is written down

Source: morphium-core/src/main/java/de/caluga/morphium/writer/BufferedMorphiumWriterImpl.java

Commits: afa637bd8, 70de9eac3, 1858b6244

### MOR-185 Buffered writer: isNew is decided on the default collection, and store(List) collapses equal entities

Status **done**, priority 2, type defect, effort S

Seen while implementing and reviewing MOR-177. (1) The buffered store(T, collection, callback) decides isNew for an id that is not a MorphiumId with a count on the default collection of the class, not on the collection argument: a store into another collection is always taken as new, and a second store of the same entity there is an insert with a duplicate key. (2) store(List) only checks id == null, so the listeners get another isNew for the same entity depending on the method. (3) store(List) keeps its entities in a HashMap<Object, Boolean>: two entities that are equal collapse into one write and the order of the list is lost.

Evidence: Full run on 6513c03a6: InMem 490/490, MongoDB RS 366/366, MongoDB single 366/366, PoppyDB RS 362/362, PoppyDB single 362/362, extensions 139/139, 0 flaky, 0 broken. BufferedIsNewAndListIdentityTest 8/8 on the InMemoryDriver and on mongod; before the fix 6 of 8 red on both.

Acceptance:

- A test stores an entity with a String id twice into a collection that is not the default one through the buffered writer and the second store updates; red before the change
- store(T) and store(List) of the buffered writer report the same isNew to the listeners for the same entity, and it matches the direct writer
- A list with two entities that are equal but not the same instance is stored as two writes in list order

Source: morphium-core/src/main/java/de/caluga/morphium/writer/BufferedMorphiumWriterImpl.java

Commits: 7d047e69b

### MOR-186 Reading a document with a wrong stored form fails without naming the field

Status **done**, priority 3, type implementation, effort M

Seen while implementing MOR-177: the documents the old buffered store left behind are read harshly. An empty document {} in a scalar field makes the whole entity unreadable, a plaintext String in an @Encrypted field fails with a bare "Illegal base64 character" without the name of the field or the class, a single @Reference stored as a document is read as null without an error and a reference list in that form raises a NullPointerException. Whether a tolerant read or a migration helper in the manner of SerializedBlobs is wanted is a decision; that the message names class and field is not.

Evidence: ReadFailureMessageTest (red before: 80 problem lines) green on the InMemoryDriver: class, field and stored type in the message, no value in messages or causes. Decided: the forms of the old buffered store are only documented (migration guide item 33), no tolerant read. Unchanged and not errors: a String in a List<Calendar> or List<Embedded> is read, an id that cannot be converted makes deserialize return null, a single @Reference stored as a document is read as null.

Acceptance:

- Every failure of ObjectMapperImpl.deserialize caused by the stored form of one field names the entity class, the field and the stored type in its message; pinned by a test for the forms named above
- It is decided and written down whether the forms of the old buffered store are read tolerantly, repaired by a helper, or only documented (migration guide item 33)

Source: morphium-core/src/main/java/de/caluga/morphium/objectmapping/ObjectMapperImpl.java, docs/howtos/migration-v6-to-v7.md

Commits: 75b55544c

### MOR-187 CI: StoredFormEntryPointsTest watch test fails on the standalone MongoDB of the value step

Status **done**, priority 1, type defect, effort S

StoredFormEntryPointsTest.theWatchPipelineIsComparedInTheEncodedForm opens a change stream, which mongod answers with error 40573 on a standalone server. The value step of build.yml (MOR-131) runs against a standalone mongo:8, so the Build workflow of develop was red from the run of wave 3 on (24 December 2026, three runs with the same test). The test skips for a wire driver that is not a replica set now; the InMemoryDriver and PoppyDB serve a change stream without one and keep running it.

Evidence: StoredFormEntryPointsTest on a standalone mongo:8 (pooled) and the InMemoryDriver: 26 runs, 1 skipped, 0 failures; on a single-node replica set (mongo:8, --replSet) and the InMemoryDriver: 26 runs, 0 skipped, 0 failures. Failed in the CI runs 51506187209, 51525537574 and 51553652080 with error 40573.

Acceptance:

- The test is skipped on a standalone MongoDB and runs on a replica set and on the InMemoryDriver
- The Build workflow of develop is green again

Source: morphium-core/src/test/java/de/caluga/test/mongo/suite/base/StoredFormEntryPointsTest.java, .github/workflows/build.yml

Commits: 6052bec40

### MOR-188 Direct writer: store(List) calls the post store listeners with isNew true for every entity and twice for updated ones

Status **done**, priority 2, type defect, effort M

Read from the code during the review of MOR-185, not yet shown by a test. MorphiumWriterImpl.store(List) fires firePostStore(entity, false) for an entity it updated on the versioned path, then firePostStore(record, true) for the entities of each collection after the insert bulk, and at the end firePostStore(record, true) again for the whole list. A listener would then see isNew true for an update and more than one post store call per entity, while firePreStore got the real isNew. The first step is a test that records the listener calls of store(List) on the direct writer for new, existing and versioned entities; the buffered writer (MOR-185) and the single store are the reference.

Evidence: Agent: red before the fix 10 rows of DirectStoreListListenerTest on the InMemoryDriver and on MongoDB (Map argument, isNew true for an update, two post store calls, success followed by error); after the fix and the review follow-up (post store calls per accepted update chunk) 16 tests green on both. Own run on the merged tree: 309 tests, 0 failures, 0 errors on the InMemoryDriver and on MongoDB. Full run on bc4821e99: InMem 493/493, MongoDB RS 369/369, MongoDB single 369/369, PoppyDB RS 365/365, PoppyDB single 365/365, extensions 139/139, no class retried.

Acceptance:

- A test records the pre and post store calls of the direct store(List) for new, existing and versioned entities and shows what happens today
- Every entity of the list gets one post store call, with the isNew the pre store call had
- An entity whose write failed gets no post store call

Source: morphium-core/src/main/java/de/caluga/morphium/writer/MorphiumWriterImpl.java, morphium-core/src/test/java/de/caluga/test/mongo/suite/base/BufferedIsNewAndListIdentityTest.java

Commits: bb0faf46f, 475c58652

### MOR-189 Buffered writer: set and updateUsingFields do not set @LastChange, the direct writer does

Status **done**, priority 3, type defect, effort S

Read from the code during MOR-184, not yet shown by a test. MorphiumWriterImpl sets the @LastChange field in updateUsingFields and in set of an entity; BufferedMorphiumWriterImpl queues both without it, so the same call leaves @LastChange untouched for a class with @WriteBuffer. The migration guide names it as a remaining difference (item 21).

Evidence: Both writers set @LastChange through LastChangeValues; LastChangeWriterParityTest green on the InMemoryDriver and on MongoDB. Full run 2026-12-27 on 5b029b17d: InMemoryDriver 534, MongoDB replica set 396, MongoDB single 396, PoppyDB replica set 392, PoppyDB single 392 test classes, 0 failures, 0 flaky; PoppyDB module 1070 tests, 0 failures.

Acceptance:

- A test compares @LastChange after set and updateUsingFields of the buffered writer with the direct writer, on the InMemoryDriver and on MongoDB
- Both writers set it the same way, and the sentence in the migration guide is removed

Source: morphium-core/src/main/java/de/caluga/morphium/writer/BufferedMorphiumWriterImpl.java, morphium-core/src/main/java/de/caluga/morphium/writer/MorphiumWriterImpl.java

Ticket: GitHub #583

Commits: f974bbbaa

### MOR-190 Morphium.saveList with a collection and no callback seems to log and swallow the exception of the writer

Status **done**, priority 2, type defect, effort S

Read from the code during MOR-184, not yet shown by a test. Morphium.saveList(lst, collection, callback) catches Exception around the writer call, logs it and, when the callback is null, does not rethrow. A VersionMismatchException or a duplicate key of a list store on this path would then not reach the caller. The first step is a test that stores a list with a stale @Version entity and one with a unique index violation through this method and shows what the caller gets.

Evidence: Agent: red before the fix 5 rows of SaveListErrorPropagationTest on both drivers (storeList with a collection did not throw for a stale version, a rejected update, a failing first class, a buffered class with a version, a throwing listener); after the fix 9 tests green on both. Own run on the merged tree: 309 tests, 0 failures, 0 errors on the InMemoryDriver and on MongoDB. Full run on bc4821e99: all five phases and the extensions green, no class retried.

Acceptance:

- A test shows what the caller of saveList gets today for a version mismatch and for a rejected write, with and without a callback
- Without a callback the exception reaches the caller, as on the other store paths (MOR-064)

Source: morphium-core/src/main/java/de/caluga/morphium/Morphium.java

Commits: 86fea465d

### MOR-191 AutoSequenceAnnotationTest.storeList_fasterThanNIndividualStores compares two single wall clock measurements and is flaky under load

Status **open**, priority 3, type defect, effort S

Flaky in the full run on d4a0a1b92, phase InMemoryDriver, pass 1: "storeList(100) [63ms] should be at least 2x faster than 100 individual stores [105ms]", expected less than 52; green in the retry and 12 of 12 green on the idle machine. The test takes one System.currentTimeMillis sample of about 100 ms for each side and asserts a factor of two between them, while the five phases and their forks run in parallel; on the InMemoryDriver a sequence round trip costs almost nothing, so the factor the test relies on is small there to begin with (1.67 in the failing run). Not a regression of the commits under test: they change BufferedMorphiumWriterImpl only, and PerfItemBatch and PerfItemIndividual have no @WriteBuffer. First retry of this class in the 14 full runs whose logs are kept. What the test wants to prove is that storeList fetches its sequence numbers in one batch; that can be counted instead of timed.

Acceptance:

- The test asserts the number of sequence round trips of storeList against that of the single stores (or another counted quantity), not a ratio of two wall clock samples
- It is green in 50 repeats on the InMemoryDriver while a full run is in progress

Source: morphium-core/src/test/java/de/caluga/test/morphium/AutoSequenceAnnotationTest.java

### MOR-192 Morphium.store(List, String, callback) hands the whole list to the writer of the first element

Status **done**, priority 2, type defect, effort S

Read from the code during MOR-190, not yet shown by a test. Morphium.store(List<T>, String, AsyncOperationCallback<T>) takes the writer of the class of the first element and gives it the whole list. A statically typed List with a callback of its element type binds to this overload and not to saveList(List, String, callback), which groups by class. A list that mixes a class with @WriteBuffer and one without is then written entirely by the writer of the first class, so buffered entities can be written directly or direct ones queued, and a @Version class behind a buffered first element depends on the hand-over of MOR-184 alone.

Evidence: StoreListOverloadWriterRoutingTest (9 rows): before the fix 5 failures on MongoDB 27020 (routing rows) and 1 on InMem, after 0 on both; the routing rows run only against MongoDB because the InMemoryDriver uses the direct writer for every class. store(List, String, callback) delegates to saveList. Full run on 577517fbe: InMem 496, MongoDB RS 370, MongoDB single 370, PoppyDB RS 366, PoppyDB single 366, extensions 139/139, 0 flaky, 0 broken.

Acceptance:

- A test stores a list of a buffered and a direct class through this overload, in both orders, and shows which writer each entity reaches
- The overload groups by class as saveList does, or delegates to it

Source: morphium-core/src/main/java/de/caluga/morphium/Morphium.java

Commits: e2041811f

### MOR-193 Direct insert(List) reports isNew false for a preset id and calls onOperationSucceeded once per class

Status **done**, priority 3, type defect, effort S

Read from the code during MOR-188, not yet shown by a test of its own. MorphiumWriterImpl.insert(List) takes the isNew of the listener calls from setAutoValues, which is false for an entity with a preset id, although an insert always creates the document; the buffered insert(List) always reports true. The same method calls callback.onOperationSucceeded once per class of the list instead of once per call. It also has a return inside the class loop for an empty group, which cannot be reached.

Evidence: InsertListIsNewTest (direct and buffered writer, pooled and inmem) red before: preset-id entity reported isNew false on both writers; green after; 170 related writer tests green. Found on the way: the buffered insert(List) wrote a list of several classes into the first class collection.

Acceptance:

- A test compares isNew of pre and post store for insert(List) with and without a preset id on the direct and the buffered writer
- Both writers report the same isNew, and the callback is called once per insert(List) call

Source: morphium-core/src/main/java/de/caluga/morphium/writer/MorphiumWriterImpl.java

Commits: f3500e948

### MOR-194 PoppyDB: a replay batch with duplicate ids replays all 100 events per document instead of only the duplicates

Status **open**, priority 3, type defect, effort M

Split off from MOR-181. After a full re-sync the buffered events overlap with the copied data (intended, ReplicationManager comments near the sync code). applyBulkInserts sends each batch as an ordered insert; the first existing id throws and every event of the batch goes through the idempotent upsert. Sending the batch unordered and replaying only the reported duplicates was reviewed and found unsafe as a plain change: only a duplicate of a stored _id carries keyPattern, a duplicate inside the batch and a unique index violation do not; a capped collection drops documents without a write error; and inserting the non-duplicates before the duplicates are replayed changes the per-event order, which with a unique secondary index can leave two documents with the same unique value because the upsert path skips that check. A safe form splits the batch at the duplicate positions or keeps the whole-batch fallback when the collection has a unique secondary index or is capped. The sequence bookkeeping (lastAppliedSequence stops at the last success) must stay as ReplicationOrderingTest pins it. Open question from MOR-181: on the nodes a batch of 100 per-document upserts took 490 to 640 ms, but 100 upserts by _id on 25000 documents take 5 to 6 ms in a local InMemoryDriver with or without the collection scan, so the scan alone does not explain the time; what makes the replay slow on a node (the write lock held by the running load, the change events of each upsert, the idempotent path itself) has to be measured first.

Acceptance:

- A batch of 100 insert events of which k exist already sends k events through the per-document path, shown by a counter
- The example with a unique secondary index (replayed X takes the value an inserted Y2 has) ends in the same state as the per-document replay of the whole batch
- Capped collections, a duplicate inside the batch and an oversized document have a row each; ReplicationOrderingTest is unchanged and green

Depends on: MOR-181

Source: poppydb/src/main/java/de/caluga/poppydb/ReplicationManager.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

### MOR-195 PoppyDB flow control measures bytes only: small events reach the event cap of a replication cursor before the writers are braked

Status **done**, priority 3, type defect, effort M

Split off from MOR-181. ReplicationFlowControl computes the fill of the slowest replication cursor in bytes against cursor-queue-budget (high water 50 percent), and it is checked once per command before dispatch. The event cap of the queue is a separate limit. For events below roughly 335 bytes (with the replication cap of 100000 events and 64 MB) the count cap is reached before the byte high-water mark, so the cursor is killed without the writers ever being braked; a single command with more events than the cap kills it in any case. Open questions from the review: whether the count part may engage when the byte budget is 0 (today the gate is off then), how max-wait (1 s) lets a stalled secondary still reach the cap, and whether a replication cursor should be bounded by bytes alone.

Evidence: A replication cursor is bounded by bytes: the larger of replay-buffer-budget and four times cursor-queue-budget; with cursor-queue-budget 0 the event cap stays. ReplicationCursorByteLimitTest (red before: cursor killed at the count cap) and ReplayBacklogGateTest; documented in docs/poppydb.md.

Acceptance:

- A test with more small events than the former cap of 100000 shows the replication cursor alive and the byte gate engaged, red before
- The behaviour for one command larger than the former cap is decided and documented in docs/poppydb.md

Depends on: MOR-181

Source: poppydb/src/main/java/de/caluga/poppydb/netty/ReplicationFlowControl.java, poppydb/src/main/java/de/caluga/poppydb/netty/WatchCursorManager.java

Commits: 8cda78065, 7745edb26

### MOR-196 InMemoryDriver: an index lookup ignores the collation, so a case-insensitive equality on an indexed String loses matches

Status **done**, priority 2, type defect, effort M

Shown by a test during MOR-181 (not committed). selectIndexCandidates and getDataFromIndex plan a query without looking at the collation; the collation is only applied by the matcher afterwards, which cannot bring back documents the index prefilter left out. On a collection with a second plannable index, {s: "a"} with the collation {locale: "en", strength: 2} over the stored values "a" and "A" returns one document instead of two, and so does {_id: "a"} over the ids "a" and "A". The _id-only lookup of MOR-181 bypasses the index for any collation, so collections with only the _id index are not affected. PoppyDB runs the same code. mongod uses an index for such a query only when the index has the same collation.

Evidence: InMemCollationIndexLookupTest (25 rows): before the fix 18 of 21 and then 3 of the 4 added rows red, after 0 failures; expected results checked with mongosh against mongod 27020; CollationTest.collationOnAnIndexedFieldTest runs on both drivers. planQuery returns the scan for every query with a collation; the collation now also reaches the aggregate command, findAndModify remove, findAndOneAndDelete, explain executionStats and the filter of distinct; pinned _id reads and writes of findAndModify are binary. Decision: no index is used for a query with a collation, also not one with the same collation (MOR-198). Remaining gaps in MOR-197. Full run on 577517fbe: InMem 496, MongoDB RS 370, MongoDB single 370, PoppyDB RS 366, PoppyDB single 366, extensions 139/139, 0 flaky, 0 broken.

Acceptance:

- A test shows the wrong result for an equality, an $in and a range on an indexed String field and on _id with a case-insensitive collation, on a collection with a second index
- A query with a collation gets the result of the scan; whether an index with a matching collation is used is decided and documented
- find, count, update, delete, findAndModify and the leading $match of an aggregation have a row each

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/IndexPlanner.java

Commits: 6a91818d7, 7e52137df

### MOR-197 InMemoryDriver: what still ignores or breaks on a collation (distinct values, the mapReduce command, a typed Collation with a strength, locale simple)

Status **done**, priority 2, type defect, effort M

Found during MOR-196, shown by probes, not fixed. (1) distinct merges its values binary (QueryHelper.contentKey): distinct("s", {}, {locale: "en", strength: 2}) over "A", "a", "b" returns [A, a, b], mongod returns ["A", "b"]. (2) runCommand(MapReduceCommand) passes null instead of the collation of the command (TODO in the code). (3) Collation.toQueryObject() emits enum values, QueryHelper.getCollator casts the strength to Integer: InMemoryDriver.count(db, coll, query, Collation, rp) with a strength throws ClassCastException (Collation$Strength cannot be cast to Integer); by reading, the same holds for InMemAggregator.collation(Collation) and the direct mapReduce(..., Collation) overload. (4) {locale: "simple"} gets the ROOT collator in the matcher, mongod compares binary for it; equality gives the same result, the order may differ. PoppyDB runs the same code.

Evidence: Collation.toQueryObject emits the wire form, the InMemoryDriver treats an empty and a simple collation as binary, distinct, mapReduce and the typed aggregation apply the collation. Red first: InMemCollationGapsTest 17 tests with 9 failures and 7 errors, follow-up 5 rows red. Green: own run 1318 tests per driver on InMem and MongoDB with 0 failures, poppydb 14 tests. Full run b62e680af: InMem 497, MongoDB RS 370, MongoDB single 370, PoppyDB RS 366, PoppyDB single 366, extensions 139 of 139, 0 broken. One flaky on MongoDB RS, CollationTest: stale majority read right after the fixture, root cause measured and tracked as MOR-202, the rows repeat their read assertions since d5f33e31b (9 of 9 on InMem, 6 times on the replica set, on standalone). The collated $expr covers the top-level comparisons only, the rest is MOR-199.

Acceptance:

- A test per point shows the difference to mongod (27020) first
- distinct merges by the collation, the mapReduce command passes its collation on
- A typed Collation with every option set reaches the matcher without an exception, on count, aggregate and mapReduce
- locale simple compares binary and may use an index

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/QueryHelper.java, morphium-core/src/main/java/de/caluga/morphium/Collation.java

Commits: 5e856db44, 03bb6e951, d5f33e31b

### MOR-198 InMemoryDriver: indexes know no collation - a unique index with a collation is binary, and every query with a collation scans

Status **open**, priority 3, type implementation, effort L

IndexDefinition.fromIndexMap does not keep the collation of an index and CollectionIndexStore builds binary keys. Two consequences. (1) A unique index with {locale: "en", strength: 2} accepts "a" and "A" (probe during MOR-196: second insert accepted, count 2); mongod rejects the second with code 11000. (2) Since MOR-196 every query with a collation is a collection scan, also on an indexed field, because no index can answer it; mongod uses an index whose collation equals the one of the query. PoppyDB runs the same code. Planned for 7.1 together with MOR-260.

Acceptance:

- A unique index with a collation rejects a value that is equal under the collation, as mongod does
- A query whose collation equals the collation of an index uses that index, and explain says so
- InMemCollationIndexLookupTest stays green

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/IndexDefinition.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/CollectionIndexStore.java

Ticket: GitHub #584

### MOR-199 InMemoryDriver collation: $expr beyond comparisons, collator options that are not applied, locales mongod knows and Java does not

Status **open**, priority 3, type implementation, effort L

Left over from MOR-197, each shown by a probe against mongod 27020. (1) Inside $expr only the top-level $eq/$ne/$gt/$gte/$lt/$lte/$cmp/$and/$or/$not on String operands use the collation (QueryHelper.evaluateExprWithCollation); $cond, $switch, arrays, sub-documents and the set operators compare binary, for example {$expr: {$eq: [{$cond: [{$eq: ["$s", "a"]}, 1, 0]}, 1]}} finds 1 of 2 documents. The clean way is to pass the collator into the Expr evaluation instead of a second evaluator. (2) QueryHelper.getCollator applies locale, strength and caseFirst upper only; caseLevel, numericOrdering, alternate, maxVariable, backwards, normalization and caseFirst lower/off are ignored, and the caseFirst upper rules change equality at low strengths. (3) Locale.forLanguageTag("en_US") is the root locale, mongod accepts en_US. (4) A non-empty collation without a locale ({strength: 2}) and {locale: ""} get the ROOT collator, mongod rejects both. (5) $eq: ["$missing", null] inside $expr is true, on mongod false.

Acceptance:

- A parity row per point runs on both drivers
- The collator reaches every comparison inside $expr
- An option the driver cannot apply is refused or documented, not silently ignored

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/QueryHelper.java, morphium-core/src/main/java/de/caluga/morphium/aggregation/Expr.java

Ticket: GitHub #584

### MOR-200 The query cache key does not contain the collation: two queries that differ only in their collation share a cache entry

Status **done**, priority 2, type defect, effort S

Read from the code during the review of MOR-197, not yet shown by a test. MorphiumCacheImpl.getCacheKey (about line 238) and MorphiumCacheJCacheImpl (about 294) build the key from the type, the query object, sort, projection, collection name, skip and limit. Query.getCollation() is not part of it, so on a cached entity a query with {locale: "en", strength: 2} can be answered with the result of the same query without a collation and the other way round.

Evidence: The read cache key contains the collation of the query, and Query.getFindCmd() sends it, so get(), idList(), asMapList(), asMapIterable(), asIterable(), explain() and getCursor() apply it. Red first against MongoDB: 4 command rows and 9 cache rows of CacheKeyCollationTest. Mutation proof of the reviewer: without the key change 9 of 14 red, without the getFindCmd change 7 red on MongoDB and 4 on InMem. Green: own run 1035 tests per driver on InMem and MongoDB with 0 failures, the class 3 times on the replica set. Full run 12e60ef8e: InMem 498, MongoDB RS 371, MongoDB single 371, PoppyDB RS 367, PoppyDB single 367, extensions 139 of 139, 0 flaky, 0 broken.

Acceptance:

- A test on a @Cache entity runs the same query with and without a collation and shows the shared entry
- The collation is part of the cache key of both cache implementations

Source: morphium-core/src/main/java/de/caluga/morphium/cache/MorphiumCacheImpl.java, morphium-core/src/main/java/de/caluga/morphium/cache/MorphiumCacheJCacheImpl.java

Commits: 719c13d73, 7bfb6f4f9, 0ccf8c4aa

### MOR-201 InMemoryDriver: distinct merges sub-documents with another key order and keeps 1, 1L and 1.0 apart; the mapReduce command ignores its limit

Status **done**, priority 3, type defect, effort S

Found during the review of MOR-197, independent of a collation. distinct keys its values by QueryHelper.contentKey: {x: "A", y: 1} and {y: 1, x: "A"} are one value (mongod: two), and 1, 1L and 1.0 are three values (mongod: one). runCommand(MapReduceCommand) does not pass cmd.getLimit() to mapReduceInternal. State on 2026-12-29: distinct tells key orders apart and counts 1, 1L and 1.0 as one value (50d0f2731, measured against mongod); the limit of the mapReduce command is left.

Evidence: MapReduceLimitParityTest, green on mongod 9.0.4 and the InMemoryDriver, red before. The distinct part was fixed earlier (50d0f2731).

Acceptance:

- Parity rows against mongod for both distinct cases
- The mapReduce command applies its limit

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

Ticket: GitHub #584

Commits: e0bc2436a

### MOR-202 No read-your-writes on a MongoDB replica set with the defaults: WAIT_FOR_ALL_SLAVES acknowledges without j, the entity reads with read concern majority

Status **done**, priority 2, type defect, effort M

@WriteSafety(level = WAIT_FOR_ALL_SLAVES) sends w = number of reachable data members without j (waitForJournalCommit defaults to false). @Entity defaults to readConcernLevel majority. With writeConcernMajorityJournalDefault true (the mongod default) the majority commit point follows the journaled optime, so it moves after the w:N acknowledgement, and a secondary learns it later still. Measured on gandalf against the PSA set 127.0.0.1:27017/27018: mongosh, insertOne with {w: 2} followed by count with readConcern majority on the primary was stale in 41 of 1500 cases, with {w: 2, j: true} and with {w: "majority"} in 0 of 1500, with readConcern local in 0. Through Morphium (UncachedObject, 400 stores each followed by countAll) 3 to 17 reads were stale, from the primary as well as from the nearest member. Morphium.java already handles the one-member case (w majority there) for exactly this reason. This is why many tests wait for a condition after a store; CollationTest was flaky on mongodb_rs in the full run of wave 12 (b62e680af) for it and now repeats its read assertions. To decide: whether WAIT_FOR_ALL_SLAVES implies j when the entity reads with majority, whether the documentation states the gap, and what a secondary read can promise at all without afterClusterTime.

Evidence: Decision by Stephan on 2026-12-25: WAIT_FOR_ALL_SLAVES sends j:true. It does so on a replica set with a journal that is not CosmosDB. AllSlavesImpliesJournalTest, 11 rows: before the fix 6 red on the replica set 127.0.0.1:27017,27018, with 70, 73 and 88 stale majority reads of 1000 directly after the acknowledged write; after the fix 0 stale in 5 runs. Cost measured there: 1000 rounds of store and count about 2.5 s before and about 14 s after, 2000 single stores 1.0 to 2.2 s before and about 27 s after. Code review by mutation: each of the four guard conditions has a row that goes red without it. AggregationCountTest 20 of 20 green on the replica set. The decision for reads from a secondary and the limits (majority of data members reachable, no transactions) are in docs/developer-guide.md. Full run on 10a438164: InMemory 501, MongoDB replica set 374, MongoDB single 374, PoppyDB replica set 370, PoppyDB single 370, extension modules 139 of 139, 0 flaky, 0 broken, 115 minutes. Open follow-ups in MOR-211.

Acceptance:

- A test against a MongoDB replica set stores an entity with WAIT_FOR_ALL_SLAVES and reads it back from the primary at once, 1000 times, without a stale read, or the documentation states exactly which combination gives read-your-writes
- The decision for reads from a secondary is written down in docs/

Source: morphium-core/src/main/java/de/caluga/morphium/Morphium.java, morphium-core/src/main/java/de/caluga/morphium/annotations/WriteSafety.java, morphium-core/src/main/java/de/caluga/morphium/annotations/Entity.java

Commits: 882b88856, b3c6de486, 043c629a5

### MOR-203 Read cache: get() and asList() share a cache key, but get() caches a one-element list

Status **done**, priority 2, type defect, effort S

Found during the spec review of MOR-200. Query.get() and Query.asList() build the same cache key for the same query, and get() stores a list with one element under it. A later asList() of the same query on a @Cache entity is then answered from the cache with one document instead of all matching ones. Needs a red test against MongoDB (the read cache is off on the InMemoryDriver).

Evidence: Query.get() builds its cache key with limit 1 and no longer mutates the query. GetAsListCacheKeyTest: before the fix 7 of 10 rows red on MongoDB and 3 red on the InMemoryDriver, the concurrency row red 5 of 5 runs; after the fix 10 of 10 on MongoDB (standalone and replica set), on the InMemoryDriver 10 run with 7 skipped because the read cache is off there. Regression on the wave 14 branch: 1054 tests per driver, 0 failures. Full run on 7301cc30c: InMemory 499, MongoDB replica set 372, MongoDB single 372, PoppyDB replica set 368, PoppyDB single 368, extension modules 139 of 139, 0 flaky, 0 broken.

Acceptance:

- A test on a @Cache entity: get() followed by asList() of the same query returns all matching documents, red before the fix against MongoDB

Source: morphium-core/src/main/java/de/caluga/morphium/query/Query.java, morphium-core/src/main/java/de/caluga/morphium/cache/MorphiumCacheImpl.java

Commits: 05a2f028f, b1500bf55, 27b36ef6b, 17abdd92c

### MOR-204 Read cache: the cache key loses value types, eq("1") and eq(1) share an entry

Status **done**, priority 3, type defect, effort S

Found during the spec review of MOR-200. The cache key is built from the toString() of the query object, so a String "1" and a number 1 give the same key and two different queries share one cache entry.

Evidence: The cache key keeps the type of a value; CacheKeyValueTypeTest was red before the fix. Full run 2026-12-27 on 5b029b17d: InMemoryDriver 534, MongoDB replica set 396, MongoDB single 396, PoppyDB replica set 392, PoppyDB single 392 test classes, 0 failures, 0 flaky; PoppyDB module 1070 tests, 0 failures.

Acceptance:

- A test on a @Cache entity shows that eq("1") and eq(1) are cached apart

Source: morphium-core/src/main/java/de/caluga/morphium/Utils.java

Ticket: GitHub #579

Commits: 634247a9c

### MOR-205 Read cache: overrideDB is not part of the cache key, and Query.getFindCmd() ignores it

Status **done**, priority 3, type defect, effort S

Found during the spec review of MOR-200. Two queries that differ only in their overrideDB share a cache entry. Query.getFindCmd() does not use the overrideDB either, to be checked together.

Evidence: overrideDB is part of the cache key and used by every read and write of a query; OverrideDatabaseTest was red before the fix. Full run 2026-12-27 on 5b029b17d: InMemoryDriver 534, MongoDB replica set 396, MongoDB single 396, PoppyDB replica set 392, PoppyDB single 392 test classes, 0 failures, 0 flaky; PoppyDB module 1070 tests, 0 failures.

Acceptance:

- A test with the same query against two databases returns the documents of each database with the cache on

Source: morphium-core/src/main/java/de/caluga/morphium/query/Query.java, morphium-core/src/main/java/de/caluga/morphium/Utils.java

Ticket: GitHub #580

Commits: 53a73b0d4

### MOR-206 Read cache: asMapList() entries live under Map.class and are never cleared by clearCachefor(entity)

Status **done**, priority 3, type defect, effort S

Found during the spec review of MOR-200. Query.asMapList() caches its result under Map.class, not under the entity class, so a write to the entity or clearCachefor(entity) does not remove it and asMapList() keeps returning the old state. Found while implementing MOR-200: a cached asMapList() without a projection does not get that far, MorphiumCacheImpl.addToCache asks every entry for its id and throws IllegalArgumentException (Object has no id defined: Doc).

Evidence: Already fixed by #579 (asMapList no longer uses the read cache: Query.asMapList). AsMapListCacheTest.asMapListSeesAWriteToACachedEntity pins it (green on pooled and inmem); it cannot be red on the current code.

Acceptance:

- A test: asMapList(), then a write to the entity, then asMapList() returns the new state

Source: morphium-core/src/main/java/de/caluga/morphium/query/Query.java

Commits: 8a8fce755

### MOR-207 Read cache: isCached() followed by getFromCache() returns null when another thread clears the cache in between

Status **done**, priority 2, type defect, effort M

Found while implementing MOR-203, confirmed by the code review from the source. Query.asList(), get(), asMapList(), idList() and findOneAndDelete() call isCached(type, ck) and then getFromCache(type, ck). A clear of the type in between (a write with clearOnWrite from another thread, clearCachefor, a cache synchronizer message, the CacheHousekeeper) lets getFromCache return null: asList(), asMapList() and idList() then return null instead of a list, get() returns null as if nothing matched, findOneAndDelete() returns null without deleting. Seen once as a NullPointerException in a concurrency test against MongoDB. MorphiumCacheJCacheImpl.getFromCache reads resultCache.get(k) twice while clearCachefor is not synchronized, which can throw a NullPointerException. Not reproduced with a test of its own yet.

Evidence: Every call site reads the cache once, null keys answer false or null in both cache implementations, listCollections() with a null pattern bypasses the cache. CacheLookupRaceTest, 21 rows: before the fix 12 of 14 call-site rows, 4 null-key rows and 3 cache-implementation rows red on MongoDB, the stress row red 5 of 5 runs; after the fix 21 of 21 on MongoDB (5 runs) and on the replica set (3 runs), on the InMemoryDriver 21 run with 13 skipped because the read cache is off there. Code review by mutation: every reverted part of the fix turned at least one row red. Regression on the wave 15 branch: 784 tests per driver, 0 failures. Full run on 10a438164: InMemory 501, MongoDB replica set 374, MongoDB single 374, PoppyDB replica set 370, PoppyDB single 370, extension modules 139 of 139, 0 flaky, 0 broken.

Acceptance:

- A test with readers and a clearing thread on one cached query: no reader ever gets null from asList() or a wrong null from get(), red before the fix against MongoDB
- Both cache implementations are covered

Source: morphium-core/src/main/java/de/caluga/morphium/query/Query.java, morphium-core/src/main/java/de/caluga/morphium/cache/MorphiumCacheImpl.java, morphium-core/src/main/java/de/caluga/morphium/cache/MorphiumCacheJCacheImpl.java

Commits: 099f8960e, 14af1efd2, 33ea96c0c, 5dab4268e, 043c629a5

### MOR-208 CacheHousekeeper: one cached asMapList() result aborts the whole expiry pass

Status **done**, priority 3, type defect, effort S

Found by the spec review of MOR-207, read from the source, not reproduced with a test yet. CacheHousekeeper.run() removes expired entries in a loop and calls annotationHelper.getId(f) on every element of the cached result to clear the id cache. Query.asMapList() caches a list of Map under the entity type (see MOR-206), and getId on a Map throws an IllegalArgumentException. The exception leaves the loop through the catch-all around the pass, so every entry after the first Map result stays in the cache until the next pass, where the same entry aborts it again. Expired entries of that type and of the types after it are then never removed by time.

Evidence: AsMapListCacheTest.anUnprocessableEntryDoesNotStopTheExpiryPass: red before (pooled: the poisoned entry and the others stayed cached for 10 s), green after on pooled and inmem. CacheHousekeeper logs a failing element and removes the entry anyway.

Acceptance:

- A test with a short cache timeout: an expired asMapList() result and an expired asList() result of the same type are both gone after one housekeeping pass, red before the fix
- One entry that cannot be processed no longer stops the pass for the other entries

Depends on: MOR-206

Source: morphium-core/src/main/java/de/caluga/morphium/cache/CacheHousekeeper.java, morphium-core/src/main/java/de/caluga/morphium/query/Query.java

Commits: 8a8fce755

### MOR-209 ObjectMapperImpl: getElementClass/getKeyClass return the reflection class for a wildcard type

Status **open**, priority 3, type defect, effort M

Split off from MOR-160 after its spec review; read from the source, not run. For a field like List<? extends Foo> both methods return the class of the WildcardType object instead of the bound. Predicted effects: raw elements without class_name stay a HashMap, type-mapped elements (LocalDate, BigDecimal) behind a wildcard come back as a Map, Set<? extends Color> is a LinkedHashSet instead of an EnumSet, Map<? extends Color, String> has String keys. A fix that resolves the upper bound is not local: (1) enum elements behind ? extends E are written as {class_name, name} today and would be written in the typed form, so the stored format changes; (2) a bound of Enum itself reaches new EnumMap(Enum.class) and EnumSet.noneOf(Enum.class), which throw; (3) getElementType (public static) hands the unresolved WildcardType to fillMap with a cast to ParameterizedType; (4) ContainerElementLegacyFormTest pins a Map for List<? extends Instant>; (5) enumOf, CascadeHelper, AnnotationAndReflectionHelper.heldClasses and migration/SerializedBlobs resolve types the same way. List<T> logs an ERROR on every serialize and read. Spec with the review findings: docs/superpowers/specs/2026-12-25-mor-160-mapper-number-types-wildcards-objectid.md (not in the repository).

Acceptance:

- Each predicted effect is reproduced with a test row or shown not to exist
- The stored format for enum elements behind a wildcard is decided and the old form stays readable
- A bound of Enum itself and an interface bound do not throw

Source: morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java

### MOR-210 An entity field of the type org.bson.types.ObjectId cannot be stored or read

Status **done**, priority 3, type defect, effort M

Split off from MOR-160 after its spec review; read from the source, not run. store() of an entity with an ObjectId field, a List<ObjectId> or a Map<String, ObjectId> fails with IllegalArgumentException "Object is no entity: ObjectId". Reading a document written by another client throws in AnnotationAndReflectionHelper.convertType for a plain field and sets an @Id ObjectId to null with a log line ("cannot convert - ID IS SET TO NULL"), because the decoder and the InMemoryDriver always return a MorphiumId. The conversions in ObjectMapperImpl for an ObjectId id field are dead code, one of them casts a String to ObjectId. Queries with an ObjectId or MorphiumId value already match on both drivers. To decide first: a hex String is deliberately NOT converted for an ObjectId field (MOR-132, pinned by ConvertIdValueTest and by QueryExecutorIdStringTest in morphium-jakarta-data); supporting the field type must either keep that or change both pins. Also open: InMemoryDriver.dump() registers a type mapper for ObjectId on the mapper of the application and never removes it. Decided on 2026-12-27: a hex String is still not converted for an ObjectId field; the two pins stay.

Evidence: ObjectId fields, ids, list, set and array elements and map values are stored as BSON ObjectId and read by the declared type (ObjectIdFieldTest on InMemoryDriver, MongoDB and PoppyDB). A hex String is not converted, the two pins are unchanged. Data written by the released 6.3.13 is read and migrated by SerializedBlobs. dump() registers no mapper any more. Full run on 3dccacf82 on 2026-12-28: InMem 543, MongoDB 404 and 404, PoppyDB 400 and 400 classes, extension modules 139, 0 failures, 0 flaky; PoppyDB module 1096 tests, 0 failures, 2 skipped on 06999c73c (one test corrected: ReplicationStatsTest).

Acceptance:

- The hex String question is decided and written down
- An entity with an ObjectId field, an @Id ObjectId, a List and a Map of ObjectId is stored as BSON ObjectId and read back as ObjectId on the InMemoryDriver and on MongoDB, or the type is documented as not supported and store() says so in its message

Source: morphium-core/src/main/java/de/caluga/morphium/ObjectMapperImpl.java, morphium-core/src/main/java/de/caluga/morphium/AnnotationAndReflectionHelper.java

Ticket: GitHub #581

Commits: badfcbca2, 68e80e5d3

### MOR-211 Write concern gaps left open by MOR-202: transactions, WAIT_FOR_SLAVE, an arbiter in the seed list, mongod on the in-memory storage engine

Status **open**, priority 3, type clarification, effort M

Found by the spec review and the code review of MOR-202, documented in docs/developer-guide.md, not changed. (1) Inside a transaction SingleMongoConnection strips writeConcern from every command and commitTransaction is sent without one, so no @WriteSafety level and no implied j reaches the server there. (2) WAIT_FOR_SLAVE sends w:2 without j and has the read-your-writes gap that MOR-202 closed for WAIT_FOR_ALL_SLAVES, on every set where two members are a majority of the data-bearing ones. (3) getNumReachableHosts counts every reachable host of the host list; an arbiter in the seed list is counted until the hello of the primary prunes it, and w:3 on a PSA set fails at once with code 100. (4) hasJournal() is !isPoppyDB(); a mongod on the in-memory storage engine is not detected and answers every WAIT_FOR_ALL_SLAVES write with a writeConcernError code 2 since MOR-202 (the same holds for waitForJournalCommit = true since MOR-111). (5) Morphium.createBulkRequestContext(String collection, ...) passes no write concern at all. (6) InstantMapper and LocalDateTimeMapper truncate a fractional number silently (noted in MOR-160).

Acceptance:

- Each point is fixed with a test or closed with the reason

Source: morphium-core/src/main/java/de/caluga/morphium/Morphium.java, morphium-core/src/main/java/de/caluga/morphium/driver/wire/SingleMongoConnection.java, morphium-core/src/main/java/de/caluga/morphium/driver/MorphiumDriver.java

### MOR-212 PoppyDB election: after a priority takeover the lower-priority node wins the next term 235 ms later

Status **done**, priority 2, type defect, effort M

Seen in the full run on f472198b3 (2026-12-25, PoppyDB module tests under load), PeerReconnectAfterRestartTest, three nodes with priorities 100, 50, 25 on localhost. Log: 20:31:50.803 the priority-50 node becomes LEADER at term 1; 20:32:20.808 (30.005 s later) it yields ("yielding leadership: ... has higher priority 100 and is caught up", stepDown with stepDownSecs=10); 20:32:20.974 the priority-100 node becomes LEADER at term 2; 20:32:20.975 the priority-50 node logs "priority-takeover yield complete ... lifting the no-election window early"; 20:32:21.210 the same priority-50 node becomes CANDIDATE at term 3, gets the vote of the priority-25 node and is LEADER again at 20:32:21.211; the priority-100 node becomes FOLLOWER. So the takeover is undone within 235 ms and the set needs another takeover period (30 s) to settle. NOT established: why the priority-50 node starts an election 235 ms after it saw the new leader (election timer not reset by the first AppendEntries of the new leader? the lifted no-election window combined with a timer that was already due?), why the priority-25 node grants the vote although it has a live higher-priority leader, and how often this happens without load. The test failed only because its 30 s wait equalled the takeover period (fixed in the test, deadline 90 s); the product behaviour is the open point. Log of the run: /tmp/morphium-poppydb-module.log on gandalf (overwritten by the next run).

Evidence: The election code is right: in 12 real takeovers none was undone and the largest gap between two heartbeats was 63 ms; the election timeouts of the test were too tight for a machine under load, PeerReconnectAfterRestartTest now uses 1000-2000 ms with 200 ms heartbeats. TakeoverKeptByHeartbeatsTest proves that the yielding node starts no election while it receives heartbeats. Not established: what caused the heartbeat gap in the run of 2026-12-25. Full run 2026-12-28 on 96b5c27de: InMemoryDriver 536, MongoDB replica set 398, MongoDB single 398, PoppyDB replica set 394, PoppyDB single 394 test classes, 0 failures, 0 flaky; extension modules 139 of 139; PoppyDB module 1079 tests, 0 failures, 46 skipped.

Acceptance:

- The sequence is reproduced on purpose (three nodes, the lower priority node wins term 1) and the log shows why the yielding node campaigns again
- After a priority takeover the yielding node does not start an election while it receives heartbeats of the new leader, with a test

Source: poppydb/src/main/java/de/caluga/poppydb/election/ElectionManager.java, poppydb/src/test/java/de/caluga/test/poppydb/election/PeerReconnectAfterRestartTest.java

Ticket: GitHub #575

Commits: 879e8d0c1

### MOR-213 PoppyDB tests pick a free port by closing a ServerSocket and binding later: "Address already in use" under load

Status **done**, priority 2, type defect, effort M

Seen in the full run on f472198b3 (2026-12-25): UsersFileBootstrapTest.usersAndMetaDocReplicateAndOnlyPrimaryApplies failed with java.net.BindException: Address already in use, green in three repeats afterwards. The helper freePort() opens a ServerSocket on port 0, closes it and returns the number; the server binds it later (in this test after another node was started in between). The five test phases and the PoppyDB module tests run in parallel on one machine, so another process can take the port in the gap. The same helper exists in many test classes of the poppydb module (grep freePort). First failure of this kind in 13 full runs. Second failure in the full run on c524be001 (2026-12-27): UserReplicationTest.rootUserIsCreatedByPrimaryAndReplicated, first node, same exception; the whole module stage repeated on the same commit was green (1042 tests). The helper is copied into 71 test classes (freePort in 32, nextPort in 39).

Evidence: Commit bc1d277e3: TestPorts hands out ports from 20000-26999, one block per JVM, instead of 71 copied helpers and five inline places; the retry on BindException in RsInternalAuthTlsTest is removed. Complete poppydb module on macOS: 1051 tests, 0 failures, no "Address already in use" in the log. Not covered: five morphium-core tests use a closed ServerSocket(0) as a dead port, SingleMongoConnectDriverDeadStateTest rebinds one.

Acceptance:

- The PoppyDB tests get their ports in a way that cannot collide (bind port 0 in the server and read the port back, or a retry on BindException in one shared helper)
- One shared helper instead of a copy per test class

Source: poppydb/src/test/java/de/caluga/poppydb/UsersFileBootstrapTest.java, poppydb/src/test/java/de/caluga/poppydb/UserReplicationTest.java

Commits: bc1d277e3

### MOR-214 Dump files of databases whose names differ only by case or Unicode normalization overwrite each other

Status **done**, priority 3, type defect, effort M

Found by the code review of GitHub #551, measured on macOS (APFS, case-insensitive): databases "shop" and "Shop", an NFC and an NFD spelling of the same name, and pairs that the file system folds together are written to one <db>.morphium.gz by InMemoryDriver.dumpAllToDirectory; the count reports both as written, one database is lost at the next restore. Any client can create the second database with a read (getDB does putIfAbsent). A rule "the first in sorted order wins" was tried in #551 and removed again, because an empty database created by a read then displaced the real one. Related: GitHub #551 Part B (name validation like mongod, which refuses a database that differs only by case with code 13297) is still open.

Evidence: DumpNameEncodingTest (9 tests; red before: 7 of 7) and DumpPathSafetyTest (15 tests) green on macOS APFS (case-insensitive), 117 dump and restore tests with 0 failures; documented in docs/poppydb.md. A case-sensitive file system was not tested.

Acceptance:

- No database is lost silently: either the file name encodes the database name unambiguously, or the second database is refused when it is created
- Existing dump files stay restorable

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

Commits: 19db53f5b

### MOR-215 Wire compression: hello advertises snappy and zlib whatever is configured, and the driver compresses without looking at what the server accepted

Status **done**, priority 3, type defect, effort M

Found by the spec review of GitHub #557 (2026-12-26), read from the code, not reproduced as a failure. HelloCommand (about lines 118-122) always sends compression [snappy, zlib], independent of driverSettings().getCompressionType(). SingleMongoConnection (about 712-729) wraps every outgoing OpMsg in OP_COMPRESSED when the configured compression is not NOOP and never checks the compression list of the hello answer; HelloResult.getCompression() has no production caller. Measured on 2026-12-26 with SnappyOnTheWireTest against mongod 9.0.4 (single node, 127.0.0.1:27020): with compression NONE configured the snappy counters of the server stay at 0 in both directions, so the server does not answer compressed just because it was offered (it answers compressed only to a compressed request). What remains to verify: with SNAPPY configured against a server that has that compressor disabled (net.compression.compressors) the driver sends messages the server cannot read. No test proved a compressed round trip against a real mongod before #557.

Evidence: The hello offers only the configured compressor, and the driver compresses only with one that the server accepted; zstd works with MongoDB and PoppyDB (GitHub #503). 41 BSON, 89 wire and 307 PoppyDB tests and 520 tests against MongoDB green, 6.3.13 clients and servers checked. Full run on 15ab02c38 on 2026-12-29: 578 InMem, 430 and 430 MongoDB, 426 and 426 PoppyDB classes, module and extension stages, 0 failures, 0 flaky.

Acceptance:

- The hello advertises only what is configured (nothing for NONE), with a test against MongoDB that reads the negotiated list
- The driver compresses only with a compressor the server accepted in its hello answer, with a test against a mongod started with a restricted compressor list (or a fake server)

Source: morphium-core/src/main/java/de/caluga/morphium/driver/commands/HelloCommand.java, morphium-core/src/main/java/de/caluga/morphium/driver/wire/SingleMongoConnection.java

Commits: 1aef8063b

### MOR-216 SingleMongoConnectDriver and ElectionNetworkClient: two lifecycle gaps left by GitHub #502

Status **done**, priority 3, type defect, effort S

Reported by the implementer of GitHub #502, not reproduced. (1) SingleMongoConnectDriver with the heartbeat ON: a close() that lands between the heartbeat task checking that it was not cancelled and its call of connect() still revives the driver (the #502 fix covers a close() during connect(), not just before it). ElectionNetworkClient runs with the heartbeat off and is not affected; a Morphium on the single connect driver is. (2) ElectionNetworkClient.stop() shuts down its send executor and start() does not recreate it: after stop() and start() exchange() works again (#502 reset the stopped flag) but vote requests and heartbeats would be rejected. PoppyDB creates a new client per election manager, so this is not hit today.

Evidence: SingleMongoConnectDriverCloseTest (close against a heartbeat tick and against a waiting getConnection) and ElectionNetworkClientRestartTest (vote request and heartbeat after stop and start), both red before.

Acceptance:

- A close() of a SingleMongoConnectDriver is final until the next explicit connect()/getConnection(), also against a heartbeat tick, with a test
- ElectionNetworkClient either supports stop() followed by start() completely or refuses the restart with a clear exception, with a test

Source: morphium-core/src/main/java/de/caluga/morphium/driver/wire/SingleMongoConnectDriver.java, poppydb/src/main/java/de/caluga/poppydb/election/ElectionNetworkClient.java

Commits: ad70ae666

### MOR-217 PoppyDB does not exit on SIGTERM: shutdown() waits forever for the worker event loop group

Status **done**, priority 2, type defect, effort M

Found on 2026-12-26 on the test runner host: 17 PoppyDB processes from the full runs of 2026-12-23 to 2026-12-25 were still alive, none listening any more, each with 300 to 740 MB resident memory; exactly one per run, always the replica set node on port 17019 (started with --rs-priorities 100,90,80, so the priority-80 node). Thread dump of one (started 2026-12-25 20:24, jar built from f472198b3): the SIGTERM handler waits in ApplicationShutdownHooks.runHooks for the hook thread; the hook thread (PoppyDBCLI.lambda$main$0, PoppyDBCLI.java:145) sits in PoppyDB.shutdown at PoppyDB.java:798, which is `workerGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).awaitUninterruptibly()` - a wait without a limit; one event loop thread "nioEventLoopGroup-2-1" is still RUNNABLE in KQueue.poll (NioIoHandler.select) 5 hours after the signal, so the group never terminates; 40 "pool-1-thread-N" non-daemon scheduler threads are parked as well. The two other set nodes and the single node of the same runs did exit. NOT established: why that one event loop does not leave its select (a task that keeps the loop alive, a channel that is never closed - the node is a follower with replication and election connections -, or a Netty 4.2.9 problem; Netty is 4.2.22 since GitHub #553), and why it is always the 17019 node. Whoever stops the node on production (systemd) gets a kill after the stop timeout instead of a clean exit, and the final dump has already run at that point (it is before line 798), so no data is lost by the hang itself. Update 2026-12-26: the leftovers stop with the jar of wave 17. Every full run from 2026-12-23 12:03 to 2026-12-25 20:24 left its 17019 node behind (17 of 17); the nodes started on 2026-12-25 23:49 (first jar with the fix of GitHub #502: election peer drivers without their own heartbeat, idle ones closed, close() wins over connect()) and on 2026-12-26 02:32 both exited when the next run restarted them. Two runs are not proof, and how a SingleMongoConnectDriver (plain sockets, own threads) could keep a Netty event loop from terminating is not explained; the wait without a limit at PoppyDB.java:798 is still there. The thread dump was not kept (scratch directory); before wave 17 the runner reproduced the state with every full run: `pgrep -fl poppydb/poppydb.jar` after a run, then jstack on the process that does not listen.

Evidence: PoppyDB.shutdown() waits at most 10 s for both event loop groups, then logs a WARN with the stack traces of the threads still running; the event loop threads are daemon threads. ShutdownBoundedTest was red before (still running after 20 s). The root cause of the hanging event loop is NOT established: 30 stop cycles did not reproduce it; the WARN names the thread if it happens again. Full run 2026-12-28 on 96b5c27de: InMemoryDriver 536, MongoDB replica set 398, MongoDB single 398, PoppyDB replica set 394, PoppyDB single 394 test classes, 0 failures, 0 flaky; extension modules 139 of 139; PoppyDB module 1079 tests, 0 failures, 46 skipped.

Acceptance:

- Root cause named with a thread dump or a reproduction in a test: which task or channel keeps the event loop alive
- PoppyDB.shutdown() ends in bounded time in any case (no unbounded awaitUninterruptibly) and logs what it gave up on
- After a full test run no PoppyDB process of that run is left

Source: poppydb/src/main/java/de/caluga/poppydb/PoppyDB.java, poppydb/src/main/java/de/caluga/poppydb/PoppyDBCLI.java

Ticket: GitHub #574

Commits: 3b6afc6a9

### MOR-218 JMS adapter: sends with a Map, byte[] or Serializable body send nothing, most setProperty overloads drop the value, setJMSExpiration looks reversed

Status **done**, priority 3, type defect, effort M

Found on 2026-12-26 while GitHub #540 was implemented, by reading de.caluga.morphium.messaging.jms; none of it is reproduced by a test yet. (1) Producer.send(Destination, Map), send(Destination, byte[]) and send(Destination, Serializable) return `this` without sending anything; only the String and Message variants send. (2) Of the setProperty overloads of Producer only setProperty(String, boolean) stores the value, the others ignore it; propertyExists always answers false. (3) JMSMessage.setJMSExpiration calls setTtl(System.currentTimeMillis() - expiration): for an expiration in the future that is a negative ttl; the operands look reversed. (4) JMSMessage.setJMSDeliveryTime sets the message timestamp, which Msg.preStore overwrites at send time, so it has no effect (documented in docs/messaging.md since #540). (5) JMSSession.createProducer and JMSConnection.createSession throw IllegalArgumentException("not implemented yet, sorry"). The adapter is marked experimental in the README. The same rule as for #540 applies: what cannot be honoured must be refused, not dropped silently.

Evidence: Not repaired: the experimental JMS adapter is removed in 7.0 (GitHub #573, decided on 2026-12-28), the migration guide names the replacement. Full run on 15ab02c38 on 2026-12-29: 578 InMem, 430 and 430 MongoDB, 426 and 426 PoppyDB classes, module and extension stages, 0 failures, 0 flaky.

Acceptance:

- Each of (1) to (3) either works, with a test that receives what was sent, or throws a JMSRuntimeException that says it is not supported
- docs/messaging.md lists what the adapter supports

Source: morphium-core/src/main/java/de/caluga/morphium/messaging/jms/Producer.java, morphium-core/src/main/java/de/caluga/morphium/messaging/jms/JMSMessage.java

Ticket: GitHub #573

Commits: f7ed552ae

### MOR-219 Server-side JavaScript: run scripts on worker threads with a large stack and give up on a wedged evaluation

Status **open**, priority 2, type implementation, effort L

Follow-up of GitHub #550 (decided with Stephan on 2026-12-26: call depth limit now, worker threads later). Scripts run on the calling thread today (in PoppyDB the Netty event loop, under the collection lock). Three things cannot be solved there. (1) A StackOverflowError of a script inside one of the engine locks can leave the lock held: in one test run three later evaluations parked for good in Truffle DynamicObjectLibraryImpl.insertIntoPutCache after the JVM warning "Potentially dangerous stack overflow in ReservedStackAccess annotated method ReentrantLock.lock"; not reproduced in 900 targeted repetitions. The call depth limit of 300 (JsSandbox.MAX_CALL_DEPTH) lowers the risk but does not bound the stack: recursion through generators (yield*) reached a native overflow in review, built-in recursion uses more stack per level, plain recursion overflows at about 110 calls on a 256 KB stack. (2) A built-in that does not call back into script code cannot be stopped (Array.prototype.indexOf.call({length:1e15},1) ran past a 300 ms limit for more than 6 s, a 15 MB source compiles for 5 s) and holds the collection lock meanwhile. (3) A parked or unstoppable evaluation blocks its caller for good. Design to examine: evaluations run on sandbox-owned threads with a large explicit stack (which also allows a higher depth limit), the caller waits until the deadline plus a grace period, then abandons the worker, releases its locks, answers 11601/50 and the engine is replaced; abandoned workers are counted and bounded. Costs to measure: one hand-over per evaluation ($where runs once per document; batch per command if needed).

Acceptance:

- A script that overflows the stack through generators cannot block later scripts of the process; a test wedges an evaluation artificially and the next command is answered
- An unstoppable built-in no longer holds the collection lock beyond the deadline plus the grace period
- The cost per $where document is measured before and after and stated in the CHANGELOG

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/JsSandbox.java

Ticket: GitHub #550

### MOR-220 Server-side JavaScript: cheaper object construction for $where, off the Netty event loop, memory limit, $function over the wire

Status **open**, priority 3, type implementation, effort M

Left open by GitHub #550, all measured or stated in its reviews. (1) Building the script-side copy of a document defines every key with its own guest call and descriptor: $where over 2000 documents with 200 fields took 470 ms against 190 ms before the protection against prototype poisoning; one call per object with a reused null-prototype descriptor measured 125 ms in a micro benchmark (same DefineOwnProperty protection; re-run the poisoning rows of JsSandboxLimitsTest). (2) PoppyDB evaluates scripts on the Netty event loop; a long script delays every other request of that loop (see MOR-219 for the thread model). (3) GraalJS community has no memory limit: a script can fill the heap; only string length and the conversion and emit budgets bound it. (4) $function and $accumulator in the map form are not supported in aggregations over the wire; Expr.function built in Java is. (5) The engine starts cold on the first script (about 0.5 s) and the time limit includes it.

Acceptance:

- Each of the five points is either implemented with a test and a measurement or split into its own task with a reason

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/JsSandbox.java

Ticket: GitHub #550

### MOR-221 Server-side JavaScript: small differences to mongod left after #550

Status **open**, priority 3, type defect, effort S

Found in the reviews of GitHub #550, none of them a regression against 6.x. (1) The fallback that compiles a $where text as a function body fires on any SyntaxError whose message contains "return", also one thrown at run time, so such a script runs twice and answers false instead of an error; ";;;;" is accepted here and refused by mongod (139). (2) maxTimeMS 1.5 is accepted (mongod: code 9), a string throws a RuntimeException (mongod: code 14); Query passes a user-supplied maxTimeMS option through unchecked (Query.java, about line 745). (3) The ObjectId shim has no getTimestamp(). (4) A script that catches the call depth refusal sees the host class name in String(e). (5) The host-side backstop of the mapReduce emit budget can refuse a run with many empty strings with a misleading message ("array length 80 exceeds the remaining conversion limit of 19 bytes"); Map and Set contents, proxies with empty ownKeys and extra properties on an ObjectId are not counted by the emit budget. (6) Call depth: mongod runs r(1000), the limit here is 300. (7) An empty collection with a $where syntax error answers 139 here and 6108306 on mongod. (8) The command name is matched as "mapReduce" only, not "mapreduce".

Acceptance:

- Each point has a parity row in WhereBoundedTest, MapReduceSandboxTest or JsSandboxLimitsTest that runs on mongod and the in-memory driver, or a line in docs/inmemory-driver.md saying why it differs

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/JsSandbox.java

Ticket: GitHub #550

### MOR-222 Tests: election tests still use fixed ports

Status **open**, priority 3, type infrastructure, effort S

Left over by MOR-213, which moved the port helpers to TestPorts but not port numbers written as literals. PriorityTakeoverTest (27110-27112) and MultiNodeElectionTest (27100-27102) start real nodes on them; LeadershipEpochGuardTest (27201-27203), PoppyDBCLIElectionPersistenceTest (27391-27394), FailoverTests (16016-16018) and LocalRsWriteProbe (16116-16119) name fixed ports and have to be checked. On 2026-12-27 a mongod started by hand on 27110 broke PriorityTakeoverTest.testOriginalPrimaryReclaimsLeadershipAfterRestart in a full run (BindException); the repeat was green. Also five morphium-core tests use a closed ServerSocket(0) as a dead port, and SingleMongoConnectDriverDeadStateTest rebinds one.

Acceptance:

- No test in poppydb binds a port that is written as a literal; all take it from TestPorts

Source: poppydb/src/test/java/de/caluga/test/poppydb/election/PriorityTakeoverTest.java, poppydb/src/test/java/de/caluga/test/poppydb/election/MultiNodeElectionTest.java, poppydb/src/test/java/de/caluga/poppydb/TestPorts.java

### MOR-223 Wire protocol: small leftovers of the nesting limit

Status **done**, priority 3, type cleanup, effort S

Left open by GitHub #585. (1) OpQuery.parsePayload checks lengths against the size of the byte array instead of the size of the message. (2) A message that cannot be decompressed gets no answer from the PoppyDB decoder. (3) A refused insert or upsert may leave a new empty collection behind.

Evidence: Point 1: MessageBoundsTest, lengths are checked against the message. Point 2: WireRobustnessE2ETest, answered with 17. Point 3: RefusedWriteCollectionTest and WireRobustnessE2ETest.aRefusedInsertCreatesNoCollection; an upsert that fails after the command was accepted still creates the collection, as on mongod.

Acceptance:

- Each point is fixed with a test, or a comment in the code says why it stays

Source: morphium-core/src/main/java/de/caluga/morphium/driver/wireprotocol/OpQuery.java, poppydb/src/main/java/de/caluga/poppydb/netty/MongoWireProtocolDecoder.java

Ticket: GitHub #585

Commits: ff9362c84, 092490e45

### MOR-224 Eight PoppyDB test classes are disabled as flaky and run in no full run; two of them fail when they are run

Status **done**, priority 1, type defect, effort L

Found on 2026-12-27 while GitHub #574 was implemented. PoppyDBTest, CommandSemanticsTest, CursorLifecycleTest, PoppyDBTlsTest, ServerCompressionTest, InitialSyncTest, ReplicationResumeTest and ReplicationStatsTest carry @Disabled("... flaky under parallel test runs"), so neither the test runner nor GitHub runs them. Forced to run, ReplicationResumeTest and ReplicationStatsTest fail with 4 errors (MorphiumWriteStateUnknown on an insert), also on 5c2dbd9ac, so this is not caused by #574. NOT established: whether the tests are out of date or the replication has a defect. The reason given for disabling them may be gone since MOR-213 (ports from TestPorts).

Evidence: The 4 errors came from the tests: they wrote with a write concern that a partitioned set can not confirm. The partition tests write with w:1 now (PrimaryAckedObject), CommandSemanticsTest waits for the first sync and sends $readPreference. One failure under load was a defect of the product, fixed as GitHub #597. Full run on 0993d4d8d on 2026-12-28: all eight classes ran in the PoppyDB module stage (44 tests, 0 failures, 0 skipped), module 1092 tests, 0 failures, 2 skipped; InMem 537, MongoDB 399 and 399, PoppyDB 395 and 395 classes, extension modules 139, 0 failures, 0 flaky.

Acceptance:

- The cause of the 4 errors in ReplicationResumeTest and ReplicationStatsTest is named and fixed, in the product or in the test
- All eight classes run in the PoppyDB module stage of the full run, or a class is deleted with the name of the test that covers the same behaviour

Source: poppydb/src/test/java/de/caluga/poppydb/ReplicationResumeTest.java, poppydb/src/test/java/de/caluga/poppydb/ReplicationStatsTest.java, poppydb/src/test/java/de/caluga/poppydb/InitialSyncTest.java, poppydb/src/test/java/de/caluga/test/poppydb/PoppyDBTest.java, poppydb/src/test/java/de/caluga/test/poppydb/CommandSemanticsTest.java, poppydb/src/test/java/de/caluga/test/poppydb/CursorLifecycleTest.java, poppydb/src/test/java/de/caluga/test/poppydb/PoppyDBTlsTest.java, poppydb/src/test/java/de/caluga/test/poppydb/ServerCompressionTest.java

Commits: ced9ff21b, 024cb7688

### MOR-225 No build checks that a Quarkus application with morphium still builds as a native image

Status **done**, priority 2, type infrastructure, effort M

GitHub #612 and #613 were found by hand on 2026-12-29: every test was green while the native build failed and all processes of one image created the same ids. A native build of a small application (quarkus-morphium, one entity) takes about 2 minutes on gandalf. An application that adds GraalJS or zstd-jni to a native image was never tested.

Evidence: scripts/native/check-native-image.sh builds quarkus-morphium/native-smoke (one entity, InMemoryDriver) as a native image in the Mandrel builder container (jdk-25: Quarkus 4.0.1 asks for Mandrel 25.0.4; jdk-21 is refused), starts it twice and fails if it does not start, does not store and find its entity, or if two processes create ids that differ in the time only. Green on the current code (image build 7 to 9 minutes on an arm64 laptop in Docker). Red on the MorphiumId from before the fix of #612 (4d3e9fdc0^): FAILED, ids 85b4810001daf4a5 to a9 created by both processes. A first version compared whole ids and stayed green on the old code (the time differs between two starts): found by this red run and corrected. Workflow .github/workflows/native-image.yml: weekly, for a tag v*, by hand, and for a pull request that touches the extension, the script, MorphiumId, Compressors, ZstdCodec or JsSandbox; not run on GitHub yet. GraalJS and zstd-jni, tried with --graaljs and --zstd and written down in docs/howtos/native-image.md: zstd-jni builds but fails at first use with UnsatisfiedLinkError (Zstd.compressBound), GraalJS does not build with Mandrel (Unknown name in option specification: macro:truffle-svm); not tried with a GraalVM that has Truffle. zstd-jni is MOR-230.

Acceptance:

- A scheduled or release build creates the native image of a small application, starts it twice, and fails if it does not start or if both processes create the same ids
- It is written down whether GraalJS and zstd-jni work in a native image

Source: quarkus-morphium/deployment/src/main/java/de/caluga/morphium/quarkus/deployment/MorphiumProcessor.java, morphium-core/src/main/java/de/caluga/morphium/driver/MorphiumId.java

Commits: dc8bda1a0

### MOR-226 DumpGuardTest fails under load: it looks for a gap between two dumps that does not exist

Status **done**, priority 1, type defect, effort S

Failed once in the full run 2026-12-30-144949 (scheduledDumpIsSkippedWhileAManualDumpRuns: 91 dumps started, 90 finished). The test runs the dump scheduler every 100 ms and then polled every 50 ms for a moment without a running dump. When a dump takes longer than the interval, scheduleAtFixedRate starts the next one at once, so such a moment is practically never seen. No defect of the product: the guard worked, every dump completed.

Evidence: ['With 150 ms added to every dump the old test fails with the message of the full run (52 started, 51 finished, 21.4 s), the new one passes in 2.5 s; without the delay all 6 tests of the class pass in 3.4 s']

Acceptance:

- The test passes when every dump is slowed down to more than the scheduler interval

Source: poppydb/src/test/java/de/caluga/poppydb/DumpGuardTest.java

Commits: 4a193c84b

### MOR-227 JDQL: >, >=, < and <= with the literal true compare with null

Status **done**, priority 2, type defect, effort S

JdqlParser gives the literal true to a condition as cond.literal() (Boolean.TRUE) and no valueRef. JdqlMethodBridge.applyCondition uses cond.literal() for EQ and NE only; GT, GTE, LT and LTE read the value from resolveValue(cond.valueRef(), ...), which is null for the literal true, so WHERE name >= true is {name: {$gte: null}}: it matches the documents whose field is null. Found by the version differential (MOR-175): WHERE name >= true, WHERE status >= true and WHERE created >= true answer j5, the document with null fields, where 6.3.17 answered nothing and mongod answers nothing for a string, enum or date field against true (executed on mongo:8: name >= true, created >= true answer no document; {name: {$gte: null}} answers the documents with a null or missing name). The answer is silent, which is worse than the refusal of MOR-174. Decide with MOR-174: take the literal for the ordering operators too, or refuse a boolean there.

Evidence: JdqlBooleanLiteralTest (5 tests) is red on the unfixed code (3 failures, 2 errors: x >= true matched the null rows, IN (true) and BETWEEN false AND true refused as a bare name) and green with the fix; 175 tests of the jakarta data module green on the InMemoryDriver. scripts/compat/version-differential.sh v6.3.17 --mongo: 331 differences, 331 with a reason, 0 UNREVIEWED, 0 NOT ACCEPTED, exit 0 (before: 18 rows that differed after the fix, all decided in accepted-differences.tsv). mongod answers for a boolean operand executed on mongo:8: a string or date field answers nothing for >, >=, <, <= and = true. LIKE true was left as 6.3.17 had it: the text true is the pattern, as for the parameter.

Acceptance:

- WHERE name >= true on a string field answers no row, as mongod does, or is refused with a message that names the operand
- The three NOT ACCEPTED rows of the version differential are removed from accepted-differences.tsv

Depends on: MOR-174

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java, scripts/compat/accepted-differences.tsv

Commits: 057570952

### MOR-228 InMemoryDriver expressions: $add with a null operand and $arrayElemAt with a negative index

Status **done**, priority 3, type defect, effort S

Found by the probe of MOR-155. {$add: [1, null]} answers null on mongod and 1.0 on the InMemoryDriver (the null is logged as Cannot evaluate and skipped). {$arrayElemAt: [[1, 2], -1]} answers 2 on mongod (a negative index counts from the end) and fails on the InMemoryDriver with Index -1 out of bounds. Probably more operators skip a null where mongod answers null: check the arithmetic operators in Expr.java.

Evidence: ExprNullOperandParityTest and ExprElementsAndElemAtParityTest (red before: Java exceptions, 1.0 for $add with null), MongoDB 9.0.4, InMemoryDriver and PoppyDB, 31 tests with TimestampAndDateParityTest, 0 failures on each; in-memory run of the aggregation, expression, query and change stream classes 1470 tests, 0 failures, 17 skipped.

Acceptance:

- One parity test per operator, green on the InMemoryDriver and on MongoDB

Depends on: MOR-155

Source: morphium-core/src/main/java/de/caluga/morphium/aggregation/Expr.java

Commits: ff2e7ba1a

### MOR-229 InMemoryDriver: _id with an operator map ($in, $eq, a range) is a collection scan when only the _id index exists

Status **done**, priority 3, type implementation, effort S

Left open by MOR-161. planQuery() uses the _id index for a plain top level _id equality only; an operator map or a list keeps scanning, because with one plannable index the candidates would come in index order and not in the order of the collection. Measured on the InMemoryDriver at 40000 documents: {_id: {$in: [one id]}} 549 us per call against 11 us for {_id: id}. mongod answers an _id $in in the order of the index. Decide the order (index order like mongod, or the order of the collection) and then plan $in, $eq and a range on _id.

Evidence: MixedTypeSortParityTest and InMemIdIndexOnlyLookupTest, green on mongod 9.0.4 and the InMemoryDriver. Decided: $ne and $nin keep the scan, so their order without a sort can differ from mongod.

Acceptance:

- {_id: {$in: [ids]}} does not grow with the size of the collection, and the order of the answer is pinned by a test on the InMemoryDriver and on MongoDB

Depends on: MOR-161

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

Commits: bbaafb96e

### MOR-230 Native image: zstd-jni builds but cannot be used (UnsatisfiedLinkError at the first call)

Status **done**, priority 3, type defect, effort M

Found by MOR-225. A Quarkus native image with zstd-jni on the class path builds, and Compressors.requireAvailable(COMPRESSOR_ZSTD) fails at run time with UnsatisfiedLinkError: com.github.luben.zstd.Zstd.compressBound(J)J: the native library of zstd-jni is not in the image and the JNI methods are not registered. Reproduce: scripts/native/check-native-image.sh --zstd. compressionType ZSTD on a wire driver is unusable in a native image until the extension registers the resource of the library and the JNI access of the zstd classes (or the build says so).

Evidence: Native runs on aarch64: red before (UnsatisfiedLinkError), green with zstd-jni 1.5.7-6 and 1.5.7-16, the plain variant green; JVM tests runtime 88 and deployment 66 without failure. amd64 is covered by the workflow only; zstd-jni from 1.5.7-18 on is not supported, the native build warns.

Acceptance:

- scripts/native/check-native-image.sh --zstd is green, and the matrix of .github/workflows/native-image.yml has the variant
- Or the extension fails the build with a message that names zstd-jni when it is on the class path of a native build

Depends on: MOR-225

Source: quarkus-morphium/deployment/src/main/java/de/caluga/morphium/quarkus/deployment/MorphiumProcessor.java, morphium-core/src/main/java/de/caluga/morphium/driver/wireprotocol/Compressors.java

Commits: 92c037ab1

### MOR-231 Tests: replace the remaining sleep and assert pairs with condition waits

Status **open**, priority 3, type cleanup, effort M

Moved from GitHub #292 (closed, internal work). Done there: the files with the most hits, and all 1114 bare assert statements are JUnit assertions. Left: the long tail. 183 test files of morphium-core still contain Thread.sleep (2026-12-30); many of them are needed (TTL, pause semantics, negative windows, throughput) and have to stay. #292 has worked examples of the target shape.

Acceptance:

- No test sleeps for a fixed time and then asserts a state that TestUtils.waitForConditionToBecomeTrue could wait for; a sleep that has to stay says why

### MOR-232 Tests: invariant harness for change streams and replication under load instead of counting assertions

Status **open**, priority 2, type infrastructure, effort L

Moved from GitHub #324 (closed, internal work; it has the full analysis). The change stream tests use 100 to 500 events with a callback that consumes at once, so the queue of a cursor stays empty, and they count events: a lost event plus a duplicate passes. The tests that found such bugs by hand are tagged manual and never run. scripts/chaos/poppy-chaos.sh exists, the harness for the suite does not.

Acceptance:

- A ledger of sequence numbers in the tests names lost, repeated and reordered events, and a test with more than 100 queued events between two getMore calls uses it in the normal suite

### MOR-233 One place that formats and parses the change stream resume token

Status **open**, priority 3, type cleanup, effort S

Moved from GitHub #351 (closed, internal work). The format (%016x of the sequence) is written at four places (InMemoryDriver, ReplicationManager, MessagingOptimizer, MongoCommandHandler) and parsed at three (InMemoryDriver, MongoCommandHandler, WatchCursorManager). No change of behaviour: the format is on the wire. The parsers differ on purpose for a token that cannot be read (failure in the InMemoryDriver, increment 0 in WatchCursorManager), so the utility needs both forms.

Acceptance:

- All call sites use one utility, and the token on the wire is unchanged

### MOR-234 InMemoryDriver: the insert and the replace path store the same document with another field order

Status **open**, priority 3, type defect, effort S

Moved from GitHub #353 (closed). Two members of a PoppyDB replica set can hold the same document with another order of its fields, depending on the path that wrote it (insert, or the replacing upsert of the replication). dbHash does not depend on the order since 3b39901fe, but a client can see it, and the next comparison byte by byte would fail.

Acceptance:

- A replicated document has the field order of the primary, or docs/howtos/inmemory-driver.md says that the order is not kept

### MOR-235 Decide the stored form of java.sql.Timestamp: a long (mapper) or a BSON date (raw map)

Status **open**, priority 3, type clarification, effort S

Left open by MOR-124. TimestampMapper writes a java.sql.Timestamp as a long, BsonEncoder writes it as a BSON date, both are read now, but a typed filter does not find a raw-written date and a raw filter does not find a mapper-written long. Writing a date would make the ways agree (and allow date sorting, TTL and date operators on the field), but it changes the stored form: existing documents hold a long, which a typed filter on a date would no longer find, so it needs a decision and a migration note (rule 4 of docs/research/value-parity-handover.md). Keeping the long needs the raw side documented only.

Acceptance:

- A decision: write a date, or keep the long; for a date the migration for existing documents is described and the narrowed MOR-124 line of known-gaps.tsv is removed, for the long the difference stays documented

Depends on: MOR-124

Source: morphium-core/src/main/java/de/caluga/morphium/objectmapping/TimestampMapper.java, morphium-core/src/test/resources/value-parity/known-gaps.tsv

### MOR-236 Jakarta Data: @Find/@Delete parameter names and @By with _ do not resolve a path

Status **done**, priority 3, type defect, effort S

Left out of GitHub #695. Derived methods resolve address_City through PropertyResolver; a parameter name or @By value of @Find and @Delete with _ goes to Query.f(), which throws Field not found. Not destructive, the call fails.

Evidence: FindByPathTest: 10 of 12 red before, green after in memory and on mongod 9.0.4; the nameless parameter test of the Quarkus build 2 of 3 red before.

Acceptance:

- @By("address_City") on @Find and @Delete finds the document, in a test on both drivers

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/FindMethodBridge.java

Commits: decbe2749

### MOR-237 JDQL: a path behind a list or map is sent untranslated and finds nothing

Status **done**, priority 3, type defect, effort S

Left out of GitHub #695. Query.f() stops translating names behind a List or Map, so a JDQL path such as items.productName is sent as written although it is stored as items.product_name under camel case translation. Derived methods translate each segment through PropertyResolver; JDQL does not use it for the path yet.

Evidence: JdqlPathTest: 12 of 16 red before, green after in memory and on mongod 9.0.4; QueryExecutorContainerRangeTest covers ranges behind a translated path. An update through a list without a position is refused.

Acceptance:

- A JDQL condition and ORDER BY on a path through a list or map of embedded objects use the stored names, in a test on both drivers

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java, morphium-jakarta-data/src/main/java/de/caluga/morphium/data/PropertyResolver.java

Commits: b552c742e, a80965bd3

### MOR-238 JDQL: refuse a literal that the field can never equal

Status **done**, priority 3, type defect, effort S

Left out of GitHub #695. A string or number literal compared with a Date, Instant, LocalDate, LocalDateTime or UUID field is sent as written and finds nothing, without an error.

Evidence: JdqlLiteralRefusalTest: 12 of 14 red before, green after in memory and on mongod 9.0.4.

Acceptance:

- Such a comparison is refused with a message that names the field and the literal, or converts it

Source: morphium-jakarta-data/src/main/java/de/caluga/morphium/data/JdqlMethodBridge.java

Commits: 7a264ca6a

### MOR-260 InMemoryDriver: the default collation of a collection applies to no query or index

Status **open**, priority 3, type defect, effort M

Found while implementing #697. create with a collation only logs that the validator alone uses it; mongod compares queries, sorts and unique indexes of the collection under it. Doing it for one operator only ($in on _id) would be inconsistent, and a delete of replication by _id under a case insensitive default collation could hit another document than on the primary while unique indexes are binary. Planned for 7.1. Explicit collations are GitHub #709 (7.0); the default collation of a collection needs the indexes of MOR-198 with it.

Acceptance:

- Either queries and unique indexes of a collection with a default collation compare under it, on both drivers, or create refuses the option with a message that says so

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

### MOR-261 InMemoryDriver: $sampleRate is not implemented

Status **open**, priority 3, type implementation, effort S

mongod knows the query operator $sampleRate; the InMemoryDriver and PoppyDB refuse it as an unknown operator. $alwaysTrue and $alwaysFalse were added with #697.

Acceptance:

- $sampleRate is accepted with the value checks of mongod, or a line in docs/inmemory-driver.md keeps it as a known difference

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/FilterSyntax.java

### MOR-270 Ranges on list members and map values of custom mapped types see one stored form only

Status **done**, priority 3, type defect, effort M

Left out of MOR-125. lt, lte, gt and gte on a member of a list, set or array or on a value of a map compare with one form, so a {value: x} element that store() wrote is not found by f("list").gt(x).

Evidence: ContainerRangeQueryTest: 6 of 7 red before, QueryExecutorContainerRangeTest 2 of 2 red before; both green after in memory and on mongod 9.0.4, 16 cells of each value parity matrix changed from not found to found.

Acceptance:

- A range on such a member finds both stored forms, or is refused with a message that says why

Source: morphium-core/src/main/java/de/caluga/morphium/query/StoredForms.java

Commits: 3d1344bd4, 1a660d280

### MOR-271 InMemoryDriver: an update without upsert that matches nothing creates the database

Status **done**, priority 3, type defect, effort S

Seen in the review of MOR-214. mongod creates no database for such an update; the InMemoryDriver does, and an empty database then shows up in listDatabases and in the dumps.

Evidence: Covered by the change for MOR-223: UpdateOnMissingDatabaseTest (update, findAndModify and delete) is green on the InMemoryDriver and MongoDB 9.0.4, and red on the driver as it was before ff9362c84.

Acceptance:

- Such an update leaves listDatabases unchanged, as on mongod

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

Commits: a1a52e6d5

### MOR-273 An @Entity record with an @Id cannot be read back

Status **done**, priority 3, type defect, effort S

Seen while implementing MOR-186: the id block of ObjectMapperImpl.deserialize sets the field of the record by reflection, which fails (could not set field _id).

Evidence: RecordEntityIdTest: 12 of 13 red before, green after in memory and on mongod 9.0.4. Writes that would change the record are refused, write support is GitHub #116.

Acceptance:

- Such a record is stored and read back, or refused when it is stored

Source: morphium-core/src/main/java/de/caluga/morphium/objectmapping/ObjectMapperImpl.java

Commits: 81dc9810a

### MOR-274 InMemoryDriver: explain of a delete, update, findAndModify, distinct, aggregate or mapReduce ignores its filter

Status **done**, priority 3, type defect, effort S

Found by reconciling the open points of #584 with the code: only find and count were planned by InMemoryDriver.runCommand(ExplainCommand), the other wrapped commands answered the plan of an empty query (COLLSCAN, parsedQuery {}) whatever their filter, and a filter mongod refuses was not refused. The other points of the comment thread (invalid filters without a code, capped collection without max, tailable cursor) were already fixed on develop (#697, #675).

Evidence: InMemMongodDifferencesTest (pooled and inmem): red before on the InMemoryDriver (delete, update, findAndModify, distinct, aggregate planned {}), green after; executionStats of the same commands answer; a capped collection without max takes inserts on both drivers.

Acceptance:

- A test compares the parsedQuery of explain for find, delete, update, findAndModify, distinct, aggregate and count with a filter on mongod and the InMemoryDriver

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

Ticket: GitHub #584

Commits: 94b615219

### MOR-275 InMemoryDriver: $unionWith is not executed, and Aggregator.unionWith(Aggregator) names the wrong collection

Status **done**, priority 3, type defect, effort S

The Aggregator API declares unionWith(String) and unionWith(Aggregator), the InMemAggregator executor had no case for the stage (40324). Found on the way: AggregatorImpl.unionWith(Aggregator) and the same method of InMemAggregator wrote the collection of the outer aggregator into the stage, so the union was the collection with itself, on mongod as well.

Evidence: UnionWithParityTest (7 tests, pooled and inmem): 6 of 7 red on the InMemoryDriver before (40324), the builder test red on mongod too (wrong collection); green after on both.

Acceptance:

- unionWith(collection) and unionWith(sub-pipeline) give the same result on mongod and the InMemoryDriver

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemAggregator.java, morphium-core/src/main/java/de/caluga/morphium/aggregation/AggregatorImpl.java

Ticket: GitHub #337

Commits: c56005f57

### MOR-276 InMemoryDriver: pipeline-style updates (u as an array) and findAndModify pipeline; mongod-shaped errors for a wrong update or query

Status **done**, priority 3, type defect, effort M

InMemoryDriver.runCommand(UpdateMongoCommand) refused a u that is not a Map with a raw RuntimeException, so pipeline-style updates (MongoDB 4.2) did not work and a scalar u or q was no mongod-shaped error. FindAndModifyMongoCommand.setPipeline was not read by the InMemoryDriver and went to the wire as a field pipeline, which mongod does not know. Found on the way: $replaceWith of the in-memory aggregation treated a document literal as {newRoot: ...}.

Evidence: PipelineUpdateParityTest (12 tests, pooled and inmem) and FindAndModifyPipelineCommandTest (4 tests): the probe on the unfixed code answered every pipeline and wrong-shape statement with the raw RuntimeException; green on both drivers after.

Acceptance:

- update with u as an array of stages, and findAndModify with a pipeline, give the same documents and the same error codes on mongod and the InMemoryDriver
- a u that is neither document nor array is refused with code 9, a stage that selects with 72, a stage that is no document with 14, a change of _id with 66

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/commands/FindAndModifyMongoCommand.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemAggregator.java

Ticket: GitHub #399

Commits: 2f6327630

### MOR-277 InMemoryDriver: count and countDocuments copy every matching document

Status **done**, priority 3, type defect, effort S

runCommand(CountMongoCommand) was find(...).size(), which deep-copies each match, and an aggregation fed its input with a deep copy of every document selected by the leading $match, also when the next stage only counts. countDocuments of the mongo shell is such a pipeline; on a large collection it ended in an OutOfMemoryError. Scope: the count command and the counting pipelines ($count, $group by a constant with $sum of a number). The streaming source for all other pipelines and the compiled $group spec of #355 are not done.

Evidence: InMemCountWithoutCopyTest (6 tests): 3 red before (600 documents copied for 500 stored, the counts of two commands), 0 copies after; related count and aggregation tests green.

Acceptance:

- count and countDocuments return the same numbers and copy no stored document
- a pipeline that reads the documents is unchanged

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemAggregator.java

Ticket: GitHub #355

Commits: 54a6c1669

### MOR-282 Query.f() drops the segments of a path behind a Java array

Status **done**, priority 2, type defect, effort S

Found by MOR-237. f("parts.name") on a field declared as an array sent a condition on parts, so a query or delete matched other documents than asked for. Behind a List the rest of the path was kept.

Evidence: QueryArrayPathTest: red before in memory and on mongod 9.0.4, green after on both.

Acceptance:

- A path behind an array field is sent like one behind a List

Source: morphium-core/src/main/java/de/caluga/morphium/query/Query.java

Commits: 9f9b87f44

### MOR-283 InMemoryDriver: small differences of updates to mongod, found by comparing 105 probes

Status **open**, priority 3, type defect, effort M

Found while reviewing #704 to #707 against mongod 9.0.4. (1) The change event of an operator update that sets a new document names its leaves (e.x, e.l.0) instead of the field e; messaging uses this path. (2) $setField is not implemented in the aggregation. (3) Constants c without a pipeline are ignored, mongod answers 51198. (4) A replacement by an identical document counts nModified 0 and sends no event, mongod 9 counts 1 and sends replace. (5) An upsert by replacement can store _id behind other fields. (6) An unknown field in an operation of the bulkWrite command is ignored, mongod answers 40415 (the other gaps of bulkWrite are GitHub #711).

Acceptance:

- Each point answers like mongod in a parity test, or is documented as a difference

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java

### MOR-278 PoppyDB: result ledger (lsid, txnNumber) -> reply, a retryable write runs once

Status **done**, priority 3, type implementation, effort M

Server half of phase 2 of #293. RetryableWriteLedger keeps the latest transaction number and reply per session (timeout 30 minutes, at most 10000 sessions, 225 for a lower number, a duplicate of a running write waits for it). MongoCommandHandler consults it before a retryable write runs and stores the reply in sendResponse; hello says retryableWrites primary-only. Not replicated.

Evidence: RetryableWriteLedgerTest (10 tests) and RetryableWritesWireTest (8 tests over raw OP_MSG): 6 of 8 wire tests red before (counter 3 instead of 2, 12 instead of 11, no 225), green after; HelloCapabilitiesTest updated.

Acceptance:

- the same (lsid, txnNumber) sent twice, also on another connection, is applied once and answered the same
- multi updates, delete with limit 0, unacknowledged writes and writes without a session are not deduplicated

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/RetryableWriteLedger.java, poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java

Ticket: GitHub #568

Commits: 90e5c147c, 5f8a4fd5b

### MOR-279 Retryable writes, client half: lsid pool, txnNumber on single-document writes, one retry after a lost reply

Status **done**, priority 1, type implementation, effort L

The driver sends lsid and an increasing txnNumber with insert, update of one document, delete with limit 1 and findAndModify (not multi, not unacknowledged, not mixed batches), retries on the re-resolved primary also after a lost reply, and keeps MorphiumWriteStateUnknownException for servers without sessions and for writes that cannot be retried. Tests: a connection cut after the server applied an insert, on PoppyDB and on a MongoDB replica set with a step-down; retryWrites=false stays one attempt.

Evidence: RetryableWriteStubServerTest (44), RetryableSessionsTest (4), RetryableWriteAfterLostReplyTest (4); RetryableWriteProxyTest (18) green against a one-node replica set of MongoDB 9.0.4 and against PoppyDB, red with the repetition switched off; RetryableWriteStepDownTest: 3 step-downs, 198 lost replies, 198 repetitions, 0 unknown, counters right; primary killed under load (16 writers, MongoDB, two runs): 0 unknown, before 16 and 17. Cost on PoppyDB: 5 percent with one thread, below 3 percent with 20; on MongoDB not measurable.

Acceptance:

- a connection cut after the server applied an insert gives one document and a normal reply; the same for inc
- retryWrites=false still means one attempt

Depends on: MOR-278

Ticket: GitHub #568

Commits: bde4e5a2a, 8afb29d2a, b26321545

### MOR-284 InMemoryDriver: an aggregation that starts with $group copies the whole collection first

Status **done**, priority 3, type defect, effort M

The input of a pipeline was a deep copy of every document the leading $match selects. A $group as first stage only reads them and returns new documents, so it runs over the stored documents under the read lock and only its result is copied before the lock is given back. Not done: the other stages as first stage (they change their input), compiling the $group spec once (problem 2 of the issue).

Evidence: InMemGroupWithoutCopyTest (8 tests): 2 red before (500 copies for 500 stored documents), at most 5 after; 6 guards (equality with the copying path, stored documents unchanged, results not aliased, error of the stage) green before and after; the aggregation tests of the module (834) green.

Acceptance:

- a pipeline that starts with $group copies the groups, not the documents
- the answers, the form of _id and the stored documents are the same as with the copying path

Source: morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemoryDriver.java, morphium-core/src/main/java/de/caluga/morphium/driver/inmem/InMemAggregator.java

Ticket: GitHub #355

Commits: d787cc83e

