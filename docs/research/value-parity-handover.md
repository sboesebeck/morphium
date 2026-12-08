# Value parity: handover of the findings to the ledger (MOR-122 to MOR-149)

This page turns the findings of [value-parity-and-tightening-options.md](value-parity-and-tightening-options.md) ("the note") into work that can be picked up one task at a time.
The ledger entry is the contract (description, acceptance); the brief here adds what somebody who was not there needs: the evidence with input and output, where the code is, a
direction, the traps and how to verify. Line numbers are those of commit `6217204a9` (branch `test/value-parity-matrix`, which contains MOR-120 and MOR-121).

Marks: **[X]** executed against `mongo:8` (server 8.3.13, PooledDriver, standalone) and the InMemoryDriver unless a line says otherwise; **[R]** read, not executed.

## 1. Rules for every task

1. **Base.** Branch from `test/value-parity-matrix` until it is merged, then from `release/7.x`. One task, one branch, one pull request. Do not change another task's branch.
2. **A green run on the InMemoryDriver is no evidence for a stored form** (#336). Every task that touches a value, a filter or a driver is verified on a real MongoDB too:

   ```bash
   docker run -d --rm --name <your-name> -p <port>:27017 mongo:8        # your own container, stop it at the end
   mvn -o -pl morphium-core test -Dtest='<Classes>' -Dmorphium.driver=pooled,inmem -Dmorphium.uri=mongodb://localhost:<port>/<db> > /tmp/run.log 2>&1
   grep -E 'Tests run:.* - in |BUILD' /tmp/run.log
   MORPHIUM_TEST_MONGO=localhost:<port> mvn -o -pl morphium-core,morphium-jakarta-data test -Dtest='<Classes>' > /tmp/run-jd.log 2>&1      # Jakarta Data module
   ```

   Write the Maven output to a file and read it with `grep`; a `mvn ... | head` in one command is blocked by a hook. Do not run `mvn install` (it overwrites the local repository).
   Without `-Dmorphium.uri` the classes that extend `MultiDriverTestBase` run on the InMemoryDriver only (`MultiDriverTestBase.java:374`).
3. **The matrix decides.** `ValueParityMatrixTest` (MOR-121, see "The value parity matrix" in `DEVELOPMENT_README.md`) pins every cell in
   `morphium-core/src/test/resources/value-parity/expectations-<driver>.tsv` and explains every wrong cell by a line of `known-gaps.tsv` that names a ledger task. A fix moves cells:
   copy `morphium-core/target/value-parity/<driver>.tsv` over the expectation **for both drivers**, remove or narrow the gap line, and show the moved cells in the pull request.
   Several tasks edit these three files; after a rebase regenerate them, do not merge them by hand. Baseline on `6217204a9`: 2 matrix tests and 32 tests of
   `RawJavaTimeFollowsMapperTest` green on both drivers, 46 seconds including the Maven start [X].
4. **A change of a stored form or of what is accepted is a behaviour change**: an entry under "Changed" in `CHANGELOG.md` and a line on `docs/howtos/migration-v6-to-v7.md`. A pull
   request that refuses an input that was accepted lists "accepted before, refused now" in its description.
5. **Contract.** `docs/howtos/update-pitfalls.md` (section 1: raw commands stay raw, except `java.time` with the setting) and `docs/research/serialisation-decision.md` are the
   contract of the write paths. A task that changes it changes those pages in the same pull request. Do not teach the driver layer the entity model (option C of the decision note).
6. **Clarification tasks** (MOR-138, MOR-140, MOR-141) are decisions of the maintainers. Prepare them (options, evidence, recommendation, in the task or in
   `docs/research/plan-mor-NNN.md`), do not take them. The tasks that depend on them stay untouched until the decision is recorded in the ledger.
7. **Close** a task as the `ledger` skill says: `status: done`, `evidence` with what ran on which driver and what was not covered, `commits`. English everywhere. No names of
   customers or internal projects; an application is "an application".
8. **Probes.** The throwaway probes of the note (`ValuePathProbeTest`, `SemanticsProbeTest`, `VpJakartaDataProbeTest`, `VpJdqlCorpusTest`, `VpCompatTest`, `VpHandoverChecksTest`)
   are untracked files of the worktree in which the note was written and may be absent from your checkout. Every brief is written so that the reproduction can be rebuilt without them.

## 2. Finding to task

| Finding of the note | Task | State |
|---|---|---|
| G1 `java.time` in raw maps with the setting | MOR-120 | done on `feat/raw-java-time-follows-mapper`, PR #533 |
| D1 raw aggregate switches the rule off (InMemoryDriver) | MOR-120, commit `a9121e8ba` | fixed |
| D1, the shared driver variant | **MOR-128** | open, now executed |
| G2, G3 enum ordinal and `toString()` | MOR-123 | open |
| G4 `BigDecimal` | MOR-122, decision **MOR-140** | open |
| G5 `java.sql.Timestamp` | MOR-124 | open |
| G6, G7 values in a list and in a `Map<String, Object>` | MOR-125 | open |
| list element without `class_name` reads back as a `Map` (section 4.5 of the note) | **MOR-134** | open |
| `@Embedded` equality, `BigInteger`, `Calendar` | MOR-126 | open |
| `Optional` | **MOR-147** | open |
| G8 fail-open: `countAll()` | **MOR-139**, decision **MOR-138** | open |
| G8 fail-open: `findOneAndDelete()`, and new: the one-argument `findOneAndUpdate(Map)` | **MOR-129** | open |
| G9 InMemoryDriver comparison: `byte[]` | **MOR-137** | open |
| G9 sub-document key order, ranges | **MOR-142** | open |
| G9 Decimal128 against double | **MOR-143** | open |
| new: a String filter matches an ObjectId on the InMemoryDriver | **MOR-144** | open |
| #336 stored form of the InMemoryDriver (option C) | MOR-127, decision **MOR-141** | open |
| G10 derived query, String for a `MorphiumId` field | **MOR-132** | open |
| G11 JDQL bare enum constant | MOR-119, PR #532 | in review |
| G11 `WHERE name = PENDING` stays refused | documented by PR #532 on the migration page; first accepted difference of **MOR-135** | no task of its own |
| G12 migration page: "An Instant is a BSON date"; `Short`; `BigDecimal` | **MOR-130** | open |
| G13 regular expression flags | **MOR-133** | open |
| G14 `uuidRepresentation` has no effect | **MOR-148** | open, read only so far |
| Option A matrix | MOR-121 | done |
| Option A for Jakarta Data | **MOR-136** | open |
| Option A for the ways MOR-121 leaves out | **MOR-146** | open |
| Option J real MongoDB in CI | **MOR-131** | open |
| Option F version differential | **MOR-135** | open |
| Option H one value codec | **MOR-149** | plan only |
| Mutation M10 (`Set` and array in a raw map are not tested) | **MOR-145** | open |
| Options B, E, G | folded into MOR-121 and MOR-135, see the note | none |

## 3. Order

- **First, they guard or unblock the rest:** MOR-128 (belongs to PR #533, before it is merged), MOR-129, MOR-130, MOR-131.
- **Second, independent of each other:** MOR-132, MOR-133, MOR-134, MOR-137, MOR-123, MOR-124, MOR-135, MOR-136.
- **Decisions to prepare in parallel:** MOR-138, MOR-140, MOR-141. Then MOR-139, MOR-122, MOR-127.
- **Later:** MOR-125, MOR-126, MOR-142 to MOR-149.

Files that several tasks touch, so do not run these in parallel without agreeing who rebases: `BsonEncoder.java` (MOR-123, MOR-133, MOR-148), `QueryHelper.java` (MOR-137, MOR-142,
MOR-143, MOR-144, MOR-133), `ObjectMapperImpl.java` (MOR-134, MOR-125, MOR-126, MOR-147), `Query.java` (MOR-129, MOR-139), the three matrix files (almost all).

## 4. Briefs

Paths are relative to the repository; `core/` stands for `morphium-core/src/main/java/de/caluga/morphium/` and `jd/` for `morphium-jakarta-data/src/main/java/de/caluga/morphium/data/`.

### MOR-128 `java.time` in raw maps: on a shared driver the instance created last decides

- **Evidence [X], both drivers.** Instance A (`useBsonDateForJavaTime = true`, `driverSettings().setSharedConnectionPool(true)`, or `setInMemorySharedDatabases(true)` for the
  InMemoryDriver): a raw `InsertMongoCommand` with `{at: Instant}` stores a `Date`. Create instance B on the same hosts and database with the flag off;
  `A.getDriver() == B.getDriver()` is `true`. The same insert through A now stores the legacy sub-document (wire) or the `Instant` object (InMemoryDriver), and
  `A.getDriver().isJavaTimeAsBsonDate()` is `false`.
- **Where.** `core/Morphium.java:451` replaces the supplier of the driver at every initialisation; shared drivers: `core/Morphium.java:347-372`. `a9121e8ba` saved and restored the
  supplier only around the internal instance of `InMemoryDriver.getAggregationMorphium` (`core/driver/inmem/InMemoryDriver.java:811-824`).
- **Direction.** A raw command is built by the caller from a connection (`new InsertMongoCommand(m.getDriver().getPrimaryConnection(null))`), so the command does not know its
  `Morphium`. Either the second instance must not silently replace the supplier (refuse an instance whose setting differs from the one the shared driver already follows, with a message
  that names the setting), or the setting travels with the connection that an instance hands out. Decide and write the reason into `docs/research/serialisation-decision.md`.
- **Traps.** The supplier is `() -> getConfig() != null && ...`: check what the driver answers after the instance that set it was closed while another one still uses the driver.
  The InMemoryDriver has a reference count for shared instances (`core/Morphium.java:3209`).
- **Verify.** A test next to `RawJavaTimeFollowsMapperTest` with two instances per driver, same setting and different setting, and one of them closed.

### MOR-129 `findOneAndUpdate(Map)` with one argument and `findOneAndDelete()` swallow a failed command

- **Evidence [X], both drivers.** Entity with a String field `name`: `query.f("_id").eq(id).findOneAndUpdate(Map.of("$inc", Map.of("name", 1)))` returns `null`. The three-argument
  overload and the builder throw `MorphiumDriverException` (mongod: code 14, "Cannot apply $inc to a value of non-numeric type"). `findOneAndDelete()` with a filter value the wire
  encoder refuses (an `Optional`) returns `null` where `get()` throws.
- **Where.** `core/query/Query.java:533-535` (`log.error("Error", e)`) and `:385-386` (`log.error("Error while talking to mongo", e)`). `CHANGELOG.md:120` and `:449` call the first
  "the legacy one-argument overload". MOR-059 and MOR-065 made the other update and delete paths raise.
- **Direction.** Let the exception out as the three-argument overload does (`Query.java:758` and around). Release the connection as today.
- **Traps.** It is a tightening: search the repository for callers of the one-argument overload and of `findOneAndDelete()` that treat `null` as "nothing matched" (messaging,
  `quarkus-morphium`, `morphium-jakarta-data`), and list them in the pull request. `countAll()` is a read and belongs to MOR-139.
- **Verify.** A test on both drivers for both methods; the suites of messaging and of the Jakarta Data module.

### MOR-130 Migration page 6 to 7: three statements that do not hold

- **Evidence [X].** (1) `docs/howtos/migration-v6-to-v7.md:72` "An `Instant` is a BSON date" and `:126` "Delete `Date.from(...)`" hold with `useBsonDateForJavaTime = true` only.
  Default configuration, `Instant` field `at`: `set("at", Date.from(i))` stores a BSON date, `set("at", i)` the sub-document; `f("at").eq(i)` and `f("at").lte(i.plusSeconds(60))`
  find only the second document; both read back. (2) `:92` says "Nothing to do" for `short`: a document that 6.3.17 stored holds `{_b64data: ...}`, is read by 7.x, and is not found by
  `f("sh").eq((short) 7)`. (3) `BigDecimal`: `findOneAndUpdate(Map)` of 6.3.17 stored a Decimal128 (exact), 7.x stores a double on the same call (`CHANGELOG.md`, "`BigDecimal` is written as a double"); the old
  document is not found by `f("bd").eq(new BigDecimal("12.34"))`, and 12.34 reads back as 12.339999999999999857891452847979962825775146484375.
- **Direction.** Say what each path writes with the setting off and on, what to do with documents that a `Date.from` workaround wrote, that old `short` documents have to be stored
  again to be found or sorted, and what changed for `BigDecimal` (link MOR-122). Check whether the behaviour changes of MOR-053 and MOR-099 need a line (the survey found none); the
  JDQL operand paragraph comes with PR #532, do not write it twice.
- **Verify.** Documentation only. Every sentence that states a stored form is backed by a matrix cell or by a line of this brief.

### MOR-131 CI runs the value tests against a real MongoDB

- **Evidence.** `.github/workflows/build.yml:48` runs `mvn -B verify` without a MongoDB [R]. Mutations of the note: a drift of the legacy sub-document in `BsonEncoder` is caught on
  the wire driver only, and "the wire driver does not normalise" is caught by one test instead of eleven without it [X].
- **Direction.** A `services:` container `mongo:8` and one more step after the build:
  `mvn -B -pl morphium-core test -Dtest='ValueParityMatrixTest,RawJavaTimeFollowsMapperTest,UpdateValueShapeParityTest,JavaTimeBsonDateOptInFormatTest,CustomMapperUpdateShapeTest,JavaTimeInUpdateDocumentTest,EnumStorageTest' -Dmorphium.driver=pooled -Dmorphium.uri=mongodb://localhost:27017/ci_value_parity`,
  and the Jakarta Data classes that read `MORPHIUM_TEST_MONGO` with that variable set for that step only.
- **Traps.** `MultiDriverTestBase.isExternalEnabled()` also reads the environment variables `MONGODB_URI` and `MORPHIUM_URI`: do not export them for the job, or the whole
  `mvn verify` changes its drivers. Give the URI to the extra step only.
- **Verify.** A run of the workflow on the pull request; a deliberately wrong line in `expectations-PooledDriver.tsv` turns the new step red (show it, then revert).

### MOR-132 Derived query: a String for a `MorphiumId` field finds nothing on MongoDB

- **Evidence [X].** Entity with `MorphiumId owner`, stored. Argument `"64f0000000000000000000ab"` (the String form): `f("owner").eq(string)` 1, JDQL `WHERE owner = ?1` 1,
  derived `QueryExecutor.execute` with `Condition("owner", EQ, 0)` **0** on mongo:8. InMemoryDriver: 1, 1, 1 (it hides it, MOR-144).
- **Where.** `jd/QueryExecutor.java:398-405` (`mapValue` knows no field); the conversion the other two ways use: `core/query/MongoFieldImpl.java:163-169`.
- **Direction.** Convert by the declared type of the field in `QueryExecutor`, for the single value and for every element of `IN`/`NIN`, both directions as `checkValue` does.
- **Verify.** A test in the Jakarta Data module that runs with `MORPHIUM_TEST_MONGO`; state in the evidence that the InMemoryDriver run alone proves nothing here.

### MOR-133 Regular expression flags are lost

- **Evidence [X].** Document `{txt: "x\nab"}`: raw filter `{txt: Pattern.compile("^AB", CASE_INSENSITIVE | MULTILINE)}` 0 hits, `{txt: {$regex: "^AB", $options: "im"}}` 1 (both
  drivers). Document `"a\nb"`: `f("name").matches(Pattern.compile("a.b", DOTALL))` 0 on both; the raw `Pattern` with `DOTALL` 1 on mongo:8, 0 on the InMemoryDriver.
- **Where.** `core/driver/bson/BsonEncoder.java:329-345` writes at most one flag (an `else if` chain). `core/query/MongoFieldImpl.java:226-236` (`buildPatternOptions`) knows `i` and
  `m`. `core/driver/bson/BsonDecoder.java:160-180` reads `i`, `m`, `l`, `s`, `u`. InMemoryDriver: `core/driver/inmem/QueryHelper.java:3161`, `:3228`.
- **Direction.** One mapping Java flag to option (`i`, `m`, `s`, `x`, `u`) used by the encoder and by `MongoFieldImpl`; BSON wants the options in alphabetical order.
- **Verify.** Encoder and decoder round trip for every flag and for combinations; the three queries above on both drivers.

### MOR-134 A list element without `class_name` is read back as a `Map`

- **Evidence [X], both drivers.** Raw insert `{_id: "legacy", instants: [{type: "instant", seconds: 1600000000, nanos: 0}]}` into an entity with `List<Instant> instants`: the element
  reads back as `HashMap {type=instant, nanos=0, seconds=1600000000}`. That is the shape a `$push` through `findOneAndUpdate(Map)` of 6.3.17 left behind, and what a raw command
  writes with the setting off.
- **Where.** `core/ObjectMapperImpl.java` around `:2220-2290` (list elements; the `{value: x}` wrapper is unwrapped at `:2242`) and `:2491` (map values with a declared type).
- **Direction.** When the declared element type has a custom mapper and the element is a `Map` without `class_name` that is not the wrapper, hand it to the mapper
  (`InstantMapper.unmarshall` reads the legacy map). Not for `Map<String, Object>`, which has no declared type (that is MOR-125).
- **Traps.** The matrix reports these cells in the column `back` of `instants[elem]` for the raw ways, today under the gap line of MOR-125: narrow that line.
- **Verify.** `Instant`, `LocalDateTime` and `BigDecimal` elements, in a `List`, a `Set` and a `Map<String, T>`, both settings, both drivers.

### MOR-135 Version differential: the previous release and the candidate answer the same inputs

- **Evidence [X], InMemoryDriver for the JDQL part.** One test file compiled against `v6.3.17` and 7.x (`JdqlMethodBridge.executeJdql(repo, jdql, "", -1, -1, -1, -1, args, false,
  false, false, false, false, "", false, null)` and `new RepositoryMetadata(Entity.class, String.class, "id")` exist in both). 66 JDQL texts, five documents: 14 returned rows on
  6.3.17 and were refused on `80f9411e7` (13 bare enum constants, restored by MOR-119, and `WHERE name = PENDING`), 8 returned nothing and are refused (the purpose of MOR-075),
  8 returned nothing and return rows now, 1 returns other rows (`amount > 5 AND amount < 15 OR amount = 30`, MOR-082), 10 were refused by 6.3.17 too (3 of them return rows
  now), 25 identical. A corpus from the sources of 6.3.17 (116 strings
  with `WHERE`) contains no bare word operand: a hand-kept corpus would not have seen MOR-119. Data: 6.3.17 writes, 7.x reads on mongo:8, 30 cells, three differences (MOR-130, MOR-134).
- **Direction.** (1) A generator test in `morphium-jakarta-data` that crosses operand shape (parameter, ordinal, quoted, bare word, number, qualified name), field type (enum,
  String, number, boolean) and operator, and writes `text <TAB> ids-or-REJECTED(exception)`. (2) A data test in `morphium-core` with the modes write and read. (3) A script that adds
  a worktree of the previous tag under `/tmp`, copies the two tests in, runs both sides with `mvn -o ... test`, and prints the four classes; a checked-in file of accepted
  differences; the command in `DEVELOPMENT_README.md` next to the review rule that is already there.
- **Traps.** The tests must compile against both versions, so only API that both have. Never `mvn install`. The JDQL part says what the parser accepts; what a query returns on
  MongoDB needs the URI.
- **Verify.** Against `v6.3.17` the script reports the lists above for a checkout without MOR-119, and only `WHERE name = PENDING` of the first class with it.

### MOR-136 The matrix for the Jakarta Data ways

- **Evidence [X].** For a stored document and 13 field types the derived query (`EQ`, `IN`, `BETWEEN`), a JDQL parameter and JDQL literals agree with `f().eq` on mongo:8, except
  MOR-132 and the list of `Instant` (MOR-125). On the InMemoryDriver `BETWEEN` on a `BigInteger` and on a `MorphiumId` finds nothing where MongoDB finds the document (MOR-142, MOR-144).
- **Direction.** The same mechanics as MOR-121 (expectation file per driver, gap file with ledger ids) in `morphium-jakarta-data`, driven by `MORPHIUM_TEST_MONGO`.
- **Verify.** Reverting the fix of MOR-090 or of PR #403 (operator arguments not mapped) moves cells.

### MOR-137 InMemoryDriver: a `byte[]` is found only by the same object

- **Evidence [X].** `store()` an entity with `byte[] {1, 2, 3}`; `f("bytes").eq(new byte[] {1, 2, 3})` and the raw find: InMemoryDriver 0, mongo:8 1. Range (`$gte`/`$lte` with the
  same value): 0 against 1. With the prototype of MOR-127 (every command through the encoder) every comparison of a `byte[]` fails, which is why MOR-127 depends on this task.
- **Where.** `core/driver/inmem/QueryHelper.java`: `matchesQuery` (`:286`), `compareValues` (`:2906`); `byte[]` is special-cased at `:2257` and `:3220` only.
- **Verify.** Equality, `$ne`, `$in`, range, `distinct` and a unique index on a `byte[]` field; remove `bytes` from the gap line of MOR-127 and regenerate the InMemoryDriver file.

### MOR-138, MOR-139 A failed read: raise or answer empty

- **Evidence [X].** `query.f("opt").eq(Optional.of("x"))`, a value the wire encoder refuses: `countAll()` returns 0 on mongo:8 (`core/query/Query.java:1582-1583`), `get()` and
  `asList()` throw. On the InMemoryDriver all of them answer 0 or `null`, because a filter is not checked for encodability (MOR-029 does it for update documents with
  `BsonEncoder.requireEncodable`). #211 (open) asks for one error contract for all read methods.
- **MOR-138, the decision:** in 7.0, which already made the write side raise (MOR-059), or in the next major. Recommendation of the note: 7.0, one line on the migration page.
- **MOR-139, after the decision:** `countAll()` raises; the InMemoryDriver refuses a filter the wire encoder refuses; the other read methods of #211 are listed with what they do today.
- **Traps.** It is a tightening: MOR-135 first, if it exists by then.

### MOR-140, MOR-122 `BigDecimal`

- **Evidence [X].** Of 200 random two-decimal values (seed 42) stored by the mapper, 9 read back with the same numeric value. A raw filter with the `BigDecimal` finds the stored
  double for 2.5 and not for 0.1. `core/objectmapping/BigDecimalMapper.java:7-9` writes `doubleValue()`; `core/driver/bson/BsonEncoder.java:205-213` writes a Decimal128.
- **MOR-140, the decision:** is the double the contract of 7.0? Prepare `docs/research/plan-mor-122.md`: Decimal128 behind a setting (like `useBsonDateForJavaTime`), reading both
  forms, what a filter with a `BigDecimal` matches in a collection that holds both, `$inc`/`$mul` on both, the InMemoryDriver (MOR-143), existing indexes. Recommendation of the note:
  a defect; a setting in 7.x, the default in the next major.

### MOR-141, MOR-127 The stored form of the InMemoryDriver

- **Evidence [X].** Prototype: every map and collection of a command goes through `BsonEncoder`/`BsonDecoder` at the start of `InMemoryDriver.sendCommand`.
  `InMemoryWireShapeParityTest` (remove `@Disabled`) turns green; cells that differ between the drivers drop from 174 to 116 of 360. The `core` tag of `morphium-core` on the
  InMemoryDriver: 1591 tests, 6 failures with the prototype, 0 without: `UnencodableValuesTest` (5, the refusal now carries the bare exception of the encoder) and
  `WriterPathMarshallingTest.morphiumIdsInContainersAndAsElementsMatchStoredOnes` (1, it expects an `ObjectId` and gets the `MorphiumId` of the decoder). About 5 microseconds per
  round trip of a 626 byte document. The other modules were not run with it.
- **What it does not fix:** comparison semantics (MOR-137, MOR-142, MOR-143, MOR-144).
- **MOR-141, the decision:** may the driver change what it stores inside 7.x? Recommendation: yes, with a switch that is on by default and can be turned off for one release.
- **Documents to change:** `docs/inmemory-driver.md:404-420`, the javadoc of `BsonEncoder.documentSizeOrZero`, the rationale of option C in `docs/research/serialisation-decision.md`.

### MOR-142, MOR-143, MOR-144 InMemoryDriver comparison semantics

- **MOR-142 [X].** `{sub: {a: 1, b: 2}}` stored; filter `{sub: {b: 2, a: 1}}`: InMemoryDriver 1, mongo:8 0. The driver also returns the keys of a stored sub-document in another order
  (`{seconds, type, nanos}` for what the mapper wrote as `{type, seconds, nanos}`). Ranges: on a sub-document (`BigInteger` as `{type, value}`) mongo:8 1, InMemoryDriver 0; on a
  list or map of mapper-written `Instant` elements mongo:8 0, InMemoryDriver 1. Start with an analysis: 3b39901fe made `dbHash` ignore field order on purpose (#353), and tests may
  lean on the lenient equality.
- **MOR-143 [X].** Stored double 2.5, filter Decimal128 2.5: InMemoryDriver 0, mongo:8 1. Stored Decimal128 0.1, typed range with the double 0.1: InMemoryDriver 1, mongo:8 0.
  mongod compares numbers of different types by exact value. Matrix: `bdExact` in the gap line of MOR-127.
- **MOR-144 [X].** Stored ObjectId, raw filter with its String form: InMemoryDriver 1, mongo:8 0 (`core/driver/inmem/QueryHelper.java:1537-1542` compares `toString()`). A range
  with the same `MorphiumId` on both ends: InMemoryDriver 0, mongo:8 1. It hides MOR-132; count the tests that need the lenient match before changing it.

### MOR-145 `Set` and array in a raw map are not tested

- **Evidence [X].** With the `Set` and `Object[]` branches of `core/driver/JavaTimeBsonDates.normalize` disabled, all 66 tests of the five value classes stayed green on both drivers.
- **Verify.** New tests in `RawJavaTimeFollowsMapperTest`; with each branch disabled at least one fails on both drivers (say so in the evidence, then restore).

### MOR-146 The matrix for the ways it leaves out

MOR-121 names them: the buffered writer, the bulk context, the element operators (`push`, `addToSet`, `pull`), the SingleMongoConnectDriver. Most pattern 1 incidents of the ledger
were between such typed ways (MOR-046, MOR-047, #335). Add them as ways of writing; a way that only exists on one driver says so in its expectation file.

### MOR-147 `Optional`

- **Evidence [X], both drivers.** `store()` of an entity with `Optional<String> opt = Optional.of("x")`: `MorphiumDriverException: Error sending Request:` caused by
  `RuntimeException: Unhandled Data type: java.util.Optional`; nothing is stored.
- **Direction.** Refuse it when the entity is mapped, with the entity and the field in the message, and say so in the documentation of the mapper; supporting it would be a new
  stored form and is not asked for here.

### MOR-148 `uuidRepresentation`

- **Evidence [R], not executed.** `core/config/DriverSettings.java:80-85` takes the setting, `core/driver/wire/DriverBase.java:274-279` ignores it and answers `STANDARD`;
  `BsonEncoder` has the representations (`:219-245`) and `encodeDocument(Map, UUIDRepresentation)`.
- **First step.** A test on MongoDB: set `JAVA_LEGACY`, store a `UUID`, read the BSON subtype (`$type` says `binData` for both; compare the raw bytes or use
  `{$binarySize}` and a second client). Then wire it through or deprecate it and say that the driver always writes subtype 4.

### MOR-149 One value codec for all ways (plan only)

The stored form of a value is computed in at least six places [R]: `ObjectMapperImpl.serialize` (`store()`), `marshallUpdateValue`/`marshallUpdateElement` (updates),
`MongoFieldImpl.checkValue` (queries), `QueryExecutor.mapValue` (derived queries), `BsonEncoder` (raw, with its own tables) and `JavaTimeBsonDates`. The plan
(`docs/research/plan-mor-149.md`) names one function "stored form of this value at this position for this field", who calls it, which stored forms would change (the element
wrappers) and what migration that needs. No code. It changes stored formats, so it is not for 7.x.

### The tasks that already existed (MOR-122 to MOR-127)

- **MOR-123.** `core/driver/bson/BsonEncoder.java:419-422` writes `v.toString()`; the `Collation` enums are handled above it and must stay. `@Enumerated(ORDINAL)` cannot be known
  in a raw map (no field): document it in section 1 of `update-pitfalls.md`. The global `enumType = ORDINAL` was not executed.
- **MOR-124.** `core/objectmapping/TimestampMapper.java:18` casts to `long`, so a BSON date (what a raw map and what `BsonEncoder.java:321-324` write for a `Timestamp`) fails with
  "Deserialization failed for field". Reading both forms is the small step; which form to write is a stored-format question (rule 4).
- **MOR-125.** Query side: `f("list").eq(x)` sends the whole-field form, `store()` wrote `{..., class_name}` (setting off) or `{value: x}` (setting on). In a `Map<String, Object>`
  (`Msg.mapValue`) an `Instant` reads back as an `Instant` with the setting off and as `Map {value: Date}` with it on; a `BigDecimal` as `Map {value: Double}` with either.
- **MOR-126.** `Calendar`: `store()` writes a date, the read fails with "could not set field cal: Field has type class java.util.Calendar got type class java.util.Date"; with the
  builder and `findOneAndUpdate(Map)` the date is written and the call then fails on the wire driver while it reads the returned document (the InMemoryDriver keeps the `Calendar`
  object and succeeds).
