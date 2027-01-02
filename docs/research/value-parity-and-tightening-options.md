# Value parity and tightening: options against silent value divergence and unlisted tightenings

Status: research note, design and verification only. No production code was changed for it. Base: `release/7.x` at `80f9411e7`.
What happened to each finding since (ledger tasks, D1 fixed in `a9121e8ba`, the matrix of MOR-121) is in [value-parity-handover.md](value-parity-handover.md).
The throwaway probes it rests on are described in the appendix; they are not part of this note and were not committed.

Every statement carries one of three marks:

- **[X]** executed: a test or probe ran, the input and the output are given. Unless a line says otherwise, the run was against a real MongoDB (`mongo:8` image, the server reports
  8.3.13, pooled wire driver, standalone) and against the InMemoryDriver.
- **[R]** read from the code, the documentation, the ledger, the history or an issue, not executed.
- **[S]** suspected.

## 0. Verdict on the two hypotheses (first, as asked)

Both hypotheses hold, and each needs a correction before it is used to pick a remedy.

**Pattern 1 ("same value, two paths, two formats, no error") holds, but it is too narrow in two ways.**

1. It is mostly not "raw driver command against mapper". Of 23 incidents that fit the pattern, three are raw command against mapper (#336, MOR-029, and the `java.time` case of #402); the
   others are two *typed* entry points of Morphium that disagree: `store()` against the update methods (#335), synchronous against buffered against bulk writer (MOR-046, MOR-047),
   equality against operator in a derived query (MOR-090, PR #403) [R, section 1]. The probe confirms it for today's code: three of the open gaps below sit entirely inside the typed API
   (G6, G7, G10) [X].
2. Value format is one of three things that are implemented once per entry point. Field *names* (MOR-041, MOR-043, MOR-044, MOR-060) and *lifecycle and guards* (MOR-071, MOR-072,
   MOR-073, MOR-103) fail in the same way [R]. Together they are 17 of the 62 defects in the ledger; value format alone is 10.

**Pattern 2 ("tightening without an inventory of what used to be valid") holds for MOR-075, with two corrections.**

1. "Without an inventory" is not accurate. MOR-075 had a positive list: `JdqlParserOperandTest.java:56-62` lists the operands that must be accepted, with the qualified enum constant
   only, and `JdqlOperandsTest.java:42` asserts that `WHERE name = unquoted` is refused [R]. The list was derived from the grammar, not from what 6.x accepted. The remedy is therefore
   not "write a list" but "ask the previous version" (section 3, option F).
2. **#514 is weak evidence for the pattern.** The `closed` flag did not exist before that pull request (`git show 2a477f962^:morphium-core/src/main/java/de/caluga/morphium/Morphium.java`
   has no `boolean closed`; the merged version has it at line 120 and resets it at line 200) [X, by `git show`]. The one-shot gate was introduced and repaired inside the same pull
   request, and an existing test (`BasicAdminTests.reconnectDatabaseTest`) caught it in CI before the merge [R, CI log read by the survey]. That is a tightening caught by the test
   that covered the previously valid state. It never reached `release/7.x`.

**Two patterns are missing from the hypothesis, and one of them explains why pattern 1 is silent.**

- **Fail-open:** a failure or an invalid input is reported as success or as an empty result. 8 of the 62 ledger defects (MOR-004, MOR-019, MOR-059, MOR-064, MOR-065, MOR-069,
  MOR-070, MOR-075), plus #211 and #408, both open [R]. Still present on the read side: `Query.countAll()` returns 0 and `Query.findOneAndDelete()` returns `null` when the wire driver
  cannot even encode the query (G8) [X]. Every pattern 2 incident of 7.x is the *repair* of a fail-open: a silent path was made loud, and something depended on the silence
  (MOR-075 led to MOR-119, MOR-065 led to MOR-111) [R].
- **The test matrix does not contain the configuration in which the defect lives.** The largest single cluster in the ledger is "the InMemoryDriver behaves differently from
  mongod" (12 of 62 defects) [R]. The GitHub workflow runs `mvn -B verify` without a MongoDB (`.github/workflows/build.yml:48`), and without a URI `MultiDriverTestBase` offers the
  InMemoryDriver only (`MultiDriverTestBase.java:374`) [R, the workflow was not run]. Of the twelve mutations of section 4, one is killed on the wire driver only, and a second one loses
  eleven of its twelve failing test invocations without it [X].

The observation about round-trip tests is correct and can be made sharper: a *relative* parity test (path A against path B) is also blind, to everything A and B share (section 4.1) [X].

## 1. Evidence for and against the hypotheses

Sources: all 62 `type: defect` tasks of `docs/tasks/ledger.yaml` (114 tasks) and 40 further tasks that match the keywords; the 7.0 part of `CHANGELOG.md` in full and the 6.3.x part by
heading; the 293 commits of `origin/develop..origin/release/7.x`; about 30 issues and pull requests read with `gh` (read only). All of section 1 is [R] unless marked.
The reading was done as a separate survey pass. Re-checked for this note: the task counts, ten quoted phrases of the ledger, the titles of the 24 tasks in the three added classes,
the four commits named below and the state of #211, #336, #408 and #532. The classification of the remaining tasks and the quotations from issues were not checked a second time.

### 1.1 Classification of the 62 ledger defects

| Class | n | Tasks |
|---|---:|---|
| P1, value or format divergence between two paths or two drivers | 10 | MOR-002, 029, 038, 045, 046, 047, 052, 061, 089, 090 |
| P2, tightening that broke something that was valid | 2 | MOR-063 (prevented by a plan review), MOR-111 |
| InMemoryDriver or PoppyDB differs from mongod in semantics | 12 | MOR-030, 051, 053, 054, 055, 056, 057, 058, 085, 097, 098, 110 |
| Field name divergence between paths | 3 | MOR-043, 044, 060 |
| Lifecycle, events or guards differ by entry point | 4 | MOR-071, 072, 073, 103 |
| Fail-open | 8 | MOR-004, 019, 059, 064, 065, 069, 070, 075 |
| Neither (plain logic errors, missing features, concurrency) | 23 | MOR-003, 024, 025, 037, 040, 048, 062, 067, 068, 076, 078 to 084, 086 to 088, 091, 092, 108 |

How they were found, by the text of the ledger: Jakarta Data TCK 16, reading code while planning 14, side finding of another task 7, update contract suite 6, reproduction tests 5,
write path audit 4, research note 3, topology matrix 3, CI or full runs 3, review 1. None of the 62 is recorded as a user report; MOR-119 is the first one of the line.

### 1.2 The four incidents of the hypothesis

| Incident | Verdict | Source |
|---|---|---|
| `java.time` in hand-built maps | P1, correct. It was a documented boundary, not a defect, until MOR-120 | #402 (merged, documentation only); `docs/howtos/update-pitfalls.md:17-25`; reproduced: section 2, G1 [X] |
| #336, InMemoryDriver stores unmapped values verbatim | P1 between drivers, correct, open | #336 (open); `docs/inmemory-driver.md:404-420`; `InMemoryWireShapeParityTest.java:55` is `@Disabled`; reproduced: 12 of 13 value kinds differ [X, section 2.4] |
| MOR-075 led to MOR-119 | P2, correct | `181e299c8`, `b9d204c7e`, PR #532 (open); reproduced with a version differential: section 4.5 [X, InMemoryDriver only] |
| #514 | P2 by origin only, caught before the merge by an existing test, see section 0 | `2a477f962`; `Morphium.java:120`, `:200` |

### 1.3 Further incidents (selection, the complete table is in the survey notes of the session)

P1: #335 (`set()` and `store()` wrote different shapes, "a query could silently miss half the matching documents", `CHANGELOG.md:819`), PR #403 (a derived query put a raw `Instant`
into `$lt`, "silently matched nothing", `CHANGELOG.md:560`), MOR-052 (`@LastAccess` written as millis whatever the field type), `ok` compared as a double although the server may send
an int32 (`CHANGELOG.md:499`), #342 and #344 (two spellings of one equality gave two answers on the InMemoryDriver).

P2: #291 (6.3.x, exclusive messages), the mandatory state-file checksum that quarantined the files of the preceding builds (`CHANGELOG.md:1166`), `WAIT_FOR_ALL_SLAVES`
(`CHANGELOG.md:539`).

Deliberate behaviour changes of 7.0 without a recorded incident, so pattern 2 *risks*, not incidents: MOR-013, MOR-049, MOR-053, MOR-059, MOR-072, MOR-073, MOR-081, MOR-082, MOR-099,
MOR-102. MOR-075, MOR-053 and MOR-099 are not on `docs/howtos/migration-v6-to-v7.md` on the base commit.

### 1.4 Counter-evidence

- Eight silent wrong results are plain logic errors with no second path and no tightening (MOR-037, 048, 062, 067, 082, 088, 091, 092). Neither pattern predicts them.
- A parity test or an inventory existed and did not help: the MOR-075 operand list (section 0); the caller inventory of MOR-059 with a challenger review
  (`docs/research/plan-mor-059.md:65`), which still missed MOR-111; the `@Disabled` #336 test; `WriterMarshallingDifferentialTest`, which errored in four of five phases until PR #516;
  the differential test of #396, where both sides were wrong against mongod (`CHANGELOG.md:613`).
- A fix chain is the normal case, not the exception: the survey lists 18 chains in which a change of 7.x or 6.3.x needed a follow-up (MOR-041 to MOR-045 to MOR-043; MOR-059 to
  MOR-063 to MOR-068; MOR-006 to MOR-009 to MOR-072).

### 1.5 A documentation finding that produces pattern 1 [X]

`docs/howtos/migration-v6-to-v7.md:72` says "An `Instant` is a BSON date", and the checklist (`:120`) says "Delete `Date.from(...)`". With the default configuration
(`useBsonDateForJavaTime = false`, `ObjectMappingSettings.java:17`) the typed update methods write the sub-document, not a date (probe: `Query.set`, the builder and
`findOneAndUpdate(Map)` store BSON type `object` for an `Instant` field). Following the page leaves two shapes in one collection:

```
default configuration, entity field "at" is an Instant, i = 2020-09-13T12:26:40Z
query.f("name").eq("viaDate").set("at", Date.from(i))      -> stored as a BSON date, reads back as i
query.f("name").eq("viaInstant").set("at", i)              -> stored as {type, seconds, nanos}, reads back as i
query.f("at").eq(i)                                        -> [viaInstant]     (viaDate is not found)
query.f("at").lte(i.plusSeconds(60))                       -> [viaInstant]     (viaDate is not found)
```

Same answer on both drivers. The sentence is true only with the flag on.

## 2. The map of ways

### 2.1 What was crossed

30 value cases, six ways of writing, eight ways of comparing, two drivers, the flag off and on: 720 cells [X]. A second probe covers the Jakarta Data ways (derived method, JDQL
parameter, JDQL literal) for a document written by `store()` [X]. A third covers comparison semantics and the payload of a message [X].

- Value cases: `Instant` (millisecond value and nanosecond value), `LocalDateTime`, `LocalDate`, `LocalTime`, enum (plain, `@Enumerated(ORDINAL)`, with an overridden `toString()`),
  `UUID`, `BigDecimal` (0.1 and a 29 digit value), `BigInteger`, `byte[]`, `Character`, `Short`, `Byte`, `Float`, `Optional<String>`, `Date`, `Calendar`, `java.sql.Timestamp`, an
  `@Embedded` POJO, list elements (`List<Instant>`, `List<enum>`, `List<BigDecimal>`, `List<UUID>`) and values in a `Map<String, Object>` (`Instant`, enum, `BigDecimal`, `UUID`).
- Ways of writing: `store()`, `Query.set`, the update builder (`modify().set`), `Query.findOneAndUpdate(Map)`, a raw `UpdateMongoCommand`, a raw `InsertMongoCommand`.
- Ways of comparing: `Query.f(...).eq`, `.in`, `.gte/.lte`, `Query.rawQuery(Map)`, a raw `FindCommand` (equality and range), `Aggregator.match(Query)`, a raw `$match` in an
  `AggregateMongoCommand`. Read back through the mapper as a last column.

Not crossed, so nothing is claimed for them: the SingleMongoConnectDriver, a replica set or a sharded cluster, PoppyDB, the Quarkus and Spring modules, transactions, the buffered and
the bulk writer, `$push`/`$addToSet`/`$pull` (the existing `UpdateValueShapeParityTest` covers their shape), `@Reference` and `@Encrypted` fields, records, and the messaging runtime
(a `Msg` was written and read through the mapper, it was not sent and received).

### 2.2 What lands in MongoDB, per way of writing [X]

"mapper" stands for `store()`, `Query.set`, the builder and `findOneAndUpdate(Map)`: the four wrote the same shape in every case but two (the embedded value and the enum in an untyped map, see
G7). "raw" stands for the two raw commands. BSON type as `$type` reports it on mongo:8.

| Value | mapper, flag off | mapper, flag on | raw (both flags) | typed filter finds raw document | raw filter finds mapper document |
|---|---|---|---|---|---|
| `Instant`, `LocalDateTime` | object (legacy sub-document) | date | object | off: yes, on: **no** | off: yes, on: **no** |
| `LocalDate`, `LocalTime` | long | date | long | off: yes, on: **no** | off: yes, on: **no** |
| enum, stored by name | string | string | string | yes | yes |
| enum, `@Enumerated(ORDINAL)` | int | int | string (name) | **no** | **no** |
| enum with `toString()` overridden | string (`name()`) | same | string (`toString()`) | **no**, and the document cannot be read back | **no** |
| `UUID` | binData | same | binData | yes | yes |
| `BigDecimal` | double | same | decimal | **no** for 0.1 (2.5 was not run in this direction) | **no** for 0.1, yes for 2.5 |
| `BigInteger` | object `{type, value}` | same | refused by the encoder | n/a | error |
| `byte[]` | binData | same | binData | yes | yes |
| `Character`, `Short`, `Byte` | int | same | int | yes | yes |
| `Float` | double | same | double | yes | yes |
| `Date` | date | same | date | yes | yes |
| `Calendar` | date, but the entity cannot be read back; the builder and `findOneAndUpdate` write the date and then fail while they read the returned document | same | date | yes | yes |
| `java.sql.Timestamp` | long | same | date | **no**, and the document cannot be read back | **no** |
| `Optional` | refused | same | refused | n/a | n/a |
| `@Embedded` POJO | object; the update methods add `class_name`, `store()` does not | same | refused | n/a | n/a |
| element of `List<Instant>` | object with `class_name` | `{value: date}` | bare legacy sub-document | off: yes, on: **no** | **no** |
| element of `List<BigDecimal>` | `{value: double}` | same | decimal | **no** | **no** |
| element of `List<enum>`, `List<UUID>` | string, binData | same | same | yes | yes |

With the flag on, the round trip of an `Instant` with nanoseconds loses everything below a millisecond (stored 123456789 ns, read back 123000000 ns). That is documented
(`ObjectMappingSettings` javadoc) and is listed here because a comparison harness must know it.

### 2.3 The gaps

Fourteen gaps with evidence. "Silent" means: no exception, an empty result or a changed value.

| # | Gap | Kind | Evidence |
|---|---|---|---|
| G1 | `java.time` in a raw map against the mapper with `useBsonDateForJavaTime = true`: for all four types no typed filter (equality, `$in`, range, `Aggregator.match`) finds a raw-written value, and no raw filter finds a mapper-written one | P1, raw against mapper | [X] table above; in work as MOR-120 |
| G2 | `@Enumerated(ORDINAL)` (and, by reading, the global `enumType = ORDINAL`): the mapper stores the ordinal, a raw map stores and compares the name. Not found in either direction, reads back in both | P1, raw against mapper | [X]; `BsonEncoder.java:419-422`. The driver has no field, so a normalisation at the command boundary cannot know the storage form [R] |
| G3 | An enum that overrides `toString()`: `BsonEncoder` writes `toString()`, the mapper `name()`. A raw-written document is not found by the typed filter and **cannot be read**: `IllegalArgumentException: No enum constant` | P1, and a defect of the encoder | [X]; `BsonEncoder.java:419-422` |
| G4 | `BigDecimal`: the mapper stores a double, a raw map a Decimal128. Whether the two find each other depends on the value. The mapper is lossy: of 200 random two-decimal values, 9 read back with the same numeric value, 191 changed (12.34 reads back as 12.339999999999999857891452847979962825775146484375) | P1 plus silent value change | [X] 200 values, seed 42; `BigDecimalMapper.java:7-9`, `:24`; `BsonEncoder.java:205-213` |
| G5 | `java.sql.Timestamp`: the mapper stores a long, a raw map a date. Not found across; the raw-written document cannot be read (`Deserialization failed for field 'ts'`) | P1 | [X]; `TimestampMapper.java:8-9`, `:18`; `BsonEncoder.java:321-324` |
| G6 | A custom-mapped value in a list cannot be found by its value through the typed API. `store()` writes the element as `{..., class_name}` or `{value: x}`, `f("list").eq(x)` sends the whole-field shape. `List<Instant>`, `List<BigDecimal>`: 0 hits, also for the derived query and for JDQL. `List<enum>` and `List<UUID>` work | P1 inside the typed API | [X] both drivers; `docs/howtos/update-pitfalls.md` section 9 describes the element shape for updates, the query side is not documented |
| G7 | Values in a `Map<String, Object>`, which is what `Msg.mapValue` is. (a) With the flag on, an `Instant` put into the map comes back as a `Map {value: Date}`; with the flag off it comes back as an `Instant`. (b) A `BigDecimal` comes back as `Map {value: Double}` with either flag. (c) An enum is `{class_name, name}` when `store()` writes it and a bare string when an update method writes it, and reads back as a `String` then | P1 inside the typed API, and a setting that changes what a receiver gets | [X] `Msg` written and read through the mapper, both drivers |
| G8 | Read side fail-open. A query value the wire encoder cannot encode (an `Optional`): `countAll()` returns 0, `findOneAndDelete()` returns `null`, `get()` and `asList()` throw. On the InMemoryDriver all four answer 0 or `null` | fail-open | [X]; `Query.java:1582-1583`, `:385-386`; #211 (open) |
| G9 | InMemoryDriver comparison semantics differ from mongod, four executed cases: a sub-document is equal whatever its key order (mongod: 0 hits for swapped keys); a `byte[]` is found only if it is the same object (a fresh equal array: 0 hits, mongod 1); a Decimal128 filter never equals a stored double (mongod: equal for 2.5); a raw `Pattern` with `DOTALL` finds nothing (mongod 1) | InMemoryDriver semantics | [X] |
| G10 | A derived query does not turn a `String` into a `MorphiumId` for a `MorphiumId` field; `Query.f` and JDQL do. mongo:8: derived 0, `f` 1, JDQL 1. InMemoryDriver: 1, 1, 1 | P1 inside Jakarta Data, hidden by the InMemoryDriver | [X]; `QueryExecutor.java:238-292`, `MongoFieldImpl.java:163-169` |
| G11 | JDQL: 13 forms with a bare enum constant returned rows on 6.3.17 and are refused on the base commit; PR #532 restores all 13. `WHERE name = PENDING` (a bare word against a `String` field) returned a row on 6.3.17 and stays refused after the fix | P2 | [X] InMemoryDriver only, section 4.5 |
| G12 | The migration page states that an `Instant` is a BSON date, which holds with the flag on only (section 1.5) | documentation produces P1 | [X] |
| G13 | Regular expression flags. `BsonEncoder` writes at most one flag (an `else if` chain), so a raw `Pattern` with `CASE_INSENSITIVE` and `MULTILINE` together loses `i`: 0 hits where `{$regex, $options: "im"}` has 1. `f(...).matches(Pattern)` drops `DOTALL`: 0 hits | silent option loss | [X] both drivers; `BsonEncoder.java:329-341`, `MongoFieldImpl.buildPatternOptions` |
| G14 | `uuidRepresentation` can be configured (`DriverSettings.java:80-85`) and has no effect: `DriverBase.setUuidRepresentation` is empty and the getter returns `STANDARD` (`DriverBase.java:274-279`) | a setting that does nothing | [R], not executed |

One more, on the branch `feat/raw-java-time-follows-mapper` (`660de8e3f`), not on the base:

| # | Gap | Evidence |
|---|---|---|
| D1 | After the first raw `AggregateMongoCommand` on an InMemoryDriver, that driver stops converting `java.time` values in raw maps, although the flag is still on. The raw aggregate path creates an internal `Morphium` on the same driver (`InMemoryDriver.getAggregationMorphium`, lines 811-822 on the branch), and the initialisation of that instance replaces the supplier of the driver with one that reads its own configuration (`Morphium.java:451` on the branch) | [X]: step 1, raw insert of an `Instant` stores `java.util.Date`; step 2, a raw aggregate; step 3, the same insert stores `java.time.Instant`, `driver.isJavaTimeAsBsonDate()` is `false`, the flag of the configuration is `true`. The wire driver stores a date in step 3. In the 720 cell probe it raises the number of cells in which the drivers differ from 174 to 208 |

By reading, the same holds for two `Morphium` instances with different flags that share one wire driver (`setSharedConnectionPool(true)`, `Morphium.java:364-368` on the base): the
instance that was initialised last decides [R, not executed].

### 2.4 Wire driver against InMemoryDriver [X]

Of 360 cells per driver, 174 behave differently (a write that succeeds on one and fails on the other, or a comparison with a different answer). In 44 the InMemoryDriver is more
permissive (it finds or accepts what MongoDB does not: false safety), in 102 it is stricter (false alarm), some cells are both. The stored shape differs for 12 of 13 raw value kinds
(`InMemoryWireShapeParityTest` with `@Disabled` removed: red on the InMemoryDriver, green on mongo:8).

A warning about the method itself: the first version of the probe compared with the *same* object it had written. The InMemoryDriver then "found" a `byte[]` by identity, and the cell
looked equal on both drivers. A harness must build the comparison value independently of the written one (G9, and the kill list of option A).

## 3. Options

Ten options: the seven starting points, and three that the evidence suggested (H, I, J). Effort: S is up to a day, M up to a week, L more.

### A. Cross-path matrix test with a checked-in expectation table

Value case times way of writing times way of comparing times driver times flag, as in section 2, with one expected outcome per cell in a table in the repository. A cell that is a
known gap is marked with its ledger id, it is not left out.

- Catches: any change of a stored shape or of a cross-path answer for the listed types and ways (G1 to G7, G9, G10 and D1 were found by the three probes that prototype it); a new way
  that is added to the list shows all its cells at once.
- Does not catch: types, container kinds and ways that are not listed; tightenings of accepted input (pattern 2); lifecycle and names; anything that both a cell and its expectation
  share (the table pins today's behaviour, defects included).
- Effort: M. The prototype exists (about 400 lines, 720 cells). The work is the table (about 100 distinct outcomes) and the review of every cell that is marked as a gap.
- Running cost: about 8 seconds for 720 cells on both drivers in the prototype, 18 seconds including the Maven start. Maintenance: every intended shape change edits the table, which is the purpose (the
  change becomes a reviewed diff).
- Risk for users: none, test code only.
- Dependencies: needs J to run against a real MongoDB in CI. Delivers B for free.

### B. Differential testing, the same operations against the InMemoryDriver and MongoDB

- Catches: G9, #336 and everything else in which the two drivers answer differently.
- Does not catch: a divergence between two paths that both drivers reproduce faithfully. That is the main incident: with the flag on, a raw `Instant` filter against a mapper-written
  date answers 0 on both drivers [X].
- Effort: M to L as a harness of its own. The update contract suite (MOR-028, "31 InMemoryDriver deviations") already is one for update operators.
- Running cost: low. Maintenance: high at first, 174 of 360 cells differ today, so it cannot gate anything before an allow-list exists.
- Risk for users: none. Dependencies: a real MongoDB in CI (J); much less noise after C.
- Recommendation: not as a harness of its own. Run the matrix of A on both drivers and compare the two result files; that is B for the value question.

### C. The InMemoryDriver sends every command through `BsonEncoder` and `BsonDecoder`

- Catches: the stored-shape half of #336. Prototype (a hook at the start of `InMemoryDriver.sendCommand` that round-trips every map and collection of the command):
  `InMemoryWireShapeParityTest` turns green, cells with a differing shape drop from 44 groups to 12, cells with differing behaviour from 174 to 116 [X].
- Does not catch: comparison semantics (G9). What is left after the prototype is exactly that: key order of sub-documents, `byte[]` identity, Decimal128 against double. The cells of
  `Aggregator.match(Query)` stayed different too, so the typed aggregation of the InMemoryDriver probably does not pass `sendCommand` [S].
- Effort: M. The hook is about 40 lines. The fallout in the `core` suite is six failing tests in two classes (section 4.4); the suites of the other modules were not run with it.
- Running cost: about 5 microseconds per round trip of a 626 byte document [X], negligible for tests.
- Risk for users: tests that pass today because the InMemoryDriver keeps a Java object will fail. That is the intent, and it is a behaviour change of the test driver that needs a
  CHANGELOG entry and probably a switch for one release.
- Dependencies: none. It makes B and the InMemoryDriver half of A less noisy.

### D. One normalisation point at the command boundary for all value types (MOR-120 generalised)

- Catches: G1 for `java.time`, as the branch does on the wire driver [X: 34 cells change from "not found" to "found"].
- Cannot catch, for structural reasons: G2 (the storage form of an enum is a property of the *field*, `@Enumerated`, and a raw map has no field); G4 (turning a raw `BigDecimal` into a
  double would make the raw path lossy, the Decimal128 is the better value); G6 and G7 (the position of a value decides its shape, and the branch decided, with reasons, that a raw list
  holds bare dates: after D a raw list and `store()` still write two element shapes) [X on the branch for the list case].
- Effort: S for `java.time` (done on the branch, with D1 open). L for "all types": the driver layer would need the mapper and the entity model, which
  `docs/research/serialisation-decision.md` rejected as option C.
- Running cost: one walk over the maps of every command while the flag is on; not measured.
- Risk for users: a behaviour change for raw maps, limited to those who set the flag.
- Dependencies: A or the tests of the branch as its guard; none in code.
- Recommendation: finish it for `java.time`, do not generalise it.

### E. Golden corpus of inputs that 6.x accepted, plus a review rule

- Catches: a tightening that hits an input in the corpus.
- Does not catch: an input that is not in the corpus, and that is the realistic case. The JDQL texts of 6.3.17's own sources (tests and documentation, 116 distinct strings with
  `WHERE`) contain **no** bare-word operand [X]. A corpus harvested from the project would have stayed green for MOR-119.
- Effort: S to start, and it never ends: the corpus is only as good as the last person who added to it. Running cost: seconds. Maintenance: every intended tightening edits it.
- Risk for users: none. Dependencies: none.
- Recommendation: not as a hand-kept corpus. Its useful half, the review rule, moves to F.

### F. Version differential: the previous release and the new code answer the same generated inputs

Two parts. F1, inputs: a generator crosses operand shape, field type and operator for JDQL (and, by the same scheme, derived method names and query maps), runs every input on the
previous release and on the candidate, and reports four classes: accepted before and refused now; refused before and accepted now; both accept and the result differs; identical. F2,
data: the previous release writes documents through its ways of writing, the candidate reads and queries them.

- Catches: pattern 2 for every input class the generator produces, without anybody having to know what used to be valid. The prototype (66 inputs, one file that compiles against
  6.3.17 and 7.x) reports the 13 forms of MOR-119 [X]. F2 found three data differences in 30 cells (section 4.5) [X].
- Does not catch: inputs outside the generator; tightenings of state and lifecycle (#514, MOR-111 are not inputs to a parser).
- Effort: M. F1 is a test class and a script that checks out the previous tag into a worktree and builds it (`mvn -o test` worked for `v6.3.17` with the local repository).
- Running cost: one extra build of the previous release, a few minutes; suitable for a nightly job or a manual run before a release, not for every push.
  Maintenance: a file of accepted differences, reviewed like the table of A.
- Risk for users: none.
- Dependencies: none.

### G. Property-based tests that generate values and cross all ways

- Catches: value-dependent divergence that a single sample hides. G4 is such a case: 2.5 agrees across the ways, 0.1 does not.
- Does not catch: anything without a stated property. The naive one, "what is stored reads back equal", is false for 191 of 200 two-decimal `BigDecimal` values today [X]. A generator
  needs the contract of every cell first, which is the table of A.
- Effort: M (a library such as jqwik and generators per type). Running cost: higher and not deterministic unless seeded; shrinking against a database is slow.
- Risk for users: none. Dependencies: the table of A, a new test dependency.
- Not executed as a framework run. Recommendation: not on its own. Give the matrix of A a value provider with adversarial values per type (0.1, a nanosecond `Instant`, an enum with
  `toString()`, a fresh equal `byte[]`) and, later, seeded random values.

### H. One value codec for all ways (described, not proposed as a step)

The cause of pattern 1 inside the typed API is that the stored form of a value is computed in at least six places: `ObjectMapperImpl.serialize` (`store()`),
`marshallUpdateValue`/`marshallUpdateElement` (updates), `MongoFieldImpl.checkValue` (queries), `QueryExecutor.mapValue` (derived queries), `BsonEncoder` (raw, with its own tables for
`java.time`, enums, `BigDecimal`, `Timestamp`) and, on the branch, `JavaTimeBsonDates` [R]. One function "stored form of this value at this position for this field" that all of them
call would remove G6 and G7 at the root. It is a refactoring of the 2545 line mapper and it changes stored formats (the element wrappers), so it needs a data migration: effort L, a risk for
every user with stored data, and it should not start before A exists as its safety net. That is more than this task expects; it is the direction, not a step. Not prototyped.

### I. Fail-closed reads

`Query.countAll()` and `Query.findOneAndDelete()` raise what the driver raises, and the InMemoryDriver refuses in a filter what the wire encoder refuses (MOR-029 does that for update
documents).

- Catches: G8; it turns several "silent" cells of the matrix into loud ones.
- Does not catch: a divergence in which both sides are encodable.
- Effort: S. Running cost: none. Risk for users: it is itself a tightening; code that relies on 0 or `null` after a failure breaks. Dependencies: F, to see what it refuses that
  was answered before. #211 is the open issue for it.

### J. Run the existing multi-driver value tests against a real MongoDB in CI

A `mongo:8` service container in `.github/workflows/build.yml` and one more step that runs the value and parity classes with `-Dmorphium.driver=pooled -Dmorphium.uri=...`.

- Catches: regressions that only the wire driver shows. Mutation M5 is of that kind, and M6 nearly (section 4.1) [X].
- Does not catch: anything the classes do not test. It reveals none of G1 to G14: the classes are green against mongo:8 today (66 of 66 on the branch; three of the classes on the base:
  20 green, 2 skipped, which is the disabled #336 test) [X].
- Effort: S. Running cost: about 40 seconds for five classes including Maven start [X], plus the start of the service container. Risk for users: none. Dependencies: none; A needs it.

## 4. Adversarial check

Rule: an objection counts only if it was executed. Each item has an input and an output.

### 4.1 Are the existing parity tests more than round trip? Twelve mutations [X]

Production code was mutated in a scratch copy of the branch (`660de8e3f`, which contains the base tests too), the five classes ran on mongo:8 (`[1]`) and on the InMemoryDriver
(`[2]`), then the mutation was reverted. Baseline: 66 tests green. UVSP is `UpdateValueShapeParityTest` (16), JTBD is `JavaTimeBsonDateOptInFormatTest` (4), RJT is
`RawJavaTimeFollowsMapperTest` (30, branch only), CMUS is `CustomMapperUpdateShapeTest` (10), JTIU is `JavaTimeInUpdateDocumentTest` (6).

| # | Mutation | UVSP | JTBD | RJT | CMUS | JTIU |
|---|---|---|---|---|---|---|
| M1 | `InstantMapper` ignores the flag | green | red [1][2] | red [1][2], 8 methods | green | green |
| M2 | `InstantMapper` writes the date one hour late and reads it one hour early (wrong, but consistent) | green | red [1][2] | red [1][2], 6 methods | green | green |
| M12 | The same for `LocalDateMapper`, one day | green | red [1][2] | red [1][2], 1 method | green | green |
| M3 | `MongoFieldImpl.checkValue` does not map custom-mapped query values | green | green | **green** | red **[2] only** | green |
| M4 | `UpdateDocumentMapper` does not marshal whole-field values | red [1][2], 4 methods | green | green | green | red **[2] only** |
| M5 | The legacy sub-document of `BsonEncoder` drifts from the mapper (`seconds` renamed) | green | green | red **[1] only** | green | green |
| M6 | The wire driver does not normalise (branch) | green | green | red **[1]**, 11 methods; one of them also on [2] | green | green |
| M7 | The InMemoryDriver does not normalise (branch) | green | green | red **[2]**, 11 methods | green | green |
| M8 | The normaliser forgets `LocalTime` | green | green | red [1][2] | green | green |
| M9 | The normaliser does not walk lists | green | green | red [1][2], 2 methods | green | green |
| M10 | The normaliser does not walk sets and arrays | green | green | **green** | green | green |
| M14 | Enums of an update are written by name whatever the field says | green | green | green | green | green |

M14 is killed by `EnumStorageTest` (2 methods, both drivers), so the suite covers it; the five classes have no enum field. Two further mutations (M11 and M13, each half of M14) changed
nothing at all, not one of 720 probe cells: the update path converts an enum twice, in `UpdateDocumentMapper.mapValue` and in `marshallUpdateValue`, and either conversion alone is
enough. They are equivalent mutants and are not counted as evidence.

Reading of the table:

- **`UpdateValueShapeParityTest` is not a round-trip test, and it is still blind to M1, M2 and M12.** It compares what `store()` wrote with what an update wrote, on the raw documents.
  A defect that both share moves both sides. It has no query side (M3) and no enum, `UUID` or `Timestamp` field.
- **`JavaTimeBsonDateOptInFormatTest` pins the absolute type and value** (it kills M1, M2, M12). It has no raw way and no query.
- **`RawJavaTimeFollowsMapperTest` crosses the ways and pins absolute values**, and it runs on both drivers for real: M6 is red on the wire driver (one method also on the InMemoryDriver,
  `anInstantOutsideOfTheRangeOfADateIsRefused`, because the refusal of an out-of-range value on that driver comes from `asMap()`), M7 on the InMemoryDriver only. Two holes: M10 survives (the `Set` and array branches of `JavaTimeBsonDates.normalize` are never exercised), and M3 survives.
- **M3 on a real MongoDB is green in all five classes.** With the flag off the encoder writes the same legacy shape as the mapper, and with the flag on the new normalisation of the
  branch repairs the unmapped value on its way out. The query-side mapping of `java.time` values is now redundant on the wire driver, and only the InMemoryDriver notices if it breaks.
- **M5 dies on the wire driver only, M6 nearly.** In a CI without MongoDB, M5 survives, and M6 is caught by one test method instead of eleven.

### 4.2 Option A, kill list

| Attack | Input | Output | Consequence |
|---|---|---|---|
| A value that hides the divergence | `store(BigDecimal("2.5"))`, raw filter `{bd: BigDecimal("2.5")}` | mongo:8: 1 hit. The same with 0.1: 0 hits | One sample per type gives a green cell for a broken pair. The existing tests use 2.500. The table needs adversarial values |
| The harness compares with the object it wrote | `store` a `byte[] {1,2,3}`, filter with the same array object | InMemoryDriver: 1 hit. With a fresh equal array: 0 hits, mongo:8: 1 | The first version of the prototype had this error. Comparison values must be built separately |
| Order of the cells | The probe on the branch, flag on, raw insert of an `Instant` after any raw aggregate | InMemoryDriver stores `java.time.Instant`; alone, the same cell stores a date (D1) | A matrix finds order-dependent defects only if cells share an instance. The prototype did, by accident. Keep one shared instance per driver on purpose |
| Does the matrix see a seeded defect? | Mutation M14 under the probe | 12 of 120 enum cells change, on both drivers | It does. Under M11 alone 0 of 720 change, correctly: an equivalent mutant |
| Does it see the branch? | Probe on the base against probe on `660de8e3f` | 34 wire cells change, 0 InMemoryDriver cells, which is D1 | It found a defect that the tests of the branch (15 methods on two drivers) do not find |
| Something that is only an InMemoryDriver check | G10: derived query with a `String` for a `MorphiumId` field | InMemoryDriver 1, mongo:8 0 | Every cell needs both drivers; an InMemoryDriver-only run of the matrix would report G10 as fine |
| False safety by pinning | `store(BigDecimal("12.34"))` reads back 12.3399... | The cell is stable, so a table that records it is green | The table must mark such a cell as a known gap with a ledger id. A plain snapshot would bless it |
| Breaking something valid | none, it is a test | | |

Against the contract: `docs/howtos/update-pitfalls.md` section 1 ("raw commands stay raw") means that many "raw differs from mapper" cells are correct by contract. The table has to say
so per cell (expected: differs, by contract). That makes the contract executable; it does not conflict with it. Documents to change when the table is written: section 9 of that page
(add the query side, G6), `docs/howtos/migration-v6-to-v7.md:72` and `:120` (G12), and a note on `BigDecimal` precision (G4) wherever the mapping is described.

### 4.3 Option D (the branch), kill list

| Attack | Input | Output |
|---|---|---|
| Shared driver | D1, three steps, section 2.3 | The InMemoryDriver stops normalising, silently |
| A type next to `java.time` | flag on, raw `$set` of an `@Enumerated(ORDINAL)` enum, of a `BigDecimal`, of a `Timestamp` | Unchanged by the branch: name against ordinal, Decimal128 against double, date against long |
| Container position | flag on, raw insert of `{instants: [Instant]}` against `store()` of a `List<Instant>` | raw: `[date]`, mapper: `[{value: date}]`. Both read back. A typed `f("instants").eq(i)` finds the raw one and not the mapper one |
| An untested branch of the code | M10 | green |
| Redundant layers | M3 | green on mongo:8 |

Against the contract: the branch changes `docs/howtos/update-pitfalls.md` section 1 and extends `docs/research/serialisation-decision.md`, consistently. Its sentence that the rule holds
"on the wire driver and on the InMemoryDriver" is not true after a raw aggregate (D1). It adds a dependency from `de.caluga.morphium.driver` to four mapper classes; the decision note
argues that this is not the entity knowledge that option C of that note was rejected for. A generalisation to all types would be exactly that.

### 4.4 Option C, kill list

| Attack | Input | Output |
|---|---|---|
| Does it only move the problem? | The 720 cell probe with the prototype on | 116 of 360 cells still differ between the drivers (174 without). What is left is comparison semantics |
| A new false alarm | `byte[]` field, any comparison | With the prototype the InMemoryDriver finds nothing, because the stored array is now a decoded copy and the matcher compares arrays by identity. Without the prototype the same happens for any array that is not the identical object (G9), so the prototype exposes the defect, it does not create it |
| Key order | `store()` of an `Instant`, flag off | The InMemoryDriver returns the sub-document as `{seconds, type, nanos}`, the wire driver as `{type, seconds, nanos}`. mongod compares sub-documents with their order, the InMemoryDriver without (0 hits against 1 for swapped keys) |
| Does it break valid tests? | The `core` tagged suite of `morphium-core` on the InMemoryDriver with the prototype on: 237 classes, 1591 tests | 6 failures in two classes, 27 skipped, the rest green. `UnencodableValuesTest` (5): the prototype refuses a POJO as the test wants, but with the bare exception of the encoder instead of the one the driver wraps it in, an artefact of the prototype. `WriterPathMarshallingTest.morphiumIdsInContainersAndAsElementsMatchStoredOnes` (1): it expects an `ObjectId` in the stored document and gets the `MorphiumId` that the decoder returns, which is what a wire driver returns too. The same suite without the prototype: 1591 tests, 0 failures, 27 skipped, so the six are caused by it |
| Cost | 200000 round trips of a 626 byte document | about 5 microseconds each |

Against the contract: `docs/inmemory-driver.md:404-420` documents the verbatim storage and would be rewritten; the javadoc of `BsonEncoder.documentSizeOrZero` ("a historically legal
write", `BsonEncoder.java:50-55`) describes the behaviour that C ends; the rationale of the rejected option C in `docs/research/serialisation-decision.md` ("the InMemoryDriver does not
use the encoder") would no longer hold.

### 4.5 Options E and F, kill list [X, InMemoryDriver only for the JDQL part]

One test file, 66 JDQL texts against five documents, run on `v6.3.17`, on the base `80f9411e7` and on the fix `b9d204c7e`.

| Class | n | Examples |
|---|---:|---|
| Returned rows on 6.3.17, refused on the base | 14 | `WHERE status = PENDING`, `<> PENDING`, `NOT status = PENDING`, `status = PENDING OR status = DONE`, `where status = PENDING`, `status BETWEEN DONE AND PENDING`, and `WHERE name = PENDING` |
| ... of these, restored by `b9d204c7e` | 13 | all but `WHERE name = PENDING`, which returned `[j5]` on 6.3.17 (a bare word was a string) |
| Returned nothing on 6.3.17, refused on the base | 8 | `WHERE name = unquoted`, `WHERE amount == 10`, `WHERE amount > 5 garbage`, `WHERE status = UNKNOWN` (the intended effect of MOR-075) |
| Returned nothing on 6.3.17, returns rows on the base | 8 | `WHERE status = ?1`, `WHERE name = 'it''s'`, `WHERE amount = 1e1`, the qualified enum constant |
| Rows on both, a different result | 1 | `WHERE amount > 5 AND amount < 15 OR amount = 30`: `[j3]` on 6.3.17, `[j1, j3, j5]` on the base (MOR-082, precedence) |
| Refused on 6.3.17, returns rows on the base | 3 | `WHERE status IN ('PENDING', 'DONE')`, `WHERE status IN ?1` |
| Refused on both, with a different exception | 7 | `WHERE status IN (PENDING, DONE)`, `FROM Job WHERE status = PENDING`; three of the seven are accepted by `b9d204c7e` |
| Identical | 25 | |

- Against E: a corpus from the project's own 6.3.17 sources would not have contained the failing input (0 of 116 strings).
- Against F: the generator decides what is seen. The 66 texts were written knowing MOR-119; the argument for F is that a blind crossing of operand shape, field type and operator
  produces `status = PENDING` without that knowledge, and that was not tested blind. `WHERE name = PENDING` was found without looking for it.
- F cannot say which difference is intended. Eight "refused now" rows are the purpose of MOR-075 and fourteen were its damage; a person decides. The differential makes the decision
  visible before the release.
- The last line of the precedence row is a pattern 2 case of its own kind: accepted before and after, with a different answer.

F2, data written by 6.3.17 and read by the base, on mongo:8, 30 cells:

| Finding | Input | Output |
|---|---|---|
| `Short` | 6.3.17 `store()` of a `Short` field | On disk a Java serialisation blob `{_b64data}`. The base reads it. `f("sh").eq((short) 7)` finds the documents the base wrote and not the old ones. The migration page says "Nothing to do" (`migration-v6-to-v7.md:92`) |
| `BigDecimal` | 6.3.17 `findOneAndUpdate(Map)` with `{$set: {bd: 12.34}}` | On disk a Decimal128, exact. The base writes a double on the same call. `f("bd").eq(new BigDecimal("12.34"))` on the base: 0 hits for the old document. Not on the migration page |
| List elements | 6.3.17 `findOneAndUpdate(Map)` with `$push` of an `Instant` | A bare sub-document without `class_name`; the entity reads the element back as a `Map`, on both versions |

Against the contract: F touches neither `docs/research/serialisation-decision.md` nor `docs/howtos/update-pitfalls.md`. It needs a paragraph in `DEVELOPMENT_README.md` (the review
rule) and it feeds `docs/howtos/migration-v6-to-v7.md`: every difference that is kept becomes a line there.

### 4.6 Options B, G, I, J

- B: executed as "A on two drivers", see 2.4. The objection that it is blind to the main incident is in section 3.
- G: not executed as a framework run. The executed part is the 200 random values of G4 and the 2.5 against 0.1 pair.
- I: not prototyped. The current behaviour is executed (G8).
- J: executed locally. Baseline and mutation runs took about 40 seconds each; M5 is the mutation it would add to what CI kills, and for M6 it turns one failing method into eleven.

## 5. Recommendation

An order that one developer can follow in small pull requests.

1. **The matrix test with its expectation table (option A), run on the InMemoryDriver and, when a URI is given, on MongoDB.** This is the smallest first step that covers the largest
   part of the gaps: its prototype found G1 to G7, G9, G10 and D1, ten of the fifteen. It contains no production change. Conditions from section 4.2: adversarial values per type,
   comparison values built separately, one shared `Morphium` per driver, every known gap marked with a ledger id and not snapshotted. One ledger task per gap.
2. **CI against a real MongoDB (option J)** for the matrix and the existing value classes. A service container and one step.
3. **Small repairs the matrix made visible, one pull request each**, each with its cell turning from "known gap" to "expected": the enum `toString()` in `BsonEncoder` (G3); the
   regular expression flags (G13); the two sentences of the migration page and the query side of section 9 of `update-pitfalls.md` (G12, G6); a decision on `uuidRepresentation`
   (G14). For the branch: D1 before MOR-120 is merged, and a test with a `Set` in a raw map (M10).
4. **The version differential (option F)** as a script and a test class, run before a release and for every pull request that refuses an input that was accepted. The rule for the
   review goes into `DEVELOPMENT_README.md`: such a pull request shows the table "accepted before, refused now". First use: decide `WHERE name = PENDING` and add the `BigDecimal`
   and `Short` findings to the migration page.
5. **Option C behind a switch**, with `InMemoryWireShapeParityTest` enabled as its test, after the suites of the other modules (Jakarta Data, Quarkus, Spring, PoppyDB) have run
   with it.
6. **Fail-closed reads (option I, #211)**, last, because it is a tightening and should be the first change that is checked with step 4.

Deliberately not recommended:

- **D for all types.** It cannot solve G2, G4, G6 and G7, and it would give the driver the entity knowledge that the decision note rejected. Keep it for `java.time`.
- **B as a harness of its own.** Blind to the main incident; step 1 on two drivers gives the useful part.
- **E as a hand-kept corpus.** It would not have contained the input that failed.
- **G on its own.** It needs the contract of every cell first; fold values into step 1.
- **H now.** Right direction, too large, and it changes stored formats.

What rests on what:

- Executed: sections 1.5, 2.2, 2.3 (G1 to G13, D1), 2.4, 4.1 to 4.5; the cost figures.
- Read: section 1 apart from 1.5, G14, the shared wire driver variant of D1, the statement about CI, the number of places that compute a stored form (option H).
- Suspected: that a blind generator would have produced the MOR-119 input (4.5); that the modules outside `morphium-core` take option C as well as the core suite did; that the
  global `enumType = ORDINAL` behaves like the annotation (G2); that the typed aggregation of the InMemoryDriver bypasses `sendCommand` (option C).

## 6. Open questions for the maintainers

Decisions, not research. Each with a recommendation.

1. **Is the `BigDecimal` mapping (a double, lossy for 191 of 200 two-decimal values) the contract of 7.0, or a defect?** 7.0 aligned the update paths with it, so more ways are lossy
   than in 6.x. Recommendation: treat it as a defect and move the mapper to Decimal128 behind a switch in 7.x, default in the next major; until then say it in the documentation.
2. **Should `WHERE name = PENDING` (a bare word compared with a `String` field) be accepted again?** It returned rows on 6.3.17. Recommendation: no, keep it refused, and list it on
   the migration page with the message the parser gives; it is ambiguous with a field name.
3. **May the InMemoryDriver change what it stores (option C) inside 7.x?** Recommendation: yes, with a switch that is on by default and can be turned off for one release; the driver
   is a test tool and its present behaviour is documented as a deviation.
4. **Should a raw map follow more than `java.time`?** The same argument as for MOR-120 can be made for the globally configured `enumType`. Recommendation: no. Fix the encoder so that
   an enum is always its `name()`, and leave the ordinal to the typed API, because the per-field annotation cannot be honoured in a raw map anyway.
5. **Should a read that fails raise (#211) in 7.0 or in the next major?** Recommendation: in 7.0, which already changed the write side (MOR-059), with one entry on the migration page;
   doing it later means a second round of the same migration for every application.

## Appendix: how the evidence was produced

All probes are throwaway JUnit classes that assert nothing and write one line per cell to a file. They live untracked in the worktree of this task and in scratch worktrees; none is
part of this note.

| Probe | What it does | Where it ran |
|---|---|---|
| `ValuePathProbeTest` | the 720 cells of section 2 | base `80f9411e7`; branch `660de8e3f`; base with the option C prototype; under mutations M11 and M14 |
| `VpJakartaDataProbeTest` | derived query, JDQL parameter and JDQL literal for 13 fields of a stored document | base, with `MORPHIUM_TEST_MONGO` |
| `SemanticsProbeTest` | sub-document key order, `BigDecimal` values, regular expression flags, unencodable query values, a `Msg` payload, `byte[]`, 200 random prices, `Date` against `Instant` | base |
| `VpJdqlCorpusTest` | 66 JDQL texts, one file for 6.3.x and 7.x | `v6.3.17`, base, `b9d204c7e`; InMemoryDriver only |
| `VpCompatTest` | writes with one version, reads with another | written by `v6.3.17` and by the base, read by both, on mongo:8 |
| `VpD1ReproTest` | the three steps of D1 | branch `660de8e3f` |
| `VpWireShape` and a three line hook in `InMemoryDriver.sendCommand` | the prototype of option C | scratch copy of the base |
| Mutation scripts M1 to M14 | one text replacement each, test run, revert | scratch copy of the branch |

Commands: `mvn -o -pl morphium-core test -Dtest=... -Dmorphium.driver=pooled,inmem -Dmorphium.uri=mongodb://localhost:<port>/<db>` for the core, and
`MORPHIUM_TEST_MONGO=localhost:<port> mvn -o -pl morphium-core,morphium-jakarta-data test -Dtest=...` for Jakarta Data. Nothing was installed into the local Maven repository. The
tests ran on a JDK 25, the project targets 21.

Limits of the evidence: one MongoDB version, standalone, the pooled driver; one run per measurement; the option C suite run covers the `core` tag of `morphium-core` only; the JDQL
differential ran on the InMemoryDriver only, which is sufficient for what the parser accepts and not for what a query returns on MongoDB.
