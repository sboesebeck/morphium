# Serialisation of update operator maps: decision

## Decision

Five options were considered for serialising update operator maps; the table gives the verdict, the evidence and the owning task for each.

| Option | Verdict | Evidence | Task |
|---|---|---|---|
| A, mapper-aware update builder | Adopt as target API (not in this change) | Update-path patterns 2, 5 and 7 of docs/research/other-clients.md; needed for Jakarta Data `UPDATE ... SET` (docs/research/jakarta-data-1.1.md, section 4) | MOR-006 |
| B, marshal operator maps in `Query.findOneAndUpdate` | Adopt now | Hypothesis 1 of docs/research/reproduction-results.md (six shapes fail); patterns 1 and 4 of docs/research/other-clients.md | MOR-002 and MOR-003 |
| C, POJO fallback hook in `BsonEncoder` | Reject | The InMemoryDriver does not use the encoder, so it would still diverge (hypothesis 4); the driver layer would depend on the mapper; the encoder knows no entity type, so it cannot translate keys | None (MOR-029 gives the InMemoryDriver the same up-front rejection) |
| D, embedded classes inherit `translateCamelCase` from the owning entity | Opt-in only, never the default | Hypothesis 2; no other client makes embedded naming depend on its owner (pattern 15 of docs/research/other-clients.md); a silent change would rename stored keys | MOR-015 and MOR-016 |
| E, startup guard for an `@Embedded` under an `@Entity(translateCamelCase=false)` | Adopt | Cheap, non-breaking, would have caught hypothesis 2 | MOR-014 |

## Room for the builder (option A)

MOR-002 introduces a package-private `UpdateDocumentMapper` in `de.caluga.morphium.query` and splits `Query.findOneAndUpdate` into a mapping step and a private `findOneAndUpdateMapped(Map alreadyMapped, boolean upsert, boolean returnNew)`. The builder (MOR-006) and the options-object overload (MOR-008) call the second part directly, so they can pass in a document they have already mapped. Mapping is idempotent, so a double pass is harmless. Nested and positional paths (`a.b`, `$`, `$[x]`) and `@Reference` fields are not handled by MOR-002.

## Finding: marshallIfNecessary must not become the mapper API

The existing `ObjectMapperImpl.marshallIfNecessary(Object)` must NOT be exposed on `MorphiumObjectMapper` for update values. Reasons:

- Custom-mapped values go through `serialize()`, which wraps a non-Map result as `{"value": x}` and adds `class_name` to Map results (ObjectMapperImpl.java:310-312, ObjectMapperImpl.java:391, ObjectMapperImpl.java:394).
- An `Iterable` is serialised with `serializeIterable(it, null, null)` (ObjectMapperImpl.java:333-335) and enums then become `{class_name, name}` (ObjectMapperImpl.java:785-786, ObjectMapperImpl.java:920-924), while a raw `List<Enum>` reaches the encoder today as a plain string (BsonEncoder.java:354-357).
- Arrays: elements are marshalled first and then passed to `serializeIterable` (ObjectMapperImpl.java:318-331), so array elements get no `class_name` while Iterable elements get one (ObjectMapperImpl.java:775-778).
- Its only callers outside the class are the two aggregators, so it is not a general-purpose API. A new `marshallUpdateValue(Object)` that rewrites only POJOs and enums is used instead.

## Phasing

1. PR 1: values and the `_id` pin rule - MOR-002, MOR-003.
2. PR 2: key translation for operator maps behind a configuration switch - MOR-041.
3. PR 3: writer path delegation - MOR-042.

The `_id` pin rule is based on the measurements in docs/research/upsert-id-seeding-probe.md.


---

> **Superseded in part (reconciliation with upstream #335, see plan-reconcile-335.md):** the update-value walk has two positions (whole field / element) and follows `store()` for custom-mapped values; `BigDecimal`, `Character` and `Timestamp` are no longer left as they are, and a single embedded value carries `class_name` in both positions.

## `java.time` in raw maps follows `useBsonDateForJavaTime` (MOR-120)

**Decision.** With `useBsonDateForJavaTime = true` the `java.time` values of a map that goes into a driver command are converted to BSON dates by the same mappers `store()` uses. With the flag
off nothing changes. The flag decides, not the command and not a new switch.

**Why the flag.** #402 kept the raw path raw because a changed default would silently change the stored format for everybody who writes raw maps. Tying the raw path to the flag keeps that:
nobody who has not set the flag sees a difference, and whoever has set it has asked for BSON dates for `java.time` and got them from every other path, the raw one was the exception that
produced a silent empty result (a sub-document compared with a date). A second switch only for raw maps would let the two ways disagree again by configuration. The same reasoning keeps
`java.util.Date` as it is: it is a date in both modes.

**Note, 2026-12-24 (MOR-127, #336).** One part of the rationale against option C no longer holds: the InMemoryDriver sends every command through `BsonEncoder` and `BsonDecoder`
since 7.0, so "the InMemoryDriver does not use the encoder" is history. Option C stays rejected for the other two reasons (the driver layer would depend on the mapper, the
encoder knows no entity type), and a POJO in a raw command is now refused by both drivers in the same way.

**Where.** Not in `BsonEncoder` (option C above stays rejected: the encoder is static, knows neither the setting nor the instance, and the InMemoryDriver does not use it). The driver
follows the setting of its `Morphium` instance (`MorphiumDriver#setJavaTimeAsBsonDate`, read for every command); `MongoCommand#asMap()` converts the field values while it builds the
document the wire driver sends, and `InMemoryDriver#sendCommand` calls `MongoCommand#applyJavaTimeAsBsonDate()` before it dispatches, so both drivers see the same values. The converter
(`JavaTimeBsonDates`) calls the four mappers, so format, time zone, precision and range are theirs. It copies a map or list only if it holds a `java.time` value. The dependency of the
driver layer on the mapper is limited to those four classes and carries no entity knowledge, which was the objection to option C.

**Other types.** `LocalDateTime`, `LocalDate` and `LocalTime` hang on the same flag and have the same trap, so they are part of the change: a rule for `Instant` alone would leave two
formats for one flag.

**Precision.** The rest below a millisecond is cut off, as in the mapper, also for a comparison value, so a raw filter and `query.f(...)` give the same answer for the same `Instant`. The
alternative (round a lower bound up, an upper bound down) would make the two ways disagree; it is not done. Values outside of the range of a date are refused.

**Old documents.** They stay readable and are not found by a date query, in either way: mongod compares a sub-document with a sub-document. A fallback `$or` over both shapes was not added:
it would change the query for everybody and hide the migration that is needed.

**Containers.** A raw list holds bare dates. The `{"value": ...}` wrapper of `store()` for container fields is an artefact of the generic serialisation, not something a hand-built map
should reproduce; the limit is documented in the configuration reference.

**Other raw ways.** Every driver command that carries a filter, update or document map goes through the same two places, and so does `Query#rawQuery(Map)`, which ends in a `FindCommand`.
A command that does not pass `MongoCommand` (a document written with a driver-level call that bypasses commands) is not covered.

**A shared driver (MOR-128).** The rule belongs to the driver, not to the instance: a raw command is built from a connection and does not know the `Morphium` that issues it. With
`sharedConnectionPool` or `inMemorySharedDatabases` several instances use one driver, and the first version of MOR-120 let the one that was initialised last replace the rule for all of
them, without an error: a raw filter of the first instance then stopped matching the dates that its own mapper writes. Two ways were open: make the setting travel with the connection each
instance hands out, or let the instances of one shared driver agree and refuse the one that does not. The second was chosen. The first would touch every command and every way of getting a
connection to serve a combination that has no use: nobody needs two formats for `java.time` in one database through one pool, and the stored format is the property of the collection, not
of the client. A refused start is loud and early; a wrong stored format is neither. The instance that disagrees gets an `IllegalStateException` that names `useBsonDateForJavaTime` and the
sharing setting, and the instances that already use the driver do not change. While a driver has owners, the rule is the one of the first owner that is still open; closing an instance does
not change what the others send, and a driver that lost all its owners is closed, so the next instance chooses freely. The agreement is checked when an instance is created. Changing the
flag of one instance at runtime while others share its driver is not supported (the rule of the first owner wins).
