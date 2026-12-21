# Plan MOR-122: BigDecimal stored exactly (decimal128), not as a lossy double

**Date:** 2026-12-21
**Status:** Decision recorded (MOR-140), implementation next
**Related:** #343, #334, MOR-140 (decision), MOR-122 (ledger task), MOR-144 (MorphiumId compare), MOR-130 (regex flags, same "stored form" family)

## 1. The defect

`BigDecimalMapper.marshall()` (BigDecimalMapper.java:7-9) writes `o.doubleValue()`. Of 200 random
values with two decimals (seed 42) written by `store()`, 9 read back with the same numeric value and
191 changed: `12.34` reads back as
`12.339999999999999857891452847979962825775146484375`. Since 7.0, `Query.set`,
`findOneAndUpdate(Map)` and the update builder are aligned with `store()` (MOR-120/MOR-122 work in
the 7.x branch), so every typed write path is lossy now. Raw maps already write an exact decimal128
(BsonEncoder.java:205-213, added in 40f862fa2 for mongodump compatibility). The wire roundtrip is
complete: the decoder reads 0x13 back as `BigDecimal` (BsonDecoder.java:222-231).

Decision (MOR-140, 2026-12-21): a precision loss is not explainable, it is a defect. MongoDB parity
is the product; the 5 microseconds a roundtrip costs do not matter.

## 2. What changes

### Write side

`BigDecimalMapper.marshall(BigDecimal)` returns the `BigDecimal` itself instead of `doubleValue()`.
`BsonEncoder.encodeObject` already handles `java.math.BigDecimal` (writes BSON type 0x13), so no
encoder change is needed. The InMemoryDriver stores the Java object (documented deviation,
MOR-127 pending) and compares it with `QueryHelper.exactDecimal`, which is exact for `BigDecimal`
since the value-parity fix; MOR-141 allows the InMemoryDriver to move to the encoded form inside
7.x (switch on by default), which makes this cell identical to the wire driver by construction.

### Read side

`unmarshall` must keep reading doubles that are already on disk (old data):
- `BigDecimal` → as is
- `Decimal128` → `bigDecimalValue()`; a decimal128 negative zero (it appears on the server through
  `$mul -1` on a decimal 0) is the number zero and comes back as `BigDecimal.ZERO` because
  `bigDecimalValue()` refuses it; NaN/Infinity has no `BigDecimal` representation and fails the
  field read with a named reason (`IllegalArgumentException`)
- any `Number` → `new BigDecimal(n.toString())` for `Integer`/`Long`/`BigInteger` (exact, no
  double hop), `new BigDecimal(n.doubleValue())` for `Float`/`Double` (a double read back has
  only double precision — the conversion is exact for what was stored)
- anything else → `new BigDecimal(d.toString())`

### The switch (pattern: `useBsonDateForJavaTime`)

`ObjectMappingSettings.useBsonDecimal128` — **default false in 7.x**: 7.0 keeps the double form
by default so existing installations do not change what they store on upgrade (MOR-140 decision
was "the loss is a defect"; the fix rolls out behind the switch first). The switch exists so an
installation that wants MongoDB parity now flips it on without patching; the default flips to true
in the next major, where the switch becomes the escape hatch for the old form. The flag is read
through a `BooleanSupplier` exactly like `useBsonDateForJavaTime` (ObjectMapperImpl.java:209-213):
the mappers are registered in the constructor before the config exists. `BigDecimalMapper` gets
`new BigDecimalMapper(this::useBsonDecimal128)`. When the flag is off, `marshall` keeps
`doubleValue()`; when it is on, `marshall` returns the `BigDecimal` itself and the encoder writes
decimal128.

Both read forms work in both settings: the read path never depends on the flag.

## 3. Edge cases (#343, decided now)

| Case | Behaviour | Why |
|---|---|---|
| Existing double data | read unchanged | read path is tolerant by construction |
| `decimal128` NaN / Infinity | `unmarshall` throws `IllegalArgumentException` naming the field and the value | no `BigDecimal` exists; the field type cannot hold it, so the read fails loudly instead of returning a `Decimal128` the field type rejects |
| `decimal128` negative zero | `unmarshall` returns `BigDecimal.ZERO` | `bigDecimalValue()` refuses -0, but -0 is the number zero (it appears on the server through `$mul -1` on a decimal 0); a document holding it must stay readable |
| Scale in index keys | index keys use `compareTo` semantics (`BigDecimal.compareTo`), bucket placement by value not scale | MongoDB indexes on value equality; `equals` scale sensitivity would silently miss lookups. The `IndexKey` equality for a `BigDecimal` key must not use `BigDecimal.equals` |
| Out-of-range values (34 significant digits, exponent limits) | `new Decimal128(BigDecimal)` throws for non-representable values; catch and fall back to the lossy double with a warning | a value the format cannot hold must not make `store()` fail silently; warning keeps it visible |

## 4. What is verified

- `BsonEncoder` writes 0x13 for `BigDecimal` (BsonEncoder.java:205-213)
- `BsonDecoder` reads 0x13 back as `BigDecimal` (BsonDecoder.java:222-231)
- `QueryHelper.compareNumbers`/`numericEquals` compare `BigDecimal` exactly since the value-parity
  fix (MOR-143): `2.5 == 2.5d`, `0.1 != 0.1d` — a decimal128 filter matches a double collection
  cell by numeric value, so a mixed collection (old double rows + new decimal128 rows) answers the
  same on both drivers
- `ValueParityMatrixTest` runs with `useBsonDateForJavaTime` off/on; add the decimal128 case with
  the flag off (old writes) and on (new writes) and pin both in the expectations

## 5. Test plan

1. `BigDecimalRoundtripTest`: `store()` + `get()` of values with 2 and 20 decimals, scale-sensitive
   pairs (`2.0` vs `2.00`), NaN/Infinity (read path only), out-of-range fallback, flag on/off.
2. `ValueParityMatrixTest`: add a `bdExact` cell (already in known-gaps.tsv for MOR-122) with the
   flag off and on; expectations for PooledDriver and InMemDriver must match mongod.
3. `NumericTypeMatchTest`: filter `f("amount").eq(new BigDecimal("12.34"))` against a collection
   that holds a mix of old double rows and new decimal128 rows; the answer must be the same on
   mongo, PoppyDB and InMemoryDriver.
4. Index test: an index on the field, `eq` and range lookups with `2.0` and `2.00` — same matches
   as mongod.

## 6. Migration page

One paragraph under "7.0 changes": with `ObjectMappingSettings.useBsonDecimal128(true)` a
`BigDecimal` field is stored as decimal128 instead of a lossy double. Data written by earlier
builds (double) keeps reading; mixed collections answer consistently because comparison is by
numeric value. The default stays off in 7.x — existing installations keep the old write form
until they flip the switch — and flips to true in the next major, where the switch is the escape
hatch for the old form (MOR-140).

## 7. Out of scope

- Storing `Double`/`Float` as decimal128 (measured and rejected: no precision to gain, 40-240x
  comparison cost) — #334 companion
- MOR-127 (InMemoryDriver through BsonEncoder) — separate task, unblocked by MOR-141
- MOR-149 (one function computing the stored form everywhere) — the plan this document must
  eventually feed
