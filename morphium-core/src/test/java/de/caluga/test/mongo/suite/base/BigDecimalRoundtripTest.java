package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-122: a {@code BigDecimal} field with {@code useBsonDecimal128} on is stored as the exact
 * BSON decimal128, so it reads back unchanged; with the flag off (the 7.x default) it keeps the
 * lossy double form, which only exact values such as 2.5 survive. The read path accepts both
 * forms whatever the flag says, so a value written by the older form still reads (as the double it
 * was written), and a decimal128 written by the new form reads even when the flag is off.
 * <p>
 * The out-of-range fallback: a value decimal128 cannot hold (huge exponent) does not fail the
 * write, it falls back to the double with a warning.
 */
@Tag("core")
public class BigDecimalRoundtripTest extends MultiDriverTestBase {

    @Entity(collectionName = "bd_roundtrip")
    public static class BdEntity {
        @Id
        public MorphiumId id;
        public String tag;
        public BigDecimal amount;
    }

    private static final String TWO_DECIMALS = "12.34";
    private static final String TWENTY_DECIMALS = "1.23456789012345678901";
    private static final String OUT_OF_RANGE = "1E7000";   // exponent far beyond decimal128's -6176..6111

    private static void withDecimal128(Morphium m, boolean flag, Runnable body) {
        boolean original = m.getConfig().objectMappingSettings().isUseBsonDecimal128();
        m.getConfig().objectMappingSettings().setUseBsonDecimal128(flag);

        try {
            body.run();
        } finally {
            m.getConfig().objectMappingSettings().setUseBsonDecimal128(original);
        }
    }

    private static Map<String, Object> raw(Morphium m, MorphiumId id) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase())
        .setColl(m.getMapper().getCollectionName(BdEntity.class)).setFilter(Map.of("_id", id));

        try {
            List<Map<String, Object>> res = find.execute();
            return res.isEmpty() ? null : res.get(0);
        } finally {
            find.releaseConnection();
        }
    }

    private static MorphiumId store(Morphium m, String tag, BigDecimal amount) {
        BdEntity e = new BdEntity();
        e.id = new MorphiumId();
        e.tag = tag;
        e.amount = amount;
        m.store(e);
        return e.id;
    }

    /** a store() with a raw insert, so the flag's write path is exercised without the mapper */
    private static MorphiumId insert(Morphium m, String tag, Object rawAmount) throws Exception {
        MorphiumId id = new MorphiumId();
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase())
        .setColl(m.getMapper().getCollectionName(BdEntity.class))
        .setDocuments(List.of(Map.of("_id", id, "tag", tag, "amount", rawAmount)));
        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
        return id;
    }

    /** store() + get(): the exact decimal128 roundtrip, and the lossy double form when the flag is off */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void roundtripsTwoAndTwentyDecimalPlaces(Morphium m) throws Exception {
        try (m) {
            withDecimal128(m, true, () -> {
                for (String v : List.of(TWO_DECIMALS, TWENTY_DECIMALS)) {
                    store(m, "on-" + v, new BigDecimal(v));
                    BdEntity got = m.createQueryFor(BdEntity.class).f("tag").eq("on-" + v).get();
                    assertNotNull(got, "flag on: " + v);
                    assertEquals(0, new BigDecimal(v).compareTo(got.amount), "flag on: exact value must survive");
                    assertEquals(v, got.amount.toPlainString(), "flag on: the digits must not move");
                }
            });

            // flag off (the 7.x default): the write is a double, an exact value survives it
            withDecimal128(m, false, () -> {
                store(m, "off-exact", new BigDecimal("2.5"));
                BdEntity got = m.createQueryFor(BdEntity.class).f("tag").eq("off-exact").get();
                assertNotNull(got, "flag off: 2.5");
                assertEquals(0, new BigDecimal("2.5").compareTo(got.amount), "flag off: 2.5 has an exact double");
            });
        }
    }

    /** Scale is not part of the value: 2.0 and 2.00 are the same number, and both read back exactly */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void scaleSensitiveValuesReadBackByValue(Morphium m) throws Exception {
        try (m) {
            withDecimal128(m, true, () -> {
                store(m, "scale-2.0", new BigDecimal("2.0"));
                store(m, "scale-2.00", new BigDecimal("2.00"));

                // equality is by value, not by BigDecimal.equals (which is scale sensitive)
                assertEquals(2, m.createQueryFor(BdEntity.class).f("amount").eq(new BigDecimal("2")).countAll(),
                        "2.0 and 2.00 must both match the value 2");
                assertEquals(2, m.createQueryFor(BdEntity.class).f("amount").eq(new BigDecimal("2.0")).countAll());
                assertEquals(2, m.createQueryFor(BdEntity.class).f("amount").eq(new BigDecimal("2.00")).countAll());

                BdEntity twoDotZero = m.createQueryFor(BdEntity.class).f("tag").eq("scale-2.0").get();
                assertEquals(0, new BigDecimal("2.0").compareTo(twoDotZero.amount));
                BdEntity twoDotZeroZero = m.createQueryFor(BdEntity.class).f("tag").eq("scale-2.00").get();
                assertEquals(0, new BigDecimal("2.00").compareTo(twoDotZeroZero.amount));
            });
        }
    }

    /** A mixed collection: old rows written as double, new rows as decimal128, one answer */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mixedDoubleAndDecimal128RowsAnswerTheSame(Morphium m) throws Exception {
        try (m) {
            // old form (flag off, the default): stored as the double 12.34
            withDecimal128(m, false, () -> store(m, "old", new BigDecimal(TWO_DECIMALS)));
            // new form (flag on): stored as the exact decimal128 12.34
            withDecimal128(m, true, () -> store(m, "new", new BigDecimal(TWO_DECIMALS)));

            // mongod answers the numeric value of both rows. The double 12.34 is NOT exactly
            // decimal 12.34 (its binary expansion is 12.339999999999999857891452847979962825775146484375),
            // so equality with the exact decimal128 does not match it - only the double form does.
            // A range still covers both, because 12.339999999999999857891452847979962825775146484375
            // lies between 12 and 13.
            assertEquals(1, m.createQueryFor(BdEntity.class).f("amount").eq(new BigDecimal(TWO_DECIMALS)).countAll(),
                    "the exact decimal128 row answers; the double row is the nearest binary value, not equal to it");
            assertEquals(2, m.createQueryFor(BdEntity.class).f("amount").gte(new BigDecimal("12")).f("amount").lte(new BigDecimal("13")).countAll(),
                    "a range must cover both forms");
            assertEquals(2, m.createQueryFor(BdEntity.class).f("tag").in(List.of("old", "new")).asList().size(),
                    "both rows are read back through the mapper, whatever form they were written in");
        }
    }

    private static Map<String, Object> rawThrowing(Morphium m, MorphiumId id) {
        try {
            return raw(m, id);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /** A value decimal128 cannot hold does not fail the write: it falls back to the double, with a warning */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void outOfRangeValueFallsBackToDouble(Morphium m) throws Exception {
        try (m) {
            withDecimal128(m, true, () -> {
                MorphiumId id = store(m, "huge", new BigDecimal(OUT_OF_RANGE));

                // the write must not fail; the stored value is the lossy double of the number,
                // which is what the fallback produces (and what mongod stores for Infinity too)
                Map<String, Object> raw = rawThrowing(m, id);
                assertNotNull(raw);
                Object stored = raw.get("amount");
                assertTrue(stored instanceof Number, "the stored value must be a number: " + stored);
                assertEquals(Double.POSITIVE_INFINITY, ((Number) stored).doubleValue());

                // reading that document back through the entity is a mapper question: a double
                // Infinity has no BigDecimal, so the read names the reason (see the mapper test
                // unmarshallDecimal128NanAndInfinityHaveNoBigDecimal). Only the write must not
                // have thrown: verify the document is there via a raw find, no field mapping.
                FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase())
                .setColl(m.getMapper().getCollectionName(BdEntity.class)).setFilter(Map.of("_id", id));
                try {
                    assertEquals(1, find.execute().size(), "the fallback write must have stored the document");
                } finally {
                    find.releaseConnection();
                }
            });
        }
    }

    /** The read path keeps working with the flag off for a value that the new form wrote (decimal128) */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void decimal128WrittenWithTheFlagOnReadsWithTheFlagOff(Morphium m) throws Exception {
        try (m) {
            withDecimal128(m, true, () -> store(m, "decimal", new BigDecimal(TWENTY_DECIMALS)));

            withDecimal128(m, false, () -> {
                BdEntity got = m.createQueryFor(BdEntity.class).f("tag").eq("decimal").get();
                assertNotNull(got, "the read path does not depend on the flag");
                assertEquals(0, new BigDecimal(TWENTY_DECIMALS).compareTo(got.amount));
            });
        }
    }

    /** A raw insert of a Decimal128 (NaN/Infinity have no BigDecimal) fails the field read loudly */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void rawDecimal128NanAndInfinityReadThroughTheMapper(Morphium m) throws Exception {
        try (m) {
            MorphiumId id = insert(m, "nan", Decimal128.NEGATIVE_NaN);

            Map<String, Object> raw = rawThrowing(m, id);
            assertNotNull(raw);
            // BsonDecoder hands a Decimal128 back as it is (NaN/Infinity have no BigDecimal)
            Object stored = raw.get("amount");
            assertTrue(stored instanceof Decimal128, "the stored value must be a Decimal128: " + stored);
            assertTrue(((Decimal128) stored).isNaN(), "the NaN must survive the roundtrip: " + stored);

            // a BigDecimal field cannot hold NaN - the read names the reason instead of a cast failure
            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> m.createQueryFor(BdEntity.class).f("tag").eq("nan").get());
            assertTrue(thrown.getMessage().contains("amount"), "the failure must name the field: " + thrown.getMessage());
        }
    }
}
