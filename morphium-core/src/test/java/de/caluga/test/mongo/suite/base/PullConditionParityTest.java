package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-179: a {@code $pull} condition that is a document without a top-level operator is a query on the element,
 * as it is on mongod. The rows and their expectations are measured on mongod; rows 11 to 13 carry the measured
 * result in the comment.
 */
@Tag("core")
public class PullConditionParityTest extends MultiDriverTestBase {
    private static final String COLL = "pull_condition_parity";

    @Entity(collectionName = "pull_condition_parity_entity")
    public static class Holder {
        @Id
        public String id;
        public List<BigDecimal> amounts;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> doc(Object... keysAndValues) {
        Map<String, Object> d = new LinkedHashMap<>();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            d.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }

        return d;
    }

    private static List<Object> list(Object... values) {
        return new ArrayList<>(java.util.Arrays.asList(values));
    }

    private static void insert(Morphium m, String id, Object array) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null))
                .setDb(m.getDatabase()).setColl(COLL).setDocuments(List.of(doc("_id", id, "arr", array)));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static void update(Morphium m, String id, Map<String, Object> update) throws Exception {
        UpdateMongoCommand upd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null))
                .setDb(m.getDatabase()).setColl(COLL);

        try {
            upd.addUpdate(Doc.of("_id", id), update, null, false, false, null, null, null);
            upd.execute();
        } finally {
            upd.releaseConnection();
        }
    }

    private static void pull(Morphium m, String id, String field, Object condition) throws Exception {
        update(m, id, Doc.of("$pull", Doc.of(field, condition)));
    }

    private static Map<String, Object> read(Morphium m, String id) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null))
                .setDb(m.getDatabase()).setColl(COLL).setFilter(Doc.of("_id", id));

        try {
            List<Map<String, Object>> found = f.execute();
            assertEquals(1, found.size(), "document " + id);
            return found.get(0);
        } finally {
            f.releaseConnection();
        }
    }

    private static Object arr(Morphium m, String id) throws Exception {
        return read(m, id).get("arr");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row1_scalarConditionMatchesEqualElements(Morphium m) throws Exception {
        try (m) {
            insert(m, "r1", list(5, 6));
            pull(m, "r1", "arr", 5);
            assertEquals(list(6), arr(m, "r1"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row2_operatorConditionOnScalarElements(Morphium m) throws Exception {
        try (m) {
            insert(m, "r2", list(1, 5, 6));
            pull(m, "r2", "arr", Doc.of("$gte", 5));
            assertEquals(list(1), arr(m, "r2"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row3_inConditionMatchesScalarsAndDocuments(Morphium m) throws Exception {
        try (m) {
            insert(m, "r3", list(1, 2, doc("a", 3), doc("a", 4)));
            pull(m, "r3", "arr", Doc.of("$in", list(2, doc("a", 3))));
            assertEquals(list(1, doc("a", 4)), arr(m, "r3"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row4_conditionOnAFieldWithAnOperator(Morphium m) throws Exception {
        try (m) {
            insert(m, "r4", list(doc("value", 90), doc("value", 10)));
            pull(m, "r4", "arr", Doc.of("value", Doc.of("$gte", 80)));
            assertEquals(list(doc("value", 10)), arr(m, "r4"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row5_conditionWithTwoFieldsOneAnOperator(Morphium m) throws Exception {
        try (m) {
            insert(m, "r5", list(doc("a", 1, "value", 90), doc("a", 2, "value", 90)));
            pull(m, "r5", "arr", Doc.of("a", 1, "value", Doc.of("$gte", 80)));
            assertEquals(list(doc("a", 2, "value", 90)), arr(m, "r5"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row6_singleFieldConditionOnDocuments(Morphium m) throws Exception {
        try (m) {
            insert(m, "r6", list(doc("a", 1, "b", 2), doc("a", 2)));
            pull(m, "r6", "arr", Doc.of("a", 1));
            assertEquals(list(doc("a", 2)), arr(m, "r6"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row7_twoFieldConditionIgnoresKeyOrder(Morphium m) throws Exception {
        try (m) {
            insert(m, "r7", list(doc("b", 2, "a", 1), doc("a", 1, "b", 3)));
            pull(m, "r7", "arr", Doc.of("a", 1, "b", 2));
            assertEquals(list(doc("a", 1, "b", 3)), arr(m, "r7"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row8_documentConditionLeavesScalarsAndArraysAlone(Morphium m) throws Exception {
        try (m) {
            insert(m, "r8", list(5, doc("a", 1), list(1, 2), "x"));
            pull(m, "r8", "arr", Doc.of("a", 1));
            assertEquals(list(5, list(1, 2), "x"), arr(m, "r8"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row9_dottedKeyConditionOnNestedDocument(Morphium m) throws Exception {
        try (m) {
            insert(m, "r9", list(doc("a", doc("b", 1)), doc("a", doc("b", 2))));
            pull(m, "r9", "arr", Doc.of("a.b", 1));
            assertEquals(list(doc("a", doc("b", 2))), arr(m, "r9"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row10_elemMatchStaysAsBefore(Morphium m) throws Exception {
        try (m) {
            // measured on mongod 9.0.4: a top-level $elemMatch matches array elements only; a document element
            // that would match the criteria is not removed (the existing #249 path of the InMemoryDriver is
            // left unchanged by MOR-179). Non-matching criteria keep the elements on both.
            insert(m, "r10", list(doc("score", 8, "item", "B"), doc("score", 9, "item", "B")));
            pull(m, "r10", "arr", Doc.of("$elemMatch", doc("score", 7, "item", "B")));
            assertEquals(list(doc("score", 8, "item", "B"), doc("score", 9, "item", "B")), arr(m, "r10"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row11_emptyConditionRemovesMapElementsOnly(Morphium m) throws Exception {
        try (m) {
            // measured on mongod 127.0.0.1:27020: {} removes every document element and only those;
            // scalars and arrays stay in the array
            insert(m, "r11", list(doc("a", 1), 5, list(1, 2), doc()));
            pull(m, "r11", "arr", Doc.of());
            assertEquals(list(5, list(1, 2)), arr(m, "r11"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row12_operatorMixedWithFieldIsRejectedWithCode2(Morphium m) throws Exception {
        try (m) {
            // measured on mongod 127.0.0.1:27020: code 2 "unknown top level operator: $gte. If you have a field
            // name that starts with a '$' symbol, consider using $getField or $setField." and no change
            insert(m, "r12", list(doc("a", 1), doc("a", 1, "v", 90)));
            MorphiumDriverException e = assertThrows(MorphiumDriverException.class,
                    () -> pull(m, "r12", "arr", Doc.of("a", 1, "$gte", 5)));
            assertEquals(2, e.getMongoCode(), "error code: " + e.getMessage());
            assertTrue(e.getMessage().contains("unknown top level operator: $gte"), e.getMessage());
            assertEquals(list(doc("a", 1), doc("a", 1, "v", 90)), arr(m, "r12"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void row13_arrayConditionIsExactArrayEquality(Morphium m) throws Exception {
        try (m) {
            // measured on mongod 127.0.0.1:27020: [1, 2] removes only the element equal to that array
            insert(m, "r13", list(list(1, 2), list(3, 4), doc("x", 1), 1, 2));
            pull(m, "r13", "arr", list(1, 2));
            assertEquals(list(list(3, 4), doc("x", 1), 1, 2), arr(m, "r13"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void pullThroughQueryWithWrappedScalarElement(Morphium m) throws Exception {
        try (m) {
            Holder h = new Holder();
            h.id = "query";
            h.amounts = new ArrayList<>(List.of(new BigDecimal("10"), new BigDecimal("90"), new BigDecimal("50")));
            m.store(h);
            m.createQueryFor(Holder.class).f("id").eq("query").pull("amounts", Doc.of("$gte", new BigDecimal("50")));

            Holder back = m.createQueryFor(Holder.class).f("id").eq("query").get();
            assertNotNull(back);
            assertEquals(1, back.amounts.size());
            assertEquals(10, back.amounts.get(0).intValueExact());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void dottedTargetPathUsesTheFallbackMatchField(Morphium m) throws Exception {
        try (m) {
            insert(m, "dotted", list());
            update(m, "dotted", Doc.of("$set", Doc.of("outer", list(doc("list", list(doc("value", 90), doc("value", 10)))))));

            pull(m, "dotted", "outer.0.list", Doc.of("value", Doc.of("$gte", 80)));
            List<?> outer = (List<?>) read(m, "dotted").get("outer");
            List<?> inner = (List<?>) ((Map<?, ?>) outer.get(0)).get("list");
            assertEquals(list(doc("value", 10)), inner);
        }
    }
}
