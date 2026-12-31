package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * MOR-143: a Decimal128 compares with a double, int or long by its exact value: 2.5 is the double 2.5, 0.1 is not the double 0.1,
 * and 2^53+1 is not the double 2^53. NaN and -0 differ from mongod and are left out on purpose.
 */
@Tag("core")
public class DecimalExactValueParityTest extends ExprParityTestBase {

    private static final String COLL = "decimal_exact_parity";
    private static final long BIG = 9007199254740993L;

    private static BigDecimal dec(String s) {
        return new BigDecimal(s);
    }

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, Doc.of("_id", 1, "v", 2.5), Doc.of("_id", 2, "v", dec("0.1")), Doc.of("_id", 3, "v", dec("2.5")),
             Doc.of("_id", 4, "v", 0.1), Doc.of("_id", 5, "v", dec(Long.toString(BIG))), Doc.of("_id", 6, "v", 9007199254740992.0),
             Doc.of("_id", 7, "v", BIG));
    }

    private static List<Object> ids(Morphium m, Map<String, Object> filter, Map<String, Object> sort) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).setSort(sort).execute())
               .stream().map(d -> d.get("_id")).collect(Collectors.toList());
    }

    private static void find(Morphium m) throws Exception {
        Map<String, Object> byId = Doc.of("_id", 1);
        assertEquals(List.of(1, 3), ids(m, Doc.of("v", dec("2.5")), byId));
        assertEquals(List.of(1, 3), ids(m, Doc.of("v", 2.5), byId));
        assertEquals(List.of(4), ids(m, Doc.of("v", 0.1), byId));
        assertEquals(List.of(2), ids(m, Doc.of("v", dec("0.1")), byId));
        assertEquals(List.of(5, 7), ids(m, Doc.of("v", BIG), byId));
        assertEquals(List.of(6), ids(m, Doc.of("v", 9007199254740992.0), byId));
        assertEquals(List.of(1, 3, 4), ids(m, Doc.of("v", Doc.of("$in", list(2.5, 0.1))), byId));
        assertEquals(List.of(4), ids(m, Doc.of("v", Doc.of("$gte", 0.1, "$lte", 0.1)), byId));
        assertEquals(List.of(5, 7), ids(m, Doc.of("v", Doc.of("$gt", 9007199254740992.0)), byId));
        // ties keep no order, the second key makes it defined
        assertEquals(List.of(2, 4, 1, 3, 6, 5, 7), ids(m, Doc.of(), Doc.of("v", 1, "_id", 1)));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findSortAndIndex(Morphium m) throws Exception {
        try (m) {
            docs(m);
            find(m);
            with(m, con -> new CreateIndexesCommand(con).setDb(m.getDatabase()).setColl(COLL)
                 .setIndexes(List.of(Doc.of("key", Doc.of("v", 1), "name", "v_1"))).execute());
            find(m);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void distinctAndGroup(Morphium m) throws Exception {
        try (m) {
            docs(m);
            var distinct = with(m, con -> new DistinctMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setKey("v").execute());
            assertEquals(5, distinct.size(), distinct.toString());
            var groups = aggregate(m, COLL, List.of(Doc.of("$group", Doc.of("_id", "$v", "n", Doc.of("$sum", 1)))));
            assertEquals(5, groups.size(), groups.toString());
        }
    }
}
