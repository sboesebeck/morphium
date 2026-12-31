package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * MOR-183: a $pull condition with an operator in front: $elemMatch looks into elements that are arrays, not at the element, and $and, $or and $nor are queries on
 * the element. Every expectation is what mongod 9.0 answers.
 */
@Tag("core")
public class PullOperatorParityTest extends MultiDriverTestBase {

    private static final String COLL = "pull_operator_parity";

    private static final Map<String, Object> A = Doc.of("item", "A", "score", 5);
    private static final Map<String, Object> B = Doc.of("item", "B", "score", 8);
    private static final List<Object> ELEMENTS = List.of(A, B, List.of(B), "ab", List.of("ab"), Doc.of("p", "ab"), 6);

    /** the array after the pull, or the code of the refusal */
    private static Object pulled(Morphium m, Object condition) throws Exception {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        InsertMongoCommand insert = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL)
                .setDocuments(List.of(Doc.of("_id", 1, "arr", ELEMENTS)));

        try {
            insert.execute();
        } finally {
            insert.releaseConnection();
        }

        Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(),
                Doc.of("update", COLL, "updates", List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$pull", Doc.of("arr", condition))))));

        if (answer.get("writeErrors") instanceof List<?> errors && !errors.isEmpty()) {
            return ((Map<?, ?>) errors.get(0)).get("code");
        }

        if (answer.get("ok") instanceof Number n && n.doubleValue() == 0) {
            return answer.get("code");
        }

        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setFilter(Doc.of("_id", 1));

        try {
            return find.execute().get(0).get("arr");
        } finally {
            find.releaseConnection();
        }
    }

    private static List<Object> without(Object... removed) {
        List<Object> left = new java.util.ArrayList<>(ELEMENTS);
        left.removeAll(java.util.Arrays.asList(removed));
        return left;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void operatorsInFront(Morphium m) throws Exception {
        Map<String, Object> scoreB = Doc.of("score", 8, "item", "B");
        Map<Object, Object> rows = new LinkedHashMap<>();
        // $elemMatch: the element itself has to be an array
        rows.put(Doc.of("$elemMatch", scoreB), without(List.of(B)));
        rows.put(Doc.of("$elemMatch", Doc.of("$eq", "ab")), without(List.of("ab")));
        rows.put(scoreB, without(B));
        rows.put(Doc.of("$or", List.of(Doc.of("item", "A"), Doc.of("p", "ab"))), without(A, Doc.of("p", "ab")));
        rows.put(Doc.of("$and", List.of(Doc.of("item", "A"))), without(A));
        rows.put(Pattern.compile("a"), without("ab", List.of("ab")));
        rows.put(Doc.of("$gt", 5), without(6));
        rows.put(Doc.of("$not", Doc.of("$gt", 1)), 2);
        rows.put(Doc.of("$elemMatch", 5), 2);
        rows.put(Doc.of("$gt", 1, "$foo", 1), 2);
        rows.put(Doc.of("item", "A", "$gt", 1), 2);

        for (var row : rows.entrySet()) {
            assertEquals(row.getValue(), pulled(m, row.getKey()), String.valueOf(row.getKey()));
        }
    }
}
