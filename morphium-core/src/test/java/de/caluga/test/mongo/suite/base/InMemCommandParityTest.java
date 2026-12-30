package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-155: commands that the InMemoryDriver answered differently from mongod. Every test runs on the InMemoryDriver and on a real MongoDB and expects what mongod answers:
 * {@code createIndexes} with {@code unique} over duplicates is refused, {@code distinct} keeps a stored null, {@code $literal} takes any value as it is, and a constant in
 * {@code $addFields} / {@code $set} is the value of the field.
 */
@Tag("core")
public class InMemCommandParityTest extends MultiDriverTestBase {

    private static final String COLL = "inmem_command_parity";

    private static void drop(Morphium m) {
        DropMongoCommand d = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL);

        try {
            d.execute();
        } catch (Exception e) {
            // the collection did not exist
        } finally {
            d.releaseConnection();
        }
    }

    /** three documents: f 1 and 1 and 2; g "a", null and missing */
    private static void fill(Morphium m) throws Exception {
        drop(m);
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL)
        .setDocuments(List.of(Doc.of("_id", 1, "f", 1, "g", "a"), Doc.of("_id", 2, "f", 1, "g", null), Doc.of("_id", 3, "f", 2)));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    /** the documents that the stages answer, in the order of _id, without the _id */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> aggregate(Morphium m, Map<String, Object> stage) throws Exception {
        AggregateMongoCommand a = new AggregateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL);

        try {
            a.setPipeline(List.of(Doc.of("$sort", Doc.of("_id", 1)), stage));
            List<Map<String, Object>> ret = new ArrayList<>();

            for (Map<String, Object> d : a.execute()) {
                Map<String, Object> copy = new TreeMap<>(d);
                copy.remove("_id");
                ret.add(copy);
            }

            return ret;
        } finally {
            a.releaseConnection();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aUniqueIndexOverDuplicatesIsRefused(Morphium m) throws Exception {
        try (m) {
            fill(m);
            CreateIndexesCommand idx = new CreateIndexesCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL);

            try {
                idx.addIndex(Doc.of("f", 1), Doc.of("unique", true));
                assertThatThrownBy(idx::execute).isInstanceOf(MorphiumDriverException.class).hasMessageContaining("11000");
            } finally {
                idx.releaseConnection();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void distinctKeepsAStoredNullAndSkipsAMissingField(Morphium m) throws Exception {
        try (m) {
            fill(m);
            DistinctMongoCommand d = new DistinctMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setKey("g");

            try {
                assertThat(d.execute()).containsExactlyInAnyOrder(null, "a");
            } finally {
                d.releaseConnection();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void literalTakesAnyValueAsItIs(Morphium m) throws Exception {
        try (m) {
            fill(m);
            // a text with a dollar is a text, not a field
            assertThat(aggregate(m, Doc.of("$project", Doc.of("x", Doc.of("$literal", "$f"))))).allSatisfy(d -> assertThat(d).containsEntry("x", "$f"));
            // a document is a document
            assertThat(aggregate(m, Doc.of("$project", Doc.of("x", Doc.of("$literal", Doc.of("a", 1))))))
            .allSatisfy(d -> assertThat(d.get("x")).isEqualTo(Doc.of("a", 1)));
            // and so is a document with a dollar in it
            assertThat(aggregate(m, Doc.of("$project", Doc.of("x", Doc.of("$literal", Doc.of("a", "$f"))))))
            .allSatisfy(d -> assertThat(d.get("x")).isEqualTo(Doc.of("a", "$f")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aConstantIsTheValueOfAnAddedField(Morphium m) throws Exception {
        try (m) {
            fill(m);

            for (String stage : new String[]{"$addFields", "$set"}) {
                assertThat(aggregate(m, Doc.of(stage, Doc.of("k", 5)))).extracting(d -> d.get("k")).containsExactly(5, 5, 5);
                assertThat(aggregate(m, Doc.of(stage, Doc.of("k", "abc")))).extracting(d -> d.get("k")).containsExactly("abc", "abc", "abc");
                assertThat(aggregate(m, Doc.of(stage, Doc.of("k", true)))).extracting(d -> d.get("k")).containsExactly(true, true, true);
                assertThat(aggregate(m, Doc.of(stage, Doc.of("k", null)))).allSatisfy(d -> assertThat(d).containsKey("k").containsEntry("k", null));
                // the elements of a list are expressions
                assertThat(aggregate(m, Doc.of(stage, Doc.of("k", Arrays.asList(1, "$f", "x"))))).extracting(d -> d.get("k"))
                .containsExactly(List.of(1, 1, "x"), List.of(1, 1, "x"), List.of(1, 2, "x"));
                // a dotted name writes into a document
                assertThat(aggregate(m, Doc.of(stage, Doc.of("k.j", 5)))).extracting(d -> d.get("k")).containsExactly(Doc.of("j", 5), Doc.of("j", 5), Doc.of("j", 5));
                // an expression sees the document as it was before the stage
                assertThat(aggregate(m, Doc.of(stage, Doc.of("f", 9, "h", "$f")))).extracting(d -> d.get("h")).containsExactly(1, 1, 2);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theElementsOfAListInAProjectAreExpressions(Morphium m) throws Exception {
        try (m) {
            fill(m);
            assertThat(aggregate(m, Doc.of("$project", Doc.of("x", Arrays.asList(1, 2, "$f"))))).extracting(d -> d.get("x"))
            .containsExactly(List.of(1, 2, 1), List.of(1, 2, 1), List.of(1, 2, 2));
        }
    }
}
