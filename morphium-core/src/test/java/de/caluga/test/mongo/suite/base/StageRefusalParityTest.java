package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

/** #698: what $project, $merge, $bucketAuto and $setWindowFields refuse. Every expectation is MongoDB 9.0's. */
@Tag("core")
public class StageRefusalParityTest extends ExprParityTestBase {

    private static final String COLL = "stage_refusal_parity";
    private static final String TARGET = "stage_refusal_target";

    private static void refused(Morphium m, int code, Map<String, Object> stage) {
        refusedPipeline(m, COLL, code, List.of(stage));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void projectModes(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "a", 1, "b", 2));
            refused(m, 31254, op("$project", doc("a", 1, "b", 0)));
            refused(m, 31254, op("$project", doc("c", "$b", "a", 0)));
            refused(m, 31254, op("$project", doc("m", doc("x", 1, "y", 0))));
            refused(m, 31254, op("$project", doc("m.x", 1, "m.y", 0)));
            refused(m, 31254, op("$project", doc("a", 1, "_id.x", 0)));
            refused(m, 31254, op("$project", doc("_id", "$b", "a", 0)));
            refused(m, 31253, op("$project", doc("a", 0, "b", 1)));
            refused(m, 31253, op("$project", doc("_id.x", 0, "a", 1)));
            refused(m, 31253, op("$project", doc("_id", 0, "a", 0, "b", 1)));
            refused(m, 31310, op("$project", doc("a", 0, "c", "$b")));
            refused(m, 31310, op("$project", doc("a", 0, "c", null)));
            refused(m, 31310, op("$project", doc("a", 0, "_id", "$b")));
            refused(m, 31252, op("$project", doc("a", 0, "c", doc("$literal", 1))));
            refused(m, 31252, op("$project", doc("a", 0, "m", doc("k", doc("$add", list(1, 1))))));
            refused(m, 51272, op("$project", doc()));
            // _id may go its own way
            same(list(doc("a", 1)), run(m, doc("a", 1, "_id", 0)), "inclusion without _id");
            same(list(doc("_id", 1, "b", 2)), run(m, doc("_id", 1, "a", 0)), "exclusion with _id");
            same(list(doc("_id", 2)), run(m, doc("_id", "$b")), "only a computed _id");
        }
    }

    private static List<Map<String, Object>> run(Morphium m, Map<String, Object> project) throws Exception {
        return aggregate(m, COLL, List.of(op("$project", project)));
    }

    private static void target(Morphium m, Map<String, Object> key, Map<String, Object> options) throws Exception {
        with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(TARGET).execute());

        if (key != null) {
            with(m, con -> new CreateIndexesCommand(con).setDb(m.getDatabase()).setColl(TARGET)
                 .addIndex(IndexDescription.fromMaps(key, options)).execute());
        }
    }

    private static Map<String, Object> merge(Object on) {
        return op("$merge", doc("into", TARGET, "on", on));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void mergeNeedsAUniqueIndex(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 0);
            fill(m, COLL, doc("_id", 1, "k", 1, "j", 1));
            Map<String, Object> unique = doc("unique", true);
            target(m, null, null);
            refused(m, 51183, merge("k"));
            aggregate(m, COLL, List.of(merge("_id")));
            target(m, doc("k", 1), doc());
            refused(m, 51183, merge("k"));
            refused(m, 51183, merge(list("_id", "k")));
            target(m, doc("k", "hashed"), doc());
            refused(m, 51183, merge("k"));
            target(m, doc("k", 1, "j", 1), unique);
            refused(m, 51183, merge("k"));
            aggregate(m, COLL, List.of(merge(list("j", "k"))));
            target(m, doc("k", 1), unique);
            refused(m, 51183, merge(list("k", "j")));
            target(m, doc("k", -1), unique);
            aggregate(m, COLL, List.of(merge("k")));
            target(m, doc("k", 1), doc("unique", true, "partialFilterExpression", doc("k", doc("$gt", 0))));
            refused(m, 51183, merge("k"));
            target(m, doc("k", 1), doc("unique", true, "collation", doc("locale", "de")));
            refused(m, 51183, merge("k"));
            // without a document in the pipeline too
            target(m, null, null);
            refusedPipeline(m, COLL, 51183, List.of(op("$match", doc("_id", 99)), merge("k")));
        }
    }

    private static Map<String, Object> bucketAuto(Object n) {
        return op("$bucketAuto", doc("groupBy", "$v", "buckets", 1, "output", doc("r", op("$firstN", doc("n", n, "input", "$v")))));
    }

    private static Map<String, Object> window(String operator, Object n) {
        Map<String, Object> argument = operator.startsWith("$top") || operator.startsWith("$bottom")
                ? doc("n", n, "sortBy", doc("v", 1), "output", "$v") : doc("n", n, "input", "$v");
        return op("$setWindowFields", doc("sortBy", doc("v", 1), "output", doc("r", op(operator, argument))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nOfTheNAccumulators(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "v", 1), doc("_id", 2, "v", 2));
            refused(m, 4544714, bucketAuto("$_id"));
            refused(m, 4544714, bucketAuto("$v"));
            refused(m, 4544714, bucketAuto(op("$add", list("$_id", 1))));
            refused(m, 5787902, bucketAuto("a"));
            refused(m, 5787903, bucketAuto(1.5));
            refused(m, 5787908, bucketAuto(0));
            same(list(1, 2), aggregate(m, COLL, List.of(bucketAuto(op("$add", list(1, 1))))).get(0).get("r"), "computed n");

            for (String operator : List.of("$firstN", "$lastN", "$minN", "$maxN", "$topN", "$bottomN")) {
                refused(m, 5787902, window(operator, "a"));
                refused(m, 5787902, window(operator, "$v"));
                refused(m, 5787902, window(operator, null));
                refused(m, 5787903, window(operator, 1.5));
                refused(m, 5787908, window(operator, 0));
                refused(m, 5787908, window(operator, -1));
                aggregate(m, COLL, List.of(window(operator, 2.0)));
            }

            check(m, COLL, list(1, 2), op("$firstN", doc("n", 2, "input", list(1, 2))));
            refused(m, COLL, 5787903, op("$firstN", doc("n", 1.5, "input", list(1, 2))));
            refused(m, COLL, 5787908, op("$lastN", doc("n", 0, "input", list(1, 2))));
            refused(m, COLL, 5787902, op("$maxN", doc("n", "a", "input", list(1, 2))));
        }
    }
}
