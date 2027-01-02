package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #355: a pipeline that starts with {@code $group} (after the leading {@code $match}) reads the stored documents and gives back new ones: it does not need a deep copy of
 * the whole collection first, only of what it returns. The answers stay the same, also the form of the ids and what the pipeline must not do to the stored documents.
 */
@Tag("core")
@Tag("inmemory")
public class InMemGroupWithoutCopyTest {
    private static final String DB = "groupdb";
    private static final String COLL = "items";
    private static final int DOCS = 500;

    private InMemoryDriver d;

    @BeforeEach
    public void fill() throws Exception {
        d = new InMemoryDriver();
        d.connect();
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < DOCS; i++) {
            docs.add(Doc.of("_id", new ObjectId(), "a", i % 5, "v", i, "sub", Doc.of("k", "x" + i % 5, "list", new ArrayList<>(List.of(i, i + 1))), "pad", "x".repeat(50)));
        }

        d.insert(DB, COLL, docs, null);
    }

    @AfterEach
    public void close() {
        d.close();
    }

    private List<Map<String, Object>> aggregate(Object... stages) throws Exception {
        List<Map<String, Object>> pipeline = new ArrayList<>();

        for (Object stage : stages) {
            @SuppressWarnings("unchecked")
            Map<String, Object> st = (Map<String, Object>) stage;
            pipeline.add(st);
        }

        return new AggregateMongoCommand(d).setDb(DB).setColl(COLL).setPipeline(pipeline).execute();
    }

    /** the same stages behind a stage that is no $group: every document is copied first, as before */
    private List<Map<String, Object>> viaCopies(Map<String, Object> group, Object... rest) throws Exception {
        Object[] stages = new Object[rest.length + 2];
        stages[0] = Doc.of("$set", Doc.of("unused", 1));
        stages[1] = group;
        System.arraycopy(rest, 0, stages, 2, rest.length);
        return aggregate(stages);
    }

    private static Map<String, Object> sortById() {
        return Doc.of("$sort", Doc.of("_id", 1));
    }

    @Test
    public void groupCopiesTheGroupsNotTheCollection() throws Exception {
        long before = InMemoryDriver.documentCopies();
        List<Map<String, Object>> result = aggregate(Doc.of("$group", Doc.of("_id", "$a", "s", Doc.of("$sum", "$v"), "avg", Doc.of("$avg", "$v"))), sortById());
        long copies = InMemoryDriver.documentCopies() - before;
        assertEquals(5, result.size());
        assertTrue(copies <= 5, "at most the 5 groups are copied, not the " + DOCS + " documents: " + copies);
    }

    @Test
    public void aLeadingMatchStillSelectsWhatGroupSees() throws Exception {
        long before = InMemoryDriver.documentCopies();
        List<Map<String, Object>> result = aggregate(Doc.of("$match", Doc.of("a", Doc.of("$lt", 2))), Doc.of("$group", Doc.of("_id", "$a", "n", Doc.of("$sum", 1))), sortById());
        assertEquals(List.of(Doc.of("_id", 0, "n", 100), Doc.of("_id", 1, "n", 100)), result);
        assertTrue(InMemoryDriver.documentCopies() - before <= 2);
    }

    @Test
    public void theAnswerIsTheOneOfTheCopyingPath() throws Exception {
        Map<String, Object>[] groups = new Map[] {
            Doc.of("$group", Doc.of("_id", "$a", "s", Doc.of("$sum", "$v"), "mx", Doc.of("$max", "$v"), "mn", Doc.of("$min", "$v"), "first", Doc.of("$first", "$v"))),
            Doc.of("$group", Doc.of("_id", "$sub.k", "vs", Doc.of("$addToSet", "$a"), "n", Doc.of("$sum", 1))),
            Doc.of("$group", Doc.of("_id", Doc.of("a", "$a", "k", "$sub.k"), "n", Doc.of("$sum", 1))),
            Doc.of("$group", Doc.of("_id", null, "all", Doc.of("$sum", "$v"), "docs", Doc.of("$push", "$sub"))),
            Doc.of("$group", Doc.of("_id", "$_id", "a", Doc.of("$first", "$a"))),
            Doc.of("$group", Doc.of("_id", "$a", "merged", Doc.of("$mergeObjects", "$sub"), "last", Doc.of("$last", "$sub"))),
        };

        for (Map<String, Object> group : groups) {
            List<Map<String, Object>> direct = aggregate(group, sortById());
            List<Map<String, Object>> copies = viaCopies(group, sortById());
            assertEquals(copies.size(), direct.size(), "" + group);

            if (direct.size() <= 10) {
                assertEquals(copies.toString(), direct.toString(), "" + group);
            } else {
                // grouped by _id: every document once, the id in the form the copies have (MorphiumId for an ObjectId)
                assertEquals(DOCS, direct.size());
                assertEquals(copies.get(0).get("_id").getClass(), direct.get(0).get("_id").getClass());
            }
        }
    }

    @Test
    public void whatGroupReturnsIsNotTheStoredDocument() throws Exception {
        List<Map<String, Object>> first = aggregate(Doc.of("$group", Doc.of("_id", "$a", "subs", Doc.of("$push", "$sub"), "root", Doc.of("$first", "$$ROOT"))), sortById());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> subs = (List<Map<String, Object>>) first.get(0).get("subs");
        subs.get(0).put("changed", true);
        @SuppressWarnings("unchecked")
        Map<String, Object> root = (Map<String, Object>) first.get(0).get("root");
        root.put("changed", true);
        ((List<Object>) ((Map<String, Object>) root.get("sub")).get("list")).add(99);

        List<Map<String, Object>> again = aggregate(Doc.of("$group", Doc.of("_id", "$a", "subs", Doc.of("$push", "$sub"), "root", Doc.of("$first", "$$ROOT"))), sortById());
        assertEquals(false, ((Map<?, ?>) ((List<?>) again.get(0).get("subs")).get(0)).containsKey("changed"));
        assertEquals(false, ((Map<?, ?>) again.get(0).get("root")).containsKey("changed"));
        assertEquals(2, ((List<?>) ((Map<?, ?>) ((Map<?, ?>) again.get(0).get("root")).get("sub")).get("list")).size());
    }

    @Test
    public void theStoredDocumentsAreTheSameAfterwards() throws Exception {
        List<Map<String, Object>> before = aggregate(Doc.of("$sort", Doc.of("v", 1)), Doc.of("$limit", 3));
        aggregate(Doc.of("$group", Doc.of("_id", "$a", "root", Doc.of("$push", "$$ROOT"), "merged", Doc.of("$mergeObjects", "$sub"), "last", Doc.of("$last", "$sub"))));
        assertEquals(before.toString(), aggregate(Doc.of("$sort", Doc.of("v", 1)), Doc.of("$limit", 3)).toString());
    }

    /** every operator that sorts, reverses, filters, merges or binds variables works on its own copy: the $group reads the stored documents themselves */
    @Test
    public void noOperatorInAGroupChangesTheStoredDocuments() throws Exception {
        d.insert(DB, "ops", new ArrayList<>(List.of(
            Doc.of("_id", 1, "a", 1, "l", new ArrayList<>(List.of(3, 1, 2)), "m", new ArrayList<>(List.of(9, 1)), "o", Doc.of("z", 1, "y", new ArrayList<>(List.of(2, 1)))),
            Doc.of("_id", 2, "a", 1, "l", new ArrayList<>(List.of(6, 5, 4)), "m", new ArrayList<>(List.of(6, 7)), "o", Doc.of("z", 2, "x", Doc.of("k", 1))))), null);
        String before = storedOps();
        List<Map<String, Object>> operands = List.of(
            Doc.of("$reverseArray", "$l"),
            Doc.of("$sortArray", Doc.of("input", "$l", "sortBy", 1)),
            Doc.of("$maxN", Doc.of("n", 2, "input", "$l")),
            Doc.of("$concatArrays", List.of("$l", "$m")),
            Doc.of("$setUnion", List.of("$l", "$m")),
            Doc.of("$setDifference", List.of("$l", "$m")),
            Doc.of("$setIntersection", List.of("$l", "$m")),
            Doc.of("$slice", List.of("$l", 2)),
            Doc.of("$filter", Doc.of("input", "$l", "as", "e", "cond", Doc.of("$gt", List.of("$$e", 2)))),
            Doc.of("$map", Doc.of("input", "$l", "as", "a", "in", Doc.of("$add", List.of("$$a", 1)))),
            Doc.of("$reduce", Doc.of("input", "$l", "initialValue", 0, "in", Doc.of("$add", List.of("$$value", "$$this")))),
            Doc.of("$let", Doc.of("vars", Doc.of("a", "$l"), "in", "$$a")),
            Doc.of("$mergeObjects", List.of("$o", Doc.of("z", 99, "n", 1))),
            Doc.of("$objectToArray", "$o"));

        for (Map<String, Object> operand : operands) {
            for (String accumulator : List.of("$push", "$addToSet", "$first", "$last", "$max")) {
                assertEquals(1, groupOps("$a", Doc.of(accumulator, operand)).size(), accumulator + " " + operand);
                assertEquals(before, storedOps(), accumulator + " " + operand);
            }
        }

        List<Map<String, Object>> accumulators = List.of(
            Doc.of("$mergeObjects", "$o"),
            Doc.of("$concatArrays", "$l"),
            Doc.of("$setUnion", "$l"),
            Doc.of("$push", "$$ROOT"),
            Doc.of("$firstN", Doc.of("n", 2, "input", "$l")),
            Doc.of("$maxN", Doc.of("n", 2, "input", "$l")),
            Doc.of("$topN", Doc.of("n", 2, "sortBy", Doc.of("_id", -1), "output", "$o")),
            Doc.of("$median", Doc.of("input", "$o.z", "method", "approximate")),
            Doc.of("$stdDevPop", "$o.z"));

        for (Map<String, Object> accumulator : accumulators) {
            assertEquals(1, groupOps("$a", accumulator).size(), "" + accumulator);
            assertEquals(before, storedOps(), "" + accumulator);
        }
    }

    private String storedOps() throws Exception {
        return d.find(DB, "ops", Doc.of(), Doc.of("_id", 1), null, 0, 0).toString();
    }

    private List<Map<String, Object>> groupOps(Object id, Map<String, Object> accumulator) throws Exception {
        return new AggregateMongoCommand(d).setDb(DB).setColl("ops").setPipeline(new ArrayList<>(List.of(Doc.of("$group", Doc.of("_id", id, "r", accumulator))))).execute();
    }

    @Test
    public void laterStagesSeeTheGroups() throws Exception {
        List<Map<String, Object>> result = aggregate(Doc.of("$group", Doc.of("_id", "$a", "n", Doc.of("$sum", 1))), Doc.of("$set", Doc.of("double", Doc.of("$multiply", List.of("$n", 2)))), sortById(),
                                                      Doc.of("$limit", 2));
        assertEquals(List.of(Doc.of("_id", 0, "n", 100, "double", 200), Doc.of("_id", 1, "n", 100, "double", 200)), result);
    }

    @Test
    public void anErrorOfTheGroupIsTheErrorOfTheCopyingPath() throws Exception {
        Map<String, Object> bad = Doc.of("$group", Doc.of("_id", "$a", "x", Doc.of("$bogusAccumulator", "$v")));
        Exception direct = org.junit.jupiter.api.Assertions.assertThrows(Exception.class, () -> aggregate(bad));
        Exception copies = org.junit.jupiter.api.Assertions.assertThrows(Exception.class, () -> viaCopies(bad));
        assertEquals(copies.getClass(), direct.getClass());
        assertEquals(copies.getMessage(), direct.getMessage());
    }

    @Test
    public void aGroupOfAnEmptyCollectionIsEmpty() throws Exception {
        assertEquals(List.of(), aggregate(Doc.of("$match", Doc.of("a", 99)), Doc.of("$group", Doc.of("_id", "$a", "n", Doc.of("$sum", 1)))));
    }
}
