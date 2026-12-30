package de.caluga.test.mongo.suite.base;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.test.mongo.suite.data.UncachedObject;

/**
 * GitHub #616: a unique index that existing documents violate is refused with 11000, registers nothing, and the collection keeps working.
 */
@Tag("core")
public class UniqueIndexOnDuplicatesTest extends MultiDriverTestBase {

    private static final String COLL = "gh616";

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void duplicatesAreRefusedAndTheCollectionKeepsWorking(Morphium m) throws Exception {
        String coll = fresh(m, "simple");
        insert(m, coll, Doc.of("_id", 1, "v", "a"), Doc.of("_id", 2, "v", "a"));
        create(m, coll, index(Doc.of("other", 1), "other_1"));
        List<String> before = indexNames(m, coll);

        refused(m, coll, index(Doc.of("v", 1), "v_1", "unique", true));

        assertThat(indexNames(m, coll)).isEqualTo(before);
        assertThat(find(m, coll, Doc.of())).hasSize(2);
        assertThat(find(m, coll, Doc.of("v", "a"))).hasSize(2);
        assertThat(find(m, coll, Doc.of("_id", 1))).hasSize(1);
        insert(m, coll, Doc.of("_id", 3, "v", "c"));
        update(m, coll, Doc.of("_id", 3), Doc.of("$set", Doc.of("v", "d")));
        delete(m, coll, Doc.of("_id", 2));

        create(m, coll, index(Doc.of("v", 1), "v_1", "unique", true));
        assertThat(indexNames(m, coll)).contains("v_1");
        assertThrows(Exception.class, () -> insert(m, coll, Doc.of("_id", 4, "v", "a")));
        assertThat(find(m, coll, Doc.of("v", "a"))).hasSize(1);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void compoundArrayAndMissingFieldDuplicatesAreRefused(Morphium m) throws Exception {
        String compound = fresh(m, "compound");
        insert(m, compound, Doc.of("_id", 1, "a", 1, "b", 2), Doc.of("_id", 2, "a", 1, "b", 2));
        refused(m, compound, index(Doc.of("a", 1, "b", 1), "a_b", "unique", true));

        String array = fresh(m, "array");
        insert(m, array, Doc.of("_id", 1, "t", List.of("x", "y")), Doc.of("_id", 2, "t", List.of("y", "z")));
        refused(m, array, index(Doc.of("t", 1), "t_1", "unique", true));

        String missing = fresh(m, "missing");
        insert(m, missing, Doc.of("_id", 1), Doc.of("_id", 2));
        refused(m, missing, index(Doc.of("v", 1), "v_1", "unique", true));
        assertThat(indexNames(m, missing)).containsExactly("_id_");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void sparseAndPartialIndexesLookOnlyAtTheDocumentsTheyCover(Morphium m) throws Exception {
        String sparse = fresh(m, "sparse");
        insert(m, sparse, Doc.of("_id", 1), Doc.of("_id", 2));
        create(m, sparse, index(Doc.of("v", 1), "v_1", "unique", true, "sparse", true));

        String excluded = fresh(m, "excluded");
        insert(m, excluded, Doc.of("_id", 1, "v", 1, "on", false), Doc.of("_id", 2, "v", 1, "on", false));
        create(m, excluded, index(Doc.of("v", 1), "v_1", "unique", true, "partialFilterExpression", Doc.of("on", true)));

        String covered = fresh(m, "covered");
        insert(m, covered, Doc.of("_id", 1, "v", 1, "on", true), Doc.of("_id", 2, "v", 1, "on", true));
        refused(m, covered, index(Doc.of("v", 1), "v_1", "unique", true, "partialFilterExpression", Doc.of("on", true)));
        assertThat(indexNames(m, covered)).containsExactly("_id_");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void oneRefusedIndexCostsTheWholeCommand(Morphium m) throws Exception {
        String coll = fresh(m, "two");
        insert(m, coll, Doc.of("_id", 1, "v", "a", "w", 1), Doc.of("_id", 2, "v", "a", "w", 2));

        refused(m, coll, index(Doc.of("w", 1), "w_1"), index(Doc.of("v", 1), "v_1", "unique", true));

        assertThat(indexNames(m, coll)).containsExactly("_id_");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aUniqueIndexOnAMissingCollectionIsAccepted(Morphium m) throws Exception {
        String coll = fresh(m, "absent");
        create(m, coll, index(Doc.of("v", 1), "v_1", "unique", true));
        assertThat(indexNames(m, coll)).contains("v_1");
    }

    private static String fresh(Morphium m, String suffix) throws Exception {
        String coll = COLL + "_" + suffix;
        m.dropCollection(UncachedObject.class, coll, null);
        return coll;
    }

    private static Map<String, Object> index(Map<String, Object> key, String name, Object... options) {
        Map<String, Object> spec = new LinkedHashMap<>(Doc.of("key", key, "name", name));

        for (int i = 0; i < options.length; i += 2) {
            spec.put((String) options[i], options[i + 1]);
        }

        return spec;
    }

    private static void refused(Morphium m, String coll, Map<String, Object>... specs) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> create(m, coll, specs));
        assertThat(((Number) e.getMongoCode()).intValue()).isEqualTo(11000);
    }

    @SafeVarargs
    private static void create(Morphium m, String coll, Map<String, Object>... specs) throws Exception {
        CreateIndexesCommand cmd = new CreateIndexesCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll)
        .setIndexes(new ArrayList<>(List.of(specs)));

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static List<String> indexNames(Morphium m, String coll) throws Exception {
        ListIndexesCommand cmd = new ListIndexesCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            return cmd.execute().stream().map(IndexDescription::getName).map(n -> "_id_1".equals(n) ? "_id_" : n).toList();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static void insert(Morphium m, String coll, Map<String, Object>... docs) throws Exception {
        InsertMongoCommand cmd = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll)
        .setDocuments(new ArrayList<>(List.of(docs)));

        try {
            var result = cmd.execute();

            if (result.get("writeErrors") != null) {
                throw new MorphiumDriverException("write errors: " + result.get("writeErrors"));
            }
        } finally {
            cmd.releaseConnection();
        }
    }

    private static List<Map<String, Object>> find(Morphium m, String coll, Map<String, Object> filter) throws Exception {
        FindCommand cmd = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setFilter(filter);

        try {
            return cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static void update(Morphium m, String coll, Map<String, Object> q, Map<String, Object> u) throws Exception {
        UpdateMongoCommand cmd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);
        cmd.addUpdate(Doc.of("q", q, "u", u));

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static void delete(Morphium m, String coll, Map<String, Object> q) throws Exception {
        DeleteMongoCommand cmd = new DeleteMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);
        cmd.addDelete((Doc) Doc.of("q", q, "limit", 0));

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }
}
