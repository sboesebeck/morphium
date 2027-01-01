package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropIndexesCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/** GitHub #699: dropIndexes answers as MongoDB does, and the index on _id is called {@code _id_}. */
@Tag("core")
public class DropIndexesParityTest extends MultiDriverTestBase {
    private static final String COLL = "drop_idx_parity";
    private static final List<String> ALL = List.of("_id_", "a_1_b_-1", "mine", "tx");

    private interface OnConnection<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T on(Morphium m, OnConnection<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static void insert(Morphium m, String db) throws Exception {
        on(m, con -> new InsertMongoCommand(con).setDb(db).setColl(COLL).setDocuments(List.of(Doc.of("a", 1, "b", 2, "t", "x"))).execute());
    }

    private static void setup(Morphium m, String db) throws Exception {
        m.dropCollection(Object.class, COLL, null);
        insert(m, db);
        create(m, db, Doc.of("a", 1), "mine");
        create(m, db, Doc.of("a", 1, "b", -1), "a_1_b_-1");
        create(m, db, Doc.of("t", "text"), "tx");
    }

    private static void create(Morphium m, String db, Map<String, Object> key, String name) throws Exception {
        on(m, con -> new CreateIndexesCommand(con).setDb(db).setColl(COLL).addIndex(key, Doc.of("name", name)).execute());
    }

    private static List<String> names(Morphium m, String db) throws Exception {
        return on(m, con -> new ListIndexesCommand(con).setDb(db).setColl(COLL).execute()).stream().map(IndexDescription::getName).sorted().toList();
    }

    private static Object drop(Morphium m, String db, String coll, Object index) throws Exception {
        return on(m, con -> new DropIndexesCommand(con).setDb(db).setColl(coll).setIndex(index).execute()).get("nIndexesWas");
    }

    private static int errorOf(Morphium m, String db, String coll, Object index) throws Exception {
        try {
            drop(m, db, coll, index);
        } catch (MorphiumDriverException e) {
            return ((Number) e.getMongoCode()).intValue();
        }

        return fail("dropIndexes of " + index + " was not refused");
    }

    private record Row(Object index, List<String> left) {
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void dropsWhatMongoDbDrops(Morphium m) throws Exception {
        try (m) {
            String db = m.getConfig().connectionSettings().getDatabase();
            List<Row> rows = List.of(new Row("mine", List.of("_id_", "a_1_b_-1", "tx")), new Row(Doc.of("a", 1), List.of("_id_", "a_1_b_-1", "tx")),
                                     new Row(Doc.of("a", 1.0, "b", -1L), List.of("_id_", "mine", "tx")), new Row(Doc.of("zz", 1), ALL), new Row("nope", ALL),
                                     new Row("*", List.of("_id_")), new Row(List.of("mine", "tx"), List.of("_id_", "a_1_b_-1")),
                                     new Row(List.of("mine", "nope"), List.of("_id_", "a_1_b_-1", "tx")), new Row(List.of("mine", "mine"), List.of("_id_", "a_1_b_-1", "tx")),
                                     new Row(List.of("*"), List.of("_id_")), new Row(List.of(), ALL), new Row(Doc.of("b", -1, "a", 1), ALL), new Row(Doc.of("t", "text"), ALL),
                                     new Row(Doc.of(), ALL), new Row(Doc.of("_id", -1), ALL));
            try {
                for (Row row : rows) {
                    setup(m, db);
                    assertThat(((Number) drop(m, db, COLL, row.index())).intValue()).as("nIndexesWas " + row.index()).isEqualTo(4);
                    assertThat(names(m, db)).as("left after " + row.index()).isEqualTo(row.left());
                }
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void refusesWhatMongoDbRefuses(Morphium m) throws Exception {
        try (m) {
            String db = m.getConfig().connectionSettings().getDatabase();
            try {
                setup(m, db);

                for (Object index : List.of("_id_", Doc.of("_id", 1), Doc.of("_id", 1.0), List.of("mine", "_id_"))) {
                    assertThat(errorOf(m, db, COLL, index)).as(String.valueOf(index)).isEqualTo(72);
                }

                for (Object index : List.of(5, true, List.of("mine", 1))) {
                    assertThat(errorOf(m, db, COLL, index)).as(String.valueOf(index)).isEqualTo(14);
                }

                assertThat(errorOf(m, db, COLL, null)).isIn(14, 40414);
                assertThat(errorOf(m, db, "no_such_collection", "x")).isEqualTo(26);
                assertThat(errorOf(m, "no_such_db_" + System.nanoTime(), COLL, "x")).isEqualTo(26);
                assertThat(names(m, db)).isEqualTo(ALL);
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }

    /** {@code _id_1} is what an older version of the InMemoryDriver called this index: it is the same one. */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void thereIsOneIndexOnId(Morphium m) throws Exception {
        try (m) {
            String db = m.getConfig().connectionSettings().getDatabase();
            try {
                m.dropCollection(Object.class, COLL, null);
                insert(m, db);
                assertThat(names(m, db)).containsExactly("_id_");

                for (String name : List.of("_id_1", "_id_", "other")) {
                    create(m, db, Doc.of("_id", 1), name);
                }

                create(m, db, Doc.of("_id", 1.0), "double");
                assertThat(names(m, db)).containsExactly("_id_");
                create(m, db, Doc.of("a", 1), "a_1");
                create(m, db, Doc.of("a", 1.0), "a_1");
                assertThat(names(m, db)).containsExactly("_id_", "a_1");

                // MongoDB knows no index of that name and drops nothing, the InMemoryDriver takes it for the index on _id
                if (m.getDriver().getName().equals("InMemDriver")) {
                    assertThat(errorOf(m, db, COLL, "_id_1")).isEqualTo(72);
                } else {
                    drop(m, db, COLL, "_id_1");
                }

                assertThat(names(m, db)).containsExactly("_id_", "a_1");
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }
}
