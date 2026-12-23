package de.caluga.test.mongo.suite.contract;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.morphium.driver.commands.RenameCollectionCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.mongo.suite.base.MultiDriverTestBase;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** #569: renameCollection moves the collection it names, to the namespace it names, or refuses. Same answers on every driver. */
@Tag("core")
public class RenameCollectionContractTest extends MultiDriverTestBase {

    @FunctionalInterface
    private interface OnConnection<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T with(Morphium m, OnConnection<T> op) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            return op.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static void insert(Morphium m, String db, String coll, String id) throws Exception {
        with(m, con -> new InsertMongoCommand(con).setDb(db).setColl(coll).setDocuments(List.of(Doc.of("_id", id))).execute());
    }

    private static List<Object> ids(Morphium m, String db, String coll) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(db).setColl(coll).setFilter(Doc.of()).execute())
                .stream().map(d -> d.get("_id")).toList();
    }

    /** The code of the refusal, 0 if the server renamed. Raw command, as another client sends it. */
    private static int rename(Morphium m, String from, String to, boolean dropTarget) throws Exception {
        return with(m, con -> {
            GenericCommand cmd = new GenericCommand(con);
            cmd.setDb("admin");
            cmd.setCommandName("renameCollection");
            cmd.setCmdData(Doc.of("renameCollection", from, "to", to, "dropTarget", dropTarget));
            try {
                Map<String, Object> answer = con.readSingleAnswer(con.sendCommand(cmd));
                return answer.get("code") instanceof Number n ? n.intValue() : 0;
            } catch (MorphiumDriverException e) {
                return ((Number) e.getMongoCode()).intValue();
            }
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aNameWithADotIsRenamedAndNotItsPrefix(Morphium morphium) throws Exception {
        try (Morphium m = morphium) {
            String db = m.getDatabase();
            insert(m, db, "ren_a", "a");
            insert(m, db, "ren_a.b", "a.b");

            assertEquals(0, rename(m, db + ".ren_a.b", db + ".ren_c.d.e", false));

            assertEquals(List.of("a"), ids(m, db, "ren_a"), "the collection named like the prefix is untouched");
            assertEquals(List.of("a.b"), ids(m, db, "ren_c.d.e"));
            assertEquals(List.of(), ids(m, db, "ren_a.b"));
            assertEquals(List.of(), ids(m, db, "ren_c"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anotherDatabaseReceivesDocumentsAndIndexes(Morphium morphium) throws Exception {
        try (Morphium m = morphium) {
            String db = m.getDatabase();
            String other = db + "_rn";
            try {
                insert(m, db, "ren_move", "x");
                with(m, con -> new CreateIndexesCommand(con).setDb(db).setColl("ren_move")
                        .addIndex(new IndexDescription().setKey(Doc.of("v", 1)).setName("v_1")).execute());

                with(m, con -> new RenameCollectionCommand(con).setDb(db).setColl("ren_move")
                        .setToDb(other).setTo("ren.moved").execute());

                assertEquals(List.of("x"), ids(m, other, "ren.moved"));
                assertEquals(List.of(), ids(m, db, "ren_move"));
                assertEquals(List.of(), ids(m, db, "ren.moved"), "it must not end up in the old database");
                List<IndexDescription> indexes = with(m, con -> new ListIndexesCommand(con).setDb(other).setColl("ren.moved").execute());
                assertTrue(indexes.stream().anyMatch(i -> "v_1".equals(i.getName())), "indexes move too: " + indexes);
            } finally {
                with(m, con -> new DropDatabaseMongoCommand(con).setDb(other).execute());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anExistingTargetIsReplacedOnlyOnRequest(Morphium morphium) throws Exception {
        try (Morphium m = morphium) {
            String db = m.getDatabase();
            insert(m, db, "ren_src", "new");
            insert(m, db, "ren_dst", "old");

            assertEquals(48, rename(m, db + ".ren_src", db + ".ren_dst", false), "NamespaceExists");
            assertEquals(List.of("old"), ids(m, db, "ren_dst"));
            assertEquals(List.of("new"), ids(m, db, "ren_src"));

            assertEquals(0, rename(m, db + ".ren_src", db + ".ren_dst", true));
            assertEquals(List.of("new"), ids(m, db, "ren_dst"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whatCannotBeRenamedIsRefused(Morphium morphium) throws Exception {
        try (Morphium m = morphium) {
            String db = m.getDatabase();
            insert(m, db, "ren_self", "s");

            assertEquals(26, rename(m, db + ".ren_missing", db + ".ren_x", false), "NamespaceNotFound");
            assertEquals(20, rename(m, db + ".ren_self", db + ".ren_self", false), "IllegalOperation");
            assertEquals(73, rename(m, db + ".ren_self", "nodot", false), "InvalidNamespace");
            assertEquals(List.of("s"), ids(m, db, "ren_self"));
        }
    }
}
