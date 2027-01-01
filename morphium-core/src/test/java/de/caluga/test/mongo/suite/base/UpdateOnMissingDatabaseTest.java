package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** MOR-271: a write without upsert that matches nothing creates no database, as on MongoDB. */
@Tag("core")
public class UpdateOnMissingDatabaseTest extends MultiDriverTestBase {

    private interface OnConnection {
        void run(MongoConnection con) throws Exception;
    }

    private static void on(Morphium m, OnConnection command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void noDatabaseIsCreated(Morphium m) throws Exception {
        try (m) {
            String db = "data70_missing_" + System.nanoTime();
            on(m, con -> new UpdateMongoCommand(con).setDb(db).setColl("c")
                    .setUpdates(List.of(Doc.of("q", Doc.of("a", 1), "u", Doc.of("$set", Doc.of("b", 1)), "upsert", false))).execute());
            on(m, con -> new FindAndModifyMongoCommand(con).setDb(db).setColl("c").setQuery(Doc.of("a", 1)).setUpdate(Doc.of("$set", Doc.of("b", 1))).execute());
            on(m, con -> new DeleteMongoCommand(con).setDb(db).setColl("c").setDeletes(List.of(Doc.of("q", Doc.of("a", 1), "limit", 0))).execute());
            assertThat(m.listDatabases()).doesNotContain(db);
        }
    }
}
