package de.caluga.poppydb;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A read that the engine refuses with a code of mongod reaches the client with that code. find, count and distinct are served by the direct dispatch of
 * {@code MongoCommandHandler}; what they raise is caught in {@code channelRead}, which answered {@code {ok: 0, errmsg: "Internal error: ..."}} without a
 * {@code code}, so the client raised a {@code MorphiumDriverException} whose {@code getMongoCode()} was null.
 */
public class ReadErrorCodeWireE2ETest {

    private static final String DB = "read_error_code_wire";
    private static final String COLL = "docs";

    private PoppyDB server;
    private Morphium morphium;

    private interface Action {
        void run(MongoConnection con) throws Exception;
    }

    @BeforeEach
    void start() throws Exception {
        int port;

        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }

        server = new PoppyDB(port, "127.0.0.1", 100, 10);
        server.start();
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase(DB);
        cfg.driverSettings().setDriverName(PooledDriver.driverName);
        cfg.clusterSettings().addHostToSeed("127.0.0.1", port);
        cfg.clusterSettings().setHeartbeatFrequency(100);
        cfg.clusterSettings().setReplicaset(false);
        cfg.collectionCheckSettings().setCappedCheck(CappedCheck.NO_CHECK);
        cfg.collectionCheckSettings().setIndexCheck(IndexCheck.NO_CHECK);
        morphium = new Morphium(cfg);
        with(con -> new InsertMongoCommand(con).setDb(DB).setColl(COLL).setDocuments(List.of(Doc.of("_id", 1, "txt", "abc"))).execute());
    }

    @AfterEach
    void stop() {
        try {
            morphium.close();
        } catch (Exception e) {
            // best effort
        }

        try {
            server.shutdown();
        } catch (Exception e) {
            // best effort
        }
    }

    private void with(Action action) throws Exception {
        MongoConnection con = morphium.getDriver().getPrimaryConnection(null);

        try {
            action.run(con);
        } finally {
            morphium.getDriver().releaseConnection(con);
        }
    }

    private void assertRefused(String what, Action action, int code, String message) {
        Throwable t = assertThrows(Throwable.class, () -> with(action), what + " answered instead of raising");
        MorphiumDriverException mde = null;

        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException m) {
                mde = m;
                break;
            }
        }

        assertNotNull(mde, what + ": no MorphiumDriverException in the cause chain of " + t);
        assertNotNull(mde.getMongoCode(), what + ": no code, " + mde.getMessage());
        assertEquals(code, ((Number) mde.getMongoCode()).intValue(), what + ": " + mde.getMessage());
        assertTrue(mde.getMessage().contains(message), what + ": " + mde.getMessage());
        assertTrue(!mde.getMessage().contains("Internal error"), what + ": a refusal is not an internal error: " + mde.getMessage());
    }

    @Test
    public void aRefusedFilterReachesTheClientWithTheCodeOfMongod() throws Exception {
        Map<String, Object> badFlag = Doc.of("txt", Doc.of("$regex", "a", "$options", "q"));
        assertRefused("find", con -> new FindCommand(con).setDb(DB).setColl(COLL).setFilter(badFlag).execute(), 51108, "invalid flag in regex options: q");
        assertRefused("count", con -> new CountMongoCommand(con).setDb(DB).setColl(COLL).setQuery(badFlag).execute(), 51108, "invalid flag in regex options: q");
        assertRefused("distinct", con -> new DistinctMongoCommand(con).setDb(DB).setColl(COLL).setKey("txt").setQuery(badFlag).execute(), 51108, "invalid flag in regex options: q");
        // the connection serves the next read
        with(con -> assertEquals(1, new FindCommand(con).setDb(DB).setColl(COLL).setFilter(Doc.of("txt", "abc")).execute().size()));
    }
}
