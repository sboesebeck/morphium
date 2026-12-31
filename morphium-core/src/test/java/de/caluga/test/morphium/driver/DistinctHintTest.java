package de.caluga.test.morphium.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;
import de.caluga.test.ConnectionMock;
import de.caluga.test.DriverMock;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** #631: the hint of a query reaches distinct; a server before 7.1 gets the command once more without it. */
@Tag("core")
public class DistinctHintTest {

    private static class Server extends DriverMock {
        final List<Map<String, Object>> sent = new ArrayList<>();
        MorphiumDriverException refusal;

        final ConnectionMock con = new ConnectionMock() {
            private Map<String, Object> last;

            @Override
            public MorphiumDriver getDriver() {
                return Server.this;
            }

            @Override
            public boolean isConnected() {
                return true;
            }

            @Override
            public int sendCommand(MongoCommand cmd) {
                last = cmd.asMap();
                sent.add(last);
                return 1;
            }

            @Override
            public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
                Map<?, ?> command = last.get("explain") instanceof Map<?, ?> inner ? inner : last;

                if (refusal != null && command.containsKey("hint")) {
                    throw refusal;
                }

                return Doc.of("ok", 1.0, "values", List.of("a"));
            }
        };

        @Override
        public MongoConnection getPrimaryConnection(WriteConcern wc) {
            return con;
        }

        @Override
        public MongoConnection getReadConnection(ReadPreference rp) {
            return con;
        }

        @Override
        public void releaseConnection(MongoConnection c) {
        }

        @Override
        public boolean isTransactionInProgress() {
            return false;
        }

        @Override
        public int getRetriesOnNetworkError() {
            return 0;
        }
    }

    private static MorphiumDriverException unknownField(String field) {
        MorphiumDriverException e = new MorphiumDriverException("Error: 40415 - BSON field '" + field + "' is an unknown field.");
        e.setMongoCode(40415);
        return e;
    }

    private Morphium morphium;
    private MorphiumDriver original;
    private Server server;

    @BeforeEach
    public void setup() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("distinct_hint");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        morphium = new Morphium(cfg);
        original = morphium.getDriver();
        server = new Server();
        morphium.setDriver(server);
    }

    @AfterEach
    public void tearDown() {
        morphium.setDriver(original);
        morphium.close();
    }

    private Query<UncachedObject> hinted() {
        return morphium.createQueryFor(UncachedObject.class).setHintString("counter_1");
    }

    private List<Runnable> calls() {
        return List.of(
                       () -> hinted().distinct("strValue"),
                       () -> hinted().explainDistinct("strValue", null),
                       () -> morphium.distinct("str_value", hinted()));
    }

    @Test
    public void theHintOfTheQueryIsSent() {
        for (Runnable call : calls()) {
            server.sent.clear();
            call.run();
            Map<?, ?> cmd = server.sent.get(0).get("explain") instanceof Map<?, ?> inner ? inner : server.sent.get(0);
            assertEquals("counter_1", cmd.get("hint"));
        }
    }

    /** #694: find and count did it, distinct ignored both */
    @Test
    public void theTimeLimitIsSent() {
        for (Integer own : new Integer[] {null, 300}) {
            morphium.getConfig().connectionSettings().setDefaultQueryTimeoutMS(700);
            Query<UncachedObject> q = morphium.createQueryFor(UncachedObject.class);

            if (own != null) {
                q.setMaxTimeMS(own);
            }

            for (Runnable call : List.<Runnable>of(() -> q.distinct("strValue"), () -> q.explainDistinct("strValue", null), () -> morphium.distinct("str_value", q))) {
                server.sent.clear();
                call.run();
                Map<?, ?> cmd = server.sent.get(0).get("explain") instanceof Map<?, ?> inner ? inner : server.sent.get(0);
                assertEquals(own == null ? 700 : own, cmd.get("maxTimeMS"));
            }
        }
    }

    @Test
    public void aServerWithoutDistinctHintGetsTheCommandOnceMoreWithoutIt() {
        server.refusal = unknownField("distinct.hint");

        for (Runnable call : calls()) {
            server.sent.clear();
            call.run();
            assertEquals(2, server.sent.size());
            Map<?, ?> resent = server.sent.get(1).get("explain") instanceof Map<?, ?> inner ? inner : server.sent.get(1);
            assertFalse(resent.containsKey("hint"));
        }
    }

    @Test
    public void otherErrorsReachTheCaller() {
        for (MorphiumDriverException refusal : List.of(unknownField("distinct.querySettings"), new MorphiumDriverException("hint provided does not correspond to an existing index"))) {
            server.refusal = refusal;

            for (Runnable call : calls()) {
                server.sent.clear();
                assertThrows(MorphiumDriverException.class, call::run);
                assertEquals(1, server.sent.size());
            }
        }
    }

    @Test
    public void theTypedCommandNeverFallsBack() {
        server.refusal = unknownField("distinct.hint");
        DistinctMongoCommand cmd = new DistinctMongoCommand(server.con).setDb("distinct_hint").setColl("c").setKey("k").setHint("counter_1");
        assertThrows(MorphiumDriverException.class, cmd::execute);
        assertEquals(1, server.sent.size());
    }
}
