package de.caluga.test.morphium.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.aggregation.AggregatorImpl;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.SingleBatchCursor;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.ConnectionMock;
import de.caluga.test.DriverMock;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** What an aggregation of the Aggregator sends (#689). */
@Tag("core")
public class AggregationCommandTest {

    private static class Server extends DriverMock {
        final List<Map<String, Object>> sent = new ArrayList<>();

        final ConnectionMock con = new ConnectionMock() {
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
                sent.add(cmd.asMap());
                return 1;
            }

            @Override
            public MorphiumCursor getAnswerFor(int queryId, int batchsize) {
                return new SingleBatchCursor(new ArrayList<>());
            }

            @Override
            public Map<String, Object> readSingleAnswer(int id) {
                return Doc.of("ok", 1.0);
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
    }

    private Morphium morphium;
    private MorphiumDriver original;
    private Server server;

    @BeforeEach
    public void setup() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("aggregation_command");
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

    private Aggregator<UncachedObject, Map> aggregator() {
        return new AggregatorImpl<>(morphium, UncachedObject.class, Map.class);
    }

    @Test
    public void explainIsOnlySentWhenItIsSet() {
        aggregator().limit(1).aggregateMap();
        assertFalse(server.sent.get(0).containsKey("explain"));

        Aggregator<UncachedObject, Map> agg = aggregator().limit(1);
        agg.setExplain(true);
        agg.aggregateMap();
        assertEquals(true, server.sent.get(1).get("explain"));
    }

    @Test
    public void theExplainedCommandHasNeitherExplainNorWriteConcern() throws Exception {
        AggregateMongoCommand cmd = aggregator().out("target").getAggregateCmd();
        cmd.setExplain(false).setWriteConern(Doc.of("w", 1));
        cmd.explain(null);
        Map<?, ?> explained = (Map<?, ?>) server.sent.get(0).get("explain");
        assertFalse(explained.containsKey("explain"), explained.keySet().toString());
        assertFalse(explained.containsKey("writeConcern"), explained.keySet().toString());
        // the command of the caller keeps what was set on it
        assertEquals(Doc.of("w", 1), cmd.getWriteConern());
    }
}
