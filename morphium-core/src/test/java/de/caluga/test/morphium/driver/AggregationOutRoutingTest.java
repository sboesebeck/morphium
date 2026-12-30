package de.caluga.test.morphium.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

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
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.SingleBatchCursor;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.ConnectionMock;
import de.caluga.test.DriverMock;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** #655: an aggregation with $out or $merge writes data and goes to the primary. */
@Tag("core")
public class AggregationOutRoutingTest {

    /** records what is sent over it */
    private static class RecordingConnection extends ConnectionMock {
        private final MorphiumDriver drv;
        final List<Map<String, Object>> sent = new ArrayList<>();

        RecordingConnection(MorphiumDriver drv) {
            this.drv = drv;
        }

        @Override
        public MorphiumDriver getDriver() {
            return drv;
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
    }

    private static class RoutingDriver extends DriverMock {
        final RecordingConnection primary = new RecordingConnection(this);
        final RecordingConnection secondary = new RecordingConnection(this);

        @Override
        public MongoConnection getReadConnection(ReadPreference rp) {
            secondary.setEffectiveReadPreference(rp);
            return secondary;
        }

        @Override
        public MongoConnection getPrimaryConnection(WriteConcern wc) {
            primary.setEffectiveReadPreference(ReadPreference.primary());
            return primary;
        }

        @Override
        public void releaseConnection(MongoConnection con) {
        }

        @Override
        public boolean isTransactionInProgress() {
            return false;
        }
    }

    private Morphium morphium;
    private MorphiumDriver original;

    @BeforeEach
    public void setup() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("aggregation_routing");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        cfg.driverSettings().setDefaultReadPreference(ReadPreference.secondaryPreferred());
        morphium = new Morphium(cfg);
        original = morphium.getDriver();
    }

    @AfterEach
    public void tearDown() {
        morphium.setDriver(original);
        morphium.close();
    }

    private Aggregator<UncachedObject, Map> aggregator() {
        return new AggregatorImpl<>(morphium, UncachedObject.class, Map.class);
    }

    private void assertRouting(Consumer<Aggregator<UncachedObject, Map>> stages,
                               Consumer<Aggregator<UncachedObject, Map>> run, boolean toPrimary) {
        RoutingDriver drv = new RoutingDriver();
        morphium.setDriver(drv);
        Aggregator<UncachedObject, Map> agg = aggregator();
        stages.accept(agg);
        run.accept(agg);
        RecordingConnection used = toPrimary ? drv.primary : drv.secondary;
        RecordingConnection unused = toPrimary ? drv.secondary : drv.primary;
        assertEquals(1, used.sent.size(), "sent on the " + (toPrimary ? "primary" : "read") + " connection");
        assertEquals(0, unused.sent.size());
        assertEquals(Doc.of("mode", toPrimary ? "primary"
                            : morphium.getReadPreferenceForClass(UncachedObject.class).getType().getMode()),
                     used.sent.get(0).get("$readPreference"));
    }

    private static List<Consumer<Aggregator<UncachedObject, Map>>> executions() {
        return List.of(
                       a -> a.aggregate(),
                       a -> a.aggregateMap(),
                       a -> a.aggregateIterable().iterator().hasNext(),
                       a -> a.getCount(),
                       a -> {
                           try {
                               a.getAggregateCmd().executeIterable(10);
                           } catch (MorphiumDriverException e) {
                               throw new RuntimeException(e);
                           }
                       },
                       a -> a.aggregate((de.caluga.morphium.async.AsyncOperationCallback<Map>) null));
    }

    @Test
    public void outGoesToThePrimary() {
        for (int i = 0; i < executions().size(); i++) {
            assertRouting(a -> a.out("target"), executions().get(i), true);
        }
    }

    @Test
    public void mergeGoesToThePrimaryAtAnyPosition() {
        for (int i = 0; i < executions().size(); i++) {
            assertRouting(a -> {
                a.addOperator(Doc.of("$merge", Doc.of("into", "target")));
                a.limit(1);
            }, executions().get(i), true);
        }
    }

    @Test
    public void plainAggregationKeepsTheConfiguredReadPreference() {
        for (int i = 0; i < executions().size(); i++) {
            assertRouting(a -> a.limit(1), executions().get(i), false);
        }
    }
}
