package de.caluga.poppydb.netty;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * MongoDB's default read preference is primary. A read that reaches a secondary WITHOUT an
 * explicit $readPreference must therefore be rejected (13435 NotPrimaryNoSecondaryOk), exactly
 * like mongod treats a direct connection without secondaryOk. Previously only an explicit
 * mode:"primary" was rejected - a preference-less read silently served possibly-stale data.
 * Morphium's own wire commands always carry $readPreference - since #362 the one the caller
 * asked for, so a morphium read that asks for the primary is rejected here as well, exactly as
 * on mongod. Its SingleMongoConnectDriver sends primaryPreferred on a deliberate secondary
 * connection for that reason.
 */
public class SecondaryReadPreferenceTest {

    private InMemoryDriver drv;

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        if (drv != null) {
            drv.close();
        }
    }

    private MongoCommandHandler handler(boolean primary) {
        return new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1),
                "localhost", 17017, "rs0", List.of("localhost:17017", "localhost:17018"),
                primary, "localhost:17018", 0, () -> null);
    }

    private MongoCommandHandler.CheckResult dispatch(MongoCommandHandler h, Map<String, Object> doc) {
        return dispatch(h, "find", doc);
    }

    private MongoCommandHandler.CheckResult dispatch(MongoCommandHandler h, String cmd, Map<String, Object> doc) {
        EmbeddedChannel ch = new EmbeddedChannel(h);
        try {
            ChannelHandlerContext hctx = ch.pipeline().context(MongoCommandHandler.class);
            return h.preDispatch(hctx, cmd, doc);
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    @Test
    public void secondaryRejectsReadWithoutReadPreference() {
        MongoCommandHandler.CheckResult res = dispatch(handler(false),
                Doc.of("$db", "db", "find", "coll"));
        assertTrue(res.rejected(), "no $readPreference means primary - a secondary must reject the read");
        assertEquals(13435, ((Number) res.errorResponse.get("code")).intValue());
    }

    @Test
    public void secondaryRejectsExplicitPrimaryMode() {
        MongoCommandHandler.CheckResult res = dispatch(handler(false),
                Doc.of("$db", "db", "find", "coll", "$readPreference", Doc.of("mode", "primary")));
        assertTrue(res.rejected());
        assertEquals(13435, ((Number) res.errorResponse.get("code")).intValue());
    }

    @Test
    public void secondaryAcceptsSecondaryCompatibleModes() {
        for (String mode : List.of("primaryPreferred", "secondary", "secondaryPreferred", "nearest")) {
            MongoCommandHandler.CheckResult res = dispatch(handler(false),
                    Doc.of("$db", "db", "find", "coll", "$readPreference", Doc.of("mode", mode)));
            assertFalse(res.rejected(), "mode " + mode + " must be readable on a secondary");
        }
    }

    @Test
    public void primaryAcceptsReadWithoutReadPreference() {
        MongoCommandHandler.CheckResult res = dispatch(handler(true),
                Doc.of("$db", "db", "find", "coll"));
        assertFalse(res.rejected());
    }

    private Map<String, Object> aggregate(List<Map<String, Object>> pipeline, String mode) {
        return Doc.of("$db", "db", "aggregate", "coll", "pipeline", pipeline,
                "$readPreference", Doc.of("mode", mode));
    }

    private void assertNotPrimary(MongoCommandHandler.CheckResult res) {
        assertTrue(res.rejected(), "a command that changes data must not run on a secondary");
        assertEquals(10107, ((Number) res.errorResponse.get("code")).intValue());
        assertEquals("localhost:17018", res.errorResponse.get("primaryHost"));
    }

    @Test
    public void secondaryRejectsAggregationWritingData() {
        for (String mode : List.of("primary", "primaryPreferred", "secondary", "secondaryPreferred", "nearest")) {
            for (String stage : List.of("$out", "$merge")) {
                assertNotPrimary(dispatch(handler(false), "aggregate",
                        aggregate(List.of(Doc.of("$match", Doc.of()), Doc.of(stage, "target")), mode)));
                assertNotPrimary(dispatch(handler(false), "aggregate",
                        aggregate(List.of(Doc.of(stage, "target"), Doc.of("$limit", 1)), mode)));
            }
        }
    }

    @Test
    public void secondaryRejectsCollMod() {
        assertNotPrimary(dispatch(handler(false), "collMod", Doc.of("$db", "db", "collMod", "coll",
                "$readPreference", Doc.of("mode", "secondaryPreferred"))));
    }

    @Test
    public void secondaryStillRunsPlainAggregationAndExplain() {
        List<Map<String, Object>> plain = List.of(Doc.of("$match", Doc.of()));
        assertFalse(dispatch(handler(false), "aggregate", aggregate(plain, "secondaryPreferred")).rejected());
        Map<String, Object> explain = Doc.of("$db", "db", "explain",
                Doc.of("aggregate", "coll", "pipeline", List.of(Doc.of("$out", "target"))),
                "$readPreference", Doc.of("mode", "secondaryPreferred"));
        assertFalse(dispatch(handler(false), "explain", explain).rejected());
    }

    @Test
    public void primaryAndReplicationRunAggregationWritingData() {
        List<Map<String, Object>> out = List.of(Doc.of("$out", "target"));
        assertFalse(dispatch(handler(true), "aggregate", aggregate(out, "primary")).rejected());
        Map<String, Object> replicated = aggregate(out, "primary");
        replicated.put("$fromPrimary", true);
        assertFalse(dispatch(handler(false), "aggregate", replicated).rejected());
    }
}
