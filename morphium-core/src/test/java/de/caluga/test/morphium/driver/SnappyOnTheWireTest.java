package de.caluga.test.morphium.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.HelloCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.test.support.TestConfig;

/**
 * Proves that a driver configured with SNAPPY really exchanges snappy compressed messages with a MongoDB server, in both
 * directions. The evidence are the server's own counters (serverStatus, network.compression.snappy), read through a second,
 * uncompressed connection. Runs only against a server that has these counters (a real mongod).
 */
@Tag("driver")
@Tag("external")
public class SnappyOnTheWireTest {
    private static final int LARGE = 1024 * 1024;
    private final Logger log = LoggerFactory.getLogger(SnappyOnTheWireTest.class);

    @Test
    void snappyIsUsedOnTheWire() throws Exception {
        roundTrip(MorphiumConfig.CompressionType.SNAPPY);
    }

    @Test
    void withoutCompressionTheSnappyCountersStayFlat() throws Exception {
        roundTrip(MorphiumConfig.CompressionType.NONE);
    }

    private void roundTrip(MorphiumConfig.CompressionType type) throws Exception {
        MorphiumConfig controlCfg = TestConfig.load();
        assumeFalse(InMemoryDriver.driverName.equals(controlCfg.driverSettings().getDriverName()), "needs a real server");
        controlCfg.driverSettings().setCompressionType(MorphiumConfig.CompressionType.NONE);
        MorphiumConfig cfg = TestConfig.load();
        cfg.driverSettings().setCompressionType(type);

        try (Morphium control = new Morphium(controlCfg)) {
            assumeTrue(snappyCounters(control) != null, "server reports no snappy counters (not a mongod)");

            try (Morphium morphium = new Morphium(cfg)) {
                var con = morphium.getDriver().getPrimaryConnection(null);
                boolean hasOtherMembers;

                try {
                    var hello = new HelloCommand(con).setIncludeClient(false);
                    hello.setDb("admin");
                    var helloResult = hello.execute();
                    hasOtherMembers = helloResult.getHosts() != null && helloResult.getHosts().size() > 1;
                    var compression = helloResult.getCompression();
                    assertNotNull(compression, "the server negotiated no compression");
                    assertTrue(compression.contains("snappy"), "the server does not accept snappy: " + compression);
                } finally {
                    morphium.getDriver().releaseConnection(con);
                }

                morphium.dropCollection(Payload.class);
                String large = "morphium snappy round trip ".repeat(LARGE / 27 + 1);
                long[] before;
                long[] after;

                try {
                    before = snappyCounters(control);
                    Payload small = new Payload("small");
                    Payload big = new Payload(large);
                    morphium.store(small);
                    morphium.store(big);
                    assertEquals("small", read(morphium, small.id));
                    assertEquals(large, read(morphium, big.id));
                    after = snappyCounters(control);
                } finally {
                    morphium.dropCollection(Payload.class);
                }

                // requests: what the server decompressed (wire bytes -> message bytes)
                long requestWire = after[0] - before[0];
                long requestPlain = after[1] - before[1];
                // replies: what the server compressed (message bytes -> wire bytes)
                long replyPlain = after[2] - before[2];
                long replyWire = after[3] - before[3];
                log.info("snappy counters with {}: before={} after={}", type, java.util.Arrays.toString(before), java.util.Arrays.toString(after));
                log.info("{}: requests {} -> {} bytes, replies {} -> {} bytes", type, requestPlain, requestWire, replyPlain, replyWire);

                if (type == MorphiumConfig.CompressionType.SNAPPY) {
                    assertTrue(requestPlain >= large.length(), "the large document did not reach the server compressed: " + requestPlain);
                    assertTrue(requestWire < requestPlain / 2, "requests were not compressed: " + requestWire + " of " + requestPlain);

                    // The compressor side also counts what the server sends to its secondaries: they fetch the
                    // oplog snappy compressed, so on a set with other members our megabyte shows up there
                    // whatever the client does. The reply is only evidence on a server that stands alone.
                    if (!hasOtherMembers) {
                        assertTrue(replyPlain >= large.length(), "the large document did not come back compressed: " + replyPlain);
                        assertTrue(replyWire < replyPlain / 2, "replies were not compressed: " + replyWire + " of " + replyPlain);
                    }
                } else {
                    // Requests only: other clients of the same server may send snappy, but nothing near our
                    // megabyte; the compressor side is fed by replication (see above) and proves nothing here.
                    assertTrue(requestPlain < large.length() / 2, "snappy used although compression is off: " + requestPlain);

                    if (!hasOtherMembers) {
                        assertTrue(replyPlain < large.length() / 2, "snappy used although compression is off: " + replyPlain);
                    }
                }
            }
        }
    }

    private String read(Morphium morphium, MorphiumId id) {
        return morphium.createQueryFor(Payload.class).f("id").eq(id).get().content;
    }

    /** {decompressor in, decompressor out, compressor in, compressor out} or null if the server has no such counters */
    @SuppressWarnings("unchecked")
    private long[] snappyCounters(Morphium morphium) throws Exception {
        var con = morphium.getDriver().getPrimaryConnection(null);

        try {
            GenericCommand cmd = new GenericCommand(con);
            cmd.setDb("admin");
            cmd.setCmdData(Doc.of("serverStatus", 1));
            Map<String, Object> status = con.readSingleAnswer(con.sendCommand(cmd));
            var network = (Map<String, Object>) status.get("network");
            var compression = network == null ? null : (Map<String, Object>) network.get("compression");
            var snappy = compression == null ? null : (Map<String, Object>) compression.get("snappy");

            if (snappy == null) {
                return null;
            }

            var in = (Map<String, Object>) snappy.get("decompressor");
            var out = (Map<String, Object>) snappy.get("compressor");
            return new long[] {bytes(in, "bytesIn"), bytes(in, "bytesOut"), bytes(out, "bytesIn"), bytes(out, "bytesOut")};
        } finally {
            morphium.getDriver().releaseConnection(con);
        }
    }

    private long bytes(Map<String, Object> counters, String key) {
        return ((Number) counters.get(key)).longValue();
    }

    @Entity(collectionName = "snappy_on_the_wire")
    public static class Payload {
        @Id
        private MorphiumId id;
        private String content;

        public Payload() {
        }

        public Payload(String content) {
            this.content = content;
        }
    }
}
