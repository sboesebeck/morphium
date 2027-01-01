package de.caluga.test.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.types.Decimal128;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.PoppyDB;
import de.caluga.poppydb.TestPorts;

/** #714: after a restart from the dump a client reads the same BSON types and dbHash gives the same answer */
@Tag("server")
public class NumberTypesDumpPersistenceTest {

    private static final String DB = "number_dump_test";
    private static final AtomicInteger MSG_ID = new AtomicInteger();

    private static Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(15_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(MSG_ID.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            Map<String, Object> reply = ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
            assertEquals(1.0, ((Number) reply.get("ok")).doubleValue(), "command failed: " + reply);
            return reply;
        }
    }

    private static PoppyDB start(int port, File dumpDir) throws Exception {
        PoppyDB srv = new PoppyDB(port, "localhost", 100, 1);
        srv.setDumpDirectory(dumpDir);
        assertTrue(srv.restoreFromDump().isComplete(), "restore must be complete");
        srv.start();
        return srv;
    }

    private static Object firstBatch(int port) throws Exception {
        Map<String, Object> reply = command(port, Doc.of("find", "numbers", "$db", DB));
        return ((Map<?, ?>) reply.get("cursor")).get("firstBatch");
    }

    @Test
    public void numberTypesAndDbHashSurviveARestart(@TempDir File dumpDir) throws Exception {
        int port = TestPorts.next();
        Map<String, Object> doc = Doc.of("_id", 1, "int", 5, "long", 5L, "bigLong", 5_000_000_000L, "double", 5.0);
        doc.put("decimal", new BigDecimal("1.50"));
        doc.put("wholeDecimal", new BigDecimal("5"));
        doc.put("nan", Decimal128.NaN);
        doc.put("negativeZero", Decimal128.NEGATIVE_ZERO);
        Object hash;
        Object docs;
        PoppyDB srv = start(port, dumpDir);

        try {
            command(port, Doc.of("insert", "numbers", "documents", List.of(doc), "$db", DB));
            docs = firstBatch(port);
            hash = command(port, Doc.of("dbHash", 1, "$db", DB)).get("md5");
        } finally {
            srv.shutdown(); // writes the final dump
        }

        assertEquals(List.of(doc), docs, "sanity: types before the restart");
        PoppyDB restarted = start(port, dumpDir);

        try {
            // equals of the number classes tells int32, int64, double and decimal128 apart
            assertEquals(docs, firstBatch(port));
            assertEquals(hash, command(port, Doc.of("dbHash", 1, "$db", DB)).get("md5"));
        } finally {
            restarted.shutdown();
        }
    }
}
