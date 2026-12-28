package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/**
 * #596: a write may take {@code wtimeout} on the server before it is answered, so the client has to wait
 * {@code maxWaitTime + wtimeout} for that reply instead of giving up after {@code maxWaitTime}.
 *
 * <p>The stub node answers inserts into {@code slow} after {@link #DELAY_MS} with a writeConcernError 64,
 * inserts into {@code silent} never, everything else at once.
 */
@Tag("core")
@Timeout(60)
public class WriteConcernReplyDeadlineTest {

    private static final int MAX_WAIT = 1000;
    private static final int WTIMEOUT = 3000;
    private static final int DELAY_MS = 2000;

    private StubNode node;
    private PooledDriver pooled;
    private SingleMongoConnectDriver single;
    private SingleMongoConnection con;

    @AfterEach
    public void tearDown() {
        if (con != null && con.isConnected()) {
            con.close();
        }
        if (pooled != null) {
            pooled.close();
        }
        if (single != null) {
            single.close();
        }
        if (node != null) {
            node.close();
        }
    }

    private void configure(DriverBase driver) {
        driver.setHostSeed(List.of(node.address()));
        driver.setConnectionTimeout(1000);
        driver.setMaxWaitTime(MAX_WAIT);
        driver.setServerSelectionTimeout(3000);
        driver.setHeartbeatFrequency(500);
        driver.setSleepBetweenErrorRetries(50);
    }

    /** A connection of its own, not managed by a pool: the driver only provides the settings. */
    private PooledDriver rawConnection() throws Exception {
        node = new StubNode();
        pooled = new PooledDriver();
        configure(pooled);
        con = new SingleMongoConnection();
        con.connect(pooled, "127.0.0.1", node.port());
        return pooled;
    }

    private static InsertMongoCommand insert(MongoConnection c, String coll, Map<String, Object> wc) {
        return new InsertMongoCommand(c).setDb("wctest").setColl(coll)
               .setDocuments(List.of(Doc.of("v", 1))).setWriteConcern(wc);
    }

    private static Map<String, Object> wc(Object w, Object wtimeout) {
        Doc wc = Doc.of();
        if (w != null) {
            wc.put("w", w);
        }
        if (wtimeout != null) {
            wc.put("wtimeout", wtimeout);
        }
        return wc;
    }

    private static void expectLateWriteConcernError(MongoConnection c) {
        Throwable thrown = catchThrowable(() -> insert(c, "slow", wc("majority", WTIMEOUT)).execute());
        assertThat(thrown).isInstanceOf(WriteConcernNotSatisfiedException.class);
        assertThat(((WriteConcernNotSatisfiedException) thrown).getMongoCode()).isEqualTo(64);
    }

    // ---- T1: the late answer arrives ----

    @Test
    public void lateAnswerIsReadAndTheConnectionStaysUsable() throws Exception {
        rawConnection();

        expectLateWriteConcernError(con);

        assertThat(con.isConnected()).isTrue();
        assertThat(con.hasPendingReplies()).isFalse();
        assertThat(insert(con, "fast", wc("majority", WTIMEOUT)).execute().get("n")).isEqualTo(1);
    }

    @Test
    public void lateAnswerWithPooledDriver() throws Exception {
        node = new StubNode();
        pooled = new PooledDriver();
        configure(pooled);
        pooled.connect();
        MongoConnection c = pooled.getPrimaryConnection(null);

        try {
            expectLateWriteConcernError(c);
            assertThat(c.isConnected()).isTrue();
            assertThat(insert(c, "fast", wc("majority", WTIMEOUT)).execute().get("n")).isEqualTo(1);
        } finally {
            pooled.releaseConnection(c);
        }
    }

    @Test
    public void lateAnswerWithSingleMongoConnectDriver() throws Exception {
        node = new StubNode();
        single = new SingleMongoConnectDriver();
        configure(single);
        single.connect();
        MongoConnection c = single.getPrimaryConnection(null);

        try {
            expectLateWriteConcernError(c);
            assertThat(c.isConnected()).isTrue();
            assertThat(insert(c, "fast", wc("majority", WTIMEOUT)).execute().get("n")).isEqualTo(1);
        } finally {
            single.releaseConnection(c);
        }
    }

    // ---- T2: the deadline ----

    private int deadlineFor(Map<String, Object> writeConcern) throws Exception {
        OpMsg q = new OpMsg();
        q.setMessageId(node.nextRequestId());
        Doc doc = Doc.of("insert", "silent", "$db", "wctest", "documents", List.of(Doc.of("v", 1)));
        if (writeConcern != null) {
            doc.put("writeConcern", writeConcern);
        }
        q.setFirstDoc(doc);
        con.sendQuery(q);
        return con.replyTimeoutFor(q.getMessageId());
    }

    @Test
    public void deadlineMatrix() throws Exception {
        PooledDriver driver = rawConnection();
        int extended = MAX_WAIT + WTIMEOUT;

        assertThat(deadlineFor(wc("majority", WTIMEOUT))).as("majority").isEqualTo(extended);
        assertThat(deadlineFor(wc(2, WTIMEOUT))).as("w:2").isEqualTo(extended);
        assertThat(deadlineFor(wc("dc_east", WTIMEOUT))).as("tag name").isEqualTo(extended);
        assertThat(deadlineFor(wc(null, WTIMEOUT))).as("missing w").isEqualTo(extended);
        assertThat(deadlineFor(wc(2, (long) WTIMEOUT))).as("wtimeout as long").isEqualTo(extended);
        assertThat(deadlineFor(WriteConcern.getWc(0, false, WTIMEOUT).asMap())).as("w:0 as sent").isEqualTo(extended);
        assertThat(deadlineFor(wc(1, WTIMEOUT))).as("w:1").isEqualTo(MAX_WAIT);
        assertThat(deadlineFor(wc(0, WTIMEOUT))).as("w:0").isEqualTo(MAX_WAIT);
        assertThat(deadlineFor(wc("majority", 0))).as("wtimeout 0").isEqualTo(MAX_WAIT);
        assertThat(deadlineFor(wc("majority", -5))).as("negative wtimeout").isEqualTo(MAX_WAIT);
        assertThat(deadlineFor(wc("majority", null))).as("no wtimeout").isEqualTo(MAX_WAIT);
        assertThat(deadlineFor(null)).as("no write concern").isEqualTo(MAX_WAIT);
        assertThat(deadlineFor(wc("majority", Integer.MAX_VALUE))).as("huge int").isEqualTo(Integer.MAX_VALUE);
        assertThat(deadlineFor(wc("majority", Long.MAX_VALUE))).as("huge long").isEqualTo(Integer.MAX_VALUE);

        driver.setMaxWaitTime(0);
        assertThat(deadlineFor(wc("majority", WTIMEOUT))).as("no limit stays no limit").isEqualTo(0);
    }

    // ---- T3: without a wtimeout nothing changes ----

    @Test
    public void silentServerWithoutWtimeoutIsGivenUpAfterMaxWaitTime() throws Exception {
        rawConnection();
        long start = System.currentTimeMillis();

        Throwable thrown = catchThrowable(() -> insert(con, "silent", wc("majority", 0)).execute());

        assertThat(thrown).isInstanceOf(MorphiumWriteStateUnknownException.class);
        assertThat(System.currentTimeMillis() - start).isBetween((long) MAX_WAIT - 100, 15_000L);
        assertThat(con.isConnected()).isFalse();
    }

    // ---- T4: inside a transaction the write concern is not sent ----

    @Test
    public void transactionKeepsMaxWaitTime() throws Exception {
        PooledDriver driver = rawConnection();
        driver.startTransaction(false);

        try {
            assertThat(deadlineFor(wc("majority", WTIMEOUT))).isEqualTo(MAX_WAIT);
        } finally {
            driver.clearTransactionContext();
        }
    }

    // ---- T5: bulk ----

    private void expectBulkWriteConcernError(DriverBase driver) throws Exception {
        configure(driver);
        driver.connect();
        BulkRequestContext bulk = driver.createBulkContext(null, "wctest", "slow", true,
                                  WriteConcern.getWc(2, false, WTIMEOUT));
        bulk.addInsertBulkRequest(List.of(Doc.of("_id", "a")));

        Throwable thrown = catchThrowable(bulk::execute);

        assertThat(thrown).isInstanceOf(MorphiumDriverException.class).hasRootCauseInstanceOf(WriteConcernNotSatisfiedException.class);
    }

    @Test
    public void bulkWithPooledDriverReportsTheWriteConcernError() throws Exception {
        node = new StubNode();
        pooled = new PooledDriver();
        expectBulkWriteConcernError(pooled);
    }

    @Test
    public void bulkWithSingleMongoConnectDriverReportsTheWriteConcernError() throws Exception {
        node = new StubNode();
        single = new SingleMongoConnectDriver();
        expectBulkWriteConcernError(single);
    }

    // ---- T6: nothing is left behind ----

    @Test
    public void noEntryIsLeftAfterReplyTimeoutAndClose() throws Exception {
        rawConnection();

        insert(con, "fast", wc("majority", WTIMEOUT)).execute();
        assertThat(con.hasPendingReplies()).as("after a reply").isFalse();

        // a reply read by another path than readSingleAnswer
        int id = con.sendCommand(insert(con, "fast", wc("majority", WTIMEOUT)));
        assertThat(con.readNextMessage(MAX_WAIT * 10)).isNotNull();
        assertThat(con.hasPendingReplies()).as("after readNextMessage").isFalse();
        assertThat(con.replyTimeoutFor(id)).as("nothing remembered").isEqualTo(MAX_WAIT);

        catchThrowable(() -> insert(con, "silent", wc("majority", 0)).execute());
        assertThat(con.hasPendingReplies()).as("after a timeout").isFalse();

        con = new SingleMongoConnection();
        con.connect(pooled, "127.0.0.1", node.port());
        con.sendCommand(insert(con, "silent", wc("majority", WTIMEOUT)));
        assertThat(con.hasPendingReplies()).isTrue();
        con.close();
        assertThat(con.hasPendingReplies()).as("after close").isFalse();
    }

    /** Speaks just enough OP_MSG for both drivers. */
    static class StubNode implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final List<Socket> clients = new CopyOnWriteArrayList<>();
        private final AtomicInteger msgId = new AtomicInteger(1000);
        private final AtomicInteger requestId = new AtomicInteger(500_000);
        private volatile boolean running = true;

        StubNode() throws Exception {
            serverSocket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
            Thread acceptor = new Thread(this::acceptLoop, "wc-deadline-acceptor");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        String address() {
            return "127.0.0.1:" + port();
        }

        int nextRequestId() {
            return requestId.incrementAndGet();
        }

        private void acceptLoop() {
            while (running) {
                try {
                    Socket s = serverSocket.accept();
                    clients.add(s);
                    Thread t = new Thread(() -> serve(s), "wc-deadline-conn");
                    t.setDaemon(true);
                    t.start();
                } catch (Exception e) {
                    return;
                }
            }
        }

        private void serve(Socket s) {
            try {
                InputStream in = s.getInputStream();
                OutputStream out = s.getOutputStream();

                while (running && !s.isClosed()) {
                    WireProtocolMessage incoming = WireProtocolMessage.parseFromStream(in);

                    if (incoming == null) {
                        return;
                    }

                    OpMsg request;

                    if (incoming instanceof OpCompressed compressed) {
                        request = new OpMsg();
                        request.setMessageId(incoming.getMessageId());
                        request.parsePayload(compressed.getCompressedMessage(), 0);
                    } else {
                        request = (OpMsg) incoming;
                    }

                    Map<String, Object> doc = request.getFirstDoc();
                    Map<String, Object> answer = Doc.of("ok", 1.0);

                    if (doc.containsKey("insert")) {
                        if ("silent".equals(doc.get("insert"))) {
                            continue;
                        }

                        answer = Doc.of("ok", 1.0, "n", 1);

                        if ("slow".equals(doc.get("insert"))) {
                            Thread.sleep(DELAY_MS);
                            answer.put("writeConcernError", Doc.of("code", 64, "codeName", "WriteConcernFailed",
                                                                   "errmsg", "waiting for replication timed out"));
                        }
                    } else if (doc.containsKey("hello") || doc.containsKey("isMaster") || doc.containsKey("ismaster")) {
                        answer = Doc.of("ok", (Object) 1.0, "helloOk", true)
                                 .add("isWritablePrimary", true)
                                 .add("secondary", false)
                                 .add("setName", "rsStub")
                                 .add("hosts", List.of(address()))
                                 .add("primary", address())
                                 .add("me", address())
                                 .add("maxBsonObjectSize", 16 * 1024 * 1024)
                                 .add("maxMessageSizeBytes", 48000000)
                                 .add("maxWriteBatchSize", 100000)
                                 .add("localTime", new Date());
                    }

                    OpMsg reply = new OpMsg();
                    reply.setMessageId(msgId.incrementAndGet());
                    reply.setResponseTo(request.getMessageId());
                    reply.setFirstDoc(answer);
                    out.write(reply.bytes());
                    out.flush();
                }
            } catch (Exception e) {
                // connection died or node shutting down
            }
        }

        @Override
        public void close() {
            running = false;

            for (Socket s : clients) {
                try {
                    s.close();
                } catch (Exception ignored) {
                }
            }

            try {
                serverSocket.close();
            } catch (Exception ignored) {
            }
        }
    }
}
