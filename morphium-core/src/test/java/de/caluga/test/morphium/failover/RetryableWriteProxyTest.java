package de.caluga.test.morphium.failover;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.StoreMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.commands.WriteMongoCommand;
import de.caluga.morphium.driver.wire.DriverBase;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import de.caluga.morphium.messaging.Msg;
import de.caluga.test.morphium.testutil.proxy.ReplyDroppingProxy;

/**
 * Retryable writes (#568) against a real server behind a proxy which loses replies: a write whose reply is lost once is applied once and answered,
 * a reply lost twice is reported as unknown. Needs a replica set (mongod or PoppyDB) without authentication in {@code -Dmorphium.uri}.
 */
@Tag("wire-failover")
public class RetryableWriteProxyTest {

    private static final String DB = "retrycli_proxy";
    private static final String COLL = "docs";

    @Entity
    @WriteBuffer(size = 10, timeout = 100)
    public static class Buffered {
        @Id
        public MorphiumId id;
        public int v;
    }

    private ReplyDroppingProxy proxy;
    private DriverBase driver;
    private Morphium morphium;

    /** "host:port" of the first server of morphium.uri, null when it is not a wire test against one without authentication */
    static String backendSeed() {
        String uri = System.getProperty("morphium.uri");

        if (uri == null || !uri.startsWith("mongodb://") || uri.contains("@")) {
            return null;
        }

        String hosts = uri.substring("mongodb://".length());
        return hosts.split("[/,?]")[0];
    }

    private void startProxy() throws Exception {
        assumeTrue(backendSeed() != null, "needs -Dmorphium.uri of a replica set without authentication");
        proxy = new ReplyDroppingProxy(backendSeed());
        assumeTrue(proxy.addresses().size() > 0);
    }

    private void connect(String driverName) throws Exception {
        startProxy();
        driver = driverName.equals("pooled") ? new PooledDriver() : new SingleMongoConnectDriver();
        driver.setHostSeed(proxy.addresses().get(0));
        driver.setConnectionTimeout(2000);
        driver.setMaxWaitTime(10_000);
        driver.setServerSelectionTimeout(5000);
        driver.setHeartbeatFrequency(250);
        driver.setRetriesOnNetworkError(5);
        driver.setSleepBetweenErrorRetries(100);
        driver.connect();
        var con = driver.getPrimaryConnection(null);
        boolean supported;

        try {
            supported = con.getRetryableWriteSupport().supported();
        } finally {
            driver.releaseConnection(con);
        }

        assumeTrue(supported, "the server behind morphium.uri has no retryable writes");
        drop(driver);
    }

    private void drop(MorphiumDriver drv) throws Exception {
        DropDatabaseMongoCommand cmd = new DropDatabaseMongoCommand(drv.getPrimaryConnection(null)).setDb(DB);

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }

        proxy.writes.clear();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (proxy != null) {
            proxy.dropWhen((c, d) -> false);
        }

        if (morphium != null) {
            drop(morphium.getDriver());
            morphium.close();
        }

        if (driver != null) {
            if (driver.isConnected()) {
                drop(driver);
            }

            driver.close();
        }

        if (proxy != null) {
            proxy.close();
        }
    }

    private static Map<String, Object> run(WriteMongoCommand<?> cmd) throws Exception {
        try {
            return cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private InsertMongoCommand insert(List<Map<String, Object>> docs) throws Exception {
        return new InsertMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl(COLL).setDocuments(docs);
    }

    private UpdateMongoCommand inc(Object id) throws Exception {
        return new UpdateMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl(COLL)
               .setUpdates(List.of(Doc.of("q", Doc.of("_id", id), "u", Doc.of("$inc", Doc.of("v", 1)), "multi", false)));
    }

    private List<Map<String, Object>> find() throws Exception {
        FindCommand cmd = new FindCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl(COLL);
        cmd.setFilter(Doc.of());

        try {
            return cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static Object number(Map<String, Object> write) {
        return List.of(write.get("lsid"), write.get("txnNumber"));
    }

    /** the last write was dropped once and came again with the same session and number */
    private void assertRepeatedOnce() {
        assertEquals(1, proxy.dropped.get(), "dropped replies, writes seen: " + proxy.writes.stream().map(w -> w.keySet().toString()).toList());
        int n = proxy.writes.size();
        assertNotNull(proxy.writes.get(n - 1).get("txnNumber"));
        assertEquals(number(proxy.writes.get(n - 2)), number(proxy.writes.get(n - 1)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void insertIsAppliedOnce(String drv) throws Exception {
        connect(drv);
        proxy.dropNext("insert", 1);

        Map<String, Object> result = run(insert(List.of(Doc.of("_id", 1, "v", 0))));

        assertEquals(1, ((Number) result.get("n")).intValue());
        assertEquals(null, result.get("writeErrors"), "the repetition is not a duplicate key");
        assertRepeatedOnce();
        assertEquals(1, find().size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void storeIsAppliedOnce(String drv) throws Exception {
        connect(drv);
        proxy.dropNext("update", 1);
        StoreMongoCommand store = new StoreMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl(COLL)
            .setDocuments(List.of(Doc.of("_id", 1, "v", 7)));

        Map<String, Object> result = run(store);

        assertEquals(1, ((List<?>) result.get("upserted")).size(), "the answer of the upsert, not of a second match");
        assertRepeatedOnce();
        assertEquals(1, find().size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void incIsAppliedOnce(String drv) throws Exception {
        connect(drv);
        run(insert(List.of(Doc.of("_id", 1, "v", 0))));
        proxy.dropNext("update", 1);

        Map<String, Object> result = run(inc(1));

        assertEquals(1, ((Number) result.get("nModified")).intValue());
        assertRepeatedOnce();
        assertEquals(1, ((Number) find().get(0).get("v")).intValue());
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void deleteOfOneRemovesOne(String drv) throws Exception {
        connect(drv);
        run(insert(List.of(Doc.of("v", 1), Doc.of("v", 1), Doc.of("v", 1))));
        proxy.dropNext("delete", 1);

        Map<String, Object> result = run(new DeleteMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl(COLL)
            .addDelete(Doc.of("q", Doc.of("v", 1), "limit", 1)));

        assertEquals(1, ((Number) result.get("n")).intValue());
        assertRepeatedOnce();
        assertEquals(2, find().size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void findAndModifyReturnsTheSameDocument(String drv) throws Exception {
        connect(drv);
        run(insert(List.of(Doc.of("_id", 1, "v", 0))));
        proxy.dropNext("findAndModify", 1);

        Map<String, Object> result = run(new FindAndModifyMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl(COLL)
            .setQuery(Doc.of("_id", 1)).setUpdate(Doc.of("$inc", Doc.of("v", 1))).setNewFlag(true));

        assertEquals(1, ((Number) result.get("v")).intValue());
        assertRepeatedOnce();
        assertEquals(1, ((Number) find().get(0).get("v")).intValue());
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void eachChunkOfAnInsertIsAppliedOnce(String drv) throws Exception {
        startProxy();
        proxy.setMaxWriteBatchSize(2);
        driver = drv.equals("pooled") ? new PooledDriver() : new SingleMongoConnectDriver();
        driver.setHostSeed(proxy.addresses().get(0));
        driver.setHeartbeatFrequency(250);
        driver.setMaxWaitTime(10_000);
        driver.setSleepBetweenErrorRetries(100);
        driver.setRetriesOnNetworkError(5);
        driver.setServerSelectionTimeout(5000);
        driver.connect();
        drop(driver);
        AtomicInteger inserts = new AtomicInteger();
        proxy.dropWhen((command, doc) -> command.equals("insert") && inserts.incrementAndGet() == 2);
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            docs.add(Doc.of("_id", i));
        }

        Map<String, Object> result = run(insert(docs));

        assertEquals(5, ((Number) result.get("n")).intValue());
        assertEquals(1, proxy.dropped.get());
        assertEquals(4, proxy.writes.size(), "three chunks, one of them twice");
        assertEquals(number(proxy.writes.get(1)), number(proxy.writes.get(2)));
        assertEquals(3, proxy.writes.stream().map(RetryableWriteProxyTest::number).distinct().count());
        assertEquals(5, find().size());
    }

    private Morphium morphium(String drv) throws Exception {
        startProxy();
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase(DB);
        cfg.clusterSettings().getHostSeed().clear();
        cfg.clusterSettings().addHostToSeed(proxy.addresses().get(0));
        cfg.driverSettings().setDriverName(drv.equals("pooled") ? PooledDriver.driverName : SingleMongoConnectDriver.driverName);
        cfg.connectionSettings().setRetriesOnNetworkError(5);
        cfg.connectionSettings().setSleepBetweenNetworkErrorRetries(100);
        cfg.connectionSettings().setMaxWaitTime(10_000);
        cfg.driverSettings().setServerSelectionTimeout(5000);
        cfg.clusterSettings().setHeartbeatFrequency(250);
        morphium = new Morphium(cfg);
        return morphium;
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void aBufferedWriteIsAppliedOnce(String drv) throws Exception {
        Morphium m = morphium(drv);
        m.dropCollection(Buffered.class);
        proxy.writes.clear();
        proxy.dropNext("insert", 1);
        Buffered b = new Buffered();
        b.v = 1;

        m.store(b);
        long until = System.currentTimeMillis() + 15_000;

        while (m.createQueryFor(Buffered.class).countAll() < 1 || proxy.writes.size() < 2) {
            assertEquals(true, System.currentTimeMillis() < until, "nothing written: " + proxy.writes.size());
            Thread.sleep(100);
        }

        assertRepeatedOnce();
        assertEquals(1, m.createQueryFor(Buffered.class).countAll());
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void aMessageIsSentOnce(String drv) throws Exception {
        Morphium m = morphium(drv);
        var messaging = m.createMessaging();

        try {
            AtomicInteger drops = new AtomicInteger(1);
            proxy.writes.clear();
            proxy.dropWhen((command, doc) -> String.valueOf(doc.get(command)).startsWith("msg") && drops.getAndDecrement() > 0);
            Msg msg = new Msg("retry_topic", "text", "value");

            messaging.sendMessage(msg);

            assertEquals(1, proxy.dropped.get(), "dropped replies, writes seen: " + proxy.writes.stream().map(w -> w.keySet().toString()).toList());
            var sent = proxy.writes.stream().filter(w -> w.values().iterator().next().toString().startsWith("msg")).toList();
            assertEquals(2, sent.size());
            assertEquals(number(sent.get(0)), number(sent.get(1)));
            assertEquals(1, m.createQueryFor(Msg.class).setCollectionName(messaging.getCollectionName("retry_topic")).countAll());
        } finally {
            messaging.terminate();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"pooled", "single"})
    public void aReplyLostTwiceIsUnknownAndAppliedOnce(String drv) throws Exception {
        connect(drv);
        run(insert(List.of(Doc.of("_id", 1, "v", 0))));

        proxy.dropNext("insert", 2);
        assertThrows(MorphiumWriteStateUnknownException.class, () -> run(insert(List.of(Doc.of("_id", 2, "v", 0)))));
        assertEquals(2, proxy.dropped.get());

        proxy.dropNext("update", 2);
        assertThrows(MorphiumWriteStateUnknownException.class, () -> run(inc(1)));
        assertEquals(4, proxy.dropped.get());

        proxy.dropNext("findAndModify", 2);
        assertThrows(MorphiumWriteStateUnknownException.class, () -> run(new FindAndModifyMongoCommand(driver.getPrimaryConnection(null))
            .setDb(DB).setColl(COLL).setQuery(Doc.of("_id", 1)).setUpdate(Doc.of("$inc", Doc.of("v", 1)))));
        assertEquals(6, proxy.dropped.get());

        var docs = find();
        assertEquals(2, docs.size());
        assertEquals(2, ((Number) docs.stream().filter(d -> ((Number) d.get("_id")).intValue() == 1).findFirst().get().get("v")).intValue());
    }
}
