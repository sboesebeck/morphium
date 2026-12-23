package de.caluga.poppydb;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.SequenceGenerator;
import de.caluga.morphium.cache.MessagingCacheSynchronizer;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.SingleMongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.query.Query;
import de.caluga.poppydb.config.UserSpec;
import de.caluga.poppydb.config.UsersFileSpec;
import de.caluga.test.mongo.suite.base.TestUtils;
import de.caluga.test.mongo.suite.data.CachedObject;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end authorization checks (#506 package C): real sockets, real Morphium clients.
 * Permission tests log in as application users, never as root.
 */
public class AuthorizationE2ETest {

    private final List<PoppyDB> servers = new ArrayList<>();
    private final List<Morphium> morphiums = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        for (Morphium m : morphiums) {
            try {
                m.close();
            } catch (Exception ignored) {
            }
        }
        morphiums.clear();
        for (PoppyDB s : servers) {
            try {
                s.shutdown();
            } catch (Exception ignored) {
            }
        }
        servers.clear();
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private PoppyDB newServer(int port, boolean auth, boolean authorization) {
        PoppyDB srv = new PoppyDB(port, "127.0.0.1", 100, 60);
        srv.setAuthRequired(auth);
        srv.setAuthorizationEnabled(authorization);
        servers.add(srv);
        return srv;
    }

    private void start(PoppyDB srv, int port) throws Exception {
        srv.start();
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("127.0.0.1", port), 250);
                return;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    private void createUserDirect(PoppyDB srv, String db, String user, String pwd, List<Object> roles)
            throws Exception {
        Map<String, Object> cmd = new java.util.LinkedHashMap<>();
        cmd.put("createUser", user);
        cmd.put("pwd", pwd);
        cmd.put("roles", roles);
        Map<String, Object> res = srv.getDriver().readSingleAnswer(srv.getDriver().runCommand(
                new GenericCommand(srv.getDriver()).setCmdData(cmd).setDb(db)));
        if (res == null || !Double.valueOf(1.0).equals(res.get("ok"))) {
            throw new IllegalStateException("createUser " + user + "@" + db + " failed: " + res);
        }
    }

    private void createRoleDirect(PoppyDB srv, String db, String role, List<Object> privileges,
                                  List<Object> roles) throws Exception {
        Map<String, Object> cmd = new java.util.LinkedHashMap<>();
        cmd.put("createRole", role);
        cmd.put("privileges", privileges);
        cmd.put("roles", roles);
        Map<String, Object> res = srv.getDriver().readSingleAnswer(srv.getDriver().runCommand(
                new GenericCommand(srv.getDriver()).setCmdData(cmd).setDb(db)));
        if (res == null || !Double.valueOf(1.0).equals(res.get("ok"))) {
            throw new IllegalStateException("createRole " + role + "@" + db + " failed: " + res);
        }
    }

    private MorphiumConfig appConfig(int port, String db, String user, String pwd) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setHostSeed("127.0.0.1:" + port);
        cfg.connectionSettings().setDatabase(db);
        cfg.connectionSettings().setMaxConnections(10);
        cfg.authSettings().setMongoLogin(user).setMongoPassword(pwd).setMongoAuthDb("admin");
        return cfg;
    }

    private Morphium connectApp(int port, String db, String user, String pwd) {
        Morphium m = new Morphium(appConfig(port, db, user, pwd));
        morphiums.add(m);
        return m;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> rawAs(Morphium m, String db, Map<String, Object> cmd) throws Exception {
        GenericCommand c = new GenericCommand(m.getDriver().getPrimaryConnection(null));
        try {
            c.setDb(db);
            c.setCmdData(cmd);
            int id = c.getConnection().sendCommand(c);
            try {
                return c.getConnection().readSingleAnswer(id);
            } catch (de.caluga.morphium.driver.MorphiumDriverException e) {
                Map<String, Object> err = new java.util.LinkedHashMap<>();
                err.put("ok", 0.0);
                if (e.getMongoCode() instanceof Number n) {
                    err.put("code", n.intValue());
                }
                return err;
            }
        } finally {
            c.releaseConnection();
        }
    }

    private static int code(Map<String, Object> reply) {
        Object c = reply.get("code");
        return c instanceof Number n ? n.intValue() : -1;
    }

    private static boolean poll(long timeoutMs, java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(100);
        }
        return condition.getAsBoolean();
    }

    @Test
    public void readWriteClientCoversTheDataSurface() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port, true, true);
        createUserDirect(srv, "admin", "app", "apppw",
                List.of(Map.of("role", "readWrite", "db", "appdb")));
        start(srv, port);
        Morphium m = connectApp(port, "appdb", "app", "apppw");

        // store / query / update / delete
        UncachedObject u = new UncachedObject("first", 1);
        m.store(u);
        Query<UncachedObject> q = m.createQueryFor(UncachedObject.class).f("counter").eq(1);
        assertNotNull(q.get(), "stored document must be readable");
        u.setStrValue("updated");
        m.store(u);
        assertEquals("updated", m.createQueryFor(UncachedObject.class).f("counter").eq(1).get().getStrValue());
        m.delete(u);
        assertNull(m.createQueryFor(UncachedObject.class).f("counter").eq(1).get());

        // indexes
        m.ensureIndex(UncachedObject.class, "counter");
        Thread.sleep(200);

        // aggregation through the authenticated Morphium driver connection
        m.store(new UncachedObject("agg", 7));
        Map<String, Object> agg = rawAs(m, "appdb", Doc.of("aggregate", "uncached_object",
                "pipeline", List.of(Doc.of("$match", Doc.of("counter", 7))),
                "cursor", Doc.of()));
        assertEquals(7, ((Number) agg.get("counter")).intValue(), "aggregate: " + agg);

        // change stream
        AtomicInteger events = new AtomicInteger();
        ChangeStreamMonitor monitor = new ChangeStreamMonitor(m, "uncached_object", false);
        monitor.addListener(evt -> {
            events.incrementAndGet();
            return true;
        });
        monitor.start();
        try {
            m.store(new UncachedObject("stream", 8));
            assertTrue(poll(15_000, () -> events.get() >= 1), "change stream must deliver the event");
        } finally {
            monitor.terminate();
        }

        // sequences
        SequenceGenerator seq = new SequenceGenerator(m, "authseq", 1, 1);
        assertEquals(1, seq.getNextValue());
        assertEquals(2, seq.getNextValue());

        // transaction
        m.startTransaction();
        m.store(new UncachedObject("tx", 99));
        m.commitTransaction();
        assertNotNull(m.createQueryFor(UncachedObject.class).f("counter").eq(99).get(),
                "committed transaction write must be visible");

        // cache synchronizer
        MorphiumMessaging syncMsg = m.createMessaging();
        syncMsg.setSenderId("cache-sync-" + port);
        syncMsg.start();
        MessagingCacheSynchronizer sync = new MessagingCacheSynchronizer(syncMsg, m);
        try {
            sync.sendClearAllMessage("auth-test");
            assertTrue(poll(10_000, () -> {
                try {
                    return m.createQueryFor(Msg.class).countAll() > 0;
                } catch (Exception e) {
                    return false;
                }
            }), "cache synchronizer must be able to send its message");
        } finally {
            sync.detach();
            syncMsg.terminate();
        }
    }

    @Test
    public void allThreeMessagingImplementationsAnswerWithReadWrite() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port, true, true);
        createUserDirect(srv, "admin", "app", "apppw",
                List.of(Map.of("role", "readWrite", "db", "appdb")));
        start(srv, port);

        for (String impl : List.of("StandardMessaging", "MultiCollectionMessaging", "DualChannelMessaging")) {
            MorphiumConfig cfg = appConfig(port, "appdb", "app", "apppw");
            cfg.messagingSettings().setMessagingImplementation(impl);
            String queue = "authq_" + impl.toLowerCase();
            cfg.messagingSettings().setMessageQueueName(queue);
            Morphium m = new Morphium(cfg);
            morphiums.add(m);
            MorphiumMessaging responder = m.createMessaging();
            MorphiumMessaging sender = m.createMessaging();
            responder.setSenderId("resp-" + impl);
            sender.setSenderId("send-" + impl);
            try {
                String topic = "auth-topic-" + impl;
                int registeredBefore = registeredCollections(srv);
                responder.addListenerForTopic(topic, (messaging, msg) -> {
                    Msg answer = msg.createAnswerMsg();
                    answer.setValue("answer-" + impl);
                    return answer;
                });
                responder.start();
                sender.start();
                assertTrue(responder.waitForReady(20, TimeUnit.SECONDS), impl + " responder not ready");
                assertTrue(sender.waitForReady(20, TimeUnit.SECONDS), impl + " sender not ready");
                assertTrue(poll(5_000, () -> registeredCollections(srv) > registeredBefore),
                        impl + " must register its messaging collection (registerMessagingCollection)");
                String participants = "mmsg_" + queue + "_participants";
                assertTrue(poll(5_000, () -> {
                    try {
                        return !srv.getDriver().find("appdb", participants, Doc.of(), null, null, 0, 0).isEmpty();
                    } catch (Exception e) {
                        return false;
                    }
                }), impl + " must announce itself in the participants collection " + participants);

                Msg answer = sender.sendAndAwaitFirstAnswer(
                        new Msg(topic, "question", "payload", 20_000), 20_000);
                assertNotNull(answer, impl + ": no answer received");
                assertEquals("answer-" + impl, answer.getValue(), impl + " answer value");
            } finally {
                sender.terminate();
                responder.terminate();
                m.close();
                morphiums.remove(m);
            }
        }
    }

    @Test
    public void customRoleForMessagingQueueSendsReceivesAndAnswers() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port, true, true);
        String queue = "customroleq";
        String base = "mmsg_" + queue;
        List<String> actions = List.of("find", "insert", "update", "remove", "changeStream", "createIndex");
        List<Object> privileges = new ArrayList<>();
        for (String coll : List.of(base, base + "_lck", base + "_participants")) {
            privileges.add(Doc.of("resource", Doc.of("db", "appdb", "collection", coll),
                    "actions", actions));
        }
        createRoleDirect(srv, "appdb", "queueRole", privileges, List.of());
        createUserDirect(srv, "admin", "app", "apppw",
                List.of(Map.of("role", "queueRole", "db", "appdb")));
        start(srv, port);

        MorphiumConfig cfg = appConfig(port, "appdb", "app", "apppw");
        cfg.messagingSettings().setMessagingImplementation("StandardMessaging");
        cfg.messagingSettings().setMessageQueueName(queue);
        Morphium m = new Morphium(cfg);
        morphiums.add(m);
        MorphiumMessaging responder = m.createMessaging();
        MorphiumMessaging sender = m.createMessaging();
        responder.setSenderId("resp-custom");
        sender.setSenderId("send-custom");
        try {
            responder.addListenerForTopic("custom-topic", (messaging, msg) -> {
                Msg answer = msg.createAnswerMsg();
                answer.setValue("custom-answer");
                return answer;
            });
            responder.start();
            sender.start();
            assertTrue(responder.waitForReady(20, TimeUnit.SECONDS));
            assertTrue(sender.waitForReady(20, TimeUnit.SECONDS));
            Msg answer = sender.sendAndAwaitFirstAnswer(
                    new Msg("custom-topic", "question", "payload", 20_000), 20_000);
            assertNotNull(answer, "custom messaging role must receive the answer");
            assertEquals("custom-answer", answer.getValue());
            assertEquals(13, code(rawAs(m, "appdb", Doc.of("find", "other", "filter", Doc.of()))),
                    "a collection outside the queue must stay closed");
        } finally {
            sender.terminate();
            responder.terminate();
            m.close();
            morphiums.remove(m);
        }
    }

    private static int registeredCollections(PoppyDB srv) {
        Object n = srv.getMessagingOptimizerForTest().getStats().get("registeredCollections");
        return n instanceof Number num ? num.intValue() : 0;
    }

    @Test
    public void sameClientIsDeniedOutsideItsDatabaseAndForAdminCommands() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port, true, true);
        createUserDirect(srv, "admin", "app", "apppw",
                List.of(Map.of("role", "readWrite", "db", "appdb")));
        start(srv, port);
        Morphium m = connectApp(port, "appdb", "app", "apppw");

        assertEquals(1.0, rawAs(m, "appdb", Doc.of("insert", "c", "documents",
                List.of(Doc.of("_id", 1)))).get("ok"));

        assertEquals(13, code(rawAs(m, "otherdb", Doc.of("find", "c", "filter", Doc.of()))),
                "another database");
        assertEquals(13, code(rawAs(m, "admin", Doc.of("find", "system.users", "filter", Doc.of()))),
                "admin.system.users");
        assertEquals(13, code(rawAs(m, "appdb", Doc.of("shutdown", 1))), "shutdown");
        assertEquals(13, code(rawAs(m, "appdb", Doc.of("createUser", "evil", "pwd", "x",
                "roles", List.of(), "$db", "appdb"))), "createUser");
    }

    @Test
    public void replicaSetFailoverKeepsRoles() throws Exception {
        int p1 = freePort();
        int p2 = freePort();
        int p3 = freePort();
        PoppyDB n1 = newServer(p1, true, true);
        PoppyDB n2 = newServer(p2, true, true);
        PoppyDB n3 = newServer(p3, true, true);
        for (PoppyDB n : List.of(n1, n2, n3)) {
            n.setRootUser("root", "rootpw");
        }
        List<String> hosts = List.of("127.0.0.1:" + p1, "127.0.0.1:" + p2, "127.0.0.1:" + p3);
        Map<String, Integer> prio = Map.of("127.0.0.1:" + p1, 100,
                "127.0.0.1:" + p2, 50, "127.0.0.1:" + p3, 10);
        n1.configureReplicaSet("rsAuthz", hosts, prio, true, null);
        n2.configureReplicaSet("rsAuthz", hosts, prio, true, null);
        n3.configureReplicaSet("rsAuthz", hosts, prio, true, null);

        start(n1, p1);
        start(n2, p2);
        start(n3, p3);
        assertTrue(poll(30_000, n1::isPrimary), "node1 must become primary");
        createUserDirect(n1, "admin", "app", "apppw",
                List.of(Map.of("role", "readWrite", "db", "appdb")));

        Morphium m1 = connectApp(p1, "appdb", "app", "apppw");
        m1.store(new UncachedObject("before-failover", 1));
        assertTrue(poll(30_000, () -> {
            try {
                return n2.getDriver().count("appdb", "uncached_object", Doc.of("counter", 1), null, null) == 1
                        && n3.getDriver().count("appdb", "uncached_object", Doc.of("counter", 1), null, null) == 1;
            } catch (Exception e) {
                return false;
            }
        }), "user data must replicate before failover");

        n1.shutdown();
        servers.remove(n1);
        assertTrue(poll(30_000, () -> n2.isPrimary() || n3.isPrimary()), "a new primary must be elected");
        PoppyDB newPrimary = n2.isPrimary() ? n2 : n3;
        int newPort = newPrimary == n2 ? p2 : p3;

        Morphium m2 = connectApp(newPort, "appdb", "app", "apppw");
        m2.store(new UncachedObject("after-failover", 2));
        assertNotNull(m2.createQueryFor(UncachedObject.class).f("counter").eq(2).get(),
                "the role must hold on the new primary");
        assertEquals(13, code(rawAs(m2, "otherdb", Doc.of("find", "c", "filter", Doc.of()))),
                "the role stays limited on the new primary");
        assertEquals(13, code(rawAs(m2, "appdb", Doc.of("createUser", "evil", "pwd", "x",
                "roles", List.of(), "$db", "appdb"))), "createUser stays denied on the new primary");
    }

    @Test
    public void storedEmptyRootRolesStillWork() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port, true, true);
        createUserDirect(srv, "admin", "root", "rootpw", List.of());
        srv.setRootUser("root", "rootpw");
        start(srv, port);

        Morphium root = connectApp(port, "anydb", "root", "rootpw");
        root.store(new UncachedObject("root-works", 1));
        assertNotNull(root.createQueryFor(UncachedObject.class).f("counter").eq(1).get());
        assertEquals(1.0, rawAs(root, "admin", Doc.of("listDatabases", 1)).get("ok"));

        List<Map<String, Object>> docs = srv.getDriver().find("admin", "system.users",
                Doc.of("_id", "admin.root"), null, null, 0, 1);
        assertFalse(docs.isEmpty());
        assertTrue(String.valueOf(docs.get(0).get("roles")).contains("root"),
                "the stored roles must now include root@admin");
    }

    @Test
    public void authorizationFalseRestoresSixBehaviourWithWarning() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port, true, false);
        createUserDirect(srv, "admin", "app", "apppw", List.of());
        start(srv, port);
        assertTrue(srv.startupWarnings().stream().anyMatch(w -> w.contains("--authorization is false")),
                "the deprecation warning must appear in startupWarnings: " + srv.startupWarnings());

        Morphium m = connectApp(port, "appdb", "app", "apppw");
        m.store(new UncachedObject("six", 1));
        assertNotNull(m.createQueryFor(UncachedObject.class).f("counter").eq(1).get());
        assertEquals(1.0, rawAs(m, "otherdb", Doc.of("insert", "c", "documents",
                List.of(Doc.of("_id", 1)))).get("ok"));
        assertNotEquals(13, code(rawAs(m, "admin", Doc.of("find", "system.users", "filter", Doc.of()))));
        assertEquals(1.0, rawAs(m, "appdb", Doc.of("createUser", "second", "pwd", "pw",
                "roles", List.of(), "$db", "appdb")).get("ok"));
    }

    private double[] measureFind(Morphium m, int ops) throws Exception {
        long start = System.nanoTime();
        for (int i = 0; i < ops; i++) {
            Map<String, Object> res = rawAs(m, "costdb", Doc.of("find", "cost",
                    "filter", Doc.of("_id", 1), "limit", 1));
            if (res.isEmpty() || Integer.valueOf(13).equals(res.get("code"))) {
                throw new IllegalStateException("find failed: " + res);
            }
        }
        return new double[]{(System.nanoTime() - start) / (double) ops / 1000.0};
    }

    private double[] measureInsert(Morphium m, int ops, AtomicInteger nextId) throws Exception {
        long start = System.nanoTime();
        for (int i = 0; i < ops; i++) {
            Map<String, Object> res = rawAs(m, "costdb", Doc.of("insert", "cost",
                    "documents", List.of(Doc.of("_id", nextId.incrementAndGet(), "v", "x"))));
            if (!Double.valueOf(1.0).equals(res.get("ok"))) {
                throw new IllegalStateException("insert failed: " + res);
            }
        }
        return new double[]{(System.nanoTime() - start) / (double) ops / 1000.0};
    }

    private static double median(double[] values) {
        double[] copy = values.clone();
        Arrays.sort(copy);
        return copy[copy.length / 2];
    }

    private static double spread(double[] values) {
        double[] copy = values.clone();
        Arrays.sort(copy);
        return copy[copy.length - 1] - copy[0];
    }

    @Test
    public void measureFindAndInsertCost() throws Exception {
        int authPort = freePort();
        int noAuthzPort = freePort();
        PoppyDB authSrv = newServer(authPort, true, true);
        PoppyDB noAuthzSrv = newServer(noAuthzPort, true, false);
        List<Object> rw = List.of(Map.of("role", "readWrite", "db", "costdb"));
        createUserDirect(authSrv, "admin", "app", "apppw", rw);
        createUserDirect(noAuthzSrv, "admin", "app", "apppw", rw);
        start(authSrv, authPort);
        start(noAuthzSrv, noAuthzPort);

        Morphium auth = connectApp(authPort, "costdb", "app", "apppw");
        Morphium noAuthz = connectApp(noAuthzPort, "costdb", "app", "apppw");
        for (Morphium m : List.of(auth, noAuthz)) {
            rawAs(m, "costdb", Doc.of("insert", "cost",
                    "documents", List.of(Doc.of("_id", 1, "v", "seed"))));
        }
        AtomicInteger seq = new AtomicInteger(1000);
        // warm-up both paths
        measureFind(auth, 50);
        measureFind(noAuthz, 50);
        measureInsert(auth, 50, seq);
        measureInsert(noAuthz, 50, seq);

        int ops = 200;
        int rounds = 7;
        double[] findAuth = new double[rounds];
        double[] findNoAuthz = new double[rounds];
        double[] insertAuth = new double[rounds];
        double[] insertNoAuthz = new double[rounds];
        for (int r = 0; r < rounds; r++) {
            boolean authFirst = r % 2 == 0;
            if (authFirst) {
                findAuth[r] = measureFind(auth, ops)[0];
                findNoAuthz[r] = measureFind(noAuthz, ops)[0];
                insertAuth[r] = measureInsert(auth, ops, seq)[0];
                insertNoAuthz[r] = measureInsert(noAuthz, ops, seq)[0];
            } else {
                findNoAuthz[r] = measureFind(noAuthz, ops)[0];
                findAuth[r] = measureFind(auth, ops)[0];
                insertNoAuthz[r] = measureInsert(noAuthz, ops, seq)[0];
                insertAuth[r] = measureInsert(auth, ops, seq)[0];
            }
        }
        System.out.printf(java.util.Locale.ROOT,
                "AUTHZ_COST find auth median=%.1fus spread=%.1fus noauthz median=%.1fus spread=%.1fus%n",
                median(findAuth), spread(findAuth), median(findNoAuthz), spread(findNoAuthz));
        System.out.printf(java.util.Locale.ROOT,
                "AUTHZ_COST insert auth median=%.1fus spread=%.1fus noauthz median=%.1fus spread=%.1fus%n",
                median(insertAuth), spread(insertAuth), median(insertNoAuthz), spread(insertNoAuthz));
    }

    @Test
    public void measureFindAndInsertCostWithFiveNestedCustomRoles() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port, true, true);
        List<Object> costPrivilege = List.of(Doc.of("resource",
                Doc.of("db", "costdb", "collection", "cost"), "actions", List.of("find", "insert")));
        createRoleDirect(srv, "costdb", "r5", costPrivilege, List.of());
        for (int i = 4; i >= 1; i--) {
            createRoleDirect(srv, "costdb", "r" + i, List.of(),
                    List.of(Doc.of("role", "r" + (i + 1), "db", "costdb")));
        }
        createUserDirect(srv, "admin", "nested", "nestedpw",
                List.of(Map.of("role", "r1", "db", "costdb")));
        createUserDirect(srv, "admin", "rw", "rwpw",
                List.of(Map.of("role", "readWrite", "db", "costdb")));
        start(srv, port);

        Morphium nested = connectApp(port, "costdb", "nested", "nestedpw");
        Morphium rw = connectApp(port, "costdb", "rw", "rwpw");
        rawAs(rw, "costdb", Doc.of("insert", "cost",
                "documents", List.of(Doc.of("_id", 1, "v", "seed"))));
        AtomicInteger seq = new AtomicInteger(5000);
        measureFind(nested, 50);
        measureFind(rw, 50);
        measureInsert(nested, 50, seq);
        measureInsert(rw, 50, seq);
        int ops = 200;
        int rounds = 7;
        double[] findNested = new double[rounds];
        double[] findRw = new double[rounds];
        double[] insertNested = new double[rounds];
        double[] insertRw = new double[rounds];
        for (int r = 0; r < rounds; r++) {
            if (r % 2 == 0) {
                findNested[r] = measureFind(nested, ops)[0];
                findRw[r] = measureFind(rw, ops)[0];
                insertNested[r] = measureInsert(nested, ops, seq)[0];
                insertRw[r] = measureInsert(rw, ops, seq)[0];
            } else {
                findRw[r] = measureFind(rw, ops)[0];
                findNested[r] = measureFind(nested, ops)[0];
                insertRw[r] = measureInsert(rw, ops, seq)[0];
                insertNested[r] = measureInsert(nested, ops, seq)[0];
            }
        }
        System.out.printf(java.util.Locale.ROOT,
                "CUSTOM_ROLE_COST find nested median=%.1fus spread=%.1fus readWrite median=%.1fus spread=%.1fus%n",
                median(findNested), spread(findNested), median(findRw), spread(findRw));
        System.out.printf(java.util.Locale.ROOT,
                "CUSTOM_ROLE_COST insert nested median=%.1fus spread=%.1fus readWrite median=%.1fus spread=%.1fus%n",
                median(insertNested), spread(insertNested), median(insertRw), spread(insertRw));
    }
}
