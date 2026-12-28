package de.caluga.poppydb;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class PoppyDBJavascriptWireTest {
    private PoppyDB server;
    private SingleMongoConnection connection;

    @AfterEach
    void tearDown() {
        if (connection != null) {
            try {
                connection.close();
            } catch (Exception ignored) {
            }
        }
        if (server != null) {
            try {
                server.shutdown();
            } catch (Exception ignored) {
            }
        }
    }

    private static int code(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException e && e.getMongoCode() instanceof Number n) {
                return n.intValue();
            }
        }
        return -1;
    }

    /**
     * The first script of a JVM loads the JavaScript engine, which took 800 to 1000 ms on a loaded host and is not part of maxTimeMS. With the driver's default
     * of one second the client gave up before the answer came.
     */
    private static final int MAX_WAIT_MS = 20_000;

    private void connect(int port) throws Exception {
        PooledDriver carrier = new PooledDriver();
        carrier.setConnectionTimeout(3000);
        carrier.setMaxWaitTime(MAX_WAIT_MS);
        connection = new SingleMongoConnection();
        connection.connect(carrier, "127.0.0.1", port);
    }

    private void seed() throws Exception {
        new InsertMongoCommand(connection).setDb("jswiredb").setColl("jswire").setDocuments(List.of(
                Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 2))).execute();
    }

    @Test
    void infiniteWhereTimesOutAndSameConnectionRecovers() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(true);
        server.setJavascriptTimeoutMs(300);
        server.start();
        connect(port);
        seed();

        long start = System.nanoTime();
        assertThatThrownBy(() -> new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(Doc.of("$where", "while(true){}")).execute())
            .isInstanceOf(MorphiumDriverException.class)
            .satisfies(e -> assertThat(code(e)).isEqualTo(11601));
        long ms = (System.nanoTime() - start) / 1_000_000;
        assertThat(ms).isLessThan(3000L);

        List<Map<String, Object>> next = new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(Doc.of("$where", "this.a == 1")).execute();
        assertThat(next).hasSize(1);
    }

    @Test
    void scriptErrorsCarryTheirCodeForAllCommands() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(true);
        server.start();
        connect(port);
        seed();
        Map<String, Object> bad = Doc.of("$where", "throw new Error('boom')");

        assertThatThrownBy(() -> new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(bad).execute())
            .satisfies(e -> assertThat(code(e)).isEqualTo(139));
        assertThatThrownBy(() -> new CountMongoCommand(connection).setDb("jswiredb").setColl("jswire")
                .setQuery(bad).execute())
            .satisfies(e -> assertThat(code(e)).isEqualTo(139));
        assertThatThrownBy(() -> new DistinctMongoCommand(connection).setDb("jswiredb").setColl("jswire")
                .setKey("a").setQuery(bad).execute())
            .satisfies(e -> assertThat(code(e)).isEqualTo(139));
        assertThatThrownBy(() -> new FindAndModifyMongoCommand(connection).setDb("jswiredb").setColl("jswire")
                .setQuery(bad).setUpdate(Doc.of("$set", Doc.of("z", 1))).execute())
            .satisfies(e -> assertThat(code(e)).isEqualTo(139));

        Map<String, Object> del = new DeleteMongoCommand(connection).setDb("jswiredb").setColl("jswire")
                .addDelete(Doc.of("q", bad, "limit", 1)).setRaiseOnWriteErrors(false).execute();
        List<Map<String, Object>> delErr = (List<Map<String, Object>>) del.get("writeErrors");
        assertThat(delErr).isNotNull();
        assertThat(((Number) delErr.get(0).get("code")).intValue()).isEqualTo(139);

        Map<String, Object> upd = new UpdateMongoCommand(connection).setDb("jswiredb").setColl("jswire")
                .addUpdate(bad, Doc.of("$set", Doc.of("z", 1)), null, false, false, null, null, null)
                .setRaiseOnWriteErrors(false).execute();
        List<Map<String, Object>> updErr = (List<Map<String, Object>>) upd.get("writeErrors");
        assertThat(updErr).isNotNull();
        assertThat(((Number) updErr.get(0).get("code")).intValue()).isEqualTo(139);

        assertThatThrownBy(() -> new MapReduceCommand(connection).setDb("jswiredb").setColl("jswire")
                .setMap("function(){ throw new Error('boom'); }")
                .setReduce("function(k,v){return 1;}").setOutConfig(Doc.of("inline", 1)).execute())
            .satisfies(e -> assertThat(code(e)).isEqualTo(139));
    }


    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void trailingSemicolonsAnswerWithinOneSecondOverWire() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(true);
        server.start();
        connect(port);
        seed();
        String source = "function(){ return true; }" + ";".repeat(2_000_000);
        long start = System.nanoTime();
        List<Map<String, Object>> rows = new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(Doc.of("$where", source)).setMaxTimeMS(200).execute();
        long ms = (System.nanoTime() - start) / 1_000_000;
        assertThat(rows).hasSize(2);
        assertThat(ms).isLessThan(1000L);
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void configuredEmitBudgetStopsLoopWithCodedErrorOverWire() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(true);
        server.setJavascriptMaxEmitBytes(4L * 1024 * 1024);
        server.start();
        connect(port);
        seed();
        assertThatThrownBy(() -> new MapReduceCommand(connection).setDb("jswiredb").setColl("jswire")
                .setMap("function(){ for(var i=0;i<1000;i++){ emit(i, 'y'.repeat(1048576)); } }")
                .setReduce("function(k,v){return 1;}").setOutConfig(Doc.of("inline", 1)).execute())
            .isInstanceOf(MorphiumDriverException.class)
            .satisfies(e -> {
                assertThat(code(e)).isEqualTo(139);
                assertThat(e.getMessage()).contains("4194304")
                    .contains("measured")
                    .contains("--javascript-max-emit-bytes");
            });
        assertThat(new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(Doc.of("$where", "this.a == 1")).execute()).hasSize(1);
    }

    @Test
    void javascriptIsOffByDefaultWithMongodDisabledCodes() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        // no switch set: off is the default of a server
        server.start();
        connect(port);
        seed();

        assertThatThrownBy(() -> new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(Doc.of("$where", "true")).execute())
            .satisfies(e -> assertThat(code(e)).isEqualTo(6108304));
        assertThatThrownBy(() -> new MapReduceCommand(connection).setDb("jswiredb").setColl("jswire")
                .setMap("function(){emit(1,1);}").setReduce("function(k,v){return 1;}")
                .setOutConfig(Doc.of("inline", 1)).execute())
            .satisfies(e -> assertThat(code(e)).isEqualTo(31264));
    }

    private Map<String, Object> wireCommand(SingleMongoConnection c, String db, Map<String, Object> cmd) throws Exception {
        GenericCommand g = new GenericCommand(c).setDb(db).setCmdData(cmd);
        c.sendCommand(g);
        return c.readNextMessage(5000).getFirstDoc();
    }

    private SingleMongoConnection secondConnection(int port) throws Exception {
        PooledDriver carrier = new PooledDriver();
        carrier.setConnectionTimeout(3000);
        carrier.setMaxWaitTime(MAX_WAIT_MS);
        SingleMongoConnection c = new SingleMongoConnection();
        c.connect(carrier, "127.0.0.1", port);
        return c;
    }

    @Test
    void escapedPayloadsLeaveConnectionHealthyAndThreadsBounded() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(true);
        server.setJavascriptTimeoutMs(100);
        server.start();
        connect(port);
        seed();
        String payload = "return 1}); while(true){}; (function(){";
        assertThatThrownBy(() -> new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(Doc.of("$where", payload)).execute())
            .satisfies(e -> assertThat(code(e)).isIn(139, 11601));
        assertThat(new FindCommand(connection).setDb("jswiredb").setColl("jswire")
                .setFilter(Doc.of("$where", "this.a == 1")).execute()).hasSize(1);

        SingleMongoConnection c2 = secondConnection(port);
        try {
            Map<String, Object> count = new CountMongoCommand(c2).setDb("jswiredb").setColl("jswire")
                    .setQuery(Doc.of("$where", "this.a >= 1")).execute();
            assertThat(((Number) count.get("n")).intValue()).isEqualTo(2);
        } finally {
            c2.close();
        }

        SingleMongoConnection c3 = secondConnection(port);
        try {
            assertThatThrownBy(() -> new FindCommand(c3).setDb("jswiredb").setColl("jswire")
                    .setFilter(Doc.of("$where", "while(true){}")).execute())
                .satisfies(e -> assertThat(code(e)).isEqualTo(11601));
            Thread.sleep(500);
            int before = Thread.getAllStackTraces().size();
            for (int i = 0; i < 20; i++) {
                assertThatThrownBy(() -> new FindCommand(c3).setDb("jswiredb").setColl("jswire")
                        .setFilter(Doc.of("$where", "while(true){}")).execute())
                    .satisfies(e -> assertThat(code(e)).isEqualTo(11601));
            }
            int after = Thread.getAllStackTraces().size();
            assertThat(after).isLessThanOrEqualTo(before + 1);
            assertThat(new FindCommand(c3).setDb("jswiredb").setColl("jswire")
                    .setFilter(Doc.of("$where", "this.a == 2")).execute()).hasSize(1);
        } finally {
            c3.close();
        }
    }

    @Test
    void aggregateWhereIsRefusedWithCodeOverWire() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(true);
        server.start();
        connect(port);
        seed();
        List<List<Map<String, Object>>> pipelines = List.of(
                List.<Map<String, Object>>of(Doc.of("$match", Doc.of("$where", "true"))),
                List.<Map<String, Object>>of(Doc.of("$lookup", Doc.of("from", "jswire", "as", "x",
                        "pipeline", List.of(Doc.of("$match", Doc.of("$where", "true")))))),
                List.<Map<String, Object>>of(Doc.of("$changeStream", Doc.of()),
                        Doc.of("$match", Doc.of("$where", "true"))));
        for (List<Map<String, Object>> pipeline : pipelines) {
            Map<String, Object> answer = wireCommand(connection, "jswiredb",
                    Doc.of("aggregate", "jswire", "pipeline", pipeline, "cursor", Doc.of()));
            assertThat(((Number) answer.get("ok")).doubleValue()).isZero();
            assertThat(((Number) answer.get("code")).intValue()).isEqualTo(2);
            assertThat(String.valueOf(answer.get("errmsg"))).contains("$where");
            assertThat(String.valueOf(answer.get("errmsg"))).doesNotContain("InvocationTargetException");
        }
    }

    @Test
    void maxTimeMSIsHonoredForAllScriptCommandsOverWire() throws Exception {
        int port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(true);
        server.start();
        connect(port);
        seed();
        // load the engine first: the elapsed times below are those of the abort
        new FindCommand(connection).setDb("jswiredb").setColl("jswire").setFilter(Doc.of("$where", "this.a == 1")).execute();
        Map<String, Object> w = Doc.of("$where", "while(true){}");
        List<java.util.function.Function<SingleMongoConnection, Object>> cmds = List.of(
                c -> {
                    try {
                        return new FindCommand(c).setDb("jswiredb").setColl("jswire")
                                .setFilter(w).setMaxTimeMS(150).execute();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                c -> {
                    try {
                        return new CountMongoCommand(c).setDb("jswiredb").setColl("jswire")
                                .setQuery(w).setMaxTimeMS(150).execute();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                c -> {
                    try {
                        return new DistinctMongoCommand(c).setDb("jswiredb").setColl("jswire")
                                .setKey("a").setQuery(w).setMaxTimeMS(150).execute();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                c -> {
                    try {
                        return new UpdateMongoCommand(c).setDb("jswiredb").setColl("jswire")
                                .addUpdate(w, Doc.of("$set", Doc.of("z", 1)), null, false, false, null, null, null)
                                .setMaxTimeMS(150).setRaiseOnWriteErrors(false).execute();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                c -> {
                    try {
                        return new DeleteMongoCommand(c).setDb("jswiredb").setColl("jswire")
                                .addDelete(Doc.of("q", w, "limit", 1)).setMaxTimeMS(150)
                                .setRaiseOnWriteErrors(false).execute();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                c -> {
                    try {
                        return new MapReduceCommand(c).setDb("jswiredb").setColl("jswire")
                                .setMap("function(){ while(true){} }").setReduce("function(k,v){return 1}")
                                .setOutConfig(Doc.of("inline", 1)).setMaxTimeMS(150).execute();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
        int idx = 0;
        for (var cmd : cmds) {
            SingleMongoConnection c = secondConnection(port);
            try {
                long start = System.nanoTime();
                int code = -1;
                try {
                    Object res = cmd.apply(c);
                    if (res instanceof Map<?, ?> m && m.get("writeErrors") instanceof List<?> l && !l.isEmpty()
                            && l.get(0) instanceof Map<?, ?> we && we.get("code") instanceof Number n) {
                        code = n.intValue();
                    }
                } catch (RuntimeException he) {
                    if (he.getCause() instanceof MorphiumDriverException mde) {
                        code = code(mde);
                    } else {
                        throw he;
                    }
                }
                long ms = (System.nanoTime() - start) / 1_000_000;
                assertThat(code).as("command index " + idx + " elapsed=" + ms).isEqualTo(50);
                assertThat(ms).isLessThan(3000L);
                assertThat(new FindCommand(c).setDb("jswiredb").setColl("jswire")
                        .setFilter(Doc.of("$where", "this.a == 1")).execute()).hasSize(1);
            } finally {
                c.close();
            }
            idx++;
        }
    }
}
