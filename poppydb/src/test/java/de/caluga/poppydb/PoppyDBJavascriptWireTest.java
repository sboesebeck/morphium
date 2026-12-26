package de.caluga.poppydb;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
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

    private void connect(int port) throws Exception {
        PooledDriver carrier = new PooledDriver();
        carrier.setConnectionTimeout(3000);
        connection = new SingleMongoConnection();
        connection.connect(carrier, "127.0.0.1", port);
    }

    private void seed() throws Exception {
        new InsertMongoCommand(connection).setDb("jswiredb").setColl("jswire").setDocuments(List.of(
                Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 2))).execute();
    }

    @Test
    void infiniteWhereTimesOutAndSameConnectionRecovers() throws Exception {
        int port = freePort();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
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
        int port = freePort();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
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
    void offSwitchReturnsMongodDisabledCodes() throws Exception {
        int port = freePort();
        server = new PoppyDB(port, "127.0.0.1", 100, 30);
        server.setServerSideJavascriptEnabled(false);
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
}
