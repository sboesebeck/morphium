package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.election.ElectionConfig;

/** #630: the validation rule of a collection reaches every node, a new primary enforces it, a secondary applies what the primary accepted */
public class CollectionValidatorReplicationTest {

    private static final String DB = "validatorrs";
    private static final Doc RULE = Doc.of("a", Doc.of("$gte", 0));

    private final List<PoppyDB> nodes = new ArrayList<>();
    private final AtomicInteger messageIds = new AtomicInteger(1);

    @AfterEach
    public void tearDown() {
        nodes.forEach(PoppyDB::shutdown);
    }

    private PoppyDB start(int port, List<String> hosts, Map<String, Integer> priorities) throws Exception {
        PoppyDB node = new PoppyDB(port, "localhost", 10, 1);
        node.configureReplicaSet("rsValidator", hosts, priorities, true, new ElectionConfig().setPriorityTakeoverEnabled(false));
        nodes.add(node);
        node.start();
        await("node listens", () -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        });
        return node;
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;

        while (!condition.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < deadline, what);
            Thread.sleep(50);
        }
    }

    private Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(15_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(messageIds.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            Map<String, Object> answer = ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
            assertEquals(1.0, answer.get("ok"), String.valueOf(answer));
            return answer;
        }
    }

    private Map<String, Object> insert(int port, String coll, Object id, int a, boolean bypass) throws Exception {
        return command(port, Doc.of("insert", coll, "documents", List.of(Doc.of("_id", id, "a", a)), "bypassDocumentValidation", bypass, "$db", DB));
    }

    private static long count(PoppyDB node, String coll) {
        try {
            return node.getDriver().find(DB, coll, Doc.of(), null, null, 0, 0).size();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static boolean synced(PoppyDB node) {
        return node.getStats().get("replication") instanceof Map<?, ?> stats && Boolean.TRUE.equals(stats.get("initialSyncComplete"));
    }

    private void refused(int port, String coll) throws Exception {
        Map<String, Object> answer = insert(port, coll, "refused", -1, false);
        assertEquals(121, ((Number) ((Map<?, ?>) ((List<?>) answer.get("writeErrors")).get(0)).get("code")).intValue(), coll);
    }

    @Test
    public void everyNodeHasTheRule() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        int port3 = TestPorts.next();
        var hosts = List.of("localhost:" + port1, "localhost:" + port2, "localhost:" + port3);
        var priorities = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100, "localhost:" + port3, 10);
        PoppyDB primary = start(port1, hosts, priorities);
        PoppyDB secondary = start(port2, hosts, priorities);
        await("primary", primary::isPrimary);
        await("secondary synced", () -> synced(secondary));

        // created while the secondary follows: the create event
        command(port1, Doc.of("create", "live", "validator", RULE, "$db", DB));
        command(port1, Doc.of("create", "moderate", "validator", RULE, "validationLevel", "moderate", "$db", DB));
        command(port1, Doc.of("create", "empty", "validator", RULE, "$db", DB));
        insert(port1, "live", 1, 1, false);
        // what the primary accepted past the rule, a secondary applies
        insert(port1, "live", 2, -2, true);
        insert(port1, "moderate", 1, -1, true);
        command(port1, Doc.of("update", "moderate", "updates", List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("x", 1)))), "$db", DB));
        await("secondary has the documents", () -> count(secondary, "live") == 2 && count(secondary, "moderate") == 1);
        await("secondary has the rules", () -> secondary.getDriver().hasValidator(DB, "live") && secondary.getDriver().hasValidator(DB, "empty"));

        // joins late: initial sync, also of the empty collection
        PoppyDB late = start(port3, hosts, priorities);
        await("late synced", () -> synced(late) && count(late, "live") == 2);
        await("late has the rules", () -> late.getDriver().hasValidator(DB, "live") && late.getDriver().hasValidator(DB, "empty")
                                          && late.getDriver().hasValidator(DB, "moderate"));

        // collMod reaches the followers as a modify event
        command(port1, Doc.of("create", "changed", "$db", DB));
        command(port1, Doc.of("collMod", "changed", "validator", RULE, "$db", DB));
        await("followers have the changed rule", () -> secondary.getDriver().hasValidator(DB, "changed") && late.getDriver().hasValidator(DB, "changed"));

        primary.shutdown();
        nodes.remove(primary);
        await("new primary", () -> secondary.isPrimary() || late.isPrimary());
        int port = secondary.isPrimary() ? port2 : port3;

        for (String coll : new String[] {"live", "empty", "moderate", "changed"}) {
            refused(port, coll);
        }

        // a drop takes the rule away on the follower too
        command(port, Doc.of("drop", "live", "$db", DB));
        PoppyDB follower = secondary.isPrimary() ? late : secondary;
        await("follower dropped the rule", () -> !follower.getDriver().hasValidator(DB, "live"));
    }
}
