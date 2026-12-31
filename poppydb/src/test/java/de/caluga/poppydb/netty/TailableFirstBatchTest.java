package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.wireprotocol.OpMsg;

/** #680: the first batch of a tailable cursor honours batchSize and the reply size, the rest comes with the getMores */
public class TailableFirstBatchTest extends TransactionWireTestBase {

    // the base class seeds its own collection
    private static final String TAILED = "tailed";

    @BeforeEach
    public void asAServerDoesIt() {
        drv.setServerMode(true);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> cursorOf(Map<String, Object> command) {
        command.put("$db", DB);
        Map<String, Object> answer = send(one, command);
        assertOk(answer);
        return (Map<String, Object>) answer.get("cursor");
    }

    private Map<String, Object> find(Object... options) {
        Map<String, Object> command = Doc.of("find", TAILED, "tailable", true);

        for (int i = 0; i < options.length; i += 2) {
            command.put((String) options[i], options[i + 1]);
        }

        return cursorOf(command);
    }

    private Map<String, Object> getMore(Map<String, Object> cursor, int batchSize) {
        Map<String, Object> command = Doc.of("getMore", cursor.get("id"), "collection", TAILED, "maxTimeMS", 50);

        if (batchSize >= 0) {
            command.put("batchSize", batchSize);
        }

        return cursorOf(command);
    }

    /** a getMore with nothing to deliver is answered when its wait is over */
    @SuppressWarnings("unchecked")
    private Map<String, Object> waitingGetMore(Map<String, Object> cursor) throws InterruptedException {
        OpMsg msg = new OpMsg();
        msg.setMessageId(requestIds.incrementAndGet());
        msg.setFirstDoc(Doc.of("getMore", cursor.get("id"), "collection", TAILED, "$db", DB, "maxTimeMS", 20));
        one.writeInbound(msg);
        long deadline = System.currentTimeMillis() + 5000;
        OpMsg reply = null;

        while (reply == null && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
            one.runPendingTasks();
            reply = one.readOutbound();
        }

        assertOk(reply.getFirstDoc());
        return (Map<String, Object>) reply.getFirstDoc().get("cursor");
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> batch(Map<String, Object> cursor) {
        return (List<Map<String, Object>>) cursor.getOrDefault("firstBatch", cursor.get("nextBatch"));
    }

    private static List<Integer> ids(Map<String, Object> cursor) {
        return batch(cursor).stream().map(d -> ((Number) d.get("_id")).intValue()).toList();
    }

    private static List<Integer> range(int from, int to) {
        return IntStream.range(from, to).boxed().toList();
    }

    private void insert(int from, int to) {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = from; i < to; i++) {
            docs.add(Doc.of("_id", i));
        }

        assertOk(send(two, Doc.of("insert", TAILED, "$db", DB, "documents", docs)));
    }

    @Test
    public void theFirstBatchHasAtMost101DocumentsAndTheRestComesBeforeLaterInserts() {
        insert(0, 250);
        Map<String, Object> cursor = find();
        assertEquals(range(0, 101), ids(cursor));
        insert(250, 252);
        assertEquals(range(101, 201), ids(getMore(cursor, -1)), "a getMore without batchSize takes 100");
        assertEquals(range(201, 252), ids(getMore(cursor, 0)), "batchSize 0 of a getMore is the default");
        insert(252, 253);
        assertEquals(range(252, 253), ids(getMore(cursor, -1)));
    }

    @Test
    public void theBatchSizeOfTheFindIsHonoured() {
        insert(0, 25);
        Map<String, Object> cursor = find("batchSize", 10);
        assertEquals(range(0, 10), ids(cursor));
        assertEquals(range(10, 17), ids(getMore(cursor, 7)));
        assertEquals(range(17, 25), ids(getMore(cursor, -1)));
    }

    @Test
    public void batchSizeZeroGivesAnEmptyFirstBatch() {
        insert(0, 5);
        Map<String, Object> cursor = find("batchSize", 0);
        assertEquals(List.of(), ids(cursor));
        assertEquals(range(0, 5), ids(getMore(cursor, -1)));
    }

    @Test
    public void noBatchIsLargerThanTheMaximumBsonSize() {
        String big = "x".repeat(1024 * 1024);

        for (int i = 0; i < 20; i++) {
            assertOk(send(two, Doc.of("insert", TAILED, "$db", DB, "documents", List.of(Doc.of("_id", i, "v", big)))));
        }

        Map<String, Object> cursor = find();
        List<Integer> seen = new ArrayList<>();

        while (seen.size() < 20) {
            List<Map<String, Object>> batch = batch(cursor);
            assertTrue(!batch.isEmpty(), "got " + seen);
            assertTrue(batch.stream().mapToLong(BsonEncoder::documentSizeOrZero).sum() <= 16 * 1024 * 1024, "batch of " + batch.size());
            seen.addAll(ids(cursor));

            if (seen.size() < 20) {
                cursor.putAll(getMore(cursor, -1));
                cursor.remove("firstBatch");
            }
        }

        assertEquals(range(0, 20), seen);
    }

    @Test
    public void aLargeResultDoesNotCountAgainstTheLimitOfUnreadDocuments() {
        insert(0, 10_500);
        Map<String, Object> cursor = find();
        insert(10_500, 10_501);
        List<Integer> seen = new ArrayList<>(ids(cursor));

        while (seen.size() < 10_501) {
            List<Integer> next = ids(getMore(cursor, 1000));
            assertTrue(!next.isEmpty(), "stopped at " + seen.size());
            seen.addAll(next);
        }

        assertEquals(range(0, 10_501), seen);
    }

    @Test
    public void theLimitCutsTheResultOfTheFind() throws InterruptedException {
        insert(0, 10);
        Map<String, Object> cursor = find("limit", 5, "batchSize", 2);
        assertEquals(range(0, 2), ids(cursor));
        assertEquals(range(2, 5), ids(getMore(cursor, -1)));
        assertEquals(List.of(), ids(waitingGetMore(cursor)));
    }

    @Test
    public void singleBatchIsRefused() {
        insert(0, 2);
        Map<String, Object> answer = send(one, Doc.of("find", TAILED, "$db", DB, "tailable", true, "singleBatch", true));
        assertError(2, null, answer);
        assertTrue(String.valueOf(answer.get("errmsg")).contains("cannot use tailable option with the 'singleBatch' option"),
                String.valueOf(answer));
    }
}
