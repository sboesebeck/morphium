package de.caluga.test.morphium.driver;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.ConnectionMock;
import de.caluga.test.DriverMock;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * #293 phase 1 rewrote the lost-reply contract (issue #359's reconciliation is gone with the
 * at-least-once retry it existed for): a write whose reply is lost is NOT re-sent - the write
 * may or may not have been applied, so the caller gets
 * {@link MorphiumWriteStateUnknownException} and reconciles itself. A duplicate key answer on
 * a first attempt is, as before, a real error and surfaces.
 *
 * Purely in-memory, no MongoDB required.
 */
@Tag("inmemory")
class InsertRetryDuplicateKeyTest {

    /** Connection that answers a scripted sequence; a null entry means "reply lost". */
    static class ScriptedConnection extends ConnectionMock {
        private final Deque<Map<String, Object>> answers = new ArrayDeque<>();
        private final boolean[] hasAnswer;
        private int read = 0;
        private int send = 0;
        private MorphiumDriver driver;

        ScriptedConnection(List<Map<String, Object>> scripted) {
            hasAnswer = new boolean[scripted.size()];
            for (int i = 0; i < scripted.size(); i++) {
                hasAnswer[i] = scripted.get(i) != null;
                if (scripted.get(i) != null) {
                    answers.add(scripted.get(i));
                }
            }
        }

        void setDriverMock(MorphiumDriver d) {
            this.driver = d;
        }

        @Override
        public boolean isConnected() {
            return true;
        }

        @Override
        public String getConnectedTo() {
            return "localhost:27017";
        }

        @Override
        public int sendCommand(de.caluga.morphium.driver.commands.MongoCommand cmd) {
            send++;
            return send;
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) {
            int idx = read++;
            return idx < hasAnswer.length && hasAnswer[idx] ? answers.poll() : null;
        }

        @Override
        public MorphiumDriver getDriver() {
            return driver;
        }

        int getReadCallCount() {
            return read;
        }

        int getSendCallCount() {
            return send;
        }
    }

    static class FastDriverMock extends DriverMock {
        private final MongoConnection con;

        FastDriverMock(MongoConnection con) {
            this.con = con;
        }

        @Override
        public int getSleepBetweenErrorRetries() {
            return 1;
        }

        @Override
        public int getRetriesOnNetworkError() {
            return 1;
        }

        @Override
        public MongoConnection getPrimaryConnection(de.caluga.morphium.driver.WriteConcern wc) {
            return con;
        }
    }

    private static Map<String, Object> duplicateKeyAnswer(Map<String, Object> keyPattern, Map<String, Object> keyValue,
            String errmsg) {
        return Doc.of("ok", 1.0, "n", 0, "writeErrors",
                List.of(Doc.of("index", 0, "code", 11000, "keyPattern", keyPattern, "keyValue", keyValue,
                        "errmsg", errmsg)));
    }

    private static InsertMongoCommand insertOf(ScriptedConnection con, Map<String, Object> doc) {
        FastDriverMock drv = new FastDriverMock(con);
        con.setDriverMock(drv);
        return new InsertMongoCommand(con).setDocuments(List.of(doc)).setDb("test_db").setColl("test_coll");
    }

    /**
     * #293 phase 1, decision 5: the first attempt committed but its reply was lost. The old
     * behaviour re-sent the insert (at-least-once) and reconciled the resulting own-_id
     * duplicate. Phase 1 must NOT re-send: the outcome is unknown, the caller gets
     * MorphiumWriteStateUnknownException and exactly one insert was sent.
     */
    @Test
    void lostReplyOnInsertThrowsWriteStateUnknownAndIsNotResent() {
        MorphiumId id = new MorphiumId();
        Map<String, Object> doc = Doc.of("_id", id, "value", "v");
        ScriptedConnection con = new ScriptedConnection(java.util.Arrays.asList(
                null,
                duplicateKeyAnswer(Doc.of("_id", 1), Doc.of("_id", id),
                        "E11000 duplicate key error collection: test_db.test_coll index: _id_ dup key: { _id: ObjectId('"
                                + id + "') }")));

        MorphiumWriteStateUnknownException thrown = assertThrows(MorphiumWriteStateUnknownException.class,
                () -> insertOf(con, doc).execute());

        assertEquals(1, con.getSendCallCount(),
                "the write must not be re-sent after a lost reply (#293 phase 1: no blind retry)");
        assertEquals(1, con.getReadCallCount(), "the lost reply must not lead to a second attempt");
        assertTrue(thrown.getMessage().contains("state unknown"), thrown.getMessage());
        assertEquals("insert", thrown.getCommandName());
        assertEquals("test_db.test_coll", thrown.getNamespace());
    }

    /** A duplicate key answer on the first attempt is a real error and still surfaces. */
    @Test
    void firstAttemptDuplicateIdStaysAnError() {
        MorphiumId id = new MorphiumId();
        Map<String, Object> doc = Doc.of("_id", id, "value", "v");
        ScriptedConnection con = new ScriptedConnection(List.of(
                duplicateKeyAnswer(Doc.of("_id", 1), Doc.of("_id", id),
                        "E11000 duplicate key error collection: test_db.test_coll index: _id_ dup key: { _id: ObjectId('"
                                + id + "') }")));

        MorphiumDriverException thrown = assertThrows(MorphiumDriverException.class, () -> insertOf(con, doc).execute());
        assertTrue(thrown.getMessage().contains("11000"), "a first-attempt duplicate _id is a real error");
        assertEquals(1, con.getReadCallCount(), "no retry involved");
    }

    /** A collision on another unique index is a genuine conflict - nothing is retried. */
    @Test
    void duplicateKeyOnAnotherUniqueIndexIsAnError() {
        MorphiumId id = new MorphiumId();
        Map<String, Object> doc = Doc.of("_id", id, "email", "a@b.c");
        ScriptedConnection con = new ScriptedConnection(List.of(
                duplicateKeyAnswer(Doc.of("email", 1), Doc.of("email", "a@b.c"),
                        "E11000 duplicate key error collection: test_db.test_coll index: email_1 dup key: { email: \"a@b.c\" }")));

        MorphiumDriverException thrown = assertThrows(MorphiumDriverException.class, () -> insertOf(con, doc).execute());
        assertTrue(thrown.getMessage().contains("11000"), "the duplicate key error must still surface");
        assertEquals(1, con.getSendCallCount());
    }

    /** A batch with a genuine validation failure names that failure (no lost reply involved). */
    @Test
    void batchWithValidationFailureSurfacesIt() {
        MorphiumId id1 = new MorphiumId();
        MorphiumId id2 = new MorphiumId();
        ScriptedConnection con = new ScriptedConnection(List.of(
                Doc.of("ok", 1.0, "n", 0, "writeErrors", List.of(
                        Doc.of("index", 1, "code", 121, "errmsg", "Document failed validation")))));
        FastDriverMock drv = new FastDriverMock(con);
        con.setDriverMock(drv);
        InsertMongoCommand cmd = new InsertMongoCommand(con)
                .setDocuments(List.of(Doc.of("_id", id1, "value", "a"), Doc.of("_id", id2, "value", "b")))
                .setDb("test_db").setColl("test_coll").setOrdered(false);

        MorphiumDriverException thrown = assertThrows(MorphiumDriverException.class, cmd::execute);
        assertTrue(thrown.getMessage().contains("121"), "the validation failure must still surface");
        assertEquals(1, thrown.getWriteErrors().size());
        assertEquals(1, con.getSendCallCount());
    }
}
