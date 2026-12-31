package de.caluga.poppydb.netty;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression coverage for #252: the wire fast path hardcoded ordered/collation to their defaults
 * instead of reading them from the client's request, so whether a client's `ordered:false` or
 * `collation` was honoured depended on which internal dispatch path a request happened to take.
 *
 * <p>Seam test in the handler's own package - no server or sockets (see CreateIndexesFastPathTest).
 */
public class FastPathOptionsTest {

    private InMemoryDriver drv;
    private final String db = "fastpath_test";
    private final String coll = "docs";

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        if (drv != null) {
            drv.close();
        }
    }

    private MongoCommandHandler handler() {
        return new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1),
                "localhost", 17017, "rs0", List.of("localhost:17017"), true, "localhost:17017",
                0, () -> null);
    }

    private int countAll() throws Exception {
        FindCommand fnd = new FindCommand(drv).setDb(db).setColl(coll);
        fnd.setFilter(Doc.of());
        List<Map<String, Object>> res = fnd.execute();
        fnd.releaseConnection();
        return res.size();
    }

    @Test
    public void insertDirect_honoursOrderedFalse() throws Exception {
        MorphiumId dup = new MorphiumId();
        // Seed the duplicate so the SECOND document of the batch collides.
        List<Map<String, Object>> seed = new ArrayList<>();
        seed.add(Doc.of("_id", dup, "n", 0));
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();

        List<Map<String, Object>> batch = List.of(
            Doc.of("_id", new MorphiumId(), "n", 1),
            Doc.of("_id", dup, "n", 2),                 // duplicate key -> error
            Doc.of("_id", new MorphiumId(), "n", 3));

        handler().processInsertDirect(Doc.of(
            "$db", db, "insert", coll, "documents", batch, "ordered", false));

        // ordered:false must continue past the failing document, so n=1 AND n=3 land (plus the seed).
        assertEquals(3, countAll(),
            "ordered:false must continue past the duplicate and still insert the last document");
    }

    @Test
    public void countDirect_honoursCollation() throws Exception {
        List<Map<String, Object>> seed = new ArrayList<>();
        seed.add(Doc.of("_id", new MorphiumId(), "name", "hello"));
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();

        Map<String, Object> withoutCollation = handler().processCountDirect(Doc.of(
            "$db", db, "count", coll, "query", Doc.of("name", "HELLO")));
        assertEquals(0, ((Number) withoutCollation.get("n")).intValue(),
            "without a collation the comparison is case sensitive");

        Map<String, Object> withCollation = handler().processCountDirect(Doc.of(
            "$db", db, "count", coll, "query", Doc.of("name", "HELLO"),
            "collation", Doc.of("locale", "en", "strength", 1)));
        assertEquals(1, ((Number) withCollation.get("n")).intValue(),
            "a case-insensitive collation from the request must be honoured by the fast path");
    }

    @Test
    public void updateDirect_honoursArrayFilters() throws Exception {
        MorphiumId id = new MorphiumId();
        List<Map<String, Object>> seed = new ArrayList<>();
        seed.add(Doc.of("_id", id, "grades", new ArrayList<>(List.of(85, 92, 90))));
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();

        Map<String, Object> answer = handler().processUpdateDirect(Doc.of(
            "$db", db, "update", coll,
            "updates", List.of(Doc.of(
                "q", Doc.of("_id", id),
                "u", Doc.of("$set", Doc.of("grades.$[elem]", 100)),
                "arrayFilters", List.of(Doc.of("elem", Doc.of("$gte", 90)))))));

        assertNull(answer.get("writeErrors"), "arrayFilters from the request must not produce write errors");
        FindCommand fnd = new FindCommand(drv).setDb(db).setColl(coll);
        fnd.setFilter(Doc.of("_id", id));
        List<Map<String, Object>> res = fnd.execute();
        fnd.releaseConnection();
        assertEquals(List.of(85, 100, 100), res.get(0).get("grades"),
            "arrayFilters from the request must be passed through the fast path to the driver");
    }

    // MOR-069: a rejected statement keeps the code of the driver, and an ordered update stops at the first error

    private MorphiumId seedForUpdate() throws Exception {
        MorphiumId id = new MorphiumId();
        List<Map<String, Object>> seed = new ArrayList<>();
        seed.add(Doc.of("_id", id, "n", 1, "label", "a"));
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();
        return id;
    }

    private Map<String, Object> labelOf(MorphiumId id) throws Exception {
        FindCommand fnd = new FindCommand(drv).setDb(db).setColl(coll);
        fnd.setFilter(Doc.of("_id", id));
        List<Map<String, Object>> res = fnd.execute();
        fnd.releaseConnection();
        return res.get(0);
    }

    /** a statement that the driver rejects: _id is immutable (mongod: code 66) */
    private Map<String, Object> rejected(MorphiumId id) {
        return Doc.of("q", Doc.of("_id", id), "u", Doc.of("$set", Doc.of("_id", new MorphiumId())));
    }

    private Map<String, Object> accepted(MorphiumId id) {
        return Doc.of("q", Doc.of("_id", id), "u", Doc.of("$set", Doc.of("label", "b")));
    }

    /** #590: the sort of a statement picks the document of a single update; it was dropped */
    @Test
    public void updateDirect_sortPicksTheDocument() throws Exception {
        MorphiumId first = new MorphiumId();
        MorphiumId last = new MorphiumId();
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv).setDb(db).setColl(coll)
            .setDocuments(new ArrayList<>(List.of(Doc.of("_id", first, "n", 1, "label", "a"), Doc.of("_id", last, "n", 2, "label", "a")))).execute();

        Map<String, Object> answer = handler().processUpdateDirect(Doc.of(
            "$db", db, "update", coll,
            "updates", List.of(Doc.of("q", Doc.of("label", "a"), "u", Doc.of("$set", Doc.of("label", "b")), "sort", Doc.of("n", -1)))));

        assertEquals(1, ((Number) answer.get("n")).intValue());
        assertEquals("a", labelOf(first).get("label"));
        assertEquals("b", labelOf(last).get("label"));
    }

    @Test
    public void updateDirect_sortWithMultiFailsTheCommand() throws Exception {
        MorphiumId id = seedForUpdate();

        Map<String, Object> answer = handler().processUpdateDirect(Doc.of(
            "$db", db, "update", coll,
            "updates", List.of(Doc.of("q", Doc.of("_id", id), "u", Doc.of("$set", Doc.of("label", "b")), "multi", true, "sort", Doc.of("n", 1)))));

        assertEquals(0.0, answer.get("ok"));
        assertEquals(9, answer.get("code"));
        assertEquals("a", labelOf(id).get("label"));
    }

    @Test
    public void updateDirect_rejectionKeepsTheCodeOfTheDriver() throws Exception {
        MorphiumId id = seedForUpdate();

        Map<String, Object> answer = handler().processUpdateDirect(Doc.of(
            "$db", db, "update", coll, "updates", List.of(rejected(id))));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> we = (List<Map<String, Object>>) answer.get("writeErrors");
        assertNotNull(we, "the statement is rejected");
        assertEquals(66, ((Number) we.get(0).get("code")).intValue(), "the code of the driver, not a duplicate key (11000): " + we);
        assertEquals(0, ((Number) we.get(0).get("index")).intValue());
    }

    @Test
    public void updateDirect_orderedStopsAtTheFirstRejectedStatement() throws Exception {
        MorphiumId id = seedForUpdate();

        Map<String, Object> answer = handler().processUpdateDirect(Doc.of(
            "$db", db, "update", coll, "updates", List.of(rejected(id), accepted(id))));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> we = (List<Map<String, Object>>) answer.get("writeErrors");
        assertEquals(1, we.size(), "only the first error is reported: " + we);
        assertEquals("a", labelOf(id).get("label"), "the statement behind the error is not applied (ordered is the default)");
    }

    @Test
    public void updateDirect_unorderedGoesOnAfterARejectedStatement() throws Exception {
        MorphiumId id = seedForUpdate();

        Map<String, Object> answer = handler().processUpdateDirect(Doc.of(
            "$db", db, "update", coll, "ordered", false, "updates", List.of(rejected(id), accepted(id))));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> we = (List<Map<String, Object>>) answer.get("writeErrors");
        assertEquals(1, we.size(), "only the first statement is rejected: " + we);
        assertEquals("b", labelOf(id).get("label"), "ordered:false goes on with the statement behind the error");
        assertEquals(1, ((Number) answer.get("nModified")).intValue());
    }

    @Test
    public void updateDirect_failureWithoutACodeIsABadValueNotADuplicateKey() throws Exception {
        MorphiumId id = new MorphiumId();
        List<Map<String, Object>> seed = new ArrayList<>();
        seed.add(Doc.of("_id", id, "label", "not a list"));
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();

        Map<String, Object> answer = handler().processUpdateDirect(Doc.of(
            "$db", db, "update", coll,
            "updates", List.of(Doc.of("q", Doc.of("_id", id), "u", Doc.of("$pullAll", Doc.of("label", List.of("x")))))));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> we = (List<Map<String, Object>>) answer.get("writeErrors");
        assertNotNull(we, "$pullAll on a string is rejected");
        assertEquals(2, ((Number) we.get(0).get("code")).intValue(), "BadValue, as mongod: " + we);
    }

    // MOR-070: a delete that the driver rejects is answered with writeErrors, not with ok and the count of what was deleted

    @Test
    public void deleteDirect_rejectedQueryIsAWriteError() throws Exception {
        seedForUpdate();

        Map<String, Object> answer = handler().processDeleteDirect(Doc.of(
            "$db", db, "delete", coll, "deletes", List.of(Doc.of("q", Doc.of("n", Doc.of("$bogus", 1)), "limit", 0))));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> we = (List<Map<String, Object>>) answer.get("writeErrors");
        assertNotNull(we, "the delete is rejected and the answer says so: " + answer);
        assertEquals(0, ((Number) we.get(0).get("index")).intValue());
        assertEquals(2, ((Number) we.get(0).get("code")).intValue(), "BadValue, like mongod: " + we);
        assertEquals(0, ((Number) answer.get("n")).intValue());
        assertEquals(1, countAll(), "nothing was deleted");
    }

    @Test
    public void deleteDirect_orderedStopsAtTheFirstRejectedStatementUnorderedGoesOn() throws Exception {
        MorphiumId id = seedForUpdate();
        Map<String, Object> bad = Doc.of("q", Doc.of("n", Doc.of("$bogus", 1)), "limit", 0);
        Map<String, Object> good = Doc.of("q", Doc.of("_id", id), "limit", 0);

        Map<String, Object> ordered = handler().processDeleteDirect(Doc.of("$db", db, "delete", coll, "deletes", List.of(bad, good)));
        assertNotNull(ordered.get("writeErrors"));
        assertEquals(1, countAll(), "ordered: the statement behind the error is not run");

        Map<String, Object> unordered = handler().processDeleteDirect(Doc.of("$db", db, "delete", coll, "ordered", false, "deletes", List.of(bad, good)));
        assertNotNull(unordered.get("writeErrors"));
        assertEquals(1, ((Number) unordered.get("n")).intValue(), "unordered: the good statement was run");
        assertEquals(0, countAll());
    }

    @Test
    public void deleteDirect_aSuccessfulDeleteStillAnswersTheCount() throws Exception {
        MorphiumId id = seedForUpdate();

        Map<String, Object> answer = handler().processDeleteDirect(Doc.of("$db", db, "delete", coll, "deletes", List.of(Doc.of("q", Doc.of("_id", id), "limit", 1))));

        assertNull(answer.get("writeErrors"));
        assertEquals(1, ((Number) answer.get("n")).intValue());
    }

    @Test
    public void insertDirect_orderedStopReportsActualInsertCount() throws Exception {
        MorphiumId x = new MorphiumId();
        List<Map<String, Object>> batch = List.of(
            Doc.of("_id", x, "n", 0),
            Doc.of("_id", new MorphiumId(), "n", 1),
            Doc.of("_id", x, "n", 2),               // intra-batch duplicate -> ordered stop
            Doc.of("_id", new MorphiumId(), "n", 3));

        Map<String, Object> answer = handler().processInsertDirect(Doc.of(
            "$db", db, "insert", coll, "documents", batch, "ordered", true));

        assertEquals(2, countAll(), "ordered stops at the duplicate: only docs 0 and 1 are inserted");
        assertEquals(2, ((Number) answer.get("n")).intValue(),
            "n must count actually inserted documents - the never-attempted tail after an ordered stop is not inserted");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> we = (List<Map<String, Object>>) answer.get("writeErrors");
        assertEquals(2, ((Number) we.get(0).get("index")).intValue());
    }

    @Test
    public void findDirect_honoursCollation() throws Exception {
        List<Map<String, Object>> seed = new ArrayList<>();
        seed.add(Doc.of("_id", new MorphiumId(), "name", "hello"));
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();

        Map<String, Object> answer = handler().processFindDirect(null, Doc.of(
            "$db", db, "find", coll, "filter", Doc.of("name", "HELLO"),
            "collation", Doc.of("locale", "en", "strength", 1)), 1);

        @SuppressWarnings("unchecked")
        Map<String, Object> cursor = (Map<String, Object>) answer.get("cursor");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> firstBatch = (List<Map<String, Object>>) cursor.get("firstBatch");
        assertEquals(1, firstBatch.size(),
            "a case-insensitive collation from the request must be honoured by the find fast path");
    }

    @Test
    public void findCursorRefill_keepsCollation() throws Exception {
        List<Map<String, Object>> seed = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            seed.add(Doc.of("_id", new MorphiumId(), "name", "hello", "n", i));
        }
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();

        FindCursorRegistry.FindCursorState state = new FindCursorRegistry.FindCursorState(
            db, coll, Doc.of("name", "HELLO"), null, null,
            Doc.of("locale", "en", "strength", 1),
            new ArrayList<>(), 2, 0, false, 0);
        handler().refillFindCursorWindow(state);

        assertEquals(5, state.remaining.size(),
            "a getMore refill must re-execute the query with the original collation, not without it");
    }

    @Test
    public void deleteDirect_honoursCollation() throws Exception {
        List<Map<String, Object>> seed = new ArrayList<>();
        seed.add(Doc.of("_id", new MorphiumId(), "name", "hello"));
        new de.caluga.morphium.driver.commands.InsertMongoCommand(drv)
            .setDb(db).setColl(coll).setDocuments(seed).execute();

        handler().processDeleteDirect(Doc.of(
            "$db", db, "delete", coll,
            "deletes", List.of(Doc.of("q", Doc.of("name", "HELLO"), "limit", 0,
                "collation", Doc.of("locale", "en", "strength", 1)))));

        assertEquals(0, countAll(), "a case-insensitive collation must let the delete match");
    }

    /** A failure of the engine without a code is not a duplicate key. */
    @Test
    public void anUncodedInsertFailureIsNotReportedAsDuplicateKey() {
        InMemoryDriver failing = new InMemoryDriver() {
            @Override
            public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objs,
                    Map<String, Object> wc, boolean ordered) throws MorphiumDriverException {
                throw new MorphiumDriverException("the engine failed", null);
            }
        };
        failing.connect();

        try {
            MongoCommandHandler handler = new MongoCommandHandler(failing, null, null, null, new AtomicInteger(1),
                    "localhost", 17017, "rs0", List.of("localhost:17017"), true, "localhost:17017", 0, () -> null);
            assertThatThrownBy(() -> handler.processInsertDirect(Doc.of("$db", "db", "insert", "c",
                    "documents", List.of(Doc.of("_id", 1)))))
                    .isInstanceOf(MorphiumDriverException.class).hasMessageContaining("the engine failed");
        } finally {
            failing.close();
        }
    }
}
