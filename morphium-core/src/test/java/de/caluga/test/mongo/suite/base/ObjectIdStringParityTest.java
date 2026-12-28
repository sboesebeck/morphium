package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * GH-401 / GH-604: a String never equals an ObjectId, as on MongoDB. Every test stores an ObjectId and the String of its
 * 24 hex digits, in both insertion orders, and asks that each operation reaches exactly the value of its own type. The
 * expectations are the answers of MongoDB.
 */
@Tag("core")
public class ObjectIdStringParityTest extends MultiDriverTestBase {

    private static final String COLL = "oid_string_parity";
    private static final String TARGET = "oid_string_parity_target";
    private static final String HEX = "5f0000000000000000000001";
    private static final ObjectId OID = new ObjectId(HEX);
    private static final List<Object> IDS = List.of(OID, HEX, new MorphiumId(HEX));

    private interface Command<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T with(Morphium m, Command<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static void drop(Morphium m, String coll) throws Exception {
        with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(coll).execute());
    }

    private static void insert(Morphium m, String coll, Map<String, Object> doc) throws Exception {
        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(doc)).execute());
    }

    /** the two documents, "oid" holds the ObjectId and "str" the String, in _id, f and l */
    private static void fill(Morphium m, boolean oidFirst, boolean indexed) throws Exception {
        drop(m, COLL);

        if (indexed) {
            for (String field : List.of("f", "l")) {
                with(m, con -> new CreateIndexesCommand(con).addIndex(Doc.of(field, 1), Doc.of("name", field + "_1")).setDb(m.getDatabase()).setColl(COLL).execute());
            }
        }

        Map<String, Object> oid = Doc.of("_id", OID, "t", "oid", "f", OID, "l", List.of(OID));
        Map<String, Object> str = Doc.of("_id", HEX, "t", "str", "f", HEX, "l", List.of(HEX));
        insert(m, COLL, oidFirst ? oid : str);
        insert(m, COLL, oidFirst ? str : oid);
    }

    private static List<String> find(Morphium m, String coll, Map<String, Object> filter) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(filter).execute())
               .stream().map(d -> String.valueOf(d.get("t"))).sorted().collect(Collectors.toList());
    }

    private static List<Map<String, Object>> all(Morphium m, String coll) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(Doc.of()).setSort(Doc.of("t", 1)).execute());
    }

    private static List<Object> values(Morphium m, String coll, String field) throws Exception {
        return all(m, coll).stream().map(d -> d.get(field)).collect(Collectors.toList());
    }

    private static String own(Object id) {
        return id instanceof String ? "str" : "oid";
    }

    private static List<String> others(Object id) {
        return List.of(id instanceof String ? "oid" : "str");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void queryOperatorsMatchOnlyTheirOwnType(Morphium m) throws Exception {
        try (m) {
            for (boolean indexed : new boolean[] {false, true}) {
                for (boolean oidFirst : new boolean[] {false, true}) {
                    fill(m, oidFirst, indexed);

                    for (String k : List.of("_id", "f", "l")) {
                        for (Object v : IDS) {
                            String how = k + " " + v.getClass().getSimpleName() + " oidFirst=" + oidFirst + " indexed=" + indexed;
                            List<String> mine = List.of(own(v));
                            assertEquals(mine, find(m, COLL, Doc.of(k, v)), "literal " + how);
                            assertEquals(mine, find(m, COLL, Doc.of(k, Doc.of("$eq", v))), "$eq " + how);
                            assertEquals(others(v), find(m, COLL, Doc.of(k, Doc.of("$ne", v))), "$ne " + how);
                            assertEquals(mine, find(m, COLL, Doc.of(k, Doc.of("$in", List.of(v)))), "$in " + how);
                            assertEquals(others(v), find(m, COLL, Doc.of(k, Doc.of("$nin", List.of(v)))), "$nin " + how);
                            assertEquals(mine, find(m, COLL, Doc.of(k, Doc.of("$all", List.of(v)))), "$all " + how);
                            assertEquals(mine, find(m, COLL, Doc.of(k, Doc.of("$gte", v))), "$gte " + how);
                            assertEquals(1L, with(m, con -> (long) new CountMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setQuery(Doc.of(k, v)).getCount()).longValue(),
                                         "count " + how);
                        }
                    }

                    assertEquals(List.of("str"), find(m, COLL, Doc.of("l", Doc.of("$elemMatch", Doc.of("$eq", HEX)))), "$elemMatch String");
                    assertEquals(List.of("oid"), find(m, COLL, Doc.of("l", Doc.of("$elemMatch", Doc.of("$eq", OID)))), "$elemMatch ObjectId");
                    assertEquals(List.of("oid", "str"), find(m, COLL, Doc.of("_id", Doc.of("$in", List.of(OID, HEX)))), "$in both");
                }
            }
        }
    }

    /** $all on a field that is no array takes the value as the only element */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void allOnASingleValue(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", 1, "t", "one", "f", 5));
            insert(m, COLL, Doc.of("_id", 2, "t", "arr", "f", List.of(5, 6)));
            insert(m, COLL, Doc.of("_id", 3, "t", "none"));
            assertEquals(List.of("arr", "one"), find(m, COLL, Doc.of("f", Doc.of("$all", List.of(5)))));
            assertEquals(List.of("arr", "one"), find(m, COLL, Doc.of("f", Doc.of("$all", List.of(5, 5)))));
            assertEquals(List.of("arr"), find(m, COLL, Doc.of("f", Doc.of("$all", List.of(5, 6)))));
            assertEquals(List.of("none"), find(m, COLL, Doc.of("f", Doc.of("$all", Arrays.asList((Object) null)))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void deleteReachesOnlyTheIdOfItsType(Morphium m) throws Exception {
        try (m) {
            for (boolean oidFirst : new boolean[] {false, true}) {
                for (Object v : IDS) {
                    for (Map<String, Object> q : List.<Map<String, Object>>of(Doc.of("_id", v), Doc.of("f", v), Doc.of("_id", Doc.of("$in", List.of(v))))) {
                        for (int limit : new int[] {0, 1}) {
                            fill(m, oidFirst, false);
                            Map<String, Object> res = with(m, con -> new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                                                      .setDeletes(new ArrayList<>(List.of(Doc.of("q", q, "limit", limit)))).execute());
                            String how = q + " " + v.getClass().getSimpleName() + " oidFirst=" + oidFirst + " limit=" + limit;
                            assertEquals(1, ((Number) res.get("n")).intValue(), how);
                            assertEquals(others(v), find(m, COLL, Doc.of()), how);
                        }
                    }
                }

                // several statements of one command
                fill(m, oidFirst, false);
                with(m, con -> new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                     .setDeletes(new ArrayList<>(List.of(Doc.of("q", Doc.of("_id", OID), "limit", 1), Doc.of("q", Doc.of("_id", OID), "limit", 1)))).execute());
                assertEquals(List.of("str"), find(m, COLL, Doc.of()), "bulk oidFirst=" + oidFirst);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void deleteInATransactionReachesOnlyTheIdOfItsType(Morphium m) throws Exception {
        try (m) {
            for (boolean oidFirst : new boolean[] {false, true}) {
                for (Object v : IDS) {
                    fill(m, oidFirst, false);
                    m.startTransaction();

                    try {
                        with(m, con -> new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                             .setDeletes(new ArrayList<>(List.of(Doc.of("q", Doc.of("_id", v), "limit", 1)))).execute());
                        m.commitTransaction();
                    } catch (Exception e) {
                        m.abortTransaction();
                        throw e;
                    }

                    assertEquals(others(v), find(m, COLL, Doc.of()), v.getClass().getSimpleName() + " oidFirst=" + oidFirst);
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void updateReplaceAndFindAndModifyReachOnlyTheIdOfTheirType(Morphium m) throws Exception {
        try (m) {
            for (boolean oidFirst : new boolean[] {false, true}) {
                for (Object v : IDS) {
                    String how = v.getClass().getSimpleName() + " oidFirst=" + oidFirst;
                    List<Object> expected = v instanceof String ? Arrays.asList(null, 1) : Arrays.asList(1, null);

                    for (boolean multi : new boolean[] {false, true}) {
                        fill(m, oidFirst, false);
                        with(m, con -> new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                             .addUpdate(Doc.of("_id", v), Doc.of("$set", Doc.of("u", 1)), null, false, multi, null, null, null).execute());
                        assertEquals(expected, values(m, COLL, "u"), "update multi=" + multi + " " + how);
                    }

                    fill(m, oidFirst, false);
                    with(m, con -> new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                         .addUpdate(Doc.of("_id", v), Doc.of("t", own(v), "u", 1), null, false, false, null, null, null).execute());
                    assertEquals(expected, values(m, COLL, "u"), "replace " + how);

                    fill(m, oidFirst, false);
                    with(m, con -> new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                         .setQuery(Doc.of("_id", v)).setUpdate(Doc.of("$set", Doc.of("u", 1))).execute());
                    assertEquals(expected, values(m, COLL, "u"), "findAndModify " + how);

                    fill(m, oidFirst, false);
                    with(m, con -> new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                         .setQuery(Doc.of("_id", v)).setRemove(true).execute());
                    assertEquals(others(v), find(m, COLL, Doc.of()), "findAndModify remove " + how);
                }

                // an upsert does not take the other type for the document it looks for
                fill(m, oidFirst, false);
                with(m, con -> new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                     .setDeletes(new ArrayList<>(List.of(Doc.of("q", Doc.of("_id", OID), "limit", 1)))).execute());
                with(m, con -> new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                     .addUpdate(Doc.of("_id", OID), Doc.of("$set", Doc.of("t", "oid")), null, true, false, null, null, null).execute());
                assertEquals(List.of("oid", "str"), find(m, COLL, Doc.of()), "upsert oidFirst=" + oidFirst);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void lookupMergeAndOutKeepTheTypesApart(Morphium m) throws Exception {
        try (m) {
            for (boolean oidFirst : new boolean[] {false, true}) {
                fill(m, oidFirst, false);
                List<Map<String, Object>> joined = with(m, con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setPipeline(List.of(
                    Doc.of("$sort", Doc.of("t", 1)),
                    Doc.of("$lookup", Doc.of("from", COLL, "localField", "f", "foreignField", "f", "as", "j")),
                    Doc.of("$project", Doc.of("n", Doc.of("$size", "$j"))))).execute());
                assertEquals(List.of(1, 1), joined.stream().map(d -> ((Number) d.get("n")).intValue()).collect(Collectors.toList()), "$lookup");

                drop(m, TARGET);
                insert(m, TARGET, Doc.of("_id", oidFirst ? OID : HEX, "t", oidFirst ? "oid" : "str"));
                insert(m, TARGET, Doc.of("_id", oidFirst ? HEX : OID, "t", oidFirst ? "str" : "oid"));
                with(m, con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setPipeline(List.of(
                    Doc.of("$match", Doc.of("_id", HEX)),
                    Doc.of("$project", Doc.of("u", Doc.of("$literal", 1))),
                    Doc.of("$merge", Doc.of("into", TARGET, "whenMatched", "merge", "whenNotMatched", "fail")))).execute());
                assertEquals(Arrays.asList(null, 1), values(m, TARGET, "u"), "$merge oidFirst=" + oidFirst);

                drop(m, TARGET);
                with(m, con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setPipeline(List.of(
                    Doc.of("$out", TARGET))).execute());
                assertEquals(List.of("oid", "str"), find(m, TARGET, Doc.of()), "$out");
            }
        }
    }
}
