package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-127 (#336): the InMemoryDriver refuses what a wire driver refuses, because a command goes through the encoder now: a {@link MorphiumDriverException}
 * "Error sending Request: " that carries the exception of the encoder, before the command is run. Each test is one input that the InMemoryDriver accepted before
 * (the pre-check of MOR-029 walked the values of the named document parts of a write and of a filter only) and that a wire driver has always refused. Both drivers
 * must refuse; MongoDB is not asked, the command never leaves the client.
 */
@Tag("core")
public class StoredFormRefusalsTest extends MultiDriverTestBase {
    public static class Pojo {
        public String name = "a";
    }

    private static void assertRefused(Morphium m, String what, Function<MongoConnection, MongoCommand<?>> command) throws Exception {
        String at = "[" + m.getDriver().getName() + "] " + what;
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            MongoCommand<?> cmd = command.apply(con);
            Exception e = assertThrows(Exception.class, () -> con.sendCommand(cmd), at + " is refused");
            assertTrue(e instanceof MorphiumDriverException, at + ": " + e);
            assertTrue(e.getMessage().startsWith("Error sending Request"), at + ": " + e.getMessage());
            assertNotNull(e.getCause(), at + ": the exception of the encoder is the cause");
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static List<Map<String, Object>> docs(Object value) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", "refused");
        doc.put("f", value);
        return new ArrayList<>(List.of(doc));
    }

    private static void assertNothingStored(Morphium m, String coll) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            assertEquals(0, new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(Map.of()).execute().size(), "[" + m.getDriver().getName() + "] nothing was stored in " + coll);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aMapWithAKeyThatIsNotAStringIsRefused(Morphium m) throws Exception {
        try (m) {
            Map<Object, Object> byNumber = new LinkedHashMap<>();
            byNumber.put(1, "one");
            assertRefused(m, "a map with an Integer key", con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl("refused_key").setDocuments(docs(byNumber)));
            assertNothingStored(m, "refused_key");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aBigDecimalThatDoesNotFitDecimal128IsRefused(Morphium m) throws Exception {
        try (m) {
            // a BigDecimal that fits is accepted; whether one is refused depends on the value, not on the class
            MongoConnection first = m.getDriver().getPrimaryConnection(null);

            try {
                new InsertMongoCommand(first).setDb(m.getDatabase()).setColl("accepted_bd").setDocuments(docs(new BigDecimal("2.50"))).execute();
            } finally {
                m.getDriver().releaseConnection(first);
            }

            BigDecimal fortyDigits = new BigDecimal("1234567890123456789012345678901234567890");
            assertRefused(m, "a BigDecimal with 40 digits", con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl("refused_bd").setDocuments(docs(fortyDigits)));
            assertNothingStored(m, "refused_bd");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void minKeyAndMaxKeyAreStored(Morphium m) throws Exception {
        try (m) {
            for (Object value : List.of(new MongoMinKey(), new MongoMaxKey())) {
                String coll = "stored_" + value.getClass().getSimpleName().toLowerCase();
                MongoConnection con = m.getDriver().getPrimaryConnection(null);

                try {
                    new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(docs(value)).execute();
                    List<Map<String, Object>> found = new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(Doc.of("_id", "refused")).execute();
                    assertEquals(1, found.size(), coll);
                    assertEquals(value.getClass(), found.get(0).get("f").getClass(), coll);
                } finally {
                    m.getDriver().releaseConnection(con);
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableValueInAnAggregatePipelineIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO in an aggregate pipeline", con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl("refused_agg")
                    .setPipeline(new ArrayList<>(List.of(new LinkedHashMap<>(Doc.of("$match", Doc.of("f", new Pojo())))))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableValueInCreateIndexesIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO in createIndexes", con -> new CreateIndexesCommand(con).setDb(m.getDatabase()).setColl("refused_index")
                    .addIndex(Doc.of("f", 1), Doc.of("partialFilterExpression", Doc.of("f", new Pojo()))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableHintIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO as the hint of a find", con -> new FindCommand(con).setDb(m.getDatabase()).setColl("refused_find").setFilter(Doc.of("f", 1)).setHint(new Pojo()));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableValueInACollationIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO in the collation of a find",
                    con -> new FindCommand(con).setDb(m.getDatabase()).setColl("refused_find").setFilter(Doc.of("f", 1)).setCollation(Doc.of("locale", new Pojo())));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableValueInLetIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO in let of a find", con -> new FindCommand(con).setDb(m.getDatabase()).setColl("refused_find").setFilter(Doc.of("f", 1)).setLet(Doc.of("v", new Pojo())));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableValueInMinOrMaxIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO in min of a find", con -> new FindCommand(con).setDb(m.getDatabase()).setColl("refused_find").setFilter(Doc.of("f", 1)).setMin(Doc.of("f", new Pojo())));
            assertRefused(m, "a POJO in max of a find", con -> new FindCommand(con).setDb(m.getDatabase()).setColl("refused_find").setFilter(Doc.of("f", 1)).setMax(Doc.of("f", new Pojo())));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableValueInMapReduceIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO in the scope of a mapReduce", con -> new MapReduceCommand(con).setDb(m.getDatabase()).setColl("refused_mr").setMap("function() { emit(this._id, 1); }")
                    .setReduce("function(k, v) { return 1; }").setOutConfig(Doc.of("inline", 1)).setScope(Doc.of("v", new Pojo())));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnencodableValueInAGenericCommandIsRefused(Morphium m) throws Exception {
        try (m) {
            assertRefused(m, "a POJO in a generic command", con -> {
                Map<String, Object> data = new LinkedHashMap<>();
                data.put("ping", 1);
                data.put("payload", new Pojo());
                return new GenericCommand(con).setDb(m.getDatabase()).setCmdData(data);
            });
        }
    }
}
