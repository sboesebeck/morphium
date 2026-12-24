package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.data.QueryDescriptor.Combinator;
import de.caluga.morphium.data.QueryDescriptor.Condition;
import de.caluga.morphium.data.QueryDescriptor.Operator;
import de.caluga.morphium.data.QueryDescriptor.Prefix;
import de.caluga.morphium.data.QueryDescriptor.ReturnType;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * MOR-132: a derived query ({@code findByOwner(String)}, {@code deleteByOwnerNot(String)}, ...) with the String form of an id for a field declared as {@code MorphiumId}, and with a
 * {@code MorphiumId} for a field declared as {@code String}, answers what the same question answers through {@code Query.f()} and through JDQL. In every case the reference is asked in
 * the same test.
 * <p>
 * Runs on the InMemoryDriver and, with {@code MORPHIUM_TEST_MONGO=host:port}, on a standalone MongoDB with the pooled driver. <b>The InMemoryDriver run proves nothing for this
 * defect</b>: it matches a String against an ObjectId (MOR-144), so the cases for equality, {@code In}, {@code Not} and {@code NotIn} were green there before the fix as well. Only the
 * run on MongoDB shows it: before the fix {@code findByOwner(String)} and {@code findByOwnerIn} found nothing, {@code findByOwnerNot} and {@code findByOwnerNotIn} matched EVERY
 * document, {@code deleteByOwnerNot(String)} deleted all of them, and the ranges found nothing.
 */
class QueryExecutorIdStringTest {

    private static final String A = "64f0000000000000000000a1";
    private static final String B = "64f0000000000000000000a2";
    private static final String C = "64f0000000000000000000a3";
    /** not stored */
    private static final String X = "64f0000000000000000000ff";

    @Entity
    static class Thing {
        @Id
        private String id;
        private MorphiumId owner;
        /** a String field that holds the String form of an id */
        private String ownerText;
        Thing() {}

        Thing(String id, String owner) {
            this.id = id;
            this.owner = new MorphiumId(owner);
            this.ownerText = owner;
        }

        public String getId() { return id; }
    }

    /**
     * Design 4 of the spec: a field declared as {@code org.bson.types.ObjectId}. The mapper cannot store such an entity ("Object is no entity: ObjectId"), so the documents are written
     * as maps and the queries are counted, not read.
     */
    @Entity
    static class LegacyThing {
        @Id
        private String id;
        private ObjectId legacyRef;
    }

    @Entity
    static class AliasedThing {
        @Id
        private String id;
        @Aliases({"old_owner"})
        private MorphiumId owner;

        AliasedThing() {}

        AliasedThing(String id, String owner) {
            this.id = id;
            this.owner = new MorphiumId(owner);
        }

        public String getId() { return id; }
    }

    static class ThingRepo extends AbstractMorphiumRepository<Thing, String> {
        ThingRepo(Morphium morphium) {
            super(new RepositoryMetadata(Thing.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    static class LegacyThingRepo extends AbstractMorphiumRepository<LegacyThing, String> {
        LegacyThingRepo(Morphium morphium) {
            super(new RepositoryMetadata(LegacyThing.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    static class AliasedThingRepo extends AbstractMorphiumRepository<AliasedThing, String> {
        AliasedThingRepo(Morphium morphium) {
            super(new RepositoryMetadata(AliasedThing.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    static Stream<String> drivers() {
        return System.getenv("MORPHIUM_TEST_MONGO") == null ? Stream.of("inmem") : Stream.of("inmem", "mongo");
    }

    private static Morphium morphium(String driver) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("mor132_" + System.nanoTime());

        if (driver.equals("mongo")) {
            String[] hp = System.getenv("MORPHIUM_TEST_MONGO").split(":");
            cfg.clusterSettings().addHostToSeed(hp[0], Integer.parseInt(hp[1]));
            cfg.driverSettings().setDriverName("PooledDriver");
        } else {
            cfg.clusterSettings().addHostToSeed("localhost");
            cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        }

        return new Morphium(cfg);
    }

    /** the three documents t1, t2, t3 with the owners A, B, C */
    private static ThingRepo seed(Morphium m) {
        m.store(new Thing("t1", A));
        m.store(new Thing("t2", B));
        m.store(new Thing("t3", C));
        return new ThingRepo(m);
    }

    /** leaves nothing behind on the MongoDB of the run: a database without collections does not exist */
    private static void cleanup(Morphium m) {
        m.dropCollection(Thing.class);
        m.dropCollection(AliasedThing.class);
        m.dropCollection(LegacyThing.class);
    }

    private static Object execute(AbstractMorphiumRepository<?, ?> repo, Prefix prefix, ReturnType returnType, Condition condition, Object... args) {
        return QueryExecutor.execute(new QueryDescriptor(prefix, List.of(condition), Combinator.AND, List.of(), returnType), args, repo);
    }

    /** the ids of the documents a derived {@code findBy...} finds */
    @SuppressWarnings("unchecked")
    private static List<String> derived(ThingRepo repo, Condition condition, Object... args) {
        return ids((List<Thing>) execute(repo, Prefix.FIND, ReturnType.LIST, condition, args));
    }

    /** the ids of the documents the JDQL query finds */
    @SuppressWarnings("unchecked")
    private static List<String> jdql(ThingRepo repo, String jdql, Object... args) {
        return ids((List<Thing>) JdqlMethodBridge.executeJdql(repo, jdql, "", -1, -1, -1, -1, args, false, false, false, false, false, "", false, null));
    }

    private static List<String> ids(Collection<Thing> things) {
        List<String> ids = new ArrayList<>();

        for (Thing t : things) {
            ids.add(t.getId());
        }

        return ids;
    }

    private static Query<Thing> q(Morphium m) {
        return m.createQueryFor(Thing.class);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("findByOwner(String) finds the document, as f().eq and JDQL do")
    void equality(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                assertThat(ids(q(m).f("owner").eq(B).asList())).containsExactly("t2");
                assertThat(jdql(repo, "WHERE owner = ?1", B)).containsExactly("t2");
                assertThat(derived(repo, new Condition("owner", Operator.EQ, 0), B)).containsExactly("t2");
                // a MorphiumId argument is found as before
                assertThat(derived(repo, new Condition("owner", Operator.EQ, 0), new MorphiumId(B))).containsExactly("t2");
            } finally {
                cleanup(m);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("findByOwnerIn takes a List, a Set, and Strings mixed with MorphiumIds")
    void in(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                List<Object> list = List.of(A, C, X);
                Set<Object> set = new LinkedHashSet<>(list);
                List<Object> mixed = List.of(new MorphiumId(A), C);

                assertThat(ids(q(m).f("owner").in(list).asList())).containsExactlyInAnyOrder("t1", "t3");
                assertThat(jdql(repo, "WHERE owner IN ?1", list)).containsExactlyInAnyOrder("t1", "t3");
                assertThat(derived(repo, new Condition("owner", Operator.IN, 0), list)).containsExactlyInAnyOrder("t1", "t3");
                assertThat(derived(repo, new Condition("owner", Operator.IN, 0), set)).containsExactlyInAnyOrder("t1", "t3");
                assertThat(ids(q(m).f("owner").in(mixed).asList())).containsExactlyInAnyOrder("t1", "t3");
                assertThat(derived(repo, new Condition("owner", Operator.IN, 0), mixed)).containsExactlyInAnyOrder("t1", "t3");
            } finally {
                cleanup(m);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("findByOwnerNot(String) does not return the excluded document")
    void notEqual(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                assertThat(ids(q(m).f("owner").ne(B).asList())).doesNotContain("t2").containsExactlyInAnyOrder("t1", "t3");
                assertThat(jdql(repo, "WHERE owner <> ?1", B)).doesNotContain("t2").containsExactlyInAnyOrder("t1", "t3");
                assertThat(derived(repo, new Condition("owner", Operator.NE, 0), B)).doesNotContain("t2").containsExactlyInAnyOrder("t1", "t3");
            } finally {
                cleanup(m);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("findByOwnerNotIn does not return the excluded documents: List, Set and mixed")
    void notIn(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                List<Object> list = List.of(A, C, X);
                Set<Object> set = new LinkedHashSet<>(list);
                List<Object> mixed = List.of(new MorphiumId(A), C);

                assertThat(ids(q(m).f("owner").nin(list).asList())).doesNotContain("t1", "t3").containsExactly("t2");
                assertThat(jdql(repo, "WHERE owner NOT IN ?1", list)).doesNotContain("t1", "t3").containsExactly("t2");
                assertThat(derived(repo, new Condition("owner", Operator.NIN, 0), list)).doesNotContain("t1", "t3").containsExactly("t2");
                assertThat(derived(repo, new Condition("owner", Operator.NIN, 0), set)).doesNotContain("t1", "t3").containsExactly("t2");
                assertThat(derived(repo, new Condition("owner", Operator.NIN, 0), mixed)).doesNotContain("t1", "t3").containsExactly("t2");
            } finally {
                cleanup(m);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("the range operators take the String form of an id: GT, GTE, LT, LTE, BETWEEN")
    void ranges(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                // the reference is f(): on MongoDB it is checked against the expected documents. The InMemoryDriver does not compare ids in a range the way MongoDB does
                // (MOR-142, MOR-144), so there only "the three ways answer the same" is pinned
                range(driver, ids(q(m).f("owner").gt(A).asList()), jdql(repo, "WHERE owner > ?1", A), derived(repo, new Condition("owner", Operator.GT, 0), A), "t2", "t3");
                range(driver, ids(q(m).f("owner").gte(B).asList()), jdql(repo, "WHERE owner >= ?1", B), derived(repo, new Condition("owner", Operator.GTE, 0), B), "t2", "t3");
                range(driver, ids(q(m).f("owner").lt(B).asList()), jdql(repo, "WHERE owner < ?1", B), derived(repo, new Condition("owner", Operator.LT, 0), B), "t1");
                range(driver, ids(q(m).f("owner").lte(B).asList()), jdql(repo, "WHERE owner <= ?1", B), derived(repo, new Condition("owner", Operator.LTE, 0), B), "t1", "t2");
                range(driver, ids(q(m).f("owner").gte(A).f("owner").lte(B).asList()), jdql(repo, "WHERE owner BETWEEN ?1 AND ?2", A, B),
                    derived(repo, new Condition("owner", Operator.BETWEEN, 0, 1), A, B), "t1", "t2");
            } finally {
                cleanup(m);
            }
        }
    }

    private static void range(String driver, List<String> byF, List<String> byJdql, List<String> byDerived, String... expectedOnMongo) {
        if (driver.equals("mongo")) {
            assertThat(byF).containsExactlyInAnyOrder(expectedOnMongo);
        }

        assertThat(byJdql).as("JDQL answers what f() answers").containsExactlyInAnyOrderElementsOf(byF);
        assertThat(byDerived).as("the derived query answers what f() answers").containsExactlyInAnyOrderElementsOf(byF);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("the other direction: a MorphiumId argument for a String field, equality and In")
    void morphiumIdForAStringField(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                MorphiumId b = new MorphiumId(B);
                List<Object> list = List.of(new MorphiumId(A), new MorphiumId(C), X);

                assertThat(ids(q(m).f("ownerText").eq(b).asList())).containsExactly("t2");
                assertThat(jdql(repo, "WHERE ownerText = ?1", b)).containsExactly("t2");
                assertThat(derived(repo, new Condition("ownerText", Operator.EQ, 0), b)).containsExactly("t2");

                assertThat(ids(q(m).f("ownerText").in(list).asList())).containsExactlyInAnyOrder("t1", "t3");
                assertThat(jdql(repo, "WHERE ownerText IN ?1", list)).containsExactlyInAnyOrder("t1", "t3");
                assertThat(derived(repo, new Condition("ownerText", Operator.IN, 0), list)).containsExactlyInAnyOrder("t1", "t3");

                assertThat(derived(repo, new Condition("ownerText", Operator.NE, 0), b)).doesNotContain("t2").containsExactlyInAnyOrder("t1", "t3");
            } finally {
                cleanup(m);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("countByOwner, existsByOwner and deleteByOwnerNot: the delete leaves the other documents")
    void countExistsDelete(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                assertThat(execute(repo, Prefix.COUNT, ReturnType.COUNT, new Condition("owner", Operator.EQ, 0), B)).isEqualTo(q(m).f("owner").eq(B).countAll()).isEqualTo(1L);
                assertThat(execute(repo, Prefix.EXISTS, ReturnType.BOOLEAN, new Condition("owner", Operator.EQ, 0), B)).isEqualTo(true);
                assertThat(execute(repo, Prefix.EXISTS, ReturnType.BOOLEAN, new Condition("owner", Operator.EQ, 0), X)).isEqualTo(false);

                // deleteByOwnerNot(B): before the fix this deleted EVERY document on MongoDB, t2 included
                assertThat(execute(repo, Prefix.DELETE, ReturnType.COUNT, new Condition("owner", Operator.NE, 0), B)).isEqualTo(2L);
                assertThat(ids(q(m).asList())).containsExactly("t2");

                // deleteByOwner(B) deletes the one that is meant
                assertThat(execute(repo, Prefix.DELETE, ReturnType.COUNT, new Condition("owner", Operator.EQ, 0), B)).isEqualTo(1L);
                assertThat(q(m).countAll()).isZero();
            } finally {
                cleanup(m);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("a field with @Aliases: every alias branch carries the converted value")
    @SuppressWarnings({"unchecked", "rawtypes"})
    void aliases(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            try {
                m.store(new AliasedThing("a1", A));
                m.store(new AliasedThing("a2", B));
                // a document of the time before the rename: the id is stored under the alias
                m.storeMap(AliasedThing.class, new java.util.LinkedHashMap<>(Map.of("_id", "a3", "old_owner", new ObjectId(B))));
                AliasedThingRepo repo = new AliasedThingRepo(m);
                MorphiumId b = new MorphiumId(B);

                // EQ: {$or: [{owner: id}, {old_owner: id}]}
                Map<String, Object> eq = queryObject(m, new Condition("owner", Operator.EQ, 0), B);
                assertThat((List<Map<String, Object>>) eq.get("$or")).containsExactlyInAnyOrder(Map.of("owner", b), Map.of("old_owner", b));

                // NE: {$and: [{owner: {$ne: id}}, {old_owner: {$ne: id}}]}
                Map<String, Object> ne = queryObject(m, new Condition("owner", Operator.NE, 0), B);
                assertThat((List<Map<String, Object>>) ne.get("$and")).containsExactlyInAnyOrder(Map.of("owner", Map.of("$ne", b)), Map.of("old_owner", Map.of("$ne", b)));

                // IN: every element in every branch
                Map<String, Object> in = queryObject(m, new Condition("owner", Operator.IN, 0), List.of(B, new MorphiumId(A)));
                assertThat((List<Map<String, Object>>) in.get("$or")).containsExactlyInAnyOrder(
                    Map.of("owner", Map.of("$in", List.of(b, new MorphiumId(A)))), Map.of("old_owner", Map.of("$in", List.of(b, new MorphiumId(A)))));

                // BETWEEN: both bounds in every branch
                Map<String, Object> between = queryObject(m, new Condition("owner", Operator.BETWEEN, 0, 1), A, B);
                assertThat((List<Map<String, Object>>) between.get("$or")).containsExactlyInAnyOrder(
                    Map.of("owner", Map.of("$gte", new MorphiumId(A), "$lte", b)), Map.of("old_owner", Map.of("$gte", new MorphiumId(A), "$lte", b)));

                // and executed: the document under the current name and the one under the alias
                List<AliasedThing> found = (List<AliasedThing>) execute(repo, Prefix.FIND, ReturnType.LIST, new Condition("owner", Operator.EQ, 0), B);
                assertThat(found).extracting(AliasedThing::getId).containsExactlyInAnyOrder("a2", "a3");
                List<AliasedThing> others = (List<AliasedThing>) execute(repo, Prefix.FIND, ReturnType.LIST, new Condition("owner", Operator.NE, 0), B);
                assertThat(others).extracting(AliasedThing::getId).doesNotContain("a2", "a3").containsExactly("a1");
            } finally {
                cleanup(m);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Map<String, Object> queryObject(Morphium m, Condition condition, Object... args) {
        Query query = m.createQueryFor(AliasedThing.class);
        QueryExecutor.applyConditions(query, new QueryDescriptor(Prefix.FIND, List.of(condition), Combinator.AND, List.of(), ReturnType.LIST), args, m, AliasedThing.class);
        return query.toQueryObject();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("a String that is no id stays a String and finds nothing, as with f().eq: no exception")
    void invalidStrings(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            ThingRepo repo = seed(m);

            try {
                // 24 characters that are not hex, and a wrong length
                for (String invalid : List.of("zzzzzzzzzzzzzzzzzzzzzzzz", "64f0")) {
                    assertThat(ids(q(m).f("owner").eq(invalid).asList())).as("f().eq(%s)", invalid).isEmpty();
                    assertThat(derived(repo, new Condition("owner", Operator.EQ, 0), invalid)).as("derived EQ %s", invalid).isEmpty();
                    assertThat(derived(repo, new Condition("owner", Operator.IN, 0), List.of(invalid))).as("derived IN %s", invalid).isEmpty();
                    // with a valid id next to it the valid one is still found
                    assertThat(derived(repo, new Condition("owner", Operator.IN, 0), List.of(invalid, B))).as("derived IN %s and a valid id", invalid).containsExactly("t2");
                }
            } finally {
                cleanup(m);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("a field declared as org.bson.types.ObjectId: the derived query answers what f().eq answers")
    void objectIdTypedField(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            try {
                for (String[] doc : new String[][] {{"l1", A}, {"l2", B}, {"l3", C}}) {
                    m.storeMap(LegacyThing.class, new java.util.LinkedHashMap<>(Map.of("_id", doc[0], "legacy_ref", new ObjectId(doc[1]))));
                }

                LegacyThingRepo repo = new LegacyThingRepo(m);
                Condition eq = new Condition("legacyRef", Operator.EQ, 0);
                Condition ne = new Condition("legacyRef", Operator.NE, 0);

                // neither path converts a String for an ObjectId field (design 4 of the spec): the pinned fact is that both answer the same
                long eqByF = m.createQueryFor(LegacyThing.class).f("legacyRef").eq(B).countAll();
                long neByF = m.createQueryFor(LegacyThing.class).f("legacyRef").ne(B).countAll();
                assertThat(execute(repo, Prefix.COUNT, ReturnType.COUNT, eq, B)).isEqualTo(eqByF);
                assertThat(execute(repo, Prefix.COUNT, ReturnType.COUNT, ne, B)).isEqualTo(neByF);

                if (driver.equals("mongo")) {
                    // MongoDB does not match a String against an ObjectId: nothing is found and nothing is excluded, the gap of f().eq
                    assertThat(eqByF).isZero();
                    assertThat(neByF).isEqualTo(3L);
                }

                // with the ObjectId itself both find the document
                assertThat(m.createQueryFor(LegacyThing.class).f("legacyRef").eq(new ObjectId(B)).countAll()).isEqualTo(1L);
                assertThat(execute(repo, Prefix.COUNT, ReturnType.COUNT, eq, new ObjectId(B))).isEqualTo(1L);
            } finally {
                cleanup(m);
            }
        }
    }
}
