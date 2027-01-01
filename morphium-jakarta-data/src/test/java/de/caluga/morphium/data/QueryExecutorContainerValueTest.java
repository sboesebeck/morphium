package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.data.QueryDescriptor.Condition;
import de.caluga.morphium.data.QueryDescriptor.Operator;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** MOR-125/MOR-126: derived queries find every stored form of a member of a list, like {@code Query.f(...)}. */
class QueryExecutorContainerValueTest {

    private static final Instant INSTANT = Instant.ofEpochMilli(1_600_000_000_000L);

    private static Morphium morphium;

    public enum Color {
        RED
    }

    @Embedded
    static class Emb {
        String a;
    }

    @Entity
    static class Holder {
        @Id
        private String id;
        private Instant when;
        private List<Instant> instants;
        @Aliases({"oldTags"})
        private List<Object> tags;
        private BigInteger big;
        private Emb emb;
    }

    @BeforeAll
    static void setUp() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("test");
        cfg.clusterSettings().addHostToSeed("localhost");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        morphium = new Morphium(cfg);
    }

    @AfterAll
    static void tearDown() {
        if (morphium != null) {
            morphium.close();
        }
    }

    private static Query<Holder> query(String field, Operator op, Object... args) {
        Query<Holder> query = morphium.createQueryFor(Holder.class);
        Condition cond = op == Operator.BETWEEN ? new Condition(field, op, 0, 1) : new Condition(field, op, 0);
        QueryExecutor.applyCondition(query, cond, args, morphium, Holder.class);
        return query;
    }

    private static long count(String field, Operator op, Object... args) {
        return query(field, op, args).countAll();
    }

    @Test
    void membersAreFoundInBothForms() {
        morphium.clearCollection(Holder.class);
        Holder stored = new Holder();
        stored.id = "store";
        stored.instants = List.of(INSTANT);
        stored.tags = List.of(Color.RED, INSTANT);
        morphium.store(stored);
        Holder pushed = new Holder();
        pushed.id = "push";
        pushed.instants = new java.util.ArrayList<>();
        pushed.tags = new java.util.ArrayList<>();
        morphium.store(pushed);
        morphium.createQueryFor(Holder.class).f("_id").eq("push").push("instants", INSTANT);
        morphium.createQueryFor(Holder.class).f("_id").eq("push").push("tags", INSTANT);

        // a document from before the field was renamed
        morphium.createQueryFor(Holder.class).f("_id").eq("push").set(Map.of("$rename", Map.of("tags", "oldTags")));
        assertThat(morphium.createQueryFor(Holder.class).f("_id").eq("push").asMapList().get(0)).containsKey("oldTags").doesNotContainKey("tags");

        assertThat(count("instants", Operator.EQ, INSTANT)).isEqualTo(2);
        assertThat(count("instants", Operator.NE, INSTANT)).isZero();
        assertThat(count("instants", Operator.IN, List.of(INSTANT))).isEqualTo(2);
        assertThat(count("instants", Operator.NIN, List.of(INSTANT))).isZero();
        // a derived query on a field with @Aliases
        assertThat(count("tags", Operator.EQ, INSTANT)).isEqualTo(2);
        assertThat(count("tags", Operator.IN, List.of(INSTANT))).isEqualTo(2);
        assertThat(count("tags", Operator.NE, INSTANT)).isZero();
        assertThat(count("tags", Operator.EQ, Color.RED)).isEqualTo(1);
        assertThat(count("tags", Operator.IN, List.of(Color.RED))).isEqualTo(1);
        assertThat(count("tags", Operator.NIN, List.of(Color.RED))).isEqualTo(1);
    }

    @Test
    void aFieldConditionIsSentAsBefore() {
        Map<String, Object> filter = query("when", Operator.EQ, INSTANT).toQueryObject();
        assertThat(filter).isEqualTo(Map.of("when", morphium.getMapper().marshallIfCustomMapped(INSTANT)));
    }

    @Test
    void embeddedValuesAndBigIntegerRangesAreRefused() {
        BigInteger big = BigInteger.TEN;

        for (Operator op : List.of(Operator.GT, Operator.GTE, Operator.LT, Operator.LTE)) {
            assertThatThrownBy(() -> query("big", op, big)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("BigInteger is stored as a document");
        }

        assertThatThrownBy(() -> query("big", Operator.BETWEEN, big, big)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> query("emb", Operator.EQ, new Emb())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> query("emb", Operator.IN, List.of(new Emb()))).isInstanceOf(IllegalArgumentException.class);
    }
}
