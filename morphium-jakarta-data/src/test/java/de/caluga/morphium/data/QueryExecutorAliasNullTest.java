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
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * #710: a condition on a field with {@code @Aliases} asks for the current name and every alias. How the branches are combined depends on what a branch does with a
 * document that lacks its name: a branch that matches such a document ("is null", "is not X") needs {@code $and} (it has to hold under every name), one that does not
 * ("is X", "is not null") needs {@code $or} (under any name). {@code deleteByXIsNull} deleted the documents whose {@code x} was set.
 *
 * <p>The documents: the value under the current name only (1), under the old name only (2), under both (3), under neither (4), explicit null under the current name (5),
 * a list field (empty under the current name: 6, empty under the old name: 7, with a member: 8), and another value (9).
 */
class QueryExecutorAliasNullTest {
    private static Morphium morphium;
    private static InMemoryDriver driver;

    @Entity
    static class Thing {
        @Id
        private String id;

        @Aliases({"old_label"})
        private String label;

        @Aliases({"old_tags"})
        private List<String> tags;
    }

    @BeforeAll
    static void setUp() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("test");
        cfg.clusterSettings().addHostToSeed("localhost");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        morphium = new Morphium(cfg);
        driver = (InMemoryDriver) morphium.getDriver();
    }

    @AfterAll
    static void tearDown() {
        if (morphium != null) {
            morphium.close();
        }
    }

    private String collection() {
        return morphium.getMapper().getCollectionName(Thing.class);
    }

    @BeforeEach
    void fill() throws Exception {
        driver.drop("test", collection(), null);
        List<Map<String, Object>> docs = new ArrayList<>();
        docs.add(Doc.of("_id", "1", "label", "a"));
        docs.add(Doc.of("_id", "2", "old_label", "a"));
        docs.add(Doc.of("_id", "3", "label", "a", "old_label", "a"));
        docs.add(Doc.of("_id", "4", "other", 1));
        Map<String, Object> explicitNull = Doc.of("_id", "5");
        explicitNull.put("label", null);
        docs.add(explicitNull);
        docs.add(Doc.of("_id", "6", "tags", List.of()));
        docs.add(Doc.of("_id", "7", "old_tags", List.of()));
        docs.add(Doc.of("_id", "8", "tags", List.of("x")));
        docs.add(Doc.of("_id", "9", "label", "z"));
        driver.insert("test", collection(), docs, null);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private List<String> find(String field, Operator operator, Object... args) {
        Query query = morphium.createQueryFor(Thing.class);
        QueryDescriptor descriptor = new QueryDescriptor(Prefix.FIND, List.of(new Condition(field, operator, args.length > 0 ? 0 : -1)), Combinator.AND, List.of(), ReturnType.LIST);
        QueryExecutor.applyConditions(query, descriptor, args, morphium, Thing.class);
        List<String> ids = new ArrayList<>();

        for (Object o : query.asList()) {
            ids.add(((Thing) o).id);
        }

        return new ArrayList<>(new TreeSet<>(ids));
    }

    @Test
    void isNullFindsTheDocumentsWithoutAnyValue() {
        // not 1, 2 and 3: they have a label under one of the names
        assertThat(find("label", Operator.IS_NULL)).containsExactly("4", "5", "6", "7", "8");
    }

    @Test
    void equalityWithNullIsTheSameAsIsNull() {
        assertThat(find("label", Operator.EQ, (Object) null)).containsExactly("4", "5", "6", "7", "8");
    }

    @Test
    void isNotNullFindsTheDocumentsWithAValueUnderAnyName() {
        assertThat(find("label", Operator.IS_NOT_NULL)).containsExactly("1", "2", "3", "9");
    }

    @Test
    void notEqualToNullIsTheSameAsIsNotNull() {
        assertThat(find("label", Operator.NE, (Object) null)).containsExactly("1", "2", "3", "9");
    }

    @Test
    void equalityFindsTheValueUnderAnyName() {
        assertThat(find("label", Operator.EQ, "a")).containsExactly("1", "2", "3");
    }

    @Test
    void notEqualDoesNotFindWhatHasTheValueUnderAnyName() {
        assertThat(find("label", Operator.NE, "a")).containsExactly("4", "5", "6", "7", "8", "9");
    }

    @Test
    void inWithANullFindsTheDocumentsWithoutAValueToo() {
        assertThat(find("label", Operator.IN, java.util.Arrays.asList("a", null))).containsExactly("1", "2", "3", "4", "5", "6", "7", "8"); // not 9: "z" is neither
        assertThat(find("label", Operator.IN, List.of("a"))).containsExactly("1", "2", "3");
    }

    @Test
    void notInIsNotInUnderAnyName() {
        assertThat(find("label", Operator.NIN, List.of("a"))).containsExactly("4", "5", "6", "7", "8", "9");
        assertThat(find("label", Operator.NIN, java.util.Arrays.asList("a", null))).containsExactly("9");
    }

    @Test
    void isEmptyFindsTheEmptyListUnderAnyName() {
        assertThat(find("tags", Operator.IS_EMPTY)).containsExactly("6", "7");
    }

    @Test
    void isNotEmptyDoesNotFindTheEmptyListUnderAnyName() {
        // as without aliases, a document without the list is not "empty": 6 and 7 are the only empty ones
        assertThat(find("tags", Operator.IS_NOT_EMPTY)).containsExactly("1", "2", "3", "4", "5", "8", "9");
    }

    @Test
    void deleteByIsNullKeepsTheDocumentsWithAValue() throws Exception {
        @SuppressWarnings({"rawtypes", "unchecked"})
        Query query = morphium.createQueryFor(Thing.class);
        QueryDescriptor descriptor = new QueryDescriptor(Prefix.DELETE, List.of(new Condition("label", Operator.IS_NULL, -1)), Combinator.AND, List.of(), ReturnType.COUNT);
        QueryExecutor.applyConditions(query, descriptor, new Object[0], morphium, Thing.class);
        morphium.delete(query);
        Query<Thing> rest = morphium.createQueryFor(Thing.class).sort("_id");
        List<String> left = new ArrayList<>();
        rest.asList().forEach(t -> left.add(t.id));
        assertThat(left).containsExactly("1", "2", "3", "9");
    }
}
