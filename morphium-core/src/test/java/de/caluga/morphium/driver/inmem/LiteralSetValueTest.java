package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;

/** A document given to $set or $setOnInsert is stored as it is, like on mongod; it is not evaluated as an expression. */
@Tag("inmemory")
public class LiteralSetValueTest {

    private static final String DB = "literal_db";
    private static final String COLL = "docs";

    private InMemoryDriver drv;

    @BeforeEach
    public void setUp() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 1, "counter", 5), Doc.of("_id", 2, "counter", 7))), null, true);
    }

    @AfterEach
    public void tearDown() {
        drv.close();
    }

    private void update(Object filter, Map<String, Object> update, boolean multi, boolean upsert) throws Exception {
        Map<String, Object> result = drv.update(DB, COLL, Doc.of("_id", filter), null, update, multi, upsert, null, null);
        assertThat(result.get("writeErrors")).isNull();
    }

    private Map<String, Object> doc(Object id) throws Exception {
        return drv.find(DB, COLL, Doc.of("_id", id), null, null, 0, 0).get(0);
    }

    @Test
    public void setStoresOperatorLookingDocumentsAsTheyAre() throws Exception {
        for (Object value : List.of(Doc.of("$add", 1), Doc.of("$add", List.of("$counter", 1)), Doc.of("a", "$counter"), Doc.of("$literal", 1),
                                    Doc.of("b", Doc.of("$concat", List.of("x", "y"))))) {
            update(1, Doc.of("$set", Doc.of("x", value)), false, false);
            assertThat(doc(1).get("x")).isEqualTo(value);
            update(1, Doc.of("$set", Doc.of("y.z", value)), false, false);
            assertThat(((Map<?, ?>) doc(1).get("y")).get("z")).isEqualTo(value);
        }
    }

    @Test
    public void setOnInsertStoresDocumentsAsTheyAre() throws Exception {
        update(3, Doc.of("$setOnInsert", Doc.of("x", Doc.of("$add", 1))), false, true);

        assertThat(doc(3).get("x")).isEqualTo(Doc.of("$add", 1));
    }

    @Test
    public void repeatedSetOfAReferenceDoesNotNest() throws Exception {
        for (int i = 0; i < 300; i++) {
            update(1, Doc.of("$set", Doc.of("x", Doc.of("a", "$x"))), false, false);
        }

        assertThat(doc(1).get("x")).isEqualTo(Doc.of("a", "$x"));
    }

    @Test
    public void theStoredValueIsACopyOfItsOwnPerDocument() throws Exception {
        Doc value = Doc.of("a", Doc.of("b", 1));

        update(Doc.of("$in", List.of(1, 2)), Doc.of("$set", Doc.of("x", value)), true, false);
        ((Doc) value.get("a")).put("b", 2);
        update(1, Doc.of("$set", Doc.of("x.a.c", 3)), false, false);

        assertThat(doc(1).get("x")).isEqualTo(Doc.of("a", Doc.of("b", 1, "c", 3)));
        assertThat(doc(2).get("x")).isEqualTo(Doc.of("a", Doc.of("b", 1)));
    }
}
