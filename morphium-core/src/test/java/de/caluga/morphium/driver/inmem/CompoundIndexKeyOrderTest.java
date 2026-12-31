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
import de.caluga.morphium.driver.commands.DropIndexesCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;

/**
 * MOR-163: the order of the fields of a compound index is part of it. Measured on mongod 9.0.4:
 * {a:1,b:1} and {b:1,a:1} are two indexes, listed with their keys in order, and dropIndex by key
 * removes the one with that order.
 */
@Tag("inmemory")
public class CompoundIndexKeyOrderTest {

    private static final String DB = "index_order";
    private static final String COLL = "data";

    private InMemoryDriver drv;

    @BeforeEach
    public void setUp() {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        drv.close();
    }

    /** name and key fields, in order, of every index but _id */
    private List<String> indexes(InMemoryDriver driver) throws Exception {
        var con = driver.getPrimaryConnection(null);

        try {
            List<String> ret = new ArrayList<>();

            for (var i : new ListIndexesCommand(con).setDb(DB).setColl(COLL).execute()) {
                if (!i.getKey().containsKey("_id")) {
                    ret.add(i.getName() + " " + String.join(",", i.getKey().keySet()));
                }
            }

            return ret;
        } finally {
            driver.releaseConnection(con);
        }
    }

    private void create(Map<String, Object> key) throws Exception {
        drv.createIndex(DB, COLL, key, new java.util.HashMap<>());
    }

    @Test
    public void keysAndGeneratedNamesKeepTheirOrder() throws Exception {
        create(Doc.of("zz", 1, "b", 1, "a", -1));

        assertThat(indexes(drv)).containsExactly("zz_1_b_1_a_-1 zz,b,a");
    }

    @Test
    public void theSameFieldsInAnotherOrderAreAnotherIndex() throws Exception {
        create(Doc.of("a", 1, "b", 1));
        create(Doc.of("b", 1, "a", 1));
        create(Doc.of("a", 1, "b", 1));

        assertThat(indexes(drv)).containsExactly("a_1_b_1 a,b", "b_1_a_1 b,a");

        new DropIndexesCommand(drv).setDb(DB).setColl(COLL).setIndex("b_1_a_1").execute();
        assertThat(indexes(drv)).containsExactly("a_1_b_1 a,b");
    }

    @Test
    public void aTransactionCreatesBothOrders() throws Exception {
        drv.startTransaction(false);
        create(Doc.of("a", 1, "b", 1));
        create(Doc.of("b", 1, "a", 1));
        drv.commitTransaction();

        assertThat(indexes(drv)).containsExactly("a_1_b_1 a,b", "b_1_a_1 b,a");
    }

    @Test
    public void aDumpKeepsBothIndexesAndTheirOrder() throws Exception {
        drv.insert(DB, COLL, List.of(Doc.of("a", 1, "b", 2)), null, true);
        create(Doc.of("b", 1, "a", 1));
        create(Doc.of("a", 1, "b", 1));
        var out = new java.io.ByteArrayOutputStream();
        drv.dump(null, DB, out);

        InMemoryDriver restored = new InMemoryDriver();
        restored.connect();

        try {
            restored.restore(new java.io.ByteArrayInputStream(out.toByteArray()));
            assertThat(indexes(restored)).containsExactly("b_1_a_1 b,a", "a_1_b_1 a,b");
        } finally {
            restored.close();
        }
    }
}
