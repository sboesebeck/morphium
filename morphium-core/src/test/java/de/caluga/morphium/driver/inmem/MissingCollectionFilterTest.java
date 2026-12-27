package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * A read of a missing collection creates nothing (#551), but it still checks its filter like mongod does:
 * a filter that an empty collection refuses is refused for a missing collection as well.
 */
@Tag("inmemory")
public class MissingCollectionFilterTest {

    private static final String DB = "missing_coll_filter";
    private static final String MISSING = "missing";
    private static final String EMPTY = "empty";

    private interface Read {
        Object on(String coll) throws Exception;
    }

    private InMemoryDriver drv;

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        drv.insert(DB, EMPTY, List.of(Doc.of("_id", 1)), null);
        drv.delete(DB, EMPTY, Doc.of("_id", 1), null, true, null, null);
    }

    @AfterEach
    public void tearDown() throws Exception {
        drv.close();
    }

    private static String outcome(Read read, String coll) {
        try {
            return "ok " + read.on(coll);
        } catch (Exception e) {
            Object code = e instanceof MorphiumDriverException mde ? mde.getMongoCode() : null;
            return e.getClass().getSimpleName() + " " + code + " " + e.getMessage();
        }
    }

    @Test
    public void aMissingCollectionAnswersLikeAnEmptyOne() {
        Map<String, Map<String, Object>> filters = new LinkedHashMap<>();
        filters.put("good", Doc.of("a", 1));
        filters.put("unknown regex option", Doc.of("a", Doc.of("$regex", "a", "$options", "q")));
        filters.put("broken regex", Doc.of("a", Doc.of("$regex", "(")));
        filters.put("nested broken regex", Doc.of("$or", List.of(Doc.of("b", 1), Doc.of("a", Doc.of("$regex", "(")))));
        filters.put("unknown operator", Doc.of("a", Doc.of("$foo", 1)));
        filters.put("unknown top level operator", Doc.of("$foo", 1));
        filters.put("$in without a list", Doc.of("a", Doc.of("$in", 5)));
        filters.put("$not with a value", Doc.of("a", Doc.of("$not", 5)));
        filters.put("$elemMatch with a value", Doc.of("a", Doc.of("$elemMatch", 5)));
        filters.put("$mod with one value", Doc.of("a", Doc.of("$mod", List.of(1))));
        filters.put("$expr with an unknown operator", Doc.of("$expr", Doc.of("$foo", 1)));
        filters.put("$where", Doc.of("$where", "this.a == 1"));
        filters.put("$where that does not compile", Doc.of("$where", "this.a ==="));

        StringBuilder differences = new StringBuilder();
        for (boolean javascript : new boolean[] {true, false}) {
            drv.setServerSideJavascriptEnabled(javascript);
            for (Map.Entry<String, Map<String, Object>> f : filters.entrySet()) {
                Map<String, Object> q = f.getValue();
                Map<String, Read> reads = new LinkedHashMap<>();
                reads.put("find", c -> drv.find(DB, c, q, null, null, 0, 0));
                reads.put("count", c -> drv.countWithCollation(DB, c, q, null, null));
                reads.put("distinct", c -> drv.distinct(DB, c, "a", q, null));
                reads.put("aggregation input", c -> drv.findAggregationInput(DB, c, q, null).documents());
                reads.put("delete", c -> drv.delete(DB, c, q, null, true, null, null).get("n"));

                for (Map.Entry<String, Read> r : reads.entrySet()) {
                    String missing = outcome(r.getValue(), MISSING);
                    String empty = outcome(r.getValue(), EMPTY);
                    if (!empty.equals(missing)) {
                        differences.append("\n").append(r.getKey()).append(" / ").append(f.getKey()).append(" / js=").append(javascript)
                        .append("\n  empty:   ").append(empty).append("\n  missing: ").append(missing);
                    }
                }
            }
        }
        assertEquals("", differences.toString());
        assertFalse(drv.exists(DB, MISSING), "a read must not create the collection");
    }

    @Test
    public void countRefusesAnUnknownRegexOptionOnAMissingCollection() {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class,
                () -> drv.countWithCollation(DB, MISSING, Doc.of("a", Doc.of("$regex", "a", "$options", "q")), null, null));
        assertEquals(51108, ((Number) e.getMongoCode()).intValue());
    }
}
