package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #686: the filter of listCollections is a query on the returned documents, on every backend */
@Tag("core")
public class ListCollectionsFilterTest extends MultiDriverTestBase {
    private static final String PLAIN = "gh686_orders";
    private static final String CAPPED = "gh686_capped";

    private static void create(Morphium m, String coll, boolean capped) throws Exception {
        CreateCommand cmd = new CreateCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        if (capped) {
            cmd.setCapped(true).setSize(4096);
        }

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static List<Map<String, Object>> list(Morphium m, boolean nameOnly, Map<String, Object> filter) throws Exception {
        ListCollectionsCommand cmd = new ListCollectionsCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase());

        try {
            return cmd.setNameOnly(nameOnly).setFilter(filter).execute().stream()
                    .filter(c -> c.get("name").toString().startsWith("gh686_")).toList();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static List<String> names(Morphium m, boolean nameOnly, Map<String, Object> filter) throws Exception {
        return list(m, nameOnly, filter).stream().map(c -> c.get("name").toString()).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theFilterIsAQuery(Morphium m) throws Exception {
        try (m) {
            create(m, PLAIN, false);
            create(m, CAPPED, true);

            for (boolean nameOnly : List.of(true, false)) {
                assertEquals(List.of(CAPPED, PLAIN), names(m, nameOnly, null));
                assertEquals(List.of(CAPPED, PLAIN), names(m, nameOnly, Doc.of("type", "collection")));
                assertEquals(List.of(), names(m, nameOnly, Doc.of("type", "view")));
                assertEquals(List.of(PLAIN), names(m, nameOnly, Doc.of("name", PLAIN)));
                assertEquals(List.of(), names(m, nameOnly, Doc.of("name", "gh686_order")));
                assertEquals(List.of(PLAIN), names(m, nameOnly, Doc.of("name", Pattern.compile("order"))));
                assertEquals(List.of(), names(m, nameOnly, Doc.of("name", Pattern.compile("^gh686_order$"))));
                assertEquals(List.of(PLAIN), names(m, nameOnly, Doc.of("name", Doc.of("$regex", "^GH686_ORD", "$options", "i"))));
                assertEquals(List.of(PLAIN), names(m, nameOnly, Doc.of("name", Doc.of("$in", List.of(PLAIN, "x")))));
                assertEquals(List.of(CAPPED), names(m, nameOnly, Doc.of("name", Doc.of("$ne", PLAIN))));
                assertEquals(List.of(CAPPED, PLAIN),
                    names(m, nameOnly, Doc.of("$or", List.of(Doc.of("name", PLAIN), Doc.of("name", CAPPED)))));
                // the filter sees what is returned
                assertEquals(nameOnly ? List.of() : List.of(CAPPED), names(m, nameOnly, Doc.of("options.capped", true)));
            }

            assertEquals(Set.of("name", "type"), list(m, true, Doc.of("name", PLAIN)).get(0).keySet());
            Map<String, Object> full = list(m, false, Doc.of("name", PLAIN)).get(0);
            assertEquals("_id_", ((Map<?, ?>) full.get("idIndex")).get("name"));
            assertEquals(false, ((Map<?, ?>) full.get("info")).get("readOnly"));
            assertEquals(List.of(PLAIN), m.getDriver().listCollections(m.getDatabase(), "686_ord"));
        }
    }
}
