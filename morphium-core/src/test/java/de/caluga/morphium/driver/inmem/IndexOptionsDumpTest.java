package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.ListIndexesCommand;

/** the options of an index survive a dump, and the application can create its index again after the restore */
@Tag("inmemory")
public class IndexOptionsDumpTest {

    private static final String DB = "idx_options_dump";

    @TempDir
    Path tmp;

    private record Case(String coll, Map<String, Object> key, Map<String, Object> options) {
    }

    private static List<Case> cases() {
        Map<String, Object> compound = new LinkedHashMap<>();
        compound.put("a", 1);
        compound.put("t", "text");
        return List.of(
            new Case("text", Doc.of("t", "text"), Doc.of()),
            new Case("textw", compound, Doc.of("weights", Doc.of("t", 7, "x", 2), "default_language", "german", "language_override", "lang")),
            new Case("textwild", Doc.of("$**", "text"), Doc.of()),
            new Case("wildcard", Doc.of("$**", 1), Doc.of("wildcardProjection", Doc.of("a", 1))),
            new Case("geo2d", Doc.of("p", "2d"), Doc.of("min", -10.5, "max", 10.5, "bits", 20)),
            new Case("sphere", Doc.of("g", "2dsphere"), Doc.of("2dsphereIndexVersion", 3)),
            new Case("collation", Doc.of("c", 1), Doc.of("collation", Doc.of("locale", "de", "strength", 2))),
            new Case("storage", Doc.of("z", 1), Doc.of("storageEngine", Doc.of("wiredTiger", Doc.of()))),
            new Case("hidden", Doc.of("h", 1), Doc.of("hidden", true)));
    }

    private static void create(InMemoryDriver drv, Case c) throws Exception {
        Map<String, Object> options = new LinkedHashMap<>(c.options());
        options.put("name", c.coll());
        drv.createIndexes(DB, c.coll(), List.of(new InMemoryDriver.IndexRequest(c.key(), options)));
    }

    private static List<Map<String, Object>> listing(InMemoryDriver drv, String coll) throws Exception {
        var con = drv.getPrimaryConnection(null);

        try {
            var cmd = new ListIndexesCommand(con).setDb(DB).setColl(coll);
            var cursor = con.getAnswerFor(con.sendCommand(cmd), 100);
            List<Map<String, Object>> ret = new java.util.ArrayList<>();
            cursor.forEachRemaining(ret::add);
            return ret;
        } finally {
            drv.releaseConnection(con);
        }
    }

    private InMemoryDriver restore(InMemoryDriver src) throws Exception {
        File f = tmp.resolve(DB + ".morphium.gz").toFile();
        src.dumpToFile(DB, f);
        InMemoryDriver dst = new InMemoryDriver();
        dst.connect();
        dst.restoreFromFile(f);
        return dst;
    }

    @Test
    public void optionsSurviveADumpAndTheOriginalCanBeCreatedAgain() throws Exception {
        InMemoryDriver src = new InMemoryDriver();
        src.connect();

        for (Case c : cases()) {
            create(src, c);
        }

        InMemoryDriver dst = restore(src);

        for (Case c : cases()) {
            assertThat(listing(dst, c.coll())).as(c.coll()).isEqualTo(listing(src, c.coll()));
            create(dst, c);
            create(src, c);
        }
    }

    /** an older version listed and dumped a text index with weights of 1 and no language */
    @Test
    public void aTextIndexOfAnOlderDumpIsThePlainOne() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        Case plain = new Case("text", Doc.of("t", "text"), Doc.of());

        try (var scope = drv.storeAsReceived()) {
            create(drv, new Case("text", plain.key(), Doc.of("weights", Doc.of("t", 1), "textIndexVersion", 3)));
        }

        create(drv, plain);
        assertThatThrownBy(() -> create(drv, new Case("text", plain.key(), Doc.of("weights", Doc.of("t", 3)))))
        .isInstanceOf(MorphiumDriverException.class).extracting("mongoCode").isEqualTo(85);
    }
}
