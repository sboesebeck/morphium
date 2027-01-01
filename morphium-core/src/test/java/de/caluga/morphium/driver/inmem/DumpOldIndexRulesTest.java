package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** GitHub #702: an index that was accepted before is still built from a dump and from the primary. */
@Tag("inmemory")
public class DumpOldIndexRulesTest {

    private static void index(InMemoryDriver drv, Map<String, Object> key, Map<String, Object> options) throws Exception {
        drv.createIndex("old", "c", key, options);
    }

    private static List<String> names(InMemoryDriver drv) throws Exception {
        var con = drv.getPrimaryConnection(null);

        try {
            return new ListIndexesCommand(con).setDb("old").setColl("c").execute().stream().map(IndexDescription::getName).sorted().toList();
        } finally {
            drv.releaseConnection(con);
        }
    }

    @Test
    public void indexesAcceptedBeforeAreBuiltAgain(@TempDir Path dir) throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        drv.insert("old", "c", List.of(Doc.of("_id", "1", "a", 1, "b", 2)), null);

        try (var scope = drv.storeAsReceived()) {
            index(drv, Doc.of("a", 1), Doc.of("name", "a_1"));
            index(drv, Doc.of("a", 1), Doc.of("name", "unique_a", "unique", true));
            index(drv, Doc.of("b", 1), Doc.of("name", "a_1"));
            index(drv, Doc.of("c", 1), Doc.of("name", "negative", "expireAfterSeconds", -1));
            index(drv, Doc.of("d", 0), Doc.of("name", "zero"));
            // the same index under another name is still one
            index(drv, Doc.of("c", 1), Doc.of("name", "again", "expireAfterSeconds", 5));
        }

        assertThat(names(drv)).containsExactly("_id_", "a_1", "a_1", "negative", "unique_a", "zero");
        assertThatThrownBy(() -> index(drv, Doc.of("e", 0), Doc.of("name", "now"))).isInstanceOf(MorphiumDriverException.class);
        drv.dumpAllToDirectory(dir.toFile());

        InMemoryDriver target = new InMemoryDriver();
        target.connect();
        var restored = target.restoreAllFromDirectoryResult(dir.toFile());
        assertThat(restored.getFailedFiles()).isEmpty();
        assertThat(restored.getFailedIndexes()).isEmpty();
        assertThat(names(target)).isEqualTo(names(drv));
        assertThat(target.insert("old", "c", List.of(Doc.of("_id", "2", "a", 1)), null)).as("the unique index is built").isNotEmpty();
    }
}
