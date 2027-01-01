package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** GitHub #700: a database that was dropped is not restored, its dump file is kept under another name. */
@Tag("inmemory")
public class DumpDroppedDatabaseTest {

    private static void put(InMemoryDriver drv, String db, String marker) {
        Map<String, List<Map<String, Object>>> data = new HashMap<>();
        data.put("c", new ArrayList<>(List.of(Doc.of("_id", "1", "v", marker))));
        drv.setDatabase(db, data);
    }

    private static List<String> names(Path dir) throws IOException {
        try (var files = Files.list(dir)) {
            return files.map(p -> p.getFileName().toString()).sorted().collect(Collectors.toList());
        }
    }

    private static Map<String, String> restored(Path dir) throws IOException {
        InMemoryDriver target = new InMemoryDriver();
        assertThat(target.restoreAllFromDirectoryResult(dir.toFile()).getFailedFiles()).isEmpty();
        Map<String, String> ret = new HashMap<>();

        for (String db : target.listDatabases()) {
            if (target.getDatabase(db).containsKey("c")) {
                ret.put(db, (String) target.getDatabase(db).get("c").get(0).get("v"));
            }
        }

        return ret;
    }

    @Test
    public void aDroppedDatabaseStaysDropped(@TempDir Path dir) throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        put(drv, "gone", "g");
        put(drv, "Shop", "s");
        put(drv, "kept", "k");
        drv.dumpAllToDirectory(dir.toFile());
        drv.drop("gone", null);
        drv.drop("Shop", null);
        drv.dumpAllToDirectory(dir.toFile());

        assertThat(restored(dir)).containsOnlyKeys("kept");
        // nothing is deleted
        assertThat(names(dir)).containsExactly("gone.dropped", "kept.morphium.gz", "~53686f70.dropped");
        Files.move(dir.resolve("gone.dropped"), dir.resolve("gone.morphium.gz"));
        assertThat(restored(dir)).containsEntry("gone", "g");
    }

    @Test
    public void onlyTheLastDroppedFileOfADatabaseIsKept(@TempDir Path dir) throws Exception {
        InMemoryDriver drv = new InMemoryDriver();

        for (int i = 0; i < 5; i++) {
            put(drv, "temp", "run" + i);
            drv.dumpAllToDirectory(dir.toFile());
            drv.drop("temp", null);
            drv.dumpAllToDirectory(dir.toFile());
        }

        assertThat(names(dir)).containsExactly("temp.dropped");
        Files.move(dir.resolve("temp.dropped"), dir.resolve("temp.morphium.gz"));
        assertThat(restored(dir)).containsEntry("temp", "run4");
    }

    @Test
    public void aDatabaseThatWasNeverLoadedKeepsItsFile(@TempDir Path dir) throws Exception {
        InMemoryDriver first = new InMemoryDriver();
        put(first, "unseen", "u");
        first.dumpAllToDirectory(dir.toFile());

        InMemoryDriver other = new InMemoryDriver();
        put(other, "other", "o");
        other.drop("unseen", null);
        other.dumpAllToDirectory(dir.toFile());

        assertThat(restored(dir)).containsEntry("unseen", "u");
    }

    @Test
    public void aDatabaseThatWasCreatedAgainIsDumped(@TempDir Path dir) throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        put(drv, "again", "old");
        drv.dumpAllToDirectory(dir.toFile());
        drv.drop("again", null);
        put(drv, "again", "new");
        drv.dumpAllToDirectory(dir.toFile());

        assertThat(names(dir)).containsExactly("again.morphium.gz");
        assertThat(restored(dir)).containsEntry("again", "new");
    }

    @Test
    public void everyDirectoryOfADriverIsHandled(@TempDir Path tmp) throws Exception {
        Path a = tmp.resolve("a");
        Path b = tmp.resolve("b");
        InMemoryDriver drv = new InMemoryDriver();
        put(drv, "gone", "g");
        drv.dumpAllToDirectory(a.toFile());
        drv.dumpAllToDirectory(b.toFile());
        drv.drop("gone", null);
        drv.dumpAllToDirectory(a.toFile());
        drv.dumpAllToDirectory(b.toFile());

        assertThat(names(a)).containsExactly("gone.dropped");
        assertThat(names(b)).containsExactly("gone.dropped");
        // a file that is put there later is somebody's decision to restore it
        Files.move(a.resolve("gone.dropped"), a.resolve("gone.morphium.gz"));
        drv.dumpAllToDirectory(a.toFile());
        assertThat(names(a)).containsExactly("gone.morphium.gz");
    }

    /** a dump file of an older version, named after the database, is set aside too */
    @Test
    public void aFileOfAnOlderVersionIsSetAside(@TempDir Path dir) throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        put(drv, "Shop", "s");
        drv.dumpToFile("Shop", dir.resolve("Shop.morphium.gz").toFile());
        drv.drop("Shop", null);
        drv.dumpAllToDirectory(dir.toFile());

        assertThat(restored(dir)).doesNotContainKey("Shop");
        assertThat(names(dir)).filteredOn(n -> n.endsWith(".dropped")).containsExactly("~53686f70.dropped");
    }
}
