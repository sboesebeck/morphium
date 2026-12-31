package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-214: databases whose names a file system folds together have their own dump files, and a
 * directory written by an older version keeps one restorable file per database.
 */
@Tag("inmemory")
public class DumpNameEncodingTest {

    private static Map<String, List<Map<String, Object>>> data(String marker) {
        Map<String, List<Map<String, Object>>> db = new HashMap<>();
        db.put("c", new ArrayList<>(List.of(Doc.of("_id", "1", "v", marker))));
        return db;
    }

    private static InMemoryDriver driver(String... dbsAndMarkers) {
        InMemoryDriver drv = new InMemoryDriver();

        for (int i = 0; i < dbsAndMarkers.length; i += 2) {
            drv.setDatabase(dbsAndMarkers[i], data(dbsAndMarkers[i + 1]));
        }

        return drv;
    }

    /** the exact spelling of the files, not what File.exists answers on a case insensitive file system */
    private static List<String> names(Path dir) throws IOException {
        try (var files = Files.list(dir)) {
            return files.map(p -> p.getFileName().toString()).sorted().collect(Collectors.toList());
        }
    }

    private static String content(InMemoryDriver drv, String db) {
        Map<String, List<Map<String, Object>>> d = drv.getDatabase(db);
        return d == null ? null : (String) d.get("c").get(0).get("v");
    }

    private static InMemoryDriver restore(Path dir) throws IOException {
        InMemoryDriver target = new InMemoryDriver();
        InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(dir.toFile());
        assertThat(result.getFailedFiles()).isEmpty();
        return target;
    }

    private static void legacyDump(Path dir, String fileName, String db, String marker, long created) throws Exception {
        Path file = dir.resolve(fileName);
        driver(db, marker).dumpToFile(db, file.toFile());
        String json;

        try (var in = new GZIPInputStream(Files.newInputStream(file))) {
            json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }

        try (var out = new GZIPOutputStream(Files.newOutputStream(file))) {
            out.write(json.replaceFirst("\"_id\" *: *\\d+", "\"_id\" : " + created).getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    public void fileNames() {
        assertThat(InMemoryDriver.dumpFileName("shop")).isEqualTo("shop.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("a b")).isEqualTo("a b.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("a.b")).isEqualTo("a.b.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("Shop")).isEqualTo("~53686f70.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("\u00fc")).isEqualTo("~c3bc.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("u\u0308")).isEqualTo("~75cc88.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("con")).isEqualTo("~636f6e.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("lpt1.x")).startsWith("~");
        assertThat(InMemoryDriver.dumpFileName("~ab")).isEqualTo("~7e6162.morphium.gz");
        assertThat(InMemoryDriver.dumpFileName("s\ud800t")).isNull();
        assertThat(InMemoryDriver.dumpFileName("A".repeat(119))).hasSize(239 + ".morphium.gz".length()).startsWith("~41");
        assertThat(InMemoryDriver.dumpFileName("A".repeat(120))).startsWith("~h").hasSize(66 + ".morphium.gz".length());
        assertThat(InMemoryDriver.dumpFileName("y".repeat(239))).isEqualTo("y".repeat(239) + ".morphium.gz");
    }

    @Test
    public void namesThatAFileSystemFoldsEachKeepTheirData(@TempDir Path dir) throws Exception {
        List<String> dbs = List.of("shop", "Shop", "\u00fc", "u\u0308", "\u00df", "ss", "\u212a", "k", "\u017f", "s", "A".repeat(130), "a".repeat(130));
        InMemoryDriver src = new InMemoryDriver();
        dbs.forEach(db -> src.setDatabase(db, data(db)));

        assertThat(src.dumpAllToDirectory(dir.toFile())).isEqualTo(dbs.size());
        assertThat(names(dir)).hasSize(dbs.size());
        InMemoryDriver target = restore(dir);
        dbs.forEach(db -> assertThat(content(target, db)).as(db).isEqualTo(db));
    }

    @Test
    public void legacyFileIsRenamedBeforeTheDump(@TempDir Path dir) throws Exception {
        legacyDump(dir, "Shop.morphium.gz", "Shop", "old", 1);
        legacyDump(dir, "Gone.morphium.gz", "Gone", "not loaded", 1);
        driver("Shop", "new").dumpAllToDirectory(dir.toFile());

        assertThat(names(dir)).containsExactly("~476f6e65.morphium.gz", "~53686f70.morphium.gz");
        InMemoryDriver target = restore(dir);
        assertThat(content(target, "Shop")).isEqualTo("new");
        assertThat(content(target, "Gone")).isEqualTo("not loaded");
    }

    /** a case insensitive file system kept the first spelling and the content of the other database */
    @Test
    public void legacyFileWithAnotherSpellingThanItsContent(@TempDir Path dir) throws Exception {
        legacyDump(dir, "Shop.morphium.gz", "shop", "lower", 1);
        driver("other", "o").dumpAllToDirectory(dir.toFile());
        List<String> files = names(dir);
        assertThat(files).hasSize(2);

        if (Files.exists(dir.resolve("SHOP.MORPHIUM.GZ"))) {
            assertThat(files).containsExactly("other.morphium.gz", "shop.morphium.gz");
        }

        assertThat(content(restore(dir), "shop")).isEqualTo("lower");
    }

    /** the file has the name of the database that is dumped and holds another one, which is not loaded */
    @Test
    public void dumpDoesNotOverwriteAnotherDatabase(@TempDir Path dir) throws Exception {
        legacyDump(dir, "shop.morphium.gz", "Shop", "upper", 1);
        driver("shop", "lower").dumpAllToDirectory(dir.toFile());

        assertThat(names(dir)).containsExactly("shop.morphium.gz", "~53686f70.morphium.gz");
        InMemoryDriver target = restore(dir);
        assertThat(content(target, "shop")).isEqualTo("lower");
        assertThat(content(target, "Shop")).isEqualTo("upper");
    }

    @Test
    public void restoreTakesTheLaterOfLegacyAndEncodedName(@TempDir Path tmp) throws Exception {
        for (boolean legacyLater : new boolean[] {true, false}) {
            Path dir = Files.createDirectories(tmp.resolve("r" + legacyLater));
            legacyDump(dir, "Shop.morphium.gz", "Shop", "legacy", legacyLater ? 2000 : 1000);
            legacyDump(dir, "~53686f70.morphium.gz", "Shop", "encoded", 1500);
            assertThat(content(restore(dir), "Shop")).isEqualTo(legacyLater ? "legacy" : "encoded");
            assertThat(names(dir)).containsExactly("Shop.morphium.gz", "~53686f70.morphium.gz");

            // the dump of a driver that does not have the database keeps the later one
            driver("other", "o").dumpAllToDirectory(dir.toFile());
            assertThat(names(dir)).hasSize(3).contains("~53686f70.morphium.gz")
                .anyMatch(n -> n.endsWith(".morphium.gz.superseded"));
            assertThat(content(restore(dir), "Shop")).isEqualTo(legacyLater ? "legacy" : "encoded");
        }
    }

    @Test
    public void oldDirectoryRestoresAsBeforeAndCopiesStay(@TempDir Path dir) throws Exception {
        legacyDump(dir, "Shop.morphium.gz", "Shop", "real", 1);
        legacyDump(dir, "Shop copy.morphium.gz", "Shop", "copy", 9);
        assertThat(content(restore(dir), "Shop")).isEqualTo("real");

        driver("other", "o").dumpAllToDirectory(dir.toFile());
        assertThat(names(dir)).containsExactly("Shop copy.morphium.gz", "other.morphium.gz", "~53686f70.morphium.gz");
        assertThat(content(restore(dir), "Shop")).isEqualTo("real");
    }

    @Test
    public void unreadableFileIsSetAsideOnlyWhenItWouldBeOverwritten(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("broken.morphium.gz"), "no gzip");
        Files.writeString(dir.resolve("Other.morphium.gz"), "no gzip");
        driver("broken", "b").dumpAllToDirectory(dir.toFile());

        assertThat(names(dir)).containsExactly("Other.morphium.gz", "broken.morphium.gz", "broken.morphium.gz.superseded");
        assertThat(Files.readString(dir.resolve("broken.morphium.gz.superseded"))).isEqualTo("no gzip");
    }

    @Test
    public void failingRenameLeavesTheDatabaseUndumped(@TempDir Path dir) throws Exception {
        legacyDump(dir, "Shop.morphium.gz", "Shop", "old", 1);
        InMemoryDriver drv = new InMemoryDriver() {
            @Override
            void moveDumpFile(Path from, Path to) throws IOException {
                throw new IOException("refused");
            }
        };
        drv.setDatabase("Shop", data("new"));
        drv.setDatabase("ok", data("ok"));

        assertThatThrownBy(() -> drv.dumpAllToDirectory(dir.toFile())).isInstanceOf(IOException.class).hasMessageContaining("Shop");
        assertThat(drv.getLastDumpSkippedDatabases()).containsExactly("Shop");
        assertThat(names(dir)).containsExactly("Shop.morphium.gz", "ok.morphium.gz");
        assertThat(content(restore(dir), "Shop")).isEqualTo("old");
    }
}
