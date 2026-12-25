package de.caluga.morphium.driver.inmem;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #551 Part A: a dump never leaves its directory and a restore from a directory refuses a
 * database name that is not path safe. Tests operate only below the JUnit temp directory; the
 * "escape" target is always the parent directory INSIDE the temp directory.
 */
@Tag("inmemory")
public class DumpPathSafetyTest {

    private static Map<String, List<Map<String, Object>>> data(String id) {
        Map<String, List<Map<String, Object>>> db = new HashMap<>();
        List<Map<String, Object>> docs = new ArrayList<>();
        docs.add(Doc.of("_id", id, "v", "value-" + id));
        db.put("c", docs);
        return db;
    }

    private static List<String> names(Path dir) throws Exception {
        List<String> names = new ArrayList<>();
        try (var stream = Files.list(dir)) {
            stream.forEach(p -> names.add(p.getFileName().toString()));
        }
        names.sort(String::compareTo);
        return names;
    }

    private Path layout(Path tmp) throws Exception {
        Path parent = tmp.resolve("parent");
        Files.createDirectories(parent);
        Path dump = parent.resolve("dump");
        Files.createDirectories(dump);
        return dump;
    }

    private ListAppender<ILoggingEvent> attachLog() {
        ListAppender<ILoggingEvent> watcher = new ListAppender<>();
        watcher.list = new CopyOnWriteArrayList<>();
        watcher.start();
        ((Logger) LoggerFactory.getLogger(InMemoryDriver.class)).addAppender(watcher);
        return watcher;
    }

    private void detachLog(ListAppender<ILoggingEvent> watcher) {
        ((Logger) LoggerFactory.getLogger(InMemoryDriver.class)).detachAppender(watcher);
    }

    @Test
    public void t1_readCreatedTraversalNameIsSkippedAndNothingAppearsInParent(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        Path parent = dump.getParent();
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        try {
            drv.count("../escape", "c", Doc.of(), null, null);
            drv.store("ok", "c", List.of(Doc.of("_id", "1", "v", "ok")), null);
            int expectedGood = (int) drv.listDatabases().stream()
                    .filter(n -> !n.equals("../escape")).count();

            int written = drv.dumpAllToDirectory(dump.toFile());

            assertEquals(expectedGood, written, "only the good databases must be counted");
            assertEquals(List.of("dump"), names(parent),
                    "nothing may be written into the parent of the dump directory");
            assertFalse(Files.exists(parent.resolve("escape.morphium.gz")),
                    "the traversal database must not produce a file outside the dump directory");
            assertTrue(Files.exists(dump.resolve("ok.morphium.gz")), "the good database must be dumped");
            assertEquals(List.of("../escape"), drv.getLastDumpSkippedDatabases(),
                    "the skipped database must be observable");
        } finally {
            drv.close();
        }
    }

    @Test
    public void t2_overlongDatabaseNameDoesNotAbortTheOtherDatabases(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        Path parent = dump.getParent();
        String longName = "x".repeat(300);
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        try {
            drv.setDatabase(longName, data("long"));
            drv.store("ok", "c", List.of(Doc.of("_id", "1", "v", "ok")), null);

            int written = drv.dumpAllToDirectory(dump.toFile());

            assertTrue(written >= 1, "the other databases must still be dumped");
            assertTrue(Files.exists(dump.resolve("ok.morphium.gz")),
                    "the good database must be dumped despite the over-long name");
            assertEquals(List.of("dump"), names(parent), "nothing may appear in the parent");
            assertTrue(drv.getLastDumpSkippedDatabases().contains(longName),
                    "the failed database must be observable: " + drv.getLastDumpSkippedDatabases());
        } finally {
            drv.close();
        }
    }

    @Test
    public void t3_unsafeNamesCreateNoSubdirectoryAndNoFileOutside(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        Path parent = dump.getParent();
        List<String> bad = List.of("a/b", "a\\b", "bad\u0000name", ".", "..");
        InMemoryDriver drv = new InMemoryDriver();
        try {
            for (String name : bad) {
                drv.setDatabase(name, data("bad"));
            }
            drv.setDatabase("ok", data("ok"));

            int written = drv.dumpAllToDirectory(dump.toFile());

            assertEquals(1, written, "only the good database must be dumped");
            assertTrue(Files.exists(dump.resolve("ok.morphium.gz")), "the good database must be dumped");
            assertEquals(List.of("dump"), names(parent), "nothing may appear in the parent");
            assertEquals(1, names(dump).size(), "no subdirectory or extra file may appear in the dump directory");
            assertEquals(List.of("ok.morphium.gz"), names(dump));
            List<String> expectedSkipped = new ArrayList<>(bad);
            expectedSkipped.sort(String::compareTo);
            assertEquals(expectedSkipped, drv.getLastDumpSkippedDatabases(),
                    "every unsafe name must be observable in the skipped list");
        } finally {
            drv.close();
        }
    }

    @Test
    public void t4_caseCollidingNamesDumpExactlyOneDeterministically(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        InMemoryDriver drv = new InMemoryDriver();
        try {
            drv.setDatabase("abc", data("lower"));
            drv.setDatabase("Abc", data("upper"));

            int written = drv.dumpAllToDirectory(dump.toFile());

            assertEquals(1, written, "only one of the case-colliding databases may be dumped");
            assertEquals(List.of("Abc.morphium.gz"), names(dump),
                    "the deterministic order picks Abc first and skips abc");
            assertEquals(List.of("abc"), drv.getLastDumpSkippedDatabases());
        } finally {
            drv.close();
        }
    }

    @Test
    public void t5_unusualButSafeNamesStillRoundTrip(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        List<String> names = List.of("a.b", "a b", "x".repeat(64), "db-\u00fcmlaut");
        InMemoryDriver src = new InMemoryDriver();
        for (String name : names) {
            src.setDatabase(name, data(name));
        }

        int written = src.dumpAllToDirectory(dump.toFile());
        assertEquals(names.size(), written, "all safe names must be dumped");

        InMemoryDriver target = new InMemoryDriver();
        InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(dump.toFile());
        assertTrue(result.isComplete(), "all safe names must restore: " + result.getFailedFiles());
        assertEquals(names.size(), result.getRestored());
        for (String name : names) {
            Map<String, List<Map<String, Object>>> db = target.getDatabase(name);
            assertNotNull(db, "restored database missing: " + name);
            assertEquals("value-" + name, db.get("c").get(0).get("v"));
        }
    }

    @Test
    public void t6_restoreSkipsCraftedTraversalDbAndNextDumpStaysInside(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        Path parent = dump.getParent();
        InMemoryDriver src = new InMemoryDriver();
        src.setDatabase("../x", data("evil"));
        src.dumpToFile("../x", new File(dump.toFile(), "evil.morphium.gz"));

        InMemoryDriver target = new InMemoryDriver();
        InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(dump.toFile());

        assertEquals(1, result.getTotal());
        assertEquals(0, result.getRestored(), "the crafted dump must not be restored");
        assertFalse(result.isComplete());
        assertEquals(List.of("evil.morphium.gz"), result.getFailedFiles());
        assertFalse(target.listDatabases().contains("../x"));

        target.setDatabase("ok", data("ok"));
        target.dumpAllToDirectory(dump.toFile());
        assertFalse(Files.exists(parent.resolve("x.morphium.gz")),
                "the following dump must not write outside the dump directory");
        assertEquals(List.of("dump"), names(parent));
    }

    @Test
    public void t7_mismatchWarnsAndDuplicateContentDbIsRefused(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        InMemoryDriver src = new InMemoryDriver();
        src.setDatabase("admin", data("admin"));
        src.dumpToFile("admin", new File(dump.toFile(), "ok.morphium.gz"));

        ListAppender<ILoggingEvent> watcher = attachLog();
        InMemoryDriver target = new InMemoryDriver();
        try {
            InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(dump.toFile());
            assertTrue(result.isComplete(), "the mismatched file restores: " + result.getFailedFiles());
            assertTrue(target.listDatabases().contains("admin"), "content db admin must exist");
            assertFalse(target.listDatabases().contains("ok"), "file name must not rename the db");
            boolean warn = watcher.list.stream().anyMatch(ev -> ev.getLevel() == Level.WARN
                    && ev.getFormattedMessage().contains("ok.morphium.gz")
                    && ev.getFormattedMessage().contains("admin"));
            assertTrue(warn, "a mismatch must log a WARN naming both file and database");
        } finally {
            detachLog(watcher);
        }

        // second part: two files with the same content database in one pass
        Path dup = tmp.resolve("dup");
        Files.createDirectories(dup);
        src.dumpToFile("admin", new File(dup.toFile(), "aaa.morphium.gz"));
        src.dumpToFile("admin", new File(dup.toFile(), "bbb.morphium.gz"));

        ListAppender<ILoggingEvent> watcher2 = attachLog();
        InMemoryDriver target2 = new InMemoryDriver();
        try {
            InMemoryDriver.DirectoryRestoreResult result = target2.restoreAllFromDirectoryResult(dup.toFile());
            assertEquals(2, result.getTotal());
            assertEquals(1, result.getRestored(), "only the first file may restore the database");
            assertFalse(result.isComplete());
            assertEquals(List.of("bbb.morphium.gz"), result.getFailedFiles());
            boolean error = watcher2.list.stream().anyMatch(ev -> ev.getLevel() == Level.ERROR
                    && ev.getFormattedMessage().contains("bbb.morphium.gz"));
            assertTrue(error, "the refused duplicate must be logged as ERROR");
        } finally {
            detachLog(watcher2);
        }
    }
}
