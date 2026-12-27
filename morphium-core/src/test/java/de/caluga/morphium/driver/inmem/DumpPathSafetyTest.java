package de.caluga.morphium.driver.inmem;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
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

    private static String readGzip(Path file) throws Exception {
        try (GZIPInputStream in = new GZIPInputStream(Files.newInputStream(file));
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            in.transferTo(out);
            return out.toString(StandardCharsets.UTF_8);
        }
    }

    private static void writeGzip(Path file, String json) throws Exception {
        try (GZIPOutputStream out = new GZIPOutputStream(Files.newOutputStream(file))) {
            out.write(json.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void rewriteContentDb(Path sourceDump, Path targetDump, String rawJsonValue) throws Exception {
        String json = readGzip(sourceDump);
        String rewritten = json.replaceFirst("\"db\"\\s*:\\s*\"[^\"]*\"", "\"db\" : " + rawJsonValue);
        assertFalse(rewritten.equals(json), "the dump root must contain a db entry to rewrite");
        writeGzip(targetDump, rewritten);
    }

    @Test
    public void t1_readCreatedTraversalNameIsSkippedAndNothingAppearsInParent(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        Path parent = dump.getParent();
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        try {
            // A read no longer materializes a missing database, so seed the traversal name directly;
            // this test is about the dump refusing to write it, not about how it got stored.
            drv.setDatabase("../escape", data("escape"));
            drv.store("ok", "c", List.of(Doc.of("_id", "1", "v", "ok")), null);

            int written = drv.dumpAllToDirectory(dump.toFile());

            // connect() creates local/admin/test; ok is the one data database in this test
            assertEquals(4, written, "local, admin, test and ok must be dumped");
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

            // connect() creates local/admin/test; the over-long name is not a safe file name
            assertEquals(4, written, "local, admin, test and ok must be dumped");
            assertTrue(Files.exists(dump.resolve("ok.morphium.gz")),
                    "the good database must be dumped despite the over-long name");
            assertEquals(List.of("dump"), names(parent), "nothing may appear in the parent");
            assertEquals(List.of(longName), drv.getLastDumpSkippedDatabases(),
                    "the unsafe over-long name must be observable");
        } finally {
            drv.close();
        }
    }

    // review of #551: the dump is written to <db>.morphium.gz.tmp first, so a name of 240 to 243 bytes
    // passed a check on <db>.morphium.gz and then failed every dump pass with "File name too long"
    @Test
    public void t2b_nameWhoseTmpFileIsTooLongIsSkippedNotFatal(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        String fits = "y".repeat(239);
        String tmpTooLong = "x".repeat(240);
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        try {
            drv.setDatabase(fits, data("fits"));
            drv.setDatabase(tmpTooLong, data("long"));

            int written = drv.dumpAllToDirectory(dump.toFile());

            assertEquals(4, written, "local, admin, test and the 239 byte name must be dumped");
            assertTrue(Files.exists(dump.resolve(fits + ".morphium.gz")), "a 239 byte name still fits");
            assertEquals(List.of(tmpTooLong), drv.getLastDumpSkippedDatabases());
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
    public void t4_caseOnlyDifferingNamesAreBothAttemptedAndNeitherSkipped(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        InMemoryDriver drv = new InMemoryDriver();
        try {
            drv.setDatabase("abc", data("lower"));
            drv.setDatabase("Abc", data("upper"));

            int written = drv.dumpAllToDirectory(dump.toFile());

            assertEquals(2, written, "both databases must be attempted and written");
            assertTrue(drv.getLastDumpSkippedDatabases().isEmpty(),
                    "no case-collision rule may skip one of them: " + drv.getLastDumpSkippedDatabases());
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
    public void t7_mismatchWarnsAndDuplicateContentDbIsIgnoredNotFailed(@TempDir Path tmp) throws Exception {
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

        // second part: two files with the same content database, no exact-name file
        Path dup = tmp.resolve("dup");
        Files.createDirectories(dup);
        src.dumpToFile("admin", new File(dup.toFile(), "aaa.morphium.gz"));
        src.dumpToFile("admin", new File(dup.toFile(), "bbb.morphium.gz"));

        ListAppender<ILoggingEvent> watcher2 = attachLog();
        InMemoryDriver target2 = new InMemoryDriver();
        try {
            InMemoryDriver.DirectoryRestoreResult result = target2.restoreAllFromDirectoryResult(dup.toFile());
            assertEquals(1, result.getTotal(), "the losing duplicate is ignored, not counted");
            assertEquals(1, result.getRestored(), "last in sorted order restores the database");
            assertTrue(result.isComplete(), "an ignored stray copy must not mark the restore partial");
            assertTrue(result.getFailedFiles().isEmpty(), "losing duplicate must not be failed: "
                    + result.getFailedFiles());
            boolean warn = watcher2.list.stream().anyMatch(ev -> ev.getLevel() == Level.WARN
                    && ev.getFormattedMessage().contains("aaa.morphium.gz")
                    && ev.getFormattedMessage().contains("bbb.morphium.gz"));
            assertTrue(warn, "the losing duplicate must be logged as WARN naming both files");
        } finally {
            detachLog(watcher2);
        }
    }

    @Test
    public void f1_relativeDumpDirectoryDumpsAndRestores(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        Files.createDirectories(dump.resolve("x"));
        Path cwd = Paths.get("").toAbsolutePath();
        Path rel = cwd.relativize(dump.toAbsolutePath());
        File relativeDump = new File(rel.toString() + File.separator + "x" + File.separator + "..");
        assertFalse(relativeDump.isAbsolute(), "precondition: the dump directory argument is relative");

        InMemoryDriver src = new InMemoryDriver();
        src.setDatabase("ok", data("ok"));
        int written = src.dumpAllToDirectory(relativeDump);
        assertEquals(1, written, "a relative directory must not make every database unsafe");
        assertEquals(List.of("ok.morphium.gz", "x"), names(dump));

        InMemoryDriver target = new InMemoryDriver();
        InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(relativeDump);
        assertTrue(result.isComplete(), "a relative directory must restore: " + result.getFailedFiles());
        assertEquals(1, result.getRestored());
        assertEquals("value-ok", target.getDatabase("ok").get("c").get(0).get("v"));
    }

    @Test
    public void f1_pathSafetyPredicateHandlesRelativeAndEmptyBases() throws Exception {
        Method predicate = InMemoryDriver.class.getDeclaredMethod(
                "isSafeDumpDatabaseName", File.class, String.class, boolean.class);
        predicate.setAccessible(true);
        for (File base : List.of(new File("."), new File("./"), new File("x/.."))) {
            assertEquals(Boolean.TRUE, predicate.invoke(null, base, "ok", true),
                    "base '" + base + "' must not count every database as unsafe");
            assertEquals(Boolean.FALSE, predicate.invoke(null, base, "../x", true),
                    "base '" + base + "' must still refuse traversal");
        }
    }

    @Test
    public void f3_exactNamedFileWinsOverStaleCopies(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        InMemoryDriver src = new InMemoryDriver();
        src.setDatabase("mydb", data("stale"));
        List<String> staleNames = List.of(
                "mydb-old.morphium.gz", "mydb copy.morphium.gz", "mydb.bak.morphium.gz",
                "mydb0.morphium.gz");
        for (String stale : staleNames) {
            src.dumpToFile("mydb", new File(dump.toFile(), stale));
        }
        src.setDatabase("mydb", data("real"));
        src.dumpToFile("mydb", new File(dump.toFile(), "mydb.morphium.gz"));

        ListAppender<ILoggingEvent> watcher = attachLog();
        InMemoryDriver target = new InMemoryDriver();
        try {
            InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(dump.toFile());
            assertTrue(result.isComplete(), "stale copies must not make the restore partial: "
                    + result.getFailedFiles());
            assertEquals(1, result.getRestored());
            assertEquals(1, result.getTotal(), "only the winning file counts");
            assertTrue(result.getFailedFiles().isEmpty());
            assertEquals("value-real", target.getDatabase("mydb").get("c").get(0).get("v"),
                    "the exact-named file must win regardless of sort order");
            for (String stale : staleNames) {
                boolean warn = watcher.list.stream().anyMatch(ev -> ev.getLevel() == Level.WARN
                        && ev.getFormattedMessage().contains(stale)
                        && ev.getFormattedMessage().contains("mydb.morphium.gz"));
                assertTrue(warn, "losing copy " + stale + " must be logged at WARN naming both files");
            }
        } finally {
            detachLog(watcher);
            target.close();
            src.close();
        }
    }

    @Test
    public void f3_withoutExactNamedFileLastInSortedOrderWinsDeterministically(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        InMemoryDriver src = new InMemoryDriver();
        // create zzz first and aaa second; the sorted listing ends with zzz, so zzz must win
        src.setDatabase("mydb", data("zzz-first"));
        src.dumpToFile("mydb", new File(dump.toFile(), "zzz.morphium.gz"));
        src.setDatabase("mydb", data("aaa-second"));
        src.dumpToFile("mydb", new File(dump.toFile(), "aaa.morphium.gz"));

        ListAppender<ILoggingEvent> watcher = attachLog();
        InMemoryDriver target = new InMemoryDriver();
        try {
            InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(dump.toFile());
            assertTrue(result.isComplete(), "the losing duplicate must not be a failure: "
                    + result.getFailedFiles());
            assertEquals(1, result.getRestored());
            assertEquals(1, result.getTotal());
            assertEquals("value-zzz-first", target.getDatabase("mydb").get("c").get(0).get("v"),
                    "deterministic sort order must make the lexicographically last file win");
            boolean warn = watcher.list.stream().anyMatch(ev -> ev.getLevel() == Level.WARN
                    && ev.getFormattedMessage().contains("aaa.morphium.gz")
                    && ev.getFormattedMessage().contains("zzz.morphium.gz"));
            assertTrue(warn, "the losing duplicate must be logged at WARN naming both files");
        } finally {
            detachLog(watcher);
            target.close();
            src.close();
        }
    }

    @Test
    public void f4_readOnlyDumpDirectoryThrowsIOException(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        InMemoryDriver drv = new InMemoryDriver();
        drv.setDatabase("ok", data("ok"));
        try {
            boolean changed = dump.toFile().setWritable(false);
            Assumptions.assumeTrue(changed, "could not make the dump directory read-only");
            try {
                Assumptions.assumeFalse(Files.isWritable(dump),
                        "platform ignores directory write permissions (running as root?)");
                IOException thrown = assertThrows(IOException.class,
                        () -> drv.dumpAllToDirectory(dump.toFile()),
                        "a failed write must not look like success");
                assertTrue(thrown.getMessage().contains("ok"),
                        "the exception must name the failed database: " + thrown.getMessage());
                assertNotNull(thrown.getCause(), "the first write failure must be attached as cause");
                assertTrue(drv.getLastDumpSkippedDatabases().contains("ok"));
            } finally {
                dump.toFile().setWritable(true);
            }
        } finally {
            drv.close();
        }
    }

    @Test
    public void f5_loneSurrogateDatabaseNameIsSkippedNotFatal(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        Path parent = dump.getParent();
        String bad = "s\ud800t";
        InMemoryDriver drv = new InMemoryDriver();
        try {
            drv.setDatabase(bad, data("bad"));
            drv.setDatabase("ok", data("ok"));

            int written = drv.dumpAllToDirectory(dump.toFile());

            assertEquals(1, written, "the safe database must still be dumped");
            assertTrue(Files.exists(dump.resolve("ok.morphium.gz")));
            assertEquals(List.of(bad), drv.getLastDumpSkippedDatabases(),
                    "the lone-surrogate name must be reported as skipped");
            assertEquals(List.of("dump"), names(parent), "nothing may appear in the parent");
        } finally {
            drv.close();
        }
    }

    @Test
    public void f6_restoreRefusesNonStringContentDb(@TempDir Path tmp) throws Exception {
        Path dump = layout(tmp);
        InMemoryDriver src = new InMemoryDriver();
        src.setDatabase("ok", data("ok"));
        Path base = tmp.resolve("base.morphium.gz");
        src.dumpToFile("ok", base.toFile());

        Map<String, String> crafted = new java.util.LinkedHashMap<>();
        crafted.put("num.morphium.gz", "123");
        crafted.put("map.morphium.gz", "{\"a\":1}");
        crafted.put("list.morphium.gz", "[1,2]");
        crafted.put("bool.morphium.gz", "true");
        crafted.put("null.morphium.gz", "null");
        for (Map.Entry<String, String> e : crafted.entrySet()) {
            rewriteContentDb(base, dump.resolve(e.getKey()), e.getValue());
        }

        InMemoryDriver target = new InMemoryDriver();
        InMemoryDriver.DirectoryRestoreResult result = target.restoreAllFromDirectoryResult(dump.toFile());
        List<String> expectedFailed = new ArrayList<>(crafted.keySet());
        expectedFailed.sort(String::compareTo);
        assertEquals(0, result.getRestored(), "no non-string content db may be restored");
        assertEquals(expectedFailed.size(), result.getTotal());
        assertEquals(expectedFailed, result.getFailedFiles());
        assertFalse(result.isComplete());
        assertTrue(target.listDatabases().isEmpty(),
                "no database may appear from a non-string content db: " + target.listDatabases());
    }
}
