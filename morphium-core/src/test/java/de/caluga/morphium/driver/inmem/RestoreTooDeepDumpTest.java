package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;

/** A dump that overflows the stack is one failed file, it does not end the restore of the directory. */
@Tag("inmemory")
public class RestoreTooDeepDumpTest {

    private static void dump(File dir, String db) throws Exception {
        InMemoryDriver src = new InMemoryDriver();
        src.connect();

        try {
            src.insert(db, "coll", new ArrayList<>(List.of(Doc.of("_id", 1))), null, true);
            src.dumpToFile(db, new File(dir, db + ".morphium.gz"));
        } finally {
            src.close();
        }
    }

    @Test
    public void theFollowingFilesAreStillRestored(@TempDir Path tmp) throws Exception {
        File dir = tmp.toFile();
        dump(dir, "db_a");
        dump(dir, "db_c");
        String json = "{\"db\":\"db_b\",\"data\":{\"coll\":[{\"x\":" + "{\"a\":".repeat(500_000) + "1" + "}".repeat(500_000) + "}]}}";

        try (OutputStream out = new GZIPOutputStream(new FileOutputStream(new File(dir, "db_b.morphium.gz")))) {
            out.write(json.getBytes(StandardCharsets.UTF_8));
        }

        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();

        try {
            InMemoryDriver.DirectoryRestoreResult result = drv.restoreAllFromDirectoryResult(dir);

            assertThat(result.isComplete()).isFalse();
            assertThat(result.getRestored()).isEqualTo(2);
            assertThat(result.getTotal()).isEqualTo(3);
            assertThat(drv.listDatabases()).contains("db_a", "db_c").doesNotContain("db_b");
        } finally {
            drv.close();
        }
    }
}
