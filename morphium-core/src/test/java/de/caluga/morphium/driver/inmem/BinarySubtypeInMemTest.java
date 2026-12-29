package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import org.bson.types.Binary;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.InsertMongoCommand;

/** GH-626: the InMemoryDriver keeps the subtype of a binary in its store, its dumps and its comparisons. */
@Tag("inmemory")
public class BinarySubtypeInMemTest {

    private static final String DB = "binary_subtype";
    private static final byte[] DATA = {1, 2, 3};

    private static InMemoryDriver driver() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        return drv;
    }

    @Test
    public void aDumpKeepsTheSubtype(@TempDir Path dir) throws Exception {
        File dump = dir.resolve("dump.gz").toFile();
        List<Map<String, Object>> docs = new java.util.ArrayList<>();

        for (int subtype : new int[] {1, 2, 5, 6, 7, 8, 9, 0x80, 0xFF}) {
            Binary v = new Binary((byte) subtype, subtype == 2 ? new byte[] {1, 0, 0, 0, 7} : DATA);
            docs.add(Doc.of("_id", "s" + subtype, "v", v, "list", List.of(v), "doc", Doc.of("v", v)));
        }

        docs.add(Doc.of("_id", "s0", "v", DATA, "list", List.of(DATA), "doc", Doc.of("v", DATA)));
        InMemoryDriver source = driver();

        try {
            InsertMongoCommand insert = new InsertMongoCommand(source.getPrimaryConnection(null)).setDb(DB).setColl("c").setDocuments(docs);
            insert.execute();
            insert.releaseConnection();
            source.dumpToFile(DB, dump);
        } finally {
            source.close();
        }

        InMemoryDriver target = driver();

        try {
            target.restoreFromFile(dump);
            List<Map<String, Object>> restored = target.find(DB, "c", Doc.of(), null, null, 0, 0);

            assertThat(restored).hasSize(docs.size());

            for (Map<String, Object> doc : restored) {
                int subtype = Integer.parseInt(doc.get("_id").toString().substring(1));
                Object v = doc.get("v");

                if (subtype == 0) {
                    assertThat((byte[]) v).isEqualTo(DATA);
                    assertThat((byte[]) ((List<?>) doc.get("list")).get(0)).isEqualTo(DATA);
                } else {
                    assertThat(((Binary) v).getType()).isEqualTo((byte) subtype);
                    assertThat(((List<Object>) doc.get("list"))).containsExactly(v);
                    assertThat((Map<String, Object>) doc.get("doc")).containsEntry("v", v);
                }
            }
        } finally {
            target.close();
        }
    }

    @Test
    public void anOldDumpStillLoads(@TempDir Path dir) throws Exception {
        File dump = dir.resolve("old.gz").toFile();

        try (GZIPOutputStream out = new GZIPOutputStream(new FileOutputStream(dump))) {
            out.write(("{ \"data\" : { \"c\" : [ { \"_id\" : \"a\", \"v\" : { \"class_name\" : \"[B\", \"value\" : \"AQID\" } } ] }, \"db\" : \"" + DB + "\" }")
                      .getBytes(StandardCharsets.UTF_8));
        }

        InMemoryDriver drv = driver();

        try {
            drv.restoreFromFile(dump);

            assertThat((byte[]) drv.find(DB, "c", Doc.of(), null, null, 0, 0).get(0).get("v")).isEqualTo(DATA);
        } finally {
            drv.close();
        }
    }

    @Test
    public void theSizeEstimateCountsThePayload() {
        assertThat(InMemoryDriver.estimateBsonSize(new Binary((byte) 9, new byte[1_000_000]))).isEqualTo(InMemoryDriver.estimateBsonSize(new byte[1_000_000]));
    }

    /** a live value that did not go through the encoder (deprecated switch, restored data) */
    @Test
    public void aLiveBinaryOfSubtypeZeroIsTheByteArray() {
        Binary generic = new Binary(DATA);
        Binary vector = new Binary((byte) 9, DATA);

        assertThat(BsonOrder.compare(generic, DATA)).isZero();
        assertThat(BsonOrder.compare(vector, DATA)).isPositive();
        assertThat(QueryHelper.valueEquals(generic, DATA.clone())).isTrue();
        assertThat(QueryHelper.valueEquals(vector, DATA)).isFalse();
        assertThat(QueryHelper.contentKey(generic)).isEqualTo(QueryHelper.contentKey(DATA));
        assertThat(QueryHelper.contentKey(vector)).isNotEqualTo(QueryHelper.contentKey(DATA));
        assertThat(QueryHelper.valueKey(generic)).isEqualTo(QueryHelper.valueKey(DATA));
    }
}
