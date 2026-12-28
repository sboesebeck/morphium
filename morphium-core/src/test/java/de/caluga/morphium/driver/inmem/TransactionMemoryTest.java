package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;

/** #602: every transaction holds a copy of the data, starting one respects the memory watermark. */
@Tag("inmemory")
public class TransactionMemoryTest {

    private static final long MAX = Runtime.getRuntime().maxMemory();
    private static final long LIMIT = MAX / 100 * 90;

    /** raw heap occupancy just below the watermark, so only the size of the copy decides */
    private double raw = 89.99999;
    private InMemoryDriver drv;

    @BeforeEach
    public void setup() throws Exception {
        HeapAfterGc.ignoreRealNotificationsForTest(true);
        HeapAfterGc.resetForTest();
        drv = new InMemoryDriver() {
            @Override
            public double heapUsedPercent() {
                return raw;
            }
        };
        drv.connect();
        drv.setMemoryWatermarks(75, 90);
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < 1000; i++) {
            docs.add(Doc.of("_id", i, "a", "x", "b", 2));
        }

        drv.insert("memdb", "c", docs, null);
    }

    @AfterEach
    public void tearDown() {
        drv.setTransactionContext(null);
        drv.close();
        HeapAfterGc.ignoreRealNotificationsForTest(false);
        HeapAfterGc.resetForTest();
    }

    private void liveHeadroom(long bytes) {
        HeapAfterGc.recordForTest(LIMIT - bytes, System.currentTimeMillis());
    }

    private void assertRefused() {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> drv.startTransaction(false));
        assertEquals(146, ((Number) e.getMongoCode()).intValue());
        assertEquals(List.of("TransientTransactionError"), e.getErrorLabels());
        assertFalse(drv.isTransactionInProgress());
    }

    @Test
    public void aboveTheWatermarkNoTransactionStarts() {
        raw = 95;
        HeapAfterGc.recordForTest(MAX / 100 * 95, System.currentTimeMillis());
        assertRefused();
    }

    @Test
    public void refusedBeforeTheCopyThatWouldNotFit() {
        liveHeadroom(20_000);
        assertRefused();
    }

    @Test
    public void copiesTheCollectorHasNotSeenYetCount() {
        liveHeadroom(300_000); // one copy is about 224 kB
        assertDoesNotThrow(() -> drv.startTransaction(false));
        drv.setTransactionContext(null);
        assertRefused();
    }
}
