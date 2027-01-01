package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/** #568: a re-sync drops the databases, so no repetition of an earlier write may be answered with the reply that speaks of them */
public class RetryableWriteResyncTest {

    @Test
    public void theClearBeforeAReSyncMakesStoredRepliesUnusable() throws Exception {
        InMemoryDriver driver = new InMemoryDriver();
        driver.connect();

        try {
            var ledger = driver.retryableWriteLedger();
            ledger.complete(ledger.begin("s|", 1, null).ticket(), Doc.of("ok", 1.0, "n", 1));
            var manager = new ReplicationManager(driver, "localhost", 1);
            var clear = ReplicationManager.class.getDeclaredMethod("clearLocalDatabases");
            clear.setAccessible(true);
            clear.invoke(manager);

            assertEquals(217, assertThrows(MorphiumDriverException.class, () -> ledger.begin("s|", 1, null)).getMongoCode());
        } finally {
            driver.close();
        }
    }
}
