package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;

import org.junit.jupiter.api.Test;

/** #602: number and lifetime of open transactions are limited, and a step down ends them all */
public class TransactionLimitsTest extends TransactionWireTestBase {

    @Test
    public void onlySoManyOpenTransactions() {
        handler.transactionRegistry().setMaxOpen(2);
        UUID first = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), first, 1, true)));
        assertOk(send(one, inTxn(insert("b"), UUID.randomUUID(), 1, true)));
        assertError(246, TRANSIENT, send(one, inTxn(insert("c"), UUID.randomUUID(), 1, true)));
        assertOk(send(one, commit(first, 1)));
        assertOk(send(one, inTxn(insert("c"), UUID.randomUUID(), 1, true)));
        assertEquals(2, handler.transactionRegistry().openTransactions());
    }

    @Test
    public void expiredTransactionIsAborted() throws Exception {
        handler.transactionRegistry().setLifetimeMs(100);
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        long deadline = System.currentTimeMillis() + 30_000;

        // the reaper, not the next command of the session
        while (handler.transactionRegistry().openTransactions() > 0) {
            assertTrue(System.currentTimeMillis() < deadline, "the reaper did not abort the transaction");
            Thread.sleep(50);
        }

        assertError(251, TRANSIENT, send(one, commit(s, 1)));
        assertEquals(0, stored("a"));
    }

    @Test
    public void abortAllEndsEveryTransaction() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        handler.transactionRegistry().abortAll();
        assertEquals(0, handler.transactionRegistry().openTransactions());
        assertError(251, TRANSIENT, send(one, commit(s, 1)));
        assertEquals(0, stored("a"));
    }
}
