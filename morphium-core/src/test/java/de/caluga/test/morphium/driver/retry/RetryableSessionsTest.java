package de.caluga.test.morphium.driver.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.retry.RetryableSessions;
import de.caluga.morphium.driver.wire.HelloResult;
import de.caluga.morphium.driver.wire.RetryableWriteSupport;

@Tag("core")
public class RetryableSessionsTest {

    private final AtomicLong now = new AtomicLong();
    private final RetryableSessions sessions = new RetryableSessions(now::get);

    @Test
    public void lifoAndTheNumberGoesUp() {
        var a = sessions.borrow(30);
        var b = sessions.borrow(30);
        assertNotSame(a, b);
        sessions.giveBack(a);
        sessions.giveBack(b);

        var c = sessions.borrow(30);
        assertSame(b, c);
        assertEquals(2, c.getTxnNumber());
    }

    @Test
    public void aSessionUnusedForAlmostTheTimeoutIsDropped() {
        var a = sessions.borrow(30);
        sessions.giveBack(a);
        now.addAndGet(TimeUnit.MINUTES.toNanos(28));
        assertSame(a, sessions.borrow(30));
        sessions.giveBack(a);
        now.addAndGet(TimeUnit.MINUTES.toNanos(29));
        assertNotSame(a, sessions.borrow(30));
    }

    @Test
    public void drainGivesTheIdleOnesOnly() {
        var borrowed = sessions.borrow(30);
        var idle = sessions.borrow(30);
        sessions.giveBack(idle);

        assertEquals(List.of(idle.getLsid()), sessions.drain());
        assertEquals(List.of(), sessions.drain());
        assertNotSame(borrowed, idle);
    }

    private static RetryableWriteSupport of(Object... hello) {
        Doc doc = new Doc();

        for (int i = 0; i < hello.length; i += 2) {
            doc.put((String) hello[i], hello[i + 1]);
        }

        return RetryableWriteSupport.of(HelloResult.fromMsg(doc));
    }

    @Test
    public void whichHelloAllowsIt() {
        assertEquals(new RetryableWriteSupport(true, null, 30), of("setName", "rs0", "logicalSessionTimeoutMinutes", 30));
        assertEquals(new RetryableWriteSupport(true, null, 30), of("msg", "isdbgrid", "logicalSessionTimeoutMinutes", 30));
        assertEquals(RetryableWriteSupport.NONE, of("logicalSessionTimeoutMinutes", 30));
        assertEquals(RetryableWriteSupport.NONE, of("setName", "rs0"));
        assertEquals(RetryableWriteSupport.NONE, of("setName", "rs0", "logicalSessionTimeoutMinutes", 30, "poppyDB", true));
        assertEquals(RetryableWriteSupport.NONE, of("setName", "rs0", "logicalSessionTimeoutMinutes", 30, "poppyDB", true,
                "poppyCapabilities", Doc.of("retryableWrites", "primary-only")));
        assertEquals(RetryableWriteSupport.NONE, of("poppyDB", true, "poppyCapabilities", Doc.of("retryableWrites", false, "processId", "p")));
        assertEquals(new RetryableWriteSupport(true, "p", 30), of("poppyDB", true, "poppyCapabilities", Doc.of("retryableWrites", "primary-only",
                "processId", "p")));
    }
}
