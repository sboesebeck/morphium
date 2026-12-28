package de.caluga.morphium.messaging;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("core")
public class UnreadableMessagesTest {

    @Test
    public void unreadableDocumentIsLeftOutForAWhileAndForgottenWhenItIsNotReadAnymore() {
        AtomicLong now = new AtomicLong(1000);
        UnreadableMessages unreadable = new UnreadableMessages(now::get);
        unreadable.report("msg", "a", new IllegalStateException("broken"));

        assertEquals(List.of("a"), unreadable.excludedIds("msg"));
        assertEquals(List.of(), unreadable.excludedIds("other"));

        now.addAndGet(UnreadableMessages.RETRY_AFTER_MS);
        assertEquals(List.of(), unreadable.excludedIds("msg"), "it is read again after a while");

        unreadable.report("msg", "a", new IllegalStateException("still broken"));
        assertEquals(List.of("a"), unreadable.excludedIds("msg"));

        now.addAndGet(UnreadableMessages.FORGET_AFTER_MS + 1);
        assertEquals(List.of(), unreadable.excludedIds("msg"));
    }
}
