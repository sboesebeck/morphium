package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Collection;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** GH-350: a stalled DM stream of DualChannelMessaging shows in the log. */
@Tag("messaging")
class MessagingDmStallSignalTest extends MessagingLoopTestSupport {

    private DualChannelMessaging node() throws Exception {
        var settings = morphium.getConfig().messagingSettings();
        settings.setMessagingPollPause(50);
        settings.setMessagingFallbackPollInterval(200);
        return (DualChannelMessaging) started(DUAL);
    }

    /** sends direct messages over about 1.6s, so several fallback polls find some */
    private void traffic(DualChannelMessaging sender, DualChannelMessaging receiver, AtomicInteger received) throws Exception {
        for (int i = 0; i < 16; i++) {
            Msg message = new Msg("direct", "m", "v");
            message.setRecipient(receiver.getSenderId());
            sender.sendMessage(message);
            Thread.sleep(100);
        }

        await("the direct messages", () -> received.get() == 16);
    }

    private AtomicInteger listen(DualChannelMessaging receiver) throws Exception {
        AtomicInteger received = new AtomicInteger();
        receiver.addListenerForTopic("direct", (mm, msg) -> {
            received.incrementAndGet();
            return null;
        });
        Thread.sleep(500); // the polls requested by the start and the registration
        return received;
    }

    @Test
    void silentStreamIsWarnedAboutOnce() throws Exception {
        DualChannelMessaging receiver = node();
        DualChannelMessaging sender = node();
        AtomicInteger received = listen(receiver);
        ((Collection<?>) field(field(receiver, "dmMonitor"), "listeners")).clear();

        traffic(sender, receiver, received);

        assertEquals(1, receiver.dmStallWarnings.get());
    }

    @Test
    void normalTrafficIsNot() throws Exception {
        DualChannelMessaging receiver = node();
        DualChannelMessaging sender = node();
        AtomicInteger received = listen(receiver);

        traffic(sender, receiver, received);

        assertEquals(0, receiver.dmStallWarnings.get());
    }
}
