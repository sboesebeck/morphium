package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Collection;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The fallback poll of the direct messages of MultiCollectionMessaging. */
@Tag("messaging")
class MessagingDirectFallbackTest extends MessagingLoopTestSupport {

    private MorphiumMessaging node(boolean changeStream) throws Exception {
        var settings = morphium.getConfig().messagingSettings();
        settings.setUseChangeStream(changeStream);
        settings.setMessagingPollPause(100);
        settings.setMessagingFallbackPollInterval(300);
        return started(MULTI);
    }

    /** the watch stays up, but nothing reaches messaging any more */
    private void silenceDirectStream(MorphiumMessaging m) throws Exception {
        ((Collection<?>) field(field(m, "directMessagesMonitor"), "listeners")).clear();
    }

    @Test
    void directMessageArrivesWhenItsStreamIsSilent() throws Exception {
        MorphiumMessaging receiver = node(true);
        MorphiumMessaging sender = node(true);
        AtomicInteger received = new AtomicInteger();
        receiver.addListenerForTopic("direct", (mm, msg) -> {
            received.incrementAndGet();
            return null;
        });
        Thread.sleep(1500); // past the catch-up poll requested by the start
        silenceDirectStream(receiver);

        // nobody listens for this one (yet): the poll leaves it alone
        Msg early = new Msg("later", "m", "v");
        early.setRecipient(receiver.getSenderId());
        sender.sendMessage(early);
        Msg message = new Msg("direct", "m", "v");
        message.setRecipient(receiver.getSenderId());
        sender.sendMessage(message);

        await("the direct message", () -> received.get() == 1);
        Thread.sleep(800); // two more polls
        assertEquals(1, received.get());
        receiver.addListenerForTopic("later", (mm, msg) -> {
            received.incrementAndGet();
            return null;
        });
        await("the message sent before its listener", () -> received.get() == 2);
    }

    /** a direct message waits for its listener, and does not keep the others from being found */
    @ParameterizedTest
    @CsvSource({"StandardMessaging,true", "StandardMessaging,false", "DualChannelMessaging,true", "DualChannelMessaging,false",
                "MultiCollectionMessaging,true", "MultiCollectionMessaging,false"})
    void directMessageWaitsForItsListener(String implementation, boolean changeStream) throws Exception {
        var settings = morphium.getConfig().messagingSettings();
        settings.setUseChangeStream(changeStream);
        settings.setMessagingPollPause(100);
        settings.setMessagingFallbackPollInterval(1000);
        settings.setMessagingWindowSize(3);
        MorphiumMessaging receiver = started(implementation);
        MorphiumMessaging sender = started(implementation);
        AtomicInteger known = new AtomicInteger();
        AtomicInteger later = new AtomicInteger();
        receiver.addListenerForTopic("known", (mm, msg) -> {
            known.incrementAndGet();
            return null;
        });

        for (int i = 0; i < 10; i++) {
            Msg early = new Msg("later", "m", "v");
            early.setRecipient(receiver.getSenderId());
            sender.sendMessage(early);
        }

        Thread.sleep(1500); // the polls and events have seen them
        Msg message = new Msg("known", "m", "v");
        message.setRecipient(receiver.getSenderId());
        sender.sendMessage(message);
        await("the message with a listener", () -> known.get() == 1);

        receiver.addListenerForTopic("later", (mm, msg) -> {
            later.incrementAndGet();
            return null;
        });
        await("the messages sent before their listener", () -> later.get() == 10);
    }

    @Test
    void answerCallbackFiresWhenTheDirectStreamIsSilent() throws Exception {
        MorphiumMessaging node1 = node(true);
        MorphiumMessaging node2 = node(true);
        AtomicInteger answers = new AtomicInteger();
        node2.addListenerForTopic("question", (mm, msg) -> msg.createAnswerMsg());
        Thread.sleep(1500); // past the catch-up poll requested by the start
        silenceDirectStream(node1);

        node1.sendAndAwaitAsync(new Msg("question", "q", "v"), 8000, answer -> answers.incrementAndGet());

        await("the answer", () -> answers.get() >= 1);
        Thread.sleep(800);
        assertEquals(1, answers.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void answerCallbackFiresOnce(boolean changeStream) throws Exception {
        MorphiumMessaging node1 = node(changeStream);
        MorphiumMessaging node2 = node(changeStream);
        AtomicInteger answers = new AtomicInteger();
        node2.addListenerForTopic("question", (mm, msg) -> msg.createAnswerMsg());
        Thread.sleep(300);

        node1.sendAndAwaitAsync(new Msg("question", "q", "v"), 5000, answer -> answers.incrementAndGet());

        await("the answer", () -> answers.get() >= 1);
        Thread.sleep(1200); // several polls
        assertEquals(1, answers.get());
    }
}
