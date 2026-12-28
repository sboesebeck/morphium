package de.caluga.test.morphium.messaging;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.Msg;
import de.caluga.test.mongo.suite.base.MultiDriverTestBase;
import de.caluga.test.mongo.suite.base.TestUtils;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A stored message that does not map to a {@link Msg} (#589) must not stop the delivery of the others: every implementation, with and without change streams,
 * broadcast, exclusive and direct, with more unreadable messages than the window holds in front of and between the readable ones. They stay in the collection and
 * each is logged as an ERROR once.
 */
@Tag("messaging")
public class UnreadableMessageTest extends MultiDriverTestBase {

    private static final int WINDOW_SIZE = 3;
    private static final int BAD_PER_BLOCK = 2 * WINDOW_SIZE + 1;

    private enum Mode { BROADCAST, EXCLUSIVE, DIRECT }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void singleCollectionMessaging(Morphium morphium) throws Throwable {
        check(morphium, "SingleCollectionMessaging");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void dualChannelMessaging(Morphium morphium) throws Throwable {
        check(morphium, "DualChannelMessaging");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void multiCollectionMessaging(Morphium morphium) throws Throwable {
        check(morphium, "MultiCollectionMessaging");
    }

    private void check(Morphium morphium, String impl) throws Throwable {
        try (morphium) {
            List<Executable> results = new ArrayList<>();
            int run = 0;

            for (boolean changeStream : new boolean[] {true, false}) {
                for (Mode mode : Mode.values()) {
                    String name = impl + " changeStream=" + changeStream + " " + mode;

                    try {
                        deliversAroundUnreadableMessages(morphium, impl, changeStream, mode, ++run);
                    } catch (Throwable t) {
                        results.add(() -> fail(name + ": " + t.getMessage(), t));
                    }
                }
            }

            assertAll(results);
        }
    }

    private void deliversAroundUnreadableMessages(Morphium base, String impl, boolean changeStream, Mode mode, int run) throws Exception {
        MorphiumConfig cfg = base.getConfig().createCopy();
        cfg.messagingSettings().setMessagingImplementation(impl);
        cfg.messagingSettings().setUseChangeStream(changeStream);
        cfg.messagingSettings().setMessagingPollPause(200);
        cfg.messagingSettings().setMessagingWindowSize(WINDOW_SIZE);
        cfg.encryptionSettings().setCredentialsEncrypted(base.getConfig().encryptionSettings().getCredentialsEncrypted());
        cfg.encryptionSettings().setCredentialsDecryptionKey(base.getConfig().encryptionSettings().getCredentialsDecryptionKey());
        cfg.encryptionSettings().setCredentialsEncryptionKey(base.getConfig().encryptionSettings().getCredentialsEncryptionKey());
        String topic = "unreadable_" + run;
        String laterTopic = "unreadable_later_" + run;

        Logger logger = (Logger) LoggerFactory.getLogger("de.caluga.morphium.messaging");
        ListAppender<ILoggingEvent> errors = new ListAppender<>();
        errors.list = new CopyOnWriteArrayList<>();
        errors.start();

        try (Morphium m = new Morphium(cfg)) {
            m.dropCollection(Msg.class);
            MorphiumMessaging sender = m.createMessaging();
            sender.setSenderId("unreadable_sender_" + run);
            MorphiumMessaging receiver = m.createMessaging();
            receiver.setSenderId("unreadable_receiver_" + run);
            Set<String> received = ConcurrentHashMap.newKeySet();
            List<Object[]> bad = new ArrayList<>(); // {collection, id, topic}
            boolean dropsUnlistened = impl.startsWith("Multi") && mode == Mode.DIRECT;

            try {
                sender.start();
                assertTrue(sender.waitForReady(30, TimeUnit.SECONDS));
                logger.addAppender(errors);
                Set<String> expected = new java.util.HashSet<>();

                for (int block = 0; block < 2; block++) {
                    storeBad(m, sender, receiver, impl, mode, topic, bad);
                    send(sender, receiver, mode, topic, "before" + block, expected);
                    send(sender, receiver, mode, laterTopic, "later" + block, new java.util.HashSet<>());
                }

                storeBad(m, sender, receiver, impl, mode, laterTopic, bad);
                receiver.addListenerForTopic(topic, (mm, msg) -> {
                    received.add(msg.getMsg());
                    return null;
                });
                receiver.start();
                assertTrue(receiver.waitForReady(30, TimeUnit.SECONDS));
                awaitAll(expected, received, "stored before the start");

                receiver.addListenerForTopic(laterTopic, (mm, msg) -> {
                    received.add(msg.getMsg());
                    return null;
                });
                // MultiCollectionMessaging removes a direct message for a topic nobody listens to, so there is nothing left to deliver (not a matter of this test)
                if (!dropsUnlistened) {
                    expected.add("later0");
                    expected.add("later1");
                    awaitAll(expected, received, "stored before the listener was added");
                }

                storeBad(m, sender, receiver, impl, mode, topic, bad);

                for (int i = 0; i < 2 * WINDOW_SIZE; i++) {
                    send(sender, receiver, mode, topic, "live" + i, expected);
                }

                awaitAll(expected, received, "sent while running");
                Thread.sleep(1000); // several polls: nothing may be reported twice or stay claimed

                for (String field : new String[] {"idsInProgress", "dmIdsInProgress", "processingMessages"}) {
                    TestUtils.waitForConditionToBecomeTrue(10000, field + " still holds " + content(receiver, field), () -> content(receiver, field).isEmpty());
                }

                long reportedCount = 0;

                for (Object[] doc : bad) {
                    var q = m.createQueryFor(Msg.class, (String) doc[0]).f("_id").eq(doc[1]);
                    assertEquals(1, q.countAll(), "the unreadable message stays in its collection");
                    long reports = errors.list.stream().filter(e -> e.getLevel() == Level.ERROR && e.getFormattedMessage().contains(doc[1].toString())).count();
                    // a direct message for a topic nobody listened to is only read if the poll over all direct messages reaches it
                    if (reports != 0 || !(dropsUnlistened && laterTopic.equals(doc[2]))) {
                        assertEquals(1, reports, "ERRORs naming unreadable message " + bad.indexOf(doc) + " of " + bad.size() + " in " + doc[0]);
                    }

                    reportedCount += reports;
                }

                List<String> all = errors.list.stream().filter(e -> e.getLevel() == Level.ERROR).map(ILoggingEvent::getFormattedMessage).toList();
                assertEquals(reportedCount, all.size(), "no further ERROR: " + all.stream().filter(s -> !s.startsWith("Cannot read the message")).limit(5).toList());
            } finally {
                logger.detachAppender(errors);
                receiver.terminate();
                sender.terminate();
            }
        }
    }

    private void send(MorphiumMessaging sender, MorphiumMessaging receiver, Mode mode, String topic, String text, Set<String> expected) throws InterruptedException {
        Msg msg = new Msg(topic, text, "v", 600000);
        msg.setExclusive(mode != Mode.BROADCAST);

        if (mode == Mode.DIRECT) {
            msg.addRecipient(receiver.getSenderId());
        }

        sender.sendMessage(msg);
        expected.add(text);
        Thread.sleep(5); // the order by timestamp is the order of sending
    }

    /** every second one has a priority that is no int (and sorts in front of all others), the other ones a ttl that is no number */
    private void storeBad(Morphium m, MorphiumMessaging sender, MorphiumMessaging receiver, String impl, Mode mode, String topic, List<Object[]> bad) throws Exception {
        String collection = sender.getCollectionName(topic);

        if (mode == Mode.DIRECT && !impl.startsWith("Single")) {
            collection = sender.getDMCollectionName(receiver.getSenderId());
        }

        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < BAD_PER_BLOCK; i++) {
            Msg msg = new Msg(topic, "unreadable", "v", 600000);
            msg.setMsgId(new MorphiumId());
            msg.setSender(sender.getSenderId());
            msg.setTimestamp(System.currentTimeMillis());
            msg.setExclusive(mode != Mode.BROADCAST);
            msg.setProcessedBy(new ArrayList<>());

            if (mode == Mode.DIRECT) {
                msg.addRecipient(receiver.getSenderId());
            }

            Map<String, Object> doc = m.getMapper().serialize(msg);

            if (i % 2 == 0) {
                doc.put("priority", 1.5);
            } else {
                doc.put("ttl", "soon");
            }

            docs.add(doc);
            bad.add(new Object[] {collection, msg.getMsgId(), topic});
        }

        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(collection).setDocuments(docs).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }

        Thread.sleep(5);
    }

    private void awaitAll(Set<String> expected, Set<String> received, String phase) {
        try {
            TestUtils.waitForConditionToBecomeTrue(15000, phase, () -> received.containsAll(expected));
        } catch (AssertionError e) {
            fail(phase + ": missing " + expected.stream().filter(s -> !received.contains(s)).sorted().toList(), e);
        }
    }

    private static Collection<?> content(MorphiumMessaging messaging, String field) {
        try {
            Field f = messaging.getClass().getDeclaredField(field);
            f.setAccessible(true);
            return (Collection<?>) f.get(messaging);
        } catch (NoSuchFieldException e) {
            return List.of();
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }
}
