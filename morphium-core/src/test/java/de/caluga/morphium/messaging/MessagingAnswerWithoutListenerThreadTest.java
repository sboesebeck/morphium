package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import de.caluga.morphium.driver.MorphiumId;

/** GH-619: an awaited answer does not need a free listener thread. */
@Tag("messaging")
class MessagingAnswerWithoutListenerThreadTest extends MessagingLoopTestSupport {

    private static final int ANSWER_TIMEOUT = 4000;

    private MorphiumMessaging node(String implementation, boolean changeStream, boolean multithreaded, int poolSize)
            throws Exception {
        var settings = morphium.getConfig().messagingSettings();
        settings.setUseChangeStream(changeStream);
        settings.setMessagingMultithreadded(multithreaded);
        settings.setThreadPoolMessagingMaxSize(poolSize);
        settings.setMessagingPollPause(100);
        return started(implementation);
    }

    /**
     * node2 sends requests to node1, whose listener asks node2 and waits for the answer.
     *
     * @return the number of answers that the listener of node1 got
     */
    private int nestedRequests(MorphiumMessaging node1, MorphiumMessaging node2, int requests, boolean directed)
            throws Exception {
        AtomicInteger answered = new AtomicInteger();
        AtomicInteger finished = new AtomicInteger();
        node2.addListenerForTopic("question", (mm, msg) -> msg.createAnswerMsg());
        node1.addListenerForTopic("request", (mm, msg) -> {
            try {
                if (mm.sendAndAwaitFirstAnswer(new Msg("question", "q", "v"), ANSWER_TIMEOUT, false) != null) {
                    answered.incrementAndGet();
                }
            } finally {
                finished.incrementAndGet();
            }

            return null;
        });
        Thread.sleep(300); // the change stream filters follow the registered topics

        for (int i = 0; i < requests; i++) {
            Msg request = new Msg("request", "r", "v");

            if (directed) {
                request.setRecipient(node1.getSenderId());
            }

            node2.sendMessage(request);
        }

        await("the listeners", () -> finished.get() == requests);
        return answered.get();
    }

    @ParameterizedTest
    @CsvSource({
        STANDARD + ",true,false", STANDARD + ",false,false",
        DUAL + ",true,false", DUAL + ",false,false",
        DUAL + ",true,true", DUAL + ",false,true",
        MULTI + ",true,false", MULTI + ",false,false",
        MULTI + ",true,true", MULTI + ",false,true",
    })
    void listenerOnTheReceivingThreadGetsItsAnswer(String implementation, boolean changeStream, boolean directed)
            throws Exception {
        MorphiumMessaging node1 = node(implementation, changeStream, false, 100);
        MorphiumMessaging node2 = node(implementation, changeStream, true, 100);

        assertEquals(1, nestedRequests(node1, node2, 1, directed));
    }

    @ParameterizedTest
    @CsvSource({
        STANDARD + ",true", STANDARD + ",false", DUAL + ",true", DUAL + ",false", MULTI + ",true", MULTI + ",false",
    })
    void allListenerThreadsWaitingGetTheirAnswers(String implementation, boolean changeStream) throws Exception {
        MorphiumMessaging node1 = node(implementation, changeStream, true, 5);
        MorphiumMessaging node2 = node(implementation, changeStream, true, 100);

        assertEquals(5, nestedRequests(node1, node2, 5, false));
    }

    @ParameterizedTest
    @CsvSource({
        STANDARD + ",true,true", STANDARD + ",false,true", DUAL + ",true,true", DUAL + ",false,true",
        MULTI + ",true,true", MULTI + ",false,true", STANDARD + ",true,false", DUAL + ",true,false",
        MULTI + ",true,false",
    })
    void answerIsDeliveredOnceAndMarked(String implementation, boolean changeStream, boolean multithreaded)
            throws Exception {
        MorphiumMessaging node1 = node(implementation, changeStream, multithreaded, 100);
        MorphiumMessaging node2 = node(implementation, changeStream, true, 100);
        List<MorphiumId> seenByListener = new CopyOnWriteArrayList<>();
        node1.addListenerForTopic("question", (mm, msg) -> {
            seenByListener.add(msg.getMsgId());
            return null;
        });
        node2.addListenerForTopic("question", (mm, msg) -> msg.createAnswerMsg());
        Thread.sleep(300);

        // waits for a second answer, so a double delivery or a second consumer would show
        List<Msg> answers = node1.sendAndAwaitAnswers(new Msg("question", "q", "v"), 2, 800, false);

        assertEquals(1, answers.size());
        String collection = STANDARD.equals(implementation) ? node1.getCollectionName() : node1.getDMCollectionName(node1.getSenderId());
        await("the processed_by mark", () -> {
            Msg stored = morphium.createQueryFor(Msg.class, collection).f("_id").eq(answers.get(0).getMsgId()).get();
            return stored != null && stored.getProcessedBy() != null && stored.getProcessedBy().contains(node1.getSenderId());
        });
        assertEquals(List.of(), seenByListener, "the answer went to a topic listener too");
    }
}
