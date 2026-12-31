package de.caluga.poppydb.election;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import de.caluga.poppydb.PoppyDB;
import de.caluga.poppydb.TestPorts;

/** MOR-216: after stop() and start() vote requests and heartbeats go out again, not only exchange(). */
class ElectionNetworkClientRestartTest {

    private PoppyDB peer;
    private ElectionNetworkClient client;

    @AfterEach
    void cleanup() {
        if (client != null) {
            client.stop();
        }

        if (peer != null) {
            peer.shutdown();
        }
    }

    private static void send(ElectionNetworkClient client, String method, String peer, Class<?> type, Object request)
            throws Exception {
        Method m = ElectionNetworkClient.class.getDeclaredMethod(method, String.class, type);
        m.setAccessible(true);
        m.invoke(client, peer, request);
    }

    @Test
    @SuppressWarnings("unchecked")
    void voteRequestsAndHeartbeatsReachThePeerAfterARestart() throws Exception {
        int port = TestPorts.next();
        String address = "localhost:" + port;
        // a replica-set member, so that it answers election requests
        peer = new PoppyDB(port, "localhost", 100, 60);
        peer.configureReplicaSet("rs0", List.of(address, "localhost:1", "localhost:" + TestPorts.next()),
                null, true, new ElectionConfig());
        peer.start();
        CountDownLatch voted = new CountDownLatch(1);
        CountDownLatch appended = new CountDownLatch(1);
        ElectionManager manager = new ElectionManager("localhost:1", List.of("localhost:1", address), new ElectionConfig());
        client = new ElectionNetworkClient(manager) {
            @Override
            Map<String, Object> exchange(String to, Map<String, Object> command) throws Exception {
                Map<String, Object> reply = super.exchange(to, command);

                if (reply != null) {
                    (command.containsKey("requestVote") ? voted : appended).countDown();
                }

                return reply;
            }
        };
        client.start();
        // a heartbeat that was in flight when the client was stopped
        Field inFlight = ElectionNetworkClient.class.getDeclaredField("heartbeatInFlight");
        inFlight.setAccessible(true);
        ((Map<String, AtomicBoolean>) inFlight.get(client)).put(address, new AtomicBoolean(true));
        client.stop();
        client.start();

        send(client, "sendVoteRequest", address, VoteRequest.class, new VoteRequest(1, "localhost:1", 0, 0));
        assertTrue(voted.await(5, TimeUnit.SECONDS), "the vote request must be sent");
        send(client, "sendAppendEntries", address, AppendEntriesRequest.class, AppendEntriesRequest.heartbeat(1, "localhost:1", 0, 0, 0));
        assertTrue(appended.await(5, TimeUnit.SECONDS), "the heartbeat must be sent");
    }
}
