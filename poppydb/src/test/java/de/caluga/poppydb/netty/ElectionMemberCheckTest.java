package de.caluga.poppydb.netty;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.election.AppendEntriesRequest;
import de.caluga.poppydb.election.ElectionConfig;
import de.caluga.poppydb.election.ElectionManager;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** A node only follows and votes for hosts of its seed list. */
public class ElectionMemberCheckTest {

    private InMemoryDriver drv;
    private ElectionManager em;
    private final AtomicReference<String> discovered = new AtomicReference<>();

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        // not started: a follower at term 0
        em = new ElectionManager("localhost:27017", List.of("localhost:27017", "localhost:27018"), new ElectionConfig());
        em.setOnLeaderDiscovered((leader, term) -> discovered.set(leader));
    }

    @AfterEach
    public void tearDown() {
        em.stop();
        drv.close();
    }

    private Map<String, Object> send(Map<String, Object> cmd) {
        EmbeddedChannel ch = new EmbeddedChannel(new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1), "localhost", 27017,
                "my-rs", List.of("localhost:27017", "localhost:27018"), false, null, 0, () -> null, em));
        OpMsg msg = new OpMsg();
        msg.setMessageId(1);
        msg.setFirstDoc(cmd);
        ch.writeInbound(msg);
        OpMsg reply = ch.readOutbound();
        assertThat(reply).isNotNull();
        return reply.getFirstDoc();
    }

    @Test
    public void heartbeatOfAStrangerIsRefused() {
        Map<String, Object> answer = send(AppendEntriesRequest.heartbeat(99, "evil.example:27017", 0, 0, 0).toMap());

        assertThat(answer.get("code")).isEqualTo(13);
        assertThat(em.getCurrentTerm()).isZero();
        assertThat(discovered.get()).isNull();
    }

    @Test
    public void heartbeatOfAMemberIsAccepted() {
        Map<String, Object> answer = send(AppendEntriesRequest.heartbeat(3, "localhost:27018", 0, 0, 0).toMap());

        assertThat(answer).doesNotContainKey("code");
        assertThat(em.getCurrentTerm()).isEqualTo(3);
    }

    @Test
    public void voteRequestOfAStrangerIsRefused() {
        Map<String, Object> answer = send(Doc.of("requestVote", 1, "term", 99L, "candidateId", "evil.example:27017",
                "lastLogIndex", 0L, "lastLogTerm", 0L, "$db", "admin"));

        assertThat(answer.get("code")).isEqualTo(13);
        assertThat(em.getCurrentTerm()).isZero();
    }
}
