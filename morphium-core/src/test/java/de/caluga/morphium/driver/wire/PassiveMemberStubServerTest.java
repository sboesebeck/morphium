package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.wire.ReadCommandStepDownStubServerTest.StubNode;
import de.caluga.morphium.driver.wire.ReadCommandStepDownStubServerTest.Topology;

/**
 * #598: mongod lists data-bearing members with priority 0 in {@code hello.passives}, not in
 * {@code hello.hosts}. Both drivers have to treat them as members of the set: add them, keep them
 * in the host seed and count them. A member listed in neither is still dropped.
 */
@Tag("core")
public class PassiveMemberStubServerTest {

    private Topology topology;
    private StubNode primary;
    private StubNode passive;
    /** a node no hello lists: a delayed, hidden or removed member */
    private StubNode unlisted;
    private MorphiumDriver driver;

    @BeforeEach
    public void startNodes() throws Exception {
        topology = new Topology();
        primary = new StubNode(topology);
        passive = new StubNode(topology);
        unlisted = new StubNode(topology);
        topology.primary = primary.address();
        topology.members = List.of(primary.address());
        topology.passives = List.of(passive.address());
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (driver != null) {
            driver.close();
        }
        primary.close();
        passive.close();
        unlisted.close();
    }

    private <T extends MorphiumDriver> T connect(T d, StubNode... seed) throws Exception {
        driver = d;
        List<String> addresses = new ArrayList<>();
        for (StubNode n : seed) {
            addresses.add(n.address());
        }
        d.setHostSeed(addresses);
        d.setConnectionTimeout(2000);
        d.setMaxWaitTime(10000);
        d.setServerSelectionTimeout(10000);
        d.setHeartbeatFrequency(100);
        d.setRetriesOnNetworkError(3);
        d.setSleepBetweenErrorRetries(50);
        d.connect();
        return d;
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15000;
        while (!condition.getAsBoolean()) {
            assertThat(System.currentTimeMillis()).as(what).isLessThan(deadline);
            Thread.sleep(20);
        }
    }

    /** lets the primary answer a few more heartbeats, so that the driver has acted on its member list */
    private void awaitHeartbeats() throws InterruptedException {
        int seen = primary.hellos.get();
        await(() -> primary.hellos.get() >= seen + 5, "heartbeats of the primary");
    }

    @Test
    @Timeout(60)
    public void pooledDriverAddsAPassiveMemberThatIsNotInTheSeed() throws Exception {
        PooledDriver d = connect(new PooledDriver(), primary);
        awaitHeartbeats();

        assertThat(d.getHostSeed()).containsExactlyInAnyOrder(primary.address(), passive.address());
        assertThat(d.getReplicaSetSize()).isEqualTo(2);
        await(() -> d.getNumReachableHosts() == 2, "the passive member is reachable");
    }

    @Test
    @Timeout(60)
    public void pooledDriverKeepsAPassiveMemberOfTheSeed() throws Exception {
        PooledDriver d = connect(new PooledDriver(), primary, passive);
        awaitHeartbeats();

        assertThat(d.getHostSeed()).containsExactlyInAnyOrder(primary.address(), passive.address());
        assertThat(d.getReplicaSetSize()).isEqualTo(2);
        await(() -> d.getNumReachableHosts() == 2, "the passive member is reachable");
    }

    @Test
    @Timeout(60)
    public void pooledDriverSendsASecondaryReadToAPassiveMember() throws Exception {
        PooledDriver d = connect(new PooledDriver(), primary);
        await(() -> d.getNumReachableHosts() == 2, "the passive member is reachable");

        MongoConnection con = d.getReadConnection(ReadPreference.secondary());
        try {
            assertThat(con.getConnectedTo()).isEqualTo(passive.address());
        } finally {
            d.releaseConnection(con);
        }
        assertThat(d.getPrimaryNode()).isEqualTo(primary.address());
    }

    @Test
    @Timeout(60)
    public void pooledDriverDropsAMemberThatIsInNeitherList() throws Exception {
        PooledDriver d = connect(new PooledDriver(), primary, passive, unlisted);

        await(() -> !d.getHostSeed().contains(unlisted.address()), "the unlisted member is dropped");
        awaitHeartbeats();
        assertThat(d.getHostSeed()).containsExactlyInAnyOrder(primary.address(), passive.address());
    }

    @Test
    @Timeout(60)
    public void pooledDriverWithoutPassivesGoesByTheHostsList() throws Exception {
        topology.passives = List.of();
        PooledDriver d = connect(new PooledDriver(), primary, unlisted);

        await(() -> !d.getHostSeed().contains(unlisted.address()), "the unlisted member is dropped");
        assertThat(d.getHostSeed()).containsExactly(primary.address());
        assertThat(d.getReplicaSetSize()).isEqualTo(1);
    }

    @Test
    @Timeout(60)
    public void singleDriverAddsAPassiveMemberThatIsNotInTheSeed() throws Exception {
        SingleMongoConnectDriver d = connect(new SingleMongoConnectDriver(), primary);

        assertThat(d.getHostSeed()).containsExactlyInAnyOrder(primary.address(), passive.address());
        assertThat(d.getReplicaSetSize()).isEqualTo(2);
    }

    @Test
    @Timeout(60)
    public void singleDriverKeepsAPassiveMemberAndDropsAnUnlistedOne() throws Exception {
        SingleMongoConnectDriver d = connect(new SingleMongoConnectDriver(), primary, passive, unlisted);

        assertThat(d.getHostSeed()).containsExactlyInAnyOrder(primary.address(), passive.address());
    }

    @Test
    @Timeout(60)
    public void singleDriverWithoutPassivesGoesByTheHostsList() throws Exception {
        topology.passives = List.of();
        SingleMongoConnectDriver d = connect(new SingleMongoConnectDriver(), primary, unlisted);

        assertThat(d.getHostSeed()).containsExactly(primary.address());
    }

    @Test
    public void helloResultCarriesPassives() {
        HelloResult hello = HelloResult.fromMsg(Doc.of("ok", 1.0, "hosts", List.of("a:1"), "passives", List.of("b:2")));

        assertThat(hello.toMsg().get("passives")).isEqualTo(List.of("b:2"));
    }
}
