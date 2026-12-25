package de.caluga.test.mongo.suite.base;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-202: {@code @WriteSafety(level = WAIT_FOR_ALL_SLAVES)} sends {@code j: true} on a replica set whose backend has a
 * journal and is not CosmosDB.
 * <p>
 * {@code w: <number of reachable members>} is acknowledged when every member has applied the write. With
 * {@code writeConcernMajorityJournalDefault: true} (the mongod default) the majority commit point follows the
 * journaled optime, so it moves after that acknowledgement, and a read with read concern majority (the
 * {@code @Entity} default) directly after the acknowledged write can miss it, even on the primary.
 */
@Tag("core")
public class AllSlavesImpliesJournalTest extends MultiDriverTestBase {
    private static final Logger log = LoggerFactory.getLogger(AllSlavesImpliesJournalTest.class);

    // ---------------------------------------------------------------------------------------------------------
    // T1: derivation, every driver
    // ---------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void allSlavesHasJournalFlagOnAReplicaSetWithJournal(Morphium morphium) throws Exception {
        try (morphium) {
            MorphiumDriver drv = morphium.getDriver();
            boolean expected = drv.isReplicaSet() && drv.hasJournal() && !drv.isCosmosDB();
            WriteConcern wc = morphium.getWriteConcernForClass(AllSlavesEntity.class);
            assertNotNull(wc);
            log.info("{}: replicaSet={} hasJournal={} cosmos={} -> {}", drv.getName(), drv.isReplicaSet(), drv.hasJournal(), drv.isCosmosDB(), wc.asMap());

            if (drv instanceof InMemoryDriver) {
                // not derived from the flags, so this row is not a tautology on every driver
                assertFalse(expected, "precondition: the InMemoryDriver has no journal");
                assertFalse(wc.isJ(), "the InMemoryDriver has no journal, WAIT_FOR_ALL_SLAVES must not imply j:true there, got " + wc.asMap());
            }

            assertEquals(expected, wc.isJ(),
                "WAIT_FOR_ALL_SLAVES on " + drv.getName() + " (replicaSet=" + drv.isReplicaSet() + ", hasJournal=" + drv.hasJournal()
                + ", cosmos=" + drv.isCosmosDB() + ") must have j=" + expected + ", got " + wc.asMap());
            assertEquals(expected, Boolean.TRUE.equals(wc.asMap().get("j")), "asMap() must carry the same j as isJ(), got " + wc.asMap());
        }
    }

    @Test
    public void allSlavesImpliesJournalInTheNumericBranch() {
        try (Morphium morphium = morphiumWithStub(new TopologyStub(true, true, false, 3, 2))) {
            WriteConcern wc = morphium.getWriteConcernForClass(AllSlavesEntity.class);
            assertEquals(2, wc.getW(), "w still follows the reachable members");
            assertTrue(wc.isJ(), "WAIT_FOR_ALL_SLAVES on a replica set with a journal must send j:true (w = reachable members), got " + wc.asMap());
            assertEquals(Boolean.TRUE, wc.asMap().get("j"));
            assertEquals(10000, wc.getWtimeout());
        }
    }

    @Test
    public void allSlavesImpliesJournalInTheOneMemberBranch() {
        try (Morphium morphium = morphiumWithStub(new TopologyStub(true, true, false, 1, 1))) {
            WriteConcern wc = morphium.getWriteConcernForClass(AllSlavesEntity.class);
            assertEquals("majority", wc.asMap().get("w"), "a one-member set still gets w:majority");
            assertTrue(wc.isJ(), "WAIT_FOR_ALL_SLAVES on a one-member replica set with a journal must send j:true as well, got " + wc.asMap());
        }
    }

    @Test
    public void allSlavesImpliesJournalInAReducedSet() {
        // three members, one reachable: w stays 1. j:true is sent here too, but it does not move the majority commit
        // point of a set that has lost its majority - documented, not a read-your-writes promise.
        try (Morphium morphium = morphiumWithStub(new TopologyStub(true, true, false, 3, 1))) {
            WriteConcern wc = morphium.getWriteConcernForClass(AllSlavesEntity.class);
            assertEquals(1, wc.getW());
            assertTrue(wc.isJ(), "the implied j does not depend on the number of reachable members, got " + wc.asMap());
        }
    }

    @Test
    public void noImpliedJournalOnCosmosDB() {
        try (Morphium morphium = morphiumWithStub(new TopologyStub(true, true, true, 3, 3))) {
            WriteConcern wc = morphium.getWriteConcernForClass(AllSlavesEntity.class);
            assertEquals(3, wc.getW());
            assertFalse(wc.isJ(), "CosmosDB must not get the implied j, got " + wc.asMap());
        }
    }

    @Test
    public void noImpliedJournalWithoutAReplicaSet() {
        // standalone with a journal: w is downgraded to 1, no j is added
        try (Morphium morphium = morphiumWithStub(new TopologyStub(false, true, false, 1, 1))) {
            WriteConcern wc = morphium.getWriteConcernForClass(AllSlavesEntity.class);
            assertEquals(1, wc.getW());
            assertFalse(wc.isJ(), "a standalone must not get the implied j, got " + wc.asMap());
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // T2: the other levels are unchanged, every driver
    // ---------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void otherLevelsKeepTheirJournalFlag(Morphium morphium) throws Exception {
        try (morphium) {
            MorphiumDriver drv = morphium.getDriver();

            for (Class<?> cls : List.of(MajorityEntity.class, WaitForSlaveEntity.class, BasicEntity.class)) {
                WriteConcern wc = morphium.getWriteConcernForClass(cls);
                assertNotNull(wc, cls.getSimpleName());
                assertFalse(wc.isJ(), cls.getSimpleName() + " does not ask for the journal and must not get j:true on " + drv.getName() + ", got " + wc.asMap());
                assertFalse(Boolean.TRUE.equals(wc.asMap().get("j")), cls.getSimpleName() + ": " + wc.asMap());
            }

            WriteConcern journaled = morphium.getWriteConcernForClass(MajorityJournaledEntity.class);
            assertNotNull(journaled);
            assertEquals(drv.hasJournal(), journaled.isJ(),
                "MAJORITY with waitForJournalCommit = true keeps j exactly where the backend has a journal (" + drv.getName() + "), got " + journaled.asMap());
        }
    }

    @Test
    public void otherLevelsGetNoImpliedJournalOnAReplicaSetWithJournal() {
        try (Morphium morphium = morphiumWithStub(new TopologyStub(true, true, false, 3, 3))) {
            assertFalse(morphium.getWriteConcernForClass(MajorityEntity.class).isJ(), "MAJORITY");
            assertFalse(morphium.getWriteConcernForClass(WaitForSlaveEntity.class).isJ(), "WAIT_FOR_SLAVE");
            assertFalse(morphium.getWriteConcernForClass(BasicEntity.class).isJ(), "BASIC");
            assertTrue(morphium.getWriteConcernForClass(MajorityJournaledEntity.class).isJ(), "MAJORITY with waitForJournalCommit = true");
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // T3: wire, MongoDB replica set only
    // ---------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theInsertThatIsSentCarriesTheJournalFlag(Morphium morphium) throws Exception {
        try (morphium) {
            MorphiumDriver drv = morphium.getDriver();

            if (drv instanceof InMemoryDriver || drv.isPoppyDB() || drv.isCosmosDB() || !drv.isReplicaSet()) {
                Assumptions.abort("needs a MongoDB replica set, this is " + drv.getName() + " (replicaSet=" + drv.isReplicaSet() + ")");
            }

            String db = morphium.getDatabase();
            String ns = db + "." + morphium.getMapper().getCollectionName(AllSlavesEntity.class);
            boolean profiling = false;

            try {
                try {
                    morphium.runCommand("profile", null, Doc.of("profile", 2));
                    profiling = true;
                } catch (Exception e) {
                    Assumptions.abort("cannot switch the profiler on: " + e.getMessage());
                }

                // insert: the profiler records the writeConcern of insert and findAndModify, not of update and delete
                AllSlavesEntity e = new AllSlavesEntity();
                e.counter = 1;
                morphium.insert(e);
                List<Map<String, Object>> entries = new ArrayList<>();
                TestUtils.waitForConditionToBecomeTrue(10_000, "no insert on " + ns + " in system.profile", () -> {
                    FindCommand find = new FindCommand(drv.getPrimaryConnection(null)).setDb(db).setColl("system.profile")
                    .setFilter(Doc.of("op", "insert", "ns", ns));

                    try {
                        entries.clear();
                        entries.addAll(find.execute());
                    } finally {
                        find.releaseConnection();
                    }

                    return !entries.isEmpty();
                });
                @SuppressWarnings("unchecked")
                Map<String, Object> command = (Map<String, Object>) entries.get(0).get("command");
                assertNotNull(command, "profile entry without command: " + entries.get(0));
                @SuppressWarnings("unchecked")
                Map<String, Object> sent = (Map<String, Object>) command.get("writeConcern");
                assertNotNull(sent, "the insert was sent without a writeConcern: " + command);
                assertEquals(Boolean.TRUE, sent.get("j"), "the insert of a WAIT_FOR_ALL_SLAVES entity must be sent with writeConcern.j = true, sent was " + sent);
            } finally {
                if (profiling) {
                    morphium.runCommand("profile", null, Doc.of("profile", 0));
                    morphium.dropCollection(AllSlavesEntity.class, "system.profile", null);
                }
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // T4: read-your-writes, MongoDB replica set with at least two reachable data-bearing members
    // ---------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aMajorityReadFromThePrimarySeesTheAcknowledgedWrite(Morphium morphium) throws Exception {
        try (morphium) {
            MorphiumDriver drv = morphium.getDriver();

            if (drv instanceof InMemoryDriver || drv.isPoppyDB() || drv.isCosmosDB() || !drv.isReplicaSet()) {
                Assumptions.abort("needs a MongoDB replica set, this is " + drv.getName() + " (replicaSet=" + drv.isReplicaSet() + ")");
            }

            if (drv.getReplicaSetSize() >= 2) {
                // the heartbeat has to see the second member once; this is the precondition, not the row
                long deadline = System.currentTimeMillis() + 15_000;

                while (drv.getNumReachableHosts() < 2 && System.currentTimeMillis() < deadline) {
                    Thread.sleep(100);
                }
            }

            if (drv.getNumReachableHosts() < 2) {
                // the single-node set already sends w:majority and was never red
                Assumptions.abort("needs at least two reachable data-bearing members, has " + drv.getNumReachableHosts());
            }

            assertEquals(Entity.ReadConcernLevel.majority, AllSlavesEntity.class.getAnnotation(Entity.class).readConcernLevel(),
                "precondition: the entity reads with the default read concern majority");
            morphium.dropCollection(AllSlavesEntity.class);
            int rounds = 1000;
            int stale = 0;
            long start = System.nanoTime();

            // no sleep, no retry: every read follows its write at once
            for (int i = 0; i < rounds; i++) {
                AllSlavesEntity e = new AllSlavesEntity();
                e.counter = i;
                morphium.store(e);
                long count = morphium.createQueryFor(AllSlavesEntity.class).countAll();

                if (count != i + 1) {
                    stale++;
                }
            }

            long ms = (System.nanoTime() - start) / 1_000_000;
            log.info("MOR-202 T4: {} rounds of store + countAll in {} ms, {} stale, write concern {}", rounds, ms, stale,
                morphium.getWriteConcernForClass(AllSlavesEntity.class).asMap());
            assertEquals(0, stale, stale + " of " + rounds + " majority reads from the primary directly after an acknowledged WAIT_FOR_ALL_SLAVES write missed the write");
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // T5: a replica set without a journal (PoppyDB) gets no implied j and no MOR-111 warning for it
    // ---------------------------------------------------------------------------------------------------------

    @Test
    public void noImpliedJournalAndNoWarningOnABackendWithoutJournal() {
        ch.qos.logback.classic.Logger morphiumLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(Morphium.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.list = new CopyOnWriteArrayList<>();
        appender.start();
        morphiumLog.addAppender(appender);

        try (Morphium morphium = morphiumWithStub(new TopologyStub(true, false, false, 3, 3))) {
            assertFalse(morphium.getDriver().hasJournal(), "precondition: no journal");
            WriteConcern wc = morphium.getWriteConcernForClass(AllSlavesEntity.class);
            assertEquals(3, wc.getW());
            assertFalse(wc.isJ(), "a replica set without a journal (PoppyDB) must not get the implied j, got " + wc.asMap());
            assertFalse(Boolean.TRUE.equals(wc.asMap().get("j")));
            List<String> warnings = appender.list.stream().filter(ev -> ev.getLevel() == Level.WARN).map(ILoggingEvent::getFormattedMessage)
                .filter(msg -> msg.contains("has no journal")).toList();
            assertTrue(warnings.isEmpty(), "the implied flag was never asked for by the annotation, there is nothing to warn about: " + warnings);
            // the warning itself still works for an annotation that asks for the journal
            assertFalse(morphium.getWriteConcernForClass(MajorityJournaledEntity.class).isJ());
            assertEquals(1, appender.list.stream().filter(ev -> ev.getLevel() == Level.WARN).filter(ev -> ev.getFormattedMessage().contains("has no journal")).count(),
                "waitForJournalCommit = true on a backend without journal is still warned about once");
        } finally {
            morphiumLog.detachAppender(appender);
            appender.stop();
        }
    }

    // ---------------------------------------------------------------------------------------------------------

    /** InMemoryDriver that reports the topology and the backend properties it is told to. */
    private static class TopologyStub extends InMemoryDriver {
        private final boolean replicaSet;
        private final boolean journal;
        private final boolean cosmos;
        private final int setSize;
        private final int reachable;

        TopologyStub(boolean replicaSet, boolean journal, boolean cosmos, int setSize, int reachable) {
            this.replicaSet = replicaSet;
            this.journal = journal;
            this.cosmos = cosmos;
            this.setSize = setSize;
            this.reachable = reachable;
        }

        @Override
        public boolean isReplicaSet() {
            return replicaSet;
        }

        @Override
        public boolean hasJournal() {
            return journal;
        }

        @Override
        public boolean isCosmosDB() {
            return cosmos;
        }

        @Override
        public int getReplicaSetSize() {
            return setSize;
        }

        @Override
        public int getNumReachableHosts() {
            return reachable;
        }
    }

    private Morphium morphiumWithStub(InMemoryDriver stub) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        cfg.connectionSettings().setDatabase("mor202_stub");
        cfg.authSettings().setMongoAuthDb(null).setMongoLogin(null).setMongoPassword(null);
        cfg.clusterSettings().setHostSeed(new ArrayList<>());
        cfg.collectionCheckSettings().setCappedCheck(CappedCheck.WARN_ON_STARTUP).setIndexCheck(IndexCheck.WARN_ON_STARTUP);
        Morphium m = new Morphium(cfg);
        m.setDriver(stub);
        return m;
    }

    // --- entities ---

    @Entity(collectionName = "mor202_all_slaves")
    @WriteSafety(level = SafetyLevel.WAIT_FOR_ALL_SLAVES, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class AllSlavesEntity {
        @Id
        public MorphiumId id;
        public int counter;
    }

    @Entity(collectionName = "mor202_majority")
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    public static class MajorityEntity {
        @Id
        public MorphiumId id;
    }

    @Entity(collectionName = "mor202_wait_for_slave")
    @WriteSafety(level = SafetyLevel.WAIT_FOR_SLAVE, timeout = 10000)
    public static class WaitForSlaveEntity {
        @Id
        public MorphiumId id;
    }

    @Entity(collectionName = "mor202_basic")
    @WriteSafety(level = SafetyLevel.BASIC, timeout = 10000)
    public static class BasicEntity {
        @Id
        public MorphiumId id;
    }

    @Entity(collectionName = "mor202_majority_journaled")
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000, waitForJournalCommit = true)
    public static class MajorityJournaledEntity {
        @Id
        public MorphiumId id;
    }
}
