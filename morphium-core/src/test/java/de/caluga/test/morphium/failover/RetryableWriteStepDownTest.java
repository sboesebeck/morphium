package de.caluga.test.morphium.failover;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.test.morphium.testutil.proxy.ReplyDroppingProxy;

/**
 * Retryable writes (#568) through step downs of the primary with replies lost on top: no write has an unknown outcome and every counter equals the
 * number of calls which returned. A step down can interrupt the wait for the write concern: that call reports an applied write whose majority is not
 * confirmed, it is never repeated, and the counter may or may not contain it. Needs a replica set of two data bearing members or more without authentication in {@code -Dmorphium.uri}.
 * Not on PoppyDB: its result ledger is not replicated, a lost reply is unknown after a step down there.
 */
@Tag("wire-failover")
@ExtendWith(ReplicaSetLock.class)
public class RetryableWriteStepDownTest {

    private static final Logger log = LoggerFactory.getLogger(RetryableWriteStepDownTest.class);
    private static final String DB = "retrycli_stepdown";
    private static final int WRITERS = 8;
    private static final int STEP_DOWNS = 3;

    @Test
    @Timeout(240)
    public void countersMatchTheCallsWhichReturned() throws Exception {
        String seed = RetryableWriteProxyTest.backendSeed();
        assumeTrue(seed != null, "needs -Dmorphium.uri of a replica set without authentication");
        String[] hp = seed.split(":");
        String originalPrimary;

        try (ControlChannel control = new ControlChannel(hp[0], Integer.parseInt(hp[1]), "admin", null, null)) {
            assumeTrue(!Boolean.TRUE.equals(control.command(Doc.of("hello", 1, "$db", "admin")).get("poppyDB")), "needs a MongoDB");
            List<Map<String, Object>> members = control.members();
            assumeTrue(members.stream().filter(m -> List.of("PRIMARY", "SECONDARY").contains(m.get("stateStr"))).count() > 1,
                "needs a replica set with a member to fail over to");
            originalPrimary = primary(members);
        }

        try (ReplyDroppingProxy proxy = new ReplyDroppingProxy(seed)) {
            PooledDriver driver = new PooledDriver();
            driver.setHostSeed(proxy.addresses());
            driver.setConnectionTimeout(2000);
            driver.setMaxWaitTime(20_000);
            driver.setServerSelectionTimeout(5000);
            driver.setHeartbeatFrequency(250);
            driver.setRetriesOnNetworkError(60);
            driver.setSleepBetweenErrorRetries(100);
            driver.setMaxConnections(30);
            driver.connect();

            try {
                run(driver, proxy, originalPrimary, hp);
            } finally {
                var drop = new DropDatabaseMongoCommand(driver.getPrimaryConnection(null)).setDb(DB);

                try {
                    drop.execute();
                } finally {
                    drop.releaseConnection();
                    driver.close();
                }
            }
        }
    }

    private static String primary(List<Map<String, Object>> members) {
        return members.stream().filter(m -> "PRIMARY".equals(m.get("stateStr"))).map(m -> String.valueOf(m.get("name"))).findFirst().orElse(null);
    }

    private void run(PooledDriver driver, ReplyDroppingProxy proxy, String originalPrimary, String[] hp) throws Exception {
        // every 200ms the reply of one write is lost, never the one of a repetition
        Set<Object> seen = ConcurrentHashMap.newKeySet();
        AtomicLong lastDrop = new AtomicLong();
        proxy.dropWhen((command, doc) -> {
            if (!command.equals("update") || !seen.add(List.of(doc.get("lsid"), doc.get("txnNumber")))) {
                return false;
            }

            long now = System.currentTimeMillis();
            long last = lastDrop.get();
            return now - last > 200 && lastDrop.compareAndSet(last, now);
        });

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicInteger unknown = new AtomicInteger();
        List<String> otherFailures = new java.util.concurrent.CopyOnWriteArrayList<>();
        int[] returned = new int[WRITERS];
        int[] unconfirmed = new int[WRITERS];
        List<Thread> writers = new ArrayList<>();

        for (int w = 0; w < WRITERS; w++) {
            int writer = w;
            Thread t = new Thread(() -> {
                while (running.get()) {
                    try {
                        var update = new UpdateMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl("counters")
                            .setUpdates(List.of(Doc.of("q", Doc.of("_id", writer), "u", Doc.of("$inc", Doc.of("v", 1)), "upsert", true, "multi", false)));

                        try {
                            update.execute();
                            returned[writer]++;
                        } finally {
                            update.releaseConnection();
                        }

                        Thread.sleep(5);
                    } catch (WriteConcernNotSatisfiedException e) {
                        unconfirmed[writer]++;
                    } catch (MorphiumWriteStateUnknownException e) {
                        log.error("unknown outcome", e);
                        unknown.incrementAndGet();
                    } catch (Exception e) {
                        log.error("write failed", e);
                        otherFailures.add(e.toString());
                    }
                }
            }, "counter-writer-" + w);
            writers.add(t);
            t.start();
        }

        int stepDowns = 0;

        try {
            for (int i = 0; i < STEP_DOWNS; i++) {
                Thread.sleep(2000);
                stepDowns += stepDownPrimary(hp) ? 1 : 0;
                // until the one with the highest priority has taken over again
                awaitPrimary(hp, originalPrimary);
            }

            Thread.sleep(2000);
        } finally {
            running.set(false);

            for (Thread t : writers) {
                t.join(60_000);
            }

            proxy.dropWhen((c, d) -> false);
            awaitPrimary(hp, originalPrimary);
        }

        FindCommand find = new FindCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl("counters");
        find.setFilter(Doc.of());
        List<Map<String, Object>> counters;

        try {
            counters = find.execute();
        } finally {
            find.releaseConnection();
        }

        double repeated = driver.getDriverStats().get(DriverStatsKey.RETRIED_WRITES);
        log.info("step downs {}, lost replies {}, repeated writes {}, calls {}", stepDowns, proxy.dropped.get(), repeated, java.util.Arrays.toString(returned));
        System.out.println("step downs " + stepDowns + ", lost replies " + proxy.dropped.get() + ", repeated writes " + repeated + ", calls "
            + java.util.Arrays.toString(returned) + ", write concern missed " + java.util.Arrays.toString(unconfirmed) + ", unknown " + unknown.get() + ", other failures " + otherFailures.size());

        assertEquals(STEP_DOWNS, stepDowns, "step downs which were accepted");
        assertTrue(repeated > 0, "nothing was repeated, the run proves nothing");
        assertEquals(0, unknown.get(), "writes with unknown outcome");
        assertEquals(List.of(), otherFailures);

        for (Map<String, Object> c : counters) {
            int writer = ((Number) c.get("_id")).intValue();
            int v = ((Number) c.get("v")).intValue();
            System.out.println("writer " + writer + ": counter " + v + ", returned " + returned[writer] + ", write concern missed " + unconfirmed[writer]);
            assertTrue(v >= returned[writer] && v <= returned[writer] + unconfirmed[writer], "counter of writer " + writer);
        }

        assertEquals(WRITERS, counters.size());
    }

    private static boolean stepDownPrimary(String[] hp) throws Exception {
        String primary;

        try (ControlChannel control = new ControlChannel(hp[0], Integer.parseInt(hp[1]), "admin", null, null)) {
            primary = primary(control.members());
        }

        String[] p = primary.split(":");

        try (ControlChannel control = new ControlChannel(p[0], Integer.parseInt(p[1]), "admin", null, null)) {
            Map<String, Object> result = control.commandTolerateClose(Doc.of("replSetStepDown", 8, "secondaryCatchUpPeriodSecs", 5, "$db", "admin"));
            log.info("stepped {} down: {}", primary, result);
            return result == null || result.get("ok") == null || ((Number) result.get("ok")).intValue() == 1;
        }
    }

    private static void awaitPrimary(String[] hp, String wanted) throws Exception {
        try (ControlChannel control = new ControlChannel(hp[0], Integer.parseInt(hp[1]), "admin", null, null)) {
            assertTrue(control.poll(60_000, () -> wanted.equals(primary(control.members()))), wanted + " did not become primary again");
        }
    }
}
