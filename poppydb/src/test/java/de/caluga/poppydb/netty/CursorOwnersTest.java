package de.caluga.poppydb.netty;

import de.caluga.poppydb.auth.AuthenticatedUser;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CursorOwners (package B, review follow-up): an entry of a still living cursor must never be
 * handed to another user, pruning only removes entries whose cursor is gone (an hour-old change
 * stream is the normal case, not garbage), nothing is scanned while the map is below its bound
 * and pruning is throttled so records do not scan the map one by one. The clock is injected.
 */
public class CursorOwnersTest {

    private static AuthenticatedUser user(String name) {
        return new AuthenticatedUser("db1", name);
    }

    @Test
    public void aLivingCursorKeepsItsOwner() {
        Set<Long> alive = new HashSet<>(Set.of(7L));
        CursorOwners owners = new CursorOwners(alive::contains, () -> 1_000L, 100, 1_000L);

        owners.record(7L, user("alice"));
        owners.record(7L, user("mallory"));

        assertThat(owners.ownerOf(7L)).as("a living cursor is not handed to another user")
                .isEqualTo(user("alice"));

        // a dead id may be taken over - its cursor is gone, the id can be recorded again
        owners.record(8L, user("alice"));
        owners.record(8L, user("bob"));
        assertThat(owners.ownerOf(8L)).isEqualTo(user("bob"));
    }

    @Test
    public void pruningRemovesDeadEntriesAndKeepsALongRunningStream() {
        Set<Long> alive = new HashSet<>(Set.of(1L));
        AtomicLong clock = new AtomicLong(1_000_000L);
        CursorOwners owners = new CursorOwners(alive::contains, clock::get, 4, 1_000L);

        owners.record(1L, user("alice")); // a change stream, alive
        owners.record(2L, user("bob"));   // dead
        owners.record(3L, user("carol")); // dead
        owners.record(4L, user("dave"));  // dead

        // an hour later - the messaging case: the change stream is still open and used
        clock.addAndGet(3_600_000L);
        assertThat(owners.ownerOf(1L)).isEqualTo(user("alice"));

        owners.record(5L, user("erin")); // crosses the bound, triggers the prune

        assertThat(owners.ownerOf(1L)).as("an hour-old living change stream survives the prune")
                .isEqualTo(user("alice"));
        assertThat(owners.ownerOf(2L)).as("dead entry is gone").isNull();
        assertThat(owners.ownerOf(3L)).as("dead entry is gone").isNull();
        assertThat(owners.ownerOf(4L)).as("dead entry is gone").isNull();
        assertThat(owners.ownerOf(5L)).isEqualTo(user("erin"));
    }

    @Test
    public void belowTheBoundNothingIsScanned() {
        AtomicInteger checks = new AtomicInteger();
        CursorOwners owners = new CursorOwners(id -> {
            checks.incrementAndGet();
            return true;
        }, () -> 1_000L, 10, 1_000L);

        for (long id = 1; id <= 5; id++) {
            owners.record(id, user("u"));
        }
        for (long id = 1; id <= 5; id++) {
            owners.record(id, user("u")); // updates of existing entries
        }

        assertThat(checks.get()).isZero();
    }

    @Test
    public void pruningIsThrottledAndNeverScansOnEveryRecord() {
        AtomicInteger checks = new AtomicInteger();
        CursorOwners owners = new CursorOwners(id -> {
            checks.incrementAndGet();
            return true;
        }, () -> 1_000L, 2, 60_000L);

        for (long id = 1; id <= 500; id++) {
            owners.record(id, user("u"));
        }

        // the clock did not move: at most the one prune the bound crossed may have scanned
        assertThat(checks.get()).as("pruning must not scan the map on every record")
                .isLessThan(10);
    }
}
