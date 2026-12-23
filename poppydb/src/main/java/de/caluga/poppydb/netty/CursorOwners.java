package de.caluga.poppydb.netty;

import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.poppydb.auth.AuthenticatedUser;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;

/**
 * Who opened which server-side cursor, shared by all connections of one PoppyDB instance
 * (#506 package B, plan 2.4). Find cursors, tailable cursors, change streams and the driver's
 * own aggregate cursors all live per server, not per connection - so the owner has to live here
 * too, next to the per-instance {@link FindCursorRegistry} and {@link WatchCursorManager}.
 *
 * <p>An entry of a still living cursor is never handed to another user: a cursor id that already
 * has an owner keeps it while the cursor exists. Pruning only drops entries whose cursor no
 * longer exists anywhere ({@link #alive}), never a living stream however old it gets - a
 * messaging change stream lives for hours or days. Pruning is skipped while the map is below its
 * bound and runs at most once per {@code pruneIntervalMs}, so recording a cursor does not scan
 * the map.
 */
public class CursorOwners {

    static final int DEFAULT_MAX_ENTRIES = 100_000;
    static final long DEFAULT_PRUNE_INTERVAL_MS = 60_000L;

    private final ConcurrentHashMap<Long, AuthenticatedUser> owners = new ConcurrentHashMap<>();
    /** Tells whether a cursor id still exists; null means the caller cannot tell - nothing is pruned. */
    private final LongPredicate alive;
    private final LongSupplier clockMs;
    private final int maxEntries;
    private final long pruneIntervalMs;
    private final AtomicLong nextPruneAtMs = new AtomicLong(Long.MIN_VALUE / 2);

    public CursorOwners() {
        this(null, System::currentTimeMillis, DEFAULT_MAX_ENTRIES, DEFAULT_PRUNE_INTERVAL_MS);
    }

    public CursorOwners(LongPredicate alive, LongSupplier clockMs) {
        this(alive, clockMs, DEFAULT_MAX_ENTRIES, DEFAULT_PRUNE_INTERVAL_MS);
    }

    CursorOwners(LongPredicate alive, LongSupplier clockMs, int maxEntries, long pruneIntervalMs) {
        this.alive = alive;
        this.clockMs = clockMs == null ? System::currentTimeMillis : clockMs;
        this.maxEntries = maxEntries;
        this.pruneIntervalMs = pruneIntervalMs;
    }

    /** True if any of the server's cursor stores still knows this cursor id. */
    public static boolean exists(WatchCursorManager watchCursors, FindCursorRegistry findCursors,
                                 InMemoryDriver driver, long cursorId) {
        if (watchCursors != null && (watchCursors.hasCursor(cursorId) || watchCursors.isEndedWatchCursor(cursorId))) {
            return true;
        }
        if (findCursors != null && findCursors.containsKey(cursorId)) {
            return true;
        }
        return driver != null && driver.hasActiveCursor(cursorId);
    }

    public void record(long cursorId, AuthenticatedUser owner) {
        if (cursorId == 0L || owner == null) {
            return;
        }

        AuthenticatedUser existing = owners.get(cursorId);

        if (existing != null) {
            if (existing.equals(owner)) {
                return;
            }
            if (alive == null || alive.test(cursorId)) {
                // a living cursor keeps its owner; the id is not handed over silently
                return;
            }
            // the old cursor is gone - the id may belong to the new one
        }

        pruneIfNeeded(clockMs.getAsLong());
        owners.put(cursorId, owner);
    }

    /** The user that opened the cursor, or null when nothing is known about it. */
    public AuthenticatedUser ownerOf(long cursorId) {
        return owners.get(cursorId);
    }

    public void remove(long cursorId) {
        owners.remove(cursorId);
    }

    private void pruneIfNeeded(long now) {
        if (alive == null || owners.size() < maxEntries) {
            return;
        }

        long next = nextPruneAtMs.get();

        if (now < next || !nextPruneAtMs.compareAndSet(next, now + pruneIntervalMs)) {
            return;
        }
        owners.entrySet().removeIf(e -> !alive.test(e.getKey()));
    }
}
