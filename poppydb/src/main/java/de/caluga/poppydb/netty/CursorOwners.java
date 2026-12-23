package de.caluga.poppydb.netty;

import de.caluga.poppydb.auth.AuthenticatedUser;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Who opened which server-side cursor, shared by all connections of one PoppyDB instance
 * (#506 package B, plan 2.4). Find cursors, tailable cursors, change streams and the driver's
 * own aggregate cursors all live per server, not per connection - so the owner has to live here
 * too, next to the per-instance {@link FindCursorRegistry} and {@link WatchCursorManager}.
 */
public class CursorOwners {

    /** Entries older than this are dropped when the map grows past its bound. */
    private static final long MAX_AGE_MS = 60 * 60 * 1000L;
    private static final int MAX_ENTRIES = 100_000;

    private record Entry(AuthenticatedUser user, long atMs) {}

    private final ConcurrentHashMap<Long, Entry> owners = new ConcurrentHashMap<>();

    public void record(long cursorId, AuthenticatedUser owner) {
        if (cursorId == 0L || owner == null) {
            return;
        }
        if (owners.size() >= MAX_ENTRIES) {
            // shortcut: cursors that die inside WatchCursorManager/FindCursorRegistry are not
            // cleared here one by one, so old ids are pruned by age once the map gets large
            long cutoff = System.currentTimeMillis() - MAX_AGE_MS;
            owners.entrySet().removeIf(e -> e.getValue().atMs() < cutoff);
        }
        owners.put(cursorId, new Entry(owner, System.currentTimeMillis()));
    }

    /** The user that opened the cursor, or null when nothing is known about it. */
    public AuthenticatedUser ownerOf(long cursorId) {
        Entry e = owners.get(cursorId);
        return e == null ? null : e.user();
    }

    public void remove(long cursorId) {
        owners.remove(cursorId);
    }
}
