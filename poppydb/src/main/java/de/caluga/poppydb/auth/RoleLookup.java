package de.caluga.poppydb.auth;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.inmem.auth.UserDocuments;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Reads a user's document and its stored roles from the local {@code admin.system.users}, cached
 * for at most one second (#506 package B, plan 4.6). One instance per server, shared by all
 * handlers; the clock is injectable so the cache lifetime is testable without sleeping.
 *
 * <p>The raw roles are returned as stored - turning them into grants is the authorizer's job.
 * A missing user has no roles. While the node runs its initial sync the last known document stays
 * in force: the sync clears {@code admin.system.users} for a moment.
 */
public class RoleLookup {

    private static final Logger log = LoggerFactory.getLogger(RoleLookup.class);

    static final long CACHE_TTL_MS = 1000;
    static final int MAX_ENTRIES = 1024;

    /** The cached state of one user; {@code document} is null when the user does not exist. */
    private record Entry(Map<String, Object> document, long readAtMs) {}

    private final InMemoryDriver driver;
    private final BooleanSupplier initialSyncActive;
    private final LongSupplier clockMs;
    private final ConcurrentHashMap<AuthenticatedUser, Entry> cache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Entry> roleCache = new ConcurrentHashMap<>();

    public RoleLookup(InMemoryDriver driver, BooleanSupplier initialSyncActive, LongSupplier clockMs) {
        this.driver = driver;
        this.initialSyncActive = initialSyncActive == null ? () -> false : initialSyncActive;
        this.clockMs = clockMs == null ? System::currentTimeMillis : clockMs;
    }

    public RoleLookup(InMemoryDriver driver, BooleanSupplier initialSyncActive) {
        this(driver, initialSyncActive, System::currentTimeMillis);
    }

    /** The stored user document ({@code _id}, user, db, credentials, roles), or null if absent. */
    public Map<String, Object> userDocument(AuthenticatedUser user) {
        return lookup(user).document();
    }

    /** The raw stored roles of the user, or null when the user does not exist. */
    public Object storedRoles(AuthenticatedUser user) {
        Map<String, Object> doc = lookup(user).document();
        return doc == null ? null : doc.get("roles");
    }

    /** The stored role document ({@code _id}, role, db, privileges, roles), or null if absent. */
    public Map<String, Object> roleDocument(String db, String role) {
        if (db == null || role == null) {
            return null;
        }
        String key = db + "\u0000" + role;
        long now = clockMs.getAsLong();
        Entry cached = roleCache.get(key);
        if (cached != null && now - cached.readAtMs() < CACHE_TTL_MS) {
            return cached.document();
        }
        if (cached != null && initialSyncActive.getAsBoolean()) {
            return cached.document();
        }
        Map<String, Object> doc = readRole(db, role);
        if (doc == null && cached != null && initialSyncActive.getAsBoolean()) {
            return cached.document();
        }
        Entry fresh = new Entry(doc, now);
        if (roleCache.size() >= MAX_ENTRIES && !roleCache.containsKey(key)) {
            roleCache.clear();
        }
        roleCache.put(key, fresh);
        return doc;
    }

    /** Resolves the user's built-in grants and custom privileges through the role cache. */
    public ResolvedRights resolveRights(AuthenticatedUser user) {
        Map<String, Object> doc = lookup(user).document();
        if (doc == null) {
            return ResolvedRights.empty();
        }
        List<Grant> direct = Grant.fromStored(doc.get("roles"), user.db());
        return ResolvedRights.resolve(direct, this::roleDocument);
    }

    /** Test hook: entries currently in the cache. */
    int cachedUsers() {
        return cache.size();
    }

    private Map<String, Object> readRole(String db, String role) {
        try {
            List<Map<String, Object>> docs = driver.find("admin", "system.roles",
                    Doc.of("_id", de.caluga.morphium.driver.inmem.auth.RoleDocuments.roleId(db, role)),
                    null, null, 0, 1);
            if (docs == null || docs.isEmpty()) {
                return null;
            }
            return docs.get(0);
        } catch (Exception e) {
            log.warn("could not read role {}@{}: {}", role, db, e.getMessage());
            return null;
        }
    }

    private Entry lookup(AuthenticatedUser user) {
        if (user == null || user.name() == null || user.db() == null) {
            return new Entry(null, 0);
        }
        long now = clockMs.getAsLong();
        Entry cached = cache.get(user);
        if (cached != null && now - cached.readAtMs() < CACHE_TTL_MS) {
            return cached;
        }
        if (cached != null && initialSyncActive.getAsBoolean()) {
            // initial sync clears admin.system.users for a moment: keep the last known roles
            return cached;
        }
        // the read happens outside any lock - concurrent lookups of the same user may read twice
        Map<String, Object> doc = readUser(user);
        if (doc == null && cached != null && initialSyncActive.getAsBoolean()) {
            return cached;
        }
        Entry fresh = new Entry(doc, now);
        if (cache.size() >= MAX_ENTRIES && !cache.containsKey(user)) {
            cache.clear(); // shortcut: bound the cache by dropping it, reconsider when lookups get hot
        }
        cache.put(user, fresh);
        return fresh;
    }

    private Map<String, Object> readUser(AuthenticatedUser user) {
        try {
            List<Map<String, Object>> docs = driver.find("admin", "system.users",
                    Doc.of("_id", UserDocuments.userId(user.db(), user.name())), null, null, 0, 1);
            if (docs == null || docs.isEmpty()) {
                return null;
            }
            return docs.get(0);
        } catch (Exception e) {
            log.warn("could not read user {}@{}: {}", user.name(), user.db(), e.getMessage());
            return null;
        }
    }
}
