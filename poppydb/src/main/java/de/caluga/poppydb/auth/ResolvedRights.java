package de.caluga.poppydb.auth;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;

/** A user's resolved rights: built-in grants (also inherited through custom roles) and custom privileges. */
public final class ResolvedRights {

    /** One privilege of a custom role after resolving inheritance. */
    public record CustomPrivilege(String db, String collection, boolean cluster, boolean anyResource,
                                  List<String> actions) {
        public boolean covers(String db, String collection) {
            if (anyResource) {
                return true;
            }
            if (cluster) {
                return db == null;
            }
            if (this.db == null || this.db.isEmpty()) {
                return true; // empty db means every database, counts like anyResource
            }
            if (!this.db.equals(db)) {
                return false;
            }
            return this.collection == null || this.collection.isEmpty()
                    || this.collection.equals(collection);
        }
    }

    private final List<Grant> grants;
    private final List<Grant> directGrants;
    private final List<CustomPrivilege> privileges;

    public ResolvedRights(List<Grant> grants, List<Grant> directGrants, List<CustomPrivilege> privileges) {
        this.grants = grants == null ? List.of() : List.copyOf(grants);
        this.directGrants = directGrants == null ? List.of() : List.copyOf(directGrants);
        this.privileges = privileges == null ? List.of() : List.copyOf(privileges);
    }

    public static ResolvedRights empty() {
        return new ResolvedRights(List.of(), List.of(), List.of());
    }

    /** All grants, built-in and custom, direct and inherited. */
    public List<Grant> grants() {
        return grants;
    }

    public List<Grant> directGrants() {
        return directGrants;
    }

    public List<CustomPrivilege> privileges() {
        return privileges;
    }

    public boolean hasPrivileges() {
        for (CustomPrivilege p : privileges) {
            if (p.actions() != null && !p.actions().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    public boolean grantsAction(String action, String db, String collection) {
        for (CustomPrivilege p : privileges) {
            if (p.actions().contains(action) && p.covers(db, collection)) {
                return true;
            }
        }
        return false;
    }

    /** True if any custom privilege with one of the actions touches the database (any collection). */
    public boolean hasAnyOnDb(String db, String... actions) {
        for (CustomPrivilege p : privileges) {
            boolean actionMatches = false;
            for (String action : actions) {
                if (p.actions().contains(action)) {
                    actionMatches = true;
                    break;
                }
            }
            if (!actionMatches) {
                continue;
            }
            if (p.anyResource() || p.db() == null || p.db().isEmpty() || db.equals(p.db())) {
                return true;
            }
        }
        return false;
    }

    /** Resolves direct grants plus custom roles read through the supplied lookup. Pure. */
    public static ResolvedRights resolve(List<Grant> directGrants,
                                         BiFunction<String, String, Map<String, Object>> roleLookup) {
        List<Grant> all = new ArrayList<>();
        List<CustomPrivilege> privileges = new ArrayList<>();
        Set<String> seenGrants = new LinkedHashSet<>();
        Set<String> visiting = new LinkedHashSet<>();
        if (directGrants != null) {
            for (Grant g : directGrants) {
                resolveGrant(g, roleLookup, all, privileges, seenGrants, visiting, 0);
            }
        }
        return new ResolvedRights(all, directGrants == null ? List.of() : directGrants, privileges);
    }

    private static void resolveGrant(Grant grant,
                                     BiFunction<String, String, Map<String, Object>> roleLookup,
                                     List<Grant> all, List<CustomPrivilege> privileges,
                                     Set<String> seenGrants, Set<String> visiting, int depth) {
        if (grant == null || grant.role() == null || grant.db() == null || depth > 32) {
            return;
        }
        String grantKey = grant.db() + "\u0000" + grant.role();
        if (seenGrants.add(grantKey + "@" + depth)) {
            // keep every occurrence in the list, but avoid exponential re-walks below
        }
        all.add(grant);
        if (BuiltInRole.byName(grant.role()).isPresent()) {
            return;
        }
        if (!visiting.add(grantKey)) {
            return; // stored cycle: stop, the depth limit above also ends any chain
        }
        try {
            Map<String, Object> doc = roleLookup == null ? null : roleLookup.apply(grant.db(), grant.role());
            if (doc == null) {
                return;
            }
            parsePrivileges(doc.get("privileges"), privileges);
            for (Grant inherited : Grant.fromStored(doc.get("roles"), grant.db())) {
                resolveGrant(inherited, roleLookup, all, privileges, seenGrants, visiting, depth + 1);
            }
        } finally {
            visiting.remove(grantKey);
        }
    }

    @SuppressWarnings("unchecked")
    static void parsePrivileges(Object rawPrivileges, List<CustomPrivilege> out) {
        if (!(rawPrivileges instanceof List<?> list)) {
            return;
        }
        for (Object p : list) {
            if (!(p instanceof Map<?, ?> pm)) {
                continue;
            }
            Object resourceRaw = pm.get("resource");
            Object actionsRaw = pm.get("actions");
            if (!(resourceRaw instanceof Map<?, ?> rm) || !(actionsRaw instanceof List<?> al)) {
                continue;
            }
            List<String> actions = new ArrayList<>();
            for (Object a : al) {
                if (a instanceof String s) {
                    actions.add(s);
                }
            }
            boolean cluster = Boolean.TRUE.equals(rm.get("cluster"));
            boolean anyResource = Boolean.TRUE.equals(rm.get("anyResource"));
            String db = rm.get("db") instanceof String s ? s : null;
            String coll = rm.get("collection") instanceof String s ? s : null;
            if (db != null && db.isEmpty()) {
                anyResource = true;
            }
            out.add(new CustomPrivilege(db, coll, cluster, anyResource, List.copyOf(actions)));
        }
    }
}
