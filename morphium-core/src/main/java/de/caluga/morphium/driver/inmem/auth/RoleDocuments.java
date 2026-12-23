package de.caluga.morphium.driver.inmem.auth;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Builds and validates role documents in the shape mongod keeps in admin.system.roles:
 * {_id: "&lt;db&gt;.&lt;role&gt;", role, db, privileges: [{resource, actions}], roles: [{role, db}]}.
 */
public final class RoleDocuments {

    private static final Set<String> RESOURCE_KEYS = Set.of("db", "collection", "cluster", "anyResource");
    private static final Set<String> PRIVILEGE_KEYS = Set.of("resource", "actions");
    private static final Set<String> ROLE_GRANT_KEYS = Set.of("role", "db");

    private RoleDocuments() {
    }

    public static String roleId(String db, String role) {
        return db + "." + role;
    }

    /** Same rules as user database names: no dot/space/slash/backslash/$ and non-empty. */
    public static boolean isValidName(String name) {
        if (name == null || name.isEmpty()) {
            return false;
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c == '.' || c == ' ' || c == '/' || c == '\\' || c == '$') {
                return false;
            }
        }
        return true;
    }

    /**
     * Validates a createRole/updateRole definition. Returns an error message or null.
     * For createRole ({@code requireBoth}) both privileges and roles must be present;
     * for updateRole both are optional but at least one must be given.
     */
    public static String validateRoleDefinition(String db, String roleName, Map<String, Object> cmd,
                                                boolean requireBoth) {
        if (!isValidName(db)) {
            return "Invalid database name";
        }
        if (!isValidName(roleName)) {
            return "Invalid role name";
        }
        if (RoleActions.isBuiltInRole(roleName)) {
            return "Role name '" + roleName + "' is reserved for a built-in role";
        }
        if (hasCaseVariant(cmd, "privileges") || hasCaseVariant(cmd, "roles")) {
            return "Ambiguous role field spelling";
        }
        boolean hasPrivileges = cmd.containsKey("privileges");
        boolean hasRoles = cmd.containsKey("roles");
        if (requireBoth && (!hasPrivileges || !hasRoles)) {
            return "\"" + (hasPrivileges ? "roles" : "privileges") + "\" field is required";
        }
        if (!requireBoth && !hasPrivileges && !hasRoles) {
            return "updateRole requires privileges or roles";
        }
        if (hasPrivileges) {
            String err = validatePrivileges(db, roleName, cmd.get("privileges"));
            if (err != null) {
                return err;
            }
        }
        if (hasRoles) {
            String err = validateInheritedRoles(db, roleName, cmd.get("roles"));
            if (err != null) {
                return err;
            }
        }
        return null;
    }

    public static String validatePrivilegesForRole(String db, String roleName, Object raw) {
        return validatePrivileges(db, roleName, raw);
    }

    public static String validateRolesForRole(String db, String roleName, Object raw) {
        return validateInheritedRoles(db, roleName, raw);
    }

    private static String validatePrivileges(String db, String roleName, Object raw) {
        if (!(raw instanceof List<?> privileges)) {
            return "privileges must be an array";
        }
        for (int i = 0; i < privileges.size(); i++) {
            Object p = privileges.get(i);
            if (!(p instanceof Map<?, ?> map)) {
                return "privilege #" + i + " must be a document";
            }
            if (!checkExactKeys(map, PRIVILEGE_KEYS)) {
                return "privilege #" + i + " has an unknown or ambiguous field";
            }
            if (!map.containsKey("resource") || !map.containsKey("actions")) {
                return "privilege #" + i + " requires resource and actions";
            }
            String resErr = validateResource(db, roleName, map.get("resource"), i);
            if (resErr != null) {
                return resErr;
            }
            Object actions = map.get("actions");
            if (!(actions instanceof List<?> actionList) || actionList.isEmpty()) {
                return "privilege #" + i + " actions must be a non-empty array";
            }
            for (Object a : actionList) {
                if (!(a instanceof String action) || !RoleActions.isKnownAction(action)) {
                    return "Unknown action: " + a;
                }
            }
        }
        return null;
    }

    private static String validateResource(String db, String roleName, Object raw, int index) {
        if (!(raw instanceof Map<?, ?> map)) {
            return "privilege #" + index + " resource must be a document";
        }
        if (!checkExactKeys(map, RESOURCE_KEYS)) {
            return "privilege #" + index + " resource has an unknown or ambiguous field";
        }
        boolean cluster = Boolean.TRUE.equals(map.get("cluster"));
        boolean anyResource = Boolean.TRUE.equals(map.get("anyResource"));
        boolean dbForm = map.containsKey("db");
        int forms = (cluster ? 1 : 0) + (anyResource ? 1 : 0) + (dbForm ? 1 : 0);
        if (forms != 1) {
            return "privilege #" + index + " resource must be {db, collection}, {cluster: true} or "
                    + "{anyResource: true}";
        }
        boolean emptyDb = false;
        if (dbForm) {
            if (!(map.get("db") instanceof String resDb) || !map.containsKey("collection")
                    || !(map.get("collection") instanceof String resColl)) {
                return "privilege #" + index + " resource needs string db and collection";
            }
            if (!resDb.isEmpty() && !isValidName(resDb)) {
                return "Invalid database name in resource";
            }
            if (!resColl.isEmpty() && resColl.startsWith("system.")) {
                return "Resource collection must not be a system collection";
            }
            emptyDb = resDb.isEmpty();
        } else if (map.containsKey("db") || map.containsKey("collection")) {
            return "privilege #" + index + " resource mixes forms";
        }
        // A role outside admin may only name resources of its own database.
        if (!"admin".equals(db)) {
            if (!dbForm || emptyDb || !db.equals(map.get("db"))) {
                return "Role on database '" + db + "' may only name resources of its own database";
            }
        }
        return null;
    }

    private static String validateInheritedRoles(String db, String roleName, Object raw) {
        if (!(raw instanceof List<?> roles)) {
            return "roles must be an array";
        }
        for (int i = 0; i < roles.size(); i++) {
            Object r = roles.get(i);
            String grantRole;
            String grantDb = db;
            if (r instanceof String s) {
                grantRole = s;
            } else if (r instanceof Map<?, ?> map) {
                if (!checkExactKeys(map, ROLE_GRANT_KEYS)) {
                    return "role #" + i + " has an unknown or ambiguous field";
                }
                if (!(map.get("role") instanceof String s) || s.isEmpty()) {
                    return "role #" + i + " needs a non-empty role";
                }
                grantRole = s;
                if (map.containsKey("db")) {
                    if (!(map.get("db") instanceof String ds) || ds.isEmpty()) {
                        return "role #" + i + " needs a non-empty db";
                    }
                    grantDb = ds;
                }
            } else {
                return "role #" + i + " must be a string or a document with role and db";
            }
            if (!isValidName(grantRole) || !isValidName(grantDb)) {
                return "role #" + i + " has an invalid role or database name";
            }
            if (!"admin".equals(db) && !db.equals(grantDb)) {
                return "Role on database '" + db + "' may only name inherited roles of its own database";
            }
        }
        return null;
    }

    /** Builds the stored document. Call after validateRoleDefinition. */
    public static Map<String, Object> buildRoleDocument(String db, String roleName, Object privilegesRaw,
                                                        Object rolesRaw) {
        List<Object> privileges = new ArrayList<>();
        if (privilegesRaw instanceof List<?> list) {
            for (Object p : list) {
                Map<?, ?> map = (Map<?, ?>) p;
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("resource", copyResource((Map<?, ?>) map.get("resource")));
                out.put("actions", new ArrayList<>((List<?>) map.get("actions")));
                privileges.add(out);
            }
        }
        List<Object> roles = new ArrayList<>();
        if (rolesRaw instanceof List<?> list) {
            for (Object r : list) {
                String grantRole;
                String grantDb = db;
                if (r instanceof Map<?, ?> map) {
                    grantRole = (String) map.get("role");
                    if (map.get("db") instanceof String ds) {
                        grantDb = ds;
                    }
                } else {
                    grantRole = (String) r;
                }
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("role", grantRole);
                out.put("db", grantDb);
                roles.add(out);
            }
        }
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", roleId(db, roleName));
        doc.put("role", roleName);
        doc.put("db", db);
        doc.put("privileges", privileges);
        doc.put("roles", roles);
        return doc;
    }

    private static Map<String, Object> copyResource(Map<?, ?> resource) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (Boolean.TRUE.equals(resource.get("cluster"))) {
            out.put("cluster", true);
        } else if (Boolean.TRUE.equals(resource.get("anyResource"))) {
            out.put("anyResource", true);
        } else {
            out.put("db", resource.get("db"));
            out.put("collection", resource.get("collection"));
        }
        return out;
    }

    private static boolean checkExactKeys(Map<?, ?> map, Set<String> allowed) {
        for (Object key : map.keySet()) {
            if (!(key instanceof String s) || !allowed.contains(s)) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasCaseVariant(Map<?, ?> map, String name) {
        if (map == null) {
            return false;
        }
        for (Object key : map.keySet()) {
            if (key instanceof String s && !s.equals(name) && s.equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }
}
