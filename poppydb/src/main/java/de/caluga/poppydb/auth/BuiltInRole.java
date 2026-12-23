package de.caluga.poppydb.auth;

import java.util.Optional;

public enum BuiltInRole {
    READ("read", false),
    READ_WRITE("readWrite", false),
    DB_ADMIN("dbAdmin", false),
    USER_ADMIN("userAdmin", false),
    DB_OWNER("dbOwner", false),
    READ_ANY_DATABASE("readAnyDatabase", true),
    READ_WRITE_ANY_DATABASE("readWriteAnyDatabase", true),
    DB_ADMIN_ANY_DATABASE("dbAdminAnyDatabase", true),
    USER_ADMIN_ANY_DATABASE("userAdminAnyDatabase", true),
    CLUSTER_MONITOR("clusterMonitor", true),
    CLUSTER_ADMIN("clusterAdmin", true),
    ROOT("root", true);

    private final String roleName;
    private final boolean adminOnly;

    BuiltInRole(String roleName, boolean adminOnly) {
        this.roleName = roleName;
        this.adminOnly = adminOnly;
    }

    public String roleName() {
        return roleName;
    }

    /** True for roles that only have an effect with db "admin". */
    boolean adminOnly() {
        return adminOnly;
    }

    public static Optional<BuiltInRole> byName(String name) {
        if (name == null) {
            return Optional.empty();
        }
        for (BuiltInRole role : values()) {
            if (role.roleName.equals(name)) {
                return Optional.of(role);
            }
        }
        return Optional.empty();
    }
}
