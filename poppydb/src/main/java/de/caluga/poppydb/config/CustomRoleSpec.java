package de.caluga.poppydb.config;

import java.util.List;

/** One custom role entry of a users file, validated by {@link UsersFileLoader}. */
public record CustomRoleSpec(String role, String db, List<Object> privileges, List<Object> roles) {
}
