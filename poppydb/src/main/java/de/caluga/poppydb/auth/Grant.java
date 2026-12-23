package de.caluga.poppydb.auth;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** One granted role, e.g. readWrite on "shop". */
public record Grant(String role, String db) {

    /** Reads the stored/wire form: a list of {role, db} documents or plain names; a plain name means defaultDb. */
    public static List<Grant> fromStored(Object roles, String defaultDb) {
        List<Grant> grants = new ArrayList<>();
        if (!(roles instanceof List<?> list)) {
            return grants;
        }
        for (Object entry : list) {
            if (entry instanceof String name) {
                if (!name.isBlank()) {
                    grants.add(new Grant(name, defaultDb));
                }
            } else if (entry instanceof Map<?, ?> map) {
                Object role = map.get("role");
                if (!(role instanceof String roleName) || roleName.isBlank()) {
                    continue;
                }
                String db = defaultDb;
                Object rawDb = map.get("db");
                if (rawDb != null) {
                    if (!(rawDb instanceof String dbName) || dbName.isEmpty()) {
                        continue;
                    }
                    db = dbName;
                }
                grants.add(new Grant(roleName, db));
            }
        }
        return grants;
    }
}
