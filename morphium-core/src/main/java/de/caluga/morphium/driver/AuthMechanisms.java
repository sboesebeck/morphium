package de.caluga.morphium.driver;

import java.util.List;
import java.util.Locale;

/** The login mechanisms Morphium implements (#505). */
public final class AuthMechanisms {
    public static final String SCRAM_SHA_1 = "SCRAM-SHA-1";
    public static final String SCRAM_SHA_256 = "SCRAM-SHA-256";
    public static final String MONGODB_X509 = "MONGODB-X509";

    private static final List<String> SUPPORTED = List.of(SCRAM_SHA_1, SCRAM_SHA_256, MONGODB_X509);

    private AuthMechanisms() {
    }

    /**
     * The configured value in the spelling that goes on the wire.
     *
     * @return {@code null} for {@code null} or a blank value: the mechanism is then chosen from the
     *         answer of the server
     * @throws IllegalArgumentException for a mechanism Morphium does not implement
     */
    public static String normalize(String mechanism) {
        if (mechanism == null || mechanism.isBlank()) {
            return null;
        }

        String ret = mechanism.strip().toUpperCase(Locale.ROOT);

        if (!SUPPORTED.contains(ret)) {
            // only something that looks like a mechanism name is quoted: a mixed up setting can hold a password
            String shown = mechanism.matches("(?i)(SCRAM|MONGODB|PLAIN|GSSAPI)[A-Za-z0-9_-]{0,30}") ? " '" + mechanism + "'" : "";
            throw new IllegalArgumentException("Unsupported authentication mechanism" + shown + ", supported: " + String.join(", ", SUPPORTED));
        }

        return ret;
    }

    public static boolean isScram(String mechanism) {
        return SCRAM_SHA_1.equals(mechanism) || SCRAM_SHA_256.equals(mechanism);
    }

    /** A configured SCRAM mechanism without complete credentials would silently skip the login. */
    public static void requireCredentials(String mechanism, String authDb, String user, String password) {
        if (isScram(mechanism) && (authDb == null || authDb.isEmpty() || user == null || user.isEmpty() || password == null)) {
            throw new IllegalArgumentException("Authentication mechanism " + mechanism + " is configured, but login, password or auth database are missing");
        }
    }
}
