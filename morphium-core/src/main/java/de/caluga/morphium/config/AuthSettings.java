package de.caluga.morphium.config;

import de.caluga.morphium.annotations.Embedded;

public class AuthSettings extends Settings {
    private String mongoLogin = null, mongoAuthDb = null;
    @Secret
    private String mongoPassword = null;

    /**
     * Authentication mechanism, case does not matter.
     * {@code null} or empty - username/password auth, the mechanism is chosen from the answer of the server (default).
     * {@code "SCRAM-SHA-1"} / {@code "SCRAM-SHA-256"} - exactly this mechanism; login, password and auth database
     *  are required, and a server that does not offer it is an error.
     * {@code "MONGODB-X509"} - X.509 client-certificate auth (no username/password needed;
     *  requires {@code useSSL=true} and a keystore containing the client certificate).
     * Any other value is refused when Morphium connects.
     */
    private String authMechanism = null;

    public String getMongoLogin() {
        return mongoLogin;
    }

    public AuthSettings setMongoLogin(String mongoLogin) {
        this.mongoLogin = mongoLogin;
        return this;
    }

    public String getMongoPassword() {
        return mongoPassword;
    }

    public AuthSettings setMongoPassword(String mongoPassword) {
        this.mongoPassword = mongoPassword;
        return this;
    }

    public String getMongoAuthDb() {
        return mongoAuthDb;
    }

    public AuthSettings setMongoAuthDb(String mongoAuthDb) {
        this.mongoAuthDb = mongoAuthDb;
        return this;
    }

    public String getAuthMechanism() {
        return authMechanism;
    }

    public AuthSettings setAuthMechanism(String authMechanism) {
        this.authMechanism = authMechanism;
        return this;
    }
}
