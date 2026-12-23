package de.caluga.poppydb.auth;

/** A logged-in user: mongod identifies a user by database and name, not by the name alone. */
public record AuthenticatedUser(String db, String name) {
}
