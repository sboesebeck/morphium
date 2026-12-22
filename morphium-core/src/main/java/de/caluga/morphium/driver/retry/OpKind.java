package de.caluga.morphium.driver.retry;

/** What kind of operation failed (#293): the retry decision for REPLY_LOST depends on it. */
public enum OpKind {
    READ, WRITE, ADMIN
}
