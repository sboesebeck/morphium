package de.caluga.morphium.driver.retry;

/**
 * The phase of a request in which a failure happened (#293). The connection layer tags every
 * driver-level failure with the phase it occurred in - the load-bearing prerequisite for
 * telling a failure where the command never reached the server ({@link ErrorCategory#NETWORK_SEND_FAILED})
 * from one where the command may or may not have been executed ({@link ErrorCategory#REPLY_LOST}):
 * both surface as {@code MorphiumDriverNetworkException} today, and only the phase separates them.
 */
public enum FailurePhase {
    /** Establishing the connection (connect, server selection). */
    CONNECT,
    /** Writing the request to the socket - the server may never have seen it. */
    SENDING,
    /** Waiting for the reply - the request reached the wire, the outcome is unknown. */
    AWAITING_REPLY,
    /** The reply arrived and carried the failure (an error answer, not a transport problem). */
    POST_REPLY
}
