package de.caluga.morphium.driver;

/**
 * A write was sent, its reply never arrived, and the outcome is unknown: the command may or may
 * not have been executed (#293, section 5.4, phase 1).
 *
 * <p><b>The write may or may not have been applied; the caller must reconcile or make the
 * operation idempotent.</b> The operation is never re-sent on this exception: sending it again could apply it twice.
 *
 * <p>A retryable write (#568, {@code retryWrites}, on a replica set, a mongos or a PoppyDB which deduplicates) is sent once more with the same
 * {@code (lsid, txnNumber)} after a lost reply, and the server applies it only once. This exception is left for the cases where that does not
 * help: the reply of the repetition is lost as well (a write slower than {@code maxWaitTime} usually ends here, after two timeouts), the
 * repetition could not be sent to a server which would recognise it (no primary, another PoppyDB process), or it was answered with something
 * which does not tell what became of the first send. Writes which are not retryable end here with the first lost reply: {@code multi} updates
 * and deletes, {@code w: 0}, a standalone mongod, {@code retryWrites=false}, and anything sent with {@code executeAsync()} or a generic command.
 *
 * <p>Extends {@link MorphiumDriverNetworkException} so existing {@code catch} blocks keep
 * working; callers that want to distinguish it can.
 */
public class MorphiumWriteStateUnknownException extends MorphiumDriverNetworkException {

    private final String commandName;
    private final String namespace;
    private final int attempts;

    public MorphiumWriteStateUnknownException(String commandName, String namespace, int attempts, Throwable cause) {
        super(buildMessage(commandName, namespace, attempts), cause);
        this.commandName = commandName;
        this.namespace = namespace;
        this.attempts = attempts;
    }

    private static String buildMessage(String commandName, String namespace, int attempts) {
        return "Write state unknown: the reply to " + commandName
                + (namespace == null || namespace.isEmpty() ? "" : " on " + namespace)
                + " was lost after " + attempts + " attempt(s) - the write may or may not have been applied; "
                + "reconcile or make the operation idempotent before sending it again";
    }

    /** The command that was sent (e.g. {@code insert}). */
    public String getCommandName() {
        return commandName;
    }

    /** The namespace it targeted (e.g. {@code db.coll}); empty when unknown. */
    public String getNamespace() {
        return namespace;
    }

    /** How many attempts were made, the last of which lost its reply. */
    public int getAttempts() {
        return attempts;
    }
}
