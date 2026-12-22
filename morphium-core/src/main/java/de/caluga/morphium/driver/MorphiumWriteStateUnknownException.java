package de.caluga.morphium.driver;

/**
 * A write was sent, its reply never arrived, and the outcome is unknown: the command may or may
 * not have been executed (#293, section 5.4, phase 1).
 *
 * <p><b>The write may or may not have been applied; the caller must reconcile or make the
 * operation idempotent.</b> The operation is never re-sent on this exception - without
 * server-side deduplication ({@code (lsid, txnNumber)}, phase 2 of #293) a re-send could apply
 * it twice, so phase 1 fails loudly instead of guessing. This replaces the old at-least-once
 * behaviour, which re-sent every lost-reply write and hid the ambiguity behind an
 * E11000-reconciliation on the {@code _id}.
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
