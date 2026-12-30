package de.caluga.morphium.driver;

import java.util.regex.Pattern;

/**
 * The message of a server error can quote documents (the duplicate key, for example), which do not belong into a log (#615, #616). The client still gets the message as it is.
 */
public final class LogRedaction {

    /** where the message of a server error, of a script or of the JDK starts to quote a value; what stands in front of it stays */
    private static final Pattern VALUES = Pattern.compile("(?s)(dup key|language override|\\{|For input string|Text '"
            + "|(?<=\\b(?:found|got|received|numeric elements|must be a string|non-negative number|result value|geo near query|argument|memory exhausted): )"
            + "|(?<=Duplicate _id! )|(?<=\\b_id: )|(?<=(?:JavaScript|\\$where|\\$function|\\$accumulator|mapReduce|map|reduce|finalize) failed: )"
            + "|(?<=near index )).*");

    private LogRedaction() {
    }

    /** the message with everything cut off from where it starts to quote values */
    public static String withoutValues(String message) {
        if (message == null) {
            return null;
        }

        return VALUES.matcher(message.replaceAll("(?<=WriteConflict: document )(?s:.*)(?= in )", "...")).replaceFirst("...");
    }

    /** the message of a failure without values; a script can throw any value of a document, so nothing of its message is kept */
    public static String messageOf(Throwable e) {
        return e.getMessage() != null && e.getClass().getName().startsWith("org.graalvm.polyglot.") ? "..." : withoutValues(e.getMessage());
    }

    /** {@link #describe(Throwable)} of the deepest cause that has a message */
    public static String describeRoot(Throwable e) {
        Throwable root = e;

        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current.getMessage() != null && !current.getMessage().isEmpty()) {
                root = current;
            }
        }

        return describe(root);
    }

    /** exception class, mongo code and the message without values; the class alone if there is no message */
    public static String describe(Throwable e) {
        MorphiumDriverException coded = coded(e);
        StringBuilder description = new StringBuilder(e.getClass().getSimpleName());

        if (coded != null) {
            description.append(" (code ").append(coded.getMongoCode()).append(')');
        }

        if (e.getMessage() != null) {
            description.append(": ").append(messageOf(e));
        }

        return description.toString();
    }

    /**
     * What may go into a log call as the throwable: the failure itself, or, if the server engine raised it with a code or a message of it quotes values, only its stack trace under a message without values.
     */
    public static Throwable forLog(Throwable e) {
        if (coded(e) == null && !quotesValues(e)) {
            return e;
        }

        Throwable stackOnly = new Throwable(describe(e));
        stackOnly.setStackTrace(e.getStackTrace());
        return stackOnly;
    }

    private static boolean quotesValues(Throwable e) {
        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current.getMessage() != null && !current.getMessage().equals(messageOf(current))) {
                return true;
            }
        }

        return false;
    }

    /** the deepest exception of the cause chain that carries a mongo code, or null */
    private static MorphiumDriverException coded(Throwable e) {
        MorphiumDriverException coded = null;

        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current instanceof MorphiumDriverException mde && mde.getMongoCode() != null) {
                coded = mde;
            }
        }

        return coded;
    }
}
