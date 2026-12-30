package de.caluga.morphium.driver;

/**
 * The message of a server error can quote documents (the duplicate key, for example), which do not belong into a log (#615, #616). The client still gets the message as it is.
 */
public final class LogRedaction {

    private LogRedaction() {
    }

    /** the message with everything cut off from where it starts to quote values */
    public static String withoutValues(String message) {
        if (message == null) {
            return null;
        }

        return message.replaceAll("(?<=WriteConflict: document )(?s:.*)(?= in )", "...").replaceAll("(?s)(dup key|language override|\\{).*", "...");
    }

    /** exception class, mongo code and the message without values; the class alone if there is no message */
    public static String describe(Throwable e) {
        MorphiumDriverException coded = coded(e);
        StringBuilder description = new StringBuilder(e.getClass().getSimpleName());

        if (coded != null) {
            description.append(" (code ").append(coded.getMongoCode()).append(')');
        }

        if (e.getMessage() != null) {
            description.append(": ").append(withoutValues(e.getMessage()));
        }

        return description.toString();
    }

    /**
     * What may go into a log call as the throwable: the failure itself, or, if the server engine raised it with a code, only its stack trace under a message without values.
     */
    public static Throwable forLog(Throwable e) {
        if (coded(e) == null) {
            return e;
        }

        Throwable stackOnly = new Throwable(describe(e));
        stackOnly.setStackTrace(e.getStackTrace());
        return stackOnly;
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
