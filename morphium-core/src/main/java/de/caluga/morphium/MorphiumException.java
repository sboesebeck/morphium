package de.caluga.morphium;

/**
 * The common root of the errors Morphium raises (#210). It is unchecked.
 *
 * <p>{@code catch (MorphiumException e)} catches every error that comes from Morphium itself: the driver errors ({@link de.caluga.morphium.driver.MorphiumDriverException} and its
 * subclasses), the optimistic locking conflict ({@link VersionMismatchException}), the vetoes ({@link MorphiumAccessVetoException},
 * {@link de.caluga.morphium.cache.CacheSyncVetoException}) and the messaging errors ({@link de.caluga.morphium.messaging.MessageRejectedException}). Errors in the arguments of a call
 * stay what they are in Java: {@code IllegalArgumentException}, {@code NullPointerException}, {@code UnsupportedOperationException}.
 *
 * <p>Morphium does not wrap one of its own exceptions into another one: a {@code MorphiumDriverException} reaches the caller as a {@code MorphiumDriverException}, for every read and
 * every write method. A checked exception that Morphium cannot pass on (reflection, I/O) is wrapped into a {@code MorphiumException} with the checked exception as its cause.
 */
public class MorphiumException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public MorphiumException() {
        super();
    }

    public MorphiumException(String message) {
        super(message);
    }

    public MorphiumException(String message, Throwable cause) {
        super(message, cause);
    }

    public MorphiumException(Throwable cause) {
        super(cause);
    }

    /**
     * For a {@code catch (Exception e)} block that has to raise something unchecked: a {@code RuntimeException} is returned as it is, so that its type survives (a
     * {@code MorphiumDriverException} stays a {@code MorphiumDriverException}); everything else is wrapped into a {@code MorphiumException} with {@code t} as its cause.
     * An {@code InterruptedException} restores the interrupt flag of the current thread before it is wrapped.
     *
     * <p>Usage: {@code throw MorphiumException.unchecked(e);}
     *
     * @param t what was caught
     * @return {@code t} itself or a {@code MorphiumException} around it, never {@code null}
     */
    public static RuntimeException unchecked(Throwable t) {
        if (t instanceof RuntimeException re) {
            return re;
        }

        if (t instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }

        return new MorphiumException(t);
    }
}
