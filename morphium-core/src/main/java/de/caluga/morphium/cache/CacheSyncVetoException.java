package de.caluga.morphium.cache;

/**
 * User: Stephan Bösebeck
 * Date: 14.07.12
 * Time: 17:27
 */

/**
 * Raised by a {@link CacheSyncListener} or a {@link MessagingCacheSyncListener} to veto the clearing of a cache or the sending of a clear message.
 *
 * <p>Unchecked since 7.0 (#210), like {@link de.caluga.morphium.MorphiumAccessVetoException}: a listener may still declare it in a {@code throws} clause, but nobody has to catch it.
 */
@SuppressWarnings("UnusedDeclaration")
public class CacheSyncVetoException extends de.caluga.morphium.MorphiumException {
    public CacheSyncVetoException() {
        super();
    }

    public CacheSyncVetoException(String message) {
        super(message);
    }

    public CacheSyncVetoException(String message, Throwable cause) {
        super(message, cause);
    }

    public CacheSyncVetoException(Throwable cause) {
        super(cause);
    }
}
