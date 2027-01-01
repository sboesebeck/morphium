package de.caluga.morphium.annotations;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import static java.lang.annotation.ElementType.TYPE;

/**
 * User: Stephan Bösebeck
 * Date: 26.05.12
 * Time: 16:31
 * <p>
 * See WriteConcern in MongoDB Java-Driver... for additional information<br>
 * <p>
 * WaitForSync: wait for the write to be synced to disk
 * timeout: the write concern's {@code wtimeout} in ms. With a value above 0 the client waits
 * {@code maxWaitTime + timeout} for the reply of a write that waits for other members. With 0 (default) a MongoDB
 * waits without a limit and PoppyDB at most 10 s, while the client gives up after {@code maxWaitTime} with
 * {@code MorphiumWriteStateUnknownException} (a retryable write is sent once more first, with the same timeout, see {@code DriverSettings#setRetryWrites})
 * <p>
 * An aggregation that ends in {@code $out} or {@code $merge} is sent with the write concern of the class it writes into:
 * the one given to {@code out(Class)} or {@code merge(Class)}, else the entity of the target collection. A concern the
 * server cannot satisfy raises {@code WriteConcernNotSatisfiedException}, the result is written then.
 * <p>
 * level: set the safety level:
 * <ul>
 * <li>{@code IGNORE_ERRORS} None, no checking is done</li>
 * <li>{@code NORMAL} None, network socket errors raised</li>
 * <li>{@code BASIC} Checks server for errors as well as network socket errors raised</li>
 * <li>{@code WAIT_FOR_SLAVE} Checks servers (at lease 2) for errors as well as network socket errors raised</li>
 * <li>{@code MAJORITY} MongoDB {@code w: "majority"} - the recommended durable setting, evaluated server-side</li>
 * <li>{@code WAIT_FOR_ALL_SLAVES} Morphium-specific: {@code w} is set on every write to the number of
 * replica-set members the driver currently considers reachable ({@code MorphiumDriver#getNumReachableHosts()}),
 * so the concern follows the live cluster after a member loss. Caveat: until the driver's heartbeat has
 * noticed the loss (about one heartbeat frequency), writes still carry the old {@code w} and block for
 * {@code timeout}; with {@code timeout = 0} the server keeps them waiting and the client gives up after
 * {@code maxWaitTime}. Prefer {@code MAJORITY} unless you
 * explicitly want "every available copy".<br>
 * On a replica set whose backend has a journal (not PoppyDB, not the InMemoryDriver, not CosmosDB) the write is
 * sent with {@code j: true}, whatever {@code waitForJournalCommit} says: {@code @Entity} reads with read concern
 * majority by default, and the majority commit point follows the journaled optime, so without {@code j} a read
 * directly after the acknowledged write could miss it. With {@code j: true} a majority read from the primary sees
 * the acknowledged write, as long as the reachable data-bearing members are at least a majority of the
 * data-bearing voting members of the set; a set reduced below that does not move its majority commit point, and a
 * read from a secondary is not covered. This applies to writes outside a transaction. The price is the wait for
 * the journal flush: about as slow as {@code MAJORITY}. A mongod on the in-memory storage engine is not detected
 * and answers {@code j: true} with a {@code writeConcernError} (code 2).</li>
 * </ul>
 */
@Target({TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface WriteSafety {
    int timeout() default 0;

    SafetyLevel level() default SafetyLevel.NORMAL;

    boolean waitForJournalCommit() default false;
}
