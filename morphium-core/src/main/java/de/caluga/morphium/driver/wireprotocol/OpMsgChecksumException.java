package de.caluga.morphium.driver.wireprotocol;

import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * An OP_MSG arrived whose CRC-32C checksum does not match its contents (MOR-#504).
 *
 * <p>The message is untrustworthy and so is the rest of the stream it arrived on: the sender
 * and the receiver disagree about bytes that were already transmitted. Callers must close the
 * connection instead of answering or retrying the parse - the OP_MSG specification requires
 * abandoning the connection when crc validation fails, and MongoDB's own implementation does
 * exactly that (SERVER-28964). It is a {@link MorphiumDriverException} so the driver's read
 * paths surface it like any other driver failure; the cause chain keeps the mismatch details
 * (expected vs. computed, byte position) for the log.
 */
public class OpMsgChecksumException extends MorphiumDriverException {

    public OpMsgChecksumException(String message) {
        super(message);
    }

    public OpMsgChecksumException(String message, Throwable cause) {
        super(message, cause);
    }
}
