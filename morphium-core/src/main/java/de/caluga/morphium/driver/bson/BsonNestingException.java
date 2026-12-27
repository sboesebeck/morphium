package de.caluga.morphium.driver.bson;

import de.caluga.morphium.MorphiumException;

/** A BSON document has more nested documents or arrays than the decoder accepts. */
public class BsonNestingException extends MorphiumException {

    public BsonNestingException(int maxDepth) {
        super("BSONObj exceeds maximum nested object depth: " + maxDepth);
    }
}
