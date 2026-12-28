package de.caluga.test.mongo.suite.inmem;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("inmemory")
public class InMemTransactionCommitTest extends MorphiumInMemTestBase {

    @Test
    public void dropIsRefusedInATransactionWhichStaysUsable() throws Exception {
        morphium.dropCollection(UncachedObject.class);
        createUncachedObjects(3);
        assertEquals(3, morphium.createQueryFor(UncachedObject.class).countAll());

        morphium.startTransaction();
        // as mongod: a drop cannot be part of a transaction
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> morphium.dropCollection(UncachedObject.class));
        assertEquals(263, e.getMongoCode());
        morphium.store(new UncachedObject("kept", 4));
        morphium.commitTransaction();

        assertEquals(4, morphium.createQueryFor(UncachedObject.class).countAll());
    }
}
