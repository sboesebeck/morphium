package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.driver.MorphiumId;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.List;
import java.util.Vector;

/**
 * User: Stephan Bösebeck
 * Date: 02.12.15
 * Time: 23:29
 * <p>
 * TODO: Add documentation here
 */
@Tag("core")
public class MorphiumIdTest {

    @Test
    public void theTextIsTheLowerCaseHexOfTheTwelveBytes() {
        byte[] bytes = {0x00, 0x0f, (byte) 0xf0, (byte) 0xff, 0x12, (byte) 0xab, (byte) 0xcd, (byte) 0xef, 0x7f, (byte) 0x80, 0x09, (byte) 0xa0};
        MorphiumId id = new MorphiumId(bytes);
        assertEquals("000ff0ff12abcdef7f8009a0", id.toString());
        assertEquals(id, new MorphiumId(id.toString()));
        assertEquals(new org.bson.types.ObjectId(bytes).toHexString(), id.toString());
    }

    @Test
    public void threaddedCreationTest() {
        for (int i = 0; i < 1000; i++) {
            new Thread(MorphiumId::new).start();
        }
    }

    @Test
    public void testCollision() throws Exception {
        final List<MorphiumId> ids = new Vector<>();
        for (int i = 0; i < 3000; i++) {
            MorphiumId id = new MorphiumId();
            assertFalse(ids.contains(id));
            ids.add(id);
        }

        List<Thread> thr = new Vector<>();
        for (int i = 0; i < 100; i++) {
            Thread t = new Thread() {
                @Override
                public void run() {
                    for (int j = 0; j < 200; j++) {
                        MorphiumId id = new MorphiumId();
                        MorphiumId id2 = new MorphiumId();
                        MorphiumId id3 = new MorphiumId();
                        assertFalse(ids.contains(id));
                        assertFalse(ids.contains(id2));
                        assertFalse(ids.contains(id3));
                        ids.add(id);
                        ids.add(id2);
                        ids.add(id3);
                    }
                    thr.remove(this);
                }
            };
            thr.add(t);
            t.start();
        }
        while (thr.size() > 0) {
            LoggerFactory.getLogger(MorphiumIdTest.class).info("Waiting for threads..." + thr.size());
            Thread.sleep(1000);
        }
        assertEquals(100 * 200 * 3 + 3000, ids.size(), "Amount ids created");
    }
}
