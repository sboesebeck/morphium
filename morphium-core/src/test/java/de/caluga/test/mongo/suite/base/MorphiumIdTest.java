package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.driver.MorphiumId;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.io.ObjectStreamClass;
import java.lang.reflect.Field;
import java.net.URL;
import java.net.URLClassLoader;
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

    /** what a native image contains: the class as it is after its static initializer ran in the build */
    @Test
    public void theStaticInitializerFixesNothingThatIdsAreMadeOf() throws Exception {
        try (FreshLoader loader = new FreshLoader()) {
            Class<?> fresh = Class.forName(MorphiumId.class.getName(), true, loader);
            assertNotSame(MorphiumId.class, fresh);
            assertNull(origin(fresh), "determined before the first id");

            fresh.getConstructor().newInstance();
            Object first = origin(fresh);
            assertNotNull(first);
            fresh.getConstructor().newInstance();
            assertSame(first, origin(fresh), "one origin for all ids of a process");
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void anIdCreatedWhileANativeImageIsBuiltLeavesNoOrigin() throws Exception {
        String key = "org.graalvm.nativeimage.imagecode";
        String before = System.getProperty(key);

        try (FreshLoader loader = new FreshLoader()) {
            Class<?> fresh = Class.forName(MorphiumId.class.getName(), true, loader);
            System.setProperty(key, "buildtime");
            Object a = fresh.getConstructor().newInstance();
            Object b = fresh.getConstructor().newInstance();
            assertNull(origin(fresh));
            assertNotEquals(a.toString(), b.toString());
        } finally {
            if (before == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, before);
            }
        }
    }

    @Test
    public void theSerialVersionIsTheOneOf6x() {
        assertEquals(1236104675733337006L, ObjectStreamClass.lookup(MorphiumId.class).getSerialVersionUID());
    }

    private static Object origin(Class<?> morphiumId) throws Exception {
        Field f = morphiumId.getDeclaredField("origin");
        f.setAccessible(true);
        return f.get(null);
    }

    /** loads MorphiumId again, so that its static state is the one before the first id */
    private static class FreshLoader extends URLClassLoader {
        FreshLoader() {
            super(new URL[] {MorphiumId.class.getProtectionDomain().getCodeSource().getLocation()}, MorphiumId.class.getClassLoader());
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith(MorphiumId.class.getName())) {
                synchronized (getClassLoadingLock(name)) {
                    Class<?> known = findLoadedClass(name);
                    return known != null ? known : findClass(name);
                }
            }

            return super.loadClass(name, resolve);
        }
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
