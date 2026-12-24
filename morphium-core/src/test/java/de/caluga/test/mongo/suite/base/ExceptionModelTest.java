package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumAccessVetoException;
import de.caluga.morphium.MorphiumException;
import de.caluga.morphium.VersionMismatchException;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.cache.CacheSyncVetoException;
import de.caluga.morphium.driver.BulkWriteException;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.FunctionNotSupportedException;
import de.caluga.morphium.driver.MorphiumDocumentTooLargeException;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsgChecksumException;
import de.caluga.morphium.messaging.MessageRejectedException;
import de.caluga.morphium.messaging.SingleCollectionMessaging;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.lang.reflect.Modifier;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #210: one exception model. Every error Morphium raises is a {@link MorphiumException} (unchecked), a driver error reaches the caller as the {@link MorphiumDriverException} it is and
 * not inside a {@code RuntimeException}, and the two veto exceptions have the same checkedness.
 */
@Tag("core")
public class ExceptionModelTest extends MultiDriverTestBase {

    /**
     * Throwable types of morphium-core that are deliberately not a MorphiumException. Everything else that is found in the compiled classes has to be one, so a new exception type
     * cannot be added beside the model without a decision.
     */
    private static final Map<String, String> NOT_A_MORPHIUM_EXCEPTION = Map.of(
            "de.caluga.morphium.cache.jcache.CacheEventVetoException", "extends javax.cache.event.CacheEntryListenerException: the JCache API defines what a listener may throw",
            "de.caluga.morphium.driver.inmem.auth.ScramServerConversation$AuthenticationFailedException",
            "checked on purpose: the result of a server side SCRAM step that the caller (PoppyDB) has to turn into a wire error, never raised through the Morphium API",
            "de.caluga.morphium.objectmapping.JavaSerialization$NameFound", "private control flow signal inside an ObjectInputStream, has to be an IOException");

    @Entity
    public static class ObjectIdEntity {
        @Id
        public Object id;
        public String value;
    }

    private static Map<String, Function<Morphium, Query<UncachedObject>>> unencodableQueries() {
        Map<String, Function<Morphium, Query<UncachedObject>>> queries = new LinkedHashMap<>();
        queries.put("eq(Optional)", m -> m.createQueryFor(UncachedObject.class).f("str_value").eq(Optional.of("x")));
        queries.put("rawQuery(BigInteger)", m -> m.createQueryFor(UncachedObject.class).rawQuery(Doc.of("counter", new BigInteger("5"))));
        return queries;
    }

    /** the driver error itself and not a RuntimeException that carries it as its cause */
    private static void assertRaisesDriverException(String what, Executable call) {
        Throwable t = assertThrows(Throwable.class, call, what + " answered instead of raising");
        assertTrue(t instanceof MorphiumDriverException, what + " raised " + t.getClass().getName() + " (cause: " + t.getCause() + ") and not a MorphiumDriverException");
        assertTrue(t instanceof MorphiumException, what + ": a MorphiumDriverException is a MorphiumException");
    }

    // ---- the hierarchy ----------------------------------------------------------------------------------------------------------------------------------------

    @Test
    public void thePublicExceptionsOfTheApiAreMorphiumExceptions() {
        List<Class<? extends Throwable>> types = List.of(MorphiumDriverException.class, MorphiumDriverNetworkException.class, MorphiumDriverNoReplyException.class,
                MorphiumWriteStateUnknownException.class, MorphiumDocumentTooLargeException.class, WriteConcernNotSatisfiedException.class, BulkWriteException.class,
                FunctionNotSupportedException.class, OpMsgChecksumException.class, MessageRejectedException.class, VersionMismatchException.class,
                MorphiumAccessVetoException.class, CacheSyncVetoException.class, SingleCollectionMessaging.MessageTimeoutException.class,
                SingleCollectionMessaging.SystemShutdownException.class);

        for (Class<? extends Throwable> type : types) {
            assertTrue(MorphiumException.class.isAssignableFrom(type), type.getName() + " is not a MorphiumException");
        }

        assertSame(RuntimeException.class, MorphiumException.class.getSuperclass(), "the root is unchecked");
    }

    @Test
    public void everyThrowableOfMorphiumCoreIsAMorphiumExceptionOrAListedException() throws Exception {
        // the real path: a test runner may give the class directory as a symbolic link, and Files.walk does not follow one
        Path classes = new File(MorphiumException.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toPath().toRealPath();
        assertTrue(Files.isDirectory(classes), "morphium-core is expected as a class directory in this test: " + classes);
        Set<String> outside = new TreeSet<>();
        Set<String> listedAndSeen = new TreeSet<>();
        int throwables = 0;

        List<Path> files;

        try (Stream<Path> walk = Files.walk(classes)) {
            files = walk.filter(p -> p.toString().endsWith(".class")).toList();
        }

        for (Path p : files) {
            String name = classes.relativize(p).toString().replace(File.separatorChar, '.');
            name = name.substring(0, name.length() - ".class".length());

            // only the types that are named like one are loaded: loading every class of the module would run static initializers that need optional dependencies
            if (!name.endsWith("Exception") && !name.endsWith("Error") && !name.endsWith("NameFound")) {
                continue;
            }

            Class<?> cls = Class.forName(name, false, MorphiumException.class.getClassLoader());

            if (!Throwable.class.isAssignableFrom(cls)) {
                continue;
            }

            throwables++;

            if (NOT_A_MORPHIUM_EXCEPTION.containsKey(name)) {
                listedAndSeen.add(name);
                assertFalse(MorphiumException.class.isAssignableFrom(cls), name + " is a MorphiumException now: remove it from the list");
            } else if (!MorphiumException.class.isAssignableFrom(cls)) {
                outside.add(name + " extends " + cls.getSuperclass().getName() + (Modifier.isPublic(cls.getModifiers()) ? " (public)" : ""));
            }
        }

        assertTrue(throwables >= 15, "the scan found only " + throwables + " exception types in " + classes);
        assertEquals(new TreeSet<>(NOT_A_MORPHIUM_EXCEPTION.keySet()), listedAndSeen, "a listed exception type does not exist any more");
        assertEquals(Set.of(), outside, "exception types outside of the MorphiumException hierarchy");
    }

    @Test
    public void theVetoExceptionsAreBothUnchecked() {
        assertTrue(RuntimeException.class.isAssignableFrom(MorphiumAccessVetoException.class), "MorphiumAccessVetoException is unchecked");
        assertTrue(RuntimeException.class.isAssignableFrom(CacheSyncVetoException.class), "CacheSyncVetoException is unchecked");
        // the constructors that existed while it was checked are still there
        Exception cause = new IllegalStateException("because");
        assertEquals("no", new CacheSyncVetoException("no").getMessage());
        assertSame(cause, new CacheSyncVetoException("no", cause).getCause());
        assertSame(cause, new CacheSyncVetoException(cause).getCause());
        assertNotNull(new CacheSyncVetoException());
    }

    @Test
    public void uncheckedKeepsTheTypeOfARuntimeExceptionAndWrapsACheckedOne() {
        MorphiumDriverException mde = new MorphiumDriverException("driver");
        assertSame(mde, MorphiumException.unchecked(mde));
        IllegalArgumentException iae = new IllegalArgumentException("argument");
        assertSame(iae, MorphiumException.unchecked(iae));
        Exception checked = new java.io.IOException("io");
        RuntimeException wrapped = MorphiumException.unchecked(checked);
        assertSame(MorphiumException.class, wrapped.getClass());
        assertSame(checked, wrapped.getCause());

        try {
            RuntimeException interrupted = MorphiumException.unchecked(new InterruptedException("stop"));
            assertSame(MorphiumException.class, interrupted.getClass());
            assertTrue(Thread.currentThread().isInterrupted(), "the interrupt flag is restored");
        } finally {
            Thread.interrupted();
        }
    }

    // ---- no re-wrapping: a failed read raises the MorphiumDriverException itself -----------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aFailedReadRaisesTheDriverExceptionItself(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(UncachedObject.class);
            List<UncachedObject> objects = new ArrayList<>();

            for (int i = 1; i <= 5; i++) {
                objects.add(new UncachedObject("x", i));
            }

            m.storeList(objects);
            TestUtils.waitForConditionToBecomeTrue(10000, "the documents did not arrive", () -> m.createQueryFor(UncachedObject.class).countAll() == 5);

            for (var entry : unencodableQueries().entrySet()) {
                String name = entry.getKey();
                Function<Morphium, Query<UncachedObject>> q = entry.getValue();
                assertRaisesDriverException(name + " get()", () -> q.apply(m).get());
                assertRaisesDriverException(name + " asList()", () -> q.apply(m).asList());
                assertRaisesDriverException(name + " asMapList()", () -> q.apply(m).asMapList());
                assertRaisesDriverException(name + " idList()", () -> q.apply(m).idList());
                assertRaisesDriverException(name + " countAll()", () -> q.apply(m).countAll());
                assertRaisesDriverException(name + " distinct()", () -> q.apply(m).distinct("counter"));
                assertRaisesDriverException(name + " Morphium.distinct(query)", () -> m.distinct("counter", q.apply(m)));
                assertRaisesDriverException(name + " Morphium.find()", () -> m.find(q.apply(m)));
                assertRaisesDriverException(name + " asIterable().hasNext()", () -> q.apply(m).asIterable().hasNext());
                assertRaisesDriverException(name + " asIterable(2).next()", () -> q.apply(m).asIterable(2).next());
                assertRaisesDriverException(name + " asIterable().available()", () -> q.apply(m).asIterable().available());
                assertRaisesDriverException(name + " asMapIterable().hasNext()", () -> q.apply(m).asMapIterable().hasNext());
                assertRaisesDriverException(name + " asMapIterable().nextMap()", () -> q.apply(m).asMapIterable().nextMap());
                assertRaisesDriverException(name + " for-each over asIterable()", () -> {
                    for (UncachedObject o : q.apply(m).asIterable()) {
                        assertNotNull(o);
                    }
                });
                assertRaisesDriverException(name + " stream()", () -> {
                    try (var stream = q.apply(m).stream()) {
                        stream.count();
                    }
                });
                assertRaisesDriverException(name + " tail()", () -> q.apply(m).tail(10, 0, null));
                assertRaisesDriverException(name + " findOneAndDelete()", () -> q.apply(m).findOneAndDelete());
                assertRaisesDriverException(name + " delete()", () -> q.apply(m).delete());
                assertRaisesDriverException(name + " set()", () -> q.apply(m).set("str_value", "changed", false, true));
                assertRaisesDriverException(name + " Morphium.delete(query)", () -> m.delete(q.apply(m)));
            }

            // reread() with an _id the wire encoder refuses
            ObjectIdEntity entity = new ObjectIdEntity();
            entity.id = new BigInteger("42");
            entity.value = "v";
            assertRaisesDriverException("reread()", () -> m.reread(entity));

            // nothing was deleted or changed
            assertEquals(5, m.createQueryFor(UncachedObject.class).f("str_value").eq("x").countAll());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aFailedDistinctWithACollationRaisesTheDriverExceptionItself(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(UncachedObject.class);
            m.store(new UncachedObject("x", 1));
            TestUtils.waitForConditionToBecomeTrue(10000, "the document did not arrive", () -> m.createQueryFor(UncachedObject.class).countAll() == 1);
            String coll = m.getMapper().getCollectionName(UncachedObject.class);
            // a driver error from inside the two methods, the same on every driver: the collation cannot be turned into a document
            MorphiumDriverException refused = new MorphiumDriverException("collation refused");
            Collation broken = new Collation() {
                @Override
                public Map<String, Object> toQueryObject() {
                    throw refused;
                }
            };
            assertSame(refused, assertThrows(Throwable.class, () -> m.distinct("counter", UncachedObject.class, broken)), "Morphium.distinct(key, class, collation)");
            assertSame(refused, assertThrows(Throwable.class, () -> m.distinct("counter", coll, broken)), "Morphium.distinct(key, collection, collation)");

            if (!m.getDriver().isPoppyDB()) {
                // a locale MongoDB does not know: the distinct command itself is rejected. The InMemoryDriver accepts every locale, and so does PoppyDB,
                // which is built on it (isPoppyDB() is true for both)
                Collation unknown = new Collation().locale("no_such_locale_xx");
                assertRaisesDriverException("Morphium.distinct(key, class, collation)", () -> m.distinct("counter", UncachedObject.class, unknown));
                assertRaisesDriverException("Morphium.distinct(key, collection, collation)", () -> m.distinct("counter", coll, unknown));
            }
        }
    }
}
