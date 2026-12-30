package de.caluga.morphium.objectmapping;

import de.caluga.morphium.annotations.JavaSerialized;
import org.bson.types.ObjectId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.util.Base64;
import java.util.Collection;
import java.util.Set;

/**
 * Java serialization blobs of documents, limited to the classes that are marked with {@link JavaSerialized}. The check runs on the class descriptors of the stream,
 * before an object of the class is created, so a class that is not allowed never runs code.
 */
public final class JavaSerialization {

    /** Value and collection types of the JDK, with the internal classes their serialized form consists of. */
    private static final Set<String> JDK_TYPES = Set.of(
        "java.lang.Object", "java.lang.String", "java.lang.Number", "java.lang.Integer", "java.lang.Long", "java.lang.Short", "java.lang.Byte",
        "java.lang.Double", "java.lang.Float", "java.lang.Character", "java.lang.Boolean", "java.lang.Enum",
        "java.math.BigDecimal", "java.math.BigInteger",
        "java.util.concurrent.atomic.AtomicInteger", "java.util.concurrent.atomic.AtomicLong", "java.util.concurrent.atomic.AtomicBoolean",
        "java.util.Date", "java.sql.Timestamp", "java.util.UUID", "java.util.Locale", "java.util.Currency",
        "java.time.Ser", "java.time.Instant", "java.time.LocalDate", "java.time.LocalTime", "java.time.LocalDateTime", "java.time.ZonedDateTime",
        "java.time.OffsetDateTime", "java.time.OffsetTime", "java.time.Duration", "java.time.Period", "java.time.Year", "java.time.YearMonth",
        "java.time.MonthDay", "java.time.ZoneOffset", "java.time.ZoneRegion",
        "java.util.ArrayList", "java.util.LinkedList", "java.util.ArrayDeque", "java.util.Arrays$ArrayList",
        "java.util.CollSer", "java.util.ImmutableCollections$List12", "java.util.ImmutableCollections$ListN", "java.util.ImmutableCollections$Set12",
        "java.util.ImmutableCollections$SetN", "java.util.ImmutableCollections$Map1", "java.util.ImmutableCollections$MapN",
        "java.util.HashSet", "java.util.LinkedHashSet", "java.util.TreeSet", "java.util.EnumSet", "java.util.EnumSet$SerializationProxy",
        "java.util.RegularEnumSet", "java.util.JumboEnumSet",
        "java.util.HashMap", "java.util.LinkedHashMap", "java.util.TreeMap", "java.util.EnumMap", "java.util.Map$Entry",
        "java.util.Collections$EmptyList", "java.util.Collections$EmptySet", "java.util.Collections$EmptyMap");

    /** The class that the bson library serializes in place of an {@link ObjectId}. */
    private static final String OBJECT_ID_PROXY = "org.bson.types.ObjectId$SerializationProxy";

    /**
     * #581: lets the blob of an {@link ObjectId} through and nothing else: the proxy class of the bson library, its byte array of 12 bytes and the ObjectId it
     * resolves to. The limits come first, so that nothing that exceeds them is created; an array of another primitive type is refused too, a class pattern alone
     * would leave it undecided.
     */
    private static final ObjectInputFilter ONLY_OBJECT_ID = info -> {
        if (info.arrayLength() > 12 || info.depth() > 2 || info.references() > 8 || info.streamBytes() > 256) {
            return ObjectInputFilter.Status.REJECTED;
        }

        Class<?> cls = info.serialClass();

        if (cls == null) {
            return ObjectInputFilter.Status.UNDECIDED;
        }

        // the filter is asked about the ObjectId once more when the proxy has been resolved
        return cls == byte[].class || cls == ObjectId.class || cls.getName().equals(OBJECT_ID_PROXY) ? ObjectInputFilter.Status.ALLOWED : ObjectInputFilter.Status.REJECTED;
    };

    /** The longest array that a blob may declare, unless {@code objectMappingSettings().setJavaSerializationMaxArrayLength(...)} says otherwise (MOR-180). */
    public static final int DEFAULT_MAX_ARRAY_LENGTH = 10_000_000;

    /** The deepest nesting of objects that a blob may have (MOR-180). */
    public static final long MAX_DEPTH = 200;

    /** The most bytes that the stream of a blob may have (MOR-180). A document is 16 MiB at most, so a blob of a document is below this. */
    public static final long MAX_STREAM_BYTES = 16L * 1024 * 1024;

    private JavaSerialization() {
    }

    /** Whether the blob is the Java serialization of an {@link ObjectId}. Looks at the first class descriptor only: no class is loaded and no object is created. */
    public static boolean isObjectId(String b64) {
        try {
            return OBJECT_ID_PROXY.equals(classNameOf(b64));
        } catch (Exception e) {
            // not a serialization stream at all
            return false;
        }
    }

    /**
     * #581: reads the blob 6.x wrote for an {@link ObjectId}. The filter is as narrow as that blob: nothing else comes out of it.
     *
     * @throws IllegalArgumentException if the blob is not the one of an ObjectId
     */
    public static ObjectId readObjectId(String b64) {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(Base64.getMimeDecoder().decode(b64)))) {
            // a jdk.serialFilter of the JVM stays in force
            in.setObjectInputFilter(ObjectInputFilter.merge(ONLY_OBJECT_ID, in.getObjectInputFilter()));

            if (in.readObject() instanceof ObjectId id) {
                return id;
            }

            throw new IllegalArgumentException("The blob is no ObjectId");
        } catch (IOException | ClassNotFoundException e) {
            throw new IllegalArgumentException("An ObjectId cannot be read from the stored value: " + e.getMessage(), e);
        }
    }

    /**
     * @throws IllegalArgumentException if the object contains a class that is not allowed; what is written can be read again
     */
    public static String write(Object o) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        try (ObjectOutputStream out = new ObjectOutputStream(bytes) {
            @Override
            protected void annotateClass(Class<?> cls) {
                if (!isAllowed(cls, Set.of())) {
                    throw notAllowed(cls.getName());
                }
            }

            @Override
            protected void annotateProxyClass(Class<?> cls) {
                throw notAllowed(cls.getName());
            }
        }) {
            out.writeObject(o);
        }

        return Base64.getMimeEncoder().encodeToString(bytes.toByteArray());
    }

    /**
     * @param alsoAllowed classes that are allowed for this call without the annotation
     * @throws IllegalArgumentException if the blob contains a class that is not allowed
     */
    public static Object read(String b64, Collection<Class<?>> alsoAllowed) throws IOException, ClassNotFoundException {
        return read(b64, alsoAllowed, DEFAULT_MAX_ARRAY_LENGTH);
    }

    /**
     * Like {@link #read(String, Collection)}, with the longest array that the blob may declare. The limits (the array length, {@link #MAX_DEPTH}, {@link #MAX_STREAM_BYTES}) are
     * checked before the class and before an array is allocated: a blob of 60 bytes that declares an {@code int[Integer.MAX_VALUE - 8]} is refused, not read.
     *
     * @param maxArrayLength the longest array of any type that the stream may contain, 0 or more
     * @throws IllegalArgumentException if the blob contains a class that is not allowed, or exceeds a limit
     */
    public static Object read(String b64, Collection<Class<?>> alsoAllowed, int maxArrayLength) throws IOException, ClassNotFoundException {
        String[] refused = new String[1];
        String[] exceeded = new String[1];

        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(Base64.getMimeDecoder().decode(b64)))) {
            ObjectInputFilter filter = info -> {
                // the limits come first: nothing that exceeds them is created
                if (info.arrayLength() > maxArrayLength) {
                    exceeded[0] = "an array of " + info.arrayLength() + " elements (the limit is " + maxArrayLength + ")";
                    return ObjectInputFilter.Status.REJECTED;
                }

                if (info.depth() > MAX_DEPTH) {
                    exceeded[0] = "objects nested deeper than " + MAX_DEPTH;
                    return ObjectInputFilter.Status.REJECTED;
                }

                if (info.streamBytes() > MAX_STREAM_BYTES) {
                    exceeded[0] = "more than " + MAX_STREAM_BYTES + " bytes";
                    return ObjectInputFilter.Status.REJECTED;
                }

                Class<?> cls = info.serialClass();

                if (cls == null) {
                    return ObjectInputFilter.Status.UNDECIDED;
                }

                if (isAllowed(cls, alsoAllowed)) {
                    return ObjectInputFilter.Status.ALLOWED;
                }

                refused[0] = cls.getName();
                return ObjectInputFilter.Status.REJECTED;
            };
            // a jdk.serialFilter of the JVM stays in force
            in.setObjectInputFilter(ObjectInputFilter.merge(filter, in.getObjectInputFilter()));
            return in.readObject();
        } catch (InvalidClassException e) {
            if (exceeded[0] != null) {
                throw new IllegalArgumentException("The Java serialization blob contains " + exceeded[0] + ", which is more than Morphium reads. The limit of the array length is "
                    + "objectMappingSettings().setJavaSerializationMaxArrayLength(...).", e);
            }

            if (refused[0] != null) {
                throw notAllowed(refused[0]);
            }

            throw e;
        }
    }

    /** The name of the first class in the blob, without creating an object or loading a class. */
    public static String classNameOf(String b64) throws IOException, ClassNotFoundException {
        String[] name = {"java.lang.String"}; // a string is the only object without a class descriptor

        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(Base64.getMimeDecoder().decode(b64))) {
            @Override
            protected Class<?> resolveClass(ObjectStreamClass desc) throws IOException {
                name[0] = desc.getName();
                throw new NameFound();
            }

            @Override
            protected Class<?> resolveProxyClass(String[] interfaces) throws IOException {
                name[0] = "proxy of " + String.join(", ", interfaces);
                throw new NameFound();
            }
        }) {
            in.readObject();
        } catch (NameFound e) {
            // that is all we wanted
        }

        return name[0];
    }

    private static boolean isAllowed(Class<?> type, Collection<Class<?>> alsoAllowed) {
        Class<?> cls = type;

        while (cls.isArray()) {
            cls = cls.getComponentType();
        }

        return cls.isPrimitive() || cls.isEnum() || cls.getSuperclass() != null && cls.getSuperclass().isEnum()
            || JDK_TYPES.contains(cls.getName()) || cls.isAnnotationPresent(JavaSerialized.class) || alsoAllowed.contains(cls);
    }

    private static IllegalArgumentException notAllowed(String className) {
        return new IllegalArgumentException("The class " + className + " may not be stored or read as a Java serialization blob: annotate it with @Embedded, "
            + "register a MorphiumTypeMapper, or mark it with @JavaSerialized. SerializedBlobs migrates documents that contain such blobs.");
    }

    private static final class NameFound extends IOException {
    }
}
