package de.caluga.morphium.objectmapping;

import de.caluga.morphium.annotations.JavaSerialized;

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

    private JavaSerialization() {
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
        String[] refused = new String[1];

        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(Base64.getMimeDecoder().decode(b64)))) {
            ObjectInputFilter filter = info -> {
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
