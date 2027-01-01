package de.caluga.morphium;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.BinaryData;
import de.caluga.morphium.json.JsonParser;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.annotations.*;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.encryption.ValueEncryptionProvider;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.objectmapping.*;
import de.caluga.morphium.query.geospatial.*;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassGraphException;
import io.github.classgraph.ClassInfoList;
import io.github.classgraph.ScanResult;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.ClassUtils;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.lang.reflect.*;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.*;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import sun.misc.Unsafe;

/**
 * User: Stpehan Bösebeck
 * Date: 26.03.12
 * Time: 19:36
 * <p>
 * default implementation of the MorphiumObjectMapper
 * </p>
 */
@SuppressWarnings({"ConstantConditions", "MismatchedQueryAndUpdateOfCollection", "unchecked", "RedundantCast"})
public class ObjectMapperImpl implements MorphiumObjectMapper {
    private final Logger log = LoggerFactory.getLogger(ObjectMapperImpl.class);
    /** the entity classes whose embedded classes were checked for a naming mismatch (MOR-014), once per class */
    private final java.util.Set<Class<?>> embeddedNamingChecked = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * {@code Unsafe} is used solely for {@link Unsafe#allocateInstance(Class)} — creating entity
     * instances without calling a constructor. This is the fallback when an entity class has no
     * accessible no-arg constructor (e.g. only {@code @AllArgsConstructor} from Lombok).
     *
     * <p><b>Why not a public API?</b> Java does not provide a public API for constructor-free
     * instantiation. The previously used {@code sun.reflect.ReflectionFactory} was removed from
     * the internal API surface. {@code Unsafe.allocateInstance()} is the de facto standard,
     * used by Spring, Jackson, Gson, Kryo, Hibernate/Objenesis, and Netty.</p>
     *
     * <p><b>JEP 471</b> (JDK 23) deprecates Unsafe's memory-access methods but does
     * <b>not</b> cover {@code allocateInstance()} — no replacement exists yet.</p>
     *
     * <p>To avoid this code path entirely, add a no-arg constructor (can be {@code private})
     * to all {@code @Entity} and {@code @Embedded} classes.</p>
     *
     * @see <a href="https://openjdk.org/jeps/471">JEP 471: Deprecate the Memory-Access Methods in sun.misc.Unsafe for Removal</a>
     */
    private static final Unsafe UNSAFE;
    static {
        try {
            Field f = Unsafe.class.getDeclaredField("theUnsafe");
            f.setAccessible(true);
            UNSAFE = (Unsafe) f.get(null);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(
                "Failed to obtain sun.misc.Unsafe instance. Morphium requires "
                + "Unsafe.allocateInstance() to deserialize entity classes without a no-arg "
                + "constructor. If running on a modular JDK, ensure "
                + "--add-opens java.base/sun.misc=ALL-UNNAMED is set.");
        }
    }

    /**
     * Per-class cache for the no-arg constructor used in {@link #deserialize(Class, Map)}.
     * Values are either the resolved {@link Constructor} (with {@code setAccessible(true)}
     * already applied) or the {@link #NO_NOARG_CONSTRUCTOR} sentinel for classes without an
     * accessible no-arg constructor — so the exception-based probe runs only once per class
     * instead of on every deserialization (throw/catch in a hot path is expensive).
     * {@code null} values cannot be used as the marker: {@code ConcurrentHashMap} treats a
     * null mapping as absent and would re-run the probe every call.
     * Deliberately an instance (not static) cache — a static {@code Map<Class, ...>} would
     * hold strong references to entity classes and pin their classloader across redeploys.
     */
    private final ConcurrentHashMap < Class<?>, Object > noArgConstructorCache = new ConcurrentHashMap<>();
    private static final Object NO_NOARG_CONSTRUCTOR = new Object();

    private final Map < Class<?>, NameProvider > nameProviders;

    private final ArrayList < Class<?>> mongoTypes;
    private volatile AnnotationAndReflectionHelper annotationHelper = new AnnotationAndReflectionHelper(true);
    private final Map < Class<?>, MorphiumTypeMapper> customMappers = new ConcurrentHashMap<>();
    private final Map < String, Class<?>> classByCollectionName = new ConcurrentHashMap<>();
    private static volatile Map<String, Class<?>> cachedClassByCollectionName = null;
    private volatile Morphium morphium;

    // Tracks objects currently being serialized to detect circular @Reference chains
    private static final ThreadLocal<Set<Object>> serializingObjects =
        ThreadLocal.withInitial(() -> Collections.newSetFromMap(new IdentityHashMap<>()));

    // Tracks (type#id) pairs currently being deserialized to detect circular @Reference chains
    private static final ThreadLocal<Set<String>> deserializingRefs =
        ThreadLocal.withInitial(HashSet::new);

    public ObjectMapperImpl() {
        nameProviders = new ConcurrentHashMap<>();
        mongoTypes = new ArrayList<>();
        mongoTypes.add(String.class);
        mongoTypes.add(Integer.class);
        mongoTypes.add(Long.class);
        mongoTypes.add(Float.class);
        mongoTypes.add(Double.class);
        mongoTypes.add(Date.class);
        mongoTypes.add(Boolean.class);
        mongoTypes.add(Byte.class);
        mongoTypes.add(Pattern.class);
        mongoTypes.add(UUID.class);
        mongoTypes.add(MongoTimestamp.class);
        // #581: BSON has a type of its own for it; a mapper of the application still wins, see isWireType()
        mongoTypes.add(ObjectId.class);
        // GH-626: a binary with its subtype; a mapper of the application wins as for ObjectId
        mongoTypes.add(Binary.class);
        customMappers.put(Character.class, new CharacterMapper());
        customMappers.put(Short.class, new ShortMapper());
        customMappers.put(AtomicBoolean.class, new AtomicBooleanMapper());
        customMappers.put(AtomicInteger.class, new AtomicIntegerMapper());
        customMappers.put(AtomicLong.class, new AtomicLongMapper());
        customMappers.put(LocalDate.class, new LocalDateMapper(this::useBsonDateForJavaTime));
        customMappers.put(LocalTime.class, new LocalTimeMapper(this::useBsonDateForJavaTime));
        customMappers.put(LocalDateTime.class, new LocalDateTimeMapper(this::useBsonDateForJavaTime));
        customMappers.put(Timestamp.class, new TimestampMapper());
        customMappers.put(Instant.class, new InstantMapper(this::useBsonDateForJavaTime));
        customMappers.put(BigDecimal.class, new BigDecimalMapper(this::useBsonDecimal128));
        customMappers.put(BigInteger.class, new BigIntegerTypeMapper());
        customMappers.put(Geo.class, new BsonGeoMapper());
        customMappers.put(Point.class, new BsonGeoMapper());
        customMappers.put(MultiPoint.class, new BsonGeoMapper());
        customMappers.put(MultiLineString.class, new BsonGeoMapper());
        customMappers.put(MultiPolygon.class, new BsonGeoMapper());
        customMappers.put(Polygon.class, new BsonGeoMapper());
        customMappers.put(LineString.class, new BsonGeoMapper());

        //initializing type IDs - use cached scan result if available
        if (cachedClassByCollectionName != null) {
            classByCollectionName.putAll(cachedClassByCollectionName);
            log.debug("Using cached classpath scan result with {} entities", classByCollectionName.size());
        } else {
            ClassLoader cl = Thread.currentThread().getContextClassLoader();
            if (cl == null) {
                cl = ObjectMapperImpl.class.getClassLoader();
            }
            List<String> entityNames = ClassGraphCache.getClassesWithAnnotation(Entity.class.getName());
            log.debug("Found " + entityNames.size() + " entities in classpath");

            for (String cn : entityNames) {
                try {
                    Class c = AnnotationAndReflectionHelper.classForName(cn);
                    classByCollectionName.put(getCollectionName(c), c);
                } catch (ClassNotFoundException e) {
                    log.error("Could not get class / collection " + cn);
                }
            }
            cachedClassByCollectionName = new ConcurrentHashMap<>(classByCollectionName);
        }
    }

    /**
     * Clears the static entity-class cache so that the next {@link ObjectMapperImpl}
     * instantiation performs a fresh classpath scan with the current ClassLoader.
     * Call this before creating a new Morphium instance (e.g. after a hot-reload in
     * Quarkus dev mode) to avoid stale references from a previous ClassLoader.
     */
    public static void clearEntityCache() {
        cachedClassByCollectionName = null;
    }

    @Override
    public void setAnnotationHelper(AnnotationAndReflectionHelper an) {
        annotationHelper = an;
    }

    @Override
    public Morphium getMorphium() {
        return morphium;
    }

    /**
     * Queried fresh on every {@code marshall()} call by the four java.time mappers (they hold a
     * {@link java.util.function.BooleanSupplier}, not a copied boolean), so toggling
     * {@code ObjectMappingSettings#setUseBsonDateForJavaTime(boolean)} takes effect on this
     * already-constructed mapper. A value copied at construction time could never work: the
     * mappers are registered in this class's constructor, before {@link #setMorphium(Morphium)}
     * has supplied the config they would read it from.
     */
    private boolean useBsonDateForJavaTime() {
        return morphium != null && morphium.getConfig() != null
            && morphium.getConfig().objectMappingSettings().isUseBsonDateForJavaTime();
    }

    /**
     * Same {@link BooleanSupplier} pattern as {@link #useBsonDateForJavaTime}: read fresh on every
     * marshall() call from the {@code BigDecimal} mapper, which is registered in the constructor
     * above, before {@link #setMorphium(Morphium)} has supplied the config. A value copied at
     * construction time could never work (MOR-122).
     */
    private boolean useBsonDecimal128() {
        return morphium != null && morphium.getConfig() != null
            && morphium.getConfig().objectMappingSettings().isUseBsonDecimal128();
    }

    /** MOR-126: a calendar in a list or map is the date, as in a field. Before, store() raised for it, with Java serialization and without. */
    private boolean isStoredAsDate(Object value) {
        return value.getClass() == GregorianCalendar.class && !customMappers.containsKey(GregorianCalendar.class);
    }

    private boolean objectSerializationEnabled() {
        return morphium != null && morphium.getConfig() != null
            && morphium.getConfig().objectMappingSettings().isObjectSerializationEnabled();
    }

    /** The answer of {@link #bareInContainer(Object)} for a value that keeps the form {@link #serialize(Object)} gives it. */
    private static final Object NOT_BARE = new Object();

    /** Reads the blob 6.x wrote for a {@code Short} in a container, whatever mapper is registered for {@code Short} today (MOR-173). */
    private static final ShortMapper SHORT_BLOB_READER = new ShortMapper();

    /**
     * MOR-173: what a member of a container (the element of a list, a set or an array, the value of a map) is stored as when it is not wrapped. Only a {@code Short} is: its
     * mapper came with 7.0, so the wrapper {@code {value: n}} that {@link #serialize(Object)} gives every other scalar-mapped type was never written by a release, and the
     * number is what a filter on the element asks with. Every other custom-mapped type keeps its released form (MOR-125).
     * <p>
     * The bare form belongs to the built-in {@link ShortMapper} only, as the read of it does ({@link #readByShortMapper(Class, Object)}): a mapper that was registered for
     * {@code Short} instead writes something only it can read (a document, or a number of its own), so its members keep the wrapper or the form with {@code class_name} and
     * the read path through that mapper.
     *
     * @return the value to store, or {@link #NOT_BARE} if the value is stored as {@link #serialize(Object)} writes it
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private Object bareInContainer(Object value) {
        if (value == null || value.getClass() != Short.class) {
            return NOT_BARE;
        }

        MorphiumTypeMapper mapper = customMappers.get(Short.class);

        if (!(mapper instanceof ShortMapper)) {
            return NOT_BARE;
        }

        Object marshalled = mapper.marshall(value);
        return marshalled == null || marshalled instanceof Map ? NOT_BARE : marshalled;
    }

    /** Whether the blob is the Java serialization of a {@code Short}. Looks at the first class descriptor only: no class is loaded and no object is created. */
    private static boolean isShortBlob(String b64) {
        try {
            return Short.class.getName().equals(JavaSerialization.classNameOf(b64));
        } catch (Exception e) {
            // not a serialization stream at all: the caller refuses or reads it as it always did
            return false;
        }
    }

    /**
     * Whether a value of this class goes to the driver as it is. An {@link ObjectId} (#581) and a {@link Binary} (GH-626) do, unless the application registered a mapper for it.
     */
    private boolean isWireType(Class<?> cls) {
        return mongoTypes.contains(cls) && !((cls == ObjectId.class || cls == Binary.class) && customMappers.containsKey(cls));
    }

    /**
     * #581: 6.x stored an {@link ObjectId} as a Java serialization blob. Such a blob is read, also while Java serialization is switched off.
     *
     * @return the ObjectId of the blob, or the value itself if it is no blob of an ObjectId
     */
    private static Object fromObjectIdBlob(Object value) {
        if (!(value instanceof Map<?, ?> map) || map.get("class_name") != null || map.get("className") != null) {
            return value;
        }

        Object blob = map.get("_b64data") != null ? map.get("_b64data") : map.get("b64Data");

        if (!(blob instanceof String b64)) {
            return value;
        }

        return JavaSerialization.isObjectId(b64) ? JavaSerialization.readObjectId(b64) : value;
    }

    /**
     * The place where the mapper deserializes a Java serialization blob of a document. The one exception is the blob of a {@code Short}, which {@link ShortMapper} reads with a
     * filter that lets nothing but a {@code Short} through: for a field, and for a member of a container (see {@link #unmarshallInternal(Object)}).
     */
    private Object readSerialized(String b64) throws IOException, ClassNotFoundException {
        if (!objectSerializationEnabled()) {
            throw new ValueFreeRefusal("The document contains a Java serialization blob (_b64data), and reading it is switched off. Migrate the "
                + "documents with SerializedBlobs, or mark the class with @JavaSerialized and switch on objectMappingSettings().setObjectSerializationEnabled(true).");
        }

        var settings = morphium.getConfig().objectMappingSettings();
        return JavaSerialization.read(b64, Set.of(), settings.getJavaSerializationMaxArrayLength(), settings.getJavaSerializationMaxDepth());
    }

    /**
     * Resolves a class name that a document contains. Only types the mapper writes with their name are accepted, so that a document
     * cannot make it instantiate any class of the classpath.
     */
    private Class<?> classFromDocument(String typeId) throws ClassNotFoundException {
        Class<?> cls = annotationHelper.getClassForTypeId(typeId);

        if (cls.isEnum() || cls.getSuperclass() != null && cls.getSuperclass().isEnum() || customMappers.containsKey(cls)
                || annotationHelper.isAnnotationPresentInHierarchy(cls, Entity.class)
                || annotationHelper.isAnnotationPresentInHierarchy(cls, Embedded.class)) {
            return cls;
        }

        throw new ValueFreeRefusal("The document names the class " + typeId
            + ", which is neither @Entity nor @Embedded, no enum and has no custom mapper");
    }

    /**
     * will automatically be called after instanciation by Morphium
     * also gets the AnnotationAndReflectionHelper from this object (to make use of the caches)
     *
     * @param m - the Morphium instance
     */
    @Override
    public void setMorphium(Morphium m) {
        morphium = m;

        if (m != null) {
            annotationHelper = m.getARHelper();
        } else {
            annotationHelper = new AnnotationAndReflectionHelper(true);
        }
    }

    /**
     * override nameprovider in runtime!
     *
     * @param cls - class to use
     * @param np  - the NameProvider for that class
     */
    public void setNameProviderForClass(Class<?> cls, NameProvider np) {
        nameProviders.put(cls, np);
    }

    @Override
    public <T> void registerCustomMapperFor(Class<T> cls, MorphiumTypeMapper<T> map) {
        customMappers.put(cls, map);
    }

    @Override
    public void deregisterCustomMapperFor(Class cls) {
        customMappers.remove(cls);
    }

    @SuppressWarnings("unchecked")
    @Override
    public boolean isCustomMapped(Class<?> cls) {
        return cls != null && customMappers.containsKey(cls);
    }

    @Override
    public boolean isStoredAsOrderedDocument(Class<?> cls) {
        // exactly the built-in classes: what a mapper of the application writes, a subclass of them too, has an order nobody knows
        MorphiumTypeMapper<?> mapper = cls == null ? null : customMappers.get(cls);
        return mapper != null && (mapper.getClass() == InstantMapper.class || mapper.getClass() == LocalDateTimeMapper.class);
    }

    @Override
    public Object marshallIfCustomMapped(Object value) {
        if (value == null) return null;
        MorphiumTypeMapper mapper = customMappers.get(value.getClass());
        if (mapper != null) {
            return mapper.marshall(value);
        }
        return value;
    }

    @Override
    public Object marshallUpdateValue(Object value) {
        return marshallUpdateValue(value, false, null);
    }

    @Override
    public Object marshallUpdateElement(Object value) {
        return marshallUpdateValue(value, true, null);
    }

    @Override
    public Object marshallUpdateValue(Object value, Field field) {
        return marshallUpdateValue(value, false, enumTypeOf(field));
    }

    @Override
    public Object marshallUpdateElement(Object value, Field field) {
        return marshallUpdateValue(value, true, enumTypeOf(field));
    }

    @Override
    public Object marshallUpdatePullOperand(Object operand, Field field) {
        return marshallUpdatePullOperand(operand, enumTypeOf(field));
    }

    /**
     * The update-value walk. {@code element} is false for the value of a whole field and true for a member of a container (and for the element of
     * {@code $push}/{@code $addToSet}/{@code $pull}): the two positions only differ for custom-mapped values, which {@code store()} writes as the bare mapper
     * output for a field and as {@code serialize()} output ({@code {"value": scalar}} or a map with {@code class_name}) for a container member
     * (ObjectMapperImpl#serializeIterable / #serializeMap), and for a {@code MorphiumId}, which is an {@code ObjectId} in a container. A {@code Short} is the exception among
     * the custom-mapped values: it is the number in both positions (MOR-173, {@link #bareInContainer(Object)}).
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private Object marshallUpdateValue(Object o, boolean element, EnumType storage) {
        if (o == null) {
            return null;
        }

        if (o instanceof Expr) {
            // MOR-038: an Expr is what it describes; the values inside it (an embedded object, an enum) are marshalled like any other value of the update
            return marshallUpdateValue(((Expr) o).toQueryObject(), element, storage);
        }

        if (o instanceof Enum) {
            return effective(storage) == EnumType.ORDINAL ? (Object) ((Enum) o).ordinal() : ((Enum) o).name();
        }

        if (element && o instanceof MorphiumId) {
            // same as serializeIterable/serializeMap: elements are stored as ObjectId, and the InMemoryDriver compares them as such
            return new ObjectId(((MorphiumId) o).getBytes());
        }

        if (o instanceof Map) {
            Map<String, Object> ret = new LinkedHashMap<>();

            for (Map.Entry<Object, Object> e : ((Map<Object, Object>) o).entrySet()) {
                Object k = e.getKey();

                if (k instanceof Enum) {
                    k = ((Enum) k).name();
                } else if (!(k instanceof String)) {
                    throw new IllegalArgumentException("Can't use maps with a key that is not of type String in an update document: " + k);
                }

                ret.put((String) k, marshallUpdateValue(e.getValue(), true, storage));
            }

            return ret;
        }

        if (o instanceof Collection) {
            List<Object> ret = new ArrayList<>(((Collection) o).size());

            for (Object e : (Collection) o) {
                ret.add(marshallUpdateValue(e, true, storage));
            }

            return ret;
        }

        Class<?> cls = o.getClass();

        if (cls.isArray()) {
            if (cls.getComponentType().isPrimitive()) {
                return o;
            }

            int length = Array.getLength(o);
            List<Object> ret = new ArrayList<>(length);

            for (int i = 0; i < length; i++) {
                ret.add(marshallUpdateValue(Array.get(o, i), true, storage));
            }

            return ret;
        }

        // Entity/Embedded BEFORE custom-mapped, as in serialize(): Geo and friends are both, and store() writes them as documents with class_name.
        // isEntity(Class) tests the class itself: ask for the class of the value, a Class value is data and not an entity.
        // An update does not know the declared type of the field, so the document always carries class_name (store() omits it for a non-polymorphic single value)
        // and an entity keeps its _id.
        if (annotationHelper.isEntity(cls)) {
            Class<?> realClass = annotationHelper.getRealClass(cls);
            Entity entity = annotationHelper.getAnnotationFromHierarchy(realClass, Entity.class);
            Embedded embedded = annotationHelper.getAnnotationFromHierarchy(realClass, Embedded.class);
            Map<String, Object> doc = serialize(o);
            doc.put("class_name", getTypeId(realClass, entity, embedded));
            return doc;
        }

        if (element) {
            // serializeIterable/serializeMap leave the types of the wire format alone before they ask for a custom mapper
            if (!isWireType(cls) && customMappers.containsKey(cls)) {
                // MOR-173: a Short is the number in a container, as store() writes it
                Object bare = bareInContainer(o);
                return bare != NOT_BARE ? bare : serialize(o);
            }

            return o;
        }

        MorphiumTypeMapper mapper = customMappers.get(cls);
        return mapper != null ? mapper.marshall(o) : o;
    }

    @Override
    public Object marshallUpdatePullOperand(Object operand) {
        return marshallUpdatePullOperand(operand, (EnumType) null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Object marshallUpdatePullOperand(Object operand, EnumType storage) {
        if (operand != null && !(operand instanceof Map) && !(operand instanceof Collection) && !operand.getClass().isArray() && !annotationHelper.isEntity(operand.getClass())
                && !isWireType(operand.getClass()) && customMappers.containsKey(operand.getClass())) {
            MorphiumTypeMapper mapper = customMappers.get(operand.getClass());
            Object flat = mapper.marshall(operand);

            if (!(flat instanceof Map)) {
                // an element that a scalar mapper writes: arrays written by an older version (or by an update path before 7.0) hold it flat, arrays written
                // by store() or by the update paths of today hold it wrapped. Remove both. For a Short it is the other way round (MOR-173): flat is what is
                // written today, wrapped is what a 7.0 snapshot wrote.
                Map<String, Object> either = new LinkedHashMap<>();
                either.put("$in", new ArrayList<>(List.of(serialize(operand), flat)));
                return either;
            }
        }

        if (!(operand instanceof Map) || ((Map) operand).isEmpty()) {
            return marshallUpdateValue(operand, true, storage);
        }

        Map<String, Object> condition = new LinkedHashMap<>();
        boolean operators = false;
        Object sample = null;

        for (Map.Entry<Object, Object> e : ((Map<Object, Object>) operand).entrySet()) {
            Object k = e.getKey();

            if (k instanceof Enum) {
                k = ((Enum) k).name();
            } else if (!(k instanceof String)) {
                throw new IllegalArgumentException("Can't use maps with a key that is not of type String in an update document: " + k);
            }

            operators |= ((String) k).startsWith("$");
            Object v = e.getValue();

            if (sample == null) {
                sample = v instanceof Collection && !((Collection) v).isEmpty() ? ((Collection) v).iterator().next() : v;
            }

            // the operands of a condition ($gte: d, $in: [a, b]) are field values, not container members
            if (v instanceof Collection) {
                List<Object> members = new ArrayList<>();

                for (Object member : (Collection) v) {
                    members.add(marshallUpdateValue(member, false, storage));
                }

                condition.put((String) k, members);
            } else {
                condition.put((String) k, marshallUpdateValue(v, false, storage));
            }
        }

        if (operators && sample != null && customMappers.containsKey(sample.getClass()) && !isWireType(sample.getClass())
                && !(customMappers.get(sample.getClass()).marshall(sample) instanceof Map) && bareInContainer(sample) == NOT_BARE) {
            // the elements are stored as {"value": scalar}: the condition has to look into the wrapper
            Map<String, Object> wrapper = new LinkedHashMap<>();
            wrapper.put("value", condition);
            return wrapper;
        }

        return condition;
    }

    public NameProvider getNameProviderForClass(Class<?> cls) {
        Entity e = annotationHelper.getAnnotationFromHierarchy(cls, Entity.class);

        if (e == null) {
            throw new IllegalArgumentException("no entity annotation found");
        }

        try {
            return getNameProviderForClass(cls, e);
        } catch (Exception ex) {
            log.error("Error getting nameProvider", ex);
            throw new IllegalArgumentException("could not get name provider", ex);
        }
    }

    private NameProvider getNameProviderForClass(Class<?> cls, Entity p) throws IllegalAccessException, InstantiationException, NoSuchMethodException, InvocationTargetException {
        if (p == null) {
            throw new IllegalArgumentException("No Entity " + cls.getSimpleName());
        }

        NameProvider np = nameProviders.get(cls);

        if (np == null) {
            np = p.nameProvider().getDeclaredConstructor().newInstance();
            nameProviders.put(cls, np);
        }

        return np;
    }

    @Override
    public String getCollectionName(Class cls) {
        Entity p = annotationHelper.getAnnotationFromHierarchy(cls, Entity.class); //(Entity) cls.getAnnotation(Entity.class);

        if (p == null) {
            throw new IllegalArgumentException("No Entity " + cls.getSimpleName());
        }

        try {
            cls = annotationHelper.getRealClass(cls);
            checkEmbeddedNaming(cls);
            NameProvider np = getNameProviderForClass(cls, p);
            return np.getCollectionName(cls, this, p.translateCamelCase(), p.useFQN(), p.collectionName().equals(".") ? null : p.collectionName(), morphium);
        } catch (InstantiationException e) {
            log.error("Could not instanciate NameProvider: " + p.nameProvider().getName(), e);
            throw new RuntimeException("Could not Instaciate NameProvider", e);
        } catch (IllegalAccessException | NoSuchMethodException | InvocationTargetException e) {
            log.error("Illegal Access during instanciation of NameProvider: " + p.nameProvider().getName(), e);
            throw new RuntimeException("Illegal Access during instanciation", e);
        }
    }

    /**
     * MOR-014: an {@code @Embedded} class that translates camel case, in a class that does not, is stored in snake_case while its owner keeps its names. Warned about once per
     * entity class, or - with {@code ObjectMappingSettings.strictEmbeddedNaming} - an {@link IllegalStateException}. The stored data is the same either way.
     */
    private void checkEmbeddedNaming(Class<?> entityClass) {
        boolean strict = morphium != null && morphium.getConfig() != null && morphium.getConfig().objectMappingSettings().isStrictEmbeddedNaming();

        // in strict mode the answer is given every time, a class that was refused must be refused again
        if (!strict && !embeddedNamingChecked.add(entityClass)) {
            return;
        }

        List<AnnotationAndReflectionHelper.EmbeddedNamingMismatch> mismatches;

        try {
            mismatches = annotationHelper.findEmbeddedNamingMismatches(entityClass);
        } catch (RuntimeException e) {
            // a lint must never keep an entity from being used
            log.debug("Could not check the embedded naming of {}", entityClass.getName(), e);
            return;
        }

        if (mismatches.isEmpty()) {
            return;
        }

        StringBuilder text = new StringBuilder();

        for (var mismatch : mismatches) {
            text.append("\n  - ").append(mismatch.owner().getName()).append(" (translateCamelCase=false) holds the field '").append(mismatch.field()).append("' of the @Embedded class ")
                .append(mismatch.embedded().getName()).append(" (translateCamelCase=true, the default)");
        }

        String message = "The entity " + entityClass.getName() + " has a field whose @Embedded class translates camel case where its owner does not: the keys of the embedded class are stored "
                         + "in snake_case (file_name) while the keys of the owner keep their names (ownerName)." + text
                         + "\nSet translateCamelCase=false on the @Embedded class if camelCase keys are intended. The stored data is not changed by this check.";

        if (strict) {
            throw new IllegalStateException(message);
        }

        log.warn(message);
    }

    public AnnotationAndReflectionHelper getARHelper() {
        return annotationHelper;
    }
    @SuppressWarnings("CommentedOutCode")
    public Object marshallIfNecessary(Object o) {
        if (o == null) {
            return null;
        }

        if (o instanceof Expr) {
            return ((Expr) o).toQueryObject();
        }

        if (annotationHelper.isEntity(o) || customMappers.containsKey(o.getClass())) {
            // MOR-173: a Short is a number wherever it is a value of its own, here as in a container
            Object bare = bareInContainer(o);
            return bare != NOT_BARE ? bare : serialize(o);
        }

        if (o.getClass().isPrimitive()) {
            return o;
        }

        if (o.getClass().isArray()) {
            if (o.getClass().getComponentType().equals(byte.class)) {
                return o;
            }

            int arrayLength = Array.getLength(o);
            ArrayList lst = new ArrayList(arrayLength);

            for (int i = 0; i < arrayLength; i++) {
                lst.add(marshallIfNecessary(Array.get(o, i)));
            }

            return serializeIterable(lst, null, null);
        }

        if (o instanceof Iterable) {
            return serializeIterable((Iterable) o, null, null);
        }

        if (o instanceof Map) {
            return serializeMap((Map) o, null);
        }

        //        if (o instanceof MorphiumId) {
        //            o = new ObjectId(((MorphiumId) o).getBytes());
        //        }
        return o;
    }

    @Override
    public byte[] encryptField(Class<?> cls, String fieldName, Field fld, Object value) {
        Encrypted enc = fld.getAnnotation(Encrypted.class);
        // a missing key is reported before the value encryption provider is asked
        byte[] key = EncryptedValues.encryptionKey(morphium.getEncryptionKeyProvider(), enc, cls, fieldName);

        try {
            ValueEncryptionProvider provider = enc.provider().getDeclaredConstructor().newInstance();
            provider.setEncryptionKey(key);

            if (value instanceof String s) {
                return provider.encrypt(s.getBytes());
            }

            // a Short is encrypted as the number, as 6.x did (GH-651)
            Object plain = marshallIfNecessary(value);
            return provider.encrypt(Utils.toJsonString(EncryptedValues.jsonForm(plain, false)).getBytes());
        } catch (Exception exc) {
            throw new RuntimeException("Ecryption failed. Field: " + fieldName + " class: " + cls.getName(), exc);
        }
    }

    private Object decryptField(Class<?> cls, String fieldName, Field fld, Object stored) throws ReflectiveOperationException {
        Encrypted enc = fld.getAnnotation(Encrypted.class);
        byte[] key = EncryptedValues.decryptionKey(morphium.getEncryptionKeyProvider(), enc, cls, fieldName);
        ValueEncryptionProvider provider = enc.provider().getDeclaredConstructor().newInstance();
        provider.setDecryptionKey(key);
        byte[] encrypted;

        if (BinaryData.bytesOf(stored) != null) {
            encrypted = BinaryData.bytesOf(stored);
        } else if (stored instanceof String base64) {
            try {
                encrypted = Base64.getDecoder().decode(base64);
            } catch (IllegalArgumentException e) {
                throw new ValueFreeRefusal("Illegal base64 character: a String in an @Encrypted field is read as Base64 of the encrypted bytes, and this one is none");
            }
        } else {
            throw new ValueFreeRefusal("Decryption not possible, value is no byte array or base64 string!");
        }

        return EncryptedValues.decode(annotationHelper, fld, new String(provider.decrypt(encrypted)));
    }

    private static Object primitiveElement(Class<?> type, Object value) {
        if (value instanceof Number n) {
            if (type == byte.class) {
                return n.byteValue();
            } else if (type == short.class) {
                return n.shortValue();
            } else if (type == int.class) {
                return n.intValue();
            } else if (type == long.class) {
                return n.longValue();
            } else if (type == float.class) {
                return n.floatValue();
            } else if (type == double.class) {
                return n.doubleValue();
            }
        }

        return type == char.class && value instanceof String s ? s.charAt(0) : value;
    }

    @SuppressWarnings("unchecked")
    @Override
    public Map<String, Object> serialize(Object o) {
        if (o == null) {
            return new HashMap<>();
        }

        // Cycle detection: track objects currently being serialized
        Set<Object> inProgress = serializingObjects.get();
        boolean isTopLevel = inProgress.isEmpty();

        if (!inProgress.add(o)) {
            // Already serializing this exact object instance — circular reference
            try {
                Object id = annotationHelper.getId(o);
                if (id != null) {
                    // Object has an ID, return minimal reference doc
                    return new HashMap<>(UtilsMap.of("_id", id));
                }
            } catch (Exception e) {
                // getId may throw if no @Id field — fall through to exception
            }
            throw new IllegalStateException(
                "Circular @Reference detected while auto-storing: " +
                o.getClass().getSimpleName() + " is already being serialized. " +
                "Store one side of the cycle manually first or set automaticStore=false on one reference.");
        }

        try {
        Class<?> cls = annotationHelper.getRealClass(o.getClass());
        MorphiumTypeMapper customMapper = customMappers.get(cls);

        if (customMapper != null) {
            Object ret = customMapper.marshall(o);

            if (ret instanceof Map) {
                String typeIdForClass = null;

                if (getMorphium() != null) {
                    typeIdForClass = getMorphium().getARHelper().getTypeIdForClass(cls);
                } else {
                    typeIdForClass = cls.getName();
                }

                ((Map) ret).put("class_name", typeIdForClass);
                return (Map<String, Object>) ret;
            } else {
                return UtilsMap.of("value", ret);
            }
        }

        //recursively map object to mongo-Object...
        if (cls == null) {
            throw new IllegalArgumentException("No real class?");
        }

        o = annotationHelper.getRealObject(o);
        Entity e = annotationHelper.getAnnotationFromHierarchy(cls, Entity.class);
        Embedded emb = annotationHelper.getAnnotationFromHierarchy(cls, Embedded.class);
        boolean objectIsEntity = e != null || emb != null;
        boolean warnOnNoEntitySerialization = morphium != null && morphium.getConfig() != null && morphium.getConfig().objectMappingSettings().isWarnOnNoEntitySerialization();
        boolean objectSerializationEnabled = objectSerializationEnabled();

        if (!objectIsEntity && !warnOnNoEntitySerialization) {
            if (objectSerializationEnabled) {
                if (o instanceof Serializable) {
                    try {
                        BinarySerializedObject obj = new BinarySerializedObject();
                        obj.setOriginalClassName(cls.getName());
                        var settings = morphium.getConfig().objectMappingSettings();
                        obj.setB64Data(JavaSerialization.write(o, settings.getJavaSerializationMaxArrayLength(), settings.getJavaSerializationMaxDepth()));
                        return serialize(obj);
                    } catch (IOException ex) {
                        throw new IllegalArgumentException("Binary serialization failed! " + cls.getName(), ex);
                    }
                } else {
                    throw new IllegalArgumentException("Cannot write object to db that is neither entity, embedded nor serializable! ObjectType: " + cls.getName());
                }
            }

            throw new IllegalArgumentException("Object is no entity: " + cls.getSimpleName());
        }

        if (!objectIsEntity && warnOnNoEntitySerialization) {
            log.warn("Serializing non-entity of type " + cls.getName());
        }

        HashMap<String, Object> dbo = new HashMap<>();
        List<String> flds = annotationHelper.getFields(cls);

        if (flds == null) {
            throw new IllegalArgumentException("Fields not found? " + cls.getName());
        }

        String cn = cls.getName();

        if (e != null && !e.typeId().equals(".")) {
            cn = e.typeId();
        }

        if (emb != null && !emb.typeId().equals(".")) {
            cn = emb.typeId();
        }

        if (e != null && e.polymorph()) {
            dbo.put("class_name", cn);
        }

        if (emb != null && emb.polymorph()) {
            dbo.put("class_name", cn);
        }

        for (String f : flds) {
            String fName = f;

            try {
                Field fld = annotationHelper.getField(cls, f);

                if (fld == null) {
                    log.error("Field not found");
                    continue;
                }

                //do not store static fields!
                if (Modifier.isStatic(fld.getModifiers())) {
                    continue;
                }

                if (fld.isAnnotationPresent(ReadOnly.class)) {
                    continue; //do not write value
                }

                Object value = fld.get(o);

                if (fld.isAnnotationPresent(Encrypted.class)) {
                    if (value == null) continue;

                    dbo.put(fName, encryptField(cls, fName, fld, value));
                    continue;
                }

                AdditionalData ad = fld.getAnnotation(AdditionalData.class);

                if (ad != null) {
                    if (!ad.readOnly()) {
                        //storing additional data
                        if (value != null) {
                            dbo.putAll(serializeMap((Map) value, fld.getGenericType(), enumTypeOf(fld)));
                        }
                    }

                    //additional data is usually transient
                    continue;
                }

                // MOR-147: Optional is no stored form; the driver would refuse it without a word about class or field
                if (value instanceof java.util.Optional || value instanceof java.util.OptionalInt
                        || value instanceof java.util.OptionalLong || value instanceof java.util.OptionalDouble) {
                    throw new IllegalArgumentException("The field " + cls.getName() + "." + f + " holds a " + value.getClass().getSimpleName()
                            + ", which Morphium cannot store. Use the plain type (a null field is not stored) instead.");
                }

                if (dbo.containsKey(fName)) {
                    //already stored, skip it
                    log.warn("Field " + fName + " is shadowed - inherited values?");
                    continue;
                }

                Object v = null;

                if (fld.isAnnotationPresent(Id.class)) {
                    fName = "_id";
                }

                if (fld.isAnnotationPresent(Reference.class)) {
                    v = marshallReference(fld, value);
                } else {
                    //check, what type field has
                    //Store Entities recursively
                    Class<?> valueClass;

                    if (value == null) {
                        valueClass = fld.getType();
                    } else {
                        valueClass = value.getClass();
                    }

                    if (annotationHelper.isAnnotationPresentInHierarchy(valueClass, Entity.class)) {
                        if (value != null) {
                            Map<String, Object> obj = serialize(value);
                            obj.remove("_id");  //Do not store ID embedded!
                            v = obj;
                        }
                    } else if (annotationHelper.isAnnotationPresentInHierarchy(valueClass, Embedded.class)) {
                        if (value != null) {
                            v = serialize(value);
                        }
                    } else {
                        v = value;

                        if (v != null) {
                            if (v instanceof Map) {
                                //create MongoHashMap<String,Object>-Map
                                v = serializeMap((Map) v, fld.getGenericType(), enumTypeOf(fld));
                            } else if (v.getClass().isArray()) {
                                if (!v.getClass().getComponentType().equals(byte.class)) {
                                    int arrayLength = Array.getLength(v);
                                    ArrayList lst = new ArrayList(arrayLength);

                                    for (int i = 0; i < arrayLength; i++) {
                                        lst.add(Array.get(v, i));
                                    }

                                    v = serializeIterable(lst, fld.getType(), fld.getGenericType(), enumTypeOf(fld));
                                }
                            } else if (v instanceof Iterable) {
                                v = serializeIterable((Iterable) v, fld.getType(), fld.getGenericType(), enumTypeOf(fld));
                            } else if (v instanceof Calendar) {
                                v = ((Calendar) v).getTime();
                            } else if (v.getClass().equals(MorphiumId.class)) {
                                v = new ObjectId(((MorphiumId) v).getBytes());
                            } else if (customMappers.containsKey(v.getClass())) {
                                v = customMappers.get(v.getClass()).marshall(v);
                            } else if (v instanceof Enum) {
                                v = serializeEnum(fld.getType(), ((Enum) v), enumTypeOf(fld));
                            } else if (!mongoTypes.contains(v.getClass()) && Serializable.class.isAssignableFrom(v.getClass())) {
                                //not a type the driver does understand, but is serializable
                                //try binary serialization
                                v = serialize(v);
                            }
                        }
                    }
                }

                if (v == null) {
                    // NEVER store null IDs - MongoDB needs to auto-generate them
                    if (fld.isAnnotationPresent(Id.class)) {
                        continue;
                    }
                    if (fld.isAnnotationPresent(IgnoreNullFromDB.class)) {
                        //Do not put null-Values into dbo => not storing null-Values to db
                        continue;
                    }
                }

                dbo.put(fName, v);
            } catch (IllegalAccessException exc) {
                log.error("Illegal Access to field " + f);
            }
        }

        return dbo;
        } finally {
            inProgress.remove(o);
            if (isTopLevel) {
                serializingObjects.remove(); // Clean ThreadLocal to prevent leaks
            }
        }
    }

    @Override
    public Object marshallReference(Field fld, Object value) {
        Reference r = fld.getAnnotation(Reference.class);
        Object v;

        //reference handling...
        //field should point to a certain type - store ObjectID only
        if (value == null) {
            //no reference to be stored...
            v = null;
        } else {
            if (Collection.class.isAssignableFrom(fld.getType())) {
                //list of references....
                List<Map<String, Object>> lst = new ArrayList<>();

                for (Object rec : ((Collection) value)) {
                    if (rec != null) { //noinspection DuplicatedCode
                        Object id = annotationHelper.getId(rec);

                        if (id == null) {
                            id = automaticStore(r, rec);
                        }

                        if (morphium == null) {
                            throw new RuntimeException("cannot set dbRef - morphium is not set");
                        }

                        MorphiumReference ref = new MorphiumReference(annotationHelper.getTypeIdForClass(rec.getClass()), id);
                        lst.add(serialize(ref));
                    } else {
                        lst.add(null);
                    }
                }
                v = lst;
            } else if (Map.class.isAssignableFrom(fld.getType())) {
                //trying to store references
                Map<Object, Map<String, Object>> map = new HashMap<>();
                //noinspection DuplicatedCode
                ((Map) value).forEach((key, rec) -> {
                    Object id = annotationHelper.getId(rec);

                    if (id == null) {
                        id = automaticStore(r, rec);
                    }
                    if (morphium == null) {
                        throw new RuntimeException("cannot set dbRef - morphium is not set");
                    }
                    MorphiumReference ref = new MorphiumReference(annotationHelper.getTypeIdForClass(rec.getClass()), id);
                    map.put(key, serialize(ref));
                });
                v = map;
            } else {
                if (annotationHelper.getId(value) == null) {
                    //not stored yet
                    if (r.automaticStore()) {
                        //Attention: this could cause an endless loop!
                        if (morphium == null) {
                            log.error("Could not store - no Morphium set!");
                        } else {
                            morphium.storeNoCache(value);
                        }
                    } else {
                        throw new IllegalArgumentException("Cannot store reference to unstored entity if automaticStore in @Reference is set to false!");
                    }
                }

                //DBRef ref = new DBRef(morphium.getDatabase(), value.getClass().getName(), getId(value));
                v = annotationHelper.getId(value);
            }
        }

        return v;
    }

    private Object automaticStore(Reference r, Object rec) {
        Object id;

        if (r.automaticStore()) {
            if (morphium == null) {
                throw new RuntimeException("Could not automagically store references as morphium is not set!");
            }

            String coll = r.targetCollection();

            if (coll.equals(".")) {
                coll = null;
            }

            morphium.storeNoCache(rec, coll);
            id = annotationHelper.getId(rec);
        } else {
            throw new IllegalArgumentException("Cannot store reference to unstored entity if automaticStore in @Reference is set to false!");
        }

        return id;
    }

    /**
     * Resolve a @Reference by ID, with automatic cycle detection.
     * If the same (type, id) is already being deserialized further up the call stack,
     * a lazy proxy is returned instead of fetching — breaking the infinite loop.
     */
    private Object findByIdOrLazyOnCycle(Class<?> type, Object id, String collection) {
        String key = type.getName() + "#" + id;
        Set<String> inProgress = deserializingRefs.get();
        boolean isTopLevel = inProgress.isEmpty();
        if (!inProgress.add(key)) {
            log.debug("Circular @Reference detected during deserialization: {} #{} — using lazy proxy", type.getSimpleName(), id);
            return morphium.createLazyLoadedEntity(type, id, collection);
        }
        try {
            return morphium.findById(type, id, collection);
        } finally {
            inProgress.remove(key);
            if (isTopLevel) {
                deserializingRefs.remove(); // Clean ThreadLocal to prevent leaks in thread pools
            }
        }
    }

    public List<Object> serializeIterable(Iterable v, Class<?> collectionClass, Type collectionType) {
        return serializeIterable(v, collectionClass, collectionType, null);
    }

    private List<Object> serializeIterable(Iterable v, Class<?> collectionClass, Type collectionType, EnumType storage) {
        Class elementClass = null;
        Type elementType = null;

        if (collectionType instanceof ParameterizedType) {
            elementClass = getElementClass((ParameterizedType) collectionType);
            elementType = getElementType((ParameterizedType) collectionType);
        } else if (collectionType instanceof GenericArrayType) {
            elementType = ((GenericArrayType) collectionType).getGenericComponentType();

            if (elementType instanceof Class) {
                elementClass = (Class) elementType;
            } else if (elementType instanceof ParameterizedType) {
                Type rawType = ((ParameterizedType) elementType).getRawType();

                if (rawType instanceof Class) {
                    elementClass = (Class) rawType;
                }
            }
        }

        if (collectionClass != null) {
            Class<?> componentType = collectionClass.getComponentType();

            if (componentType != null && elementClass == null) {
                elementClass = componentType;
            }
        }

        if (elementClass == null) {
            elementClass = Object.class;
        }

        List<Object> lst = new ArrayList<>();

        for (Object lo : v) {
            if (lo != null) {
                Class<?> loClass = lo.getClass();
                Entity loEntity = annotationHelper.getAnnotationFromHierarchy(loClass, Entity.class);
                Embedded loEmbedded = annotationHelper.getAnnotationFromHierarchy(loClass, Embedded.class);

                if (loEntity != null || loEmbedded != null) {
                    Map<String, Object> marshall = serialize(lo);
                    String cn = getTypeId(loClass, loEntity, loEmbedded);
                    marshall.put("class_name", cn);
                    lst.add(marshall);
                } else if (lo instanceof Iterable) {
                    lst.add(serializeIterable((Iterable) lo, elementClass, elementType, storage));
                } else if (lo instanceof Map) {
                    lst.add(serializeMap(((Map) lo), elementType, storage));
                } else if (lo instanceof MorphiumId) {
                    lst.add(new ObjectId(((MorphiumId) lo).getBytes()));
                } else if (lo instanceof Enum) {
                    lst.add(serializeEnum(elementClass, ((Enum) lo), storage));
                } else if (isStoredAsDate(lo)) {
                    lst.add(((Calendar) lo).getTime());
                } else if (loClass.isPrimitive() || isWireType(loClass)) {
                    lst.add(lo);
                } else if (loClass.isArray()) {
                    if (loClass.getComponentType().equals(byte.class)) {
                        lst.add(lo);
                    } else {
                        int arrayLength = Array.getLength(lo);
                        ArrayList loLst = new ArrayList(arrayLength);

                        for (int i = 0; i < arrayLength; i++) {
                            loLst.add(Array.get(lo, i));
                        }

                        lst.add(serializeIterable(loLst, elementClass, elementType, storage));
                    }
                } else {
                    // MOR-173: a Short is the number, every other value the document serialize() makes of it
                    Object bare = bareInContainer(lo);
                    lst.add(bare != NOT_BARE ? bare : serialize(lo));
                }
            } else {
                lst.add(null);
            }
        }

        return lst;
    }

    private String getTypeId(Class cls, Entity e, Embedded emb) {
        if (e != null) {
            // Annotation can be on super class - for the correct type Id we must check only the annotation on used Sub-Class.
            Entity clsEntity = annotationHelper.getAnnotationFromClass(cls, Entity.class);

            if (clsEntity != null && !clsEntity.typeId().equals(".")) {
                return clsEntity.typeId();
            }
        }

        if (emb != null) {
            // Annotation can be on super class - for the correct type Id we must check only the annotation on used Sub-Class.
            Embedded clsEmbedded = annotationHelper.getAnnotationFromClass(cls, Embedded.class);

            if (clsEmbedded != null && !clsEmbedded.typeId().equals(".")) {
                return clsEmbedded.typeId();
            }
        }

        return cls.getName();
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> serializeMap(Map v, Type mapType) {
        return serializeMap(v, mapType, null);
    }

    private Map<String, Object> serializeMap(Map v, Type mapType, EnumType storage) {
        Class<?> elementClass = null;
        Type elementType = null;

        if (mapType instanceof ParameterizedType) {
            elementClass = getElementClass((ParameterizedType) mapType);
            elementType = getElementType((ParameterizedType) mapType);
        }

        Map<String, Object> dbMap = new HashMap<>();

        for (Map.Entry<Object, Object> es : ((Map<Object, Object>) v).entrySet()) {
            Object k = es.getKey();

            if (!(k instanceof String)) {
                if (k instanceof Enum) {
                    k = ((Enum) k).name();
                } else {
                    log.debug("Map in Mongodb needs to have String as keys - using toString");
                    k = k.toString();

                    if (((String) k).contains(".")) {
                        log.warn(". not allowed as Key in Maps - converting to _");
                        k = ((String) k).replaceAll("\\.", "_");
                    }
                }
            }

            Object mval = es.getValue(); // ((Map) v).get(k);

            if (mval != null) {
                Class<?> mvalClass = mval.getClass();
                Entity mvalEntity = annotationHelper.getAnnotationFromHierarchy(mvalClass, Entity.class);
                Embedded mvalEmbedded = annotationHelper.getAnnotationFromHierarchy(mvalClass, Embedded.class);

                if (mvalEntity != null || mvalEmbedded != null) {
                    Map<String, Object> obj = serialize(mval);
                    obj.put("class_name", getTypeId(mvalClass, mvalEntity, mvalEmbedded));
                    mval = obj;
                } else if (mval instanceof Map) {
                    mval = serializeMap((Map) mval, elementType, storage);
                } else if (mval instanceof Iterable) {
                    mval = serializeIterable((Iterable) mval, elementClass, elementType, storage);
                } else if (mvalClass.isArray()) {
                    if (!mvalClass.getComponentType().equals(byte.class)) {
                        int arrayLength = Array.getLength(mval);
                        ArrayList lst = new ArrayList(arrayLength);

                        for (int i = 0; i < arrayLength; i++) {
                            lst.add(Array.get(mval, i));
                        }

                        mval = serializeIterable(lst, elementClass, elementType, storage);
                    }
                } else if (mval instanceof Enum) {
                    mval = serializeEnum(elementClass, (Enum) mval, storage);
                } else if (isStoredAsDate(mval)) {
                    mval = ((Calendar) mval).getTime();
                } else if (mval instanceof MorphiumId) {
                    mval = new ObjectId(((MorphiumId) mval).getBytes());
                } else if (!mvalClass.isPrimitive() && !isWireType(mvalClass)) {
                    // MOR-173: a Short is the number, with a declared value type and without
                    Object bare = bareInContainer(mval);
                    mval = bare != NOT_BARE ? bare : serialize(mval);
                }
            }

            dbMap.put((String) k, mval);
        }

        return dbMap;
    }

    public Object serializeEnum(Class<?> declaredClass, Enum val) {
        return serializeEnum(declaredClass, val, null);
    }

    /**
     * The explicit {@code @Enumerated} of a field, null if it has none: the setting decides then (MOR-093).
     */
    EnumType enumTypeOf(Field fld) {
        Enumerated e = fld == null ? null : fld.getAnnotation(Enumerated.class);
        return e == null ? null : e.value();
    }

    private EnumType effective(EnumType explicit) {
        if (explicit != null) {
            return explicit;
        }

        return morphium != null && morphium.getConfig() != null ? morphium.getConfig().objectMappingSettings().getEnumType() : EnumType.STRING;
    }

    /**
     * The value that is stored for an enum in a field, or in a query or an update on that field: the name or the ordinal, as the field's {@code @Enumerated} or the setting says.
     *
     * @param field the Java field, null if there is none: the setting decides
     */
    @Override
    public Object marshallEnum(Field field, Enum<?> value) {
        return effective(enumTypeOf(field)) == EnumType.ORDINAL ? (Object) value.ordinal() : value.name();
    }

    /** the enum of a field, or the enum of the elements of a collection field; null if the field holds none */
    private static Class<?> enumOf(Field field) {
        if (field == null) {
            return null;
        }

        if (field.getType().isEnum()) {
            return field.getType();
        }

        if (Collection.class.isAssignableFrom(field.getType()) && field.getGenericType() instanceof ParameterizedType p && p.getActualTypeArguments().length == 1
                && p.getActualTypeArguments()[0] instanceof Class<?> c && c.isEnum()) {
            return c;
        }

        return null;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Object marshallEnumOrName(Object x, Field field, Class<?> fieldEnum) {
        if (x instanceof Enum<?> e) {
            return marshallEnum(field, e);
        }

        // the name of a constant for a field of that enum: a query that has always been written with the name keeps finding what it found, whatever the field stores
        if (x instanceof String name && fieldEnum != null) {
            try {
                return marshallEnum(field, Enum.valueOf((Class<? extends Enum>) fieldEnum, name));
            } catch (IllegalArgumentException notAConstant) {
                return x;
            }
        }

        return x;
    }

    @Override
    public Object marshallEnumsIn(Object value, Field field) {
        Class<?> fieldEnum = enumOf(field);

        if (value instanceof Enum<?> || value instanceof String) {
            return marshallEnumOrName(value, field, fieldEnum);
        }

        if (value instanceof Collection<?> c && c.stream().anyMatch(x -> x instanceof Enum || (x instanceof String && fieldEnum != null))) {
            List<Object> marshalled = new ArrayList<>(c.size());

            for (Object x : c) {
                marshalled.add(marshallEnumOrName(x, field, fieldEnum));
            }

            return marshalled;
        }

        if (value instanceof Map<?, ?> m && m.values().stream().anyMatch(x -> x instanceof Enum)) {
            Map<Object, Object> marshalled = new LinkedHashMap<>();

            for (Map.Entry<?, ?> e : m.entrySet()) {
                marshalled.put(e.getKey(), e.getValue() instanceof Enum<?> en ? marshallEnum(field, en) : e.getValue());
            }

            return marshalled;
        }

        return value;
    }

    /**
     * @param storage how the enum is stored, null for the setting
     */
    public Object serializeEnum(Class<?> declaredClass, Enum val, EnumType storage) {
        // Resolve anonymous enum subclasses (enum constants with body) to the declaring enum type
        Class<?> enumType = declaredClass;
        if (enumType != null && !enumType.isEnum()
                && enumType.getSuperclass() != null
                && enumType.getSuperclass().isEnum()) {
            enumType = enumType.getSuperclass();
        }

        if (enumType != null && enumType.isEnum()) {
            // Typed field — store as plain String (the enum constant name) or as the ordinal.
            // Deserialization knows the target type from the field declaration.
            return effective(storage) == EnumType.ORDINAL ? (Object) val.ordinal() : val.name();
        }

        // Untyped field (declared as Object, List<Object>, Map<String,Object>):
        // Embed class_name so the deserializer can reconstruct the enum.
        return UtilsMap.of(
                "class_name", annotationHelper.getTypeIdForClass(val.getDeclaringClass()),
                "name", val.name());
    }

    /**
     * Deserializes an enum value from MongoDB. Handles both storage formats:
     * <ul>
     *   <li>String: the enum constant name (normal case for typed fields)</li>
     *   <li>Map with "name" key: polymorphic format from {@link #serializeEnum} when declared type was unknown</li>
     * </ul>
     *
     * @param enumClass the target enum class
     * @param valueFromDb the raw value from MongoDB (String, Map/Doc, or other)
     * @param fieldName the field name for error messages (may be null for top-level deserialization)
     * @return the deserialized enum constant
     * @throws IllegalArgumentException if the value cannot be converted to the target enum
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private Enum<?> deserializeEnumValue(Class<?> enumClass, Object valueFromDb, String fieldName) {
        String enumName;

        if (valueFromDb instanceof Number n) {
            // the ordinal (MOR-093)
            Object[] constants = enumClass.getEnumConstants();
            int ordinal = n.intValue();

            if (constants == null || ordinal != n.doubleValue() || ordinal < 0 || ordinal >= constants.length) {
                throw new ValueFreeRefusal(
                        "Cannot deserialize enum" + (fieldName != null ? " field '" + fieldName + "'" : "") + " of type " + enumClass.getSimpleName()
                                + ": the ordinal is no constant (0 to " + (constants == null ? -1 : constants.length - 1) + ")");
            }

            return (Enum<?>) constants[ordinal];
        }

        if (valueFromDb instanceof String s) {
            enumName = s;
        } else if (valueFromDb instanceof Map<?, ?> map) {
            // Polymorphic format: {class_name: "...", name: "CONSTANT_NAME"}
            Object nameVal = map.get("name");
            if (nameVal == null) {
                throw new ValueFreeRefusal(
                        "Cannot deserialize enum" + (fieldName != null ? " field '" + fieldName + "'" : "")
                                + " of type " + enumClass.getSimpleName()
                                + ": Map has no 'name' key");
            }
            enumName = nameVal.toString();
        } else {
            throw new ValueFreeRefusal(
                    "Cannot deserialize enum" + (fieldName != null ? " field '" + fieldName + "'" : "")
                            + " of type " + enumClass.getSimpleName()
                            + ": expected String or Map with 'name' key, but got "
                            + valueFromDb.getClass().getSimpleName());
        }

        try {
            return Enum.valueOf((Class<? extends Enum>) enumClass, enumName);
        } catch (IllegalArgumentException e) {
            // the message of valueOf() names the stored value, so it is not passed on
            throw new ValueFreeRefusal("Cannot deserialize enum" + (fieldName != null ? " field '" + fieldName + "'" : "")
                    + " of type " + enumClass.getSimpleName() + ": the stored name is no constant");
        }
    }

    @Override
    public <T> T deserialize(Class <? extends T > cls, String jsonString) throws RuntimeException {
        try {
            if (jsonString.startsWith("{")) {
                Map<String, Object> obj = (Map<String, Object>) JsonParser.parse(jsonString);
                return deserialize(cls, obj);
            } else {
                return (T) JsonParser.parse(jsonString);
            }
        } catch (Exception e) {
            // The cause must be part of the message: many callers only log getMessage(), and a
            // bare "Parsing failed" hides what actually went wrong (#306 cost a day that way).
            StringBuilder msg = new StringBuilder("Parsing failed for ").append(cls.getName())
            .append(" (json length ").append(jsonString.length()).append("): ").append(e);

            throw new RuntimeException(msg.toString(), e);
        }
    }

    @SuppressWarnings({"unchecked", "CastCanBeRemovedNarrowingVariableType", "CommentedOutCode"})
    @Override
    public <T> T deserialize(Class <? extends T> theClass, Map<String, Object> objectMap) {
        if (objectMap == null) {
            return null;
        }

        Class cls = theClass;

        // a primitive short is read by the mapper of Short, as a field of it is (MOR-150); an encrypted one of a 7.0 snapshot is a wrapper document here (MOR-178, GH-651)
        MorphiumTypeMapper classMapper = customMappers.get(cls == short.class ? Short.class : cls);

        if (classMapper != null) {
            // #334: container elements of custom-mapped types whose marshall() returns a bare
            // scalar are stored as a {"value": scalar} wrapper (possibly with class_name for
            // polymorphic containers). The mapper's unmarshall() expects the bare scalar, not
            // the wrapper map — unwrap before handing it over.
            if (isScalarValueWrapper(objectMap)) {
                return (T) unmarshallScalarWrapper(classMapper, objectMap);
            }

            return (T) classMapper.unmarshall(objectMap);
        }

        try {
            Entity entity = annotationHelper.getAnnotationFromHierarchy(cls, Entity.class);
            Embedded embedded = annotationHelper.getAnnotationFromHierarchy(cls, Embedded.class);
            boolean objectIsEntity = entity != null || embedded != null;
            boolean warnOnNoEntitySerialization = morphium != null && morphium.getConfig() != null && morphium.getConfig().objectMappingSettings().isWarnOnNoEntitySerialization();
            boolean objectSerializationEnabled = objectSerializationEnabled();

            if (!warnOnNoEntitySerialization && objectSerializationEnabled && !objectIsEntity) {
                cls = BinarySerializedObject.class;
            }

            if (objectMap.get("class_name") != null || objectMap.get("className") != null) {
                //                if (log.isDebugEnabled()) {
                //                    log.debug("overriding cls - it's defined in dbObject");
                //                }
                try {
                    String cN = (String) objectMap.get("class_name");

                    if (cN == null) {
                        cN = (String) objectMap.get("className");
                    }

                    if (cN.equals("msg")) {
                        cN = Msg.class.getName();
                    }

                    cls = classFromDocument(cN);
                } catch (ClassNotFoundException cnf) {
                    log.warn("Class not found exception", cnf);
                    return null;
                }
            }

            Object blob = objectMap.get("_b64data") != null ? objectMap.get("_b64data") : objectMap.get("b64Data");

            // also for a class that is mapped by now: its fields are not in the document, the result would be an empty object that the next store() writes back
            if (blob instanceof String && (cls == BinarySerializedObject.class || !annotationHelper.getFields(cls).contains("_b64data") && !annotationHelper.getFields(cls).contains("b64Data"))) {
                return (T) readSerialized((String) blob);
            }

            if (cls.isEnum()) {
                return (T) deserializeEnumValue(cls, objectMap, null);
            }

            {
                Class<?> superclass = cls.getSuperclass();

                if (superclass != null && superclass.isEnum()) {
                    return (T) deserializeEnumValue(superclass, objectMap, null);
                }
            }

            Object ret = null;
            Object cachedCons = noArgConstructorCache.get(cls);

            if (cachedCons == null) {
                // resolve once per class: no-arg constructor (made accessible) or sentinel
                try {
                    Constructor<?> cons = cls.getDeclaredConstructor();
                    cons.setAccessible(true);
                    cachedCons = cons;
                } catch (Exception e) {
                    cachedCons = NO_NOARG_CONSTRUCTOR;
                }

                noArgConstructorCache.putIfAbsent(cls, cachedCons);
            }

            if (cachedCons instanceof Constructor) {
                try {
                    ret = ((Constructor<?>) cachedCons).newInstance();
                } catch (Exception ignored) {
                    // constructor exists but threw — fall through to Unsafe, as before
                }
            }

            if (ret == null) {
                // No no-arg constructor — use Unsafe.allocateInstance() to create an
                // instance without calling any constructor. See UNSAFE field JavaDoc.
                try {
                    ret = UNSAFE.allocateInstance(cls);
                } catch (InstantiationException e) {
                    log.error("Could not instantiate {} via Unsafe.allocateInstance(). "
                        + "Consider adding a no-arg constructor (can be private).", cls.getName(), e);
                }
            }

            if (ret == null) {
                throw new IllegalArgumentException("Could not instantiate " + cls.getName());
            }

            // MOR-035: the final fields of a record cannot be set; the values are collected and the canonical constructor is called at the end
            final Map<String, Object> sink = cls.isRecord() ? new LinkedHashMap<>() : null;

            List<String> flds = annotationHelper.getFields(cls);

            for (String f : flds) {
                Object stored = objectMap.get(f);

                // MOR-186: every failure below is one of this field, and is reported with its name
                try {
                Object valueFromDb = objectMap.get(f);
                Field fld = annotationHelper.getField(cls, f);

                if (fld == null) {
                    continue;
                }

                Class<?> fldType = fld.getType();

                if (Modifier.isStatic(fld.getModifiers())) {
                    //skip static fields
                    continue;
                }

                if (fld.isAnnotationPresent(Aliases.class) && valueFromDb == null) {
                    Aliases al = fld.getAnnotation(Aliases.class);

                    for (String s : al.value()) {
                        if (objectMap.containsKey(s)) {
                            valueFromDb = objectMap.get(s);
                            stored = valueFromDb;
                            break;
                        }
                    }
                }

                // an encrypted value is decrypted first; what is in it is then read like the value of any other field
                if (fld.isAnnotationPresent(Encrypted.class)) {
                    if (valueFromDb == null) continue;

                    valueFromDb = decryptField(theClass, f, fld, valueFromDb);

                    if (valueFromDb instanceof Map<?, ?> document && !Map.class.isAssignableFrom(fldType)) {
                        setNamedField(ret, sink, deserialize(fldType, (Map<String, Object>) document), f);
                        continue;
                    }

                    if (fldType.isArray() && fldType.getComponentType().isPrimitive() && valueFromDb instanceof List<?> numbers) {
                        Object array = Array.newInstance(fldType.getComponentType(), numbers.size());

                        for (int i = 0; i < numbers.size(); i++) {
                            Array.set(array, i, primitiveElement(fldType.getComponentType(), numbers.get(i)));
                        }

                        setField(ret, sink, fld, array);
                        continue;
                    }

                    if (fld.isAnnotationPresent(Reference.class) || fld.isAnnotationPresent(Id.class) || fldType.isAssignableFrom(String.class)) {
                        setNamedField(ret, sink, valueFromDb, f);
                        continue;
                    }

                    if (valueFromDb == null) continue;
                }

                // a primitive short is read by the mapper of Short, so that a document that 6.x wrote as a serialization blob is read as for the wrapper (MOR-150); other primitives keep their lookup
                MorphiumTypeMapper fieldMapper = customMappers.get(fldType == short.class ? Short.class : fldType);

                // A custom mapper must never be handed a null value: a field that is absent
                // from the document would NPE inside the mapper ("Parsing failed ... 'd' is
                // null", #306). Null falls through to the standard null handling below, which
                // keeps the default value or sets null just like for unmapped field types.
                if (fieldMapper != null && valueFromDb != null) {
                    try {
                        setField(ret, sink, fld, fieldMapper.unmarshall(valueFromDb));
                    } catch (Exception e) {
                        throw new MapperFailure(fldType, valueFromDb, e);
                    }

                    continue;
                }

                if (fldType.equals(ObjectId.class)) {
                    valueFromDb = fromObjectIdBlob(valueFromDb);
                }

                if (fld.isAnnotationPresent(AdditionalData.class)) {
                    //this field should store all data that is not put to fields
                    if (!Map.class.isAssignableFrom(fldType)) {
                        log.error("Could not deserialize additional data into fld of type " + fldType);
                        continue;
                    }

                    Map<String, Object> data = new HashMap<>();
                    // GH-626: a map that declares byte[] values gets the payload of a binary of any subtype
                    boolean bytesDeclared = fld.getGenericType() instanceof ParameterizedType p && p.getActualTypeArguments().length == 2
                                            && p.getActualTypeArguments()[1] == byte[].class;

                    for (Entry<String, Object> entry : objectMap.entrySet()) {
                        String k = entry.getKey();
                        Object v = entry.getValue();

                        if (flds.contains(k)) {
                            continue;
                        }

                        if (k.equals("_id")) {
                            //id already mapped
                            continue;
                        }

                        if (v instanceof Map) {
                            Map<String, Object> mapV = (Map<String, Object>) v;
                            String mapVClassName = (String) mapV.get("class_name");

                            if (mapVClassName != null) {
                                data.put(k, deserialize(classFromDocument(mapVClassName), mapV));
                            } else {
                                data.put(k, deserializeMap(mapV));
                            }
                        } else if (v instanceof List && !((List) v).isEmpty() && ((List) v).get(0) instanceof Map) {
                            data.put(k, deserializeList((List<Object>) v));
                        } else if (bytesDeclared && v instanceof Binary binary) {
                            data.put(k, binary.getData());
                        } else {
                            data.put(k, v);
                        }
                    }

                    setField(ret, sink, fld, data);
                    continue;
                }

                if (valueFromDb == null) {
                    if (!fldType.isPrimitive() && objectMap.containsKey(f)) {
                        // Field is present in DB as null
                        // Set to null unless field has @IgnoreNullFromDB protection
                        if (!fld.isAnnotationPresent(IgnoreNullFromDB.class)) {
                            setField(ret, sink, fld, null);
                        }
                        // else: Field present as null in DB but has @IgnoreNullFromDB -> keep default value
                    }
                    // else: Field not in DB -> keep default value

                    continue;
                }

                Object value = null;

                if (!Collection.class.isAssignableFrom(fldType) && fld.isAnnotationPresent(Reference.class)) {
                    //A reference - only id stored
                    Reference reference = fld.getAnnotation(Reference.class);
                    MorphiumReference r = null;

                    if (morphium == null) {
                        log.error("Morphium not set - could not de-reference!");
                    } else {
                        if (Map.class.isAssignableFrom(fldType)) {
                            Map<Object, Object> v = new HashMap<>();

                            //Reference map
                            for (Map.Entry<Object, Object> e : ((Map<Object, Object>) valueFromDb).entrySet()) {
                                Object id;

                                if (!(e.getValue() instanceof Map)) {
                                    id = e.getValue();
                                    r = null;
                                } else {
                                    Map<String, Object> ref = (Map<String, Object>) e.getValue();
                                    r = deserialize(MorphiumReference.class, ref);
                                    id = r.getId();
                                }

                                String collectionName = null;
                                Class type = fldType;

                                if (r != null) {
                                    if (r.getCollectionName() != null) {
                                        collectionName = r.getCollectionName();
                                    } else {
                                        collectionName = getCollectionName(classFromDocument(r.getClassName()));
                                    }

                                    type = classFromDocument(r.getClassName());
                                } else {
                                    if (annotationHelper.isAnnotationPresentInHierarchy(fldType, Entity.class)) {
                                        collectionName = getCollectionName(fldType);
                                    }
                                }

                                if (collectionName == null) {
                                    throw new IllegalArgumentException("Could not create reference!");
                                }

                                if (reference.lazyLoading()) {
                                    List<String> lst = annotationHelper.getFields(fldType, Id.class);

                                    if (lst.isEmpty()) {
                                        throw new IllegalArgumentException("Referenced object does not have an ID? Is it an Entity?");
                                    }

                                    if (id instanceof String && annotationHelper.getField(fldType, lst.get(0)).getType().equals(MorphiumId.class)) {
                                        id = new MorphiumId(id.toString());
                                    } else if (id instanceof ObjectId && annotationHelper.getField(fldType, lst.get(0)).getType().equals(MorphiumId.class)) {
                                        id = new MorphiumId(((ObjectId) id).toByteArray());
                                    }

                                    value = morphium.createLazyLoadedEntity(fldType, id, collectionName);
                                } else {
                                    try {
                                        value = findByIdOrLazyOnCycle(type, id, collectionName);
                                    } catch (MorphiumAccessVetoException ex) {
                                        log.debug("not dereferencing due to veto from listener", ex);
                                    }
                                }

                                v.put(e.getKey(), value);
                            }

                            value = v;
                        } else {
                            Object id;

                            if (!(valueFromDb instanceof Map)) {
                                id = valueFromDb;
                            } else {
                                Map<String, Object> ref = (Map<String, Object>) valueFromDb;
                                r = deserialize(MorphiumReference.class, ref);
                                id = r.getId();
                            }

                            String collection = getCollectionName(fldType);

                            if (r != null && r.getCollectionName() != null) {
                                collection = r.getCollectionName();
                            }

                            if (id != null) {
                                if (reference.lazyLoading()) {
                                    List<String> lst = annotationHelper.getFields(fldType, Id.class);

                                    if (lst.isEmpty()) {
                                        throw new IllegalArgumentException("Referenced object does not have an ID? Is it an Entity?");
                                    }

                                    if (id instanceof String && annotationHelper.getField(fldType, lst.get(0)).getType().equals(MorphiumId.class)) {
                                        id = new MorphiumId(id.toString());
                                    }

                                    value = morphium.createLazyLoadedEntity(fldType, id, collection);
                                } else {
                                    try {
                                        value = findByIdOrLazyOnCycle(fldType, id, collection);
                                    } catch (MorphiumAccessVetoException e) {
                                        log.debug("not dereferencing due to veto from listener", e);
                                    }
                                }
                            } else {
                                value = null;
                            }
                        }
                    }
                } else if (fld.isAnnotationPresent(Id.class)) {
                    value = fldType.equals(ObjectId.class) ? fromObjectIdBlob(objectMap.get("_id")) : objectMap.get("_id");

                    if (value != null && !value.getClass().equals(fldType)) {
                        log.debug("read value and field type differ...");

                        if (fldType.equals(MorphiumId.class)) {
                            log.debug("trying objectID conversion");

                            if (value.getClass().equals(String.class)) {
                                try {
                                    value = new MorphiumId((String) value);
                                } catch (Exception e) {
                                    log.error("Value and field type differ - Id conversion failed - setting returning null ({})", e.getClass().getSimpleName());
                                    return null;
                                }
                            }
                        } else if (value.getClass().equals(MorphiumId.class)) {
                            if (fldType.equals(String.class)) {
                                value = value.toString();
                            } else if (fldType.equals(Long.class) || fldType.equals(long.class)) {
                                value = ((MorphiumId) value).getTime();
                            } else if (fldType.equals(ObjectId.class)) {
                                value = new ObjectId(((MorphiumId) value).getBytes());
                            } else {
                                log.error("cannot convert - ID IS SET TO NULL. Type read from db is " + value.getClass().getName() + " - expected value is " + fldType.getName());
                                return null;
                            }
                        }
                    }
                } else if (annotationHelper.isAnnotationPresentInHierarchy(fldType, Entity.class) || annotationHelper.isAnnotationPresentInHierarchy(fldType, Embedded.class)) {
                    //entity! embedded
                    value = deserialize(fldType, (Map<String, Object>) valueFromDb);
                    //                    List lst = new ArrayList<Object>();
                    //                    lst.add(value);
                    //                    morphium.firePostLoad(lst);
                } else if (Map.class.isAssignableFrom(fldType) && valueFromDb instanceof Map) {
                    value = fillMap(fld.getGenericType(), (Map<String, Object>) valueFromDb);
                } else if (Collection.class.isAssignableFrom(fldType) || fldType.isArray()) {
                    List<?> collection = null;

                    if (valueFromDb instanceof Binary binary) {
                        // GH-626: an array or collection field takes a single binary as it takes the byte[] of subtype 0: byte by byte. A container of byte[] takes
                        // it as its one element.
                        valueFromDb = isContainerOfByteArrays(fld.getGenericType()) ? Collections.singletonList(binary.getData()) : binary.getData();
                    }

                    if (valueFromDb.getClass().isArray()) {
                        List lst = new ArrayList();

                        //a real array!
                        if (valueFromDb.getClass().getComponentType().isPrimitive()) {
                            if (valueFromDb.getClass().getComponentType().equals(int.class)) {
                                lst = Arrays.asList(ArrayUtils.toObject((int[]) valueFromDb));
                            } else if (valueFromDb.getClass().getComponentType().equals(double.class)) {
                                lst = Arrays.asList(ArrayUtils.toObject(((double[]) valueFromDb)));
                            } else if (valueFromDb.getClass().getComponentType().equals(float.class)) {
                                lst = Arrays.asList(ArrayUtils.toObject(((float[]) valueFromDb)));
                            } else if (valueFromDb.getClass().getComponentType().equals(boolean.class)) {
                                lst = Arrays.asList(ArrayUtils.toObject(((boolean[]) valueFromDb)));
                            } else if (valueFromDb.getClass().getComponentType().equals(byte.class)) {
                                lst = Arrays.asList(ArrayUtils.toObject(((byte[]) valueFromDb)));
                            } else if (valueFromDb.getClass().getComponentType().equals(char.class)) {
                                lst = Arrays.asList(ArrayUtils.toObject(((char[]) valueFromDb)));
                            } else if (valueFromDb.getClass().getComponentType().equals(long.class)) {
                                lst = Arrays.asList(ArrayUtils.toObject(((long[]) valueFromDb)));
                            }
                        } else {
                            Collections.addAll(lst, (Object[]) valueFromDb);
                        }

                        collection = lst;
                    } else {
                        collection = (List<?>) valueFromDb;
                    }

                    value = fillCollection(fld.getAnnotation(Reference.class), fldType, fld.getGenericType(), collection);
                } else {
                    Class<?> superclass = fldType.getSuperclass();

                    if (fldType.isEnum()) {
                        value = deserializeEnumValue(fldType, valueFromDb, f);
                    } else if (superclass != null && superclass.isEnum()) {
                        value = deserializeEnumValue(superclass, valueFromDb, f);
                    } else if (valueFromDb instanceof ObjectId && !fldType.equals(ObjectId.class)) {
                        if (fldType.equals(MorphiumId.class)) {
                            if (valueFromDb instanceof ObjectId) {
                                value = new MorphiumId(((ObjectId) valueFromDb).toHexString());
                            } else if (valueFromDb instanceof String) {
                                value = new MorphiumId((String) valueFromDb);
                            } else {
                                log.error("Could not deserialize Value from DB of type " + valueFromDb.getClass().getName() + " and set it to morphiumId");
                            }
                        } else {
                            //assuming object
                            value = new MorphiumId(((ObjectId) valueFromDb).toByteArray());
                        }
                    } else if (Serializable.class.isAssignableFrom(fldType) && (!mongoTypes.contains(fldType) || fldType == Binary.class) && (valueFromDb instanceof Map)) {
                        value = deserialize(BinarySerializedObject.class, (Map) valueFromDb);
                    } else {
                        value = valueFromDb;
                    }
                }

                setNamedField(ret, sink, value, f);
                } catch (Exception e) {
                    throw fieldFailure(cls, f, stored, e);
                }
            }

            if (entity != null) {
                flds = annotationHelper.getFields(cls, Id.class);

                if (flds.isEmpty()) {
                    throw new RuntimeException("Error - class does not have an ID field!");
                }

                Field field = annotationHelper.getField(cls, flds.get(0));
                Class<?> fieldType = field.getType();
                Object idValue = objectMap.get("_id");

                try {

                MorphiumTypeMapper idMapper = fieldType.equals(ObjectId.class) ? customMappers.get(ObjectId.class) : null;

                if (fieldType.equals(ObjectId.class)) {
                    // #581: a mapper of the application reads what it has written, otherwise an id that 6.x wrote as a blob is read
                    idValue = idMapper == null || idValue == null ? fromObjectIdBlob(idValue) : idMapper.unmarshall(idValue);
                }

                if (idValue != null) { // Embedded entitiy?
                    Class<?> idValueClass = idValue.getClass();

                    if (idValueClass.equals(fieldType) || fieldType.isAssignableFrom(idValueClass)) {
                        setField(ret, sink, field, idValue);
                    } else if (idValue instanceof Map && annotationHelper.isAnnotationPresentInHierarchy(fieldType, Embedded.class)) {
                        // MOR-273: an @Embedded id (class or record) is a document
                        setField(ret, sink, field, deserialize(fieldType, (Map<String, Object>) idValue));
                    } else if (idValue instanceof MongoTimestamp || idValue instanceof Binary || fieldType.equals(Binary.class) && idValue instanceof byte[]
                                   || fieldType.equals(ObjectId.class)) {
                        // for an ObjectId: converts a MorphiumId and refuses everything else, a hex String too (#581)
                        setField(ret, sink, field, AnnotationAndReflectionHelper.convertType(idValue, "_id", fieldType));
                    } else if (fieldType.equals(String.class) && idValueClass.equals(MorphiumId.class)) {
                        log.warn("ID type missmatch - field is string but got objectId from mongo - converting");
                        setField(ret, sink, field, idValue.toString());
                    } else if (fieldType.equals(MorphiumId.class) && idValueClass.equals(ObjectId.class)) {
                        setField(ret, sink, field, new MorphiumId(((ObjectId) idValue).toByteArray()));
                    } else if (fieldType.equals(MorphiumId.class) && idValueClass.equals(String.class)) {
                        // log.warn("ID type missmatch - field is objectId but got string from db - trying conversion");
                        setField(ret, sink, field, new MorphiumId((String) idValue));
                    } else if (fieldType.equals(UUID.class) && idValueClass.equals(byte[].class)) {
                        // Convert Java Legacy UUID from byte array to object
                        ByteBuffer bb = ByteBuffer.wrap((byte[]) idValue);
                        setField(ret, sink, field, new UUID(bb.getLong(), bb.getLong()));
                        // The following cases are more commen with Aggregation
                    } else if (fieldType.equals(int.class) && idValueClass.equals(Integer.class)) {
                        setField(ret, sink, field, (Integer) idValue);
                    } else if (fieldType.equals(long.class) && idValueClass.equals(Long.class)) {
                        setField(ret, sink, field, (Long) idValue);
                    } else if (fieldType.equals(double.class) && idValueClass.equals(Double.class)) {
                        setField(ret, sink, field, (Double) idValue);
                    } else if (fieldType.equals(float.class) && idValueClass.equals(Float.class)) {
                        setField(ret, sink, field, (Float) idValue);
                    } else if (fieldType.equals(boolean.class) && idValueClass.equals(Boolean.class)) {
                        setField(ret, sink, field, (Boolean) idValue);
                    } else {
                        log.error("ID type missmatch");
                        throw new ValueFreeRefusal("ID type missmatch. Field in '" + ret.getClass().toString() + "' is '" + fieldType + "' but we got '" + idValueClass + "' from Mongo!");
                    }
                }
                } catch (Exception e) {
                    throw fieldFailure(cls, "_id", objectMap.get("_id"), e);
                }
            }

            if (ret instanceof BinarySerializedObject) {
                BinarySerializedObject bso = (BinarySerializedObject) ret;
                return (T) readSerialized(bso.getB64Data());
            }

            if (sink != null) {
                return (T) buildRecord(cls, sink);
            }

            return (T) ret;
        } catch (Exception e) {
            throw MorphiumException.unchecked(e);
        }

        //recursively fill class
    }

    /** {@code List<byte[]>} and the like, or {@code byte[][]} */
    private static boolean isContainerOfByteArrays(Type type) {
        return type == byte[][].class || type instanceof ParameterizedType p && p.getActualTypeArguments()[0] == byte[].class;
    }

    /** sets a field of the object that is deserialized; for a record the value is collected in {@code sink} (MOR-035) */
    private void setField(Object target, Map<String, Object> sink, Field fld, Object value) throws IllegalAccessException {
        if (sink != null) {
            sink.put(fld.getName(), value);
        } else {
            fld.set(target, value);
        }
    }

    private void setNamedField(Object target, Map<String, Object> sink, Object value, String field) {
        if (sink == null) {
            annotationHelper.setValue(target, value, field);
            return;
        }

        Field fld = annotationHelper.getField(target.getClass(), field);
        sink.put(fld.getName(), value != null && !fld.getType().isInstance(value) && !(value instanceof Number && NumberRead.isPlainNumber(fld.getType())) && (value instanceof MongoTimestamp || !fld.getType().isPrimitive()) ? annotationHelper.convertType(value, field, fld.getType()) : value);
    }

    /** the record from the collected component values: the canonical constructor, a missing component is null or the zero of its primitive type */
    private Object buildRecord(Class<?> cls, Map<String, Object> values) throws ReflectiveOperationException {
        java.lang.reflect.RecordComponent[] components = cls.getRecordComponents();
        Class<?>[] types = new Class<?>[components.length];
        Object[] args = new Object[components.length];

        for (int i = 0; i < components.length; i++) {
            Class<?> type = components[i].getType();
            types[i] = type;
            Object value = values.get(components[i].getName());

            if (value == null && type.isPrimitive()) {
                value = type == boolean.class ? (Object) Boolean.FALSE : type == char.class ? (Object) (char) 0 : (Object) 0;
            }

            if (value instanceof Number num && NumberRead.isPlainNumber(type)) {
                try {
                    value = NumberRead.toField(num, type);
                } catch (IllegalArgumentException e) {
                    throw fieldFailure(cls, components[i].getName(), num, e);
                }
            }

            args[i] = value;
        }

        Constructor<?> canonical = cls.getDeclaredConstructor(types);
        canonical.setAccessible(true);
        return canonical.newInstance(args);
    }

    public Object fillArray(Class<?> componentType, Collection<?> c) {
        Object arr = Array.newInstance(componentType, c.size());
        Class<?> boxedType = ClassUtils.primitiveToWrapper(componentType);

        // a timestamp is no Number: converted first, or the branches for numbers below would skip it
        if (c.stream().anyMatch(o -> o instanceof MongoTimestamp)) {
            c = c.stream().map(o -> o instanceof MongoTimestamp && !boxedType.isInstance(o) ? AnnotationAndReflectionHelper.convertType(o, "", boxedType) : o).toList();
        }

        if (int.class.equals(componentType) || Integer.class.equals(componentType)) {
            int i = 0;

            for (Object o : c) {
                if (o instanceof Integer) {
                    Array.set(arr, i++, o);
                } else if (o instanceof Number) {
                    Array.set(arr, i++, NumberRead.toField((Number) o, boxedType));
                }
            }
        } else if (long.class.equals(componentType) || Long.class.equals(componentType)) {
            int i = 0;

            for (Object o : c) {
                if (o instanceof Long) {
                    Array.set(arr, i++, o);
                } else if (o instanceof Number) {
                    Array.set(arr, i++, NumberRead.toField((Number) o, boxedType));
                }
            }
        } else if (float.class.equals(componentType) || Float.class.equals(componentType)) {
            int i = 0;

            for (Object o : c) {
                if (o instanceof Float) {
                    Array.set(arr, i++, o);
                } else if (o instanceof Number) {
                    Array.set(arr, i++, NumberRead.toField((Number) o, boxedType));
                }
            }
        } else if (double.class.equals(componentType) || Double.class.equals(componentType)) {
            int i = 0;

            for (Object o : c) {
                if (o instanceof Double) {
                    Array.set(arr, i++, o);
                } else if (o instanceof Number) {
                    Array.set(arr, i++, NumberRead.toField((Number) o, boxedType));
                }
            }
        } else if (byte.class.equals(componentType) || Byte.class.equals(componentType)) {
            int i = 0;

            for (Object o : c) {
                if (o instanceof Byte) {
                    Array.set(arr, i++, o);
                } else if (o instanceof Number) {
                    Array.set(arr, i++, NumberRead.toField((Number) o, boxedType));
                }
            }
        } else if (short.class.equals(componentType) || Short.class.equals(componentType)) {
            int i = 0;

            for (Object o : c) {
                if (o instanceof Short) {
                    Array.set(arr, i++, o);
                } else if (o instanceof Number) {
                    Array.set(arr, i++, NumberRead.toField((Number) o, boxedType));
                }
            }
        } else if (boolean.class.equals(componentType) || Boolean.class.equals(componentType)) {
            int i = 0;

            for (Object o : c) {
                if (o instanceof Boolean) {
                    Array.set(arr, i++, o);
                } else if (o instanceof Number) {
                    Array.set(arr, i++, ((Number) o).intValue() != 0);
                } else {
                    Array.set(arr, i++, Boolean.valueOf(o.toString()));
                }
            }
        } else {
            int i = 0;

            for (Object o : c) {
                Array.set(arr, i++, o);
            }
        }

        return arr;
    }

    public Map<String, Object> deserializeMap(Map<String, Object> dbObject) {
        Map<String, Object> retMap = new HashMap<>(dbObject);

        if (dbObject != null) {
            for (Entry<String, Object> entry : dbObject.entrySet()) {
                retMap.put(entry.getKey(), unmarshallInternal(entry.getValue()));
            }
        } else {
            retMap = null;
        }

        return retMap;
    }

    /**
     * Detects the wrapper shape {@code {"value": scalar}} that {@link #serialize(Object)}
     * produces for custom-mapped types whose {@code marshall()} returns a bare scalar instead
     * of a Map (#334). Only the key {@code value} — plus an optional
     * {@code class_name}/{@code className} — qualifies. Any other key means this is regular
     * document data that merely contains a field named {@code value} and must not be unwrapped.
     */
    private static boolean isScalarValueWrapper(Map<String, Object> map) {
        if (!map.containsKey("value")) {
            return false;
        }

        for (String key : map.keySet()) {
            if (!"value".equals(key) && !"class_name".equals(key) && !"className".equals(key)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Unwraps a scalar wrapper (see {@link #isScalarValueWrapper(Map)}) and hands the bare
     * scalar to the custom mapper. If the wrapper carries a class_name, the map could also be
     * the legitimate output of a Map-returning custom mapper that happens to marshall to
     * {@code {"value": ...}} (serialize() appends class_name to Map results) — so the whole
     * map is offered to the mapper first and the unwrapped scalar is only used as fallback.
     */
    @SuppressWarnings("unchecked")
    private Object unmarshallScalarWrapper(MorphiumTypeMapper mapper, Map<String, Object> wrapper) {
        if (wrapper.containsKey("class_name") || wrapper.containsKey("className")) {
            try {
                return mapper.unmarshall(wrapper);
            } catch (RuntimeException e) {
                // The mapper could not take the whole map, so this is the scalar wrapper shape
                // after all. Logged because the same catch would swallow a genuine mapper error
                // on corrupt data, and that would otherwise surface far from its cause.
                log.debug("Custom mapper rejected the wrapper map ({}), falling back to the wrapped scalar", e.getClass().getSimpleName());
                return mapper.unmarshall(wrapper.get("value"));
            }
        }

        // no class_name: serialize() only ever writes this shape for scalar-returning mappers
        return mapper.unmarshall(wrapper.get("value"));
    }

    /**
     * A Java serialization blob ({@code {_b64data: ...}}): neither the legacy form of a mapper nor the
     * value wrapper. As a container element it keeps the path it always had (MOR-134), which ends in
     * {@link #unmarshallInternal(Object)}: there the blob of a {@code Short} is read (MOR-173), every
     * other blob only while Java serialization is switched on.
     */
    private static boolean isSerializationBlob(Map<String, Object> map) {
        return map.containsKey("_b64data") || map.containsKey("b64Data");
    }

    /**
     * Reads a container element that is a Map without class_name through the custom mapper of the
     * declared element type (MOR-134). {@link #deserialize(Class, Map)} prefers the mapper. A mapper
     * that answers null leaves null at that position; a mapper that cannot read the map makes the
     * read fail, as for a field of that type.
     */
    private Object unmarshallLegacyElement(Class<?> elementClass, Map<String, Object> val, String position) {
        Class<?> type = ClassUtils.primitiveToWrapper(elementClass);

        try {
            return deserialize(type, val);
        } catch (RuntimeException e) {
            throw new ElementReadException(position, type, val, e);
        }
    }

    /**
     * The fallback for a scalar container element that the type conversion could not turn into the
     * declared element type (MOR-134): when that type has a custom mapper, the mapper reads the
     * value (a Long for a LocalDate, a Double for a BigDecimal). Only a fallback, so that every
     * value the conversion reads keeps its result. Without a mapper, and for a Map (an element
     * with a class_name of another type), the value stays as it is.
     *
     * @param original     the element as it came from the driver
     * @param unmarshalled the same element after {@link #unmarshallInternal(Object)}
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private Object unmarshallScalarElement(Class<?> elementClass, Object original, Object unmarshalled, String position) {
        if (original instanceof Map) {
            return unmarshalled;
        }

        Class<?> type = ClassUtils.primitiveToWrapper(elementClass);
        MorphiumTypeMapper mapper = customMappers.get(type);

        if (mapper == null) {
            return unmarshalled;
        }

        try {
            return mapper.unmarshall(unmarshalled);
        } catch (RuntimeException e) {
            throw new ElementReadException(position, type, unmarshalled, e);
        }
    }

    /**
     * MOR-173: a number in a container of {@code Short} is read by {@link ShortMapper}, which refuses a number that is no short (70000, 1.5) as it does for a field. The
     * type conversion would wrap it around. A mapper that was registered instead of the built-in one is not asked: the conversion reads the number as before. The number
     * may be the element itself or what a document at that position was read as (a blob of another numeric class, an element with {@code class_name}).
     */
    private boolean readByShortMapper(Class<?> elementClass, Object value) {
        return value instanceof Number && !(value instanceof Short) && elementClass != null && Short.class.equals(ClassUtils.primitiveToWrapper(elementClass))
            && customMappers.get(Short.class) instanceof ShortMapper;
    }

    /** The number of {@link #readByShortMapper(Class, Object)} as a {@code Short}; a number that is no short is refused with the position of the element. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private Object readShortElement(Object number, String position) {
        MorphiumTypeMapper mapper = customMappers.get(Short.class);

        try {
            return mapper.unmarshall(number);
        } catch (RuntimeException e) {
            throw new ElementReadException(position, Short.class, number, e);
        }
    }

    private static boolean isNumberToConvert(Class<?> elementClass, Object value) {
        return (value instanceof Number || value instanceof MongoTimestamp) && elementClass != null && !elementClass.isInstance(value) && NumberRead.isPlainNumber(elementClass);
    }

    /** a number in a container of a plain numeric type; one that does not fit is refused with the position of the element (#589) */
    private Object readNumberElement(Class<?> elementClass, Object value, String position) {
        try {
            return AnnotationAndReflectionHelper.convertType(value, "", elementClass);
        } catch (IllegalArgumentException e) {
            throw new ElementReadException(position, ClassUtils.primitiveToWrapper(elementClass), value, e);
        }
    }

    /**
     * A container element that the custom mapper of its declared type could not read (MOR-134).
     * It is raised where the element is read and collects the position on the way out (the index
     * in a list, the key in a map); the field read turns it into the message a field of a
     * custom-mapped type gets. It neither holds nor names the value.
     */
    private static final class ElementReadException extends MorphiumException {
        private static final long serialVersionUID = 1L;
        private final String position;
        private final transient Class<?> elementClass;
        private final String storedType;

        ElementReadException(String position, Class<?> elementClass, Object value, Throwable cause) {
            this(position, elementClass, typeName(value), sanitized(cause));
        }

        private ElementReadException(String position, Class<?> elementClass, String storedType, Throwable cause) {
            super("Deserialization failed for element " + position + " (element type " + elementClass.getName()
                + "): " + problem(elementClass, storedType), cause);
            this.position = position;
            this.elementClass = elementClass;
            this.storedType = storedType;
        }

        /** The same failure, seen from the container that holds the failing container at {@code outerPosition}. */
        ElementReadException inside(String outerPosition) {
            return new ElementReadException(outerPosition + position, elementClass, storedType, getCause());
        }

        private static String problem(Class<?> elementClass, String storedType) {
            // a plain number is refused by the type conversion, everything else by a mapper
            return (NumberRead.isPlainNumber(elementClass) && elementClass != Short.class ? "cannot read a value" : "custom mapper could not unmarshall value")
                + " of type " + storedType;
        }
    }

    private static String typeName(Object value) {
        return value == null ? "null" : value.getClass().getSimpleName();
    }

    /** the failure of the custom mapper of a field, on its way to {@link #fieldFailure} */
    private static final class MapperFailure extends MorphiumException {
        private static final long serialVersionUID = 1L;
        private final transient Class<?> fieldType;
        private final String storedType;

        MapperFailure(Class<?> fieldType, Object value, Exception cause) {
            super("custom mapper failed", cause);
            this.fieldType = fieldType;
            this.storedType = typeName(value);
        }
    }

    /**
     * What is left of the cause of a read failure: its class and its stack trace. Messages of the JDK and of mappers quote the value they could not read.
     * An exception that this class raised itself (a nested document) has no value in it and is kept.
     */
    private static final class SanitizedCause extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private transient Throwable owner;
        /** the message is the one of a refusal that names no value, so the message of the read failure repeats it */
        private boolean describes;

        SanitizedCause(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private static boolean isReadFailure(Throwable t) {
        return t.getCause() instanceof SanitizedCause c && c.owner == t;
    }

    private static SanitizedCause sanitized(Throwable t) {
        if (t instanceof SanitizedCause done) {
            return done;
        }

        if (isReadFailure(t)) {
            return new SanitizedCause("in a nested document", t);
        }

        boolean describes = t instanceof ValueFreeRefusal;
        SanitizedCause copy = new SanitizedCause(describes ? t.getMessage() : t.getClass().getName(), t.getCause() == null || t.getCause() == t ? null : sanitized(t.getCause()));
        copy.describes = describes;
        copy.setStackTrace(t.getStackTrace());
        return copy;
    }

    private static String detail(SanitizedCause cause) {
        if (cause.describes) {
            return ": " + cause.getMessage();
        }

        // a nested document: what its read said names the inner class and field
        return cause.getCause() != null && isReadFailure(cause.getCause()) ? ": " + cause.getCause().getMessage() : "";
    }

    /**
     * MOR-186: the failure of the read of one field, with the entity class, the field and the type of what is stored, never the value. A failure of a mapper stays a
     * {@code RuntimeException}, every other one is an {@code AnnotationAndReflectionException}. A driver error (the load of a reference) and a veto go through as
     * they are.
     */
    private RuntimeException fieldFailure(Class<?> cls, String field, Object stored, Exception e) {
        if (e instanceof MorphiumDriverException || e instanceof MorphiumAccessVetoException || e instanceof EncryptedValues.MissingKey) {
            return (RuntimeException) e;
        }

        String message;
        SanitizedCause cause;
        RuntimeException failure;

        if (e instanceof ElementReadException element) {
            cause = sanitized(element.getCause());
            message = "Deserialization failed for field '" + field + "' element " + element.position + " (element type " + element.elementClass.getName()
                + ") of " + cls.getName() + ": " + ElementReadException.problem(element.elementClass, element.storedType) + detail(cause);
            failure = new RuntimeException(message, cause);
        } else if (e instanceof MapperFailure mapper) {
            cause = sanitized(mapper.getCause());
            message = "Deserialization failed for field '" + field + "' (type " + mapper.fieldType.getName() + ") of " + cls.getName()
                + ": custom mapper could not unmarshall value of type " + mapper.storedType + detail(cause);
            failure = new RuntimeException(message, cause);
        } else {
            cause = sanitized(e);
            Field declared = annotationHelper.getField(cls, field);
            message = "could not set field " + field + ": cannot read field '" + (declared == null ? field : declared.getName()) + "' of " + cls.getName() + " from a stored " + typeName(stored) + detail(cause);
            failure = AnnotationAndReflectionHelper.readFailure(message, cause);
        }

        // a cause that is kept from an inner read is wrapped by sanitized(), so the owner is always this failure
        if (cause.owner != null) {
            SanitizedCause again = new SanitizedCause(cause.getMessage(), cause.getCause());
            again.describes = cause.describes;
            again.setStackTrace(cause.getStackTrace());
            cause = again;
        }

        cause.owner = failure;
        return failure;
    }

    private Object unmarshallInternal(Object val) {
        // #581: as the driver returns a stored ObjectId: the MorphiumId, which the caller converts to the declared type
        if (fromObjectIdBlob(val) instanceof ObjectId id) {
            return new MorphiumId(id.toByteArray());
        }

        if (val instanceof Map) {
            Map<String, Object> mapVal = (Map<String, Object>) val;
            String cn = (String) mapVal.get("class_name");

            if (cn == null) {
                cn = (String) mapVal.get("className");
            }

            if (cn != null) {
                //Entity to map!
                try {
                    Class ecls = classFromDocument(cn);
                    Object obj = deserialize(ecls, mapVal);

                    if (obj != null) {
                        return obj;
                    }
                } catch (ClassNotFoundException e) {
                    throw new MorphiumException(e);
                }
            } else {
                String d = (String) mapVal.get("_b64data");

                if (d == null) {
                    d = (String) mapVal.get("b64Data");
                }

                if (d != null) {
                    // MOR-173: 6.x wrote a Short in a container as this blob. It is read as for a field (MOR-150), also while Java serialization is switched off,
                    // and by a filter that lets only a Short through. Switched on, the blob takes the path it always took. The declared type of the container
                    // is not known here: in a List<Byte> or a List<Integer> the Short is converted like any number, where the blob was refused before (accepted).
                    if (!objectSerializationEnabled() && isShortBlob(d)) {
                        return SHORT_BLOB_READER.unmarshall(mapVal);
                    }

                    try {
                        return readSerialized(d);
                    } catch (IOException | ClassNotFoundException e) {
                        throw new MorphiumException(e);
                    }
                } else {
                    // maybe a normal map --> recurse
                    return deserializeMap(mapVal);
                }
            }
        } else if (val instanceof ObjectId) {
            val = new MorphiumId(((ObjectId) val).toByteArray());
        } else if (val instanceof List) {
            List<Object> lst = (List<Object>) val;
            return deserializeList(lst);
        }

        return val;
    }

    public List deserializeList(List<Object> lst) {
        return lst.stream().map(this::unmarshallInternal).collect(Collectors.toList());
    }

    @SuppressWarnings({"unchecked", "ConstantConditions"})
    private void fillCollection(Reference ref, Type listType, Class elementClass, Type elementType, List<?> fromDB, Collection toFillIn) {
        if (ref != null) {
            for (Object obj : fromDB) {
                if (obj == null) {
                    toFillIn.add(null);
                    continue;
                }

                MorphiumReference r = deserialize(MorphiumReference.class, (Map<String, Object>) obj);
                Class type;

                try {
                    type = classFromDocument(r.getClassName());
                } catch (ClassNotFoundException e) {
                    throw new MorphiumException(e);
                }

                if (r.getCollectionName() == null) {
                    r.setCollectionName(getCollectionName(type));
                }

                if (ref.lazyLoading()) {
                    if (r.getId() instanceof String && morphium.getARHelper().getIdField(type).getType().equals(MorphiumId.class)) {
                        r.setId(new MorphiumId(r.getId().toString()));
                    }

                    toFillIn.add(morphium.createLazyLoadedEntity(type, r.getId(), r.getCollectionName()));
                } else {
                    toFillIn.add(findByIdOrLazyOnCycle(type, r.getId(), r.getCollectionName()));
                }
            }

            return;
        }

        int index = -1;

        for (Object val : new ArrayList<>(fromDB)) {
            index++;

            if (val instanceof Map) {
                //Override type if className is specified - needed for polymoprh lists etc.
                if (((Map<String, Object>) val).containsKey("class_name") || ((Map<String, Object>) val).containsKey("className")) {
                    //Entity to map!
                    String cn = (String)((Map<String, Object>) val).get("class_name");

                    if (cn == null) {
                        cn = (String)((Map<String, Object>) val).get("className");
                    }

                    try {
                        Class ecls = classFromDocument(cn);
                        Object um = deserialize(ecls, (Map<String, Object>) val);

                        if (um != null) {
                            // MOR-173: a number out of a document is a Short in a container of Short, as a number at that position is
                            toFillIn.add(readByShortMapper(elementClass, um) ? readShortElement(um, "[" + index + "]") : um);
                        }
                    } catch (ClassNotFoundException e) {
                        throw new IllegalArgumentException("Could not find class", e);
                    }

                    continue;
                }

                // #334: legacy scalar wrapper {"value": x} — written for container elements of
                // custom-mapped types whose marshall() returns a bare scalar. Unwrap it back to
                // the declared element type. Read side only — the write format stays unchanged.
                if (elementClass != null) {
                    MorphiumTypeMapper elementMapper = customMappers.get(ClassUtils.primitiveToWrapper(elementClass));

                    if (elementMapper != null && isScalarValueWrapper((Map<String, Object>) val)) {
                        toFillIn.add(unmarshallScalarWrapper(elementMapper, (Map<String, Object>) val));
                        continue;
                    }

                    // MOR-134: the legacy form of a custom-mapped type without class_name (what a raw
                    // command or a $push of 6.x left behind) is read by the mapper of the declared
                    // element type, as a field of that type is
                    if (elementMapper != null && !isSerializationBlob((Map<String, Object>) val)) {
                        toFillIn.add(unmarshallLegacyElement(elementClass, (Map<String, Object>) val, "[" + index + "]"));
                        continue;
                    }
                }

                if (listType != null) {
                    //have a list of something
                    if (Map.class.isAssignableFrom(elementClass)) {
                        // that is an actual map!
                        try {
                            toFillIn.add(fillMap((ParameterizedType) elementType, (Map<String, Object>) val));
                        } catch (ElementReadException e) {
                            throw e.inside("[" + index + "]");
                        }

                        continue;
                    } else {
                        Entity entity = annotationHelper.getAnnotationFromHierarchy(elementClass, Entity.class); //(Entity) sc.getAnnotation(Entity.class);
                        Embedded embedded = annotationHelper.getAnnotationFromHierarchy(elementClass, Embedded.class);//(Embedded) sc.getAnnotation(Embedded.class);

                        if (entity != null || embedded != null) {
                            toFillIn.add(deserialize(elementClass, (Map<String, Object>) val));
                            continue;
                        }
                    }
                } else {
                    log.warn("Cannot de-reference to unknown collection type - trying object instead");
                    toFillIn.add(val);
                    continue;
                }
            } else if (val instanceof List) {
                try {
                    toFillIn.add(fillCollection(null, elementClass, elementType, (List<?>) val));
                } catch (ElementReadException e) {
                    throw e.inside("[" + index + "]");
                }

                continue;
            }

            Object unmarshalled = unmarshallInternal(val);
            elementClass = ClassUtils.primitiveToWrapper(elementClass);

            if ((unmarshalled instanceof String || unmarshalled instanceof Number) && elementClass != null && elementClass.isEnum()) {
                unmarshalled = deserializeEnumValue(elementClass, unmarshalled, null);
            } else if (readByShortMapper(elementClass, unmarshalled)) {
                unmarshalled = readShortElement(unmarshalled, "[" + index + "]");
            } else if (isNumberToConvert(elementClass, unmarshalled)) {
                // #589: not through the fallback below, which would keep the unconverted value in the container
                unmarshalled = readNumberElement(elementClass, unmarshalled, "[" + index + "]");
            } else if (unmarshalled != null && elementClass != null && !elementClass.isAssignableFrom(unmarshalled.getClass())) {
                try {
                    unmarshalled = AnnotationAndReflectionHelper.convertType(unmarshalled, "", elementClass);
                } catch (Exception e) {
                    // MOR-134: the conversion does not know the scalar; the mapper of the declared element type may
                    unmarshalled = unmarshallScalarElement(elementClass, val, unmarshalled, "[" + index + "]");
                }
            }

            toFillIn.add(unmarshalled);
        }
    }

    public Object fillCollection(Reference ref, Class<?> collectionClass, Type collectionType, List<?> fromDb) {
        if (collectionClass == null) {
            collectionClass = Object.class;
        }

        if (collectionType == null) {
            collectionType = Object.class;
        }

        Class elementClass = null;
        Type elementType = null;

        if (collectionType instanceof ParameterizedType) {
            elementClass = getElementClass((ParameterizedType) collectionType);
            elementType = getElementType((ParameterizedType) collectionType);
        } else if (collectionType instanceof GenericArrayType) {
            elementType = ((GenericArrayType) collectionType).getGenericComponentType();

            if (elementType instanceof Class) {
                elementClass = (Class) elementType;
            } else if (elementType instanceof ParameterizedType) {
                Type rawType = ((ParameterizedType) elementType).getRawType();

                if (rawType instanceof Class) {
                    elementClass = (Class) rawType;
                }
            }
        }

        Class<?> componentType = collectionClass.getComponentType();

        if (componentType != null && elementClass == null) {
            elementClass = componentType;
        }

        if (elementClass == null) {
            elementClass = Object.class;
        }

        Collection innerCollection = null;

        if (List.class.isAssignableFrom(collectionClass)) {
            innerCollection = new ArrayList(fromDb.size());
        } else if (Enum.class.isAssignableFrom(elementClass) && Collection.class.isAssignableFrom(collectionClass)) {
            innerCollection = EnumSet.noneOf(elementClass);
        } else if (Set.class.isAssignableFrom(collectionClass)) {
            innerCollection = new LinkedHashSet<>();
        } else {
            innerCollection = new ArrayList(fromDb.size());
        }

        fillCollection(ref, collectionType, elementClass, elementType, fromDb, innerCollection);

        if (componentType != null) {
            return fillArray(componentType, innerCollection);
        } else {
            return innerCollection;
        }
    }

    public static Type getElementType(ParameterizedType parameterizedType) {
        Type[] actualTypeArguments = parameterizedType.getActualTypeArguments();

        if (actualTypeArguments != null && actualTypeArguments.length > 0) {
            return actualTypeArguments[actualTypeArguments.length - 1];
        }

        return null;
    }

    private Class getElementClass(ParameterizedType parameterizedType) {
        Type[] parameters = parameterizedType.getActualTypeArguments();
        Type relevantParameter = parameters[parameters.length - 1];

        if (relevantParameter instanceof Class) {
            return (Class) relevantParameter;
        }

        if (relevantParameter instanceof ParameterizedType) {
            ParameterizedType parameterType = (ParameterizedType) relevantParameter;

            if (parameterType.getRawType() instanceof Class) {
                return (Class) parameterType.getRawType();
            } else {
                try {
                    return annotationHelper.getClassForTypeId(parameterType.getTypeName());
                } catch (ClassNotFoundException e) {
                    log.error("Could not determin class for type " + parameterType.getRawType().getTypeName());
                    return Object.class;
                }
            }
        } else if (relevantParameter instanceof WildcardType) {
            return ((WildcardType) relevantParameter).getClass();
        } else {
            log.error("Could not determin type of element!");
            return Object.class;
        }
    }

    private Class getKeyClass(ParameterizedType parameterizedType) {
        Type[] parameters = parameterizedType.getActualTypeArguments();
        Type relevantParameter = parameters[0];

        if (relevantParameter instanceof Class) {
            return (Class) relevantParameter;
        }

        if (relevantParameter instanceof ParameterizedType) {
            ParameterizedType parameterType = (ParameterizedType) relevantParameter;

            if (parameterType.getRawType() instanceof Class) {
                return (Class) parameterType.getRawType();
            } else {
                try {
                    return annotationHelper.getClassForTypeId(parameterType.getTypeName());
                } catch (ClassNotFoundException e) {
                    log.error("Could not determin class for type " + parameterType.getRawType().getTypeName());
                    return Object.class;
                }
            }
        } else if (relevantParameter instanceof WildcardType) {
            return ((WildcardType) relevantParameter).getClass();
        } else {
            log.error("Could not determin type of key!");
            return Object.class;
        }
    }

    @SuppressWarnings("CastCanBeRemovedNarrowingVariableType")
    protected Map fillMap(Type mapType, Map<String, Object> fromDB) {
        boolean useEnumMap = false;
        Class<?> keyClass = null;

        if (mapType instanceof ParameterizedType) {
            ParameterizedType genericType = (ParameterizedType) mapType;
            keyClass = getKeyClass(genericType);

            if (EnumMap.class.isAssignableFrom((Class<?>) genericType.getRawType())) {
                useEnumMap = true;
            } else {
                if (Enum.class.isAssignableFrom(keyClass)) {
                    useEnumMap = true;
                }
            }
        }

        Map toFill;

        if (useEnumMap) {
            toFill = new EnumMap<>((Class <? extends Enum > ) keyClass);
        } else {
            toFill = new HashMap();
        }

        if (fromDB != null && !fromDB.isEmpty()) {
            fillMap(mapType, fromDB, toFill);
        }

        return toFill;
    }

    @SuppressWarnings({"unchecked", "ConstantConditions"})
    protected void fillMap(Type mapType, Map<String, Object> fromDB, Map toFillIn) {
        Class keyClass = null;
        Class elementClass = null;
        Type elementType = null;

        if (mapType instanceof ParameterizedType) {
            keyClass = getKeyClass((ParameterizedType) mapType);
            elementClass = getElementClass((ParameterizedType) mapType);
            elementType = getElementType((ParameterizedType) mapType);
        }

        Method convertMethod = null;

        if (keyClass != null && !String.class.equals(keyClass)) {
            convertMethod = AnnotationAndReflectionHelper.getConvertMethod(keyClass);
        }

        for (Entry<String, Object> entry : fromDB.entrySet()) {
            String stringKey = entry.getKey();
            Object key = stringKey;

            if (convertMethod != null) {
                try {
                    key = convertMethod.invoke(null, stringKey);
                } catch (ReflectiveOperationException | RuntimeException e) {
                    log.error("Could not convert " + stringKey + " to key type " + keyClass, e);
                    continue;
                }
            }

            Object val = entry.getValue();

            if (val instanceof Map) {
                // #334: legacy scalar wrapper {"value": x} for custom-mapped value types — unwrap
                // back to the declared value type. Wrappers carrying a class_name are left to
                // unmarshallInternal below, which resolves the mapper via the class_name.
                if (elementClass != null && !((Map<String, Object>) val).containsKey("class_name") && !((Map<String, Object>) val).containsKey("className")) {
                    MorphiumTypeMapper valueMapper = customMappers.get(ClassUtils.primitiveToWrapper(elementClass));

                    if (valueMapper != null && isScalarValueWrapper((Map<String, Object>) val)) {
                        toFillIn.put(key, unmarshallScalarWrapper(valueMapper, (Map<String, Object>) val));
                        continue;
                    }

                    // MOR-134: the legacy form without class_name is read by the mapper of the declared value type
                    if (valueMapper != null && !isSerializationBlob((Map<String, Object>) val)) {
                        toFillIn.put(key, unmarshallLegacyElement(elementClass, (Map<String, Object>) val, "['" + stringKey + "']"));
                        continue;
                    }
                }

                if (elementClass != null) {
                    //have a list of something
                    if (Map.class.isAssignableFrom(elementClass)) {
                        // this is an actual map
                        try {
                            toFillIn.put(key, fillMap(elementType, (Map<String, Object>) val));
                        } catch (ElementReadException e) {
                            throw e.inside("['" + stringKey + "']");
                        }

                        continue;
                    } else {
                        Entity entity = annotationHelper.getAnnotationFromHierarchy(elementClass, Entity.class); //(Entity) sc.getAnnotation(Entity.class);
                        Embedded embedded = annotationHelper.getAnnotationFromHierarchy(elementClass, Embedded.class);//(Embedded) sc.getAnnotation(Embedded.class);

                        if (entity != null || embedded != null) {
                            toFillIn.put(key, deserialize(elementClass, (Map<String, Object>) val));
                            continue;
                        }
                    }
                }
            } else if (val instanceof List) {
                //list in list
                try {
                    toFillIn.put(key, fillCollection(null, elementClass, elementType, (List<?>) val));
                } catch (ElementReadException e) {
                    throw e.inside("['" + stringKey + "']");
                }

                continue;
            }

            Object unmarshalled = unmarshallInternal(val);

            if ((unmarshalled instanceof String || unmarshalled instanceof Number) && elementClass != null && elementClass.isEnum()) {
                unmarshalled = deserializeEnumValue(elementClass, unmarshalled, null);
            } else if (readByShortMapper(elementClass, unmarshalled)) {
                unmarshalled = readShortElement(unmarshalled, "['" + stringKey + "']");
            } else if (isNumberToConvert(elementClass, unmarshalled)) {
                // #589: not through the fallback below, which would keep the unconverted value in the container
                unmarshalled = readNumberElement(elementClass, unmarshalled, "['" + stringKey + "']");
            } else if (unmarshalled != null && elementClass != null && !elementClass.isAssignableFrom(unmarshalled.getClass())) {
                try {
                    unmarshalled = AnnotationAndReflectionHelper.convertType(unmarshalled, "", elementClass);
                } catch (Exception e) {
                    Object converted = unmarshallScalarElement(elementClass, val, unmarshalled, "['" + stringKey + "']");

                    if (converted == unmarshalled) {
                        // the message of the exception quotes the value
                        log.warn("Could not convert a value of type {} to {}: {}", typeName(unmarshalled), elementClass.getName(), e.getClass().getSimpleName());
                    }

                    unmarshalled = converted;
                }
            }

            toFillIn.put(key, unmarshalled);
        }
    }

    @Override
    public Class<?> getClassForCollectionName(String collectionName) {
        return classByCollectionName.get(collectionName);
    }
}
