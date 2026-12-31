package de.caluga.morphium;

import java.util.stream.Collectors;
import org.bson.types.Binary;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.annotations.*;
import de.caluga.morphium.annotations.caching.AsyncWrites;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.annotations.lifecycle.Lifecycle;
import de.caluga.morphium.driver.MorphiumId;
import org.bson.types.ObjectId;
import io.github.classgraph.*;
import org.slf4j.Logger;

import java.lang.annotation.Annotation;
import java.lang.reflect.*;
import java.nio.ByteBuffer;
import java.text.SimpleDateFormat;
import java.time.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import static java.lang.String.format;
import static org.slf4j.LoggerFactory.getLogger;

/**
 * User: Stephan Bösebeck
 * Date: 07.03.13
 * Time: 11:10
 * <p>
 * This class will encapsulate all calls to the reflection API. Specially getting all the annotations from
 * entities is done here. For performance increase (and because the structure of the code usually does not
 * change during runtime) those results are being cached.
 * <p>
 * this class is ThreadSafe!
 */
@SuppressWarnings({"unchecked", "CatchMayIgnoreException", "DuplicateExpressions"})
public class AnnotationAndReflectionHelper {

    private final Logger logger = getLogger(AnnotationAndReflectionHelper.class);
    private final Map < Class<?>, Class<? >> realClassCache;
    private final Map < Class<?>, List<Field >> fieldListCache;
    private final ConcurrentHashMap < Class<?>, Map<Class<? extends Annotation >, Annotation >> annotationCache;
    private final Map < Class<?>, Map<String, String >> fieldNameCache;
    private static volatile ConcurrentHashMap<String, String> classNameByType;
    private static volatile Map<String, String> preRegisteredTypeIds;
    private Map<String, Field> fieldCache;
    /**
     * typeId (or FQCN) -> resolved Class. {@link #getClassForTypeId(String)} is called for
     * every embedded object carrying a {@code class_name} attribute during deserialization,
     * so the {@code Class.forName()} lookup must not run per call. Deliberately an instance
     * (not static) cache: helper instances are tied to one Morphium instance/classloader,
     * so hot-reload scenarios (Quarkus dev mode) get a fresh cache with the new helper.
     * Only successful lookups are cached — a ClassNotFoundException still propagates per call.
     */
    private final Map<String, Class<?>> typeIdClassCache = new ConcurrentHashMap<>();
    private Map<String, List<String>> fieldAnnotationListCache;
    private Map<Class<?>, Map < Class<? extends Annotation >, Method >> lifeCycleMethods;
    private Map < Class<?>, Boolean > hasAdditionalData;
    private boolean ccc;

    public AnnotationAndReflectionHelper(boolean convertCamelCase) {
        // getRealClass() writes this map on first use of a class, from any thread
        this(convertCamelCase, new ConcurrentHashMap<>());
    }

    public AnnotationAndReflectionHelper(boolean convertCamelCase, Map < Class<?>, Class<? >> realClassCache) {
        this.ccc = convertCamelCase;
        this.realClassCache = realClassCache;
        this.fieldListCache = new ConcurrentHashMap<>();
        this.fieldCache = new ConcurrentHashMap<>();
        this.fieldAnnotationListCache = new ConcurrentHashMap<>();
        this.lifeCycleMethods = new ConcurrentHashMap<>();
        this.hasAdditionalData = new ConcurrentHashMap<>();
        this.annotationCache = new ConcurrentHashMap<>();
        this.fieldNameCache = new ConcurrentHashMap<>();

        if (classNameByType == null) {
            synchronized (AnnotationAndReflectionHelper.class) {
                if (classNameByType == null) {
                    ConcurrentHashMap<String, String> tmp = new ConcurrentHashMap<>();
                    init(tmp);
                    classNameByType = tmp; // volatile write AFTER population
                }
            }
        }
    }

    public void disableConvertCamelCase(boolean flag) {
        ccc = flag;
    }
    public boolean isConvertCamelcase() {
        return ccc;
    }
    public void enableConvertCamelCase() {
        ccc = true;
    }
    public void disableConvertCamelCase() {
        ccc = false;
    }
    /**
     * Pre-register entity type IDs so that the ClassGraph classpath scan can be skipped.
     * Framework integrations (Quarkus, Spring Boot) call this before creating any Morphium instance.
     * If the map is non-empty when the first AnnotationAndReflectionHelper is created,
     * the ClassGraph scan is skipped entirely.
     *
     * @param typeIds map of typeId (or FQCN) to fully-qualified class name
     */
    public static void registerTypeIds(Map<String, String> typeIds) {
        preRegisteredTypeIds = typeIds;
    }

    /**
     * Resets the static type-ID cache so that the next {@code AnnotationAndReflectionHelper}
     * instantiation re-initialises it (either from pre-registered IDs or via ClassGraph).
     * Useful for hot-reload scenarios (e.g. Quarkus dev mode).
     */
    public static synchronized void clearTypeIdCache() {
        classNameByType = null;
    }

    private void init(ConcurrentHashMap<String, String> target) {
        // If type IDs were pre-registered by a framework, use them and skip ClassGraph scan
        Map<String, String> pre = preRegisteredTypeIds;
        if (pre != null && !pre.isEmpty()) {
            target.putAll(pre);
            logger.info("Using {} pre-registered entity type IDs, skipping ClassGraph scan", pre.size());
            return;
        }

        //initializing type IDs via cached ClassGraph scan
        ClassInfoList entityInfos = ClassGraphCache.getClassInfoWithAnnotation(Entity.class.getName());
        ClassInfoList embeddedInfos = ClassGraphCache.getClassInfoWithAnnotation(Embedded.class.getName());
        List<ClassInfo> allInfos = new ArrayList<>(entityInfos);
        allInfos.addAll(embeddedInfos);
        logger.info("Found " + allInfos.size() + " entities in classpath");

        for (ClassInfo ci : allInfos) {
            String cn = ci.getName();
            AnnotationInfoList an = ci.getAnnotationInfo();

            for (AnnotationInfo ai : an) {
                String name = ai.getName();

                if (name.equals(Entity.class.getName()) || name.equals(Embedded.class.getName())) {
                    for (AnnotationParameterValue param : ai.getParameterValues()) {
                        if (param.getName().equals("typeId")) {
                            target.put(param.getValue().toString(), cn);
                        }

                        target.put(cn, cn);
                    }
                }
            }
        }
    }

    /**
     * Loads a class by name using the thread context classloader first, falling back to Class.forName().
     * This is necessary for compatibility with frameworks like Quarkus that use isolated classloaders.
     */
    public static Class<?> classForName(String className) throws ClassNotFoundException {
        return classForName(className, true);
    }

    private static Class<?> classForName(String className, boolean initialize) throws ClassNotFoundException {
        ClassLoader tcl = Thread.currentThread().getContextClassLoader();
        if (tcl != null) {
            try {
                return Class.forName(className, initialize, tcl);
            } catch (ClassNotFoundException ignored) {
                // fall through to default
            }
        }
        return Class.forName(className, initialize, AnnotationAndReflectionHelper.class.getClassLoader());
    }

    public String getTypeIdForClassName(String n) throws ClassNotFoundException {
        return getTypeIdForClass(classForName(n));
    }

    public String getTypeIdForClass(Class cls) {
        cls = getRealClass(cls);
        Entity e = (Entity) cls.getAnnotation(Entity.class);
        Embedded em = (Embedded) cls.getAnnotation(Embedded.class);

        if (e != null && !e.typeId().equals(".")) {
            return e.typeId();
        } else if (em != null && !em.typeId().equals(".")) {
            return em.typeId();
        }

        return cls.getName();
    }

    public Class getClassForTypeId(String typeId) throws ClassNotFoundException {
        Class<?> cached = typeIdClassCache.get(typeId);

        if (cached != null) {
            return cached;
        }

        String className = classNameByType.get(typeId);
        // not initialized: the name may come from a document, and nobody has checked the class yet
        Class<?> cls = classForName(className != null ? className : typeId, false);
        typeIdClassCache.put(typeId, cls);
        return cls;
    }

    private final Map<Class<?>, List<Class<?>>> subTypesCache = new ConcurrentHashMap<>();

    /**
     * The known {@code @Entity} and {@code @Embedded} classes that are a subtype of the given class or interface (without the class itself). Empty for
     * {@code Object}, JDK types, primitives, arrays and enums.
     */
    public List<Class<?>> getRegisteredSubtypes(Class<?> type) {
        if (type == null || type == Object.class || type.isPrimitive() || type.isArray() || type.isEnum() || type.getName().startsWith("java.")) {
            return List.of();
        }

        return subTypesCache.computeIfAbsent(type, t -> {
            List<Class<?>> ret = new ArrayList<>();

            for (String name : new HashSet<>(classNameByType.values())) {
                try {
                    // not initialized: only the hierarchy is looked at
                    Class<?> c = classForName(name, false);

                    if (c != t && t.isAssignableFrom(c)) {
                        ret.add(c);
                    }
                } catch (ClassNotFoundException | LinkageError e) {
                    logger.debug("Could not load registered class {}", name, e);
                }
            }

            return ret;
        });
    }

    public <T extends Annotation> boolean isAnnotationPresentInHierarchy(final Class<?> aClass, final Class <? extends T > annotationClass) {
        return getAnnotationFromHierarchy(aClass, annotationClass) != null;
    }

    public boolean isAnnotationOnAnyField(final Class<?> aClass, final Class <? extends Annotation > annotationClass) {
        if (aClass == null || Map.class.isAssignableFrom(aClass)) return false;

        for (Field f : getAllFields(aClass)) {
            if (f.getAnnotation(annotationClass) != null) { return true; }
        }

        return false;
    }

    /**
     * returns annotations, even if in class hierarchy or
     * lazyloading proxy
     *
     * @param superClass class
     * @return the Annotation
     */
    public <T extends Annotation> T getAnnotationFromHierarchy(final Class<?> superClass, final Class <? extends T > annotationClass) {
        if (superClass == null) { return null; }

        final Class<?> aClass = getRealClass(superClass);
        Map < Class <? extends Annotation>, Annotation > cacheForClass = annotationCache.get(aClass);

        if (cacheForClass != null) {
            // Must be done with containsKey to enable caching of null
            if (cacheForClass.containsKey(annotationClass)) {
                return (T) cacheForClass.get(annotationClass);
            }
        }

        T annotation = aClass.getAnnotation(annotationClass);

        if (annotation == null) {
            annotation = annotationOfClassHierarchy(aClass, annotationClass);
        }

        annotationCache.computeIfAbsent(aClass, k->new HashMap<>()).put(annotationClass, annotation);
        return annotation;
    }

    private <T extends Annotation> T annotationOfClassHierarchy(Class<?> aClass, Class <? extends T > annotationClass) {
        T annotation = null;
        Class<?> tmpClass = aClass;

        while (!tmpClass.equals(Object.class)) {
            if ((annotation = tmpClass.getAnnotation(annotationClass)) != null) {
                return annotation; //found it on the "downmost" inheritence level
            }

            tmpClass = tmpClass.getSuperclass();

            if (tmpClass == null) {
                break;
            }
        }

        //check interfaces if nothing was found yet
        ArrayDeque < Class<?>> interfaces = new ArrayDeque<>();
        Collections.addAll(interfaces, aClass.getInterfaces());

        while (!interfaces.isEmpty()) {
            Class<?> anInterface = interfaces.pollFirst();

            if (anInterface != null) {
                if ((annotation = anInterface.getAnnotation(annotationClass)) != null) {
                    return annotation; //no need to look further, found annotation
                }

                Collections.addAll(interfaces, anInterface.getInterfaces());
            }
        }
        return null;
    }

    public <T extends Annotation> T getAnnotationFromClass(final Class<?> cls, final Class <? extends T > annotationClass) {
        final Class<?> aClass = getRealClass(cls);
        return aClass.getAnnotation(annotationClass);
    }

    public <T> Class <? extends T > getRealClass(final Class <? extends T > superClass) {
        Class realClass = realClassCache.get(superClass);

        if (realClass != null) {
            return (Class <? extends T > ) realClass;
        }

        if (isProxy(superClass)) {
            realClass = realClassOf(superClass);
        } else {
            realClass = superClass;
        }

        realClassCache.put(superClass, realClass);
        return realClass;
    }

    public boolean isBufferedWrite(Class<?> aClass) {
        WriteBuffer wb = getAnnotationFromHierarchy(aClass, WriteBuffer.class);
        return wb != null && wb.value();
    }

    public boolean hasAdditionalData(Class aClass) {
        if (hasAdditionalData.get(aClass) == null) {
            Collection<String> fields = getFields(aClass, AdditionalData.class);
            Map m = hasAdditionalData;
            m.put(aClass, (fields != null && !fields.isEmpty()));
            hasAdditionalData = m;
        }

        return hasAdditionalData.get(aClass);
    }

    /**
     * get the fieldname used in Mongo for the corresponding field
     * depending on whether camelcase-conversion is enabled globally
     * and whether it is enabled for this specific property
     * also takes "." as path separator into account
     *
     * @param clz
     * @param field
     * @return
     */
    @SuppressWarnings("StatementWithEmptyBody")
    public String getMongoFieldName(Class clz, String field) {
        return getMongoFieldName(clz, field, isAnnotationOnAnyField(clz, AdditionalData.class));
    }
    public String getMongoFieldName(Class clz, String field, boolean ignoreUnknownField) {
        if (clz == null || Map.class.isAssignableFrom(clz)) return field;

        Class cls = getRealClass(clz);

        if (field.contains(".") || field.contains("(") || field.contains("$")) {
            //searching for a sub-element?
            //no check possible
            return field;
        }

        if (fieldNameCache.containsKey(clz) && fieldNameCache.get(clz).get(field) != null) {
            return fieldNameCache.get(clz).get(field);
        }

        String ret = field;
        List<Class> inf = Arrays.asList(clz.getInterfaces());

        if ((inf.contains(List.class)) || inf.contains(Map.class) || inf.contains(Collection.class) || inf.contains(Set.class) || clz.isArray()) {
            //not diving into maps
        } else {
            Field f = getField(cls, field);

            if (f == null && hasAdditionalData(clz)) {
                return field;
            }

            if (f == null) {
                if (ignoreUnknownField) {
                    if (ccc) {
                        return createCamelCase(field, false);
                    } else {
                        return field;
                    }
                }

                throw new AnnotationAndReflectionException("Field not found " + field + " in cls: " + clz.getName());
            }

            if (f.isAnnotationPresent(Property.class)) {
                Property p = f.getAnnotation(Property.class);

                if (!p.fieldName().equals(".")) {
                    return p.fieldName();
                }
            }

            if (f.isAnnotationPresent(Reference.class)) {
                Reference p = f.getAnnotation(Reference.class);

                if (!p.fieldName().equals(".")) {
                    return p.fieldName();
                }
            }

            if (f.isAnnotationPresent(Version.class)) {
                Version v = f.getAnnotation(Version.class);

                if (!v.fieldName().equals(".")) {
                    return v.fieldName();
                }
            }

            if (f.isAnnotationPresent(Id.class)) {
                return "_id";
            }

            ret = f.getName();
            Entity ent = getAnnotationFromHierarchy(cls, Entity.class);
            Embedded emb = getAnnotationFromHierarchy(cls, Embedded.class);

            if ((ccc && ent != null && ent.translateCamelCase())
                    || (ccc && emb != null && emb.translateCamelCase())) {
                ret = convertCamelCase(ret);
            }
        }

        fieldNameCache.computeIfAbsent(cls, k -> new ConcurrentHashMap<>()).put(field, ret);
        return ret;
    }

    /**
     * converts a sql/javascript-Name to Java, e.g. converts document_id to
     * documentId.
     *
     * @param n          - string to convert
     * @param capitalize : if true, first letter will be capitalized
     * @return the translated name (capitalized or camel_case => camelCase)
     */
    public String createCamelCase(String n, boolean capitalize) {
        n = n.toLowerCase();
        String[] f = n.split("_");
        StringBuilder sb = new StringBuilder(f[0].substring(0, 1).toLowerCase());
        //String ret =
        sb.append(f[0].substring(1));

        for (int i = 1; i < f.length; i++) {
            sb.append(f[i].substring(0, 1).toUpperCase());
            sb.append(f[i].substring(1));
        }

        String ret = sb.toString();

        if (capitalize) {
            ret = ret.substring(0, 1).toUpperCase() + ret.substring(1);
        }

        return ret;
    }

    /**
     * turns documentId into document_id
     *
     * @param n - string to convert
     * @return converted string (camelCase becomes camel_case)
     */
    @SuppressWarnings("StringBufferMayBeStringBuilder")
    public String convertCamelCase(String n) {
        if (!ccc) {
            return n;
        }

        StringBuilder b = new StringBuilder();

        for (int i = 0; i < n.length(); i++) {
            if (Character.isUpperCase(n.charAt(i)) && i > 0) {
                b.append("_");
            }

            b.append(n.substring(i, i + 1).toLowerCase());
        }

        //b.append(n.substring(n.length() - 1));
        return b.toString();
    }

    /**
     * return list of fields in class - including hierachy!!!
     *
     * @param clz class to get all fields for
     * @return list of fields in that class
     */
    /**
     * A class with {@code translateCamelCase=false} that holds an {@code @Embedded} class with the default {@code translateCamelCase=true} (MOR-014): the owner keeps the names of
     * its fields, the embedded class is stored in snake_case.
     *
     * @param owner    the class with {@code translateCamelCase=false}: an entity or an embedded class
     * @param field    the field of the owner that holds the embedded class
     * @param embedded the embedded class that translates
     */
    public record EmbeddedNamingMismatch(Class<?> owner, String field, Class<?> embedded) {
    }

    /**
     * Finds the places of a class, and of the embedded classes it holds (also behind a List, Set, Map, array), where a class with {@code translateCamelCase=false} holds an
     * {@code @Embedded} class that translates. Fields that are {@code transient}, {@code @Transient} or {@code @Reference} are not stored as embedded documents and are skipped.
     * Empty if camel case conversion is switched off for the whole mapper.
     */
    public List<EmbeddedNamingMismatch> findEmbeddedNamingMismatches(Class<?> type) {
        List<EmbeddedNamingMismatch> found = new ArrayList<>();

        if (!ccc || type == null) {
            return found;
        }

        collectEmbeddedNamingMismatches(getRealClass(type), found, new java.util.HashSet<>());
        return found;
    }

    private void collectEmbeddedNamingMismatches(Class<?> cls, List<EmbeddedNamingMismatch> found, java.util.Set<Class<?>> visited) {
        if (cls == null || cls.isInterface() || cls.isPrimitive() || cls.isArray() || cls.isEnum() || !visited.add(cls)) {
            return;
        }

        Entity entity = getAnnotationFromHierarchy(cls, Entity.class);
        Embedded embedded = getAnnotationFromHierarchy(cls, Embedded.class);

        if (entity == null && embedded == null) {
            return;
        }

        boolean ownerKeepsNames = entity != null ? !entity.translateCamelCase() : !embedded.translateCamelCase();

        for (Field f : getAllFields(cls)) {
            if (java.lang.reflect.Modifier.isTransient(f.getModifiers()) || f.isAnnotationPresent(Transient.class) || f.isAnnotationPresent(Reference.class)) {
                continue;
            }

            for (Class<?> held : heldClasses(f.getGenericType())) {
                Class<?> real = getRealClass(held);
                Embedded heldEmbedded = getAnnotationFromHierarchy(real, Embedded.class);

                if (heldEmbedded == null || getAnnotationFromHierarchy(real, Entity.class) != null) {
                    continue;
                }

                if (ownerKeepsNames && heldEmbedded.translateCamelCase()) {
                    found.add(new EmbeddedNamingMismatch(cls, f.getName(), real));
                }

                collectEmbeddedNamingMismatches(real, found, visited);
            }
        }
    }

    /** the classes a field type holds: the type itself, the elements of a collection or array, the values of a map */
    private static List<Class<?>> heldClasses(java.lang.reflect.Type type) {
        List<Class<?>> classes = new ArrayList<>();

        if (type instanceof Class<?> c) {
            if (c.isArray()) {
                classes.addAll(heldClasses(c.getComponentType()));
            } else {
                classes.add(c);
            }
        } else if (type instanceof java.lang.reflect.ParameterizedType pt) {
            for (java.lang.reflect.Type arg : pt.getActualTypeArguments()) {
                classes.addAll(heldClasses(arg));
            }
        } else if (type instanceof java.lang.reflect.GenericArrayType gat) {
            classes.addAll(heldClasses(gat.getGenericComponentType()));
        }

        return classes;
    }

    public List<Field> getAllFields(Class clz) {
        if (clz == null || Map.class.isAssignableFrom(clz)) return new ArrayList<Field>();

        if (fieldListCache.containsKey(clz)) {
            return fieldListCache.get(clz);
        }

        Class<?> cls = getRealClass(clz);
        List<Field> ret = new ArrayList<>();
        Class sc = cls;
        //getting class hierachy
        List<Class> hierachy = new ArrayList<>();

        while (!sc.equals(Object.class)) {
            hierachy.add(sc);
            sc = sc.getSuperclass();
        }

        Collections.addAll(hierachy, cls.getInterfaces());

        //now we have a list of all classed up to Object
        //we need to run through it in the right order
        //in order to allow Inheritance to "shadow" fields
        for (Class c : hierachy) {
            Field[] declaredFields = c.getDeclaredFields();

            if (declaredFields.length > 0) {
                for (Field declaredField : declaredFields) {
                    if (!declaredField.getName().startsWith("$jacoco")) {
                        ret.add(declaredField);
                    }
                }
            }
        }

        fieldListCache.put(clz, ret);
        return ret;
    }

    /**
     * extended logic: Fld may be, the java field name, the name of the specified value in Property-Annotation or
     * the translated underscored lowercase name (mongoId => mongo_id) or a name specified in the Aliases-Annotation of this field
     *
     * @param clz - class to search
     * @param fld - field name
     * @return field, if found, null else
     */
    /**
     * The field of a class for an update or a query, null if there is none: a dotted path, a positional or operator key, or a name that no field has (MOR-093).
     */
    public Field getFieldOrNull(Class<?> clz, String fld) {
        if (clz == null || fld == null || fld.isEmpty() || fld.indexOf('.') >= 0 || fld.charAt(0) == '$') {
            return null;
        }

        try {
            return getField(clz, fld);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * GH-626: the values of a distinct, with the payload in place of a {@code Binary} if the field at the path is declared as {@code byte[]} (or as a container
     * of it), so that such a field gives the same Java type for every subtype. Every other path keeps the values as the driver returns them.
     *
     * @param path the name of a field, or a dotted path through embedded documents
     */
    public List<Object> binariesAsDeclared(Class<?> type, String path, List<Object> values) {
        Type declared = type;

        for (String part : path.split("\\.")) {
            Field f = getFieldOrNull(elementClass(declared), part);

            if (f == null) {
                return values;
            }

            declared = f.getGenericType();
        }

        if (elementClass(declared) != byte[].class) {
            return values;
        }

        return values.stream().map(v -> v instanceof Binary binary ? binary.getData() : v).collect(Collectors.toList());
    }

    /** the class of a declared type, for an array (but not a byte[]) or a collection the class of its elements */
    private static Class<?> elementClass(Type type) {
        if (type instanceof ParameterizedType p) {
            boolean collection = p.getRawType() instanceof Class<?> raw && Collection.class.isAssignableFrom(raw);
            return collection ? elementClass(p.getActualTypeArguments()[0]) : elementClass(p.getRawType());
        }

        if (type instanceof Class<?> c) {
            return c.isArray() && c != byte[].class ? elementClass(c.getComponentType()) : c;
        }

        return null;
    }

    public Field getField(Class clz, String fld) {
        if (clz == null || Map.class.isAssignableFrom(clz)) return null;

        String key = clz.toString() + "->" + fld;
        Field val = fieldCache.get(key);

        if (val != null) {
            return val;
        }

        Map<String, Field> fc = fieldCache;
        Class cls = getRealClass(clz);
        List<Field> flds = getAllFields(cls);
        Field ret = null;

        for (Field f : flds) {
            if (f.isAnnotationPresent(Property.class) && !".".equals(f.getAnnotation(Property.class).fieldName()) && f.getAnnotation(Property.class).fieldName().equals(fld)) {
                f.setAccessible(true);
                fc.put(key, f);
                ret = f;
            }

            if (ret == null && f.isAnnotationPresent(Reference.class) && !".".equals(f.getAnnotation(Reference.class).fieldName()) && f.getAnnotation(Reference.class).fieldName().equals(fld)) {
                f.setAccessible(true);
                fc.put(key, f);
                ret = f;
            }

            if (ret == null && f.isAnnotationPresent(Version.class) && !".".equals(f.getAnnotation(Version.class).fieldName()) && f.getAnnotation(Version.class).fieldName().equals(fld)) {
                f.setAccessible(true);
                fc.put(key, f);
                ret = f;
            }

            if (ret == null && f.isAnnotationPresent(Aliases.class)) {
                Aliases aliases = f.getAnnotation(Aliases.class);
                String[] v = aliases.value();

                for (String field : v) {
                    if (field.equals(fld)) {
                        f.setAccessible(true);
                        fc.put(key, f);
                        ret = f;
                    }
                }
            }

            if (ret == null && fld.equals("_id") && f.isAnnotationPresent(Id.class)) {
                f.setAccessible(true);
                fc.put(key, f);
                ret = f;
            }

            if (ret == null && f.getName().equals(fld)) {
                f.setAccessible(true);
                fc.put(key, f);
                ret = f;
            }

            if (ret == null && ccc && convertCamelCase(f.getName()).equals(fld)) {
                f.setAccessible(true);
                fc.put(key, f);
                ret = f;
            }

            if (ret != null) {
                break;
            }
        }

        fieldCache = fc;
        //unknown field
        return ret;
    }

    public boolean isEntity(Object o) {
        Class cls;

        if (o == null) {
            return false;
        }

        if (o instanceof Class) {
            cls = getRealClass((Class) o);
        } else {
            cls = getRealClass(o.getClass());
        }

        return isAnnotationPresentInHierarchy(cls, Entity.class) || isAnnotationPresentInHierarchy(cls, Embedded.class);
    }

    public Object getValue(Object o, String fld) {
        if (o == null) {
            return null;
        }

        try {
            Field f = getField(o.getClass(), fld);

            if (f == null) { return null; }

            if (!Modifier.isStatic(f.getModifiers())) {
                o = getRealObject(o);
                return f.get(o);
            }
        } catch (IllegalAccessException e) {
            logger.error("Illegal access to field " + fld + " of type " + o.getClass().getSimpleName());
        }

        return null;
    }

    public void setValue(Object o, Object value, String fld) {
        if (o == null) {
            return;
        }

        try {
            Field field = getField(getRealClass(o.getClass()), fld);

            if (!Modifier.isStatic(field.getModifiers())) {
                o = getRealObject(o);

                try {
                    field.set(o, value);
                } catch (Exception e) {
                    if (value != null) {
                        if (logger.isDebugEnabled()) {
                            logger.debug("Setting of value (" + value.getClass().getSimpleName() + ") failed for field " + field.getName() + "- trying type-conversion");
                        }

                        try {
                            field.set(o, convertType(value, fld, field.getType()));
                        } catch (IllegalArgumentException refused) {
                            if (!(value instanceof Number || value instanceof MongoTimestamp)) {
                                throw refused;
                            }

                            // #589: the caller has to learn which field of which class holds the number
                            throw new IllegalArgumentException("Cannot read field '" + field.getName() + "' of " + field.getDeclaringClass().getName() + " from the value of type "
                                + value.getClass().getSimpleName() + ": " + refused.getMessage(), refused);
                        }
                    }

                    if (logger.isDebugEnabled()) {
                        logger.debug("Type conversion was successful");
                    }
                }
            }
        } catch (IllegalAccessException e) {
            logger.error("Illegal access to field " + fld + " of toype " + o.getClass().getSimpleName());
        }
    }

    private static boolean isCalendar(Class<?> type) {
        return type.equals(Calendar.class) || type.equals(GregorianCalendar.class);
    }

    /** MOR-126: a date does not carry a zone, the calendar is in the zone and locale of the JVM */
    private static GregorianCalendar calendar(long millis) {
        GregorianCalendar cal = new GregorianCalendar();
        cal.setTimeInMillis(millis);
        return cal;
    }

    @SuppressWarnings("CatchMayIgnoreException")
    public static Object convertType(Object value, String fieldName, Class<?> fieldType) {
        //Doing some type conversions... lots of :-(
        if (value instanceof MongoTimestamp ts) {
            if (fieldType.isInstance(ts)) {
                return ts;
            } else if (fieldType.equals(Date.class)) {
                return new Date(ts.getEpochMillis());
            } else if (fieldType.equals(java.sql.Timestamp.class)) {
                return new java.sql.Timestamp(ts.getEpochMillis());
            } else if (isCalendar(fieldType)) {
                return calendar(ts.getEpochMillis());
            } else if (fieldType.equals(Number.class)) {
                return ts.getValue();
            }

            // every other target takes the raw 64 bit value, as it did when the decoder returned a Long
            return convertType(ts.getValue(), fieldName, fieldType);
        } else if (value instanceof Binary binary) {
            // GH-626: a target of type Binary keeps the subtype, every other one takes the payload, as for a byte[]
            return fieldType.isInstance(binary) ? binary : convertType(binary.getData(), fieldName, fieldType);
        } else if (value instanceof MorphiumId id && fieldType.equals(ObjectId.class)) {
            // #581: the driver hands out a MorphiumId for a BSON ObjectId
            return new ObjectId(id.getBytes());
        } else if (value instanceof ObjectId id && fieldType.equals(MorphiumId.class)) {
            return new MorphiumId(id.toByteArray());
        } else if (value instanceof Number) {
            Number n = (Number) value;

            if (de.caluga.morphium.objectmapping.NumberRead.isPlainNumber(fieldType)) {
                // #589: a number that does not fit is refused, not truncated or wrapped around
                return de.caluga.morphium.objectmapping.NumberRead.toField(n, fieldType);
            } else if (fieldType.equals(Character.class) || fieldType.equals(char.class)) {
                // a character is written as its number (see the update-value walk and store()), so it is read back from the number
                return de.caluga.morphium.objectmapping.CharacterMapper.read(n);
            } else if (fieldType.equals(AtomicInteger.class)) {
                // refuses a number that is no int instead of wrapping around (#578)
                return new AtomicInteger(de.caluga.morphium.objectmapping.NumberRead.toInt(n));
            } else if (fieldType.equals(AtomicLong.class)) {
                return new AtomicLong(de.caluga.morphium.objectmapping.NumberRead.toLong(n));
            } else if (fieldType.equals(Date.class)) {
                //Fucking date / timestamp mixup
                return new Date(n.longValue());
            } else if (fieldType.equals(Boolean.class) || fieldType.equals(boolean.class)) {
                return n.intValue() == 1;
            } else if (fieldType.equals(String.class)) {
                return n.toString();
            } else {
                throw AnnotationAndReflectionException.wrongFieldType(fieldName, fieldType.toString(), value.getClass().toString());
            }
        } else if (value instanceof Boolean) {
            Boolean b = (Boolean) value;

            if (fieldType.equals(Integer.class) || fieldType.equals(int.class)) {
                return b ? 1 : 0;
            } else if (fieldType.equals(Long.class) || fieldType.equals(long.class)) {
                return b ? 1L : 0L;
            } else if (fieldType.equals(Double.class) || fieldType.equals(double.class)) {
                return b ? 1.0 : 0.0;
            } else if (fieldType.equals(Float.class) || fieldType.equals(float.class)) {
                return b ? 1.0f : 0.0f;
            } else if (fieldType.equals(Byte.class) || fieldType.equals(byte.class)) {
                return b ? (byte) 1 : 0;
            } else if (fieldType.equals(Short.class) || fieldType.equals(short.class)) {
                return b ? (short) 1 : 0;
            } else if (fieldType.equals(String.class)) {
                return b ? "true" : "false";
            } else if (fieldType.equals(AtomicBoolean.class)) {
                return new AtomicBoolean(b);
            } else {
                throw AnnotationAndReflectionException.wrongFieldType(fieldName, fieldType.toString(), value.getClass().toString());
            }
        } else if (value instanceof Date) {
            //Date/String mess-up?
            Date d = (Date) value;

            if (fieldType.equals(Long.class) || fieldType.equals(long.class)) {
                return d.getTime();
            } else if (isCalendar(fieldType)) {
                return calendar(d.getTime());
            } else if (fieldType.equals(String.class)) {
                SimpleDateFormat df = new SimpleDateFormat("yyyyMMdd");
                return df.format(d);
            } else if (fieldType.equals(Instant.class)) {
                return d.toInstant();
            } else if (fieldType.equals(LocalDate.class)) {
                return d.toInstant().atZone(ZoneOffset.UTC).toLocalDate();
            } else if (fieldType.equals(LocalTime.class)) {
                return d.toInstant().atZone(ZoneOffset.UTC).toLocalTime();
            } else if (fieldType.equals(LocalDateTime.class)) {
                return d.toInstant().atZone(ZoneOffset.UTC).toLocalDateTime();
            }
        } else if (value instanceof String) {
            String s = (String) value;

            try {
                if (fieldType.equals(Date.class)) {
                    //Fucking date / timestamp mixup
                    if (s.length() == 8) {
                        //probably time-string 20120812
                        SimpleDateFormat df = new SimpleDateFormat("yyyyMMdd");
                        return df.parse(s);
                    } else if (s.indexOf('-') > 0) {
                        //maybe a date-String?
                        SimpleDateFormat df = new SimpleDateFormat("yyyy-MM-dd");
                        return df.parse(s);
                    } else if (s.indexOf('.') > 0) {
                        //maybe a date-String?
                        SimpleDateFormat df = new SimpleDateFormat("dd.MM.yyyy");
                        return df.parse(s);
                    } else {
                        return new Date(Long.parseLong(s));
                    }
                } else if (fieldType.equals(MorphiumId.class)) {
                    return new MorphiumId(s);
                } else if ((fieldType.equals(Character.class) || fieldType.equals(char.class)) && s.length() == 1) {
                    return de.caluga.morphium.objectmapping.CharacterMapper.read(s);
                }
            } catch (Exception e) {
            }

            Method convertMethod = getConvertMethod(fieldType);

            if (convertMethod != null) {
                try {
                    return convertMethod.invoke(null, s);
                } catch (Exception e) {
                }
            }
        } else if (fieldType.isArray() && value instanceof List) {
            Object arr = Array.newInstance(fieldType, ((List) value).size());
            int idx = 0;

            for (Object io : ((List) value)) {
                try {
                    Array.set(arr, idx, io);
                } catch (Exception e1) {
                    Array.set(arr, idx, ((Integer) io).byteValue());
                }
            }

            return arr;
        } else if (value instanceof byte[]) {
            if (fieldType.equals(byte[].class)) {
                return value;
            } else if (fieldType.equals(Binary.class)) {
                return new Binary((byte[]) value);
            } else if (fieldType.equals(UUID.class)) {
                // Convert Java Legacy UUID from byte array to object
                ByteBuffer bb = ByteBuffer.wrap((byte[]) value);
                return new UUID(bb.getLong(), bb.getLong());
            }
        }

        throw AnnotationAndReflectionException.wrongFieldType(fieldName, fieldType.toString(), value.getClass().toString());
    }

    @SuppressWarnings("CatchMayIgnoreException")
    public static Method getConvertMethod(Class<?> fieldType) {
        try {
            return fieldType.getMethod("valueOf", String.class);
        } catch (NoSuchMethodException e) {
            try {
                return fieldType.getMethod("valueOf", CharSequence.class);
            } catch (NoSuchMethodException e1) {
                try {
                    return fieldType.getMethod("valueOf", Object.class);
                } catch (NoSuchMethodException e2) {
                    try {
                        return fieldType.getMethod("parse", String.class);
                    } catch (NoSuchMethodException e3) {
                        try {
                            return fieldType.getMethod("parse", CharSequence.class);
                        } catch (NoSuchMethodException e4) {
                            try {
                                return fieldType.getMethod("parse", Object.class);
                            } catch (NoSuchMethodException e5) {
                                try {
                                    return fieldType.getMethod("fromString", String.class); // for UUID
                                } catch (NoSuchMethodException e6) {
                                }
                            }
                        }
                    }
                }
            }
        }

        return null;
    }

    public Object getId(Object o) {
        if (o == null) {
            throw new IllegalArgumentException("Object cannot be null");
        }

        Field f = getIdField(o);

        if (f == null) {
            throw new IllegalArgumentException("Object ID field not found " + o.getClass().getSimpleName());
        }

        try {
            o = getRealObject(o);

            if (o != null) {
                return f.get(o);
            } else {
                logger.warn("Illegal reference?");
            }

            return null;
        } catch (IllegalAccessException e) {
            throw AnnotationAndReflectionException.of(e);
        }
    }

    public String getIdFieldName(Object o) {
        Class<?> cls;

        if (o instanceof Class) {
            cls = getRealClass((Class<?>) o);
        } else {
            cls = getRealClass(o.getClass());
        }

        List<String> flds = getFields(cls, Id.class);

        if (flds == null || flds.isEmpty()) {
            throw new IllegalArgumentException("Object has no id defined: " + o.getClass().getSimpleName());
        }

        return flds.get(0);
    }

    public Field getIdField(Object o) {
        Class<?> cls;

        if (o instanceof Class) {
            cls = getRealClass((Class<?>) o);
        } else {
            cls = getRealClass(o.getClass());
        }

        List<String> flds = getFields(cls, Id.class);

        if (flds == null || flds.isEmpty()) {
            throw new IllegalArgumentException("Object has no id defined: " + o.getClass().getSimpleName());
        }

        return getField(cls, flds.get(0));
    }

    /**
     * get a list of valid fields of a given record as they are in the MongoDB
     * so, if you have a field Mapping, the mapped Property-name will be used
     * returns all fields, which have at least one of the given annotations
     * if no annotation is given, all fields are returned
     * Does not take the @Aliases-annotation int account
     *
     * @param cls - the class to geht ghe Fields from
     * @return List of Strings, each a field name (as described in @Property or determined by name)
     */
    public List<String> getFields(Class cls, Class <? extends Annotation > ... annotations) {
        return getFields(cls, false, annotations);
    }

    @SuppressWarnings("CommentedOutCode")
    public List<String> getFields(Class cls, boolean ignoreEntity, Class <? extends Annotation > ... annotations) {
        if (cls == null) { return new ArrayList<>(); }

        StringBuilder stringBuilder = new StringBuilder(cls.toString());

        for (Class <? extends Annotation > a : annotations) {
            stringBuilder.append("/");
            stringBuilder.append(a.toString());
        }

        List<String> strings = fieldAnnotationListCache.get(stringBuilder.toString());

        if (strings != null) {
            return strings;
        }

        Map<String, List<String>> fa = fieldAnnotationListCache;
        List<String> ret = new ArrayList<>();
        Class sc = cls;
        sc = getRealClass(sc);
        Entity entity = getAnnotationFromHierarchy(sc, Entity.class);
        Embedded embedded = getAnnotationFromHierarchy(sc, Embedded.class);

        if (embedded != null && entity != null && !ignoreEntity) {
            logger.warn("Class " + cls.getName() + " does have both @Entity and @Embedded Annotations - not allowed! Assuming @Entity is right");
        }
        //
        //        if (embedded == null && entity == null && !ignoreEntity) {
        //            throw new IllegalArgumentException("This class " + cls.getName() + " does not have @Entity or @Embedded set, not even in hierachy - illegal!");
        //        }
        boolean tcc = true;

        if (embedded != null) {
            tcc = embedded.translateCamelCase();
        }
        if (entity != null) { tcc = entity.translateCamelCase(); }
        IgnoreFields ignoreFields = getAnnotationFromHierarchy(sc, IgnoreFields.class);
        LimitToFields limitToFields = getAnnotationFromHierarchy(sc, LimitToFields.class);
        List<String> fieldsToIgnore = new ArrayList<>();
        List<String> ignoreContains = new ArrayList<>();
        List<Pattern> ignoreRexex = new ArrayList<>();

        if (ignoreFields != null && ignoreFields.value().length != 0) {
            for (String f : ignoreFields.value()) {
                if (f.startsWith("~")) {
                    ignoreContains.add(f.substring(1));
                    continue;
                }

                if (f.startsWith("/") && f.endsWith("/")) {
                    ignoreRexex.add(Pattern.compile(f.substring(1).substring(0, f.length() - 2)));
                    continue;
                }

                fieldsToIgnore.add(f);
            }
        }
        List<String> fieldsToLimitTo = new ArrayList<>();

        if (limitToFields != null && limitToFields.value().length != 0) {
            fieldsToLimitTo.addAll(Arrays.asList(limitToFields.value()));
        }
        if (limitToFields != null && !limitToFields.type().equals(Object.class)) {
            List<Field> flds = getAllFields(limitToFields.type());

            for (Field f : flds) {
                fieldsToLimitTo.add(getMongoFieldName(limitToFields.type(), f.getName()));
            }
        }
        //getting class hierachy
        List<Field> fld = getAllFields(cls);

        for (Field f : fld) {
            if (annotations.length > 0) {
                boolean found = false;

                for (Class <? extends Annotation > a : annotations) {
                    if (f.isAnnotationPresent(a)) {
                        found = true;
                        break;
                    }
                }

                if (!found) {
                    //no annotation found
                    continue;
                }
            }

            if (f.isAnnotationPresent(Reference.class) && !".".equals(f.getAnnotation(Reference.class).fieldName())) {
                ret.add(f.getAnnotation(Reference.class).fieldName());
                continue;
            }

            if (f.isAnnotationPresent(Property.class) && !".".equals(f.getAnnotation(Property.class).fieldName())) {
                ret.add(f.getAnnotation(Property.class).fieldName());
                continue;
            }

            // MOR-044: getMongoFieldName honours @Version(fieldName), so the name that store() writes has to be the same
            if (f.isAnnotationPresent(Version.class) && !".".equals(f.getAnnotation(Version.class).fieldName())) {
                ret.add(f.getAnnotation(Version.class).fieldName());
                continue;
            }

            if (f.isAnnotationPresent(Transient.class)) {
                continue;
            }

            //ignoring fields...
            boolean ignore = false;
            String conv = f.getName().replaceAll("\\$", "");

            if (tcc && ccc) {
                conv = convertCamelCase(f.getName());
            }

            if (fieldsToIgnore.contains(conv) || fieldsToIgnore.contains(f.getName())) {
                ignore = true;
            }

            if (!ignore) {
                for (String ign : ignoreContains) {
                    if (f.getName().contains(ign) || conv.contains(ign)) {
                        ignore = true;
                        break;
                    }
                }
            }

            if (!ignore) {
                for (Pattern reg : ignoreRexex) {
                    if (reg.matcher(f.getName()).matches() || reg.matcher(conv).matches()) {
                        ignore = true;
                    }
                }
            }

            if (!ignore && !fieldsToLimitTo.isEmpty() && !fieldsToLimitTo.contains(conv) && !fieldsToLimitTo.contains(f.getName())) {
                ignore = true;
            }

            if (!ignore) {
                ret.add(conv);
            }
        }
        fa.put(stringBuilder.toString(), ret);
        fieldAnnotationListCache = fa;
        return ret;
    }

    // ---------------------------------------------------------------------------------------------------------------------------
    // stored field names for update documents (MOR-041)
    // ---------------------------------------------------------------------------------------------------------------------------

    /** the names a class is stored under, see {@link #resolveStoredFieldName(Class, String)} */
    private static final class StoredNames {
        static final StoredNames NONE = new StoredNames(Set.of(), Map.of(), Map.of());
        /** the names serialize() writes, with _id for the @Id field */
        final Set<String> mongoNames;
        /** Java name (and snake_case form of it) -> stored name; never contains a key that is a stored name itself */
        final Map<String, String> javaToMongo;
        /** stored name -> declared type, only for fields holding a single @Embedded/@Entity value that is not a @Reference */
        final Map<String, Class<?>> embeddedTypes;

        StoredNames(Set<String> mongoNames, Map<String, String> javaToMongo, Map<String, Class<?>> embeddedTypes) {
            this.mongoNames = mongoNames;
            this.javaToMongo = javaToMongo;
            this.embeddedTypes = embeddedTypes;
        }
    }

    private final Map<Class<?>, StoredNames> storedNamesCache = new ConcurrentHashMap<>();

    /**
     * Name under which {@code serialize()} stores the persistent field denoted by {@code key}. {@code key} may be the Java name of the
     * field ({@code expiresAt}, {@code id}) or the name it is stored under ({@code expires_at}, {@code _id}); for fields with
     * {@code @Property(fieldName=...)} or {@code @Reference(fieldName=...)} that name is used. The naming rules of the class itself apply
     * (the {@code translateCamelCase} flag of its {@code @Entity} or {@code @Embedded} annotation and the global camel case setting).
     * <p>
     * Every other key is returned unchanged: unknown keys, {@code @Aliases} names (an alias is a name of old documents), dotted keys
     * (see {@link #resolveFieldPath(Class, String)}), positional keys, keys starting with {@code $}, {@code null} and empty keys. The method
     * never throws and is idempotent: {@code f(f(k)) == f(k)}, because a stored name always resolves to itself and a Java name never
     * equals a stored name of the class.
     * <p>
     * Unlike {@link #getMongoFieldName(Class, String, boolean)} it neither throws for unknown fields nor resolves aliases, and it does not
     * rewrite a snake_case key back to a Java name. The aggregation field name translation resolves aliases on purpose; the two differ.
     *
     * @param type the entity or embedded class the key belongs to
     * @param key  the field name as given by the caller
     * @return the stored name, or {@code key}
     */
    public String resolveStoredFieldName(Class<?> type, String key) {
        if (key == null || key.isEmpty() || key.indexOf('.') >= 0 || key.charAt(0) == '$') {
            return key;
        }

        try {
            StoredNames sn = storedNames(type);

            if (sn == null || sn.mongoNames.contains(key)) {
                return key;
            }

            return sn.javaToMongo.getOrDefault(key, key);
        } catch (RuntimeException e) {
            logger.debug("Could not resolve stored field name of {} in {}", key, type, e);
            return key;
        }
    }

    /**
     * Resolves a dotted key like {@code childEntry.fileName} segment by segment. Each segment is resolved with
     * {@link #resolveStoredFieldName(Class, String)} for the class it belongs to, so an embedded class applies its own naming rules. The walk
     * continues only through fields holding a single {@code @Embedded}/{@code @Entity} value; at a collection, array, map, {@code Object},
     * {@code @Reference} or unknown field, at a positional segment ({@code $}, {@code $[]}, {@code $[x]}, digits) and at an empty segment the
     * remaining segments are appended unchanged. Fields of a subclass of a polymorphic embedded type are not known and pass through.
     * Never throws; a key without a dot is resolved like {@link #resolveStoredFieldName(Class, String)}.
     * <p>
     * {@code Query.f(String)} falls back to the raw string after a collection or map segment (and for entities with
     * {@code @AdditionalData}); this method translates the leading segments it can know.
     */
    public String resolveFieldPath(Class<?> type, String path) {
        if (path == null || path.isEmpty()) {
            return path;
        }

        if (path.indexOf('.') < 0) {
            return resolveStoredFieldName(type, path);
        }

        try {
            String[] segments = path.split("\\.", -1);
            StringBuilder out = new StringBuilder(path.length() + 8);
            Class<?> clz = type;
            boolean walking = true;

            for (int i = 0; i < segments.length; i++) {
                String s = segments[i];

                if (i > 0) {
                    out.append('.');
                }

                StoredNames sn = walking && clz != null && !s.isEmpty() && s.charAt(0) != '$' && !isDigits(s) ? storedNames(clz) : null;

                if (sn == null) {
                    out.append(s);
                    walking = false;
                    continue;
                }

                String resolved = sn.mongoNames.contains(s) ? s : sn.javaToMongo.getOrDefault(s, s);
                out.append(resolved);
                clz = sn.embeddedTypes.get(resolved);
                walking = clz != null;
            }

            return out.toString();
        } catch (RuntimeException e) {
            logger.debug("Could not resolve field path {} in {}", path, type, e);
            return path;
        }
    }

    private static boolean isDigits(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (!Character.isDigit(s.charAt(i))) {
                return false;
            }
        }

        return !s.isEmpty();
    }

    private StoredNames storedNames(Class<?> type) {
        if (type == null) {
            return null;
        }

        Class<?> real = getRealClass(type);

        if (real.isInterface() || real.isPrimitive() || real.isArray() || real.isEnum() || Map.class.isAssignableFrom(real) || Collection.class.isAssignableFrom(real)) {
            return StoredNames.NONE;
        }

        return storedNamesCache.computeIfAbsent(real, this::buildStoredNames);
    }

    /**
     * Mirrors what {@code serialize()} does: it iterates {@code getFields(cls)} and looks every name up with {@code getField}. The Java names
     * of the fields are collected in a second pass, restricted to fields whose stored name {@code getFields} lists. Nothing of
     * {@code getFields} is changed; {@code StoredFieldNameResolverTest} compares the result with {@code serialize()}.
     */
    private StoredNames buildStoredNames(Class<?> cls) {
        try {
            Set<String> listed = new HashSet<>(getFields(cls));
            Set<String> names = new HashSet<>();

            for (String n : listed) {
                Field fld = getField(cls, n);

                if (fld == null || Modifier.isStatic(fld.getModifiers()) || fld.isAnnotationPresent(AdditionalData.class)) {
                    continue;
                }

                names.add(fld.isAnnotationPresent(Id.class) ? "_id" : n);
            }

            Entity entity = getAnnotationFromHierarchy(cls, Entity.class);
            Embedded embedded = getAnnotationFromHierarchy(cls, Embedded.class);
            boolean tcc = true;

            if (embedded != null) {
                tcc = embedded.translateCamelCase();
            }

            if (entity != null) {
                tcc = entity.translateCamelCase();
            }

            Map<String, String> javaToMongo = new HashMap<>();
            Map<String, Class<?>> embeddedTypes = new HashMap<>();

            for (Field f : getAllFields(cls)) {
                if (Modifier.isStatic(f.getModifiers()) || f.isAnnotationPresent(AdditionalData.class)) {
                    continue;
                }

                String stored = storedNameOf(f, tcc);

                if (!listed.contains(stored)) {
                    continue;
                }

                if (f.isAnnotationPresent(Id.class)) {
                    stored = "_id";
                }

                if (!names.contains(stored)) {
                    continue;
                }

                javaToMongo.putIfAbsent(f.getName(), stored);

                if (tcc && ccc) {
                    javaToMongo.putIfAbsent(convertCamelCase(f.getName()), stored);
                }

                Class<?> t = f.getType();

                if (!f.isAnnotationPresent(Reference.class) && !t.isInterface() && !t.isPrimitive() && !t.isArray() && !t.isEnum() && t != Object.class
                    && !Collection.class.isAssignableFrom(t) && !Map.class.isAssignableFrom(t) && isEntity(t)) {
                    embeddedTypes.putIfAbsent(stored, t);
                }
            }

            javaToMongo.keySet().removeAll(names); // a stored name always beats a foreign Java name
            return new StoredNames(Set.copyOf(names), Map.copyOf(javaToMongo), Map.copyOf(embeddedTypes));
        } catch (RuntimeException e) {
            logger.warn("Could not build the stored field names of {}, update keys of this class are not translated", cls, e);
            return StoredNames.NONE;
        }
    }

    /** same naming as {@link #getFields(Class, boolean, Class[])} */
    private String storedNameOf(Field f, boolean tcc) {
        if (f.isAnnotationPresent(Reference.class) && !".".equals(f.getAnnotation(Reference.class).fieldName())) {
            return f.getAnnotation(Reference.class).fieldName();
        }

        if (f.isAnnotationPresent(Property.class) && !".".equals(f.getAnnotation(Property.class).fieldName())) {
            return f.getAnnotation(Property.class).fieldName();
        }

        String conv = f.getName().replaceAll("\\$", "");

        if (tcc && ccc) {
            conv = convertCamelCase(f.getName());
        }

        return conv;
    }

    @SuppressWarnings("unchecked")
    public <T> T getRealObject(T o) {
        if (isProxy(o.getClass())) {
            try {
                o = (T) ((MorphiumProxyMarker) o).__getDeref();
            } catch (Exception e) {
                logger.error("Exception: ", e);
            }
        }

        return o;
    }

    public final Class getTypeOfField(Class<?> cls, String fld) {
        Field f = getField(cls, fld);

        if (f == null) {
            return null;
        }

        return f.getType();
    }

    public boolean storesLastChange(Class<?> cls) {
        return isAnnotationPresentInHierarchy(cls, LastChange.class);
    }

    public boolean storesLastAccess(Class<?> cls) {
        return isAnnotationPresentInHierarchy(cls, LastAccess.class);
    }

    public boolean storesCreation(Class<?> cls) {
        return isAnnotationPresentInHierarchy(cls, CreationTime.class);
    }

    @SuppressWarnings("unused")
    public Long getLongValue(Object o, String fld) {
        return (Long) getValue(o, fld);
    }

    @SuppressWarnings("unused")
    public String getStringValue(Object o, String fld) {
        return (String) getValue(o, fld);
    }

    @SuppressWarnings("unused")
    public Date getDateValue(Object o, String fld) {
        return (Date) getValue(o, fld);
    }

    @SuppressWarnings("unused")
    public Double getDoubleValue(Object o, String fld) {
        return (Double) getValue(o, fld);
    }

    public List<Annotation> getAllAnnotationsFromHierachy(Class<?> cls, Class <? extends Annotation > ... anCls) {
        cls = getRealClass(cls);
        List<Annotation> ret = new ArrayList<>();
        Class<?> z = cls;

        while (!z.equals(Object.class)) {
            if (z.getAnnotations().length != 0) {
                if (anCls.length == 0) {
                    ret.addAll(Arrays.asList(z.getAnnotations()));
                } else {
                    for (Annotation a : z.getAnnotations()) {
                        for (Class <? extends Annotation > ac : anCls) {
                            if (a.annotationType().equals(ac)) {
                                ret.add(a);
                            }
                        }
                    }
                }
            }

            z = z.getSuperclass();

            if (z == null) {
                break;
            }
        }

        return ret;
    }

    @SuppressWarnings({"unchecked", "unused"})
    public String getLastChangeField(Class<?> cls) {
        if (!storesLastChange(cls)) {
            return null;
        }

        List<String> lst = getFields(cls, LastChange.class);

        if (lst == null || lst.isEmpty()) {
            return null;
        }

        return lst.get(0);
    }

    @SuppressWarnings({"unchecked", "unused"})
    public String getLastAccessField(Class<?> cls) {
        if (!storesLastAccess(cls)) {
            return null;
        }

        List<String> lst = getFields(cls, LastAccess.class);

        if (lst == null || lst.isEmpty()) {
            return null;
        }

        return lst.get(0);
    }

    public String getAdditionalDataField(Class<?> cls) {
        List<String> lst = getFields(cls, AdditionalData.class);

        if (lst == null || lst.isEmpty()) {
            return null;
        }

        return lst.get(0);
    }

    @SuppressWarnings({"unchecked", "unused"})
    public String getCreationTimeField(Class<?> cls) {
        if (!storesCreation(cls)) {
            return null;
        }

        List<String> lst = getFields(cls, CreationTime.class);

        if (lst == null || lst.isEmpty()) {
            return null;
        }

        return lst.get(0);
    }

    public void callLifecycleMethod(Class <? extends Annotation > type, Object on) {
        callLifecycleMethod(type, on, new ArrayList());
    }

    private void callLifecycleMethod(Class <? extends Annotation > type, Object on, List calledOn) {
        if (on == null) {
            return;
        }

        if (isProxy(on.getClass())) {
            try {
                on = ((MorphiumProxyMarker) on).__getPureDeref();

                if (on == null) {
                    return;
                }
            } catch (Exception e) {
                logger.error("Exception: ", e);
            }
        }

        if (calledOn.contains(on)) {
            return;
        }

        calledOn.add(on);
        //No synchronized block - might cause the methods to be put twice into the
        //hashtabel - but for performance reasons, it's ok...
        Class<?> cls = on.getClass();

        //No Lifecycle annotation - no method calling
        if (!isAnnotationPresentInHierarchy(cls, Lifecycle.class)) {
            return;
        }

        List<String> flds = getFields(on.getClass());

        for (String f : flds) {
            Field field = getField(on.getClass(), f);

            if ((isAnnotationPresentInHierarchy(field.getType(), Entity.class) || isAnnotationPresentInHierarchy(field.getType(), Embedded.class)) &&
                    isAnnotationPresentInHierarchy(field.getType(), Lifecycle.class)) {
                field.setAccessible(true);

                try {
                    callLifecycleMethod(type, field.get(on), calledOn);
                } catch (IllegalAccessException e) {
                    logger.error("Exception: ", e);
                }
            }
        }

        //Already stored - should not change during runtime
        if (lifeCycleMethods.get(cls) != null) {
            if (lifeCycleMethods.get(cls).get(type) != null) {
                try {
                    lifeCycleMethods.get(cls).get(type).invoke(on);
                } catch (IllegalAccessException e) {
                    throw AnnotationAndReflectionException.of(e);
                } catch (InvocationTargetException e) {
                    if (e.getCause().getClass().equals(MorphiumAccessVetoException.class)) {
                        throw (RuntimeException) e.getCause();
                    }

                    throw AnnotationAndReflectionException.of(e);
                }
            }

            return;
        }

        Map < Class <? extends Annotation>, Method> methods = new HashMap<>();

        //Methods must be public
        for (Method m : cls.getMethods()) {
            for (Annotation a : m.getAnnotations()) {
                methods.put(a.annotationType(), m);
            }
        }

        Map < Class<?>, Map < Class <? extends Annotation >, Method >> lc = lifeCycleMethods;
        lc.put(cls, methods);
        if (methods.get(type) != null) {
            try {
                methods.get(type).invoke(on);
            } catch (IllegalAccessException | InvocationTargetException e) {
                throw AnnotationAndReflectionException.of(e);
            }
        }
        lifeCycleMethods = lc;
    }

    public boolean isAsyncWrite(Class<?> cls) {
        AsyncWrites wb = getAnnotationFromHierarchy(cls, AsyncWrites.class);
        return wb != null && wb.value();
    }

    private <T> boolean isProxy(Class <? extends T > aClass) {
        if (aClass == null) { return false; }

        return MorphiumProxyMarker.class.isAssignableFrom(aClass);
    }

    private <T> Class<?> realClassOf(Class <? extends T > superClass) {
        if (MorphiumProxyMarker.class.isAssignableFrom(superClass)) {
            return superClass.getSuperclass();
        }
        try {
            String name = superClass.getName();
            return classForName(name.substring(0, name.indexOf("$$")));
        } catch (ClassNotFoundException e) {
            throw AnnotationAndReflectionException.of(e);
        }
    }

    /** MOR-186: the failure of the read of one field, raised by the mapper */
    static RuntimeException readFailure(String message, Throwable cause) {
        return new AnnotationAndReflectionException(message, cause);
    }

    private static final class AnnotationAndReflectionException extends MorphiumException {

        private AnnotationAndReflectionException(String message, Throwable cause) {
            super(message, cause);
        }

        private AnnotationAndReflectionException(Exception e) {
            super(e);
        }

        private AnnotationAndReflectionException(String message) {
            super(message);
        }

        private static AnnotationAndReflectionException of(Exception e) {
            return new AnnotationAndReflectionException(e);
        }

        private static AnnotationAndReflectionException wrongFieldType(String fieldName, String expectedFieldType, String actualFieldType) {
            final String message = format("could not set field %s: Field has type %s got type %s", fieldName, expectedFieldType, actualFieldType);
            return new AnnotationAndReflectionException(message);
        }
    }
}
