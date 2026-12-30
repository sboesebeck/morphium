package de.caluga.morphium.migration;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.JavaSerialized;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.objectmapping.JavaSerialization;
import de.caluga.morphium.query.Query;
import org.bson.types.ObjectId;

import java.lang.reflect.Field;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Rewrites Java serialization blobs ({@code {_b64data: ...}}) that Morphium 6 stored for objects without mapping to the normal storage format.
 *
 * <pre>{@code
 * Map<String, Long> found = SerializedBlobs.in(morphium, Owner.class).report();       // class name -> number of blobs, writes nothing
 * long changed = SerializedBlobs.in(morphium, Owner.class).allow(Price.class).apply();
 * }</pre>
 *
 * Before {@link #apply()} the class needs its new mapping: {@code @Embedded}, or a {@code MorphiumTypeMapper}. It has to stay {@link java.io.Serializable} until the
 * migration has run, and without a fixed {@code serialVersionUID} its fields and methods must not change before. The setting {@code objectSerializationEnabled} is not
 * needed. Only allowed classes are created from a blob, see {@link #allow(Class[])}; an {@code ObjectId} needs no entry and becomes a BSON ObjectId (#581).
 * <p>
 * <b>Every blob is read and converted before the first write; if one fails, an {@link IllegalStateException} names the document and nothing is written.</b> Run it while
 * no application instance writes to the collection. It can be repeated, a second run finds nothing to do.
 */
public final class SerializedBlobs {

    private static final Set<String> BLOB_KEYS = Set.of("_b64data", "b64Data", "original_class_name", "originalClassName", "class_name", "className");

    private final Morphium morphium;
    private final Class<?> entity;
    private final Set<Class<?>> allowed = new HashSet<>();

    private SerializedBlobs(Morphium morphium, Class<?> entity) {
        this.morphium = morphium;
        this.entity = entity;
    }

    /** the documents of the collection of {@code entity} */
    public static SerializedBlobs in(Morphium morphium, Class<?> entity) {
        if (morphium == null || entity == null) {
            throw new IllegalArgumentException("morphium and the entity must not be null");
        }

        return new SerializedBlobs(morphium, entity);
    }

    /** classes that this run may create from a blob, in addition to the ones with {@link JavaSerialized}: the class itself, its superclasses and the types of its fields */
    public SerializedBlobs allow(Class<?>... classes) {
        allowed.addAll(Arrays.asList(classes));
        return this;
    }

    /** the number of blobs by the class they contain; no object is created from them and nothing is written */
    public Map<String, Long> report() {
        Map<String, Long> found = new TreeMap<>();

        for (Map<String, Object> doc : documents()) {
            replace(doc, entity, true, blob -> {
                // an ObjectId is serialized through a proxy class of the bson library: report what the user knows
                found.merge(JavaSerialization.isObjectId(blob) ? ObjectId.class.getName() : JavaSerialization.classNameOf(blob), 1L, Long::sum);
                return null;
            }, doc.get("_id"));
        }

        return found;
    }

    /**
     * Runs the migration. A blob of a {@link JavaSerialized} class without another mapping is left as it is.
     *
     * @return the number of documents that were changed
     * @throws IllegalStateException if a blob cannot be read or its class has no mapping
     */
    public long apply() {
        Map<Object, Map<String, Object>> planned = new LinkedHashMap<>();
        var settings = morphium.getConfig().objectMappingSettings();

        for (Map<String, Object> doc : documents()) {
            Object id = doc.get("_id");
            Map<?, ?> converted = (Map<?, ?>) replace(doc, entity, true, blob -> JavaSerialization.isObjectId(blob) ? JavaSerialization.readObjectId(blob)
                : JavaSerialization.read(blob, allowed, settings.getJavaSerializationMaxArrayLength(), settings.getJavaSerializationMaxDepth()), id);
            Map<String, Object> changes = new LinkedHashMap<>();

            for (Map.Entry<String, Object> e : doc.entrySet()) {
                if (converted.get(e.getKey()) != e.getValue()) {
                    changes.put(e.getKey(), converted.get(e.getKey()));
                }
            }

            if (changes.containsKey("_id")) {
                throw new IllegalStateException("The _id of the document " + id + " is a serialization blob and cannot be changed. Nothing was written.");
            }

            if (!changes.isEmpty()) {
                planned.put(id, changes);
            }
        }

        for (Map.Entry<Object, Map<String, Object>> e : planned.entrySet()) {
            Query<?> q = morphium.createQueryFor(entity).f("_id").eq(e.getKey());
            q.disableAutoValues();
            q.set(e.getValue(), false, false);
        }

        return planned.size();
    }

    private List<Map<String, Object>> documents() {
        return morphium.createQueryFor(entity).asMapList();
    }

    @FunctionalInterface
    private interface BlobReader {
        Object read(String blob) throws Exception;
    }

    /**
     * The value with the blobs in it converted; the same instance if there is none. The mapper stores a value differently as a field and as the element of a
     * collection or a map, so the declared type has to be known to tell an embedded document from a map.
     *
     * @param type    the declared type, null if it is unknown
     * @param element whether the value is an element of a collection or a map
     */
    @SuppressWarnings("unchecked")
    private Object replace(Object value, Type type, boolean element, BlobReader reader, Object id) {
        if (value instanceof List) {
            List<Object> out = new ArrayList<>();
            boolean changed = false;

            for (Object o : (List<Object>) value) {
                Object r = replace(o, lastArgument(type), true, reader, id);
                changed |= r != o;
                out.add(r);
            }

            return changed ? out : value;
        }

        if (!(value instanceof Map)) {
            return value;
        }

        Map<String, Object> map = (Map<String, Object>) value;
        Object blob = map.get("_b64data") != null ? map.get("_b64data") : map.get("b64Data");

        if (blob instanceof String && BLOB_KEYS.containsAll(map.keySet())) {
            return convert(map, (String) blob, element, reader, id);
        }

        Class<?> mapped = mappedClass(map, type);
        Map<String, Object> out = new LinkedHashMap<>();
        boolean changed = false;

        for (Map.Entry<String, Object> e : map.entrySet()) {
            Field field = mapped == null ? null : morphium.getARHelper().getField(mapped, e.getKey());
            Object r = field == null ? replace(e.getValue(), mapped == null ? lastArgument(type) : null, true, reader, id)
                : replace(e.getValue(), field.getGenericType(), false, reader, id);
            changed |= r != e.getValue();
            out.put(e.getKey(), r);
        }

        return changed ? out : value;
    }

    /** the class whose fields the document contains, null for a map */
    private Class<?> mappedClass(Map<String, Object> doc, Type type) {
        Object name = doc.get("class_name");
        Class<?> cls = type instanceof Class ? (Class<?>) type : null;

        if (name instanceof String) {
            try {
                cls = morphium.getARHelper().getClassForTypeId((String) name);
            } catch (ClassNotFoundException e) {
                // the declared type has to do
            }
        }

        return cls != null && morphium.getARHelper().isEntity(cls) ? cls : null;
    }

    /** the type of the elements of a collection, an array or a map */
    private static Type lastArgument(Type type) {
        if (type instanceof ParameterizedType) {
            Type[] arguments = ((ParameterizedType) type).getActualTypeArguments();
            return arguments[arguments.length - 1];
        }

        return type instanceof Class ? ((Class<?>) type).getComponentType() : null;
    }

    private Object convert(Map<String, Object> stored, String blob, boolean element, BlobReader reader, Object id) {
        try {
            Object o = reader.read(blob);

            if (o == null) {
                return stored;
            }

            Object converted = element ? morphium.getMapper().marshallUpdateElement(o) : morphium.getMapper().marshallUpdateValue(o);

            if (converted == o && o.getClass().isAnnotationPresent(JavaSerialized.class)) {
                return stored;
            }

            BsonEncoder.requireEncodableValue(converted);
            return converted;
        } catch (Exception e) {
            throw new IllegalStateException("The document " + id + " contains a serialization blob that cannot be migrated: " + e.getMessage() + " Nothing was written.", e);
        }
    }
}
