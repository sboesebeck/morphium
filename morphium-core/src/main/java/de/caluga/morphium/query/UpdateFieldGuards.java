package de.caluga.morphium.query;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.MorphiumStorageListener.UpdateTypes;
import de.caluga.morphium.annotations.Enumerated;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.encryption.Encrypted;

import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.bson.types.Binary;

/**
 * The refusals that every update entry point shares (MOR-049): the update document mapper ({@code findOneAndUpdate(Map)}, the update builder) and the writers behind
 * {@code Query.set}, {@code push} and {@code pushAll}. An entity for a {@code @Reference} field would be embedded as a full document, and a plaintext value for an
 * {@code @Encrypted} field bypasses the encryption and cannot be read back. Both are an {@link IllegalArgumentException} before anything is written.
 */
public final class UpdateFieldGuards {
    private static final Set<String> REFERENCE_CHECKED_OPERATORS = Set.of("$set", "$setOnInsert", "$push", "$addToSet");
    private static final Set<String> ENCRYPTION_CHECKED_OPERATORS = Set.of("$set", "$setOnInsert", "$push", "$addToSet", "$pull", "$pullAll", "$inc", "$mul", "$min", "$max", "$bit",
            "$currentDate");

    private UpdateFieldGuards() {
    }

    /**
     * GH-593: no update writes the plain text of an {@code @Encrypted} field. Refused are a path that names such a field or something inside it (through embedded
     * documents, lists, arrays, maps and positional segments), and a raw Map (also inside lists and maps) that sets one. Entities and embedded values are fine: the
     * mapper encrypts their fields. A field declared as {@code Object} (or a {@code Map<String, Object>}) has no known structure and is not looked into.
     *
     * @param path  the field name or dotted path as given, Java or stored names
     * @param value the value as given by the caller, before it is marshalled; {@code $pull}/{@code $pullAll} take a condition, which is not looked at
     */
    public static void rejectEncrypted(AnnotationAndReflectionHelper helper, Class<?> type, String path, String operator, Object value) {
        if (path == null) {
            return;
        }

        Type target = typeAt(helper, type, path);

        if (target == ENCRYPTED) {
            throw refusal(type, path, operator);
        }

        if (!operator.startsWith("$pull")) {
            String plain = plainPath(helper, target, value, path);

            if (plain != null) {
                throw refusal(type, plain, operator);
            }
        }
    }

    /** a whole document that is written for {@code type} without the mapper ({@code storeMap}, {@code saveMaps}): an encrypted field must hold the encrypted form (bytes) */
    public static void rejectEncryptedDocument(AnnotationAndReflectionHelper helper, Class<?> type, Map<?, ?> document, String operation) {
        String plain = plainPath(helper, type, document, "");

        if (plain != null) {
            throw refusal(type, plain, operation);
        }
    }

    /**
     * {@code $rename} writes no value, but it can move a plaintext one into an encrypted field: the target may only be encrypted (or hold encrypted fields) if the
     * source is a field of the same kind.
     */
    public static void rejectEncryptedRename(AnnotationAndReflectionHelper helper, Class<?> type, String from, String to) {
        if (from == null || to == null) {
            return;
        }

        Type source = typeAt(helper, type, from);
        Type target = typeAt(helper, type, to);

        if (target == ENCRYPTED && source != ENCRYPTED || target != ENCRYPTED && holdsEncrypted(helper, target, new HashSet<>()) && !target.equals(source)) {
            throw refusal(type, to, "$rename");
        }
    }

    /** an upsert writes the values that its filter asks for into the new document */
    public static void rejectEncryptedUpsertFilter(AnnotationAndReflectionHelper helper, Class<?> type, Map<?, ?> filter) {
        if (filter == null) {
            return;
        }

        for (Map.Entry<?, ?> e : filter.entrySet()) {
            String key = String.valueOf(e.getKey());
            Object value = e.getValue();

            if (key.equals("$and") || key.equals("$or") && value instanceof List<?> branches && branches.size() == 1) {
                if (value instanceof List<?> list) {
                    for (Object branch : list) {
                        if (branch instanceof Map<?, ?> map) {
                            rejectEncryptedUpsertFilter(helper, type, map);
                        }
                    }
                }
            } else if (!key.startsWith("$")) {
                // of the conditions of a field only equality gets into the document
                if (value instanceof Map<?, ?> condition && condition.keySet().stream().anyMatch(k -> String.valueOf(k).startsWith("$"))) {
                    for (String op : List.of("$eq", "$in", "$all")) {
                        rejectEncrypted(helper, type, condition.get(op), key);
                    }
                } else {
                    rejectEncrypted(helper, type, value, key);
                }
            }
        }
    }

    private static void rejectEncrypted(AnnotationAndReflectionHelper helper, Class<?> type, Object filterValue, String key) {
        if (filterValue != null) {
            rejectEncrypted(helper, type, key, "the filter of an upsert", filterValue);
        }
    }

    /**
     * An update document that is sent as it is (a custom bulk request): the same refusals. Values in the encrypted form (bytes, as {@code serialize()} produces them) are
     * accepted.
     */
    public static void rejectEncryptedRawUpdate(AnnotationAndReflectionHelper helper, Class<?> type, Map<?, ?> update) {
        for (Map.Entry<?, ?> op : update.entrySet()) {
            String operator = String.valueOf(op.getKey());

            if (!operator.startsWith("$")) {
                // a replacement document
                rejectEncryptedDocument(helper, type, update, "a replacement");
                return;
            }

            if (operator.equals("$unset") || operator.equals("$pop") || !(op.getValue() instanceof Map<?, ?> fields)) {
                continue;
            }

            for (Map.Entry<?, ?> f : fields.entrySet()) {
                String path = String.valueOf(f.getKey());
                Object value = f.getValue();

                if (operator.equals("$rename")) {
                    rejectEncryptedRename(helper, type, path, String.valueOf(value));
                } else if (!((operator.equals("$set") || operator.equals("$setOnInsert")) && isEncryptedForm(value))) {
                    rejectEncrypted(helper, type, path, operator, value);
                }
            }
        }
    }

    private static boolean isEncryptedForm(Object value) {
        return value instanceof byte[] || value instanceof Binary;
    }

    private static IllegalArgumentException refusal(Class<?> type, String path, String operator) {
        return new IllegalArgumentException("Field '" + path + "' of " + type.getName() + " is @Encrypted: " + operator
                                            + " would write a plaintext value that bypasses the encryption and cannot be read back. Store the entity instead.");
    }

    /** marks a path that ends in or runs through an encrypted field */
    private static final Type ENCRYPTED = new Type() {
    };

    /**
     * The declared type of the member at a path, or null if the path ends in a field: a member is what a condition on a list, set or array field is compared with, an
     * element at a positional segment, and a value of a map. Below a value of a map that is declared as {@code Object} every path is a member of it.
     */
    static Type memberTypeAt(AnnotationAndReflectionHelper helper, Type root, String path) {
        return memberTypeAt(helper, root, path.split("\\.", -1), 0, false);
    }

    private static Type memberTypeAt(AnnotationAndReflectionHelper helper, Type type, String[] segments, int i, boolean member) {
        Class<?> raw = type == null ? null : rawClass(type);

        if (raw == null) {
            return null;
        }

        boolean container = Collection.class.isAssignableFrom(raw) || raw.isArray();

        if (i == segments.length) {
            if (container) {
                return elementType(type);
            }

            return member ? type : null;
        }

        if (container) {
            boolean positional = isPositional(segments[i]);
            return memberTypeAt(helper, elementType(type), segments, positional ? i + 1 : i, positional);
        }

        if (Map.class.isAssignableFrom(raw)) {
            return memberTypeAt(helper, valueType(type), segments, i + 1, true);
        }

        if (raw == Object.class) {
            return member ? Object.class : null;
        }

        Type ret = null;

        for (Class<?> c : withSubtypes(helper, raw)) {
            Field field = fieldOf(helper, c, segments[i]);

            if (field == null || field.isAnnotationPresent(Reference.class) || field.isAnnotationPresent(Encrypted.class)) {
                continue;
            }

            Type found = memberTypeAt(helper, field.getGenericType(), segments, i + 1, false);

            if (found != null) {
                ret = found;
            }
        }

        return ret;
    }

    /** the declared type at a path, {@link #ENCRYPTED}, or null if it is not known */
    private static Type typeAt(AnnotationAndReflectionHelper helper, Type root, String path) {
        return typeAt(helper, root, path.split("\\.", -1), 0);
    }

    private static Type typeAt(AnnotationAndReflectionHelper helper, Type type, String[] segments, int i) {
        if (i == segments.length || type == null) {
            return type;
        }

        Class<?> raw = rawClass(type);

        if (raw == null) {
            return null;
        }

        if (Collection.class.isAssignableFrom(raw) || raw.isArray()) {
            return typeAt(helper, elementType(type), segments, isPositional(segments[i]) ? i + 1 : i);
        }

        if (Map.class.isAssignableFrom(raw)) {
            return typeAt(helper, valueType(type), segments, i + 1);
        }

        Type ret = null;

        // a polymorphic value may be of a subclass, which declares the field
        for (Class<?> c : withSubtypes(helper, raw)) {
            Field field = fieldOf(helper, c, segments[i]);

            if (field == null) {
                continue;
            }

            if (field.isAnnotationPresent(Encrypted.class)) {
                return ENCRYPTED;
            }

            if (field.isAnnotationPresent(Reference.class)) {
                continue;
            }

            Type found = typeAt(helper, field.getGenericType(), segments, i + 1);

            if (found == ENCRYPTED) {
                return ENCRYPTED;
            }

            ret = ret == null ? found : ret;
        }

        return ret;
    }

    /**
     * The entity field that decides how an enum at a path is stored (GH-654): the last declared field on the way, so that indexes, positional segments and map keys give the
     * container they are in. The path goes through embedded documents, lists, arrays, maps and registered subtypes, with Java names, stored names or aliases. For a name
     * without a dot this is the field of that name.
     *
     * @return the field, or null if the path is not known or subtypes declare it with another type or another {@code @Enumerated}
     */
    public static Field enumFieldAt(AnnotationAndReflectionHelper helper, Class<?> type, String path) {
        if (path == null || path.indexOf('.') < 0) {
            return helper.getFieldOrNull(type, path);
        }

        return enumFieldAt(helper, type, null, path.split("\\.", -1), 0);
    }

    private static Field enumFieldAt(AnnotationAndReflectionHelper helper, Type type, Field last, String[] segments, int i) {
        if (i == segments.length) {
            return last;
        }

        Class<?> raw = type == null ? null : rawClass(type);

        if (raw == null) {
            return null;
        }

        if (Collection.class.isAssignableFrom(raw) || raw.isArray()) {
            return enumFieldAt(helper, elementType(type), last, segments, isPositional(segments[i]) ? i + 1 : i);
        }

        if (Map.class.isAssignableFrom(raw)) {
            return enumFieldAt(helper, valueType(type), last, segments, i + 1);
        }

        Field ret = null;

        for (Class<?> c : withSubtypes(helper, raw)) {
            Field field = fieldOf(helper, c, segments[i]);

            // what is behind a reference or an encrypted field is not stored as it is declared
            if (field == null || i + 1 < segments.length && (field.isAnnotationPresent(Reference.class) || field.isAnnotationPresent(Encrypted.class))) {
                continue;
            }

            Field found = i + 1 == segments.length ? field : enumFieldAt(helper, field.getGenericType(), field, segments, i + 1);

            if (found == null) {
                continue;
            }

            if (ret != null && !(ret.getGenericType().equals(found.getGenericType()) && Objects.equals(ret.getAnnotation(Enumerated.class), found.getAnnotation(Enumerated.class)))) {
                return null;
            }

            ret = found;
        }

        return ret;
    }

    /** the path of the first encrypted field that a raw Map in {@code value} sets, null if there is none */
    private static String plainPath(AnnotationAndReflectionHelper helper, Type type, Object value, String path) {
        Class<?> raw = type == null ? null : rawClass(type);

        if (raw == null || value == null) {
            return null;
        }

        boolean container = Collection.class.isAssignableFrom(raw) || raw.isArray();

        if (value instanceof Collection<?> || value instanceof Object[]) {
            Collection<?> elements = value instanceof Collection<?> c ? c : java.util.Arrays.asList((Object[]) value);
            Type element = container ? elementType(type) : type;

            for (Object o : elements) {
                String found = plainPath(helper, element, o, path);

                if (found != null) {
                    return found;
                }
            }

            return null;
        }

        if (!(value instanceof Map<?, ?> map)) {
            return null;
        }

        if (container) {
            return plainPath(helper, elementType(type), value, path);
        }

        for (Map.Entry<?, ?> e : map.entrySet()) {
            String key = String.valueOf(e.getKey());
            Object member = e.getValue();
            Type memberType;

            if (Map.class.isAssignableFrom(raw)) {
                memberType = valueType(type);
            } else if (key.startsWith("$")) {
                memberType = type;
            } else {
                memberType = typeAt(helper, type, key);
            }

            String memberPath = path.isEmpty() ? key : path + "." + key;

            if (memberType == ENCRYPTED) {
                if (member != null && !isEncryptedForm(member)) {
                    return memberPath;
                }
            } else {
                String found = plainPath(helper, memberType, member, memberPath);

                if (found != null) {
                    return found;
                }
            }
        }

        return null;
    }

    private static boolean holdsEncrypted(AnnotationAndReflectionHelper helper, Type type, Set<Class<?>> seen) {
        Class<?> raw = type == null ? null : rawClass(type);

        if (raw == null) {
            return false;
        }

        if (Collection.class.isAssignableFrom(raw) || raw.isArray()) {
            return holdsEncrypted(helper, elementType(type), seen);
        }

        if (Map.class.isAssignableFrom(raw)) {
            return holdsEncrypted(helper, valueType(type), seen);
        }

        for (Class<?> c : withSubtypes(helper, raw)) {
            if (c.getName().startsWith("java.") || c.isPrimitive() || c.isEnum() || !seen.add(c)) {
                continue;
            }

            for (Field f : helper.getAllFields(c)) {
                if (f.isAnnotationPresent(Encrypted.class)
                        || !java.lang.reflect.Modifier.isStatic(f.getModifiers()) && !f.isAnnotationPresent(Reference.class) && holdsEncrypted(helper, f.getGenericType(), seen)) {
                    return true;
                }
            }
        }

        return false;
    }

    private static Set<Class<?>> withSubtypes(AnnotationAndReflectionHelper helper, Class<?> type) {
        Set<Class<?>> ret = new LinkedHashSet<>();

        if (type == Object.class || type.isPrimitive() || type.isEnum() || type.getName().startsWith("java.")) {
            return ret;
        }

        Class<?> real = helper.getRealClass(type);
        ret.add(real);
        ret.addAll(helper.getRegisteredSubtypes(real));
        return ret;
    }

    /** the field a path segment names: by its Java name, an alias, or the name it is stored under */
    private static Field fieldOf(AnnotationAndReflectionHelper helper, Class<?> type, String name) {
        Field field = helper.getFieldOrNull(type, name);

        if (field != null) {
            return field;
        }

        for (Field f : helper.getAllFields(type)) {
            if (helper.resolveStoredFieldName(type, f.getName()).equals(name)) {
                return f;
            }
        }

        return null;
    }

    private static boolean isPositional(String segment) {
        return segment.startsWith("$") || !segment.isEmpty() && segment.chars().allMatch(Character::isDigit);
    }

    static Class<?> rawClass(Type type) {
        if (type instanceof Class<?> c) {
            return c;
        }

        if (type instanceof ParameterizedType p) {
            return rawClass(p.getRawType());
        }

        if (type instanceof WildcardType w) {
            return rawClass(w.getUpperBounds()[0]);
        }

        if (type instanceof TypeVariable<?> v) {
            return rawClass(v.getBounds()[0]);
        }

        if (type instanceof GenericArrayType) {
            return Object[].class;
        }

        return null;
    }

    private static Type elementType(Type type) {
        if (type instanceof GenericArrayType a) {
            return a.getGenericComponentType();
        }

        if (type instanceof Class<?> c && c.isArray()) {
            return c.getComponentType();
        }

        return type instanceof ParameterizedType p ? p.getActualTypeArguments()[0] : Object.class;
    }

    private static Type valueType(Type type) {
        return type instanceof ParameterizedType p && p.getActualTypeArguments().length == 2 ? p.getActualTypeArguments()[1] : Object.class;
    }

    /**
     * The refusals for the members of one operator of an update ({@code $set: {...}}), shared by the update document mapper and by {@code set()} with an operator map
     * (GH-652). {@code $unset} and every other operator that writes no value pass.
     *
     * @param fields field name or path (String or enum) -> value, as the caller gave them
     */
    public static void guardOperatorMap(AnnotationAndReflectionHelper helper, Class<?> type, String operator, Map<?, ?> fields) {
        for (Map.Entry<?, ?> f : fields.entrySet()) {
            String path = f.getKey() instanceof Enum<?> e ? e.name() : String.valueOf(f.getKey());
            Object value = f.getValue();

            if (ENCRYPTION_CHECKED_OPERATORS.contains(operator)) {
                rejectEncrypted(helper, type, path, operator, value);
            } else if (operator.equals("$rename") && value instanceof String target) {
                rejectEncryptedRename(helper, type, path, target);
            }

            if (REFERENCE_CHECKED_OPERATORS.contains(operator)) {
                rejectEntityForReference(helper, type, helper.getFieldOrNull(type, path), path, operator, value);
            }
        }
    }

    /** @param target the field that {@code fieldName} names, or {@code null} for an unknown or a nested one: nothing is checked then */
    public static void rejectEntityForReference(AnnotationAndReflectionHelper helper, Class<?> type, Field target, String fieldName, String operator, Object value) {
        if (target != null && target.isAnnotationPresent(Reference.class) && containsEntity(helper, value)) {
            throw new IllegalArgumentException("Field '" + fieldName + "' of " + type.getName() + " is a @Reference: " + operator
                                               + " would embed the entity as a document. Pass the id of the referenced entity (or a MorphiumReference) instead.");
        }
    }

    /**
     * The guard of the writer path ({@code Query.set}, {@code push}, {@code pushAll}, {@code pull}, ...), called on the calling thread before the value is marshalled:
     * the refusals of the update document mapper for the operator that {@code type} stands for.
     */
    public static void guardWriterUpdate(AnnotationAndReflectionHelper helper, Class<?> type, Field target, String fieldName, UpdateTypes updateType, Object value) {
        String operator = switch (updateType) {
            case PUSH -> "$push";
            case ADD_TO_SET -> "$addToSet";
            case PULL -> "$pull";
            default -> "$set";
        };
        rejectEncrypted(helper, type, fieldName, operator, value);

        if (!operator.equals("$pull")) {
            rejectEntityForReference(helper, type, target, fieldName, operator, value);
        }
    }

    private static boolean containsEntity(AnnotationAndReflectionHelper helper, Object value) {
        if (value == null) {
            return false;
        }

        if (value instanceof Map) {
            for (Object v : ((Map<?, ?>) value).values()) {
                if (containsEntity(helper, v)) {
                    return true;
                }
            }

            return false;
        }

        if (value instanceof Collection) {
            for (Object v : (Collection<?>) value) {
                if (containsEntity(helper, v)) {
                    return true;
                }
            }

            return false;
        }

        if (value.getClass().isArray() && !value.getClass().getComponentType().isPrimitive()) {
            List<Object> l = new ArrayList<>();

            for (int i = 0; i < java.lang.reflect.Array.getLength(value); i++) {
                l.add(java.lang.reflect.Array.get(value, i));
            }

            return containsEntity(helper, l);
        }

        // a MorphiumReference is @Embedded, which counts as an entity for the mapper, but it is what the message asks for instead of the entity
        return !(value instanceof de.caluga.morphium.MorphiumReference) && helper.isEntity(value);
    }
}
