package de.caluga.morphium.data;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.annotations.encryption.Encrypted;

import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

/**
 * Resolves the property that a derived repository method names against the class of the entity (GH-695). A name that no persistent field has is refused: passed to the database as written it
 * finds nothing, and in a negation or an {@code IsNull} condition it matches every document.
 * <p>
 * A field is found by its Java name ignoring case (Jakarta Data 1.0, 3.2.2), by any name that {@code Query.f()} accepts ({@code @Property}, {@code @Aliases}, the translated name), in a
 * registered subtype, and {@code id} means the {@code @Id} field. A field of the whole name wins over a path. A path goes through embedded documents, lists, arrays and maps with String
 * keys, with the delimiter ({@code _}, for a sort also {@code .}) between every pair of names or between none (Jakarta Data addendum 2.9). Behind a field declared as {@code Object}, an
 * interface or an {@code @AdditionalData} class, unknown names are passed as written.
 */
public final class PropertyResolver {

    /**
     * A resolved property.
     *
     * @param path             the Java names, joined by dots
     * @param storedPaths      the paths it is stored under: the current one first, then the ones with {@code @Aliases}
     * @param leaf             the last declared field on the way, which decides how an enum or an id is stored; null behind an untyped value
     * @param throughContainer whether the path goes through a list, array or map
     * @param valueClass       the class of the value at the end of the path, of its elements for a list or array; null if not known
     */
    public record Property(String path, List<String> storedPaths, Field leaf, boolean throughContainer, Class<?> valueClass) {
    }

    /** where the walk stands: the type of the value and the bindings of the type variables that it uses */
    private record Walk(Type type, Map<TypeVariable<?>, Type> bindings, List<String> path, List<String> stored, Field leaf, boolean container) {
    }

    private record Hit(Class<?> owner, Field field) {
    }

    private final AnnotationAndReflectionHelper helper;
    private final Class<?> entity;

    public PropertyResolver(AnnotationAndReflectionHelper helper, Class<?> entity) {
        this.helper = helper;
        this.entity = entity;
    }

    /**
     * The Java path of a property as a method name writes it ({@code CustomerName}, {@code Address_City}, {@code AddressCity}).
     *
     * @throws IllegalArgumentException if the entity has no such property, or if the name can be read in several ways
     */
    public String resolve(String name) {
        return find(MethodNameParser.decapitalize(name), true, true, true).path();
    }

    /** {@link #resolve} for the condition of an {@code updateBy} method: the update is a JDQL statement, which does not translate names behind a list or map */
    public String resolveUpdateCondition(String name) {
        Property property = find(MethodNameParser.decapitalize(name), true, true, true);

        if (property.throughContainer()) {
            throw new IllegalArgumentException("The condition of an updateBy method cannot name the path '" + property.path() + "' through a list or map; use @AtomicUpdate or @Query");
        }

        return property.path();
    }

    /**
     * The property of a name as it is written: a sort, a value of an {@code updateBy} method or a path that {@link #resolve} answered.
     *
     * @throws IllegalArgumentException as {@link #resolve}
     */
    public Property property(String name) {
        return find(name, false, true, true);
    }

    /**
     * The property of a {@code @Find} / {@code @Delete} parameter or {@code @By} value (MOR-236): the name as written, with the delimiter {@code _} or {@code .} between the names of a
     * path. Names written together ({@code addressCity} for {@code address.city}) are no path here (Jakarta Data 1.0, 3.2.2).
     *
     * @throws IllegalArgumentException as {@link #resolve}
     */
    public Property parameterProperty(String name) {
        return find(name, false, false, true);
    }

    /**
     * The property that a JDQL statement names (MOR-237): a field or a path with the delimiter {@code .}.
     *
     * @return empty if the entity has no such property, or a path that cannot be translated: the statement is then sent as it is written
     */
    public Optional<Property> statementProperty(String path) {
        if (path.startsWith("$") || path.indexOf('.') < 0 && step(root(), path, false) == null) {
            return Optional.empty();
        }

        try {
            return Optional.of(find(path, false, false, false));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    /** whether the path goes on behind a list or array without naming a position: {@code items.productName}, as far as the classes tell */
    public boolean crossesListWithoutPosition(String path) {
        Walk walk = root();

        for (String part : path.split("\\.", -1)) {
            Walk value = elements(walk);

            if (value != walk && (part.isEmpty() || !part.chars().allMatch(Character::isDigit))) {
                return true;
            }

            try {
                walk = step(walk, part, false);
            } catch (IllegalArgumentException e) {
                return false;
            }

            if (walk == null) {
                return false;
            }
        }

        return false;
    }

    private Walk root() {
        return new Walk(entity, new HashMap<>(), List.of(), List.of(""), null, false);
    }

    private Property find(String name, boolean methodName, boolean compoundNames, boolean asWrittenForAdditionalData) {
        Walk root = root();
        // $natural and the like are no property
        if (name.startsWith("$")) {
            return new Property(name, List.of(name), null, false, null);
        }

        Walk direct = step(root, name, methodName);

        if (direct != null) {
            return property(direct);
        }

        String delimiter = name.indexOf('.') >= 0 ? "\\." : name.indexOf('_') >= 0 ? "_" : null;

        if (delimiter != null) {
            Walk walk = root;
            String[] parts = name.split(delimiter, -1);

            for (int i = 0; i < parts.length && walk != null; i++) {
                String part = methodName ? MethodNameParser.decapitalize(parts[i]) : parts[i];
                Walk next = part.isEmpty() ? null : step(walk, part, methodName);

                if (next == null && i > 0 && isOpen(walk)) {
                    return asWritten(walk, parts, i, methodName);
                }

                walk = next;
            }

            if (walk != null) {
                return property(walk);
            }
        } else if (compoundNames) {
            Map<String, Property> readings = new LinkedHashMap<>();
            List<String> blocked = new ArrayList<>();
            compound(root, camelCaseWords(name), 0, readings, blocked);

            if (readings.size() == 1) {
                return readings.values().iterator().next();
            }

            if (readings.size() > 1) {
                throw new IllegalArgumentException("The field '" + name + "' of " + entity.getSimpleName() + " is ambiguous, it can be " + String.join(" or ", readings.keySet())
                        + ": write the path with _ between the names");
            }

            if (!blocked.isEmpty()) {
                throw new IllegalArgumentException(blocked.get(0));
            }
        }

        if (asWrittenForAdditionalData && helper.hasAdditionalData(entity)) {
            return new Property(name, List.of(name), null, false, null);
        }

        if (delimiter != null && !readings(name.split(delimiter, -1)).isEmpty()) {
            throw new IllegalArgumentException("Unknown field '" + name + "' of " + entity.getSimpleName() + ": use the delimiter between every pair of names of a path or not at all");
        }

        throw new IllegalArgumentException("Unknown field '" + name + "' of " + entity.getSimpleName() + " (known fields: " + knownFields(entity) + ")");
    }

    private Map<String, Property> readings(String[] parts) {
        StringBuilder joined = new StringBuilder(parts[0]);

        for (int i = 1; i < parts.length; i++) {
            joined.append(Character.toUpperCase(parts[i].isEmpty() ? '_' : parts[i].charAt(0))).append(parts[i].isEmpty() ? "" : parts[i].substring(1));
        }

        Map<String, Property> readings = new LinkedHashMap<>();
        compound(new Walk(entity, new HashMap<>(), List.of(), List.of(""), null, false), camelCaseWords(joined.toString()), 0, readings, new ArrayList<>());
        return readings;
    }

    /** every way to cut the words from {@code from} on into fields, one level of the path each */
    private void compound(Walk walk, List<String> words, int from, Map<String, Property> readings, List<String> blocked) {
        // the keys of a map are not known, so a map needs the delimiter
        if (isMap(walk)) {
            return;
        }

        StringBuilder part = new StringBuilder();

        for (int i = from; i < words.size(); i++) {
            part.append(words.get(i));
            Walk next;

            try {
                next = step(walk, MethodNameParser.decapitalize(part.toString()), true);
            } catch (IllegalArgumentException e) {
                blocked.add(e.getMessage());
                continue;
            }

            if (next == null) {
                continue;
            }

            if (i + 1 == words.size()) {
                Property property = property(next);
                readings.putIfAbsent(property.path(), property);
            } else {
                compound(next, words, i + 1, readings, blocked);
            }
        }
    }

    private static List<String> camelCaseWords(String name) {
        List<String> words = new ArrayList<>();
        int start = 0;

        for (int i = 1; i < name.length(); i++) {
            if (Character.isUpperCase(name.charAt(i))) {
                words.add(name.substring(start, i));
                start = i;
            }
        }

        words.add(name.substring(start));
        return words;
    }

    private Property property(Walk walk) {
        Walk value = elements(walk);
        return new Property(String.join(".", walk.path()), walk.stored(), walk.leaf(), walk.container(), value.type() == null ? null : rawClass(value.type(), value.bindings()));
    }

    private Property asWritten(Walk walk, String[] parts, int from, boolean methodName) {
        for (int i = from; i < parts.length; i++) {
            String part = methodName ? MethodNameParser.decapitalize(parts[i]) : parts[i];
            walk = new Walk(null, walk.bindings(), append(walk.path(), part), extend(walk.stored(), List.of(part)), null, walk.container());
        }

        return property(walk);
    }

    /** whether unknown names behind this value cannot be refused: its fields are not known */
    private boolean isOpen(Walk walk) {
        Walk value = elements(walk);
        Class<?> raw = rawClass(value.type(), value.bindings());
        return raw == null || raw == Object.class || raw.isInterface() && !Map.class.isAssignableFrom(raw) || !isJdk(raw) && helper.hasAdditionalData(raw);
    }

    private boolean isMap(Walk walk) {
        Walk value = elements(walk);
        Class<?> raw = rawClass(value.type(), value.bindings());
        return raw != null && Map.class.isAssignableFrom(raw);
    }

    /** the walk at the elements of the lists and arrays that it stands at */
    private Walk elements(Walk walk) {
        Walk current = walk;

        while (true) {
            Class<?> raw = rawClass(current.type(), current.bindings());

            if (raw == null || !(Collection.class.isAssignableFrom(raw) || raw.isArray() && raw != byte[].class)) {
                return current;
            }

            Type element = raw.isArray() ? (current.type() instanceof GenericArrayType g ? g.getGenericComponentType() : raw.getComponentType())
                    : typeArgument(current.type(), current.bindings(), 0);
            current = new Walk(element, current.bindings(), current.path(), current.stored(), current.leaf(), true);
        }
    }

    /** one name of a path; null if there is no such field, an exception if the path cannot go on there */
    private Walk step(Walk walk, String part, boolean methodName) {
        if (walk.leaf() != null && (walk.leaf().isAnnotationPresent(Reference.class) || walk.leaf().isAnnotationPresent(Encrypted.class))) {
            throw new IllegalArgumentException("A path cannot go through the @Reference or @Encrypted field '" + walk.leaf().getName() + "' of " + entity.getSimpleName());
        }

        Walk value = elements(walk);
        Class<?> raw = rawClass(value.type(), value.bindings());

        // a position in a list
        if (value != walk && !part.isEmpty() && part.chars().allMatch(Character::isDigit)) {
            return new Walk(value.type(), value.bindings(), append(walk.path(), part), extend(walk.stored(), List.of(part)), walk.leaf(), true);
        }

        if (raw == null) {
            return null;
        }

        if (Map.class.isAssignableFrom(raw)) {
            Class<?> key = rawClass(typeArgument(value.type(), value.bindings(), 0), value.bindings());

            if (key != null && key != String.class && key != Object.class) {
                throw new IllegalArgumentException("A path cannot name a key of the map '" + String.join(".", walk.path()) + "', its keys are no Strings");
            }

            return new Walk(typeArgument(value.type(), value.bindings(), 1), value.bindings(), append(walk.path(), part), extend(walk.stored(), List.of(part)), walk.leaf(), true);
        }

        if (isJdk(raw) && !raw.isInterface()) {
            return null;
        }

        Hit hit = lookup(raw, part);

        if (hit == null) {
            return null;
        }

        Field field = hit.field();
        Map<TypeVariable<?>, Type> bindings = bind(value.type(), hit.owner(), value.bindings());
        List<String> names = new ArrayList<>();
        names.add(helper.getMongoFieldName(hit.owner(), field.getName()));
        Aliases aliases = field.getAnnotation(Aliases.class);

        if (aliases != null) {
            names.addAll(List.of(aliases.value()));
        }

        return new Walk(field.getGenericType(), bindings, append(walk.path(), field.getName()), extend(walk.stored(), names), field, value.container());
    }

    private static List<String> append(List<String> path, String part) {
        List<String> result = new ArrayList<>(path);
        result.add(part);
        return result;
    }

    /** every combination of the paths so far with the names of the next level */
    private static List<String> extend(List<String> paths, List<String> names) {
        List<String> result = new ArrayList<>();

        for (String path : paths) {
            for (String name : names) {
                String next = path.isEmpty() ? name : path + "." + name;

                if (!result.contains(next)) {
                    result.add(next);
                }
            }
        }

        return result;
    }

    private static boolean isJdk(Class<?> type) {
        return type.isPrimitive() || type.isArray() || type.isEnum() || type.getName().startsWith("java.");
    }

    /** the type variables of the class that declares the field, seen from the declared type of the value */
    private static Map<TypeVariable<?>, Type> bind(Type type, Class<?> owner, Map<TypeVariable<?>, Type> bindings) {
        Map<TypeVariable<?>, Type> result = new HashMap<>(bindings);

        if (type instanceof ParameterizedType p && p.getRawType() instanceof Class<?> raw) {
            for (int i = 0; i < raw.getTypeParameters().length; i++) {
                result.put(raw.getTypeParameters()[i], p.getActualTypeArguments()[i]);
            }
        }

        for (Class<?> c = owner; c != null; c = c.getSuperclass()) {
            if (c.getGenericSuperclass() instanceof ParameterizedType p && p.getRawType() instanceof Class<?> raw) {
                for (int i = 0; i < raw.getTypeParameters().length; i++) {
                    result.put(raw.getTypeParameters()[i], p.getActualTypeArguments()[i]);
                }
            }
        }

        return result;
    }

    private static Class<?> rawClass(Type type, Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof Class<?> c) {
            return c;
        }

        if (type instanceof ParameterizedType p) {
            return rawClass(p.getRawType(), bindings);
        }

        if (type instanceof TypeVariable<?> v) {
            Type bound = bindings.get(v);
            return bound != null && bound != v ? rawClass(bound, bindings) : rawClass(v.getBounds()[0], bindings);
        }

        if (type instanceof WildcardType w) {
            return rawClass(w.getUpperBounds()[0], bindings);
        }

        if (type instanceof GenericArrayType g) {
            Class<?> component = rawClass(g.getGenericComponentType(), bindings);
            return component == null ? null : component.arrayType();
        }

        return null;
    }

    private static Type typeArgument(Type type, Map<TypeVariable<?>, Type> bindings, int index) {
        if (type instanceof TypeVariable<?> v && bindings.containsKey(v)) {
            return typeArgument(bindings.get(v), bindings, index);
        }

        return type instanceof ParameterizedType p && p.getActualTypeArguments().length > index ? p.getActualTypeArguments()[index] : null;
    }

    /** whether the field is a property: static, transient and {@code @Transient} fields are not stored */
    public static boolean isPersistent(Field field) {
        return !Modifier.isStatic(field.getModifiers()) && !Modifier.isTransient(field.getModifiers()) && !field.isAnnotationPresent(Transient.class);
    }

    private List<Class<?>> withSubtypes(Class<?> type) {
        List<Class<?>> types = new ArrayList<>();
        types.add(type);
        types.addAll(helper.getRegisteredSubtypes(type));
        return types;
    }

    /** the field of the class or of one of its registered subtypes, null if there is none */
    private Hit lookup(Class<?> type, String name) {
        for (Class<?> c : withSubtypes(type)) {
            if (c.isInterface()) {
                continue;
            }

            Field ignoringCase = null;

            for (Field f : helper.getAllFields(c)) {
                if (isPersistent(f) && f.getName().equals(name)) {
                    return new Hit(c, f);
                }

                if (ignoringCase == null && isPersistent(f) && f.getName().equalsIgnoreCase(name)) {
                    ignoringCase = f;
                }
            }

            if (ignoringCase != null) {
                return new Hit(c, ignoringCase);
            }

            // @Property, @Reference and @Version names, @Aliases, the translated name, _id
            Field stored = helper.getFieldOrNull(c, name);

            if (stored != null && isPersistent(stored)) {
                return new Hit(c, stored);
            }
        }

        // "id(this)" is By.ID of Jakarta Data
        if (name.equalsIgnoreCase("id") || name.equalsIgnoreCase("id(this)")) {
            for (Field f : helper.getAllFields(type)) {
                if (f.isAnnotationPresent(Id.class)) {
                    return new Hit(type, f);
                }
            }
        }

        return null;
    }

    private String knownFields(Class<?> type) {
        TreeSet<String> names = new TreeSet<>();

        for (Field f : helper.getAllFields(type)) {
            if (isPersistent(f)) {
                names.add(f.getName());
            }
        }

        return String.join(", ", names);
    }
}
