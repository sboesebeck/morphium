package de.caluga.morphium.quarkus.deployment;

import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.FieldInfo;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Type;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * The build-time check of the property names of derived methods (GH-695), with what the Jandex index knows. It is lenient: what it cannot see (a type that is not indexed, an interface,
 * {@code Object}) is accepted, and {@code PropertyResolver} decides at run time.
 */
final class JandexProperties {

    private static final DotName ENTITY_ID = DotName.createSimple("de.caluga.morphium.annotations.Id");
    private static final DotName TRANSIENT = DotName.createSimple("de.caluga.morphium.annotations.Transient");
    private static final DotName ADDITIONAL_DATA = DotName.createSimple("de.caluga.morphium.annotations.AdditionalData");
    private static final DotName REFERENCE = DotName.createSimple("de.caluga.morphium.annotations.Reference");
    private static final DotName ENCRYPTED = DotName.createSimple("de.caluga.morphium.annotations.encryption.Encrypted");

    private static final Set<String> COLLECTIONS = Set.of("java.util.Collection", "java.util.List", "java.util.Set", "java.util.SortedSet", "java.util.Queue", "java.util.Deque",
            "java.util.ArrayList", "java.util.LinkedList", "java.util.HashSet", "java.util.LinkedHashSet", "java.util.TreeSet");
    private static final Set<String> MAPS = Set.of("java.util.Map", "java.util.SortedMap", "java.util.HashMap", "java.util.LinkedHashMap", "java.util.TreeMap",
            "java.util.concurrent.ConcurrentHashMap");

    /** a place in a path: a class whose fields are known, a map, a value without fields, or nothing known ({@code null}) */
    private record Node(ClassInfo type, Node mapValue, boolean unknown, Map<String, Type> bindings, boolean container, FieldInfo via) {
        boolean isMap() {
            return mapValue != null;
        }
    }

    private static final Node LEAF = new Node(null, null, false, Map.of(), false, null);
    private static final Node UNKNOWN = new Node(null, null, true, Map.of(), false, null);

    private record Found(String path, boolean container) {
    }

    private final IndexView index;
    private final ClassInfo entity;

    JandexProperties(IndexView index, ClassInfo entity) {
        this.index = index;
        this.entity = entity;
    }

    /** the Java path of a property as the method name writes it; throws only if the index shows that there is no such property */
    String resolve(String name) {
        return find(decapitalize(name)).path();
    }

    /** {@link #resolve} for the condition of an {@code updateBy} method, which cannot go through a list or map */
    String resolveUpdateCondition(String name) {
        Found found = find(decapitalize(name));

        if (found.container()) {
            throw new IllegalArgumentException("The condition of an updateBy method cannot name the path '" + found.path() + "' through a list or map; use @AtomicUpdate or @Query");
        }

        return found.path();
    }

    /** the Java path of a name as it is written: a value parameter of an {@code updateBy} method, an {@code @OrderBy} */
    String resolveValue(String name) {
        return find(name).path();
    }

    private Found find(String name) {
        if (entity == null) {
            return new Found(name, false);
        }

        Node root = new Node(entity, null, false, Map.of(), false, null);
        Node direct = step(root, name);

        if (direct != null) {
            return new Found(direct.via().name(), false);
        }

        String delimiter = name.indexOf('.') >= 0 ? "\\." : name.indexOf('_') >= 0 ? "_" : null;

        if (delimiter != null) {
            String[] parts = name.split(delimiter, -1);
            Node node = root;
            List<String> path = new ArrayList<>();
            boolean container = false;

            for (int i = 0; i < parts.length && node != null; i++) {
                String part = decapitalize(parts[i]);
                Node next = part.isEmpty() ? null : step(node, part);

                if (next == null && (node.unknown() || i > 0 && node.type() != null && isOpen(node.type()))) {
                    for (; i < parts.length; i++) {
                        path.add(decapitalize(parts[i]));
                    }

                    return new Found(String.join(".", path), container);
                }

                if (next != null) {
                    path.add(node.isMap() || node.unknown() ? part : next.via().name());
                    container |= next.container() || node.isMap();
                }

                node = next;
            }

            if (node != null) {
                return new Found(String.join(".", path), container);
            }
        } else {
            Map<String, Found> readings = new LinkedHashMap<>();
            boolean[] unsure = new boolean[1];
            compound(root, name.split("(?<!^)(?=\\p{Lu})"), 0, new ArrayList<>(), false, readings, unsure);

            if (readings.size() == 1) {
                return readings.values().iterator().next();
            }

            if (readings.size() > 1) {
                throw new IllegalArgumentException("The field '" + name + "' of " + entity.simpleName() + " is ambiguous, it can be " + String.join(" or ", readings.keySet())
                        + ": write the path with _ between the names");
            }

            if (unsure[0]) {
                return new Found(name, false);
            }
        }

        if (isOpen(entity)) {
            return new Found(name, false);
        }

        TreeSet<String> known = new TreeSet<>();

        for (ClassInfo c = entity; c != null; c = superClass(c)) {
            c.fields().stream().filter(JandexProperties::isPersistent).forEach(f -> known.add(f.name()));
        }

        throw new IllegalArgumentException("Unknown field '" + name + "' of " + entity.simpleName() + " (known fields: " + String.join(", ", known) + ")");
    }

    private void compound(Node node, String[] words, int from, List<String> path, boolean container, Map<String, Found> readings, boolean[] unsure) {
        if (node.unknown()) {
            unsure[0] = true;
            return;
        }

        if (node.isMap()) {
            return;
        }

        StringBuilder part = new StringBuilder();

        for (int i = from; i < words.length; i++) {
            part.append(words[i]);
            Node next;

            try {
                next = step(node, decapitalize(part.toString()));
            } catch (IllegalArgumentException e) {
                continue;
            }

            if (next == null) {
                continue;
            }

            path.add(next.via().name());

            if (i + 1 == words.length) {
                readings.putIfAbsent(String.join(".", path), new Found(String.join(".", path), container || next.container()));
            } else {
                compound(next, words, i + 1, path, container || next.container(), readings, unsure);
            }

            path.remove(path.size() - 1);
        }
    }

    /** one name of a path: null if the index shows no such field */
    private Node step(Node node, String part) {
        if (node.via() != null && (node.via().hasAnnotation(REFERENCE) || node.via().hasAnnotation(ENCRYPTED))) {
            throw new IllegalArgumentException("A path cannot go through the @Reference or @Encrypted field '" + node.via().name() + "' of " + entity.simpleName());
        }

        if (node.isMap()) {
            Node value = node.mapValue();
            return new Node(value.type(), value.mapValue(), value.unknown(), value.bindings(), true, node.via());
        }

        if (node.type() == null) {
            return null;
        }

        FieldInfo field = lookup(node.type(), part);

        if (field == null) {
            return null;
        }

        Node next = node(field.type(), bindings(node.type(), node.bindings()), false);
        return new Node(next.type(), next.mapValue(), next.unknown(), next.bindings(), node.container() || next.container(), field);
    }

    private Node node(Type type, Map<String, Type> bindings, boolean container) {
        switch (type.kind()) {
            case TYPE_VARIABLE -> {
                Type bound = bindings.get(type.asTypeVariable().identifier());
                return bound == null ? UNKNOWN : node(bound, bindings, container);
            }
            case ARRAY -> {
                return node(type.asArrayType().constituent(), bindings, true);
            }
            case CLASS, PARAMETERIZED_TYPE -> {
                String name = type.name().toString();
                List<Type> arguments = type.kind() == Type.Kind.PARAMETERIZED_TYPE ? type.asParameterizedType().arguments() : List.of();

                if (COLLECTIONS.contains(name)) {
                    return arguments.isEmpty() ? UNKNOWN : node(arguments.get(0), bindings, true);
                }

                if (MAPS.contains(name)) {
                    Node value = arguments.size() < 2 ? UNKNOWN : node(arguments.get(1), bindings, true);
                    return new Node(null, value, false, bindings, container, null);
                }

                if (name.equals("java.lang.Object")) {
                    return UNKNOWN;
                }

                if (name.startsWith("java.")) {
                    return LEAF;
                }

                ClassInfo info = index.getClassByName(type.name());

                if (info == null || Modifier.isInterface(info.flags())) {
                    return UNKNOWN;
                }

                if (info.isEnum()) {
                    return LEAF;
                }

                Map<String, Type> own = new HashMap<>(bindings);

                for (int i = 0; i < Math.min(arguments.size(), info.typeParameters().size()); i++) {
                    own.put(info.typeParameters().get(i).identifier(), arguments.get(i));
                }

                return new Node(info, null, false, own, container, null);
            }
            default -> {
                return LEAF;
            }
        }
    }

    /** the bindings of the type variables of the class and its superclasses */
    private Map<String, Type> bindings(ClassInfo type, Map<String, Type> outer) {
        Map<String, Type> bindings = new HashMap<>(outer);

        for (ClassInfo c = type; c != null; c = superClass(c)) {
            Type parent = c.superClassType();
            ClassInfo info = superClass(c);

            if (info != null && parent.kind() == Type.Kind.PARAMETERIZED_TYPE) {
                List<Type> arguments = parent.asParameterizedType().arguments();

                for (int i = 0; i < Math.min(arguments.size(), info.typeParameters().size()); i++) {
                    bindings.put(info.typeParameters().get(i).identifier(), arguments.get(i));
                }
            }
        }

        return bindings;
    }

    private ClassInfo superClass(ClassInfo type) {
        DotName name = type.superName();
        return name == null || name.toString().equals("java.lang.Object") ? null : index.getClassByName(name);
    }

    /** whether a class may have names that the index does not show: a superclass outside of it, or {@code @AdditionalData} */
    private boolean isOpen(ClassInfo type) {
        for (ClassInfo c = type; c != null; c = superClass(c)) {
            if (c.fields().stream().anyMatch(f -> f.hasAnnotation(ADDITIONAL_DATA))) {
                return true;
            }

            DotName parent = c.superName();

            if (parent != null && !parent.toString().equals("java.lang.Object") && index.getClassByName(parent) == null) {
                return true;
            }
        }

        return false;
    }

    static boolean isPersistent(FieldInfo field) {
        return !Modifier.isStatic(field.flags()) && !Modifier.isTransient(field.flags()) && !field.hasAnnotation(TRANSIENT);
    }

    private FieldInfo lookup(ClassInfo type, String name) {
        List<ClassInfo> types = new ArrayList<>();

        for (ClassInfo c = type; c != null; c = superClass(c)) {
            types.add(c);
        }

        types.addAll(index.getAllKnownSubclasses(type.name()));
        FieldInfo ignoringCase = null;

        for (ClassInfo c : types) {
            for (FieldInfo f : c.fields()) {
                if (isPersistent(f) && f.name().equals(name)) {
                    return f;
                }

                if (ignoringCase == null && isPersistent(f) && f.name().equalsIgnoreCase(name)) {
                    ignoringCase = f;
                }
            }
        }

        if (ignoringCase == null && (name.equalsIgnoreCase("id") || name.equals("_id"))) {
            return types.stream().flatMap(c -> c.fields().stream()).filter(f -> f.hasAnnotation(ENTITY_ID)).findFirst().orElse(null);
        }

        return ignoringCase;
    }

    private static String decapitalize(String s) {
        if (s.isEmpty() || s.length() > 1 && Character.isUpperCase(s.charAt(1))) {
            return s;
        }

        return Character.toLowerCase(s.charAt(0)) + s.substring(1);
    }
}
