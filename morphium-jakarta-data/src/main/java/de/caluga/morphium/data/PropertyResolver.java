package de.caluga.morphium.data;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Transient;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/**
 * Resolves the property that a derived repository method names against the class of the entity (GH-695). A name that no persistent field has is refused: passed to the database as written it
 * finds nothing, and in a negation or an {@code IsNull} condition it matches every document.
 * <p>
 * A field is found by its Java name ignoring case (Jakarta Data 1.0, 3.2.2), by any name that {@code Query.f()} accepts ({@code @Property}, {@code @Aliases}, the translated name), in a
 * registered subtype of the entity, and {@code id} means the {@code @Id} field. An entity with {@code @AdditionalData} has keys that no field names: there an unknown name is passed as written.
 */
public final class PropertyResolver {

    private final AnnotationAndReflectionHelper helper;
    private final Class<?> entity;

    public PropertyResolver(AnnotationAndReflectionHelper helper, Class<?> entity) {
        this.helper = helper;
        this.entity = entity;
    }

    /**
     * The Java name of the property.
     *
     * @param name the property as the method name writes it ({@code CustomerName}) or as a field is named
     * @throws IllegalArgumentException if the entity has no such property
     */
    public String resolve(String name) {
        String written = MethodNameParser.decapitalize(name);
        Field field = lookup(entity, written);

        if (field != null) {
            return field.getName();
        }

        if (helper.hasAdditionalData(entity)) {
            return written;
        }

        throw new IllegalArgumentException("Unknown field '" + written + "' of " + entity.getSimpleName() + " (known fields: " + knownFields(entity) + ")");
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
    private Field lookup(Class<?> type, String name) {
        for (Class<?> c : withSubtypes(type)) {
            Field ignoringCase = null;

            for (Field f : helper.getAllFields(c)) {
                if (isPersistent(f) && f.getName().equals(name)) {
                    return f;
                }

                if (ignoringCase == null && isPersistent(f) && f.getName().equalsIgnoreCase(name)) {
                    ignoringCase = f;
                }
            }

            if (ignoringCase != null) {
                return ignoringCase;
            }

            // @Property, @Reference and @Version names, @Aliases, the translated name, _id
            Field stored = helper.getFieldOrNull(c, name);

            if (stored != null && isPersistent(stored)) {
                return stored;
            }
        }

        if (name.equalsIgnoreCase("id")) {
            for (Field f : helper.getAllFields(type)) {
                if (f.isAnnotationPresent(Id.class)) {
                    return f;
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
