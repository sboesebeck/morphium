package de.caluga.morphium.query;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.driver.MorphiumId;

import java.lang.reflect.Type;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * MOR-125/MOR-126: the values that are stored for one value of a query condition on a member of a list, set or array, or on a value of a map. A member is stored in
 * another form than a field: {@code store()} writes {@code {value: x}} (with {@code class_name} for a document) for a custom mapped value, and {@code {class_name,
 * name}} for an enum in a container of {@code Object}; an update on a dotted path writes the bare form. An equality asks for all of them.
 *
 * <p>The list is the value of the {@code $in} or {@code $nin} of such a condition. For a {@code $in} that stands for an equality it also carries the value an upsert
 * has to write into the new document ({@link #seedUpsert(Map, Map)}): MongoDB takes it from an equality, not from a list of two.
 */
public final class StoredForms extends ArrayList<Object> {
    private static final long serialVersionUID = 1L;

    private final transient Object seed;

    public StoredForms(Collection<?> forms, Object seed) {
        super(forms);
        this.seed = seed;
    }

    /** the same condition with other members, for a copy of a filter */
    public StoredForms copyOf(Collection<?> members) {
        return new StoredForms(members, seed);
    }

    /**
     * Refuses a condition that cannot be asked: an {@code @Embedded} value, whose stored forms differ in their keys, and a range on a {@code BigInteger}, which would
     * compare documents.
     *
     * @throws IllegalArgumentException before anything is sent
     */
    public static void check(Morphium morphium, Object value, boolean range) {
        if (range && value instanceof BigInteger) {
            throw new IllegalArgumentException("BigInteger is stored as a document {type, value}: a range would compare documents, not numbers. Use eq/in, or store a "
                                               + "long or BigDecimal.");
        }

        if (value != null && isEmbeddedValue(morphium, value.getClass())) {
            throw new IllegalArgumentException("A value of the @Embedded class " + value.getClass().getName() + " cannot be used in a query condition: query its fields "
                                               + "(\"field.name\") or pass a Map with exactly the stored keys.");
        }
    }

    private static boolean isEmbeddedValue(Morphium morphium, Class<?> cls) {
        if (cls.isEnum() || cls.getName().startsWith("java.")) {
            return false;
        }

        AnnotationAndReflectionHelper helper = morphium.getARHelper();
        return helper.isAnnotationPresentInHierarchy(cls, Embedded.class) && !helper.isAnnotationPresentInHierarchy(cls, Entity.class)
               && !morphium.getMapper().isCustomMapped(cls);
    }

    /**
     * The stored forms of {@code value} at {@code path}. For a field, an unknown path or a value without a second form this is {@code sent} alone.
     *
     * @param value the value as the caller gave it
     * @param sent  the value as the condition sends it for a field
     */
    public static List<Object> of(Morphium morphium, Class<?> type, String path, Object value, Object sent) {
        if (value == null || type == null) {
            return List.of();
        }

        boolean isEnum = value instanceof Enum;

        // the cheap test first: every other value has one form, and the path is not looked at
        if (!isEnum && (value instanceof String || value instanceof Short || value instanceof MorphiumId || !morphium.getMapper().isCustomMapped(value.getClass()))) {
            return List.of();
        }

        AnnotationAndReflectionHelper helper = morphium.getARHelper();
        Type member = UpdateFieldGuards.memberTypeAt(helper, type, path);
        Class<?> declared = member == null ? null : UpdateFieldGuards.rawClass(member);

        if (declared == null || declared != Object.class && !org.apache.commons.lang3.ClassUtils.primitiveToWrapper(declared).isInstance(value)) {
            return List.of();
        }

        Object stored;

        if (isEnum) {
            Enum<?> constant = (Enum<?>) value;
            Class<?> enumType = constant.getDeclaringClass();

            // a container of the enum holds the name, one of something wider holds the class too
            if (declared == enumType) {
                return List.of();
            }

            Map<String, Object> typed = new LinkedHashMap<>();
            typed.put("class_name", helper.getTypeIdForClass(enumType));
            typed.put("name", constant.name());
            stored = typed;
        } else {
            if (helper.isAnnotationPresentInHierarchy(value.getClass(), Entity.class) || helper.isAnnotationPresentInHierarchy(value.getClass(), Embedded.class)) {
                return List.of();
            }

            stored = morphium.getMapper().marshallUpdateElement(value);
        }

        if (stored.equals(sent)) {
            return List.of();
        }

        return List.of(sent, stored);
    }

    /**
     * The condition of a range ({@code $lt}, {@code $lte}, {@code $gt}, {@code $gte}). MOR-270: on a member of a list, set or array and on a value of a map both
     * stored forms have to be compared.
     * <p>
     * A scalar mapped value is stored as {@code x} by an update and as {@code {value: x}} by {@code store()}: the condition becomes {@code $or} (negated:
     * {@code $nor}) of a range on the path and one on {@code path.value}. For {@code Instant} and {@code LocalDateTime} as documents both forms are documents
     * with the same keys, and the one of {@code store()} has {@code class_name} appended: {@code $gt} and {@code $lte} compare with that form, {@code $gte} and
     * {@code $lt} with the bare one, which is exact for both. A member that is declared as {@code Object} keeps the single form, its type is not known.
     *
     * @param path    the path as the caller gave it
     * @param name    the stored name of the path
     * @param given   the value as the caller gave it
     * @param sent    the value as the condition sends it for a field
     * @throws IllegalArgumentException for a mapper of the application that stores the value as a document
     */
    public static RangeCondition range(Morphium morphium, Class<?> type, String path, String name, String operator, Object given, Object sent, boolean negated) {
        List<Object> forms = of(morphium, type, path, given, sent);

        if (forms.isEmpty() || given instanceof Enum || isObjectMember(morphium, type, path)) {
            return plain(name, operator, sent, negated);
        }

        Object stored = forms.get(1);

        if (!(stored instanceof Map<?, ?> document)) {
            return plain(name, operator, sent, negated);
        }

        if (document.size() == 1 && document.containsKey("value")) {
            Map<String, Object> bare = new LinkedHashMap<>();
            bare.put(name, UtilsMap.of(operator, sent));
            Map<String, Object> wrapped = new LinkedHashMap<>();
            wrapped.put(name + ".value", UtilsMap.of(operator, document.get("value")));
            return new RangeCondition(negated ? "$nor" : "$or", new ArrayList<>(List.of(bare, wrapped)), null);
        }

        if (morphium.getMapper().isStoredAsOrderedDocument(given.getClass())) {
            boolean withClassName = operator.equals("$gt") || operator.equals("$lte");
            return plain(name, operator, withClassName ? stored : sent, negated);
        }

        throw new IllegalArgumentException(given.getClass().getName() + " is stored as a document in a list or map, a range would compare documents in an order that "
                                           + "is not known; use eq/in");
    }

    private static RangeCondition plain(String name, String operator, Object operand, boolean negated) {
        Map<String, Object> condition = UtilsMap.of(operator, operand);
        return new RangeCondition(name, negated ? UtilsMap.of("$not", condition) : condition, operand);
    }

    private static boolean isObjectMember(Morphium morphium, Class<?> type, String path) {
        Type member = UpdateFieldGuards.memberTypeAt(morphium.getARHelper(), type, path);
        return member != null && UpdateFieldGuards.rawClass(member) == Object.class;
    }

    /**
     * One entry of a filter. For a range on the path itself {@code key} is the stored name and {@code operand} what its operator is compared with; otherwise
     * {@code key} is {@code $or} or {@code $nor}, {@code value} the list of the two conditions and there is no operand.
     */
    public record RangeCondition(String key, Object value, Object operand) {
        public boolean isLogical() {
            return key.startsWith("$");
        }
    }

    /**
     * Adds to the update of an upsert what the equality conditions of its filter put into the new document when they were one equality: a {@code $setOnInsert} of the
     * value at the path. A path the update touches (itself, a parent or a child of it) is left to the update.
     *
     * @return {@code update} itself if there is nothing to add, otherwise a copy
     */
    public static Map<String, Object> seedUpsert(Map<String, Object> query, Map<String, Object> update) {
        Map<String, Object> seeds = new LinkedHashMap<>();
        collectSeeds(query, seeds);

        if (seeds.isEmpty()) {
            return update;
        }

        List<String> touched = new ArrayList<>();
        update.forEach((operator, fields) -> {
            if (fields instanceof Map<?, ?> map) {
                map.forEach((k, v) -> {
                    touched.add(String.valueOf(k));

                    // $rename names a second field in its value
                    if (operator.equals("$rename")) {
                        touched.add(String.valueOf(v));
                    }
                });
            }
        });
        seeds.keySet().removeIf(path -> touched.stream().anyMatch(t -> t.equals(path) || t.startsWith(path + ".") || path.startsWith(t + ".")));

        if (seeds.isEmpty()) {
            return update;
        }

        Map<String, Object> ret = new LinkedHashMap<>(update);
        Map<String, Object> setOnInsert = new LinkedHashMap<>();

        if (ret.get("$setOnInsert") instanceof Map<?, ?> given) {
            given.forEach((k, v) -> setOnInsert.put(String.valueOf(k), v));
        }

        setOnInsert.putAll(seeds);
        ret.put("$setOnInsert", setOnInsert);
        return ret;
    }

    private static void collectSeeds(Map<?, ?> query, Map<String, Object> seeds) {
        query.forEach((key, condition) -> {
            if (("$and".equals(key) || "$or".equals(key) && condition instanceof List<?> or && or.size() == 1) && condition instanceof List<?> branches) {
                for (Object branch : branches) {
                    if (branch instanceof Map<?, ?> map) {
                        collectSeeds(map, seeds);
                    }
                }
            } else if (condition instanceof Map<?, ?> map && map.get("$in") instanceof StoredForms forms && forms.seed != null) {
                seeds.put(String.valueOf(key), forms.seed);
            }
        });
    }
}
