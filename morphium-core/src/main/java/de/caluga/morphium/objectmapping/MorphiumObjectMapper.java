package de.caluga.morphium.objectmapping;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.NameProvider;
import de.caluga.morphium.json.JsonParseException;

import java.io.IOException;
import java.util.Map;

/**
 * User: Stpehan Bösebeck
 * Date: 26.03.12
 * Time: 11:24
 * <p>
 * Maps objects to Mongo
 */
public interface MorphiumObjectMapper {

    String getCollectionName(Class cls);

    Map<String, Object> serialize(Object o);

    /** what is stored for the value of a {@code @Reference} field; stores referenced entities that are new, if the annotation says so */
    default Object marshallReference(java.lang.reflect.Field field, Object value) {
        throw new UnsupportedOperationException(getClass().getName() + " cannot write a @Reference field");
    }

    /**
     * The stored form of the value of an {@code @Encrypted} field, as {@link #serialize(Object)} writes it.
     *
     * @param cls       the class that holds the field
     * @param fieldName the name the field is stored under
     * @param value     the value, not null
     */
    default byte[] encryptField(Class<?> cls, String fieldName, java.lang.reflect.Field field, Object value) {
        throw new UnsupportedOperationException("This mapper does not encrypt fields");
    }

    <T> T deserialize(Class<? extends T> cls, Map<String, Object> o);

    @SuppressWarnings("RedundantThrows")
    <T> T deserialize(Class<? extends T> cls, String json) throws JsonParseException, IOException;

    /**
     * get current name provider for class
     *
     * @param cls - class
     * @return configured name provider in @Entity or currently set one
     */
    @SuppressWarnings("UnusedDeclaration")
    NameProvider getNameProviderForClass(Class<?> cls);

    /**
     * override settings vor name Provider from @Entity
     *
     * @param cls - class
     * @param np  the name Provider to use
     */
    void setNameProviderForClass(Class<?> cls, NameProvider np);

    <T> void registerCustomMapperFor(Class<T> cls, MorphiumTypeMapper<T> map);

    void deregisterCustomMapperFor(Class cls);

    /**
     * If a custom type mapper is registered for the value's class, marshalls the
     * value through that mapper. Otherwise returns the value unchanged.
     * This is used by the query builder to ensure query parameter values
     * (e.g. LocalDateTime) are serialized consistently with how they are stored.
     */
    Object marshallIfCustomMapped(Object value);

    /**
     * The value that is stored for an enum in a field, or in a query or an update on that field: its name or its ordinal, as the {@code @Enumerated} of the field or the setting
     * {@code objectMappingSettings().getEnumType()} says (MOR-093).
     *
     * @param field the Java field, null if there is none: the setting decides
     */
    Object marshallEnum(java.lang.reflect.Field field, Enum<?> value);

    /**
     * The value of a field that is written into an update document as it is (the fields of an entity that is stored partially): an enum, or the enums in a collection or in the values of a map,
     * become what the field stores (MOR-093); every other value is returned unchanged.
     */
    default Object marshallEnumsIn(Object value, java.lang.reflect.Field field) {
        return value;
    }

    /**
     * The value of a query on a field that holds an id, in the type the field stores (MOR-132): a String for a field declared as {@code MorphiumId} becomes the {@code MorphiumId} when
     * it is the hex form of one, any other String stays the String (no exception, such a query finds nothing); a {@code MorphiumId} for a field declared as {@code String} becomes its
     * String form. Every other value, and every value for a field of another type (a field declared as {@code org.bson.types.ObjectId} too), is returned unchanged.
     * <p>
     * This is the rule of {@code Query.f(...)}; a caller that builds a condition without it uses this method to answer the same. It handles one value: for the elements of a
     * collection ({@code $in}, {@code $nin}) the caller applies it to each element.
     *
     * @param value the value of the condition, may be null
     * @param field the Java field, null if there is none: the value is returned unchanged
     */
    default Object convertIdValue(Object value, java.lang.reflect.Field field) {
        if (value == null || field == null) {
            return value;
        }

        if (value instanceof de.caluga.morphium.driver.MorphiumId && field.getType().equals(String.class)) {
            return value.toString();
        }

        if (value instanceof String && field.getType().equals(de.caluga.morphium.driver.MorphiumId.class)) {
            try {
                return new de.caluga.morphium.driver.MorphiumId((String) value);
            } catch (Exception ignored) {
                // no id: the String stays, as it always did
            }
        }

        return value;
    }

    /** {@link #marshallUpdateValue(Object)} for the value of the given field: the enums in it are stored as the field says (MOR-093) */
    default Object marshallUpdateValue(Object value, java.lang.reflect.Field field) {
        return marshallUpdateValue(value);
    }

    /** {@link #marshallUpdateElement(Object)} for an element of the given field */
    default Object marshallUpdateElement(Object value, java.lang.reflect.Field field) {
        return marshallUpdateElement(value);
    }

    /** {@link #marshallUpdatePullOperand(Object)} for the given field */
    default Object marshallUpdatePullOperand(Object operand, java.lang.reflect.Field field) {
        return marshallUpdatePullOperand(operand);
    }

    /**
     * Whether a custom type mapper is registered for the given class - i.e. whether
     * {@link #marshallIfCustomMapped(Object)} would route a value of it through a mapper.
     * Lets callers branch on mappability without invoking the mapper (which may be expensive,
     * and whose result they might need to hand to a different code path anyway).
     *
     * <p>Default returns {@code false} so external implementations of this interface keep
     * compiling and degrade to the pre-#335 pass-through behaviour.
     */
    default boolean isCustomMapped(Class<?> cls) {
        return false;
    }

    /**
     * Prepares the value of a WHOLE FIELD of an update document ({@code $set}, {@code $setOnInsert}, {@code $inc}, {@code $min}, ...) for the wire encoder, in the
     * shape {@code store()} writes for a field of that value (#335): a custom-mapped value ({@code LocalDate}, {@code Instant}, {@code BigDecimal},
     * {@code AtomicInteger}, ...) is the bare output of its type mapper, entities and embedded objects become documents with {@code class_name} (an entity keeps its
     * {@code _id}), enums become their constant name. The members of Lists, Sets, arrays and Maps are marshalled with {@link #marshallUpdateElement(Object)}; the
     * containers are copied (Maps with String keys, an enum key is written by name), a {@code MorphiumId} inside a container becomes an {@code ObjectId}. Everything
     * else is passed through.
     * <p>
     * The method is idempotent and never modifies its argument.
     *
     * @param value the value, may be null
     * @return the value as it can be handed to the driver
     * @throws IllegalArgumentException for a map with a key that is neither a String nor an enum
     */
    /**
     * MOR-270: whether the document this mapper stores for a value of the class compares in the order of the values, as the built-in mappers of {@code Instant} and
     * {@code LocalDateTime} write it. A range on a member of a list or map is only possible then.
     */
    default boolean isStoredAsOrderedDocument(Class<?> cls) {
        return false;
    }

    Object marshallUpdateValue(Object value);

    /**
     * As {@link #marshallUpdateValue(Object)}, for a value that is ONE ELEMENT of a container ({@code $push}, {@code $addToSet}, {@code $pull}, {@code $each} members,
     * and the target of a positional path such as {@code list.$}): it has the shape {@code store()} gives the elements of a container. A custom-mapped scalar
     * is wrapped as {@code {"value": scalar}}, a map-returning mapper gets {@code class_name}, a {@code MorphiumId} becomes an {@code ObjectId}; types that
     * the mapper writes natively ({@code String}, numbers, {@code Date}, ...) are not mapped. A {@code Short} is not wrapped: it is the number, as a field is (MOR-173).
     *
     * @param value the element, may be null
     * @return the element as it can be handed to the driver
     */
    default Object marshallUpdateElement(Object value) {
        return ((java.util.List<?>) marshallUpdateValue(java.util.Collections.singletonList(value))).get(0);
    }

    /**
     * The operand of a {@code $pull}: either an element (equal to the elements to remove, {@link #marshallUpdateElement(Object)}) or a CONDITION. A map without
     * {@code $}-keys is a condition on the fields of embedded documents, its values are fields ({@link #marshallUpdateValue(Object)}); a map with
     * {@code $}-keys ({@code {$gte: date}}) is a condition on the elements themselves: its operands are marshalled as fields and, if the elements are stored wrapped
     * ({@code {"value": scalar}}, i.e. the operands are custom-mapped scalars), the condition is rewritten to {@code {"value": {$gte: ...}}} so that it matches.
     * A {@code Short} is stored as the number, so a condition on it is not rewritten (MOR-173).
     */
    default Object marshallUpdatePullOperand(Object operand) {
        return marshallUpdateElement(operand);
    }

    void setAnnotationHelper(AnnotationAndReflectionHelper an);

    Morphium getMorphium();

    void setMorphium(Morphium m);


    Class<?> getClassForCollectionName(String collectionName);
}
