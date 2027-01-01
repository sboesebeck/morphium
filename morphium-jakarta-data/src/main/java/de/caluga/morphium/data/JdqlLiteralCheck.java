package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.MorphiumId;
import org.bson.types.ObjectId;

import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Calendar;
import java.util.Date;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MOR-238: a literal of a statement that the field can never equal. In a condition it matched nothing (or, negated, every document), written by {@code UPDATE} it stored a value of
 * another type (Jakarta Data 1.0, 5.4: the operands have the same type). Parameters and {@code null} are not checked; booleans pass. Nothing is checked if the
 * type of the field cannot be told, for {@code @Reference} and {@code @Encrypted} fields, and where the application registered its own mapper. The messages name no value.
 */
final class JdqlLiteralCheck {

    /** the types for which Morphium registers a mapper itself; a mapper for any other type in the table is the application's */
    private static final Set<Class<?>> MAPPED_BY_MORPHIUM = Set.of(Character.class, Short.class, AtomicBoolean.class, AtomicInteger.class, AtomicLong.class, LocalDate.class,
            LocalTime.class, LocalDateTime.class, Timestamp.class, Instant.class, BigDecimal.class, BigInteger.class);

    private enum Kind {
        STRING, NUMBER, BOOLEAN, NAME
    }

    /** the literal: its kind and its text (the content of a string, the constant of a name) */
    private record Literal(Kind kind, String text) {

        String described() {
            return kind == Kind.NUMBER ? "number" : kind == Kind.BOOLEAN ? "boolean" : "string";
        }
    }

    private JdqlLiteralCheck() {
    }

    /**
     * Checks an operand of a condition or a HAVING condition as it is written: a literal, or a list of operands.
     *
     * @param ranged whether the condition compares the order ({@code <}, {@code BETWEEN}), which a name-stored enum has for any string
     */
    static void condition(Morphium morphium, Class<?> entity, PropertyResolver.Property property, String operand, boolean ranged) {
        if (operand == null) {
            return;
        }

        if (JdqlLiterals.isList(operand)) {
            for (String item : JdqlLiterals.splitList(operand)) {
                condition(morphium, entity, property, item, ranged);
            }

            return;
        }

        Class<?> type = checkedType(morphium, property);
        Literal literal = type == null ? null : literal(operand, type);

        if (literal != null && !matches(morphium, property, type, literal, ranged)) {
            throw refused(entity, property, type, literal.described() + " literal can never match it");
        }
    }

    /** checks the operand of LIKE, which matches strings only: a String, an enum stored by its name, and what the table does not name */
    static void like(Morphium morphium, Class<?> entity, PropertyResolver.Property property, String operand) {
        Class<?> type = checkedType(morphium, property);

        if (type == null || operand.startsWith(":") || type == String.class) {
            return;
        }

        if (type.isEnum() ? isOrdinal(morphium, property.leaf(), type) : isInTable(type)) {
            throw refused(entity, property, type, "string pattern (LIKE) can never match it");
        }
    }

    /**
     * The value that a statement writes for a literal: the value of the literal, turned into the type of the field where a condition would convert it.
     *
     * @param operand the literal as written
     * @param value   its value
     * @throws IllegalArgumentException if a field of this type cannot hold the literal
     */
    static Object written(Morphium morphium, Class<?> entity, PropertyResolver.Property property, String operand, Object value) {
        Class<?> type = checkedType(morphium, property);
        Literal literal = type == null ? null : literal(operand, type);

        if (literal == null) {
            return value;
        }

        if (!matches(morphium, property, type, literal, false)) {
            throw refused(entity, property, type, literal.described() + " literal cannot be written to it");
        }

        if (literal.kind() == Kind.STRING && (type == char.class || type == Character.class)) {
            return literal.text().charAt(0);
        }

        if (literal.kind() == Kind.STRING && type == MorphiumId.class) {
            return new MorphiumId(literal.text());
        }

        return value;
    }

    private static IllegalArgumentException refused(Class<?> entity, PropertyResolver.Property property, Class<?> type, String why) {
        return new IllegalArgumentException(entity.getSimpleName() + "." + property.path() + " is a " + type.getSimpleName() + ", a " + why);
    }

    private static Class<?> checkedType(Morphium morphium, PropertyResolver.Property property) {
        if (property == null || property.valueClass() == null) {
            return null;
        }

        Field leaf = property.leaf();
        Class<?> type = property.valueClass();

        if (leaf != null && (leaf.isAnnotationPresent(Reference.class) || leaf.isAnnotationPresent(Encrypted.class))) {
            return null;
        }

        return type == Object.class || type.isInterface() || !MAPPED_BY_MORPHIUM.contains(type) && morphium.getMapper().isCustomMapped(type) ? null : type;
    }

    /** the literal that the operand is, null for a parameter, null, and a bare name, which only an enum takes and which is checked when it is bound */
    private static Literal literal(String operand, Class<?> type) {
        if (operand.startsWith(":") || operand.equalsIgnoreCase("null")) {
            return null;
        }

        if (JdqlLiterals.isStringLiteral(operand)) {
            return new Literal(Kind.STRING, JdqlLiterals.unquote(operand));
        }

        if (operand.length() >= 2 && operand.startsWith("\"") && operand.endsWith("\"")) {
            return new Literal(Kind.STRING, operand.substring(1, operand.length() - 1));
        }

        if (JdqlLiterals.isNumber(operand)) {
            return new Literal(Kind.NUMBER, operand);
        }

        if (operand.equalsIgnoreCase("true") || operand.equalsIgnoreCase("false")) {
            return new Literal(Kind.BOOLEAN, operand);
        }

        if (JdqlLiterals.isQualifiedName(operand)) {
            return type.isEnum() ? new Literal(Kind.NAME, JdqlLiterals.constantName(operand)) : new Literal(Kind.STRING, operand);
        }

        return null;
    }

    private static boolean isNumeric(Class<?> type) {
        return type.isPrimitive() && type != boolean.class && type != char.class || Number.class.isAssignableFrom(type);
    }

    private static boolean isTemporal(Class<?> type) {
        return Date.class.isAssignableFrom(type) || Calendar.class.isAssignableFrom(type) || type == Instant.class || type == LocalDateTime.class || type == LocalDate.class
               || type == LocalTime.class;
    }

    private static boolean isBoolean(Class<?> type) {
        return type == boolean.class || type == Boolean.class || type == AtomicBoolean.class;
    }

    /** whether the table of types has a row for it, other than String and the enums */
    private static boolean isInTable(Class<?> type) {
        return isNumeric(type) || isTemporal(type) || isBoolean(type) || type == char.class || type == Character.class || type == UUID.class || type == MorphiumId.class
               || type == ObjectId.class;
    }

    private static boolean matches(Morphium morphium, PropertyResolver.Property property, Class<?> type, Literal literal, boolean ranged) {
        Kind kind = literal.kind();

        if (kind == Kind.BOOLEAN) {
            return true;
        }

        if (type == String.class) {
            return kind != Kind.NUMBER;
        }

        if (type.isEnum()) {
            boolean ordinal = isOrdinal(morphium, property.leaf(), type);

            if (kind == Kind.NUMBER) {
                return ordinal;
            }

            for (Object constant : type.getEnumConstants()) {
                if (((Enum<?>) constant).name().equals(literal.text())) {
                    return true;
                }
            }

            return ranged && !ordinal;
        }

        // before Date, whose subclass it is: stored as a long
        if (isNumeric(type) || Timestamp.class.isAssignableFrom(type) || type == LocalDate.class || type == LocalTime.class) {
            return kind == Kind.NUMBER;
        }

        if (type == char.class || type == Character.class) {
            return kind == Kind.NUMBER || literal.text().length() == 1;
        }

        if (type == MorphiumId.class) {
            // a field of exactly this type converts the 24 hex digits; nothing converts the elements of a list
            return kind == Kind.STRING && property.leaf() != null && property.leaf().getType() == MorphiumId.class && literal.text().matches("[0-9a-fA-F]{24}");
        }

        return !isInTable(type);
    }

    /** whether the enum of the field is stored by its ordinal */
    private static boolean isOrdinal(Morphium morphium, Field leaf, Class<?> type) {
        Object[] constants = type.getEnumConstants();
        return leaf != null && constants.length > 0 && morphium.getMapper().marshallEnumsIn(constants[0], leaf) instanceof Integer;
    }
}
