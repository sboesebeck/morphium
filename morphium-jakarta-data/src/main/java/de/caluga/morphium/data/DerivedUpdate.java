package de.caluga.morphium.data;

import de.caluga.morphium.data.QueryDescriptor.Combinator;
import de.caluga.morphium.data.QueryDescriptor.Condition;
import de.caluga.morphium.query.ReturnDocument;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Derived update methods (MOR-022), a Morphium extension of Jakarta Data (the specification has no derived update; its {@code UPDATE} exists as a statement of {@code @Query}):
 *
 * <pre>{@code
 * long updateByStatus(String status, int priority, Instant seenAt);                 // WHERE status = :status, then $set priority and seenAt
 * long updateByStatusAndOwner(String status, String owner, boolean archived);
 * Optional<Job> updateByIdAndState(String id, String state, String owner);          // the find-and-modify form: the document after the update
 * }</pre>
 *
 * The part after {@code updateBy} is parsed like the one of a {@code deleteBy} method: the conditions consume the first parameters in order. <b>Every parameter after them is
 * a value to set, and its name is the field it sets</b> (the name of the parameter with {@code -parameters}, or {@code @Param}). One update command with one {@code $set} is
 * issued, through the same path as {@link AtomicUpdate}: field names are translated, values are marshalled, {@code @Version} is incremented and {@code @LastChange} is set.
 *
 * <p>The return type chooses the form like for {@link AtomicUpdate}: {@code void}, {@code boolean}, {@code int} or {@code long} update every matching document and give the
 * count; the entity or an {@code Optional} of it changes one document and returns it as it is after the update. A method without a parameter to set is refused, as are the
 * conditions that a JDQL {@code WHERE} cannot say ({@code StartsWith}, {@code IgnoreCase}, ...); use {@link AtomicUpdate} or {@code @Query("UPDATE ...")} for those.
 */
public final class DerivedUpdate {

    private static final Pattern NAME = Pattern.compile("^updateBy(.+)$");

    private DerivedUpdate() {
    }

    /** whether the method name is one of a derived update ({@code updateBy...}); the plain {@code update} is the lifecycle method of Jakarta Data and no derived update */
    public static boolean isDerivedUpdateName(String methodName) {
        return methodName != null && NAME.matcher(methodName).matches();
    }

    /**
     * The update that a derived update method stands for.
     *
     * @param methodName    for example {@code updateByStatus}
     * @param paramMapSpec  the parameters as {@code name:index,name:index} (the format of {@link AtomicUpdateSpec#paramMapSpec()}), in the order of the method
     * @param countForm     true for {@code void}, {@code boolean}, {@code int} and {@code long}; false for the entity and {@code Optional}
     * @param entityFields  the Java field names of the entity, null or empty skips the check of the names
     * @throws IllegalStateException with a message that names the method
     */
    public static AtomicUpdateSpec derive(String methodName, String paramMapSpec, boolean countForm, Set<String> entityFields) {
        return deriveWith(methodName, paramMapSpec, countForm, part -> MethodNameParser.resolveFieldName(part, entityFields),
                UnaryOperator.identity());
    }

    /**
     * {@link #derive} with resolvers for the property names (GH-695): one for the names in the condition, one for the names of the value parameters. Each answers the Java path or
     * throws an {@link IllegalArgumentException}.
     */
    public static AtomicUpdateSpec deriveWith(String methodName, String paramMapSpec, boolean countForm, UnaryOperator<String> condition, UnaryOperator<String> value) {
        Matcher m = NAME.matcher(methodName);

        if (!m.matches()) {
            throw new IllegalStateException(methodName + " is not a derived update method (updateBy...)");
        }

        // what the messages name; the caller puts the class in front
        String where = methodName + " (derived update)";
        List<String> names = parameterNames(paramMapSpec);
        QueryDescriptor criteria;

        try {
            criteria = MethodNameParser.parseWith("deleteBy" + m.group(1), condition);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(where + ": " + e.getMessage(), e);
        }

        if (!criteria.orderBy().isEmpty()) {
            throw new IllegalStateException(where + ": OrderBy does not belong in the name of an updateBy method; use @AtomicUpdate with @OrderBy for the find-and-modify form");
        }

        int used = 0;
        List<String> terms = new ArrayList<>();

        for (Condition c : criteria.conditions()) {
            terms.add(term(where, c, names));
            used = Math.max(used, Math.max(c.paramIndex(), c.paramIndex2()) + 1);
        }

        if (used >= names.size()) {
            throw new IllegalStateException(where + ": no parameter is left to set. The conditions of the name take the first " + used + " parameter(s); every parameter after them is a value "
                    + "to set, and its name is the field it sets (updateByStatus(String status, int priority))");
        }

        List<String> set = new ArrayList<>();
        Set<String> seen = new HashSet<>();

        for (int i = used; i < names.size(); i++) {
            String field = names.get(i);

            if (field == null || field.matches("arg\\d+")) {
                throw new IllegalStateException(where + ": parameter " + (i + 1) + " has no usable name (" + field + "), and the name of a value parameter is the field it sets; "
                        + "compile with -parameters or name it with @Param");
            }

            String target;

            try {
                target = value.apply(field);
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException(where + ": " + e.getMessage(), e);
            }

            if (!seen.add(target)) {
                throw new IllegalStateException(where + ": the field " + target + " is set twice");
            }

            set.add(AtomicUpdateSpec.assignment(target, field, null));
        }

        String clause = String.join(criteria.combinator() == Combinator.OR ? " OR " : " AND ", terms);
        return new AtomicUpdateSpec(clause, set, List.of(), List.of(), false, countForm, ReturnDocument.AFTER, "", paramMapSpec);
    }

    private static List<String> parameterNames(String paramMapSpec) {
        List<String> names = new ArrayList<>();

        if (paramMapSpec != null && !paramMapSpec.isEmpty()) {
            for (String entry : paramMapSpec.split(",")) {
                String[] nameAndIndex = entry.split(":");
                int index = Integer.parseInt(nameAndIndex[1]);

                while (names.size() <= index) {
                    names.add(null);
                }

                names.set(index, nameAndIndex[0]);
            }
        }

        return names;
    }

    private static String term(String where, Condition c, List<String> names) {
        if (c.ignoreCase()) {
            throw new IllegalStateException(where + ": IgnoreCase is not supported in an updateBy method; use @AtomicUpdate or @Query(\"UPDATE ...\")");
        }

        String f = c.field();

        return switch (c.operator()) {
            case EQ -> f + " = " + param(where, c.paramIndex(), names);
            case NE -> f + " <> " + param(where, c.paramIndex(), names);
            case GT -> f + " > " + param(where, c.paramIndex(), names);
            case GTE -> f + " >= " + param(where, c.paramIndex(), names);
            case LT -> f + " < " + param(where, c.paramIndex(), names);
            case LTE -> f + " <= " + param(where, c.paramIndex(), names);
            case BETWEEN -> f + " BETWEEN " + param(where, c.paramIndex(), names) + " AND " + param(where, c.paramIndex2(), names);
            case IN -> f + " IN " + param(where, c.paramIndex(), names);
            case NIN -> f + " NOT IN " + param(where, c.paramIndex(), names);
            case LIKE -> f + " LIKE " + param(where, c.paramIndex(), names);
            case IS_NULL -> f + " IS NULL";
            case IS_NOT_NULL -> f + " IS NOT NULL";
            case IS_TRUE -> f + " = TRUE";
            case IS_FALSE -> f + " = FALSE";
            default -> throw new IllegalStateException(where + ": the condition " + c.operator() + " on " + f + " is not supported in an updateBy method (equality, comparison, Between, In, NotIn, "
                    + "Like, Null, NotNull, True and False are); use @AtomicUpdate or @Query(\"UPDATE ...\")");
        };
    }

    private static String param(String where, int index, List<String> names) {
        if (index < 0 || index >= names.size() || names.get(index) == null) {
            throw new IllegalStateException(where + ": parameter " + (index + 1) + " is named by the condition but the method has no (named) parameter there; compile with -parameters or name it with @Param");
        }

        return ":" + names.get(index);
    }
}
