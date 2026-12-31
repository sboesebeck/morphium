package de.caluga.morphium.data;

import de.caluga.morphium.data.QueryDescriptor.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses a Jakarta Data repository method name into a {@link QueryDescriptor}.
 * <p>
 * This is the entry point of the query-derivation processing chain: {@link QueryMethodBridge}
 * calls {@link #parse} once per distinct method name (results are cached there) and gets back a
 * {@link QueryDescriptor}, which {@link QueryExecutor} then translates into a Morphium
 * {@link de.caluga.morphium.query.Query} and executes, with single-result semantics enforced by
 * {@link QueryResultHelper}. This mirrors what {@link JdqlParser} does for {@code @Query}-annotated
 * methods, but derives the query purely from the method name instead of an explicit query string.
 * <p>
 * Supports prefixes: {@code findBy} (also {@code findFirstBy} and {@code findFirst3By}), {@code countBy}, {@code existsBy}, {@code deleteBy}, and {@code countAll}.
 * Supports operators: Equals/Is, Not, GreaterThan, GreaterThanEqual, LessThan, LessThanEqual,
 * Between, In, NotIn, Like, StartsWith, EndsWith, Null/IsNull, NotNull/IsNotNull, True, False.
 * Supports combinators: And, Or.
 * Supports OrderBy suffix: {@code OrderByFieldAsc}, {@code OrderByFieldDesc}.
 * <p>
 * Example:
 * <pre>{@code
 * // Method name:
 * List<Product> findByCategoryAndPriceGreaterThanOrderByPriceDesc(String category, double minPrice);
 *
 * // Parses to a QueryDescriptor equivalent to:
 * //   prefix     = FIND
 * //   conditions = [category EQ arg0, price GT arg1]
 * //   combinator = AND
 * //   orderBy    = [price DESC]
 * }</pre>
 */
public final class MethodNameParser {

    private MethodNameParser() {}

    // findFirstBy... and findFirst3By... (MOR-079): only find has a limit keyword
    private static final Pattern PREFIX_PATTERN = Pattern.compile(
            "^(find|count|exists|delete)(?:First(\\d*))?By(.*)$");

    private static final Pattern DERIVED_NAME = Pattern.compile("^((find|count|exists|delete)(First\\d*)?By.*|countAll)$");

    /**
     * Whether the method name is one that this parser handles ({@code findBy...}, {@code findFirstBy...}, {@code findFirst3By...}, {@code countBy...},
     * {@code existsBy...}, {@code deleteBy...}, {@code countAll}): the Quarkus build and the Spring proxy use it to route a method to the derived-query code.
     */
    public static boolean isDerivedQueryName(String methodName) {
        return DERIVED_NAME.matcher(methodName).matches();
    }

    private static final Pattern ORDER_BY_SPLIT = Pattern.compile(
            "^(.+?)OrderBy(.+)$");

    /**
     * Parses the given method name into a {@link QueryDescriptor}.
     *
     * @param methodName the repository method name
     * @param entityFields set of known Java field names on the entity (for validation)
     * @return the parsed descriptor
     * @throws IllegalArgumentException if the method name cannot be parsed
     */
    public static QueryDescriptor parse(String methodName, java.util.Set<String> entityFields) {
        // the names after OrderBy were never checked against a set of field names
        return parse(methodName, part -> resolveFieldName(part, entityFields), java.util.function.UnaryOperator.identity());
    }

    /**
     * {@link #parse} with a resolver for the property names (GH-695): it gets a name as the method writes it ({@code CustomerName}) and answers the Java name, or throws an
     * {@link IllegalArgumentException}.
     */
    public static QueryDescriptor parseWith(String methodName, java.util.function.UnaryOperator<String> resolver) {
        return parse(methodName, resolver, resolver);
    }

    private static QueryDescriptor parse(String methodName, java.util.function.UnaryOperator<String> resolver, java.util.function.UnaryOperator<String> orderResolver) {
        // countAll() has no condition and no By: it counts every entity (the Jakarta Data TCK declares it on its repositories)
        if (methodName.equals("countAll")) {
            return new QueryDescriptor(Prefix.COUNT, List.of(), Combinator.AND, List.of(), ReturnType.COUNT);
        }

        Matcher m = PREFIX_PATTERN.matcher(methodName);
        if (!m.matches()) {
            throw new IllegalArgumentException(
                    "Cannot parse repository method name: " + methodName
                    + ". Expected pattern: findBy.../countBy.../existsBy.../deleteBy...");
        }

        String prefixStr = m.group(1);
        String firstStr = m.group(2);
        String rest = m.group(3);
        int limit = 0;

        if (methodName.startsWith(prefixStr + "First")) {
            if (!prefixStr.equals("find")) {
                throw new IllegalArgumentException("Only findFirstBy... has a limit keyword: " + methodName);
            }

            limit = firstStr == null || firstStr.isEmpty() ? 1 : Integer.parseInt(firstStr);

            if (limit < 1) {
                throw new IllegalArgumentException("The number after First must be at least 1: " + methodName);
            }
        }

        Prefix prefix = switch (prefixStr) {
            case "find" -> Prefix.FIND;
            case "count" -> Prefix.COUNT;
            case "exists" -> Prefix.EXISTS;
            case "delete" -> Prefix.DELETE;
            default -> throw new IllegalArgumentException("Unknown prefix: " + prefixStr);
        };

        ReturnType returnType = switch (prefix) {
            case FIND -> ReturnType.LIST;  // may be overridden to SINGLE by caller
            case COUNT -> ReturnType.COUNT;
            case EXISTS -> ReturnType.BOOLEAN;
            case DELETE -> ReturnType.COUNT;
        };

        // No conditions after "By" → match all entities (e.g. countBy(), findBy(), deleteBy())
        if (rest.isEmpty()) {
            return new QueryDescriptor(prefix, List.of(), Combinator.AND, List.of(), returnType, limit);
        }

        // Split off OrderBy clause
        List<OrderSpec> orderSpecs = new ArrayList<>();
        Matcher orderMatcher = ORDER_BY_SPLIT.matcher(rest);
        if (orderMatcher.matches()) {
            rest = orderMatcher.group(1);
            String orderPart = orderMatcher.group(2);
            for (OrderSpec spec : parseOrderBy(orderPart)) {
                orderSpecs.add(new OrderSpec(orderResolver.apply(spec.field()), spec.direction()));
            }
        }

        // Determine combinator: check for "Or" or "And"
        // We need to split on And/Or but only at word boundaries between conditions
        //
        // Note: this module deliberately supports only a single combinator per query
        // (see QueryDescriptor's class Javadoc) rather than a full boolean-expression tree.
        // A method name that mixes both "And" and "Or" (e.g. "findByStatusAndCategoryOrPriority")
        // cannot be represented faithfully by that single-combinator model — silently picking one
        // combinator and ignoring the other would produce a query that looks plausible but is
        // wrong. We fail fast instead of guessing.
        boolean hasAnd = containsCombinator(rest, "And");
        boolean hasOr = containsCombinator(rest, "Or");
        if (hasAnd && hasOr) {
            throw new IllegalArgumentException(
                    "Mixed And/Or combinators in a single derived query method are not supported: "
                    + methodName + ". Use @Query with JDQL for complex boolean expressions.");
        }

        Combinator combinator = Combinator.AND;
        String[] parts;
        if (hasOr) {
            combinator = Combinator.OR;
            parts = splitOnCombinator(rest, "Or");
        } else {
            parts = splitOnCombinator(rest, "And");
        }

        // Parse each condition part
        List<Condition> conditions = new ArrayList<>();
        int paramIndex = 0;
        for (String part : parts) {
            ParsedCondition pc = parseCondition(part, paramIndex, resolver);
            conditions.add(pc.condition);
            paramIndex = pc.nextParamIndex;
        }

        return new QueryDescriptor(prefix, conditions, combinator, orderSpecs, returnType, limit);
    }

    // -- OrderBy parsing --

    private static List<OrderSpec> parseOrderBy(String orderPart) {
        List<OrderSpec> specs = new ArrayList<>();
        // Split on Asc/Desc boundaries while keeping the direction
        // e.g. "PriceDescNameAsc" -> [Price,Desc], [Name,Asc]
        // Pattern: field name followed by optional Asc/Desc
        Pattern p = Pattern.compile("([A-Z][a-z0-9]*(?:[A-Z][a-z0-9]*)*?)(Asc|Desc)?(?=(?:[A-Z])|$)");

        // Simpler approach: split tokens
        List<String> tokens = splitCamelCase(orderPart);
        int i = 0;
        while (i < tokens.size()) {
            StringBuilder fieldBuilder = new StringBuilder();
            fieldBuilder.append(decapitalize(tokens.get(i)));
            i++;
            // Consume tokens until we hit Asc/Desc or end
            while (i < tokens.size() && !tokens.get(i).equals("Asc") && !tokens.get(i).equals("Desc")) {
                fieldBuilder.append(capitalize(tokens.get(i)));
                i++;
            }
            Direction dir = Direction.ASC;
            if (i < tokens.size()) {
                if (tokens.get(i).equals("Desc")) {
                    dir = Direction.DESC;
                }
                i++;
            }
            specs.add(new OrderSpec(fieldBuilder.toString(), dir));
        }
        return specs;
    }

    // -- Condition parsing --

    private static final String IGNORE_CASE = "IgnoreCase";

    private record ParsedCondition(Condition condition, int nextParamIndex) {}

    private static ParsedCondition parseCondition(String part, int paramIndex,
                                                   java.util.function.UnaryOperator<String> resolver) {
        // Try to match operators from longest to shortest
        for (OperatorMatch om : OPERATOR_MATCHES) {
            if (part.endsWith(om.suffix)) {
                String fieldPart = part.substring(0, part.length() - om.suffix.length());
                // IgnoreCase in front of the operator is a modifier of the property: CodeIgnoreCaseBetween (MOR-092); as the last word it is the operator "equals ignoring case"
                boolean ignoreCase = om.operator != Operator.IGNORE_CASE && fieldPart.length() > IGNORE_CASE.length() && fieldPart.endsWith(IGNORE_CASE);

                if (ignoreCase) {
                    fieldPart = fieldPart.substring(0, fieldPart.length() - IGNORE_CASE.length());
                }

                String field = resolve(resolver, fieldPart, om.operator);
                if (om.operator == Operator.BETWEEN) {
                    return new ParsedCondition(
                            new Condition(field, om.operator, paramIndex, paramIndex + 1, ignoreCase),
                            paramIndex + 2);
                }
                if (om.paramCount == 0) {
                    return new ParsedCondition(
                            new Condition(field, om.operator, -1, -1, false),
                            paramIndex);
                }
                return new ParsedCondition(
                        new Condition(field, om.operator, paramIndex, -1, ignoreCase),
                        paramIndex + om.paramCount);
            }
        }

        // No operator suffix found → implicit Equals
        String field = resolve(resolver, part, Operator.EQ);
        return new ParsedCondition(
                new Condition(field, Operator.EQ, paramIndex),
                paramIndex + 1);
    }

    private record OperatorMatch(String suffix, Operator operator, int paramCount) {}

    // Ordered longest-first to avoid prefix ambiguity
    private static final List<OperatorMatch> OPERATOR_MATCHES = List.of(
            new OperatorMatch("GreaterThanEqual", Operator.GTE, 1),
            new OperatorMatch("LessThanEqual", Operator.LTE, 1),
            new OperatorMatch("GreaterThan", Operator.GT, 1),
            new OperatorMatch("LessThan", Operator.LT, 1),
            new OperatorMatch("NotContains", Operator.NOT_CONTAINS, 1),
            new OperatorMatch("IsNotEmpty", Operator.IS_NOT_EMPTY, 0),
            new OperatorMatch("IsNotNull", Operator.IS_NOT_NULL, 0),
            new OperatorMatch("IgnoreCase", Operator.IGNORE_CASE, 1),
            new OperatorMatch("NotNull", Operator.IS_NOT_NULL, 0),
            new OperatorMatch("NotEmpty", Operator.IS_NOT_EMPTY, 0),
            new OperatorMatch("IsEmpty", Operator.IS_EMPTY, 0),
            new OperatorMatch("IsNull", Operator.IS_NULL, 0),
            new OperatorMatch("IsTrue", Operator.IS_TRUE, 0),
            new OperatorMatch("IsFalse", Operator.IS_FALSE, 0),
            new OperatorMatch("StartsWith", Operator.STARTS_WITH, 1),
            new OperatorMatch("EndsWith", Operator.ENDS_WITH, 1),
            new OperatorMatch("Contains", Operator.CONTAINS, 1),
            new OperatorMatch("Matches", Operator.MATCHES, 1),
            new OperatorMatch("Between", Operator.BETWEEN, 2),
            new OperatorMatch("NotIn", Operator.NIN, 1),
            new OperatorMatch("Equals", Operator.EQ, 1),
            new OperatorMatch("Regex", Operator.MATCHES, 1),
            new OperatorMatch("Empty", Operator.IS_EMPTY, 0),
            new OperatorMatch("Not", Operator.NE, 1),
            new OperatorMatch("Null", Operator.IS_NULL, 0),
            new OperatorMatch("True", Operator.IS_TRUE, 0),
            new OperatorMatch("False", Operator.IS_FALSE, 0),
            new OperatorMatch("Size", Operator.SIZE, 1),
            new OperatorMatch("Like", Operator.LIKE, 1),
            new OperatorMatch("In", Operator.IN, 1),
            new OperatorMatch("Is", Operator.EQ, 1)
    );

    // -- Field name resolution --

    /** a refusal says how the condition was read: a field like {@code checkIn} ends in an operator word */
    private static String resolve(java.util.function.UnaryOperator<String> resolver, String property, Operator operator) {
        try {
            return resolver.apply(property);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(e.getMessage() + " [read as property '" + decapitalize(property) + "' with operator " + operator + "]", e);
        }
    }

    /**
     * Converts a PascalCase field segment from a method name to a Java field name.
     * E.g. "Status" → "status", "CustomerName" → "customerName".
     */
    static String resolveFieldName(String part, java.util.Set<String> entityFields) {
        String camelCase = decapitalize(part);
        if (entityFields != null && !entityFields.isEmpty()) {
            // Try exact match first
            if (entityFields.contains(camelCase)) {
                return camelCase;
            }
            // Try case-insensitive match
            for (String f : entityFields) {
                if (f.equalsIgnoreCase(camelCase)) {
                    return f;
                }
            }
            // Not found in either form: this is not a valid field on the entity.
            // Fail fast here instead of silently producing a query that will never
            // match anything once executed against the database.
            throw new IllegalArgumentException(
                    "Unknown field '" + camelCase + "' referenced in derived query method"
                    + " (not found in entity fields: " + entityFields + ")");
        }
        return camelCase;
    }

    // -- Combinator detection and splitting --

    private static boolean containsCombinator(String text, String combinator) {
        // Must appear between two uppercase-starting segments
        int idx = text.indexOf(combinator);
        while (idx > 0 && idx + combinator.length() < text.length()) {
            char before = text.charAt(idx - 1);
            char after = text.charAt(idx + combinator.length());
            if (Character.isLetterOrDigit(before) && Character.isUpperCase(after)) {
                return true;
            }
            idx = text.indexOf(combinator, idx + 1);
        }
        return false;
    }

    private static String[] splitOnCombinator(String text, String combinator) {
        List<String> result = new ArrayList<>();
        int start = 0;
        int idx = text.indexOf(combinator, start);
        while (idx > 0 && idx + combinator.length() < text.length()) {
            char before = text.charAt(idx - 1);
            char after = text.charAt(idx + combinator.length());
            if (Character.isLetterOrDigit(before) && Character.isUpperCase(after)) {
                result.add(text.substring(start, idx));
                start = idx + combinator.length();
            }
            idx = text.indexOf(combinator, idx + 1);
        }
        result.add(text.substring(start));
        return result.toArray(new String[0]);
    }

    // -- Utility --

    private static List<String> splitCamelCase(String s) {
        List<String> tokens = new ArrayList<>();
        int start = 0;
        for (int i = 1; i < s.length(); i++) {
            if (Character.isUpperCase(s.charAt(i))) {
                tokens.add(s.substring(start, i));
                start = i;
            }
        }
        tokens.add(s.substring(start));
        return tokens;
    }

    static String decapitalize(String s) {
        if (s == null || s.isEmpty()) return s;
        if (s.length() > 1 && Character.isUpperCase(s.charAt(1))) {
            return s; // e.g. "URL" stays "URL"
        }
        return Character.toLowerCase(s.charAt(0)) + s.substring(1);
    }

    private static String capitalize(String s) {
        if (s == null || s.isEmpty()) return s;
        return Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }
}
