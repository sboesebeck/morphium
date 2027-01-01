package de.caluga.morphium.aggregation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * How many operands an expression operator takes, or which parameters its document has, with the error codes of MongoDB 9.0 for what
 * it refuses (#698). One row for each operator, checked when an expression is parsed.
 */
public final class ExprArity {

    private static final int ANY = Integer.MAX_VALUE;

    /** what an operator takes */
    public sealed interface Rule permits Count, Named {
    }

    /**
     * Between {@code min} and {@code max} operands; an operand that is no array counts as one.
     *
     * @param code of a wrong number
     */
    public record Count(int min, int max, int code) implements Rule {
    }

    /**
     * A document of named parameters.
     *
     * @param notADocument code of any other operand, 0 if the operator takes an expression in its place
     * @param unknown      code of a parameter the operator does not have, 0 if it is ignored
     * @param required     the parameters that must be there, in the order mongod misses them, with their codes
     */
    public record Named(int notADocument, int unknown, Map<String, Integer> required, Set<String> optional) implements Rule {
    }

    private static final Map<String, Rule> RULES = rules0();

    private ExprArity() {
    }

    /** the rows by the name of the operator, with its "$" */
    public static Map<String, Rule> rules() {
        return RULES;
    }

    private static Map<String, Rule> rules0() {
        Map<String, Rule> r = new LinkedHashMap<>();
        exactly(r, 1, "abs", "acos", "acosh", "allElementsTrue", "anyElementTrue", "arrayToObject", "asin", "asinh", "atan", "atanh",
                "binarySize", "bsonSize", "ceil", "cos", "cosh", "degreesToRadians", "exp", "first", "floor", "isArray", "isNumber",
                "last", "ln", "log10", "not", "objectToArray", "radiansToDegrees", "reverseArray", "sin", "sinh", "size", "sqrt",
                "strLenBytes", "strLenCP", "tan", "tanh", "toLower", "toUpper", "type");
        exactly(r, 2, "arrayElemAt", "atan2", "cmp", "divide", "eq", "gt", "gte", "in", "log", "lt", "lte", "mod", "ne", "pow",
                "setDifference", "setIsSubset", "split", "strcasecmp", "subtract");
        exactly(r, 3, "substr", "substrBytes", "substrCP");

        for (String op : List.of("indexOfArray", "indexOfBytes", "indexOfCP")) {
            r.put("$" + op, new Count(2, 4, 28667));
        }

        r.put("$range", new Count(2, 3, 28667));
        r.put("$slice", new Count(2, 3, 28667));
        r.put("$round", new Count(1, 2, 28667));
        r.put("$trunc", new Count(1, 2, 28667));
        r.put("$ifNull", new Count(2, ANY, 1257300));
        r.put("$setEquals", new Count(2, ANY, 17045));

        for (String op : List.of("add", "and", "avg", "concat", "concatArrays", "expr", "literal", "max", "mergeObjects", "min", "multiply",
                                 "or", "setIntersection", "setUnion", "stdDevPop", "stdDevSamp", "sum", "meta")) {
            r.put("$" + op, new Count(0, ANY, 0));
        }

        r.put("$rand", new Count(0, 0, 3040501));

        for (String op : List.of("toArray", "toBool", "toDate", "toDecimal", "toDouble", "toInt", "toLong", "toObject", "toObjectId",
                                 "toString", "toUUID")) {
            r.put("$" + op, new Count(1, 1, 50723));
        }

        for (String op : List.of("dayOfMonth", "dayOfWeek", "dayOfYear", "hour", "isoDayOfWeek", "isoWeek", "isoWeekYear", "millisecond",
                                 "minute", "month", "second", "week", "year")) {
            r.put("$" + op, named(0, 40535, required("date", 40539), "timezone"));
        }

        // {$cond: [...]} has its three operands, see check
        r.put("$cond", named(0, 17083, required("if", 17080, "then", 17081, "else", 17082)));
        r.put("$getField", named(0, 3041701, required("field", 3041702, "input", 3041703)));
        r.put("$convert", named(9, 9, required("input", 9, "to", 9), "onError", "onNull", "base", "format", "byteOrder"));
        r.put("$dateAdd", named(5166400, 5166401, required("startDate", 5166402, "unit", 5166402, "amount", 5166402), "timezone"));
        r.put("$dateSubtract", named(5166400, 5166401, required("startDate", 5166402, "unit", 5166402, "amount", 5166402), "timezone"));
        r.put("$dateDiff", named(5166301, 5166302, required("startDate", 5166303, "endDate", 5166304, "unit", 5166305), "timezone",
                                 "startOfWeek"));
        // needs 'year' or 'isoWeekYear', see check
        r.put("$dateFromParts", named(40519, 40518, required(), "year", "month", "day", "hour", "minute", "second", "millisecond",
                                      "isoWeekYear", "isoWeek", "isoDayOfWeek", "timezone"));
        r.put("$dateFromString", named(40540, 40541, required("dateString", 40542), "format", "timezone", "onError", "onNull"));
        r.put("$dateToParts", named(40524, 40520, required("date", 40522), "timezone", "iso8601"));
        r.put("$dateToString", named(18629, 18534, required("date", 18628), "format", "timezone", "onNull"));
        r.put("$dateTrunc", named(5439007, 5439008, required("date", 5439009, "unit", 5439010), "binSize", "timezone", "startOfWeek"));
        r.put("$filter", named(28646, 28647, required("input", 28648, "cond", 28650), "as", "limit", "arrayIndexAs"));
        r.put("$map", named(16878, 16879, required("input", 16880, "in", 16882), "as", "arrayIndexAs"));
        r.put("$reduce", named(40075, 40076, required("input", 40077, "initialValue", 40078, "in", 40079), "as", "valueAs",
                               "arrayIndexAs"));
        r.put("$firstN", named(5787801, 5787901, required("n", 5787906, "input", 5787907)));
        r.put("$lastN", named(5787801, 5787901, required("n", 5787906, "input", 5787907)));
        r.put("$maxN", named(5787900, 5787901, required("n", 5787906, "input", 5787907)));
        r.put("$minN", named(5787900, 5787901, required("n", 5787906, "input", 5787907)));
        r.put("$median", named(7436201, 40415, required("input", 40414, "method", 40414)));
        r.put("$percentile", named(7436200, 40415, required("input", 40414, "p", 40414, "method", 40414)));
        r.put("$let", named(16874, 16875, required("vars", 16876, "in", 16877)));

        for (String op : List.of("trim", "ltrim", "rtrim")) {
            r.put("$" + op, named(50696, 50694, required("input", 50695), "chars"));
        }

        for (String op : List.of("regexFind", "regexFindAll", "regexMatch")) {
            r.put("$" + op, named(51103, 31024, required("input", 31022, "regex", 31023), "options"));
        }

        for (String op : List.of("replaceOne", "replaceAll")) {
            r.put("$" + op, named(51751, 51750, required("input", 51749, "find", 51748, "replacement", 51747)));
        }

        r.put("$sortArray", named(2942500, 2942501, required("input", 2942502, "sortBy", 2942503)));
        r.put("$switch", named(40060, 40067, required("branches", 40068), "default"));
        r.put("$zip", named(34460, 34464, required("inputs", 34465), "useLongestLength", "defaults"));
        r.put("$function", named(31260, 0, required("body", 31261, "args", 31263, "lang", 31418)));
        return Collections.unmodifiableMap(r);
    }

    private static void exactly(Map<String, Rule> rules, int n, String... operators) {
        for (String op : operators) {
            rules.put("$" + op, new Count(n, n, 16020));
        }
    }

    private static Named named(int notADocument, int unknown, Map<String, Integer> required, String... optional) {
        return new Named(notADocument, unknown, required, Set.of(optional));
    }

    private static Map<String, Integer> required(Object... namesAndCodes) {
        Map<String, Integer> ret = new LinkedHashMap<>();

        for (int i = 0; i < namesAndCodes.length; i += 2) {
            ret.put((String) namesAndCodes[i], (Integer) namesAndCodes[i + 1]);
        }

        return ret;
    }

    /** the 'n' of $firstN, $maxN, $topN and the like, as mongod takes it outside of $group and $bucket */
    public static int positiveN(Object n) {
        if (!(n instanceof Number number)) {
            throw Expr.expressionError(5787902, "Value for 'n' must be of integral type");
        }

        if (number.doubleValue() != Math.rint(number.doubleValue())) {
            throw Expr.expressionError(5787903, "Value for 'n' must be of integral type, but found " + number);
        }

        if (number.longValue() < 1) {
            throw Expr.expressionError(5787908, "'n' must be greater than 0, found " + number);
        }

        return (int) Math.min(number.longValue(), Integer.MAX_VALUE);
    }

    /** refuses the operand of an operator as mongod does; an operator without a row is left to the parser */
    static void check(String operator, Object operand) {
        Rule rule = RULES.get(operator);

        // an operand that is parsed already tells nothing about its form
        if (rule == null || operand instanceof Expr) {
            return;
        }

        if (rule instanceof Count count) {
            checkCount(operator, count, operand);
        } else {
            checkNamed(operator, (Named) rule, operand);
        }
    }

    private static void checkCount(String operator, Count rule, Object operand) {
        if (operator.equals("$rand")) {
            // {} and [] only
            if (!(operand instanceof List<?>) && !(operand instanceof Map<?, ?>)) {
                throw Expr.expressionError(10065, "invalid parameter: expected an object ($rand)");
            }

            if (operand instanceof List<?> l && !l.isEmpty()) {
                throw Expr.expressionError(3040501, "$rand does not currently accept arguments");
            }

            return;
        }

        int n = operand instanceof List<?> l ? l.size() : 1;

        if (n >= rule.min() && n <= rule.max()) {
            return;
        }

        // mongod has one builder for $substr and $substrBytes
        String name = operator.equals("$substr") ? "$substrBytes" : operator;
        String takes = rule.min() == rule.max() ? "exactly " + rule.min() + " arguments"
                       : "at least " + rule.min() + " arguments" + (rule.max() == ANY ? "" : ", and at most " + rule.max());
        throw Expr.expressionError(rule.code(), "Expression " + name + " takes " + takes + ". " + n + " were passed in.");
    }

    private static void checkNamed(String operator, Named rule, Object operand) {
        boolean datePart = rule.unknown() == 40535;

        if (operator.equals("$cond") && !(operand instanceof Map<?, ?>)) {
            checkCount(operator, new Count(3, 3, 16020), operand);
            return;
        }

        if (datePart && operand instanceof List<?> l) {
            if (l.size() != 1) {
                throw Expr.expressionError(40536, operator + " accepts exactly one argument if given an array, but was given " + l.size());
            }

            return;
        }

        boolean expression = !(operand instanceof Map<?, ?>)
                             // these take an expression where the document would be
                             || (datePart || operator.equals("$getField")) && !((Map<?, ?>) operand).isEmpty()
                             && String.valueOf(((Map<?, ?>) operand).keySet().iterator().next()).startsWith("$");

        if (expression) {
            if (rule.notADocument() != 0) {
                throw Expr.expressionError(rule.notADocument(), operator + " only supports an object as its argument");
            }

            return;
        }

        Map<?, ?> document = (Map<?, ?>) operand;

        if (rule.unknown() != 0) {
            for (Object key : document.keySet()) {
                if (!rule.required().containsKey(key) && !rule.optional().contains(key)) {
                    throw Expr.expressionError(rule.unknown(), operator + " found an unknown argument: " + key);
                }
            }
        }

        for (Map.Entry<String, Integer> parameter : rule.required().entrySet()) {
            if (!document.containsKey(parameter.getKey())) {
                throw Expr.expressionError(parameter.getValue(), "Missing '" + parameter.getKey() + "' parameter to " + operator);
            }
        }

        if (operator.equals("$dateFromParts")) {
            checkDateParts(document);
        } else if (operator.equals("$switch")) {
            checkBranches(document.get("branches"));
        } else if (operator.equals("$zip")) {
            if (!(document.get("inputs") instanceof List<?> inputs)) {
                throw Expr.expressionError(34461, "inputs must be an array of expressions");
            }

            if (inputs.isEmpty()) {
                throw Expr.expressionError(34465, "$zip requires at least one input array");
            }
        } else if (operator.equals("$let") && !(document.get("vars") instanceof Map<?, ?>)) {
            throw Expr.expressionError(10065, "invalid parameter: expected an object (vars)");
        }
    }

    private static void checkDateParts(Map<?, ?> document) {
        if (!document.containsKey("year") && !document.containsKey("isoWeekYear")) {
            throw Expr.expressionError(40516, "$dateFromParts requires either 'year' or 'isoWeekYear' to be present");
        }

        boolean natural = List.of("year", "month", "day").stream().anyMatch(document::containsKey);
        boolean iso = List.of("isoWeekYear", "isoWeek", "isoDayOfWeek").stream().anyMatch(document::containsKey);

        if (natural && iso) {
            throw Expr.expressionError(40489, "$dateFromParts does not allow mixing natural dates with ISO dates");
        }
    }

    private static void checkBranches(Object branches) {
        if (!(branches instanceof List<?> list)) {
            throw Expr.expressionError(40061, "$switch expected an array for 'branches'");
        }

        if (list.isEmpty()) {
            throw Expr.expressionError(40068, "$switch requires at least one branch");
        }

        for (Object branch : new ArrayList<>(list)) {
            if (!(branch instanceof Map<?, ?> b)) {
                throw Expr.expressionError(40062, "$switch expected each branch to be an object");
            }

            for (Object key : b.keySet()) {
                if (!key.equals("case") && !key.equals("then")) {
                    throw Expr.expressionError(40063, "$switch found an unknown argument to a branch: " + key);
                }
            }

            if (!b.containsKey("case")) {
                throw Expr.expressionError(40064, "$switch requires each branch have a 'case' expression");
            }

            if (!b.containsKey("then")) {
                throw Expr.expressionError(40065, "$switch requires each branch have a 'then' expression.");
            }
        }
    }
}
