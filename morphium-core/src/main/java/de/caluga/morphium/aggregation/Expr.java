package de.caluga.morphium.aggregation;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.inmem.BsonOrder;
import de.caluga.morphium.driver.inmem.QueryHelper;
import de.caluga.morphium.driver.inmem.JsSandbox;
import de.caluga.morphium.driver.inmem.MongoNumbers;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.DateTimeException;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.ChronoUnit;
import java.time.temporal.IsoFields;
import java.time.temporal.TemporalAdjusters;
import java.util.*;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.ToIntFunction;

@SuppressWarnings("unchecked")
public abstract class Expr {

    public abstract Object toQueryObject();

    public abstract Object evaluate(Map<String, Object> context);

    /** as {@link #evaluate}, but {@link ExprPaths#MISSING} where this expression has no value instead of null */
    public Object evaluateOrMissing(Map<String, Object> context) {
        return evaluate(context);
    }

    private static Map parseMap(Map <?, ? > o) {
        // LinkedHashMap: key order carries meaning for some operator documents
        // (e.g. a multi-field sortBy spec of $sortArray)
        Map<String, Expr> ret = new LinkedHashMap<>();

        for (Map.Entry <?, ? > e : o.entrySet()) {
            ret.put((String) e.getKey(), parse(e.getValue()));
        }

        return ret;
    }

    /**
     * Builds the Expr of an operator written in mongod's named-parameter document form, e.g.
     * {@code {$dateFromString: {dateString: ..., format: ..., timezone: ..., onError: ...}}}.
     *
     * <p>The mapping is explicit per operator (like {@code $cond} above): parameter names of the
     * builder methods are not available at runtime, and a positional guess would silently swap
     * {@code onError}/{@code onNull}. Returns {@code null} for operators without such a mapping, so
     * the caller falls back to the positional lookup.
     */
    /**
     * A parameter of the named-parameter form: {@code null} when it is absent, so the builder treats
     * it as not given (e.g. no {@code default} of {@code $switch}); an explicit {@code null} stays a
     * value (e.g. {@code onError: null} of {@code $dateFromString}).
     */
    private static Expr parseParam(Map<?, ?> payload, String key) {
        return payload.containsKey(key) ? parse(payload.get(key)) : null;
    }

    private static Expr parseNamedOperator(String name, Map<?, ?> payload) {
        switch (name) {
            case "dateFromString":
                return dateFromString(parseParam(payload, "dateString"), parseParam(payload, "format"), parseParam(payload, "timezone"),
                                      parseParam(payload, "onError"), parseParam(payload, "onNull"));

            case "regexMatch":
                requireOptionsOnce("$regexMatch", payload);
                return regexMatch(parseParam(payload, "input"), parseParam(payload, "regex"), parseParam(payload, "options"));

            case "regexFind":
                requireOptionsOnce("$regexFind", payload);
                return regexFind(parseParam(payload, "input"), parseParam(payload, "regex"), parseParam(payload, "options"));

            case "regexFindAll":
                requireOptionsOnce("$regexFindAll", payload);
                return regexFindAll(parseParam(payload, "input"), parseParam(payload, "regex"), parseParam(payload, "options"));

            case "replaceOne":
                return replaceOne(parseParam(payload, "input"), parseParam(payload, "find"), parseParam(payload, "replacement"));

            case "replaceAll":
                return replaceAll(parseParam(payload, "input"), parseParam(payload, "find"), parseParam(payload, "replacement"));

            case "trim":
                return trim(parseParam(payload, "input"), parseParam(payload, "chars"));

            case "ltrim":
                return ltrim(parseParam(payload, "input"), parseParam(payload, "chars"));

            case "rtrim":
                return rtrim(parseParam(payload, "input"), parseParam(payload, "chars"));

            case "dayOfMonth":
            case "dayOfWeek":
            case "dayOfYear":
            case "hour":
            case "isoDayOfWeek":
            case "isoWeek":
            case "isoWeekYear":
            case "millisecond":
            case "minute":
            case "month":
            case "second":
            case "week":
            case "year":
                // {$year: {date: ..., timezone: ...}}; any other document is an expression that gives the date
                return payload.containsKey("date") ? datePartOf(name, parse(payload.get("date")), parseParam(payload, "timezone")) : null;

            case "convert": {
                for (Object key : payload.keySet()) {
                    if (!CONVERT_ARGUMENTS.contains(key)) {
                        return refusedExpr("convert", payload, 9, "$convert found an unknown argument: " + key);
                    }
                }

                for (String required : List.of("input", "to")) {
                    if (!payload.containsKey(required)) {
                        return refusedExpr("convert", payload, 9, "Missing '" + required + "' parameter to $convert");
                    }
                }

                return convert(parse(payload.get("input")), parse(payload.get("to")), parseParam(payload, "onError"),
                               parseParam(payload, "onNull"), parseParam(payload, "base"), parseParam(payload, "format"),
                               parseParam(payload, "byteOrder"));
            }

            case "filter": {
                requireKeys("filter", payload, Set.of("input", "as", "cond", "limit", "arrayIndexAs"));

                if (!payload.containsKey("input")) {
                    throw expressionError(28648, "Missing 'input' parameter to $filter");
                }

                if (!payload.containsKey("cond")) {
                    throw expressionError(28650, "Missing 'cond' parameter to $filter");
                }

                return filterOf(parse(payload.get("input")), declaredName(payload, "as"), declaredName(payload, "arrayIndexAs"),
                                parse(payload.get("cond")), parseParam(payload, "limit"));
            }

            case "let": {
                Map<String, Expr> vars = new LinkedHashMap<>();

                for (Map.Entry<?, ?> e : ((Map<?, ?>) payload.get("vars")).entrySet()) {
                    vars.put((String) e.getKey(), parse(e.getValue()));
                }

                return let(vars, parse(payload.get("in")));
            }

            case "reduce":
                return reduce(parseParam(payload, "input"), parseParam(payload, "initialValue"), parseParam(payload, "in"),
                              declaredName(payload, "as"), declaredName(payload, "valueAs"), declaredName(payload, "arrayIndexAs"));

            case "dateToString":
                return dateToString(parseParam(payload, "date"), parseParam(payload, "format"), parseParam(payload, "timezone"),
                                    parseParam(payload, "onNull"));

            case "dateToParts":
                return dateToParts(parseParam(payload, "date"), parseParam(payload, "timezone"), Boolean.TRUE.equals(payload.get("iso8601")));

            case "zip": {
                if (!(payload.get("inputs") instanceof List)) {
                    throw new IllegalArgumentException("$zip: inputs must be an array of expressions");
                }

                List<Expr> inputs = new ArrayList<>();

                for (Object in : (List<?>) payload.get("inputs")) {
                    inputs.add(parse(in));
                }

                return zip(inputs, parseParam(payload, "useLongestLength"), parseParam(payload, "defaults"));
            }

            case "switch": {
                if (!(payload.get("branches") instanceof List)) {
                    throw new IllegalArgumentException("$switch: branches must be an array of {case, then} documents");
                }

                Map<Expr, Expr> branches = new LinkedHashMap<>();

                for (Object b : (List<?>) payload.get("branches")) {
                    Map<?, ?> branch = (Map<?, ?>) b;
                    branches.put(parseParam(branch, "case"), parseParam(branch, "then"));
                }

                return switchExpr(branches, parseParam(payload, "default"));
            }

            default:
                return null;
        }
    }

    private static final Set<String> GET_FIELD_ARGUMENTS = Set.of("field", "input");

    /**
     * {@code {$getField: "name"}} or {@code {$getField: {field: ..., input: ...}}}: the field of that name, which may contain dots and
     * dollars. It is no path, so an array as input has no field.
     */
    private static Expr getFieldOf(Object spec) {
        Object fieldSpec = spec;
        Object inputSpec = "$$CURRENT";

        if (spec instanceof Map<?, ?> m && (m.isEmpty() || !m.keySet().iterator().next().toString().startsWith("$"))) {
            for (Object key : m.keySet()) {
                if (!GET_FIELD_ARGUMENTS.contains(key)) {
                    throw expressionError(3041701, "$getField found an unknown argument: " + key);
                }
            }

            if (!m.containsKey("field")) {
                throw expressionError(3041702, "$getField requires 'field' to be specified");
            }

            if (!m.containsKey("input")) {
                throw expressionError(3041703, "$getField requires 'input' to be specified");
            }

            fieldSpec = m.get("field");
            inputSpec = m.get("input");
        }

        Expr field = parse(fieldSpec);
        Expr input = parse(inputSpec);

        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return UtilsMap.of("$getField", spec);
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                Object ret = evaluateOrMissing(context);
                return ret == ExprPaths.MISSING ? null : ret;
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                if (!(eval(field, context) instanceof String name)) {
                    throw expressionError(3041704, "$getField requires 'field' to evaluate to type String");
                }

                Object document = evalOrMissing(input, context);

                if (document == null) {
                    return null;
                }

                if (!(document instanceof Map<?, ?> m)) {
                    return ExprPaths.MISSING;
                }

                Object value = m.get(name);
                return value == null && !m.containsKey(name) ? ExprPaths.MISSING : value;
            }
        };
    }

    private static final Set<String> CONVERT_ARGUMENTS = Set.of("input", "to", "onError", "onNull", "base", "format", "byteOrder");

    /** parse() loses the code of an exception a builder throws, so what mongod refuses is refused on evaluation */
    private static Expr refusedExpr(String op, Object operand, int code, String message) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return UtilsMap.of("$" + op, operand);
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                throw expressionError(code, message);
            }
        };
    }

    /** The name a loop declares in a named-parameter document: {@code null} when the key is absent. */
    private static String declaredName(Map<?, ?> payload, String key) {
        return payload.containsKey(key) ? variableName(payload.get(key)) : null;
    }

    /** The name of a user variable: mongod wants a lowercase first letter (or one outside of ASCII), then letters, digits and "_". */
    private static String variableName(Object name) {
        String n = name instanceof String s ? s : "";
        boolean valid = !n.isEmpty() && (n.charAt(0) >= 'a' && n.charAt(0) <= 'z' || n.charAt(0) > 127)
                        && n.chars().allMatch(c -> c > 127 || c == '_' || Character.isLetterOrDigit(c));

        if (!valid) {
            throw expressionError(9, "'" + n + "' is not a valid user variable name");
        }

        return n;
    }

    private static void requireDistinctNames(int code, String op, String... names) {
        Set<String> seen = new HashSet<>();

        for (String name : names) {
            if (name != null && !seen.add(name)) {
                throw expressionError(code, op + ": the variable name " + name + " is used twice");
            }
        }
    }

    private static void requireKeys(String op, Map<?, ?> payload, Set<String> known) {
        for (Object key : payload.keySet()) {
            if (!known.contains(key)) {
                throw expressionError(28647, "Unrecognized parameter to $" + op + ": " + key);
            }
        }
    }

    /**
     * The document that is the only operand of an operator: another operator ({@code {$abs: {$add: [...]}}}) is an expression as a
     * whole, everything else is a document of named parameters.
     */
    private static Object parseOperandDocument(Map<?, ?> operand) {
        boolean isOperator = !operand.isEmpty() && operand.keySet().iterator().next().toString().startsWith("$");
        return isOperator ? parse(operand) : parseMap(operand);
    }

    /** the static methods parse() looks the builders up in; read once, getDeclaredMethods() copies every method on each call */
    private static final Method[] BUILDERS = Arrays.stream(Expr.class.getDeclaredMethods())
        .filter(m -> Modifier.isStatic(m.getModifiers()) && !m.isSynthetic())
        .toArray(Method[]::new);

    /** an error that has mongod's code must not be lost while the builders of an operator are tried */
    private static void rethrowRefusal(Exception e) {
        Throwable cause = e instanceof java.lang.reflect.InvocationTargetException i ? i.getCause() : e;

        if (cause instanceof MorphiumDriverException refusal && refusal.getMongoCode() != null) {
            throw refusal;
        }
    }

    @SuppressWarnings("ConstantConditions")
    public static Expr parse(Object o) {
        Logger log = LoggerFactory.getLogger(Expr.class);

        if (o instanceof Expr e) {
            return e;
        }

        if (o instanceof Map) {
            if (((Map) o).isEmpty()) {
                // the empty document is a literal, e.g. {a: {}} in a compound _id
                return mapExpr(new LinkedHashMap<>());
            }

            String k = (String)((Map) o).keySet().stream().findFirst().get();

            if (!k.startsWith("$")) {
                // A map whose first key is not an operator is a document literal in expression
                // position (e.g. {n: 1} as the sortBy spec of $sortArray) - MongoDB evaluates
                // each value; failing here made every literal sub-document a parse error.
                for (Object key : ((Map<?, ?>) o).keySet()) {
                    if (key.toString().startsWith("$")) {
                        throw expressionError(16410, "FieldPath field names may not start with '$'");
                    }
                }

                return mapExpr((Map<String, Expr>) parseMap((Map) o));
            }

            if (k.equals("$literal")) {
                // MOR-155: the operand of $literal is a value, never an expression: "$f" is the text $f and a document is a document
                return literalValue(((Map) o).get("$literal"));
            }

            // wrong numbers of operands and wrong parameters are refused before anything is built
            ExprArity.check(k, ((Map<?, ?>) o).get(k));
            k = k.replaceAll("\\$", "");

            if (k.equals("getField")) {
                return getFieldOf(((Map<?, ?>) o).get("$getField"));
            }

            if (k.equals("map") && ((Map) o).get("$map") instanceof Map) {
                // Dispatch $map explicitly: the reflective k+"Expr" lookup would also match
                // mapExpr() (a document literal factory) and the winner would depend on
                // reflection order.
                return map((Map) parseMap((Map)((Map) o).get("$map")));
            }

            if (k.equals("cond") && ((Map) o).get("$cond") instanceof Map) {
                // mongod's second spelling {$cond: {if, then, else}}: the reflective lookup only
                // knows the positional cond(condition, then, else) and failed with
                // "could not parse operation cond" for this form (#376).
                Map<?, ?> c = (Map<?, ?>) ((Map) o).get("$cond");
                return cond(parse(c.get("if")), parse(c.get("then")), parse(c.get("else")));
            }

            if (((Map) o).get("$" + k) instanceof Map) {
                // mongod's documented form for most operators is a named-parameter document,
                // e.g. {$dateFromString: {dateString: ..., format: ..., timezone: ..., onError: ...}}.
                // The reflective lookup below only knows the positional builders, and a Map payload
                // never matches their parameter count - it ended in "could not parse operation
                // dateFromString". Map the document onto the builder's parameters by name.
                Expr named = parseNamedOperator(k, (Map<?, ?>) ((Map) o).get("$" + k));

                if (named != null) {
                    return named;
                }
            }

            if ((k.equals("allElementsTrue") || k.equals("anyElementTrue")) && ((Map) o).get("$" + k) instanceof List<?> args
                    && args.size() != 1) {
                // the builder would wrap them into one array, mongod refuses them in a pipeline
                throw expressionError(16020, "Expression $" + k + " takes exactly 1 arguments. " + args.size() + " were passed in.");
            }

            // An operator with ONE operand ({$max: "$arr"} or {$max: ["$arr"]}) matches both overloads of a builder that has a
            // single-operand form and a varargs form (avg, max, min, sum, stdDevPop, stdDevSamp, mergeObjects). Only the
            // single-operand form walks into an array, which is what mongod does for one operand; the varargs form takes the
            // array as one value. getDeclaredMethods() has no defined order, so which overload won changed from one JVM to the
            // next. The varargs form is therefore only kept as a fallback and used when no other overload took the operand.
            Method varargsFallback = null;
            Expr varargsOperand = null;

            // the builder of $toString is called toStr; the key of the document stays
            String builder = k.equals("toString") ? "toStr" : k;
            String exprBuilder = builder + "Expr";

            for (Method m : BUILDERS) {
                if (m.getName().equals(builder) || m.getName().equals(exprBuilder)) {
                    // log.info("Got method for op: " + k + "  method: " + m.getName());
                    try {
                        Object p = ((Map) o).get("$" + k);

                        if (p instanceof List) {
                            @SuppressWarnings("unchecked")
                            List<Expr> l = new ArrayList();

                            for (Object param : (List) p) {
                                l.add(parse(param));
                            }

                            if (m.getParameterCount() == 1 && m.getParameterTypes()[0].equals(List.class)) {
                                p = l;
                            } else if (l.size() != m.getParameterCount() && !m.getParameterTypes()[0].isArray()) {
                                //log.warn("wrong number of method params, maybe overloaded?");
                                continue;
                            } else if (l.size() == 1) {
                                p = l.get(0);
                            } else {
                                p = l.toArray(new Expr[0]);
                            }
                        } else if (p instanceof Map) {
                            p = parseOperandDocument((Map<?, ?>) p);
                        } else {
                            p = parse(p);
                        }

                        if (p.getClass().isArray()) {
                            if (!m.getParameterTypes()[0].isArray() && m.getParameterCount() != ((Object[]) p).length) {
                                log.debug("Wrong method, maybe... parameter count mismatch");
                                continue;
                            }
                        } else if (m.getParameterCount() > 1) {
                            log.debug("Wrong method, maybe... method needs more than one param, but we only have one");
                            continue;
                        } else if (m.getParameterCount() == 1 && m.getParameterTypes()[0].isArray() && !p.getClass().isArray()) {
                            if (varargsFallback == null && p instanceof Expr) {
                                varargsFallback = m;
                                varargsOperand = (Expr) p;
                            }

                            continue;
                        }

                        if (!p.getClass().isArray() && !m.getParameterTypes()[0].isArray() && !m.getParameterTypes()[0].isInstance(p)) {
                            // e.g. the overload for a document of named parameters, when the operand is an expression
                            continue;
                        }

                        if (m.getParameterCount() > 1 && p.getClass().isArray()) {
                            m.setAccessible(true);
                            Object[] prm = new Object[m.getParameterCount()];

                            for (int i = 0; i < prm.length; i++) {
                                prm[i] = ((Object[]) p)[i];
                            }

                            return (Expr) m.invoke(null, prm);
                        }

                        m.setAccessible(true);
                        return (Expr) m.invoke(null, p);
                    } catch (Exception e) {
                        rethrowRefusal(e);
                        log.error("Error during parsing of expr", e);
                    }
                }
            }

            if (varargsFallback != null) {
                try {
                    varargsFallback.setAccessible(true);
                    return (Expr) varargsFallback.invoke(null, (Object) new Expr[] {varargsOperand});
                } catch (Exception e) {
                    rethrowRefusal(e);
                    log.error("Error during parsing of expr", e);
                }
            }

            if (((Map<?, ?>) o).get("$" + k) instanceof Map<?, ?> operand
                    && !(ExprArity.rules().get("$" + k) instanceof ExprArity.Named)
                    && (operand.isEmpty() || !operand.keySet().iterator().next().toString().startsWith("$"))) {
                // no parameters of this operator: a literal document as its one operand, as in {$op: [document]}
                // parsed here: what the builder loop catches loses its error code
                return parse(UtilsMap.of("$" + k, Collections.singletonList(parse(operand))));
            }

            if (Arrays.stream(BUILDERS).noneMatch(m -> m.getName().equals(builder) || m.getName().equals(exprBuilder))) {
                throw expressionError(168, "Unrecognized expression '$" + k + "'");
            }

            throw new IllegalArgumentException("could not parse operation " + k);
        } else if (o instanceof List) {
            List<Expr> ret = new ArrayList<>();

            for (Object e : ((List) o)) {
                ret.add(parse(e));
            }

            return new ValueExpr() {
                @Override
                public Object toQueryObject() {
                    return ret.stream().map(Expr::toQueryObject).collect(java.util.stream.Collectors.toList());
                }

                @Override
                public Object evaluate(Map<String, Object> context) {
                    return ret.stream().map(e -> e.evaluate(context)).collect(java.util.stream.Collectors.toList());
                }
            };
        } else if (o instanceof String && ((String) o).startsWith("$")) {
            //field Ref
            return field(((String) o));
        } else {
            return new ValueExpr() {
                @Override
                public Object toQueryObject() {
                    return o;
                }
            };
        }

        //throw new RuntimeException("parsing failed");
    }

    public static Expr abs(Expr e) {
        return unaryMath("abs", e, n -> {
            switch (MongoNumbers.kind(n)) {
                case MongoNumbers.DECIMAL:
                    BigDecimal d = MongoNumbers.toDecimal(n);
                    return d == null ? n : d.abs();

                case MongoNumbers.DOUBLE:
                    return Math.abs(n.doubleValue());

                default:
                    long v = n.longValue();

                    if (v == Long.MIN_VALUE) {
                        throw expressionError(28680, "can't take $abs of long long min");
                    }

                    return MongoNumbers.kind(n) == MongoNumbers.INT ? MongoNumbers.narrow(Math.abs(v)) : (Number) Math.abs(v);
            }
        });
    }

    public static Expr date(Date d) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return d;
            }
        };
    }

    public static Expr now() {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return new Date();
            }
        };
    }

    /**
     * returning a hard coded field reference, better use field(Enum,Class, Morphium) instead!
     * field name here is hardcoded to field.name()!
     *
     * @param field
     * @return
     */
    public static Expr field(Enum field) {
        return field(field.name());
    }

    /**
     * generate field mapping according to @entity settings in class/Morphium config
     *
     * @param name
     * @param type
     * @param m
     * @return
     */
    public static Expr field(Enum name, Class type, Morphium m) {
        return field(m.getARHelper().getMongoFieldName(type, name.name()));
    }

    /**
     * returning a hard-coded field reference
     *
     * @param name
     * @return
     */
    public static Expr field(String name) {
        return new FieldExpr(name);
    }

    public static Expr mapExpr(Map<String, Expr> map) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                Map<String, Object> ret = new LinkedHashMap<>();

                for (Map.Entry<String, Expr> e : map.entrySet()) {
                    ret.put(e.getKey(), e.getValue().toQueryObject());
                }

                return ret;
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                Map<String, Object> ret = new LinkedHashMap<>();

                for (Map.Entry<String, Expr> e : map.entrySet()) {
                    Object value = e.getValue().evaluateOrMissing(context);

                    if (value != ExprPaths.MISSING) {
                        ret.put(e.getKey(), value);
                    }
                }

                return ret;
            }
        };
    }

    public static Expr add(Expr... expr) {
        return new OpExpr("add", Arrays.asList(expr)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Number sum = 0;
                Date date = null;
                boolean onlyInts = true;

                // mongod looks at the operands one after the other: null ends the expression, a wrong type is refused
                for (Expr f : expr) {
                    Object v = eval(f, context);

                    if (v == null) {
                        return null;
                    }

                    if (v instanceof Date d) {
                        if (date != null) {
                            throw expressionError(16612, "only one date allowed in an $add expression");
                        }

                        date = d;
                    } else if (v instanceof Number n) {
                        onlyInts &= MongoNumbers.kind(n) == MongoNumbers.INT;
                        sum = MongoNumbers.add(sum, n);
                    } else {
                        throw expressionError(14, "$add only supports numeric or date types, not " + bsonTypeName(v));
                    }
                }

                if (date != null) {
                    return new Date(date.getTime() + roundToMillis(sum));
                }

                // ints that passed the int range and came back are an int again
                return onlyInts && sum instanceof Long l ? MongoNumbers.narrow(l) : sum;
            }
        };
    }

    // ---- dates and timestamps (GH-401) ------------------------------------------------------------------------------------

    static final DateTimeFormatter DATE_TO_STRING = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private static boolean isDateOrTimestamp(Object v) {
        return v instanceof Date || v instanceof MongoTimestamp;
    }

    static MorphiumDriverException expressionError(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    private static long roundToMillis(Number n) {
        return BigDecimal.valueOf(n.doubleValue()).setScale(0, RoundingMode.HALF_UP).longValue();
    }

    private static Object subtractDate(Object a, Object b) {
        if (a instanceof Date x && b instanceof Date y) {
            return x.getTime() - y.getTime();
        }

        if (a instanceof Date x && b instanceof Number n) {
            return new Date(x.getTime() - roundToMillis(n));
        }

        throw expressionError(14, "can't $subtract " + bsonTypeName(b) + " from " + (a instanceof Date ? "Date" : bsonTypeName(a)));
    }

    public static Expr doubleExpr(double d) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return d;
            }
        };
    }

    public static Expr intExpr(int i) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return i;
            }
        };
    }

    public static Expr bool(boolean v) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return v;
            }
        };
    }

    public static Expr arrayExpr(Expr... elem) {
        return new ArrayExpr(elem);
    }

    public static Expr string(String str) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return str;
            }
        };
    }

    public static Expr ceil(Expr e) {
        return unaryMath("ceil", e, n -> integralOf(n, RoundingMode.CEILING));
    }

    public static Expr divide(Expr divident, Expr divisor) {
        return binaryMath("divide", divident, divisor, 14, 14, (a, b) -> {
            if (isZero(b)) {
                throw expressionError(2, "can't $divide by zero");
            }

            if (MongoNumbers.kind(a) == MongoNumbers.DECIMAL || MongoNumbers.kind(b) == MongoNumbers.DECIMAL) {
                BigDecimal x = MongoNumbers.toDecimal(a);
                BigDecimal y = MongoNumbers.toDecimal(b);

                if (x != null && y != null) {
                    return x.divide(y, MathContext.DECIMAL128);
                }
            }

            return a.doubleValue() / b.doubleValue();
        });
    }

    public static Expr exp(Expr e) {
        return unaryMath("exp", e, n -> Math.exp(n.doubleValue()));
    }

    public static Expr floor(Expr e) {
        return unaryMath("floor", e, n -> integralOf(n, RoundingMode.FLOOR));
    }

    public static Expr ln(Expr e) {
        return unaryMath("ln", e, n -> Math.log(positive("ln", 28766, n)));
    }

    public static Expr log(Expr num, Expr base) {
        return binaryMath("log", num, base, 28756, 28757, (n, b) -> {
            double argument = positive("log", 28758, n);

            if (b.doubleValue() <= 0 || b.doubleValue() == 1) {
                throw expressionError(28759, "$log's base must be a positive number not equal to 1");
            }

            return Math.log(argument) / Math.log(b.doubleValue());
        });
    }

    public static Expr log10(Expr e) {
        return unaryMath("log10", e, n -> Math.log10(positive("log10", 28761, n)));
    }

    public static Expr mod(Expr divident, Expr divisor) {
        return binaryMath("mod", divident, divisor, 16611, 16611, (a, b) -> {
            if (isZero(b)) {
                throw expressionError(16610, "can't $mod by zero");
            }

            int kind = Math.max(MongoNumbers.kind(a), MongoNumbers.kind(b));

            if (kind == MongoNumbers.DECIMAL) {
                BigDecimal x = MongoNumbers.toDecimal(a);
                BigDecimal y = MongoNumbers.toDecimal(b);

                if (x != null && y != null) {
                    return x.remainder(y, MathContext.DECIMAL128);
                }
            }

            if (kind >= MongoNumbers.DOUBLE) {
                return a.doubleValue() % b.doubleValue();
            }

            long r = a.longValue() % b.longValue();
            return kind == MongoNumbers.INT ? MongoNumbers.narrow(r) : (Number) r;
        });
    }

    private static Object eval(Expr e, Map<String, Object> context) {
        Object r = e.evaluate(context);

        while (r instanceof Expr) {
            r = eval(((Expr) r), context);
        }

        return r;
    }

    private static Object evalOrMissing(Expr e, Map<String, Object> context) {
        Object r = e.evaluateOrMissing(context);
        return r instanceof Expr nested ? evalOrMissing(nested, context) : r;
    }

    public static Expr multiply(Expr e1, Expr e2) {
        return multiply(new Expr[] {e1, e2});
    }

    /** $multiply takes any number of operands, the product of none is 1 */
    public static Expr multiply(Expr... expr) {
        return new OpExpr("multiply", Arrays.asList(expr)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Number product = 1;

                // mongod looks at the operands one after the other: null ends the expression, a wrong type is refused
                for (Expr f : expr) {
                    Object v = eval(f, context);

                    if (v == null) {
                        return null;
                    }

                    product = MongoNumbers.multiply(product, numberOperand("multiply", 14, v));
                }

                return product;
            }
        };
    }

    public static Expr pow(Expr num, Expr exponent) {
        return binaryMath("pow", num, exponent, 28762, 28763, Expr::powOf);
    }

    private static Number powOf(Number base, Number exponent) {
        if (exponent.doubleValue() < 0 && isZero(base)) {
            throw expressionError(28764, "$pow cannot take a base of 0 and a negative exponent");
        }

        int kind = Math.max(MongoNumbers.kind(base), MongoNumbers.kind(exponent));

        if (kind == MongoNumbers.DECIMAL) {
            BigDecimal x = MongoNumbers.toDecimal(base);
            BigDecimal y = MongoNumbers.toDecimal(exponent);

            if (x != null && y != null && y.stripTrailingZeros().scale() <= 0 && y.abs().compareTo(BigDecimal.valueOf(999_999_999)) <= 0) {
                return x.pow(y.intValue(), MathContext.DECIMAL128);
            }

            double r = Math.pow(base.doubleValue(), exponent.doubleValue());
            return Double.isFinite(r) ? new BigDecimal(r, MathContext.DECIMAL128) : (Number) r;
        }

        if (kind < MongoNumbers.DOUBLE && exponent.longValue() >= 0) {
            long b = base.longValue();
            long e = exponent.longValue();
            long r = 1;

            if (b >= -1 && b <= 1) {
                r = e == 0 || b == 1 ? 1 : b == 0 || (e & 1) != 0 ? b : 1;
            } else {
                // a base of 2 or more leaves the range of a long after at most 63 steps
                for (long i = 0; i < e; i++) {
                    long next = r * b;

                    if (Math.multiplyHigh(r, b) != (next >> 63)) {
                        return Math.pow(b, e);
                    }

                    r = next;
                }
            }

            return kind == MongoNumbers.INT ? MongoNumbers.narrow(r) : (Number) r;
        }

        return Math.pow(base.doubleValue(), exponent.doubleValue());
    }

    public static Expr round(Expr e) {
        return unaryMath("round", e, n -> roundToPlace(n, 0, RoundingMode.HALF_EVEN));
    }

    public static Expr round(Expr e, Expr place) {
        return binaryMath("round", e, place, 51081, 16004, (n, p) -> roundToPlace(n, placeOf("round", p), RoundingMode.HALF_EVEN));
    }

    /**
     * $round (half to even, "banker's rounding") and $trunc (towards zero) to a decimal place; a negative place rounds to
     * tens, hundreds, ... The result keeps the numeric type of the input.
     */
    private static Number roundToPlace(Number v, int place, RoundingMode mode) {
        switch (MongoNumbers.kind(v)) {
            case MongoNumbers.DECIMAL:
                BigDecimal d = MongoNumbers.toDecimal(v);
                return d == null ? v : d.scale() > place ? d.setScale(place, mode) : d;

            case MongoNumbers.DOUBLE:
                double x = v.doubleValue();
                return Double.isFinite(x) ? BigDecimal.valueOf(x).setScale(place, mode).doubleValue() : v;

            default:
                if (place >= 0) {
                    return v;
                }

                long r;

                try {
                    r = BigDecimal.valueOf(v.longValue()).setScale(place, mode).longValueExact();
                } catch (ArithmeticException e) {
                    throw expressionError(51080, "the rounded value does not fit into a long");
                }

                return MongoNumbers.kind(v) == MongoNumbers.INT ? MongoNumbers.narrow(r) : (Number) r;
        }
    }

    /** the decimal place of $round and $trunc: a whole number from -20 to 100, an unbounded one needs unlimited memory */
    private static int placeOf(String op, Number place) {
        double p = place.doubleValue();

        if (p != Math.rint(p)) {
            throw expressionError(51082, "precision argument to $" + op + " must be a integral value");
        }

        if (p < -20 || p > 100) {
            throw expressionError(51083, "cannot apply $" + op + " with a precision outside of -20 to 100");
        }

        return (int) p;
    }

    /** whether a number is a whole one in the range of an int */
    private static boolean isInt32(Number n) {
        double d = n.doubleValue();
        return d == Math.rint(d) && d >= Integer.MIN_VALUE && d <= Integer.MAX_VALUE;
    }

    /** $ceil and $floor: whole numbers stay what they are */
    private static Number integralOf(Number n, RoundingMode mode) {
        switch (MongoNumbers.kind(n)) {
            case MongoNumbers.DECIMAL:
                BigDecimal d = MongoNumbers.toDecimal(n);
                return d == null ? n : d.setScale(0, mode);

            case MongoNumbers.DOUBLE:
                return mode == RoundingMode.CEILING ? Math.ceil(n.doubleValue()) : Math.floor(n.doubleValue());

            default:
                return n;
        }
    }

    private static boolean isZero(Number n) {
        return n instanceof BigDecimal d ? d.signum() == 0 : n.doubleValue() == 0;
    }

    /** A numeric operand; anything else is refused with mongod's code of the operator. */
    private static Number numberOperand(String op, int code, Object v) {
        if (v instanceof Number n) {
            return n;
        }

        throw expressionError(code, "$" + op + " only supports numeric types, not " + bsonTypeName(v));
    }

    /** the argument of a logarithm; NaN passes, it gives NaN */
    private static double positive(String op, int code, Number n) {
        if (n.doubleValue() <= 0) {
            throw expressionError(code, "$" + op + "'s argument must be a positive number");
        }

        return n.doubleValue();
    }

    /** An operator on one number: a null or missing operand gives null. */
    private static Expr unaryMath(String op, Expr e, Function<Number, Object> function) {
        return new OpExprNoList(op, e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(e, context);
                return v == null ? null : function.apply(numberOperand(op, 28765, v));
            }
        };
    }

    /** An operator on two numbers: a null or missing operand on either side gives null, before the types are looked at. */
    private static Expr binaryMath(String op, Expr first, Expr second, int firstCode, int secondCode,
                                   BiFunction<Number, Number, Object> function) {
        return new OpExpr(op, Arrays.asList(first, second)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object a = eval(first, context);
                Object b = eval(second, context);

                if (a == null || b == null) {
                    return null;
                }

                return function.apply(numberOperand(op, firstCode, a), numberOperand(op, secondCode, b));
            }
        };
    }

    public static Expr sqrt(Expr e) {
        return unaryMath("sqrt", e, n -> {
            if (n.doubleValue() < 0) {
                throw expressionError(28714, "$sqrt's argument must be greater than or equal to 0");
            }

            return Math.sqrt(n.doubleValue());
        });
    }

    public static Expr subtract(Expr e1, Expr e2) {
        return new OpExpr("subtract", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object a = eval(e1, context);
                Object b = eval(e2, context);

                if (a == null || b == null) {
                    return null;
                }

                if (isDateOrTimestamp(a) || isDateOrTimestamp(b)) {
                    return subtractDate(a, b);
                }

                return MongoNumbers.subtract(numberOperand("subtract", 14, a), numberOperand("subtract", 14, b));
            }
        };
    }

    public static Expr trunc(Expr num, Expr place) {
        return binaryMath("trunc", num, place, 51081, 16004, (n, p) -> roundToPlace(n, placeOf("trunc", p), RoundingMode.DOWN));
    }

    /** $trunc without a place: the whole part, in the type of the input. */
    public static Expr trunc(Expr num) {
        return unaryMath("trunc", num, n -> roundToPlace(n, 0, RoundingMode.DOWN));
    }

    //Array Expression Operators
    public static Expr arrayElemAt(Expr array, Expr index) {
        return new OpExpr("arrayElemAt", Arrays.asList(array, index)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object result = evaluateOrMissing(context);
                return result == ExprPaths.MISSING ? null : result;
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                Object lst = eval(array, context);
                Object at = eval(index, context);

                if (lst == null || at == null) {
                    return null;
                }

                if (!(lst instanceof List<?> l)) {
                    throw expressionError(28689, "$arrayElemAt's first argument must be an array, but is " + bsonTypeName(lst));
                }

                if (!(at instanceof Number n)) {
                    throw expressionError(28690, "$arrayElemAt's second argument must be a numeric value, but is " + bsonTypeName(at));
                }

                if (n.doubleValue() != (int) n.doubleValue()) {
                    throw expressionError(28691, "$arrayElemAt's second argument must be representable as a 32-bit integer");
                }

                // a negative index counts from the end, out of range there is no value
                long i = n.intValue() < 0 ? (long) l.size() + n.intValue() : n.intValue();
                return i >= 0 && i < l.size() ? l.get((int) i) : ExprPaths.MISSING;
            }
        };
    }


    public static Expr arrayToObject(Expr array) {
        return new OpExpr("arrayToObject", Collections.singletonList(array)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(array, context);

                if (v == null) {
                    return null;
                }

                if (!(v instanceof List)) {
                    throw new IllegalArgumentException("$arrayToObject requires an array, got " + v.getClass().getName());
                }

                // Two input shapes per MongoDB: [[k, v], ...] or [{k: ..., v: ...}, ...];
                // later duplicate keys win, as on the server.
                Map<String, Object> ret = new LinkedHashMap<>();

                for (Object el : (List<?>) v) {
                    if (el instanceof List && ((List<?>) el).size() == 2) {
                        ret.put(((List<?>) el).get(0).toString(), ((List<?>) el).get(1));
                    } else if (el instanceof Map && ((Map<?, ?>) el).containsKey("k") && ((Map<?, ?>) el).containsKey("v")) {
                        ret.put(((Map<?, ?>) el).get("k").toString(), ((Map<?, ?>) el).get("v"));
                    } else {
                        throw new IllegalArgumentException("$arrayToObject: elements must be [k,v] pairs or {k,v} documents");
                    }
                }

                return ret;
            }
        };
    }

    public static Expr concatArrays(Expr... arrays) {
        return new OpExpr("concatArrays", Arrays.asList(arrays)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Object> ret = new ArrayList<>();

                // one after the other: null ends the expression, what is no array is refused
                for (Expr e : arrays) {
                    Object v = eval(e, context);

                    if (v == null) {
                        return null;
                    }

                    ret.addAll(arrayOperand("concatArrays", 28664, v));
                }

                return ret;
            }
        };
    }

    private static List<?> arrayOperand(String op, int code, Object v) {
        if (v instanceof List<?> l) {
            return l;
        }

        throw expressionError(code, "$" + op + " requires an array, not " + bsonTypeName(v));
    }

    public static Expr filter(Expr inputArray, String as, Expr cond) {
        return filterOf(inputArray, as, null, cond, null);
    }

    /**
     * $filter with the name of the element index (MongoDB 8.3) and a limit; {@code as}, {@code arrayIndexAs} and {@code limit} may
     * be {@code null}. Without names the element is {@code $$this} and its index {@code $$IDX}.
     */
    public static Expr filter(Expr inputArray, String as, String arrayIndexAs, Expr cond, Expr limit) {
        return filterOf(inputArray, as, arrayIndexAs, cond, limit);
    }

    private static Expr filterOf(Expr inputArray, String as, String arrayIndexAs, Expr cond, Expr limit) {
        Map<String, Expr> input = UtilsMap.of("input", inputArray);

        if (as != null) {
            input.put("as", string(as));
        }

        if (arrayIndexAs != null) {
            input.put("arrayIndexAs", string(arrayIndexAs));
        }

        input.put("cond", cond);

        if (limit != null) {
            input.put("limit", limit);
        }

        return new MapOpExpr("filter", input) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object in = eval(inputArray, context);

                if (in == null) {
                    return null;
                }

                if (!(in instanceof List)) {
                    throw expressionError(28651, "input to $filter must be an array not " + bsonTypeName(in));
                }

                long max = filterLimit(limit == null ? null : eval(limit, context));
                requireDistinctNames(9375801, "$filter", as, arrayIndexAs);
                String name = as == null ? "this" : as;
                String indexName = arrayIndexAs == null ? "IDX" : arrayIndexAs;
                // Work on a copy so the variable binding never leaks into the caller's context.
                Map<String, Object> eff = context == null ? new HashMap<>() : new HashMap<>(context);
                List<Object> ret = new ArrayList<>();
                int index = 0;

                for (Object el : (List<?>) in) {
                    if (ret.size() >= max) {
                        break;
                    }

                    if (el instanceof Expr) {
                        el = eval((Expr) el, context);
                    }

                    bindVariable(eff, name, el);
                    bindVariable(eff, indexName, index++);

                    if (MongoNumbers.isTrue(eval(cond, eff))) {
                        ret.add(el);
                    }
                }

                return ret;
            }
        };
    }

    private static long filterLimit(Object limit) {
        if (limit == null) {
            return Long.MAX_VALUE;
        }

        if (!(limit instanceof Number n) || n.doubleValue() != Math.rint(n.doubleValue())) {
            throw expressionError(327391, "$filter: limit must be an integer");
        }

        if (n.longValue() < 1) {
            throw expressionError(327392, "$filter: limit must be greater than 0");
        }

        return n.longValue();
    }

    public static Expr first(Expr e) {
        return new OpExprNoList("first", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object result = evaluateOrMissing(context);
                return result == ExprPaths.MISSING ? null : result;
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                // Outside $group, $first is the array operator (MongoDB 4.4+): first element,
                // null for null/missing input, no value for empty arrays.
                Object v = eval(e, context);

                if (v == null) {
                    return null;
                }

                if (v instanceof List) {
                    return ((List<?>) v).isEmpty() ? ExprPaths.MISSING : ((List<?>) v).get(0);
                }

                throw new IllegalArgumentException("$first requires an array outside of $group, got " + v.getClass().getName());
            }
        };
    }

    public static Expr in(Expr elem, Expr array) {
        return new OpExpr("in", Arrays.asList(elem, array)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = evalOrMissing(elem, context);
                Object arr = eval(array, context);

                if (!(arr instanceof List) && (arr == null || !arr.getClass().isArray())) {
                    throw expressionError(40081, "$in requires an array as a second argument, not " + bsonTypeName(arr));
                }

                int size = arr instanceof List ? ((List<?>) arr).size() : Array.getLength(arr);

                for (int i = 0; i < size; i++) {
                    Object value = arr instanceof List ? ((List<?>) arr).get(i) : Array.get(arr, i);

                    if (value instanceof Expr) {
                        value = eval((Expr) value, context);
                    }

                    if (equalOrMissing(value, v)) {
                        return true;
                    }
                }

                return false;
            }
        };
    }

    public static Expr indexOfArray(Expr array, Expr search) {
        return indexOfArray(array, search, null, null);
    }

    public static Expr indexOfArray(Expr array, Expr search, Expr start) {
        return indexOfArray(array, search, start, null);
    }

    /** {@code start} (inclusive) and {@code end} (exclusive) may be {@code null}: the whole array */
    public static Expr indexOfArray(Expr array, Expr search, Expr start, Expr end) {
        return new OpExpr("indexOfArray", Arrays.asList(array, search, start, end)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object lst0 = eval(array, context);

                if (lst0 == null) {
                    return null;
                }

                List<?> lst = arrayOperand("indexOfArray", 40090, lst0);
                Object o = eval(search, context);
                int from = bound(start, "starting", 0, context);
                int to = Math.min(bound(end, "ending", lst.size(), context), lst.size());

                for (int i = from; i < to; i++) {
                    // by value, as mongod compares: 2 is 2.0, equal byte[] are equal (MOR-137)
                    if (valueEquals(lst.get(i), o)) {
                        return i;
                    }
                }

                return -1;
            }

            private int bound(Expr e, String which, int absent, Map<String, Object> context) {
                if (e == null) {
                    return absent;
                }

                Object v = eval(e, context);

                if (!(v instanceof Number n) || !isInt32(n)) {
                    throw expressionError(9711600, "$indexOfArray requires an integral " + which + " index, found " + bsonTypeName(v));
                }

                if (n.intValue() < 0) {
                    throw expressionError(9711601, "$indexOfArray requires a nonnegative " + which + " index");
                }

                return n.intValue();
            }
        };
    }

    private static Expr indexOfArray(List lst) {
        if (lst.size() < 2 || lst.size() > 4) {
            return wrongArity("indexOfArray", 2, 4, lst);
        }

        return indexOfArray((Expr) lst.get(0), (Expr) lst.get(1), lst.size() > 2 ? (Expr) lst.get(2) : null,
                            lst.size() > 3 ? (Expr) lst.get(3) : null);
    }

    /** parse() loses the code of an exception a builder throws, so a wrong number of arguments is refused on evaluation */
    private static Expr wrongArity(String op, int min, int max, List<Expr> args) {
        return new OpExpr(op, args) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                throw expressionError(28667, "Expression $" + op + " takes at least " + min + " arguments, and at most " + max + ", but "
                                      + args.size() + " were passed in.");
            }
        };
    }

    public static Expr isArray(Expr array) {
        return new OpExpr("isArray", Collections.singletonList(array)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return eval(array, context) instanceof List;
            }
        };
    }

    public static Expr last(Expr e) {
        return new OpExprNoList("last", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object result = evaluateOrMissing(context);
                return result == ExprPaths.MISSING ? null : result;
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                // Outside $group, $last is the array operator (MongoDB 4.4+) - see first(Expr).
                Object v = eval(e, context);

                if (v == null) {
                    return null;
                }

                if (v instanceof List) {
                    return ((List<?>) v).isEmpty() ? ExprPaths.MISSING : ((List<?>) v).get(((List<?>) v).size() - 1);
                }

                throw new IllegalArgumentException("$last requires an array outside of $group, got " + v.getClass().getName());
            }
        };
    }

    public static Expr map(Expr inputArray, Expr as, Expr in) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("input", inputArray);

        if (as != null) {
            m.put("as", as);
        }

        m.put("in", in);
        return map(m);
    }

    /** $map with the name of the element index (MongoDB 8.3); {@code as} and {@code arrayIndexAs} may be {@code null}. */
    public static Expr map(Expr inputArray, Expr as, Expr arrayIndexAs, Expr in) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("input", inputArray);

        if (as != null) {
            m.put("as", as);
        }

        if (arrayIndexAs != null) {
            m.put("arrayIndexAs", arrayIndexAs);
        }

        m.put("in", in);
        return map(m);
    }

    private static Expr map(Map m) {
        @SuppressWarnings("unchecked")
        Map<String, Expr> params = (Map<String, Expr>) m;
        return new MapOpExpr("map", params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object input = params.get("input") == null ? null : eval(params.get("input"), context);

                if (input == null) {
                    return null;
                }

                if (!(input instanceof List)) {
                    throw new IllegalArgumentException("$map: input must resolve to an array, got " + input.getClass().getName());
                }

                String as = loopName("as", context);
                String arrayIndexAs = loopName("arrayIndexAs", context);
                requireDistinctNames(9375801, "$map", as, arrayIndexAs);
                String varName = as == null ? "this" : as;
                String indexName = arrayIndexAs == null ? "IDX" : arrayIndexAs;

                // Work on a copy so the variable binding never leaks into the caller's context.
                Map<String, Object> eff = new HashMap<>(context);
                List<Object> out = new ArrayList<>();
                int index = 0;

                for (Object el : (List<?>) input) {
                    bindVariable(eff, varName, el);
                    bindVariable(eff, indexName, index++);
                    out.add(eval(params.get("in"), eff));
                }

                return out;
            }

            private String loopName(String key, Map<String, Object> context) {
                if (!params.containsKey(key)) {
                    return null;
                }

                Object name = eval(params.get(key), context);
                return variableName(name instanceof String s ? s.replaceFirst("^\\$\\$", "") : name);
            }
        };
    }

    public static Expr objectToArray(Expr obj) {
        return new OpExprNoList("objectToArray", obj) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object value = eval(obj, context);

                if (value == null) {
                    return null;
                }

                if (!(value instanceof Map<?, ?> document)) {
                    throw expressionError(40390, "$objectToArray requires a document input, found: " + bsonTypeName(value));
                }

                List<Object> ret = new ArrayList<>(document.size());

                for (Map.Entry<?, ?> e : document.entrySet()) {
                    Map<String, Object> pair = new LinkedHashMap<>();
                    pair.put("k", e.getKey());
                    pair.put("v", e.getValue());
                    ret.add(pair);
                }

                return ret;
            }
        };
    }

    public static Expr range(Expr start, Expr end) {
        return range(start, end, null);
    }

    /** {@code step} may be {@code null}: 1 */
    public static Expr range(Expr start, Expr end, Expr step) {
        return new OpExpr("range", Arrays.asList(start, end, step)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                long from = int32(start, "starting", 34443, 34444, context);
                long to = int32(end, "ending", 34445, 34446, context);
                long by = step == null ? 1 : int32(step, "step", 34447, 34448, context);

                if (by == 0) {
                    throw expressionError(34449, "$range requires a non-zero step value");
                }

                // a step that points away from the end gives nothing
                long count = Math.max(0, (to - from + by - Long.signum(by)) / by);

                // refused before the list is built: mongod's estimate and its limit of 100 MB
                if (40 + 16 * count > 100 * 1024 * 1024) {
                    throw expressionError(146, "$range would use too much memory (" + (40 + 16 * count) + " bytes)");
                }

                List<Number> lst = new ArrayList<>((int) count);

                for (long i = 0; i < count; i++) {
                    lst.add((int) (from + i * by));
                }

                return lst;
            }

            private int int32(Expr e, String which, int typeCode, int valueCode, Map<String, Object> context) {
                Object v = eval(e, context);

                if (!(v instanceof Number n)) {
                    throw expressionError(typeCode, "$range requires a numeric " + which + " value, found value of type: " + bsonTypeName(v));
                }

                if (!isInt32(n)) {
                    throw expressionError(valueCode, "$range requires a " + which + " value that can be represented as a 32-bit integer");
                }

                return n.intValue();
            }
        };
    }

    private static Expr range(List lst) {
        if (lst.size() < 2 || lst.size() > 3) {
            return wrongArity("range", 2, 3, lst);
        }

        return range((Expr) lst.get(0), (Expr) lst.get(1), lst.size() > 2 ? (Expr) lst.get(2) : null);
    }

    public static Expr reverseArray(Expr array) {
        return new OpExprNoList("reverseArray", array) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // Copy before reversing: $reverseArray is a pure read and must not mutate the
                // source list (which may be a live reference into the source document, shared with
                // other pipeline stages).
                Object v = eval(array, context);

                if (v == null) {
                    return null;
                }

                List<Object> lst = new ArrayList<>(arrayOperand("reverseArray", 34435, v));
                Collections.reverse(lst);
                return lst;
            }
        };
    }

    public static Expr size(Expr array) {
        return new OpExprNoList("size", array) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return arrayOperand("size", 17124, eval(array, context)).size();
            }
        };
    }

    public static Expr reduce(Expr inputArray, Expr initValue, Expr in) {
        return reduce(inputArray, initValue, in, null, null, null);
    }

    /**
     * $reduce with own names for the element, the accumulated value (MongoDB 8.3) and the element index; each name may be
     * {@code null}, the defaults are {@code $$this}, {@code $$value} and {@code $$IDX}.
     */
    public static Expr reduce(Expr inputArray, Expr initValue, Expr in, String as, String valueAs, String arrayIndexAs) {
        Map<String, Expr> spec = UtilsMap.of("input", inputArray, "initialValue", initValue, "in", in);

        if (as != null) {
            spec.put("as", string(as));
        }

        if (valueAs != null) {
            spec.put("valueAs", string(valueAs));
        }

        if (arrayIndexAs != null) {
            spec.put("arrayIndexAs", string(arrayIndexAs));
        }

        return new MapOpExpr("reduce", spec) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object input = inputArray == null ? null : eval(inputArray, context);

                if (input == null) {
                    return null;
                }

                if (!(input instanceof List)) {
                    throw new IllegalArgumentException("$reduce: input must resolve to an array, got " + input.getClass().getName());
                }

                requireDistinctNames(9298401, "$reduce", as, valueAs, arrayIndexAs);
                String elementName = as == null ? "this" : as;
                String valueName = valueAs == null ? "value" : valueAs;
                String indexName = arrayIndexAs == null ? "IDX" : arrayIndexAs;
                // Work on a copy so the variables never leak into the caller's context.
                Map<String, Object> eff = context == null ? new HashMap<>() : new HashMap<>(context);
                Object value = initValue == null ? null : eval(initValue, context);

                int index = 0;

                for (Object el : (List<?>) input) {
                    bindVariable(eff, elementName, el);
                    bindVariable(eff, valueName, value);
                    bindVariable(eff, indexName, index++);
                    value = eval(in, eff);
                }

                return value;
            }
        };
    }

    public static Expr slice(Expr array, Expr pos, Expr n) {
        return new OpExpr("slice", Arrays.asList(array, pos, n)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(array, context);
                Object p = eval(pos, context);
                Object count = eval(n, context);

                if (v == null || p == null || count == null) {
                    return null;
                }

                List<?> lst = arrayOperand("slice", 28724, v);
                int posN = numberOperand("slice", 28725, p).intValue();
                int len = numberOperand("slice", 28727, count).intValue();
                return lst.subList(posN, posN + len);
            }
        };
    }

    public static Expr slice(Expr array, Expr n) {
        return new OpExpr("slice", Arrays.asList(array, n)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(array, context);
                Object count = eval(n, context);

                if (v == null || count == null) {
                    return null;
                }

                List<?> lst = arrayOperand("slice", 28724, v);
                int len = numberOperand("slice", 28725, count).intValue();
                return lst.subList(0, len);
            }
        };
    }

    public static Expr sortArray(Expr input, Expr sortBy) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("input", input);
        m.put("sortBy", sortBy);
        return sortArray(m);
    }

    private static Expr sortArray(Map m) {
        @SuppressWarnings("unchecked")
        Map<String, Expr> params = (Map<String, Expr>) m;
        return new MapOpExpr("sortArray", params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object in = evalParam(params, "input", context);

                if (in == null) {
                    return null;
                }

                if (!(in instanceof List)) {
                    throw new IllegalArgumentException("$sortArray: input must resolve to an array, got " + in.getClass().getName());
                }

                List<Object> lst = new ArrayList<>((List<?>) in);
                Object sb = evalParam(params, "sortBy", context);
                Comparator<Object> cmp;

                if (sb instanceof Map) {
                    // field spec: {field: 1|-1, ...} - order of the entries is significant
                    @SuppressWarnings("unchecked")
                    Map<String, Object> spec = (Map<String, Object>) sb;
                    cmp = (a, b) -> {
                        for (Map.Entry<String, Object> en : spec.entrySet()) {
                            int dir = ((Number) en.getValue()).intValue() < 0 ? -1 : 1;
                            int c = compareValues(pathValue(a, en.getKey()), pathValue(b, en.getKey())) * dir;

                            if (c != 0) {
                                return c;
                            }
                        }

                        return 0;
                    };
                } else {
                    int dir = sb instanceof Number && ((Number) sb).intValue() < 0 ? -1 : 1;
                    cmp = (a, b) -> compareValues(a, b) * dir;
                }

                lst.sort(cmp);
                return lst;
            }
        };
    }

    public static Expr firstN(Expr input, Expr n) {
        return nOp("firstN", input, n);
    }

    private static Expr firstN(Map m) {
        return nOpFromMap("firstN", m);
    }

    public static Expr lastN(Expr input, Expr n) {
        return nOp("lastN", input, n);
    }

    private static Expr lastN(Map m) {
        return nOpFromMap("lastN", m);
    }

    public static Expr maxN(Expr input, Expr n) {
        return nOp("maxN", input, n);
    }

    private static Expr maxN(Map m) {
        return nOpFromMap("maxN", m);
    }

    public static Expr minN(Expr input, Expr n) {
        return nOp("minN", input, n);
    }

    private static Expr minN(Map m) {
        return nOpFromMap("minN", m);
    }

    private static Expr nOp(String op, Expr input, Expr n) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("n", n);
        m.put("input", input);
        return nOpFromMap(op, m);
    }

    private static Expr nOpFromMap(String op, Map m) {
        @SuppressWarnings("unchecked")
        Map<String, Expr> params = (Map<String, Expr>) m;
        return new MapOpExpr(op, params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object in = evalParam(params, "input", context);

                if (!(in instanceof List)) {
                    throw expressionError(5788200, "Input must be an array for $" + op);
                }

                Object nVal = evalParam(params, "n", context);

                int n = ExprArity.positiveN(nVal);
                List<Object> lst = new ArrayList<>((List<?>) in);

                switch (op) {
                    case "firstN":
                        return new ArrayList<>(lst.subList(0, Math.min(n, lst.size())));

                    case "lastN":
                        return new ArrayList<>(lst.subList(Math.max(0, lst.size() - n), lst.size()));

                    case "maxN":
                    case "minN":
                        // MongoDB ignores null/missing elements for $maxN/$minN
                        lst.removeIf(Objects::isNull);
                        lst.sort("maxN".equals(op)
                            ? (a, b) -> compareValues(b, a)
                            : Expr::compareValues);
                        return new ArrayList<>(lst.subList(0, Math.min(n, lst.size())));

                    default:
                        throw new IllegalArgumentException("unknown n-operator " + op);
                }
            }
        };
    }

    /** Binds a variable in both spellings: Expr.field("x") resolves "x", the JSON reference "$$x" resolves "$x". */
    private static void bindVariable(Map<String, Object> context, String name, Object value) {
        context.put(name, value);
        context.put("$" + name, value);
    }

    private static Instant toInstant(String op, Object d) {
        if (d instanceof Date) {
            return ((Date) d).toInstant();
        }

        if (d instanceof Instant) {
            return (Instant) d;
        }

        if (d instanceof MongoTimestamp) {
            return Instant.ofEpochMilli(((MongoTimestamp) d).getEpochMillis());
        }

        if (d instanceof Number) {
            return Instant.ofEpochMilli(((Number) d).longValue());
        }

        throw new IllegalArgumentException(op + " requires a date, got " + d.getClass().getName());
    }

    /** Olson name or UTC offset ("+01:00"), UTC when not given - as in mongod. */
    private static ZoneId toZone(Object tz) {
        return tz == null ? ZoneOffset.UTC : ZoneId.of(tz.toString());
    }

    /** Formats a date with mongod's $dateToString specifiers. */
    private static String formatMongoDate(String format, ZonedDateTime z) {
        StringBuilder sb = new StringBuilder();

        for (int i = 0; i < format.length(); i++) {
            char c = format.charAt(i);

            if (c != '%') {
                sb.append(c);
                continue;
            }

            if (++i >= format.length()) {
                throw new IllegalArgumentException("$dateToString: incomplete format specifier: " + format);
            }

            int offsetSeconds = z.getOffset().getTotalSeconds();

            switch (format.charAt(i)) {
                case 'Y': sb.append(String.format("%04d", z.getYear())); break;
                case 'm': sb.append(String.format("%02d", z.getMonthValue())); break;
                case 'd': sb.append(String.format("%02d", z.getDayOfMonth())); break;
                case 'H': sb.append(String.format("%02d", z.getHour())); break;
                case 'M': sb.append(String.format("%02d", z.getMinute())); break;
                case 'S': sb.append(String.format("%02d", z.getSecond())); break;
                case 'L': sb.append(String.format("%03d", z.get(ChronoField.MILLI_OF_SECOND))); break;
                case 'j': sb.append(String.format("%03d", z.getDayOfYear())); break;
                case 'w': sb.append(z.getDayOfWeek().getValue() % 7 + 1); break;   // 1 = Sunday ... 7 = Saturday
                case 'u': sb.append(z.getDayOfWeek().getValue()); break;           // ISO: 1 = Monday ... 7 = Sunday
                case 'U': sb.append(String.format("%02d", (z.getDayOfYear() - 1 + 7 - z.getDayOfWeek().getValue() % 7) / 7)); break;
                case 'V': sb.append(String.format("%02d", z.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR))); break;
                case 'G': sb.append(String.format("%04d", z.get(IsoFields.WEEK_BASED_YEAR))); break;
                case 'b': sb.append(z.getMonth().getDisplayName(java.time.format.TextStyle.SHORT, Locale.ENGLISH)); break;
                case 'B': sb.append(z.getMonth().getDisplayName(java.time.format.TextStyle.FULL, Locale.ENGLISH)); break;
                case 'z': sb.append(offsetSeconds < 0 ? '-' : '+')
                            .append(String.format("%02d%02d", Math.abs(offsetSeconds) / 3600, Math.abs(offsetSeconds) / 60 % 60)); break;
                case 'Z': sb.append(offsetSeconds / 60); break;
                case '%': sb.append('%'); break;
                default: throw new IllegalArgumentException("$dateToString: unsupported format specifier: %" + format.charAt(i));
            }
        }

        return sb.toString();
    }

    /** mongod's default trim set: whitespace plus the null character. */
    private static boolean isMongoWhitespace(int cp) {
        switch (cp) {
            case 0x0000: case 0x0020: case 0x0009: case 0x000A: case 0x000B: case 0x000C: case 0x000D:
            case 0x00A0: case 0x1680: case 0x2028: case 0x2029: case 0x202F: case 0x205F: case 0x3000:
                return true;

            default:
                return cp >= 0x2000 && cp <= 0x200A;
        }
    }

    private static Object trimString(String op, Object input, Object chars, boolean left, boolean right) {
        if (input == null) {
            return null;
        }

        String s = stringArg(op, input);
        java.util.function.IntPredicate trimmed;

        if (chars == null) {
            trimmed = Expr::isMongoWhitespace;
        } else {
            Set<Integer> set = new HashSet<>();
            stringArg(op, chars).codePoints().forEach(set::add);
            trimmed = set::contains;
        }

        int start = 0;
        int end = s.length();

        while (left && start < end && trimmed.test(s.codePointAt(start))) {
            start += Character.charCount(s.codePointAt(start));
        }

        while (right && end > start && trimmed.test(s.codePointBefore(end))) {
            end -= Character.charCount(s.codePointBefore(end));
        }

        return s.substring(start, end);
    }

    /** Compiles a $regex* pattern; options is a string of mongod flags (i, m, s, x, u). */
    /** as mongod (51107): the options stand in the regular expression or next to it, not in both places. Checked when parsed, also without a document */
    private static void requireOptionsOnce(String op, Object payload) {
        if (payload instanceof Map<?, ?> spec) {
            requireOptionsOnce(op, spec.get("regex"), spec.get("options"));
        }
    }

    private static void requireOptionsOnce(String op, Object regex, Object options) {
        if (options != null && regex instanceof java.util.regex.Pattern pattern
                && !de.caluga.morphium.driver.bson.RegexOptions.fromFlags(pattern.flags()).isEmpty()) {
            de.caluga.morphium.driver.MorphiumDriverException e = new de.caluga.morphium.driver.MorphiumDriverException(
                    op + ": regex options found in both 'regex' and 'options' fields");
            e.setMongoCode(51107);
            throw e;
        }
    }

    private static java.util.regex.Pattern compileRegex(String op, Object regex, Object options) {
        if (regex instanceof java.util.regex.Pattern pattern) {
            requireOptionsOnce(op, regex, options);
            return options == null ? pattern : java.util.regex.Pattern.compile(pattern.pattern(), pattern.flags() | regexFlags(op, options));
        }

        if (regex == null) {
            throw new IllegalArgumentException(op + " needs a regex");
        }

        return java.util.regex.Pattern.compile(regex.toString(), regexFlags(op, options));
    }

    private static int regexFlags(String op, Object options) {
        // MOR-133: the letters of mongod (i, m, s, x, u), anything else is code 51108; compiled to match as mongod does (Unicode i, only \n ends a line)
        return de.caluga.morphium.driver.bson.RegexOptions.matchFlags(options == null ? 0 : de.caluga.morphium.driver.bson.RegexOptions.toFlagsStrict(options.toString()));
    }

    /** {match, idx, captures} of a $regexFind/$regexFindAll hit; idx counts code points, as in mongod. */
    private static Map<String, Object> regexMatchDocument(String input, java.util.regex.Matcher m) {
        Map<String, Object> ret = new LinkedHashMap<>();
        ret.put("match", m.group());
        ret.put("idx", input.codePointCount(0, m.start()));
        List<Object> captures = new ArrayList<>();

        for (int g = 1; g <= m.groupCount(); g++) {
            captures.add(m.group(g));
        }

        ret.put("captures", captures);
        return ret;
    }

    /** $replaceOne/$replaceAll: literal (non-regex) replacement; any null operand makes the result null. */
    private static Object replaceString(String op, Expr input, Expr find, Expr replacement, Map<String, Object> context, boolean all) {
        Object in = input == null ? null : eval(input, context);
        Object f = find == null ? null : eval(find, context);
        Object r = replacement == null ? null : eval(replacement, context);

        if (in == null || f == null || r == null) {
            return null;
        }

        String s = stringArg(op, in);
        String needle = stringArg(op, f);
        String with = stringArg(op, r);

        if (all) {
            return s.replace(needle, with);
        }

        int idx = s.indexOf(needle);
        return idx < 0 ? s : s.substring(0, idx) + with + s.substring(idx + needle.length());
    }

    /**
     * Null-safe evaluation of an optional operator parameter.
     */
    private static Object evalParam(Map<String, Expr> params, String key, Map<String, Object> context) {
        Expr e = params.get(key);
        return e == null ? null : eval(e, context);
    }

    /**
     * Equality of two evaluated values where {@code Object.equals} is not the equality of the server: a
     * {@code byte[]} (BSON binary) is equal by content, not by identity (MOR-137).
     */
    private static boolean valueEquals(Object a, Object b) {
        // numbers by value and documents with the order of their keys, as a query compares them
        return Objects.equals(QueryHelper.valueKey(a), QueryHelper.valueKey(b));
    }

    /**
     * The order of two evaluated values, of one type or of two: the BSON comparison order of mongod (MOR-151), which
     * {@link BsonOrder} holds for the whole InMemoryDriver. Before, two values of different classes were cast to
     * {@link Comparable} (a ClassCastException) or ordered by their class names.
     */
    private static int compareSameType(Object a, Object b) {
        return BsonOrder.compare(a, b);
    }

    /**
     * The order of two values of which one may be {@link ExprPaths#MISSING}: a missing value is above MinKey and below everything else,
     * null included.
     */
    public static int compareOrMissing(Object a, Object b) {
        if (a == ExprPaths.MISSING || b == ExprPaths.MISSING) {
            if (a == b) {
                return 0;
            }

            if (a == ExprPaths.MISSING) {
                return b instanceof MongoMinKey ? 1 : -1;
            }

            return a instanceof MongoMinKey ? -1 : 1;
        }

        return BsonOrder.compare(a, b);
    }

    private static boolean equalOrMissing(Object a, Object b) {
        return a == ExprPaths.MISSING || b == ExprPaths.MISSING ? a == b : valueEquals(a, b);
    }

    /** as {@link #compareSameType}: used by $sortArray, $maxN and $minN */
    private static int compareValues(Object a, Object b) {
        return BsonOrder.compare(a, b);
    }

    /**
     * Resolves a (possibly dotted) path inside a document element; used by $sortArray's
     * field-spec form.
     */
    private static Object pathValue(Object doc, String path) {
        Object cur = doc;

        for (String p : path.split("\\.")) {
            if (cur instanceof Map) {
                cur = ((Map<?, ?>) cur).get(p);
            } else {
                return null;
            }
        }

        return cur;
    }

    //Boolean Expression Operators
    public static Expr and (Expr... expressions) {
        return new OpExpr("and", Arrays.asList(expressions)) {
            @SuppressWarnings("ConstantConditions")
            @Override
            public Object evaluate(Map<String, Object> context) {
                boolean result = true;
                int idx = 0;

                while (result && idx < expressions.length) {
                    result = MongoNumbers.isTrue(eval(expressions[idx], context));
                    idx++;
                }

                return result;
            }
        };
    }

    public static Expr or (Expr... expressions) {
        return new OpExpr("or", Arrays.asList(expressions)) {
            @SuppressWarnings("ConstantConditions")
            @Override
            public Object evaluate(Map<String, Object> context) {
                boolean result = false;
                int idx = 0;

                while (!result && idx < expressions.length) {
                    result = MongoNumbers.isTrue(eval(expressions[idx], context));
                    idx++;
                }

                return result;
            }
        };
    }

    public static Expr zip(List<Expr> inputs, Expr useLongestLength, Expr defaults) {
        return new MapOpExpr("zip", UtilsMap.of("inputs", (Expr) new ArrayExpr(inputs.toArray(new Expr[0])), "useLongestLength", useLongestLength, "defaults", defaults)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<List<?>> arrays = new ArrayList<>();

                for (Expr e : inputs) {
                    Object v = eval(e, context);

                    if (v == null) {
                        // mongod: any input that resolves to null/missing makes the result null
                        return null;
                    }

                    if (!(v instanceof List)) {
                        throw new IllegalArgumentException("$zip: every input must resolve to an array, got " + v.getClass().getName());
                    }

                    arrays.add((List<?>) v);
                }

                boolean longest = useLongestLength != null && Boolean.TRUE.equals(eval(useLongestLength, context));
                Object defs = defaults == null ? null : eval(defaults, context);

                if (defs != null) {
                    if (!longest) {
                        throw new IllegalArgumentException("$zip: defaults cannot be specified without useLongestLength=true");
                    }

                    if (!(defs instanceof List) || ((List<?>) defs).size() != arrays.size()) {
                        throw new IllegalArgumentException("$zip: defaults must be an array of the same length as inputs");
                    }
                }

                int len = 0;

                if (!arrays.isEmpty()) {
                    len = longest ? arrays.stream().mapToInt(List::size).max().orElse(0)
                                  : arrays.stream().mapToInt(List::size).min().orElse(0);
                }

                List<Object> ret = new ArrayList<>();

                for (int i = 0; i < len; i++) {
                    List<Object> row = new ArrayList<>();

                    for (int j = 0; j < arrays.size(); j++) {
                        List<?> a = arrays.get(j);
                        row.add(i < a.size() ? a.get(i) : (defs == null ? null : ((List<?>) defs).get(j)));
                    }

                    ret.add(row);
                }

                return ret;
            }
        };
    }

    public static Expr not(Expr expression) {
        return new OpExprNoList("not", expression) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(expression, context);

                return !MongoNumbers.isTrue(v);
            }
        };
    }

    //Comparison Expression Operators
    public static Expr cmp(Expr e1, Expr e2) {
        return new OpExpr("cmp", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // MOR-151: values of different types are ordered by the BSON type, as mongod does
                return compareOrMissing(evalOrMissing(e1, context), evalOrMissing(e2, context));
            }
        };
    }

    public static Expr eq(Expr e1) {
        return new OpExprNoList("eq", e1) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return true;
            }
        };
    }

    public static Expr eq(Expr e1, Expr e2) {
        return new OpExpr("eq", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return equalOrMissing(evalOrMissing(e1, context), evalOrMissing(e2, context));
            }
        };
    }

    public static Expr ne(Expr e1) {
        return new OpExprNoList("ne", e1) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return true;
            }
        };
    }

    public static Expr ne(Expr e1, Expr e2) {
        return new OpExpr("ne", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return !equalOrMissing(evalOrMissing(e1, context), evalOrMissing(e2, context));
            }
        };
    }

    public static Expr gt(Expr e1) {
        return new OpExprNoList("gt", e1) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return true;
            }
        };
    }

    public static Expr gt(Expr e1, Expr e2) {
        return new OpExpr("gt", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // MOR-151: values of different types are ordered by the BSON type, as mongod does
                return compareOrMissing(evalOrMissing(e1, context), evalOrMissing(e2, context)) > 0;
            }
        };
    }

    public static Expr lt(Expr e1) {
        return new OpExprNoList("lt", e1) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return true;
            }
        };
    }

    public static Expr lt(Expr e1, Expr e2) {
        return new OpExpr("lt", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // MOR-151: values of different types are ordered by the BSON type, as mongod does
                return compareOrMissing(evalOrMissing(e1, context), evalOrMissing(e2, context)) < 0;
            }
        };
    }

    public static Expr gte(Expr e1) {
        return new OpExprNoList("gte", e1) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return true;
            }
        };
    }

    public static Expr gte(Expr e1, Expr e2) {
        return new OpExpr("gte", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // MOR-151: values of different types are ordered by the BSON type, as mongod does
                return compareOrMissing(evalOrMissing(e1, context), evalOrMissing(e2, context)) >= 0;
            }
        };
    }

    public static Expr lte(Expr e1) {
        return new OpExprNoList("lte", e1) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return true;
            }
        };
    }

    public static Expr lte(Expr e1, Expr e2) {
        return new OpExpr("lte", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // MOR-151: values of different types are ordered by the BSON type, as mongod does
                return compareOrMissing(evalOrMissing(e1, context), evalOrMissing(e2, context)) <= 0;
            }
        };
    }

    //Conditional Expression Operators
    public static Expr cond(Expr condition, Expr caseTrue, Expr caseFalse) {
        return new OpExpr("cond", Arrays.asList(condition, caseTrue, caseFalse)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return MongoNumbers.isTrue(eval(condition, context)) ? eval(caseTrue, context) : eval(caseFalse, context);
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                return evalOrMissing(MongoNumbers.isTrue(eval(condition, context)) ? caseTrue : caseFalse, context);
            }
        };
    }

    public static Expr ifNull(Expr toCheck, Expr resultIfNull) {
        return ifNull(new Expr[] {toCheck, resultIfNull});
    }

    /** the first operand that is neither null nor missing, the last one as it is if there is none */
    public static Expr ifNull(Expr... operands) {
        return new OpExpr("ifNull", Arrays.asList(operands)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object result = evaluateOrMissing(context);
                return result == ExprPaths.MISSING ? null : result;
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                for (int i = 0; i < operands.length - 1; i++) {
                    Object result = eval(operands[i], context);

                    if (result != null) {
                        return result;
                    }
                }

                return evalOrMissing(operands[operands.length - 1], context);
            }
        };
    }

    /**
     * @param branches a map, where key is the condition and value is the result if true
     * @return
     */
    public static Expr switchExpr(Map<Expr, Expr> branches, Expr defaultCase) {
        List<Map<String, Object>> branchList = new ArrayList<>();

        for (Map.Entry<Expr, Expr> ex : branches.entrySet()) {
            branchList.add(UtilsMap.of("case", ex.getKey().toQueryObject(), "then", ex.getValue().toQueryObject()));
        }

        Map<String, Expr> branches1 = UtilsMap.of("branches", new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return branchList;
            }
        });
        branches1.put("default", defaultCase);
        return new MapOpExpr("switch", branches1) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return eval(branch(context), context);
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                return evalOrMissing(branch(context), context);
            }

            private Expr branch(Map<String, Object> context) {
                // branches are checked in iteration order - pass a LinkedHashMap to keep mongod's semantics
                for (Map.Entry<Expr, Expr> branch : branches.entrySet()) {
                    if (MongoNumbers.isTrue(eval(branch.getKey(), context))) {
                        return branch.getValue();
                    }
                }

                if (defaultCase == null) {
                    throw new IllegalArgumentException("$switch could not find a matching branch for an input, and no default was specified");
                }

                return defaultCase;
            }
        };
    }

    //Data Size Operators
    public static Expr binarySize(Expr e) {
        return new OpExprNoList("binarySize", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(e, context);

                if (v == null) {
                    return null;
                }

                if (v instanceof String) {
                    // strings are measured in UTF-8 bytes, without a trailing null byte
                    return ((String) v).getBytes(StandardCharsets.UTF_8).length;
                }

                byte[] binary = de.caluga.morphium.driver.bson.BinaryData.bytesOf(v);

                if (binary != null) {
                    return binary.length;
                }

                throw new IllegalArgumentException("$binarySize requires a string or binData argument, got " + v.getClass().getName());
            }
        };
    }

    public static Expr bsonSize(Expr e) {
        return new OpExprNoList("bsonSize", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(e, context);

                if (v == null) {
                    return null;
                }

                if (v instanceof Map) {
                    //noinspection unchecked
                    return BsonEncoder.encodeDocument((Map<String, Object>) v).length;
                }

                throw new IllegalArgumentException("$bsonSize requires a document argument, got " + v.getClass().getName());
            }
        };
    }

    //Custom Aggregation
    public static Expr function(String code, Expr args) {
        return function(code, args, null);
    }

    public static Expr function(String code, Expr args, String lang) {
        if (lang == null) {
            lang = "js";
        }

        return new MapOpExpr("function", UtilsMap.of("body", string(code), "args", args, "lang", string(lang)));
    }

    // $accumulator: {
    //    init: <code>,
    //    initArgs: <array expression>,        // Optional
    //    accumulate: <code>,
    //    accumulateArgs: <array expression>,
    //    merge: <code>,
    //    finalize: <code>,                    // Optional
    //    lang: <string>
    //  }
    public static Expr accumulator(String initCode, String accumulateCode, Expr accArgs, String mergeCode) {
        return accumulator(initCode, null, accumulateCode, accArgs, mergeCode, null, null);
    }

    public static Expr accumulator(String initCode, Expr initArgs, String accumulateCode, Expr accArgs, String mergeCode) {
        return accumulator(initCode, initArgs, accumulateCode, accArgs, mergeCode, null, null);
    }

    public static Expr accumulator(String initCode, Expr initArgs, String accumulateCode, Expr accArgs, String mergeCode, String finalizeCode) {
        return accumulator(initCode, initArgs, accumulateCode, accArgs, mergeCode, finalizeCode, null);
    }

    public static Expr accumulator(String initCode, Expr initArgs, String accumulateCode, Expr accArgs, String mergeCode, String finalizeCode, String lang) {
        if (lang == null) {
            lang = "js";
        }

        Map<String, Expr> map = UtilsMap.of("init", string(initCode), "initArgs", initArgs, "accumulate", string(accumulateCode), "accumulateArgs", accArgs, "merge", string(mergeCode), "finalize",
                                            string(finalizeCode), "lang", string(lang));
        return new MapOpExpr("accumulator", map);
    }

    /**
     * The date part operators, {@code {$year: date}} or {@code {$year: {date: ..., timezone: ...}}}. UTC without a timezone, never
     * the zone of the JVM (#250). A null or missing date or timezone gives null.
     */
    private static Expr datePartOf(String op, Expr date, Expr timezone) {
        ToIntFunction<ZonedDateTime> part = switch (op) {
            case "dayOfMonth" -> z -> z.getDayOfMonth();
            case "dayOfWeek" -> z -> z.getDayOfWeek().getValue() % 7 + 1;
            case "dayOfYear" -> z -> z.getDayOfYear();
            case "hour" -> z -> z.getHour();
            case "isoDayOfWeek" -> z -> z.getDayOfWeek().getValue();
            case "isoWeek" -> z -> z.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR);
            case "isoWeekYear" -> z -> z.get(IsoFields.WEEK_BASED_YEAR);
            case "millisecond" -> z -> z.get(ChronoField.MILLI_OF_SECOND);
            case "minute" -> z -> z.getMinute();
            case "month" -> z -> z.getMonthValue();
            case "second" -> z -> z.getSecond();
            case "week" -> z -> sundayWeek(z.toLocalDate());
            case "year" -> z -> z.getYear();
            default -> throw new IllegalArgumentException("unknown date operator $" + op);
        };
        return new Expr() {
            @Override
            public Object toQueryObject() {
                if (timezone == null) {
                    return UtilsMap.of("$" + op, date.toQueryObject());
                }

                return UtilsMap.of("$" + op, UtilsMap.of("date", date.toQueryObject(), "timezone", timezone.toQueryObject()));
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                Object val = eval(date, context);
                Object zone = timezone == null ? null : eval(timezone, context);

                if (val == null || timezone != null && zone == null) {
                    return null;
                }

                Instant instant;

                if (val instanceof Date d) {
                    instant = d.toInstant();
                } else if (val instanceof MongoTimestamp ts) {
                    instant = Instant.ofEpochMilli(ts.getEpochMillis());
                } else if (val instanceof Number n) {
                    instant = Instant.ofEpochMilli(n.longValue());
                } else {
                    throw expressionError(16006, "can't convert from BSON type " + bsonTypeName(val) + " to Date");
                }

                return part.applyAsInt(instant.atZone(toZone(zone)));
            }
        };
    }

    /** $week is Sunday-based and 0-53: week 1 starts on the first Sunday of the year, the days before it are week 0. */
    private static int sundayWeek(LocalDate day) {
        int firstSunday = 1 + (7 - day.withDayOfYear(1).getDayOfWeek().getValue()) % 7;
        return day.getDayOfYear() < firstSunday ? 0 : (day.getDayOfYear() - firstSunday) / 7 + 1;
    }

    /** an optional parameter that is given and null makes the whole date operator null */
    private static boolean hasNullParameter(Map<String, Expr> params, Map<String, Object> context, String... names) {
        for (String name : names) {
            if (params.get(name) != null && eval(params.get(name), context) == null) {
                return true;
            }
        }

        return false;
    }

    public static Expr dayOfMonth(Expr date) {
        return datePartOf("dayOfMonth", date, null);
    }

    public static Expr dayOfWeek(Expr date) {
        return datePartOf("dayOfWeek", date, null);
    }

    public static Expr dateFromParts(Expr year) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("year", year));
    }

    private static Expr dateFromParts(Map m) {
        //noinspection unchecked
        return new MapOpExpr("dateFromParts", m);
    }

    //Date Expression Operators

    public static Expr dateFromParts(Expr year, Expr month) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("year", year, "month", month));
    }

    public static Expr dateFromParts(Expr year, Expr month, Expr day, Expr hour) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("year", year, "month", month, "day", day, "hour", hour));
    }

    public static Expr dateFromParts(Expr year, Expr month, Expr day, Expr hour, Expr min, Expr sec) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("year", year, "month", month, "day", day, "hour", hour, "minute", min, "second", sec));
    }

    public static Expr dateFromParts(Expr year, Expr month, Expr day, Expr hour, Expr min, Expr sec, Expr ms) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("year", year, "month", month, "day", day, "hour", hour, "minute", min, "second", sec, "millisecond", ms));
    }

    public static Expr dateFromParts(Expr year, Expr month, Expr day, Expr hour, Expr min, Expr sec, Expr ms, Expr timeZone) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("year", year, "month", month, "day", day, "hour", hour, "minute", min, "second", sec, "millisecond", ms, "timezone", timeZone));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("isoWeekYear", isoWeekYear));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear, Expr isoWeek) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("isoWeekYear", isoWeekYear, "isoWeek", isoWeek));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear, Expr isoWeek, Expr isoDayOfWeek) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("isoWeekYear", isoWeekYear, "isoWeek", isoWeek, "isoDayOfWeek", isoDayOfWeek));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear, Expr isoWeek, Expr isoDayOfWeek, Expr hour) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("isoWeekYear", isoWeekYear, "isoWeek", isoWeek, "isoDayOfWeek", isoDayOfWeek, "hour", hour));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear, Expr isoWeek, Expr isoDayOfWeek, Expr hour, Expr min) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("isoWeekYear", isoWeekYear, "isoWeek", isoWeek, "isoDayOfWeek", isoDayOfWeek, "hour", hour, "minute", min));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear, Expr isoWeek, Expr isoDayOfWeek, Expr hour, Expr min, Expr sec) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("isoWeekYear", isoWeekYear, "isoWeek", isoWeek, "isoDayOfWeek", isoDayOfWeek, "hour", hour, "minute", min, "second", sec));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear, Expr isoWeek, Expr isoDayOfWeek, Expr hour, Expr min, Expr sec, Expr ms) {
        return new MapOpExpr("dateFromParts", UtilsMap.of("isoWeekYear", isoWeekYear, "isoWeek", isoWeek, "isoDayOfWeek", isoDayOfWeek, "hour", hour, "minute", min, "second", sec, "millisecond", ms));
    }

    public static Expr isoDateFromParts(Expr isoWeekYear, Expr isoWeek, Expr isoDayOfWeek, Expr hour, Expr min, Expr sec, Expr ms, Expr timeZone) {
        return new MapOpExpr("dateFromParts",
                             UtilsMap.of("isoWeekYear", isoWeekYear, "isoWeek", isoWeek, "isoDayOfWeek", isoDayOfWeek, "hour", hour, "minute", min, "second", sec, "millisecond", ms, "timezone", timeZone));
    }

    public static Expr dateFromString(Expr dateString, Expr format, Expr timezone, Expr onError, Expr onNull) {
        return new MapOpExpr("dateFromString", UtilsMap.of("dateString", dateString, "format", format, "timezone", timezone, "onError", onError, "onNull", onNull));
    }

    public static Expr dateToParts(Expr date, Expr timezone, boolean iso8601) {
        return new MapOpExpr("dateToParts", UtilsMap.of("date", date, "timezone", timezone, "iso8601", bool(iso8601))) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object d = date == null ? null : eval(date, context);

                if (d == null || timezone != null && eval(timezone, context) == null) {
                    return null;
                }

                ZonedDateTime z = toInstant("$dateToParts", d).atZone(toZone(timezone == null ? null : eval(timezone, context)));
                Map<String, Object> ret = new LinkedHashMap<>();

                if (iso8601) {
                    ret.put("isoWeekYear", z.get(IsoFields.WEEK_BASED_YEAR));
                    ret.put("isoWeek", z.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR));
                    ret.put("isoDayOfWeek", z.getDayOfWeek().getValue());
                } else {
                    ret.put("year", z.getYear());
                    ret.put("month", z.getMonthValue());
                    ret.put("day", z.getDayOfMonth());
                }

                ret.put("hour", z.getHour());
                ret.put("minute", z.getMinute());
                ret.put("second", z.getSecond());
                ret.put("millisecond", z.get(ChronoField.MILLI_OF_SECOND));
                return ret;
            }
        };
    }

    public static Expr dateToString(Expr date, Expr format, Expr timezone, Expr onNull) {
        // #400: the operand of $dateToString is "date" (was written as "dateString")
        return new MapOpExpr("dateToString", UtilsMap.of("date", date, "format", format, "timezone", timezone, "onNull", onNull)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object d = date == null ? null : eval(date, context);

                if (d == null) {
                    return onNull == null ? null : eval(onNull, context);
                }

                Object tz = timezone == null ? null : eval(timezone, context);
                Object fmt = format == null ? null : eval(format, context);

                if (timezone != null && tz == null || format != null && fmt == null) {
                    return null;
                }

                ZonedDateTime z = toInstant("$dateToString", d).atZone(toZone(tz));

                if (fmt == null) {
                    // mongod's default; the trailing Z only when the result is in UTC
                    fmt = z.getOffset().getTotalSeconds() == 0 && (tz == null || toZone(tz).normalized().equals(ZoneOffset.UTC))
                          ? "%Y-%m-%dT%H:%M:%S.%LZ" : "%Y-%m-%dT%H:%M:%S.%L";
                }

                return formatMongoDate(fmt.toString(), z);
            }
        };
    }

    public static Expr dayOfYear(Expr date) {
        return datePartOf("dayOfYear", date, null);
    }

    public static Expr hour(Expr date) {
        return datePartOf("hour", date, null);
    }

    public static Expr isoDayOfWeek(Expr date) {
        return datePartOf("isoDayOfWeek", date, null);
    }

    public static Expr isoWeek(Expr date) {
        return datePartOf("isoWeek", date, null);
    }

    public static Expr isoWeekYear(Expr date) {
        return datePartOf("isoWeekYear", date, null);
    }

    public static Expr millisecond(Expr date) {
        return datePartOf("millisecond", date, null);
    }

    public static Expr minute(Expr date) {
        return datePartOf("minute", date, null);
    }

    public static Expr month(Expr date) {
        return datePartOf("month", date, null);
    }

    public static Expr second(Expr date) {
        return datePartOf("second", date, null);
    }

    public static Expr toDate(Expr e) {
        return shortConversion("toDate", e, "date", null);
    }

    /**
     * Date coercion of the date arithmetic operators: Date passthrough,
     * epoch millis for numbers, ObjectId timestamp, ISO-8601 strings; null stays null.
     */
    private static Date toDateValue(Object val, String op) {
        if (val == null) {
            return null;
        }

        if (val instanceof Date) {
            return (Date) val;
        }

        if (val instanceof MongoTimestamp) {
            return new Date(((MongoTimestamp) val).getEpochMillis());
        }

        if (val instanceof Number) {
            return new Date(((Number) val).longValue());
        }

        if (val instanceof MorphiumId) {
            return new Date(((MorphiumId) val).getTime());
        }

        if (val instanceof ObjectId) {
            return ((ObjectId) val).getDate();
        }

        if (val instanceof String) {
            return parseDateString((String) val, op);
        }

        throw new IllegalArgumentException(op + ": cannot convert " + val.getClass().getName() + " to a date");
    }

    static Date parseDateString(String s, String op) {
        try {
            return Date.from(Instant.parse(s));
        } catch (Exception ignored) {
        }

        try {
            return Date.from(OffsetDateTime.parse(s).toInstant());
        } catch (Exception ignored) {
        }

        try {
            // date-time without offset is interpreted as UTC, matching MongoDB's default timezone
            return Date.from(LocalDateTime.parse(s).atZone(ZoneOffset.UTC).toInstant());
        } catch (Exception ignored) {
        }

        try {
            return Date.from(LocalDate.parse(s).atStartOfDay(ZoneOffset.UTC).toInstant());
        } catch (Exception ignored) {
        }

        throw new IllegalArgumentException(op + ": cannot parse date string '" + s + "'");
    }

    public static Expr dateAdd(Expr startDate, Expr unit, Expr amount) {
        return dateArith("dateAdd", dateArithParams(startDate, unit, amount, null), 1);
    }

    public static Expr dateAdd(Expr startDate, Expr unit, Expr amount, Expr timezone) {
        return dateArith("dateAdd", dateArithParams(startDate, unit, amount, timezone), 1);
    }

    private static Expr dateAdd(Map m) {
        return dateArith("dateAdd", (Map<String, Expr>) m, 1);
    }

    public static Expr dateSubtract(Expr startDate, Expr unit, Expr amount) {
        return dateArith("dateSubtract", dateArithParams(startDate, unit, amount, null), -1);
    }

    public static Expr dateSubtract(Expr startDate, Expr unit, Expr amount, Expr timezone) {
        return dateArith("dateSubtract", dateArithParams(startDate, unit, amount, timezone), -1);
    }

    private static Expr dateSubtract(Map m) {
        return dateArith("dateSubtract", (Map<String, Expr>) m, -1);
    }

    private static Map<String, Expr> dateArithParams(Expr startDate, Expr unit, Expr amount, Expr timezone) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("startDate", startDate);
        m.put("unit", unit);
        m.put("amount", amount);

        if (timezone != null) {
            m.put("timezone", timezone);
        }

        return m;
    }

    private static Expr dateArith(String opName, Map<String, Expr> params, int sign) {
        return new MapOpExpr(opName, params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                String op = "$" + opName;
                Object start = evalParam(params, "startDate", context);
                Object unitV = evalParam(params, "unit", context);
                Object amountV = evalParam(params, "amount", context);

                if (start == null || unitV == null || amountV == null || hasNullParameter(params, context, "timezone")) {
                    return null;
                }

                long amount = sign * ((Number) amountV).longValue();
                ZoneId zone = zoneParam(params, context);
                ZonedDateTime zdt = toDateValue(start, op).toInstant().atZone(zone);

                switch (unitV.toString()) {
                    case "year":
                        zdt = zdt.plusYears(amount);
                        break;

                    case "quarter":
                        zdt = zdt.plusMonths(3 * amount);
                        break;

                    case "month":
                        zdt = zdt.plusMonths(amount);
                        break;

                    case "week":
                        zdt = zdt.plusWeeks(amount);
                        break;

                    case "day":
                        zdt = zdt.plusDays(amount);
                        break;

                    case "hour":
                        zdt = zdt.plusHours(amount);
                        break;

                    case "minute":
                        zdt = zdt.plusMinutes(amount);
                        break;

                    case "second":
                        zdt = zdt.plusSeconds(amount);
                        break;

                    case "millisecond":
                        zdt = zdt.plus(amount, ChronoUnit.MILLIS);
                        break;

                    default:
                        throw new IllegalArgumentException(op + ": unknown unit '" + unitV + "'");
                }

                return Date.from(zdt.toInstant());
            }
        };
    }

    public static Expr dateDiff(Expr startDate, Expr endDate, Expr unit) {
        return dateDiff(startDate, endDate, unit, null, null);
    }

    public static Expr dateDiff(Expr startDate, Expr endDate, Expr unit, Expr timezone, Expr startOfWeek) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("startDate", startDate);
        m.put("endDate", endDate);
        m.put("unit", unit);

        if (timezone != null) {
            m.put("timezone", timezone);
        }

        if (startOfWeek != null) {
            m.put("startOfWeek", startOfWeek);
        }

        return dateDiff(m);
    }

    private static Expr dateDiff(Map m) {
        @SuppressWarnings("unchecked")
        Map<String, Expr> params = (Map<String, Expr>) m;
        return new MapOpExpr("dateDiff", params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object sv = evalParam(params, "startDate", context);
                Object ev = evalParam(params, "endDate", context);
                Object uv = evalParam(params, "unit", context);

                if (sv == null || ev == null || uv == null || hasNullParameter(params, context, "timezone", "startOfWeek")) {
                    return null;
                }

                String unit = uv.toString();
                ZoneId zone = zoneParam(params, context);
                DayOfWeek sow = startOfWeekParam(params, context);
                // $dateDiff counts unit *boundaries crossed*, not elapsed units: truncate both
                // ends to the unit first, then take the calendar difference.
                ZonedDateTime s = truncDate(toDateValue(sv, "$dateDiff").toInstant().atZone(zone), unit, sow, "$dateDiff");
                ZonedDateTime e = truncDate(toDateValue(ev, "$dateDiff").toInstant().atZone(zone), unit, sow, "$dateDiff");

                switch (unit) {
                    case "year":
                        return (long)(e.getYear() - s.getYear());

                    case "quarter":
                        return (long)((e.getYear() * 4 + (e.getMonthValue() - 1) / 3) - (s.getYear() * 4 + (s.getMonthValue() - 1) / 3));

                    case "month":
                        return (long)((e.getYear() * 12 + e.getMonthValue()) - (s.getYear() * 12 + s.getMonthValue()));

                    case "week":
                        return ChronoUnit.DAYS.between(s, e) / 7;

                    case "day":
                        return ChronoUnit.DAYS.between(s, e);

                    case "hour":
                        return ChronoUnit.HOURS.between(s, e);

                    case "minute":
                        return ChronoUnit.MINUTES.between(s, e);

                    case "second":
                        return ChronoUnit.SECONDS.between(s, e);

                    case "millisecond":
                        return ChronoUnit.MILLIS.between(s, e);

                    default:
                        throw new IllegalArgumentException("$dateDiff: unknown unit '" + unit + "'");
                }
            }
        };
    }

    public static Expr dateTrunc(Expr date, Expr unit) {
        return dateTrunc(date, unit, null, null, null);
    }

    public static Expr dateTrunc(Expr date, Expr unit, Expr binSize, Expr timezone, Expr startOfWeek) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("date", date);
        m.put("unit", unit);

        if (binSize != null) {
            m.put("binSize", binSize);
        }

        if (timezone != null) {
            m.put("timezone", timezone);
        }

        if (startOfWeek != null) {
            m.put("startOfWeek", startOfWeek);
        }

        return dateTrunc(m);
    }

    private static Expr dateTrunc(Map m) {
        @SuppressWarnings("unchecked")
        Map<String, Expr> params = (Map<String, Expr>) m;
        return new MapOpExpr("dateTrunc", params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object dv = evalParam(params, "date", context);
                Object uv = evalParam(params, "unit", context);

                if (dv == null || uv == null || hasNullParameter(params, context, "binSize", "timezone", "startOfWeek")) {
                    return null;
                }

                String unit = uv.toString();
                ZoneId zone = zoneParam(params, context);
                DayOfWeek sow = startOfWeekParam(params, context);
                Object bsV = evalParam(params, "binSize", context);
                long binSize = bsV == null ? 1L : ((Number) bsV).longValue();

                if (binSize < 1) {
                    throw new IllegalArgumentException("$dateTrunc: binSize must be a positive integer");
                }

                Date dateVal = toDateValue(dv, "$dateTrunc");

                if (binSize == 1) {
                    return Date.from(truncDate(dateVal.toInstant().atZone(zone), unit, sow, "$dateTrunc").toInstant());
                }

                // binSize > 1: bins are anchored at MongoDB's reference point 2000-01-01T00:00:00.
                switch (unit) {
                    case "year":
                    case "quarter":
                    case "month": {
                        int monthsPerUnit = "year".equals(unit) ? 12 : "quarter".equals(unit) ? 3 : 1;
                        long binMonths = binSize * monthsPerUnit;
                        LocalDate ld = dateVal.toInstant().atZone(zone).toLocalDate();
                        long monthsSinceRef = (ld.getYear() - 2000L) * 12 + (ld.getMonthValue() - 1);
                        long floored = Math.floorDiv(monthsSinceRef, binMonths) * binMonths;
                        return Date.from(LocalDate.of(2000, 1, 1).plusMonths(floored).atStartOfDay(zone).toInstant());
                    }

                    default: {
                        long unitMs = unitMillis(unit, "$dateTrunc");
                        LocalDate anchorDay = "week".equals(unit)
                            ? LocalDate.of(2000, 1, 1).with(TemporalAdjusters.previousOrSame(sow))
                            : LocalDate.of(2000, 1, 1);
                        long anchor = anchorDay.atStartOfDay(zone).toInstant().toEpochMilli();
                        long span = binSize * unitMs;
                        return new Date(Math.floorDiv(dateVal.getTime() - anchor, span) * span + anchor);
                    }
                }
            }
        };
    }

    private static long unitMillis(String unit, String op) {
        switch (unit) {
            case "millisecond":
                return 1L;

            case "second":
                return 1000L;

            case "minute":
                return 60_000L;

            case "hour":
                return 3_600_000L;

            case "day":
                return 86_400_000L;

            case "week":
                return 604_800_000L;

            default:
                throw new IllegalArgumentException(op + ": unknown unit '" + unit + "'");
        }
    }

    /**
     * Truncates to the start of the given unit; used by $dateDiff and $dateTrunc.
     */
    private static ZonedDateTime truncDate(ZonedDateTime zdt, String unit, DayOfWeek startOfWeek, String op) {
        switch (unit) {
            case "year":
                return zdt.toLocalDate().withDayOfYear(1).atStartOfDay(zdt.getZone());

            case "quarter": {
                LocalDate ld = zdt.toLocalDate();
                return LocalDate.of(ld.getYear(), ((ld.getMonthValue() - 1) / 3) * 3 + 1, 1).atStartOfDay(zdt.getZone());
            }

            case "month":
                return zdt.toLocalDate().withDayOfMonth(1).atStartOfDay(zdt.getZone());

            case "week":
                return zdt.toLocalDate().with(TemporalAdjusters.previousOrSame(startOfWeek)).atStartOfDay(zdt.getZone());

            case "day":
                return zdt.truncatedTo(ChronoUnit.DAYS);

            case "hour":
                return zdt.truncatedTo(ChronoUnit.HOURS);

            case "minute":
                return zdt.truncatedTo(ChronoUnit.MINUTES);

            case "second":
                return zdt.truncatedTo(ChronoUnit.SECONDS);

            case "millisecond":
                return zdt.truncatedTo(ChronoUnit.MILLIS);

            default:
                throw new IllegalArgumentException(op + ": unknown unit '" + unit + "'");
        }
    }

    private static ZoneId zoneParam(Map<String, Expr> params, Map<String, Object> context) {
        // MongoDB's date operators default to UTC unless an explicit timezone is given
        Object tz = evalParam(params, "timezone", context);
        return tz == null ? ZoneOffset.UTC : ZoneId.of(tz.toString());
    }

    private static DayOfWeek startOfWeekParam(Map<String, Expr> params, Map<String, Object> context) {
        Object v = evalParam(params, "startOfWeek", context);

        if (v == null) {
            // MongoDB's documented default for $dateDiff/$dateTrunc
            return DayOfWeek.SUNDAY;
        }

        String s = v.toString().toLowerCase(Locale.ROOT);

        for (DayOfWeek dow : DayOfWeek.values()) {
            if (dow.name().toLowerCase(Locale.ROOT).startsWith(s.substring(0, Math.min(3, s.length())))) {
                return dow;
            }
        }

        throw new IllegalArgumentException("unknown startOfWeek '" + v + "'");
    }

    public static Expr week(Expr date) {
        return datePartOf("week", date, null);
    }

    public static Expr year(Expr date) {
        return datePartOf("year", date, null);
    }

    /**
     * {@code {$literal: value}}: the value as it is, without looking for a field reference or an operator in it (MOR-155).
     */
    public static Expr literalValue(Object value) {
        return new ValueExpr() {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return value;
            }

            @Override
            public Object toQueryObject() {
                return UtilsMap.of("$literal", value);
            }
        };
    }

    public static Expr literal(Expr e) {
        return new OpExprNoList("literal", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return eval(e, context);
            }
        };
    }

    /** with one operand an array is the documents to merge */
    public static Expr mergeObjects(Expr doc) {
        return new OpExprNoList("mergeObjects", doc) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(doc, context);
                Map<String, Object> res = new LinkedHashMap<>();

                for (Object item : v instanceof List<?> l ? l : Collections.singletonList(v)) {
                    mergeInto(res, item);
                }

                return res;
            }
        };
    }

    public static Expr mergeObjects(Expr... docs) {
        return new OpExpr("mergeObjects", Arrays.asList(docs)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Map<String, Object> res = new LinkedHashMap<>();

                for (Expr e : docs) {
                    mergeInto(res, eval(e, context));
                }

                return res;
            }
        };
    }

    private static void mergeInto(Map<String, Object> target, Object value) {
        if (value instanceof Map<?, ?> m) {
            m.forEach((k, v) -> target.put(String.valueOf(k), v));
        } else if (value != null) {
            throw expressionError(40400, "$mergeObjects requires object inputs, but an input is of type " + bsonTypeName(value));
        }
    }

    /**
     * $allElementsTrue of one array. Several arguments are sent as one array literal, mongod takes one argument only.
     */
    public static Expr allElementsTrue(Expr... e) {
        return elementsTrue("allElementsTrue", 17040, true, e);
    }

    /** $anyElementTrue of one array; several arguments are sent as one array literal, see {@link #allElementsTrue}. */
    public static Expr anyElementTrue(Expr... e) {
        return elementsTrue("anyElementTrue", 17041, false, e);
    }

    private static Expr elementsTrue(String op, int code, boolean all, Expr[] args) {
        Expr array = args.length == 1 ? args[0] : new ArrayExpr(args);
        return new OpExpr(op, Collections.singletonList(array)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                for (Object element : arrayOperand(op, code, eval(array, context))) {
                    if (MongoNumbers.isTrue(element) != all) {
                        return !all;
                    }
                }

                return all;
            }
        };
    }

    public static Expr setDifference(Expr e1, Expr e2) {
        return new OpExpr("setDifference", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Object> a = setOperand(eval(e1, context), "$setDifference");
                List<Object> b = setOperand(eval(e2, context), "$setDifference");

                if (a == null || b == null) {
                    return null;
                }

                List<Object> ret = distinctList(a);
                ret.removeIf(v -> containsVal(b, v));
                return ret;
            }
        };
    }

    //Set Expression Operators

    public static Expr setEquals(Expr... e) {
        return new OpExpr("setEquals", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<List<Object>> sets = new ArrayList<>();

                for (Expr el : e) {
                    sets.add(distinctList(arrayOperand("setEquals", 17044, eval(el, context))));
                }

                List<Object> first = sets.get(0);

                for (List<Object> distinct : sets) {
                    if (first.size() != distinct.size() || !distinct.stream().allMatch(v -> containsVal(first, v))) {
                        return false;
                    }
                }

                return true;
            }
        };
    }

    public static Expr setIntersection(Expr... e) {
        return new OpExpr("setIntersection", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Object> ret = null;

                for (Expr el : e) {
                    List<Object> cur = setOperand(eval(el, context), "$setIntersection");

                    if (cur == null) {
                        return null;
                    }

                    if (ret == null) {
                        ret = distinctList(cur);
                    } else {
                        List<Object> finalCur = cur;
                        ret.removeIf(v -> !containsVal(finalCur, v));
                    }
                }

                return ret == null ? new ArrayList<>() : ret;
            }
        };
    }

    public static Expr setIsSubset(Expr e1, Expr e2) {
        return new OpExpr("setIsSubset", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<?> a = arrayOperand("setIsSubset", 17046, eval(e1, context));
                List<?> b = arrayOperand("setIsSubset", 17042, eval(e2, context));
                return a.stream().allMatch(v -> containsVal(b, v));
            }
        };
    }

    public static Expr setUnion(Expr... e) {
        return new OpExpr("setUnion", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // The old implementation added each evaluated *array* as a single set element
                // instead of unioning the elements themselves.
                List<Object> ret = new ArrayList<>();

                for (Expr el : e) {
                    List<Object> cur = setOperand(eval(el, context), "$setUnion");

                    if (cur == null) {
                        return null;
                    }

                    for (Object v : cur) {
                        if (!containsVal(ret, v)) {
                            ret.add(v);
                        }
                    }
                }

                return ret;
            }
        };
    }

    private static List<Object> setOperand(Object v, String op) {
        if (v == null) {
            return null;
        }

        if (v instanceof Collection) {
            return new ArrayList<>((Collection<?>) v);
        }

        throw new IllegalArgumentException(op + " requires array arguments, got " + v.getClass().getName());
    }

    private static List<Object> distinctList(Collection<?> c) {
        List<Object> out = new ArrayList<>();

        for (Object o : c) {
            if (!containsVal(out, o)) {
                out.add(o);
            }
        }

        return out;
    }

    /**
     * Set membership with MongoDB's numeric equality: 1 and 1.0 are the same set element.
     */
    private static boolean containsVal(Collection<?> c, Object v) {
        for (Object o : c) {
            if (valueEquals(o, v)) {
                return true;
            }

            if (o instanceof Number && v instanceof Number
                    && QueryHelper.compareNumbers((Number) o, (Number) v) == 0) {
                return true;
            }
        }

        return false;
    }

    public static Expr concat(Expr... e) {
        return new OpExpr("concat", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                StringBuilder b = new StringBuilder();

                // one after the other: null ends the expression, what is no string is refused
                for (Expr ex : e) {
                    Object v = eval(ex, context);

                    if (v == null) {
                        return null;
                    }

                    b.append(stringOperand("concat", 16702, v));
                }

                return b.toString();
            }
        };
    }

    public static Expr indexOfBytes(Expr str, Expr substr, Expr start, Expr end) {
        return new OpExpr("indexOfBytes", Arrays.asList(str, substr, start, end)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return indexOfImpl("$indexOfBytes", true, Arrays.asList(str, substr, start, end), context);
            }
        };
    }

    private static Expr indexOfBytes(List lst) {
        //noinspection unchecked
        return new OpExpr("indexOfBytes", lst) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return indexOfImpl("$indexOfBytes", true, lst, context);
            }
        };
    }

    public static Expr indexOfCP(Expr str, Expr substr, Expr start, Expr end) {
        return new OpExpr("indexOfCP", Arrays.asList(str, substr, start, end)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return indexOfImpl("$indexOfCP", false, Arrays.asList(str, substr, start, end), context);
            }
        };
    }

    private static Expr indexOfCP(List lst) {
        //noinspection unchecked
        return new OpExpr("indexOfCP", lst) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return indexOfImpl("$indexOfCP", false, lst, context);
            }
        };
    }

    /**
     * $indexOfBytes/$indexOfCP: index of the first occurrence of a substring within an
     * optional [start, end) range, counted in UTF-8 bytes or code points. A null string
     * input yields null (MongoDB semantics); the match must lie entirely inside the range.
     */
    private static Object indexOfImpl(String op, boolean bytes, List<Expr> args, Map<String, Object> context) {
        Object sv = args.get(0) == null ? null : eval(args.get(0), context);

        if (sv == null) {
            return null;
        }

        String s = stringArg(op, sv);
        String sub = stringOperand(op.substring(1), bytes ? 40092 : 40094, eval(args.get(1), context));
        int start = args.size() > 2 && args.get(2) != null ? ((Number) eval(args.get(2), context)).intValue() : 0;
        Integer endArg = args.size() > 3 && args.get(3) != null ? ((Number) eval(args.get(3), context)).intValue() : null;

        if (start < 0) {
            throw new IllegalArgumentException(op + ": start must be non-negative");
        }

        if (bytes) {
            byte[] b = s.getBytes(StandardCharsets.UTF_8);
            byte[] sb = sub.getBytes(StandardCharsets.UTF_8);
            int end = endArg == null ? b.length : Math.min(endArg, b.length);

            outer:
            for (int i = start; i + sb.length <= end; i++) {
                for (int j = 0; j < sb.length; j++) {
                    if (b[i + j] != sb[j]) {
                        continue outer;
                    }
                }

                return i;
            }

            return -1;
        }

        int n = s.codePointCount(0, s.length());
        int subCp = sub.codePointCount(0, sub.length());
        int end = endArg == null ? n : Math.min(endArg, n);

        for (int cp = start; cp + subCp <= end; cp++) {
            if (s.startsWith(sub, s.offsetByCodePoints(0, cp))) {
                return cp;
            }
        }

        return -1;
    }

    private static String stringOperand(String op, int code, Object v) {
        if (v instanceof String s) {
            return s;
        }

        throw expressionError(code, "$" + op + " requires a string, not " + bsonTypeName(v));
    }

    private static String stringArg(String op, Object v) {
        if (v instanceof String) {
            return (String) v;
        }

        throw new IllegalArgumentException(op + " requires a string argument, got " + (v == null ? "null" : v.getClass().getName()));
    }

    //concat

    public static Expr match(Expr expr) {
        return new OpExprNoList("$match", expr) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return eval(expr, context);
            }
        };
    }

    public static Expr expr(Expr expr) {
        return new OpExprNoList("expr", expr) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                LoggerFactory.getLogger(Expr.class).error("not implemented yet,sorry");
                return eval(expr, context);
            }
        };
    }

    public static Expr ltrim(Expr str, Expr charsToTrim) {
        return new MapOpExpr("ltrim", UtilsMap.of("input", str, "chars", charsToTrim)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object chars = charsToTrim == null ? null : eval(charsToTrim, context);
                return charsToTrim != null && chars == null ? null : trimString("$ltrim", eval(str, context), chars, true, false);
            }
        };
    }

    public static Expr regex(Expr field, Expr regex, Expr options) {
        return new Expr() {
            @Override
            public Object toQueryObject() {
                return UtilsMap.of(field.toQueryObject().toString().substring(1), UtilsMap.of("$regex", regex.toQueryObject(), "$options", options.toQueryObject()));
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                return null;
            }
        };
    }

    public static Expr regexFind(Expr input, Expr regex, Expr options) {
        return new MapOpExpr("regexFind", UtilsMap.of("input", input, "regex", regex, "options", options)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object in = input == null ? null : eval(input, context);

                if (in == null) {
                    return null;
                }

                java.util.regex.Matcher m = compileRegex("$regexFind", eval(regex, context), options == null ? null : eval(options, context))
                                            .matcher(stringArg("$regexFind", in));
                return m.find() ? regexMatchDocument((String) in, m) : null;
            }
        };
    }

    public static Expr regexFindAll(Expr input, Expr regex, Expr options) {
        return new MapOpExpr("regexFindAll", UtilsMap.of("input", input, "regex", regex, "options", options)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object in = input == null ? null : eval(input, context);
                List<Object> ret = new ArrayList<>();

                if (in == null) {
                    return ret;
                }

                java.util.regex.Matcher m = compileRegex("$regexFindAll", eval(regex, context), options == null ? null : eval(options, context))
                                            .matcher(stringArg("$regexFindAll", in));

                while (m.find()) {
                    ret.add(regexMatchDocument((String) in, m));
                }

                return ret;
            }
        };
    }

    public static Expr project(Map<String, Expr> expr) {
        return new MapOpExpr("$project", expr) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Map<String, Object> ret = new LinkedHashMap<>();

                for (Map.Entry<String, Expr> e : expr.entrySet()) {
                    ret.put(e.getKey(), e.getValue() == null ? null : eval(e.getValue(), context));
                }

                return ret;
            }
        };
    }

    public static Expr split(Expr str, Expr delimiter) {
        return new OpExpr("split", Arrays.asList(str, delimiter)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object s = eval(str, context);
                Object d = eval(delimiter, context);

                if (s == null || d == null) {
                    return null;
                }

                String text = stringOperand("split", 40085, s);
                String separator = stringOperand("split", 40086, d);

                if (separator.isEmpty()) {
                    throw expressionError(40087, "$split requires a non-empty separator");
                }

                // not String.split: the separator is a text, and empty parts at the end count
                List<String> parts = new ArrayList<>();
                int from = 0;

                for (int at = text.indexOf(separator); at >= 0; at = text.indexOf(separator, from)) {
                    parts.add(text.substring(from, at));
                    from = at + separator.length();
                }

                parts.add(text.substring(from));
                return parts;
            }
        };
    }

    public static Expr strLenBytes(Expr str) {
        return new OpExpr("strLenBytes", Collections.singletonList(str)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // MongoDB errors (does not return null) when the argument is not a string
                return stringOperand("strLenBytes", 34473, eval(str, context)).getBytes(StandardCharsets.UTF_8).length;
            }
        };
    }

    public static Expr regexMatch(Expr input, Expr regex, Expr options) {
        return new MapOpExpr("regexMatch", UtilsMap.of("input", input, "regex", regex, "options", options));
    }

    public static Expr replaceOne(Expr input, Expr find, Expr replacement) {
        return new MapOpExpr("replaceOne", UtilsMap.of("input", input, "find", find, "replacement", replacement)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return replaceString("$replaceOne", input, find, replacement, context, false);
            }
        };
    }

    public static Expr replaceAll(Expr input, Expr find, Expr replacement) {
        return new MapOpExpr("replaceAll", UtilsMap.of("input", input, "find", find, "replacement", replacement)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return replaceString("$replaceAll", input, find, replacement, context, true);
            }
        };
    }

    public static Expr rtrim(Expr str, Expr charsToTrim) {
        return new MapOpExpr("rtrim", UtilsMap.of("input", str, "chars", charsToTrim)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object chars = charsToTrim == null ? null : eval(charsToTrim, context);
                return charsToTrim != null && chars == null ? null : trimString("$rtrim", eval(str, context), chars, false, true);
            }
        };
    }

    public static Expr strLenCP(Expr str) {
        return new OpExpr("strLenCP", Collections.singletonList(str)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                String s = stringOperand("strLenCP", 34471, eval(str, context));
                return s.codePointCount(0, s.length());
            }
        };
    }

    public static Expr strcasecmp(Expr e1, Expr e2) {
        return new OpExpr("strcasecmp", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // null arguments are coerced to "" like MongoDB's string comparison operators
                Object v1 = eval(e1, context);
                Object v2 = eval(e2, context);
                String s1 = v1 == null ? "" : v1.toString();
                String s2 = v2 == null ? "" : v2.toString();
                return Integer.signum(s1.compareToIgnoreCase(s2));
            }
        };
    }

    /** $substr is the old name of $substrBytes */
    public static Expr substr(Expr str, Expr start, Expr len) {
        return new OpExpr("substr", Arrays.asList(str, start, len)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return byteSubstring("$substrBytes", str, start, len, context);
            }
        };
    }

    public static Expr substrBytes(Expr str, Expr index, Expr count) {
        return new OpExpr("substrBytes", Arrays.asList(str, index, count)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return byteSubstring("$substrBytes", str, index, count, context);
            }
        };
    }

    /** the string $substr* works on: mongod takes numbers and dates as well */
    private static String substringText(Object v) {
        if (v == null) {
            return "";
        }

        if (v instanceof String s) {
            return s;
        }

        if (v instanceof Number || isDateOrTimestamp(v)) {
            return (String) TypeConversion.convert(v, new TypeConversion.Target("string", 0), TypeConversion.Options.NONE);
        }

        throw expressionError(16007, "can't convert from BSON type " + bsonTypeName(v) + " to String");
    }

    /** start and length in UTF-8 bytes; a negative length means up to the end */
    private static String byteSubstring(String op, Expr str, Expr index, Expr count, Map<String, Object> context) {
        Object v = eval(str, context);
        long st = numberOperand(op.substring(1), 16034, eval(index, context)).longValue();
        long cnt = numberOperand(op.substring(1), 16035, eval(count, context)).longValue();
        byte[] b = substringText(v).getBytes(StandardCharsets.UTF_8);

        if (st < 0) {
            throw expressionError(50752, op + ": starting index must be non-negative");
        }

        if (st >= b.length) {
            return "";
        }

        int from = (int) st;
        int end = cnt < 0 || cnt >= b.length - from ? b.length : from + (int) cnt;

        // UTF-8 continuation bytes are 10xxxxxx; landing on one means the range splits a multi-byte character
        if ((b[from] & 0xC0) == 0x80) {
            throw expressionError(28656, op + ": invalid range, starting index is a UTF-8 continuation byte");
        }

        if (end < b.length && (b[end] & 0xC0) == 0x80) {
            throw expressionError(28657, op + ": invalid range, ending index is in the middle of a UTF-8 character");
        }

        return new String(b, from, end - from, StandardCharsets.UTF_8);
    }

    public static Expr substrCP(Expr str, Expr cpIdx, Expr cpCount) {
        return new OpExpr("substrCP", Arrays.asList(str, cpIdx, cpCount)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(str, context);
                int st = codePoints(cpIdx, "starting index", 34450, 34451, context);
                int cnt = codePoints(cpCount, "length", 34452, 34453, context);
                String s = substringText(v);

                if (cnt < 0) {
                    throw expressionError(34454, "$substrCP: length must be a nonnegative integer");
                }

                if (st < 0) {
                    throw expressionError(34455, "$substrCP: the starting index must be a nonnegative integer");
                }

                int n = s.codePointCount(0, s.length());

                if (st >= n) {
                    return "";
                }

                int startChar = s.offsetByCodePoints(0, st);
                int endChar = s.offsetByCodePoints(startChar, Math.min(cnt, n - st));
                return s.substring(startChar, endChar);
            }

            private int codePoints(Expr e, String which, int typeCode, int valueCode, Map<String, Object> context) {
                Number n = numberOperand("substrCP", typeCode, eval(e, context));

                if (!isInt32(n)) {
                    throw expressionError(valueCode, "$substrCP: " + which + " cannot be represented as a 32-bit integral value");
                }

                return n.intValue();
            }
        };
    }

    public static Expr toLower(Expr e) {
        return new OpExprNoList("toLower", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(e, context);
                return v == null ? "" : v.toString().toLowerCase(Locale.ROOT);
            }
        };
    }

    public static Expr toStr(Expr e) {
        // binData is written as a UUID or in base64
        return shortConversion("toString", e, "string", "auto");
    }

    /** The short form of $convert: {@code null} stays {@code null}, everything else converts as $convert does. */
    private static Expr shortConversion(String op, Expr e, String type, String format) {
        TypeConversion.Target target = new TypeConversion.Target(type, 0);
        TypeConversion.Options options = new TypeConversion.Options(null, format, false);
        return new OpExprNoList(op, e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(e, context);
                return v == null ? null : TypeConversion.convert(v, target, options);
            }
        };
    }

    public static Expr toUpper(Expr e) {
        return new OpExprNoList("toUpper", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(e, context);
                return v == null ? "" : v.toString().toUpperCase(Locale.ROOT);
            }
        };
    }

    public static Expr meta(String metaDataKeyword) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return UtilsMap.of("$meta", metaDataKeyword);
            }
        };
    }

    public static Expr trim(Expr str, Expr charsToTrim) {
        return new MapOpExpr("trim", UtilsMap.of("input", str, "chars", charsToTrim)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object chars = charsToTrim == null ? null : eval(charsToTrim, context);
                return charsToTrim != null && chars == null ? null : trimString("$trim", eval(str, context), chars, true, true);
            }
        };
    }

    public static Expr sin(Expr e) {
        return unaryMath("sin", e, n -> Math.sin(n.doubleValue()));
    }

    public static Expr cos(Expr e) {
        return unaryMath("cos", e, n -> Math.cos(n.doubleValue()));
    }

    public static Expr tan(Expr e) {
        return unaryMath("tan", e, n -> Math.tan(n.doubleValue()));
    }

    //Trigonometry Expression Operators

    public static Expr asin(Expr e) {
        return unaryMath("asin", e, n -> Math.asin(n.doubleValue()));
    }

    public static Expr acos(Expr e) {
        return unaryMath("acos", e, n -> Math.acos(n.doubleValue()));
    }

    public static Expr atan(Expr e) {
        return unaryMath("atan", e, n -> Math.atan(n.doubleValue()));
    }

    public static Expr atan2(Expr e, Expr e2) {
        return binaryMath("atan2", e, e2, 28765, 28765, (y, x) -> Math.atan2(y.doubleValue(), x.doubleValue()));
    }

    private static Expr atan2(List lst) {
        return atan2((Expr) lst.get(0), (Expr) lst.get(1));
    }

    public static Expr sinh(Expr e) {
        return unaryMath("sinh", e, n -> Math.sinh(n.doubleValue()));
    }

    public static Expr cosh(Expr e) {
        return unaryMath("cosh", e, n -> Math.cosh(n.doubleValue()));
    }

    public static Expr tanh(Expr e) {
        return unaryMath("tanh", e, n -> Math.tanh(n.doubleValue()));
    }

    public static Expr asinh(Expr e) {
        // inverse hyperbolic sine; the old implementation computed sinh instead
        return unaryMath("asinh", e, n -> Math.log(n.doubleValue() + Math.sqrt(n.doubleValue() * n.doubleValue() + 1)));
    }

    public static Expr acosh(Expr e) {
        return unaryMath("acosh", e, n -> Math.log(n.doubleValue() + Math.sqrt(n.doubleValue() * n.doubleValue() - 1)));
    }

    public static Expr atanh(Expr e) {
        return unaryMath("atanh", e, n -> 0.5 * Math.log((1 + n.doubleValue()) / (1 - n.doubleValue())));
    }

    /**
     * @deprecated MongoDB's $atanh takes exactly one argument - use {@link #atanh(Expr)}.
     */
    @Deprecated
    public static Expr atanh(Expr e1, Expr e2) {
        return new OpExpr("atanh", Arrays.asList(e1, e2)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // Previously logged and silently returned 0, which is a valid atanh result and
                // therefore indistinguishable from a correct answer.
                throw new IllegalArgumentException("$atanh takes exactly one argument");
            }
        };
    }

    private static Expr atanh(List lst) {
        if (lst.size() == 1) {
            return atanh((Expr) lst.get(0));
        }

        //noinspection unchecked
        return new OpExpr("atanh", lst) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                throw new IllegalArgumentException("$atanh takes exactly one argument");
            }
        };
    }

    /**
     * @deprecated misspelled - MongoDB's operator is $degreesToRadians; kept for source
     * compatibility, use {@link #degreesToRadians(Expr)}.
     */
    @Deprecated
    public static Expr degreesToRadian(Expr e) {
        return degreesToRadians(e);
    }

    public static Expr degreesToRadians(Expr e) {
        return unaryMath("degreesToRadians", e, n -> Math.toRadians(n.doubleValue()));
    }

    public static Expr radiansToDegrees(Expr e) {
        return unaryMath("radiansToDegrees", e, n -> Math.toDegrees(n.doubleValue()));
    }

    public static Expr convert(Expr input, Expr to, Expr onError, Expr onNull) {
        return convert(input, to, onError, onNull, null, null, null);
    }

    /**
     * $convert with all its arguments; every one but {@code input} and {@code to} may be {@code null}: not given.
     *
     * @param base      2, 8, 10 or 16, for numbers to and from strings
     * @param format    base64, base64url, utf8, hex, uuid or auto, for binData to and from strings
     * @param byteOrder little (the default) or big, for numbers to and from binData
     */
    public static Expr convert(Expr input, Expr to, Expr onError, Expr onNull, Expr base, Expr format, Expr byteOrder) {
        Map<String, Expr> params = new LinkedHashMap<>();
        params.put("input", input);
        params.put("to", to);
        params.put("onError", onError);
        params.put("onNull", onNull);
        params.put("base", base);
        params.put("format", format);
        params.put("byteOrder", byteOrder);
        return new MapOpExpr("convert", params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object in = eval(input, context);
                Object type = eval(to, context);
                // mongod checks 'to' even when there is no input
                TypeConversion.Target target = type == null ? null : TypeConversion.target(type);

                if (in == null) {
                    return onNull == null ? null : eval(onNull, context);
                }

                if (target == null) {
                    return null;
                }

                TypeConversion.Options options = TypeConversion.options(optional(base, context), optional(format, context),
                                                 optional(byteOrder, context));

                try {
                    return TypeConversion.convert(in, target, options);
                } catch (MorphiumDriverException ex) {
                    // onError is for a conversion that fails, not for wrong arguments
                    if (onError == null || !Integer.valueOf(241).equals(ex.getMongoCode())) {
                        throw ex;
                    }

                    return eval(onError, context);
                }
            }

            private Object optional(Expr e, Map<String, Object> context) {
                return e == null ? null : eval(e, context);
            }
        };
    }

    public static Expr isNumber(Expr e) {
        return new OpExprNoList("isNumber", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return eval(e, context) instanceof Number;
            }
        };
    }

    public static Expr convert(Expr input, Expr to) {
        return convert(input, to, null, null);
    }

    //Type Expression

    public static Expr convert(Expr input, Expr to, Expr onError) {
        return convert(input, to, onError, null);
    }

    public static Expr toBool(Expr e) {
        return shortConversion("toBool", e, "bool", null);
    }

    public static Expr toDecimal(Expr e) {
        return shortConversion("toDecimal", e, "decimal", null);
    }

    public static Expr toDouble(Expr e) {
        return shortConversion("toDouble", e, "double", null);
    }

    public static Expr toInt(Expr e) {
        return shortConversion("toInt", e, "int", null);
    }

    public static Expr toLong(Expr e) {
        return shortConversion("toLong", e, "long", null);
    }

    public static Expr toObjectId(Expr e) {
        return shortConversion("toObjectId", e, "objectId", null);
    }

    /** a string in the UUID form, or a binData of subtype 4 (MongoDB 8.0) */
    public static Expr toUUID(Expr e) {
        return new OpExprNoList("toUUID", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object v = eval(e, context);
                return v == null ? null : TypeConversion.toUuid(v);
            }
        };
    }

    /** a JSON array or a binData vector as array (MongoDB 8.3) */
    public static Expr toArray(Expr e) {
        return shortConversion("toArray", e, "array", null);
    }

    /** a JSON object as document (MongoDB 8.3) */
    public static Expr toObject(Expr e) {
        return shortConversion("toObject", e, "object", null);
    }

    public static Expr type(Expr e) {
        return new OpExprNoList("type", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object value = evalOrMissing(e, context);
                return value == ExprPaths.MISSING ? "missing" : bsonTypeName(value);
            }
        };
    }

    /** BSON type name as returned by MongoDB's $type expression operator; "missing" is up to the caller */
    static String bsonTypeName(Object v) {
        if (v == null) {
            return "null";
        }

        if (v instanceof Double || v instanceof Float) {
            return "double";
        }

        if (v instanceof String) {
            return "string";
        }

        if (v instanceof Map) {
            return "object";
        }

        if (v instanceof byte[] || v instanceof org.bson.types.Binary || v instanceof UUID) {
            return "binData";
        }

        if (v instanceof de.caluga.morphium.driver.bson.MongoMinKey) {
            return "minKey";
        }

        if (v instanceof de.caluga.morphium.driver.bson.MongoMaxKey) {
            return "maxKey";
        }

        if (v instanceof List || v.getClass().isArray()) {
            return "array";
        }

        if (v instanceof MorphiumId || v instanceof ObjectId) {
            return "objectId";
        }

        if (v instanceof Boolean) {
            return "bool";
        }

        if (v instanceof Date) {
            return "date";
        }

        if (v instanceof MongoTimestamp) {
            return "timestamp";
        }

        if (v instanceof java.util.regex.Pattern) {
            return "regex";
        }

        if (v instanceof Integer || v instanceof Short || v instanceof Byte) {
            return "int";
        }

        if (v instanceof Long) {
            return "long";
        }

        if (v instanceof BigDecimal || v instanceof org.bson.types.Decimal128) {
            return "decimal";
        }

        return v.getClass().getSimpleName();
    }

    public static Expr nullExpr() {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return null;
            }
        };
    }

    public static Expr addToSet(Expr e) {
        return new OpExprNoList("addToSet", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // Accumulator without a group context; returning null here silently produced
                // wrong pipeline results. The in-memory $group stage handles $addToSet itself.
                throw new IllegalArgumentException("$addToSet is an accumulator and only valid inside $group / $setWindowFields");
            }
        };
    }

    public static Expr avg(Expr... e) {
        return new OpExpr("avg", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // with several operands only numbers count, an array among them does not
                MongoNumbers.Sum sum = new MongoNumbers.Sum();

                for (Expr expr : e) {
                    sum.add(eval(expr, context));
                }

                return sum.average();
            }
        };
    }

    public static Expr avg(Expr e) {
        return new OpExprNoList("avg", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return sumOfOperand(eval(e, context)).average();
            }
        };
    }

    //Group stage

    public static Expr max(Expr... e) {
        return new OpExpr("max", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object max = null;

                for (Expr expr : e) {
                    Object v = eval(expr, context);

                    // null and missing do not compete
                    if (v == null) {
                        continue;
                    }

                    if (max == null) {
                        max = v;
                    } else //noinspection unchecked
                        if (compareSameType(max, v) < 0) {
                            max = v;
                        }
                }

                return max;
            }
        };
    }

    public static Expr max(Expr e) {
        return new OpExprNoList("max", e) {
            @Override
            @SuppressWarnings("unchecked")
            public Object evaluate(Map<String, Object> context) {
                Object value = eval(e, context);
                if (value instanceof List) {
                    // Single-argument form over an array: reduce to the largest element,
                    // preserving its type (#246). Returning the array unchanged was a bug.
                    Object max = null;
                    for (Object item : (List<?>) value) {
                        if (item == null) {
                            continue;
                        }
                        if (max == null || compareSameType(max, item) < 0) {
                            max = item;
                        }
                    }
                    return max;
                }
                return value;
            }
        };
    }

    public static Expr min(Expr... e) {
        return new OpExpr("min", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                Object min = null;

                for (Expr expr : e) {
                    Object v = eval(expr, context);

                    if (v == null) {
                        continue;
                    }

                    if (min == null) {
                        min = v;
                    } else //noinspection unchecked
                        if (compareSameType(min, v) > 0) {
                            min = v;
                        }
                }

                return min;
            }
        };
    }

    public static Expr min(Expr e) {
        return new OpExprNoList("min", e) {
            @Override
            @SuppressWarnings("unchecked")
            public Object evaluate(Map<String, Object> context) {
                Object value = eval(e, context);
                if (value instanceof List) {
                    // Single-argument form over an array: reduce to the smallest element,
                    // preserving its type (#246). Returning the array unchanged was a bug.
                    Object min = null;
                    for (Object item : (List<?>) value) {
                        if (item == null) {
                            continue;
                        }
                        if (min == null || compareSameType(min, item) > 0) {
                            min = item;
                        }
                    }
                    return min;
                }
                return value;
            }
        };
    }

    public static Expr push(Expr e) {
        return new OpExprNoList("push", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                // Accumulator without a group context; returning null here silently produced
                // wrong pipeline results. The in-memory $group stage handles $push itself.
                throw new IllegalArgumentException("$push is an accumulator and only valid inside $group / $setWindowFields");
            }
        };
    }

    public static Expr stdDevPop(Expr e) {
        return new OpExprNoList("stdDevPop", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return computeStdDevPop(asCollection(eval(e, context)));
            }
        };
    }

    public static Expr stdDevPop(Expr... e) {
        return new OpExpr("stdDevPop", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Object> values = new ArrayList<>();

                for (Expr expr : e) {
                    values.add(eval(expr, context));
                }

                return computeStdDevPop(values);
            }
        };
    }

    public static Expr stdDevSamp(Expr e) {
        return new OpExprNoList("stdDevSamp", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return computeStdDevSamp(asCollection(eval(e, context)));
            }
        };
    }

    public static Expr stdDevSamp(Expr... e) {
        return new OpExpr("stdDevSamp", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Object> values = new ArrayList<>();

                for (Expr expr : e) {
                    values.add(eval(expr, context));
                }

                return computeStdDevSamp(values);
            }
        };
    }

    /**
     * Wraps a single evaluated value into a one-element collection so the single-argument
     * $stdDevPop/$stdDevSamp form (which usually receives an array, e.g. a field reference
     * to an array field) also works when the expression evaluates to a scalar or to null.
     */
    private static Collection<?> asCollection(Object value) {
        if (value instanceof Collection) {
            return (Collection<?>) value;
        }

        if (value == null) {
            return Collections.emptyList();
        }

        return Collections.singletonList(value);
    }

    /**
     * Population standard deviation ($stdDevPop) over a set of raw values.
     *
     * MongoDB semantics (https://www.mongodb.com/docs/manual/reference/operator/aggregation/stdDevPop/):
     * non-numeric and missing values are ignored; if no numeric values remain, the result is
     * {@code null}.
     *
     * Implementation note: two-pass algorithm (first pass computes the mean, second pass sums
     * the squared deviations from that mean). Chosen over Welford's single-pass, streaming
     * algorithm because the in-memory driver already materializes every group's raw values
     * before finalizing the accumulator, so the numerical-stability benefit of Welford's
     * method isn't needed here and the two-pass form is simpler to read/verify.
     */
    public static Double computeStdDevPop(Collection<?> rawValues) {
        List<Double> numbers = numericValuesOf(rawValues);

        if (numbers.isEmpty()) {
            return null;
        }

        double mean = meanOf(numbers);
        double sumSquaredDiff = sumSquaredDiffOf(numbers, mean);
        return Math.sqrt(sumSquaredDiff / numbers.size());
    }

    /**
     * Sample standard deviation ($stdDevSamp) over a set of raw values.
     *
     * MongoDB semantics (https://www.mongodb.com/docs/manual/reference/operator/aggregation/stdDevSamp/):
     * non-numeric and missing values are ignored; with fewer than two numeric values the
     * sample standard deviation is undefined and the result is {@code null}.
     *
     * Same two-pass algorithm as {@link #computeStdDevPop(Collection)}, dividing the sum of
     * squared deviations by (n - 1) instead of n (Bessel's correction).
     */
    public static Double computeStdDevSamp(Collection<?> rawValues) {
        List<Double> numbers = numericValuesOf(rawValues);

        if (numbers.size() < 2) {
            return null;
        }

        double mean = meanOf(numbers);
        double sumSquaredDiff = sumSquaredDiffOf(numbers, mean);
        return Math.sqrt(sumSquaredDiff / (numbers.size() - 1));
    }

    private static List<Double> numericValuesOf(Collection<?> rawValues) {
        List<Double> numbers = new ArrayList<>();

        if (rawValues == null) {
            return numbers;
        }

        for (Object v : rawValues) {
            if (v instanceof Number) {
                numbers.add(((Number) v).doubleValue());
            }
            //non-numeric / missing values are ignored, per MongoDB $stdDevPop/$stdDevSamp semantics
        }

        return numbers;
    }

    private static double meanOf(List<Double> numbers) {
        double sum = 0.0;

        for (double d : numbers) {
            sum += d;
        }

        return sum / numbers.size();
    }

    private static double sumSquaredDiffOf(List<Double> numbers, double mean) {
        double sum = 0.0;

        for (double d : numbers) {
            sum += (d - mean) * (d - mean);
        }

        return sum;
    }

    public static Expr sum(Expr e) {
        return new OpExprNoList("sum", e) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return sumOfOperand(eval(e, context)).total();
            }
        };
    }

    /** $sum and $avg with one operand walk into an array */
    private static MongoNumbers.Sum sumOfOperand(Object value) {
        MongoNumbers.Sum sum = new MongoNumbers.Sum();

        if (value instanceof List<?> l) {
            l.forEach(sum::add);
        } else {
            sum.add(value);
        }

        return sum;
    }

    public static Expr sum(Expr... e) {
        return new OpExpr("sum", Arrays.asList(e)) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                MongoNumbers.Sum sum = new MongoNumbers.Sum();

                for (Expr expr : e) {
                    sum.add(eval(expr, context));
                }

                return sum.total();
            }
        };
    }

    public static Expr rand() {
        return new MapOpExpr("rand", new LinkedHashMap<>()) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                return Math.random();
            }
        };
    }

    private static Expr rand(Map m) {
        // JSON form is {$rand: {}} - the (empty) parameter document is irrelevant
        return rand();
    }

    public static Expr sampleRate(Expr rate) {
        return new OpExprNoList("sampleRate", rate) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                double r = ((Number) eval(rate, context)).doubleValue();

                if (r < 0 || r > 1) {
                    throw new IllegalArgumentException("$sampleRate must be between 0 and 1");
                }

                // Math.random() is in [0,1), so rate 1.0 always matches and 0.0 never does
                return Math.random() < r;
            }
        };
    }

    public static Expr median(Expr input) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("input", input);
        m.put("method", string("approximate"));
        return median(m);
    }

    private static Expr median(Map m) {
        @SuppressWarnings("unchecked")
        Map<String, Expr> params = (Map<String, Expr>) m;
        return new MapOpExpr("median", params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Double> nums = numericList(evalParam(params, "input", context));

                if (nums == null || nums.isEmpty()) {
                    return null;
                }

                Collections.sort(nums);
                return nearestRank(nums, 0.5);
            }
        };
    }

    public static Expr percentile(Expr input, Expr p) {
        Map<String, Expr> m = new LinkedHashMap<>();
        m.put("input", input);
        m.put("p", p);
        m.put("method", string("approximate"));
        return percentile(m);
    }

    private static Expr percentile(Map m) {
        @SuppressWarnings("unchecked")
        Map<String, Expr> params = (Map<String, Expr>) m;
        return new MapOpExpr("percentile", params) {
            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Double> nums = numericList(evalParam(params, "input", context));
                Object ps = evalParam(params, "p", context);

                if (ps == null) {
                    return null;
                }

                if (!(ps instanceof List)) {
                    throw new IllegalArgumentException("$percentile: p must be an array of numbers");
                }

                if (nums == null || nums.isEmpty()) {
                    // one null per requested percentile
                    return new ArrayList<>(Collections.nCopies(((List<?>) ps).size(), null));
                }

                Collections.sort(nums);
                List<Object> out = new ArrayList<>();

                for (Object p : (List<?>) ps) {
                    out.add(nearestRank(nums, ((Number) p).doubleValue()));
                }

                return out;
            }
        };
    }

    /**
     * Nearest-rank percentile over a pre-sorted list; like MongoDB's 'approximate' method it
     * always returns an actual input value (no interpolation).
     */
    private static Double nearestRank(List<Double> sorted, double p) {
        int idx = (int) Math.ceil(p * sorted.size()) - 1;

        if (idx < 0) {
            idx = 0;
        }

        if (idx >= sorted.size()) {
            idx = sorted.size() - 1;
        }

        return sorted.get(idx);
    }

    /**
     * Numeric values of an input that may be an array, a scalar or null; non-numeric
     * elements are ignored like in MongoDB's statistical accumulators.
     */
    private static List<Double> numericList(Object v) {
        if (v == null) {
            return null;
        }

        List<Double> out = new ArrayList<>();

        if (v instanceof Collection) {
            for (Object o : (Collection<?>) v) {
                if (o instanceof Number) {
                    out.add(((Number) o).doubleValue());
                }
            }
        } else if (v instanceof Number) {
            out.add(((Number) v).doubleValue());
        }

        return out;
    }

    public static Expr let(Map<String, Expr> vars, Expr in) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                Map<String, Object> map = new HashMap<>();

                for (Map.Entry<String, Expr> e : vars.entrySet()) {
                    map.put(e.getKey(), e.getValue().toQueryObject());
                }

                return UtilsMap.of("$let", UtilsMap.of("vars", (Object) map, "in", in.toQueryObject()));
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                return eval(in, bind(context));
            }

            @Override
            public Object evaluateOrMissing(Map<String, Object> context) {
                return evalOrMissing(in, bind(context));
            }

            private Map<String, Object> bind(Map<String, Object> context) {
                Map<String, Object> effectiveContext = new HashMap<>(context);

                for (String k : vars.keySet()) {
                    if (!"CURRENT".equals(k)) {
                        variableName(k);
                    }

                    Object value = evalOrMissing(vars.get(k), context);

                    if (value == ExprPaths.MISSING) {
                        // an unbound variable resolves to a missing value
                        effectiveContext.remove("$" + k);
                    } else {
                        bindVariable(effectiveContext, k, value);
                    }
                }

                return effectiveContext;
            }
        };
    }

    private static Expr let(Map m) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return m;
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                Map<String, Object> effectiveContext = new HashMap<>(context);

                //noinspection unchecked
                for (String k : ((Map<String, Expr>) m.get("vars")).keySet()) {
                    //noinspection unchecked
                    effectiveContext.put(k, eval(((Map<String, Expr>) m.get("vars")).get(k), context));
                }

                return eval(((Expr) m.get("in")), effectiveContext);
            }
        };
    }

    public static Expr doc(Map<String, Object> document) {
        return new ValueExpr() {
            @Override
            public Object toQueryObject() {
                return document;
            }
        };
    }

    private static class MapOpExpr extends ValueExpr {
        private final String operation;
        private final Map<String, Expr> params;

        private MapOpExpr(String type, Map<String, Expr> par) {
            super();

            if (!type.startsWith("$")) {
                type = "$" + type;
            }

            operation = type;
            params = par;
        }

        @Override
        public Object toQueryObject() {
            Map m = new LinkedHashMap();
            Map ret = UtilsMap.of(operation, m);

            for (Map.Entry<String, Expr> e : params.entrySet()) {
                //noinspection unchecked
                if (e.getValue() != null) {
                    m.put(e.getKey(), e.getValue().toQueryObject());
                }
            }

            return ret;
        }

        /**
         * MapOpExpr inherits ValueExpr.evaluate(), which returns the operator's own JSON shape.
         * For $dateFromParts/$isoDateFromParts that is silently wrong - they must construct a Date
         * (#260). Every other map-form operator keeps the inherited behaviour.
         */
        @Override
        public Object evaluate(Map<String, Object> context) {
            if ("$dateFromParts".equals(operation)) {
                // MongoDB has no separate $isoDateFromParts operator - the ISO variant is the same
                // $dateFromParts distinguished by its isoWeekYear/isoWeek/isoDayOfWeek field names.
                return evaluateDateFromParts(context, params.containsKey("isoWeekYear"));
            }

            if ("$function".equals(operation) || "$accumulator".equals(operation)) {
                // Inheriting ValueExpr.evaluate() would silently return the operator's own JSON
                // shape; running the code would need a server-side JavaScript engine (#255).
                throw new UnsupportedOperationException(operation
                    + " is not supported by the in-memory expression engine: it requires a server-side JavaScript engine");
            }

            if ("$regexMatch".equals(operation)) {
                return evaluateRegexMatch(context);
            }

            if ("$dateFromString".equals(operation)) {
                return evaluateDateFromString(context);
            }

            return super.evaluate(context);
        }

        /**
         * {@code {$regexMatch: {input: ..., regex: ..., options: ...}}} - the regex is a pattern
         * string (or a regex literal); options is a string of flags like MongoDB's, e.g. {@code "i"}.
         */
        private Object evaluateRegexMatch(Map<String, Object> context) {
            Object input = evalParam("input", context);
            Object regex = evalParam("regex", context);
            Object options = evalParam("options", context);

            if (!(input instanceof String)) {
                return false;
            }

            return compileRegex("$regexMatch", regex, options).matcher((String) input).find();
        }

        /**
         * {@code {$dateFromString: {dateString: ..., format: ..., timezone: ..., onError: ..., onNull: ...}}}.
         * The format uses MongoDB's specifiers ({@code %Y-%m-%d}, {@code %H:%M}, ...), which are
         * translated to a {@link DateTimeFormatter}; {@code timezone} defaults to UTC, as in MongoDB.
         * A failing parse yields {@code onError} (or {@code null}) instead of an exception.
         */
        private Object evaluateDateFromString(Map<String, Object> context) {
            Object dateString = evalParam("dateString", context);
            Object format = evalParam("format", context);
            Object timezone = evalParam("timezone", context);
            Object onError = evalParam("onError", context);
            Object onNull = evalParam("onNull", context);

            if (dateString == null) {
                return onNull;
            }

            ZoneId zone = ZoneOffset.UTC;

            if (timezone != null) {
                try {
                    zone = ZoneId.of(timezone.toString());
                } catch (DateTimeException e) {
                    return onError;
                }
            }

            try {
                if (format == null) {
                    // ISO-8601 without an explicit format, as MongoDB does it
                    return Date.from(Instant.parse(dateString.toString()));
                }

                DateTimeFormatter formatter = mongoFormatToDateTimeFormatter(format.toString());
                return Date.from(parseToLocalDateTime(dateString.toString(), formatter).atZone(zone).toInstant());
            } catch (DateTimeException | IllegalArgumentException e) {
                return onError;
            }
        }

        /**
         * Parses with the given formatter, falling back to a date-only parse: a format like
         * {@code %Y-%m-%d} carries no time, so {@link LocalDateTime#parse} cannot build one and
         * MongoDB treats the result as midnight.
         */
        private LocalDateTime parseToLocalDateTime(String dateString, DateTimeFormatter formatter) {
            TemporalAccessor parsed = formatter.parseBest(dateString,
                LocalDateTime::from, LocalDate::from);

            if (parsed instanceof LocalDateTime dateTime) {
                return dateTime;
            }

            return ((LocalDate) parsed).atStartOfDay();
        }

        /**
         * Translates MongoDB's format specifiers into a {@link DateTimeFormatter} pattern. Only the
         * specifiers that are unambiguous when parsing are supported; anything else is rejected so
         * the caller returns {@code onError} instead of silently producing a wrong date.
         */
        private DateTimeFormatter mongoFormatToDateTimeFormatter(String format) {
            StringBuilder pattern = new StringBuilder();

            for (int i = 0; i < format.length(); i++) {
                char c = format.charAt(i);

                if (c != '%') {
                    pattern.append(quoteForPattern(c));
                    continue;
                }

                if (++i >= format.length()) {
                    throw new IllegalArgumentException("incomplete format specifier: " + format);
                }

                switch (format.charAt(i)) {
                    case 'Y': pattern.append("uuuu"); break;
                    case 'm': pattern.append("MM"); break;
                    case 'd': pattern.append("dd"); break;
                    case 'H': pattern.append("HH"); break;
                    case 'M': pattern.append("mm"); break;
                    case 'S': pattern.append("ss"); break;
                    case 'L': pattern.append("SSS"); break;
                    case '%': pattern.append("'%'"); break;
                    default: throw new IllegalArgumentException("unsupported format specifier: %" + format.charAt(i));
                }
            }

            return DateTimeFormatter.ofPattern(pattern.toString());
        }

        /** Keeps literals of the format (e.g. the {@code T} or {@code -}) out of the pattern syntax. */
        private String quoteForPattern(char c) {
            return Character.isLetter(c) ? "'" + c + "'" : String.valueOf(c);
        }

        private Object evalParam(String name, Map<String, Object> context) {
            Expr e = params.get(name);

            return e == null ? null : e.evaluate(context);
        }

        private int intPart(Map<String, Object> context, String name, int fallback) {
            Expr e = params.get(name);

            if (e == null) {
                return fallback;
            }

            Object v = e.evaluate(context);
            return v instanceof Number ? ((Number) v).intValue() : fallback;
        }

        private Object evaluateDateFromParts(Map<String, Object> context, boolean iso) {
            if (hasNullParameter(params, context, params.keySet().toArray(new String[0]))) {
                return null;
            }

            // Defaults to UTC, honouring an explicit "timezone" part like real MongoDB.
            ZoneId zone = ZoneOffset.UTC;
            Expr tz = params.get("timezone");

            if (tz != null) {
                Object tzVal = tz.evaluate(context);

                if (tzVal != null) {
                    zone = ZoneId.of(tzVal.toString());
                }
            }

            int hour = intPart(context, "hour", 0);
            int minute = intPart(context, "minute", 0);
            int second = intPart(context, "second", 0);
            int millis = intPart(context, "millisecond", 0);

            if (iso) {
                // Jan 4th is always in ISO week 1 of its week-based year - anchor there, then move to
                // the requested ISO week and weekday.
                LocalDate day = LocalDate.of(intPart(context, "isoWeekYear", 1970), 1, 4)
                                .with(IsoFields.WEEK_OF_WEEK_BASED_YEAR, intPart(context, "isoWeek", 1))
                                .with(ChronoField.DAY_OF_WEEK, intPart(context, "isoDayOfWeek", 1));
                return Date.from(day.atStartOfDay()
                                 .plusHours(hour).plusMinutes(minute).plusSeconds(second)
                                 .plusNanos(millis * 1_000_000L)
                                 .atZone(zone).toInstant());
            }

            // Built additively from Jan 1st so out-of-range parts roll over, as MongoDB documents
            // (e.g. month 14 becomes February of the following year).
            return Date.from(LocalDateTime.of(intPart(context, "year", 1970), 1, 1, 0, 0, 0)
                             .plusMonths(intPart(context, "month", 1) - 1L)
                             .plusDays(intPart(context, "day", 1) - 1L)
                             .plusHours(hour).plusMinutes(minute).plusSeconds(second)
                             .plusNanos(millis * 1_000_000L)
                             .atZone(zone).toInstant());
        }
    }

    private static abstract class OpExpr extends Expr {
        private final String operation;
        private final List<Expr> params;

        private OpExpr(String type, List<Expr> par) {
            if (!type.startsWith("$")) {
                type = "$" + type;
            }

            operation = type;
            params = par;
        }

        @Override
        public Object toQueryObject() {
            List<Object> p = new ArrayList<>();

            for (Expr e : params) {
                if (e != null) {
                    p.add(e.toQueryObject());
                }
            }

            return UtilsMap.of(operation, p);
        }
    }

    private static abstract class OpExprNoList extends Expr {
        private final String operation;
        private final Expr params;

        private OpExprNoList(String type, Expr par) {
            if (!type.startsWith("$")) {
                type = "$" + type;
            }

            operation = type;
            params = par;
        }

        @Override
        public Object toQueryObject() {
            return UtilsMap.of(operation, params.toQueryObject());
        }
    }

    private static class FieldExpr extends Expr {

        private static final Set<String> LOOP_VARIABLES = Set.of("$IDX", "$this", "$value");

        private final String fieldRef;

        public FieldExpr(String fieldRef) {
            if (!fieldRef.startsWith("$")) {
                fieldRef = "$" + fieldRef;
            }

            this.fieldRef = fieldRef;
        }

        @Override
        public Object evaluate(Map<String, Object> context) {
            Object ret = evaluateOrMissing(context);
            return ret == ExprPaths.MISSING ? null : ret;
        }

        @Override
        public Object evaluateOrMissing(Map<String, Object> context) {
            String p = fieldRef.substring(1);
            String[] pth = p.indexOf('.') < 0 ? new String[] {p} : p.split("\\.");

            // the variables of $map, $filter and $reduce: without a loop that binds them mongod refuses the expression
            if (p.startsWith("$") && LOOP_VARIABLES.contains(pth[0]) && (context == null || !context.containsKey(pth[0]))) {
                throw expressionError(17276, "Use of undefined variable: " + pth[0].substring(1));
            }

            if (context == null) {
                return null;
            }

            if (context.containsKey(pth[0])) {
                return ExprPaths.resolve(context.get(pth[0]), pth, 1);
            }

            if ("$ROOT".equals(pth[0]) || "$CURRENT".equals(pth[0])) {
                return ExprPaths.resolve(withoutVariables(context), pth, 1);
            }

            String n = new AnnotationAndReflectionHelper(true).convertCamelCase(p);
            Object ret = context.get(n);
            return ret == null && !context.containsKey(n) ? ExprPaths.MISSING : ret;
        }

        /** the context is the document plus the variables, which are no fields of it */
        private static Map<String, Object> withoutVariables(Map<String, Object> context) {
            for (String key : context.keySet()) {
                if (key.startsWith("$")) {
                    Map<String, Object> ret = new LinkedHashMap<>(context);
                    ret.keySet().removeIf(k -> k.startsWith("$"));
                    return ret;
                }
            }

            return context;
        }

        @Override
        public Object toQueryObject() {
            return fieldRef;
        }
    }

    private static class ArrayExpr extends ValueExpr {

        private final List<Expr> arr;

        public ArrayExpr(Expr... vals) {
            this.arr = Arrays.asList(vals);
        }

        @Override
        public Object toQueryObject() {
            return arr.stream().map(Expr::toQueryObject).collect(java.util.stream.Collectors.toList());
        }

        @Override
        public Object evaluate(Map<String, Object> context) {
            return arr.stream().map(e -> e.evaluate(context)).collect(java.util.stream.Collectors.toList());
        }
    }

    /**
     * $function operator for executing JavaScript code in aggregation pipeline
     *
     * Usage: function("function(arg1, arg2) { return arg1 + arg2; }", Arrays.asList(expr1, expr2))
     */
    public static Expr function(String jsFunction, List<Expr> args) {
        return new Expr() {
            @Override
            public Object toQueryObject() {
                Map<String, Object> functionMap = new HashMap<>();
                functionMap.put("body", jsFunction);
                functionMap.put("args", args.stream().map(Expr::toQueryObject).collect(java.util.stream.Collectors.toList()));
                functionMap.put("lang", "js");
                return UtilsMap.of("$function", functionMap);
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                List<Object> evaluatedArgs = new ArrayList<>();
                for (Expr arg : args) {
                    evaluatedArgs.add(arg.evaluate(context));
                }
                return JsSandbox.evaluateFunction(jsFunction, evaluatedArgs);
            }
        };
    }


    /**
     * Convenience method for $function with no arguments
     */
    public static Expr function(String jsFunction) {
        return function(jsFunction, Arrays.asList());
    }

    public static abstract class ValueExpr extends Expr {
        @Override
        public Object evaluate(Map<String, Object> context) {
            return toQueryObject();
        }
    }

}
