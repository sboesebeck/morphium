package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.aggregation.ExprArity;
import de.caluga.morphium.driver.MorphiumDriverException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * #698: the number of operands and the parameters of every expression operator. The expectations are the rows of
 * {@link ExprArity}; run against MongoDB 9.0 this test is the comparison of the table with the server.
 */
@Tag("core")
public class ExprArityParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_arity_parity";

    /** builders of Expr that are no operator of MongoDB, or a helper */
    private static final Set<String> NO_OPERATOR = Set.of("date", "now", "field", "mapExpr", "doubleExpr", "intExpr", "bool", "arrayExpr",
            "string", "nullExpr", "parse", "parseNamedOperator", "parseParam", "getFieldOf", "refusedExpr", "unaryMath", "binaryMath",
            "filterOf", "elementsTrue", "nOp", "nOpFromMap", "dateArith", "datePartOf", "shortConversion", "wrongArity", "literalValue",
            "match", "project", "doc", "regex",
            // accumulators, stage operators and names of the Java API that MongoDB does not know as expressions
            "accumulator", "addToSet", "push", "sampleRate", "degreesToRadian", "isoDateFromParts");

    @Test
    public void everyOperatorHasARow() {
        Set<String> missing = new TreeSet<>();

        for (var method : Expr.class.getDeclaredMethods()) {
            if (!Modifier.isStatic(method.getModifiers()) || method.isSynthetic() || !Expr.class.isAssignableFrom(method.getReturnType())) {
                continue;
            }

            String name = switch (method.getName()) {
                case "toStr" -> "toString";
                case "switchExpr" -> "switch";
                default -> method.getName();
            };

            if (!NO_OPERATOR.contains(name) && !ExprArity.rules().containsKey("$" + name)) {
                missing.add(name);
            }
        }

        assertEquals(Set.of(), missing);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void numberOfOperands(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1));
            List<String> wrong = new ArrayList<>();

            for (var row : ExprArity.rules().entrySet()) {
                if (!(row.getValue() instanceof ExprArity.Count count) || count.code() == 0 || row.getKey().equals("$rand")) {
                    continue;
                }

                Set<Integer> sizes = new TreeSet<>(List.of(0, Math.max(count.min() - 1, 0)));

                if (count.max() != Integer.MAX_VALUE) {
                    sizes.add(count.max() + 1);
                }

                for (int n : sizes) {
                    if (n < count.min() || n > count.max()) {
                        expect(m, wrong, count.code(), row.getKey(), new ArrayList<>(Collections.nCopies(n, 1)));
                    }
                }

                if (count.min() > 1) {
                    expect(m, wrong, count.code(), row.getKey(), 1);
                }

                // the allowed numbers are not refused as wrong numbers
                for (int n : new int[] {count.min(), Math.min(count.max(), count.min() + 1)}) {
                    Integer code = code(m, row.getKey(), new ArrayList<>(Collections.nCopies(n, 1)));

                    if (code != null && code == count.code()) {
                        wrong.add(row.getKey() + " refuses " + n + " operands");
                    }
                }
            }

            expect(m, wrong, 3040501, "$rand", list(1));
            expect(m, wrong, 10065, "$rand", 1);
            assertEquals(List.of(), wrong);
        }
    }

    private static Object value(String operator, String parameter) {
        return switch (parameter) {
            case "branches" -> List.of(doc("case", true, "then", 1));
            case "inputs" -> List.of(List.of(1));
            case "vars" -> doc();
            case "date", "startDate", "endDate" -> new Date(0);
            case "unit" -> "day";
            case "method" -> "approximate";
            case "p" -> List.of(0.5);
            case "dateString" -> "2000-01-01";
            case "body" -> "function() { return 1; }";
            case "args" -> List.of();
            case "lang" -> "js";
            case "to" -> "int";
            case "field", "find", "replacement", "regex" -> "a";
            case "input" -> operator.contains("regex") || operator.contains("replace") || operator.endsWith("trim") ? "a"
                    : operator.equals("$getField") ? doc() : List.of(1);
            default -> 1;
        };
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void parameters(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1));
            List<String> wrong = new ArrayList<>();

            for (var row : ExprArity.rules().entrySet()) {
                if (!(row.getValue() instanceof ExprArity.Named named)) {
                    continue;
                }

                String op = row.getKey();
                Map<String, Object> full = new LinkedHashMap<>();
                named.required().keySet().forEach(p -> full.put(p, value(op, p)));

                if (op.equals("$dateFromParts")) {
                    full.put("year", 2000);
                }

                if (named.notADocument() != 0 && !op.equals("$cond")) {
                    // a date part takes a date there
                    if (named.unknown() != 40535) {
                        expect(m, wrong, named.notADocument(), op, 1);
                    }
                }

                if (named.unknown() != 0) {
                    Map<String, Object> more = new LinkedHashMap<>(full);
                    more.put("zzz", 1);
                    expect(m, wrong, named.unknown(), op, more);
                }

                for (var parameter : named.required().entrySet()) {
                    Map<String, Object> less = new LinkedHashMap<>(full);
                    less.remove(parameter.getKey());
                    expect(m, wrong, parameter.getValue(), op, less);
                }
            }

            expect(m, wrong, 16020, "$cond", list(1, 2));
            expect(m, wrong, 40536, "$year", list(new Date(0), "UTC"));
            expect(m, wrong, 40516, "$dateFromParts", doc("month", 1));
            expect(m, wrong, 40489, "$dateFromParts", doc("year", 2000, "isoWeek", 1));
            expect(m, wrong, 40061, "$switch", doc("branches", 1));
            expect(m, wrong, 40068, "$switch", doc("branches", list()));
            expect(m, wrong, 40062, "$switch", doc("branches", list(1)));
            expect(m, wrong, 40063, "$switch", doc("branches", list(doc("case", true, "then", 1, "x", 1))));
            expect(m, wrong, 40064, "$switch", doc("branches", list(doc("then", 1))));
            expect(m, wrong, 40065, "$switch", doc("branches", list(doc("case", true))));
            expect(m, wrong, 34461, "$zip", doc("inputs", 1));
            expect(m, wrong, 10065, "$let", doc("vars", 1, "in", 1));
            assertEquals(List.of(), wrong);
        }
    }

    /** the stages that build documents parse their expressions once, before they read a document */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void refusedWithoutADocument(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1));
            var none = op("$match", doc("_id", 99));
            refusedPipeline(m, COLL, 16020, List.of(none, op("$project", doc("r", op("$eq", list(1))))));
            refusedPipeline(m, COLL, 16020, List.of(none, op("$addFields", doc("r", op("$abs", list())))));
        }
    }

    private static void expect(Morphium m, List<String> wrong, int expected, String operator, Object operand) throws Exception {
        Integer code = code(m, operator, operand);

        if (code == null || code != expected) {
            wrong.add(operator + " " + operand + ": expected " + expected + " got " + code);
        }
    }

    /** the code the operator is refused with, null if it is not refused */
    private static Integer code(Morphium m, String operator, Object operand) throws Exception {
        try {
            aggregate(m, COLL, List.of(op("$project", doc("_id", 0, "r", op(operator, operand)))));
            return null;
        } catch (MorphiumDriverException e) {
            Object code = e.getMongoCode();
            return code == null ? -1 : ((Number) code).intValue();
        }
    }
}
