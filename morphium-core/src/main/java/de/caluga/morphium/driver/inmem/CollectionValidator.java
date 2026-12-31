package de.caluga.morphium.driver.inmem;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * The validation rule of one collection (#630): the options as given and the validator compiled once. Immutable; a change replaces the rule.
 * <p>
 * A rule that this node cannot compile (replicated from a node that knows more) is {@link #broken() broken}: it is kept and listed, and it refuses writes.
 */
final class CollectionValidator {
    private final Map<String, Object> options;
    private final CompiledQuery compiled;
    private final String broken;
    private final String fingerprint;

    private CollectionValidator(Map<String, Object> options, CompiledQuery compiled, String broken) {
        this.options = options;
        this.compiled = compiled;
        this.broken = broken;
        this.fingerprint = fingerprint(options);
    }

    /** the options of create that belong to a rule, as far as they are given; {@code {}} and null are not stored, as mongod */
    static Map<String, Object> optionsOf(Object validator, Object level, Object action, Object collation, Object prepareConstraint) {
        Map<String, Object> ret = new LinkedHashMap<>();

        if (validator instanceof Map<?, ?> map && !map.isEmpty()) {
            ret.put("validator", validator);
        }

        if (level != null) {
            ret.put("validationLevel", level);
        }

        if (action != null) {
            ret.put("validationAction", action);
        }

        // the validator compares under the collation of the collection, so it travels with the rule
        if (collation != null && ret.containsKey("validator")) {
            ret.put("collation", collation);
        }

        if (Boolean.TRUE.equals(prepareConstraint)) {
            ret.put("prepareConstraintValidationLevel", true);
        }

        return ret;
    }

    /**
     * The rule of a command (create, collMod): as {@link #create}, and the validator is also checked like any filter. A rule of a dump or of the primary is not, it
     * is taken as it was accepted there.
     */
    static CollectionValidator createStrict(Map<String, Object> options) throws MorphiumDriverException {
        CollectionValidator rule = create(options);

        if (rule != null && options.get("validator") instanceof Map<?, ?> validator) {
            FilterSyntax.check(validator);
        }

        return rule;
    }

    /**
     * @param options as {@link #optionsOf} returns them
     * @return the rule, null if the options hold none
     * @throws MorphiumDriverException with the code of mongod for a rule that mongod refuses, or that this engine cannot enforce
     */
    @SuppressWarnings("unchecked")
    static CollectionValidator create(Map<String, Object> options) throws MorphiumDriverException {
        if (options.isEmpty()) {
            return null;
        }

        String level = enumValue(options, "validationLevel", "strict", "strict", "moderate", "off", "constraint");
        String action = enumValue(options, "validationAction", "error", "error", "warn", "errorAndLog");

        if ("constraint".equals(level) && "warn".equals(action)) {
            throw refusal(2, "BadValue", "validationLevel 'constraint' cannot be used with validationAction 'warn'");
        }

        Map<String, Object> validator = (Map<String, Object>) options.get("validator");
        CompiledQuery compiled = null;

        if (validator != null) {
            ValidatorSyntax.check(validator);

            try {
                compiled = CompiledQuery.compileValidator(validator, (Map<String, Object>) options.get("collation"));
            } catch (MorphiumDriverException e) {
                throw e;
            } catch (RuntimeException e) {
                throw refusal(2, "BadValue", "the validator cannot be compiled: " + e.getClass().getSimpleName());
            }
        }

        return new CollectionValidator(options, compiled, null);
    }

    /** like {@link #create}, but a rule that cannot be compiled here is kept as a broken one */
    static CollectionValidator createOrBroken(Map<String, Object> options) {
        try {
            return create(options);
        } catch (MorphiumDriverException e) {
            return new CollectionValidator(options, null, e.getMessage());
        }
    }

    private static String enumValue(Map<String, Object> options, String key, String dflt, String... allowed) throws MorphiumDriverException {
        Object value = options.get(key);

        if (value == null) {
            return dflt;
        }

        if (value instanceof String s && List.of(allowed).contains(s)) {
            return s;
        }

        throw refusal(2, "BadValue", "Enumeration value for field 'create." + key + "' is not a valid value.");
    }

    static MorphiumDriverException refusal(int code, String codeName, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        ex.setMongoReason(codeName);
        return ex;
    }

    /** the options as given, a copy */
    Map<String, Object> options() {
        return new LinkedHashMap<>(options);
    }

    String level() {
        return (String) options.getOrDefault("validationLevel", "strict");
    }

    String action() {
        return (String) options.getOrDefault("validationAction", "error");
    }

    /** set with collMod before the level can become constraint; it refuses bypassDocumentValidation */
    boolean preparedForConstraint() {
        return options.containsKey("prepareConstraintValidationLevel");
    }

    boolean hasValidator() {
        return options.containsKey("validator");
    }

    String broken() {
        return broken;
    }

    /** an expression that cannot be evaluated for a document does not accept it, as mongod */
    boolean matches(Map<String, Object> doc) {
        try {
            return compiled.matches(doc);
        } catch (RuntimeException e) {
            return false;
        }
    }

    boolean sameAs(Map<String, Object> otherOptions) {
        return fingerprint.equals(fingerprint(otherOptions));
    }

    private static String fingerprint(Object value) {
        if (value instanceof Map<?, ?> map) {
            StringBuilder b = new StringBuilder("{");
            map.forEach((k, v) -> b.append(k).append(':').append(fingerprint(v)).append(','));
            return b.append('}').toString();
        }

        if (value instanceof List<?> list) {
            StringBuilder b = new StringBuilder("[");
            list.forEach(v -> b.append(fingerprint(v)).append(','));
            return b.append(']').toString();
        }

        if (value instanceof Pattern p) {
            return "/" + p.pattern() + "/" + p.flags();
        }

        if (value instanceof byte[] bytes) {
            return java.util.Arrays.toString(bytes);
        }

        return value == null ? "null" : value.getClass().getSimpleName() + " " + value;
    }

    /** what failed, for errInfo.details: operator or schema keyword and field name, never a value */
    @SuppressWarnings("unchecked")
    Map<String, Object> details(Map<String, Object> doc) {
        Map<String, Object> validator = (Map<String, Object>) options.get("validator");
        Map<String, Object> collation = (Map<String, Object>) options.get("collation");

        try {
            for (var e : validator.entrySet()) {
                if (matches(e.getKey(), e.getValue(), collation, doc)) {
                    continue;
                }

                if ("$jsonSchema".equals(e.getKey())) {
                    return schemaDetails((Map<String, Object>) e.getValue(), doc, "");
                }

                if (e.getKey().startsWith("$")) {
                    return detail(e.getKey(), null, null);
                }

                if (e.getValue() instanceof Map<?, ?> condition && QueryHelper.isOperatorMap(condition)) {
                    for (var op : condition.entrySet()) {
                        if (!matches(e.getKey(), Map.of(op.getKey(), op.getValue()), collation, doc)) {
                            return detail(String.valueOf(op.getKey()), null, e.getKey());
                        }
                    }
                }

                return detail("$eq", null, e.getKey());
            }
        } catch (RuntimeException ignored) {
            // details may be short
        }

        return detail("validator", null, null);
    }

    private static boolean matches(String key, Object condition, Map<String, Object> collation, Map<String, Object> doc) {
        try {
            Map<String, Object> single = new LinkedHashMap<>();
            single.put(key, condition);
            return CompiledQuery.compileValidator(single, collation).matches(doc);
        } catch (Exception e) {
            return false;
        }
    }

    private static Map<String, Object> detail(String operator, String keyword, String field) {
        Map<String, Object> ret = new LinkedHashMap<>();
        ret.put("operatorName", operator);

        if (keyword != null) {
            ret.put("keyword", keyword);
        }

        if (field != null && !field.isEmpty()) {
            ret.put("fieldName", field);
        }

        return ret;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> schemaDetails(Map<String, Object> schema, Object value, String path) {
        String prefix = path.isEmpty() ? "" : path + ".";

        if (value instanceof Map<?, ?> document) {
            if (schema.get("required") instanceof List<?> required) {
                for (Object field : required) {
                    if (!document.containsKey(field)) {
                        return detail("$jsonSchema", "required", prefix + field);
                    }
                }
            }

            if (schema.get("properties") instanceof Map<?, ?> properties) {
                for (var p : properties.entrySet()) {
                    if (document.containsKey(p.getKey()) && p.getValue() instanceof Map<?, ?> sub
                            && !QueryHelper.matchesJsonSchemaValue((Map<String, Object>) sub, document.get(p.getKey()))) {
                        return schemaDetails((Map<String, Object>) sub, document.get(p.getKey()), prefix + p.getKey());
                    }
                }
            }
        }

        for (String keyword : schema.keySet()) {
            Map<String, Object> alone = new LinkedHashMap<>();
            alone.put(keyword, schema.get(keyword));
            // keywords that are read together
            List<String> companions = new ArrayList<>();

            switch (keyword) {
                case "additionalProperties" -> companions.addAll(List.of("properties", "patternProperties"));
                case "exclusiveMinimum" -> companions.add("minimum");
                case "exclusiveMaximum" -> companions.add("maximum");
                case "additionalItems" -> companions.add("items");
                default -> { }
            }

            companions.stream().filter(schema::containsKey).forEach(c -> alone.put(c, schema.get(c)));

            if (!QueryHelper.matchesJsonSchemaValue(alone, value)) {
                return detail("$jsonSchema", keyword, path);
            }
        }

        return detail("$jsonSchema", null, path);
    }
}
