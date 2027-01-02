package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.MorphiumDriverException;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * What MongoDB accepts as an index and when it calls two indexes the same (GitHub #702). The checks are in its order: the fields of the specification, the key,
 * the index on _id, the name; then the conflicts with the indexes that exist, then the value of {@code expireAfterSeconds}.
 */
final class IndexRules {
    private static final Set<String> FIELDS = Set.of("key", "name", "v", "ns", "unique", "sparse", "background", "expireAfterSeconds", "partialFilterExpression",
            "hidden", "collation", "weights", "default_language", "language_override", "textIndexVersion", "2dsphereIndexVersion", "bits", "min", "max",
            "bucketSize", "storageEngine", "wildcardProjection", "dropDups", "finestIndexedLevel", "coarsestIndexedLevel", "prepareUnique", "clustered");
    private static final Set<String> ID_FIELDS = Set.of("key", "name", "v", "ns", "collation", "clustered");
    private static final Set<String> PLUGINS = Set.of("2d", "2dsphere", "hashed", "text");
    /** the fields that may start with $: those of a DBRef, and the wildcard */
    private static final Set<String> DOLLAR_FIELDS = Set.of("$id", "$ref", "$db", "$**");
    /** what makes two indexes on the same key two indexes; all other options are only a difference between them */
    private static final List<String> SIGNATURE = List.of("unique", "sparse", "partialFilterExpression", "collation",
            "wildcardProjection");
    private static final Map<String, Object> COLLATION_DEFAULTS = Map.of("caseLevel", false, "caseFirst", "off", "strength", 3.0, "numericOrdering", false,
            "alternate", "non-ignorable", "maxVariable", "punct", "normalization", false, "backwards", false);

    private IndexRules() {
    }

    /**
     * Refuses an index specification as MongoDB does.
     *
     * @param key     the key document as it came in
     * @param options every other field of the specification, may contain the key again
     * @param named   whether the name is required, as in the createIndexes command
     * @return the options with {@code unique} and {@code sparse} as booleans: the given map, or a copy if a number had to be replaced
     */
    static Map<String, Object> check(Object key, Map<String, Object> options, boolean named) throws MorphiumDriverException {
        Map<String, Object> given = options == null ? Map.of() : options;

        for (String field : given.keySet()) {
            if (!FIELDS.contains(field)) {
                throw invalidSpecification("The field '" + field + "' is not valid for an index specification.");
            }
        }

        if (key == null) {
            throw error(9, "FailedToParse", "The 'key' field is a required property of an index specification");
        }

        if (!(key instanceof Map<?, ?> fields)) {
            throw error(14, "TypeMismatch", "The field 'key' must be an object");
        }

        checkKey(fields);
        boolean id = fields.size() == 1 && fields.containsKey("_id");

        if (id) {
            if (fields.get("_id") instanceof Number direction && direction.doubleValue() < 0) {
                throw error(2, "BadValue", "The field 'key' for an _id index must be {_id: 1}");
            }

            for (String field : given.keySet()) {
                if (!ID_FIELDS.contains(field)) {
                    throw invalidSpecification("The field '" + field + "' is not valid for an _id index specification.");
                }
            }
        }

        Object name = given.get("name");

        if (given.containsKey("name")) {
            if (!(name instanceof String text)) {
                throw error(14, "TypeMismatch", "The field 'name' must be a string");
            }

            if (text.isEmpty()) {
                throw cannotCreate("index name cannot be empty");
            }

            if (text.equals("*")) {
                throw error(2, "BadValue", "The index name '*' is not valid.");
            }

            if (!id && text.equals(CollectionIndexStore.ID_INDEX_NAME)) {
                throw error(2, "BadValue", "The index name '_id_' is reserved for the _id index, which must have key pattern {_id: 1}");
            }
        } else if (named) {
            throw error(9, "FailedToParse", "The 'name' field is a required property of an index specification");
        }

        Map<String, Object> ret = options;

        for (String flag : List.of("unique", "sparse")) {
            Object value = given.get(flag);

            if (value == null || value instanceof Boolean) {
                continue;
            }

            if (!(value instanceof Number number)) {
                throw error(14, "TypeMismatch", "The field '" + flag + "' is not convertible to bool");
            }

            if (ret == options) {
                ret = new LinkedHashMap<>(options);
            }

            ret.put(flag, number.doubleValue() != 0);
        }

        checkWildcard(fields, ret);
        return ret;
    }

    private static boolean isWildcard(Object field) {
        return "$**".equals(field) || String.valueOf(field).endsWith(".$**");
    }

    private static void checkWildcard(Map<?, ?> key, Map<String, Object> options) throws MorphiumDriverException {
        List<?> wildcards = key.keySet().stream().filter(IndexRules::isWildcard).toList();

        // {"$**": "text"} is a text index over every field, not a wildcard index
        if (wildcards.isEmpty() || "text".equals(key.get("$**")) && wildcards.size() == 1) {
            return;
        }

        if (wildcards.size() > 1) {
            throw error(7246201, "Location7246201", "Index Key can contain only one wildcard index field");
        }

        if (!(key.get(wildcards.get(0)) instanceof Number)) {
            throw cannotCreate("Index key contains an illegal field name: field name starts with '$'.");
        }

        for (String option : List.of("unique", "sparse", "expireAfterSeconds")) {
            if (options != null && options.get(option) != null && !Boolean.FALSE.equals(options.get(option))) {
                throw cannotCreate("Index type 'wildcard' does not support the '" + option + "' option");
            }
        }
    }

    private static void checkKey(Map<?, ?> key) throws MorphiumDriverException {
        if (key.isEmpty()) {
            throw cannotCreate("Index keys cannot be empty.");
        }

        for (var e : key.entrySet()) {
            Object value = e.getValue();

            if (value instanceof Number direction) {
                if (direction.doubleValue() == 0) {
                    throw cannotCreate("Values in the index key pattern cannot be 0.");
                }
            } else if (value instanceof String plugin) {
                if (plugin.isEmpty()) {
                    throw cannotCreate("Values in the index key pattern cannot be empty strings");
                }

                if (!PLUGINS.contains(plugin)) {
                    throw cannotCreate("Unknown index plugin '" + plugin + "'");
                }
            } else {
                throw cannotCreate("Values in v:2 index key pattern must be numbers > 0, numbers < 0, or strings.");
            }

            String[] parts = String.valueOf(e.getKey()).split("\\.", -1);

            for (int i = 0; i < parts.length; i++) {
                if (parts[i].isEmpty()) {
                    throw cannotCreate("Index keys cannot contain an empty field.");
                }

                if (parts[i].startsWith("$") && !(DOLLAR_FIELDS.contains(parts[i]) && (i > 0 || parts[i].equals("$**")))) {
                    throw cannotCreate("Index key contains an illegal field name: field name starts with '$'.");
                }
            }
        }
    }

    /** the value of expireAfterSeconds, which MongoDB looks at only after the conflicts with other indexes */
    static void checkTtl(Map<String, Object> options) throws MorphiumDriverException {
        if (options == null || !options.containsKey("expireAfterSeconds")) {
            return;
        }

        if (!(options.get("expireAfterSeconds") instanceof Number seconds)) {
            throw cannotCreate("TTL index 'expireAfterSeconds' option must be numeric");
        }

        if (seconds.doubleValue() < 0) {
            throw cannotCreate("TTL index 'expireAfterSeconds' option cannot be less than 0");
        }

        if (seconds.doubleValue() > Integer.MAX_VALUE) {
            throw cannotCreate("TTL index 'expireAfterSeconds' must be within the range of a 32-bit integer");
        }
    }

    /** whether two indexes on the same key are one index for MongoDB */
    static boolean sameSignature(Map<String, Object> first, Map<String, Object> second) {
        Map<String, Object> one = comparable(first);
        Map<String, Object> other = comparable(second);
        one.keySet().retainAll(SIGNATURE);
        other.keySet().retainAll(SIGNATURE);
        return one.equals(other);
    }

    /** whether two indexes on this key do the same, their names aside */
    static boolean sameOptions(Map<?, ?> key, Map<String, Object> first, Map<String, Object> second) {
        return comparable(withTextDefaults(key, first)).equals(comparable(withTextDefaults(key, second)));
    }

    /**
     * The options of a text index with what MongoDB fills in: a weight of 1 for every text field of the key that has none, the languages and the version. The
     * options of every other index are returned as they are.
     */
    static Map<String, Object> withTextDefaults(Map<?, ?> key, Map<String, Object> options) {
        if (!key.containsValue("text")) {
            return options;
        }

        Map<String, Object> ret = options == null ? new LinkedHashMap<>() : new LinkedHashMap<>(options);
        Map<String, Object> weights = new LinkedHashMap<>();
        key.forEach((field, value) -> {
            if ("text".equals(value)) {
                weights.put(String.valueOf(field), 1);
            }
        });

        // a weight may name a field that is not in the key; MongoDB keeps weights as int
        if (ret.get("weights") instanceof Map<?, ?> given) {
            given.forEach((field, weight) -> weights.put(String.valueOf(field), weight instanceof Number n ? (Object) n.intValue() : weight));
        }

        ret.put("weights", weights);
        ret.putIfAbsent("default_language", "english");
        ret.putIfAbsent("language_override", "language");
        ret.putIfAbsent("textIndexVersion", 3);
        return ret;
    }

    /** the options a listing returns as they were given, beyond the ones it has always returned */
    static boolean isListedAsGiven(String option) {
        return FIELDS.contains(option) && !List.of("key", "name", "v", "ns", "dropDups").contains(option);
    }

    /** the options of an index as far as they say what it does: without name, key and housekeeping fields, false as absent, numbers by value */
    private static Map<String, Object> comparable(Map<String, Object> options) {
        Map<String, Object> ret = new HashMap<>();

        if (options == null) {
            return ret;
        }

        for (var e : options.entrySet()) {
            // the versions are added by the server
            if (List.of("key", "name", "v", "ns", "background", "textIndexVersion", "2dsphereIndexVersion").contains(e.getKey())
                    || Boolean.FALSE.equals(e.getValue()) || e.getValue() == null) {
                continue;
            }

            if (e.getKey().equals("collation") && e.getValue() instanceof Map<?, ?> collation) {
                if (!"simple".equals(collation.get("locale"))) {
                    Map<String, Object> full = new HashMap<>(COLLATION_DEFAULTS);
                    collation.forEach((k, v) -> full.put(String.valueOf(k), byValue(v)));
                    full.remove("version");
                    ret.put(e.getKey(), full);
                }
            } else if (e.getKey().equals("wildcardProjection") && e.getValue() instanceof Map<?, ?> projection) {
                // true and 1 include a field alike
                Map<Object, Object> numbers = new HashMap<>();
                projection.forEach((k, v) -> numbers.put(k, v instanceof Boolean b ? (Object) (b ? 1.0 : 0.0) : byValue(v)));
                ret.put(e.getKey(), numbers);
            } else {
                ret.put(e.getKey(), byValue(e.getValue()));
            }
        }

        return ret;
    }

    private static Object byValue(Object value) {
        if (value instanceof Number n) {
            return n.doubleValue();
        }

        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> ret = new HashMap<>();
            map.forEach((k, v) -> ret.put(k, byValue(v)));
            return ret;
        }

        return value instanceof List<?> list ? list.stream().map(IndexRules::byValue).toList() : value;
    }

    // the messages name indexes only: a partial filter holds values of documents. Morphium tolerates the ones saying "already exists".

    static MorphiumDriverException sameNameOtherOptions(String name) {
        return error(85, "IndexOptionsConflict", "An equivalent index already exists with the same name but different options. Requested index: " + name);
    }

    static MorphiumDriverException otherName(String existing, String requested, boolean otherOptions) {
        return error(85, "IndexOptionsConflict", otherOptions
                     ? "An equivalent index already exists with a different name and options. Requested index: " + requested + ", existing index: " + existing
                     : "Index already exists with a different name: " + existing);
    }

    static MorphiumDriverException sameNameOtherIndex(String name) {
        return error(86, "IndexKeySpecsConflict", "An existing index has the same name as the requested index. When index names are not specified, they are auto "
                     + "generated and can cause conflicts. Please refer to our documentation. Requested index: " + name);
    }

    static MorphiumDriverException twiceInOneCommand(String name) {
        return error(68, "IndexAlreadyExists", "Index build failed: the command names the index " + name + " twice");
    }

    private static MorphiumDriverException invalidSpecification(String message) {
        return error(197, "InvalidIndexSpecificationOption", message);
    }

    private static MorphiumDriverException cannotCreate(String message) {
        return error(67, "CannotCreateIndex", message);
    }

    static MorphiumDriverException error(int code, String codeName, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        ex.setMongoReason(codeName);
        return ex;
    }
}
