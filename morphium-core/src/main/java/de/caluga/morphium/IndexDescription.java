package de.caluga.morphium;

import de.caluga.morphium.driver.Doc;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.slf4j.LoggerFactory;

public class IndexDescription {

    private static AnnotationAndReflectionHelper an = new AnnotationAndReflectionHelper(false);
    private Map<String, Object> key;
    private String name;
    private Boolean background;
    private Boolean unique;
    private Map<String, Object> partialFilterExpression;
    private Boolean sparse;
    private Integer expireAfterSeconds;
    private Boolean hidden;
    private Map<String, Object> storageEngine;
    private Map<String, Object> weights;
    private String defaultLanguage;
    private String languageOverride;
    private Integer textIndexVersion;
    private Integer _2dsphereIndexVersion;
    private Integer bits;
    private Integer min;
    private Integer max;
    private Map<String, Object> collation;
    private Map<String, Object> wildcardProjection;

    public static IndexDescription fromMaps(Map<String, Object> key, Map<String, Object> options) {
        var idx = Doc.of("key", key);
        if (options != null) {
            idx.putAll(options);
        }
        return fromMap(idx);
    }

    public static IndexDescription fromMap(Map<String, Object> incoming) {
        if (incoming.get("name") == null || incoming.get("name").equals("")) {
            StringBuilder sb = new StringBuilder();
            @SuppressWarnings("unchecked")
            Map<String, Object> keymap = (Map<String, Object>) incoming.get("key");
            for (var k : keymap.keySet()) {
                // MongoDB's own naming convention is "<field>_<direction>" per key, joined by
                // "_" between entries -- there is no separator after the LAST entry. Appending
                // "_" unconditionally after every entry (as this used to do) produces a
                // trailing underscore ("campaignNumber_1_" instead of "campaignNumber_1"), which
                // silently breaks index creation on any database where an index on the same
                // field already exists under the correct name: MongoDB rejects the mismatched
                // name with "Error 85 - Index already exists with a different name", Morphium
                // only logs that as a warning, and the index (with any unique constraint) is
                // never created. This bug predates 6.3.0 -- it is present unchanged as far back
                // as the v6.2.5 tag -- so it is a plain bugfix, not a behaviour change requiring
                // a migration path.
                if (sb.length() > 0) {
                    sb.append("_");
                }
                sb.append(k);
                sb.append("_");
                sb.append(keymap.get(k).toString());
            }
            incoming.put("name", sb.toString());
        }
        IndexDescription idx = new IndexDescription();
        for (String n : incoming.keySet()) {
            var fld = an.getField(IndexDescription.class, n);
            // asMap() strips a leading underscore from field names (the wire spells the geo
            // version "2dsphereIndexVersion", the Java field is _2dsphereIndexVersion) - without
            // this fallback the asMap->fromMap round trip silently dropped that field forever.
            if (fld == null) {
                fld = an.getField(IndexDescription.class, "_" + n);
            }
            if (fld == null) continue;
            try {
                fld.set(idx, coerceForField(fld.getType(), incoming.get(n)));
            } catch (IllegalAccessException e) {
                throw new MorphiumException(e);
            }
        }
        return idx;
    }

    /**
     * Coerces an incoming value to the declared field type where the difference is a harmless
     * numeric-wrapper mismatch. The wire and the dump-restore path do not guarantee wrapper
     * types: a listIndexes answer can carry {@code expireAfterSeconds} as Int64 (e.g. served
     * by a node that restored its indexes from a #340 dump, where the JSON parser delivers
     * every number as {@code Long}) or as Double (mongosh sends plain number literals as
     * doubles). Before this existed, the reflective {@code fld.set} threw
     * {@code IllegalArgumentException} for any such mismatch - which, raised inside
     * {@code ListIndexesCommand.execute} during a replica-set initial sync, kept the syncing
     * node in recovery FOREVER (the ACC full-restart outage): a harmless type difference
     * became a node that never comes back up. Every {@code Integer} field of this class has
     * the same trap, so the coercion is generic over the numeric wrappers rather than a
     * point fix for {@code expireAfterSeconds}. Genuinely incompatible types (non-numeric
     * garbage in a numeric field) still fail as before - that is a real error, not a wrapper
     * mismatch.
     */
    private static Object coerceForField(Class<?> type, Object value) {
        if (value == null) {
            return null;
        }

        // pre-existing tolerance, widened from Integer-only to any numeric wrapper:
        // the wire encodes booleans as Int32 1/0 in some producers' index options
        if (type.equals(Boolean.class) && value instanceof Number) {
            return ((Number) value).longValue() == 1L;
        }

        if (value instanceof Number && !type.isInstance(value)) {
            Number num = (Number) value;

            if (type.equals(Integer.class)) {
                return num.intValue();
            }

            if (type.equals(Long.class)) {
                return num.longValue();
            }

            if (type.equals(Double.class)) {
                return num.doubleValue();
            }

            if (type.equals(Float.class)) {
                return num.floatValue();
            }

            if (type.equals(Short.class)) {
                return num.shortValue();
            }

            if (type.equals(Byte.class)) {
                return num.byteValue();
            }
        }

        return value;
    }

    public Map<String, Object> getKey() {
        return key;
    }

    public String getName() {
        return name;
    }

    public IndexDescription setName(String name) {
        this.name = name;
        return this;
    }

    public Boolean getBackground() {
        return background;
    }

    public IndexDescription setBackground(Boolean background) {
        this.background = background;
        return this;
    }

    public Boolean getUnique() {
        return unique;
    }

    public IndexDescription setUnique(Boolean unique) {
        this.unique = unique;
        return this;
    }

    public IndexDescription setKey(Map<String, Object> key) {
        this.key = key;
        return this;
    }

    public Map<String, Object> getPartialFilterExpression() {
        return partialFilterExpression;
    }

    public Boolean getSparse() {
        return sparse;
    }

    public IndexDescription setSparse(Boolean sparse) {
        this.sparse = sparse;
        return this;
    }

    public Integer getExpireAfterSeconds() {
        return expireAfterSeconds;
    }

    public IndexDescription setExpireAfterSeconds(Integer expireAfterSeconds) {
        this.expireAfterSeconds = expireAfterSeconds;
        return this;
    }

    public Boolean getHidden() {
        return hidden;
    }

    public IndexDescription setHidden(Boolean hidden) {
        this.hidden = hidden;
        return this;
    }

    public IndexDescription setPartialFilterExpression(Map<String, Object> partialFilterExpression) {
        this.partialFilterExpression = partialFilterExpression;
        return this;
    }

    public Map<String, Object> getStorageEngine() {
        return storageEngine;
    }

    public IndexDescription setStorageEngine(Map<String, Object> storageEngine) {
        this.storageEngine = storageEngine;
        return this;
    }

    public Map<String, Object> getWeights() {
        return weights;
    }

    public String getDefaultLanguage() {
        return defaultLanguage;
    }

    public IndexDescription setDefaultLanguage(String defaultLanguage) {
        this.defaultLanguage = defaultLanguage;
        return this;
    }

    public String getLanguageOverride() {
        return languageOverride;
    }

    public IndexDescription setLanguageOverride(String languageOverride) {
        this.languageOverride = languageOverride;
        return this;
    }

    public Integer getTextIndexVersion() {
        return textIndexVersion;
    }

    public IndexDescription setTextIndexVersion(Integer textIndexVersion) {
        this.textIndexVersion = textIndexVersion;
        return this;
    }

    public Integer get_2dsphereIndexVersion() {
        return _2dsphereIndexVersion;
    }

    public IndexDescription set_2dsphereIndexVersion(Integer _2dsphereIndexVersion) {
        this._2dsphereIndexVersion = _2dsphereIndexVersion;
        return this;
    }

    public Integer getBits() {
        return bits;
    }

    public IndexDescription setBits(Integer bits) {
        this.bits = bits;
        return this;
    }

    public Integer getMin() {
        return min;
    }

    public IndexDescription setMin(Integer min) {
        this.min = min;
        return this;
    }

    public Integer getMax() {
        return max;
    }

    public IndexDescription setMax(Integer max) {
        this.max = max;
        return this;
    }

    public IndexDescription setWeights(Map<String, Object> weights) {
        this.weights = weights;
        return this;
    }

    public Map<String, Object> getCollation() {
        return collation;
    }

    public IndexDescription setCollation(Map<String, Object> collation) {
        this.collation = collation;
        return this;
    }

    public Map<String, Object> getWildcardProjection() {
        return wildcardProjection;
    }

    public IndexDescription setWildcardProjection(Map<String, Object> wildcardProjection) {
        this.wildcardProjection = wildcardProjection;
        return this;
    }

    public Map<String, Object> asMap() {
        Object o;
        Map<String, Object> map = new Doc();

        for (Field f : an.getAllFields(this.getClass())) {
            if (Modifier.isStatic(f.getModifiers())) {
                continue;
            }

            f.setAccessible(true);

            try {
                Object v = f.get(this);
                if (v != null) {
                    String fn = f.getName();
                    if (fn.startsWith("_")) {
                        fn = fn.substring(1);
                    }
                    map.put(fn, v);
                }
            } catch (IllegalAccessException e) {
                LoggerFactory.getLogger(this.getClass()).error("IllegalAccess",e);
            }
        }

        return map;
    }

    @Override
    public String toString() {
        return Utils.toJsonString(asMap());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        IndexDescription that = (IndexDescription) o;
        // Only compare key plus fields that deviate from defaults.
        // MongoDB may return explicit false/0 for fields that Java leaves null,
        // so treat null as equivalent to the default value for each type.
        return Objects.equals(key, that.key)
                && boolEq(background, that.background)
                && boolEq(unique, that.unique)
                && Objects.equals(partialFilterExpression, that.partialFilterExpression)
                && boolEq(sparse, that.sparse) && intEq(expireAfterSeconds, that.expireAfterSeconds)
                && boolEq(hidden, that.hidden) && Objects.equals(storageEngine, that.storageEngine)
                && Objects.equals(weights, that.weights) && Objects.equals(defaultLanguage, that.defaultLanguage)
                && Objects.equals(languageOverride, that.languageOverride) && Objects.equals(textIndexVersion, that.textIndexVersion)
                && Objects.equals(_2dsphereIndexVersion, that._2dsphereIndexVersion) && Objects.equals(bits, that.bits)
                && Objects.equals(min, that.min) && Objects.equals(max, that.max) && Objects.equals(normCollation(collation), normCollation(that.collation))
                && Objects.equals(wildcardProjection, that.wildcardProjection);
    }

    private static boolean boolEq(Boolean a, Boolean b) {
        if (Objects.equals(a, b)) return true;
        return (a == null || !a) && (b == null || !b);
    }

    private static boolean intEq(Integer a, Integer b) {
        if (Objects.equals(a, b)) return true;
        return (a == null || a == 0) && (b == null || b == 0);
    }

    @Override
    public int hashCode() {
        // Normalize boolean/int defaults to match equals(): null and false/0 are equivalent
        return Objects.hash(key, normBool(background), normBool(unique), partialFilterExpression,
                normBool(sparse), normInt(expireAfterSeconds),
                normBool(hidden), storageEngine, weights, defaultLanguage, languageOverride, textIndexVersion,
                _2dsphereIndexVersion, bits, min, max, normCollation(collation), wildcardProjection);
    }

    private static Boolean normBool(Boolean v) { return v != null && v ? Boolean.TRUE : null; }
    private static Integer normInt(Integer v) { return v != null && v != 0 ? v : null; }

    // The simple collation is the default, so {locale: "simple"} means the same as no collation.
    // MongoDB 9.0 reports it explicitly in listIndexes for every index without a collation
    // (SERVER-89953), while the definition built from @Index leaves it null.
    // listIndexes also adds the ICU "version" and normalization: false (the default) to every
    // other collation, neither of which the definition from @Index carries.
    private static Map<String, Object> normCollation(Map<String, Object> c) {
        if (c == null || "simple".equals(c.get("locale"))) {
            return null;
        }

        if (!c.containsKey("version") && !Boolean.FALSE.equals(c.get("normalization"))) {
            return c;
        }

        Map<String, Object> ret = new LinkedHashMap<>(c);
        ret.remove("version");

        if (Boolean.FALSE.equals(ret.get("normalization"))) {
            ret.remove("normalization");
        }

        return ret;
    }
}
