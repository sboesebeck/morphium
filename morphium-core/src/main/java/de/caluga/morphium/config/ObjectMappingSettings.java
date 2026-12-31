package de.caluga.morphium.config;

import de.caluga.morphium.annotations.Embedded;

@Embedded
public class ObjectMappingSettings extends Settings {

    private boolean checkForNew = true;
    private boolean autoValues = true;
    /**
     * Store and read objects that are neither entity nor embedded as Java serialization blob, for classes that are marked with
     * {@link de.caluga.morphium.annotations.JavaSerialized}. Off by default, a mapped class or a type mapper is the better choice.
     */
    private boolean objectSerializationEnabled = false;
    /**
     * The total length of all arrays in one Java serialization blob (MOR-180). A blob of a few bytes can declare an array of gigabytes, which would be allocated before anything
     * looks at it. The depth is limited by {@link #javaSerializationMaxDepth}, the stream size has a fixed limit, see {@link de.caluga.morphium.objectmapping.JavaSerialization}.
     */
    private int javaSerializationMaxArrayLength = de.caluga.morphium.objectmapping.JavaSerialization.DEFAULT_MAX_ARRAY_LENGTH;
    /** The deepest nesting of objects in one Java serialization blob (MOR-180). A chain of linked objects is as deep as it is long. */
    private int javaSerializationMaxDepth = (int) de.caluga.morphium.objectmapping.JavaSerialization.MAX_DEPTH;
    private boolean camelCaseConversionEnabled = true;
    private boolean warnOnNoEntitySerialization = false;
    private boolean translateAggregationFieldNames = false;
    // volatile unlike its siblings above: read on every marshall() call via a BooleanSupplier from
    // already-constructed mapper instances (see ObjectMapperImpl's java.time mapper registration),
    // so a runtime setUseBsonDateForJavaTime(...) from another thread has to be visible to them.
    private volatile boolean useBsonDateForJavaTime = false;
    // volatile like the flag above, for the same reason (the BigDecimal mapper reads it through a
    // BooleanSupplier from an already-constructed instance); default false in 7.x so existing
    // installations keep the double write form they store today (MOR-140)
    private volatile boolean useBsonDecimal128 = false;
    // an enum is stored by its name unless @Enumerated says otherwise; read by the mapper at every use, like the flag above (MOR-093)
    private volatile de.caluga.morphium.annotations.EnumType enumType = de.caluga.morphium.annotations.EnumType.STRING;
    private boolean translateUpdateFieldNames = true;
    private boolean strictEmbeddedNaming = false;
    public boolean isCheckForNew() {
        return checkForNew;
    }
    public ObjectMappingSettings setCheckForNew(boolean checkForNew) {
        this.checkForNew = checkForNew;
        return this;
    }
    public boolean isAutoValuesEnabled() {
        return autoValues;
    }
    public ObjectMappingSettings enableAutoValues() {
        autoValues = true;
        return this;
    }
    public ObjectMappingSettings disableAutoValues() {
        autoValues = false;
        return this;
    }
    public boolean isAutoValues() {
        return autoValues;
    }
    public ObjectMappingSettings setAutoValues(boolean autoValues) {
        this.autoValues = autoValues;
        return this;
    }
    public ObjectMappingSettings disableObjectSerialization() {
        objectSerializationEnabled = false;
        return this;
    }
    public ObjectMappingSettings enableObjectSerialization() {
        objectSerializationEnabled = true;
        return this;
    }
    public boolean isObjectSerializationEnabled() {
        return objectSerializationEnabled;
    }
    public ObjectMappingSettings setObjectSerializationEnabled(boolean objectSerializationEnabled) {
        this.objectSerializationEnabled = objectSerializationEnabled;
        return this;
    }
    public int getJavaSerializationMaxArrayLength() {
        return javaSerializationMaxArrayLength;
    }
    public ObjectMappingSettings setJavaSerializationMaxArrayLength(int javaSerializationMaxArrayLength) {
        if (javaSerializationMaxArrayLength < 0) {
            throw new IllegalArgumentException("javaSerializationMaxArrayLength must not be negative: " + javaSerializationMaxArrayLength);
        }

        this.javaSerializationMaxArrayLength = javaSerializationMaxArrayLength;
        return this;
    }
    public int getJavaSerializationMaxDepth() {
        return javaSerializationMaxDepth;
    }
    public ObjectMappingSettings setJavaSerializationMaxDepth(int javaSerializationMaxDepth) {
        if (javaSerializationMaxDepth < 0) {
            throw new IllegalArgumentException("javaSerializationMaxDepth must not be negative: " + javaSerializationMaxDepth);
        }

        this.javaSerializationMaxDepth = javaSerializationMaxDepth;
        return this;
    }
    public ObjectMappingSettings disableCamelCaseConversion() {
        camelCaseConversionEnabled = false;
        return this;
    }
    public ObjectMappingSettings enableCamelCaseConversion() {
        camelCaseConversionEnabled = true;
        return this;
    }
    public boolean isCamelCaseConversionEnabled() {
        return camelCaseConversionEnabled;
    }
    public ObjectMappingSettings setCamelCaseConversionEnabled(boolean camelCaseConversionEnabled) {
        this.camelCaseConversionEnabled = camelCaseConversionEnabled;
        return this;
    }
    public ObjectMappingSettings disableWarningOnnoEntitySerialization() {
        warnOnNoEntitySerialization = false;
        return this;
    }
    public ObjectMappingSettings enableWarningOnnoEntitySerialization() {
        warnOnNoEntitySerialization = true;
        return this;
    }
    public boolean isWarnOnNoEntitySerialization() {
        return warnOnNoEntitySerialization;
    }
    public ObjectMappingSettings setWarnOnNoEntitySerialization(boolean warnOnNoEntitySerialization) {
        this.warnOnNoEntitySerialization = warnOnNoEntitySerialization;
        return this;
    }

    /**
     * if enabled, Java property names in aggregation stages are translated to Mongo
     * field names. Covered: group operator $-references and id values, project(Map)
     * and addFields/set keys and values, sort(Map) keys, graphLookup connect fields
     * and startWith. NOT covered (see issue #221): stages taking a raw Expr, i.e.
     * match(Expr), sortByCount, replaceRoot/replaceWith, redact, bucket, facetExpr,
     * unwind(Expr) - use Mongo field names or Expr.field(Enum) there. Default false =
     * legacy behavior (everything passed through verbatim). Overridable per
     * aggregator, see Aggregator.setTranslateAggregationFieldNames.
     */
    public boolean isTranslateAggregationFieldNames() {
        return translateAggregationFieldNames;
    }

    public ObjectMappingSettings setTranslateAggregationFieldNames(boolean translateAggregationFieldNames) {
        this.translateAggregationFieldNames = translateAggregationFieldNames;
        return this;
    }

    public ObjectMappingSettings enableTranslateAggregationFieldNames() {
        translateAggregationFieldNames = true;
        return this;
    }

    public ObjectMappingSettings disableTranslateAggregationFieldNames() {
        translateAggregationFieldNames = false;
        return this;
    }

    /**
     * if enabled, {@code LocalDate}, {@code LocalTime}, {@code LocalDateTime}, and
     * {@code Instant} are marshalled as native BSON Date (type {@code 0x09}) instead of
     * Morphium's legacy per-type formats (epoch-day/nano-of-day longs, or {@code Doc}
     * sub-documents). This is bit-compatible with the official MongoDB Java driver's
     * {@code org.bson.codecs.jsr310} codecs. Values are stored to millisecond
     * precision (sub-millisecond precision is lost, same trade-off the official driver makes
     * for these types). {@code LocalDate}/{@code LocalTime} are anchored to
     * {@link java.time.ZoneOffset#UTC} (date-only values at start-of-day, time-only values on
     * epoch day 0) -- same convention the official driver's codecs use.
     * <p>
     * Default {@code false} = legacy behavior (unchanged for existing data/tests). Read live
     * on every marshall call (not cached at mapper-construction time), so this may be toggled
     * at runtime and takes effect immediately, including for already-constructed
     * {@code ObjectMapperImpl} instances.
     * <p>
     * <b>Scalar fields only.</b> A scalar field is written as a bare BSON Date, so
     * {@code mongosh} shows {@code ISODate} and native date sort/range queries work directly on
     * it. Elements of a {@code List}/array/{@code Map} field are NOT: they keep the
     * {@code {"value": ...}} wrapper that the generic serialization path produces for every
     * custom mapper returning a scalar, with a native Date inside it. Such values round-trip
     * correctly, but a native date query against a container has to address
     * {@code field.value}, and an index has to be declared on that sub-path.
     * <p>
     * Only affects the {@code ObjectMapperImpl}-driven marshalling path: entity persistence
     * ({@code store()}) and the type-safe {@code Query<T>} API, e.g.
     * {@code query.f("field").eq(...)} -- see {@code MongoFieldImpl#checkValue}. The update APIs
     * ({@code set()}, {@code push()}, {@code addToSet()} and friends) route through
     * {@code MorphiumWriterImpl#marshallIfNecessary}, which consults the custom mappers with the
     * same shape store() uses, so they follow this flag as well (#335).
     * <p>
     * <b>Maps you build yourself</b> ({@code Map}/{@code Doc}) reach the driver without passing a custom mapper. The driver follows this setting for them, too (MOR-120): with the
     * flag on, an {@code Instant}, {@code LocalDateTime}, {@code LocalDate} or {@code LocalTime} in the query, update or document maps of a driver command
     * ({@code FindAndModifyMongoCommand#setQuery}/{@code #setUpdate}, {@code FindCommand}, {@code CountMongoCommand}, {@code DistinctMongoCommand}, {@code InsertMongoCommand},
     * {@code UpdateMongoCommand}, {@code DeleteMongoCommand}, {@code AggregateMongoCommand}) and in a filter set via {@code Query#rawQuery(Map)} is converted by the mappers above
     * before the command is sent (the InMemoryDriver: before it runs it), so it is the date that {@code store()} would have written. The map of the caller is not changed. With the flag
     * off such a map stays raw: {@code Instant} and {@code LocalDateTime} as sub-documents, {@code LocalDate}/{@code LocalTime} as longs. A {@link java.util.Date} in a map is a BSON
     * date in both cases. Elements of a list in a raw map are bare dates, without the {@code {"value": ...}} wrapper that {@code store()} uses for a container field. The flag
     * is read for every command.
     */
    public boolean isUseBsonDateForJavaTime() {
        return useBsonDateForJavaTime;
    }

    public ObjectMappingSettings setUseBsonDateForJavaTime(boolean useBsonDateForJavaTime) {
        this.useBsonDateForJavaTime = useBsonDateForJavaTime;
        return this;
    }

    /**
     * If enabled, a {@code BigDecimal} field is written as the exact BSON decimal128 (0x13)
     * instead of a double, the form {@code store()} and the update paths have always written. The
     * lossy double is what every 7.x installation stores today, so the default is {@code false}
     * here and flips to {@code true} in the next major (MOR-122, MOR-140). Read live on every
     * {@code marshall} call (not cached at mapper-construction time), so this may be toggled at
     * runtime and takes effect immediately, including for already-constructed
     * {@code ObjectMapperImpl} instances.
     * <p>
     * The read path does not depend on this: a {@code BigDecimal} and a decoded {@code Decimal128}
     * are read back unchanged, and the doubles already on disk keep reading, whatever the flag
     * says. Only the write form changes, and only for new writes; existing documents are not
     * rewritten. A value that decimal128 cannot hold (huge exponent, more than 34 digits) falls
     * back to the double with a warning.
     */
    public boolean isUseBsonDecimal128() {
        return useBsonDecimal128;
    }

    public ObjectMappingSettings setUseBsonDecimal128(boolean useBsonDecimal128) {
        this.useBsonDecimal128 = useBsonDecimal128;
        return this;
    }

    public ObjectMappingSettings enableBsonDecimal128() {
        useBsonDecimal128 = true;
        return this;
    }

    public ObjectMappingSettings disableBsonDecimal128() {
        useBsonDecimal128 = false;
        return this;
    }

    /**
     * How an enum is stored in a field without {@code @Enumerated}: by the name of the constant ({@code STRING}, the default) or by its ordinal ({@code ORDINAL}), which makes a sort and a range
     * query follow the order of the constants. Changing it does not rewrite documents; reading takes both forms. The ordinal changes when a constant is inserted or moved, so new constants have to go
     * at the end. {@code @Enumerated} on a field wins over this setting.
     */
    public de.caluga.morphium.annotations.EnumType getEnumType() {
        return enumType;
    }

    public ObjectMappingSettings setEnumType(de.caluga.morphium.annotations.EnumType enumType) {
        this.enumType = enumType == null ? de.caluga.morphium.annotations.EnumType.STRING : enumType;
        return this;
    }

    public ObjectMappingSettings enableBsonDateForJavaTime() {
        useBsonDateForJavaTime = true;
        return this;
    }

    public ObjectMappingSettings disableBsonDateForJavaTime() {
        useBsonDateForJavaTime = false;
        return this;
    }

    /**
     * If enabled (default), the field names in the operator maps of {@code Query.findOneAndUpdate} are translated to the names the
     * fields are stored under: a Java name like {@code expiresAt} becomes {@code expires_at} (entity with camel case translation),
     * {@code id} becomes {@code _id}, {@code @Property}/{@code @Reference} names are honoured, and dotted keys are resolved segment
     * by segment through single embedded fields. This applies to all operators including the key of {@code $unset} and the key
     * and target of {@code $rename}. Never translated: {@code @Aliases}, unknown keys, positional keys, keys starting with
     * {@code $}. Names that are already stored names stay unchanged, so correct callers see no difference.
     * <p>
     * This is the kill switch: with {@code false} the keys are written exactly as given (the behaviour before the translation
     * existed); values are marshalled in both cases. Overridable per query, see {@code Query.setTranslateUpdateFieldNames}.
     * <p>
     * It applies to {@code findOneAndUpdate} only: {@code Query.set()}, {@code inc()} and the other update methods, the bulk context and the update builder always
     * translate.
     */
    public boolean isTranslateUpdateFieldNames() {
        return translateUpdateFieldNames;
    }

    public ObjectMappingSettings setTranslateUpdateFieldNames(boolean translateUpdateFieldNames) {
        this.translateUpdateFieldNames = translateUpdateFieldNames;
        return this;
    }

    public ObjectMappingSettings enableTranslateUpdateFieldNames() {
        translateUpdateFieldNames = true;
        return this;
    }

    public ObjectMappingSettings disableTranslateUpdateFieldNames() {
        translateUpdateFieldNames = false;
        return this;
    }

    /**
     * If enabled, an {@code @Embedded} class with the default {@code translateCamelCase=true} that sits in a class with {@code translateCamelCase=false} (an entity, or an embedded
     * one) makes the mapper throw an {@code IllegalStateException} at the first use of that class. The default is {@code false}: the mapper logs a warning once per class instead.
     * Either way the stored data is not changed: such an embedded class is stored in snake_case (file_name) while its owner keeps its names (ownerName), and reads back
     * correctly, which is why it goes unnoticed until a raw query uses the wrong name. Set {@code @Embedded(translateCamelCase=false)} on the embedded class if camelCase
     * keys are intended. MOR-014.
     */
    public boolean isStrictEmbeddedNaming() {
        return strictEmbeddedNaming;
    }

    public ObjectMappingSettings setStrictEmbeddedNaming(boolean strictEmbeddedNaming) {
        this.strictEmbeddedNaming = strictEmbeddedNaming;
        return this;
    }

    public ObjectMappingSettings enableStrictEmbeddedNaming() {
        strictEmbeddedNaming = true;
        return this;
    }

    public ObjectMappingSettings disableStrictEmbeddedNaming() {
        strictEmbeddedNaming = false;
        return this;
    }
}
