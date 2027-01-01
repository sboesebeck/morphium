package de.caluga.morphium.query;

import de.caluga.morphium.FilterExpression;
import de.caluga.morphium.MongoType;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.objectmapping.MorphiumObjectMapper;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.query.geospatial.Geo;
import de.caluga.morphium.query.geospatial.Point;
import de.caluga.morphium.query.geospatial.Polygon;
import org.bson.types.ObjectId;

import java.lang.reflect.Field;
import java.util.*;
import java.util.regex.Pattern;

/**
 * User: Stpehan Bösebeck
 * Date: 26.03.12
 * Time: 15:18
 * <p>
 * default implementation of a MongoField
 * </p>
 *
 * @param <T> the type of the entity
 * @see MongoField
 */
@SuppressWarnings("UnusedDeclaration")
public class MongoFieldImpl<T> implements MongoField<T> {
    private Query<T> query;
    private MorphiumObjectMapper mapper;
    private String fldStr;
    private boolean not = false;

    private FilterExpression fe;


    public MongoFieldImpl() {
    }

    @Override
    public MongoField<T> not() {
        not = true;
        return this;
    }

    public MongoFieldImpl(Query<T> q, MorphiumObjectMapper map) {
        query = q;
        mapper = map;
    }

    @Override
    public String getFieldString() {
        return fldStr;
    }

    @Override
    public void setFieldString(String fldStr) {
        fe = new FilterExpression();

        // Handle field name translation for dot notation queries
        String translatedFieldName = fldStr;
        if (mapper != null && mapper.getMorphium() != null &&
            mapper.getMorphium().getConfig().objectMappingSettings().isCamelCaseConversionEnabled()) {
            if (fldStr.contains(".")) {
                // Split dot notation and translate each part
                String[] parts = fldStr.split("\\.");
                StringBuilder translatedName = new StringBuilder();

                for (int i = 0; i < parts.length; i++) {
                    if (i == 0) {
                        // Translate the first part (the field name)
                        try {
                            String fieldName = mapper.getMorphium().getARHelper().convertCamelCase(parts[i]);
                            translatedName.append(fieldName);
                        } catch (Exception e) {
                            // If translation fails, use original name
                            translatedName.append(parts[i]);
                        }
                    } else {
                        // Keep subsequent parts as-is (they are sub-field names)
                        translatedName.append(".").append(parts[i]);
                    }
                }
                translatedFieldName = translatedName.toString();
            } else {
                // Single field name - translate normally
                try {
                    translatedFieldName = mapper.getMorphium().getARHelper().convertCamelCase(fldStr);
                } catch (Exception e) {
                    // If translation fails, use original name
                    translatedFieldName = fldStr;
                }
            }
        }

        fe.setField(translatedFieldName);
        this.fldStr = fldStr;
    }

    @Override
    public MorphiumObjectMapper getMapper() {
        return mapper;
    }

    @Override
    public void setMapper(MorphiumObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Query<T> all(List<Object> val) {
        add("$all", val);
        return query;
    }

    @Override
    public Query<T> all(Object... val) {
        return all(Arrays.asList(val));
    }

    @Override
    public Query<T> eq(Object val) {
        StoredForms.check(mapper.getMorphium(), val, false);
        String path = fldStr;
        // checking for Ids in references...
        Object sent = checkValue(val);
        List<Object> forms = StoredForms.of(mapper.getMorphium(), query.getType(), path, val, sent);

        if (forms.isEmpty()) {
            addSimple(sent);
        } else if (not) {
            not = false;
            add("$nin", new StoredForms(forms, null));
        } else {
            add("$in", new StoredForms(forms, sent));
        }

        return query;
    }

    private Object checkValue(Object val) {
        if (val != null) {
            Class<?> cls = val.getClass();
            Field field = mapper.getMorphium().getARHelper().getField(query.getType(), fldStr);
            boolean referencedObjectId = val instanceof ObjectId && field != null && field.isAnnotationPresent(Reference.class);

            if (mapper.getMorphium().getARHelper().isAnnotationPresentInHierarchy(cls, Entity.class) || val instanceof MorphiumId || referencedObjectId) {
                // a path into an embedded object has no top level field: an id is sent as it is
                if (field != null && field.isAnnotationPresent(Reference.class)) {
                    Object id;
                    if (val instanceof MorphiumId) {
                        id = new ObjectId(val.toString());
                    } else if (val instanceof ObjectId) {
                        id = val;
                    } else if (val instanceof Enum) {
                        id = ((Enum) val).name();
                    } else {
                        id = mapper.getMorphium().getARHelper().getId(val);
                        if (id instanceof MorphiumId) {
                            id = new ObjectId(id.toString());
                        }
                    }
                    val = id;

                    // list of references, this should be part of
                    //
                    // need to compare DBRefs
                    //                        val = new MorphiumReference(val.getClass().getName(), id);
                    if (Map.class.isAssignableFrom(field.getType()) || Collection.class.isAssignableFrom(field.getType()) || List.class.isAssignableFrom(field.getType())) {
                        fldStr = fldStr + ".refid"; //references in lists - id field in morphiumreference!!!!
                    }
                }

            }
            if (field != null) {
                // an id in the type the field stores; a String that is no id stays the String (MOR-132: the rule lives in the mapper)
                Object id = mapper.convertIdValue(val, field);

                if (id != val) {
                    val = id;
                } else if (val instanceof Enum || val instanceof String) {
                    // the name or the ordinal, as the field is stored; the name of a constant for an enum field too (MOR-093)
                    val = mapper.marshallEnumsIn(val, field);
                }
            } else if ((val instanceof Enum || val instanceof String) && fldStr.indexOf('.') >= 0) {
                // GH-654: only an ordinal differs from what is sent anyway (the name); everything else stays as it is
                Field enumField = UpdateFieldGuards.enumFieldAt(mapper.getMorphium().getARHelper(), query.getType(), fldStr);
                Object stored = enumField == null ? val : mapper.marshallEnumsIn(val, enumField);

                if (stored instanceof Integer) {
                    val = stored;
                }
            }
            // Apply custom type mappers (e.g. LocalDateTime -> BSON Date)
            val = mapper.marshallIfCustomMapped(val);
        }
        return val;
    }

    private void addSimple(Object val) {
        fe.setField(mapper.getMorphium().getARHelper().getMongoFieldName(query.getType(), fldStr));
        if (not) {
            // not().eq(val) -> {field: {$ne: val}}
            FilterExpression child = new FilterExpression();
            child.setField("$ne");
            child.setValue(val);
            fe.addChild(child);
        } else {
            fe.setValue(val);
        }
        query.addChild(fe);
        not = false;
    }


    private void add(String op, Object value) {
        fe.setField(mapper.getMorphium().getARHelper().getMongoFieldName(query.getType(), fldStr));
        if (not) {
            // {field: {$not: {$op: value}}} — $not wraps the operator, not the value
            FilterExpression notChild = new FilterExpression();
            notChild.setField("$not");
            notChild.setValue(UtilsMap.of(op, value));
            fe.addChild(notChild);
        } else {
            FilterExpression child = new FilterExpression();
            child.setField(op);
            child.setValue(value);
            fe.addChild(child);
        }

        query.addChild(fe);
        not = false;
    }

    private void addNotExpression(Map<String, Object> operators) {
        fe.setField(mapper.getMorphium().getARHelper().getMongoFieldName(query.getType(), fldStr));
        FilterExpression notChild = new FilterExpression();
        notChild.setField("$not");
        notChild.setValue(operators);
        fe.addChild(notChild);
        query.addChild(fe);
        not = false;
    }

    private String buildPatternOptions(Pattern p) {
        // MOR-133: the one mapping; a flag without a MongoDB option raises an IllegalArgumentException here, at the call
        return de.caluga.morphium.driver.bson.RegexOptions.fromFlags(p.flags());
    }

    private void add(List<FilterExpression> expressionList) {
        fe.setField(mapper.getMorphium().getARHelper().getMongoFieldName(query.getType(), fldStr));
        fe.setChildren(expressionList);
        query.addChild(fe);
    }

    @Override
    public Query<T> ne(Object val) {
        StoredForms.check(mapper.getMorphium(), val, false);
        String path = fldStr;
        Object sent = checkValue(val);
        List<Object> forms = StoredForms.of(mapper.getMorphium(), query.getType(), path, val, sent);

        if (forms.isEmpty()) {
            add("$ne", sent);
        } else {
            add("$nin", new StoredForms(forms, null));
        }

        return query;
    }

    @Override
    public Query<T> size(int val) {
        add("$size", val);
        return query;
    }

    @Override
    public Query<T> lt(Object val) {
        addRange("$lt", val);
        return query;
    }

    @Override
    public Query<T> lte(Object val) {
        addRange("$lte", val);
        return query;
    }

    @Override
    public Query<T> gt(Object val) {
        addRange("$gt", val);
        return query;
    }

    @Override
    public Query<T> gte(Object val) {
        addRange("$gte", val);
        return query;
    }

    /** MOR-270: a member of a list or map has two stored forms, a range has to compare both */
    private void addRange(String operator, Object given) {
        StoredForms.check(mapper.getMorphium(), given, true);
        Object sent = checkValue(given);
        String name = mapper.getMorphium().getARHelper().getMongoFieldName(query.getType(), fldStr);
        StoredForms.RangeCondition range = StoredForms.range(mapper.getMorphium(), query.getType(), fldStr, name, operator, given, sent, not);

        if (!range.isLogical()) {
            add(operator, range.operand());
            return;
        }

        // an expression of its own: this field object may be used again
        FilterExpression either = new FilterExpression();
        either.setField(range.key());
        either.setValue(range.value());
        query.addChild(either);
        not = false;
    }

    @Override
    public Query<T> exists() {
        add("$exists", true);
        return query;
    }

    @Override
    public Query<T> notExists() {
        add("$exists", false);
        return query;
    }

    @Override
    public Query<T> mod(int base, int val) {
        List<Object> lst = new ArrayList<>();
        lst.add(base);
        lst.add(val);
        add("$mod", lst);
        return query;
    }

    @Override
    public Query<T> matches(Pattern p) {
        String options = buildPatternOptions(p);
        if (not) {
            Map<String, Object> ops = new LinkedHashMap<>();
            ops.put("$regex", p.toString());
            if (!options.isEmpty()) {
                ops.put("$options", options);
            }
            addNotExpression(ops);
            return query;
        }
        add("$regex", p.toString());
        if (!options.isEmpty()) {
            add("$options", options);
        }
        return query;
    }

    @Override
    public Query<T> matches(String ptrn, String options) {
        if (not) {
            Map<String, Object> ops = new LinkedHashMap<>();
            ops.put("$regex", ptrn);
            if (options != null && !options.isEmpty()) {
                ops.put("$options", options);
            }
            addNotExpression(ops);
            return query;
        }
        add("$regex", ptrn);
        if (options != null && !options.isEmpty()) {
            add("$options", options);
        }
        return query;
    }

    @Override
    public Query<T> matches(String ptrn) {
        return matches(ptrn, null);
    }

    @Override
    public Query<T> type(MongoType t) {
        add("$type", t.getId());
        return query;
    }

    @Override
    public Query<T> in(Collection<?> vals) {
        // an upsert takes the value of a $in with one value, as that of an equality
        boolean single = vals.size() == 1 && !not;
        add("$in", inList(vals, single));
        return query;
    }

    private List<Object> inList(Collection<?> vals, boolean seeds) {
        String path = fldStr;
        List<Object> lst = new ArrayList<>();
        Object seed = null;
        boolean several = false;

        for (Object v : vals) {
            StoredForms.check(mapper.getMorphium(), v, false);
            Object sent = checkValue(v);
            List<Object> forms = StoredForms.of(mapper.getMorphium(), query.getType(), path, v, sent);

            if (forms.isEmpty()) {
                lst.add(sent);
            } else {
                several = true;
                seed = sent;
                forms.stream().filter(form -> !lst.contains(form)).forEach(lst::add);
            }
        }

        return several ? new StoredForms(lst, seeds ? seed : null) : lst;
    }

    @Override
    public Query<T> nin(Collection<?> vals) {
        add("$nin", inList(vals, false));
        return query;
    }


    private void createGeoWithinFilterExpression(List<Object> lst, String type) {
        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression withinExpression = new FilterExpression();
        withinExpression.setField("$geoWithin");

        Map<String, Object> box = new HashMap<>();
        box.put(type, lst);
        withinExpression.setValue(box);

        expressionList.add(withinExpression);

        add(expressionList);
    }

    @Override
    public Query<T> polygon(double... p) {
        if (p.length % 2 == 1) {
            throw new IllegalArgumentException("Need a list of coordinates: x,y, x1,y1, x2,y2....");
        }
        List<Object> lst = new ArrayList<>();
        for (int i = 0; i < p.length; i += 2) {
            List<Object> p1 = new ArrayList<>();
            p1.add(p[i]);
            p1.add(p[i + 1]);
            lst.add(p1);
        }

        createGeoWithinFilterExpression(lst, "$polygon");
        return query;
    }

    /** {@code $polygon} takes a list of points: the one ring of the GeoJSON polygon */
    @Override
    public Query<T> polygon(Polygon p) {
        if (p.getCoordinates().size() != 1) {
            throw new IllegalArgumentException("$polygon takes exactly one ring, a polygon with holes needs geoWithin()");
        }

        List<Object> lst = new ArrayList<>();

        for (double[] point : p.getCoordinates().get(0)) {
            lst.add(Arrays.asList(point[0], point[1]));
        }

        createGeoWithinFilterExpression(lst, "$polygon");
        return query;
    }

    @Override
    public Query<T> geoWithinBox(Double x1, Double y1, Double x2, Double y2) {
        createGeoWithinFilterExpression(Arrays.asList(Arrays.asList(x1, y1), Arrays.asList(x2, y2)), "$box");
        return query;
    }

    @Override
    public Query<T> getQuery() {
        return query;
    }

    @Override
    public void setQuery(Query<T> q) {
        query = q;
    }

    @Override
    public Query<T> bitsAllClear(int... b) {
        List<Integer> lst = new ArrayList<>();
        for (int r : b) lst.add(r);
        add("$bitsAllClear", lst);
        return query;
    }

    @Override
    public Query<T> bitsAllSet(int... b) {
        List<Integer> lst = new ArrayList<>();
        for (int r : b) lst.add(r);
        add("$bitsAllSet", lst);
        return query;
    }

    @Override
    public Query<T> bitsAnyClear(int... b) {
        List<Integer> lst = new ArrayList<>();
        for (int r : b) lst.add(r);
        add("$bitsAnyClear", lst);
        return query;
    }

    @Override
    public Query<T> bitsAnySet(int... b) {
        List<Integer> lst = new ArrayList<>();
        for (int r : b) lst.add(r);
        add("$bitsAnySet", lst);
        return query;
    }

    @Override
    public Query<T> bitsAllClear(long bitmask) {

        add("$bitsAllClear", bitmask);
        return query;
    }

    @Override
    public Query<T> bitsAllSet(long bitmask) {

        add("$bitsAllSet", bitmask);
        return query;
    }

    @Override
    public Query<T> bitsAnyClear(long bitmask) {

        add("$bitsAnyClear", bitmask);
        return query;
    }

    @Override
    public Query<T> bitsAnySet(long bitmask) {
        add("$bitsAnySet", bitmask);
        return query;
    }

    @Override
    public Query<T> elemMatch(Map<String, Object> q) {
        add("$elemMatch", q);
        return query;
    }

    @Override
    public Query<T> elemMatch(Query<?> q) {
        return elemMatch(q.toQueryObject());
    }
//Geospacial queries

    @Override
    public Query<T> near(double x, double y) {
        List<Object> lst = new ArrayList<>();
        lst.add(x);
        lst.add(y);
        add("$near", lst);
        return query;
    }


    @Override
    public Query<T> nearSphere(double x, double y) {
        List<Object> lst = new ArrayList<>();
        lst.add(x);
        lst.add(y);
        add("$nearSphere", lst);
        return query;
    }

    @Override
    /**
     * search for entries with geo coordinates wihtin the given rectancle - x,y upper left, x2,y2 lower right corner
     */
    public Query<T> box(double x, double y, double x2, double y2) {
        return geoWithinBox(x, y, x2, y2);
    }

    @Override
    public Query<T> center(double x, double y, double r) {
        List<Object> lst = new ArrayList<>();
        List<Object> p1 = new ArrayList<>();
        p1.add(x);
        p1.add(y);

        lst.add(p1);
        lst.add(r);

        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression withinExpression = new FilterExpression();
        withinExpression.setField("$geoWithin");

        HashMap<String, Object> cnt = new HashMap<>();
        cnt.put("$center", lst);
        withinExpression.setValue(cnt);

        expressionList.add(withinExpression);

        add(expressionList);
        return query;
    }

    @Override
    public Query<T> centerSphere(double x, double y, double r) {
        List<Object> lst = new ArrayList<>();
        List<Object> p1 = new ArrayList<>();
        p1.add(x);
        p1.add(y);

        lst.add(p1);
        lst.add(r);

        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression withinExpression = new FilterExpression();
        withinExpression.setField("$geoWithin");

        HashMap<String, Object> cnt = new HashMap<>();
        cnt.put("$centerSphere", lst);
        withinExpression.setValue(cnt);

        expressionList.add(withinExpression);

        add(expressionList);
        return query;
    }

    @Override
    public Query<T> nearSphere(double x, double y, double maxDistance) {
        return nearSphere(x, y, 0, maxDistance);

    }

    @Override
    public Query<T> nearSphere(double x, double y, double minDistance, double maxDistance) {
        List<Object> location = new ArrayList<>();
        location.add(x);
        location.add(y);

        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression nearExpression = new FilterExpression();
        nearExpression.setField("$nearSphere");
        nearExpression.setValue(location);
        expressionList.add(nearExpression);

        FilterExpression maxDistanceExpression = new FilterExpression();
        maxDistanceExpression.setField("$maxDistance");
        maxDistanceExpression.setValue(maxDistance);
        expressionList.add(maxDistanceExpression);

        FilterExpression minDistanceExpression = new FilterExpression();
        minDistanceExpression.setField("$minDistance");
        minDistanceExpression.setValue(minDistance);
        expressionList.add(minDistanceExpression);

        add(expressionList);
        return query;
    }

    @Override
    public Query<T> nearSpere(Point point, double minDistance, double maxDistance) {
        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression nearExpression = new FilterExpression();
        nearExpression.setField("$nearSphere");
        Map<String, Object> val = UtilsMap.of("$geometry", mapper.serialize(point));
        val.put("$maxDistance", maxDistance);
        val.put("$minDistance", minDistance);
        nearExpression.setValue(val);
        expressionList.add(nearExpression);

        add(expressionList);

        return query;
    }


    @Override
    public Query<T> near(double x, double y, double maxDistance) {
        List<Object> location = new ArrayList<>();
        location.add(x);
        location.add(y);

        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression nearExpression = new FilterExpression();
        nearExpression.setField("$near");
        nearExpression.setValue(location);
        expressionList.add(nearExpression);

        FilterExpression maxDistanceExpression = new FilterExpression();
        maxDistanceExpression.setField("$maxDistance");
        maxDistanceExpression.setValue(maxDistance);
        expressionList.add(maxDistanceExpression);

        add(expressionList);
        return query;
    }

    @Override
    public Query<T> near(Point point, double minDistance, double maxDistance) {
        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression nearExpression = new FilterExpression();
        nearExpression.setField("$near");
        Map<String, Object> val = UtilsMap.of("$geometry", mapper.serialize(point));
        val.put("$maxDistance", maxDistance);
        val.put("$minDistance", minDistance);
        nearExpression.setValue(val);
        expressionList.add(nearExpression);

        add(expressionList);

        return query;
    }

    @Override
    public Query<T> geoIntersects(Geo shape) {
        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression expr = new FilterExpression();
        expr.setField("$geoIntersects");
        Map<String, Map<String, Object>> val = UtilsMap.of("$geometry", mapper.serialize(shape));

        expr.setValue(val);
        expressionList.add(expr);

        add(expressionList);

        return query;
    }

    @Override
    public Query<T> geoWithin(Geo shape) {
        List<FilterExpression> expressionList = new ArrayList<>();

        FilterExpression expr = new FilterExpression();
        expr.setField("$geoWithin");
        Map<String, Map<String, Object>> val = UtilsMap.of("$geometry", mapper.serialize(shape));

        expr.setValue(val);
        expressionList.add(expr);

        add(expressionList);

        return query;
    }


}
