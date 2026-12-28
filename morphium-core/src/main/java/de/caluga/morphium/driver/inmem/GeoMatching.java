package de.caluga.morphium.driver.inmem;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * The geo part of the query language (GH-401), as mongod answers it: {@code $geoWithin} as a predicate,
 * {@code $near}/{@code $nearSphere} and the {@code $geoNear} stage as a filter with an order by distance. What is not
 * supported is refused with a {@link MorphiumDriverException}, it never gives an empty or partial result.
 *
 * <p>Distances: GeoJSON forms in metres on a sphere of radius {@value #EARTH_RADIUS}, legacy {@code $near} flat in the
 * units of the coordinates, legacy {@code $nearSphere} and {@code $centerSphere} in radians. Edges of a GeoJSON polygon
 * are great circles; the polygon has to fit into a hemisphere (around the mean of its corners).
 */
final class GeoMatching {
    static final double EARTH_RADIUS = 6378100;
    private static final double EDGE_TOLERANCE = 1e-11;

    private GeoMatching() {
    }

    static boolean isGeoOperator(String op) {
        return switch (op) {
            case "$geoWithin", "$within", "$near", "$nearSphere", "$maxDistance", "$minDistance" -> true;
            default -> false;
        };
    }

    private static MorphiumDriverException refused(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    private static MorphiumDriverException badValue(String message) {
        return refused(2, message);
    }

    private static MorphiumDriverException noIndex() {
        return refused(291, "error processing query: planner returned error :: caused by :: unable to find index for $geoNear query");
    }

    // ---- the matcher ---------------------------------------------------------------------------------------------------

    /** the predicate of one geo operator of a field; {@code $near} is no predicate, the driver takes it out before */
    static Predicate<Map<String, Object>> condition(String field, String op, Object operand) {
        switch (op) {
            case "$near", "$nearSphere" -> throw badValue("geo $near must be top-level expr");
            case "$maxDistance", "$minDistance" -> throw badValue("unknown operator: " + op);
            default -> {
                Predicate<Object> shape = shape(operand);
                String[] path = field.split("\\.");
                return doc -> {
                    for (Object value : values(doc, path, 0, new ArrayList<>())) {
                        if (anyLocation(value, shape, 0)) {
                            return true;
                        }
                    }

                    return false;
                };
            }
        }
    }

    /** whether the query has a {@code $near} anywhere: what an aggregation refuses in {@code $match} */
    static boolean containsNear(Object query) {
        if (query instanceof Map<?, ?> map) {
            if (map.containsKey("$near") || map.containsKey("$nearSphere")) {
                return true;
            }

            for (Object v : map.values()) {
                if (containsNear(v)) {
                    return true;
                }
            }
        } else if (query instanceof List<?> list) {
            for (Object v : list) {
                if (containsNear(v)) {
                    return true;
                }
            }
        }

        return false;
    }

    static MorphiumDriverException nearInAggregation() {
        return refused(5626500, "$geoNear, $near, and $nearSphere are not allowed in this context, as these operators require sorting geospatial data."
                       + " If you do not need sort, consider using $geoWithin instead.");
    }

    // ---- shapes of $geoWithin ------------------------------------------------------------------------------------------

    /** a shape tests one location: a coordinate pair or a GeoJSON geometry (a Map with a type) */
    private static Predicate<Object> shape(Object operand) {
        if (!(operand instanceof Map<?, ?> spec)) {
            throw badValue("$geoWithin needs a geometry");
        }

        List<String> shapes = new ArrayList<>();

        for (Object k : spec.keySet()) {
            if (!"$uniqueDocs".equals(k)) {
                shapes.add(String.valueOf(k));
            }
        }

        if (shapes.isEmpty()) {
            throw badValue("geo query doesn't have any geometry");
        }

        if (shapes.size() > 1) {
            throw badValue("$geoWithin doesn't accept multiple shapes " + spec);
        }

        String type = shapes.get(0);
        Object arg = spec.get(type);

        switch (type) {
            case "$box" -> {
                List<double[]> corners = points(arg, "$box");

                if (corners.size() < 2) {
                    throw badValue("$box needs two points");
                }

                double[] a = corners.get(0);
                double[] b = corners.get(1);
                double x1 = Math.min(a[0], b[0]);
                double x2 = Math.max(a[0], b[0]);
                double y1 = Math.min(a[1], b[1]);
                double y2 = Math.max(a[1], b[1]);
                return flat(p -> p[0] >= x1 && p[0] <= x2 && p[1] >= y1 && p[1] <= y2);
            }

            case "$polygon" -> {
                List<double[]> ring = points(arg, "$polygon");

                if (ring.size() < 3) {
                    throw badValue("Polygon must have at least 3 points, instead got " + ring.size() + " vertices");
                }

                return flat(p -> inRing(p, ring));
            }

            case "$center", "$centerSphere" -> {
                List<?> parts = QueryHelper.toListView(arg);

                if (parts == null || parts.size() != 2) {
                    throw badValue(type + " needs a center and a radius");
                }

                double[] center = pair(parts.get(0));

                if (center == null) {
                    throw badValue("Point must only contain numeric elements");
                }

                if (!(parts.get(1) instanceof Number r) || !(r.doubleValue() >= 0)) {
                    throw badValue("Radius must be a non-negative number: " + parts.get(1));
                }

                double radius = r.doubleValue();

                if (type.equals("$center")) {
                    return flat(p -> Math.hypot(p[0] - center[0], p[1] - center[1]) <= radius);
                }

                checkBounds(center);
                double[] c = vector(center);
                return spherical(p -> angle(c, p) <= radius + 1e-15);
            }

            case "$geometry" -> {
                List<Ring> polygons = polygons(arg);
                return spherical(p -> {
                    for (Ring ring : polygons) {
                        if (ring.contains(p)) {
                            return true;
                        }
                    }

                    return false;
                });
            }

            default -> throw badValue("unknown geo specifier: " + type);
        }
    }

    /** a flat shape reads a GeoJSON point as its pair, any other geometry is not inside it */
    private static Predicate<Object> flat(Predicate<double[]> test) {
        return location -> {
            double[] p = location instanceof Map<?, ?> geometry ? geoJsonPoint(geometry) : (double[]) location;
            return p != null && test.test(p);
        };
    }

    private static Predicate<Object> spherical(Predicate<double[]> test) {
        return location -> {
            double[] p;

            if (location instanceof Map<?, ?> geometry) {
                p = geoJsonPoint(geometry);

                if (p == null) {
                    throw badValue("InMemoryDriver: $geoWithin supports stored points only, found " + geometry.get("type"));
                }
            } else {
                p = (double[]) location;
            }

            // a pair outside of longitude/latitude is on no place of the sphere
            return inBounds(p) && test.test(vector(p));
        };
    }

    private static List<Ring> polygons(Object geometry) {
        if (!(geometry instanceof Map<?, ?> g)) {
            throw badValue("$geometry needs a GeoJSON object");
        }

        checkCrs(g);
        Object type = g.get("type");
        List<?> coordinates = QueryHelper.toListView(g.get("coordinates"));

        if (coordinates == null) {
            throw badValue("$geometry needs coordinates");
        }

        if ("Polygon".equals(type)) {
            return List.of(ring(coordinates));
        }

        if ("MultiPolygon".equals(type)) {
            List<Ring> ret = new ArrayList<>();

            for (Object polygon : coordinates) {
                ret.add(ring(QueryHelper.toListView(polygon)));
            }

            if (ret.isEmpty()) {
                throw badValue("MultiPolygon needs at least one polygon");
            }

            return ret;
        }

        throw badValue("$within not supported with provided geometry: " + type);
    }

    private static Ring ring(List<?> rings) {
        if (rings == null || rings.isEmpty()) {
            throw badValue("Polygon has no loops");
        }

        if (rings.size() > 1) {
            throw badValue("InMemoryDriver: polygons with holes are not supported");
        }

        List<?> corners = QueryHelper.toListView(rings.get(0));
        List<double[]> vertices = new ArrayList<>();
        double[] first = null;
        double[] last = null;

        for (Object corner : corners == null ? List.of() : corners) {
            double[] p = pair(corner);

            if (p == null) {
                throw badValue("Point must only contain numeric elements");
            }

            checkBounds(p);
            last = vector(p);

            if (first == null) {
                first = last;
            }

            if (vertices.isEmpty() || angle(vertices.get(vertices.size() - 1), last) > 1e-14) {
                vertices.add(last);
            }
        }

        if (first == null || angle(first, last) > 1e-14) {
            throw badValue("Loop is not closed, first vertex does not equal last vertex");
        }

        if (vertices.size() > 1) {
            vertices.remove(vertices.size() - 1);
        }

        if (vertices.size() < 3) {
            throw badValue("Loop must have at least 3 different vertices");
        }

        return new Ring(vertices);
    }

    /**
     * A loop of great circle arcs that lies in one hemisphere. The gnomonic projection around its middle maps the arcs
     * to straight lines, so the test is the one of the plane. The inside is the smaller of the two areas, whatever the
     * direction of the corners is, which holds for the date line and the poles as well.
     */
    private static final class Ring {
        private final double[] middle;
        private final double[] east;
        private final double[] north;
        private final List<double[]> corners = new ArrayList<>();

        Ring(List<double[]> vertices) {
            double[] sum = new double[3];

            for (double[] v : vertices) {
                for (int i = 0; i < 3; i++) {
                    sum[i] += v[i];
                }
            }

            double length = Math.sqrt(dot(sum, sum));

            if (length < 1e-9) {
                throw tooBig();
            }

            middle = new double[] {sum[0] / length, sum[1] / length, sum[2] / length};
            double[] axis = Math.abs(middle[2]) < 0.9 ? new double[] {0, 0, 1} : new double[] {1, 0, 0};
            double[] e = cross(axis, middle);
            double el = Math.sqrt(dot(e, e));
            east = new double[] {e[0] / el, e[1] / el, e[2] / el};
            north = cross(middle, east);

            for (double[] v : vertices) {
                if (dot(v, middle) <= 1e-6) {
                    throw tooBig();
                }

                corners.add(project(v));
            }

            int n = corners.size();
            double area = 0;

            for (int i = 0; i < n; i++) {
                double[] a = corners.get(i);
                double[] b = corners.get((i + 1) % n);
                area += a[0] * b[1] - b[0] * a[1];

                for (int j = i + 2; j < n; j++) {
                    if (i == 0 && j == n - 1) {
                        continue;
                    }

                    if (segmentsMeet(a, b, corners.get(j), corners.get((j + 1) % n))) {
                        throw badValue("Loop is not valid: two of its edges cross");
                    }
                }
            }

            if (Math.abs(area) < 1e-14) {
                throw badValue("Loop is not valid: it has no area");
            }
        }

        private static MorphiumDriverException tooBig() {
            return badValue("InMemoryDriver: a polygon that does not fit into a hemisphere is not supported");
        }

        private double[] project(double[] v) {
            double d = dot(v, middle);
            return new double[] {dot(v, east) / d, dot(v, north) / d};
        }

        boolean contains(double[] v) {
            return dot(v, middle) > 1e-6 && inRing(project(v), corners);
        }
    }

    private static double orientation(double[] a, double[] b, double[] c) {
        return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0]);
    }

    private static boolean segmentsMeet(double[] a, double[] b, double[] c, double[] d) {
        double o1 = orientation(a, b, c);
        double o2 = orientation(a, b, d);
        double o3 = orientation(c, d, a);
        double o4 = orientation(c, d, b);

        if (o1 * o2 < 0 && o3 * o4 < 0) {
            return true;
        }

        return onSegment(c, a, b) || onSegment(d, a, b) || onSegment(a, c, d) || onSegment(b, c, d);
    }

    private static boolean onSegment(double[] p, double[] a, double[] b) {
        double dx = b[0] - a[0];
        double dy = b[1] - a[1];
        double length = dx * dx + dy * dy;
        double t = length == 0 ? 0 : Math.max(0, Math.min(1, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / length));
        return Math.hypot(p[0] - a[0] - t * dx, p[1] - a[1] - t * dy) <= EDGE_TOLERANCE;
    }

    /** point in a polygon of the plane, the boundary belongs to it */
    private static boolean inRing(double[] p, List<double[]> ring) {
        boolean inside = false;

        for (int i = 0, j = ring.size() - 1; i < ring.size(); j = i++) {
            double[] a = ring.get(i);
            double[] b = ring.get(j);

            if (onSegment(p, a, b)) {
                return true;
            }

            if ((a[1] > p[1]) != (b[1] > p[1]) && p[0] < (b[0] - a[0]) * (p[1] - a[1]) / (b[1] - a[1]) + a[0]) {
                inside = !inside;
            }
        }

        return inside;
    }

    // ---- $near ---------------------------------------------------------------------------------------------------------

    /** the {@code $near} of a query: what to order by, and the query without it */
    static final class Near {
        private final String field;
        private final double[] point;
        /** GeoJSON form: metres, needs a 2dsphere index */
        private final boolean geoJson;
        /** legacy $near: flat, needs a 2d index */
        private final boolean flat;
        private final double min;
        private final double max;
        private Map<String, Object> rest;

        private Near(String field, double[] point, boolean geoJson, boolean flat, double min, double max) {
            this.field = field;
            this.point = point;
            this.geoJson = geoJson;
            this.flat = flat;
            this.min = min;
            this.max = max;
        }

        Map<String, Object> rest() {
            return rest;
        }

        /**
         * The documents that are in the distance range, nearest first; the other conditions are not checked.
         *
         * @param indexes the index descriptors of the collection, or null
         * @param query   the whole query, for the choice of the index
         */
        List<Map<String, Object>> order(Iterable<Map<String, Object>> documents, List<Map<String, Object>> indexes,
                                        Map<String, Object> query) {
            GeoIndex index = null;

            for (GeoIndex i : geoIndexes(indexes)) {
                if (!i.field.equals(field) || !i.usable(query)) {
                    continue;
                }

                if (i.flat ? !geoJson : (geoJson || !flat)) {
                    // of two usable indexes the 2d one answers a legacy query
                    if (index == null || i.flat) {
                        index = i;
                    }
                }
            }

            if (index == null) {
                throw noIndex();
            }

            index.checkQueryPoint(point, flat);
            List<Hit> hits = hits(documents, field, index.flat, point, flat, geoJson ? EARTH_RADIUS : 1, min, max);
            List<Map<String, Object>> ret = new ArrayList<>(hits.size());

            for (Hit h : hits) {
                ret.add(h.document);
            }

            return ret;
        }
    }

    private record Hit(Map<String, Object> document, double distance, Object location) {
    }

    /** every document once, with its nearest location; nearest first, equal ones in the order they came */
    private static List<Hit> hits(Iterable<Map<String, Object>> documents, String field, boolean index2d, double[] point,
                                  boolean flat, double radius, double min, double max) {
        String[] path = field.split("\\.");
        double[] from = flat ? null : vector(point);
        List<Hit> ret = new ArrayList<>();
        List<Object> locations = new ArrayList<>();
        List<double[]> coordinates = new ArrayList<>();

        for (Map<String, Object> doc : documents) {
            locations.clear();
            coordinates.clear();

            for (Object value : values(doc, path, 0, new ArrayList<>())) {
                if (index2d) {
                    locations2d(value, 0, locations, coordinates);
                } else {
                    location2dsphere(value, locations, coordinates);
                }
            }

            double best = Double.POSITIVE_INFINITY;
            Object location = null;

            for (int i = 0; i < coordinates.size(); i++) {
                double[] p = coordinates.get(i);

                if (!flat && !inBounds(p)) {
                    continue;
                }

                double d = flat ? Math.hypot(p[0] - point[0], p[1] - point[1]) : angle(from, vector(p)) * radius;

                if (d < best) {
                    best = d;
                    location = locations.get(i);
                }
            }

            if (location != null && best >= min && best <= max) {
                ret.add(new Hit(doc, best, location));
            }
        }

        ret.sort(Comparator.comparingDouble(Hit::distance));
        return ret;
    }

    /** what a 2d index holds: a pair, a sub-document with two numbers, or an array of them */
    private static void locations2d(Object value, int depth, List<Object> locations, List<double[]> coordinates) {
        List<?> list = QueryHelper.toListView(value);

        if (list != null) {
            if (list.isEmpty()) {
                return;
            }

            double[] p = pair(value);

            if (p != null) {
                locations.add(value);
                coordinates.add(p);
            } else if (depth == 0 && (list.get(0) instanceof Map || QueryHelper.toListView(list.get(0)) != null)) {
                for (Object element : list) {
                    locations2d(element, depth + 1, locations, coordinates);
                }
            } else {
                throw refused(13068, "Can't extract geo keys: " + value);
            }
        } else if (value instanceof Map<?, ?> map && !map.isEmpty()) {
            double[] p = map.get("type") instanceof String ? null : pair(value);

            if (p == null) {
                throw refused(16804, "location object expected, location array not in correct format: " + value);
            }

            locations.add(value);
            coordinates.add(p);
        }
    }

    /** what a 2dsphere index holds: a GeoJSON point or one legacy pair */
    private static void location2dsphere(Object value, List<Object> locations, List<double[]> coordinates) {
        if (value == null) {
            return;
        }

        List<?> list = QueryHelper.toListView(value);

        if (list != null && list.isEmpty() || value instanceof Map<?, ?> empty && empty.isEmpty()) {
            return;
        }

        double[] p;

        if (value instanceof Map<?, ?> map && map.get("type") instanceof String type) {
            p = geoJsonPoint(map);

            if (p == null && List.of("LineString", "Polygon", "MultiPoint", "MultiLineString", "MultiPolygon", "GeometryCollection").contains(type)) {
                throw badValue("InMemoryDriver: $near supports stored points only, found " + type);
            }
        } else {
            p = pair(value);
        }

        if (p == null || !inBounds(p)) {
            throw refused(16755, "Can't extract geo keys: " + value);
        }

        locations.add(value);
        coordinates.add(p);
    }

    /**
     * The {@code $near} of a query, at the top level or inside {@code $and}; null if there is none there (one anywhere
     * else is refused by the matcher).
     */
    static Near extractNear(Map<String, Object> query) {
        if (query == null || !hasNear(query)) {
            return null;
        }

        Near[] found = new Near[1];
        Map<String, Object> rest = strip(query, found);
        found[0].rest = rest;
        return found[0];
    }

    /** costs one look at every top level key: it runs once per operation */
    static boolean hasNear(Map<String, Object> query) {
        for (Map.Entry<String, Object> e : query.entrySet()) {
            Object v = e.getValue();

            if (v instanceof Map<?, ?> ops) {
                if (!e.getKey().startsWith("$") && (ops.containsKey("$near") || ops.containsKey("$nearSphere"))) {
                    return true;
                }
            } else if (v instanceof List<?> list && e.getKey().equals("$and")) {
                for (Object sub : list) {
                    if (sub instanceof Map<?, ?> m && hasNear(asQuery(m))) {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asQuery(Object o) {
        return (Map<String, Object>) o;
    }

    private static Map<String, Object> strip(Map<String, Object> query, Near[] found) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (Map.Entry<String, Object> e : query.entrySet()) {
            Object v = e.getValue();

            if (!e.getKey().startsWith("$") && v instanceof Map<?, ?> ops
                    && (ops.containsKey("$near") || ops.containsKey("$nearSphere"))) {
                if (found[0] != null) {
                    throw badValue("Too many geoNear expressions");
                }

                found[0] = parseNear(e.getKey(), asQuery(ops));
            } else if (e.getKey().equals("$and") && v instanceof List<?> list) {
                List<Object> subs = new ArrayList<>(list.size());

                for (Object sub : list) {
                    subs.add(sub instanceof Map<?, ?> m ? strip(asQuery(m), found) : sub);
                }

                ret.put(e.getKey(), subs);
            } else {
                ret.put(e.getKey(), v);
            }
        }

        return ret;
    }

    private static Near parseNear(String field, Map<String, Object> ops) {
        String first = ops.keySet().iterator().next();

        if (first.equals("$maxDistance") || first.equals("$minDistance")) {
            throw badValue("unknown operator: " + first);
        }

        for (String k : ops.keySet()) {
            if (!k.equals(first) && !k.equals("$maxDistance") && !k.equals("$minDistance")) {
                throw refused(34413, "invalid argument in geo near query: " + k);
            }
        }

        boolean sphere = first.equals("$nearSphere");

        if (!sphere && !first.equals("$near")) {
            throw refused(34413, "invalid argument in geo near query: " + first);
        }

        Object operand = ops.get(first);
        Map<?, ?> map = operand instanceof Map<?, ?> m ? m : null;

        if (map != null && (map.containsKey("$geometry") || map.get("type") instanceof String)) {
            if (ops.size() > 1) {
                throw badValue("geo near accepts just one argument when querying for a GeoJSON point. Extra field found: " + ops);
            }

            Object geometry = map;
            Object min = null;
            Object max = null;

            if (map.containsKey("$geometry")) {
                for (Object k : map.keySet()) {
                    if (!k.equals("$geometry") && !k.equals("$maxDistance") && !k.equals("$minDistance")) {
                        throw badValue("invalid argument in geo near query: " + k);
                    }
                }

                geometry = map.get("$geometry");
                min = map.get("$minDistance");
                max = map.get("$maxDistance");
            }

            return new Near(field, geoJsonQueryPoint(geometry), true, false,
                            distance(map.containsKey("$minDistance"), min, "$minDistance", 2, 2, 0),
                            distance(map.containsKey("$maxDistance"), max, "$maxDistance", 2, 2, Double.POSITIVE_INFINITY));
        }

        boolean hasMax = ops.containsKey("$maxDistance");
        boolean hasMin = ops.containsKey("$minDistance");
        Object max = ops.get("$maxDistance");
        Object min = ops.get("$minDistance");
        List<?> list = QueryHelper.toListView(operand);
        double[] point = null;

        if (list != null && (list.size() == 2 || list.size() == 3)) {
            point = pair(list);

            // [x, y, maxDistance]
            if (list.size() == 3 && !hasMax) {
                hasMax = true;
                max = list.get(2);
            }
        } else if (map != null) {
            point = pair(map);

            if (!hasMax && map.containsKey("$maxDistance")) {
                hasMax = true;
                max = map.get("$maxDistance");
            }
        }

        if (point == null || Double.isNaN(point[0]) || Double.isNaN(point[1])) {
            throw badValue("invalid point provided to geo near query: " + operand);
        }

        return new Near(field, point, false, !sphere,
                        distance(hasMin, min, "$minDistance", 16893, 16894, 0),
                        distance(hasMax, max, "$maxDistance", 16895, 16896, Double.POSITIVE_INFINITY));
    }

    private static double distance(boolean present, Object value, String name, int noNumber, int negative, double missing) {
        if (!present) {
            return missing;
        }

        if (!(value instanceof Number n)) {
            throw refused(noNumber, name + " must be a number");
        }

        if (!(n.doubleValue() >= 0)) {
            throw refused(negative, name + " must be non-negative");
        }

        return n.doubleValue();
    }

    private static double[] geoJsonQueryPoint(Object geometry) {
        if (!(geometry instanceof Map<?, ?> g)) {
            throw badValue("$near requires geojson point, given " + geometry);
        }

        checkCrs(g);
        List<?> coordinates = QueryHelper.toListView(g.get("coordinates"));
        double[] p = coordinates == null || g.get("type") != null && !"Point".equals(g.get("type")) ? null : pair(coordinates);

        if (p == null) {
            throw badValue("invalid point in geo near query $geometry argument: " + geometry);
        }

        checkBounds(p);
        return p;
    }

    // ---- $geoNear ------------------------------------------------------------------------------------------------------

    /** the parameters of a {@code $geoNear} stage, checked */
    static final class Stage {
        private final double[] point;
        private final boolean geoJson;
        private final boolean spherical;
        private final double min;
        private final double max;
        private final double multiplier;
        private final String distanceField;
        private final String includeLocs;
        private final String key;
        final Map<String, Object> query;

        Stage(Map<String, Object> params) {
            for (String k : params.keySet()) {
                switch (k) {
                    case "near", "distanceField", "maxDistance", "minDistance", "spherical", "query", "key", "distanceMultiplier", "includeLocs" -> {
                    }
                    case "limit" -> throw refused(50858, "$geoNear no longer supports the 'limit' parameter. Use a $limit stage instead.");
                    case "num" -> throw refused(50857, "$geoNear no longer supports the 'num' parameter. Use a $limit stage instead.");
                    default -> throw badValue("Unknown argument to $geoNear: " + k);
                }
            }

            Object near = params.get("near");

            if (near == null) {
                throw refused(5860400, "$geoNear requires a 'near' argument");
            }

            geoJson = near instanceof Map<?, ?> m && m.get("type") instanceof String;
            point = geoJson ? geoJsonQueryPoint(near) : pair(near);

            if (point == null || Double.isNaN(point[0]) || Double.isNaN(point[1])) {
                throw badValue("invalid argument in geo near query: " + near);
            }

            spherical = geoJson || Boolean.TRUE.equals(params.get("spherical"));
            min = number(params, "minDistance", 0);
            max = number(params, "maxDistance", Double.POSITIVE_INFINITY);
            multiplier = number(params, "distanceMultiplier", 1);
            distanceField = string(params, "distanceField");
            includeLocs = string(params, "includeLocs");
            key = string(params, "key");
            Object q = params.get("query");

            if (q != null && !(q instanceof Map)) {
                throw refused(14, "query must be an object");
            }

            query = q == null ? Collections.emptyMap() : asQuery(q);

            if (containsNear(query)) {
                throw nearInAggregation();
            }
        }

        private static double number(Map<String, Object> params, String name, double missing) {
            if (!params.containsKey(name)) {
                return missing;
            }

            if (!(params.get(name) instanceof Number n)) {
                throw refused(14, "$geoNear requires $" + name + " to evaluate to a number");
            }

            if (!(n.doubleValue() >= 0)) {
                throw badValue(name + " must be nonnegative");
            }

            return n.doubleValue();
        }

        private static String string(Map<String, Object> params, String name) {
            Object v = params.get(name);

            if (v != null && !(v instanceof String s && !s.isEmpty())) {
                throw refused(14, "$geoNear parameter '" + name + "' must be a non-empty string");
            }

            return (String) v;
        }

        /**
         * The documents in the distance range, nearest first, each a copy with the distance (and location) in it.
         *
         * @param documents those that match {@link #query}
         */
        List<Map<String, Object>> run(Iterable<Map<String, Object>> documents, List<Map<String, Object>> indexes, String namespace,
                                      java.util.function.UnaryOperator<Map<String, Object>> copy) {
            GeoIndex index = chooseIndex(geoIndexes(indexes), namespace);

            if (!index.usable(query) || index.flat && geoJson) {
                throw noIndex();
            }

            boolean flat = !spherical;

            if (flat && !index.flat) {
                throw noIndex();
            }

            index.checkQueryPoint(point, flat);
            List<Map<String, Object>> ret = new ArrayList<>();

            for (Hit hit : hits(documents, index.field, index.flat, point, flat, geoJson ? EARTH_RADIUS : 1, min, max)) {
                Map<String, Object> doc = copy.apply(hit.document);

                if (distanceField != null) {
                    setPath(doc, distanceField, hit.distance * multiplier);
                }

                if (includeLocs != null) {
                    setPath(doc, includeLocs, hit.location);
                }

                ret.add(doc);
            }

            return ret;
        }

        /** with a key the index on it, else the only 2d index, else the only 2dsphere index */
        private GeoIndex chooseIndex(List<GeoIndex> indexes, String namespace) {
            if (key != null) {
                GeoIndex ret = null;

                for (GeoIndex i : indexes) {
                    // the form of the query point decides between the two kinds
                    if (i.field.equals(key) && (ret == null || i.flat != geoJson)) {
                        ret = i;
                    }
                }

                if (ret == null) {
                    throw noIndex();
                }

                return ret;
            }

            for (boolean flat : new boolean[] {true, false}) {
                List<GeoIndex> ofKind = indexes.stream().filter(i -> i.flat == flat).toList();

                if (ofKind.size() > 1) {
                    throw refused(27, "There is more than one " + (flat ? "2d" : "2dsphere") + " index on " + namespace
                                  + "; unsure which to use for $geoNear");
                }

                if (ofKind.size() == 1) {
                    return ofKind.get(0);
                }
            }

            throw refused(27, "$geoNear requires a 2d or 2dsphere index, but none were found");
        }
    }

    @SuppressWarnings("unchecked")
    private static void setPath(Map<String, Object> doc, String path, Object value) {
        String[] parts = path.split("\\.");
        Map<String, Object> at = doc;

        for (int i = 0; i < parts.length - 1; i++) {
            Object next = at.get(parts[i]);
            Map<String, Object> sub = next instanceof Map ? new LinkedHashMap<>((Map<String, Object>) next) : new LinkedHashMap<>();
            at.put(parts[i], sub);
            at = sub;
        }

        at.put(parts[parts.length - 1], value);
    }

    // ---- indexes -------------------------------------------------------------------------------------------------------

    private record GeoIndex(String field, boolean flat, List<String> before, Map<?, ?> options) {
        /**
         * A 2d index has its location first; a 2dsphere index behind other fields needs a condition on them; a partial
         * one a query that contains its filter; a hidden one answers nothing.
         */
        boolean usable(Map<String, Object> query) {
            if (options != null && Boolean.TRUE.equals(options.get("hidden"))) {
                return false;
            }

            if (flat && !before.isEmpty()) {
                return false;
            }

            for (String f : before) {
                if (conditionOn(query, f) == null) {
                    return false;
                }
            }

            if (options != null && options.get("partialFilterExpression") instanceof Map<?, ?> filter) {
                for (Map.Entry<?, ?> e : filter.entrySet()) {
                    Object[] condition = conditionOn(query, String.valueOf(e.getKey()));

                    if (condition == null || !Objects.equals(condition[0], e.getValue())) {
                        return false;
                    }
                }
            }

            return true;
        }

        void checkQueryPoint(double[] p, boolean flatQuery) {
            if (!flatQuery) {
                if (!inBounds(p)) {
                    throw badValue("Legacy point is out of bounds for spherical query");
                }
            } else {
                double min = bound("min", -180);
                double max = bound("max", 180);

                if (p[0] < min || p[0] >= max || p[1] < min || p[1] >= max) {
                    throw refused(16433, "point not in interval of [ " + min + ", " + max + " ]");
                }
            }
        }

        private double bound(String name, double missing) {
            return options != null && options.get(name) instanceof Number n ? n.doubleValue() : missing;
        }
    }

    /** the condition of the query on a field, at the top level or in $and, wrapped to tell null from none */
    private static Object[] conditionOn(Map<String, Object> query, String field) {
        if (query.containsKey(field)) {
            return new Object[] {query.get(field)};
        }

        if (query.get("$and") instanceof List<?> subs) {
            for (Object sub : subs) {
                Object[] ret = sub instanceof Map<?, ?> m ? conditionOn(asQuery(m), field) : null;

                if (ret != null) {
                    return ret;
                }
            }
        }

        return null;
    }

    private static List<GeoIndex> geoIndexes(List<Map<String, Object>> indexes) {
        List<GeoIndex> ret = new ArrayList<>();

        for (Map<String, Object> index : indexes == null ? List.<Map<String, Object>>of() : indexes) {
            List<String> before = new ArrayList<>();

            for (Map.Entry<String, Object> e : index.entrySet()) {
                if (e.getKey().equals("$options")) {
                    continue;
                }

                if ("2d".equals(e.getValue()) || "2dsphere".equals(e.getValue())) {
                    ret.add(new GeoIndex(e.getKey(), "2d".equals(e.getValue()), List.copyOf(before),
                                         index.get("$options") instanceof Map<?, ?> o ? o : null));
                } else {
                    before.add(e.getKey());
                }
            }
        }

        return ret;
    }

    // ---- values and geometry -------------------------------------------------------------------------------------------

    /** the values at a dotted path; arrays of documents are traversed, a number addresses a position */
    private static List<Object> values(Object at, String[] path, int depth, List<Object> into) {
        if (depth == path.length) {
            into.add(at);
        } else if (at instanceof Map<?, ?> map) {
            if (map.containsKey(path[depth])) {
                values(map.get(path[depth]), path, depth + 1, into);
            }
        } else if (at instanceof List<?> list) {
            if (path[depth].matches("\\d+")) {
                int i = Integer.parseInt(path[depth]);

                if (i < list.size()) {
                    values(list.get(i), path, depth + 1, into);
                }
            }

            for (Object element : list) {
                if (element instanceof Map) {
                    values(element, path, depth, into);
                }
            }
        }

        return into;
    }

    /** whether one of the locations in a value is accepted by the shape */
    private static boolean anyLocation(Object value, Predicate<Object> shape, int depth) {
        if (value instanceof Map<?, ?> map && map.get("type") instanceof String) {
            return shape.test(map);
        }

        double[] p = pair(value);

        if (p != null) {
            return shape.test(p);
        }

        List<?> list = QueryHelper.toListView(value);

        if (list != null && depth == 0) {
            for (Object element : list) {
                if (anyLocation(element, shape, 1)) {
                    return true;
                }
            }
        }

        return false;
    }

    /** the first two values of an array or sub-document, if both are numbers */
    private static double[] pair(Object value) {
        Object x = null;
        Object y = null;

        if (value instanceof Map<?, ?> map) {
            int i = 0;

            for (Object v : map.values()) {
                if (i == 0) {
                    x = v;
                } else {
                    y = v;
                    break;
                }

                i++;
            }
        } else {
            List<?> list = QueryHelper.toListView(value);

            if (list != null && list.size() >= 2) {
                x = list.get(0);
                y = list.get(1);
            }
        }

        return x instanceof Number a && y instanceof Number b ? new double[] {a.doubleValue(), b.doubleValue()} : null;
    }

    private static double[] geoJsonPoint(Map<?, ?> geometry) {
        if (!"Point".equals(geometry.get("type"))) {
            return null;
        }

        List<?> coordinates = QueryHelper.toListView(geometry.get("coordinates"));
        return coordinates == null ? null : pair(coordinates);
    }

    private static List<double[]> points(Object value, String operator) {
        List<?> list = value instanceof Map<?, ?> map ? new ArrayList<>(map.values()) : QueryHelper.toListView(value);

        if (list == null) {
            throw badValue(operator + " needs a list of points");
        }

        List<double[]> ret = new ArrayList<>(list.size());

        for (Object o : list) {
            double[] p = pair(o);

            if (p == null) {
                throw badValue("Point must only contain numeric elements: " + o);
            }

            ret.add(p);
        }

        return ret;
    }

    private static void checkCrs(Map<?, ?> geometry) {
        Object crs = geometry.get("crs");

        if (crs != null && !(crs instanceof Map<?, ?> c && c.get("properties") instanceof Map<?, ?> p
                             && ("EPSG:4326".equals(p.get("name")) || "urn:ogc:def:crs:OGC:1.3:CRS84".equals(p.get("name"))))) {
            throw badValue("InMemoryDriver: coordinate reference system not supported: " + crs);
        }
    }

    private static boolean inBounds(double[] p) {
        return Math.abs(p[0]) <= 180 && Math.abs(p[1]) <= 90;
    }

    private static void checkBounds(double[] p) {
        if (!inBounds(p)) {
            throw badValue("Longitude/latitude is out of bounds, lng: " + p[0] + " lat: " + p[1]);
        }
    }

    private static double[] vector(double[] lonLat) {
        double lon = Math.toRadians(lonLat[0]);
        double lat = Math.toRadians(lonLat[1]);
        return new double[] {Math.cos(lat) * Math.cos(lon), Math.cos(lat) * Math.sin(lon), Math.sin(lat)};
    }

    private static double dot(double[] a, double[] b) {
        return a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
    }

    private static double[] cross(double[] a, double[] b) {
        return new double[] {a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]};
    }

    private static double angle(double[] a, double[] b) {
        double[] c = cross(a, b);
        return Math.atan2(Math.sqrt(dot(c, c)), dot(a, b));
    }
}
