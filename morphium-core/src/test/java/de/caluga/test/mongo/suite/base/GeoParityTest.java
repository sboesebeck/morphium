package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.geospatial.Point;
import de.caluga.morphium.query.geospatial.Polygon;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * GH-401: $near, $nearSphere, $geoWithin, $geoNear and the geo methods of the query API. Every expectation is the answer
 * of MongoDB 9.
 */
@Tag("core")
public class GeoParityTest extends MultiDriverTestBase {

    private static final String COLL = "geo_parity";

    private interface Command<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T with(Morphium m, Command<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static Map<String, Object> point(double lon, double lat) {
        return Doc.of("type", "Point", "coordinates", List.of(lon, lat));
    }

    private static final Map<String, Object> CENTER = point(10.0, 50.0);

    private static Map<String, Object> near(Object... more) {
        Map<String, Object> ret = Doc.of("$geometry", CENTER);

        for (int i = 0; i < more.length; i += 2) {
            ret.put((String) more[i], more[i + 1]);
        }

        return Doc.of("f", Doc.of("$near", ret));
    }

    /** the values get the ids 1, 2, ...; null index: none */
    private static void fill(Morphium m, String index, Object... values) throws Exception {
        with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute());

        if (index != null) {
            index(m, Doc.of("f", index), "geo");
        }

        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < values.length; i++) {
            docs.add(Doc.of("_id", i + 1, "f", values[i]));
        }

        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setDocuments(docs).execute());
    }

    private static void index(Morphium m, Map<String, Object> key, String name) throws Exception {
        with(m, con -> new CreateIndexesCommand(con).addIndex(key, Doc.of("name", name)).setDb(m.getDatabase()).setColl(COLL).execute());
    }

    private static List<Integer> ids(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> ((Number) d.get("_id")).intValue()).collect(Collectors.toList());
    }

    private static List<Integer> find(Morphium m, Map<String, Object> filter) throws Exception {
        return find(m, filter, null, 0, 0);
    }

    private static List<Integer> find(Morphium m, Map<String, Object> filter, Map<String, Object> sort, int skip, int limit) throws Exception {
        return ids(with(m, con -> {
            FindCommand cmd = new FindCommand(con).setDb(m.getDatabase()).setColl(COLL).setFilter(filter);

            if (sort != null) {
                cmd.setSort(sort);
            }

            if (skip > 0) {
                cmd.setSkip(skip);
            }

            if (limit > 0) {
                cmd.setLimit(limit);
            }

            return cmd.execute();
        }));
    }

    private static List<Integer> unordered(Morphium m, Map<String, Object> filter) throws Exception {
        return find(m, filter).stream().sorted().collect(Collectors.toList());
    }

    private static List<Map<String, Object>> aggregate(Morphium m, List<Map<String, Object>> pipeline) throws Exception {
        return with(m, con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setPipeline(pipeline).execute());
    }

    private static void refused(int code, Command<?> command, Morphium m) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> command.run(null));
        assertEquals(code, ((Number) e.getMongoCode()).intValue(), e.getMessage());
    }

    private static void refused(Morphium m, int code, Map<String, Object> filter) {
        refused(code, con -> find(m, filter), m);
    }

    private static List<Integer> list(Integer... v) {
        return Arrays.asList(v);
    }

    /** ids not in the order of their distance to CENTER: nearest are 2, 4, 1, 3; 111 m apart */
    private static final Object[] SPHERE = {point(10, 50.003), point(10, 50.001), point(10, 50.004), point(10, 50.002)};

    private static final Object[] FLAT = {List.of(10.0, 50.003), List.of(10.0, 50.001), List.of(10, 51), List.of(10.0, 50.002)};

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nearIsSortedByDistanceInMetres(Morphium m) throws Exception {
        try (m) {
            fill(m, "2dsphere", SPHERE);
            assertEquals(list(2, 4, 1, 3), find(m, near()));
            assertEquals(list(2, 4), find(m, near("$maxDistance", 250)));
            assertEquals(list(1), find(m, near("$minDistance", 250, "$maxDistance", 350.5)));
            assertEquals(list(2, 4), find(m, near(), null, 0, 2));
            assertEquals(list(4, 1), find(m, near(), null, 1, 2));
            assertEquals(list(1, 2), find(m, near(), Doc.of("_id", 1), 0, 2));
            Map<String, Object> more = Doc.of("_id", Doc.of("$gt", 1));
            more.putAll(near());
            assertEquals(list(2, 4, 3), find(m, more));
            assertEquals(list(2, 4, 3), find(m, Doc.of("$and", List.of(near(), Doc.of("_id", Doc.of("$gt", 1))))));
            assertEquals(list(2, 4, 1, 3), find(m, Doc.of("f", Doc.of("$nearSphere", Doc.of("$geometry", CENTER)))));
            // the legacy form of $nearSphere takes radians
            assertEquals(list(2, 4), find(m, Doc.of("f", Doc.of("$nearSphere", List.of(10, 50), "$maxDistance", 0.00004))));
            assertEquals(4, (long) with(m, con -> (long) new CountMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setQuery(near()).getCount()));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void legacyNearIsFlatAndNeedsA2dIndex(Morphium m) throws Exception {
        try (m) {
            fill(m, "2d", FLAT);
            assertEquals(list(2, 4, 1, 3), find(m, Doc.of("f", Doc.of("$near", List.of(10, 50)))));
            assertEquals(list(2, 4), find(m, Doc.of("f", Doc.of("$near", List.of(10, 50), "$maxDistance", 0.0025))));
            assertEquals(list(2), find(m, Doc.of("f", Doc.of("$near", List.of(10, 50, 0.0015)))));
            assertEquals(list(4, 1, 3), find(m, Doc.of("f", Doc.of("$near", Doc.of("x", 10, "y", 50), "$minDistance", 0.0015))));
            assertEquals(list(2, 4, 1), find(m, Doc.of("f", Doc.of("$nearSphere", List.of(10, 50), "$maxDistance", 0.0025))));
            refused(m, 291, near());
            refused(m, 291, Doc.of("f", Doc.of("$nearSphere", Doc.of("$geometry", CENTER))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void storedForms(Morphium m) throws Exception {
        try (m) {
            fill(m, "2dsphere", List.of(10.0, 50.001), Doc.of("lng", 10, "lat", 50.002), Doc.of("x", 10, "y", 50.003),
                 List.of(10L, 50), point(10, 50.0025), new ArrayList<>(), null);
            assertEquals(list(4, 1, 2, 5, 3), find(m, near()));
            fill(m, "2d", List.of(List.of(10.0, 50.005), List.of(10.0, 50.0005)), Doc.of("lng", 10, "lat", 50.002),
                 List.of(10, 50.001, 7), "no location", 5);
            assertEquals(list(1, 3, 2), find(m, Doc.of("f", Doc.of("$near", List.of(10, 50)))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nearWithoutAUsableIndexAndWrongForms(Morphium m) throws Exception {
        try (m) {
            fill(m, null, SPHERE);
            refused(m, 291, near());
            refused(m, 291, Doc.of("f", Doc.of("$near", List.of(10, 50))));
            refused(291, con -> with(m, c -> new CountMongoCommand(c).setDb(m.getDatabase()).setColl(COLL).setQuery(near()).getCount()), m);
            fill(m, "2dsphere", SPHERE);
            refused(m, 291, Doc.of("f", Doc.of("$near", List.of(10, 50))));
            refused(m, 291, Doc.of("g", near().get("f")));
            refused(m, 2, Doc.of("$or", List.of(near(), Doc.of("_id", 1))));
            refused(m, 2, Doc.of("$nor", List.of(near())));
            refused(m, 2, Doc.of("f", Doc.of("$not", near().get("f"))));
            refused(m, 2, Doc.of("$and", List.of(near(), near())));
            refused(m, 2, near("$maxDistance", -1));
            refused(m, 2, near("$maxDistance", "5"));
            refused(m, 2, Doc.of("f", Doc.of("$near", Doc.of("$geometry", point(10, 500)))));
            refused(m, 2, Doc.of("f", Doc.of("$near", Doc.of("$geometry", Doc.of("type", "LineString", "coordinates", List.of())))));
            refused(m, 2, Doc.of("f", Doc.of("$near", Doc.of("$geometry", CENTER), "$maxDistance", 5)));
            refused(m, 34413, Doc.of("f", Doc.of("$near", List.of(10, 50), "$exists", true)));
            refused(m, 2, Doc.of("f", Doc.of("$maxDistance", 5)));
            fill(m, "2d", FLAT);
            refused(m, 16896, Doc.of("f", Doc.of("$near", List.of(10, 50), "$maxDistance", -1)));
            refused(m, 16895, Doc.of("f", Doc.of("$near", List.of(10, 50), "$maxDistance", "x")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void writesTakeTheNearestFirst(Morphium m) throws Exception {
        try (m) {
            fill(m, "2dsphere", SPHERE);
            with(m, con -> new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                 .addUpdate(near(), Doc.of("$set", Doc.of("u", 1)), null, false, false, null, null, null).execute());
            assertEquals(list(2), find(m, Doc.of("u", 1)));
            Object found = with(m, con -> new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setQuery(near())
                                .setUpdate(Doc.of("$set", Doc.of("w", 1))).execute()).get("_id");
            assertEquals(2, ((Number) found).intValue());
            with(m, con -> new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                 .addUpdate(near("$maxDistance", 250), Doc.of("$set", Doc.of("v", 1)), null, false, true, null, null, null).execute());
            assertEquals(list(2, 4), unordered(m, Doc.of("v", 1)));
            with(m, con -> new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).addDelete(Doc.of(near()), 1, null, null).execute());
            assertEquals(list(1, 3, 4), unordered(m, Doc.of()));
            found = with(m, con -> new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setQuery(near())
                         .setRemove(true).execute()).get("_id");
            assertEquals(4, ((Number) found).intValue());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void flatShapesOfGeoWithin(Morphium m) throws Exception {
        try (m) {
            fill(m, null, List.of(1, 1), Doc.of("lng", 1, "lat", 1), point(1, 1), List.of(List.of(1, 1), List.of(50, 50)),
                 List.of(50, 50), "x", List.of(2, 0), List.of(2.000001, 1));
            Map<String, Object> box = Doc.of("$box", List.of(List.of(2, 2), List.of(0, 0)));
            assertEquals(list(1, 2, 3, 4, 7), unordered(m, Doc.of("f", Doc.of("$geoWithin", box))));
            assertEquals(list(5, 6, 8), unordered(m, Doc.of("f", Doc.of("$not", Doc.of("$geoWithin", box)))));
            assertEquals(list(1, 2, 3, 4, 7), unordered(m, Doc.of("f", Doc.of("$geoWithin",
                         Doc.of("$polygon", List.of(List.of(0, 0), List.of(2, 0), List.of(2, 2), List.of(0, 2)))))));
            assertEquals(list(1, 2, 3, 4), unordered(m, Doc.of("f", Doc.of("$geoWithin", Doc.of("$center", List.of(List.of(1, 1), 1))))));
            refused(m, 2, Doc.of("f", Doc.of("$geoWithin", Doc.of("$circle", List.of(List.of(1, 1), 1)))));
            refused(m, 2, Doc.of("f", Doc.of("$geoWithin", Doc.of())));
            refused(m, 2, Doc.of("f", Doc.of("$geoWithin", Doc.of("$center", List.of(List.of(1, 1), -1)))));
            refused(m, 2, Doc.of("f", Doc.of("$geoWithin", Doc.of("$polygon", List.of(List.of(0, 0), List.of(2, 0))))));
        }
    }

    private static Map<String, Object> within(Object... corners) {
        List<Object> ring = new ArrayList<>();

        for (int i = 0; i < corners.length; i += 2) {
            ring.add(List.of(corners[i], corners[i + 1]));
        }

        ring.add(ring.get(0));
        return Doc.of("f", Doc.of("$geoWithin", Doc.of("$geometry", Doc.of("type", "Polygon", "coordinates", List.of(ring)))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sphericalShapesOfGeoWithin(Morphium m) throws Exception {
        try (m) {
            fill(m, "2dsphere", point(5, 10.02), point(5, 10.05), List.of(180, 0), point(-179, 0), List.of(0, 90),
                 point(12, 89), List.of(0, 45), point(1, 1));
            // the upper edge is a great circle, which bulges north of latitude 10
            assertEquals(list(1, 8), unordered(m, within(0, 0, 10, 0, 10, 10, 0, 10)));
            assertEquals(list(1, 8), unordered(m, within(0, 0, 0, 10, 10, 10, 10, 0)));
            assertEquals(list(3, 4), unordered(m, within(170, -10, -170, -10, -170, 10, 170, 10)));
            assertEquals(list(5, 6), unordered(m, within(0, 80, 90, 80, 180, 80, -90, 80)));
            Map<String, Object> multi = Doc.of("type", "MultiPolygon", "coordinates", List.of(
                                                   List.of(List.of(List.of(0, 0), List.of(2, 0), List.of(2, 2), List.of(0, 0))),
                                                   List.of(List.of(List.of(-1, 44), List.of(1, 44), List.of(0, 46), List.of(-1, 44)))));
            assertEquals(list(7, 8), unordered(m, Doc.of("f", Doc.of("$geoWithin", Doc.of("$geometry", multi)))));
            assertEquals(list(8), unordered(m, Doc.of("f", Doc.of("$geoWithin", Doc.of("$centerSphere", List.of(List.of(1, 2), 0.02))))));
            refused(m, 2, Doc.of("f", Doc.of("$geoWithin", Doc.of("$geometry",
                                 Doc.of("type", "LineString", "coordinates", List.of(List.of(0, 0), List.of(1, 1)))))));
            refused(m, 2, Doc.of("f", Doc.of("$geoWithin", Doc.of("$geometry",
                                 Doc.of("type", "Polygon", "coordinates", List.of(List.of(List.of(0, 0), List.of(1, 0), List.of(1, 1))))))));
            refused(m, 2, within(0, 0, 2, 2, 2, 0, 0, 2));
        }
    }

    private static Map<String, Object> geoNear(Object... more) {
        Map<String, Object> ret = Doc.of("near", CENTER, "distanceField", "d");

        for (int i = 0; i < more.length; i += 2) {
            ret.put((String) more[i], more[i + 1]);
        }

        return Doc.of("$geoNear", ret);
    }

    private static List<Long> distances(List<Map<String, Object>> docs, String field) {
        return docs.stream().map(d -> Math.round(((Number) d.get(field)).doubleValue())).collect(Collectors.toList());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void geoNearStage(Morphium m) throws Exception {
        try (m) {
            fill(m, "2dsphere", SPHERE);
            List<Map<String, Object>> ret = aggregate(m, List.of(geoNear("spherical", true, "maxDistance", 250)));
            assertEquals(list(2, 4), ids(ret));
            assertEquals(List.of(111L, 223L), distances(ret, "d"));
            ret = aggregate(m, List.of(geoNear("minDistance", 150, "maxDistance", 350, "distanceMultiplier", 0.01,
                                               "query", Doc.of("_id", Doc.of("$ne", 4)), "includeLocs", "where.loc", "key", "f")));
            assertEquals(list(1), ids(ret));
            assertEquals(List.of(3L), distances(ret, "d"));
            assertEquals("Point", ((Map<?, ?>) ((Map<?, ?>) ret.get(0).get("where")).get("loc")).get("type"));
            assertEquals(list(2), ids(aggregate(m, List.of(geoNear(), Doc.of("$limit", 1)))));
            refused(2, con -> aggregate(m, List.of(geoNear("foo", 1))), m);
            refused(2, con -> aggregate(m, List.of(geoNear("distanceMultiplier", -1))), m);
            refused(5626500, con -> aggregate(m, List.of(geoNear("query", near()))), m);
            refused(5626500, con -> aggregate(m, List.of(Doc.of("$match", near()))), m);
            refused(5626500, con -> aggregate(m, List.of(Doc.of("$limit", 9), Doc.of("$match", Doc.of("$and", List.of(near()))))), m);
            index(m, Doc.of("g", "2dsphere"), "geo2");
            refused(27, con -> aggregate(m, List.of(geoNear())), m);
            assertEquals(list(2, 4, 1, 3), ids(aggregate(m, List.of(geoNear("key", "f")))));

            fill(m, "2d", List.of(0, 3), List.of(1, 0), List.of(0, -2), List.of(List.of(20, 20), List.of(0, 0.5)));
            ret = aggregate(m, List.of(Doc.of("$geoNear", Doc.of("near", List.of(0, 0), "distanceField", "d", "includeLocs", "l"))));
            assertEquals(list(4, 2, 3, 1), ids(ret));
            assertEquals(List.of(1L, 2L, 4L, 6L), ret.stream().map(d -> Math.round(((Number) d.get("d")).doubleValue() * 2)).toList());
            assertEquals(2, ((List<?>) ret.get(0).get("l")).size());
            fill(m, null, SPHERE);
            refused(27, con -> aggregate(m, List.of(geoNear())), m);
        }
    }

    @Entity
    @NoCache
    @Index({"pos:2d", "loc:2dsphere"})
    public static class Spot {
        @Id
        public String id;
        public List<Double> pos;
        public Map<String, Object> loc;
    }

    private static Query<Spot> spots(Morphium m) {
        return m.createQueryFor(Spot.class).setCollectionName(COLL + "_api");
    }

    private static List<String> names(Query<Spot> q) {
        return q.asList().stream().map(s -> s.id).collect(Collectors.toList());
    }

    private static List<String> sorted(Query<Spot> q) {
        return names(q).stream().sorted().collect(Collectors.toList());
    }

    /** spots 1 to 4 at latitude 1 to 4 on the meridian 0 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void geoMethodsOfTheQueryApi(Morphium m) throws Exception {
        try (m) {
            String coll = COLL + "_api";
            m.dropCollection(Spot.class, coll, null);
            m.ensureIndicesFor(Spot.class, coll);

            for (int i = 4; i >= 1; i--) {
                Spot s = new Spot();
                s.id = String.valueOf(i);
                s.pos = List.of(0.0, (double) i);
                s.loc = point(0, i);
                m.insert(s, coll, null);
            }

            double degree = Math.PI / 180;
            assertEquals(List.of("1", "2", "3", "4"), names(spots(m).f("pos").near(0, 0)));
            assertEquals(List.of("1", "2"), names(spots(m).f("pos").near(0, 0, 2.5)));
            assertEquals(List.of("1", "2", "3", "4"), names(spots(m).f("pos").nearSphere(0, 0)));
            assertEquals(List.of("1", "2"), names(spots(m).f("pos").nearSphere(0, 0, 2.5 * degree)));
            assertEquals(List.of("2", "3"), names(spots(m).f("pos").nearSphere(0, 0, 1.5 * degree, 3.5 * degree)));
            assertEquals(List.of("2", "3"), names(spots(m).f("loc").nearSpere(new Point(0.0, 0.0), 150_000, 350_000)));
            assertEquals(List.of("2", "3"), names(spots(m).f("loc").near(new Point(0.0, 0.0), 150_000, 350_000)));
            assertEquals(List.of("2", "3"), sorted(spots(m).f("pos").box(-1, 1.5, 1, 3.5)));
            assertEquals(List.of("2", "3"), sorted(spots(m).f("pos").geoWithinBox(-1.0, 1.5, 1.0, 3.5)));
            assertEquals(List.of("1", "2"), sorted(spots(m).f("pos").center(0, 0, 2.5)));
            assertEquals(List.of("1", "2"), sorted(spots(m).f("pos").centerSphere(0, 0, 2.5 * degree)));
            assertEquals(List.of("2", "3"), sorted(spots(m).f("pos").polygon(-1, 1.5, 1, 1.5, 1, 3.5, -1, 3.5)));
            Polygon polygon = new Polygon();
            polygon.getCoordinates().add(Arrays.asList(new double[] {-1, 1.5}, new double[] {1, 1.5}, new double[] {1, 3.5},
                                         new double[] {-1, 3.5}, new double[] {-1, 1.5}));
            assertEquals(List.of("2", "3"), sorted(spots(m).f("loc").geoWithin(polygon)));
            assertEquals(List.of("2", "3"), sorted(spots(m).f("pos").polygon(polygon)));
        }
    }
}
