package de.caluga.test.mongo.suite.inmem;

import de.caluga.morphium.objectmapping.AtomicBooleanMapper;
import de.caluga.morphium.objectmapping.BsonGeoMapper;
import de.caluga.morphium.query.geospatial.Point;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-157: {@code complexQueryOne(Map)} ended in a NullPointerException, and two mappers answered silently for a value they cannot read. (The asynchronous aggregation
 * is in {@code AsyncAggregationFailureTest}: it needs a wire driver.)
 */
@Tag("inmemory")
public class SwallowedFailuresTest extends MorphiumInMemTestBase {

    @Test
    public void complexQueryOneWithoutASortIsAnswered() {
        createUncachedObjects(3);

        UncachedObject one = morphium.createQueryFor(UncachedObject.class).complexQueryOne(Map.of("counter", 2));
        assertNotNull(one);
        assertEquals(2, one.getCounter());
        assertNull(morphium.createQueryFor(UncachedObject.class).complexQueryOne(Map.of("counter", 99)));
    }

    @Test
    public void anAtomicBooleanIsReadFromABooleanOnly() {
        AtomicBooleanMapper mapper = new AtomicBooleanMapper();

        assertTrue(mapper.unmarshall(true).get());
        assertFalse(mapper.unmarshall(false).get());
        assertNull(mapper.unmarshall(null));

        // these were false, whatever they said
        for (Object notABoolean : new Object[]{"true", 1, 1L, Map.of("v", true)}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(notABoolean), String.valueOf(notABoolean));
            assertTrue(e.getMessage().contains("AtomicBoolean"), e.getMessage());
        }
    }

    @Test
    public void aGeoValueIsReadFromAGeoJsonDocumentOnly() {
        BsonGeoMapper mapper = new BsonGeoMapper();
        Point p = new Point();
        p.setCoordinates(List.of(1.0, 2.0));

        assertEquals(List.of(1.0, 2.0), ((Point) mapper.unmarshall(mapper.marshall(p))).getCoordinates());
        assertNull(mapper.unmarshall(null));

        // a string, a document without a type and a type that is none: null or a NullPointerException before
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall("Point(1 2)"));
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(Map.of("coordinates", List.of(1.0, 2.0))));
        IllegalArgumentException unknown = assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(Map.of("type", "Circle", "coordinates", List.of(1.0, 2.0))));
        // the type is a value of the document, no message repeats it (MOR-186)
        assertEquals("Unsupported geo type", unknown.getMessage());
    }
}
