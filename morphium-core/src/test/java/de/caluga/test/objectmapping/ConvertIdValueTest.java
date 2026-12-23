package de.caluga.test.objectmapping;

import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.objectmapping.MorphiumObjectMapper;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * MOR-132: {@link MorphiumObjectMapper#convertIdValue(Object, Field)} is the one place for the rule of {@code Query.f(...)}: a String for a field declared as {@code MorphiumId} becomes
 * the id when it is one, a {@code MorphiumId} for a String field its String form, everything else is returned as it is. No database is involved.
 */
@Tag("core")
public class ConvertIdValueTest {

    static class Holder {
        MorphiumId owner;
        String ownerText;
        ObjectId legacyRef;
        Object anything;
        long number;
    }

    private static final String HEX = "64f0000000000000000000ab";

    private final MorphiumObjectMapper mapper = new ObjectMapperImpl();

    private static Field field(String name) throws Exception {
        return Holder.class.getDeclaredField(name);
    }

    @Test
    public void aNullValueAndANullFieldAreReturnedAsTheyAre() throws Exception {
        assertNull(mapper.convertIdValue(null, field("owner")));
        assertNull(mapper.convertIdValue(null, null));
        assertSame(HEX, mapper.convertIdValue(HEX, null));
        MorphiumId id = new MorphiumId(HEX);
        assertSame(id, mapper.convertIdValue(id, null));
    }

    @Test
    public void aStringForAMorphiumIdFieldBecomesTheId() throws Exception {
        assertEquals(new MorphiumId(HEX), mapper.convertIdValue(HEX, field("owner")));
        // upper case is the same id
        assertEquals(new MorphiumId(HEX), mapper.convertIdValue(HEX.toUpperCase(), field("owner")));
        // an id stays the id
        MorphiumId id = new MorphiumId(HEX);
        assertSame(id, mapper.convertIdValue(id, field("owner")));
    }

    @Test
    public void aMorphiumIdForAStringFieldBecomesItsStringForm() throws Exception {
        assertEquals(HEX, mapper.convertIdValue(new MorphiumId(HEX), field("ownerText")));
        // a String stays the String, also one that looks like an id
        assertSame(HEX, mapper.convertIdValue(HEX, field("ownerText")));
    }

    @Test
    public void aStringThatIsNoIdStaysTheString() throws Exception {
        // 24 characters that are not hex, a wrong length, the empty String: no exception
        for (String invalid : new String[] {"zzzzzzzzzzzzzzzzzzzzzzzz", "64f0", ""}) {
            assertSame(invalid, mapper.convertIdValue(invalid, field("owner")));
        }
    }

    @Test
    public void aFieldOfAnotherTypeIsNotTouched() throws Exception {
        MorphiumId id = new MorphiumId(HEX);

        // a field declared as ObjectId is not converted, as f().eq does not convert it
        assertSame(HEX, mapper.convertIdValue(HEX, field("legacyRef")));
        assertSame(id, mapper.convertIdValue(id, field("legacyRef")));
        assertSame(HEX, mapper.convertIdValue(HEX, field("anything")));
        assertSame(id, mapper.convertIdValue(id, field("anything")));
        assertSame(HEX, mapper.convertIdValue(HEX, field("number")));

        // a value of another type for an id field
        Integer number = 42;
        assertSame(number, mapper.convertIdValue(number, field("owner")));
        ObjectId objectId = new ObjectId(HEX);
        assertSame(objectId, mapper.convertIdValue(objectId, field("owner")));
        assertSame(objectId, mapper.convertIdValue(objectId, field("ownerText")));
    }
}
