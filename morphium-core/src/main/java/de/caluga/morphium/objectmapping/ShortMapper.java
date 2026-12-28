package de.caluga.morphium.objectmapping;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.util.Base64;
import java.util.Map;

/**
 * A {@code short} or {@code Short} is a number in the database, like an int: as a field (MOR-084) and as a member of a list, a set, an array or a map (MOR-173). Without
 * this mapper it was written as a Base64 Java-serialization blob ({@code {_b64data: ...}}), which cannot be compared, sorted or incremented by the database. Documents that
 * were written that way are still read: the blob is decoded, and only a {@code Short} may come out of it.
 */
public class ShortMapper implements MorphiumTypeMapper<Short> {

    /**
     * Lets a {@code Short} through and nothing else. The limits come first and reject whatever exceeds them, before an object or an array is created; the class patterns alone
     * would leave an array of a primitive type undecided, and an undecided array is allocated with the length the stream declares. The blob of a {@code Short} has 77 bytes and
     * reaches a depth of 2 and 2 references (the class and its superclass {@code Number}), so the depth is the smallest that reads it. Since MOR-173 the mapper also reads the blob in a container without a declared type, so any document can bring one.
     */
    private static final ObjectInputFilter ONLY_SHORT = ObjectInputFilter.Config.createFilter("maxarray=0;maxdepth=2;maxrefs=8;maxbytes=256;java.lang.Short;java.lang.Number;!*");

    @Override
    public Object marshall(Short o) {
        return o.intValue();
    }

    @Override
    public Short unmarshall(Object d) {
        if (d instanceof MongoTimestamp ts) {
            d = ts.getValue();
        }

        if (d == null) {
            return null;
        }

        if (d instanceof Number n) {
            double value = n.doubleValue();

            // another writer may have stored a number that does not fit: refuse it instead of wrapping around
            if (value < Short.MIN_VALUE || value > Short.MAX_VALUE || value != Math.rint(value)) {
                throw new IllegalArgumentException("The number " + n + " is no short");
            }

            return n.shortValue();
        }

        if (d instanceof Map<?, ?> m) {
            Object blob = m.get("_b64data") != null ? m.get("_b64data") : m.get("b64Data");

            if (blob instanceof String s) {
                try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(Base64.getMimeDecoder().decode(s)))) {
                    in.setObjectInputFilter(ONLY_SHORT);

                    if (in.readObject() instanceof Short sh) {
                        return sh;
                    }
                } catch (IOException | ClassNotFoundException e) {
                    throw new IllegalArgumentException("A short cannot be read from the stored value: " + e.getMessage(), e);
                }
            }
        }

        throw new IllegalArgumentException("A short cannot be read from " + d.getClass().getName());
    }
}
