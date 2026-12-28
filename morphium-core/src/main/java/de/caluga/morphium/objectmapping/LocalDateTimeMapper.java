
package de.caluga.morphium.objectmapping;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.Map;
import java.util.function.BooleanSupplier;
import de.caluga.morphium.driver.Doc;

public class LocalDateTimeMapper implements MorphiumTypeMapper<LocalDateTime>{

    private final BooleanSupplier useBsonDateSupplier;

    /** Default constructor: uses the legacy Morphium Map{sec, n} format. */
    public LocalDateTimeMapper() {
        this(() -> false);
    }

    /**
     * @param useBsonDate when {@code true}, marshalls LocalDateTime as a BSON Date
     *                    ({@link java.util.Date}) which is compatible with native MongoDB
     *                    date operations (sort, range queries, mongosh ISODate).
     *                    When {@code false}, uses the legacy Morphium Map{sec, n} format.
     *                    Fixed for the lifetime of this mapper instance -- for a mapper that
     *                    follows a runtime-changeable setting, use
     *                    {@link #LocalDateTimeMapper(BooleanSupplier)} instead (this is what
     *                    {@code ObjectMapperImpl}'s standard registration uses, backed by
     *                    {@code ObjectMappingSettings#isUseBsonDateForJavaTime()}).
     */
    public LocalDateTimeMapper(boolean useBsonDate) {
        this(() -> useBsonDate);
    }

    /**
     * @param useBsonDateSupplier queried fresh on every {@link #marshall(LocalDateTime)} call
     *                            (not cached), so the effective value can change at runtime --
     *                            e.g. via {@code ObjectMappingSettings#setUseBsonDateForJavaTime}
     *                            after this mapper has already been constructed and registered.
     */
    public LocalDateTimeMapper(BooleanSupplier useBsonDateSupplier) {
        this.useBsonDateSupplier = useBsonDateSupplier;
    }

    @Override
    public Object marshall(LocalDateTime o) {
        if (useBsonDateSupplier.getAsBoolean()) {
            return Date.from(o.toInstant(ZoneOffset.UTC));
        }
        return Doc.of("sec",o.toEpochSecond(ZoneOffset.UTC),"n",o.getNano());
    }

    @Override
    public LocalDateTime unmarshall(Object d) {
        if (d == null) return null;
        if (d instanceof MongoTimestamp ts) {
            return LocalDateTime.ofEpochSecond(ts.getEpochMillis() / 1000, 0, ZoneOffset.UTC);
        }
        // BSON Date format: written by Morphia, or Morphium when useBsonDate=true
        if (d instanceof Date) {
            return ((Date) d).toInstant().atZone(ZoneOffset.UTC).toLocalDateTime();
        }
        // Legacy Morphium format: Map{"sec": epochSeconds, "n": nanos}
        // read through Number: a map written by mongosh or with a Java int literal holds an int32 or a double (MOR-134)
        return LocalDateTime.ofEpochSecond(NumberRead.toLong(NumberRead.number(((Map)d).get("sec"))), NumberRead.toInt(NumberRead.number(((Map)d).get("n"))), ZoneOffset.UTC);
    }
}
