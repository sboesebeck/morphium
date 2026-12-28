package de.caluga.morphium.objectmapping;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import java.sql.Timestamp;

public class TimestampMapper implements MorphiumTypeMapper<Timestamp> {

    @Override
    public Object marshall(Timestamp o) {
        return o.getTime();
    }

    @Override
    public Timestamp unmarshall(Object d) {
        if (d == null) {
            return null;
        }

        if (d instanceof MongoTimestamp ts) {
            return new Timestamp(ts.getEpochMillis());
        }

        return new Timestamp(NumberRead.timestamp((Number) d));
    }

}
