
package de.caluga.morphium.objectmapping;

import java.util.concurrent.atomic.AtomicBoolean;

public class AtomicBooleanMapper implements MorphiumTypeMapper<AtomicBoolean>{

    @Override
    public Object marshall(AtomicBoolean o) {
        return o.get();
    }

    @Override
    public AtomicBoolean unmarshall(Object d) {
        if (d == null) {
            return null;
        }

        // a value that is no boolean was false before, whatever it said (MOR-157)
        if (!(d instanceof Boolean b)) {
            throw new IllegalArgumentException("An AtomicBoolean cannot be read from " + d.getClass().getName() + " " + d + ": it is stored as a boolean");
        }

        return new AtomicBoolean(b);
    }




}
