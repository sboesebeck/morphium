package de.caluga.morphium.objectmapping;

public class ByteMapper implements MorphiumTypeMapper<Byte>{

    @Override
    public Object marshall(Byte o) {
        return o.byteValue();
    }

    @Override
    public Byte unmarshall(Object d) {
        if (d==null) return null;
        // the decoder delivers an Integer for the int32 that is stored (#589)
        return NumberRead.toByte(NumberRead.number(d));
    }



}
