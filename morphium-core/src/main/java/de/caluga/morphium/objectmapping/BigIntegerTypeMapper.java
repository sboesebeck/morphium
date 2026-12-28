package de.caluga.morphium.objectmapping;/**
 * Created by stephan on 18.09.15.
 */


import de.caluga.morphium.driver.bson.MongoTimestamp;
import java.math.BigInteger;
import java.util.HashMap;
import java.util.Map;

/**
 * custom type mapper for BigIntegers
 **/
@SuppressWarnings({"unused", "rawtypes"})
public class BigIntegerTypeMapper implements MorphiumTypeMapper<BigInteger> {
    @Override
    public Object marshall(BigInteger o) {
        //        DBObject ret=new BasicDBObject();
        Map<String, Object> obj = new HashMap<>();
        obj.put("type", "biginteger");
        obj.put("value", o.toString(16));
        return obj;
    }

    @Override
    public BigInteger unmarshall(Object d) {
        if (d == null) {
            return null;
        }
        if (d instanceof MongoTimestamp ts) {
            return BigInteger.valueOf(ts.getValue());
        }
        if (d instanceof Number n) {
            // #589: a number another writer stored is that number, not its digits read as hexadecimal
            return NumberRead.toBigInteger(n);
        }
        // the own form of Morphium, and the String that 2.2 to 3.x wrote: both hexadecimal
        if (d instanceof Map) {
            return new BigInteger(((Map) d).get("value").toString(), 16);
        }
        return new BigInteger(d.toString(), 16);
    }

}
