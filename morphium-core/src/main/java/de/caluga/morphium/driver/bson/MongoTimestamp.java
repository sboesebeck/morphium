package de.caluga.morphium.driver.bson;


/**
 * The BSON timestamp (type 0x11): a 64 bit value with the seconds since the epoch in the upper half and an increment in the lower half, both unsigned. The server
 * orders and types it apart from a number and from a date. A client reads it as this class; a typed {@code long} target gets {@link #getValue()}, a {@code Date}
 * target gets {@link #getEpochMillis()}.
 */
public class MongoTimestamp implements Comparable<MongoTimestamp> {
    private final long value;

    public MongoTimestamp() {
        this.value = 0L;
    }

    public MongoTimestamp(long value) {
        this.value = value;
    }

    public MongoTimestamp(int seconds, int increment) {
        this.value = (long) seconds << 32 | (long) increment & 4294967295L;
    }

    public long getValue() {
        return this.value;
    }

    /**
     * The seconds as a signed int, negative from the year 2038 on: read them unsigned with {@code getTime() & 0xFFFFFFFFL}.
     */
    public int getTime() {
        return (int) (this.value >> 32);
    }

    /** @return the unsigned seconds as milliseconds since the epoch; the increment is not part of it */
    public long getEpochMillis() {
        return (this.value >>> 32) * 1000L;
    }

    public int getInc() {
        return (int) this.value;
    }

    public String toString() {
        return "Timestamp{value=" + this.getValue() + ", seconds=" + this.getTime() + ", inc=" + this.getInc() + '}';
    }

    @Override
    public int compareTo(MongoTimestamp ts) {
        return Long.compareUnsigned(this.value, ts.value);
    }

    public boolean equals(Object o) {
        if (this == o) {
            return true;
        } else if (o != null && this.getClass() == o.getClass()) {
            MongoTimestamp timestamp = (MongoTimestamp) o;
            return this.value == timestamp.value;
        } else {
            return false;
        }
    }

    public int hashCode() {
        return (int) (this.value ^ this.value >>> 32);
    }
}
