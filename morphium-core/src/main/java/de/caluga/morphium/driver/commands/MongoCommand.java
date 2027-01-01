package de.caluga.morphium.driver.commands;

import de.caluga.morphium.MorphiumException;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.JavaTimeBsonDates;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.ReadPreferenceType;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("unchecked")
public abstract class MongoCommand<T extends MongoCommand> {
    @Transient
    private static AnnotationAndReflectionHelper an = new AnnotationAndReflectionHelper(false);
    // Cached logger per concrete class — avoids getLog() per field in fromMap()
    @Transient
    private transient Logger log;
    private String $db;
    private String coll;

    private String comment;

    private Map<String, Object> metaData;

    @Transient
    private MongoConnection connection;
    /**
     * The read preference this command was created for. Excluded from the generic field
     * serialization in {@link #asMap()} (by name) - it is sent as {@code $readPreference}.
     */
    @Transient
    private ReadPreference readPreference;

    public MongoCommand(MongoConnection c) {
        connection = c;
    }

    /**
     * @return the read preference this command is sent with, {@code null} if none was set
     */
    public ReadPreference getReadPreference() {
        return readPreference;
    }

    /**
     * Sets the read preference this command is sent with. A mongos routes reads by the
     * {@code $readPreference} of the command, so this is what makes a read preference effective on
     * a sharded cluster. Takes precedence over the read preference of the connection.
     *
     * @param readPreference the read preference, {@code null} to fall back to the connection's
     * @return the command itself
     */
    public T setReadPreference(ReadPreference readPreference) {
        this.readPreference = readPreference;
        return (T) this;
    }

    private Logger getLog() {
        if (log == null) {
            log = LoggerFactory.getLogger(this.getClass());
        }
        return log;
    }

    public void releaseConnection() {
        if (getConnection() == null) return;

        if (getConnection().getDriver() == null) return;

        getConnection().getDriver().releaseConnection(connection);
        connection = null;
    }


    /**
     * Returns the connection associated with this command.
     * @return the connection
     */
    public MongoConnection getConnection() {
        return connection;
    }

    /**
     * Sets the connection for this command.
     * @param connection the connection to set
     * @return the command itself
     */
    public MongoCommand<T> setConnection(MongoConnection connection) {
        this.connection = connection;
        return this;
    }

    /**
     * Returns the database name for this command.
     * @return the database
     */
    public String getDb() {
        return $db;
    }

    /**
     * Returns meta data set by the driver, containing information about
     * total runtime (duration), host used (server),
     * and other meta information about the execution of this command.
     *
     * @return the meta data map
     */
    public Map<String, Object> getMetaData() {
        return metaData;
    }

    public MongoCommand<T> setMetaData(Map<String, Object> metaData) {
        this.metaData = metaData;
        return this;
    }

    public MongoCommand<T> setMetaData(String key, Object value) {
        if (metaData == null) metaData = new HashMap<>();

        metaData.put(key, value);
        return this;
    }

    /**
     * Sets the database name for this command.
     * @param db the database to set
     * @return the command itself
     */
    public T setDb(String db) {
        this.$db = db;
        return (T) this;
    }

    /**
     * Returns the collection name for this command.
     * @return the collection
     */
    public String getColl() {
        return coll;
    }

    /**
     * Sets the collection name for this command.
     * @param coll the collection to set
     * @return the command itself
     */
    public T setColl(String coll) {
        this.coll = coll;
        return (T) this;
    }

    /**
     * Returns the comment for this command.
     * @return the comment
     */
    public String getComment() {
        return comment;
    }

    /**
     * Sets the comment for this command.
     * @param c the comment to set
     * @return the command itself
     */
    public T setComment(String c) {
        comment = c;
        return (T) this;
    }


    /** Validates mongod's int32 range for maxTimeMS before any narrowing cast. */
    public static int validateMaxTimeMs(Object value) {
        if (!(value instanceof Number num)) {
            throw new IllegalArgumentException("BSON field 'maxTimeMS' value must be a number");
        }
        long v = num.longValue();
        if (v < 0) {
            throw new IllegalArgumentException("BSON field 'maxTimeMS' value must be >= 0, got " + v);
        }
        if (v > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("BSON field 'maxTimeMS' value must be <= 2147483647, got " + v);
        }
        return (int) v;
    }

    /**
     * Populates this command from the given map representation.
     * @param m map representation
     * @return the command itself
     */
    public T fromMap(Map<String, Object> m) {
        setColl("" + m.get(getCommandName()));
        getLog().debug("fromMap for {}: map keys = {}", this.getClass().getSimpleName(), m.keySet());

        for (Field f : an.getAllFields(this.getClass())) {
            if (Modifier.isStatic(f.getModifiers())) {
                continue;
            }

            if (f.isAnnotationPresent(Transient.class)) continue;

            if (f.getName().equals("metaData")) continue;

            if (f.getName().equals("readPreference")) continue;

            if (f.getName().equals("connection")) continue;

            if (f.getName().equals("coll")) continue;

            if (DriverTailableIterationCallback.class.isAssignableFrom(f.getType())) continue;

            if (AsyncOperationCallback.class.isAssignableFrom(f.getType())) continue;

            String n = f.getName();

            //TODO: find better solution
            if (n.equals("newFlag")) n = "new";

            f.setAccessible(true);

            try {
                Object v = m.get(n);

                if (v == null) continue;

                if ("maxTimeMS".equals(n) && v instanceof Number num) {
                    v = validateMaxTimeMs(num);
                }

                Class targetType = f.getType();

                if (targetType.isEnum()) {
                    Enum en = Enum.valueOf((Class<Enum>) f.getType(), v.toString());
                    v = en;
                }

                if (v != null) {
                    try {
                        if (f.getType().equals(UUID.class)) {
                            // Handle UUID values that might be actual UUIDs or Maps containing id
                            if (v instanceof UUID) {
                                f.set(this, v);
                            } else if (v instanceof Map) {
                                f.set(this, ((Map)v).get("id"));
                            } else if (v instanceof String) {
                                f.set(this, UUID.fromString((String) v));
                            } else {
                                getLog().warn(
                                    "Unexpected type for UUID field {}: {}", n, v.getClass());
                            }
                        } else {
                            getLog().debug("Setting field {} (type {}) to value of type {}",
                                n, f.getType().getSimpleName(), v.getClass().getSimpleName());
                            f.set(this, v);
                        }
                    } catch (ClassCastException | IllegalArgumentException cce) {
                        getLog().error(
                            "Type mismatch setting field {} (type {}) with value {} (type {})",
                            n, f.getType().getName(), v, v.getClass().getName(), cce);
                        throw cce;
                    }
                }
            } catch (IllegalAccessException e) {
                getLog().error("Illegal access", e);
            }
        }

        return (T) this;
    }

    /**
     * Returns a map representation of this command.
     * @return map representation
     */
    public Map<String, Object> asMap() {
        Object o;
        // a java.time value in a map that was built by hand is sent the way the mapper writes it (see JavaTimeBsonDates); the maps of the caller stay as they are
        boolean javaTimeAsBsonDate = connection != null && connection.getDriver() != null && connection.getDriver().isJavaTimeAsBsonDate();
        Doc map = new Doc();
        map.put(getCommandName(), getColl());

        for (Field f : an.getAllFields(this.getClass())) {
            if (Modifier.isStatic(f.getModifiers())) {
                continue;
            }

            if (f.isAnnotationPresent(Transient.class)) continue;

            if (f.getName().equals("metaData")) continue;

            if (f.getName().equals("readPreference")) continue;

            if (f.getName().equals("connection")) continue;

            if (f.getName().equals("coll")) continue;

            if (DriverTailableIterationCallback.class.isAssignableFrom(f.getType())) continue;

            if (AsyncOperationCallback.class.isAssignableFrom(f.getType())) continue;

            f.setAccessible(true);

            try {
                Object v = f.get(this);

                if (v instanceof Enum) {
                    v = v.toString();
                }

                if (javaTimeAsBsonDate) {
                    v = JavaTimeBsonDates.normalize(v);
                }

                String n = f.getName();

                //TODO: find better solution
                if (n.equals("newFlag")) n = "new";

                if (v != null)
                    map.put(n, v);
            } catch (IllegalAccessException e) {
                getLog().error("Illegal access", e);
            }
        }

        map.put("$readPreference", readPreferenceAsDoc());
        return map;
    }

    /**
     * The {@code $readPreference} this command is sent with: the one set on the command, else the
     * one the connection was handed out for, else the {@code primaryPreferred} morphium has always
     * sent. A mongos routes reads by this field; a mongod uses it for its secondaryOk decision, so a
     * secondary rejects {@code mode: "primary"} with 13435.
     *
     * @return the read preference as it goes over the wire, never {@code null}
     */
    private Doc readPreferenceAsDoc() {
        ReadPreference rp = readPreference;

        if (rp == null && connection != null) {
            rp = connection.getEffectiveReadPreference();
        }

        if (rp == null || rp.getType() == null) {
            return Doc.of("mode", ReadPreferenceType.PRIMARY_PREFERRED.getMode());
        }

        Doc ret = Doc.of("mode", rp.getType().getMode());

        // "Only empty tags are allowed with primary mode" - ReadPreference.addTag() has no type
        // check, and primary() plus a tag was harmless while nothing was sent, so keep it harmless
        if (rp.getType() != ReadPreferenceType.PRIMARY && rp.getTagSet() != null && !rp.getTagSet().isEmpty()) {
            // the wire protocol expects a list of tag documents, ordered by preference
            ret.put("tags", List.of(rp.getTagSet()));
        }

        return ret;
    }

    public void clear() {
        for (Field f : an.getAllFields(this.getClass())) {
            if (Modifier.isStatic(f.getModifiers())) {
                continue;
            }

            if (f.getType().equals(MongoConnection.class)) {
                continue;
            }

            f.setAccessible(true);

            try {
                if (f.getType().isPrimitive()) {
                    if (f.getType().equals(boolean.class)) {
                        f.set(this, false);
                    } else if (f.getType().equals(int.class)) {
                        f.set(this, 0);
                    } else if (f.getType().equals(long.class)) {
                        f.set(this, 0L);
                    } else if (f.getType().equals(float.class)) {
                        f.set(this, 0.0f);
                    } else if (f.getType().equals(double.class)) {
                        f.set(this, 0.0d);
                    }
                } else {
                    f.set(this, null);
                }
            } catch (IllegalAccessException e) {
                throw new MorphiumException(e);
            }
        }

        readPreference = null;
    }

    /**
     * Replaces the {@code java.time} values in the maps and lists of this command by BSON dates, see {@link JavaTimeBsonDates}. The wire driver does it while it builds
     * {@link #asMap()}; a driver that reads the fields of the command (the InMemoryDriver) calls this before it runs it. The maps the caller handed in are not changed, the
     * fields get a copy. Safe to call twice.
     */
    public void applyJavaTimeAsBsonDate() {
        for (Field f : valueFields()) {
            Object v;

            try {
                v = f.get(this);
            } catch (IllegalAccessException e) {
                getLog().error("Cannot normalise java.time values of " + f.getName(), e);
                continue;
            }

            // a value outside of the range of a date is refused by the mapper (Date.from): that exception is the answer, as in asMap()
            Object n = JavaTimeBsonDates.normalize(v);

            try {
                if (n != v) {
                    f.set(this, n);
                }
            } catch (IllegalAccessException | IllegalArgumentException e) {
                getLog().error("Cannot normalise java.time values of " + f.getName(), e);
            }
        }
    }

    /** the value fields of a command class, see {@link #valueFields()} */
    @Transient
    private static final java.util.concurrent.ConcurrentHashMap<Class<?>, Field[]> VALUE_FIELDS = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * The fields of this command that carry what the caller supplies as documents: every field of the type Map, Collection, Object or array that {@link #asMap()} sends.
     * {@link #applyJavaTimeAsBsonDate()} and {@link #transformValues(java.util.function.UnaryOperator)} walk the same fields.
     */
    private Field[] valueFields() {
        return VALUE_FIELDS.computeIfAbsent(this.getClass(), cls -> {
            List<Field> ret = new java.util.ArrayList<>();

            for (Field f : an.getAllFields(cls)) {
                if (Modifier.isStatic(f.getModifiers()) || f.isAnnotationPresent(Transient.class)
                    || f.getName().equals("metaData") || f.getName().equals("readPreference") || f.getName().equals("connection")) {
                    continue;
                }

                if (!Map.class.isAssignableFrom(f.getType()) && !java.util.Collection.class.isAssignableFrom(f.getType()) && f.getType() != Object.class && !f.getType().isArray()) {
                    continue;
                }

                f.setAccessible(true);
                ret.add(f);
            }

            return ret.toArray(new Field[0]);
        });
    }

    /**
     * Sends the value of every field that carries documents of the caller (the fields {@link #applyJavaTimeAsBsonDate()} walks: Map, Collection, Object and array fields that
     * {@link #asMap()} sends) through the given function and keeps the answer in the field. A driver that reads the fields of the command instead of sending
     * {@link #asMap()} uses it to give the command the form it would have after the wire: the InMemoryDriver sends every value through the encoder and the decoder (#336).
     * The maps the caller handed in are not changed as long as the function does not change them; the fields get what the function returns. An answer that the field cannot
     * hold (a List for an array field) is not kept. A {@code null} value is not sent to the function.
     *
     * @param fn the function; an exception it throws is passed on and leaves the fields that were not reached as they were
     */
    public void transformValues(java.util.function.UnaryOperator<Object> fn) {
        for (Field f : valueFields()) {
            try {
                Object v = f.get(this);

                if (v == null) {
                    continue;
                }

                Object n = fn.apply(v);

                if (n != v && n != null && f.getType().isInstance(n)) {
                    f.set(this, n);
                }
            } catch (IllegalAccessException e) {
                throw new MorphiumException(e);
            }
        }
    }

    /**
     * Returns the MongoDB command name (e.g. "find", "insert").
     * @return the command name
     */
    public abstract String getCommandName();

    /** where a command gets a new connection from when its own is closed */
    @FunctionalInterface
    protected interface ConnectionSource {
        MongoConnection borrow() throws MorphiumDriverException;
    }

    /**
     * The connection of this command; a closed one is replaced by one from {@code source}. The old one is
     * given back first: its borrowed counter has to go, and if no new one can be had, the command must not
     * keep a connection that the caller would give back a second time (#617, #661).
     */
    protected MongoConnection replaceClosedConnection(ConnectionSource source) throws MorphiumDriverException {
        MongoConnection con = getConnection();

        if (con != null && con.isConnected()) {
            return con;
        }

        releaseConnection();
        con = source.borrow();
        setConnection(con);
        return con;
    }

    /**
     * executes the command asynchronously. A write sent this way is not a retryable write (#568): it carries no transaction number and is not
     * sent again after a lost reply.
     *
     * @return message id
     * @throws MorphiumDriverException in case of error
     */
    public int executeAsync() throws MorphiumDriverException {
        MongoConnection con = getConnection();

        if (con == null) throw new IllegalArgumentException("you need to set the driver!");

        MorphiumDriver driver = con.getDriver();
        // admin commands have no collection
        String namespace = getColl() == null ? getDb() : getDb() + "." + getColl();
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(OpKind.ADMIN, RetryPolicy.forAdmin(driver),
                getCommandName() + " (" + namespace + ")", namespace,
                driver.isTransactionInProgress(), () -> {
            // If the connection was closed (e.g. corrupt stream), get a fresh one from the pool
            MongoConnection c = replaceClosedConnection(() -> driver.getPrimaryConnection(null));
            var result = c.sendCommand(this);
            setMetaData("duration", 0); //not waiting!
            setMetaData("server", c.getConnectedTo() + ":" + c.getConnectedToPort());
            return result;
        });
    }

}
