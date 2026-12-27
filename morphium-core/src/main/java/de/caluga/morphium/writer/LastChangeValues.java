package de.caluga.morphium.writer;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.LastChange;

import java.lang.reflect.Field;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The values the {@code @LastChange} fields of a type get with one update, shared by the direct and the buffered writer (#583). Create it in the calling thread: the
 * auto value switch is a thread local, and a writer may run the update later on another thread.
 */
final class LastChangeValues {

    /** {@code value} has the type of the field, {@code stored} is the form the mapper writes for it */
    private record Entry(Field field, String storedName, Object value, Object stored) {
    }

    private final boolean enabled;
    private final List<Entry> entries = new ArrayList<>();

    private LastChangeValues(boolean enabled) {
        this.enabled = enabled;
    }

    static LastChangeValues of(Morphium morphium, Class<?> cls) {
        LastChangeValues ret = new LastChangeValues(morphium.isAutoValuesEnabledForThread());

        if (!ret.enabled) {
            return ret;
        }

        long now = System.currentTimeMillis();

        for (String name : morphium.getARHelper().getFields(cls, LastChange.class)) {
            Field field = morphium.getARHelper().getField(cls, name);
            Object value = timestamp(field, now);
            ret.entries.add(new Entry(field, morphium.getARHelper().getMongoFieldName(cls, field.getName()), value, morphium.getMapper().marshallUpdateValue(value)));
        }

        return ret;
    }

    /** whether the auto values were switched on for the calling thread */
    boolean autoValuesEnabled() {
        return enabled;
    }

    /**
     * Adds the values to the {@code $set} of an update. A field that the update names itself, in any operator and by its stored or its Java name, is left to the caller:
     * the server rejects two operators on one path.
     *
     * @param update the update document with its operators, is changed
     */
    @SuppressWarnings("unchecked")
    void applyTo(Map<String, Object> update) {
        for (Entry e : entries) {
            if (names(update, e)) {
                continue;
            }

            ((Map<String, Object>) update.computeIfAbsent("$set", k -> new LinkedHashMap<String, Object>())).put(e.storedName(), e.stored());
        }
    }

    /** puts the values into the fields of a {@code $set} that was taken from an entity: the automatic value wins over the one of the entity, as with {@code store()} */
    void putInto(Map<String, Object> set) {
        for (Entry e : entries) {
            set.put(e.storedName(), e.stored());
        }
    }

    /** gives the entity the values that are written for it */
    void setOn(Object entity) {
        for (Entry e : entries) {
            try {
                e.field().set(entity, e.value());
            } catch (IllegalAccessException ex) {
                throw new IllegalStateException("Could not set " + e.field().getName(), ex);
            }
        }
    }

    private static boolean names(Map<String, Object> update, Entry e) {
        for (Map.Entry<String, Object> operator : update.entrySet()) {
            if (!(operator.getValue() instanceof Map<?, ?> fields)) {
                continue;
            }

            for (Map.Entry<?, ?> f : fields.entrySet()) {
                // $rename names a second field in its value
                if (isPath(f.getKey(), e) || operator.getKey().equals("$rename") && isPath(f.getValue(), e)) {
                    return true;
                }
            }
        }

        return false;
    }

    private static boolean isPath(Object path, Entry e) {
        String p = String.valueOf(path);
        int dot = p.indexOf('.');
        String first = dot < 0 ? p : p.substring(0, dot);
        return first.equals(e.storedName()) || first.equals(e.field().getName());
    }

    /** types and formats as {@code store()} and the update builder use them */
    private static Object timestamp(Field f, long now) {
        Class<?> t = f.getType();

        if (t.equals(long.class) || t.equals(Long.class)) {
            return now;
        }

        if (t.equals(Date.class)) {
            return new Date(now);
        }

        if (t.equals(LocalDateTime.class)) {
            return LocalDateTime.ofInstant(Instant.ofEpochMilli(now), ZoneId.systemDefault());
        }

        if (t.equals(Instant.class)) {
            return Instant.ofEpochMilli(now);
        }

        if (t.equals(String.class)) {
            return new SimpleDateFormat(f.getAnnotation(LastChange.class).dateFormat()).format(now);
        }

        throw new IllegalStateException("@LastChange on " + f.getDeclaringClass().getName() + "." + f.getName() + " has the type " + t.getName()
                                        + ", supported are long, Long, Date, LocalDateTime, Instant and String");
    }
}
