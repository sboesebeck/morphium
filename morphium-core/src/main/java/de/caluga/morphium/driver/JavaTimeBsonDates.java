package de.caluga.morphium.driver;

import de.caluga.morphium.objectmapping.InstantMapper;
import de.caluga.morphium.objectmapping.LocalDateMapper;
import de.caluga.morphium.objectmapping.LocalDateTimeMapper;
import de.caluga.morphium.objectmapping.LocalTimeMapper;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Turns the {@code java.time} values inside a document that was built by hand (the query, update or document maps of a driver command) into BSON dates, the way the
 * mappers of {@code Instant}, {@code LocalDateTime}, {@code LocalDate} and {@code LocalTime} do when {@code useBsonDateForJavaTime} is set. It uses those mappers, so a value that
 * is written through a raw command and the same value written by {@code store()} or the update builder are the same value: the precision of a BSON date (milliseconds, the
 * rest is cut off exactly like in the mapper), the time zone (UTC) and the range (a value outside of it is refused by {@link java.util.Date#from}) are theirs.
 * <p>
 * Nothing is changed in place: a map or list that holds such a value is copied, one that does not is returned as it is. A {@code java.util.Date} is a BSON date already and stays.
 */
public final class JavaTimeBsonDates {
    private static final InstantMapper INSTANT = new InstantMapper(() -> true);
    private static final LocalDateTimeMapper LOCAL_DATE_TIME = new LocalDateTimeMapper(() -> true);
    private static final LocalDateMapper LOCAL_DATE = new LocalDateMapper(() -> true);
    private static final LocalTimeMapper LOCAL_TIME = new LocalTimeMapper(() -> true);

    private JavaTimeBsonDates() {
    }

    /**
     * @param value a value, or a (nested) map, list, set or array of them
     * @return the value with every java.time value as a {@link java.util.Date}; the same object if there was none
     */
    @SuppressWarnings("unchecked")
    public static Object normalize(Object value) {
        if (value == null) {
            return null;
        }

        if (value instanceof Instant i) {
            return INSTANT.marshall(i);
        }

        if (value instanceof LocalDateTime t) {
            return LOCAL_DATE_TIME.marshall(t);
        }

        if (value instanceof LocalDate d) {
            return LOCAL_DATE.marshall(d);
        }

        if (value instanceof LocalTime t) {
            return LOCAL_TIME.marshall(t);
        }

        if (value instanceof Map<?, ?> m) {
            @SuppressWarnings("rawtypes") Map copy = null;

            for (Map.Entry<?, ?> e : m.entrySet()) {
                Object n = normalize(e.getValue());

                if (n != e.getValue()) {
                    if (copy == null) {
                        copy = m instanceof Doc ? new Doc((Map<String, Object>) m) : new LinkedHashMap<>(m);
                    }

                    copy.put(e.getKey(), n);
                }
            }

            return copy == null ? value : copy;
        }

        if (value instanceof List<?> l) {
            List<Object> copy = null;

            for (int i = 0; i < l.size(); i++) {
                Object n = normalize(l.get(i));

                if (n != l.get(i)) {
                    if (copy == null) {
                        copy = new ArrayList<>(l);
                    }

                    copy.set(i, n);
                }
            }

            return copy == null ? value : copy;
        }

        if (value instanceof Set<?> s) {
            boolean changed = false;
            Set<Object> copy = new LinkedHashSet<>();

            for (Object o : s) {
                Object n = normalize(o);
                changed |= n != o;
                copy.add(n);
            }

            return changed ? copy : value;
        }

        if (value instanceof Object[] a) {
            Object[] copy = null;

            for (int i = 0; i < a.length; i++) {
                Object n = normalize(a[i]);

                if (n != a[i]) {
                    if (copy == null) {
                        copy = a.clone();
                    }

                    copy[i] = n;
                }
            }

            return copy == null ? value : copy;
        }

        return value;
    }
}
