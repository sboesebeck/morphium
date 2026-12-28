package de.caluga.morphium.driver.inmem;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * GH-401: a sub-document as a hash key (index buckets, $group, distinct). Two documents are one value only with the same
 * keys in the same order, as on MongoDB; {@link LinkedHashMap#equals} does not look at the order.
 */
final class DocumentKey extends LinkedHashMap<String, Object> {
    private static final long serialVersionUID = 1L;

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (!(o instanceof Map<?, ?> other) || other.size() != size()) {
            return false;
        }

        Iterator<? extends Map.Entry<?, ?>> theirs = other.entrySet().iterator();

        for (Map.Entry<String, Object> mine : entrySet()) {
            Map.Entry<?, ?> their = theirs.next();

            if (!Objects.equals(mine.getKey(), their.getKey()) || !Objects.equals(mine.getValue(), their.getValue())) {
                return false;
            }
        }

        return true;
    }

    @Override
    public int hashCode() {
        int hash = 1;

        for (Map.Entry<String, Object> e : entrySet()) {
            hash = 31 * hash + Objects.hashCode(e.getKey());
            hash = 31 * hash + Objects.hashCode(e.getValue());
        }

        return hash;
    }
}
