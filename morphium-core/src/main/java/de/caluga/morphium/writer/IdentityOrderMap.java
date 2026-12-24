package de.caluga.morphium.writer;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A map for the listener calls of a list: keys are told apart by identity, not by equals, and
 * the iteration order is the order of first occurrence in the list. Used by the buffered and by the
 * direct writer.
 */
final class IdentityOrderMap<V> extends AbstractMap<Object, V> {
    private final Map<Object, V> values = new IdentityHashMap<>();
    private final List<Object> order = new ArrayList<>();

    @Override
    public V put(Object key, V value) {
        boolean seen = values.containsKey(key);
        V old = values.put(key, value);
        if (!seen) {
            order.add(key);
        }
        return old;
    }

    @Override
    public V get(Object key) {
        return values.get(key);
    }

    @Override
    public boolean containsKey(Object key) {
        return values.containsKey(key);
    }

    @Override
    public V remove(Object key) {
        if (!values.containsKey(key)) {
            return null;
        }
        V old = values.remove(key);
        for (int i = 0; i < order.size(); i++) {
            if (order.get(i) == key) {
                order.remove(i);
                break;
            }
        }
        return old;
    }

    @Override
    public int size() {
        return order.size();
    }

    @Override
    public Set<Entry<Object, V>> entrySet() {
        return new AbstractSet<>() {
            @Override
            public Iterator<Entry<Object, V>> iterator() {
                Iterator<Object> it = order.iterator();
                return new Iterator<>() {
                    @Override
                    public boolean hasNext() {
                        return it.hasNext();
                    }

                    @Override
                    public Entry<Object, V> next() {
                        Object key = it.next();
                        return new SimpleEntry<>(key, values.get(key));
                    }
                };
            }

            @Override
            public int size() {
                return order.size();
            }
        };
    }
}
