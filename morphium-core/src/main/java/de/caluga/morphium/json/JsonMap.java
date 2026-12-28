package de.caluga.morphium.json;

import java.util.LinkedHashMap;

/** A parsed object: the keys in the order of the text, and {@code toString()} is JSON. */
final class JsonMap extends LinkedHashMap<String, Object> {
    private static final long serialVersionUID = 1L;

    @Override
    public String toString() {
        return JsonText.of(this);
    }
}
