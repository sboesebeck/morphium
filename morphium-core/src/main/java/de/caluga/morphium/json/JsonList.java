package de.caluga.morphium.json;

import java.util.ArrayList;

/** A parsed array: {@code toString()} is JSON. */
final class JsonList extends ArrayList<Object> {
    private static final long serialVersionUID = 1L;

    @Override
    public String toString() {
        return JsonText.of(this);
    }
}
