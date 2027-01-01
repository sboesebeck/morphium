package de.caluga.morphium.driver.inmem;

import java.util.Comparator;

/**
 * How two strings compare under a collation (GH-709). Built by {@link Collations#of}; whether ICU4J or {@code java.text.Collator}
 * stands behind it depends on the class path, so no type of either appears here. An ICU instance is shared between threads.
 */
public interface StringCollator extends Comparator<String> {

    @Override
    int compare(String a, String b);

    /** whether the collation holds the two strings for the same */
    default boolean equal(String a, String b) {
        return compare(a, b) == 0;
    }

    /** a key with {@code equals}/{@code hashCode} that are equal exactly for strings that are {@link #equal} */
    Object key(String s);
}
