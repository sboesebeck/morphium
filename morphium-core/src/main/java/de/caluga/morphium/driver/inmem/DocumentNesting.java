package de.caluga.morphium.driver.inmem;

import java.lang.reflect.Array;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Map;

import de.caluga.morphium.driver.bson.MongoJSScript;

/**
 * How deep a document is nested, counted like mongod does for stored documents: every element counts, a top level field has depth 1. The walk is
 * iterative, it is used to protect the recursive code that reads a document later.
 */
final class DocumentNesting {

    private record Pending(Object container, int depth) {
    }

    private DocumentNesting() {
    }

    /** true as soon as one element is deeper than the limit; also ends for a document that contains itself */
    static boolean deeperThan(Object document, int limit) {
        return walk(document, limit) > limit;
    }

    /** depth of the deepest element; the document must not contain itself */
    static int depth(Object document) {
        return walk(document, Integer.MAX_VALUE - 1);
    }

    /** depth of the deepest element, or of the first one found that is deeper than stopAbove */
    private static int walk(Object document, int stopAbove) {
        ArrayDeque<Pending> pending = new ArrayDeque<>();
        Pending next = new Pending(document, 1);
        int deepest = 0;

        while (next != null) {
            Object container = next.container();
            // the depth of the elements of this container
            int depth = next.depth();
            boolean hasElements = false;

            if (container instanceof Map<?, ?> map) {
                for (Object value : map.values()) {
                    hasElements = true;
                    push(pending, value, depth + 1);
                }
            } else if (container instanceof Collection<?> collection) {
                for (Object value : collection) {
                    hasElements = true;
                    push(pending, value, depth + 1);
                }
            } else if (container instanceof Object[] array) {
                for (Object value : array) {
                    hasElements = true;
                    push(pending, value, depth + 1);
                }
            } else if (container != null && container.getClass().isArray() && !(container instanceof byte[])) {
                hasElements = Array.getLength(container) > 0;
            }

            if (hasElements && depth > deepest) {
                deepest = depth;

                if (deepest > stopAbove) {
                    return deepest;
                }
            }

            next = pending.pollLast();
        }

        return deepest;
    }

    private static void push(ArrayDeque<Pending> pending, Object value, int depth) {
        if (value instanceof Map || value instanceof Collection) {
            pending.add(new Pending(value, depth));
        } else if (value instanceof MongoJSScript script) {
            // code with scope: the wrapper and the scope, as the decoder counts it
            if (script.getContext() != null) {
                pending.add(new Pending(Map.of("$scope", script.getContext()), depth));
            }
        } else if (value != null && value.getClass().isArray() && !(value instanceof byte[])) {
            pending.add(new Pending(value, depth));
        }
    }
}
