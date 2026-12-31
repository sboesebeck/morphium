package de.caluga.morphium.objectmapping;

/**
 * A refusal of a stored value whose message does not contain the value (MOR-186). The read of an entity passes such a message on; the message of every other
 * exception may quote what it could not read and is dropped there.
 */
public final class ValueFreeRefusal extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public ValueFreeRefusal(String message) {
        super(message);
    }

    public ValueFreeRefusal(String message, Throwable cause) {
        super(message, cause);
    }
}
