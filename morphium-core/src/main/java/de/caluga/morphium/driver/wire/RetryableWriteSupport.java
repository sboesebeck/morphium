package de.caluga.morphium.driver.wire;

import java.util.Map;

/**
 * What the server behind a connection can do for a retryable write (#568), read from the hello of that connection.
 *
 * @param supported             whether a write may carry a session id and a transaction number
 * @param processId             PoppyDB only: its result ledger lives in the process, a repetition is only safe against the same one. null for mongod / mongos
 * @param sessionTimeoutMinutes the server's logicalSessionTimeoutMinutes
 */
public record RetryableWriteSupport(boolean supported, String processId, int sessionTimeoutMinutes) {

    public static final RetryableWriteSupport NONE = new RetryableWriteSupport(false, null, 0);

    /** mongod's default, used for a PoppyDB that does not name one */
    private static final int DEFAULT_SESSION_TIMEOUT_MINUTES = 30;

    /**
     * A PoppyDB is judged by what it advertises, its hello looks like that of a replica set either way. Anything else has to be a member of a
     * replica set or a mongos with logical sessions; a standalone mongod refuses transaction numbers.
     */
    public static RetryableWriteSupport of(HelloResult hello) {
        if (hello == null) {
            return NONE;
        }

        Integer timeout = hello.getLogicalSessionTimeoutMinutes();

        if (Boolean.TRUE.equals(hello.getPoppyDB())) {
            Map<String, Object> capabilities = hello.getPoppyCapabilities();

            if (capabilities != null && "primary-only".equals(capabilities.get("retryableWrites"))
                    && capabilities.get("processId") instanceof String processId && !processId.isEmpty()) {
                return new RetryableWriteSupport(true, processId, timeout != null ? timeout : DEFAULT_SESSION_TIMEOUT_MINUTES);
            }

            return NONE;
        }

        boolean clustered = hello.getSetName() != null || "isdbgrid".equals(hello.getMsg());
        return clustered && timeout != null ? new RetryableWriteSupport(true, null, timeout) : NONE;
    }
}
