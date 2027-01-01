package de.caluga.poppydb.election;

/**
 * How far a member's data reaches (#713): {@code sequence} in the change stream numbering of the leader
 * {@code leaderAddress}, followed (or held) under the election term {@code leaderTerm}. Change stream
 * sequences are local to a primary, so two positions are comparable only if address AND term are equal.
 * {@code null} stands for "no position".
 */
public record LogPosition(String leaderAddress, long leaderTerm, long sequence) {

    /** Whether both positions use the same numbering. */
    public boolean comparableWith(LogPosition other) {
        return other != null && leaderTerm == other.leaderTerm && leaderAddress.equals(other.leaderAddress);
    }

    /** Whether this is surely older data than {@code other}: comparable and a lower sequence. */
    public boolean isOlderThan(LogPosition other) {
        return comparableWith(other) && sequence < other.sequence;
    }
}
