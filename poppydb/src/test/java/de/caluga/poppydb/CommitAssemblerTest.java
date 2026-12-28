package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;

/** #599 */
public class CommitAssemblerTest {

    private static Map<String, Object> event(int seq, String commit, int index, int count) {
        return Doc.of("_id", seq, "poppyTxn", Doc.of("id", commit, "index", index, "count", count));
    }

    @Test
    public void aCommitIsHandedOnWhenItIsComplete() throws Exception {
        var assembler = new CommitAssembler(false);
        Map<String, Object> plain = Doc.of("_id", 1);
        assertSame(plain, assembler.accept(plain));
        assertNull(assembler.accept(event(2, "a", 0, 3)));
        assertNull(assembler.accept(event(3, "a", 1, 3)));
        Map<String, Object> whole = assembler.accept(event(4, "a", 2, 3));
        assertNotNull(whole);
        assertEquals(CommitAssembler.OPERATION_TYPE, whole.get("operationType"));
        assertEquals(3, ((List<?>) whole.get("events")).size());
        // the resume token of the last event: nothing inside the commit is ever "applied"
        assertEquals(4, whole.get("_id"));
    }

    @Test
    public void aResumedStreamDoesNotTakeAPartOfACommit() throws Exception {
        assertThrows(CommitAssembler.IncompleteCommitException.class, () -> new CommitAssembler(false).accept(event(1, "a", 1, 2)));
        var cut = new CommitAssembler(false);
        cut.accept(event(1, "a", 0, 3));
        assertThrows(CommitAssembler.IncompleteCommitException.class, () -> cut.accept(Doc.of("_id", 2)));
        var gap = new CommitAssembler(false);
        gap.accept(event(1, "a", 0, 3));
        assertThrows(CommitAssembler.IncompleteCommitException.class, () -> gap.accept(event(3, "a", 2, 3)));
    }

    @Test
    public void aNewStreamSkipsTheRestOfACommitFromBeforeIt() throws Exception {
        var assembler = new CommitAssembler(true);
        assertNull(assembler.accept(event(5, "a", 1, 3)));
        assertNull(assembler.accept(event(6, "a", 2, 3)));
        assertNull(assembler.accept(event(7, "b", 0, 2)));
        assertNotNull(assembler.accept(event(8, "b", 1, 2)));
        // only at its start
        assertThrows(CommitAssembler.IncompleteCommitException.class, () -> assembler.accept(event(10, "c", 1, 2)));
    }
}
