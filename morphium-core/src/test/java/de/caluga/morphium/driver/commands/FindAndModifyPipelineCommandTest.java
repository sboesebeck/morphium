package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** #399: the pipeline of a findAndModify is the {@code update} of the command on the wire, mongod knows no {@code pipeline} field there */
@Tag("core")
public class FindAndModifyPipelineCommandTest {

    @Test
    public void thePipelineIsSentAsTheUpdate() {
        List<Map<String, Object>> stages = List.of(Doc.of("$set", Doc.of("c", 1)));
        Map<String, Object> map = new FindAndModifyMongoCommand(null).setColl("c").setQuery(Doc.of("_id", 1)).setPipeline(stages).asMap();
        assertEquals(stages, map.get("update"));
        assertFalse(map.containsKey("pipeline"));
    }

    @Test
    public void anUpdateThatIsAnArrayIsReadAsThePipeline() {
        List<Map<String, Object>> stages = List.of(Doc.of("$set", Doc.of("c", 1)));
        FindAndModifyMongoCommand cmd = new FindAndModifyMongoCommand(null).fromMap(Doc.of("findAndModify", "c", "query", Doc.of("_id", 1), "update", stages));
        assertEquals(stages, cmd.getPipeline());
        assertNull(cmd.getUpdate());
    }

    @Test
    public void anUpdateDocumentStaysAnUpdateDocument() {
        FindAndModifyMongoCommand cmd = new FindAndModifyMongoCommand(null).fromMap(Doc.of("findAndModify", "c", "update", Doc.of("$set", Doc.of("c", 1))));
        assertEquals(Doc.of("$set", Doc.of("c", 1)), cmd.getUpdate());
        assertNull(cmd.getPipeline());
    }

    @Test
    public void anUpdateAndAPipelineTogetherAreRefused() {
        FindAndModifyMongoCommand cmd = new FindAndModifyMongoCommand(null).setColl("c").setUpdate(Doc.of("$set", Doc.of("c", 1))).setPipeline(List.of(Doc.of("$set", Doc.of("c", 2))));
        assertThrows(IllegalStateException.class, cmd::asMap);
    }
}
