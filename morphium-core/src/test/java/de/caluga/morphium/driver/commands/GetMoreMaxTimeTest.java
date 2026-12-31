package de.caluga.morphium.driver.commands;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;

/** GitHub #676: the server reads {@code maxTimeMS} of a getMore, in this spelling */
@Tag("core")
public class GetMoreMaxTimeTest {
    @Test
    public void maxTimeIsSentAsMaxTimeMS() {
        Map<String, Object> m = new GetMoreMongoCommand(null).setCursorId(7).setDb("testdb").setColl("coll").setMaxTimeMs(250).asMap();

        assertThat(m).containsEntry("maxTimeMS", 250).doesNotContainKey("maxTimeMs");
    }

    @Test
    public void withoutAValueNoMaxTimeIsSent() {
        Map<String, Object> m = new GetMoreMongoCommand(null).setCursorId(7).setDb("testdb").setColl("coll").asMap();

        assertThat(m).doesNotContainKeys("maxTimeMS", "maxTimeMs");
    }

    @Test
    public void fromMapReadsMaxTimeMS() {
        GetMoreMongoCommand cmd = new GetMoreMongoCommand(null).fromMap(Doc.of("getMore", 7L, "collection", "coll", "maxTimeMS", 250L, "$db", "testdb"));

        assertThat(cmd.getMaxTimeMs()).isEqualTo(250);
    }
}
