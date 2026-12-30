package de.caluga.test.morphium;

import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.json.JsonParseException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/** #657: empty lists in a properties or JSON based {@link MorphiumConfig}, and the exception for a configuration text that cannot be read. */
@Tag("core")
public class MorphiumConfigListAndJsonTest {

    private static MorphiumConfig with(String... keysAndValues) {
        Properties p = new Properties();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            p.put(keysAndValues[i], keysAndValues[i + 1]);
        }

        return MorphiumConfig.fromProperties(p);
    }

    @Test
    public void anEmptyListIsAnEmptyList() {
        for (String key : new String[] {"hostSeed", "hosts"}) {
            for (String value : new String[] {"[]", "", "   ", "[ ]", " , "}) {
                MorphiumConfig cfg = with(key, value);
                assertThat(cfg.clusterSettings().getHostSeed()).as("%s='%s'", key, value).isEmpty();
                assertThat(cfg.clusterSettings().hostSeedIsSet()).isFalse();
            }
        }
    }

    @Test
    public void blankEntriesBetweenCommasAreDropped() {
        for (String key : new String[] {"hostSeed", "hosts"}) {
            assertThat(with(key, "[ hosta:27017 ,, hostb:27018 , ]").clusterSettings().getHostSeed()).as(key).containsExactly("hosta:27017", "hostb:27018");
        }

        // an empty host_seed leaves the fallback in charge, a filled one wins
        assertThat(with("host_seed", "[]", "hosts", "hosta:27017").clusterSettings().getHostSeed()).containsExactly("hosta:27017");
        assertThat(with("host_seed", "hostb:27018", "hosts", "hosta:27017").clusterSettings().getHostSeed()).containsExactly("hostb:27018");
    }

    @Test
    public void anAtlasUrlWithoutHostSeedSurvivesTheJsonRoundTrip() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setAtlasUrl("mongodb+srv://cluster0.example.net/db");
        assertThat(cfg.clusterSettings().hostSeedIsSet()).isFalse();

        MorphiumConfig read = MorphiumConfig.createFromJson(cfg.toJson());

        assertThat(read.clusterSettings().getHostSeed()).isEmpty();
        assertThat(read.clusterSettings().hostSeedIsSet()).isFalse();
        assertThat(read.clusterSettings().getAtlasUrl()).isEqualTo("mongodb+srv://cluster0.example.net/db");
    }

    @Test
    public void aSyntaxErrorIsAJsonParseException() {
        Throwable t = catchThrowable(() -> MorphiumConfig.createFromJson("{\"database\": SECRETVALUE}"));

        assertThat(t).isInstanceOf(JsonParseException.class).isInstanceOf(RuntimeException.class);
        assertThat(((JsonParseException) t).getPosition()).isEqualTo(13);
        assertThat(t.getMessage()).contains("position 13").doesNotContain("SECRETVALUE");
    }

    @Test
    public void aTextThatIsNoObjectIsAJsonParseException() {
        for (String json : new String[] {"[\"SECRETVALUE\"]", "\"SECRETVALUE\"", "4711", "true", "null"}) {
            Throwable t = catchThrowable(() -> MorphiumConfig.createFromJson(json));

            assertThat(t).as(json).isInstanceOf(JsonParseException.class);
            assertThat(t.getMessage()).isEqualTo("The configuration must be a JSON object, unexpected value at position 0");
        }
    }
}
