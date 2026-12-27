package de.caluga.test.morphium.messaging;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.messaging.StatusInfoListener;
import de.caluga.morphium.messaging.StatusInfoListener.StatusInfoLevel;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The answer to a status request is stored in the messaging collection: it must not contain the login of the instance. */
@Tag("messaging")
public class StatusInfoSecretsTest {

    private static final String PASSWORD = "MARKER-PASSWORD";
    private static final String URI_LOGIN = "MARKER-URI-LOGIN";

    private static MorphiumConfig configWithSecrets(String db) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase(db);
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        cfg.authSettings().setMongoLogin("someone").setMongoPassword(PASSWORD);
        return cfg;
    }

    private static void assertMasked(Object config, String db) {
        assertThat(config).isInstanceOf(Map.class);
        assertThat(config.toString()).doesNotContain(PASSWORD).doesNotContain(URI_LOGIN);
        assertThat(((Map<?, ?>) config).get("mongoPassword")).isEqualTo("***");
        assertThat(((Map<?, ?>) config).get("atlasUrl")).isEqualTo("mongodb+srv://***@cluster.example.com/db");
        assertThat(((Map<?, ?>) config).get("database")).isEqualTo(db);
    }

    @Test
    public void theStatusAnswerMasksTheSecretsOfTheConfiguration() throws Exception {
        try (Morphium m = new Morphium(configWithSecrets("status_secrets")); Morphium other = new Morphium(configWithSecrets("status_secrets_alt"))) {
            // set after the start, the InMemoryDriver connects to nothing
            for (Morphium each : new Morphium[] {m, other}) {
                each.getConfig().clusterSettings().setAtlasUrl("mongodb+srv://user:" + URI_LOGIN + "@cluster.example.com/db");
            }

            MorphiumMessaging messaging = m.createMessaging();

            for (StatusInfoLevel level : new StatusInfoLevel[] {StatusInfoLevel.ALL, StatusInfoLevel.MORPHIUM_ONLY}) {
                Msg request = new Msg(messaging.getStatusInfoListenerName(), "status", level.name());
                Msg answer = new StatusInfoListener().onMessage(messaging, request);

                assertMasked(answer.getMapValue().get(StatusInfoListener.morphiumConfigKey), "status_secrets");
                assertThat(answer.getMapValue().toString()).as("%s", level).doesNotContain(PASSWORD).doesNotContain(URI_LOGIN);

                // ALL also reports the other instances of the JVM
                if (level == StatusInfoLevel.ALL) {
                    assertThat(answer.getMapValue().toString()).contains("status_secrets_alt");
                }
            }

            // the export stays complete
            assertThat(m.getConfig().asProperties()).containsEntry("mongoPassword", PASSWORD);
        }
    }
}
