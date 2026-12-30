package de.caluga.morphium;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * #358: how userinfo, options and TXT record of a connection URL end up in a {@link MorphiumConfig}. The SRV path is tested
 * through {@link Morphium#applySrvConnectionUri}, without DNS.
 */
@Tag("core")
public class ConnectionStringResolutionTest {

    private static final List<String> SRV_HOSTS = List.of("a.cluster.example:27017", "b.cluster.example:27018");

    private static MorphiumConfig srv(String rest, Map<String, String> txt) {
        return srv(new MorphiumConfig(), rest, txt);
    }

    private static MorphiumConfig srv(MorphiumConfig cfg, String rest, Map<String, String> txt) {
        Morphium.applySrvConnectionUri(cfg, "mongodb+srv://" + rest, SRV_HOSTS, txt);
        return cfg;
    }

    private static MorphiumConfig standard(MorphiumConfig cfg, String rest) {
        Morphium.applyStandardConnectionUri(cfg, "mongodb://" + rest);
        return cfg;
    }

    private static MorphiumConfig standard(String rest) {
        return standard(new MorphiumConfig(), rest);
    }

    private static MorphiumConfig withLogin(String login, String password) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.authSettings().setMongoLogin(login);
        cfg.authSettings().setMongoPassword(password);
        return cfg;
    }

    private static MorphiumConfig encrypted(MorphiumConfig cfg) {
        cfg.encryptionSettings().setCredentialsEncrypted(true);
        return cfg;
    }

    private static List<String> warnings(Runnable action) {
        return LogCapture.events(action).stream().filter(e -> e.getLevel() == Level.WARN).map(ILoggingEvent::getFormattedMessage).toList();
    }

    // W1a

    @Test
    void nothingIsWrittenWhenSomethingCannotBeUsed() {
        MorphiumConfig cfg = new MorphiumConfig();
        String before = cfg.toJson();

        assertThrows(RuntimeException.class, () -> standard(cfg, "u:p@a.example,b.example:abc/?replicaSet=rs"));
        assertThrows(IllegalArgumentException.class, () -> standard(cfg, "u:p@a.example/?replicaSet=rs&authSource=%zz"));
        assertThrows(IllegalArgumentException.class, () -> standard(cfg, "u:p@a.example/%zz"));
        assertThrows(IllegalArgumentException.class, () -> srv(cfg, "u:p@cluster.example/?tls=1", Map.of("replicaset", "rs")));
        assertThrows(IllegalArgumentException.class, () -> srv(cfg, "u:p@cluster.example/", Map.of("replicaset", "%zz")));
        assertEquals(before, cfg.toJson());

        srv(cfg, "u:p@cluster.example/", Map.of("replicaset", "rs"));
        assertEquals(SRV_HOSTS, cfg.clusterSettings().getHostSeed());
    }

    // W2

    @Test
    void userinfoUrlOptionsAndTxtOptionsAreDecodedAlike() {
        MorphiumConfig cfg = standard("%C3%A4+:%40%3a+%25@h.example/?replicaSet=r+s%2B1&authSource=a%C3%B6");

        assertEquals("\u00e4+", cfg.authSettings().getMongoLogin());
        assertEquals("@:+%", cfg.authSettings().getMongoPassword());
        assertEquals("r+s+1", cfg.clusterSettings().getRequiredReplicaSetName());
        assertEquals("a\u00f6", cfg.authSettings().getMongoAuthDb());

        cfg = srv("cluster.example", Map.of("authsource", "x+%2B", "replicaset", "r%41"));
        assertEquals("x++", cfg.authSettings().getMongoAuthDb());
        assertEquals("rA", cfg.clusterSettings().getRequiredReplicaSetName());
    }

    @Test
    void anInvalidEscapeIsRefusedWithoutAnyPartOfTheInput() {
        for (String rest : new String[] {
                    "MARKERUSER:MARKER%QZ@h.example/", "MARKERUSER:MARKER%4@h.example/", "MARKERUSER:MARKER%@h.example/",
                    "MARKERUSER:MARKER%FF@h.example/", "MARKERUSER:MARKER%\uff11\uff11@h.example/", "MARKER%QZ:pw@h.example/",
                    "h.example/?appName=MARKER%QZ", "u:pw@h.example/MARKER%QZ"
                }) {
            Throwable t = assertThrows(IllegalArgumentException.class, () -> standard(rest), rest);
            String all = ThrowableProxyUtil.asString(new ThrowableProxy(t));
            assertFalse(all.contains("MARKER") || all.contains("QZ") || all.contains("h.example"), all);
            assertNull(t.getCause(), rest);
        }

        Throwable t = assertThrows(IllegalArgumentException.class, () -> srv("cluster.example", Map.of("authsource", "MARKER%QZ")));
        assertFalse(t.getMessage().contains("MARKER"), t.getMessage());
    }

    // W3

    @Test
    void theSrvSchemeAppliesUserinfoAndOptions() {
        MorphiumConfig cfg = srv("user:pa+ss@cluster.example/mydb?authSource=src&replicaSet=rs1&authMechanism=SCRAM-SHA-256",
                                 Map.of("authsource", "txtsrc", "replicaset", "txtrs"));

        assertEquals(SRV_HOSTS, cfg.clusterSettings().getHostSeed());
        assertEquals("user", cfg.authSettings().getMongoLogin());
        assertEquals("pa+ss", cfg.authSettings().getMongoPassword());
        assertEquals("src", cfg.authSettings().getMongoAuthDb(), "the URL wins over the TXT record");
        assertEquals("rs1", cfg.clusterSettings().getRequiredReplicaSetName());
        assertEquals("SCRAM-SHA-256", cfg.authSettings().getAuthMechanism());
        assertEquals("test", cfg.connectionSettings().getDatabase(), "the database of the path does not change the configured one");
    }

    @Test
    void thePasswordOfTheUrlIsOnlyUsedForItsOwnUser() {
        assertEquals("pw", srv(withLogin("user", null), "user:pw@cluster.example", Map.of()).authSettings().getMongoPassword());
        assertNull(srv(withLogin("other", null), "user:pw@cluster.example", Map.of()).authSettings().getMongoPassword());
        assertNull(standard(withLogin(null, null), ":pw@h.example").authSettings().getMongoPassword());

        MorphiumConfig cfg = srv(withLogin(null, "configured"), "user@cluster.example", Map.of());
        assertEquals("user", cfg.authSettings().getMongoLogin());
        assertEquals("configured", cfg.authSettings().getMongoPassword());
        assertEquals("admin", cfg.authSettings().getMongoAuthDb());
    }

    @Test
    void emptyStringsAreNotWrittenAsCredentials() {
        MorphiumConfig cfg = standard("user:@h.example");
        assertEquals("user", cfg.authSettings().getMongoLogin());
        assertNull(cfg.authSettings().getMongoPassword());

        cfg = standard(":@h.example");
        assertNull(cfg.authSettings().getMongoLogin());
        assertNull(cfg.authSettings().getMongoPassword());
        assertNull(cfg.authSettings().getMongoAuthDb());
    }

    @Test
    void halfALoginIsWarnedAboutWithoutValues() {
        for (Runnable r : new Runnable[] {() -> standard("MARKERUSER@h.example"), () -> standard(withLogin(null, "MARKERPW"), "h.example")}) {
            List<String> warnings = warnings(r);
            assertEquals(1, warnings.size(), warnings.toString());
            assertTrue(warnings.get(0).contains("no login"), warnings.get(0));
            assertFalse(warnings.get(0).contains("MARKER"), warnings.get(0));
        }

        assertEquals(List.of(), warnings(() -> standard("MARKERUSER@h.example/?authMechanism=MONGODB-X509")));
        assertEquals(List.of(), warnings(() -> standard("u:p@h.example")));
        assertEquals(List.of(), warnings(() -> standard("h.example")));
    }

    // W4

    @Test
    void authSourcePrecedence() {
        Map<String, String> txt = Map.of("authsource", "txt");
        MorphiumConfig configured = new MorphiumConfig();
        configured.authSettings().setMongoAuthDb("cfg");

        assertEquals("cfg", srv(configured, "u:p@c.example/path?authSource=url", txt).authSettings().getMongoAuthDb());
        assertEquals("url", srv("u:p@c.example/path?authSource=url", txt).authSettings().getMongoAuthDb());
        assertEquals("txt", srv("u:p@c.example/path", txt).authSettings().getMongoAuthDb());
        assertEquals("my db", srv("u:p@c.example/my%20db", Map.of()).authSettings().getMongoAuthDb());
        assertEquals("admin", srv("u:p@c.example/", Map.of()).authSettings().getMongoAuthDb());
        assertEquals("admin", standard("u:p@h.example/?authSource=").authSettings().getMongoAuthDb());
        // a login that is not the one of the URL: no default from path or admin
        assertNull(srv("c.example/path", Map.of()).authSettings().getMongoAuthDb());
        assertNull(srv(withLogin("other", "x"), "u:p@c.example/path", Map.of()).authSettings().getMongoAuthDb());
        // X.509 has no default
        assertNull(standard("u@h.example/path?authMechanism=mongodb-x509").authSettings().getMongoAuthDb());
    }

    // W5

    @Test
    void tlsFromSchemeAndOptions() {
        assertTrue(srv("c.example", Map.of()).connectionSettings().isUseSSL());
        assertFalse(srv("c.example/?tls=false", Map.of()).connectionSettings().isUseSSL());
        assertFalse(srv("c.example/?ssl=FALSE", Map.of()).connectionSettings().isUseSSL());
        assertTrue(srv("c.example/?ssl=true&tls=True", Map.of()).connectionSettings().isUseSSL());
        assertFalse(standard("h.example").connectionSettings().isUseSSL());

        for (String url : new String[] {"h.example/?tls=false", "h.example/?ssl=false"}) {
            MorphiumConfig cfg = new MorphiumConfig();
            cfg.connectionSettings().setUseSSL(true);
            assertTrue(standard(cfg, url).connectionSettings().isUseSSL(), url);
        }
    }

    @Test
    void contradictingOrUnreadableTlsOptionsAreRefusedByName() {
        String[][] rows = {
            {"h.example/?tls=true&ssl=false", "tls and ssl"},
            {"h.example/?tls=MARKER", "option tls "},
            {"h.example/?ssl", "option ssl "},
            {"h.example/?tlsAllowInvalidHostnames=MARKER", "option tlsallowinvalidhostnames "},
        };

        for (String[] r : rows) {
            Throwable t = assertThrows(IllegalArgumentException.class, () -> standard(r[0]), r[0]);
            assertTrue(t.getMessage().contains(r[1]), t.getMessage());
            assertFalse(t.getMessage().contains("MARKER"), t.getMessage());
        }
    }

    @Test
    void invalidHostNamesAreAllowedOnRequestOnly() {
        assertTrue(standard("h.example/?tls=true&tlsAllowInvalidHostnames=true").connectionSettings().isSslInvalidHostNameAllowed());
        assertFalse(standard("h.example/?tls=true").connectionSettings().isSslInvalidHostNameAllowed());
        assertFalse(standard("h.example/?tlsInsecure=true").connectionSettings().isSslInvalidHostNameAllowed());

        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setSslInvalidHostNameAllowed(true);
        assertTrue(standard(cfg, "h.example/?tlsAllowInvalidHostnames=false").connectionSettings().isSslInvalidHostNameAllowed());
    }

    // W6

    @Test
    void oneWarningNamesTheUnsupportedOptionsAndNoValues() {
        List<String> warnings = warnings(() -> standard("h.example/?w=MARKER1&retryWrites=MARKER2&tlsCAFile=MARKER3&MARKER4=x&MARKER5&authSource=ok&tls=true"));

        assertEquals(1, warnings.size(), warnings.toString());
        assertTrue(warnings.get(0).contains("retryWrites, tlsCAFile, w and 2 unknown options"), warnings.get(0));
        assertTrue(warnings.get(0).contains("must be set in the MorphiumConfig"), warnings.get(0));
        assertFalse(warnings.get(0).toLowerCase().contains("marker"), warnings.get(0));

        warnings = warnings(() -> standard("h.example/?MARKER=1"));
        assertTrue(warnings.get(0).endsWith(": 1 unknown option"), warnings.toString());
        assertEquals(List.of(), warnings(() -> standard("h.example/?replicaSet=rs&tls=true&authMechanism=SCRAM-SHA-1")));
    }

    @Test
    void unsupportedTxtOptionsAreNoWarning() {
        assertEquals(List.of(), warnings(() -> srv("c.example", Map.of("loadbalanced", "true"))));
    }

    // W7

    @Test
    void plainTextCredentialsOfTheUrlAreRefusedWhenCredentialsAreEncrypted() {
        Map<String, MorphiumConfig> rows = Map.of(
                "MARKERUSER:MARKERPW@h.example", encrypted(new MorphiumConfig()),
                "MARKERUSER@h.example", encrypted(withLogin(null, "enc")),
                "h.example/?authSource=MARKERDB", encrypted(withLogin("enc", "enc")),
                "u:MARKERPW@h.example/?authSource=MARKERDB", encrypted(withLogin("enc", "enc")));

        rows.forEach((url, cfg) -> {
            String before = cfg.toJson();
            Throwable t = assertThrows(IllegalArgumentException.class, () -> standard(cfg, url), url);
            assertTrue(t.getMessage().contains("atlasUrl"), t.getMessage());
            assertFalse(t.getMessage().contains("MARKER"), t.getMessage());
            assertEquals(before, cfg.toJson(), url);
        });
    }

    @Test
    void withEncryptedCredentialsNothingPlainIsAdded() {
        // login and password of the URL are not used, neither is the authSource of the TXT record, the path or admin
        MorphiumConfig cfg = srv(encrypted(withLogin("enc", "encpw")), "u:p@c.example/path", Map.of("authsource", "txt", "replicaset", "rs"));

        assertEquals("enc", cfg.authSettings().getMongoLogin());
        assertEquals("encpw", cfg.authSettings().getMongoPassword());
        assertNull(cfg.authSettings().getMongoAuthDb());
        assertEquals("rs", cfg.clusterSettings().getRequiredReplicaSetName());

        cfg = encrypted(withLogin("enc", "encpw"));
        cfg.authSettings().setMongoAuthDb("encdb");
        assertEquals("encdb", standard(cfg, "h.example/?authSource=plain").authSettings().getMongoAuthDb());
    }

    // W8

    @Test
    void noSecretIsLoggedOrThrown() {
        String[] urls = {
            "mongodb://MARKERUSER:MARKER+PW%2B%25@h.invalid/?w=1",
            "mongodb://MARKERUSER:MARKER+PW%2B@h.invalid/?tls=maybe",
            "mongodb://MARKERUSER:MARKER%QZ@h.invalid/",
            "mongodb://MARKERUSER:1234?MARKER=PW@h.invalid/",
        };

        for (String url : urls) {
            String out = LogCapture.of(() -> {
                try {
                    Morphium.applyStandardConnectionUri(new MorphiumConfig(), url);
                } catch (RuntimeException e) {
                    org.slf4j.LoggerFactory.getLogger(Morphium.class).info("thrown", e);
                }
            });

            assertFalse(out.contains("MARKER+") || out.contains("MARKER%") || out.contains("%2B") || out.contains("QZ")
                        || out.contains("MARKER=PW") || out.contains("1234"), url + "\n" + out);
        }
    }

    @Test
    void theResolverDoesNotLogANameThatCanBeAPartOfTheUserinfo() {
        // not percent encoded: what stands before the ':' is taken for the host, it is the user name
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setAtlasUrl("mongodb+srv://markeruser.invalid:1234?pw@cluster.invalid/");

        String out = LogCapture.of(() -> assertThrows(RuntimeException.class, () -> new Morphium(cfg)));

        assertTrue(out.contains("SRV"), out);
        assertFalse(out.contains("markeruser") || out.contains("1234"), out);
    }
}
