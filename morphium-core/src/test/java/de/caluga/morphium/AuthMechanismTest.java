package de.caluga.morphium;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnection;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/**
 * #505: the configured login mechanism is honoured, or refused before anything is sent. No server
 * needed: a socket in the test answers the hello and records what the client sends.
 */
@Tag("inmemory")
@Timeout(20)
public class AuthMechanismTest {

    private FakeServer server;

    @BeforeEach
    void startServer() throws IOException {
        server = new FakeServer();
    }

    @AfterEach
    void stopServer() throws IOException {
        server.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"PLAIN", "GSSAPI", "MONGODB-AWS", "MONGODB-OIDC", "SCRAM-SHA-265"})
    void unknownMechanismIsRefusedWithoutAConnection(String mechanism) {
        for (String driver : List.of(PooledDriver.driverName, SingleMongoConnectDriver.driverName)) {
            MorphiumConfig cfg = config(driver);
            cfg.authSettings().setAuthMechanism(mechanism);

            assertThatThrownBy(() -> new Morphium(cfg).close())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining(mechanism)
            .hasMessageContaining("SCRAM-SHA-256");
        }

        assertThat(server.accepted.get()).isZero();
    }

    @Test
    void driversRefuseAnUnknownMechanism() {
        for (MorphiumDriver drv : List.of(new PooledDriver(), new SingleMongoConnectDriver(), new InMemoryDriver())) {
            assertThatThrownBy(() -> drv.setAuthMechanism("PLAIN")).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void caseAndEmptyStringAreNormalized() {
        PooledDriver drv = new PooledDriver();
        drv.setAuthMechanism("scram-sha-1");
        assertThat(drv.getAuthMechanism()).isEqualTo("SCRAM-SHA-1");
        drv.setAuthMechanism("");
        assertThat(drv.getAuthMechanism()).isNull();
    }

    @ParameterizedTest
    @CsvSource(value = {"login,password,null", "login,null,admin", "null,password,admin", "null,null,null"}, nullValues = "null")
    void forcedScramWithoutCompleteCredentialsIsRefused(String login, String password, String authDb) {
        for (String driver : List.of(PooledDriver.driverName, SingleMongoConnectDriver.driverName)) {
            MorphiumConfig cfg = config(driver);
            cfg.authSettings().setAuthMechanism("SCRAM-SHA-256");
            cfg.authSettings().setMongoLogin(login);
            cfg.authSettings().setMongoPassword(password);
            cfg.authSettings().setMongoAuthDb(authDb);

            assertThatThrownBy(() -> new Morphium(cfg).close())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("SCRAM-SHA-256");
        }

        assertThat(server.accepted.get()).isZero();
    }

    @Test
    void directConnectionWithForcedScramAndNoCredentialsIsRefused() {
        PooledDriver drv = new PooledDriver();
        drv.setAuthMechanism("SCRAM-SHA-1");

        assertThatThrownBy(() -> connect(drv, false)).hasMessageContaining("SCRAM-SHA-1");
        assertThat(server.commands).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(value = {
        // configured, offered by the server, sent
        "scram-sha-1,SCRAM-SHA-1 SCRAM-SHA-256,SCRAM-SHA-1",
        "SCRAM-SHA-256,SCRAM-SHA-1 SCRAM-SHA-256,SCRAM-SHA-256",
        "SCRAM-SHA-1,null,SCRAM-SHA-1",
        "null,SCRAM-SHA-1 SCRAM-SHA-256,SCRAM-SHA-256",
        "null,SCRAM-SHA-1,SCRAM-SHA-1",
        "null,null,SCRAM-SHA-256",
        "'',SCRAM-SHA-1,SCRAM-SHA-1"
    }, nullValues = "null")
    void mechanismThatIsSent(String configured, String offered, String sent) {
        server.offered = offered == null ? null : List.of(offered.split(" "));
        PooledDriver drv = new PooledDriver();
        drv.setAuthMechanism(configured);

        // the server rejects the saslStart: only the mechanism is of interest here
        assertThatThrownBy(() -> connect(drv, true)).isNotNull();
        assertThat(server.mechanisms).containsExactly(sent);
    }

    @ParameterizedTest
    @CsvSource({"SCRAM-SHA-1,SCRAM-SHA-256", "SCRAM-SHA-256,SCRAM-SHA-1"})
    void forcedMechanismThatTheServerDoesNotOfferFails(String configured, String offered) {
        server.offered = List.of(offered);
        PooledDriver drv = new PooledDriver();
        drv.setAuthMechanism(configured);

        assertThatThrownBy(() -> connect(drv, true)).hasMessageContaining(configured).hasMessageContaining("not offer");
        assertThat(server.mechanisms).isEmpty();
    }

    @Test
    void mechanismOfTheConnectionStringIsHonoured() {
        MorphiumConfig cfg = new MorphiumConfig();
        Morphium.applyStandardConnectionUri(cfg, "mongodb://h:27017/?authMechanism=SCRAM-SHA-1");
        assertThat(cfg.authSettings().getAuthMechanism()).isEqualTo("SCRAM-SHA-1");
    }

    @Test
    void configuredMechanismWinsOverTheConnectionString() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.authSettings().setAuthMechanism("SCRAM-SHA-256");
        Morphium.applyStandardConnectionUri(cfg, "mongodb://h:27017/?authMechanism=SCRAM-SHA-1");
        assertThat(cfg.authSettings().getAuthMechanism()).isEqualTo("SCRAM-SHA-256");
    }

    @Test
    void unknownMechanismOfTheConnectionStringIsRefusedWithoutAConnection() {
        MorphiumConfig cfg = config(PooledDriver.driverName);
        cfg.clusterSettings().getHostSeed().clear();
        cfg.clusterSettings().setAtlasUrl("mongodb://127.0.0.1:" + server.port() + "/?authMechanism=PLAIN");

        assertThatThrownBy(() -> new Morphium(cfg).close()).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("PLAIN");
        assertThat(server.accepted.get()).isZero();
    }

    private MorphiumConfig config(String driverName) {
        MorphiumConfig cfg = new MorphiumConfig("authmech", 1, 1000, 1000);
        cfg.driverSettings().setDriverName(driverName);
        cfg.clusterSettings().addHostToSeed("127.0.0.1", server.port());
        // the server of the test only knows the handshake
        cfg.collectionCheckSettings().setIndexCheck(IndexCheck.NO_CHECK).setCappedCheck(CappedCheck.NO_CHECK);
        return cfg;
    }

    private void connect(PooledDriver drv, boolean credentials) throws Exception {
        SingleMongoConnection con = new SingleMongoConnection();

        if (credentials) {
            con.setCredentials("admin", "someone", "secret");
        }

        try {
            con.connect(drv, "127.0.0.1", server.port());
        } finally {
            con.close();
        }
    }

    private static final class FakeServer implements AutoCloseable {
        private final ServerSocket socket;
        final AtomicInteger accepted = new AtomicInteger();
        final List<String> commands = new CopyOnWriteArrayList<>();
        final List<String> mechanisms = new CopyOnWriteArrayList<>();
        volatile List<String> offered;

        FakeServer() throws IOException {
            socket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
            Thread.ofVirtual().start(() -> {
                while (!socket.isClosed()) {
                    try {
                        Socket client = socket.accept();
                        accepted.incrementAndGet();
                        Thread.ofVirtual().start(() -> serve(client));
                    } catch (IOException e) {
                        return;
                    }
                }
            });
        }

        int port() {
            return socket.getLocalPort();
        }

        private void serve(Socket client) {
            try (client) {
                WireProtocolMessage in;

                while ((in = WireProtocolMessage.parseFromStream(client.getInputStream())) instanceof OpMsg request) {
                    Map<String, Object> cmd = request.getFirstDoc();
                    String name = cmd.keySet().iterator().next();
                    commands.add(name);
                    Doc answer = Doc.of("ok", 1.0, "isWritablePrimary", true, "maxWireVersion", 17);

                    if ("saslStart".equals(name)) {
                        mechanisms.add((String) cmd.get("mechanism"));
                        answer = Doc.of("ok", 0.0, "errmsg", "rejected by the test");
                    } else if (offered != null) {
                        answer.put("saslSupportedMechs", offered);
                    }

                    OpMsg reply = new OpMsg();
                    reply.setMessageId(request.getMessageId() + 1000);
                    reply.setResponseTo(request.getMessageId());
                    reply.setFirstDoc(answer);
                    client.getOutputStream().write(reply.bytes());
                    client.getOutputStream().flush();
                }
            } catch (IOException e) {
                // the client closed the connection
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
