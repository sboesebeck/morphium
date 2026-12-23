package de.caluga.poppydb;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.auth.CreateUserAdminCommand;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The configured --rootUser is the cluster identity by configuration (#506 package B, plan 4.5):
 * ensureRootUser stores {@code {role: "root", db: "admin"}}, and adds it to an existing root user
 * without touching its other roles or its password.
 */
public class PoppyDBRootUserTest {

    private PoppyDB srv;

    @AfterEach
    public void tearDown() {
        if (srv != null) {
            try {
                srv.shutdown();
            } catch (Exception ignored) {
            }
        }
    }

    private int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void startAndWait(PoppyDB server, int port) throws Exception {
        srv = server;
        server.start();
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("127.0.0.1", port), 250);
                return;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private List<Object> storedRoles(PoppyDB server, String user) throws Exception {
        List<Map<String, Object>> docs = server.getDriver().find("admin", "system.users",
                Doc.of("_id", "admin." + user), null, null, 0, 1);
        assertThat(docs).as("user " + user + " is stored").isNotEmpty();
        return (List<Object>) docs.get(0).get("roles");
    }

    private Map<String, Object> storedCredentials(PoppyDB server, String user) throws Exception {
        List<Map<String, Object>> docs = server.getDriver().find("admin", "system.users",
                Doc.of("_id", "admin." + user), null, null, 0, 1);
        return (Map<String, Object>) docs.get(0).get("credentials");
    }

    private void preCreateUser(PoppyDB server, String pwd, List<Map<String, String>> roles) throws Exception {
        CreateUserAdminCommand cmd = new CreateUserAdminCommand(null).setUserName("root").setPwd(pwd).setRoles(roles);
        cmd.setDb("admin");
        Map<String, Object> res = server.getDriver().readSingleAnswer(server.getDriver().runCommand(cmd));
        assertThat(res.get("ok")).as("pre-create root: " + res).isEqualTo(1.0);
    }

    private boolean scramLoginWorks(int port, String user, String password) {
        PooledDriver carrier = new PooledDriver();
        carrier.setConnectionTimeout(3000);
        SingleMongoConnection con = new SingleMongoConnection();
        con.setCredentials("admin", user, password);
        try {
            con.connect(carrier, "127.0.0.1", port);
            return true;
        } catch (Exception e) {
            return false;
        } finally {
            try {
                con.close();
            } catch (Exception ignored) {
            }
            try {
                carrier.close();
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    public void newRootUserIsStoredWithTheRootRole() throws Exception {
        int port = freePort();
        PoppyDB server = new PoppyDB(port, "127.0.0.1", 20, 60);
        server.setAuthRequired(true);
        server.setRootUser("root", "rootpw");
        startAndWait(server, port);

        List<Object> roles = storedRoles(server, "root");
        assertThat(roles).contains(Doc.of("role", "root", "db", "admin"));
        assertThat(scramLoginWorks(port, "root", "rootpw"))
                .as("the root user can still log in").isTrue();
    }

    @Test
    public void existingRootWithoutRolesGetsTheRootRole() throws Exception {
        int port = freePort();
        PoppyDB server = new PoppyDB(port, "127.0.0.1", 20, 60);
        server.setAuthRequired(true);
        preCreateUser(server, "originalpw", List.of());
        Map<String, Object> before = storedCredentials(server, "root");

        server.setRootUser("root", "anotherpw");
        startAndWait(server, port);

        assertThat(storedRoles(server, "root")).containsExactly(Doc.of("role", "root", "db", "admin"));
        assertThat(storedCredentials(server, "root")).as("the password stays untouched").isEqualTo(before);
        assertThat(scramLoginWorks(port, "root", "originalpw"))
                .as("the original password still works").isTrue();
    }

    @Test
    public void existingRootWithOtherRolesKeepsThem() throws Exception {
        int port = freePort();
        PoppyDB server = new PoppyDB(port, "127.0.0.1", 20, 60);
        server.setAuthRequired(true);
        Map<String, String> rw = Map.of("role", "readWrite", "db", "db1");
        preCreateUser(server, "originalpw", List.of(rw));
        Map<String, Object> before = storedCredentials(server, "root");

        server.setRootUser("root", "anotherpw");
        startAndWait(server, port);

        List<Object> roles = storedRoles(server, "root");
        assertThat(roles).hasSize(2);
        assertThat(roles).contains(Doc.of("role", "root", "db", "admin"));
        assertThat(roles.toString()).contains("readWrite").contains("db1");
        assertThat(storedCredentials(server, "root")).isEqualTo(before);
        assertThat(scramLoginWorks(port, "root", "originalpw")).isTrue();
    }

    @Test
    public void existingRootWithTheRootRoleIsLeftAlone() throws Exception {
        int port = freePort();
        PoppyDB server = new PoppyDB(port, "127.0.0.1", 20, 60);
        server.setAuthRequired(true);
        preCreateUser(server, "originalpw", List.of(Map.of("role", "root", "db", "admin")));

        server.setRootUser("root", "anotherpw");
        startAndWait(server, port);

        assertThat(storedRoles(server, "root")).hasSize(1);
        assertThat(storedRoles(server, "root")).containsExactly(Doc.of("role", "root", "db", "admin"));
        assertThat(scramLoginWorks(port, "root", "originalpw")).isTrue();
    }
}
