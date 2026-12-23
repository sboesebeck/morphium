package de.caluga.poppydb.auth;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.auth.CreateUserAdminCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * RoleLookup reads the stored roles of a user from the local admin.system.users, cached for at
 * most one second (#506 package B). The clock is injected, so cache expiry is tested without
 * sleeping.
 */
public class RoleLookupTest {

    private InMemoryDriver drv;
    private final AtomicLong now = new AtomicLong(1_000_000L);
    private final AtomicBoolean initialSync = new AtomicBoolean(false);

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        if (drv != null) {
            drv.close();
        }
    }

    private RoleLookup lookup() {
        return new RoleLookup(drv, initialSync::get, now::get);
    }

    private void createUser(String db, String user, String pwd, List<Map<String, String>> roles) throws Exception {
        CreateUserAdminCommand cmd = new CreateUserAdminCommand(null).setUserName(user).setPwd(pwd).setRoles(roles);
        cmd.setDb(db);
        Map<String, Object> res = drv.readSingleAnswer(drv.runCommand(cmd));
        assertThat(res.get("ok")).as("createUser " + user + "@" + db + ": " + res).isEqualTo(1.0);
    }

    private void updateRoles(String db, String user, List<Map<String, String>> roles) throws Exception {
        Map<String, Object> cmd = new java.util.LinkedHashMap<>();
        cmd.put("updateUser", user);
        cmd.put("roles", roles);
        cmd.put("$db", db);
        Map<String, Object> res = drv.readSingleAnswer(
                drv.runCommand(new de.caluga.morphium.driver.commands.GenericCommand(drv).setCmdData(cmd).setDb(db)));
        assertThat(res.get("ok")).as("updateUser " + user + "@" + db + ": " + res).isEqualTo(1.0);
    }

    @Test
    public void readsTheStoredDocumentAndRoles() throws Exception {
        createUser("db1", "bob", "pw", List.of(Map.of("role", "readWrite", "db", "db1")));
        RoleLookup rl = lookup();

        Map<String, Object> doc = rl.userDocument(new AuthenticatedUser("db1", "bob"));

        assertThat(doc).isNotNull();
        assertThat(doc.get("user")).isEqualTo("bob");
        assertThat(doc.get("db")).isEqualTo("db1");
        assertThat((List<?>) rl.storedRoles(new AuthenticatedUser("db1", "bob"))).hasSize(1);
    }

    @Test
    public void sameNameInAnotherDatabaseIsAnotherUser() throws Exception {
        createUser("db1", "bob", "pw", List.of(Map.of("role", "readWrite", "db", "db1")));
        createUser("db2", "bob", "pw", List.of(Map.of("role", "read", "db", "db2")));
        RoleLookup rl = lookup();

        assertThat(rl.storedRoles(new AuthenticatedUser("db1", "bob")).toString()).contains("readWrite");
        assertThat(rl.storedRoles(new AuthenticatedUser("db2", "bob")).toString()).contains("read");
        assertThat(rl.storedRoles(new AuthenticatedUser("db2", "bob")).toString()).doesNotContain("readWrite");
    }

    @Test
    public void missingUserHasNoRoles() {
        RoleLookup rl = lookup();

        assertThat(rl.userDocument(new AuthenticatedUser("db1", "ghost"))).isNull();
        assertThat(rl.storedRoles(new AuthenticatedUser("db1", "ghost"))).isNull();
    }

    @Test
    public void changedRolesTakeEffectAfterTheCacheTime() throws Exception {
        createUser("db1", "bob", "pw", List.of(Map.of("role", "read", "db", "db1")));
        RoleLookup rl = lookup();
        AuthenticatedUser bob = new AuthenticatedUser("db1", "bob");

        assertThat(rl.storedRoles(bob).toString()).contains("read").doesNotContain("readWrite");

        updateRoles("db1", "bob", List.of(Map.of("role", "readWrite", "db", "db1")));
        now.addAndGet(500);
        assertThat(rl.storedRoles(bob).toString()).as("still cached before 1 s").doesNotContain("readWrite");

        now.addAndGet(500);
        assertThat(rl.storedRoles(bob).toString()).as("after 1 s the change is visible").contains("readWrite");
    }

    @Test
    public void droppedUserHasNoRolesAfterTheCacheTime() throws Exception {
        createUser("db1", "bob", "pw", List.of(Map.of("role", "readWrite", "db", "db1")));
        RoleLookup rl = lookup();
        AuthenticatedUser bob = new AuthenticatedUser("db1", "bob");

        assertThat(rl.storedRoles(bob)).isNotNull();

        Map<String, Object> drop = new java.util.LinkedHashMap<>();
        drop.put("dropUser", "bob");
        drop.put("$db", "db1");
        drv.readSingleAnswer(drv.runCommand(
                new de.caluga.morphium.driver.commands.GenericCommand(drv).setCmdData(drop).setDb("db1")));

        now.addAndGet(1000);
        assertThat(rl.storedRoles(bob)).as("dropped user: no roles").isNull();
        assertThat(rl.userDocument(bob)).isNull();
    }

    @Test
    public void initialSyncKeepsTheLastKnownRoles() throws Exception {
        createUser("db1", "bob", "pw", List.of(Map.of("role", "readWrite", "db", "db1")));
        RoleLookup rl = lookup();
        AuthenticatedUser bob = new AuthenticatedUser("db1", "bob");
        Object before = rl.storedRoles(bob);
        assertThat(before).isNotNull();

        // the initial sync clears admin.system.users for a moment
        Map<String, Object> drop = new java.util.LinkedHashMap<>();
        drop.put("dropUser", "bob");
        drop.put("$db", "db1");
        drv.readSingleAnswer(drv.runCommand(
                new de.caluga.morphium.driver.commands.GenericCommand(drv).setCmdData(drop).setDb("db1")));

        initialSync.set(true);
        now.addAndGet(5000);
        assertThat(rl.storedRoles(bob)).as("last known roles stay in force during initial sync").isEqualTo(before);

        initialSync.set(false);
        assertThat(rl.storedRoles(bob)).as("after the sync the missing user has no roles").isNull();
    }

    @Test
    public void cacheStaysBounded() {
        RoleLookup rl = lookup();

        for (int i = 0; i < RoleLookup.MAX_ENTRIES + 50; i++) {
            rl.storedRoles(new AuthenticatedUser("db1", "u" + i));
        }

        assertThat(rl.cachedUsers()).isLessThanOrEqualTo(RoleLookup.MAX_ENTRIES);
    }

    @Test
    public void nullUserHasNoRoles() {
        RoleLookup rl = lookup();

        assertThat(rl.userDocument(null)).isNull();
        assertThat(rl.storedRoles(null)).isNull();
    }
}
