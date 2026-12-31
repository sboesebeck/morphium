package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * MOR-223: a write that stores nothing leaves no new collection behind, where mongod leaves none.
 * Measured on mongod 9.0.4: refused inserts and writes without a match create nothing, refused
 * upserts create the collection.
 */
@Tag("inmemory")
public class RefusedWriteCollectionTest {

    private static final String DB = "refused_writes";

    private InMemoryDriver drv;

    @BeforeEach
    public void setUp() {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        drv.close();
    }

    private static Map<String, Object> tooDeep() {
        Map<String, Object> doc = Doc.of("x", 1);

        for (int i = 0; i < 250; i++) {
            doc = Doc.of("a", doc);
        }

        return doc;
    }

    private static Map<String, Object> tooLarge() {
        return Doc.of("x", "y".repeat(17 * 1024 * 1024));
    }

    private List<String> collections() {
        return drv.listCollections(DB, null);
    }

    @Test
    public void anUnorderedInsertOfRefusedDocumentsCreatesNoCollection() throws Exception {
        List<Map<String, Object>> errors = drv.insert(DB, "c", List.of(tooDeep(), tooLarge()), null, false);

        assertThat(errors).extracting(e -> e.get("code")).containsExactly(15, 10334);
        assertThat(collections()).isEmpty();
    }

    @Test
    public void anOrderedInsertOfARefusedDocumentCreatesNoCollection() throws Exception {
        assertThat(drv.insert(DB, "deep", List.of(tooDeep()), null, true)).hasSize(1);
        assertThatThrownBy(() -> drv.insert(DB, "large", List.of(tooLarge()), null, true))
                .isInstanceOf(MorphiumDriverException.class);
        assertThat(collections()).isEmpty();
    }

    @Test
    public void oneAcceptedDocumentCreatesTheCollection() throws Exception {
        drv.insert(DB, "c", List.of(tooDeep(), Doc.of("x", 1)), null, false);

        assertThat(collections()).containsExactly("c");
    }

    @Test
    public void anUpdateWithoutAMatchCreatesNoCollection() throws Exception {
        assertThat(drv.update(DB, "one", Doc.of("a", 1), null, Doc.of("$set", Doc.of("b", 1)), false, false, null, null).get("n"))
                .isEqualTo(0);
        drv.update(DB, "many", Doc.of(), null, Doc.of("$set", Doc.of("b", 1)), true, false, null, null);
        drv.update(DB, "replace", Doc.of(), null, Doc.of("b", 1), false, false, null, null);
        drv.findAndOneAndUpdate(DB, "fam", Doc.of(), Doc.of("$set", Doc.of("b", 1)), null, null);
        drv.delete(DB, "del", Doc.of(), null, true, null, null);

        assertThat(collections()).isEmpty();
    }

    /** As on mongod: a refused upsert has created the collection. */
    @Test
    public void aRefusedUpsertCreatesTheCollection() {
        assertThatThrownBy(() -> drv.update(DB, "up", Doc.of("a", "text"), null, Doc.of("$inc", Doc.of("a", 1)),
                false, true, null, null)).isInstanceOf(MorphiumDriverException.class);

        assertThat(collections()).containsExactly("up");
    }

    /** MOR-163: the stored user document is not the caller's maps, on a secondary it cannot be either. */
    @Test
    public void theStoredUserIsACopyOfTheCommand() throws Exception {
        Doc customData = Doc.of("team", "a");
        Doc role = Doc.of("role", "read", "db", DB);
        java.util.List<Object> roles = new java.util.ArrayList<>(List.of(role));
        drv.runCommand(new de.caluga.morphium.driver.commands.GenericCommand(drv).fromMap(Doc.of("createUser", "copy",
                "pwd", "secret", "roles", roles, "customData", customData, "$db", DB)));

        customData.put("team", "changed");
        role.put("role", "changedRole");

        List<Map<String, Object>> stored = drv.find("admin", "system.users", Doc.of("user", "copy"), null, null, 0, 0);
        assertThat(stored).hasSize(1);
        assertThat(stored.toString()).doesNotContain("changed");

        Doc newData = Doc.of("team", "b");
        drv.runCommand(new de.caluga.morphium.driver.commands.GenericCommand(drv).fromMap(Doc.of("updateUser", "copy",
                "customData", newData, "$db", DB)));
        newData.put("team", "changed");

        assertThat(drv.find("admin", "system.users", Doc.of("user", "copy"), null, null, 0, 0).toString())
                .doesNotContain("changed");
    }
}
