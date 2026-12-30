package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * MOR-174 and MOR-227: the literals {@code true} and {@code false} are operands like a number or a quoted string, in every place where an operand stands: after {@code =},
 * in {@code IN}, after {@code BETWEEN}, and after the ordering operators. {@code x >= true} was {@code x >= null} (it matched the rows whose field is null), and
 * {@code IN (true)} and {@code BETWEEN false AND true} were refused as a bare name. The answers are those of mongod for a boolean operand: a boolean is compared with
 * booleans only, false before true.
 */
class JdqlBooleanLiteralTest {

    @Entity
    static class Flag {
        @Id
        private String id;
        private String name;
        private Boolean active;

        Flag() {}

        Flag(String id, String name, Boolean active) {
            this.id = id;
            this.name = name;
            this.active = active;
        }
    }

    static class FlagRepo extends AbstractMorphiumRepository<Flag, String> {
        FlagRepo(Morphium morphium) {
            super(new RepositoryMetadata(Flag.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    private Morphium morphium;
    private FlagRepo repo;

    @BeforeEach
    void setUp() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("mor174_" + System.nanoTime());
        cfg.clusterSettings().addHostToSeed("localhost");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        morphium = new Morphium(cfg);
        repo = new FlagRepo(morphium);
        morphium.store(new Flag("j1", "alpha", true));
        morphium.store(new Flag("j2", "beta", false));
        morphium.store(new Flag("j3", "true", true));
        // a document whose fields are null: what x >= null matches
        morphium.store(new Flag("j4", null, null));
    }

    @AfterEach
    void tearDown() {
        morphium.close();
    }

    @SuppressWarnings("unchecked")
    private List<String> ids(String jdql, Object... args) {
        Object result = JdqlMethodBridge.executeJdql(repo, jdql, "", -1, -1, -1, -1, args, false, false, false, false, false, "", false, null);
        return ((List<Flag>) result).stream().map(f -> f.id).sorted().toList();
    }

    @Test
    @DisplayName("the ordering operators take the literal as an operand: a boolean is compared with booleans, false before true")
    void orderingOperators() {
        assertThat(ids("WHERE active = true")).containsExactly("j1", "j3");
        assertThat(ids("WHERE active >= true")).containsExactly("j1", "j3");
        assertThat(ids("WHERE active > false")).containsExactly("j1", "j3");
        assertThat(ids("WHERE active > true")).isEmpty();
        assertThat(ids("WHERE active < true")).containsExactly("j2");
        assertThat(ids("WHERE active <= false")).containsExactly("j2");
        // the same texts with a parameter
        assertThat(ids("WHERE active >= ?1", true)).containsExactly("j1", "j3");
        assertThat(ids("WHERE active < ?1", true)).containsExactly("j2");
    }

    @Test
    @DisplayName("x >= true on a field that is no boolean answers nothing and is not x >= null")
    void aFieldOfAnotherTypeIsNotComparedWithNull() {
        assertThat(ids("WHERE name >= true")).isEmpty();
        assertThat(ids("WHERE name > false")).isEmpty();
        assertThat(ids("WHERE name <= true")).isEmpty();
        assertThat(ids("WHERE name < false")).isEmpty();
    }

    @Test
    @DisplayName("IN and NOT IN take the literals")
    void inAndNotIn() {
        assertThat(ids("WHERE active IN (true)")).containsExactly("j1", "j3");
        assertThat(ids("WHERE active IN (true, false)")).containsExactly("j1", "j2", "j3");
        assertThat(ids("WHERE active NOT IN (true)")).containsExactly("j2", "j4");
        assertThat(ids("WHERE active IN (false, ?1)", true)).containsExactly("j1", "j2", "j3");
        // a string that reads true is no boolean
        assertThat(ids("WHERE name IN ('true')")).containsExactly("j3");
        assertThat(ids("WHERE name IN (true)")).isEmpty();
    }

    @Test
    @DisplayName("BETWEEN takes the literals, and answers what the same query with parameters answers")
    void between() {
        assertThat(ids("WHERE active BETWEEN true AND true")).containsExactly("j1", "j3");
        assertThat(ids("WHERE active BETWEEN false AND true")).containsExactly("j1", "j2", "j3");
        assertThat(ids("WHERE active BETWEEN false AND true")).isEqualTo(ids("WHERE active BETWEEN ?1 AND ?2", false, true));
        assertThat(ids("WHERE active NOT BETWEEN false AND false")).containsExactly("j1", "j3");
        assertThat(ids("WHERE name BETWEEN true AND true")).isEmpty();
    }

    @Test
    @DisplayName("LIKE true answers what LIKE with the parameter true answers: the pattern is the text of the operand")
    void like() {
        assertThat(ids("WHERE name LIKE true")).containsExactly("j3");
        assertThat(ids("WHERE name LIKE true")).isEqualTo(ids("WHERE name LIKE ?1", true));
        assertThat(ids("WHERE name LIKE 'tr%'")).containsExactly("j3");
    }
}
