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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An unquoted enum constant in a condition ({@code status = PENDING}): accepted for an enum field that has the constant, a clear error otherwise. Runs on the InMemoryDriver.
 */
class JdqlBareEnumConstantTest {

    enum Kind { PRIME, COMPOSITE, ONE }

    @Entity
    static class Num {
        @Id
        private long id;
        private boolean odd;
        private Kind kind;
        private String hex;
        private String note;

        Num() {}

        Num(long id, boolean odd, Kind kind, String hex, String note) {
            this.id = id;
            this.odd = odd;
            this.kind = kind;
            this.hex = hex;
            this.note = note;
        }

        long id() { return id; }
    }

    static class NumRepo extends AbstractMorphiumRepository<Num, Long> {
        NumRepo(Morphium morphium) {
            super(new RepositoryMetadata(Num.class, Long.class, "id"));
            setMorphium(morphium);
        }
    }

    private Morphium morphium;
    private NumRepo repo;

    @BeforeEach
    void setUp() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("bareenum_" + System.nanoTime());
        cfg.clusterSettings().addHostToSeed("localhost");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        morphium = new Morphium(cfg);
        repo = new NumRepo(morphium);
        morphium.store(new Num(1, true, Kind.ONE, "31", "plain"));
        morphium.store(new Num(2, false, Kind.PRIME, "32", "it's"));
        morphium.store(new Num(3, true, Kind.PRIME, "33", "a=b"));
        morphium.store(new Num(4, false, Kind.COMPOSITE, "34", " ORDER BY isn't a keyword"));
        morphium.store(new Num(5, true, Kind.PRIME, "4a", null));
        morphium.store(new Num(6, false, Kind.COMPOSITE, "4b", "x"));
    }

    @AfterEach
    void tearDown() {
        morphium.close();
    }

    @SuppressWarnings("unchecked")
    private List<Long> ids(String jdql, Object... args) {
        StringBuilder spec = new StringBuilder();

        for (int i = 0; i < args.length; i++) {
            spec.append(i == 0 ? "" : ",").append("p").append(i + 1).append(':').append(i);
        }

        Object result = JdqlMethodBridge.executeJdql(repo, jdql, spec.toString(), -1, -1, -1, -1, args, false, false, false, false, false, "", false, null);
        return ((List<Num>) result).stream().map(Num::id).sorted().toList();
    }

    @Test
    @DisplayName("status = PRIME: the bare name is the constant of the enum field")
    void bareConstantEquals() {
        assertThat(ids("WHERE kind = PRIME")).containsExactly(2L, 3L, 5L);
        assertThat(ids("WHERE kind <> PRIME")).containsExactly(1L, 4L, 6L);
        assertThat(ids("WHERE kind = COMPOSITE AND id > 4")).containsExactly(6L);
    }

    @Test
    @DisplayName("a bare constant works in an IN list, next to a parameter and a quoted name")
    void bareConstantInList() {
        assertThat(ids("WHERE kind IN (PRIME, ONE)")).containsExactly(1L, 2L, 3L, 5L);
        assertThat(ids("WHERE kind NOT IN (PRIME, ONE)")).containsExactly(4L, 6L);
        assertThat(ids("WHERE kind IN (PRIME, 'ONE', :p1)", Kind.COMPOSITE)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
    }

    @Test
    @DisplayName("a name that is not a constant of the enum is refused with the constants that exist")
    void typoIsRefused() {
        assertThatThrownBy(() -> ids("WHERE kind = PRIM"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("PRIM")
                .hasMessageContaining("not a constant")
                .hasMessageContaining("COMPOSITE");
        assertThatThrownBy(() -> ids("WHERE kind IN (PRIME, ONES)")).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ONES");
    }

    @Test
    @DisplayName("a bare name for a field that is not an enum is refused, not taken as text")
    void bareNameForOtherFieldIsRefused() {
        assertThatThrownBy(() -> ids("WHERE hex = abc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("abc")
                .hasMessageContaining("not an enum")
                .hasMessageContaining("'abc'");
    }

    @Test
    @DisplayName("the build-time check lets a bare name pass, the parser still refuses what is no name")
    void parserStillRefusesNonsense() {
        assertThat(JdqlOperands.check("WHERE kind = PRIME")).isNull();
        assertThat(JdqlOperands.check("WHERE kind = PRIME garbage")).contains("neither a parameter");
        assertThat(JdqlOperands.check("WHERE kind == PRIME")).contains("neither a parameter");
    }
}
