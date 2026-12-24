package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A repository (a derived query and a JDQL {@code @Query}) and a driver command with a map built by hand agree on an {@code Instant} when {@code useBsonDateForJavaTime} is set:
 * what the command writes, the repository finds, and what the repository's {@code save} writes, the filter of the command finds. The two ways are crossed on purpose, a test that
 * reads with the code that wrote proves nothing for a bug that is silent. Runs on the InMemoryDriver and, with {@code MORPHIUM_TEST_MONGO=host:port}, on a standalone MongoDB with the
 * pooled driver.
 */
class RawWriteJavaTimeRepositoryTest {

    private static final Instant T1 = Instant.parse("2026-03-01T10:00:00Z");
    private static final Instant T2 = Instant.parse("2026-03-02T10:00:00Z");
    private static final Instant T3 = Instant.parse("2026-03-03T10:00:00Z");

    @Entity
    static class Lease {
        @Id
        private String id;
        private Instant expiresAt;

        Lease() {}

        Lease(String id, Instant expiresAt) {
            this.id = id;
            this.expiresAt = expiresAt;
        }

        public String getId() { return id; }
    }

    static class LeaseRepo extends AbstractMorphiumRepository<Lease, String> {
        LeaseRepo(Morphium morphium) {
            super(new RepositoryMetadata(Lease.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    static Stream<String> drivers() {
        return System.getenv("MORPHIUM_TEST_MONGO") == null ? Stream.of("inmem") : Stream.of("inmem", "mongo");
    }

    private static Morphium morphium(String driver) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("rawtime_" + System.nanoTime());
        cfg.objectMappingSettings().setUseBsonDateForJavaTime(true);

        if (driver.equals("mongo")) {
            String[] hp = System.getenv("MORPHIUM_TEST_MONGO").split(":");
            cfg.clusterSettings().addHostToSeed(hp[0], Integer.parseInt(hp[1]));
            cfg.driverSettings().setDriverName("PooledDriver");
        } else {
            cfg.clusterSettings().addHostToSeed("localhost");
            cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        }

        return new Morphium(cfg);
    }

    private static void raw(Morphium m, Map<String, Object> query, Map<String, Object> update, boolean upsert) throws Exception {
        FindAndModifyMongoCommand c = new FindAndModifyMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(Lease.class)).setQuery(query).setUpdate(update).setUpsert(upsert).setNewFlag(true);

        try {
            c.execute();
        } finally {
            c.releaseConnection();
        }
    }

    private static Lease byId(Morphium m, String id) {
        return m.createQueryFor(Lease.class).f("_id").eq(id).get();
    }

    @SuppressWarnings("unchecked")
    private static List<String> derived(LeaseRepo repo, String method, Object... args) {
        return ((List<Lease>) QueryMethodBridge.executeQuery(repo, method, args, false, false, false, false)).stream().map(Lease::getId).sorted().toList();
    }

    @SuppressWarnings("unchecked")
    private static List<String> jdql(LeaseRepo repo, String jdql, Object... args) {
        StringBuilder spec = new StringBuilder();

        for (int i = 0; i < args.length; i++) {
            spec.append(i == 0 ? "" : ",").append("p").append(i + 1).append(':').append(i);
        }

        return ((List<Lease>) JdqlMethodBridge.executeJdql(repo, jdql, spec.toString(), -1, -1, -1, -1, args, false, false, false, false, false, "", false, null)).stream().map(Lease::getId).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("a lease written by a raw upsert is found by a derived query and by a JDQL query")
    void rawWriteRepositoryFinds(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            LeaseRepo repo = new LeaseRepo(m);
            raw(m, Doc.of("_id", "a"), Doc.of("$set", Doc.of("expires_at", T1)), true);
            raw(m, Doc.of("_id", "b"), Doc.of("$set", Doc.of("expires_at", T3)), true);

            assertThat(derived(repo, "findByExpiresAtLessThan", T2)).containsExactly("a");
            assertThat(derived(repo, "findByExpiresAtGreaterThanEqual", T3)).containsExactly("b");
            assertThat(derived(repo, "findByExpiresAt", T1)).containsExactly("a");
            assertThat(jdql(repo, "WHERE expiresAt < :p1", T2)).containsExactly("a");
            assertThat(jdql(repo, "WHERE expiresAt >= :p1 AND expiresAt <= :p2", T1, T3)).containsExactly("a", "b");
            assertThat(byId(m, "a").expiresAt).isEqualTo(T1);
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @DisplayName("what the repository saved is hit by the filter of a raw conditional update")
    void repositoryWriteRawFilterHits(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            LeaseRepo repo = new LeaseRepo(m);
            m.store(new Lease("a", T1));
            m.store(new Lease("b", T3));

            // the Mongo name of the field is expires_at (the default naming of Morphium), not expiresAt
            // a lease that is expired (T1 < T2) is taken over, one that is not (T3) is left alone
            raw(m, Doc.of("_id", "a", "expires_at", Doc.of("$lt", T2)), Doc.of("$set", Doc.of("expires_at", T3)), false);
            raw(m, Doc.of("_id", "b", "expires_at", Doc.of("$lt", T2)), Doc.of("$set", Doc.of("expires_at", T1)), false);

            assertThat(byId(m, "a").expiresAt).isEqualTo(T3);
            assertThat(byId(m, "b").expiresAt).isEqualTo(T3);
            assertThat(m.createQueryFor(Lease.class).asList()).hasSize(2);
        }
    }
}
