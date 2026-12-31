package de.caluga.morphium.spring.autoconfigure;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.data.MorphiumRepository;
import de.caluga.morphium.data.RepositoryMetadata;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.lang.reflect.Proxy;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** GH-695: a derived method with a property that the entity does not have is refused when the repository is created */
@SpringBootTest(classes = TestApplication.class)
@ActiveProfiles("test")
class DerivedPropertyCheckTest {

    // none of these is annotated with @Repository: the scan must not pick them up
    interface TypoIsNull extends MorphiumRepository<TestEntity, MorphiumId> {
        long deleteByStatsIsNull();
    }

    interface TypoNot extends MorphiumRepository<TestEntity, MorphiumId> {
        long deleteByStatsNot(String status);
    }

    interface TypoOrIsNull extends MorphiumRepository<TestEntity, MorphiumId> {
        long deleteByStatusOrNmaeIsNull(String status);
    }

    @de.caluga.morphium.annotations.Entity
    static class KeyedEntity {
        @de.caluga.morphium.annotations.Id
        String key;
    }

    interface Keyed extends jakarta.data.repository.CrudRepository<KeyedEntity, String> {
        boolean existsById(String id);

        @jakarta.data.repository.Query("WHERE key = :k")
        java.util.List<KeyedEntity> findByNothingThatExists(@jakarta.data.repository.Param("k") String k);

        @jakarta.data.repository.Delete
        void deleteByWhatever(@jakarta.data.repository.By("key") String key);

        default long countByWhatever() {
            return 0;
        }
    }

    interface TwoEntities extends jakarta.data.repository.CrudRepository<TestEntity, MorphiumId> {
        java.util.List<OtherEntity> findByLabel(String label);
    }

    interface TypoOrderByName extends MorphiumRepository<TestEntity, MorphiumId> {
        java.util.List<TestEntity> findByStatusOrderByNmaeAsc(String status);
    }

    interface TypoOrderByAnnotation extends MorphiumRepository<TestEntity, MorphiumId> {
        @jakarta.data.repository.OrderBy("nmae")
        java.util.List<TestEntity> findByStatus(String status);
    }

    interface UpdateUnknownCondition extends MorphiumRepository<TestEntity, MorphiumId> {
        long updateByNmae(String nmae, @jakarta.data.repository.Param("status") String status);
    }

    interface UpdateUnknownValue extends MorphiumRepository<TestEntity, MorphiumId> {
        long updateByName(String name, @jakarta.data.repository.Param("stats") String stats);
    }

    interface UpdateWrongReturn extends MorphiumRepository<TestEntity, MorphiumId> {
        String updateByName(String name, @jakarta.data.repository.Param("status") String status);
    }

    @Autowired
    Morphium morphium;

    @BeforeEach
    void fill() {
        morphium.clearCollection(TestEntity.class);
        for (int i = 0; i < 3; i++) {
            morphium.store(new TestEntity("n" + i, "active", i));
        }
    }

    private <R> R create(Class<R> type) {
        var handler = new MorphiumRepositoryInvocationHandler(morphium, new RepositoryMetadata(TestEntity.class, MorphiumId.class, "id"), type);
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }

    /** the data first: whatever happens to the typo, no document may be deleted */
    private <R> void assertRefused(Class<R> type, Consumer<R> call, String property) {
        Exception refusal = null;

        try {
            call.accept(create(type));
        } catch (IllegalStateException e) {
            refusal = e;
        }

        assertEquals(3, morphium.createQueryFor(TestEntity.class).countAll(), "documents were deleted");
        assertTrue(refusal != null && refusal.getMessage().contains(property), "not refused: " + refusal);
        assertThrows(IllegalStateException.class, () -> create(type), "refused when the repository is created");
    }

    @Test
    void onlyDerivedMethodsAreChecked() {
        var handler = new MorphiumRepositoryInvocationHandler(morphium, new RepositoryMetadata(KeyedEntity.class, String.class, "key"), Keyed.class);
        Keyed keyed = (Keyed) Proxy.newProxyInstance(Keyed.class.getClassLoader(), new Class<?>[] {Keyed.class}, handler);
        morphium.clearCollection(KeyedEntity.class);
        KeyedEntity e = new KeyedEntity();
        e.key = "a";
        morphium.store(e);

        assertTrue(keyed.existsById("a"));
    }

    @Test
    void aMethodIsCheckedAgainstTheEntityThatItWorksOn() {
        create(TwoEntities.class);
    }

    @Test
    void anUnknownOrderIsRefusedWhenTheRepositoryIsCreated() {
        assertThrows(IllegalStateException.class, () -> create(TypoOrderByName.class));
        assertThrows(IllegalStateException.class, () -> create(TypoOrderByAnnotation.class));
    }

    @Test
    void theMessagesOfADerivedUpdateSaySo() {
        for (Class<?> type : new Class<?>[] {UpdateUnknownCondition.class, UpdateUnknownValue.class, UpdateWrongReturn.class}) {
            String message = assertThrows(IllegalStateException.class, () -> create(type)).getMessage();
            assertTrue(message.startsWith(type.getName().replace('$', '.')) || message.startsWith(type.getName()), message);
            assertTrue(message.contains("(derived update): "), message);
            assertTrue(!message.contains("@AtomicUpdate on"), message);
        }
    }

    @Test
    void typoWithIsNull() {
        assertRefused(TypoIsNull.class, TypoIsNull::deleteByStatsIsNull, "stats");
    }

    @Test
    void typoWithNot() {
        assertRefused(TypoNot.class, r -> r.deleteByStatsNot("active"), "stats");
    }

    @Test
    void typoInOneBranchOfOr() {
        assertRefused(TypoOrIsNull.class, r -> r.deleteByStatusOrNmaeIsNull("nothing"), "nmae");
    }
}
