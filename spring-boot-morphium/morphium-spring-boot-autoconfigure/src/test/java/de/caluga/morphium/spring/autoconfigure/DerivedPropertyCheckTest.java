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
