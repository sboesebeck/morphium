package de.caluga.morphium.quarkus.nativesmoke;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.JsSandbox;
import de.caluga.morphium.driver.wireprotocol.Compressors;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import io.quarkus.runtime.Quarkus;
import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.annotations.QuarkusMain;
import jakarta.inject.Inject;

import java.util.List;

/**
 * MOR-225: what a native image of a Morphium application has to do, and nothing else. It prints lines that start with {@code SMOKE }; scripts/native/check-native-image.sh
 * starts the image twice and compares them.
 *
 * <ul>
 * <li>{@code SMOKE ids}: five {@link MorphiumId}s created by the process (#612: all processes of one image created the same ones)
 * <li>{@code SMOKE stored} and {@code SMOKE found}: an entity is stored and read back through the InMemoryDriver
 * <li>{@code SMOKE js} with the argument {@code js}, and {@code SMOKE zstd} with the argument {@code zstd}: the optional library is in the image and works
 * </ul>
 */
@QuarkusMain
public class SmokeMain {

    public static void main(String[] args) {
        Quarkus.run(Run.class, args);
    }

    public static class Run implements QuarkusApplication {
        @Inject
        Morphium morphium;

        @Override
        public int run(String... args) {
            StringBuilder ids = new StringBuilder();

            for (int i = 0; i < 5; i++) {
                ids.append(i == 0 ? "" : ",").append(new MorphiumId());
            }

            System.out.println("SMOKE ids " + ids);

            SmokeEntity entity = new SmokeEntity();
            entity.name = "smoke";
            entity.counter = 7;
            morphium.store(entity);
            System.out.println("SMOKE stored " + entity.id);

            SmokeEntity found = morphium.createQueryFor(SmokeEntity.class).f("name").eq("smoke").get();
            System.out.println("SMOKE found " + (found != null && found.counter == 7 && entity.id.equals(found.id)));

            if (List.of(args).contains("js")) {
                System.out.println("SMOKE js " + JsSandbox.evaluateFunction("function(a, b) { return a + b; }", List.of(40, 2)));
            }

            if (List.of(args).contains("zstd")) {
                Compressors.requireAvailable(OpCompressed.COMPRESSOR_ZSTD);
                System.out.println("SMOKE zstd available");
            }

            return 0;
        }
    }
}
