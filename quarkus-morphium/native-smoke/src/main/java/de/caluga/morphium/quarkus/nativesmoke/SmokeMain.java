package de.caluga.morphium.quarkus.nativesmoke;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.Collations;
import de.caluga.morphium.driver.inmem.JsSandbox;
import de.caluga.morphium.driver.wireprotocol.Compressors;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import io.quarkus.runtime.Quarkus;
import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.annotations.QuarkusMain;
import jakarta.inject.Inject;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * MOR-225: what a native image of a Morphium application has to do, and nothing else. It prints lines that start with {@code SMOKE }; scripts/native/check-native-image.sh
 * starts the image twice and compares them.
 *
 * <ul>
 * <li>{@code SMOKE ids}: five {@link MorphiumId}s created by the process (#612: all processes of one image created the same ones)
 * <li>{@code SMOKE stored} and {@code SMOKE found}: an entity is stored and read back through the InMemoryDriver
 * <li>{@code SMOKE js} with the argument {@code js}, and {@code SMOKE zstd roundtrip} with the argument {@code zstd}: the optional library is in the image and works
 * <li>{@code SMOKE icu} with the argument {@code icu}: a collation compares with icu4j, not with {@code java.text.Collator}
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
        public int run(String... args) throws Exception {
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
                byte[] data = "smoke-zstd ".repeat(1000).getBytes(StandardCharsets.UTF_8);
                OpCompressed out = new OpCompressed();
                out.setOriginalOpCode(2013);
                out.setUncompressedSize(data.length);
                out.setCompressorId(OpCompressed.COMPRESSOR_ZSTD);
                out.setCompressedMessage(data);          // getPayload() compresses
                byte[] payload = out.getPayload();
                OpCompressed in = new OpCompressed();
                in.parsePayload(payload, 0);             // decompresses with ZstdInputStreamNoFinalizer
                System.out.println("SMOKE zstd roundtrip " + (payload.length < data.length && Arrays.equals(data, in.getCompressedMessage())));
            }

            if (List.of(args).contains("icu")) {
                // java.text.Collator holds the Cyrillic a and A for different at strength 2
                // the second one needs the data file of the locale
                boolean root = Collations.of(Map.of("locale", "en", "strength", 2)).equal("\u0430", "\u0410");
                boolean german = Collations.of(Map.of("locale", "de@collation=phonebook", "strength", 1)).equal("\u00e4", "ae");
                System.out.println("SMOKE icu " + (root && german));
            }

            return 0;
        }
    }
}
