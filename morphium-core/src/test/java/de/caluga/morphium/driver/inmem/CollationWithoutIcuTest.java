package de.caluga.morphium.driver.inmem;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** GH-709: icu4j is optional. The class path without its jar is loaded apart, and collations work there on {@code java.text.Collator}. */
@Tag("inmemory")
public class CollationWithoutIcuTest {

    /** surefire may hand the class path over in the manifest of a jar of its own */
    private static List<URL> classPathUrls() throws Exception {
        List<URL> urls = new ArrayList<>();

        for (String entry : System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))) {
            String manifestPath = null;

            if (entry.endsWith(".jar") && new File(entry).getName().startsWith("surefire")) {
                try (JarFile jar = new JarFile(entry)) {
                    manifestPath = jar.getManifest().getMainAttributes().getValue(Attributes.Name.CLASS_PATH);
                }
            }

            if (manifestPath == null) {
                urls.add(new File(entry).toURI().toURL());
            } else {
                URI base = new File(entry).toURI();

                for (String part : manifestPath.split(" ")) {
                    urls.add(base.resolve(part).toURL());
                }
            }
        }

        return urls;
    }

    @Test
    void collationsWorkWithoutIcu() throws Exception {
        List<URL> urls = new ArrayList<>();
        boolean removed = false;

        for (URL url : classPathUrls()) {
            if (url.getPath().contains("/com/ibm/icu/icu4j/")) {
                removed = true;
            } else {
                urls.add(url);
            }
        }

        assertTrue(removed, "icu4j is not on the class path of the tests, so this proves nothing: " + urls);
        ClassLoader before = Thread.currentThread().getContextClassLoader();

        try (URLClassLoader without = new URLClassLoader(urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader())) {
            Thread.currentThread().setContextClassLoader(without);
            assertThrows(ClassNotFoundException.class, () -> without.loadClass("com.ibm.icu.text.Collator"));
            Class<?> collations = without.loadClass(Collations.class.getName());
            assertTrue(collations != Collations.class);
            Method of = collations.getMethod("of", Map.class);
            Field counter = collations.getDeclaredField("APPROXIMATION_WARNINGS");
            counter.setAccessible(true);
            AtomicInteger warnings = (AtomicInteger) counter.get(null);

            of.invoke(null, Map.of("locale", "en"));
            assertEquals(0, warnings.get(), "a plain locale is not warned about");
            Object secondary = of.invoke(null, Map.of("locale", "en", "strength", 2));
            Object primary = of.invoke(null, Map.of("locale", "en", "strength", 1));
            assertEquals(1, warnings.get(), "one warning for the JVM");
            assertEquals("JdkStringCollator", secondary.getClass().getSimpleName());

            Method equal = without.loadClass(StringCollator.class.getName()).getMethod("equal", String.class, String.class);
            assertTrue((boolean) equal.invoke(secondary, "a", "A"));
            assertFalse((boolean) equal.invoke(secondary, "e", "\u00e9"));
            assertTrue((boolean) equal.invoke(primary, "e", "\u00e9"));

            // what $merge compares an index collation by: explicit defaults are absent ones
            Method spec = collations.getDeclaredMethod("effectiveSpec", Map.class);
            spec.setAccessible(true);
            assertEquals(spec.invoke(null, Map.of("locale", "en")), spec.invoke(null, Map.of("locale", "en", "strength", 3, "numericOrdering", false)));
            assertFalse(spec.invoke(null, Map.of("locale", "en")).equals(spec.invoke(null, Map.of("locale", "en", "strength", 2))));
            assertEquals("simple", spec.invoke(null, Map.of("locale", "simple")));

            Class<?> driverClass = without.loadClass(InMemoryDriver.class.getName());
            Object driver = driverClass.getConstructor().newInstance();

            try {
                driverClass.getMethod("connect").invoke(driver);
                List<Map<String, Object>> docs = new ArrayList<>();
                docs.add(new LinkedHashMap<>(Map.of("_id", 1, "s", "a")));
                docs.add(new LinkedHashMap<>(Map.of("_id", 2, "s", "A")));
                docs.add(new LinkedHashMap<>(Map.of("_id", 3, "s", "b")));
                driverClass.getMethod("insert", String.class, String.class, List.class, Map.class).invoke(driver, "noicu", "c", docs, null);
                List<?> found = (List<?>) driverClass.getMethod("find", String.class, String.class, Map.class, Map.class, Map.class, Map.class, int.class, int.class)
                                .invoke(driver, "noicu", "c", Map.of("s", "a"), Map.of("s", 1), null, Map.of("locale", "en", "strength", 2), 0, 0);
                assertEquals(2, found.size());
            } finally {
                driverClass.getMethod("close").invoke(driver);
            }
        } finally {
            Thread.currentThread().setContextClassLoader(before);
        }
    }
}
