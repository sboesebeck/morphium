package de.caluga.test.morphium;

import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.config.Settings;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GitHub #577: {@code Settings.equals} compares every field that is not {@code @Transient}.
 */
@Tag("core")
public class SettingsEqualsTest {

    /** One fresh instance of every settings object a config holds. */
    private static List<Settings> settingsOf(MorphiumConfig cfg) throws Exception {
        List<Settings> ret = new ArrayList<>();

        for (Method m : MorphiumConfig.class.getMethods()) {
            if (m.getParameterCount() == 0 && Settings.class.isAssignableFrom(m.getReturnType())) {
                ret.add((Settings) m.invoke(cfg));
            }
        }

        return ret;
    }

    private static List<Field> comparedFields(Class<?> cls) {
        List<Field> ret = new ArrayList<>();

        for (Field f : cls.getDeclaredFields()) {
            if (!Modifier.isStatic(f.getModifiers()) && !f.isAnnotationPresent(Transient.class)) {
                f.setAccessible(true);
                ret.add(f);
            }
        }

        return ret;
    }

    private static Object otherValue(Field f, Object v) {
        Class<?> t = f.getType();

        if (t.isEnum()) {
            Object[] c = t.getEnumConstants();
            return c[0].equals(v) ? c[1] : c[0];
        }

        if (t == int.class || t == Integer.class) {
            return Integer.valueOf(4711).equals(v) ? 4712 : 4711;
        }

        if (t == long.class || t == Long.class) {
            return Long.valueOf(4711).equals(v) ? 4712L : 4711L;
        }

        if (t == boolean.class || t == Boolean.class) {
            return !Boolean.TRUE.equals(v);
        }

        if (t == String.class) {
            return v + "x";
        }

        if (List.class.isAssignableFrom(t)) {
            List<Object> ret = v == null ? new ArrayList<>() : new ArrayList<>((List<?>) v);
            ret.add("x");
            return ret;
        }

        throw new IllegalStateException("no test value for " + f);
    }

    @Test
    public void everyFieldCounts() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();

        for (Settings original : settingsOf(cfg)) {
            for (Field f : comparedFields(original.getClass())) {
                Settings changed = original.copy();
                assertThat(changed).as("unchanged copy of %s", original.getClass().getSimpleName()).isEqualTo(original);
                assertThat(changed.hashCode()).isEqualTo(original.hashCode());

                f.set(changed, otherValue(f, f.get(original)));
                assertThat(changed).as("%s differs", f).isNotEqualTo(original);
                assertThat(original).as("%s differs (other way round)", f).isNotEqualTo(changed);
            }
        }
    }

    @Test
    public void nullFieldsDoNotEndTheComparison() throws Exception {
        MorphiumConfig a = new MorphiumConfig();
        MorphiumConfig b = new MorphiumConfig();

        for (Settings s : settingsOf(a)) {
            for (Field f : comparedFields(s.getClass())) {
                if (!f.getType().isPrimitive()) {
                    f.set(s, null);
                }
            }
        }

        for (Settings s : settingsOf(b)) {
            for (Field f : comparedFields(s.getClass())) {
                if (!f.getType().isPrimitive()) {
                    f.set(s, null);
                }
            }
        }

        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
        b.authSettings().setAuthMechanism("MONGODB-X509");
        assertThat(a.authSettings()).isNotEqualTo(b.authSettings());
    }

    @Test
    public void configsOfDifferentDatabasesDiffer() {
        MorphiumConfig a = new MorphiumConfig();
        MorphiumConfig b = a.createCopy();
        assertThat(b).isEqualTo(a);
        assertThat(b.hashCode()).isEqualTo(a.hashCode());

        b.connectionSettings().setDatabase("another_db");
        assertThat(b).isNotEqualTo(a);
    }
}
