package de.caluga.morphium.config;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;

/**
 * Redaction of settings marked with {@link Secret} and of connection URIs.
 */
public final class Secrets {

    /** What a secret value is shown as. */
    public static final String MASK = "***";

    private Secrets() {
    }

    /**
     * Replaces the userinfo (user name and password) of a connection URI with {@link #MASK}. A URI without userinfo
     * is returned unchanged. When the value contains an {@code @} but where the userinfo ends cannot be told (not a
     * URI, or a {@code /}, {@code ?} or {@code #} before the last {@code @}, as in a password that is not percent
     * encoded), the whole value is replaced.
     *
     * @param uri the URI, may be {@code null}
     * @return the URI without its userinfo
     */
    public static String redactUri(String uri) {
        if (uri == null) {
            return null;
        }

        int at = uri.lastIndexOf('@');

        if (at < 0) {
            return uri;
        }

        int scheme = uri.indexOf("://");

        if (scheme < 0 || scheme + 3 > at) {
            return MASK;
        }

        try {
            new URI(uri);
        } catch (URISyntaxException e) {
            return MASK;
        }

        for (int i = scheme + 3; i < at; i++) {
            char c = uri.charAt(i);

            if (c == '/' || c == '?' || c == '#') {
                return MASK;
            }
        }

        return uri.substring(0, scheme + 3) + MASK + uri.substring(at);
    }

    /**
     * How the value of a field may be shown: unchanged unless the field is marked with {@link Secret}.
     *
     * @param field a settings field
     * @param value its value, may be {@code null}
     * @return the value to show
     */
    public static Object redact(Field field, Object value) {
        Secret secret = field.getAnnotation(Secret.class);

        if (secret == null || value == null) {
            return value;
        }

        return secret.uri() ? redactUri(value.toString()) : MASK;
    }

    /**
     * The settings object with its secrets masked: the object itself when it has none set, otherwise a copy.
     *
     * @param settings the settings, not changed
     * @return an object that can be serialized for display
     */
    public static <T extends Settings> T masked(T settings) {
        List<Field> secrets = new ArrayList<>();

        for (Class<?> c = settings.getClass(); c != Settings.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (!Modifier.isStatic(f.getModifiers()) && f.isAnnotationPresent(Secret.class)) {
                    f.setAccessible(true);
                    secrets.add(f);
                }
            }
        }

        try {
            T copy = null;

            for (Field f : secrets) {
                Object value = f.get(settings);

                if (value != null) {
                    if (copy == null) {
                        copy = settings.copy();
                    }

                    f.set(copy, redact(f, value));
                }
            }

            return copy == null ? settings : copy;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("Cannot mask " + settings.getClass().getName(), e);
        }
    }
}
