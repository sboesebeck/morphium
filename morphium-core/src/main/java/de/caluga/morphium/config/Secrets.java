package de.caluga.morphium.config;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Redaction of settings marked with {@link Secret} and of connection URIs.
 */
public final class Secrets {

    /** What a secret value is shown as. */
    public static final String MASK = "***";

    /** One entry of a host list: a name or IPv4 address, or an IPv6 address in brackets, with an optional numeric port. */
    private static final Pattern HOST_ENTRY = Pattern.compile("\\s*(?:(?:[A-Za-z0-9._-]+|\\[[0-9A-Fa-f:.]+(?:%[A-Za-z0-9._-]+)?\\])(?::[0-9]+)?)?\\s*");
    /** A colon that is followed by something else than a port number. */
    private static final Pattern NON_NUMERIC_AFTER_COLON = Pattern.compile(":(?![0-9]+(?:[,/?#]|$))");

    private Secrets() {
    }

    /**
     * Makes a connection URI showable:
     * <ul>
     * <li>The userinfo (user name and password) is replaced with {@link #MASK}.</li>
     * <li>Without an {@code @}, the authority (between {@code scheme://} and the first {@code /}, {@code ?} or
     * {@code #}) is shown only if it is a list of {@code host}, {@code host:port}, {@code [ipv6]} or
     * {@code [ipv6]:port}; otherwise it is replaced as a whole, as it can be a userinfo whose host is missing
     * ({@code mongodb://user:password}). A value without {@code scheme://} that has a colon not followed by a number
     * is replaced entirely.</li>
     * <li>With an {@code @}, the whole value is replaced when it is ambiguous where the userinfo ends: not a URI, or a
     * {@code /}, {@code ?} or {@code #} before the last {@code @}, as in a password that is not percent encoded. This
     * also hides a URI that has no userinfo but an {@code @} further back ({@code mongodb://host/db?x=a@b}).</li>
     * <li>With an {@code @}, the hosts behind it are shown only if they are such a host list as well; otherwise the
     * whole authority is replaced ({@code mongodb://user:a@b:secret}).</li>
     * </ul>
     * Secrets in the query options of a URI are <b>not</b> redacted.
     *
     * @param uri the URI, may be {@code null}
     * @return the URI as it may be shown
     */
    public static String redactUri(String uri) {
        if (uri == null) {
            return null;
        }

        int at = uri.lastIndexOf('@');

        int scheme = uri.indexOf("://");

        if (at < 0) {
            return redactAuthority(uri, scheme);
        }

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

        // the hosts after the userinfo: shown only if they are a clean host list, a password with a raw '@' in it
        // would otherwise end up here (mongodb://user:a@b:secret)
        int end = at + 1;

        while (end < uri.length() && "/?#".indexOf(uri.charAt(end)) < 0) {
            end++;
        }

        for (String entry : uri.substring(at + 1, end).split(",", -1)) {
            if (!HOST_ENTRY.matcher(entry).matches()) {
                return uri.substring(0, scheme + 3) + MASK + uri.substring(end);
            }
        }

        return uri.substring(0, scheme + 3) + MASK + uri.substring(at);
    }

    private static String redactAuthority(String uri, int scheme) {
        if (scheme < 0) {
            return NON_NUMERIC_AFTER_COLON.matcher(uri).find() ? MASK : uri;
        }

        int start = scheme + 3;
        int end = start;

        while (end < uri.length() && "/?#".indexOf(uri.charAt(end)) < 0) {
            end++;
        }

        for (String entry : uri.substring(start, end).split(",", -1)) {
            if (!HOST_ENTRY.matcher(entry).matches()) {
                return uri.substring(0, start) + MASK + uri.substring(end);
            }
        }

        return uri;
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
