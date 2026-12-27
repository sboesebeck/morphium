package de.caluga.test.morphium;

import de.caluga.morphium.MorphiumConfig;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * GitHub #577: every {@code xSettings().method(} in a code block of the docs has to exist, including the calls chained to it.
 * Only the method name is checked (and that nothing is chained to a void method), not the arguments.
 */
@Tag("core")
public class DocsConfigMethodsTest {

    /** "file#method" -> why the docs may name a method that does not exist. */
    private static final Map<String, String> ALLOWED = Map.of();

    private static final List<String> EXCLUDED = List.of("docs/superpowers/", "docs/research/", "docs/tasks/");
    private static final Pattern SETTINGS = Pattern.compile("\\b([a-z]\\w*Settings)\\(\\)");
    private static final Pattern GAP = Pattern.compile("(?:\\s|//[^\\n]*|/\\*.*?\\*/)*", Pattern.DOTALL);
    private static final Pattern CALL = Pattern.compile("([A-Za-z_]\\w*)\\s*\\(");

    @Test
    public void documentedSettingsMethodsExist() throws IOException {
        Path root = repositoryRoot();
        assumeTrue(root != null, "no docs directory above " + Path.of("").toAbsolutePath());

        List<Path> files = new ArrayList<>(List.of(root.resolve("README.md"), root.resolve("README.de.md")));
        try (Stream<Path> docs = Files.walk(root.resolve("docs"))) {
            docs.filter(p -> p.toString().endsWith(".md")).sorted().forEach(files::add);
        }

        Map<String, String> unused = new LinkedHashMap<>(ALLOWED);
        List<String> misses = new ArrayList<>();
        for (Path file : files) {
            String name = root.relativize(file).toString().replace('\\', '/');
            if (!Files.isRegularFile(file) || EXCLUDED.stream().anyMatch(name::startsWith)) {
                continue;
            }
            check(name, codeBlocksOnly(Files.readAllLines(file)), misses, unused);
        }

        assertThat(misses).as("%d calls in the docs do not exist:%n%s", misses.size(), String.join("\n", misses)).isEmpty();
        assertThat(unused).as("allow list entries that match nothing").isEmpty();
    }

    /** The text with everything outside fenced code blocks blanked, so that line numbers stay. */
    private static String codeBlocksOnly(List<String> lines) {
        StringBuilder code = new StringBuilder();
        String fence = null;
        for (String line : lines) {
            String bare = line.replaceFirst("^[\\s>]*", "");
            if (fence == null) {
                if (bare.startsWith("```") || bare.startsWith("~~~")) {
                    fence = bare.substring(0, 3);
                }
            } else if (bare.startsWith(fence)) {
                fence = null;
            } else {
                code.append(line);
            }
            code.append('\n');
        }
        return code.toString();
    }

    private static void check(String file, String code, List<String> misses, Map<String, String> unused) {
        Matcher settings = SETTINGS.matcher(code);
        while (settings.find()) {
            String accessor = settings.group(1);
            Class<?> type = settingsClass(accessor);
            if (type == null) {
                misses.add(location(file, code, settings.start()) + " MorphiumConfig." + accessor + "()");
                continue;
            }

            int pos = settings.end();
            boolean afterVoid = false;
            while (true) {
                pos = skipGap(code, pos);
                if (pos >= code.length() || code.charAt(pos) != '.') {
                    break;
                }
                Matcher call = CALL.matcher(code).region(skipGap(code, pos + 1), code.length());
                if (!call.lookingAt()) {
                    break;
                }
                String method = call.group(1);
                List<Method> found = Stream.of(type.getMethods()).filter(m -> m.getName().equals(method)).toList();
                String key = file + "#" + method;
                if (found.isEmpty() || afterVoid) {
                    if (ALLOWED.containsKey(key)) {
                        unused.remove(key);
                    } else {
                        misses.add(location(file, code, call.start()) + " " + type.getSimpleName() + "." + method
                                   + (afterVoid ? " (chained to a void method)" : ""));
                    }
                }
                // an unknown method is assumed to be a setter, so that the rest of the chain is checked as well
                if (!found.isEmpty()) {
                    afterVoid = found.stream().allMatch(m -> m.getReturnType() == void.class);
                    if (!afterVoid && found.stream().noneMatch(m -> m.getReturnType() == type)) {
                        break;
                    }
                }
                pos = afterArguments(code, call.end());
            }
        }
    }

    private static Class<?> settingsClass(String accessor) {
        try {
            return MorphiumConfig.class.getMethod(accessor).getReturnType();
        } catch (NoSuchMethodException e) {
            return null;
        }
    }

    private static int skipGap(String code, int from) {
        Matcher gap = GAP.matcher(code).region(from, code.length());
        return gap.lookingAt() ? gap.end() : from;
    }

    /** Position after the closing parenthesis of a call whose opening one ends at {@code from}. */
    private static int afterArguments(String code, int from) {
        int depth = 1;
        int pos = from;
        for (; pos < code.length() && depth > 0; pos++) {
            char c = code.charAt(pos);
            if (c == '"' || c == '\'') {
                for (pos++; pos < code.length() && code.charAt(pos) != c && code.charAt(pos) != '\n'; pos++) {
                    if (code.charAt(pos) == '\\') {
                        pos++;
                    }
                }
            } else if (c == '/' && pos + 1 < code.length() && code.charAt(pos + 1) == '/') {
                while (pos + 1 < code.length() && code.charAt(pos + 1) != '\n') {
                    pos++;
                }
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            }
        }
        return pos;
    }

    private static String location(String file, String code, int offset) {
        return file + ":" + (code.substring(0, offset).chars().filter(c -> c == '\n').count() + 1);
    }

    private static Path repositoryRoot() {
        for (Path dir = Path.of("").toAbsolutePath(); dir != null; dir = dir.getParent()) {
            if (Files.isRegularFile(dir.resolve("README.md")) && Files.isDirectory(dir.resolve("docs"))) {
                return dir;
            }
        }
        return null;
    }
}
