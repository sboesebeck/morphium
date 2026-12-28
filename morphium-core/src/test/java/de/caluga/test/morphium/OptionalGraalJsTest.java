package de.caluga.test.morphium;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** GraalJS is an optional dependency of morphium-core: everything but JavaScript works without it. */
class OptionalGraalJsTest {

    @Test
    void graalJsIsOptionalInTheCorePom() throws Exception {
        var pom = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File("pom.xml"));
        NodeList dependencies = pom.getElementsByTagName("dependency");
        Map<String, String> optional = new HashMap<>();

        for (int i = 0; i < dependencies.getLength(); i++) {
            Element d = (Element) dependencies.item(i);
            String group = text(d, "groupId");

            if (group.startsWith("org.graalvm")) {
                optional.put(group + ":" + text(d, "artifactId"), text(d, "optional"));
            }
        }

        assertThat(optional).containsOnly(Map.entry("org.graalvm.polyglot:polyglot", "true"),
                Map.entry("org.graalvm.polyglot:js", "true"));
    }

    private static String text(Element parent, String tag) {
        NodeList nodes = parent.getElementsByTagName(tag);
        return nodes.getLength() == 0 ? "" : nodes.item(0).getTextContent().trim();
    }

    @Test
    void everythingButJavaScriptWorksWithoutTheGraalVmJars(@org.junit.jupiter.api.io.TempDir Path dir) throws Exception {
        List<String> all = Arrays.asList(System.getProperty("java.class.path").split(File.pathSeparator));
        String graalFree = String.join(File.pathSeparator, all.stream()
                .filter(e -> !e.replace(File.separatorChar, '/').contains("/org/graalvm/")).toList());
        assertThat(graalFree.split(File.pathSeparator).length).as("GraalVM jars were on the class path").isLessThan(all.size());

        Path out = dir.resolve("probe.log");
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx512m", "-cp", graalFree, NoGraalJsProbe.class.getName())
                .redirectErrorStream(true).redirectOutput(out.toFile()).start();

        if (!process.waitFor(180, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("probe did not end: " + Files.readString(out, StandardCharsets.UTF_8));
        }

        String output = Files.readString(out, StandardCharsets.UTF_8);
        Map<String, String> steps = new HashMap<>();

        for (String line : output.split("\n")) {
            int bar = line.indexOf('|');

            if (bar > 0) {
                steps.put(line.substring(0, bar), line.substring(bar + 1));
            }
        }

        assertThat(process.exitValue()).as(output).isZero();
        assertThat(output).doesNotContain("NoClassDefFoundError");
        assertThat(steps.get("graal")).as(output).startsWith("fail|java.lang.ClassNotFoundException");
        assertThat(steps.get("store")).as(output).isEqualTo("ok|");
        assertThat(steps.get("find")).as(output).isEqualTo("ok|1");
        assertThat(steps.get("update")).as(output).isEqualTo("ok|1");
        assertThat(steps.get("aggregate")).as(output).isEqualTo("ok|1");
        assertThat(steps.get("stillFind")).as(output).isEqualTo("ok|1");

        String unavailable = "JavaScript is not available: add org.graalvm.polyglot:js";

        for (String entryPoint : List.of("where", "whereFaulty", "function", "mapReduce", "mapReduceCommand")) {
            assertThat(steps.get(entryPoint)).as(entryPoint + " in " + output).startsWith("fail|").contains(unavailable);
        }

        // faulty queries are refused as with JavaScript
        assertThat(steps.get("whereNoString")).as(output).contains("|2|");
        assertThat(steps.get("whereOnField")).as(output).contains("|2|");
        assertThat(steps.get("unknownOperator")).as(output).startsWith("fail|");
    }
}
