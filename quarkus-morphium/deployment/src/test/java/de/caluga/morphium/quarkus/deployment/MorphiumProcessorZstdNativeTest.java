/*
 * Copyright 2025 The Quarkiverse Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package de.caluga.morphium.quarkus.deployment;

import io.quarkus.builder.item.BuildItem;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.builditem.nativeimage.JniRuntimeAccessBuildItem;
import io.quarkus.deployment.builditem.nativeimage.JniRuntimeAccessFieldBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourcePatternsBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedPackageBuildItem;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for what {@link MorphiumProcessor} registers so that zstd-jni works in a native image (MOR-230). The list of JNI members is written by hand from
 * the C sources of zstd-jni; these tests compare it with the jar on the class path, so that a change of the version is noticed.
 */
@DisplayName("MorphiumProcessor: zstd-jni in a native image")
class MorphiumProcessorZstdNativeTest {

    private static final String PKG = "com.github.luben.zstd.";

    private static final Set<String> JNI_FIELDS = Set.of(
            PKG + "ZstdInputStreamNoFinalizer#srcPos", PKG + "ZstdInputStreamNoFinalizer#dstPos",
            PKG + "ZstdOutputStreamNoFinalizer#srcPos", PKG + "ZstdOutputStreamNoFinalizer#dstPos",
            PKG + "BaseZstdBufferDecompressingStreamNoFinalizer#consumed", PKG + "BaseZstdBufferDecompressingStreamNoFinalizer#produced",
            PKG + "ZstdDirectBufferCompressingStreamNoFinalizer#consumed", PKG + "ZstdDirectBufferCompressingStreamNoFinalizer#produced",
            PKG + "ZstdDictCompress#nativePtr",
            PKG + "ZstdDictDecompress#nativePtr");

    private static final String LINUX_AMD64 = "linux/amd64/libzstd-jni-*.so";
    private static final String LINUX_AARCH64 = "linux/aarch64/libzstd-jni-*.so";

    private static class Collecting<T extends BuildItem> implements BuildProducer<T> {
        final List<T> items = new ArrayList<>();

        @Override
        public void produce(T item) {
            items.add(item);
        }
    }

    private static class Produced {
        final Collecting<RuntimeInitializedPackageBuildItem> packages = new Collecting<>();
        final Collecting<RuntimeInitializedClassBuildItem> classes = new Collecting<>();
        final Collecting<NativeImageResourcePatternsBuildItem> resources = new Collecting<>();
        final Collecting<JniRuntimeAccessFieldBuildItem> jniFields = new Collecting<>();
        final Collecting<JniRuntimeAccessBuildItem> jniClasses = new Collecting<>();

        List<String> globs() {
            return resources.items.stream().flatMap(i -> i.getIncludeGlobs().stream()).toList();
        }

        List<String> classNames() {
            return classes.items.stream().map(RuntimeInitializedClassBuildItem::getClassName).toList();
        }
    }

    private static Produced produce(boolean zstd, boolean netty, String osName) {
        return produce(zstd, netty, osName, Collections.emptyList());
    }

    private static Produced produce(boolean zstd, boolean netty, String osName, List<MorphiumProcessor.ZstdJar> jars) {
        Produced p = new Produced();
        new MorphiumProcessor().produceZstdNativeItems(zstd, netty, osName, jars, p.packages, p.classes, p.resources, p.jniFields, p.jniClasses);
        return p;
    }

    private static Path zstdJarOnClassPath() throws Exception {
        return Path.of(com.github.luben.zstd.Zstd.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    }

    @Test
    void zstdAbsent_producesNothing() {
        for (boolean netty : new boolean[] {false, true}) {
            Produced p = produce(false, netty, "Mac OS X");

            assertThat(p.packages.items).isEmpty();
            assertThat(p.classes.items).isEmpty();
            assertThat(p.resources.items).isEmpty();
            assertThat(p.jniFields.items).isEmpty();
            assertThat(p.jniClasses.items).isEmpty();
        }
    }

    @Test
    void zstdPresent_runtimeInitializesThePackage() {
        assertThat(produce(true, false, "Linux").packages.items)
                .extracting(RuntimeInitializedPackageBuildItem::getPackageName)
                .containsExactly("com.github.luben.zstd");
    }

    @Test
    void zstdPresent_includesLinuxLibraries_andMatchesTheJar() throws Exception {
        List<String> globs = produce(true, false, "Linux").globs();

        assertThat(globs).containsExactlyInAnyOrder(LINUX_AMD64, LINUX_AARCH64);

        try (ZipFile jar = new ZipFile(zstdJarOnClassPath().toFile())) {
            for (String glob : globs) {
                PathMatcher matcher = FileSystems.getDefault().getPathMatcher("glob:" + glob);

                assertThat(jar.stream().filter(e -> !e.isDirectory() && matcher.matches(Path.of(e.getName()))))
                        .as(glob)
                        .hasSize(1);
            }
        }
    }

    @Test
    void macHost_addsDarwinLibrary() {
        assertThat(produce(true, false, "Mac OS X").globs())
                .containsExactlyInAnyOrder(LINUX_AMD64, LINUX_AARCH64, "darwin/*/libzstd-jni-*.dylib");
    }

    @Test
    void windowsHost_addsWinLibrary() {
        assertThat(produce(true, false, "Windows 11").globs())
                .containsExactlyInAnyOrder(LINUX_AMD64, LINUX_AARCH64, "win/*/libzstd-jni-*.dll");
    }

    @Test
    void linuxHost_addsNeither() {
        assertThat(produce(true, false, "Linux").globs()).containsExactlyInAnyOrder(LINUX_AMD64, LINUX_AARCH64);
    }

    @Test
    void zstdPresent_registersJniFields_thatExist() throws Exception {
        Produced p = produce(true, false, "Linux");
        Set<String> registered = new TreeSet<>();

        for (JniRuntimeAccessFieldBuildItem item : p.jniFields.items) {
            registered.add(item.getDeclaringClass() + "#" + item.getName());
        }

        assertThat(registered).containsExactlyInAnyOrderElementsOf(JNI_FIELDS);
        assertThat(p.jniFields.items).hasSize(JNI_FIELDS.size());

        ClassLoader loader = getClass().getClassLoader();

        for (JniRuntimeAccessFieldBuildItem item : p.jniFields.items) {
            // throws NoSuchFieldException if the jar has no such field
            assertThat(Class.forName(item.getDeclaringClass(), false, loader).getDeclaredField(item.getName())).isNotNull();
        }

        // the C code looks the fields of the base class up through these two
        for (String subclass : List.of("ZstdBufferDecompressingStreamNoFinalizer", "ZstdDirectBufferDecompressingStreamNoFinalizer")) {
            assertThat(Class.forName(PKG + subclass, false, loader).getSuperclass().getName())
                    .isEqualTo(PKG + "BaseZstdBufferDecompressingStreamNoFinalizer");
        }

        assertThat(p.jniClasses.items).hasSize(1);
        JniRuntimeAccessBuildItem progression = p.jniClasses.items.get(0);
        assertThat(progression.getClassNames()).containsExactly(PKG + "ZstdFrameProgression");
        assertThat(progression.isConstructors()).isTrue();
        assertThat(Class.forName(PKG + "ZstdFrameProgression", false, loader)
                .getDeclaredConstructor(long.class, long.class, long.class, long.class, int.class, int.class)).isNotNull();
    }

    @Test
    void nettyPresent_runtimeInitializesNettyZstdClasses() {
        assertThat(produce(true, true, "Linux").classNames()).containsExactlyInAnyOrder(
                "io.netty.handler.codec.compression.Zstd",
                "io.netty.handler.codec.compression.ZstdOptions",
                "io.netty.handler.codec.compression.ZstdConstants");
    }

    @Test
    void nettyAbsent_doesNot() {
        assertThat(produce(true, false, "Linux").classNames()).isEmpty();
    }

    @Test
    void ffmJarIsDetected(@TempDir Path dir) throws IOException {
        Path jar = zip(dir.resolve("ffm.jar"), "com/github/luben/zstd/Zstd.class",
                "META-INF/versions/22/com/github/luben/zstd/ZstdBinding.class");

        assertThat(MorphiumProcessor.usesFfm(jar)).isTrue();

        // the build goes on and registers the rest
        Produced p = produce(true, false, "Linux", List.of(new MorphiumProcessor.ZstdJar("1.6.0-3", jar)));
        assertThat(p.packages.items).hasSize(1);
        assertThat(p.resources.items).hasSize(1);
        assertThat(p.jniFields.items).hasSize(JNI_FIELDS.size());
    }

    @Test
    void jniJarIsNot(@TempDir Path dir) throws Exception {
        assertThat(MorphiumProcessor.usesFfm(zip(dir.resolve("jni.jar"), "com/github/luben/zstd/Zstd.class"))).isFalse();
        // red on a version of zstd-jni that uses FFM (1.5.7-18 and later): see MOR-230 before bumping
        assertThat(MorphiumProcessor.usesFfm(zstdJarOnClassPath())).isFalse();
    }

    private static Path zip(Path file, String... entries) throws IOException {
        try (OutputStream out = Files.newOutputStream(file); ZipOutputStream zip = new ZipOutputStream(out)) {
            for (String entry : entries) {
                zip.putNextEntry(new ZipEntry(entry));
                zip.closeEntry();
            }
        }

        return file;
    }
}
