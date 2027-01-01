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

import de.caluga.morphium.data.MorphiumRepository;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.gizmo.ClassCreator;
import io.quarkus.gizmo.ClassOutput;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Indexer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.ToolProvider;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** MOR-236: compiled without {@code -parameters}, a condition parameter without {@code @By} has no name. Left out, a {@code @Delete} would run without that condition. */
@DisplayName("MorphiumDataProcessor - parameters without a name")
class MorphiumDataProcessorNamelessParameterTest {

    private static final String SOURCE = """
            import de.caluga.morphium.annotations.Entity;
            import de.caluga.morphium.annotations.Id;
            import de.caluga.morphium.data.MorphiumRepository;
            import jakarta.data.Sort;
            import jakarta.data.repository.By;
            import jakarta.data.repository.Delete;
            import jakarta.data.repository.Find;
            import jakarta.data.repository.Repository;
            import java.util.List;

            public class Nameless {
                @Entity
                public static class Box {
                    @Id public String id;
                    public String name;
                    public String owner;
                }

                @Repository
                public interface NamelessDelete extends MorphiumRepository<Box, String> {
                    @Delete
                    long drop(@By("name") String name, String owner);
                }

                @Repository
                public interface NamelessFind extends MorphiumRepository<Box, String> {
                    @Find
                    List<Box> search(String owner);
                }

                @Repository
                public interface Named extends MorphiumRepository<Box, String> {
                    @Delete
                    long drop(@By("name") String name);

                    @Delete
                    void remove(Box box);

                    @Find
                    List<Box> search(@By("owner") String owner, Sort<Box> sort);
                }
            }
            """;

    @TempDir
    static Path dir;

    private static void generate(String repository) throws Exception {
        Path source = dir.resolve("Nameless.java");

        if (!Files.exists(source)) {
            Files.writeString(source, SOURCE);
            assertThat(ToolProvider.getSystemJavaCompiler().run(null, null, null, "-proc:none", "-classpath", System.getProperty("java.class.path"), "-d", dir.toString(),
                    source.toString())).isZero();
        }

        try (URLClassLoader loader = new URLClassLoader(new URL[] {dir.toUri().toURL()}, Thread.currentThread().getContextClassLoader())) {
            Class<?> entity = loader.loadClass("Nameless$Box");
            Class<?> repo = loader.loadClass("Nameless$" + repository);
            Indexer indexer = new Indexer();

            for (Class<?> c : new Class<?>[] {entity, repo, MorphiumRepository.class}) {
                try (InputStream in = c.getClassLoader().getResourceAsStream(c.getName().replace('.', '/') + ".class")) {
                    indexer.index(in);
                }
            }

            IndexView index = indexer.complete();
            ClassInfo repoInfo = index.getClassByName(DotName.createSimple(repo.getName()));
            Method collect = MorphiumDataProcessor.class.getDeclaredMethod("collectEntityFields", ClassInfo.class, IndexView.class);
            collect.setAccessible(true);
            @SuppressWarnings("unchecked")
            Set<String> fields = (Set<String>) collect.invoke(new MorphiumDataProcessor(), index.getClassByName(DotName.createSimple(entity.getName())), index);
            Method m = MorphiumDataProcessor.class.getDeclaredMethod("generateCustomQueryMethods", ClassCreator.class, ClassInfo.class, IndexView.class, String.class, Set.class,
                    BuildProducer.class);
            m.setAccessible(true);
            ClassOutput discard = (name, data) -> {
            };
            List<ReflectiveClassBuildItem> reflective = new ArrayList<>();
            BuildProducer<ReflectiveClassBuildItem> producer = reflective::add;

            try (ClassCreator cc = ClassCreator.builder().classOutput(discard).className(repo.getName() + "_Impl")
                    .superClass(de.caluga.morphium.data.AbstractMorphiumRepository.class.getName()).interfaces(repo.getName()).build()) {
                m.invoke(new MorphiumDataProcessor(), cc, repoInfo, index, entity.getName(), fields, producer);
            } catch (java.lang.reflect.InvocationTargetException e) {
                throw (Exception) e.getCause();
            }
        }
    }

    @Test
    void aNamelessDeleteParameterFailsTheBuild() {
        assertThatThrownBy(() -> generate("NamelessDelete")).isInstanceOf(IllegalStateException.class).hasMessageContaining("NamelessDelete.drop")
            .hasMessageContaining("parameter 1");
    }

    @Test
    void aNamelessFindParameterFailsTheBuild() {
        assertThatThrownBy(() -> generate("NamelessFind")).isInstanceOf(IllegalStateException.class).hasMessageContaining("NamelessFind.search")
            .hasMessageContaining("parameter 0");
    }

    @Test
    void namedEntityAndSpecialParametersAreFine() {
        assertThatCode(() -> generate("Named")).doesNotThrowAnyException();
    }
}
