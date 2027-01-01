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

import io.quarkus.deployment.builditem.nativeimage.NativeImageResourcePatternsBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for what {@link MorphiumProcessor} registers so that collations work with icu4j in a native image (#709). That it is enough is checked by
 * {@code scripts/native/check-native-image.sh --icu}.
 */
@DisplayName("MorphiumProcessor: icu4j in a native image")
class MorphiumProcessorIcuNativeTest {

    private final List<NativeImageResourcePatternsBuildItem> resources = new ArrayList<>();
    private final List<ReflectiveClassBuildItem> reflection = new ArrayList<>();

    @Test
    @DisplayName("nothing is registered without icu4j")
    void nothingWithoutIcu() {
        new MorphiumProcessor().produceIcuNativeItems(false, resources::add, reflection::add);

        assertThat(resources).isEmpty();
        assertThat(reflection).isEmpty();
    }

    @Test
    @DisplayName("the data of the collations and the service that ICU creates by reflection are registered")
    void dataAndService() {
        new MorphiumProcessor().produceIcuNativeItems(true, resources::add, reflection::add);

        assertThat(resources).hasSize(1);
        List<PathMatcher> globs = resources.get(0).getIncludeGlobs().stream().map(g -> FileSystems.getDefault().getPathMatcher("glob:" + g)).toList();
        String data = "com/ibm/icu/impl/data/icudt57b/";

        for (String file : List.of("ucase.icu", "nfc.nrm", "root.res", "coll/root.res", "coll/ucadata.icu", "coll/de.res")) {
            assertThat(globs).as(file).anyMatch(g -> g.matches(Path.of(data + file)));
        }

        // dates, currencies and regions are not needed
        for (String file : List.of("de.res", "zoneinfo64.res", "curr/de.res")) {
            assertThat(globs).as(file).noneMatch(g -> g.matches(Path.of(data + file)));
        }

        assertThat(reflection).hasSize(1);
        assertThat(reflection.get(0).getClassNames()).containsExactly("com.ibm.icu.text.CollatorServiceShim");
        assertThat(reflection.get(0).isConstructors()).isTrue();
    }
}
