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
package de.caluga.morphium.quarkus.it;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.quarkus.migration.Execution;
import de.caluga.morphium.quarkus.migration.MorphiumChangeUnit;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Second slow test migration used by {@code MorphiumMigrationTest}'s lock-renewal regression
 * tests. Depending on the test it is used two different ways:
 * <ul>
 *   <li>Run directly after {@link SlowMigration} to prove that
 *       {@code renewLock()} renews the lock BETWEEN change units.</li>
 *   <li>Run alone, held longer than the test's lock TTL, to
 *       prove that the in-flight heartbeat renews the lock WHILE a single unit is still
 *       executing.</li>
 * </ul>
 *
 * <p>A test that looks at the lock while this unit runs holds it with {@link #ENTERED} and {@link #RELEASE} instead of relying on the sleep, whose position in time
 * depends on the load of the machine. It MUST reset both afterwards, since this is shared, static state.
 */
@MorphiumChangeUnit(id = "901-slow2", order = "901", author = "test")
public class SlowMigration2 {

    /** How long {@link #execute} sleeps, in milliseconds, unless {@link #RELEASE} is set. */
    public static volatile long SLEEP_MS = 1500L;

    /** set by a test that looks at the lock while this unit runs: counted down on entry */
    public static volatile CountDownLatch ENTERED;

    /** set by the same test: the unit returns when it is counted down, instead of after {@link #SLEEP_MS} */
    public static volatile CountDownLatch RELEASE;

    @Execution
    public void execute(Morphium morphium) throws InterruptedException {
        CountDownLatch entered = ENTERED;
        CountDownLatch release = RELEASE;

        if (entered != null) {
            entered.countDown();
        }

        if (release == null) {
            Thread.sleep(SLEEP_MS);
        } else if (!release.await(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("the test did not release the migration");
        }
    }
}
