package de.caluga.test.mongo.suite.base;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.Map;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** #688, #689: what an aggregation sends is what the server takes. */
@Tag("core")
public class AggregationCommandOptionsTest extends MultiDriverTestBase {

    private static final String TARGET = "agg_options_target";

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void explainSucceedsAndWritesNothing(Morphium morphium) throws Exception {
        try (morphium) {
            // the InMemoryDriver has no wire command to explain
            Assumptions.assumeFalse(morphium.getDriver() instanceof InMemoryDriver);
            morphium.store(new UncachedObject("a", 1));

            for (String stage : new String[] {"none", "out", "merge"}) {
                Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
                agg.match(morphium.createQueryFor(UncachedObject.class));

                if (stage.equals("out")) {
                    agg.out(TARGET);
                } else if (stage.equals("merge")) {
                    agg.merge(TARGET);
                }

                assertNotNull(agg.explain(), stage);
                assertFalse(morphium.exists(morphium.getDatabase(), TARGET), "nothing written: " + stage);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anAggregationWithADefaultQueryTimeoutRuns(Morphium morphium) throws Exception {
        try (morphium) {
            morphium.store(new UncachedObject("a", 1));
            int before = morphium.getConfig().connectionSettings().getDefaultQueryTimeoutMS();
            morphium.getConfig().connectionSettings().setDefaultQueryTimeoutMS(30_000);

            try {
                Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
                agg.match(morphium.createQueryFor(UncachedObject.class));
                org.junit.jupiter.api.Assertions.assertEquals(1, agg.aggregate().size());
            } finally {
                morphium.getConfig().connectionSettings().setDefaultQueryTimeoutMS(before);
            }
        }
    }
}
