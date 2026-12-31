package de.caluga.test.mongo.suite.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** MOR-163: dropCollection does not swallow real errors, and drops a collection that has no entity class. */
@Tag("inmemory")
public class DropCollectionErrorTest extends MorphiumInMemTestBase {

    @Test
    public void aCollectionWithoutEntityClassIsDropped() throws Exception {
        morphium.storeMap("no_entity", Map.of("a", 1));
        assertThat(morphium.exists(morphium.getDatabase(), "no_entity")).isTrue();

        morphium.dropCollection(Map.class, "no_entity", null);

        assertThat(morphium.exists(morphium.getDatabase(), "no_entity")).isFalse();
    }

    @Test
    public void aRealErrorIsRaisedWithoutACallback() throws Exception {
        // a class that is no entity and no collection name: nothing to drop
        assertThatThrownBy(() -> morphium.dropCollection(Map.class, null, null)).isInstanceOf(RuntimeException.class);
    }

    @Test
    public void droppingAMissingCollectionStaysQuiet() {
        assertThatCode(() -> morphium.dropCollection(UncachedObject.class, "never_there", null)).doesNotThrowAnyException();
    }
}
