package de.caluga.test.morphium.driver;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.LogRedaction;
import de.caluga.morphium.driver.MorphiumDriverException;

/** GitHub #615/#616: what an error message says about documents does not go into a log. */
@Tag("core")
public class LogRedactionTest {

    @Test
    public void valuesAreCutOffAndTheRestStays() {
        assertThat(LogRedaction.withoutValues("E11000 duplicate key error index: v_1 dup key: [secret]"))
        .isEqualTo("E11000 duplicate key error index: v_1 ...");
        assertThat(LogRedaction.withoutValues("language override unsupported: secret")).doesNotContain("secret");
        assertThat(LogRedaction.withoutValues("cannot apply to\n{name: 'secret'}")).doesNotContain("secret");
        assertThat(LogRedaction.withoutValues("WriteConflict: document secret in db.coll was written by someone else. Please retry"))
        .doesNotContain("secret").contains("db.coll");
    }

    @Test
    public void valuesOfTheEngineAndTheJdkAreCutOff() {
        for (String message : new String[] {"$pop expects 1 or -1, found: secret", "$sum requires numeric input values, got: secret", "Duplicate _id! secret",
                "The 'to' field for $rename must be a string: a: secret", "$where failed: secret", "JavaScript value is cyclic (document _id: secret)",
                "Unclosed group near index 7\n(secret", "For input string: \"secret\"", "Text 'secret' could not be parsed at index 0"}) {
            assertThat(LogRedaction.withoutValues(message)).doesNotContain("secret");
            RuntimeException wrapped = new RuntimeException("x", new IllegalArgumentException(message));
            assertThat(LogRedaction.forLog(wrapped)).isNotSameAs(wrapped);
            assertThat(LogRedaction.forLog(wrapped).getCause()).isNull();
        }

        assertThat(LogRedaction.withoutValues("unknown operator: $foo")).isEqualTo("unknown operator: $foo");
        assertThat(LogRedaction.withoutValues("Commit failed: no primary")).isEqualTo("Commit failed: no primary");
    }

    @Test
    public void describeKeepsClassAndCode() {
        MorphiumDriverException e = new MorphiumDriverException("E11000 duplicate key error index: v_1 dup key: [secret]");
        e.setMongoCode(11000);
        assertThat(LogRedaction.describe(new RuntimeException("wrapped: " + e.getMessage(), e)))
        .contains("RuntimeException", "11000", "v_1").doesNotContain("secret");
        assertThat(LogRedaction.describe(new IllegalStateException())).isEqualTo("IllegalStateException");
    }

    @Test
    public void onlyTheStackTraceOfACodedFailureIsKept() {
        RuntimeException uncoded = new RuntimeException("boom");
        assertThat(LogRedaction.forLog(uncoded)).isSameAs(uncoded);

        MorphiumDriverException coded = new MorphiumDriverException("dup key: [secret]");
        coded.setMongoCode(11000);
        Throwable logged = LogRedaction.forLog(new RuntimeException("x", coded));
        assertThat(logged.getMessage()).doesNotContain("secret");
        assertThat(logged.getCause()).isNull();
        assertThat(logged.getStackTrace()).isNotEmpty();
    }
}
