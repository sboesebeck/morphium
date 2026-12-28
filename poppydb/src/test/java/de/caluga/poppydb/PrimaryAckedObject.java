package de.caluga.poppydb;

import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.MorphiumId;

/**
 * Test data for writes that must be answered while the secondary is cut off. Only the primary
 * acknowledges them ({@code w:1}). {@code UncachedObject} asks for {@code WAIT_FOR_ALL_SLAVES}: such
 * a write rightly waits for the paused secondary and can not succeed in a partition test.
 */
@Entity
@NoCache
@WriteSafety(level = SafetyLevel.BASIC)
public class PrimaryAckedObject {
    @Id
    private MorphiumId morphiumId;
    private String strValue;
    private int counter;

    public PrimaryAckedObject() {
    }

    public PrimaryAckedObject(String strValue, int counter) {
        this.strValue = strValue;
        this.counter = counter;
    }

    public MorphiumId getMorphiumId() {
        return morphiumId;
    }

    public String getStrValue() {
        return strValue;
    }

    public int getCounter() {
        return counter;
    }
}
