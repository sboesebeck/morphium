package de.caluga.morphium.quarkus.nativesmoke;

import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.MorphiumId;

@Entity
public class SmokeEntity {
    @Id
    public MorphiumId id;
    public String name;
    public int counter;
}
