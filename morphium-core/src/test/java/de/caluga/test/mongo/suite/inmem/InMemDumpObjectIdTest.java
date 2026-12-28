package de.caluga.test.mongo.suite.inmem;

import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** #581: {@code dump(Morphium, ...)} leaves the mappers alone, and dumps give ObjectId fields back. */
@Tag("inmemory")
public class InMemDumpObjectIdTest extends MorphiumInMemTestBase {

    @Entity(collectionName = "gh581_dump")
    public static class Dumped {
        @Id
        public ObjectId id;
        public ObjectId oid;
        public List<ObjectId> list;
    }

    private byte[] dump() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ((InMemoryDriver) morphium.getDriver()).dump(morphium, morphium.getDatabase(), out);
        return out.toByteArray();
    }

    private Dumped stored() {
        Dumped d = new Dumped();
        d.oid = new ObjectId();
        d.list = new ArrayList<>(List.of(new ObjectId()));
        morphium.store(d);
        return d;
    }

    private void restoreAndCheck(byte[] dump, Dumped d) throws Exception {
        morphium.dropCollection(Dumped.class);
        ((InMemoryDriver) morphium.getDriver()).restore(new ByteArrayInputStream(dump));
        Dumped back = morphium.findById(Dumped.class, d.id);
        assertNotNull(back);
        assertEquals(d.id, back.id);
        assertEquals(d.oid, back.oid);
        assertEquals(d.list, back.list);
    }

    @Test
    public void dumpLeavesNoMapperBehind() throws Exception {
        Dumped d = stored();
        byte[] dump = dump();
        assertFalse(morphium.getMapper().isCustomMapped(ObjectId.class));
        restoreAndCheck(dump, d);
    }

    @Test
    public void dumpKeepsTheMapperOfTheApplication() throws Exception {
        Dumped d = stored();
        MorphiumTypeMapper<ObjectId> mine = new MorphiumTypeMapper<>() {
            @Override
            public Object marshall(ObjectId o) {
                return "mine:" + o.toHexString();
            }

            @Override
            public ObjectId unmarshall(Object v) {
                return new ObjectId(v.toString().substring(5));
            }
        };
        morphium.getMapper().registerCustomMapperFor(ObjectId.class, mine);
        byte[] dump = dump();
        assertEquals("mine:" + d.oid, morphium.getMapper().marshallIfCustomMapped(d.oid));
        morphium.getMapper().deregisterCustomMapperFor(ObjectId.class);
        // the mapper of the application did not change what is in the dump
        restoreAndCheck(dump, d);
    }

    @Test
    public void anOldDumpWithMarkersGivesObjectIdFieldsBack() throws Exception {
        Dumped d = new Dumped();
        d.id = new ObjectId();
        d.oid = new ObjectId();
        d.list = List.of(new ObjectId());
        String marker = "{ \"value\" : \"%s\", \"class_name\" : \"org.bson.types.ObjectId\" }";
        String json = "{ \"_id\" : 1, \"db\" : \"" + morphium.getDatabase() + "\", \"data\" : { \"gh581_dump\" : [ { \"_id\" : " + String.format(marker, d.id)
            + ", \"oid\" : " + String.format(marker, d.oid) + ", \"list\" : [ " + String.format(marker, d.list.get(0)) + " ] } ] } }";
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        try (Writer w = new OutputStreamWriter(new GZIPOutputStream(out), StandardCharsets.UTF_8)) {
            w.write(json);
        }

        restoreAndCheck(out.toByteArray(), d);
    }
}
