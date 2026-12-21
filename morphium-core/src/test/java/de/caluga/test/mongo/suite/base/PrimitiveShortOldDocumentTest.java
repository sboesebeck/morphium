package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A {@code short} was a Java-serialization blob ({@code {_b64data: ...}}) in 6.x and is a number now (MOR-084); a document of 6.x is still read. A {@code Short} field did that, a primitive
 * {@code short} field failed with "Field has type short got type Doc" because the mapper of {@code Short} was looked up by the primitive type (MOR-150). A document of 6.x is not found by a
 * filter on the field, whatever the field type: the database compares a sub-document with a number.
 */
@Tag("core")
public class PrimitiveShortOldDocumentTest extends MultiDriverTestBase {

    @Entity
    public static class Holder {
        @Id
        public MorphiumId id;
        public String tag;
        public short primitive;
        public Short boxed;
    }

    private static String blobOf(short value) throws Exception {
        ByteArrayOutputStream bo = new ByteArrayOutputStream();

        try (ObjectOutputStream o = new ObjectOutputStream(bo)) {
            o.writeObject(Short.valueOf(value));
        }

        return Base64.getEncoder().encodeToString(bo.toByteArray());
    }

    private static void rawInsert(Morphium m, Doc d) throws Exception {
        InsertMongoCommand c = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(Holder.class)).setDocuments(List.of(d));

        try {
            c.execute();
        } finally {
            c.releaseConnection();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aDocumentOf6xIsReadForAPrimitiveShortAndForAShort(Morphium m) throws Exception {
        m.dropCollection(Holder.class);
        String blob = blobOf((short) 7);
        rawInsert(m, Doc.of("tag", "oldPrimitive", "primitive", Doc.of("_b64data", blob)));
        rawInsert(m, Doc.of("tag", "oldBoxed", "boxed", Doc.of("_b64data", blob)));

        assertEquals(7, m.createQueryFor(Holder.class).f("tag").eq("oldPrimitive").get().primitive, "primitive short, written by 6.x");
        assertEquals((short) 7, m.createQueryFor(Holder.class).f("tag").eq("oldBoxed").get().boxed, "Short, written by 6.x");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aNumberThatIsNoShortIsRefusedForAPrimitiveShortAsForAShort(Morphium m) throws Exception {
        m.dropCollection(Holder.class);
        rawInsert(m, Doc.of("tag", "tooBig", "primitive", 40000));
        rawInsert(m, Doc.of("tag", "tooBigBoxed", "boxed", 40000));

        assertThrows(RuntimeException.class, () -> m.createQueryFor(Holder.class).f("tag").eq("tooBigBoxed").get());
        assertThrows(RuntimeException.class, () -> m.createQueryFor(Holder.class).f("tag").eq("tooBig").get());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aNumberIsStillReadForAPrimitiveShort(Morphium m) {
        m.dropCollection(Holder.class);
        Holder h = new Holder();
        h.tag = "new";
        h.primitive = -32768;
        h.boxed = 32767;
        m.store(h);

        Holder r = m.createQueryFor(Holder.class).f("tag").eq("new").get();
        assertEquals(-32768, r.primitive);
        assertEquals((short) 32767, r.boxed);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aDocumentOf6xIsNotFoundByAFilterOnTheField(Morphium m) throws Exception {
        m.dropCollection(Holder.class);
        rawInsert(m, Doc.of("tag", "old", "boxed", Doc.of("_b64data", blobOf((short) 7))));
        Holder h = new Holder();
        h.tag = "new";
        h.boxed = 7;
        m.store(h);

        var found = m.createQueryFor(Holder.class).f("boxed").eq((short) 7).asList();
        assertEquals(1, found.size(), "only the document that is a number is found (on both drivers); the one of 6.x has to be stored again");
        assertEquals("new", found.get(0).tag);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aDocumentOf6xSortsAfterEveryNumber(Morphium m) throws Exception {
        Assumptions.assumeFalse(isInMemoryBacked(m), "the InMemoryDriver raises a ClassCastException when it sorts a sub-document against a number (MOR-151); mongod sorts by the order of the BSON types");
        m.dropCollection(Holder.class);
        rawInsert(m, Doc.of("tag", "old", "boxed", Doc.of("_b64data", blobOf((short) 1))));
        Holder h = new Holder();
        h.tag = "new";
        h.boxed = 32767;
        m.store(h);

        var sorted = m.createQueryFor(Holder.class).sort("boxed").asList();
        assertEquals(List.of("new", "old"), sorted.stream().map(x -> x.tag).toList(), "the blob (1) sorts behind the number (32767): a sub-document is after a number");
    }
}
