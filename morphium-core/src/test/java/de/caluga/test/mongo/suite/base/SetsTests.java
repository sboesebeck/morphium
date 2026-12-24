package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.EmbeddedObject;
import de.caluga.test.mongo.suite.data.ExtendedEmbeddedObject;
import de.caluga.test.mongo.suite.data.SetContainer;
import de.caluga.test.mongo.suite.data.UncachedObject;

import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import de.caluga.morphium.Morphium;
import static org.junit.jupiter.api.Assertions.assertTrue;


/**
 * User: Stephan Bösebeck
 * Date: 28.05.12
 * Time: 17:17
 * <p>
 */
@SuppressWarnings("AssertWithSideEffects")
@Tag("core")
public class SetsTests extends MultiDriverTestBase {

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void setStoringTest(Morphium morphium) throws Exception  {
        morphium.dropCollection(Uc.class);
        TestUtils.waitForCollectionToBeDeleted(morphium, Uc.class);
        Set<UncachedObject> lst = new LinkedHashSet<>();

        for (int i = 0; i < 100; i++) {
            Uc u = new Uc();
            u.setCounter(i);
            u.setStrValue("V: " + i);
            lst.add(u);
        }

        morphium.storeList(lst);
        TestUtils.waitForConditionToBecomeTrue(15000, "not all 100 stored objects queryable",
            () -> morphium.createQueryFor(UncachedObject.class, "UCTest").countAll() == 100);
        long count = morphium.createQueryFor(UncachedObject.class, "UCTest").countAll();
        assertTrue((count == 100), () -> String.valueOf("Count wrong " + count));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void simpleSetTest(Morphium morphium) throws Exception  {
        SetContainer lst = new SetContainer();
        int count = 2;

        for (int i = 0; i < count; i++) {
            EmbeddedObject eo = new EmbeddedObject();
            eo.setName("Embedded");
            eo.setValue("" + i);
            eo.setTest(i);
            lst.addEmbedded(eo);
        }

        for (int i = 0; i < count; i++) {
            UncachedObject uc = new UncachedObject();
            uc.setCounter(i);
            uc.setStrValue("A value - uncached!");
            //references should be stored automatically...
            lst.addRef(uc);
        }

        for (int i = 0; i < count; i++) {
            lst.addLong(i);
        }

        for (int i = 0; i < count; i++) {
            lst.addString("Value " + i);
        }

        morphium.store(lst);
        Query<SetContainer> q = morphium.createQueryFor(SetContainer.class).f("id").eq(lst.getId());
        q.setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY);
        TestUtils.waitForConditionToBecomeTrue(15000, "stored SetContainer not queryable",
            () -> morphium.createQueryFor(SetContainer.class).f("id").eq(lst.getId()).get() != null);
        SetContainer lst2 = q.get();
        assertNotNull(lst2, "Error - not found?");
        assertNotNull(lst2.getEmbeddedObjectsSet(), "Embedded list null?");
        assertNotNull(lst2.getLongSet(), "Long list null?");
        assertNotNull(lst2.getRefSet(), "Ref list null?");
        assertNotNull(lst2.getStringSet(), "String list null?");

        for (int i = 0; i < count; i++) {
            assertTrue((lst2.getEmbeddedObjectsSet().toArray()[i].equals(lst.getEmbeddedObjectsSet().toArray()[i])), String.valueOf("Embedded objects list differ? - " + i));
            assertTrue((lst2.getLongSet().toArray()[i].equals(lst.getLongSet().toArray()[i])), String.valueOf("long list differ? - " + i));
            assertTrue((lst2.getStringSet().toArray()[i].equals(lst.getStringSet().toArray()[i])), String.valueOf("string list differ? - " + i));
            assertTrue((lst2.getRefSet().toArray()[i].equals(lst.getRefSet().toArray()[i])), String.valueOf("reference list differ? - " + i));
        }

        q = morphium.createQueryFor(SetContainer.class).f("refSet").eq(lst2.getRefSet().toArray()[0]);
        final Query<SetContainer> refQuery = q;
        TestUtils.waitForConditionToBecomeTrue(15000, "refSet entry not queryable",
            () -> refQuery.countAll() != 0);
        assertTrue((q.countAll() != 0));
        log.info("found " + q.countAll() + " entries");
        assertTrue((q.countAll() == 1));
        SetContainer c = q.get();
        assertTrue((c.getId().equals(lst2.getId())));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nullValueListTest(Morphium morphium) throws Exception  {
        morphium.dropCollection(SetContainer.class);
        TestUtils.waitForCollectionToBeDeleted(morphium, SetContainer.class);
        SetContainer lst = new SetContainer();
        int count = 2;

        for (int i = 0; i < count; i++) {
            EmbeddedObject eo = new EmbeddedObject();
            eo.setName("Embedded");
            eo.setValue("" + i);
            eo.setTest(i);
            lst.addEmbedded(eo);
        }

        lst.addEmbedded(null);

        for (int i = 0; i < count; i++) {
            UncachedObject uc = new UncachedObject();
            uc.setCounter(i);
            uc.setStrValue("A value - uncached!");
            //references should be stored automatically...
            lst.addRef(uc);
        }

        lst.addRef(null);

        for (int i = 0; i < count; i++) {
            lst.addLong(i);
        }

        for (int i = 0; i < count; i++) {
            lst.addString("Value " + i);
        }

        lst.addString(null);
        morphium.store(lst);
        Query q = morphium.createQueryFor(SetContainer.class).f("id").eq(lst.getId());
        q.setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY);
        TestUtils.waitForConditionToBecomeTrue(15000, "stored SetContainer not queryable",
            () -> q.get() != null);
        SetContainer lst2 = (SetContainer) q.get();
        assertTrue((lst2.getStringSet().toArray()[count] == null));
        assertTrue((lst2.getRefSet().toArray()[count] == null));
        assertTrue((lst2.getEmbeddedObjectsSet().toArray()[count] == null));
    }


    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void singleEntryListTest(Morphium morphium) throws Exception  {
        morphium.dropCollection(UncachedObject.class);
        TestUtils.waitForCollectionToBeDeleted(morphium, UncachedObject.class);
        Set<UncachedObject> lst = new LinkedHashSet<>();
        lst.add(new UncachedObject());
        lst.toArray(new UncachedObject[] {})[0].setStrValue("hello");
        lst.toArray(new UncachedObject[] {})[0].setCounter(1);
        morphium.storeList(lst);
        assertNotNull(lst.toArray(new UncachedObject[] {})[0].getMorphiumId());
        lst.toArray(new UncachedObject[] {})[0].setCounter(999);
        morphium.storeList(lst);
        TestUtils.waitForConditionToBecomeTrue(15000, "updated counter not visible",
            () -> {
                var found = morphium.createQueryFor(UncachedObject.class).asList();
                return !found.isEmpty() && found.get(0).getCounter() == 999;
            });
        assertTrue((morphium.createQueryFor(UncachedObject.class).asList().get(0).getCounter() == 999));
    }


    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void testHybridSet(Morphium morphium) throws InterruptedException  {
        morphium.dropCollection(MySetContainer.class);
        TestUtils.waitForCollectionToBeDeleted(morphium, MySetContainer.class);
        MySetContainer mc = new MySetContainer();
        mc.name = "test";
        mc.number = 42;
        mc.objectList = new LinkedHashSet<>();
        ExtendedEmbeddedObject extendedEmbeddedObject = new ExtendedEmbeddedObject();
        extendedEmbeddedObject.setName("testName");
        extendedEmbeddedObject.setAdditionalValue("additionalValue");
        extendedEmbeddedObject.setTest(4711);
        extendedEmbeddedObject.setValue("value");
        UncachedObject uc = new UncachedObject();
        uc.setCounter(42);
        uc.setStrValue("val");
        EmbeddedObject eo = new EmbeddedObject();
        eo.setValue("Embedded");
        eo.setName("Fred");
        eo.setTest(System.currentTimeMillis());
        mc.objectList.add(uc);
        mc.objectList.add(eo);
        mc.objectList.add(extendedEmbeddedObject);
        morphium.store(mc);
        // Wait for write to propagate in replica set
        final MorphiumId expectedId = mc.id;
        TestUtils.waitForConditionToBecomeTrue(15000, "Object not queryable",
            () -> morphium.findById(MySetContainer.class, expectedId) != null);
        MySetContainer mc2 = morphium.findById(MySetContainer.class, expectedId);
        assertTrue((mc2.id.equals(mc.id)));
        assertTrue((mc2.objectList.size() == mc.objectList.size()));
        assertTrue((mc2.objectList.toArray()[0] instanceof UncachedObject));
        assertTrue((mc2.objectList.toArray()[1] instanceof EmbeddedObject));
        assertTrue((mc2.objectList.toArray()[2] instanceof ExtendedEmbeddedObject));
        assertTrue((((UncachedObject) mc2.objectList.toArray()[0]).getStrValue().equals("val")));
        assertTrue((((UncachedObject) mc2.objectList.toArray()[0]).getCounter() == 42));
        assertTrue((((EmbeddedObject) mc2.objectList.toArray()[1]).getValue().equals("Embedded")));
        assertTrue((((EmbeddedObject) mc2.objectList.toArray()[1]).getName().equals("Fred")));
        assertTrue((((EmbeddedObject) mc2.objectList.toArray()[1]).getTest() != 0));
        assertTrue((((ExtendedEmbeddedObject) mc2.objectList.toArray()[2]).getName().equals("testName")));
        assertTrue((((ExtendedEmbeddedObject) mc2.objectList.toArray()[2]).getAdditionalValue().equals("additionalValue")));
        assertTrue((((ExtendedEmbeddedObject) mc2.objectList.toArray()[2]).getTest() == 4711));
        assertTrue((((ExtendedEmbeddedObject) mc2.objectList.toArray()[2]).getValue().equals("value")));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void idListTest(Morphium morphium) throws Exception  {
        // Ensure clean state
        morphium.dropCollection(MyIdSetContainer.class);
        TestUtils.waitForCollectionToBeDeleted(morphium, MyIdSetContainer.class);
        MyIdSetContainer ilst = new MyIdSetContainer();
        ilst.idList = new LinkedHashSet<>();
        ilst.idList.add(new MorphiumId());
        ilst.idList.add(new MorphiumId());
        ilst.idList.add(new MorphiumId());
        ilst.idList.add(new MorphiumId());
        ilst.name = "A test";
        ilst.number = 1;
        morphium.store(ilst);
        TestUtils.waitForWrites(morphium, log);
        assertNotNull(ilst.id);
        // Wait for the specific object to be queryable in replica set
        final MorphiumId expectedId = ilst.id;
        TestUtils.waitForConditionToBecomeTrue(15000, "Object not queryable",
            () -> morphium.findById(MyIdSetContainer.class, expectedId) != null);
        MyIdSetContainer ilst2 = morphium.findById(MyIdSetContainer.class, expectedId);
        assertNotNull(ilst2);
        assertTrue((ilst2.idList.size() == ilst.idList.size()));
        assertTrue((ilst2.idList.toArray()[0].equals(ilst.idList.toArray()[0])));
        ilst2.idList.add(new MorphiumId());
        ilst2.number = 234;
        morphium.store(ilst2);
        assertTrue((ilst2.idList.toArray()[0] instanceof MorphiumId));
        assertTrue((ilst2.idList.toArray()[0].equals(ilst.idList.toArray()[0])));
        // MOR-177: the second store is the buffered store of an existing entity; what counts is what arrived in the database
        morphium.flush();
        TestUtils.waitForWrites(morphium, log);
        FindCommand find = new FindCommand(morphium.getDriver().getPrimaryConnection(null)).setDb(morphium.getDatabase())
                .setColl(morphium.getMapper().getCollectionName(MyIdSetContainer.class)).setFilter(Doc.of("_id", new ObjectId(expectedId.toString())));
        List<Map<String, Object>> stored;

        try {
            stored = find.execute();
        } finally {
            find.releaseConnection();
        }

        assertEquals(1, stored.size());
        assertEquals(234, stored.get(0).get("number"));
        List<String> expected = new ArrayList<>();

        for (MorphiumId id : ilst2.idList) {
            expected.add(id.toString());
        }

        List<String> storedIds = new ArrayList<>();

        for (Object o : (List<?>) stored.get(0).get("id_list")) {
            // the drivers answer a BSON ObjectId as a MorphiumId or as an ObjectId; the old code stored the document {"morphium id": ...}
            assertTrue(o instanceof MorphiumId || o instanceof ObjectId, "stored as " + o.getClass().getSimpleName() + " " + o + ", not as an ObjectId");
            storedIds.add(o.toString());
        }

        assertEquals(5, expected.size());
        assertEquals(expected, storedIds);
    }


    @Entity(collectionName = "UCTest")
    public static class Uc extends UncachedObject {
    }


    @Entity
    public static class MySetContainer {
        @Id
        public MorphiumId id;
        public Set<Object> objectList;
        public String name;
        public int number;
    }


    @Entity
    @WriteBuffer(value = true, size = 10, timeout = 100)
    public static class MyIdSetContainer {
        @Id
        public MorphiumId id;
        public Set<MorphiumId> idList;
        public String name;
        public int number;
    }


}
