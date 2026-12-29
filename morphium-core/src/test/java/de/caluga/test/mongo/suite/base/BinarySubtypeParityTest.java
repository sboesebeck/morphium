package de.caluga.test.mongo.suite.base;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.bson.types.Binary;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;

/** GH-626: a binary of any subtype is stored, compared and ordered on every server as on mongod. */
@Tag("core")
public class BinarySubtypeParityTest extends MultiDriverTestBase {

    private static final String COLL = "binary_subtype_parity";
    private static final int[] SUBTYPES = {1, 2, 5, 6, 7, 8, 9, 0x80, 0xFF};
    private static final byte[] DATA = {0x27, 0, 0, 0, (byte) 0x80, 0x3f};

    @NoCache
    @Entity(collectionName = COLL)
    public static class Vec {
        @Id
        public String id;
        public byte[] bytes;
        public Binary binary;
        public Object object;
        public List<byte[]> list;
        public Map<String, byte[]> map;
        @Encrypted(keyName = "k")
        public byte[] secret;
    }

    @NoCache
    @Entity(collectionName = COLL)
    public static class BytesId {
        @Id
        public byte[] id;
        public String name;
    }

    /** for subtype 2 the data is the inner length and the payload; mongod validates subtype 7 (column), {0} is the empty column */
    private static Binary of(int subtype) {
        return new Binary((byte) subtype, subtype == 2 ? new byte[] {2, 0, 0, 0, 0x27, 1} : subtype == 7 ? new byte[] {0} : DATA);
    }

    private static void drop(Morphium m) throws Exception {
        DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL);

        try {
            drop.execute();
        } finally {
            drop.releaseConnection();
        }
    }

    private static void insert(Morphium m, Object id, Object value) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL)
                .setDocuments(List.of(Doc.of("_id", id, "v", value)));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static void update(Morphium m, Object id, Map<String, Object> set) throws Exception {
        UpdateMongoCommand update = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL)
                .setUpdates(List.of(Doc.of("q", Doc.of("_id", id), "u", Doc.of("$set", set))));

        try {
            update.execute();
        } finally {
            update.releaseConnection();
        }
    }

    private static List<Map<String, Object>> find(Morphium m, Map<String, Object> filter, Map<String, Object> sort) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).setSort(sort);

        try {
            return find.execute();
        } finally {
            find.releaseConnection();
        }
    }

    private static List<Object> ids(Morphium m, Map<String, Object> filter) throws Exception {
        return find(m, filter, Doc.of("v", 1, "_id", 1)).stream().map(d -> d.get("_id")).toList();
    }

    private static List<Map<String, Object>> aggregate(Morphium m, List<Map<String, Object>> pipeline) throws Exception {
        AggregateMongoCommand agg = new AggregateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setPipeline(pipeline);

        try {
            return agg.execute();
        } finally {
            agg.releaseConnection();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everySubtypeIsStoredAndReadAgain(Morphium m) throws Exception {
        try (m) {
            drop(m);

            for (int subtype : SUBTYPES) {
                insert(m, "s" + subtype, of(subtype));
                Map<String, Object> raw = find(m, Doc.of("_id", "s" + subtype), null).get(0);
                assertThat(raw.get("v")).as("subtype " + subtype).isEqualTo(of(subtype));

                Vec vec = new Vec();
                vec.id = "e" + subtype;
                vec.binary = of(subtype);
                vec.object = of(subtype);
                m.store(vec);
                Vec read = m.createQueryFor(Vec.class).f("_id").eq(vec.id).get();
                assertThat(read.binary).isEqualTo(of(subtype));
                assertThat(read.object).isEqualTo(of(subtype));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void byteArrayFieldsGetThePayloadOnEveryReadPath(Morphium m) throws Exception {
        m.getEncryptionKeyProvider().setEncryptionKey("k", "1234567890abcdef".getBytes());
        m.getEncryptionKeyProvider().setDecryptionKey("k", "1234567890abcdef".getBytes());

        try (m) {
            drop(m);

            for (int subtype : SUBTYPES) {
                if (subtype == 7) {
                    // mongod takes a valid column only, the arbitrary bytes of this test are none; BinarySubtypeMappingTest has the read paths of 7
                    continue;
                }

                Binary v = of(subtype);
                byte[] data = v.getData();
                String id = "e" + subtype;
                Vec vec = new Vec();
                vec.id = id;
                vec.secret = data;
                m.store(vec);
                // the stored values, the ciphertext included, get the subtype
                byte[] cipher = (byte[]) find(m, Doc.of("_id", id), null).get(0).get("secret");
                // a raw command: Morphium refuses a $set of an @Encrypted field
                update(m, id, Doc.of("bytes", v, "list", List.of(v), "map", Doc.of("k", v), "secret", new Binary((byte) subtype, cipher)));

                Vec read = m.createQueryFor(Vec.class).f("_id").eq(id).get();
                assertThat(read.bytes).as("field, subtype " + subtype).isEqualTo(data);
                assertThat(read.list).containsExactly(data);
                assertThat(read.map.get("k")).isEqualTo(data);
                assertThat(read.secret).as("encrypted").isEqualTo(data);

                Vec projected = m.createQueryFor(Vec.class).f("_id").eq(id).addProjection("bytes").get();
                assertThat(projected.bytes).as("projection").isEqualTo(data);

                Vec aggregated = m.createAggregator(Vec.class, Vec.class).match(m.createQueryFor(Vec.class).f("_id").eq(id)).aggregate().get(0);
                assertThat(aggregated.bytes).as("aggregation").isEqualTo(data);

                assertThat((List<Object>) m.createQueryFor(Vec.class).f("_id").eq(id).distinct("bytes")).as("distinct").containsExactly(data);
                assertThat(m.distinct("list", m.createQueryFor(Vec.class).f("_id").eq(id))).as("distinct of a list").containsExactly(data);

                insert(m, new Binary((byte) subtype, new byte[] {(byte) subtype, 1}), "x");
                BytesId byId = m.createQueryFor(BytesId.class).f("_id").eq(new Binary((byte) subtype, new byte[] {(byte) subtype, 1})).get();
                assertThat(byId.id).as("@Id").containsExactly((byte) subtype, (byte) 1);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void updatesAndOperandsKeepTheSubtype(Morphium m) throws Exception {
        try (m) {
            drop(m);
            insert(m, "a", "x");
            Binary v = of(9);
            m.createQueryFor(Vec.class).f("_id").eq("a").set("object", v);
            m.createQueryFor(Vec.class).f("_id").eq("a").push("list", v);

            Map<String, Object> raw = find(m, Doc.of("_id", "a"), null).get(0);
            assertThat(raw.get("object")).isEqualTo(v);
            assertThat((List<Object>) raw.get("list")).containsExactly(v);
            assertThat(m.createQueryFor(Vec.class).f("object").eq(v).countAll()).isEqualTo(1);
            assertThat(m.createQueryFor(Vec.class).f("list").eq(v).countAll()).isEqualTo(1);
            assertThat(m.createQueryFor(Vec.class).f("object").in(List.of(v)).countAll()).isEqualTo(1);
            assertThat(m.createQueryFor(Vec.class).f("object").eq(of(5)).countAll()).isZero();
            assertThat(m.createQueryFor(Vec.class).f("object").eq(v.getData()).countAll()).isZero();
        }
    }

    /** length first, then the unsigned subtype, then the unsigned bytes */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void binariesSortAndCompareAsOnMongod(Morphium m) throws Exception {
        try (m) {
            drop(m);
            insert(m, "g", new Binary((byte) 0x80, new byte[] {(byte) 0xff, 0}));
            insert(m, "c", new Binary((byte) 0xFF, new byte[] {0}));
            insert(m, "e", new Binary((byte) 9, new byte[] {0x27, 0}));
            insert(m, "a", new byte[] {5});
            insert(m, "f", new Binary((byte) 0x80, new byte[] {0, 0}));
            insert(m, "b", new Binary((byte) 5, new byte[] {1}));
            insert(m, "d", new byte[] {1, 1});

            assertThat(ids(m, Doc.of())).containsExactly("a", "b", "c", "d", "e", "f", "g");
            assertThat(ids(m, Doc.of("v", Doc.of("$gt", new Binary((byte) 9, new byte[] {0x27, 0}))))).containsExactly("f", "g");
            assertThat(ids(m, Doc.of("v", Doc.of("$lt", new byte[] {1, 1})))).containsExactly("a", "b", "c");
            assertThat(ids(m, Doc.of("v", Doc.of("$type", "binData")))).hasSize(7);
            assertThat(ids(m, Doc.of("v", Doc.of("$type", 5)))).hasSize(7);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anotherSubtypeIsAnotherValue(Morphium m) throws Exception {
        try (m) {
            drop(m);
            CreateIndexesCommand index = new CreateIndexesCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL)
                    .addIndex(Doc.of("v", 1), Doc.of("unique", true));

            try {
                index.execute();
            } finally {
                index.releaseConnection();
            }

            List<Object> values = new ArrayList<>();
            values.add(DATA);

            for (int subtype : SUBTYPES) {
                values.add(subtype == 7 ? of(7) : new Binary((byte) subtype, DATA));
            }

            for (int i = 0; i < values.size(); i++) {
                insert(m, "v" + i, values.get(i));
            }

            for (Object value : values) {
                try {
                    insert(m, "duplicate", value);
                } catch (Exception expected) {
                    // some drivers raise, some report the write error in the answer
                }

                assertThat(ids(m, Doc.of("v", value))).as("equality and unique index").hasSize(1);
            }

            assertThat(ids(m, Doc.of())).hasSize(values.size());
            assertThat(m.distinct("v", COLL, new de.caluga.morphium.Collation().locale("simple"))).hasSize(values.size());
            assertThat(aggregate(m, List.of(Doc.of("$group", Doc.of("_id", "$v"))))).hasSize(values.size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void binarySizeAndBitsAsOnMongod(Morphium m) throws Exception {
        try (m) {
            drop(m);

            for (int subtype : SUBTYPES) {
                insert(m, "s" + subtype, of(subtype));
                Map<String, Object> r = aggregate(m, List.of(Doc.of("$match", Doc.of("_id", "s" + subtype)),
                        Doc.of("$project", Doc.of("size", Doc.of("$binarySize", "$v"), "type", Doc.of("$type", "$v"))))).get(0);
                assertThat(((Number) r.get("size")).intValue()).as("$binarySize, subtype " + subtype).isEqualTo(of(subtype).getData().length);
                assertThat(r.get("type")).isEqualTo("binData");
                // the first byte of the data: 0x27 for every value here but subtype 2, whose first byte is the inner length 2
                assertThat(ids(m, Doc.of("_id", "s" + subtype, "v", Doc.of("$bitsAllSet", List.of(subtype == 2 ? 1 : 0)))))
                        .as("$bitsAllSet, subtype " + subtype).hasSize(subtype == 7 ? 0 : 1);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aChangeStreamEventCarriesTheSubtype(Morphium m) throws Exception {
        try (m) {
            drop(m);
            insert(m, "first", "x");
            AtomicReference<Object> received = new AtomicReference<>();
            CountDownLatch latch = new CountDownLatch(1);
            ChangeStreamMonitor monitor = new ChangeStreamMonitor(m, COLL, false);
            monitor.addListener(evt -> {
                received.set(evt.getFullDocument().get("v"));
                latch.countDown();
                return true;
            });
            monitor.start();

            try {
                long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);

                // inserted again until an event arrives: the watch may not be open yet
                for (int i = 0; System.currentTimeMillis() < deadline; i++) {
                    insert(m, "event-" + i, of(9));

                    if (latch.await(250, TimeUnit.MILLISECONDS)) {
                        break;
                    }
                }
            } finally {
                monitor.terminate();
            }

            assertThat(received.get()).isEqualTo(of(9));
        }
    }
}
