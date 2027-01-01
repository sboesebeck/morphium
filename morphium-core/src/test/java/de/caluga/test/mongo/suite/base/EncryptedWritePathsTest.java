package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Property;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.bulk.MorphiumBulkContext;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * GH-593: no path of the API writes the plain text of an {@code @Encrypted} field. Every write below uses the marker {@code LEAK} (or the number {@code 424242}) for
 * values of encrypted fields; after it the raw document must not contain the marker, and the write is either refused or the value can be read back.
 */
@Tag("core")
public class EncryptedWritePathsTest extends MultiDriverTestBase {

    private static final String LEAK = "LEAK";
    private static final int NUMBER = 424242;

    @Embedded
    public static class Sub {
        @Encrypted(keyName = "k")
        public String secret;
        public String other;

        public Sub() {
        }

        Sub(String secret) {
            this.secret = secret;
        }
    }

    @Embedded(polymorph = true)
    public static class Base {
        public String other;
    }

    @Embedded(polymorph = true)
    public static class Derived extends Base {
        @Encrypted(keyName = "k")
        public String secret;
    }

    @Entity(collectionName = "encpaths")
    @NoCache
    public static class Doc {
        @Id
        public String id;
        @Encrypted(keyName = "k")
        public String secret;
        @Encrypted(keyName = "k")
        public Integer number;
        @Encrypted(keyName = "k")
        @Property(fieldName = "renamed_secret")
        @Aliases("oldSecret")
        public String named;
        public String open;
        public Sub sub;
        public List<Sub> subs;
        public Map<String, Sub> subMap;
        public Map<String, List<Sub>> deep;
        public Base base;
        public Map<String, Object> free;
    }

    @Entity(collectionName = "encpaths")
    @NoCache
    @WriteBuffer(timeout = 100000, size = 1000)
    public static class Buffered extends Doc {
    }

    private interface Write {
        void run(Morphium m) throws Exception;
    }

    private record Path(String name, boolean refused, Write write) {
    }

    private final List<Path> paths = new ArrayList<>();

    private void encrypted(String name, Write w) {
        paths.add(new Path(name, false, w));
    }

    private void refused(String name, Write w) {
        paths.add(new Path(name, true, w));
    }

    private static Query<Doc> q(Morphium m) {
        return m.createQueryFor(Doc.class).f("_id").eq("1");
    }

    private static Doc doc(String value) {
        Doc d = new Doc();
        d.id = "1";
        d.open = "o";
        d.secret = value;
        d.number = NUMBER;
        d.named = value;
        d.sub = new Sub(value);
        d.subs = new ArrayList<>(List.of(new Sub(value)));
        d.subMap = new LinkedHashMap<>(Map.of("a", new Sub(value)));
        d.deep = new LinkedHashMap<>(Map.of("a", new ArrayList<>(List.of(new Sub(value)))));
        Derived derived = new Derived();
        derived.secret = value;
        d.base = derived;
        return d;
    }

    private static Buffered buffered(String value) {
        Buffered b = new Buffered();
        Doc d = doc(value);
        b.id = d.id;
        b.open = d.open;
        b.secret = d.secret;
        b.number = d.number;
        b.named = d.named;
        b.sub = d.sub;
        b.subs = d.subs;
        b.subMap = d.subMap;
        b.deep = d.deep;
        b.base = d.base;
        return b;
    }

    private static MorphiumWriter bufferedWriter(Morphium m) {
        return m.getConfig().writerSettings().getBufferedWriter();
    }

    private static <T> void await(java.util.function.Consumer<AsyncOperationCallback<T>> call) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();
        call.accept(new AsyncOperationCallback<T>() {
            @Override
            public void onOperationSucceeded(AsyncOperationType type, Query<T> query, long duration, List<T> result, T entity, Object... param) {
                done.countDown();
            }

            @Override
            public void onOperationError(AsyncOperationType type, Query<T> query, long duration, String message, Throwable t, T entity, Object... param) {
                error.set(t);
                done.countDown();
            }
        });
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
    }

    private static Map<String, Object> rawSub(String value) {
        return Map.of("secret", value);
    }

    private static void bulk(Morphium m, java.util.function.Consumer<MorphiumBulkContext<Doc>> add) {
        MorphiumBulkContext<Doc> ctx = m.createBulkRequestContext(Doc.class, true);
        add.accept(ctx);
        ctx.runBulk();
    }

    private void definePaths() {
        // entities
        encrypted("store", m -> m.store(doc(LEAK)));
        encrypted("store(list)", m -> m.storeList(List.of(doc(LEAK))));
        encrypted("insert", m -> {
            m.clearCollection(Doc.class);
            m.insert(doc(LEAK));
        });
        encrypted("insert(list)", m -> {
            m.clearCollection(Doc.class);
            m.insert(List.of(doc(LEAK)));
        });
        encrypted("async store", m -> EncryptedWritePathsTest.<Doc>await(cb -> m.store(doc(LEAK), cb)));
        encrypted("buffered store", m -> bufferedWriter(m).store(buffered(LEAK), null, null));
        encrypted("buffered store(list)", m -> bufferedWriter(m).<Buffered>store(new ArrayList<>(List.of(buffered(LEAK))), "encpaths", null));
        encrypted("buffered insert", m -> {
            m.clearCollection(Doc.class);
            bufferedWriter(m).insert(buffered(LEAK), null, null);
        });
        // updateUsingFields
        encrypted("updateUsingFields(secret)", m -> m.updateUsingFields(doc(LEAK), "secret"));
        encrypted("updateUsingFields(number)", m -> m.updateUsingFields(doc(LEAK), "number"));
        encrypted("updateUsingFields(renamed_secret)", m -> m.updateUsingFields(doc(LEAK), "renamed_secret"));
        encrypted("updateUsingFields(sub)", m -> m.updateUsingFields(doc(LEAK), "sub"));
        encrypted("updateUsingFields(subs)", m -> m.updateUsingFields(doc(LEAK), "subs"));
        encrypted("updateUsingFields(subMap)", m -> m.updateUsingFields(doc(LEAK), "subMap"));
        encrypted("updateUsingFields(deep)", m -> m.updateUsingFields(doc(LEAK), "deep"));
        encrypted("updateUsingFields(base)", m -> m.updateUsingFields(doc(LEAK), "base"));
        encrypted("updateUsingFields async", m -> EncryptedWritePathsTest.<Doc>await(cb -> m.getConfig().writerSettings().getWriter().updateUsingFields(doc(LEAK), "encpaths", cb, "secret")));
        encrypted("buffered updateUsingFields(secret)", m -> bufferedWriter(m).updateUsingFields(buffered(LEAK), null, null, "secret"));
        encrypted("buffered updateUsingFields(sub,subs,subMap,deep,base)",
            m -> bufferedWriter(m).updateUsingFields(buffered(LEAK), null, null, "sub", "subs", "subMap", "deep", "base"));
        encrypted("buffered updateUsingFields(all)", m -> bufferedWriter(m).updateUsingFields(buffered(LEAK), null, null));
        // set: the field itself
        refused("set(secret)", m -> q(m).set("secret", LEAK));
        refused("set(map)", m -> q(m).set(Map.of("secret", LEAK)));
        refused("set(number)", m -> q(m).set("number", NUMBER));
        refused("set(renamed_secret)", m -> q(m).set("renamed_secret", LEAK));
        refused("set(named)", m -> q(m).set("named", LEAK));
        refused("set(oldSecret)", m -> q(m).set("oldSecret", LEAK));
        refused("set(secret) upsert multiple", m -> q(m).set("secret", LEAK, true, true));
        refused("setEnum", m -> q(m).setEnum(Map.of(Names.secret, LEAK)));
        refused("morphium.setInEntity(secret)", m -> m.setInEntity(doc("x"), "encpaths", Map.of("secret", (Object) LEAK), false, null));
        refused("buffered set(secret)", m -> bufferedWriter(m).set(q(m), Map.of("secret", (Object) LEAK), false, false, null));
        // set: dotted paths
        for (String path : List.of("sub.secret", "subs.0.secret", "subs.$[].secret", "subMap.a.secret", "deep.a.0.secret", "deep.a.$[].secret", "base.secret")) {
            refused("set(" + path + ")", m -> q(m).set(path, LEAK));
        }

        refused("set(subs.$.secret)", m -> m.createQueryFor(Doc.class).f("_id").eq("1").f("subs").exists().set("subs.$.secret", LEAK));
        refused("set(subs.$[x].secret)", m -> q(m).setArrayFilters(Map.of("x.other", "nothing")).set("subs.$[x].secret", LEAK));
        refused("buffered set(sub.secret)", m -> bufferedWriter(m).set(q(m), Map.of("sub.secret", (Object) LEAK), false, false, null));
        // GH-652: set() with an operator map
        refused("set($set secret)", m -> q(m).set(Map.of("$set", Map.of("secret", LEAK))));
        refused("set($set sub.secret)", m -> q(m).set("$set", Map.of("sub.secret", LEAK)));
        refused("set($set sub rawMap)", m -> q(m).set(Map.of("$set", Map.of("sub", rawSub(LEAK)))));
        refused("set($push subs rawMap)", m -> q(m).set(Map.of("$push", Map.of("subs", rawSub(LEAK)))));
        refused("set($inc number)", m -> {
            q(m).unset("number");
            q(m).set(Map.of("$inc", Map.of("number", NUMBER)));
        });
        refused("set($rename open to secret)", m -> {
            q(m).set("open", LEAK);
            q(m).unset("secret");
            q(m).set(Map.of("$rename", Map.of("open", "secret")));
        });
        refused("morphium.currentDate(secret)", m -> m.currentDate(q(m), "secret", false, false));
        refused("morphium.currentDate(sub.secret)", m -> m.currentDate(q(m), "sub.secret", false, false));
        refused("set($currentDate several)", m -> q(m).set(Map.of("$currentDate", Map.of("open", true, "secret", true))));
        refused("morphium.setInEntity($set)", m -> m.setInEntity(doc("x"), "encpaths", Map.of("$set", (Object) Map.of("secret", LEAK)), false, null));
        refused("buffered set($set sub.secret)", m -> bufferedWriter(m).set(q(m), Map.of("$set", (Object) Map.of("sub.secret", LEAK)), false, false, null));
        refused("buffered set($currentDate secret)", m -> bufferedWriter(m).set(q(m), Map.of("$currentDate", (Object) Map.of("secret", true)), false, false, null));
        refused("buffered set($rename)", m -> {
            q(m).set("open", LEAK);
            q(m).unset("secret");
            bufferedWriter(m).set(q(m), Map.of("$rename", (Object) Map.of("open", "secret")), false, false, null);
        });
        // set: whole values, as objects (encrypted by the mapper) and as raw maps (refused)
        encrypted("set(sub, obj)", m -> q(m).set("sub", new Sub(LEAK)));
        encrypted("set(subs, list)", m -> q(m).set("subs", List.of(new Sub(LEAK))));
        encrypted("set(subs.0, obj)", m -> q(m).set("subs.0", new Sub(LEAK)));
        encrypted("set(subMap, map)", m -> q(m).set("subMap", Map.of("a", new Sub(LEAK))));
        encrypted("set(subMap.a, obj)", m -> q(m).set("subMap.a", new Sub(LEAK)));
        encrypted("set(deep, map)", m -> q(m).set("deep", Map.of("a", List.of(new Sub(LEAK)))));
        encrypted("set(free, map with obj)", m -> q(m).set("free", Map.of("a", new Sub(LEAK))));
        encrypted("buffered set(sub, obj)", m -> bufferedWriter(m).set(q(m), Map.of("sub", (Object) new Sub(LEAK)), false, false, null));
        refused("set(sub, rawMap)", m -> q(m).set("sub", rawSub(LEAK)));
        refused("set(subs, rawMaps)", m -> q(m).set("subs", List.of(rawSub(LEAK))));
        refused("set(subMap, rawMaps)", m -> q(m).set("subMap", Map.of("a", rawSub(LEAK))));
        refused("set(subMap.a, rawMap)", m -> q(m).set("subMap.a", rawSub(LEAK)));
        refused("set(base, rawMap)", m -> q(m).set("base", rawSub(LEAK)));
        refused("set(deep, rawMaps)", m -> q(m).set("deep", Map.of("a", List.of(rawSub(LEAK)))));
        // push, pushAll
        encrypted("push(subs, obj)", m -> q(m).push("subs", new Sub(LEAK)));
        encrypted("pushAll(subs)", m -> q(m).pushAll("subs", List.of(new Sub(LEAK))));
        encrypted("push(deep.a, obj)", m -> q(m).push("deep.a", new Sub(LEAK)));
        encrypted("buffered push(subs, obj)", m -> bufferedWriter(m).pushPull(de.caluga.morphium.MorphiumStorageListener.UpdateTypes.PUSH, q(m), "subs", new Sub(LEAK), false, false, null));
        refused("push(subs, rawMap)", m -> q(m).push("subs", rawSub(LEAK)));
        refused("pushAll(subs, rawMaps)", m -> q(m).pushAll("subs", List.of(rawSub(LEAK))));
        refused("push(deep.a, rawMap)", m -> q(m).push("deep.a", rawSub(LEAK)));
        refused("push(secret)", m -> q(m).push("secret", LEAK));
        refused("push(sub.secret)", m -> q(m).push("sub.secret", LEAK));
        refused("addToSet(sub.secret)", m -> m.getWriterForClass(Doc.class).pushPull(de.caluga.morphium.MorphiumStorageListener.UpdateTypes.ADD_TO_SET, q(m), "sub.secret", LEAK, false, false, null));
        refused("pushAll(subs.0.secret)", m -> q(m).pushAll("subs.0.secret", List.of(LEAK)));
        refused("buffered push(subs, rawMap)", m -> bufferedWriter(m).pushPull(de.caluga.morphium.MorphiumStorageListener.UpdateTypes.PUSH, q(m), "subs", rawSub(LEAK), false, false, null));
        // numbers
        refused("inc(number)", m -> {
            q(m).unset("number");
            q(m).inc("number", NUMBER);
        });
        refused("dec(number)", m -> {
            q(m).unset("number");
            q(m).dec("number", -NUMBER, false, false);
        });
        refused("inc(map)", m -> {
            q(m).unset("number");
            m.inc(q(m), Map.of("number", (Number) NUMBER), false, false, null);
        });
        refused("entity inc(number)", m -> {
            q(m).unset("number");
            m.inc(doc("x"), "number", NUMBER);
        });
        refused("modify().inc(number)", m -> {
            q(m).unset("number");
            q(m).modify().inc("number", NUMBER).updateOne();
        });
        refused("modify().mul(number)", m -> {
            q(m).unset("number");
            q(m).modify().mul("number", NUMBER).updateOne();
        });
        refused("modify().min(number)", m -> {
            q(m).unset("number");
            q(m).modify().min("number", NUMBER).updateOne();
        });
        refused("modify().max(number)", m -> {
            q(m).unset("number");
            q(m).modify().max("number", NUMBER).updateOne();
        });
        refused("buffered inc(number)", m -> {
            q(m).unset("number");
            bufferedWriter(m).inc(q(m), "number", NUMBER, false, false, null);
        });
        refused("buffered inc(map)", m -> {
            q(m).unset("number");
            bufferedWriter(m).inc(q(m), Map.of("number", (Number) NUMBER), false, false, null);
        });
        refused("buffered entity inc(number)", m -> {
            q(m).unset("number");
            bufferedWriter(m).inc(buffered("x"), null, "number", NUMBER, null);
        });
        // findOneAndUpdate, update builder
        refused("findOneAndUpdate $set secret", m -> q(m).findOneAndUpdate(Map.of("$set", Map.of("secret", LEAK))));
        refused("findOneAndUpdate without operator", m -> q(m).findOneAndUpdate(Map.of("sub.secret", LEAK)));
        refused("findOneAndUpdate $set sub.secret", m -> q(m).findOneAndUpdate(Map.of("$set", Map.of("sub.secret", LEAK))));
        refused("findOneAndUpdate $set sub rawMap", m -> q(m).findOneAndUpdate(Map.of("$set", Map.of("sub", rawSub(LEAK)))));
        refused("findOneAndUpdate $setOnInsert upsert", m -> m.createQueryFor(Doc.class).f("_id").eq("2").findOneAndUpdate(Map.of("$setOnInsert", Map.of("sub.secret", LEAK)), true, true));
        refused("findOneAndUpdate $min sub.secret", m -> q(m).findOneAndUpdate(Map.of("$min", Map.of("sub.secret", "A" + LEAK)), false, true));
        refused("findOneAndUpdate $rename open to secret", m -> {
            q(m).set("open", LEAK);
            q(m).unset("secret");
            q(m).findOneAndUpdate(Map.of("$rename", Map.of("open", "secret")));
        });
        refused("findOneAndUpdate $push each rawMap", m -> q(m).findOneAndUpdate(Map.of("$push", Map.of("subs", Map.of("$each", List.of(rawSub(LEAK)))))));
        encrypted("findOneAndUpdate $set sub obj", m -> q(m).findOneAndUpdate(Map.of("$set", Map.of("sub", new Sub(LEAK)))));
        encrypted("findOneAndUpdate $push obj", m -> q(m).findOneAndUpdate(Map.of("$push", Map.of("subs", new Sub(LEAK)))));
        refused("modify().set(sub.secret)", m -> q(m).modify().set("sub.secret", LEAK).updateOne());
        refused("modify().addToSet(sub rawMap)", m -> q(m).modify().addToSet("subs", rawSub(LEAK)).updateOne());
        refused("modify().setOnInsert(base.secret)", m -> q(m).modify().setOnInsert("base.secret", LEAK).upsert().updateOne());
        refused("modify().rename(open, sub.secret)", m -> q(m).modify().rename("open", "sub.secret").updateOne());
        encrypted("modify().set(sub, obj)", m -> q(m).modify().set("sub", new Sub(LEAK)).updateOne());
        encrypted("modify().pushEach(subs)", m -> q(m).modify().pushEach("subs", List.of(new Sub(LEAK))).updateMany());
        // bulk
        refused("bulk set(secret)", m -> bulk(m, c -> c.addSetRequest(q(m), "secret", LEAK, false, false)));
        refused("bulk set(sub.secret)", m -> bulk(m, c -> c.addSetRequest(q(m), Map.of("sub.secret", LEAK), false, false)));
        refused("bulk set(sub, rawMap)", m -> bulk(m, c -> c.addSetRequest(q(m), "sub", rawSub(LEAK), false, false)));
        refused("bulk set(entity)", m -> bulk(m, c -> c.addSetRequest(doc("x"), "secret", LEAK, false)));
        refused("bulk min", m -> bulk(m, c -> c.addMinRequest(q(m), "secret", "A" + LEAK, false, false)));
        refused("bulk max", m -> bulk(m, c -> c.addMaxRequest(q(m), "secret", "z" + LEAK, false, false)));
        refused("bulk push", m -> bulk(m, c -> c.addPushRequest(q(m), "sub.secret", LEAK, false, false)));
        refused("bulk inc", m -> {
            q(m).unset("number");
            bulk(m, c -> c.addIncRequest(q(m), "number", NUMBER, false, false));
        });
        refused("bulk mul", m -> bulk(m, c -> c.addMulRequest(q(m), "number", NUMBER, false, false)));
        refused("bulk currentDate", m -> bulk(m, c -> c.addCurrentDateRequest(q(m), false, false, "secret")));
        refused("bulk rename", m -> {
            q(m).set("open", LEAK);
            q(m).unset("secret");
            bulk(m, c -> c.addRenameRequest(q(m), "open", "secret", false, false));
        });
        refused("bulk custom", m -> bulk(m, c -> c.addCustomUpdateRequest(q(m), Map.of("$set", Map.of("sub.secret", LEAK)), false, false)));
        encrypted("bulk set(sub, obj)", m -> bulk(m, c -> c.addSetRequest(q(m), "sub", new Sub(LEAK), false, false)));
        encrypted("bulk custom with serialized value",
            m -> bulk(m, c -> c.addCustomUpdateRequest(q(m), Map.of("$set", Map.of("sub", m.getMapper().serialize(new Sub(LEAK)))), false, false)));
        // raw maps for a class
        refused("storeMap(class)", m -> m.storeMap(Doc.class, new LinkedHashMap<>(Map.of("_id", "1", "secret", LEAK))));
        refused("saveMaps(class)", m -> m.saveMaps(Doc.class, List.of(new LinkedHashMap<>(Map.of("_id", "1", "sub", rawSub(LEAK))))));
        encrypted("storeMap(class) serialized", m -> m.storeMap(Doc.class, m.getMapper().serialize(doc(LEAK))));
        // an upsert writes the values of its filter into the new document
        refused("upsert set, filter on secret", m -> m.createQueryFor(Doc.class).f("secret").eq(LEAK).set("open", "x", true, false));
        refused("upsert inc, filter on sub.secret", m -> m.createQueryFor(Doc.class).f("sub.secret").eq(LEAK).inc("free.n", 1, true, false));
        refused("upsert findOneAndUpdate, filter on secret", m -> m.createQueryFor(Doc.class).f("secret").eq(LEAK).findOneAndUpdate(Map.of("$set", Map.of("open", "x")), true, true));
        refused("upsert bulk, filter on secret", m -> bulk(m, c -> c.addSetRequest(m.createQueryFor(Doc.class).f("secret").eq(LEAK), "open", "x", true, false)));
    }

    private enum Names {
        secret
    }

    private static boolean containsPlain(Object o) {
        if (o instanceof String s) {
            return s.contains(LEAK);
        }

        if (o instanceof Number n) {
            return n.longValue() == NUMBER;
        }

        if (o instanceof Map<?, ?> map) {
            return map.values().stream().anyMatch(EncryptedWritePathsTest::containsPlain);
        }

        if (o instanceof List<?> list) {
            return list.stream().anyMatch(EncryptedWritePathsTest::containsPlain);
        }

        return false;
    }

    private static void keys(Morphium m) {
        byte[] key = "1234567890abcdef".getBytes();
        m.getEncryptionKeyProvider().setEncryptionKey("k", key);
        m.getEncryptionKeyProvider().setDecryptionKey("k", key);
    }

    private static boolean isRefusal(Throwable t) {
        for (; t != null; t = t.getCause()) {
            if (t instanceof IllegalArgumentException && String.valueOf(t.getMessage()).contains("@Encrypted")) {
                return true;
            }
        }

        return false;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void noWritePathStoresPlainText(Morphium m) throws Exception {
        try (m) {
            keys(m);
            definePaths();
            List<String> failures = new ArrayList<>();

            for (Path p : paths) {
                m.clearCollection(Doc.class);
                Doc seed = doc("seed");
                seed.number = 1;
                m.store(seed);
                Throwable error = null;

                try {
                    p.write().run(m);
                    bufferedWriter(m).flush();
                } catch (Throwable t) {
                    error = t;
                }

                Thread.sleep(50);
                List<Map<String, Object>> raw = new ArrayList<>(m.createQueryFor(Doc.class).asMapList());
                String result;

                // the rename tests keep the marker in the field "open", which is not encrypted
                boolean plain = raw.stream().map(d -> {
                    Map<String, Object> copy = new LinkedHashMap<>(d);
                    copy.remove("open");
                    return copy;
                }).anyMatch(EncryptedWritePathsTest::containsPlain);

                if (plain) {
                    result = "PLAIN " + raw;
                } else if (error != null && isRefusal(error)) {
                    result = p.refused() ? null : "REFUSED " + error.getMessage();
                } else if (error != null) {
                    result = "ERROR " + error;
                } else if (p.refused()) {
                    result = "NOT REFUSED " + raw;
                } else {
                    // whatever was written can be read, and at least one value is the one that was written
                    try {
                        List<Doc> read = m.createQueryFor(Doc.class).asList();
                        result = read.stream().anyMatch(EncryptedWritePathsTest::hasMarker) ? null : "NOT READ BACK " + raw;
                    } catch (Exception e) {
                        result = "UNREADABLE " + e;
                    }
                }

                if (result != null) {
                    failures.add(p.name() + ": " + result);
                }
            }

            assertThat(failures).as(String.join("\n", failures)).isEmpty();
        }
    }

    private static boolean isMarker(Sub s) {
        return s != null && LEAK.equals(s.secret);
    }

    private static boolean hasMarker(Doc d) {
        return LEAK.equals(d.secret) || LEAK.equals(d.named) || Integer.valueOf(NUMBER).equals(d.number) || isMarker(d.sub)
            || d.subs != null && d.subs.stream().anyMatch(EncryptedWritePathsTest::isMarker)
            || d.subMap != null && d.subMap.values().stream().anyMatch(EncryptedWritePathsTest::isMarker)
            || d.deep != null && d.deep.values().stream().flatMap(List::stream).anyMatch(EncryptedWritePathsTest::isMarker)
            || d.base instanceof Derived derived && LEAK.equals(derived.secret)
            // Map<String, Object> members stay maps: the encrypted value in them is not decrypted by a read
            || d.free != null && !d.free.isEmpty();
    }

    /** GH-652: a refused operator map of set() writes nothing, neither directly nor buffered */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRefusedOperatorMapLeavesTheDocumentAsItWas(Morphium m) throws Exception {
        try (m) {
            keys(m);
            m.clearCollection(Doc.class);
            m.store(doc("seed"));
            Thread.sleep(100);
            List<Map<String, Object>> before = m.createQueryFor(Doc.class).asMapList();
            List<Map<String, Object>> values = List.of(
                Map.of("open", "changed", "$set", Map.of("secret", LEAK)),
                Map.of("$set", Map.of("open", "changed", "sub.secret", LEAK)),
                Map.of("$currentDate", Map.of("open", true, "secret", true)),
                Map.of("$rename", Map.of("open", "secret")));

            for (Map<String, Object> v : values) {
                assertThatThrownBy(() -> q(m).set(v)).as("direct " + v.keySet()).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("@Encrypted");
                assertThatThrownBy(() -> bufferedWriter(m).set(q(m), v, false, false, null)).as("buffered " + v.keySet())
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("@Encrypted");
            }

            bufferedWriter(m).flush();
            Thread.sleep(100);
            assertThat(m.createQueryFor(Doc.class).asMapList()).usingRecursiveComparison().isEqualTo(before);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void operatorMapsThatNameNoEncryptedFieldStillWork(Morphium m) throws Exception {
        try (m) {
            keys(m);
            m.clearCollection(Doc.class);
            Doc seed = doc("seed");
            seed.free = new LinkedHashMap<>(Map.of("x", "y"));
            m.store(seed);
            m.currentDate(q(m), "free.one", false, false);
            q(m).set(Map.of("$currentDate", Map.of("free.a", true, "free.b", true)));
            q(m).set(Map.of("$set", Map.of("open", "s")));
            q(m).set(Map.of("$unset", Map.of("secret", "", "sub.secret", "")));
            bufferedWriter(m).set(q(m), Map.of("$currentDate", (Object) Map.of("free.c", true)), false, false, null);
            bufferedWriter(m).flush();
            TestUtils.waitForConditionToBecomeTrue(10000, "the buffered set was not written",
                () -> ((Map<?, ?>) m.createQueryFor(Doc.class).asMapList().get(0).get("free")).containsKey("c"));
            Map<String, Object> raw = m.createQueryFor(Doc.class).asMapList().get(0);
            assertThat((Map<String, Object>) raw.get("free")).containsKeys("one", "a", "b", "c");
            assertThat(raw.get("open")).isEqualTo("s");
            assertThat(raw).doesNotContainKey("secret");
            assertThat((Map<String, Object>) raw.get("sub")).doesNotContainKey("secret");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void writesThatNameNoEncryptedFieldStillWork(Morphium m) throws Exception {
        try (m) {
            keys(m);
            m.clearCollection(Doc.class);
            m.store(doc("seed"));
            q(m).set("sub.other", "a");
            q(m).set("subs.0.other", "b");
            q(m).set("free", Map.of("secret", "a free map has no encrypted fields"));
            q(m).set("free.secret", "still free");
            q(m).set("sub", Map.of("other", "c"));
            q(m).push("subs", Map.of("other", "d"));
            q(m).findOneAndUpdate(Map.of("$set", Map.of("base.other", "e")));
            q(m).findOneAndUpdate(Map.of("$rename", Map.of("secret", "free.moved")));
            q(m).set("sub", (Object) null);
            m.createQueryFor(Doc.class).f("secret").eq("nothing").set("open", "x");
            Map<String, Object> raw = m.createQueryFor(Doc.class).asMapList().get(0);
            assertThat(raw.get("secret")).isNull();
            assertThat(raw.get("subs").toString()).contains("other=b", "other=d");
        }
    }

}
