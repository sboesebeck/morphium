package de.caluga.test.mongo.suite.base;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.bson.types.Binary;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.Utils;
import de.caluga.morphium.annotations.AdditionalData;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonDecoder;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.json.JsonParser;
import de.caluga.morphium.objectmapping.EncryptedValues;

/** GH-626: what a BSON binary of a subtype other than 0 turns into in the typed API. No database. */
@Tag("core")
public class BinarySubtypeMappingTest {

    private static final byte[] DATA = {1, 2, 3, 4, 5};

    private final ObjectMapperImpl mapper = new ObjectMapperImpl();

    @Entity
    public static class Holder {
        @Id
        public String id;
        public byte[] bytes;
        public Binary binary;
        public Object object;
        public UUID uuid;
        public List<byte[]> byteList;
        public Set<byte[]> byteSet;
        public byte[][] byteArrays;
        public List<List<byte[]>> nested;
        public Map<String, byte[]> byteMap;
        public Map<String, List<byte[]>> byteListMap;
        public List<Binary> binaries;
        public List<Byte> single;
        public List<Object> objects;
        public Map<String, Object> objectMap;
    }

    @Entity
    public static class BytesId {
        @Id
        public byte[] id;
    }

    @Entity
    public static class BinaryId {
        @Id
        public Binary id;
    }

    @Entity
    public static class TypedRest {
        @Id
        public String id;
        @AdditionalData(readOnly = false)
        public Map<String, byte[]> rest;
    }

    @Entity
    public static class UntypedRest {
        @Id
        public String id;
        @AdditionalData(readOnly = false)
        public Map<String, Object> rest;
    }

    @Embedded
    public record Rec(byte[] bytes, List<byte[]> list, Map<String, byte[]> map, Binary binary, Object object) {}

    private static Binary of(int subtype) {
        return new Binary((byte) subtype, DATA);
    }

    /** the values as a driver hands them out */
    private static Map<String, Object> wire(Map<String, Object> doc) throws Exception {
        return BsonDecoder.decodeDocument(BsonEncoder.encodeDocument(doc));
    }

    private Holder read(String field, Object value) throws Exception {
        return mapper.deserialize(Holder.class, wire(Doc.of("_id", "a", field, value)));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 5, 6, 7, 8, 9, 0x80, 0xFF, 3, 4})
    public void everyByteArrayTargetGetsThePayload(int subtype) throws Exception {
        // subtype 3 and 4 with 5 bytes: not a UUID
        Binary v = of(subtype);

        assertThat(read("bytes", v).bytes).isEqualTo(DATA);
        assertThat(read("byte_list", List.of(v)).byteList).containsExactly(DATA);
        assertThat(read("byte_set", List.of(v)).byteSet).containsExactly(DATA);
        assertThat(read("byte_arrays", List.of(v)).byteArrays).isEqualTo(new byte[][] {DATA});
        assertThat(read("nested", List.of(List.of(v))).nested.get(0)).containsExactly(DATA);
        assertThat(read("byte_map", Doc.of("k", v)).byteMap.get("k")).isEqualTo(DATA);
        assertThat(read("byte_list_map", Doc.of("k", List.of(v))).byteListMap.get("k")).containsExactly(DATA);
        if (subtype != 0) {
            // a single byte[] in a List<byte[]> field was never read as one element (6.x too), only a binary of another subtype is
            assertThat(read("byte_list", v).byteList).containsExactly(DATA);
        }

        assertThat(read("single", v).single).containsExactly((byte) 1, (byte) 2, (byte) 3, (byte) 4, (byte) 5);
        assertThat(mapper.deserialize(BytesId.class, wire(Doc.of("_id", v))).id).isEqualTo(DATA);
        assertThat(mapper.deserialize(TypedRest.class, wire(Doc.of("_id", "a", "other", v))).rest.get("other")).isEqualTo(DATA);

        Rec rec = mapper.deserialize(Rec.class, wire(Doc.of("bytes", v, "list", List.of(v), "map", Doc.of("k", v))));
        assertThat(rec.bytes()).isEqualTo(DATA);
        assertThat(rec.list()).containsExactly(DATA);
        assertThat(rec.map().get("k")).isEqualTo(DATA);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 5, 6, 7, 8, 9, 0x80, 0xFF})
    public void binaryAndUntypedTargetsKeepTheSubtype(int subtype) throws Exception {
        Binary v = of(subtype);

        assertThat(read("binary", v).binary).isEqualTo(v);
        assertThat(read("object", v).object).isEqualTo(v);
        assertThat(read("binaries", List.of(v)).binaries).containsExactly(v);
        assertThat(read("objects", List.of(v)).objects).containsExactly(v);
        assertThat(read("object_map", Doc.of("k", v)).objectMap).containsEntry("k", v);
        assertThat(mapper.deserialize(BinaryId.class, wire(Doc.of("_id", v))).id).isEqualTo(v);
        assertThat(mapper.deserialize(UntypedRest.class, wire(Doc.of("_id", "a", "other", v))).rest).containsEntry("other", v);

        Rec rec = mapper.deserialize(Rec.class, wire(Doc.of("binary", v, "object", v)));
        assertThat(rec.binary()).isEqualTo(v);
        assertThat(rec.object()).isEqualTo(v);
    }

    @Test
    public void aBinaryTargetAlsoReadsTheGenericSubtype() throws Exception {
        Binary generic = new Binary(DATA);

        assertThat(read("binary", DATA).binary).isEqualTo(generic);
        assertThat(read("binaries", List.of(DATA)).binaries).containsExactly(generic);
        assertThat(mapper.deserialize(BinaryId.class, wire(Doc.of("_id", DATA))).id).isEqualTo(generic);
        assertThat(mapper.deserialize(Rec.class, wire(Doc.of("binary", DATA))).binary()).isEqualTo(generic);
    }

    @Test
    public void aUuidFieldReadsSixteenBytesOfAnotherSubtype() throws Exception {
        assertThat(read("uuid", new Binary((byte) 5, new byte[16])).uuid).isEqualTo(new UUID(0, 0));
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 9, 0x80})
    public void aBinaryIsStoredAsItIsEverywhere(int subtype) {
        Binary v = of(subtype);
        Holder h = new Holder();
        h.binary = v;
        h.object = v;
        h.binaries = List.of(v);
        h.objects = List.of(v);
        h.objectMap = new HashMap<>(Map.of("k", v));
        UntypedRest rest = new UntypedRest();
        rest.rest = new HashMap<>(Map.of("other", v));

        Map<String, Object> stored = mapper.serialize(h);

        assertThat(stored.get("binary")).isSameAs(v);
        assertThat(stored.get("object")).isSameAs(v);
        assertThat((List<Object>) stored.get("binaries")).containsExactly(v);
        assertThat((List<Object>) stored.get("objects")).containsExactly(v);
        assertThat((Map<String, Object>) stored.get("object_map")).containsEntry("k", v);
        assertThat(mapper.serialize(rest)).containsEntry("other", v);
        assertThat(mapper.marshallIfNecessary(v)).isSameAs(v);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 9, 0xFF})
    public void theJsonOfABinaryIsValidAndReadByAnEncryptedField(int subtype) throws Exception {
        String json = Utils.toJsonString(Doc.of("v", of(subtype)));
        assertThat((Map<String, Object>) JsonParser.parse(json)).containsKey("v");

        Object decoded = EncryptedValues.decode(mapper.getARHelper(), Holder.class.getField("binary"), Utils.toJsonString(of(subtype)));

        assertThat(decoded).isEqualTo(of(subtype));
    }
}
