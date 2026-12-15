package de.caluga.test.morphium.driver;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.xerial.snappy.Snappy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("driver")
public class WireProtocolTests {
    private Logger log = LoggerFactory.getLogger(WireProtocolTests.class);
    @Test
    public void testOpMsg() throws Exception {
        OpMsg msg = new OpMsg();
        msg.setMessageId(123);
        msg.setResponseTo(42);
        msg.setFlags(OpMsg.EXHAUST_ALLOWED);
        msg.setFirstDoc(Doc.of("hello", 1));
        byte[] data = msg.bytes();
        WireProtocolMessage wp = WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertNotNull(wp);
        ;
        assertTrue((wp instanceof OpMsg));
    }

    @Test
    public void compressionTests() throws Exception {
        String payload = "foo bar foo bar and so on - need some length to make it shorter";
        payload = payload + payload + payload;
        byte[] data = payload.getBytes();
        byte[] compressed = Snappy.compress(data);
        log.info("Snappy: original data length: " + data.length + " compressed: " + compressed.length);
        byte[] uncompressed = Snappy.uncompress(compressed);
        assertEquals(data.length, uncompressed.length);
        assertEquals(payload, new String(uncompressed));
        //zlib
        ByteArrayOutputStream bout = new ByteArrayOutputStream();
        DeflaterOutputStream out = new DeflaterOutputStream(bout);
        out.write(data);
        out.close();
        out.flush();
        compressed = bout.toByteArray();
        log.info("Zlib: original data length: " + data.length + " compressed: " + compressed.length);
        InflaterInputStream in = new InflaterInputStream(new ByteArrayInputStream(compressed));
        byte[] b = new byte[100];
        int r = 0;
        var o = new ByteArrayOutputStream();

        while ((r = in.read(b, 0, 100)) != -1) {
            o.write(b, 0, r);
        }

        o.close();
        uncompressed = o.toByteArray();
        assertEquals(data.length, uncompressed.length);
        assertEquals(payload, new String(uncompressed));
    }

    @ParameterizedTest
    @ValueSource(ints = {OpCompressed.COMPRESSOR_ZLIB, OpCompressed.COMPRESSOR_SNAPPY})
    public void testOpCompressed(int compressor) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setMessageId(123);
        msg.setResponseTo(42);
        msg.setFlags(OpMsg.EXHAUST_ALLOWED);
        msg.setFirstDoc(Doc.of("hello", 1));
        byte[] payload = msg.getPayload();
        OpCompressed cmp = new OpCompressed();
        cmp.setOriginalOpCode(msg.getOpCode());
        cmp.setUncompressedSize(payload.length);
        cmp.setMessageId(msg.getMessageId());
        cmp.setResponseTo(msg.getResponseTo());
        cmp.setCompressedMessage(payload);
        cmp.setCompressorId(compressor);

        OpCompressed parsed = assertInstanceOf(OpCompressed.class,
                WireProtocolMessage.parseFromStream(new ByteArrayInputStream(cmp.bytes())));
        assertEquals(msg.getOpCode(), parsed.getOriginalOpCode());
        assertEquals(msg.getMessageId(), parsed.getMessageId());
        assertEquals(msg.getResponseTo(), parsed.getResponseTo());
        assertEquals(payload.length, parsed.getUncompressedSize());
        OpMsg inner = new OpMsg();
        inner.parsePayload(parsed.getCompressedMessage(), 0);
        assertEquals(msg.getFirstDoc(), inner.getFirstDoc());
        assertEquals(msg.getFlags(), inner.getFlags());
    }
}
