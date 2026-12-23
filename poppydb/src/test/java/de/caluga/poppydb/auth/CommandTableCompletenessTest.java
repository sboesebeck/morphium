package de.caluga.poppydb.auth;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.netty.MongoCommandHandler;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/** Deny-by-default only works if the command table covers everything the server advertises or dispatches. */
public class CommandTableCompletenessTest {

    private InMemoryDriver drv;
    private final AtomicInteger msgId = new AtomicInteger(1);

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        if (drv != null) {
            drv.close();
        }
    }

    private MongoCommandHandler handler() {
        return new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1),
                "localhost", 17017, "rs0", List.of("localhost:17017"), true, "localhost:17017",
                0, () -> null);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void everyAdvertisedCommandHasATableEntry() {
        EmbeddedChannel ch = new EmbeddedChannel(handler());
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(Doc.of("listCommands", 1, "$db", "admin"));
        ch.writeInbound(msg);
        OpMsg reply = ch.readOutbound();
        assertThat(reply).isNotNull();
        Map<String, Object> answer = reply.getFirstDoc();
        assertThat(answer.get("ok")).isEqualTo(1.0);
        Map<String, Object> commands = (Map<String, Object>) answer.get("commands");
        assertThat(commands).isNotEmpty();

        List<String> missing = new ArrayList<>();
        for (String command : commands.keySet()) {
            if (!CommandAuthorizer.hasTableEntry(command)) {
                missing.add(command);
            }
        }
        assertThat(missing).as("commands advertised by listCommands without a table entry").isEmpty();
    }

    @Test
    public void everyDispatchedCommandHasATableEntry() throws Exception {
        Path source = Path.of("src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java");
        if (!Files.exists(source)) {
            source = Path.of("poppydb/src/main/java/de/caluga/poppydb/netty/MongoCommandHandler.java");
        }
        assertThat(source).exists();
        String text = Files.readString(source);
        int start = text.indexOf("private void dispatchOpMsgNow(");
        int end = text.indexOf("// -- replication flow control", start);
        assertThat(start).isPositive();
        assertThat(end).isGreaterThan(start);
        String dispatch = text.substring(start, end);

        Matcher m = Pattern.compile("case\\s+\"([^\"]+)\"\\s*:").matcher(dispatch);
        List<String> missing = new ArrayList<>();
        int seen = 0;
        while (m.find()) {
            seen++;
            String command = m.group(1);
            if (!CommandAuthorizer.hasTableEntry(command)) {
                missing.add(command);
            }
        }
        assertThat(seen).as("switch cases found in dispatchOpMsgNow").isPositive();
        assertThat(missing).as("commands dispatched in dispatchOpMsgNow without a table entry").isEmpty();
    }
}
