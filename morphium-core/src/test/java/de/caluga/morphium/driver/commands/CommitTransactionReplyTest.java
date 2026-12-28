package de.caluga.morphium.driver.commands;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.wire.MongoConnection;

/** #602: a commit that is answered with ok:1 and a writeConcernError has not succeeded. */
@Tag("core")
public class CommitTransactionReplyTest {

    private static CommitTransactionCommand commitAnsweredWith(Map<String, Object> reply) {
        MongoConnection con = (MongoConnection) Proxy.newProxyInstance(MongoConnection.class.getClassLoader(),
                new Class<?>[] {MongoConnection.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "sendCommand" -> 1;
                    case "readSingleAnswer" -> reply;
                    case "getConnectedTo" -> "host:27017";
                    case "isConnected" -> true;
                    default -> null;
                });
        return new CommitTransactionCommand(con).setTxnNumber(1).setLsid(UUID.randomUUID());
    }

    @Test
    public void writeConcernErrorIsThrownWithItsCodeAndLabels() {
        CommitTransactionCommand cmd = commitAnsweredWith(Doc.of("ok", 1.0, "writeConcernError",
                Doc.of("code", 64, "errmsg", "waiting for replication timed out"), "errorLabels",
                java.util.List.of("UnknownTransactionCommitResult")));
        WriteConcernNotSatisfiedException e = assertThrows(WriteConcernNotSatisfiedException.class, cmd::execute);
        assertEquals(64, ((Number) e.getMongoCode()).intValue());
        assertEquals(java.util.List.of("UnknownTransactionCommitResult"), e.getErrorLabels());
    }

    @Test
    public void aPlainOkIsACommit() {
        assertDoesNotThrow(() -> commitAnsweredWith(Doc.of("ok", 1.0)).execute());
    }
}
