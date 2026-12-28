package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** GH-604: the TTL sweep removes the expired document, not the one whose _id has the same hex digits */
@Tag("inmemory")
public class InMemTtlObjectIdStringTest {

    @Test
    void ttlKeepsTheOtherType() throws Exception {
        String hex = "5f0000000000000000000001";

        for (boolean expireTheId : new boolean[] {false, true}) {
            InMemoryDriver drv = new InMemoryDriver();
            drv.setExpireCheck(100);
            drv.connect();

            try {
                Date past = new Date(System.currentTimeMillis() - 60_000);
                Date future = new Date(System.currentTimeMillis() + 3_600_000);
                drv.insert("ttldb", "c", List.of(Doc.of("_id", hex, "d", expireTheId ? future : past),
                        Doc.of("_id", new ObjectId(hex), "d", expireTheId ? past : future)), null);
                MongoConnection con = drv.getPrimaryConnection(null);

                try {
                    new CreateIndexesCommand(con).addIndex(Doc.of("d", 1), Doc.of("name", "d_1", "expireAfterSeconds", 0))
                            .setDb("ttldb").setColl("c").execute();
                } finally {
                    drv.releaseConnection(con);
                }

                List<Map<String, Object>> left = null;

                for (int i = 0; i < 100; i++) {
                    left = drv.find("ttldb", "c", Doc.of(), null, null, 0, 0);

                    if (left.size() == 1) {
                        break;
                    }

                    Thread.sleep(100);
                }

                assertEquals(1, left.size());
                assertEquals(expireTheId, left.get(0).get("_id") instanceof String, "the survivor");
            } finally {
                drv.close();
            }
        }
    }
}
