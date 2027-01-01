package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.WatchCommand;

/** GitHub #616: the parts of refusing a unique index on duplicates that only the InMemoryDriver has. */
@Tag("inmemory")
public class UniqueIndexRefusalTest {

    private static final String DB = "gh616_refusal";
    private static final String COLL = "docs";

    private InMemoryDriver drv;
    private final AtomicBoolean watching = new AtomicBoolean(true);

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        watching.set(false);
        drv.close();
    }

    private void insert(Map<String, Object>... docs) throws Exception {
        drv.insert(DB, COLL, new ArrayList<>(List.of(docs)), null);
    }

    private void duplicates() throws Exception {
        insert(Doc.of("_id", 1, "v", "a"), Doc.of("_id", 2, "v", "a"));
    }

    private static int code(MorphiumDriverException e) {
        return ((Number) e.getMongoCode()).intValue();
    }

    private Map<?, ?> ttlRegistry() throws Exception {
        Field f = InMemoryDriver.class.getDeclaredField("collectionsWithTtlIndex");
        f.setAccessible(true);
        return (Map<?, ?>) f.get(drv);
    }

    @Test
    void aRefusedTtlIndexIsNotRegisteredAndAnnouncesNothing() throws Exception {
        duplicates();
        List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
        WatchCommand w = new WatchCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL).setShowExpandedEvents(true)
        .setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                events.add(data);
            }

            @Override
            public boolean isContinued() {
                return watching.get();
            }
        });
        Thread t = new Thread(() -> {
            try {
                drv.watch(w);
            } catch (Exception ignored) {
            }
        });
        t.setDaemon(true);
        t.start();
        Thread.sleep(300);

        MorphiumDriverException e = assertThrows(MorphiumDriverException.class,
                () -> drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("unique", true, "expireAfterSeconds", 10)));

        assertThat(code(e)).isEqualTo(11000);
        assertThat(e.getMongoReason()).isEqualTo("DuplicateKey");
        assertThat(ttlRegistry()).isEmpty();
        // a write after the refusal: everything emitted before it has arrived, too
        insert(Doc.of("_id", 3, "v", "c"));
        long deadline = System.currentTimeMillis() + 10_000;

        while (events.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }

        assertThat(events).extracting(ev -> ev.get("operationType")).containsExactly("insert");
    }

    @Test
    void aRefusalOnAMissingCollectionIsImpossibleAndNothingElseCreatesOne() throws Exception {
        drv.createIndex(DB, "absent", Doc.of("v", 1), Doc.of("unique", true));
        assertThat(drv.getIndexes(DB, "absent")).hasSize(2);
    }

    @Test
    void theTypedCommandGivesADriverExceptionAndTheGenericCommandKeepsItInTheCauseChain() throws Exception {
        duplicates();
        Map<String, Object> spec = Doc.of("key", Doc.of("v", 1), "name", "v_1", "unique", true);

        MorphiumDriverException typed = assertThrows(MorphiumDriverException.class,
                () -> new CreateIndexesCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL).setIndexes(List.of(spec)).execute());
        assertThat(code(typed)).isEqualTo(11000);

        GenericCommand generic = new GenericCommand(drv);
        generic.setDb(DB);
        generic.setColl(COLL);
        generic.setCmdData(Doc.of("createIndexes", COLL, "$db", DB, "indexes", List.of(spec)));
        RuntimeException wrapped = assertThrows(RuntimeException.class, () -> drv.runCommand(generic));
        assertThat(wrapped).isInstanceOf(MorphiumDriverException.class);
        assertThat(code((MorphiumDriverException) wrapped)).isEqualTo(11000);
    }

    private void assertDuplicateKeyAtCommit() {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> drv.commitTransaction());
        assertThat(code(e)).isEqualTo(11000);
        assertThat(e.getMongoReason()).isEqualTo("DuplicateKey");
        assertThat(e.getErrorLabels()).isNullOrEmpty();
        assertThat(drv.isTransactionInProgress()).isFalse();
    }

    @Test
    void aUniqueIndexOverTheDocumentsOfATransactionFailsTheCommitWithoutALabel() throws Exception {
        drv.startTransaction(false);
        drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("unique", true));
        duplicates();

        assertDuplicateKeyAtCommit();
        assertThat(drv.find(DB, COLL, Doc.of(), null, null, 0, 0)).isEmpty();
    }

    @Test
    void aPendingIndexThatExistsByNowIsANoOp() throws Exception {
        drv.startTransaction(false);
        drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("name", "plain"));
        duplicates();
        var ctx = drv.getTransactionContext();
        drv.setTransactionContext(null);
        drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("name", "plain"));
        drv.setTransactionContext(ctx);

        drv.commitTransaction();
        assertThat(drv.find(DB, COLL, Doc.of(), null, null, 0, 0)).hasSize(2);
    }

    /** #702: a unique index beside a plain one on the same key is a second index, it is built */
    @Test
    void aUniqueIndexBesideAPlainOneIsBuiltAtTheCommit() throws Exception {
        drv.startTransaction(false);
        drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("name", "plain"));
        drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("name", "unique", "unique", true));
        duplicates();

        assertDuplicateKeyAtCommit();
    }

    /** #702: the same index under another name was created meanwhile, mongod refuses that */
    @Test
    void aPendingIndexThatExistsByNowUnderAnotherNameIsAWriteConflict() throws Exception {
        drv.startTransaction(false);
        drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("name", "mine"));
        var ctx = drv.getTransactionContext();
        drv.setTransactionContext(null);
        drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("name", "theirs"));
        drv.setTransactionContext(ctx);

        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> drv.commitTransaction());
        assertThat(code(e)).isEqualTo(112);
    }

    private static final String DUMP = "{ \"_id\" : 1723891234567, \"db\" : \"" + DB + "\", \"data\" : { \"" + COLL + "\" : [ "
            + "{ \"_id\" : 1, \"v\" : \"secret-duplicate\" }, { \"_id\" : 2, \"v\" : \"secret-duplicate\" } ] }, "
            + "\"indexes\" : { \"" + COLL + "\" : [ { \"key\" : { \"v\" : 1 }, \"name\" : \"uniq_v\", \"unique\" : true }, "
            + "{ \"key\" : { \"w\" : 1 }, \"name\" : \"w_1\" } ] } }";

    @Test
    void aRestoreWithDuplicatesKeepsTheOtherIndexesAndLogsNoValue(@TempDir Path tmp) throws Exception {
        File f = tmp.resolve("dup.morphium.gz").toFile();

        try (GZIPOutputStream gz = new GZIPOutputStream(new FileOutputStream(f))) {
            gz.write(DUMP.getBytes(StandardCharsets.UTF_8));
        }

        Logger logger = (Logger) LoggerFactory.getLogger("de.caluga.morphium.driver.inmem");
        Level level = logger.getLevel();
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        logger.setLevel(Level.TRACE);
        logger.addAppender(log);
        List<String> failed;

        try {
            failed = drv.restoreInternal(new FileInputStream(f));
        } finally {
            logger.detachAppender(log);
            logger.setLevel(level);
        }

        assertThat(failed).singleElement().asString().contains(COLL, "uniq_v", "11000").doesNotContain("secret-duplicate");
        assertThat(log.list).isNotEmpty().allSatisfy(ev -> assertThat(ev.getFormattedMessage()
                    + (ev.getThrowableProxy() == null ? "" : ev.getThrowableProxy().getMessage())).doesNotContain("secret-duplicate"));
        assertThat(drv.getIndexes(DB, COLL).stream().map(i -> String.valueOf(((Map<?, ?>) i.get("$options")).get("name"))).toList()).contains("w_1")
        .doesNotContain("uniq_v");
        insert(Doc.of("_id", 3, "v", "secret-duplicate"));
        assertThat(drv.find(DB, COLL, Doc.of("v", "secret-duplicate"), null, null, 0, 0)).hasSize(3);
    }
}
