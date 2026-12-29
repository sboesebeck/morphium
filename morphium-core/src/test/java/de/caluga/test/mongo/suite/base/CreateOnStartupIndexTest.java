package de.caluga.test.mongo.suite.base;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Capped;
import de.caluga.morphium.annotations.Collation;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.annotations.caching.AsyncWrites;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.messaging.Msg;

/**
 * GitHub #615: IndexCheck.CREATE_ON_STARTUP has to create the indexes of collections that do not exist yet. Each test builds its own Morphium on an empty database.
 */
@Tag("core")
public class CreateOnStartupIndexTest extends MultiDriverTestBase {

    private static final String UNIQUE = "gh615_unique";
    private static final String NO_INDEX = "gh615_no_index";
    private static final String CAPPED = "gh615_capped";
    private static final String SHARED = "gh615_shared";
    private static final String COLLATION = "gh615_collation";
    private static final String ASYNC = "gh615_async";
    private static final String BUFFERED = "gh615_buffered";
    private static final String BROKEN = "gh615_broken";
    private static final String MSG = "gh615_msg";

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void freshDatabaseGetsIndexesIncludingUnique(Morphium base) throws Exception {
        onEmptyDatabase(base, "fresh", cfg -> { }, m -> {
            assertThat(keys(m, UNIQUE)).contains("name", "value");
            assertThat(index(m, UNIQUE, "name").getUnique()).isTrue();
            m.insert(new UniqueEntity("same"));
            assertThrows(RuntimeException.class, () -> m.insert(new UniqueEntity("same")));
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void warnOnStartupNeitherCreatesNorWarns(Morphium base) throws Exception {
        ListAppender<ILoggingEvent> log = capture();

        try {
            onEmptyDatabase(base, "warn", cfg -> cfg.collectionCheckSettings().setIndexCheck(IndexCheck.WARN_ON_STARTUP), m -> {
                assertThat(m.exists(m.getDatabase(), UNIQUE)).isFalse();
                assertThat(messages(log, Level.WARN)).noneMatch(s -> s.contains(UniqueEntity.class.getName()));
            });
        } finally {
            release(log);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void entityWithoutIndexGetsNoCollection(Morphium base) throws Exception {
        onEmptyDatabase(base, "noindex", cfg -> { }, m -> {
            assertThat(m.exists(m.getDatabase(), UNIQUE)).isTrue();
            assertThat(m.exists(m.getDatabase(), NO_INDEX)).isFalse();
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cappedEntityStaysCappedAndGetsItsIndex(Morphium base) throws Exception {
        for (CappedCheck check : CappedCheck.values()) {
            onEmptyDatabase(base, "capped" + check.ordinal(), cfg -> cfg.collectionCheckSettings().setCappedCheck(check), m -> {
                assertThat(keys(m, CAPPED)).as("%s", check).contains("name");
                boolean capped = check == CappedCheck.CREATE_ON_STARTUP || check == CappedCheck.CREATE_ON_WRITE_NEW_COL;
                assertThat(m.getDriver().isCapped(m.getDatabase(), CAPPED)).as("%s", check).isEqualTo(capped);
            });
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cappedCreatedAtStartupGetsIndexesWithCreateOnWrite(Morphium base) throws Exception {
        onEmptyDatabase(base, "combo", cfg -> cfg.collectionCheckSettings().setIndexCheck(IndexCheck.CREATE_ON_WRITE_NEW_COL)
        .setCappedCheck(CappedCheck.CREATE_ON_STARTUP), m -> {
            assertThat(m.getDriver().isCapped(m.getDatabase(), CAPPED)).isTrue();
            assertThat(keys(m, CAPPED)).contains("name");
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void schemaAndCommentSurviveAnIndexOnASharedCollection(Morphium base) throws Exception {
        onEmptyDatabase(base, "shared", cfg -> { }, m -> {
            assertThat(keys(m, SHARED)).contains("name");

            // the InMemoryDriver, and PoppyDB with it, reports neither validator nor collation
            if (!m.getDriver().isInMemoryBackend()) {
                assertThat(options(m, SHARED)).containsKey("validator");
            }
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void collationSurvivesAnIndex(Morphium base) throws Exception {
        onEmptyDatabase(base, "collation", cfg -> { }, m -> {
            assertThat(keys(m, COLLATION)).contains("name");

            if (!m.getDriver().isInMemoryBackend()) {
                assertThat(options(m, COLLATION)).containsKey("collation");
            }
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void asyncAndBufferedEntitiesHaveTheirIndexAfterTheConstructor(Morphium base) throws Exception {
        onEmptyDatabase(base, "writers", cfg -> { }, m -> {
            assertThat(keys(m, ASYNC)).contains("name");
            assertThat(keys(m, BUFFERED)).contains("name");
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void oneFailingIndexDoesNotCostTheOthers(Morphium base) throws Exception {
        ListAppender<ILoggingEvent> log = capture();

        try {
            onEmptyDatabase(base, "broken", cfg -> { }, m -> {
                assertThat(keys(m, BROKEN)).contains("name", "value");
                assertThat(messages(log, Level.ERROR)).anyMatch(s -> s.contains(BrokenEntity.class.getName()) && s.contains("doesNotExist"));
                assertThat(keys(m, UNIQUE)).contains("name");
            });
        } finally {
            release(log);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void duplicatesAreLoggedWithoutValuesAndTheOtherIndexesAreThere(Morphium base) throws Exception {
        // the InMemoryDriver, and PoppyDB with it, accepts a unique index on duplicate values
        assumeTrue(!base.getDriver().isInMemoryBackend());
        ListAppender<ILoggingEvent> log = capture();
        String db = base.getDatabase() + "_dup";

        try {
            drop(base, db);

            try (Morphium m = new Morphium(config(base, db, cfg -> cfg.collectionCheckSettings().setIndexCheck(IndexCheck.NO_CHECK)))) {
                m.insert(new UniqueEntity("secret-duplicate"));
                m.insert(new UniqueEntity("secret-duplicate"));
            }

            try (Morphium m = new Morphium(config(base, db, cfg -> { }))) {
                assertThat(keys(m, UNIQUE)).contains("value").doesNotContain("name");
                assertThat(messages(log, Level.ERROR)).anyMatch(s -> s.contains(UniqueEntity.class.getName()) && s.contains("E11000"));
                assertThat(messages(log, Level.WARN)).noneMatch(s -> s.contains("secret-duplicate"));
            }
        } finally {
            release(log);
            drop(base, db);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void secondStartLeavesTheIndexesAsTheyAre(Morphium base) throws Exception {
        String db = base.getDatabase() + "_second";

        try {
            drop(base, db);

            // the first stays open: an InMemoryDriver forgets the database with its last instance
            try (Morphium first = new Morphium(config(base, db, cfg -> { }))) {
                assertThat(first.getIndexesFromMongo(UNIQUE)).hasSize(3);
                ListAppender<ILoggingEvent> log = capture();

                try (Morphium second = new Morphium(config(base, db, cfg -> { }))) {
                    assertThat(second.getIndexesFromMongo(UNIQUE)).hasSize(3);
                    assertThat(messages(log, Level.INFO)).noneMatch(s -> s.contains(UniqueEntity.class.getName()));
                } finally {
                    release(log);
                }
            }
        } finally {
            drop(base, db);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void twoInstancesStartingAtTheSameTime(Morphium base) throws Exception {
        String db = base.getDatabase() + "_twins";
        List<Morphium> started = new ArrayList<>();

        try {
            drop(base, db);
            var a = CompletableFuture.supplyAsync(() -> new Morphium(config(base, db, cfg -> { })));
            var b = CompletableFuture.supplyAsync(() -> new Morphium(config(base, db, cfg -> { })));
            started.add(a.get(120, TimeUnit.SECONDS));
            started.add(b.get(120, TimeUnit.SECONDS));
            assertThat(keys(started.get(0), UNIQUE)).contains("name", "value");
            assertThat(started.get(0).getDriver().isCapped(db, CAPPED)).isTrue();
        } finally {
            started.forEach(Morphium::close);
            drop(base, db);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void messageSubclassIsLeftToMessaging(Morphium base) throws Exception {
        onEmptyDatabase(base, "msg", cfg -> { }, m -> {
            assertThat(m.exists(m.getDatabase(), UNIQUE)).isTrue();
            assertThat(m.exists(m.getDatabase(), MSG)).isFalse();
        });
    }

    private interface Check {
        void run(Morphium m) throws Exception;
    }

    private void onEmptyDatabase(Morphium base, String suffix, Consumer<MorphiumConfig> settings, Check check) throws Exception {
        String db = base.getDatabase() + "_" + suffix;

        try {
            drop(base, db);

            try (Morphium m = new Morphium(config(base, db, settings))) {
                check.run(m);
            }
        } finally {
            drop(base, db);
        }
    }

    private static MorphiumConfig config(Morphium base, String db, Consumer<MorphiumConfig> settings) {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(base.getConfig().asProperties());
        cfg.driverSettings().setDefaultReadPreference(base.getConfig().driverSettings().getDefaultReadPreference());

        if (base.getDriver() instanceof InMemoryDriver) {
            cfg.driverSettings().setInMemorySharedDatabases(true);
            cfg.clusterSettings().setHostSeed(new ArrayList<>());
        }

        cfg.connectionSettings().setDatabase(db);
        cfg.collectionCheckSettings().setIndexCheck(IndexCheck.CREATE_ON_STARTUP).setCappedCheck(CappedCheck.CREATE_ON_WRITE_NEW_COL);
        settings.accept(cfg);
        return cfg;
    }

    private static void drop(Morphium base, String db) throws Exception {
        MongoConnection con = base.getDriver().getPrimaryConnection(null);
        DropDatabaseMongoCommand cmd = new DropDatabaseMongoCommand(con);

        try {
            cmd.setDb(db);
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> options(Morphium m, String collection) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        ListCollectionsCommand cmd = new ListCollectionsCommand(con);

        try {
            cmd.setDb(m.getDatabase()).setFilter(Doc.of("name", collection));
            var result = cmd.execute();
            assertThat(result).hasSize(1);
            Object opts = result.get(0).get("options");
            return opts == null ? new LinkedHashMap<>() : (Map<String, Object>) opts;
        } finally {
            cmd.releaseConnection();
        }
    }

    /** the first key field of every index */
    private static List<String> keys(Morphium m, String collection) {
        return m.getIndexesFromMongo(collection).stream().map(i -> i.getKey().keySet().iterator().next()).toList();
    }

    private static IndexDescription index(Morphium m, String collection, String field) {
        return m.getIndexesFromMongo(collection).stream().filter(i -> i.getKey().containsKey(field)).findFirst().orElseThrow();
    }

    private static ListAppender<ILoggingEvent> capture() {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        ((Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME)).addAppender(appender);
        return appender;
    }

    private static void release(ListAppender<ILoggingEvent> appender) {
        ((Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME)).detachAppender(appender);
    }

    private static List<String> messages(ListAppender<ILoggingEvent> appender, Level atLeast) {
        synchronized (appender) {
            return new ArrayList<>(appender.list).stream().filter(e -> e.getLevel().isGreaterOrEqual(atLeast))
                   .map(e -> e.getFormattedMessage() + (e.getThrowableProxy() == null ? "" : " " + e.getThrowableProxy().getMessage())).toList();
        }
    }

    @Entity(collectionName = UNIQUE)
    public static class UniqueEntity {
        @Id
        public MorphiumId id;
        @Index(options = "unique:1")
        public String name;
        @Index
        public String value;

        public UniqueEntity() {
        }

        public UniqueEntity(String name) {
            this.name = name;
            this.value = "v";
        }
    }

    @Entity(collectionName = NO_INDEX)
    public static class NoIndexEntity {
        @Id
        public MorphiumId id;
        public String name;
    }

    @Entity(collectionName = CAPPED)
    @Capped(maxEntries = 100, maxSize = 65536)
    public static class CappedIndexedEntity {
        @Id
        public MorphiumId id;
        @Index
        public String name;
    }

    /** special options, no index of its own */
    @Entity(collectionName = SHARED, comment = "gh615", schemaDef = "{\"$jsonSchema\":{\"bsonType\":\"object\"}}")
    public static class SharedSchemaEntity {
        @Id
        public MorphiumId id;
        public String name;
    }

    @Entity(collectionName = SHARED)
    public static class SharedIndexEntity {
        @Id
        public MorphiumId id;
        @Index
        public String name;
    }

    @Entity(collectionName = COLLATION)
    @Collation(locale = "de")
    public static class CollationEntity {
        @Id
        public MorphiumId id;
        @Index
        public String name;
    }

    @Entity(collectionName = ASYNC)
    @AsyncWrites
    public static class AsyncEntity {
        @Id
        public MorphiumId id;
        @Index
        public String name;
    }

    @Entity(collectionName = BUFFERED)
    @WriteBuffer
    public static class BufferedEntity {
        @Id
        public MorphiumId id;
        @Index
        public String name;
    }

    /**
     * Deliberately invalid: every instance with CREATE_ON_STARTUP that scans the test classpath logs an error for it and creates its collection.
     */
    @Entity(collectionName = BROKEN)
    @Index({"name", "doesNotExist", "value"})
    public static class BrokenEntity {
        @Id
        public MorphiumId id;
        public String name;
        public String value;
    }

    @Entity(collectionName = MSG)
    public static class OwnMsg extends Msg {
    }
}
