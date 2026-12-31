package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** MOR-216: close() is final, against a heartbeat tick and against a waiting getConnection(). */
@Tag("core")
@Timeout(60)
public class SingleMongoConnectDriverCloseTest {

    private ScriptedStubServer server;
    private SingleMongoConnectDriver driver;
    private final CountDownLatch inTick = new CountDownLatch(1);
    private final CountDownLatch closed = new CountDownLatch(1);
    private volatile boolean holdTick = false;

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
        driver = new SingleMongoConnectDriver() {
            @Override
            void beforeHeartbeatReconnect() {
                if (!holdTick) {
                    return;
                }

                inTick.countDown();
                // close() cancels the heartbeat with an interrupt, the reconnect goes on regardless
                while (true) {
                    try {
                        closed.await();
                        return;
                    } catch (InterruptedException e) {
                        // go on waiting
                    }
                }
            }
        };
        driver.setHostSeed(List.of(server.address()));
        driver.setConnectionTimeout(2000);
        driver.setMaxWaitTime(2000);
        driver.setRetriesOnNetworkError(2);
        driver.setSleepBetweenErrorRetries(10);
    }

    @AfterEach
    public void tearDown() throws Exception {
        holdTick = false;
        closed.countDown();
        driver.close();
        server.close();
    }

    private Object field(String name) throws Exception {
        Field f = SingleMongoConnectDriver.class.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(driver);
    }

    private SingleMongoConnection raw() throws Exception {
        return (SingleMongoConnection) field("connection");
    }

    private void assertStaysClosed() throws Exception {
        Thread.sleep(500);
        assertThat(raw()).as("no connection after close()").isNull();
        assertThat(field("heartbeat")).as("no heartbeat after close()").isNull();
    }

    @Test
    public void aCloseBetweenTheTicksCheckAndItsReconnectIsFinal() throws Exception {
        driver.setHeartbeatFrequency(50);
        driver.connect();
        holdTick = true;
        raw().close();
        assertThat(inTick.await(5, TimeUnit.SECONDS)).isTrue();

        driver.close();
        closed.countDown();

        assertStaysClosed();
    }

    @Test
    public void aWaitingGetConnectionDoesNotReviveAClosedDriver() throws Exception {
        // no second tick within this test: the waiting caller is on its own
        driver.setHeartbeatFrequency(600_000);
        driver.connect();
        Thread.sleep(200);
        raw().close();
        AtomicReference<Object> result = new AtomicReference<>();
        Thread caller = new Thread(() -> {
            try {
                result.set(driver.getConnection());
            } catch (Exception e) {
                result.set(e);
            }
        });
        caller.start();
        Thread.sleep(300);

        driver.close();
        caller.join(15_000);

        assertThat(result.get()).isInstanceOf(Exception.class);
        assertThat(((Exception) result.get()).getMessage()).contains("closed");
        assertStaysClosed();
    }
}
