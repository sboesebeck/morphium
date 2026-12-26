package de.caluga.test.mongo.suite.jms;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.jms.Consumer;
import de.caluga.morphium.messaging.jms.JMSTopic;
import de.caluga.morphium.messaging.jms.Producer;
import de.caluga.test.mongo.suite.base.MultiDriverTestBase;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.jms.JMSProducer;
import javax.jms.JMSRuntimeException;
import javax.jms.Message;
import java.lang.reflect.Proxy;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The JMS adapter cannot delay a delivery yet, so it has to say so instead of ignoring the delay (#540).
 */
@Tag("jms")
public class JMSDeliveryDelayTest extends MultiDriverTestBase {

    /** A producer on a messaging that does nothing: the delay settings never touch the database. */
    private static Producer offlineProducer() {
        MorphiumMessaging messaging = (MorphiumMessaging) Proxy.newProxyInstance(MorphiumMessaging.class.getClassLoader(),
                new Class<?>[] {MorphiumMessaging.class}, (proxy, method, args) -> null);
        return new Producer(messaging);
    }

    @Test
    public void deliveryDelayDefaultsToZero() {
        assertEquals(0, offlineProducer().getDeliveryDelay());
    }

    @Test
    public void zeroDeliveryDelayIsAccepted() {
        Producer producer = offlineProducer();

        JMSProducer returned = producer.setDeliveryDelay(0);

        assertSame(producer, returned);
        assertEquals(0, producer.getDeliveryDelay());
    }

    @Test
    public void positiveDeliveryDelayIsRejected() {
        Producer producer = offlineProducer();

        JMSRuntimeException e = assertThrows(JMSRuntimeException.class, () -> producer.setDeliveryDelay(5000));

        assertTrue(e.getMessage().contains("5000"), e.getMessage());
        assertTrue(e.getMessage().contains("not supported"), e.getMessage());
        assertTrue(e.getMessage().contains("#540"), e.getMessage());
        assertTrue(e.getMessage().contains("#536"), e.getMessage());
        assertEquals(0, producer.getDeliveryDelay());
    }

    @Test
    public void negativeDeliveryDelayIsRejected() {
        Producer producer = offlineProducer();

        JMSRuntimeException e = assertThrows(JMSRuntimeException.class, () -> producer.setDeliveryDelay(-1));

        assertTrue(e.getMessage().contains("must not be negative"), e.getMessage());
        assertTrue(e.getMessage().contains("-1"), e.getMessage());
        assertEquals(0, producer.getDeliveryDelay());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstanceForOfflineTests")
    public void sendStillDeliversAfterRejectedDelay(Morphium morphium) throws Exception {
        MorphiumMessaging m = morphium.createMessaging();
        MorphiumMessaging m2 = morphium.createMessaging();

        Consumer consumer = null;

        try {
            consumer = new Consumer(m, new JMSTopic("jmstopic_delay_test"));
            m.start();
            assertTrue(m.waitForReady(30, TimeUnit.SECONDS), "consumer messaging not ready");
            Producer producer = new Producer(m2);
            assertTrue(m2.waitForReady(30, TimeUnit.SECONDS), "producer messaging not ready");

            assertThrows(JMSRuntimeException.class, () -> producer.setDeliveryDelay(5000));
            producer.send(new JMSTopic("jmstopic_delay_test"), "This is the body");
            Message msg = consumer.receive(10000);

            assertNotNull(msg);
        } finally {
            if (consumer != null) {
                consumer.close();
            }

            m.terminate();
            m2.terminate();
        }
    }
}
