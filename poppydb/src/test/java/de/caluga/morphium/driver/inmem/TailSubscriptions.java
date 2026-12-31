package de.caluga.morphium.driver.inmem;

/** lets the server tests count the subscriptions of a collection, which only the package of the driver can see */
public final class TailSubscriptions {

    private TailSubscriptions() {
    }

    public static int count(InMemoryDriver driver, String db, String collection) {
        return driver.subscriptionCount(db, collection);
    }
}
