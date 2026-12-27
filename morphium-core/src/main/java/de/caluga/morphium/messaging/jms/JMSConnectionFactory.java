package de.caluga.morphium.messaging.jms;


import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.JMSContext;
import javax.jms.JMSException;

public class JMSConnectionFactory  implements ConnectionFactory {

    @SuppressWarnings({"CanBeFinal", "FieldMayBeFinal"})
    private Morphium morphium;

    public JMSConnectionFactory(Morphium morphium) {
        this.morphium = morphium;
    }

    @SuppressWarnings("RedundantThrows")
    @Override
    public Connection createConnection() throws JMSException {
        return new JMSConnection(morphium);
    }

    @SuppressWarnings("RedundantThrows")
    @Override
    public Connection createConnection(String userName, String password) throws JMSException {
        MorphiumConfig cfg = configFor(userName, password);

        return new JMSConnection(new Morphium(cfg));
    }

    /** The configuration of {@link #morphium} with another login. */
    private MorphiumConfig configFor(String userName, String password) {
        MorphiumConfig cfg = morphium.getConfig().createCopy();
        cfg.authSettings().setMongoLogin(userName);
        cfg.authSettings().setMongoPassword(password);
        // the login given here is plain text, whatever the configured one is
        cfg.encryptionSettings().setCredentialsEncrypted(false);
        return cfg;
    }

    @Override
    public JMSContext createContext() {
        return new Context(morphium);
    }

    @Override
    public JMSContext createContext(String userName, String password) {
        MorphiumConfig cfg = configFor(userName, password);
        return new Context(new Morphium(cfg));
    }

    @Override
    public JMSContext createContext(String userName, String password, int sessionMode) {
        MorphiumConfig cfg = configFor(userName, password);
        return new Context(new Morphium(cfg), "", sessionMode);
    }

    @Override
    public JMSContext createContext(int sessionMode) {
        return new Context(morphium, "", sessionMode);

    }
}
