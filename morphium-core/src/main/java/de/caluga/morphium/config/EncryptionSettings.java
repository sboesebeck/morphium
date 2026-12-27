package de.caluga.morphium.config;

import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.encryption.DefaultEncryptionKeyProvider;
import de.caluga.morphium.encryption.EncryptionKeyProvider;
import de.caluga.morphium.encryption.ValueEncryptionProvider;

import java.util.Properties;

@Embedded
public class EncryptionSettings extends Settings {
    @Transient
    private Class <? extends EncryptionKeyProvider > encryptionKeyProviderClass = DefaultEncryptionKeyProvider.class;
    @Transient
    private Class <? extends ValueEncryptionProvider > valueEncryptionProviderClass = AESEncryptionProvider.class;
    /**
     * login credentials for MongoDB - if necessary. If null, don't authenticate
     */
    @Transient
    @Secret
    private String credentialsEncryptionKey;
    @Transient
    @Secret
    private String credentialsDecryptionKey;
    private Boolean credentialsEncrypted;
    public Class <? extends EncryptionKeyProvider > getEncryptionKeyProviderClass() {
        return encryptionKeyProviderClass;
    }
    public EncryptionSettings setEncryptionKeyProviderClass(Class <? extends EncryptionKeyProvider > encryptionKeyProviderClass) {
        this.encryptionKeyProviderClass = encryptionKeyProviderClass;
        return this;
    }
    public Class <? extends ValueEncryptionProvider > getValueEncryptionProviderClass() {
        return valueEncryptionProviderClass;
    }
    public EncryptionSettings setValueEncryptionProviderClass(Class <? extends ValueEncryptionProvider > valueEncryptionProviderClass) {
        this.valueEncryptionProviderClass = valueEncryptionProviderClass;
        return this;
    }
    public String getCredentialsEncryptionKey() {
        return credentialsEncryptionKey;
    }
    public EncryptionSettings setCredentialsEncryptionKey(String credentialsEncryptionKey) {
        this.credentialsEncryptionKey = credentialsEncryptionKey;
        return this;
    }
    public String getCredentialsDecryptionKey() {
        return credentialsDecryptionKey;
    }
    public EncryptionSettings setCredentialsDecryptionKey(String credentialsDecryptionKey) {
        this.credentialsDecryptionKey = credentialsDecryptionKey;
        return this;
    }
    public Boolean getCredentialsEncrypted() {
        return credentialsEncrypted;
    }
    public EncryptionSettings setCredentialsEncrypted(Boolean credentialsEncrypted) {
        this.credentialsEncrypted = credentialsEncrypted;
        return this;
    }

    /**
     * {@code credentialsEncrypted} and, if they are not the default, the names of the two provider classes. The keys are
     * not exported.
     */
    @Override
    public Properties asProperties(String prefix) {
        Properties p = super.asProperties(prefix);
        String pre = prefix == null || prefix.isEmpty() ? "" : prefix + ".";

        if (encryptionKeyProviderClass != null && encryptionKeyProviderClass != DefaultEncryptionKeyProvider.class) {
            p.put(pre + "encryptionKeyProviderClass", encryptionKeyProviderClass.getName());
        }

        if (valueEncryptionProviderClass != null && valueEncryptionProviderClass != AESEncryptionProvider.class) {
            p.put(pre + "valueEncryptionProviderClass", valueEncryptionProviderClass.getName());
        }

        return p;
    }

}
