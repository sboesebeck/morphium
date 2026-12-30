# SSL/TLS Connections

Morphium v6 supports encrypted connections to MongoDB via SSL/TLS. This is essential for production deployments and required by MongoDB Atlas.

## Quick Start

### Enable SSL (System Trust Store)

For MongoDB instances with certificates signed by a public CA (like Atlas):

```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.clusterSettings()
   .addHostToSeed("cluster0.example.mongodb.net", 27017);
cfg.connectionSettings()
   .setUseSSL(true);

Morphium morphium = new Morphium(cfg);
```

### With Custom Trust Store

For self-signed certificates or private CAs:

```java
import de.caluga.morphium.driver.wire.SslHelper;

SSLContext sslContext = SslHelper.createClientSslContext(
    "/path/to/truststore.jks",   // Trust store path
    "truststorePassword"          // Trust store password
);

MorphiumConfig cfg = new MorphiumConfig();
cfg.clusterSettings()
   .addHostToSeed("mongo.internal", 27017);
cfg.connectionSettings()
   .setUseSSL(true)
   .setSslContext(sslContext);
```

### With Client Certificate (mTLS)

For mutual TLS authentication:

```java
SSLContext sslContext = SslHelper.createSslContext(
    "/path/to/keystore.jks",      // Client certificate
    "keystorePassword",
    "/path/to/truststore.jks",    // Server CA certificates
    "truststorePassword"
);

cfg.connectionSettings()
   .setUseSSL(true)
   .setSslContext(sslContext);
```

## Configuration Options

| Setting | Default | Description |
|---------|---------|-------------|
| `setUseSSL(boolean)` | `false` | Enable SSL/TLS encryption |
| `setSslContext(SSLContext)` | `null` | Custom SSLContext (optional) |
| `setSslInvalidHostNameAllowed(boolean)` | `false` | Allow hostname mismatches (testing only!) |

## SslHelper Methods

The `SslHelper` utility class provides convenient methods for creating SSLContext instances:

```java
import de.caluga.morphium.driver.wire.SslHelper;

// Client connection with custom CA
SSLContext ctx = SslHelper.createClientSslContext(truststorePath, password);

// Server mode with certificate
SSLContext ctx = SslHelper.createServerSslContext(keystorePath, password);

// Full mTLS with both keystore and truststore
SSLContext ctx = SslHelper.createSslContext(
    keystorePath, keystorePassword,
    truststorePath, truststorePassword
);
```

## Keystore Formats

SslHelper automatically detects the keystore format:

- **JKS** (`.jks`) — Java KeyStore (default)
- **PKCS12** (`.p12`, `.pfx`) — Industry standard format

### Converting PEM to JKS

If you have PEM files from MongoDB/Atlas:

```bash
# Convert CA certificate to truststore
keytool -import -trustcacerts -alias mongodb-ca \
    -file ca.pem \
    -keystore truststore.jks \
    -storepass changeit

# Convert client cert + key to PKCS12, then to JKS
openssl pkcs12 -export \
    -in client.pem -inkey client-key.pem \
    -out client.p12 -name mongodb-client \
    -password pass:changeit

keytool -importkeystore \
    -srckeystore client.p12 -srcstoretype PKCS12 \
    -destkeystore keystore.jks -deststoretype JKS \
    -srcstorepass changeit -deststorepass changeit
```

## MongoDB Atlas Example

```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.clusterSettings()
   .addHostToSeed("cluster0-shard-00-00.abc123.mongodb.net", 27017)
   .addHostToSeed("cluster0-shard-00-01.abc123.mongodb.net", 27017)
   .addHostToSeed("cluster0-shard-00-02.abc123.mongodb.net", 27017)
   .setRequiredReplicaSetName("atlas-abc123-shard-0");
   
cfg.connectionSettings()
   .setDatabase("mydb")
   .setUseSSL(true);  // Atlas requires SSL
   
cfg.authSettings()
   .setMongoLogin("atlasUser")
   .setMongoPassword("atlasPassword")
   .setMongoAuthDb("admin");

Morphium morphium = new Morphium(cfg);
```

Or use a connection URI:

```java
// mongodb+srv:// uses TLS unless the URL says tls=false; for mongodb:// add tls=true
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("mydb");
cfg.clusterSettings().setAtlasUrl("mongodb+srv://user:password@cluster0.example.mongodb.net/");
```

See [Connection URL](./configuration-reference.md#connection-url-atlasurl) for the parts of the URL that are used.

## Troubleshooting

### Certificate Errors

**"PKIX path building failed"** — The server certificate is not trusted.

- Add the CA certificate to your truststore
- Or use `SslHelper.createClientSslContext()` with a custom truststore

**"Hostname verification failed"** — Certificate CN doesn't match hostname.

```java
// For testing only! Don't use in production!
cfg.connectionSettings().setSslInvalidHostNameAllowed(true);
```

### Testing with Self-Signed Certs

Trust exactly the certificate (or the CA) your test server uses. Import it into a truststore (see "Converting PEM to JKS"
above) and hand the truststore to Morphium:

```bash
keytool -importcert -noprompt -alias testserver \
    -file server.pem \
    -keystore test-truststore.jks \
    -storepass changeit
```

```java
SSLContext ctx = SslHelper.createClientSslContext("test-truststore.jks", "changeit");
cfg.connectionSettings()
   .setUseSSL(true)
   .setSslContext(ctx);
```

Morphium does not offer a ready-made context that accepts every certificate (the former
`SslHelper.createTrustAllSslContext()` was removed in 7.0). If a throw-away test really needs one, write it into your
**test** sources:

```java
// INSECURE - tests only. Accepts ANY certificate, so anyone on the network can read and change the traffic.
TrustManager[] trustAll = { new X509TrustManager() {
    public void checkClientTrusted(X509Certificate[] chain, String authType) {}
    public void checkServerTrusted(X509Certificate[] chain, String authType) {}
    public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
} };
SSLContext ctx = SSLContext.getInstance("TLS");
ctx.init(null, trustAll, new SecureRandom());
```

## MONGODB-X509 Authentication

When your MongoDB deployment uses **certificate-based authentication** (i.e. the client's TLS certificate _is_ the credential), configure Morphium with both mTLS and the `MONGODB-X509` mechanism:

```java
// Step 1: mTLS SSLContext (client cert + CA truststore)
SSLContext sslContext = SslHelper.createSslContext(
    "/path/to/client-keystore.p12", "keystorePassword",
    "/path/to/truststore.jks",      "truststorePassword"
);

// Step 2: Morphium config
MorphiumConfig cfg = new MorphiumConfig();
cfg.clusterSettings().addHostToSeed("mongo.internal", 27017);
cfg.connectionSettings()
   .setDatabase("mydb")
   .setUseSSL(true)
   .setSslContext(sslContext);

// Step 3: declare auth mechanism — no username/password required
cfg.authSettings().setAuthMechanism("MONGODB-X509");

Morphium morphium = new Morphium(cfg);
```

The MongoDB user must be created in the `$external` database with a `user` field matching the certificate subject:

```javascript
db.getSiblingDB("$external").createUser({
  user: "CN=myapp,OU=Services,O=MyCompany,C=DE",
  roles: [{ role: "readWrite", db: "mydb" }]
})
```

### Key differences to password-based auth

| | Password auth | MONGODB-X509 |
|---|---|---|
| Credential | username + password | client TLS certificate |
| Auth database | `admin` (or app DB) | `$external` |
| `setMongoLogin` required | ✅ | ❌ |
| SSL required | optional | mandatory |
| Typical use case | general | Kubernetes / zero-secret deployments |

### InMemoryDriver

The `InMemoryDriver` accepts `MONGODB-X509` and skips certificate validation since it has no real TLS layer. Tests that use this mechanism run without actual certificates.

## v5 vs v6 Comparison

| Feature | v5.x | v6.x |
|---------|------|------|
| SSL/TLS support | ❌ Not available | ✅ Full support |
| Custom SSLContext | ❌ | ✅ |
| mTLS (client certs) | ❌ | ✅ |
| SslHelper utility | ❌ | ✅ |
| MongoDB Atlas | ❌ | ✅ |
| MONGODB-X509 auth | ❌ | ✅ (v6.1.x) |
