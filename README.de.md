# Morphium

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="branding/morphium-logo-dark.svg">
    <img src="branding/morphium-logo.svg" alt="Morphium" width="640">
  </picture>
</p>

**Feature-reiches MongoDB ODM und Messaging-Framework für Java 21+**

Verfügbare Sprachen: [English](README.md) | Deutsch

Morphium ist eine umfassende Datenschicht-Lösung für MongoDB mit:
- 🗄️ **Leistungsstarkes Object Mapping** mit Annotation-basierter Konfiguration
- 📨 **Integrierte Message Queue** – nutzt MongoDB als Backend (keine zusätzliche Infrastruktur!)
- ⚡ **Multi-Level Caching** mit automatischer Cluster-Synchronisation
- 🔌 **Eigener MongoDB Wire-Protocol-Treiber** für direkte Kommunikation
- 🧪 **In-Memory-Treiber** für schnelle Tests (deutlich weniger Latenz, kein MongoDB nötig)
- 🌱 **[PoppyDB](https://sboesebeck.github.io/morphium/poppydb/)** — MongoDB-kompatibler In-Memory-Server: Replica Sets, Auth/TLS, Messaging-Backend
- 🚀 **Java 21+** — moderne Sprachbasis (Pattern Matching, Sealed Types)

[![Maven Central](https://img.shields.io/maven-central/v/de.caluga/morphium.svg)](https://search.maven.org/artifact/de.caluga/morphium)
[![Tests](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fsboesebeck%2Fmorphium%2Ftest-results%2Fbadges%2Ftests.json)](https://github.com/sboesebeck/morphium/releases)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

> ### ⬆️ Umstieg von Morphium 6? Zuerst [Migrating from 6 to 7](docs/howtos/migration-v6-to-v7.md) lesen (englisch)
>
> 7.0 behält das Speicherformat, und die meisten Anwendungen kompilieren unverändert. **Schreibzugriffe verhalten sich aber anders**:
> Abgelehnte Writes werfen eine Exception, und ein Write, dessen Antwort verloren geht, wird nur noch dort erneut gesendet, wo der Server ihn einmal ausführt. Die Seite nennt
> jede Änderung, wie man betroffenen Code findet und was zu tun ist. Was 7.0 dafür bringt: [Neu in Version 7.0](#-neu-in-version-70).
>
> 7.0 ist der Stand auf `develop`. Die Dependency-Beispiele auf dieser Seite nennen das letzte Release.

## 🎯 Warum Morphium?
 
**Einzigartig:** Morphium bietet **verteiltes Messaging ohne zusätzliche Infrastruktur**. Wenn Sie bereits MongoDB nutzen, haben Sie alles was Sie brauchen – kein RabbitMQ, Kafka oder ActiveMQ erforderlich.

### Schnellvergleich

| Feature | Morphium | Morphium + PoppyDB | Spring Data + RabbitMQ | Kafka |
|---------|----------|--------------------|------------------------|-------|
| Infrastruktur | Nur MongoDB | **Keine** — eingebetteter Java-Server | MongoDB + RabbitMQ | MongoDB + Kafka |
| Setup-Komplexität | ⭐ Sehr niedrig | ⭐ Minimal (eine Dependency) | ⭐⭐⭐ Mittel | ⭐⭐⭐⭐⭐ Hoch |
| Nachrichten persistent | Standard | Snapshots (optional) | Optional | Standard |
| Nachrichtenpriorität | ✅ Ja | ✅ Ja | ✅ Ja | ❌ Nein |
| Distributed Locks | ✅ Ja | ✅ Ja | ❌ Nein | ❌ Nein |
| Durchsatz one-way Send→Empfang* | ~870 msg/s | ~770–2100 msg/s | 10K–50K msg/s | 100K+ msg/s |
| Round-Trip Request→Response (Ping-Pong)* | 89 msg/s | **223 msg/s (2,5×)** | — | — |
| Betrieb | ⭐ Sehr einfach | ⭐ Trivial (ein Prozess) | ⭐⭐ Mittel | ⭐⭐⭐⭐ Komplex |

_* Alle Zahlen sind Richtwerte und hängen stark von Hardware und Workload ab; die
Morphium-Werte sind [gemessen](docs/v5-vs-v6-performance.md), die RabbitMQ-/Kafka-Spalten
nennen übliche Hersteller-/Community-Angaben. **One-way** (Send→Empfang, keine Antwort)
läuft mit ~870 msg/s gegen ein 3-Node-MongoDB-Replica-Set; PoppyDB läuft in-process und
skaliert mit dem Host, von ~770 msg/s auf einem kleinen CI-Host bis ~2100 msg/s auf einer
Laptop-CPU. **Round-Trip** (Request→Response) zeigt die enge PoppyDB/Morphium-Messaging-
Integration: 223 msg/s bei 4,5 ms Latenz gegen PoppyDB vs. 89 msg/s bei 11,3 ms gegen das
MongoDB-Replica-Set — 2,5-facher Durchsatz bei weniger als halber Latenz. Volle Methodik
und der Kafka-Vergleich in [docs/v5-vs-v6-performance.md](docs/v5-vs-v6-performance.md)._

_**Wie hält sich Kafkas 100K+-Angabe?** Diese Zahl ist real für Kafkas normalen, gebatchten
Async-Modus — zwingt man Kafka aber in Morphiums Semantik (synchron, einzeln bestätigte
Sends) auf derselben Hardware, fällt Kafka auf ~8–10K msg/s vs. ~1.800 msg/s für
Morphium+PoppyDB — Faktor 4–5, nicht 100+. Der Unterschied ist Architektur, nicht
Implementierungsqualität: Kafkas Spitzendurchsatz kommt aus Batching, Morphium bestätigt
bewusst jede Message einzeln. Details in
[docs/v5-vs-v6-performance.md](docs/v5-vs-v6-performance.md)._

## 🌱 PoppyDB — MongoDB-kompatibler In-Memory-Server

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="branding/poppydb-logo-dark.svg">
    <img src="branding/poppydb-logo.svg" alt="PoppyDB" width="560">
  </picture>
</p>

PoppyDB ist Morphiums Schwesterprodukt: ein In-Memory-Server, der das MongoDB Wire Protocol
spricht. Jeder Client kann sich verbinden — `mongosh`, Compass, PyMongo, die offiziellen
Treiber und natürlich Morphium. Startet in Millisekunden, braucht null Infrastruktur: kein
Docker, kein Testcontainers, keine MongoDB-Installation.

- Wire Protocol, Change Streams, Aggregation Pipeline, Indizes, Transaktionen
- **Replica-Set-Emulation** mit echter Leader Election und automatischem Failover
- **Rollen-Autorisierung** (7.0) — gespeicherte Rollen werden mit `--auth` durchgesetzt; pro Datenbank `readWrite` vergeben, eigene Rollen mit `createRole`/`grantRolesToUser`, `--authorization false` ist der vorübergehende Ausweg bis 7.1
- **Deklaratives User-Provisioning** (6.3.0) via `--users-file` — idempotent, repliziert, versions-geschützt
- **Snapshot-Persistenz** — periodische Dumps, automatisches Restore beim Start
- **Messaging-Backend** — serverseitige Optimierungen speziell für Morphium Messaging

### How-to: Eingebettetes Test-Backend

```xml
<dependency>
    <groupId>de.caluga</groupId>
    <artifactId>poppydb</artifactId>
    <version>6.3.19</version>
    <scope>test</scope>
</dependency>
```

```java
PoppyDB server = new PoppyDB(27017, "localhost", 100, 10);
server.start();
// ... jeder MongoDB-Client kann sich jetzt mit localhost:27017 verbinden ...
server.shutdown();
```

### How-to: Die CLI — eine Wegwerf-MongoDB für JEDE Test-Suite

Der Embedded-Weg oben ist Java-only; das CLI-Jar funktioniert für jeden Stack. Ein einzelnes,
self-contained Jar von Maven Central (Classifier `cli`) — deine Python-/Node-/Go-/Rust-
Integrationstests bekommen in Millisekunden einen MongoDB-kompatiblen Server, kein
Docker-Image, kein Testcontainers, nichts zu installieren:

```bash
curl -O https://repo1.maven.org/maven2/de/caluga/poppydb/6.3.19/poppydb-6.3.19-cli.jar

# Start für einen Testlauf: --no-config hält den Lauf isoliert von einer
# versehentlichen ~/.config/poppydb/config auf Entwickler-Maschinen - gleiche
# Flags, gleiches Verhalten in der CI
java -jar poppydb-6.3.19-cli.jar --port 27017 --no-config
```

Test-Suite auf `mongodb://localhost:27017` zeigen lassen, Prozess danach beenden — der
Zustand ist weg (außer man will Persistenz, siehe unten). `--help` listet alle Optionen.

Die CLI ist aber nicht nur ein Test-Werkzeug: **Als Messaging-Backend ist sie
production-ready** — genau dafür existieren PoppyDBs serverseitige
Messaging-Optimierungen. Mit Snapshot-Persistenz, Replica Set für HA und Auth/TLS (alles
unten) hat man einen stehenden Message Broker aus einem einzigen Jar. Ein genereller
MongoDB-*Ersatz* ist sie nur für Dev/Test — als dediziertes Backend für Morphium Messaging
ist sie die Empfehlung, siehe das
[Deployment-Playbook](docs/howtos/poppydb-deployment.md).

### How-to: Standalone-Server mit Persistenz

```bash
java -jar poppydb-6.3.19-cli.jar --port 27017 --dump-dir ./data --dump-interval 300
```

Snapshots alle 5 Minuten, finaler Dump beim Shutdown, automatisches Restore beim nächsten
Start. Die Konfiguration kann auch in einer Properties-Datei liegen: `--cfg /etc/poppydb/config`
(vorab validieren mit `--check-config`, effektives Ergebnis inspizieren mit `--print-config`).

### How-to: 3-Node-Replica-Set

Ein Prozess pro Knoten, alle mit derselben Seed-Liste — die Wahl bestimmt den Primary,
Failover passiert automatisch:

```bash
java -jar poppydb-6.3.19-cli.jar -p 17017 --rs-name myrs \
  --rs-seed host1:17017,host2:17017,host3:17017 --rs-priorities 100,50,50
```

User (`admin.system.users`) replizieren über das Set — Logins überleben den Failover.

### How-to: Authentifizierung + TLS (6.3.0)

```bash
java -jar poppydb-cli.jar -p 27018 --auth --rootUser admin --rootPassword s3cr3t \
  --ssl --sslKeystore server.jks --sslKeystorePassword changeit

mongosh "mongodb://admin:s3cr3t@localhost:27018/test?authSource=admin"
```

Für die deklarative Provisionierung eines ganzen User-Sets zeigt `--users-file` auf eine
JSON-Datei — bei jedem Leadership-Wechsel idempotent angewendet, per Version-Gate gegen
Rollback geschützt.

### How-to: Message Queue ohne MongoDB

Morphium Messaging läuft mit PoppyDB als Backend — eine vollwertige Message Queue (Topics,
exklusive Zustellung, Request/Response) mit einer einzigen Java-Dependency. Das ist ein
Produktions-Use-Case, kein Test-Trick: PoppyDB und Morphium Messaging sind aufeinander
optimiert, und eine Standalone-PoppyDB (CLI, mit Persistenz + Replica Set + Auth/TLS) ergibt
einen dedizierten Message Broker, ohne eine MongoDB zu betreiben:

```java
PoppyDB server = new PoppyDB(27017, "localhost", 100, 10);
server.start();

try (Morphium morphium = new Morphium(cfg)) {          // cfg zeigt auf localhost:27017
    MorphiumMessaging messaging = morphium.createMessaging();
    messaging.addListenerForTopic("orders", (mq, msg) -> {
        System.out.println("Neue Bestellung: " + msg.getValue());
        return null;
    });
    messaging.start();
}
```

📖 **Vertiefung:** [Online-Doku](https://sboesebeck.github.io/morphium/poppydb/) ·
[PoppyDB-Guide](docs/poppydb.md) ·
[Production-Deployment-Playbook](docs/howtos/poppydb-deployment.md) ·
[Migration von MongoDB](docs/howtos/migration-mongodb-to-poppydb.md) ·
[PoppyDB-Upgrade von 6.3 auf 7.0](docs/howtos/poppydb-upgrade-v6-to-v7.md)

## 📚 Dokumentation

### Schnellzugriff
- **[Dokumentenportal](docs/index.md)** – Einstieg in sämtliche Guides
- **[Überblick](docs/overview.md)** – Kernkonzepte, Quickstart, Kompatibilität
- **[Umstieg von 6 auf 7](docs/howtos/migration-v6-to-v7.md)** – jede Verhaltensänderung in 7.0, betroffenen Code finden, was zu tun ist
- **[Upgrade v6.2→v6.3](docs/howtos/migration-v6_2-to-v6_3.md)** – was sich in 6.3.x ändert
- **[Upgrade v6.1→v6.2](docs/howtos/migration-v6_1-to-v6_2.md)** – Migrationsleitfaden für 6.2.x
- **[Migration v5→v6](docs/howtos/migration-v5-to-v6.md)** – Schritt-für-Schritt-Anleitung
- **[InMemory Driver Guide](docs/howtos/inmemory-driver.md)** – Features, Einschränkungen, Tests
- **[PoppyDB-Guide](docs/poppydb.md)** – der MongoDB-kompatible In-Memory-Server im Detail
- **[PoppyDB Deployment-Playbook](docs/howtos/poppydb-deployment.md)** – Config-File, Replica Sets, Auth/TLS in Produktion

### Weitere Ressourcen
- Aggregationsbeispiele: `docs/howtos/aggregation-examples.md`
- Messaging-Implementierungen: `docs/howtos/messaging-implementations.md`
- Performance-Guide: `docs/performance-scalability-guide.md`
- Production-Deployment: `docs/production-deployment-guide.md`
- Monitoring & Troubleshooting: `docs/monitoring-metrics-guide.md`
- Live-Monitoring & Lasttests: [Morpheus](https://github.com/sboesebeck/morpheus) — Terminal-UI/CLI, mit dem man Nachrichten, Topics und Node-Health live beobachten kann, ohne eigenen Code

## 🚀 Neu in Version 7.0

In 7.0 geht es um Schreibzugriffe, auf die man sich verlassen kann. **[Migrating from 6 to 7](docs/howtos/migration-v6-to-v7.md)** geht alle
Änderungen Schritt für Schritt durch, sämtliche Details stehen im [CHANGELOG](CHANGELOG.md).

### Fehler gehen nicht mehr unter
- **Ein abgelehnter Write wirft eine Exception.** Ein verletzter Unique-Index, ein `$pull` auf etwas, das kein Array ist, oder ein Pfad unter
  einem skalaren Wert standen bisher nur in der Antwort des Servers und wurden ignoriert. Jetzt werfen `Query.set`, `inc`, `push`, `remove`,
  `store()` einer vorhandenen Entity und der Bulk-Kontext eine `MorphiumDriverException`.
- **Retryable Writes.** Bricht die Verbindung nach dem Senden ab, sendet Morphium einen Write auf ein einzelnes Dokument mit derselben
  Transaktionsnummer noch einmal, und ein Replica Set führt ihn nur einmal aus. Wo der Server das nicht erkennen kann (viele Dokumente,
  einzelner mongod), wird nicht erneut gesendet, denn das konnte ein `inc` doppelt zählen. Dann kommt eine
  `MorphiumWriteStateUnknownException`, und die Anwendung entscheidet.
- **Ein Retry-Mechanismus.** Fehler werden danach eingeordnet, ob das Kommando den Server erreicht haben kann. `retryReads` und `retryWrites`
  wirken jetzt, und die Retry-Einstellungen der Konfiguration kommen beim Treiber an.
- **Tote Pool-Verbindungen fallen vor der Nutzung auf.** Hat der Server oder ein Load Balancer eine ruhende Verbindung geschlossen, wird sie
  vor dem nächsten Kommando ersetzt, auch mit TLS.

### Atomare Updates ohne Treiber-Maps
- `query.modify().set(...).inc(...).setOnInsert(...).upsert().findOneAndUpdate(ReturnDocument.AFTER)` baut ein atomares Update mit gemappten
  Feldnamen und Werten (Incubating).
- `LeaseManager` bietet Leases mit Besitzer, Ablaufzeit und Fencing-Token (Incubating).
- Jeder Weg, einen Wert zu schreiben (`store()`, `Query.set`, der Builder und `findOneAndUpdate(Map)`), speichert ihn in derselben Form.

### Object Mapping
- Java-`record`s als `@Embedded`-Werte. Ein `record` als `@Entity` lässt sich lesen und mit selbst gesetzter Id schreiben; Morphium schreibt
  nichts in ihn zurück (keine erzeugte Id, kein `@Version`, kein `@LastChange`).
- `@Enumerated(EnumType.ORDINAL)` für Enums, die nach der Reihenfolge ihrer Konstanten sortiert und gefiltert werden.
- `BigDecimal` lässt sich exakt als decimal128 speichern: `objectMappingSettings().setUseBsonDecimal128(true)`. In 7.x standardmäßig aus.
- `KeyRename` benennt Schlüssel in bereits gespeicherten eingebetteten Dokumenten um.

### Jakarta Data, Quarkus und Spring Boot
- 73 von 73 Standalone-Tests des Jakarta Data TCK 1.0.0 laufen durch. Neu sind `@AtomicUpdate`, abgeleitete `updateBy...`-Methoden, JDQL
  `UPDATE` und `DELETE` sowie Repositories ohne primäre Entity. Siehe [Jakarta Data](docs/jakarta-data.md).
- Die Quarkus-Extension läuft auf **Quarkus 4**, Quarkus 3 wird nicht unterstützt. Neu sind mehrere benannte Morphium-Instanzen und
  `MorphiumMessaging` als CDI-Bean mit `@MorphiumMessageListener`.
- Der Spring-Boot-Starter braucht **Spring Boot 4.1 oder neuer**, Spring Boot 3 wird nicht unterstützt.

### InMemoryDriver und PoppyDB
- Der InMemoryDriver ist an mehr Stellen so streng wie mongod. Ein Test, der mit einem falschen Update durchlief, kann jetzt fehlschlagen.
  Die Migrationsseite nennt die Fälle.
- PoppyDB setzt die gespeicherten Nutzer- und eigenen Rollen ab 7.0 mit `--auth` durch: Nutzer ohne Rollen haben keine Rechte,
  `system.*` und der Nutzer-/Rollen-Store brauchen `root`, und `--authorization false` stellt das 6.x-Verhalten für eine
  Version wieder her (mit Warnung). Bestehende Installationen folgen Punkt 52 der
  [Migrationsanleitung](docs/howtos/migration-v6-to-v7.md).
- PoppyDB prüft die Prüfsumme der Wire-Nachrichten. Die Replikationsbremse gibt einen zurückgehaltenen Write standardmäßig nach 1 s frei, also
  bevor ein Client mit Standardeinstellungen aufgibt.

Die Highlights von 6.0 bis 6.3 und ihre Upgrade-Hinweise: [What is new in 6.x](docs/releases/whats-new-v6.md) (englisch).

## Anforderungen & Abhängigkeiten
- Java 21 oder neuer
- MongoDB 5.0+ für produktive Deployments
- Maven

- Quarkus 4.0 für die Quarkus-Extension von 7.0
- Spring Boot 4.1 oder neuer für den Spring-Boot-Starter von 7.0

Upgrade? [6 → 7](docs/howtos/migration-v6-to-v7.md) · [6.2 → 6.3](docs/howtos/migration-v6_2-to-v6_3.md) ·
[5 → 6](docs/howtos/migration-v5-to-v6.md)

## ⚡ Quick Start

### Maven Dependency

```xml
<dependency>
  <groupId>de.caluga</groupId>
  <artifactId>morphium</artifactId>
  <version>6.3.19</version>
</dependency>
```

Morphium verwendet SLF4J. Ab 7.0 bringt es kein Logging-Backend mehr mit (6.x zog Logback mit). Ergänze ab 7.0 einen beliebigen SLF4J-2-Provider, zum Beispiel Logback (die Version steht explizit dabei, weil deine Anwendung das Parent-POM von Morphium nicht erbt):

```xml
<dependency>
  <groupId>ch.qos.logback</groupId>
  <artifactId>logback-classic</artifactId>
  <version>1.5.37</version>
</dependency>
```

Serverseitiges JavaScript (`$where`, `$function`, mapReduce) auf dem InMemoryDriver braucht GraalJS, das ab 7.0 optional ist:

```xml
<dependency>
  <groupId>org.graalvm.polyglot</groupId>
  <artifactId>polyglot</artifactId>
  <version>25.0.1</version>
</dependency>
<dependency>
  <groupId>org.graalvm.polyglot</groupId>
  <artifactId>js</artifactId>
  <version>25.0.1</version>
  <type>pom</type>
</dependency>
```

### Einfaches Beispiel - Object Mapping

```java
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.*;
import de.caluga.morphium.driver.MorphiumId;
import java.time.LocalDateTime;
import java.util.List;

// Entity definieren
@Entity
public class User {
    @Id
    private MorphiumId id;
    private String name;
    private String email;
    private LocalDateTime createdAt;
    // getters/setters
}

// Konfiguration
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("myapp");
cfg.clusterSettings().addHostToSeed("localhost", 27017);
cfg.driverSettings().setDriverName("PooledDriver");

Morphium morphium = new Morphium(cfg);

// Entity speichern
User user = new User();
user.setName("John Doe");
user.setEmail("john@example.com");
user.setCreatedAt(LocalDateTime.now());
morphium.store(user);

// Abfragen
List<User> users = morphium.createQueryFor(User.class)
    .f("email").matches(".*@example.com")
    .sort("createdAt")
    .asList();
```

### Messaging-Beispiel

```java
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.Msg;

// Messaging Setup
MorphiumMessaging messaging = morphium.createMessaging();
messaging.setSenderId("my-app");
messaging.start();

// Nachricht senden
Msg message = new Msg("orderQueue", "Process Order", "Order #12345");
message.setPriority(5);
message.setTtl(300000); // 5 Minuten
messaging.sendMessage(message);

// Nachrichten empfangen
messaging.addListenerForTopic("orderQueue", (m, msg) -> {
    // Order verarbeiten...
    return null; // keine Antwort senden
});
```

### Konfiguration über Properties/Environment

```bash
# Environment Variables
export MONGODB_URI='mongodb://user:pass@localhost:27017/app?replicaSet=rs0'
export MORPHIUM_DRIVER=inmem

# System Properties
mvn -Dmorphium.uri='mongodb://localhost/mydb' test

# Properties-Datei (morphium.properties)
morphium.hosts=mongo1.example.com:27017,mongo2.example.com:27017
morphium.database=myapp
morphium.replicaSet=myReplicaSet
```

## 🧪 Tests & Test-Runner

### Maven-Tests
```bash
# Alle Tests
mvn test

# Vollständiger Build mit Checks
mvn clean verify

# Nur Core-Tests (schnell)
mvn test -Dgroups="core,messaging"

# Tests mit echtem MongoDB
mvn test -Dmorphium.driver=pooled -Dmorphium.uri=mongodb://localhost/testdb
```

### Test-Runner Script (`./runtests.sh`)
Umfassender Test-Runner mit farbiger Ausgabe, paralleler Ausführung und automatischen Wiederholungen.

```bash
# Alle Tests mit InMemory-Treiber (Standard)
./runtests.sh

# Nur Core-Tests
./runtests.sh --tags core,messaging

# Parallele Ausführung (8 Slots = 8x schneller!)
./runtests.sh --parallel 8 --tags core

# Nur fehlgeschlagene Tests wiederholen (NEU in 6.0!)
./runtests.sh --rerunfailed
./runtests.sh --rerunfailed --retry 3

# Tests gegen echten MongoDB-Cluster
./runtests.sh --driver pooled --uri mongodb://mongo1,mongo2/testdb

# Spezifische Test-Klasse
./runtests.sh CacheTests

# Statistiken anzeigen
./runtests.sh --stats
./getFailedTests.sh  # Liste der fehlgeschlagenen Methoden
```

`--rerunfailed` führt gezielt nur fehlgeschlagene Methoden erneut aus (nicht ganze Klassen).
Weitere Optionen zeigt `./runtests.sh --help`.

### Test-Konfiguration

`TestConfig` konsolidiert alle Test-Einstellungen. Priorität der Quellen:
1. System Properties (`-Dmorphium.*`)
2. Environment Variables (`MORPHIUM_*`, `MONGODB_URI`)
3. `src/test/resources/morphium-test.properties`
4. Defaults (localhost:27017)

## 🔧 InMemoryDriver

### Testing ohne MongoDB

Der InMemoryDriver bietet eine weitgehend kompatible MongoDB-Simulation im Speicher:

**Features:**
- ✅ Alle CRUD-Operationen
- ✅ Komplexe Queries mit breiter Operator-Unterstützung
- ✅ Aggregation-Pipelines (z. B. `$match`, `$group`, `$project`)
- ✅ Transaktionen (single-instance)
- ✅ Change Streams (Basis-Implementation)
- ✅ JavaScript `$where`-Operator

**Performance:**
- Spürbar schneller als Tests gegen einen externen MongoDB-Server
- Keine Netzwerk-Latenz
- Keine Disk I/O
- Perfekt für CI/CD-Pipelines

**Verwendung:**
```bash
# Alle Tests mit InMemory
./runtests.sh --driver inmem

# Spezifische Tests
mvn test -Dmorphium.driver=inmem -Dtest="CacheTests"
```

Feature-Umfang und Einschränkungen siehe `docs/howtos/inmemory-driver.md`. Für PoppyDB — den
eigenständigen MongoDB-kompatiblen Server — siehe die
[🌱 PoppyDB-Sektion](#-poppydb--mongodb-kompatibler-in-memory-server) oben.

## 🚀 Production Use Cases

Morphium wird produktiv eingesetzt in:

- **E-Commerce**: Order-Processing mit garantierter Zustellung
- **Finanzdienstleistungen**: Transaktions-Koordination über Microservices
- **Gesundheitswesen**: Patientendaten-Management mit HIPAA-Compliance
- **IoT-Plattformen**: Device-State-Synchronisation und Command-Distribution
- **Content Management**: Dokument-Workflows und Benachrichtigungen

## 🤝 Community & Mitmachen

### Ressourcen
- **Blog**: https://caluga.de
- **GitHub**: [sboesebeck/morphium](https://github.com/sboesebeck/morphium)
- **Issues**: Bug-Reports und Feature-Requests auf GitHub

### Showcase
Unbedingt anschauen: der **[Quarkus Morphium Showcase](https://morphium.kopp-cloud.de/)** von Heiko Kopp ([Bardioc1977](https://github.com/Bardioc1977)) — eine interaktive Live-Demo von Morphium mit Quarkus, die CRUD, Caching, Aggregation-Pipelines, Geo-Abfragen, Messaging, Transaktionen, Jakarta Data und mehr zeigt. Perfekt, um Morphium auszuprobieren, bevor man die erste Zeile Code schreibt.

### Beitragen

Beiträge sind herzlich willkommen! Bereiche wo wir Hilfe brauchen:

- **InMemoryDriver**: Vollständigkeit von MongoDB-Features
- **Dokumentation**: Beispiele, Tutorials, Übersetzungen
- **Performance**: Optimierungen und Benchmarks
- **Tests**: Erweiterte Test-Szenarien

**So tragen Sie bei:**
1. Fork das Repository
2. Erstellen Sie einen Feature-Branch **von `develop`** (`git checkout -b feature/AmazingFeature develop`)
3. Commit Ihre Änderungen (`git commit -m 'Add AmazingFeature'`)
4. Push zum Branch (`git push origin feature/AmazingFeature`)
5. Öffnen Sie einen Pull Request **gegen `develop`** (nicht `master`)

**Wichtig:** `master` wird nur bei Releases aktualisiert. Alle PRs müssen `develop` als Ziel haben.

**Hinweise:**
- Beachten Sie die Test-Tags (`@Tag("inmemory")`, `@Tag("poppydb")`)
- Führen Sie `./runtests.sh --tags core` vor dem Commit aus
- Aktualisieren Sie die Dokumentation bei API-Änderungen

### Sicherheit

Sicherheitslücke gefunden? Bitte vertraulich melden, wie in der [Security Policy](SECURITY.md) (englisch) beschrieben, nicht als öffentliches Issue.

## 📜 Lizenz

Apache License 2.0 - Siehe [LICENSE](LICENSE) für Details

## 🙏 Danksagungen

Vielen Dank an alle Contributors, die diese Releases möglich gemacht haben, und an die MongoDB-Community für Support und Feedback.

Ein besonderer Dank geht an **Heiko Kopp** ([Bardioc1977](https://github.com/Bardioc1977)) für unzählige Beiträge, Praxis-Feedback aus großen Produktions-Deployments und den großartigen [Quarkus Morphium Showcase](https://morphium.kopp-cloud.de/).

---

**Fragen?** Öffnen Sie ein Issue auf [GitHub](https://github.com/sboesebeck/morphium/issues) oder schauen Sie in unsere [Dokumentation](docs/index.md).

**Upgrade geplant?** Siehe [Migrating from 6 to 7](docs/howtos/migration-v6-to-v7.md) (englisch).

Viel Erfolg mit Morphium! 🚀

*Stephan Bösebeck & das Morphium-Team*
