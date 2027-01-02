# PoppyDB: Standalone MongoDB-Compatible Server

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../assets/brand/poppydb-logo-dark.svg">
    <img src="../assets/brand/poppydb-logo.svg" alt="PoppyDB" width="480">
  </picture>
</p>

PoppyDB is a standalone MongoDB wire protocol-compatible server built on the InMemoryDriver. Introduced in its mature form with **Morphium 6.1**, it allows any MongoDB client (Java, Python, Node.js, Go, etc.) to connect and interact with an in-memory database as a true **drop-in replacement** for MongoDB during development and testing.

**Important:** PoppyDB can be run as a standalone application from a dedicated executable JAR, or used programmatically as part of a Java application.

## Key Features

- ✅ **MongoDB Wire Protocol Compatible** - Works with any MongoDB client library
- ✅ **Multi-Language Support** - Connect from Java, Python, Node.js, Go, C#, etc.
- ✅ **3x Faster Than MongoDB** - Insert 0.74ms vs 4.48ms, Find 0.45ms vs 1.95ms, Update 0.66ms vs 5.19ms (local benchmarks)
- ✅ **Fast Startup** - Starts in ~100-500ms vs ~2-5 seconds for MongoDB
- ✅ **Lightweight** - ~50-100MB RAM vs ~500MB-1GB for MongoDB
- ✅ **No Installation** - Pure Java, runs anywhere
- ✅ **Perfect for CI/CD** - No Docker or MongoDB installation required
- ✅ **Integration Testing** - Test multi-language microservices together
- ✅ **Opt-in Authentication & TLS** - Real SCRAM-SHA-1/-256 auth (`--auth`) and SSL/TLS encrypted connections (`--ssl`)
- ✅ **Configuration File** - `--cfg`/`-f`, systemd/Docker-friendly, keeps secrets off the command line via `*-file` indirection (see [Configuration File](#configuration-file))

## Quick Start

### Running from Command Line

After building the project, you can run the server directly using the PoppyDB CLI JAR.

```bash
# Build the project first if you haven't
mvn clean package -pl poppydb -am -Dmaven.test.skip=true

# Run PoppyDB with default settings (port 17017)
java -jar poppydb/target/poppydb-<version>-cli.jar

# Run on a different port
java -jar poppydb/target/poppydb-<version>-cli.jar --port 27017
```

### Running Programmatically

```java
import de.caluga.poppydb.PoppyDB;

public class MyApp {
    public static void main(String[] args) throws Exception {
        // Start embedded MongoDB-compatible server
        PoppyDB server = new PoppyDB(27017, "0.0.0.0", 100, 10);
        server.start();

        System.out.println("PoppyDB running on port 27017");

        // Keep running
        while (true) {
            Thread.sleep(1000);
        }
    }
}
```

## Configuration

### Configuration File

Instead of (or in addition to) command-line arguments, PoppyDB can read its settings from a
`java.util.Properties`-format file (`key=value`, one per line). This is the preferred way to
configure a production instance under systemd, Docker, or config management — see the
[Production Deployment Playbook](./howtos/poppydb-deployment.md) for a full walkthrough.

**Precedence, for every single setting, no exceptions:** command line argument, if given, always
wins. Otherwise the value from the config file, if present, wins. Otherwise the built-in default
(shown in the [options table](#command-line-arguments) below) applies. `--no-ssl`/`--no-auth`
exist specifically so a config file's `ssl=true`/`auth=true` can still be switched back off from
the command line.

**Search order (first match wins - files are never merged):**

```
1. --cfg <path> / -f <path>                                (explicit; stops the search)
2. $POPPYDB_CONF                                            (env var; stops the search)
3. ${XDG_CONFIG_HOME:-~/.config}/poppydb/config              (user, directory form)
4. ${XDG_CONFIG_HOME:-~/.config}/poppydb.conf                (user, single file)
5. /etc/poppydb/config                                       (system, directory form)
6. /etc/poppydb.conf                                         (system, single file)
```

If neither `--cfg`/`-f` nor `$POPPYDB_CONF` is given, and none of the four default locations
exist, PoppyDB starts exactly as before (command-line arguments and defaults only) — this is not
an error. `--no-config` skips the four default locations entirely (an explicit `--cfg`/`-f` still
applies if given alongside it); `scripts/poppydb.sh` and `scripts/startPoppyDB.sh` always pass
`--no-config` for local test runs, so a stray `~/.config/poppydb/config` on a developer machine
can never silently change what a test run connects to.

There is deliberately **no `#include` and no `conf.d` directory merging** — a "directory form"
search path (e.g. `/etc/poppydb/config`) just means "look for a file literally named `config`
inside that directory"; whichever single file is found is the only one that is read.

**`java.util.Properties` syntax notes** (easy to get wrong):

- The file is always read as **UTF-8** (not the `Properties.load(InputStream)` default of
  ISO-8859-1).
- `#` or `!` start a comment, but **only at the beginning of a line** —
  `root-password=secret#1` is a perfectly valid password.
- `\` is the escape character, so a literal Windows path needs doubled backslashes:
  `ssl-keystore = C:\\keys\\server.jks`.
- Keys are matched **case-insensitively**, and `-`, `_`, `.` are all ignored during matching:
  `max-bson-size`, `maxBsonSize`, `MAX_BSON_SIZE` and `MAX.BSON.SIZE` are all the same key. An
  optional `poppydb.` prefix on any key is stripped before matching (`poppydb.port` ≡ `port`).
  Setting two spellings of the same key in one file (including the prefixed/unprefixed pair) is
  a hard error, not a silent pick.
- Boolean values accept `true|yes|on|1` / `false|no|off|0`, case-insensitive — anything else is
  rejected rather than silently treated as `false`.
- An unknown key (typo) aborts startup with a "did you mean" suggestion instead of being
  silently ignored.

**Keeping secrets out of the main file:** `root-password` and `ssl-keystore-password` each have
a `*-file` counterpart (`root-password-file`, `ssl-keystore-password-file`) that reads the
secret from a separate file instead (UTF-8, one trailing `\r`/`\n` stripped) — this is what lets
you commit/distribute the main config while keeping secrets in a separately-permissioned file
(or behind `systemd`'s `LoadCredential=`, see the
[deployment playbook](./howtos/poppydb-deployment.md)). Setting both the direct value and the
`*-file` indirection for the same secret is a hard error. Whenever a config file directly embeds
a secret, or a `*-file` value points at one, PoppyDB checks its POSIX permissions: readable by
group/others only warns (`chmod 600` recommended), writable by group/others refuses to start (a
world-writable config carrying secrets is a privilege escalation, not a style issue). On
non-POSIX filesystems (Windows) the check is skipped.

There is no live-reload — a config file change needs a restart to take effect.

Example file (copy this as a starting point):

```properties
#
# PoppyDB configuration
#
# Search order (first match wins, no merging across files):
#   1. --cfg <path> / -f <path>
#   2. $POPPYDB_CONF
#   3. ${XDG_CONFIG_HOME:-~/.config}/poppydb/config
#   4. ${XDG_CONFIG_HOME:-~/.config}/poppydb.conf
#   5. /etc/poppydb/config
#   6. /etc/poppydb.conf
#
# Command line arguments always override values from this file.
# Values not set here fall back to the built-in defaults shown in [brackets].
#
# Syntax notes (java.util.Properties):
#   - '#' or '!' start a comment, but only at the beginning of a line
#     ('root-password=secret#1' is a valid password)
#   - backslashes must be escaped: C:\\keys\\server.jks
#   - trailing whitespace is part of the value - watch out with passwords
#   - the file is read as UTF-8
#   - keys are matched case-insensitively, '-', '_' and '.' are ignored:
#     max-bson-size == maxBsonSize == MAX_BSON_SIZE
#   - an optional 'poppydb.' prefix on every key is stripped
#
# If this file contains a password, restrict its permissions:
#   chmod 600 /etc/poppydb/config
#

port = 17017
bind = 0.0.0.0
max-connections = 2000
socket-timeout = 300
compressor = none
log-level = INFO
memory-warn = 75
memory-reject = 90
max-bson-size = 16777216
#server-side-javascript = false
#javascript-timeout-ms = 60000
#javascript-max-emit-bytes = 268435456
#rs-name = rs0
#rs-seed = node1:17017,node2:17017,node3:17017
#rs-priorities = 100,50,50
#ssl = true
#ssl-keystore = /etc/poppydb/server.p12
#ssl-keystore-password-file = /run/credentials/poppydb.service/keystore.pw
#auth = true
#authorization = true
#root-user = admin
#root-password-file = /etc/poppydb/secrets/root.pw
#users-file = /etc/poppydb/users.json
#dump-dir = /var/lib/poppydb/data
#dump-interval = 300
#replay-buffer = 256m
#replay-buffer-events = 100000
#event-queue-budget = 256m
#cursor-queue-budget = 64m
#cursor-queue-events = 10000
#global-cursor-budget = 0
#replication-flow-control = true
#replication-flow-control-high-water = 50
#replication-flow-control-low-water = 25
#replication-flow-control-max-wait = 1s
```

Load it explicitly, or drop it at one of the default search paths:

```bash
java -jar poppydb-cli.jar --cfg /etc/poppydb/config
```

### Inspecting and validating the configuration

`--print-config` prints the *effective* configuration - built-in defaults, the loaded config
file and the command line merged, with the usual precedence (command line > config file >
defaults) - and exits. Every key carries a comment naming where its value came from, secrets
are redacted (`# root-password=***`). The output is itself a valid configuration file, so it
doubles as a starting template:

    java -jar poppydb.jar --no-config --print-config > poppydb.conf.template

`--check-config` validates the effective configuration without starting the server and exits
with code 0 (OK) or 1 (errors) - like `nginx -t`. Beyond syntax and semantic cross-checks
(value ranges, `root-user`/`root-password` pairing, `rs-priorities` count matching `rs-seed`,
`memory-warn` <= `memory-reject`, ...), it performs deep checks: the SSL keystore is actually
loaded (catching wrong keystore passwords), secret files are read, the dump directory is
checked for usability, and — if `users-file` is set — the file is read, permission-checked and
fully parsed/validated exactly like at real startup (see
[Bootstrapping users](#bootstrapping-users-users-file)), so a broken users file is caught before
it can abort a real deployment. Warnings (e.g. `ssl` without a keystore) do not affect the exit code:

    java -jar poppydb.jar --cfg /etc/poppydb/config --check-config

Both flags combine with `--cfg`/`-f`, `--no-config` and any other option, but not with each other:
`--print-config --check-config` exits immediately with an error.

### Command Line Arguments
You can configure the PoppyDB using the following command-line arguments. The **Config Key**
column is the equivalent key for the [configuration file](#configuration-file) above (kebab-case,
case/separator-insensitive) — flags without one are CLI-only (there is nothing to put in a file).

| Argument | Config Key | Description | Default |
|---|---|---|---|
| `-p`, `--port <port>` | `port` | Port to listen on. | `17017` |
| `-b`, `--bind <host>` | `bind` | Host to bind to. | `localhost` |
| `--log-level <level>` | `log-level` | Log verbosity: `ERROR`, `WARN`, `INFO`, `DEBUG` or `TRACE`. See [Logging](#logging). | `INFO` |
| `--memory-warn <percent>` | `memory-warn` | Log a warning when heap occupancy crosses this percentage (100 = off). See [Memory Watermark](#memory-watermark). | `75` |
| `--memory-reject <percent>` | `memory-reject` | Reject document-creating writes above this heap percentage (100 = off). See [Memory Watermark](#memory-watermark). | `90` |
| `--max-bson-size <bytes>` | `max-bson-size` | BSON document size limit, enforced like mongod (0 = off). See [BSON Size Limit](#bson-size-limit). | `16777216` (16MB) |
| `--server-side-javascript <true\|false>` | `server-side-javascript` | Enable server-side JavaScript (`$where`, `$function`, `mapReduce`). Off by default since 7.0; needed only when clients use these. See [Server-side JavaScript](#server-side-javascript). | `false` |
| `--javascript-timeout-ms <n>` | `javascript-timeout-ms` | Per-command JavaScript time limit in milliseconds (0 = no limit). See [Server-side JavaScript](#server-side-javascript). | `60000` |
| `--javascript-max-emit-bytes <n>` | `javascript-max-emit-bytes` | Total byte budget for all `emit()` data collected by one `mapReduce` run (0 = unlimited). Exceeding it fails with code 139. See [Server-side JavaScript](#server-side-javascript). | `268435456` (256 MB) |
| `-c`, `--compressor <type>` | `compressor` | The compressor PoppyDB agrees to: `none`, `snappy`, `zstd`, or `zlib`. See [Wire compression](#wire-compression). | `none` |
| `--rs-name <name>` | `rs-name` | Name of the replica set. | |
| `--rs-seed <hosts>` | `rs-seed` | Comma-separated list of hosts to seed the replica set. The first host in the list will have the highest priority. | |
| `--rs-priorities <list>` | `rs-priorities` | Comma-separated list of election priorities (0-100) matching seed order. | all `50` |
| `--ssl`, `--tls` | `ssl` | Enable SSL/TLS encrypted connections. | disabled |
| `--no-ssl` | | Force SSL/TLS off, overriding a config file's `ssl=true`. | |
| `--sslKeystore <path>` | `ssl-keystore` | Path to JKS or PKCS12 keystore file containing server certificate. | |
| `--sslKeystorePassword <pw>` | `ssl-keystore-password` | Password for the keystore. `ssl-keystore-password-file` (config-file only) reads it from a separate file instead. | |
| `--auth` | `auth` | Require SCRAM authentication (SCRAM-SHA-1 / SCRAM-SHA-256). Unauthenticated connections may only run the handshake/SASL/ping commands. | disabled |
| `--no-auth` | | Force auth off, overriding a config file's `auth=true`. | |
| `--authorization <true\|false>` | `authorization` | Enforce the stored user roles when `--auth` is on. `false` restores the 6.x behaviour (any logged-in user may run any command), logs a warning and is deprecated; it goes away in 7.1. See [Authorization](#authorization). | `true` |
| `--no-authorization` | | Force authorization off, overriding a config file's `authorization=true`. | |
| `--rootUser <name>` | `root-user` | Initial admin user, created at startup if absent. Required for a fresh `--auth` server — there is no localhost exception. | |
| `--rootPassword <pw>` | `root-password` | Password for the initial admin user. `root-password-file` (config-file only) reads it from a separate file instead. | |
| `--users-file <path>` | `users-file` | JSON file declaring users to provision at startup (idempotent upsert, primary-only apply, optional version gate). See [Bootstrapping users](#bootstrapping-users-users-file). | |
| `-d`, `--dump-dir <path>` | `dump-dir` | Directory for periodic database dumps. Enables persistence. | |
| `--dump-interval <seconds>` | `dump-interval` | Interval between periodic dumps. 0 = only dump on shutdown. | `0` |
| `--max-connections <num>` | `max-connections` | Maximum concurrent client connections. Connections from replica-set members are counted separately, see [Connection limit](#connection-limit). | `500` |
| `--socket-timeout <seconds>` | `socket-timeout` | Idle connection timeout in seconds. | `300` |
| `--cfg <path>`, `-f <path>` | | Load settings from this [configuration file](#configuration-file). | |
| `--no-config` | | Skip the configuration file's default search paths (an explicit `--cfg`/`-f` still applies). | |
| `--print-config` | | Print the effective configuration as a reusable config file, then exit. See [Inspecting and validating the configuration](#inspecting-and-validating-the-configuration). | |
| `--check-config` | | Validate the effective configuration without starting the server, exit 0/1. See [Inspecting and validating the configuration](#inspecting-and-validating-the-configuration). | |
| `-h`, `--help` | | Print this help message and exit. | |

Example:
```bash
java -jar poppydb/target/poppydb-<version>-cli.jar -p 27018 -b 0.0.0.0 --rs-name my-rs --rs-seed host1:27017,host2:27018
```

### Replica Set Behavior

PoppyDB now performs a lightweight initial sync whenever you start an additional member with the same `--rs-name` / `--rs-seed`:

- The first node that starts without detecting peers becomes primary immediately.
- Any later node that can reach an existing peer demotes itself to secondary, runs an initial sync from the detected primary (or highest-priority reachable host), and only participates in elections after the sync finishes.
- Elections and automatic failover continue to respect the configured host priorities, but a node will not promote itself until it completed the initial copy of data.
- Until that first sync has completed - or the node has become primary itself - a member with
  peers refuses data-plane commands with `NotPrimaryOrSecondary` (13436), advertises
  `secondary: false` in `hello`, and reports `RECOVERING` in `replSetGetStatus`. This holds from
  the moment the node starts listening, not only once a sync is under way; a node that restored a
  dump is not exempt, because it holds data of unknown age that no primary has confirmed yet. The
  consequence to plan for: a member restarted into a set that currently has no primary (quorum
  lost) stays unavailable until one exists. MongoDB would serve secondary reads there from its
  verified oplog; PoppyDB has no oplog and cannot verify a dump, so it prefers an error over a
  plausible stale answer. A standalone node, or a set configured with a single member, never
  enters this state.

Practical tips:

1. Always include all hosts in `--rs-seed` so nodes can find a sync source.
2. Start at least one node, write the test data you need, then bring additional members online—they will clone the existing data automatically.
3. Keep in mind that this is still meant for testing: persistence and durability are unchanged.

**Data-aware voting, PreVote and candidacy restraint.** A node without any data (replication
position 0) never wins against a voter that has data; the denial is logged (`denied vote to
<peer> (candidate log behind: candidateIndex=0 < myIndex=422831)`). On top of that a voter
refuses a candidate whose data is older than its own (`denied vote to <peer> (candidate data is
older: ...)`), so that a write acknowledged with `w: "majority"` survives the loss of the primary,
also when the member that lags behind has the higher priority. A node that is behind does not
refuse an up-to-date candidate because of its lower priority either.

**Limits of that guarantee** - it is not the full Raft log comparison, because PoppyDB's change
stream sequences are local to a primary:

- Positions are compared only between members that followed (or were) the same leader under the
  same election term. Across different leaders or terms nothing is compared, and the rules
  above for data/no data and priority decide alone. This includes a leader that was re-elected
  while some members kept replicating from it and others were restarted in between.
- A member that restarted has no position until it has synced again; one that lost its data
  counts as lost, like a dead member. While a member's store is emptied for a full sync, it still
  votes by what it knew before, but offers no position of its own.
- The refusal is bounded: once the set has been without a leader for five maximum election
  timeouts (20 s with the defaults), a voter grants the vote anyway and logs a WARN naming both
  positions. Then availability wins and acknowledged writes may be lost - for example when the
  only member holding them cannot become primary (priority 0, frozen, just stepped down).
- The guarantee needs all members upgraded: an older node sends no position and refuses nothing.
- `w: 1` writes that no other member copied can still be lost, as on MongoDB.

Two mechanisms build on that:

- **PreVote.** Before a real election, a node asks a majority whether they *would* grant it a
  vote - without incrementing any term and without leaving the follower state. A node whose log
  is behind never passes that probe, so it cannot inflate terms or dethrone a healthy primary
  by campaigning. Without this, an empty node restarted during a rolling upgrade could keep a
  cluster leaderless indefinitely: it could never win, but every attempt forced the primary to
  step down.
- **Candidacy restraint.** A node that is still syncing, or whose replication position is 0
  while peers advertise higher ones, does not start elections at all - it could not win anyway.

The PreVote probe rides on the existing `requestVote` command and carries the sender's
*current* term, so a node older than 6.3.2 reads it as an ordinary same-term request: harmless,
and its answer still counts toward the majority. **Rolling upgrades therefore work in both
directions**, mixed clusters included (tested between 6.3.18 and 7.0, see
[Upgrading PoppyDB from 6.3 to 7.0](howtos/poppydb-upgrade-v6-to-v7.md)). Step a primary down before you stop it. For a rolling restart, restarting the highest-priority
node last is still the tidier order - nothing breaks otherwise, that is what these mechanisms
are for, but it keeps a freshly started, still-syncing node with a priority advantage out of
the critical path.

### Connection limit

The members of a replica set connect to the same port as the clients: the secondaries'
replication watch and progress reports, the election traffic (vote requests, the leader's
heartbeats) and the `hello` probes of the members' drivers. So that a client connection storm
cannot cut a node off from its own set, a connection whose remote IP address is the address of
one of the `--rs-seed` hosts counts as a **member connection**:

- `--max-connections` limits only the other (client) connections.
- Member connections have their own fixed cap of 256 per node. A member connection that finds
  this cap full takes a free client slot instead (and counts as a client until it closes); only
  when both are full is it rejected. A replica-set node therefore admits up to 256 +
  `--max-connections` connections in total, never fewer than `--max-connections`.
- The seed host names are resolved at start and re-resolved every 60 s (every 5 s while a
  lookup fails; a host keeps its last known addresses meanwhile), so a DNS change needs no
  restart. Only the address is compared - the source port is ephemeral. The first lookup runs
  during start, before the node binds its port, so a slow or broken DNS delays the startup.
- A standalone node has no members: every connection is a client connection, as before.

Consequence to keep in mind: a client running on a member's host - and every client of a set
that runs entirely on one host, such as a local test cluster on `127.0.0.1` - counts as a member
connection: such a node fills its member cap first and then its client slots. Connections are made from the address the
operating system picks for the route to the peer; a member that reaches the others through NAT
or from an interface its seed name does not resolve to counts as a client.

Rejections are logged rate-limited: the first one after a clean period as a WARN with the
client count, the limit, the member count and the rejected address; while rejections continue
at most one summary WARN per 10 s with the number rejected since the last line; one INFO with
the total and the duration (first to last rejection) for the first accepted connection after
10 s without a rejection. Churn at the limit - a slot frees, one connection is accepted, the
next is rejected - keeps the episode open instead of logging every freed slot.

`serverStatus.connections` reports, besides `current` (all open connections), `available` and
`totalCreated`:

| Field | Meaning |
|---|---|
| `members` | open member connections |
| `rejected` | connections rejected by either limit since the process started |

### Programmatic Replica Set Configuration

You can configure a replica set programmatically using the `configureReplicaSet()` method:

```java
PoppyDB primary = new PoppyDB(27017, "localhost", 100, 10);

// Configure as a 2-node replica set with host priorities
var hosts = List.of("localhost:27017", "localhost:27018");
var priorities = Map.of("localhost:27017", 300, "localhost:27018", 100);
primary.configureReplicaSet("myReplicaSet", hosts, priorities);

primary.start();

// Start secondary later
PoppyDB secondary = new PoppyDB(27018, "localhost", 100, 10);
secondary.configureReplicaSet("myReplicaSet", hosts, priorities);
secondary.start();
```

**Write Concern Behavior with Partial Replica Sets:**

When using entities with `@WriteSafety(level = SafetyLevel.WAIT_FOR_ALL_SLAVES)` or explicit write concerns with `w > 1`, PoppyDB handles the case where not all secondaries are available:

- In a replica set **without elections** (static primary), if no secondary has reported yet the server returns a `writeConcernError` after a brief grace period (100ms) instead of waiting for the full `wtimeout`. This allows you to store documents on the primary before starting secondary nodes
- In a replica set **with elections** there is no such shortcut: a new primary has just been elected by a majority, its secondaries report once they have connected. A wait ends with their reports, at `wtimeout` (also without one, or with `wtimeout: 0`: after 10 s) or when the primary steps down
- Once secondaries connect, writes will properly wait for replication acknowledgment

A write acknowledged with `w: "majority"` is protected against a primary failover within the limits
listed under "Data-aware voting" above.

On MongoDB, `WAIT_FOR_ALL_SLAVES` also sends `j: true` (see "Write Safety" in `developer-guide.md`). PoppyDB
never gets that implied flag: it has no journal (`MorphiumDriver.hasJournal()` is `false`), so the write
concern stays `w: <reachable members>` without `j`, and no warning is logged for it.

A waiting `w > 1` write does not occupy a server thread: the primary registers the wait and
answers the write when a secondary reports the sequence, when `wtimeout` (counted from the write,
default 10 s) runs out, or when the node steps down or shuts down. Any number of writes can wait at the same
time, and one wait never delays the answer of another. The write itself is always executed on
the primary and answered with `ok: 1`; a concern that could not be met is reported in
`writeConcernError`:

| Situation | `writeConcernError` |
|---|---|
| `wtimeout` elapsed; without elections also: no secondary has ever reported (after the 100 ms grace) | `code: 64`, `codeName: "WriteConcernFailed"`, `errInfo: {wtimeout: true}` |
| the primary stepped down (or shut down) while the write was waiting | `code: 189`, `codeName: "PrimarySteppedDown"` - answered at once, not at the end of `wtimeout` |
| the primary changed between applying the write and starting the wait (more than one member) | `code: 189`, `codeName: "PrimarySteppedDown"` - answered at once, counted as `steppedDown` |

`PrimarySteppedDown` is deliberately a write-concern error and not a top-level not-primary error:
the write was applied on the old primary, and a driver re-sends a write on a top-level
not-primary error, which would apply a non-idempotent update twice. Whether the write survives
the leader change depends on whether it reached a secondary before - as with mongod. The Morphium
driver re-sends the write for neither code. Since #408 it raises a `WriteConcernNotSatisfiedException`
to the caller; the write was applied, so do not blindly retry it (see `docs/developer-guide.md`).

Once its initial sync is complete, a secondary reports its replication progress to the primary at
least every 5 s even when nothing changed, so on an idle set the primary keeps counting them as live (it drops a secondary
whose last report is older than 30 s).

`serverStatus` exposes the waits under `writeConcernWaits`, on every node (a secondary has
nothing waiting but keeps the counters it collected while it was primary):

| Field | Meaning |
|---|---|
| `waiting` | writes waiting for their write concern right now |
| `oldestWaitMs` | how long the oldest of them has been waiting |
| `acknowledged`, `timedOut`, `noSecondaries`, `steppedDown` | how the waits ended, cumulative since the process started (they survive leader changes) |

In the log, the first failed wait (timeout or no secondaries) after a clean period - an
acknowledged write, or 60 s without a failure - is a WARN with the write's sequence, `w`, the
primary's current sequence and each secondary's last reported sequence and the age of that
report; while timeouts continue there is at most one summary WARN per 10 s, and one INFO once
waits are acknowledged again. A step-down logs one INFO with the number of waits it released.

This is particularly useful for testing scenarios where you want to:
1. Start a primary node
2. Store initial test data
3. Start secondary nodes and verify data replication

### Tailable Cursors

A tailable `find` returns the matching documents that exist, and the `getMore`s then every matching document that is inserted, once and in the order of
the writes, no matter which command wrote it (`insert`, an upsert, `findAndModify`, `bulkWrite`, `$merge`, a committed transaction, replication on a
secondary). Updates, replaces and deletes are not delivered, refused documents neither. The first batch of the `find` holds at most `batchSize`
documents (101 without one, none with 0), a `getMore` at most `batchSize` (100 without one or with 0); both stay below the maximum BSON size. What does
not fit into the first batch comes with the `getMore`s, before the documents inserted later, and does not count for the 10000 unread documents below.
`limit` cuts the result of the `find`; unlike mongod, documents inserted later are delivered beyond it. `singleBatch` is refused (2). The cursor on an
empty capped collection stays open (mongod answers with the id 0). A drop or rename does not end the cursor: it goes on with a collection created again under the name.

A cursor that the server cannot continue ends, and its `getMore` fails (kept for 10 seconds) instead of looking exhausted:

| Code | Name | When |
|------|------|------|
| 136 | `CappedPositionLost` | more than 10000 documents were waiting to be read |
| 175 | `QueryPlanKilled` | the filter failed on a document, or the node is re-syncing its data |
| 237 | `CursorKilled` | a waiting `getMore` whose cursor was killed |
| 11600 | `InterruptedAtShutdown` | a waiting `getMore` at the shutdown of the server |

### Transactions

A transaction belongs to the logical session (`lsid`, per authenticated user) and its `txnNumber`, so a pooled client
may send its statements and the commit over any connection. It works on a copy of the data taken at its start; the
commit applies it completely or not at all and fails with 112 `WriteConflict` if somebody else wrote one of its
documents meanwhile.

- Limits: 60 seconds lifetime, 32 open transactions (246 `SnapshotUnavailable`, retryable).
- Memory: each open transaction holds a copy of all documents of the server (the maps and lists; strings and other
  values are shared). Expect about 80 bytes per document and embedded document plus 48 per field: a million documents
  with ten fields take about 560 MB **per open transaction**, on top of the data. A transaction whose copy would not fit
  below the reject [memory watermark](#memory-watermark) is not started (146 `ExceededMemoryLimit`,
  `TransientTransactionError`); the size is estimated from a sample before the copy is made.
- A failed statement aborts the transaction, a refused command (263) does not. Refused: `count`, `listCollections`,
  `listIndexes`, `drop`, `dropIndexes`, `$out`, `$merge`, change streams, tailable cursors, user and role commands.
- A closed connection and `endSessions` keep the transaction; `killSessions`, a step down, the lifetime limit and a
  restart end it.
- The state is held in memory: a commit of a transaction the node does not know is answered with 251
  `UnknownTransactionCommitResult`. A finished transaction is remembered for 30 minutes.
  A node that is not primary answers a commit with 10107 `UnknownTransactionCommitResult` (also for a commit it has
  applied itself, the new primary may roll it back), or with the recorded abort.
- The commit waits for its write concern up to its last write, majority if it names none, and again when it is repeated.
  Not acknowledged: `ok:1` with a `writeConcernError` and the label `UnknownTransactionCommitResult` (64 timeout, 189 step
  down while waiting). Without `wtimeout` the server waits 10 s; keep `idleTimeout` above the `wtimeout`, an idle connection
  is closed also while its answer waits. A `writeConcern` on a statement inside the transaction is refused (72).
- A secondary collects the events of a commit and applies them in one step: a reader of a collection there sees all of it or
  nothing (reads of two collections are two reads, as on the primary), and after a failover a node has all of a commit or none
  of it. The events are held in memory until they are complete. A commit with more events than the replay buffer holds
  replicates while the stream stays up; a secondary that has to resume from before it does a full resync.
- Rolling upgrade: a secondary or primary without this applies the events one by one, as before. Upgrade all nodes before you
  rely on it.

### Geo queries

`$near`, `$nearSphere`, `$geoWithin` and `$geoNear` answer as the InMemoryDriver does (metres, sorted by distance, error 291 without a `2d` or
`2dsphere` index, errors for what is not supported), see [InMemory Driver: Geo queries](inmemory-driver.md#geo-queries).

### Index replication

Secondaries replicate **index definitions** as well as documents (since 6.3.0, #258): the initial
sync copies the primary's `listIndexes` output after the data snapshot, and from then on
`createIndexes` and `dropIndexes` on the primary arrive as **change stream events** (since 6.3.12,
#386 - MongoDB's expanded events `createIndexes`/`dropIndexes` with the full spec in
`operationDescription.indexes`), applied in order with the data: an index created on the primary
is on every secondary as soon as the writes before it are, with its full options (unique, TTL,
partial, sparse, ...), and an index dropped on the primary is dropped on the secondaries the same
way (the `_id` index is never touched). A periodic diff of `listIndexes` (every 30s) remains as the
safety net for changes whose events a secondary missed while disconnected. After a failover, a
promoted secondary therefore enforces the same unique constraints and expires TTL documents like
the old primary did - including an index created moments before the leader change, which the
periodic diff alone used to lose (#386).

The DDL events follow mongod semantics: a change stream only sees them when it was opened with
`showExpandedEvents: true`. Application change streams, messaging and cache synchronisation do not
ask for them and keep seeing data events only.

Capped collections are replicated with their options (#659): the creation of one is an expanded `create` event, and the initial sync, the consistency check after a
restart and the periodic index sync copy the options of those that exist. There is no `create` event for a plain collection. A secondary does not evict on its own:
the primary's evictions arrive as `delete` events, so all members hold the same documents. A secondary that runs an older version ignores the `create` event and keeps
a plain collection.

### Collection validators

`create` and `collMod` take `validator`, `validationLevel` and `validationAction` as mongod does, and every write on the primary is checked (#630): insert, update, upsert,
findAndModify, bulkWrite, `$out`, `$merge` and transactions. Not supported: the `$jsonSchema` keyword `dependencies` (refused), update pipelines, and in `collMod` everything
but the rule (`index`, `cappedSize`, `cappedMax` and views are refused with 115). `create` refuses views, `clusteredIndex`, `encryptedFields` (115), `expireAfterSeconds`
without time series (72) and unknown options (40415). The level `constraint` is reached with `collMod` as on mongod 9: from `strict`,
after `prepareConstraintValidationLevel: true`, with valid data. `collMod` needs `dbAdmin` and is not allowed in a transaction. The collation of a collection is used by its validator only. A validator needs a query this engine can evaluate;
what it cannot enforce is refused at `create`. `admin`, `local`, `config` and `system.` collections take none.

The rule travels with the `create` and `modify` events, the initial sync and the periodic sync; a secondary applies replicated writes without checking them. **Upgrade all members
before you create validators**: a member of an older version creates a plain collection, and after a failover to it the rule is gone. A member that receives a rule it
cannot compile keeps it, refuses writes on that collection while it is primary and logs that once. The restore of a dump does the same.

`bypassDocumentValidation` needs the action of that name, which `dbAdmin`, `dbAdminAnyDatabase`, `dbOwner` and `root` have, `readWrite` does not.

### Collations

A collation that a command names compares as on MongoDB: PoppyDB brings ICU4J 57.1, the ICU of mongod 9.0, also in the CLI jar. An embedding application whose dependency management picks a newer ICU4J gets that one, and some results then differ. The default collation of a collection and the collations of indexes are not applied; the places that still compare binary are listed in [InMemory Driver](inmemory-driver.md#collations).

### Replication buffer sizing

Two buffers are bounded by bytes as well as by entry count, because every buffered event
retains its full document - bulk writes of large documents otherwise pin gigabytes of heap:

| Option | Default | Bounds |
|---|---|---|
| `--replay-buffer` | `256m` | the change-stream replay buffer backing replication resume |
| `--replay-buffer-events` | `100000` | count bound of the replay buffer; event capacity of a replication watch cursor only with `--cursor-queue-budget 0` |
| `--event-queue-budget` | `256m` | the secondary's queue of events waiting to be applied |

`0` disables the byte bound and leaves only the count limit. They behave differently on
overflow, deliberately: the replay buffer evicts its oldest events (a consumer that falls too
far behind simply re-syncs), while the event queue applies backpressure to the watch reader -
its events have not been applied yet, so dropping one would be silent data loss on that
secondary.


A secondary that falls behind (network partition, GC pause, slow disk) resumes from its
last-applied position once it reconnects — but only if the primary's replay buffer still covers
the gap. If too much has been written while the secondary was disconnected, the primary signals
"resume window lost" and the secondary falls back to a full initial re-sync instead of a cheap
incremental resume.

The rule of thumb: **the replay buffer must be sized to cover the sustainable write rate times the
worst-case sync/reconnect duration** — `buffer size >= write_rate × sync_duration`. A buffer sized
for average load will still force a full re-sync under a burst or a slow reconnect, and if
re-syncs then start overlapping with new bursts faster than they can complete, replication can
enter a state where it never catches up (each re-sync itself takes time, during which more writes
accumulate). This is exactly what `ReplicationManager` now watches for: if a resync happens more
than once within a 10-minute window, it logs a WARN —
*"replication cannot keep up — buffer sizes bound write rate × sync duration"* — because a single
isolated re-sync is a normal recovery from a transient outage, but back-to-back re-syncs are a sign
the buffer (or the sync speed) can no longer absorb the actual write rate.

Use `ReplicationManager.getStats()` (nested under `PoppyDB.getStats()`'s `"replication"` key) to
watch this before it becomes an incident:

| Key | Meaning |
|-----|---------|
| `resyncCount` | How many times this secondary has fallen back to a full re-sync. |
| `lastAppliedSequence` | The secondary's own last-applied change-stream sequence. |
| `eventQueueSize` / `eventQueueCapacity` | Current depth / configured bound of the secondary's local replication event queue — a queue that is consistently near capacity means the batch processor cannot keep up with incoming events. |
| `replicationLagEvents` | The primary's sequence at the most recent watch registration minus `lastAppliedSequence` — an approximation of how many events behind the secondary was at reconnect time. |
| `watchGeneration` | Bumped on every successful watch (re-)registration; a fast-climbing counter indicates a flapping connection. |

### Watch cursor buffering

A watch cursor's queued, undelivered change-stream events are bounded by bytes on two levels,
because every queued event shares its payload with the replay-buffer entry - evicting from the
replay buffer frees nothing while a cursor still references the payload:

| Option | Default | Bounds |
|---|---|---|
| `--cursor-queue-budget` | `64m` | one watch cursor's buffered, undelivered events |
| `--cursor-queue-events` | `10000` | one CLIENT watch cursor's queue, as an event count; a resume whose replay would not fit either bound is answered `ChangeStreamHistoryLost` (286) up front |
| `--replay-buffer-events` | `100000` | one REPLICATION watch cursor's queue, as an event count, only while `--cursor-queue-budget` is `0`; with a byte budget a replication cursor has no event count cap |
| `--global-cursor-budget` | `0` (off) | the fleet total across ALL watch cursors |

`0` disables the bound. On overflow a cursor is killed (the client sees it die and re-establishes
it) - the same policy as the per-cursor entry cap: in server mode delivery runs on the writer
thread, so blocking one slow consumer would stall the whole node's write path, and dropping would
silently lose events. The per-cursor budget kills the cursor whose own queue exceeded it; the
global budget kills the cursor that currently holds the most buffered bytes, not the one that
happened to receive the triggering event - the replication watch receives every event and is
rarely the culprit, while a genuinely slow consumer is the largest holder. The per-cursor budget
bounds a single slow consumer; the global budget bounds their sum, which the per-cursor bound alone
cannot.

A replication watch cursor is bounded by bytes only. Its limit is the larger of
`--cursor-queue-budget` and `--replay-buffer` (256 MB by default, because queued events share their
documents with the replay buffer), or four times `--cursor-queue-budget` when `--replay-buffer` is
`0`. `--cursor-queue-budget` stays the reference size of the flow control below, which brakes the
writers long before the limit. With `--cursor-queue-budget 0` there is no byte limit and no brake,
and `--replay-buffer-events` is the only bound.

Every single `insert` command fits into the default limit. Commands are not split: an `updateMany`
or `deleteMany` whose events exceed the limit still kills the replication cursor, and the
secondary then does a full re-sync. The writers are held back for at most
`--replication-flow-control-max-wait` per write, so a stalled secondary lets the queue grow by one
command per writing connection and wait interval until the limit is reached. With
`--global-cursor-budget` set, the replication cursor can also be killed as the largest holder.

A replication resume whose replay backlog would exceed the replication limit (and the headroom of
the global budget) is answered ChangeStreamHistoryLost up front instead of being admitted and then
killed mid-replay (see the resume-window discussion above). That comparison is deliberately
conservative - a live consumer can drain while the replay runs, so a backlog that would in
practice fit can still trigger a re-sync; the node is not electable while it syncs, which is the
accepted price of never admitting a replay that would livelock instead.

**Upgrade note:** replication cursors no longer have an event count cap while
`--cursor-queue-budget` is set, and their byte limit is no longer `--cursor-queue-budget` alone
(default 256 MB instead of 64 MB). Plan the heap of the primary accordingly.

### Replication flow control

The budgets above are the last line of defence. Before a *replication* watch gets anywhere near
its budget, a primary brakes the writers instead - the same idea as MongoDB's flow control (4.2+),
which throttles a primary's writes while the majority-commit lag is above its target. Without it
the chain on an overloaded bus was: the slowest secondary's cursor overflows and is killed, the
secondary resumes, the replay gate answers `ChangeStreamHistoryLost`, a full re-sync runs, and
every write with `w >= 2` times out meanwhile. The only back-pressure a writer ever felt was that
timeout.

| Option | Default | Meaning |
|---|---|---|
| `--replication-flow-control <true\|false>` | `true` | the switch (`--no-replication-flow-control` turns it off) |
| `--replication-flow-control-high-water <percent>` | `50` | fill of the slowest replication-watch queue, as percent of `cursor-queue-budget`, at which braking starts |
| `--replication-flow-control-low-water <percent>` | `25` | fill below which braking stops |
| `--replication-flow-control-max-wait <duration>` | `1s` | longest a single write is held back (`500ms`, `1s`, `2m`); keep it below the client's `maxWaitTime` |

How it works: the signal is the queued bytes of the replication watch cursors (the aggregates a
secondary registers with the `poppyReplicationWatch` marker), relative to `cursor-queue-budget`;
the slowest secondary decides. Flow control measures bytes only, which is why a replication cursor
has no event count cap beside it (see above). Above
high-water the gate closes: data writes (`insert`, `update`, `delete`, `findAndModify`,
`bulkWrite`) are parked before they are applied, the connection stops
reading from its socket, and the client's driver simply sees a slower write. Everything behind a
parked write on the same connection waits with it, reads included, so read-after-write on one
connection stays intact. Below low-water the gate opens and parked writes run in order. A write is
never held longer than max-wait: after that it runs, and if the secondary still does not drain,
the usual cursor kill applies - flow control delays the kill for a live secondary, it does not
protect a dead one.

**Keep `replication-flow-control-max-wait` below the client's `connectionSettings.maxWaitTime`**
(default 2000 ms). The default is 1s, leaving room for the execution. A client whose `maxWaitTime`
expires while its write is still parked gives up; since 7.0 it repeats a
retryable write once, waits as long again, and ends in `MorphiumWriteStateUnknownException`. The server warns at startup when
max-wait is 2000 ms or more. Processing time longer than the client's `maxWaitTime` has the same
effect: the write may still execute on the server after the client has given up. A client that
closes the connection while its write is parked is noticed only when the server answers, because
parking turns `autoRead` off: the parked write stays queued and still executes when the gate opens
or max-wait expires, and its reply is lost. Losing the primary role answers parked writes
`NotWritablePrimary` (10107) so the driver retries on the new primary.

What never brakes: client change streams. A hung client must not stall the database, so for
client cursors it stays at budget, kill, replay buffer and `ChangeStreamHistoryLost`, the oplog
equivalent. Reads, admin commands and the secondaries' own replication commands are not gated
either. With `cursor-queue-budget = 0` there is no reference size and the gate is inactive;
`--check-config` says so.

Trust: the marker on the replication aggregate is a plain command field. With RS-internal auth it
is tied to the cluster identity; in an auth-less deployment any client could set it and slow the
database, the same trust level the `poppyResumeSequence` resume marker already has.

`serverStatus` exposes the gate under `poppyFlowControl` (`engaged`, `slowestMember`,
`slowestFillPercent`, `parkedWrites`, `totalWaitMs`, `releasedByTimeout`, ...); see the
monitoring guide for the full field list and what to alert on.

### Persistence (Periodic Snapshots)

PoppyDB can periodically dump all databases to disk and restore them on startup. This provides basic persistence for development and testing scenarios.

**File names.** A database whose name is plain printable ASCII without upper case letters and without characters or device names that a file system reserves is dumped to `<db>.morphium.gz`. Every other name is escaped, so that two databases never share a file: `~<hex of the UTF-8 name>.morphium.gz`, or `~h<SHA-256>.morphium.gz` for very long names. The name of the database is read from the content of the file. Files of older versions are restored and renamed with the next dump; a file that would be overwritten and cannot be assigned is set aside as `<name>.superseded[.n]`, never deleted. A database whose old file cannot be renamed is reported as skipped. An older version reads escaped files by their content and writes plain names again, so after a downgrade two such databases collide as before.

**Dropped databases.** At the first dump after a `dropDatabase` (also one that a secondary received by replication) the file of the database is renamed to `<name>.dropped`, so it is not restored; rename it back to `<name>.morphium.gz` to restore it. Only one such file per database is kept, a later drop replaces it. The file of a database that was never loaded, for example after a failed restore, stays. The drop is remembered in memory: a node that crashes before the next dump restores the database again.

**How it works:**
- On startup: If dump files exist in the configured directory, they are automatically restored.
- During runtime: If `--dump-interval` is set, databases are dumped periodically.
- On shutdown: A final dump is performed to capture all changes.

The startup restore runs **before** the node joins the replica set, so it never takes part in
an election while its data is still incomplete. Each dump file is restored on its own: a
single broken file can no longer abort the rest, and the log always ends with a summary -
`INFO` when everything came back, an unmissable `WARN` naming the failed files and the
restored/total counts when it did not. A partially restored node keeps running, so that
warning is the only thing telling you it did:

    PARTIAL RESTORE on startup: only 6 of 8 databases restored ... Continuing startup WITHOUT
    the failed databases!

Such a node holds back candidacy (logged as `holding back candidacy ... failed dump files:
[...]`, once a minute) until an initial sync from a primary has given it a complete copy. If
the **same** file failed on every node - a dump-format bug, a dump written by a newer version -
there is no primary to sync from and nobody holds a better copy, so the nodes exchange their
restore finding and the highest-priority one lifts its guard by itself (#391, `LIFTING the
partial-restore candidacy guard` on WARN); the others then sync from it. A peer with a
complete copy, one that lost different files, or one that does not answer keeps every guard
in place. To pick a node by hand - a mixed-version set during a rolling upgrade, or a peer
that is down - run `db.adminCommand({poppyAcceptPartialRestore: 1})` on it.

A dump of 7.0 keeps the type of numbers (`int`, `long`, `decimal`); what was restored from an older dump stays `long` where that dump had lost the `int`.

Dumps written before 6.3.2 remain readable - they are read as UTF-8 with a fallback for the
platform default encoding they were written under, and raw newlines inside string values are
preserved. Keep old dumps and try them; a restore attempt is cheap and the log says exactly
what worked.

Since 6.3.7, dumps also carry the **index definitions** of every collection (unique, sparse,
TTL, partial, compound - everything `listIndexes` reports) and the restore recreates them
after the data. Before that, a dump held only documents: after a FULL cluster restart (no
running peer left to copy indexes from via initial sync) every index was silently gone - TTL
collections started growing again, queries fell back to collection scans. A rolling restart
hid this, which is why it went unnoticed for so long. Compatibility holds in both directions:
a pre-6.3.7 dump restores exactly as before (its indexes are simply not in the file), and a
6.3.7 dump is still readable by older versions, which ignore the additional `indexes` section.
Because the index definitions restore alongside the data, the restore now also builds each
indexed collection's index structures at startup instead of lazily on first access - the same
work, just paid earlier, so startup with very large indexed collections takes a bit longer.
If recreating an index fails (e.g. a hand-edited dump), the data still restores completely
and the node starts; the log then carries an unmissable `INDEX RESTORE INCOMPLETE` warning
naming each failed index - do not ignore it, a missing TTL index means that collection grows
unbounded again.

Restoring over an already-populated dataset (an in-process restore rather than a fresh
start) makes the dump the source of truth: index definitions, TTL and capped bookkeeping of
the replaced contents are discarded with the data they described, and whatever the dump
carries is recreated in their place. The options of capped collections are in the dump since
7.0 (section `capped`); a collection restored from an older dump is a plain one. Before 6.3.7 the pre-restore index state silently
survived such a restore and kept answering queries for documents that no longer existed.

A BSON timestamp is stored, dumped and replicated as a timestamp (since 7.0): it sorts after
the dates and matches no number, as on mongod. Values that an older version stored or dumped as
a `Long` stay `Long`. During a rolling upgrade a secondary that still runs the old version
stores a timestamp it replicates as a `Long`; after its upgrade it can need a full resync.

A restored dump (or data replicated from a node of an older version) can hold a database or
collection whose name mongod would refuse, for example `a b`, `.a` or `a$b`. Such data stays
stored and readable through the existing-namespace rule: reads, lists, indexes, `drop`,
`dropDatabase`, `dropIndexes` and `renameCollection` with only the source invalid still work
when the names exist, and PoppyDB logs one `WARN` per affected database or collection after
restore and at startup, using the same `NamespaceRules` (normal `system.*` collections do not
warn). New writes and creates under an invalid name are refused with code 73; reads never
create a missing database or collection, and a `system.*` source cannot be renamed even when
it exists.
To migrate, read the documents with a client, copy them into a collection with a valid name,
then drop the old collection (a database with a dot cannot be used as the source of
`renameCollection`, so drop its collections individually and then `dropDatabase`); see item 50
of the [migration guide](howtos/migration-v6-to-v7.md).

When a dump directory is configured, the node also persists its Raft term and vote to
`<dump-dir>/election-state.properties` and reads it back on startup - without it a restarted
node returns at term 0 and adds to term churn during rolling restarts. A *missing* file is
harmless (first start, or persistence newly enabled): the node simply starts clean at term 0.
An *existing but unreadable or incomplete* file is different: the node may already have voted
at any term, so it starts and serves data but stays out of elections entirely (no vote, no
candidacy) until you either restore the file from a backup or delete it - deliberately
accepting a clean start - and restart the node. Files written by pre-checksum builds are
recognized and migrated automatically; only genuinely broken files trigger this quarantine.

**Quick Start with Persistence:**

```bash
# Start with persistence - dumps every 5 minutes
java -jar poppydb/target/poppydb-<version>-cli.jar -p 27017 \
  --dump-dir /var/morphium/data --dump-interval 300

# Start with persistence - dump only on shutdown
java -jar poppydb/target/poppydb-<version>-cli.jar -p 27017 \
  --dump-dir /var/morphium/data
```

**Manual Snapshots:**
You can trigger a manual dump at any time - programmatically via `dumpNow()` (see below), or
from any Mongo client with the `dumpNow` admin command:

```javascript
db.adminCommand({dumpNow: 1})
// { status: "started", ok: 1 }      - a dump was started, this returns immediately
// { status: "alreadyRunning", ok: 1 } - a dump was already running, nothing was queued
```

The command never waits for the dump to finish, and never runs two dumps at once: the periodic
scheduler, this command and the final dump on shutdown share one guard, so a scheduled dump is
skipped while a manual one runs (and vice versa). Use `db.adminCommand({dumpStatus: 1})` to see
when the last dump completed (`lastDumpMs`) and `skippedDatabases` - databases skipped because
their name is not a safe dump file name or whose write failed. A dump write failure raises and
leaves `lastDumpMs` unchanged; failures are also reported in the server log.

Every dump - scheduled, manual, or on shutdown - is written crash-safely: each database goes to
`<db>.morphium.gz.tmp` first, is forced to storage, and is only then moved over the final
`<db>.morphium.gz`. A crash mid-dump therefore leaves the previous dump untouched; a leftover
`.tmp` file is ignored by the restore and overwritten by the next dump.

**Programmatic Configuration:**
```java
import de.caluga.poppydb.PoppyDB;
import java.io.File;

PoppyDB server = new PoppyDB(27017, "localhost", 100, 10);

// Configure persistence
server.setDumpDirectory(new File("/var/morphium/data"));
server.setDumpIntervalMs(300000); // 5 minutes

// Restore previous state before starting - a broken dump file is skipped (logged with
// stack trace), the remaining databases are still restored; check the result for completeness
try {
    var restored = server.restoreFromDump();
    System.out.println("Restored " + restored.getRestored() + " of " + restored.getTotal() + " databases");
    if (!restored.isComplete()) {
        System.err.println("PARTIAL restore, failed dump files: " + restored.getFailedFiles());
    }
} catch (Exception e) {
    System.out.println("Starting fresh: " + e.getMessage());
}

server.start();

// Manual dump if needed - synchronous, and skipped (returns -1) if another dump is running
server.dumpNow();

// ...or start one in the background and carry on (this is what the dumpNow command uses)
boolean started = server.triggerDumpNow();
```

**Dump File Format:**
- Each database is saved as `<dbname>.morphium.gz` (gzip-compressed JSON)
- Files can be inspected with `zcat <file>.morphium.gz | jq .`

**Limitations:**
- Not a real-time persistence solution (no write-ahead log) — a single node loses data
  written since its last dump if it crashes
- On a replica set this is not the exposure it sounds like: a crashed node resyncs from a
  surviving peer on restart, so a single-node crash costs no data at all. Only a
  simultaneous outage of every node loses data since the last snapshot — see the loss model
  under [Use Cases](#5-message-broker-for-short-lived-messages-production) and
  [When NOT to Use](#when-not-to-use) for when that trade-off is and isn't acceptable in
  production

### Memory Watermark

An in-memory store dies of OOM when producers outrun consumers — and a replica set dies
*completely*, because replication copies the data volume to every node. PoppyDB therefore
guards its heap with two watermarks (percent of the JVM's max heap):

- **Warn** (default 75%): a WARN log line when heap occupancy crosses the threshold
  (logged once per crossing, re-arms 5% below).
- **Reject** (default 90%): document-creating writes (`insert`, replace-style `store`) are
  refused with a mongod-shaped `ExceededMemoryLimit` error (code 146). **Updates, deletes
  and TTL expiry keep working** — the drain paths (messaging processed-marks, lock
  releases, cleanup) must stay open so the system can get back under the watermark
  instead of being stuck above it.

Replication applies and the initial sync bypass the guard: the primary is the gate, and a
secondary refusing to apply what the primary accepted would silently diverge. All nodes of
a replica set stop accepting new data at the same watermark instead of failing together.

Clients receive the rejection as a write error and should treat it as retryable
backpressure. The current state is visible in `db.serverStatus().memoryWatermark`
(`heapUsedPercent`, `heapUsedAfterGcPercent`, `heapUsedAfterGcAgeMs`, thresholds, warn state).

Both stages look at two numbers and refuse only when **both** are over the line: raw heap
occupancy (`heapUsedPercent`), and the occupancy at the end of the most recent garbage
collection (`heapUsedAfterGcPercent`, from that collection's own `GcInfo`). Each is an
upper bound on the live data - the raw gauge counts every byte of collectable garbage,
and with `-Xms` == `-Xmx` routinely reads above 90% under allocation-heavy load; the
after-GC reading counts only the garbage the last collection did not look at. Neither can
be below the live set at the instant it was taken, so the watermark errs toward refusing.
It is not a guarantee against an OOM: a burst of genuinely retained data allocated between
the last young pause and the check is not in either number, and no pre-check can see it -
the write that overflows the heap has already been parsed. That gap is bounded by the size
of eden, which G1 shrinks as free space vanishes.

The residual cost in the other direction is that after a TTL sweep or bulk delete, inserts
can be refused until the collector has run a cycle over the freed data. Under write load
that is a marking cycle plus a few young pauses; on an idle node it can be considerably
longer, because the pauses that would correct the reading are driven by the allocation the
refusals are suppressing. `-XX:G1PeriodicGCInterval` bounds that wait.
`heapUsedAfterGcAgeMs` in `serverStatus` says how old the reading is. PoppyDB deliberately
does not force a full collection to shorten that: on a large heap that is seconds of
stop-the-world on every thread, including the ones the replica set uses to decide whether
this node is alive. If the delay matters, `-XX:G1PeriodicGCInterval` lets the JVM run a
concurrent cycle on a schedule, and a lower `-XX:InitiatingHeapOccupancyPercent` bounds
how much garbage the old generation can hold before G1 marks it.

```bash
# defaults: warn at 75%, reject at 90%
java -jar poppydb-cli.jar --port 27017

# tighter bound, e.g. when sharing the JVM host with other services
java -Xmx2g -jar poppydb-cli.jar --port 27017 --memory-warn 60 --memory-reject 75

# disable entirely (test setups that intentionally fill the heap)
java -jar poppydb-cli.jar --port 27017 --memory-warn 100 --memory-reject 100
```

Programmatic: `poppyDb.setMemoryWatermarks(warnPercent, rejectPercent)` or
`InMemoryDriver.setMemoryWatermarks(...)` for embedded use.

### BSON Size Limit

PoppyDB enforces MongoDB's per-document BSON size limit (default 16MB) — measured against a
real 8.0.26 server, the behaviour is:

- **Inserts/stores** of a document over the limit fail with `BSONObjectTooLarge` (code
  10334) and mongod's message shape (`BSONObj size: N (0x..) is invalid. Size must be
  between 0 and 16793600(16MB) First element: ...`). In practice, well-behaved drivers
  already refuse to *send* such documents, because the limit is advertised as
  `maxBsonObjectSize` in the `hello` handshake — which PoppyDB now answers with the
  *configured* value instead of a hardcoded one.
- **Updates** (`$set`, `$push`, replacements, upserts) whose **resulting** document would
  exceed the limit fail with the same error, atomically — the stored document is left
  untouched. This is the case client-side checks cannot catch (each individual update
  command is small), so the server-side check is what actually guarantees the bound.
  Like mongod, update results get a 16KB internal margin (`BSONObjMaxInternalSize`).

Do not confuse this with `maxMessageSizeBytes` (48MB): that bounds a single **wire
protocol message** — the envelope — so a bulk insert can carry multiple documents of up
to `maxBsonObjectSize` each in one message. Both sides of that bound are enforced:
Morphium's wire drivers split oversized write payloads (insert documents, update/delete
statements) into several messages under the advertised limit — transparently, with summed
counters and correctly shifted error indices — and PoppyDB caps **reply** batches
(find/getMore/aggregate cursors) at `maxBsonObjectSize` worth of documents per batch like
mongod, handing out the remainder via the cursor.

Configurable via `--max-bson-size <bytes>` (0 disables the check entirely — then `hello`
advertises a permissive 128MB), programmatic via `poppyDb.setMaxBsonObjectSize(bytes)` or
`InMemoryDriver.setMaxBsonObjectSize(bytes)` for embedded use. The embedded InMemoryDriver
enforces the same 16MB default, so tests against it catch oversized documents before a
real MongoDB would.

### ObjectId and String

A String never equals an `ObjectId`, as on MongoDB (#604). Clients that queried an `ObjectId` field with its hex String, which PoppyDB 6.x answered, find
nothing now.

### Query matching

`$type`, comparisons with arrays, regular expressions on dotted paths and `$bits*` answer as MongoDB does, and refuse with MongoDB's error codes (#401). `$currentDate` with `{$type: "timestamp"}` stores a BSON timestamp, and conversions and
arithmetic on dates and timestamps in aggregations follow MongoDB, too.

### Server-side JavaScript

**Off by default since 7.0.** PoppyDB does not run scripts of its clients unless you ask for it:
`--server-side-javascript true`, `server-side-javascript = true` in the configuration file, or
`PoppyDB.setServerSideJavascriptEnabled(true)`. While it is off, `$where` fails with code 6108304
and `mapReduce`/`$function` with code 31264. The effective value is logged at start. The embedded
InMemoryDriver keeps JavaScript on. In a replica set give every node the same setting, a new
primary answers with its own. The rest of this section applies when it is switched on.

`$where` filters, `mapReduce` and the Java-built `$function` run in one sandbox class
(`de.caluga.morphium.driver.inmem.JsSandbox`), shared by the embedded InMemoryDriver and
PoppyDB. Every command gets its own context from one lazy, shared polyglot engine; the
context is closed when the command ends and is never reused across commands. The script has
no host access: no Java classes, no file or network IO, no threads or processes, no
environment, no other languages, and `load`, `print`, `console`, `sleep`, `tojson` and
`hex_md5` (available on mongod) are absent; `NumberLong` is not shimmed. One `ObjectId`
shim is shared by mapReduce and `$where` (and `Expr.function` in the embedded driver):
`ObjectId()` creates a new id, `ObjectId(hex)` accepts exactly 24 hex characters
(case-insensitive, normalized to lowercase) and rejects anything else as a script error
(code 139, `invalid object id`). The object exposes `.str` (lowercase hex), `valueOf()`
(same string), `toString()` (`ObjectId("hex")`), `equals(other)` and is an
`instanceof ObjectId`; it converts back to a `MorphiumId`, like the wire driver.
Documents, keys, values and `$function` arguments are copied into JavaScript values
structurally and never pasted into source text, so document data cannot become code. Results
are converted back to BSON-compatible Java values: documents become `Map`, arrays become
`List`, numbers become `Integer`/`Long`/`Double` by range, and dates, ObjectId/MorphiumId and
patterns keep their BSON Java types (unlike the old JSON-based mapReduce, which returned
`Double` keys, JSON objects/arrays and hex/ISO strings and skipped values it could not
stringify). Unsupported values are refused (or, for a document field, passed as an opaque
placeholder so a `$where` over such a document still works).

**Conversion and mapReduce emit limits:** one converted value in either direction may take
up to 16 MB + 16 KB (16,793,600 bytes): strings count character length, numbers 8 bytes,
booleans 1, dates 8, ObjectId/MorphiumId 12, keys their length, and `byte[]`/binary its byte
length with no element limit. Arrays have no separate element limit; an array whose `length`
alone exceeds the remaining budget is refused before walking it. Nesting depth is 100.
Script calls may be nested 300 deep; a deeper recursion fails with code 139 ("script calls are nested deeper than 300"), and the engine's own helper calls count as well. mongod allows deeper recursion. The count lowers the risk that an endless recursion reaches the end of the Java stack, where an overflow inside the engine could block every later script of the process. It does not bound the stack: a recursion through generators (`yield*`) is not counted per level, a recursion through built-ins (`forEach`, `sort`, `JSON.stringify` with `toJSON`) uses more stack per call, and on threads with less than about 1 MB of stack the stack ends before the count.
`mapReduce` has no emit count cap; each emitted key/value obeys the single-value budget and
one run collects at most `--javascript-max-emit-bytes` (default 256 MB, 0 = unlimited).
Exceeding a limit fails with code 139, naming the exceeded limit, measured bytes, the option
when configurable, and the document `_id` when known. Host-side scans and conversion/emit
loops check the command deadline (source scanners every 1024 characters, conversions and
mapReduce loops on every element) and are also bounded by the byte budget and depth.

`$where` follows mongod: `this` and `obj` are the copied document, top-level fields are not
globals, function text, expression text, statements and `return` text are accepted, and a
truthy non-boolean result counts as true. A script error, syntax error or unknown name fails
with code 139 (the empty-collection compile syntax error is also 139 here; mongod answers
6108306 there). `$where` is allowed at the top level of a filter and inside `$and`/`$or`/`$nor`;
under a field, inside `$elemMatch`/`$not`, in aggregation `$match`/`$lookup`, validators,
partial index filters, `$pull`, `arrayFilters` and `$elemMatch` projections it is refused with
code 2. A failing `$where` in delete/update is reported in `writeErrors` with code 139.

The time limit is one setting for all server-side JavaScript, applied per command scope:
default 60000 ms (like mongod's `internalQueryJavaScriptFnTimeoutMillis`), 0 = no limit.
A busy loop and a recursive script are stopped by an execution listener plus a watchdog that
retries `Context.interrupt`; a command with `maxTimeMS` gets the smaller of the two limits.
Exceeding maxTimeMS fails with code 50, the configured script limit with code 11601. A
built-in that does not call back into JavaScript cannot be interrupted while it runs and may
run arbitrarily long: `Array.prototype.indexOf.call({length: 1e15}, 1)` blocks inside the
built-in, and `BigInt` `toString` of a huge value was measured at 2075 ms. The limit is not a
hard real-time bound; leave server-side JavaScript off if you
need one. A context that was interrupted or ran out of memory is discarded.

With server-side JavaScript switched off, `$where` fails with code 6108304 ("no
globalScriptEngine in $where parsing") and `mapReduce`/`$function` with code 31264 ("Cannot run
server-side javascript without the javascript engine enabled"), matching mongod started with
`--noscripting`. PoppyDB depends on GraalJS and its CLI jar contains it. If you exclude it, the
same codes come with a message that says the dependency is missing.

The sandbox captures the JavaScript intrinsics it uses once at context creation and uses
null-prototype property descriptors, so a script that overrides `Array.prototype.push`,
`WeakMap.prototype.get`, `Object.prototype.get`, `globalThis.eval` or `ObjectId` cannot break
the engine's own conversion/emit code. Later documents of the same command still see the
client's own built-in mutations (JavaScript shares globals within the command); another
command gets a fresh context and never sees them.

Memory is not bounded per script by GraalJS community (mongod has `jsHeapLimitMB`): the string
length limit of 16,793,600 chars is set and a memory-exhaustion error is answered with code 139, but
a script can still fill the heap; only the collected `emit()` data is additionally bounded by
`--javascript-max-emit-bytes` (default 256 MB). Switch it on
only where clients need it. Cold start of the engine and first
context is about 420-490 ms and is not warmed up at server start.

### SSL/TLS Configuration

PoppyDB supports SSL/TLS encrypted connections for secure communication.

**Quick Start with SSL:**

1. Generate a self-signed certificate:
```bash
keytool -genkeypair -alias morphium -keyalg RSA -keysize 2048 \
  -validity 365 -keystore server.jks -storepass changeit \
  -dname "CN=localhost"
```

2. Start the server with SSL enabled:
```bash
java -jar poppydb/target/poppydb-<version>-cli.jar -p 27018 \
  --ssl --sslKeystore server.jks --sslKeystorePassword changeit
```

3. Connect with mongosh:
```bash
# For self-signed certificates
mongosh "mongodb://localhost:27018" --tls --tlsAllowInvalidCertificates

# With proper certificate verification (export cert first)
keytool -exportcert -alias morphium -keystore server.jks \
  -storepass changeit -rfc -file server-cert.pem
mongosh "mongodb://localhost:27018" --tls --tlsCAFile server-cert.pem
```

**Programmatic SSL Configuration:**
```java
import de.caluga.poppydb.PoppyDB;
import de.caluga.morphium.driver.wire.SslHelper;

PoppyDB server = new PoppyDB(27018, "localhost", 100, 10);

// Load keystore and enable SSL
SSLContext sslContext = SslHelper.createServerSslContext(
    "server.jks", "changeit"
);
server.setSslContext(sslContext);
server.setSslEnabled(true);

server.start();
```

If SSL is enabled without a configured keystore or `SSLContext`, PoppyDB falls back to a
self-signed certificate generated by Netty's `SelfSignedCertificate`. That fallback runs
`$java.home/bin/keytool`. A JDK and a normal `jlink` image contain it; an image built with
`--strip-native-commands` (or with `keytool` removed) does not, and there the fallback fails
(the same as before).

### Authentication (`--auth`)

PoppyDB supports real SCRAM authentication (SCRAM-SHA-1 and SCRAM-SHA-256, RFC 5802/7677) with
users stored mongod-shaped in `admin.system.users`. Enforcement is **strictly opt-in**: without
`--auth` the server stays completely open (unchanged test/dev behavior). With `--auth`, a
connection may only run the handshake, SASL, `logout`, `ping` and `buildInfo` commands until it
completes a SCRAM exchange — everything else is rejected with code 13 `Unauthorized`.

**Quick Start with authentication:**

```bash
# There is no localhost exception - configure the initial admin user at startup:
java -jar poppydb-cli.jar -p 27018 \
  --auth --rootUser admin --rootPassword s3cr3t
```

```bash
# Unauthenticated access is rejected:
mongosh "mongodb://localhost:27018/test" --eval 'db.coll.find()'
# MongoServerError: command find requires authentication

# Standard clients authenticate as against real MongoDB:
mongosh "mongodb://admin:s3cr3t@localhost:27018/test?authSource=admin"

# Create additional users the normal way - roles are enforced, give the user the rights it needs:
mongosh "mongodb://admin:s3cr3t@localhost:27018/admin?authSource=admin" \
  --eval 'db.createUser({user: "app", pwd: "apppass", roles: [{role: "readWrite", db: "test"}]})'
```

Morphium clients simply set credentials as usual (`authDb`/user/password in the connection
settings) — the driver performs the SCRAM handshake automatically on connect.

**Combine with TLS** for encrypted, authenticated deployments:
```bash
java -jar poppydb-cli.jar -p 27018 --auth --rootUser admin --rootPassword s3cr3t \
  --ssl --sslKeystore server.jks --sslKeystorePassword changeit
```

**Programmatic configuration:**
```java
PoppyDB server = new PoppyDB(27018, "localhost", 100, 10);
server.setAuthRequired(true);
server.setRootUser("admin", "s3cr3t");   // created at startup if absent
server.start();
```

### Authorization

With `--auth` and the default `--authorization true`, every command is checked against the
roles stored on the user (`--authorization false` restores the 6.x behaviour, logs a warning
and is deprecated; it goes away in 7.1). Users with `roles: []` have no rights, as on mongod.
Before upgrading an existing `--auth` deployment, follow item 52 of the
**[migration guide](howtos/migration-v6-to-v7.md)** (list users, assign roles, upgrade).

Supported built-in roles: `read`, `readWrite`, `dbAdmin`, `userAdmin`, `dbOwner`,
`readAnyDatabase`, `readWriteAnyDatabase`, `dbAdminAnyDatabase`, `userAdminAnyDatabase`,
`clusterMonitor`, `clusterAdmin`, `root`. A role is `{role, db}` or a plain string (the user's
database). `AnyDatabase` roles, the cluster roles and `root` only count with `db: "admin"`.

- **Deny by default:** a command the command table does not cover is refused with code 13; a
  command nobody knows answers 59 `CommandNotFound` without being dispatched.
- **Data and namespaces:** `$lookup`, `$graphLookup`, `$unionWith`, `$out`, `$merge`,
  `renameCollection`, `bulkWrite`, `mapReduce` and `explain` are checked for every namespace they
  touch. `find`, `aggregate` and writes on `system.*` (including `admin.system.users`) are not
  covered by `read`, `readWrite` or the `AnyDatabase` roles - reading them needs `root`, writing
  them is refused for everyone but the cluster identity. Change streams on `admin` or the whole
  cluster are `root`-only, and every `getMore` of a change stream is checked again so a
  withdrawn role ends the stream.
- **No escalation:** granting a role needs `userAdmin` on the database of that role, so
  `userAdmin` on `db1` cannot create a `root`. `userAdmin` on `admin` can grant everything, as
  on mongod. `createUser`/`updateUser` with an unknown role answers 31 `RoleNotFound` (only to a
  caller allowed to manage users there; everybody else gets 13).
- **User commands:** `usersInfo` always allows a user to read their own entry; `showCredentials`
  needs `root`. A `userAdmin` may not change the password of or drop the configured root user or
  a user with a role on another database or on `admin` - only the cluster identity or `root` may.
  Database names in user commands and `saslStart` must not contain `.`, spaces, `/`, `\` or `$`.
- **Replies filtered:** `listDatabases` lists only databases the user can read (or all for a
  cluster role); `currentOp` and the `$currentOp` aggregation show only the caller's own
  operations without `clusterMonitor`. `killOp` needs `clusterAdmin`.
- **Cursors:** `getMore`, `killCursors` and `poppyCursorAlive` belong to the user who opened the
  cursor; `clusterAdmin`/root may act on any. The configured `--rootUser` on `admin` is the
  cluster identity and may do everything, whatever its stored roles say.
- **Startup warnings:** the server warns about users without an effective role, stored unknown
  roles and `--authorization false`. `getLog: "startupWarnings"` returns the same list.

### Custom roles

Custom roles live in `admin.system.roles` in mongod's shape (`{_id: "<db>.<role>", role, db,
privileges: [{resource, actions}], roles: [{role, db}]}`). A role on a database other than `admin`
may only name resources and inherited roles on its own database, and built-in role names are
reserved. Role documents are validated like user documents: database and role names follow the
user database rules (no `.`, space, `/`, `\`, `$`), the `_id` is unique, unknown fields or a
second field differing only in case are refused, and an inheritance cycle (also an indirect one
created through `updateRole`) is rejected. Resolution is depth-limited, so a cycle from an old
dump or a direct write cannot loop forever.

Supported commands: `createRole`, `updateRole`, `dropRole`, `rolesInfo`,
`grantRolesToUser`, `revokeRolesFromUser`. (`grantPrivilegesToRole`,
`revokePrivilegesFromRole`, `grantRolesToRole`, `revokeRolesFromRole` and
`dropAllRolesFromDatabase` are not implemented and answer 59; use `updateRole`.)
`createRole` requires `privileges` and `roles` (both may be empty). Unknown actions are an error
naming the action; unknown resources are `BadValue`; an existing role answers 51002; `updateRole`,
`dropRole` and `grantRolesToUser` on a missing role/user answer 31 `RoleNotFound` or 11
`UserNotFound`. `dropRole` removes the role from every user and every other role that inherits
it, even when the caller could not modify that user (it only takes rights away).
`rolesInfo` supports a name, `{role, db}`, a list, `1`, `showPrivileges` and `showBuiltinRoles`;
everybody may query roles they hold, all others need `userAdmin` (or `viewRole`) on that
database. `connectionStatus` lists inherited roles too.

**Actions.** A privilege is one of `{db, collection}` (empty `collection` means every normal
collection of the database; empty `db` means every database and counts like `anyResource`),
`{cluster: true}`, or `{anyResource: true}`. The accepted action names and the commands they
cover:

| Command / area | Actions |
|---|---|
| `find`, `count`, `distinct`, `listIndexes`, `collStats` | `find`, `listIndexes`, `collStats` |
| `listCollections`, `dbStats`, `dbHash` | `listCollections`, `dbStats`, `dbHash` |
| `insert`, `update`, `delete` | `insert`, `update` (plus `insert` with `upsert`), `remove` |
| `findAndModify` | `find` plus `update` or `remove` (plus `insert` with `upsert`) |
| `create`, `drop`, `createIndexes`, `dropIndexes` | `createCollection`, `dropCollection`, `createIndex`, `dropIndex` |
| `aggregate` | `find`; `$out` needs `insert`+`remove` on the target, `$merge` `insert`+`update`, sources (`$lookup`/`$graphLookup`/`$unionWith`) `find`; a change stream needs `changeStream`+`find` |
| `renameCollection` | `find`, `remove`, `dropCollection` on the source and `insert`, `createCollection` on the target, with `dropTarget` also `dropCollection` on it |
| `mapReduce` | `find` on the source; `insert`+`remove` for replace/coll, `insert`+`update` for merge/reduce |
| `bulkWrite` | judged operation by operation (`insert`, `update`, `remove`; an upsert needs `insert` too) |
| `registerMessagingCollection`, `unregisterMessagingSubscriber` | `insert` |
| `dropDatabase`, `validate` | `dropDatabase`, `validate` |
| `createUser`, `dropUser`, `usersInfo` | `createUser`, `dropUser`, `viewUser` |
| `updateUser` | `changePassword`/`changeCustomData` for pwd/customData, `grantRole` for roles |
| `createRole`, `updateRole`, `dropRole`, `rolesInfo` | `createRole`, `grantRole`/`createRole`, `dropRole`, `viewRole` |
| `grantRolesToUser`, `revokeRolesFromUser` | `grantRole`, `revokeRole` |
| `serverStatus`, `getLog`, `hostInfo`, `getParameter`, `currentOp`, `replSetGetStatus`, `replSetGetConfig`, `getMessagingStats`, `dumpStatus`, `getCmdLineOpts` | `serverStatus`, `getLog`, `hostInfo`, `getParameter`, `inprog`, `replSetGetStatus`, `replSetGetConfig` |
| `shutdown`, `dumpNow`, `setParameter`, `killOp`, `replSetStepDown`, `replSetFreeze`, `poppyAcceptPartialRestore` | `shutdown`, `setParameter`, `killop`, `replSetStateChange` |
| `listDatabases` | `listDatabases` |

A command is allowed when the built-in rules allow it **or** the custom privileges cover every
`(action, namespace)` it needs; per namespace the two combine (for example `$merge` from a
collection readable through a custom role into a database with `readWrite`). Built-in grants
inherited through custom roles count as built-in grants. **Never grantable by a custom role,
whatever it says (`anyResource` included):** `system.*` collections, `admin` change streams and
cluster-wide change streams, `dropDatabase` on `admin`, the commands between cluster members
and an aggregate with `poppyReplicationWatch`.

**No escalation.** Creating or changing a role needs `userAdmin` on its database (or
the `createRole`/`grantRole` action there), and additionally the caller must be allowed to hand
out everything the role contains: inherited roles by the `mayGrant` rule, privileges on a database
only with `userAdmin` on that database, `{cluster: true}` only with `userAdmin` on `admin`, and
`{anyResource: true}` or an empty `db` only as `root`/cluster identity. `grantRolesToUser`
follows `mayGrant` (which resolves custom roles, so a stored role on `db1` that reaches into
`db2` cannot be granted by a `db1` `userAdmin`), and `mayModifyExistingUser` applies to
`grantRolesToUser`/`revokeRolesFromUser` too, so the configured root user stays untouchable.
`updateRole`/`dropRole` on a role that contains more than the caller may hand out answer 13.
Role changes are read by all connections through the same at-most-1-second lookup as users, so
a changed or dropped role takes effect on open connections and ends an open change stream.

Roles replicate like users (`admin.system.roles` is part of the replicated admin system
collections, is cleared before a resync and included in dump/restore); role writes are refused
on a secondary with 10107. Create custom roles only when the whole replica set runs 7.0:
6.x members do not replicate `admin.system.roles`.

**Messaging example:** a role that may use only one queue's collections (`mmsg_<queue>`,
`mmsg_<queue>_lck`, `mmsg_<queue>_participants`) with `StandardMessaging`:

```javascript
use appdb
db.createRole({
  role: "queueOnly",
  privileges: [
    { resource: { db: "appdb", collection: "mmsg_myq" },              actions: ["find", "insert", "update", "remove", "changeStream", "createIndex"] },
    { resource: { db: "appdb", collection: "mmsg_myq_lck" },           actions: ["find", "insert", "update", "remove", "changeStream", "createIndex"] },
    { resource: { db: "appdb", collection: "mmsg_myq_participants" },  actions: ["find", "insert", "update", "remove", "changeStream", "createIndex"] }
  ],
  roles: []
})
db.grantRolesToUser("app", [{ role: "queueOnly", db: "appdb" }])
```

That role sends, receives and answers with the standard implementation. (`Morphium`'s connect
checks also call `listCollections`; without that action the client logs the denial and continues
- add `listCollections` on the database if you want a quiet client log.)

**Current limitations:**
- `grantPrivilegesToRole`, `revokePrivilegesFromRole`, `grantRolesToRole`,
  `revokeRolesFromRole` and `dropAllRolesFromDatabase` are not implemented; `updateRole`
  replaces privileges and inherited roles in one step.
- X.509 client-certificate authentication is not supported (fails honestly with code 18).
- Passwords travel SCRAM-hashed, never in the clear — but combine `--auth` with `--ssl` when
  crossing untrusted networks to also encrypt the data itself.

**User replication:** in a replica set, `admin.system.users` and `admin.system.roles` (and the
users-file version document in `admin.system.version`) are the replicated admin system
collections — users and custom roles created, updated or removed via the user/role commands reach
every member, and (like all writes) only the primary accepts these commands; a secondary answers
them with `NotWritablePrimary`. This means logins survive failover: a user created before a leadership
change can still authenticate against the new primary and against every secondary, and a dump
taken on any member — including a priority-0 backup node that never leads — contains the users,
not just the data. Before this change users were node-local, so a backup-node dump silently
omitted them. Two windows are worth knowing about: during a full resync a node's local user set
is briefly empty until the snapshot lands, so SCRAM logins against that node fail in that window
(unsurprising, since the node isn't caught up yet anyway); and right after a failover there is a
brief window before the new primary has (re-)created the root user, during which root logins may
transiently fail until that completes.

For provisioning more than the one initial admin user declaratively, see
[Bootstrapping users (`--users-file`)](#bootstrapping-users-users-file) below — a JSON file of
users applied the same idempotent, primary-only, replication-riding way `--rootUser` is.

**SSL with Docker:**
```dockerfile
FROM openjdk:21-slim
WORKDIR /app

COPY poppydb/target/poppydb-<version>-cli.jar /app/poppydb.jar
COPY server.jks /app/server.jks

EXPOSE 27018

CMD ["java", "-jar", "/app/poppydb.jar", \
     "--port", "27018", "--host", "0.0.0.0", \
     "--ssl", "--sslKeystore", "/app/server.jks", \
     "--sslKeystorePassword", "changeit"]
```

### Bootstrapping users (`--users-file`)

`--rootUser`/`--rootPassword` provision exactly one admin user. For production ("IaC")
provisioning of the application's actual user set, point `--users-file <path>` (config key
`users-file`) at a JSON file and PoppyDB applies it as an idempotent upsert every time a node
becomes primary — no manual `createUser` shell commands, no drift between environments.

**File format** — either a bare JSON array (unversioned), or an object wrapping it with a
`version` and an optional `customRoles` array:

```json
{ "version": 3,
  "customRoles": [
    { "role": "readC", "db": "mydb",
      "privileges": [{ "resource": { "db": "mydb", "collection": "c" }, "actions": ["find"] }],
      "roles": [] }
  ],
  "users": [
    { "user": "app",     "db": "mydb",  "pwd": "s3cret",
      "roles": [{ "role": "readWrite", "db": "mydb" }] },
    { "user": "svc",     "db": "mydb",  "pwd": "...",
      "roles": [{ "role": "readC", "db": "mydb" }] },
    { "user": "monitor", "pwd": "...", "roles": [{ "role": "clusterMonitor", "db": "admin" }] }
  ] }
```

`customRoles` entries are `{role, db, privileges, roles}` (`db` defaults to `"admin"`) and are
validated and applied like `createRole`/`updateRole` **before** the users, under the same
`version` gate. Per user entry: `user` and `pwd` are required non-empty strings; `db` defaults to
`"admin"`; `roles` is a list of built-in roles, roles from `customRoles` or roles that already
exist on the server (mongod-shaped `{role, db}` or a plain role name for the entry's db) and is
enforced like roles from `createUser` (see [Authorization](#authorization)); a user without roles
has no rights. A role that is neither built-in nor defined in `customRoles` is a **warning** at
load time and in `--check-config` (it may exist on the server) and fails that entry when the file
is applied with 31 `RoleNotFound`. Database and role names containing `.`, spaces, `/`, `\` or
`$` are a startup error, and the startup warning names users without an effective role. `mechanisms` is optional. Any unknown field in an entry, or at the top level, is a hard
error naming the field (and the entry index) instead of being silently ignored. Two entries
naming the same `(user, db)` pair are a hard error too — mongod identifies a user by that pair,
so both would apply to the same principal; without this check the file loaded silently with the
later entry's password/roles winning, no diagnostic at all. `version`, if present, must be a
positive integer - raise it whenever you change roles in the file, otherwise an existing
version gate skips the apply.

```bash
java -jar poppydb-cli.jar --auth --rootUser admin --rootPassword s3cr3t \
  --users-file /etc/poppydb/users.json
```

**Applied by the primary only, at the same point `--rootUser` is:**

- Non-replicated / static-mode primary: once, right after startup (a failure here is fatal —
  it aborts startup, same as any other broken config, so a bad file is caught immediately
  instead of silently leaving users unprovisioned).
- Election-mode replica set: every time this node's leadership hook runs, right after
  `ensureRootUser` — i.e. on every election, not just the first one. This is intentionally
  idempotent: `createUser` on a name that already exists falls back to `updateUser` (password
  and roles from the file replace the stored state; `mechanisms`, when listed in the file,
  replaces the stored set too — but when the file entry OMITS `mechanisms`, an existing user
  keeps whatever mechanism set they already have, mongod's `updateUser` semantics. A user first
  provisioned with `mechanisms: ["SCRAM-SHA-256"]` therefore stays SHA-256-only even if a later
  file version drops the key; to get back to the default pair, list both mechanisms explicitly),
  so repeated leadership changes (flapping, priority takeover) just re-apply harmlessly. A failure here can only be **logged**
  (`ERROR`) — a running server cannot abort mid-failover, so the node keeps serving with
  whatever user state it already had.
- A static-mode **secondary** never applies the file locally, even if `--users-file` is
  configured on it too (PoppyDB logs an INFO line noting that it is ignored there) — it receives
  the result purely through the normal `admin.system.users` replication that already carries
  `createUser`/`updateUser` writes (see [User replication](#authentication-auth) above). The
  file is only ignored for *application* on such a node — it is still parsed and validated at
  startup like everywhere else, so a syntactically broken file fails that node's startup too
  (fail-fast by design, not a live-apply attempt).

**Deploy the identical file to every node.** The version gate below is what makes that safe even
across a failback to a node that still has an older copy on disk.

**Version gate — protects against rollback after a failback:** an unversioned file always
applies in full on every leadership change. A versioned file only applies if the file's
`version` is **greater than** the last version this cluster actually applied — that applied
state is itself a small document, `admin.system.version { _id: "poppydb.usersFile",
appliedVersion: N }`, and it replicates exactly like the users themselves (same collection-scope
rule as `admin.system.users`). Concretely: node A applies version 3 and becomes primary; a
network partition later promotes node B, which still has version 2 of the file on local disk —
B's apply is skipped (`appliedVersion 3 >= file version 2`, logged at INFO) instead of rolling
passwords back to the older file's contents. Re-applying the *same* version is likewise a no-op;
only a strictly higher version triggers a new apply. Known exception: the gate reads the
replicated meta document, so a node elected primary while still mid-resync — after its local
`admin.system.version` has been cleared for the resync but before the primary's snapshot has
landed — sees no meta document and re-applies its own file regardless of version. This is
possible when such a node wins the election in the first place. Since 6.3.2 that is much
harder: log-recency voting, PreVote and candidacy restraint (see [Replica Set
Behavior](#replica-set-behavior) above) keep a mid-resync node with an empty local
log out of elections rather than treating it as equally electable. The window is not provably
gone in every interleaving, so the caveat stays documented - but it is no longer the wide-open
door it was when the log check had no effect at all.

**Rotation flow:** edit the file (bump `version`), roll out the new file to every node, then
rolling-restart (or just let the next election re-run the leadership hook, in election mode).
Logins flip cluster-wide the moment a primary holding the new file applies it — there is no
per-node lag beyond ordinary replication.

**Programmatic configuration** (mirrors `setRootUser`):
```java
import de.caluga.poppydb.PoppyDB;
import de.caluga.poppydb.config.UsersFileLoader;

PoppyDB server = new PoppyDB(27018, "localhost", 100, 10);
server.setBootstrapUsers(UsersFileLoader.load("/etc/poppydb/users.json"));
server.start();
```

**Out of scope (by design):** the file has no reconciliation-delete — it only ever adds/updates,
so removing a user or role means an explicit `dropUser`/`dropRole` command against the primary
(which replicates like any other user/role write; merely deleting the entry from the file does
NOT remove it); no environment-variable substitution inside the file; and no file-watching — a
changed file only takes effect on the next apply (restart, or the next leadership change in
election mode), never live.

### Constructor Options

```java
// Full constructor
PoppyDB server = new PoppyDB(
    int port,           // Server port
    String host,        // Bind address
    int maxThreads,     // Maximum threads
    int minThreads      // Minimum threads
);

// Default constructor (port 17017, localhost, 100/10 threads)
PoppyDB server = new PoppyDB();
```

### Wire compression

`--compressor` names the one compressor PoppyDB agrees to:

- The `hello` answer lists it if the client offered it; with `none` it lists nothing.
- A reply is compressed only if the request came compressed with that compressor (never the replies to `hello`, the authentication commands, `createUser`,
  `updateUser`), and only up to 48 MB; larger replies go as they are.
- PoppyDB **reads** every compressor it knows (snappy, zlib, zstd) whatever the setting, because Morphium 6.x clients compress without asking. A compressed message
  has to unpack to exactly the size it declares, at most 48 MB.
- The members of a replica set compress their replication traffic with their own setting.

```bash
java -jar poppydb-cli.jar --compressor zstd
```

```python
client = MongoClient('mongodb://localhost:17017/?compressors=zstd')
```

## Connecting Clients

### Capabilities document and driver settings

The `hello` reply carries a `poppyCapabilities` document describing what PoppyDB honestly
supports, so clients and tooling can adapt instead of discovering gaps at runtime:

```json
"poppyCapabilities": {
  "version": 1,
  "retryableWrites": "primary-only",
  "journal": false,
  "durability": "snapshot",
  "readConcern": "local",
  "transactions": "partial",
  "processId": "0b8f0c0e-6a1d-4a43-9d55-2f8a3c1e7b10",
  "textSearch": "simplified"
}
```

`processId` is random per server process and constant for its life. The result ledger of retryable
writes lives in that process, so a client repeats a write only on a connection that reports the
same `processId` as the one of the first send. `"retryableWrites": "primary-only"` does not cover
`bulkWrite`: it is not deduplicated.

Practical consequences for non-Morphium drivers:

- **Retryable writes work on one node.** PoppyDB advertises a replica set and logical sessions,
  so modern drivers enable retryable writes by default. A write with `lsid` and `txnNumber`
  (`insert`, `update` and `delete` of single documents, `findAndModify`; acknowledged, outside
  of a transaction) is executed once: a repetition of the same `(lsid, txnNumber)` gets the reply
  of the first execution, also on another connection, and then waits for its own write concern.
  A repetition that arrives while the first execution still runs waits for it (24 `LockTimeout`
  after 30 seconds); later commands of its connection wait behind it. `bulkWrite` is **not**
  deduplicated: a repeated `bulkWrite` runs again.
- **A repetition can be refused with 217 (`IncompleteTransactionHistory`).** It is then not
  executed, and whether the first execution holds is for the client to find out. This happens if
  the execution ended in a failure that does not tell what it changed, if the stored reply was
  dropped to keep the ledger within its bound (64 MB of stored replies, estimated), or if the
  write was applied under an earlier leadership of the node or before a re-sync emptied its store.
- **The ledger is per process and not replicated** (`"retryableWrites": "primary-only"`): a retry
  that reaches another node after a failover, or a restarted node, is executed there again. A
  client that cannot live with that compares `processId` or sets `retryWrites=false`. The ledger
  keeps the latest number of a session (a lower one is refused with 225) and forgets a session
  after 30 minutes without use. It keeps at most 10000 sessions and forgets the least recently
  used one beyond that: a repetition of a forgotten session's write runs again. A session whose
  write is still running is never forgotten.
- **`j: true` write concerns fail honestly** with `writeConcernError` code 2 (`BadValue`),
  like mongod running without journaling: PoppyDB persists via periodic snapshots, there is
  no journal to wait for. The write itself is still executed. Morphium's own client does not
  send the flag: an entity annotated `@WriteSafety(waitForJournalCommit = true)` (e.g.
  `MsgLock`, the lock of an exclusive message) gets its write concern without `j`, with one
  warning per `Morphium` instance (MOR-111). The `j: true` that
  `@WriteSafety(level = WAIT_FOR_ALL_SLAVES)` implies on a MongoDB replica set (MOR-202) is never
  added for PoppyDB in the first place, so there is nothing to drop and nothing to warn about. For exactly-once messaging that is acceptable:
  a lock is a lease with a TTL and its correctness does not depend on a journal. A crash
  before the next snapshot can still lose the lock document, and with it the
  "already processed" bookkeeping of that window - the reason a phase that checks exactly-once
  messaging belongs on a real MongoDB. Only the `@WriteSafety` path is covered: a write concern you
  build yourself (`WriteConcern.getWc(w, true, timeout)`) is sent as given, so `j:true` still fails
  a delete or update with `WriteConcernNotSatisfiedException`.
- **Reads on a secondary require an explicit read preference.** MongoDB's default read
  preference is `primary`, so a read without `$readPreference` is rejected on a secondary
  with `NotPrimaryNoSecondaryOk` (13435) — the same way mongod treats a direct secondary
  connection without `secondaryOk`. Morphium's own driver always sends a read preference
  (default `primaryPreferred`) and is unaffected.
- **A secondary refuses everything that changes data** with `NotWritablePrimary` (10107), whatever
  the read preference says: the write commands, `collMod` and an aggregation with `$out` or
  `$merge` at any position of the pipeline. Morphium sends such an aggregation to the primary, with the write
  concern of the target class: PoppyDB waits for it as for any other write. On a single node `w` above 1 is
  answered with a plain `ok:1`, where mongod reports `writeConcernError` 100.

### Java (Morphium)

```java
MorphiumConfig cfg = new MorphiumConfig();
cfg.connectionSettings().setDatabase("mydb");
cfg.clusterSettings().addHostToSeed("localhost", 27017);
cfg.driverSettings()
   .setDriverName("SingleMongoConnectDriver");

Morphium morphium = new Morphium(cfg);
```

### Python (PyMongo)

```python
from pymongo import MongoClient

client = MongoClient('mongodb://localhost:27017/')
db = client.mydb
collection = db.users

# Works like regular MongoDB!
collection.insert_one({'name': 'Alice', 'age': 30})
user = collection.find_one({'name': 'Alice'})
print(user)
```

### Node.js (mongodb driver)

```javascript
const { MongoClient } = require('mongodb');

async function main() {
    const client = new MongoClient('mongodb://localhost:27017');
    await client.connect();

    const db = client.db('mydb');
    const collection = db.collection('users');

    await collection.insertOne({ name: 'Bob', age: 25 });
    const user = await collection.findOne({ name: 'Bob' });
    console.log(user);
}

main();
```

### Go (mongo-driver)

```go
package main

import (
    "context"
    "go.mongodb.org/mongo-driver/bson"
    "go.mongodb.org/mongo-driver/mongo"
    "go.mongodb.org/mongo-driver/mongo/options"
)

func main() {
    client, _ := mongo.Connect(
        context.TODO(),
        options.Client().ApplyURI("mongodb://localhost:27017"),
    )

    collection := client.Database("mydb").Collection("users")
    collection.InsertOne(context.TODO(), bson.D{{"name", "Charlie"}})
}
```

### MongoDB Shell

```bash
mongosh mongodb://localhost:27017/mydb

# Test it
> db.users.insertOne({name: "Alice", age: 30})
> db.users.find()
```

## Use Cases

### 1. CI/CD Pipelines

```yaml
# .github/workflows/test.yml
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3

      - name: Build Morphium
        run: mvn clean package -pl poppydb -am -Dmaven.test.skip=true

      - name: Start PoppyDB
        run: |
          java -jar poppydb/target/poppydb-<version>-cli.jar \
               --port 27017 --host 0.0.0.0 &
          sleep 2

      - name: Run Integration Tests
        run: npm test
        env:
          MONGO_URL: mongodb://localhost:27017
```

### 2. Integration Testing (Multi-Language)

```java
@BeforeAll
static void startServer() throws Exception {
    server = new PoppyDB(27017, "0.0.0.0", 100, 10);
    server.start();
    Thread.sleep(500); // Wait for server to be ready
}

@Test
void testCrossLanguageCompatibility() throws Exception {
    // Insert from Java
    MorphiumConfig cfg = new MorphiumConfig();
    cfg.connectionSettings().setDatabase("test");
    cfg.clusterSettings().addHostToSeed("localhost", 27017);
    cfg.driverSettings().setDriverName("SingleMongoConnectDriver");

    Morphium morphium = new Morphium(cfg);
    MyEntity entity = new MyEntity();
    entity.setName("test-entity");
    morphium.store(entity);
    morphium.close();

    // Verify from Python script
    ProcessBuilder pb = new ProcessBuilder("python3", "test_read.py");
    pb.environment().put("MONGO_URL", "mongodb://localhost:27017/test");
    Process p = pb.start();
    assertEquals(0, p.waitFor());
}

@AfterAll
static void stopServer() {
    server.terminate();
}
```

### 3. Microservices Development

```bash
# Terminal 1: Start PoppyDB
java -jar poppydb/target/poppydb-<version>-cli.jar --port 27017

# Terminal 2: Start Node.js service
MONGO_URL=mongodb://localhost:27017 npm start

# Terminal 3: Start Python service
MONGO_URL=mongodb://localhost:27017 python app.py

# Terminal 4: Start Java service
MONGO_URL=mongodb://localhost:27017 ./gradlew run
```

### 4. Docker Deployment

**Dockerfile:**
```dockerfile
FROM openjdk:21-slim
WORKDIR /app

# Copy the executable server JAR
COPY poppydb/target/poppydb-<version>-cli.jar /app/poppydb.jar

EXPOSE 27017

CMD ["java", "-jar", "/app/poppydb.jar", \
     "--port", "27017", "--host", "0.0.0.0"]
```

**Docker Compose:**
```yaml
version: '3.8'

services:
  morphium-db:
    build:
      context: .
      dockerfile: Dockerfile
    ports:
      - "27017:27017"

  app:
    image: myapp:latest
    depends_on:
      - morphium-db
    environment:
      - MONGO_URL=mongodb://morphium-db:27017/appdb
```

**Build and Run:**
```bash
docker build -t poppydb .
docker run -p 27017:27017 poppydb

# Or use docker-compose
docker-compose up
```

**Alternative: mounted configuration file instead of CLI flags.** For anything beyond a couple
of flags, a mounted [config file](#configuration-file) reads more clearly than a long `CMD` line
and lets ops change settings without rebuilding the image:

```dockerfile
FROM openjdk:21-slim
WORKDIR /app

COPY poppydb/target/poppydb-<version>-cli.jar /app/poppydb.jar

EXPOSE 27017

# No CLI flags at all - everything comes from the mounted file. --cfg also works with
# --no-config if you want to rule out any other config file location entirely.
CMD ["java", "-jar", "/app/poppydb.jar", "--cfg", "/etc/poppydb/config"]
```

```bash
docker run -p 27017:27017 -v "$PWD/poppydb.conf:/etc/poppydb/config:ro" poppydb
```

Secrets referenced via the `*-file` indirection (`root-password-file`,
`ssl-keystore-password-file`) can be mounted from a Docker/Swarm `secret` file separately from the
rest of the config, keeping them out of the image and out of `docker inspect` environment output.

### 5. Message Broker for Short-Lived Messages (production)

Morphium messaging runs natively against PoppyDB: TTL-based messages, exclusive locks,
answer semantics, and event-driven delivery via change streams. For **ephemeral messages**
— events, cache invalidation, job triggers with sender-side retry — a 3-node replica set
is a lightweight broker: node failures are covered by replication and Raft failover, and
the [memory watermark](#memory-watermark) turns overload into retryable backpressure
instead of an OOM.

**Know the loss model:** there is no write-ahead log. A cluster-wide outage loses all
messages since the last snapshot (if any). Use it where in-flight loss is acceptable and
senders can retry — not for guaranteed delivery.

### 6. Cache / Session Storage (production)

Cache semantics tolerate total loss by definition, which makes PoppyDB a candidate for
memcached/Redis-style roles with two twists neither offers out of the box:

- **Wire compatibility**: every language with a MongoDB driver is a client — no extra
  protocol or library.
- **Push invalidation**: change streams are built-in pub/sub — cache entries invalidate
  by event instead of polling.

Session storage is the textbook case: a TTL index on the last-access field expires
sessions automatically, replica-set failover keeps sessions alive across node restarts
(more than memcached offers), and off-the-shelf MongoDB session backends (e.g. Spring
Session) work unchanged. `$inc` + TTL also cover rate limiting and counters; tiny
config/feature-flag collections get instant propagation via change streams.

For all production use: enable [`--auth`](#authentication-auth), give every application user
only the [roles](#authorization) it needs, size the heap deliberately, monitor
`db.serverStatus().memoryWatermark` and `db.stats()`, and read the loss model above.

## Performance

| Metric | PoppyDB | MongoDB |
|--------|---------------|---------|
| Startup Time | ~100-500ms | ~2-5 seconds |
| Memory (baseline) | ~50-100MB | ~500MB-1GB |
| Inserts/sec | ~50,000 | Varies |
| Queries/sec | ~100,000 | Varies |
| Updates/sec | ~40,000 | Varies |
| Latency (localhost) | 1-5ms | 1-10ms |

### Messaging Round-Trip Latency (measured)

Measured with [morpheus](https://github.com/sboesebeck/morpheus), the CLI tool for
morphium-driven projects: its latency harness sends morphium messages ping-pong style and
records the full round trip (send → receive → answer → answer received). Setup: dedicated
run on a single MacBook Pro, **both** systems as a 3-node replica set, identical morphium
messaging code on both sides.

| Metric (ms) | PoppyDB (3-node RS) | MongoDB (3-node RS) | Factor |
|---|---|---|---|
| avg round trip | 2.64 | 59.5 | ~22x |
| p50 | 2.43 | 59.1 | ~24x |
| p90 | 3.31 | 70.0 | ~21x |
| p99 | 6.70 | 79.8 | ~12x |
| min | 1.31 | 34.8 | ~26x |
| jitter | 0.66 | 6.48 | ~10x |
| message loss | 0% | 0% | — |

**Why the gap is structural, not tuning:** MongoDB change streams only emit
majority-committed events, so every messaging hop pays replication plus journal-commit
latency — that is MongoDB's ~35ms latency *floor* in this setup, and it buys durability.
PoppyDB's change streams emit directly from memory and pay nothing, because there is
nothing to persist — the same trade-off described in the
[use cases](#5-message-broker-for-short-lived-messages-production): you get the latency
because you accepted the loss model. Numbers vary with hardware; re-run the harness on
your target machine for real figures.

## Monitoring

### Built-in Status Monitoring

**All Morphium messaging instances automatically include status monitoring** via the `morphium_status` topic. This works with PoppyDB and any Morphium messaging setup.

Quick example:
```java
MorphiumMessaging sender = morphium.createMessaging();
sender.start();

// Query all instances for status
List<Msg> responses = sender.sendAndAwaitAnswers(
    new Msg(sender.getStatusInfoListenerName(), "status", "ALL"),
    5,      // Wait for up to 5 responses
    2000    // 2 second timeout
);

// Process JVM, messaging, and driver metrics
for (Msg response : responses) {
    Map<String, Object> stats = response.getMapValue();
    System.out.println("Instance: " + response.getSender());
    System.out.println("  Heap Used: " + stats.get("jvm.heap.used"));
    System.out.println("  Messages Processing: " + stats.get("messaging.processing"));
}
```

**For complete documentation on status monitoring**, including:
- All available metrics (JVM, messaging, driver)
- Query levels (PING, MESSAGING_ONLY, MORPHIUM_ONLY, ALL)
- Cross-language monitoring (Python, Node.js, etc.)
- Health checks and periodic monitoring
- Enable/disable controls

See the **[Messaging - Built-in Status Monitoring](./messaging.md#built-in-status-monitoring)** section.

### Connection Count

```java
PoppyDB server = new PoppyDB(27017, "localhost", 100, 10);
server.start();

// Get active connections
int connections = server.getConnectionCount();
System.out.println("Active connections: " + connections);
```

### Logging

The server CLI jar ships its own Logback configuration: root level `INFO`, Netty at `WARN`,
console output. Verbosity can be raised or lowered at startup — the three overrides, in
increasing order of control:

```bash
# CLI option (recommended)
java -jar poppydb-cli.jar --port 27017 --log-level DEBUG

# System property (read by the bundled logback.xml)
java -Dpoppydb.log.level=DEBUG -jar poppydb-cli.jar --port 27017

# Full control: replace the bundled configuration entirely
java -Dlogback.configurationFile=/path/to/my-logback.xml \
     -jar poppydb-cli.jar --port 27017
```

`--log-level` accepts `ERROR`, `WARN`, `INFO`, `DEBUG` and `TRACE`. Both the CLI option and
the system property change the root logger only — Netty stays at `WARN` either way; to see
Netty internals, replace the configuration via `-Dlogback.configurationFile`.

## Supported Admin Commands

PoppyDB implements the following MongoDB admin commands:

| Command | Description |
|---------|-------------|
| `ping` | Basic connectivity test |
| `hello` / `isMaster` / `ismaster` | Server status and topology information |
| `listDatabases` | List all databases with sizes |
| `buildInfo` | Server version information |
| `getCmdLineOpts` | Command line options |
| `getParameter` / `setParameter` | `featureCompatibilityVersion` and `logLevel`; `setParameter: {logLevel: N}` (0-5, mongod verbosity) moves the root logger at runtime (0 = INFO, 1-2 = DEBUG, 3+ = TRACE) - raise a node to DEBUG without a restart. Logback has fewer levels, so the effective value is quantized to 0, 1 or 3 and that is what `getParameter` reads back (2 -> 1, 4/5 -> 3) |
| `getLog` | `"global"` answers the last 1024 log lines from an in-memory ring buffer (`totalLinesWritten`, `log`), `"startupWarnings"` the real ones (no `--auth`, no `--dump-dir`, memory watermarks off), `"*"` lists the names |
| `shutdown` | Stops this node: a primary hands over first unless `force: true` (see [Handover](#handover-before-a-primary-stops-or-steps-down); `timeoutSecs` limits the catch-up, default 15, capped at 60; re-election is refused for 60s), the reply goes out, then `PoppyDB.shutdown()` runs (final dump included) on its own thread. Works on a RECOVERING node. Requires an authenticated connection under `--auth` - auth is binary here, so **any** authenticated user can stop the node |
| `listCommands` | Names of every command this server answers - and only those; `shutdown` is listed only where it works, explicitly refused commands are not listed |
| `currentOp` / `$currentOp` stage | Live operations from the server's op registry — `db.currentOp()` works, including `$match` filters |
| `killOp` | Marks an op kill-pending; best-effort thread interrupt (never a Netty event loop — cooperative like mongod) |
| `serverStatus` | Includes real client connection gauges (`connections.current`/`totalCreated` from the Netty channel group, `members`/`rejected` - see [Connection limit](#connection-limit)) and the change stream counters `changeStreams.registrations` / `resumeRegistrations` (lifetime totals of registrations that reached this node, served or refused) / `open` (#380) |
| `dbStats` / `collStats` | Real BSON data sizes, estimated index sizes |
| `hostInfo` | Host basics (hostname, cores, memory, OS, JVM) |
| `connectionStatus` | Authenticated user of this connection (empty without `--auth`) |
| `whatsmyuri` | Client address as the server sees it |
| `replSetGetStatus` / `replSetGetConfig` | `rs.status()` and `rs.conf()` (config reconstructed from seeds and priorities) |
| `dbHash` | MD5 per collection + combined hash in canonical document order — compare replica-set members with one command, works on secondaries |
| `validate` | Real data↔index consistency check against the collection's index store (stale/missing index entries, keysPerIndex) |
| `replSetStepDown` | Step down from primary (for replica sets), with a [handover](#handover-before-a-primary-stops-or-steps-down); `secondaryCatchUpPeriodSecs` defaults to 10, 0 = do not wait, capped at 60 |
| `poppyAcceptPartialRestore` | Lift the partial-restore candidacy guard on this node so it may become primary with its incomplete data (#391); answers `lifted` and the failed dump file names. Normally not needed: when every node lost the same dump files the highest-priority node lifts its guard by itself |
| `startSession` / `endSessions` / `refreshSessions` | Session management |
| `getMore` | Cursor iteration for both regular queries and change streams |
| `dumpNow` / `dumpStatus` | On-demand dump and persistence info (see [Persistence](#persistence-periodic-snapshots)); both work on a RECOVERING node |

Commands every mongod has and PoppyDB deliberately does not - `logRotate` (rotation is Logback's or
logrotate's job), `fsync`, `compact`, `profile`, `connPoolStats`, `replSetReconfig`, `top` - are
refused explicitly with `CommandNotSupported` (115) and the reason, instead of falling into the
generic path and answering whatever it happens to make of them.

**Embedders, note:** the `getLog` ring buffer is a Logback appender attached to the **root logger
of the whole JVM** (once, shared by every PoppyDB instance in it), and `setParameter: {logLevel: N}`
changes the root logger's level for the whole process - every library logging through SLF4J in
that JVM is affected. Neither is undone by `PoppyDB.shutdown()`.

### Standalone Server Behavior

When running PoppyDB as a standalone server (without replica set configuration):

- The server always reports itself as primary (`isWritablePrimary: true`)
- `replSetStepDown` commands are acknowledged but the server immediately becomes primary again
- This ensures compatibility with clients and tests that issue replica set commands

### StepDown / Failover Behavior (Replica Set)

PoppyDB uses **Raft-based leader election**, which behaves differently from MongoDB:

| Behavior | MongoDB | PoppyDB |
|----------|---------|---------|
| StepDown | Old primary steps down, may become primary again after `timeToStepDown` | Old primary steps down, may reclaim leadership via priority takeover |
| New leader | Elected via priority/oplog, often original wins re-election | Elected via Raft, highest priority wins |
| Step-back | Common (original typically returns as primary) | Yes, if the original node has a higher priority (since 6.3) |
| Election time | ~2-10 seconds | ~2-5 seconds |

**Impact on tests/applications:** the original primary only returns if it was configured with a *higher priority* than the node that took over. In a cluster where all nodes share the default priority (50), the new leader keeps leadership — do not wait for a specific node to become primary, verify that *any* node did.

#### Handover before a primary stops or steps down

`PoppyDB.shutdown()` (SIGTERM), the `shutdown` command and `replSetStepDown` on the primary of an elected set with more than one member do this:

1. Commands that change data, transaction statements that write and commits are held back, in the order of their connection. Reads, `hello`, heartbeats and replication go on, the node still reports itself primary.
2. The node waits for its secondaries to acknowledge everything written so far. The wait ends when all have it, 1 s after a majority has it, when no member that is behind has advanced for 2 s, or after the time limit: 5 s on shutdown (system property `morphiumserver.shutdownCatchUpTimeoutMs`, `ElectionConfig.setShutdownCatchUpTimeoutMs`), `secondaryCatchUpPeriodSecs` for `replSetStepDown`, `timeoutSecs` for the `shutdown` command. Members the primary cannot reach are not waited for.
3. The node steps down and answers the held commands with `NotWritablePrimary` (10107), in a transaction with the label `TransientTransactionError`. None of them has been executed, so clients repeat them on the new primary.

If the wait does not finish, the node logs a WARN with the sequence of every member and steps down anyway: writes a lagging member did not get can then be lost if that member becomes primary. A write that waits for more members than have caught up ends with `PrimarySteppedDown` (189). If the step-down does not take place and the node stays primary, the held commands are executed (during a shutdown they are refused). `force: true` on the `shutdown` command skips the handover. A single node, a static set and a secondary stop as before.

On shutdown the node closes the connections with change streams of clients before it writes the final dump and takes no new ones, so they go on at the new primary at once.

A write is held back for at most the time of the wait. On shutdown that time comes on top of the final dump, so give the supervisor (`TimeoutStopSec`, `docker stop -t`) enough of it.

#### Priority Takeover

The priority takeover does not use the handover: it only happens once the peer with the higher priority has caught up.

A leader periodically checks whether a peer with higher priority is available. It hands leadership over once that peer

- answers the leader's heartbeats (it is online and reachable), and
- has acknowledged everything the leader replicated during its term (it is caught up, see `priorityTakeoverMaxLag`).

The yielding leader then refuses re-election for `priorityTakeoverStepDownSecs`, so the higher-priority node — which uses a shorter, priority-adjusted election timeout — wins the resulting election.

| `ElectionConfig` setting | System property | Default | Meaning |
|--------------------------|-----------------|---------|---------|
| `priorityTakeoverEnabled` | `morphiumserver.priorityTakeoverEnabled` | `true` | Enable voluntary step-down to a higher-priority peer |
| `priorityTakeoverCheckIntervalMs` | `morphiumserver.priorityTakeoverCheckIntervalMs` | `2000` | How often the leader looks for a successor |
| `priorityTakeoverMinStabilityMs` | `morphiumserver.priorityTakeoverMinStabilityMs` | `30000` | How long a node must have been leader before it may yield (anti-flapping) |
| `priorityTakeoverMaxLag` | `morphiumserver.priorityTakeoverMaxLag` | `0` | Change stream events the successor may still lag behind |
| `priorityTakeoverStepDownSecs` | `morphiumserver.priorityTakeoverStepDownSecs` | `10` | How long the yielding leader refuses re-election |

Set `priorityTakeoverEnabled` to `false` to keep the pre-6.3 behavior, where a failover is permanent.

### Change Stream Support

PoppyDB fully supports change streams for real-time notifications:

- **Collection-level watches**: Watch changes on a specific collection
- **Database-level watches**: Watch all collections in a database
- **Cluster-level watches**: Watch all databases
- **Resume tokens**: Resume a change stream from a token after reconnection (since v6.2.2)
- **Tailable cursors**: Capped collection tailable cursors with proper `maxTimeMS` polling (since v6.2.2)

Example with mongosh:
```javascript
// Watch a collection
db.users.watch().on('change', console.log);

// Watch entire database
db.watch().on('change', console.log);
```

## Limitations

### Data Persistence
- ✅ **Periodic Snapshots** - Dump/restore to disk (since v6.1.0)
- ❌ **No Write-Ahead Log** - No per-write durability. A replica set (see Scalability
  below) tolerates a single node's crash without data loss via failover and replication;
  only a simultaneous outage of *every* node loses data written since the last snapshot.
- 💡 **Tip** - For data that matters, run a replica set rather than a single node, and use
  short dump intervals

### Scalability
- ❌ **No Sharding** - Single instance only
- ✅ **Replica Sets** - Supported with Raft-based leader election (since v6.2.0)
- ❌ **Memory Bound** - Dataset limited by available RAM

### Features
- ✅ **Server-side Cursors** - Batched find queries with `batchSize` and `getMore` (since v6.2.2)
- ✅ **Tailable Cursors** - Capped collection tailable cursors with `maxTimeMS` polling (since v6.2.2)
- ✅ **Change Stream Resume** - Resume-after token support for reliable event delivery (since v6.2.2)
- ❌ **GridFS** - No file storage
- ❌ **Full-Text Search** - Limited $text support
- ❌ **Advanced Geospatial** - Basic queries only
- ❌ **Distributed Transactions** - Single instance only

### Security
- ✅ **TLS/SSL Supported** - Encrypted connections available (since v6.1.0)
- ✅ **Authentication** - Real SCRAM-SHA-1/SHA-256, opt-in via `--auth` (since v6.3.0) - see
  [Authentication](#authentication-auth)
- ✅ **Authorization** - built-in and custom roles are enforced with `--auth` (default
  `--authorization true`; see [Authorization](#authorization)); the switch `--authorization
  false` restores the 6.x behaviour until 7.1.

## When NOT to Use

**Avoid for:**
- Data that must survive a total cluster outage without loss - there is no write-ahead log; see
  the loss model under [Use Cases](#5-message-broker-for-short-lived-messages-production)
- Datasets exceeding available RAM
- Server-side X.509 client certificates (SCRAM authentication and built-in/custom roles are supported - see [Authorization](#authorization))
- MongoDB Atlas-specific features
- GridFS, advanced full-text search/geospatial, sharding, or distributed transactions

**Use Instead:**
- **Durable system-of-record data**: real MongoDB with persistence
- **Large datasets**: MongoDB with disk storage
- **Cloud-managed**: MongoDB Atlas
- **LDAP/X.509 and MongoDB's full role-maintenance command set** (`grantPrivilegesToRole`, `dropAllRolesFromDatabase`, ...): real MongoDB

Note that PoppyDB *does* support authentication, TLS, and replica-set failover (see above) -
"avoid for production" is not a blanket rule. For ephemeral messaging and cache/session roles it
is explicitly recommended in production, with the caveats in [Use Cases](#use-cases) below.

## Building from Source

```bash
git clone https://github.com/sboesebeck/morphium.git
cd morphium
mvn clean package -pl poppydb -am -Dmaven.test.skip=true

# This creates the executable PoppyDB CLI JAR:
# poppydb/target/poppydb-X.Y.Z-cli.jar

# Run the server:
java -jar poppydb/target/poppydb-<version>-cli.jar --port 27017
```

## Maven Dependency

```xml
<dependency>
    <groupId>de.caluga</groupId>
    <artifactId>poppydb</artifactId>
    <version>6.3.0</version> <!-- use the current release -->
</dependency>
```

Then start programmatically:
```java
public static void main(String[] args) throws Exception {
    // Option 1: Call main from the CLI class
    de.caluga.poppydb.PoppyDBCLI.main(
        new String[]{"--port", "27017", "--host", "0.0.0.0"}
    );

    // Option 2: Create instance directly
    PoppyDB server = new PoppyDB(27017, "0.0.0.0", 100, 10);
    server.start();
}
```

## Comparison: PoppyDB vs InMemory Driver

| Feature | PoppyDB | InMemory Driver |
|---------|---------------|-----------------|
| **Network Access** | Yes (wire protocol) | No (embedded) |
| **Multi-Language** | Yes | No (Java only) |
| **Use Case** | Integration tests, microservices | Unit tests |
| **Overhead** | Network latency | In-process |
| **Setup** | Start server | Config setting |
| **Isolation** | Process-level | Per-JVM |

**When to use each:**
- **InMemory Driver**: Java unit tests, embedded apps
- **PoppyDB (server)**: Integration tests, CI/CD, multi-language services

## See Also

- [PoppyDB Production Deployment Playbook](./howtos/poppydb-deployment.md) - step-by-step guide:
  systemd unit, secrets handling, capacity planning, monitoring, backup/restore, upgrades
- [PoppyDB Admin Handbook](./howtos/poppydb-admin-handbook.md) - day-2 operations: process
  supervision without systemd, log rotation, pre-change validation, failover field notes
- [Migrating from MongoDB to PoppyDB](./howtos/migration-mongodb-to-poppydb.md) - data migration,
  validation, cutover and rollback
- [InMemory Driver](./howtos/inmemory-driver.md) - Embedded driver for unit tests
- [Messaging](./messaging.md) - Messaging with Morphium / PoppyDB
- [Configuration Reference](./configuration-reference.md) - All configuration options
- [Architecture Overview](./architecture-overview.md) - How it works internally
