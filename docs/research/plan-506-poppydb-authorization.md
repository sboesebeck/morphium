# Plan #506: PoppyDB enforces roles

**Date:** 2026-12-23
**Status:** Decided by the maintainer (section 8), implementation next.
**Related:** #506, #404 (topic ACL, builds on this), #505 (client-side mechanisms, separate)

The statements about the code were read at `e54dd8db2`, not executed. mongod behaviour is from knowledge of its
documentation; cells marked (verify) have to be checked against a real mongod with `--auth` before they are pinned.

## 1. Today

`MongoCommandHandler.dispatchOpMsgNow` checks one thing: is the connection logged in (`authenticatedUser == null`).
After that every command runs, `shutdown`, `createUser` and `dropUser` included. `roles` is stored in
`admin.system.users` and never read.

## 2. Findings that shape the design

1. **The root user has no roles.** `PoppyDB.ensureRootUser` sends `createUser` without roles, so the stored list is
   empty, in every existing dump and replica set too. Enforcing the stored roles would lock out root.
2. **The cluster members log in as that root user** (`PoppyDB.java:1389`, `ReplicationManager.java:1487`): locking out
   root also stops elections and replication.
3. **The handler does not know the user's database.** A user is the pair (db, name), `UserDocuments.userId`. The handler
   keeps only the name, and `connectionStatus` always reports `db: "admin"`. `bob` on `db1` and `bob` on `db2` would share roles.
4. **Cursor ids are sequential** (`FindCursorRegistry.nextCursorId`, `WatchCursorManager.nextCursorId`), and `getMore`
   and `killCursors` do not ask who owns the cursor. Any logged-in user can read on from someone else's cursor.
5. **Credentials are readable.** A `find` on `admin.system.users` returns the SCRAM data, as does `usersInfo` with
   `showCredentials`.
6. **One command can touch several namespaces:** `$out`, `$merge`, `$lookup`, `$graphLookup`, `$unionWith` (also nested in
   `$facet` and sub-pipelines), `renameCollection`, `mapReduce` with `out`, `bulkWrite` with `nsInfo`.
7. **`createUser` with `roles: []` is what our documentation shows** (`docs/poppydb.md`), and most tests do the same.

## 3. Scope for 7.0

In: enforcement of the built-in roles, protection of the user store, cursor ownership, real data in `connectionStatus`,
the switch, the warnings, documentation.

Out, as separate issues: custom roles (`createRole` & co.), `grantRolesToUser`/`revokeRolesFromUser`, server-side X.509, a dedicated
internal cluster identity, topic ACL (#404). Until `grantRolesToUser` exists, `updateUser` with `roles` changes the roles.

## 4. Design

### 4.1 One pure class decides

New class `de.caluga.poppydb.auth.CommandAuthorizer`:

- `requiredPrivileges(command document)` returns a list of (action, db, collection).
- `isAllowed(roles, privileges)` compares it with the built-in roles.

It has no I/O and no Netty, so the whole matrix is unit-testable. The handler calls it in `dispatchOpMsgNow` directly after the
login check, before any dispatch path (direct, generic, async). A denial answers `ok: 0`, code 13, `Unauthorized`,
`not authorized on <db> to execute command <name>`. The message does not echo the command document.

### 4.2 Deny by default

- Lookups use the lower-cased command name, like `PRE_AUTH_COMMANDS`.
- A command the server knows but the table does not: code 13.
- A command nobody knows (`atlasVersion` from mongosh): 59 `CommandNotFound`, as today, without being dispatched.
- An unknown aggregation stage in a pipeline that is otherwise allowed is left to the aggregator. A stage that names another
  namespace must be in the table.
- **A test compares the table with `listCommands`** and fails when a command has no entry. New commands cannot be forgotten.

### 4.3 Commands

| Group | Commands | Needs |
|---|---|---|
| Before login | the existing `PRE_AUTH_COMMANDS` | nothing. `getCmdLineOpts` should leave this list (verify): it shows the startup options |
| Any logged-in user | session commands, `commitTransaction`, `abortTransaction`, `getFreeMonitoringStatus`, `listCommands` | login |
| Cursors | `getMore`, `killCursors`, `poppyCursorAlive` | the cursor belongs to this user; `clusterAdmin` may kill any |
| Read | `find`, `count`, `distinct`, `aggregate` (also `$changeStream`), `listCollections`, `listIndexes`, `collStats`, `dbStats`, `dbHash` | `read` on the db |
| Write | `insert`, `update`, `delete`, `findAndModify`, `bulkWrite`, `create`, `drop`, `createIndexes`, `dropIndexes`, `renameCollection` | `readWrite` on every db named |
| Messaging | `registerMessagingCollection`, `unregisterMessagingSubscriber` | `readWrite` on the db |
| Database admin | `dropDatabase`, `validate` | `dbAdmin` on the db |
| Users | `createUser`, `updateUser`, `dropUser`, `usersInfo` | `userAdmin` on the user's db, see 4.4 |
| Monitoring | `serverStatus`, `getLog`, `hostInfo`, `getParameter`, `currentOp`, `replSetGetStatus`, `replSetGetConfig`, `getMessagingStats`, `dumpStatus` | `clusterMonitor` |
| Administration | `shutdown`, `dumpNow`, `setParameter`, `killOp`, `replSetStepDown`, `replSetFreeze`, `poppyAcceptPartialRestore` | `clusterAdmin` |
| Between members | `requestVote`, `appendEntries`, `replSetProgress`, `poppyRestoreStatus`, an aggregate with `poppyReplicationWatch` | the cluster identity (4.5), not a role that can be granted |

- `explain` needs what the explained command needs.
- `listDatabases` answers every logged-in user, but lists only the databases that user can read, unless the user has a cluster role.
- `currentOp` without `clusterMonitor` shows only the user's own operations (verify).
- A change stream on a whole database needs `read` on it, one on the whole cluster needs `readAnyDatabase`.
- `$out` and `$merge` need `readWrite` on the target, `$lookup`, `$graphLookup` and `$unionWith` need `read` on the source.

### 4.4 Roles

Supported: `read`, `readWrite`, `dbAdmin`, `userAdmin`, `dbOwner`, `readAnyDatabase`, `readWriteAnyDatabase`, `dbAdminAnyDatabase`,
`userAdminAnyDatabase`, `clusterMonitor`, `clusterAdmin`, `root`. There are no `backup` and `restore` roles: PoppyDB
keeps its data in memory and writes its own dumps, separate rights for that are not worth it. `dumpNow` needs `clusterAdmin`,
mongodump and mongorestore including the users need `root`.

- A role is `{role, db}` or a plain string, which means the db of the command.
- The `AnyDatabase` roles, the cluster roles and `root` count only with `db: "admin"`.
- **`system.*` collections are not covered by `read` or `readWrite`**, neither are the `AnyDatabase` variants. Reading
  `admin.system.users` directly needs `root`; writing it directly is refused for everyone but the cluster identity, users change through the user commands.
- **No escalation:** whoever grants a role needs `userAdmin` on the db of that role. Otherwise a `userAdmin` on `db1` could create a `root`.
  `userAdmin` on `admin` can therefore grant everything, as on mongod; the documentation says so.
- `usersInfo` with `showCredentials` needs `root`. A user may always query their own entry without credentials.
- `createUser`/`updateUser` with an unknown role: error 31 `RoleNotFound`. In the users file it is a startup error, like every other mistake there.
  A stored unknown role grants nothing and is named in the startup warning.

### 4.5 Root user and cluster identity

- The configured `--rootUser` on `admin` has `root` **by configuration**, whatever the stored document says. This covers old dumps,
  a primary that still runs 6.3 during a rolling upgrade, and a resync that clears `admin.system.users`.
- `ensureRootUser` also stores `{role: "root", db: "admin"}` for a new user, and adds it to an existing one that lacks it.
- The same identity authorizes the traffic between members in 7.0. A separate one (keyfile or mTLS) is a follow-up issue.
- A server started without `--rootUser` on a dump whose users all have empty roles cannot be administered. The warning in 4.7 says that
  `--rootUser` or the switch is the way out.

### 4.6 Which roles apply right now

- On login the handler stores (db, name). The db comes from `$db` of `saslStart`. `logout` and a new login clear it.
- Roles are read from the local `admin.system.users` and cached for at most 1 s per user, shared by all connections. A changed role or a
  dropped user takes effect on open connections within that second, on every member once the change has replicated.
  This needs no hooks in the replication applier.
- User not found: no rights. Exception: while the node runs its initial sync the last known roles stay in force, because the sync
  clears the collection for a moment.
- An open change stream is checked on every `getMore`, so a withdrawn `read` ends it.

### 4.7 Switch and warnings

- `--authorization <true|false>`, config key `authorization`, default `true`, only relevant with `--auth`. Without `--auth` nothing changes.
- `false` restores the 6.x behaviour and logs a WARN at every start. It is deprecated from the start and goes away in 7.1.
- WARN at startup and after taking over as primary: the users without an effective role, by name and db. At most 20 names, then the count.
  It also appears in `getLog: "startupWarnings"`.
- WARN for a denied command with user, command and namespace, at most once a minute for the same combination. No values from the command.

## 5. Steps

1. `CommandAuthorizer` with roles, command table and namespace extraction, plus unit tests. Not wired in yet.
2. Identity in the handler: user with db, `connectionStatus` with real users and roles.
3. Root user: role by configuration, role stored.
4. Wire in the check, the switch and the warnings. Adapt the tests that create users with `roles: []`.
5. Cursor ownership.
6. Rules for the user commands, protection of `system.*`.
7. Documentation: `docs/poppydb.md` (three places say "not enforced", the example uses `roles: []`), migration page, CHANGELOG.

Steps 3 to 6 go to `develop` together. Step 4 alone would suggest a protection that `getMore` and `admin.system.users` still bypass.

## 6. Tests

**Unit, table-driven:** every role against every command group, allowed and denied. Table against `listCommands`.

**Handler (`EmbeddedChannel`, as in `AuthEnforcementTest`):**
- `read` on `db1`: `find` in `db1` works; `insert` in `db1` and `find` in `db2` get 13.
- `read` on `db1`, `aggregate` with `$out`, `$merge`, `$lookup` or `$unionWith` to `db2`, also nested in `$facet`: 13, and nothing was written.
- `clusterMonitor` only: 13 on `shutdown`, `createUser` and `dumpNow` (from the comment in #506).
- `userAdmin` on `db1` creates a user with `root` on `admin`: 13.
- `getMore` and `killCursors` on another user's cursor: refused, the owner reads on undisturbed.
- `readWriteAnyDatabase`: 13 on `find` and `insert` in `admin.system.users`.
- `bob@db1` and `bob@db2` have different rights.
- A withdrawn role and a dropped user take effect on an open connection.
- Command name in different case does not bypass the check.
- Switch off: everything as today, with the warning.

**End to end:**
- **A Morphium client with only `readWrite` on its db:** store, read, indexes, change stream, sequences, transactions and all three messaging
  implementations. If one of them needs more, the table is wrong or the documentation must name the role.
- Replica set with `--auth`: election, replication and failover work, roles hold on the new primary.
- Start from a dump whose root user has `roles: []`: root can do everything, the cluster forms.
- Rolling upgrade: a member with stored empty root roles from an older primary keeps replicating.

**Against a real mongod with `--auth`:** the same matrix for the commands both know. Differences are fixed or documented.

**Cost:** throughput of `find` by `_id` and `insert` with and without enforcement. Report the numbers; a noticeable loss is a reason to change the cache.

## 7. Migration

With `--auth`, users need roles from 7.0 on. Before upgrading:

1. List the users: `db.getSiblingDB("admin").runCommand({usersInfo: 1, forAllDBs: true})`.
2. Give every application user `readWrite` on its database with `updateUser`, or set the roles in the users file **and raise its `version`**:
   without a higher version the file is not applied again.
3. Upgrade. If something is missing: `--authorization false`, repair the roles, switch it on again.

This works on 6.x beforehand, because 6.x already stores roles.

**This goes into `docs/howtos/migration-v6-to-v7.md`** as an item of its own, in the overview table and with a section, not only into
`docs/poppydb.md`. The page is the "how to update to 7.0" document and has to be linked prominently: README, documentation start page,
`docs/poppydb.md` at `--auth`, and the 7.0 entry of the CHANGELOG. The startup warning names the page as well. The text lands together with the
implementation, because the documentation is deployed from `develop`.

## 8. Decisions (maintainer, 2026-12-23)

| # | Question | Decision |
|---|---|---|
| 1 | Default | Enforced with `--auth` from 7.0 on, with a switch and a startup warning |
| 2 | When does the switch go away? | 7.1 |
| 3 | Users with `roles: []` | No rights, as on mongod. Must be in the 7.0 update document (section 7) |
| 4 | Roles `backup` and `restore` | Not needed, PoppyDB is in-memory |
| 5 | `getCmdLineOpts` before login | As on mongod (4.3) |
