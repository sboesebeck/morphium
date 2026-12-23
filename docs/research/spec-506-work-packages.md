# Spec #506: work packages for the implementation

**Read first:** `docs/research/plan-506-poppydb-authorization.md`. It holds the design and the decisions. This document says who builds
what, against which interfaces, and when a package is done. Where the two disagree, stop and report it.

Order: packages **A** and **B** run in parallel and do not touch each other's files. **C** starts when both are merged.

## Rules for every package

1. Work only in your own worktree and branch. Do not touch other worktrees or the main checkout. **Do not push, do not merge, do not comment on GitHub.**
2. Stage files by name (`git add <path>`). Commit in small steps with English messages that end in `(#506)`. **No co-author lines, no "generated with" lines, no session links.**
3. **Never run `mvn install`:** all worktrees share `~/.m2`. Run tests like this:
   `mvn -q -o -pl poppydb -am test -Dsurefire.failIfNoSpecifiedTests=false -Dtest='ClassA,ClassB'`
4. Do not use the test host, do not connect to any MongoDB outside this machine. There is no local mongod. Whatever the plan marks "(verify)" stays marked, and you list it in the report.
5. For every rule write the test first and see it fail for the right reason. A test that is green without the change proves nothing.
6. No reformatting of files you edit, no refactoring next to the task, no new dependencies. `MongoCommandHandler` is large: change only the lines you need.
7. Never weaken or delete an existing test to get green. If one contradicts the plan, adapt it and name it in the report with the reason.
8. No password, salt or key in a log line, an exception message or a report.
9. The code references in the plan were read, not executed. If one is wrong, trust the code and report it.
10. If something is unclear and the answer changes the security behaviour, choose the stricter variant and report it.

**Report** (last output, and as `REPORT-<package>.md` in the worktree root, not committed): what was built, commits, every test command with its counts,
what was not tested, deviations from the plan with the reason, open questions. Do not claim anything you did not run.

---

## Package A: the decision (`feature/506-authorizer`)

Pure logic, no Netty, no I/O, no change to existing production files.

**New package `de.caluga.poppydb.auth`:**

```java
/** One granted role, e.g. readWrite on "shop". */
public record Grant(String role, String db) {
    /** Reads the stored/wire form: a list of {role, db} documents or plain names; a plain name means defaultDb. */
    public static List<Grant> fromStored(Object roles, String defaultDb);
}

public enum BuiltInRole { /* names as in plan 4.4 */
    public static Optional<BuiltInRole> byName(String name);
}

public final class CommandAuthorizer {
    public enum Verdict { ALLOWED, DENIED, UNKNOWN_COMMAND }

    /**
     * @param command         first key of the document, in the client's spelling
     * @param document        the whole command, with "$db"
     * @param grants          roles of the user
     * @param clusterIdentity true for the configured root user: everything is allowed, member commands included
     * @param user            name and db of the caller, for the "own entry" rules
     * @param knownCommands   what listCommands advertises, lower-cased
     */
    public Verdict decide(String command, Map<String, Object> document, List<Grant> grants,
                          boolean clusterIdentity, AuthenticatedUser user, Set<String> knownCommands);

    /** May somebody with these grants give out these roles? Plan 4.4, "No escalation". */
    public boolean mayGrant(List<Grant> grants, List<Grant> toGrant);

    /** True if at least one grant has an effect, for the startup warning. */
    public static boolean hasEffectiveRole(List<Grant> grants);
}
```

`AuthenticatedUser` is `public record AuthenticatedUser(String db, String name)` in the same package. **A and B both create this file with exactly this content:**

```java
package de.caluga.poppydb.auth;

/** A logged-in user: mongod identifies a user by database and name, not by the name alone. */
public record AuthenticatedUser(String db, String name) {
}
```

**Rules that are easy to get wrong**
- Look commands up in lower case. The dispatcher itself is case-sensitive, so a spelling it does not dispatch must not be allowed by accident.
- The decision never throws. A malformed document (wrong type, missing `$db`, `pipeline` that is no list) is `DENIED`, unless the identity is the cluster identity.
- Find namespaces recursively: `$lookup.pipeline`, `$unionWith.pipeline`, `$facet.*`. `$out` and `$merge.into` come as a string or as `{db, coll}`; `$unionWith` as a string or as `{coll, pipeline}`;
  `$lookup.from` as a string (check whether the aggregator also accepts a document).
  Read `InMemAggregator` for the forms this server really accepts.
- `renameCollection` runs on `admin` and carries full namespaces (`db.coll`) in `renameCollection` and `to`. Split at the first dot. Both databases count.
- `bulkWrite` runs on `admin`: every entry of `nsInfo` counts. `mapReduce`: `out` in all its forms. `explain`: the inner command on the `$db` of the **outer** one, which is what the server uses; a different inner `$db` is denied.
- `find`, `aggregate` and every write on `system.*` is not covered by `read`, `readWrite` or the AnyDatabase roles. That includes a `$lookup` or `$unionWith` from `admin.system.users`,
  a `$out` into it, a `renameCollection` in either direction, and a change stream on `admin` or on the whole cluster, which must not deliver the events of `system.users` to a non-root user.
  If the last one cannot be decided from the command, deny the cluster-wide and the `admin` stream for everyone but `root` and report it.
- An aggregate with `poppyReplicationWatch` belongs to the cluster identity only.
- Cluster roles, AnyDatabase roles and `root` have no effect with a db other than `admin`.

**Tests:** `CommandAuthorizerTest`, parameterized. Every role against every command group of plan 4.3, allowed and denied; every rule above with a denied and an allowed case.
`CommandTableCompletenessTest`: sends `listCommands` through an `EmbeddedChannel` (pattern: `AuthEnforcementTest`) and fails, naming the command, if the table has no entry. Read the `switch` in
`dispatchOpMsgNow` as well: a command that is dispatched but not listed belongs in the table too.

**Done when** both test classes are green and nobody outside the new package uses the class yet.

---

## Package B: who is asking (`feature/506-identity`)

1. **User with database.** In `MongoCommandHandler` replace the name in `authenticatedUser`/`pendingAuthUser` by `AuthenticatedUser`. The db is `$db` of `saslStart`. Check that a failed login, a second `saslStart` and `logout`
   leave no old identity behind, and that a `saslContinue` cannot promote a name that the driver did not verify (two conversations on one connection).
2. **`RoleLookup`** in `de.caluga.poppydb.auth`: `Map<String, Object> userDocument(AuthenticatedUser)` and `Object storedRoles(AuthenticatedUser)`, reads `admin.system.users` of the local driver,
   cached for at most 1 s, one instance per server, shared by all handlers, injectable clock for the test. User missing: no roles. While the node runs its initial sync: the last known roles.
   Bounded size, no lock held while reading. It returns the raw roles; turning them into `Grant`s is package A's business.
3. **Root user.** `PoppyDB.ensureRootUser` stores `{role: "root", db: "admin"}`. An existing root user without it gets it added, other roles and the password stay untouched. The handler learns whether the logged-in user is the configured
   root user (`boolean clusterIdentity`): name equal to `rootUser` **and** db equal to `admin`. Without a configured root user nobody is.
4. **`connectionStatus`** returns the real user, its db and `authenticatedUserRoles` from the lookup.
5. **Cursor owner.** `find` and `aggregate` cursors, tailable and change stream cursors included, remember who opened them. `getMore`, `killCursors` and `poppyCursorAlive` by someone else answer code 13 (`killCursors`: lists the id as in mongod's reply
   for cursors that could not be killed, and does not kill it). The cluster identity may do everything. Without `--auth` nothing changes. A handler field `authorizationEnabled` (default `true`, setter) turns the
   check off; package C connects it to the option.

**Tests:** two users with the same name in two databases; login, failed login, logout and a second login on one connection; roles visible in `connectionStatus`; changed role and dropped user after the cache time (with the injected clock, no `sleep`);
initial sync keeps the roles; root user new, existing without roles, existing with other roles; a foreign `getMore` is refused **and the owner then still gets the complete rest**; without `--auth` everything as before.
Then the existing tests around this: `AuthEnforcementTest`, `SyncingNodeAuthTest`, `DevOpsCommandsTest`, `UserReplicationTest`, `UserWritePrimaryOnlyTest`, `UserFailoverTest`, `UsersFileBootstrapTest`, `AuthTlsWireE2ETest`, `RsInternalAuthTlsTest`,
`FastResyncTest`, `ReplicationStartRetryTest`, `StepdownReplicationTest`.

**Done when** all of these are green. Roles are not enforced yet, apart from the cursors.

---

## Package C: switch it on (`feature/506-enforcement`)

Starts on the merge of A and B.

1. **Check** in `dispatchOpMsgNow`, directly after the login check and before every dispatch path. `DENIED`: `ok: 0`, code 13, `Unauthorized`. `UNKNOWN_COMMAND`: 59 `CommandNotFound`, without dispatch. Make sure there is no way around it: kind-1 sections,
   `OP_COMPRESSED`, parked writes, `OP_QUERY`.
2. **Change streams:** check again on every `getMore`, so a withdrawn role ends the stream (plan 4.6).
3. **User commands:** `mayGrant` for `createUser` and `updateUser`; unknown role: 31 `RoleNotFound`; `usersInfo` own entry and `showCredentials`; the users file refuses an unknown role at startup.
   Who may change the password of a user with more rights than the caller? Same rule as for granting: the caller needs `userAdmin` on the database of every role that user has. Same for `dropUser`.
4. **Replies filtered by user:** `listDatabases`, `currentOp`.
5. **Switch** `--authorization <true|false>`, key `authorization`, default `true`: `ServerOptions`, `ConfigLoader`, `PoppyDBCLI` (help text), `ConfigInspector`, `getCmdLineOpts`, setter on `PoppyDB`. Follow `replication-flow-control` as the model.
   `false` behaves like 6.x and warns at every start that the option goes away in 7.1.
6. **Warnings** as in plan 4.7, with the name of the migration page. Rate limit with an injectable clock.
7. **`getCmdLineOpts` before login:** mongod requires a login as far as we know. Remove it from `PRE_AUTH_COMMANDS`, needs `clusterMonitor`, and leave the "(verify)" in the report.
8. **Existing tests** that create users with `roles: List.of()`: give them the role the test needs, not `root` for everything.
9. **Documentation:** `docs/poppydb.md` (limitations, users file, security sections, the `createUser` example, the options table), `docs/howtos/poppydb-deployment.md` and `poppydb-admin-handbook.md` where they create users, `docs/howtos/migration-v6-to-v7.md`
   (new item 13 in the table **and** its section, text from plan section 7), `README.md` and `README.de.md` ("What's new in 7.0", PoppyDB), `CHANGELOG.md` as a breaking change.
   `docs/tasks/ledger.md` is generated, never edit it.

**End-to-end tests** (`AuthorizationE2ETest`, real sockets, free ports):
- A Morphium client with only `readWrite` on its database: store, query, update, delete, indexes, aggregation, change stream, sequences, transaction, cache synchronizer, and all three messaging implementations with an answer. **If something needs more
  rights, do not widen the role: report which command it was.**
- The same client gets 13 on another database, on `admin.system.users`, on `shutdown` and on `createUser`.
- Replica set of three with `--auth`: election, replication, failover, roles hold on the new primary.
- A root user stored with `roles: []` (written directly into the driver before the start): root works, the set forms.
- `--authorization false`: everything as in 6.x.

**Cost:** measure `find` by `_id` and `insert` over the wire with `authorization` true and false, same process, warmed up, at least five alternating rounds. Report median and spread.

**Done when** the tests of A, B and C and the full suite of the `poppydb` module are green. Report failures with their output, also those that look unrelated; check those against the base commit before calling them unrelated.
