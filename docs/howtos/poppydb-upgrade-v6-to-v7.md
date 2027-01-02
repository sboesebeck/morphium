# Upgrading PoppyDB from 6.3 to 7.0

This page is about the **server**. For applications that use Morphium see [Migrating from Morphium 6 to 7](migration-v6-to-v7.md).

**In short:** upgrade one node after the other, the secondaries first. **Step the primary down before you stop it.** A 6.3 primary that is just
stopped loses writes it has acknowledged, also with `w: "majority"`.

The steps were tested with 6.3.18 and 7.0 on a replica set of three nodes, with continuous writes (`w: "majority"`) and messaging. Other 6.3 versions, sets with
more than three members and TLS were not part of the test.

| What was done | Lost writes | Pause for writes |
|---|---|---|
| Secondaries first, step-down, then the old primary (six runs: equal and different priorities, with and without `--auth`, with and without dumps) | none | 2.9 to 3.9 s, once |
| The same way back from 7.0 to 6.3.18 (one run) | none | 3.1 s, once |
| 6.3 primary stopped without a step-down | 9,900 to 16,700 acknowledged writes | 1.7 to 2.1 s |
| 7.0 primary stopped without a step-down, `w: "majority"` (small data set) | none | 2.9 to 3.5 s, once |
| 7.0 primary stopped without a step-down, `w: 1` (up to 1,000,000 documents) | none | 2.8 to 3.5 s, once |

Messages were all delivered, none twice, in every run with a step-down or with a 7.0 primary. Delivery paused for up to 5 s when a node was replaced.

**Large data sets:** after every change of the primary the remaining secondary compares its data with the new primary and copies it if it differs, about 10 s for
1,000,000 small documents in the test. If the old primary is down in that time, writes with `w: "majority"` have to wait, and only one node has all the data.

## Before you start

1. **Roles.** With `--auth`, 7.0 enforces the roles of the users: a user with `roles: []` may do nothing. Assign the roles on 6.3, it stores them already. See
   [item 52](migration-v6-to-v7.md#52-poppydb-enforces-user-roles-with---auth).
2. **JavaScript.** `$where`, `$function` and mapReduce are off in 7.0. If your clients need them, start the nodes with `--server-side-javascript true`. See
   [item 51](migration-v6-to-v7.md#51-server-side-javascript-sandbox-time-limit-mongod-semantics-and-mapreduce-result-types).
3. **Flow control.** If you set `replication-flow-control-max-wait`, keep it below the `maxWaitTime` of the clients (2 s by default). The default of 7.0 is 1 s. See
   [item 36](migration-v6-to-v7.md#36-retries-follow-the-error-phase-a-lost-reply-is-an-unknown-write-state).
4. **Heap.** A secondary that lags behind can hold more events than before, see
   [item 71](migration-v6-to-v7.md#71-errors-and-limits-that-show-up-now-dropcollection-indexes-poppydb-wire-and-replication).
5. **Configuration.** Check your file with the new jar, this starts no server:

    ```bash
    java -jar poppydb-7.0.0-cli.jar --cfg conf/poppydb.conf --check-config
    ```

6. **Capped collections.** On 6.3 a collection loses its limit when another node becomes primary. Look at it on the primary:

    ```javascript
    db.getCollectionInfos({name: "events"})[0].options   // {} - the limit is gone
    ```

    The upgrade does not bring it back, see [Repair a capped collection](#repair-a-capped-collection).
7. **Snapshot.** Write a dump with `db.adminCommand({dumpNow: 1})`, wait until `db.adminCommand({dumpStatus: 1}).lastDumpMs` shows it is finished, and copy the dump directory
   to a safe place. You need it if you ever have to start 6.3 from files again.

The clients can be upgraded before or after the servers. Clients with 6.3.18 and with 7.0 both worked while the set was mixed.

## Rolling upgrade

Keep the time with mixed versions short. Until all nodes run 7.0

- create no custom roles and no collection validators, 6.3 does not replicate the roles,
- the new protection against electing a member with older data does not hold, it needs all members on 7.0.

### 1. The secondaries, one at a time

Find out who is who:

```javascript
db.hello().isWritablePrimary   // true on the primary
db.hello().secondary           // true on a secondary that is in sync
```

Stop one secondary (SIGTERM), replace the jar, start it with the same configuration. It copies the data from the primary. **Wait until `db.hello().secondary` is
`true`** before you take the next one. Until then it answers reads with error 13436.

### 2. Step the primary down

On the last node that still runs 6.3:

```javascript
db.adminCommand({replSetStepDown: 120})
```

Another node takes over, writes pause for about 3 to 4 s. The node does not become primary again for 120 s, so you have that time to stop it. This matters if it has the
highest priority: after that time it takes over again.

### 3. The old primary

Check that it is a secondary now and that the other secondary is in sync again (`db.hello().secondary` is `true` on both). Then stop it, replace the jar and start it. If it became primary again in the meantime, repeat step 2.

### 4. Check

- One primary, two secondaries, all with the new version.
- The data is the same everywhere. Run this on every node while nothing writes and compare:

    ```javascript
    db.getSiblingDB("mydb").runCommand({dbHash: 1}).md5
    ```

- No `Unauthorized` (13) in the logs of your applications.

## Single node

There is no second node to take over. Stop the applications, stop the node, replace the jar, start it. The data comes from the final dump, so `--dump-dir` has to be set. Without
it the data is gone. What a dump of 6.3 does not keep is in the next section, it applies here, too.

## Stopping the whole set

Avoid it, the rolling upgrade is the better way. All nodes then start from their dumps, and a dump of 6.3

- turns a `Decimal128` into a `Double`, digits are lost,
- turns an `int` into a `long`,
- does not contain the limits of capped collections.

If you have to do it, **stop the applications first**. In the test with running writers acknowledged writes were lost.

Dumps written by 7.0 keep the types of numbers and the limits of capped collections. What 6.3 has lost already stays as it is: an `int` that came back as a
`long` is a `long` from then on.

## Going back to 6.3

It works the same way: secondaries first, step-down, then the old primary. A node with 6.3 reads what it needs from the primary.

- Go back to the old configuration. 6.3 ignores keys of the configuration file that it does not know, with a warning in the log.
- Do **not** start a whole set with 6.3 from dumps that 7.0 has written. 6.3 cannot read binaries with a subtype, decimals and `NaN` or
  `Infinity` from them, they come back as sub-documents, and a `long` that fits an `int` comes back as a `double`. Use the snapshot from before the
  upgrade for that, the changes since then are lost.
- Capped collections lose their limit again with the next change of the primary.

## Repair a capped collection

PoppyDB has no `convertToCapped`. Copy the newest documents into a new collection and rename it, while nothing writes to it. Size and number are those of your collection:

```javascript
db.createCollection("events_new", {capped: true, size: 100000, max: 50});
db.events_new.insertMany(db.events.find().sort({_id: 1}).toArray());
db.adminCommand({renameCollection: "mydb.events_new", to: "mydb.events", dropTarget: true});
```

Create the indexes of the old collection again afterwards.

## If something goes wrong

| What you see | Reason | What to do |
|---|---|---|
| Error 13, `Unauthorized`, after the upgrade | the user has no role | assign the role; until then `--authorization false` (goes away in 7.1) |
| Error 13436 from a node | it is still copying the data | wait |
| Errors 189 or 10107 in the applications during the step-down | the primary has changed | clients repeat this on their own, otherwise send the write again |
| `ChangeStreamHistoryLost` (286) in the log | a change stream cannot be continued on the new primary | nothing, Morphium registers it again |
| `Bulk insert ... Duplicate _id! ... (expected during sync races ...)` | events that arrived during the copy | nothing |

See also: [Deployment Playbook](poppydb-deployment.md), [Admin Handbook](poppydb-admin-handbook.md), [PoppyDB](../poppydb.md).
