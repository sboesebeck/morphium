# Morphium Developer Guide

This guide is intended for developers who want to contribute to the Morphium project. It provides a comprehensive overview of the project's architecture, development process, and testing procedures.

## What is Morphium?

Morphium is a feature-rich Object-Document Mapper (ODM) for MongoDB and a messaging framework for Java. It provides a high-level API for interacting with MongoDB, allowing developers to work with Java objects instead of raw BSON documents.

### Core Features

*   **Object-Document Mapping:** Morphium maps Plain Old Java Objects (POJOs) to MongoDB documents. It uses annotations to configure the mapping, making it easy to define entities and their relationships.
*   **Messaging System:** Morphium includes a built-in messaging system that uses MongoDB as a message broker. This allows for asynchronous communication between different parts of an application or between different applications.
*   **Caching:** Morphium provides a multi-level caching mechanism to improve performance. It can cache query results and objects, reducing the number of queries to the database.
*   **In-Memory Driver:** For testing purposes, Morphium provides an in-memory driver that simulates a MongoDB instance. This allows for fast and isolated unit tests without the need for a running MongoDB server.
*   **Custom Wire-Protocol Driver:** Morphium has its own implementation of the MongoDB wire protocol, which is optimized for performance and provides advanced features.

## Getting Started

### Prerequisites

*   Java 21 or newer
*   Maven 3.6 or newer

### Building the Project

To build the project, run the following command from the root directory:

```bash
mvn clean install
```

This will compile the source code, run all tests, and install the Morphium artifact into your local Maven repository.

## Project Structure

*   `src/main/java`: The main source code for the Morphium library.
    *   `de/caluga/morphium/`: The root package for all Morphium classes.
    *   `de/caluga/morphium/annotations/`: Annotations used for object mapping and configuration.
    *   `de/caluga/morphium/driver/`: The custom MongoDB wire protocol driver.
    *   `de/caluga/morphium/messaging/`: The messaging system implementation.
    *   `de/caluga/morphium/cache/`: The caching implementation.
*   `src/test/java`: Test classes for the Morphium library.
*   `docs`: Project documentation in Markdown format.
*   `scripts`: Helper scripts for developers.
*   `pom.xml`: The Maven project configuration.

## Testing

Morphium has a comprehensive test suite that covers all of its features. Tests are written using JUnit 5.

### Running Tests

The easiest way to run tests is by using the `runtests.sh` script in the root directory. This script provides a variety of options for running tests in different modes.

```bash
# Run all tests with the in-memory driver (fastest)
./runtests.sh

# Run only the core tests
./runtests.sh --tags core

# Run tests in parallel
./runtests.sh --parallel 4

# Run a single test class
./runtests.sh --test-class de.caluga.test.morphium.BasicFunctionalityTests

# For more options, see the "Developer Scripts" section below or run:
./runtests.sh --help
```

### Test Categories

Tests are organized into different categories using JUnit tags. This allows for running specific subsets of tests. The main categories are:

*   `core`: Core functionality of the ODM.
*   `messaging`: Messaging system tests.
*   `cache`: Caching functionality tests.
*   `driver`: Wire protocol driver tests.

### The value parity matrix

`ValueParityMatrixTest` writes every value type (java.time, enums, UUID, BigDecimal, byte[], lists, maps, ...) with every way that writes (`store`, `Query.set`, the update builder,
`findOneAndUpdate(Map)`, a raw update, a raw insert) and asks for it with every way that compares (`f().eq/in/range`, `rawQuery`, a raw find, `Aggregator.match`, a raw `$match`),
with `useBsonDateForJavaTime` off and on, and reads it back. MongoDB compares different types without an error, so a value that one way writes in one form and the next way asks for
in another is found by nobody and nothing says so.

```bash
./runtests.sh ValueParityMatrixTest                                                    # InMemoryDriver
./runtests.sh --driver pooled --uri mongodb://localhost:27017/matrix ValueParityMatrixTest   # real MongoDB: the one that counts for the stored form
```

- `src/test/resources/value-parity/expectations-<driver>.tsv` pins what every cell does. When a change of yours moves a cell the test lists the cells with the old and the new answer;
  if it is intended, copy `morphium-core/target/value-parity/<driver>.tsv` over the expectation **on both drivers** and let the diff be reviewed: a change of a stored shape is a change
  for the users who have data in that shape.
- `known-gaps.tsv` explains every cell that is wrong (written, and not found by a way, or not read back as written). Each line names a ledger task. A wrong cell without a line fails
  (a new defect), a line without a cell fails (the defect is fixed: remove the line). Do not add a line to make a run green; add a ledger task first.
- The `shape=` column is the same in both expectation files since MOR-127 (the InMemoryDriver sends a command through the encoder, #336). A row where the InMemoryDriver stores
  another shape than MongoDB is a defect of the InMemoryDriver, not a property of it.
- A pull request that makes the parser, the mapper or a driver refuse an input that was accepted should show the list "accepted before, refused now" in its description.

#### What CI checks against a real MongoDB

The GitHub `Build` workflow starts a standalone `mongo:8` service container and, after the main `mvn verify`, runs one extra step on the PooledDriver against it:

- morphium-core: `ValueParityMatrixTest`, `RawJavaTimeFollowsMapperTest`, `UpdateValueShapeParityTest`, `JavaTimeBsonDateOptInFormatTest`, `CustomMapperUpdateShapeTest`,
  `JavaTimeInUpdateDocumentTest`, `EnumStorageTest`.
- morphium-jakarta-data: the classes that read `MORPHIUM_TEST_MONGO` and add a run on MongoDB to their in-memory one.

What CI does **not** run against MongoDB: everything else. The main `mvn verify` step stays on the InMemoryDriver (the container is published on port 27117 and no URI is set at job
level, because `MultiDriverTestBase` switches drivers as soon as it sees `MONGODB_URI` or `MORPHIUM_URI`). There is no replica set, so `AtomicUpdateTransactionTest` and every test
that needs transactions or a failover stay skipped, and the SingleMongoConnectDriver is not used. The full matrix of drivers and topologies runs on the test runner, not in CI.

### The version differential

`scripts/compat/version-differential.sh` answers, for the tag of the previous release and a candidate checkout: which inputs were accepted before and are refused now, which were
refused and are accepted, which are accepted by both with another result, and what differs in the data the two versions write and read. It is run by hand before a release and
for a pull request that tightens input checking. It is not part of `runtests.sh`, of the test runner or of CI.

```bash
scripts/compat/version-differential.sh v6.3.17                            # JDQL part only (InMemoryDriver)
scripts/compat/version-differential.sh v6.3.17 --mongo 127.0.0.1:27017    # plus the data part on a real MongoDB
scripts/compat/version-differential.sh v6.3.17 --candidate ../other-checkout --keep
```

- It checks the tag out into a git worktree (`$COMPAT_TMP`, default `/tmp`, `morphium-compat-<tag>`), copies the two recorder classes into it and runs them on both sides with
  `mvn -o -pl ... test`, each side built by its own reactor. Nothing is installed and no artefact of this project is taken from `~/.m2`. One Maven runs at a time; a full run
  takes about two minutes. The worktree and the two databases (`$COMPAT_DB_PREFIX`, default `compat`, `_old_<pid>` and `_new_<pid>`) are removed at the end unless `--keep` is given.
- **Do not run it while the test runner starts a run:** the test runner kills every surefire process of the user, and the tool then reports "run incomplete".
- The recorders are `VersionDifferentialJdqlTest` (morphium-jakarta-data: operand shape x field type x operator, about 840 JDQL texts against five documents) and
  `VersionDifferentialDataTest` (morphium-core: one document per value type and way of writing). They assert nothing, they write what the version answers. They are tagged `compat`,
  which the pom and `runtests.sh` exclude, and skip themselves without `-Dcompat.out`. **They are compiled against the previous release too:** use only API that both versions have.
- The classes of the report. JDQL: *accepted before and refused now* (in two groups: returned rows before, returned nothing before), *refused before and accepted now*, *accepted by
  both with a different result*, *identical*. A text is refused when it throws; which exception is printed and not compared. Data: (a) the documents of the tag read by the tag and
  by the candidate, (b) the stored form the tag wrote and the candidate writes, (c) the candidate on the documents of the tag and on its own.
- `scripts/compat/accepted-differences.tsv` holds the differences that are known, each with the reason that makes it intended (a ledger task with its commit, a CHANGELOG entry,
  an item of the migration guide). A difference without a line makes the tool exit with 1 and is written to `not-accepted.tsv` in the output directory, ready to be reviewed and
  added. `UNREVIEWED` as the reason means that nobody has decided yet; the report lists these lines every time. Do not write a reason to get exit 0. Exit 2 means that a run
  did not finish (Maven failed, an artefact is missing offline, a recorder was skipped): that is not a difference.
- **The rule: a pull request that makes the parser, the mapper or a driver refuse an input shows the list "accepted before and refused now" of this tool in its description.**
- What the generator does not produce is not checked: subqueries, functions, arithmetic, ORDER BY, SELECT clauses and aggregates, UPDATE and DELETE statements, paging, nested
  properties and collection fields in JDQL; `@Embedded`, `@Reference`, polymorphic entities, `@Enumerated`, `Optional`, raw driver writes, the update builder and aggregation in
  the data part. Derived queries (method names) are not generated at all.

### Developer Scripts

The `./scripts` directory contains several helpful scripts for developers. These scripts are designed to be run from the root of the project.

*   `./scripts/chooseTest.sh`: Interactively select a test class and method to run using `fzf`.
*   `./scripts/cleanup.sh`: Removes temporary files created during test runs.
*   `./scripts/getFailedTests.sh`: Lists the names of all failed tests from the logs.
*   `./scripts/getStats.sh`: (Obsolete) Use `runtests.sh --stats` instead.
*   `./scripts/getTestClassesRun.sh`: Lists all test classes that were run.
*   `./scripts/rerunSingleFailed.sh`: Interactively select and rerun a single failed test from the logs using `fzf`.
*   `./scripts/showlog.sh`: Interactively view test logs using `fzf` and `bat`.
*   `./scripts/viewTestlogs.sh`: View the logs of currently running tests in parallel using `multitail`.

## Task ledger

Planned work (defects, API gaps, analyses, documentation) is tracked in a small file-based ledger:

*   `docs/tasks/ledger.yaml` is the **single source of truth**. Add, change and close tasks there.
*   `docs/tasks/ledger.md` is the readable view. It is **generated** from the YAML file; **never edit it by hand**.
*   Task ids have the form `MOR-NNN` and are never reused. Get the next free one with
    `python3 scripts/ledger/ledger_md.py --next-id`.
*   A task has `id`, `title`, `type`, `priority` (1 first, 3 later), `status` (`open`, `in_progress`, `blocked`,
    `done`) and usually `effort` (S/M/L), `description`, `acceptance`, `depends_on` and `source`. A `done` task needs
    `evidence`, a `blocked` task needs `blocked_by`; the generator refuses the ledger otherwise.

```bash
# Regenerate docs/tasks/ledger.md after editing ledger.yaml
python3 scripts/ledger/ledger_md.py

# Verify that ledger.md is up to date (exit code 1 if not), writes nothing
python3 scripts/ledger/ledger_md.py --check

# Unit tests of the generator
python3 -m unittest scripts/ledger/test_ledger_md.py
```

### Ledger or GitHub issue

Both exist, and each has its place. Nothing is described twice.

*   **GitHub issue**: everything somebody outside the core work must be able to see, report or follow: a defect a user
    can run into, a feature, anything with a milestone, anything that concerns a contributor or one of the extension
    modules (Jakarta Data, Quarkus, Spring Boot).
*   **Ledger**: work that comes out of working on the code and has no outside reader: review findings that are not
    confirmed yet, test gaps, cleanups, analyses, infrastructure, follow-ups of a change.
*   A ledger task that turns out to matter to users is **promoted**: open an issue with the confirmed facts and put
    `ticket: 'GitHub #NNN'` into the task. From then on the issue is where it is discussed and where its state is read;
    the ledger task keeps the acceptance criteria and, when it is closed, the evidence. Close both together.
*   An issue gets a ledger task only when it is split into parts that are worked on one by one.
*   Findings that are only read from the code ("not run", "not reproduced") stay in the ledger until a test or a
    measurement confirms them, unless a wrong result or lost data is at stake.

The scripts need Python 3 and **PyYAML** (`python3 -m pip install pyyaml`). The `--check` command and the unit tests
also run in the GitHub `Build` workflow. With Claude Code, use the `ledger` skill or the `/ledger` command; they keep
YAML and Markdown in sync. The tooling (file formats, status and type vocabularies, validation rules) is shared with
other projects, so keep it compatible. `docs/tasks/` and `docs/research/` are excluded from the published MkDocs site.
