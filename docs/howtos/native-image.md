# Morphium in a GraalVM native image

The Quarkus extension (`quarkus-morphium`) supports native images: every `@Entity` and `@Embedded` class and the reflection-dependent parts of Morphium are registered at build time. The tests of the build run on the JVM, so a native build is checked separately (MOR-225).

## The check

`scripts/native/check-native-image.sh` builds the native image of a small application (`quarkus-morphium/native-smoke`: one entity, the InMemoryDriver, no MongoDB needed), starts it twice and fails if

- the image does not build or does not start,
- the entity is not stored and found again,
- two processes of the same image create `MorphiumId`s that differ in the time only, which is what they had in common when machine id and counter were determined while the image was built (#612). An id starts with the time of its creation, so the check compares the rest of it.

```bash
scripts/native/check-native-image.sh
```

Without a `native-image` on the `PATH` (and without `GRAALVM_HOME`) the image is built in the Mandrel builder container, so Docker is all that is needed. `NATIVE_BUILDER_IMAGE` names another builder image; the default is `quay.io/quarkus/ubi9-quarkus-mandrel-builder-image:jdk-25`, because Quarkus 4.0.1 asks for Mandrel 25.0.4. Where the host is not Linux, the executable is a Linux executable and is run in that container.

The workflow `.github/workflows/native-image.yml` runs it every Monday, for a release tag (`v*`), by hand, and for a pull request that touches the extension, `MorphiumId` or the script. The build takes about 7 minutes on an arm64 laptop in Docker.

## What works in a native image

| | In a native image |
|---|---|
| InMemoryDriver, entities, `store()` and queries | works (checked by the script) |
| `MorphiumId` in several processes of one image | works (checked by the script, #612) |
| A Quarkus application without GraalJS | builds and starts (#613) |
| zstd-jni (`compressionType` ZSTD on a wire driver) | works (checked by the script) with zstd-jni up to 1.5.7-17 (quarkus-bom 4.0.1: 1.5.7-16), see below; from 1.5.7-18 on it uses the foreign function API on Java 22+ and does not work, the build warns |
| icu4j (collations of the InMemoryDriver) | works: the extension registers the collation data, the image grows by about 6 MB. Without icu4j collations use `java.text.Collator` |
| GraalJS (server-side JavaScript of the InMemoryDriver and PoppyDB: `$where`, `$function`, `mapReduce`) | **does not build with Mandrel**: `Unknown name in option specification: macro:truffle-svm`. Truffle needs a GraalVM distribution that has it; this was not tried with one. Leave `org.graalvm.polyglot` out of a native application. |
| `@Reference(lazyLoading = true)` | does not work (#613) |

The optional libraries are tried with the script: `--zstd`, `--icu` and `--graaljs` add the library to the application and call it. Only GraalJS still fails, so the workflow runs the plain, the `--zstd` and the `--icu` variant, not `--graaljs`.

### zstd-jni

The extension registers what zstd-jni needs (runtime initialization, the native library, JNI access), there is nothing to configure (MOR-230). `--zstd` compresses and decompresses a message in the image. It was run with zstd-jni 1.5.7-6 (the version of Morphium's dependency management) and 1.5.7-16 (the version of quarkus-bom 4.0.1), on linux/aarch64; amd64 was not built locally, that is left to the workflow. The other versions up to 1.5.7-17 were not tried.

- zstd-jni unpacks its library to `java.io.tmpdir` at first use. That directory must be writable and must allow loading libraries; with a read-only or `noexec` `/tmp`, point `-DZstdTempFolder=...` to another directory.
- Static musl images are not supported (not tried).
- The libraries for `linux/amd64` and `linux/aarch64` are always part of the image (about 1.8 MB).

The check was shown to work: with the `MorphiumId` of before the fix of #612 it fails and names the ids that two processes created.
