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
| A Quarkus application without GraalJS and zstd-jni | builds and starts (#613) |
| zstd-jni (`compressionType` ZSTD on a wire driver) | **does not work**: the image builds, but the first use fails with `UnsatisfiedLinkError: com.github.luben.zstd.Zstd.compressBound`, because the native library of zstd-jni is not part of the image. Morphium raises an `IllegalStateException` that names the library. Use `snappy` or `zlib` in a native image. |
| GraalJS (server-side JavaScript of the InMemoryDriver and PoppyDB: `$where`, `$function`, `mapReduce`) | **does not build with Mandrel**: `Unknown name in option specification: macro:truffle-svm`. Truffle needs a GraalVM distribution that has it; this was not tried with one. Leave `org.graalvm.polyglot` out of a native application. |
| `@Reference(lazyLoading = true)` | does not work (#613) |

Both optional libraries were tried with the script: `--zstd` and `--graaljs` add the library to the application and call it. Both fail as described, which is why they are not part of the workflow (MOR-230 is the task for zstd-jni).

The check was shown to work: with the `MorphiumId` of before the fix of #612 it fails and names the ids that two processes created.
