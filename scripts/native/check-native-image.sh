#!/usr/bin/env bash
# MOR-225: builds the native image of a small Quarkus application with morphium (quarkus-morphium/native-smoke), starts it twice, and fails if it does not
# start, if it does not store and find its entity, or if the two processes create MorphiumIds that differ in the time only (GitHub #612).
#
# Usage: scripts/native/check-native-image.sh [--zstd | --graaljs | --icu] [--skip-build]
#   --zstd        the application also has zstd-jni and uses it
#   --graaljs     the application also has GraalJS and uses it (does not build with Mandrel, see docs/howtos/native-image.md)
#   --icu         the application also has icu4j and uses it for a collation (not tried yet)
#   --skip-build  use the executable of the last build
#
# The image is built with the GraalVM or Mandrel that is on the PATH (native-image) or in GRAALVM_HOME; without one it is built in the Mandrel
# builder container (Docker): NATIVE_BUILDER_IMAGE names it, default quay.io/quarkus/ubi9-quarkus-mandrel-builder-image:jdk-25.
# Not on Linux, the executable is a Linux executable: it is run in that container too.
# Extra Maven arguments go in MAVEN_ARGS, which Maven (3.9 and later) reads itself.
set -euo pipefail

cd "$(dirname "$0")/../.."

OPTIONAL=""
PROFILE=""
BUILD=1
for arg in "$@"; do
    case "$arg" in
        --zstd) OPTIONAL="zstd"; PROFILE="with-zstd-jni" ;;
        --graaljs) OPTIONAL="js"; PROFILE="with-graaljs" ;;
        --icu) OPTIONAL="icu"; PROFILE="with-icu4j" ;;
        --skip-build) BUILD=0 ;;
        *) echo "unknown argument: $arg" >&2; exit 2 ;;
    esac
done

BUILDER_IMAGE="${NATIVE_BUILDER_IMAGE:-quay.io/quarkus/ubi9-quarkus-mandrel-builder-image:jdk-25}"
MODULE=quarkus-morphium/native-smoke
TARGET="$MODULE/target"

if [ "$BUILD" = 1 ]; then
    mvn_args=(-B -nsu install -DskipTests -Dmaven.javadoc.skip=true -pl "$MODULE,quarkus-morphium/deployment" -am -Dnative)
    if [ -n "$PROFILE" ]; then
        mvn_args+=("-P$PROFILE")
    fi
    if ! command -v native-image >/dev/null 2>&1 && [ -z "${GRAALVM_HOME:-}" ]; then
        echo "no native-image on the PATH and no GRAALVM_HOME: building in $BUILDER_IMAGE"
        mvn_args+=(-Dquarkus.native.container-build=true "-Dquarkus.native.builder-image=$BUILDER_IMAGE")
    fi
    mvn "${mvn_args[@]}"
fi

RUNNER=$(ls "$TARGET"/*-runner 2>/dev/null | head -1 || true)
if [ -z "$RUNNER" ]; then
    echo "FAILED: no native executable in $TARGET" >&2
    exit 1
fi
RUNNER=$(cd "$(dirname "$RUNNER")" && pwd)/$(basename "$RUNNER")

run_image() {
    if [ "$(uname -s)" = Linux ]; then
        "$RUNNER" $OPTIONAL
    else
        docker run --rm --entrypoint /native/"$(basename "$RUNNER")" -v "$(dirname "$RUNNER")":/native:ro "$BUILDER_IMAGE" $OPTIONAL
    fi
}

OUT1=$(mktemp)
OUT2=$(mktemp)
trap 'rm -f "$OUT1" "$OUT2"' EXIT

echo "first start"
run_image > "$OUT1" 2>&1 || { cat "$OUT1"; echo "FAILED: the first start of the native image failed" >&2; exit 1; }
echo "second start"
run_image > "$OUT2" 2>&1 || { cat "$OUT2"; echo "FAILED: the second start of the native image failed" >&2; exit 1; }

cat "$OUT1"
fail=0

for out in "$OUT1" "$OUT2"; do
    grep -q '^SMOKE found true$' "$out" || { echo "FAILED: the entity was not stored and found ($out)" >&2; fail=1; }
    if [ "$OPTIONAL" = js ]; then
        grep -q '^SMOKE js 42$' "$out" || { echo "FAILED: GraalJS did not answer 42 ($out)" >&2; fail=1; }
    elif [ "$OPTIONAL" = zstd ]; then
        grep -q '^SMOKE zstd roundtrip true$' "$out" || { echo "FAILED: zstd-jni did not compress and decompress ($out)" >&2; fail=1; }
    elif [ "$OPTIONAL" = icu ]; then
        grep -q '^SMOKE icu true$' "$out" || { echo "FAILED: the collation did not compare with icu4j ($out)" >&2; fail=1; }
    fi
done

# An id is the time (8 hex digits), the machine, the process and a counter that starts at a random number. The time differs between two starts of
# one image anyway: what must differ is the rest, which is what the processes of an image had in common (#612: the origin was determined when the image
# was built).
ids_of() {
    grep '^SMOKE ids ' "$1" | sed 's/^SMOKE ids //' | tr ',' '\n' | cut -c9- | sort
}

IDS1=$(ids_of "$OUT1")
IDS2=$(ids_of "$OUT2")

if [ -z "$IDS1" ] || [ -z "$IDS2" ]; then
    echo "FAILED: a process created no ids" >&2
    fail=1
elif [ "$(printf '%s\n' "$IDS1" | uniq | wc -l)" -ne "$(printf '%s\n' "$IDS1" | wc -l)" ]; then
    echo "FAILED: a process created an id twice" >&2
    fail=1
elif [ -n "$(comm -12 <(printf '%s\n' "$IDS1") <(printf '%s\n' "$IDS2"))" ]; then
    echo "FAILED: two processes of one image created ids that differ in the time only (same machine, process and counter):" >&2
    comm -12 <(printf '%s\n' "$IDS1") <(printf '%s\n' "$IDS2") >&2
    fail=1
fi

if [ "$fail" = 0 ]; then
    echo "OK: the native image starts, stores and finds its entity, and two processes create different ids${PROFILE:+ (with $PROFILE)}"
fi
exit "$fail"
