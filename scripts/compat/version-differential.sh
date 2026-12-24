#!/usr/bin/env bash
#
# Version differential (MOR-135): what does the previous release answer, and what does the candidate answer, for the
# same generated JDQL texts and for the same written data?
#
#   scripts/compat/version-differential.sh <tag> [--candidate <path>] [--mongo host:port] [--keep]
#
#   <tag>          the previous release (a tag, or any revision), e.g. v6.3.17
#   --candidate    the checkout to compare with (default: the checkout this script lives in)
#   --mongo        a real MongoDB for the data part; without it the data part is skipped
#   --keep         keep the worktree of <tag> and the databases
#
# Environment: COMPAT_TMP (default /tmp) is where the worktree of <tag> and the output directory are created,
# COMPAT_DB_PREFIX (default compat) is the prefix of the two databases, MVN (default mvn) is the Maven to run.
#
# Exit: 0 no difference outside scripts/compat/accepted-differences.tsv, 1 a difference without a line in that file,
# 2 a run was incomplete (that is not a difference) or the call was wrong.
#
# Both sides are built by their own reactor with "mvn -o ... test". Nothing is installed: an artefact of this project
# in ~/.m2 is never used and never written. One Maven runs at a time. Do not run this while the test runner starts:
# it kills every surefire process of the user.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_ROOT="$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel)"
ACCEPTED="$SCRIPT_DIR/accepted-differences.tsv"
JDQL_TEST="morphium-jakarta-data/src/test/java/de/caluga/morphium/data/compat/VersionDifferentialJdqlTest.java"
DATA_TEST="morphium-core/src/test/java/de/caluga/test/compat/VersionDifferentialDataTest.java"
MVN_BIN="${MVN:-mvn}"
TMP_BASE="${COMPAT_TMP:-/tmp}"
DB_PREFIX="${COMPAT_DB_PREFIX:-compat}"

usage() {
	sed -n '3,12p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

die() {
	echo "version-differential: $*" >&2
	exit 2
}

tag=""
candidate=""
mongo=""
keep=0

while [ $# -gt 0 ]; do
	case "$1" in
	--candidate)
		[ $# -ge 2 ] || die "--candidate needs a path"
		candidate="$2"
		shift 2
		;;
	--mongo)
		[ $# -ge 2 ] || die "--mongo needs host:port"
		mongo="$2"
		shift 2
		;;
	--keep)
		keep=1
		shift
		;;
	-h | --help)
		usage
		exit 0
		;;
	-*)
		die "unknown option $1"
		;;
	*)
		[ -z "$tag" ] || die "more than one tag: $tag and $1"
		tag="$1"
		shift
		;;
	esac
done

[ -n "$tag" ] || {
	usage >&2
	exit 2
}

candidate_given=0
if [ -n "$candidate" ]; then
	candidate_given=1
	[ -d "$candidate" ] || die "the candidate $candidate is not a directory"
	candidate="$(cd "$candidate" && pwd)"
else
	candidate="$SOURCE_ROOT"
fi

[ -f "$candidate/pom.xml" ] || die "the candidate $candidate has no pom.xml"
[ -f "$SOURCE_ROOT/$JDQL_TEST" ] || die "missing $JDQL_TEST"
[ -f "$SOURCE_ROOT/$DATA_TEST" ] || die "missing $DATA_TEST"
[ -f "$ACCEPTED" ] || die "missing $ACCEPTED"

if [ -n "$mongo" ] && [[ ! "$mongo" =~ ^[A-Za-z0-9._-]+:[0-9]+$ ]]; then
	die "--mongo wants host:port, not $mongo"
fi

old_commit="$(git -C "$SOURCE_ROOT" rev-parse --verify --quiet "$tag^{commit}")" || die "$tag is not a revision of $SOURCE_ROOT"
safe_tag="${tag//[^A-Za-z0-9._-]/_}"
old_tree="$TMP_BASE/morphium-compat-$safe_tag"
mkdir -p "$TMP_BASE"
out_dir="$(mktemp -d "$TMP_BASE/morphium-compat-out.XXXXXX")"
report="$out_dir/report.txt"
db_old="${DB_PREFIX}_old_$$"
db_new="${DB_PREFIX}_new_$$"

tree_ready=0
databases_written=0
copied=()

# shellcheck disable=SC2317,SC2329  # called by the trap
cleanup() {
	local rc=$?
	trap - EXIT
	set +e

	if [ "$databases_written" -eq 1 ] && [ "$keep" -eq 0 ]; then
		echo "dropping the databases $db_old and $db_new"
		data_run "$candidate" drop "$db_old" "$out_dir/drop-old.out" "$out_dir/drop-old.log" quiet
		data_run "$candidate" drop "$db_new" "$out_dir/drop-new.out" "$out_dir/drop-new.log" quiet
	fi

	local f
	for f in "${copied[@]+"${copied[@]}"}"; do
		rm -f "$f"
		rmdir "$(dirname "$f")" 2>/dev/null
	done

	if [ "$keep" -eq 0 ] && [ "$tree_ready" -eq 1 ]; then
		git -C "$SOURCE_ROOT" worktree remove --force "$old_tree"
		git -C "$SOURCE_ROOT" worktree prune
	elif [ "$keep" -eq 1 ] && [ "$tree_ready" -eq 1 ]; then
		echo "kept: the worktree $old_tree${mongo:+ and the databases $db_old, $db_new}"
	fi

	echo "output: $out_dir"
	exit "$rc"
}

# copy_test <target root> <relative path> <remember for removal: 0|1>
copy_test() {
	local target="$1/$2"

	if [ "$1" = "$SOURCE_ROOT" ]; then
		return 0
	fi

	if [ "$3" -eq 1 ] && [ ! -e "$target" ]; then
		copied+=("$target")
	fi

	mkdir -p "$(dirname "$target")"
	cp "$SOURCE_ROOT/$2" "$target"
}

# check_run <rc> <out file> <log file> <what>: a run that did not finish is not a difference
check_run() {
	local rc="$1" out="$2" log="$3" what="$4" missing lines announced last

	missing="$(grep -o 'the artifact [^ ]* has not been downloaded' "$log" 2>/dev/null | sort -u || true)"
	if [ -n "$missing" ]; then
		echo "run incomplete, not a difference: $what could not be resolved offline:" >&2
		echo "$missing" | sed 's/^the artifact /  /; s/ has not been downloaded$//' >&2
		echo "  log: $log" >&2
		exit 2
	fi

	if [ "$rc" -ne 0 ]; then
		echo "run incomplete, not a difference: $what ended with Maven rc $rc, log: $log" >&2
		grep -E '^\[ERROR\]' "$log" | head -15 >&2 || true
		exit 2
	fi

	last=""
	[ ! -f "$out" ] || last="$(tail -n 1 "$out")"
	if [[ ! "$last" =~ ^#complete\ [0-9]+$ ]]; then
		echo "run incomplete, not a difference: $what wrote no '#complete' line to $out (was the test skipped?), log: $log" >&2
		exit 2
	fi

	announced="${last#\#complete }"
	lines="$(grep -c -v '^#complete ' "$out" || true)"
	if [ "$announced" != "$lines" ]; then
		echo "run incomplete, not a difference: $what announces $announced lines and has $lines in $out" >&2
		exit 2
	fi
}

# jdql_run <checkout> <out file> <log file>
jdql_run() {
	local rc=0

	echo "  mvn test (JDQL recorder) in $1"
	(cd "$1" && "$MVN_BIN" -o -B -pl morphium-jakarta-data -am \
		-Dtest=VersionDifferentialJdqlTest -Dsurefire.failIfNoSpecifiedTests=false \
		-Dtest.includeTags=compat -Dtest.excludeTags=manual \
		"-Dcompat.out=$2" -Dmaven.javadoc.skip=true test) >"$3" 2>&1 || rc=$?
	check_run "$rc" "$2" "$3" "the JDQL recorder in $1"
}

# data_run <checkout> <mode> <database> <out file> <log file> [quiet]
data_run() {
	local rc=0

	echo "  mvn test (data recorder, $2 $3) in $1"
	(cd "$1" && "$MVN_BIN" -o -B -pl morphium-core \
		-Dtest=VersionDifferentialDataTest \
		-Dtest.includeTags=compat -Dtest.excludeTags=manual \
		"-Dcompat.mode=$2" "-Dcompat.db=$3" "-Dcompat.out=$4" \
		-Dmorphium.driver=pooled "-Dmorphium.uri=mongodb://$mongo/$3" "-Dmorphium.database=$3" test) >"$5" 2>&1 || rc=$?

	if [ "${6:-}" = quiet ]; then
		[ "$rc" -eq 0 ] || echo "  WARNING: $2 of $3 ended with Maven rc $rc, log: $5" >&2
		return 0
	fi

	check_run "$rc" "$4" "$5" "the data recorder ($2 $3) in $1"
}

# jdql_classes <old file> <new file>: part, class, key, old answer, new answer, detail
jdql_classes() {
	awk -F'\t' -v OFS='\t' '
		function norm(a) { return (a ~ /^refused:/) ? "refused" : a }
		/^#complete / { next }
		FNR == NR { old[$1 " " $2] = $3; oldmsg[$1 " " $2] = $4; order[++n] = $1 " " $2; next }
		{ new[$1 " " $2] = $3; newmsg[$1 " " $2] = $4; if (!(($1 " " $2) in old)) order[++n] = $1 " " $2 }
		END {
			for (i = 1; i <= n; i++) {
				k = order[i]
				if (!(k in old) || !(k in new)) { print "jdql", "one-side-only", k, (k in old) ? norm(old[k]) : "-", (k in new) ? norm(new[k]) : "-", ""; continue }
				o = norm(old[k]); c = norm(new[k]); detail = ""
				if (o == c) cls = "identical"
				else if (c == "refused") { cls = (o == "rows:") ? "refused-now-empty-before" : "refused-now-rows-before"; detail = new[k] ": " newmsg[k] }
				else if (o == "refused") { cls = "accepted-now"; detail = "before " old[k] ": " oldmsg[k] }
				else cls = "other-result"
				print "jdql", cls, k, o, c, detail
			}
		}' "$1" "$2"
}

# column_classes <part> <column prefix> <file a> <file b>: the column "<prefix>=..." of the same case in two read files
column_classes() {
	awk -F'\t' -v OFS='\t' -v part="$1" -v prefix="$2=" '
		function col(   i) { for (i = 2; i <= NF; i++) if (index($i, prefix) == 1) return substr($i, length(prefix) + 1); return "-" }
		/^#complete / { next }
		FNR == NR { a[$1] = col(); order[++n] = $1; next }
		{ b[$1] = col(); if (!($1 in a)) order[++n] = $1 }
		END {
			for (i = 1; i <= n; i++) {
				k = order[i]; x = (k in a) ? a[k] : "-"; y = (k in b) ? b[k] : "-"
				print part, (x == y) ? "identical" : "different", k, x, y, ""
			}
		}' "$3" "$4"
}

# write_classes <old write file> <new write file>
write_classes() {
	awk -F'\t' -v OFS='\t' '
		/^#complete / { next }
		FNR == NR { a[$1] = $2; order[++n] = $1; next }
		{ b[$1] = $2; msg[$1] = $3; if (!($1 in a)) order[++n] = $1 }
		END {
			for (i = 1; i <= n; i++) {
				k = order[i]; x = (k in a) ? a[k] : "-"; y = (k in b) ? b[k] : "-"
				sub(/^refused:.*/, "refused", x); sub(/^refused:.*/, "refused", y)
				print "data-write", (x == y) ? "identical" : "different", k, x, y, msg[k]
			}
		}' "$1" "$2"
}

# judge <classes file>: adds the verdict (the reason of the accepted file, or NOT ACCEPTED) as the seventh column
judge() {
	awk -F'\t' -v OFS='\t' '
		FNR == NR {
			if ($0 ~ /^#/ || $0 ~ /^[[:space:]]*$/) next
			accepted[$1 FS $2 FS $3 FS $4] = ($5 == "") ? "UNREVIEWED" : $5
			next
		}
		{
			verdict = "-"
			if ($2 != "identical") {
				k = $1 FS $3 FS $4 FS $5
				verdict = (k in accepted) ? accepted[k] : "NOT ACCEPTED"
			}
			print $1, $2, $3, $4, $5, $6, verdict
		}' "$ACCEPTED" "$1"
}

# print_class <judged file> <part> <class> <title>
print_class() {
	local count
	count="$(awk -F'\t' -v p="$2" -v c="$3" '$1 == p && $2 == c' "$1" | wc -l | tr -d ' ')"
	echo
	echo "$4: $count"
	awk -F'\t' -v p="$2" -v c="$3" '$1 == p && $2 == c {
		printf "  %s\n      before: %s\n      now:    %s\n", $3, $4, $5
		if ($6 != "") printf "      detail: %s\n", $6
		printf "      verdict: %s\n", $7
	}' "$1"
}

count_class() {
	awk -F'\t' -v p="$2" -v c="$3" '$1 == p && $2 == c' "$1" | wc -l | tr -d ' '
}

trap cleanup EXIT

echo "version differential: $tag ($(git -C "$SOURCE_ROOT" rev-parse --short "$old_commit")) against $candidate ($(git -C "$candidate" rev-parse --short HEAD 2>/dev/null || echo '?'))"

# 1. the worktree of the previous release
if [ -e "$old_tree" ]; then
	git -C "$old_tree" rev-parse --is-inside-work-tree >/dev/null 2>&1 || die "$old_tree exists and is not a git worktree"
	[ "$(git -C "$old_tree" rev-parse HEAD)" = "$old_commit" ] || die "$old_tree exists and is not at $tag"
	dirty="$(git -C "$old_tree" status --porcelain --untracked-files=all | grep -v -F -e "$JDQL_TEST" -e "$DATA_TEST" || true)"
	[ -z "$dirty" ] || die "$old_tree exists and is not clean (git status), remove it or clean it"
	echo "reusing the worktree $old_tree"
	tree_ready=1
else
	git -C "$SOURCE_ROOT" worktree add --detach "$old_tree" "$old_commit" >/dev/null 2>&1 || die "git worktree add $old_tree $tag failed"
	tree_ready=1
fi

# 2. the two recorders, and nothing else
copy_test "$old_tree" "$JDQL_TEST" 0
copy_test "$old_tree" "$DATA_TEST" 0
if [ "$candidate_given" -eq 1 ]; then
	copy_test "$candidate" "$JDQL_TEST" 1
	copy_test "$candidate" "$DATA_TEST" 1
fi

# 3. JDQL: one Maven after the other
echo "JDQL part"
jdql_run "$old_tree" "$out_dir/jdql-old.tsv" "$out_dir/jdql-old.log"
jdql_run "$candidate" "$out_dir/jdql-new.tsv" "$out_dir/jdql-new.log"
jdql_classes "$out_dir/jdql-old.tsv" "$out_dir/jdql-new.tsv" >"$out_dir/classes.tsv"

if grep -q "$(printf '^jdql\tone-side-only\t')" "$out_dir/classes.tsv"; then
	echo "run incomplete, not a difference: the two sides generated different JDQL texts (see $out_dir/classes.tsv)" >&2
	exit 2
fi

# 4. data: both write, the previous release reads its own data, the candidate reads both
if [ -n "$mongo" ]; then
	echo "data part on $mongo"
	databases_written=1
	data_run "$old_tree" write "$db_old" "$out_dir/write-old.tsv" "$out_dir/write-old.log"
	data_run "$candidate" write "$db_new" "$out_dir/write-new.tsv" "$out_dir/write-new.log"
	data_run "$old_tree" read "$db_old" "$out_dir/old-reads-old.tsv" "$out_dir/old-reads-old.log"
	data_run "$candidate" read "$db_old" "$out_dir/new-reads-old.tsv" "$out_dir/new-reads-old.log"
	data_run "$candidate" read "$db_new" "$out_dir/new-reads-new.tsv" "$out_dir/new-reads-new.log"
	{
		write_classes "$out_dir/write-old.tsv" "$out_dir/write-new.tsv"
		column_classes data-read-typed typed "$out_dir/old-reads-old.tsv" "$out_dir/new-reads-old.tsv"
		column_classes data-read-eq eq "$out_dir/old-reads-old.tsv" "$out_dir/new-reads-old.tsv"
		column_classes data-read-raw stored "$out_dir/old-reads-old.tsv" "$out_dir/new-reads-old.tsv"
		column_classes data-stored stored "$out_dir/new-reads-old.tsv" "$out_dir/new-reads-new.tsv"
		column_classes data-own-typed typed "$out_dir/new-reads-old.tsv" "$out_dir/new-reads-new.tsv"
		column_classes data-own-eq eq "$out_dir/new-reads-old.tsv" "$out_dir/new-reads-new.tsv"
	} >>"$out_dir/classes.tsv"
fi

# 5. the report
judge "$out_dir/classes.tsv" >"$out_dir/judged.tsv"
awk -F'\t' -v OFS='\t' '$7 == "NOT ACCEPTED" { print $1, $3, $4, $5, "UNREVIEWED" }' "$out_dir/judged.tsv" >"$out_dir/not-accepted.tsv"

{
	echo "Version differential: $tag ($(git -C "$SOURCE_ROOT" rev-parse --short "$old_commit")) against $candidate ($(git -C "$candidate" rev-parse --short HEAD 2>/dev/null || echo '?'))"
	echo
	echo "== JDQL: $(grep -c "$(printf '^jdql\t')" "$out_dir/judged.tsv" || true) generated texts, InMemoryDriver =="
	echo "A text is accepted when it returns rows (also none) and refused when it throws; the exception is printed and is not compared."
	echo "Not generated: subqueries, functions, arithmetic, ORDER BY, SELECT and aggregates, UPDATE, DELETE, paging, nested properties, collection fields."
	print_class "$out_dir/judged.tsv" jdql refused-now-rows-before "accepted before and refused now, returned rows before"
	print_class "$out_dir/judged.tsv" jdql refused-now-empty-before "accepted before and refused now, returned nothing before"
	print_class "$out_dir/judged.tsv" jdql accepted-now "refused before and accepted now"
	print_class "$out_dir/judged.tsv" jdql other-result "accepted by both with a different result"
	echo
	echo "identical (same rows, or refused by both): $(count_class "$out_dir/judged.tsv" jdql identical)"
	echo

	if [ -n "$mongo" ]; then
		echo "== Data: MongoDB $mongo =="
		echo "Not covered: @Embedded, @Reference, polymorphic entities, @Version, @Enumerated, encrypted fields, Optional, raw driver writes, the update builder, aggregation."
		print_class "$out_dir/judged.tsv" data-write different "written by one version and refused by the other"
		echo
		echo "(a) the data of $tag, read by $tag (before) and read by the candidate (now)"
		print_class "$out_dir/judged.tsv" data-read-typed different "typed value differs"
		print_class "$out_dir/judged.tsv" data-read-eq different "f(field).eq(value) differs"
		print_class "$out_dir/judged.tsv" data-read-raw different "asMapList() differs"
		echo
		echo "identical: typed $(count_class "$out_dir/judged.tsv" data-read-typed identical), eq $(count_class "$out_dir/judged.tsv" data-read-eq identical), asMapList $(count_class "$out_dir/judged.tsv" data-read-raw identical)"
		echo
		echo "(b) the stored form written by $tag (before) and written by the candidate (now), both read by the candidate"
		print_class "$out_dir/judged.tsv" data-stored different "stored form differs"
		echo
		echo "identical: $(count_class "$out_dir/judged.tsv" data-stored identical)"
		echo
		echo "(c) the candidate on the data of $tag (before) and on the data it wrote itself (now): what an installation with old documents sees next to new ones"
		print_class "$out_dir/judged.tsv" data-own-typed different "typed value differs"
		print_class "$out_dir/judged.tsv" data-own-eq different "f(field).eq(value) differs"
		echo
		echo "identical: typed $(count_class "$out_dir/judged.tsv" data-own-typed identical), eq $(count_class "$out_dir/judged.tsv" data-own-eq identical)"
		echo
	else
		echo "== Data: SKIPPED, no --mongo host:port was given =="
		echo
	fi

	differences="$(awk -F'\t' '$2 != "identical"' "$out_dir/judged.tsv" | wc -l | tr -d ' ')"
	not_accepted="$(wc -l <"$out_dir/not-accepted.tsv" | tr -d ' ')"
	unreviewed="$(awk -F'\t' '$7 == "UNREVIEWED"' "$out_dir/judged.tsv" | wc -l | tr -d ' ')"
	echo "== Summary =="
	echo "differences: $differences, of them accepted with a reason: $((differences - not_accepted - unreviewed)), accepted as UNREVIEWED: $unreviewed, NOT ACCEPTED: $not_accepted"

	if [ "$unreviewed" -gt 0 ]; then
		echo
		echo "UNREVIEWED (in $ACCEPTED without a reason that somebody checked):"
		awk -F'\t' '$7 == "UNREVIEWED" { printf "  %s\t%s\t%s -> %s\n", $1, $3, $4, $5 }' "$out_dir/judged.tsv"
	fi

	if [ "$not_accepted" -gt 0 ]; then
		echo
		echo "NOT ACCEPTED (no line in $ACCEPTED; lines to review and add are in $out_dir/not-accepted.tsv):"
		awk -F'\t' '{ printf "  %s\t%s\t%s -> %s\n", $1, $2, $3, $4 }' "$out_dir/not-accepted.tsv"
	fi
} >"$report"

cat "$report"

# a line of the accepted file that matches no difference: a warning only, the file is shared by several tags
stale="$(awk -F'\t' '
	FNR == NR { if ($2 != "identical") seen[$1 FS $3 FS $4 FS $5] = 1; next }
	$0 ~ /^#/ || $0 ~ /^[[:space:]]*$/ { next }
	!(($1 FS $2 FS $3 FS $4) in seen) { n++ }
	END { print n + 0 }' "$out_dir/judged.tsv" "$ACCEPTED")"
if [ "$stale" -gt 0 ]; then
	echo
	echo "WARNING: $stale line(s) of $ACCEPTED match no difference of this run (expected when the file also serves other tags or the data part was skipped)"
fi

if [ -s "$out_dir/not-accepted.tsv" ]; then
	exit 1
fi

exit 0
