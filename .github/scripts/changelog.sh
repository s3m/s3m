#!/usr/bin/env bash
set -euo pipefail

mode=${1:-}
version=${2:-}
if [[ $# != 2 || ! $version =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ||
      ( "$mode" != release && "$mode" != notes ) ]]; then
    echo "Usage: changelog.sh release|notes X.Y.Z" >&2
    exit 1
fi

file=CHANGELOG.md
[[ -f "$file" && ! -L "$file" ]] || { echo "Expected a regular $file." >&2; exit 1; }

if [[ "$mode" == notes ]]; then
    notes=$(awk -v version="$version" '
        /^## / {
            inside = ($2 == version || $2 == "[" version "]")
            if (inside && ($3 == "Unreleased" || ++matches > 1)) {
                print "Expected one released changelog section for " version > "/dev/stderr"
                exit 1
            }
            next
        }
        inside && (started || /[^[:space:]]/) { print; started = 1 }
    ' "$file")
    [[ -n "$notes" ]] || { echo "No changelog notes for $version." >&2; exit 1; }
    printf '%s\n' "$notes"
    exit 0
fi

updated=$(mktemp)
trap 'rm -f -- "$updated"' EXIT
awk -v version="$version" -v date="$(date -u +%F)" '
    function fail(message) {
        print message > "/dev/stderr"
        failed = 1
        exit 1
    }
    function fallback() { print "* Updated dependencies.\n" }
    function close_section() {
        if (target && !has_notes) fallback()
        target = 0
    }
    function heading() { print "## " version " 🔖 (" date ")" }
    /^## / {
        close_section()
        pending = ($0 == "## Unreleased" || ($3 == "Unreleased" && NF == 3))
        matches = ($2 == version || $2 == "[" version "]")
        if (++sections == 1) {
            if (pending) {
                if ($2 != "Unreleased" && !matches)
                    fail("The first CHANGELOG.md section targets " $2 ", expected " version ".")
                heading()
                target = 1
                next
            }
            if (matches) {
                if ($0 !~ /\([0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]\)$/)
                    fail("Expected a dated changelog heading for " version ".")
                target = 1
            } else {
                heading()
                fallback()
            }
        } else if (pending || matches) {
            fail("Expected the pending section for " version " to occur only at the top of CHANGELOG.md.")
        }
    }
    target && !/^## / && /[^[:space:]]/ { has_notes = 1 }
    { print }
    END {
        if (failed) exit 1
        close_section()
        if (!sections) {
            if (NR) print ""
            heading()
            fallback()
        }
    }
' "$file" > "$updated"
cat "$updated" > "$file"
