#!/usr/bin/env bash
# Exercise signed bumps and changelog handling without touching the caller's branches.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
export CARGO_NET_OFFLINE=true
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
ssh-keygen -q -t ed25519 -N '' -f "$temp/signing"

bump_fixture() {
    local scenario=$1
    git init -q --bare "$temp/$scenario.origin"
    git init -q -b sandbox "$temp/$scenario"
    cd "$temp/$scenario"
    mkdir -p .github/scripts scripts src crates/s3m-core/src
    cp "$root/scripts/bump-version.sh" scripts/
    cp "$root/.github/scripts/changelog.sh" .github/scripts/
    cat > Cargo.toml <<'TOML'
[workspace]
members = ["crates/s3m-core"]
resolver = "3"
[workspace.package]
version = "0.1.0"
[package]
name = "s3m"
version.workspace = true
edition = "2024"
[dependencies]
s3m-core = { path = "crates/s3m-core", version = "0.1.0" }
TOML
    cat > crates/s3m-core/Cargo.toml <<'TOML'
[package]
name = "s3m-core"
version.workspace = true
edition = "2024"
TOML
    touch src/lib.rs crates/s3m-core/src/lib.rs
    cat > .justfile <<'JUST'
test:
    @if [ "$FAIL_CANDIDATE" = 1 ] && ! git symbolic-ref -q HEAD; then exit 1; fi
bump:
    @bash scripts/bump-version.sh patch
JUST
    case "$scenario" in
        pending|failure)
            printf '## 0.1.1 Unreleased\n* Fix this.\n\n## 0.1.0 🔖 (2026-01-01)\n* Previous.\n' > CHANGELOG.md ;;
        dependency)
            printf '## 0.1.0 🔖 (2026-01-01)\n* Previous.\n' > CHANGELOG.md ;;
    esac
    cargo generate-lockfile --offline
    git config user.name Test
    git config user.email test@example.org
    git config gpg.format ssh
    git config user.signingkey "$temp/signing"
    git add .
    git commit -qm initial --no-gpg-sign
    baseline=$(git rev-parse HEAD)
    git remote add origin "$temp/$scenario.origin"
    git push -q origin sandbox
    git tag 0.1.0
}

for scenario in pending dependency absent failure; do
    bump_fixture "$scenario"
    log="$temp/$scenario.log"
    if [[ "$scenario" == failure ]]; then
        if FAIL_CANDIDATE=1 just bump >"$log" 2>&1; then
            echo "A failed candidate test allowed the bump." >&2
            exit 1
        fi
        grep -q 'Testing the release candidate' "$log"
        [[ "$(git rev-parse HEAD)" == "$baseline" && -z "$(git status --porcelain)" ]]
        [[ "$(git worktree list --porcelain | grep -c '^worktree ')" == 1 ]]
    else
        FAIL_CANDIDATE=0 just bump >"$log" 2>&1 || { cat "$log" >&2; exit 1; }
        git log -1 --format=%B | grep -Fx 'Bump version to 0.1.1'
        git cat-file commit HEAD | grep '^gpgsig .*BEGIN SSH SIGNATURE' >/dev/null
        cargo metadata --locked --no-deps --format-version 1 |
            jq -e '([.packages[].version] | unique) == ["0.1.1"] and
                ([.packages[].dependencies[] | select(.name == "s3m-core") | .req] == ["^0.1.1"])' >/dev/null
        case "$scenario" in
            pending|dependency)
                grep -Eq '^## 0\.1\.1 🔖 \([0-9]{4}-[0-9]{2}-[0-9]{2}\)$' CHANGELOG.md
                expected='* Fix this.'
                [[ "$scenario" != dependency ]] || expected='* Updated dependencies.'
                [[ "$(bash .github/scripts/changelog.sh notes 0.1.1)" == "$expected" ]]
                [[ "$(bash .github/scripts/changelog.sh notes 0.1.0)" == '* Previous.' ]]
                ;;
            absent)
                [[ ! -e CHANGELOG.md ]]
                [[ "$(git diff --name-only HEAD^ HEAD)" == $'Cargo.lock\nCargo.toml' ]]
                ;;
        esac
    fi
    [[ "$(git ls-remote origin refs/heads/sandbox | cut -f1)" == "$baseline" ]] ||
        { echo "The bump moved remote sandbox before review." >&2; exit 1; }
    echo "Passed: $scenario bump"
done

mkdir "$temp/notes"
cd "$temp/notes"
changelog() { bash "$root/.github/scripts/changelog.sh" "$@"; }
printf '# Changelog\n\n## Unreleased\n\n## 0.1.0 🔖 (2026-01-01)\n* Old.\n' > CHANGELOG.md
changelog release 0.1.1
[[ "$(changelog notes 0.1.1)" == '* Updated dependencies.' ]]
cp CHANGELOG.md expected
changelog release 0.1.1
cmp expected CHANGELOG.md

for heading in '## 0.2.0 Unreleased' '## 0.1.1'; do
    printf '%s\n* Ready to ship.\n' "$heading" > CHANGELOG.md
    cp CHANGELOG.md expected
    if changelog release 0.1.1; then
        echo "The bump accepted an invalid changelog heading." >&2
        exit 1
    fi
    cmp expected CHANGELOG.md
done

for contents in '## 0.1.1 Unreleased' '## 0.1.1' $'## 0.1.1\n* Ready.\n## 0.1.1\n* Duplicate.'; do
    printf '%s\n' "$contents" > CHANGELOG.md
    if changelog notes 0.1.1; then
        echo "The release accepted missing, pending or duplicate changelog notes." >&2
        exit 1
    fi
done
echo "Passed: changelog validation"
