#!/usr/bin/env bash
set -euo pipefail

fail() { printf '%s\n' "$*" >&2; exit 1; }
kind=${1:-}
case "$kind" in patch|minor|major) ;; *) fail "Choose patch, minor or major." ;; esac

cd "$(git rev-parse --show-toplevel)"
start=$(git rev-parse HEAD)
check_checkout() {
    [[ $(git symbolic-ref --quiet --short HEAD) == sandbox ]] || fail "Run the bump on sandbox."
    [[ $(git rev-parse HEAD) == "$start" ]] || fail "The sandbox commit changed during the bump."
    [[ -z $(git status --porcelain) ]] || fail "Commit or stash your changes before bumping."
}

workspace_version() {
    cargo metadata --locked --no-deps --format-version 1 | jq -er '
        (.packages[] | select(.name == "s3m")) as $cli |
        (.packages[] | select(.name == "s3m-core")) as $core |
        ($cli.dependencies[] | select(.name == "s3m-core")) as $pin |
        if $cli.version == $core.version and $pin.req == ("^" + $core.version)
        then $cli.version else error("s3m, s3m-core and its dependency requirement must agree") end'
}

next_version() {
    local major minor patch
    IFS=. read -r major minor patch <<< "$1"
    case "$kind" in
        patch) echo "$major.$minor.$((patch + 1))" ;;
        minor) echo "$major.$((minor + 1)).0" ;;
        major) echo "$((major + 1)).0.0" ;;
    esac
}

check_checkout
previous=$(workspace_version)
stable='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
[[ $previous =~ $stable ]] || fail "Expected a stable workspace version, got $previous."
version=$(next_version "$previous")
git fetch --quiet --tags origin
latest=$(git tag --sort=-version:refname | awk -v stable="$stable" '$0 ~ stable && !seen++ {print}')
if [[ -n $latest && $version != "$(next_version "$latest")" ]]; then
    fail "The next $kind release after tag $latest is $(next_version "$latest"), got $version."
fi

IFS= read -r heading < CHANGELOG.md
dated_heading='^## ([^ ]+) [^ ]+ \([0-9]{4}-[0-9]{2}-[0-9]{2}\)$'
if [[ $heading != "## $version Unreleased" ]]; then
    [[ $heading =~ $dated_heading && ${BASH_REMATCH[1]} == "$version" ]] ||
        fail "Prepare the first CHANGELOG.md section for $version before running the $kind bump."
fi

echo "Testing the starting version $previous..."
just test
check_checkout

# Build and sign separately so any failure leaves sandbox at the tested baseline.
scratch=$(mktemp -d)
candidate="$scratch/candidate"
cleanup() {
    if [[ -e "$candidate/.git" ]]; then
        git worktree remove --force "$candidate"
    fi
    rmdir "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
git worktree add --quiet --detach "$candidate" "$start"
(
    cd "$candidate"
    cargo set-version --workspace --bump "$kind"
    cargo update
    [[ $(workspace_version) == "$version" ]] || fail "Expected workspace version $version."
    if [[ $heading == "## $version Unreleased" ]]; then
        awk -v heading="## $version 🔖 ($(date -u +%F))" 'NR == 1 {$0 = heading} {print}' \
            CHANGELOG.md > "$scratch/changelog"
        mv "$scratch/changelog" CHANGELOG.md
    fi

    echo "Testing the release candidate $version..."
    just test
    [[ $(workspace_version) == "$version" ]] || fail "The candidate version changed during tests."
    git add -- Cargo.toml Cargo.lock CHANGELOG.md
    [[ -z $(git diff --cached --name-only -- . ':(exclude)Cargo.toml' ':(exclude)Cargo.lock' ':(exclude)CHANGELOG.md') &&
       -z $(git diff --name-only) && -z $(git ls-files --others --exclude-standard) ]] ||
        fail "Unexpected files changed during the bump."
    git commit -S -m "Bump version to $version"
)
sha=$(git -C "$candidate" rev-parse HEAD)
check_checkout
git merge --ff-only "$sha"
echo "Prepared $version on sandbox at $sha."
git push origin "$sha:refs/heads/sandbox" ||
    fail "The signed candidate is on sandbox locally. Inspect the push error and retry: git push origin $sha:refs/heads/sandbox"
