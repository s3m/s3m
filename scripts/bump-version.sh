#!/usr/bin/env bash
set -euo pipefail

fail() { printf '%s\n' "$*" >&2; exit 1; }
kind=${1:-}
case "$kind" in patch|minor|major) ;; *) fail "Choose patch, minor or major." ;; esac

cd "$(git rev-parse --show-toplevel)"
start=$(git rev-parse HEAD)
check_checkout() {
    local status
    [[ $(git symbolic-ref --quiet --short HEAD) == sandbox ]] || fail "Run the bump on sandbox."
    [[ $(git rev-parse HEAD) == "$start" ]] || fail "The sandbox commit changed during the bump."
    status=$(git status --porcelain)
    [[ -z "$status" ]] || fail "Commit or stash your changes before bumping."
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
    files=(Cargo.toml Cargo.lock)
    changelog=$(git ls-tree --name-only HEAD -- CHANGELOG.md)
    if [[ -n "$changelog" ]]; then
        bash .github/scripts/changelog.sh release "$version"
        files+=(CHANGELOG.md)
    fi
    cargo set-version --workspace --bump "$kind"
    cargo update
    [[ $(workspace_version) == "$version" ]] || fail "Expected workspace version $version."

    echo "Testing the release candidate $version..."
    just test
    [[ $(workspace_version) == "$version" ]] || fail "The candidate version changed during tests."
    exclusions=()
    for file in "${files[@]}"; do
        [[ -f "$file" && ! -L "$file" ]] || fail "Expected a regular version file: $file."
        git ls-files --error-unmatch -- "$file" >/dev/null
        exclusions+=(":(exclude,literal,top)$file")
    done
    if [[ -n "$changelog" ]]; then
        bash .github/scripts/changelog.sh notes "$version" >/dev/null
    fi
    status=$(git status --porcelain --untracked-files=normal -- . "${exclusions[@]}")
    [[ -z "$status" ]] || fail "Unexpected files changed during the bump."
    git commit -S --only -m "Bump version to $version" -- "${files[@]}"
)
sha=$(git -C "$candidate" rev-parse HEAD)
check_checkout
git merge --ff-only "$sha"
printf 'Prepared %s on sandbox at %s. Push the candidate with:\n  git push origin %s:refs/heads/sandbox\n' \
    "$version" "$sha" "$sha"
