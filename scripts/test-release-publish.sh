#!/usr/bin/env bash
# Stub GitHub and crates.io so failures can be checked before a tag is created.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
mkdir "$temp/bin"
export PATH="$temp/bin:$PATH"
export GITHUB_REPOSITORY=example/fixture GITHUB_RUN_ID=42 GITHUB_SHA=deadbeef
export PACKAGE=s3m VERSION=1.2.4

cat > "$temp/bin/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> calls
case "$*" in
    'api --paginate --slurp '*'/releases?per_page=100')
        printf '[%s]\n' "$(cat releases)" ;;
    'api --paginate '*'/tags?per_page=100 --jq .[].name')
        printf '%s\n' 1.2.3 99.0.0-rc.1 ;;
    'release create '*)
        assets="$(sha256sum dist/* |
            jq -nR '[inputs | split("  ") | {name: (.[1] | split("/") | last), digest: ("sha256:" + .[0]), state: "uploaded"}]')"
        if [[ "$SCENARIO" == bad-digest ]]; then
            assets="$(jq '.[0].digest = "sha256:wrong"' <<<"$assets")"
        fi
        jq -n --argjson assets "$assets" --rawfile body "$RUNNER_TEMP/notes.md" \
            '[{draft: true, tag_name: env.VERSION, id: 19, target_commitish: env.GITHUB_SHA, $assets, $body}]' > releases
        ;;
    'api -X PATCH '*'/releases/19 '*) touch tagged ;;
    'api -X DELETE '*'/releases/19') echo '[]' > releases ;;
    'api '*"/git/ref/tags/$VERSION "*)
        [[ -f tagged ]]
        echo "$GITHUB_SHA" ;;
    'release download '*) mkdir -p "$5"; cp dist/* "$5/"
        if [[ "$SCENARIO" == changed-download ]]; then echo wrong > "$5/SHA256SUMS"; fi ;;
    *) echo "Unexpected gh call: $*" >&2; exit 1 ;;
esac
STUB
cat > "$temp/bin/curl" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
case "$SCENARIO:${!#}" in
    registry-error:*) echo 503 ;;
    core-conflict:*/s3m-core/*|cli-conflict:*/s3m/*)
        printf '{"version":{"checksum":"%064d"}}\n' 0 > "$6"
        echo 200 ;;
    *) echo 404 ;;
esac
STUB
chmod +x "$temp/bin/gh" "$temp/bin/curl"

for scenario in bad-version bad-digest core-conflict cli-conflict registry-error unrelated changed-download retry-draft success; do
    export SCENARIO="$scenario"
    export RUNNER_TEMP="$temp/$scenario" GITHUB_OUTPUT="$temp/$scenario/outputs"
    VERSION=1.2.4
    [[ "$scenario" != bad-version ]] || VERSION=1.2.5
    mkdir -p "$RUNNER_TEMP/dist" "$RUNNER_TEMP/.github/scripts"
    cd "$RUNNER_TEMP"
    cp "$root"/.github/scripts/{github-release,check-release-version,crates-io-checksum}.sh .github/scripts/
    printf 'Core crate\n' > "dist/s3m-core-$VERSION.crate"
    printf 'CLI crate\n' > "dist/s3m-$VERSION.crate"
    (cd dist && sha256sum -- *.crate > SHA256SUMS)
    echo 'Release notes.' > notes.md
    echo '[]' > releases
    case "$scenario" in
        unrelated|retry-draft)
            body="Other run"
            [[ "$scenario" != retry-draft ]] || body="<!-- Release run $GITHUB_RUN_ID at $GITHUB_SHA -->"
            jq -n --arg body "$body" \
                '[{draft: true, tag_name: env.VERSION, id: 19, target_commitish: env.GITHUB_SHA, $body}]' > releases ;;
    esac
    status=0
    bash .github/scripts/github-release.sh > log 2>&1 || status=$?
    if [[ "$scenario" == success || "$scenario" == retry-draft ]]; then
        [[ "$status" == 0 && -f tagged ]] || { cat log >&2; exit 1; }
        grep -qx "core_checksum=$(sha256sum "dist/s3m-core-$VERSION.crate" | cut -d ' ' -f 1)" "$GITHUB_OUTPUT"
        grep -qx "crate_checksum=$(sha256sum "dist/s3m-$VERSION.crate" | cut -d ' ' -f 1)" "$GITHUB_OUTPUT"
        grep -qF "<!-- Release run $GITHUB_RUN_ID at $GITHUB_SHA -->" notes.md
        [[ "$scenario" != retry-draft ]] || grep -q 'api -X DELETE .*releases/19' calls
    else
        [[ "$status" != 0 ]] || { echo "Release accepted $scenario." >&2; exit 1; }
        case "$scenario" in
            bad-version) grep -q 'After 1.2.3, the next release must be' log ;;
            bad-digest) grep -q 'uploaded draft assets differ' log ;;
            core-conflict) grep -q 'holds s3m-core .* with different bytes' log ;;
            cli-conflict) grep -q 'holds s3m .* with different bytes' log ;;
            registry-error) grep -q 'returned HTTP 503' log ;;
            unrelated) grep -q 'unrelated draft' log ;;
            changed-download) grep -q 'published assets differ' log ;;
        esac || { cat log >&2; exit 1; }
        if [[ "$scenario" == changed-download ]]; then
            [[ -f tagged ]]
        else
            [[ ! -e tagged ]] || { echo "Release tagged despite $scenario." >&2; exit 1; }
        fi
    fi
    echo "Passed: $scenario release"
done
