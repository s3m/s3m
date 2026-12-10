#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

github_repo() {
    local url=$1
    case "$url" in
        git@github.com:*) url=${url#git@github.com:} ;;
        ssh://git@github.com/*) url=${url#ssh://git@github.com/} ;;
        https://github.com/*) url=${url#https://github.com/} ;;
        *) echo "Expected a GitHub.com origin remote." >&2; return 1 ;;
    esac
    url=${url%/}
    url=${url%.git}
    [[ "$url" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] ||
        { echo "Expected a single GitHub owner and repository for origin." >&2; return 1; }
    printf '%s\n' "$url"
}
repo="$(github_repo "$(git remote get-url origin)")"
push_repo="$(github_repo "$(git remote get-url --push --all origin)")"
shopt -s nocasematch
[[ "$repo" == "$push_repo" ]] ||
    { echo "The origin fetch and push URLs must refer to the same GitHub repository." >&2; exit 1; }

git fetch --quiet origin refs/heads/develop
sha="$(git rev-parse FETCH_HEAD)"
bash .github/scripts/ci-ok-status.sh "$repo" "$sha"

runs="repos/$repo/actions/runs"
page="https://github.com/$repo/actions/runs"

# A release of this commit that succeeded only needs main moved, and one that
# is under way is followed: neither is dispatched a second time. The listing
# and the dispatch are two requests, so a run that GitHub does not list yet
# can still be dispatched twice: the runs then go one after the other, and
# the guard of the later one refuses a version that the earlier one tagged.
listed="$(gh api --hostname github.com --paginate --slurp -X GET \
    "repos/$repo/actions/workflows/release.yml/runs" \
    -f "head_sha=$sha" -f branch=develop -f event=workflow_dispatch -F per_page=100 |
    jq -c --arg sha "$sha" '
        if (.[0].total_count // 0) > ([.[].workflow_runs[]] | length)
        then error("GitHub did not list every Release run for this commit.") else . end |
        [.[].workflow_runs[] | select(.head_sha == $sha and .head_branch == "develop")]
    ')" || exit 1
earlier="$(jq -r '
    ([.[] | select(.status == "completed" and .conclusion == "success")] | max_by(.id)) //
    ([.[] | select(.status != "completed")] | min_by(.id)) |
    select(. != null) | "\(.id) \(.status)"
' <<<"$listed")"
conclusion=
if [[ -n "$earlier" ]]; then
    read -r id state <<<"$earlier"
    [[ "$id" =~ ^[0-9]+$ && -n "$state" ]] ||
        { echo "Incomplete Release run metadata for $sha." >&2; exit 1; }
    if [[ "$state" == completed ]]; then
        conclusion=success
        echo "Release run for $sha already succeeded: $page/$id"
    else
        echo "Following the Release run under way for $sha: $page/$id"
    fi
else
    # A version tag at this commit without a run that succeeded is a release
    # that was published but not finished: a new run would be refused, the one
    # that stopped has to be finished. The release names the run that made it.
    tags="$(git ls-remote --tags origin)"
    tag="$(awk -v sha="$sha" '
        $1 == sha && index($2, "refs/tags/") == 1 {
            name = substr($2, 11)
            if (substr(name, length(name) - 2) == "^{}") name = substr(name, 1, length(name) - 3)
            if (name ~ /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/) found = name
        }
        END { if (found != "") print found }
    ' <<<"$tags")"
    if [[ -n "$tag" ]]; then
        publisher="$(gh api --hostname github.com "repos/$repo/releases/tags/$tag" --jq .body 2>/dev/null |
            sed -n "s/.*<!-- Release run \([0-9][0-9]*\) at $sha -->.*/\1/p" | tail -n 1)" || publisher=
        echo "Tag $tag is already at $sha, but no Release run for it succeeded." >&2
        echo "Re-run the failed jobs of the run that published it${publisher:+ ($page/$publisher)}, then run just release again." >&2
        exit 1
    fi
    run="$(gh api --hostname github.com -X POST "repos/$repo/actions/workflows/release.yml/dispatches" \
        -H "X-GitHub-Api-Version: 2026-03-10" -f ref=develop -f "inputs[expected_sha]=$sha")"
    id="$(jq -er '.workflow_run_id | select(type == "number")' <<<"$run")" ||
        { echo "The dispatch returned no run ID. Inspect Actions for $sha before retrying." >&2; exit 1; }
    echo "Release run for $sha: $page/$id"
    # The dispatch returns the run ID before the run can be read; wait up to a
    # minute for it to appear.
    for _ in {1..30}; do
        gh api --hostname github.com "$runs/$id" --silent 2>/dev/null && break
        sleep 2
    done
fi

# Reads of a new run do not agree yet: one finds it and the next answers 404,
# which ends gh run watch. Only the run's own conclusion ends the wait: while
# the run can be read and is not over, the watch is started again, and the
# wait is given up only after a minute of reads that all fail.
if [[ -z "$conclusion" ]]; then
    unread=0
    while (( unread < 30 )); do
        gh run watch "$id" --repo "github.com/$repo" --exit-status || true
        # A failed read prints the error's body, which is not a state.
        if state="$(gh api --hostname github.com "$runs/$id" \
            --jq '"\(.status) \(.conclusion // "")"' 2>/dev/null)"; then
            unread=0
            read -r status result <<<"$state"
            if [[ "$status" == completed ]]; then
                conclusion=${result:-unknown}
                break
            fi
            echo "Release run $id is ${status:-unknown}; watching it again." >&2
        else
            unread=$((unread + 1))
        fi
        sleep 2
    done
fi
case "$conclusion" in
    success) ;;
    "")
        echo "Release run $id cannot be read and may still be going: $page/$id" >&2
        echo "Run just release again to follow it." >&2
        exit 1
        ;;
    *)
        echo "Release run $id ended with $conclusion: $page/$id" >&2
        exit 1
        ;;
esac
bash .github/scripts/ci-ok-status.sh "$repo" "$sha"
git push origin "$sha:refs/heads/main"
