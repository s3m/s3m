# Releasing

Prepare a signed candidate on `sandbox`, promote the same commit to `develop`
after CI passes, then publish it with `just release`. The release builds both
crates, binary archives, packages, and images from that commit.

- [Release contract](#release-contract)
- [Daily release](#daily-release)
- [When something fails](#when-something-fails)
- [What a release publishes](#what-a-release-publishes)
- [Settings](#settings)
- [First release on this flow](#first-release-on-this-flow)
- [Verifying a release](#verifying-a-release)

## Release contract

1. **Exact commit.** The release builds the commit `develop` points at, and the guard
   requires a successful `CI OK` job from the `develop` push for that exact SHA.
2. **Tag last.** The `X.Y.Z` tag is created by publishing the GitHub release, after every
   build succeeded. There is never a tag to delete or move, and pushing a tag starts
   nothing.
3. **Version sequence.** After the highest stable tag, the next version must be
   the next patch, minor, or major. For example, after 0.26.0 the choices are
   0.26.1, 0.27.0, and 1.0.0.
4. **One version, two crates.** `s3m` and `s3m-core` share the workspace version and `s3m`
   pins `s3m-core` to it. The guard refuses a release where either differs.
5. **One compiler.** The guard resolves Rust `stable` to an exact version once; every Rust
   job of the run, PackageCloud included, installs that version, and the release notes end
   with `Built with Rust X.Y.Z`.
6. **Recovery.** GitHub, crates.io, GHCR, and PackageCloud publish in separate jobs.
   See [When something fails](#when-something-fails) to resume a partial release.

## Daily release

Start with a clean `sandbox` checkout. Commit the changes and the release notes
for the intended version first. The bump uses Git, Bash, jq, Cargo Edit
(`cargo set-version`), Just, and the normal RustFS test prerequisites. Configure
a Git signing key recognized by GitHub. For publication, authenticate `gh` and
use the same GitHub repository for the fetch and push URLs of `origin`.

1. **Bump and push the candidate.** Choose one command. For example, to
   go from 0.25.0 to the 0.26.0 changelog version, use `just bump-minor`.

   | Command | Change | From 0.25.0 |
   | --- | --- | --- |
   | `just bump` | Patch | 0.25.1 |
   | `just bump-minor` | Minor | 0.26.0 |
   | `just bump-major` | Major | 1.0.0 |

   The bump checks the latest stable tag and runs `just test` on the starting
   commit. In a temporary worktree it
   updates the shared Cargo version and the CLI's `s3m-core` requirement,
   runs `cargo update`, and tests the candidate with `just test` again.
   If `CHANGELOG.md` is tracked, the bump replaces `## X.Y.Z Unreleased` or
   `## Unreleased` with s3m's version, emoji, and UTC date. It keeps a
   matching dated heading and adds a dependency update entry when there are
   no pending notes. A numbered pending heading must match the chosen version.
   A successful bump signs the version commit and fast-forwards local
   `sandbox`. Push that exact SHA after reviewing it.

   ```sh
   just bump-minor && candidate=$(git rev-parse HEAD) && git push origin "$candidate:refs/heads/sandbox"
   ```

2. **Check sandbox CI.** Save the full SHA printed by the bump and check
   **CI OK** in the **Test & Build** push run for that SHA on `sandbox`.

3. **Fast-forward develop.** From the bumped checkout, confirm `candidate`
   matches the SHA you checked, then promote it.

   ```sh
   candidate=$(git rev-parse sandbox)
   git push origin "$candidate:refs/heads/develop"
   ```

4. **Check develop CI and publish.** Wait for **CI OK** on the `develop`
   push for the same SHA, then run:

   ```sh
   just release
   ```

   The recipe verifies the develop gate and checks for a Release run for that
   SHA. It reuses a successful run, follows an active run, or retries the
   failed jobs of an existing run once. It dispatches a new run when there is
   no applicable run or version tag. After it succeeds, the recipe rechecks
   the develop gate and fast-forwards `main` to the released commit.

   The workflow uses the release version's `CHANGELOG.md` entry as the
   GitHub release notes and stops before building if the entry is missing,
   empty, duplicated, or still marked Unreleased. Without `CHANGELOG.md`,
   the notes use commit subjects since the previous stable tag. Before
   publishing the draft, the workflow verifies every uploaded asset's
   digest, checks for a crates.io checksum conflict for either crate, and
   checks the stable tags again. After publication it verifies the public
   tag and downloaded assets.

```mermaid
flowchart TD
    S["Signed bump pushed to sandbox"] --> C["sandbox CI OK"]
    C --> D["Fast-forward develop to the tested SHA"]
    D --> CI["develop CI OK"]
    CI --> J["Operator runs just release"]
    J --> G["Guard checks develop SHA, CI, version and main ancestry"]
    G --> B["Build legs: archives, deb, rpm"]
    G --> K["Crates: package and publish dry run"]
    B --> R["Release job: file set, SHA256SUMS, attestation, draft"]
    K --> R
    R --> T["Publish release: GitHub creates the tag at the SHA"]
    T --> V["Check tag and assets"]
    V --> P["Publish s3m-core, then s3m, to crates.io"]
    V --> PC["PackageCloud"]
    V --> I["ghcr.io image: push, check binaries, attest, move tags"]
    P --> W["just release rechecks develop CI"]
    PC --> W
    I --> W
    CI --> W
    W --> M["Operator pushes the SHA to protected main"]
```

## When something fails

Fix the cause, then run `just release` again. It checks for a Release run of
the current `develop` SHA: a run under way is followed, and a completed
failure is retried once on that same run. The retry keeps the resolved Rust
version and can replace a draft owned by that run. It verifies an already
published release and checks the checksum of any crate that crates.io already
holds. For a published version, the recipe uses the publishing run recorded
in the release notes. If it cannot match that run to the same commit, check
the original run on GitHub.

- **Bump failed before the signed commit was promoted.** Correct the reported
  problem on `sandbox` and rerun the same bump.
- **The sandbox push failed.** The signed commit is already local. Inspect
  the error and retry the printed push command with that SHA.
- **Dispatch returned no run ID or the terminal disconnected.** Check Actions
  for the candidate SHA, then run `just release` again to follow it or finish
  moving `main`.
- **Before the tag exists**, run `just release` again to retry the failed
  jobs, or fix the code on `sandbox`, get CI green, advance `develop`, and
  run `just release`. If an earlier run left a draft for that version,
  confirm it has stopped and remove the draft after verifying it is still
  unpublished.
- **After the tag exists** the release is public. Later jobs (the check of
  the published release, crates.io, PackageCloud) are finished by running
  `just release` again: it retries the publishing run's failed jobs.
- **crates.io after the tag.** If only `s3m-core` was published, the retried
  **Publish to crates.io** job verifies `s3m-core` before publishing `s3m`
  and checks both checksums against the release archives.
- **Container image:** the retried `Container image` job does not rebuild an
  `X.Y.Z` image that is already in the registry. It checks that the image
  holds the released binaries, attests it again and moves `X.Y`, `X` and
  `latest` to it.
- **PackageCloud** keeps `continue-on-error: true`, so an outage leaves the run green.
  Open the job's log after each release to see that the packages were pushed.
- **If `just release` stopped before moving `main`**, run it again while
  `develop` points to the released SHA. A run under way is followed, a failed
  run is retried, and a run that already succeeded only rechecks CI and
  fast-forwards `main`. To promote manually, verify that the successful
  Release run, the public tag, and `develop`'s **CI OK** all match that SHA
  before running `git push origin <released-sha>:refs/heads/main`.
- **The guard refuses** a skipped or already tagged version, a mismatched
  `s3m-core` requirement, missing notes in a tracked changelog, a candidate
  missing commits from `main`, or a SHA without a passing `develop` CI gate.

Run `just test-release` to exercise bumps, recovery, and publication checks
with disposable repositories and stub services. The signing fixture uses
`ssh-keygen`.

## What a release publishes

For version `X.Y.Z`, the GitHub release carries:

- `s3m-X.Y.Z-x86_64-unknown-linux-musl.tar.gz`, `s3m-X.Y.Z-aarch64-unknown-linux-musl.tar.gz`
  and `s3m-X.Y.Z-x86_64-apple-darwin.tar.gz`
- `s3m-X.Y.Z-x86_64-pc-windows-msvc.zip`
- `s3m_X.Y.Z-1_amd64.deb`, `s3m_X.Y.Z-1_arm64.deb`, `s3m-X.Y.Z-1.x86_64.rpm` and
  `s3m-X.Y.Z-1.aarch64.rpm`
- `s3m-X.Y.Z.crate` and `s3m-core-X.Y.Z.crate`, the packages sent to crates.io
- `SHA256SUMS` for all of them, plus a build-provenance attestation for every file

The `Container image` job also publishes `ghcr.io/s3m/s3m:X.Y.Z` (and moves `X.Y`, `X`
and `latest`): a `linux/amd64` + `linux/arm64` index built from
[`.github/container/Dockerfile`](container/Dockerfile). It copies the musl binaries out
of the release tarballs, so `/s3m` in the image has the same SHA-256 as in
`SHA256SUMS`; the job fails if it does not. The image gets its own provenance
attestation, stored in the registry. Test & Build builds and smoke-tests the amd64
image on every push, so a broken Dockerfile fails there first.

## Settings

- **Secrets**: `CRATES_TOKEN` (crates.io; publishes both crates), `PACKAGECLOUD_TOKEN`
  and `CODECOV_TOKEN`. The image is pushed with the workflow's own `GITHUB_TOKEN`
  (`packages: write`).
- **`ghcr.io/s3m/s3m`**: GHCR creates the package as private on the first push. Make it
  public once (organization **Packages** → `s3m` → **Package settings** → **Change
  visibility**) and check that it is linked to this repository, so the workflow keeps
  write access.
- **Base image**: the Dockerfile pins `distroless/static-debian13:nonroot` by digest.
  Dependabot ([`dependabot.yml`](dependabot.yml)) opens a pull request against `sandbox`
  when distroless publishes a new digest; the manual refresh command is in the Dockerfile.
- **`main`**: protected, requires the **`CI OK`** check, signed commits and linear history,
  no force pushes or deletions.
- **`develop`**: keep fast-forward only. Pull requests need one approving review and the
  `Format`, `Clippy`, `Check` (which also rejects commits GitHub cannot verify as signed),
  `Test (Linux)` and `Test (Portable) (macOS-latest, stable)` checks, with the branch up to
  date. Admins fast-forward it directly, so those PR-time checks do not block the release
  flow:

  ```sh
  gh api -X PATCH repos/s3m/s3m/branches/develop/protection/required_status_checks --input - <<'JSON'
  {
    "strict": true,
    "checks": [
      { "context": "Test (Linux)", "app_id": 15368 },
      { "context": "Test (Portable) (macOS-latest, stable)", "app_id": 15368 },
      { "context": "Format", "app_id": 15368 },
      { "context": "Clippy", "app_id": 15368 },
      { "context": "Check", "app_id": 15368 }
    ]
  }
  JSON
  ```
- **A tag ruleset** letting `X.Y.Z` tags be created but never moved or deleted:

  ```sh
  gh api -X POST repos/s3m/s3m/rulesets --input - <<'JSON'
  {
    "name": "Release tags",
    "target": "tag",
    "enforcement": "active",
    "conditions": { "ref_name": { "include": ["refs/tags/[0-9]*.[0-9]*.[0-9]*"], "exclude": [] } },
    "rules": [ { "type": "update" }, { "type": "deletion" }, { "type": "non_fast_forward" } ],
    "bypass_actors": []
  }
  JSON
  ```

## First release on this flow

- [ ] **`release.yml` is on `main`.** GitHub only dispatches a workflow whose file exists
      on the default branch. Fast-forward `main` to the first green commit containing it
      (`git push origin <sha>:refs/heads/main`), then run `just release`.
- [ ] `CI OK` exists as a check on a `sandbox` commit.
- [ ] The required checks of `main` are `CI OK`.
- [ ] The secrets exist, and commits are signed and show **Verified** on GitHub.
- [ ] Bump the version on `sandbox`, wait for Test & Build, fast-forward `develop`, run
      `just release`.
- [x] After the first release with an image (0.24.0), make `ghcr.io/s3m/s3m` public.

## Verifying a release

```sh
sha256sum --check --ignore-missing SHA256SUMS
gh attestation verify <file> --repo s3m/s3m --signer-workflow s3m/s3m/.github/workflows/release.yml
gh attestation verify oci://ghcr.io/s3m/s3m:X.Y.Z --repo s3m/s3m --signer-workflow s3m/s3m/.github/workflows/release.yml
```
