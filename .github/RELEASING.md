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
3. **Versions only go up.** The version must be untagged and above the latest release.
4. **One version, two crates.** `s3m` and `s3m-core` share the workspace version and `s3m`
   pins `s3m-core` to it. The guard refuses a release where either differs.
5. **One compiler.** The guard resolves Rust `stable` to an exact version once; every Rust
   job of the run, PackageCloud included, installs that version, and the release notes end
   with `Built with Rust X.Y.Z`.
6. **Not atomic.** The release publishes to several places (GitHub, crates.io, GHCR,
   PackageCloud). Each step is safe to repeat, which is what makes a failure recoverable;
   see [When something fails](#when-something-fails).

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

   The bump checks the first changelog heading and the latest stable tag,
   then runs `just test` on the starting commit. In a temporary worktree it
   updates the shared Cargo version and the CLI's `s3m-core` requirement,
   runs `cargo update`, and tests the candidate with `just test` again.
   A matching `## X.Y.Z Unreleased` heading receives an emoji and the UTC
   date. A matching heading already prepared with an emoji and date is kept.
   A successful bump signs the version commit, fast-forwards local `sandbox`,
   and pushes that exact SHA to `origin/sandbox`.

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

   The recipe verifies the develop gate and dispatches the workflow with the
   expected SHA. The workflow checks that SHA again before building. After
   the returned release run succeeds, the recipe rechecks the gate and
   fast-forwards `main` to the released commit.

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

Fix the cause and use **Re-run failed jobs** on the run. Every step is safe to repeat:
finished jobs are not run again, the Rust version stays the one the guard resolved, a draft
release left by a failed run is replaced, an already published release is kept (and
re-checked), and a crate version crates.io already has is skipped.

- **Bump failed before the signed commit was promoted.** Correct the reported
  problem on `sandbox` and rerun the same bump.
- **The sandbox push failed.** The signed commit is already local. Inspect
  the error and retry the printed push command with that SHA.
- **Dispatch returned no run ID or the terminal disconnected.** Inspect the
  Release runs for the candidate SHA before dispatching again.
- **Before the tag exists** nothing is public. Re-run, or fix the code on `sandbox`, get
  CI green, advance `develop` and run `just release` again.
- **After the tag exists** the release is public. Later jobs (the check of the published
  release, crates.io, PackageCloud) are fixed by re-running.
- **crates.io after the tag:** if `s3m-core` was published and `s3m` was not, re-run the
  `Publish to crates.io` job; the already published crate is skipped.
- **Container image:** re-run the `Container image` job. An `X.Y.Z` image that is
  already in the registry is not rebuilt: the job checks that it holds the released
  binaries, attests it again and moves `X.Y`, `X` and `latest` to it.
- **PackageCloud** keeps `continue-on-error: true`, so an outage leaves the run green.
  Open the job's log after each release to see that the packages were pushed.
- **If `just release` stopped before moving `main`**, push it yourself once `develop`'s
  Test & Build is done: `git push origin <released-sha>:refs/heads/main`.
- **The guard refuses** when the version is already tagged, below the latest release, when
  `s3m-core` pin differs, when `develop` does not contain `main`, or when `CI OK` has not
  passed on the commit.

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
