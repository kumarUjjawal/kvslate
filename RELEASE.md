# Release Kvslate

## Set up GitHub

1. Enable GitHub Actions and allow the pinned actions in the release workflow.
2. Create the `release` environment. Add a required reviewer. Permit deployments from `main` and release branches that match `v*.*.x`.
3. Add `CARGO_REGISTRY_TOKEN` to the `release` environment. Give the token permission to update the existing `kvslate` crate.
4. Permit the workflow jobs to use their declared token permissions. If you protect release tags, permit the approved release job to create tags that match `v*`.
5. Permit the repository to create a package in GHCR. If the package exists, give this repository write access in its package settings. For public distribution, set the package visibility to public after the first image appears.

## Publish a release

1. On `main`, set the version in `Cargo.toml` and update `Cargo.lock`. Commit both files.
2. Move the release notes from `Unreleased` to a dated version section in `CHANGELOG.md`. Include the storage format version and known limits. If S3 qualification did not pass for the changes, record that limit.
3. Send the release commit to GitHub. Wait for a successful push run of **Local gates** on that commit.
4. In **Actions**, select **Release** and **Run workflow**. Select the release branch. Enter the version without the `v` prefix. Keep `dry_run` enabled and `backfill` disabled. Check the results and the archives.
5. Run the workflow again with `dry_run` disabled. Approve the publication jobs in the `release` environment.
6. Verify the GitHub release, its three program archives, and `SHA256SUMS`. Verify the crate on crates.io. Inspect the image index in GHCR and check for `linux/amd64` and `linux/arm64`.

If a job fails, rerun the failed jobs in the same run. The workflow checks for the crate, image, and release assets before it publishes them.

Pre-release versions use a suffix such as `-rc.1`. Only a stable release can advance `latest`. Image aliases keep the newest eligible version.

## Publish a patch release

1. Create `vX.Y.x` from the last release tag for that series. For example, create `v0.1.x` from `v0.1.0`.
2. Cherry-pick the corrections. If the branch lacks the release workflow or Docker build files, bring them into the branch.
3. Follow the release steps on `vX.Y.x`. For example, enter `0.1.1` when you run the workflow on `v0.1.x`.

## Add artifacts to an existing release

1. Confirm that the crate version is on crates.io. Confirm that the tag and release are on GitHub. For the initial backfill, use version `0.1.0`.
2. Run **Release** from `main` with `backfill` and `dry_run` enabled. The workflow builds the programs from the tagged source.
3. If the dry run passes, run it again with `dry_run` disabled. Approve the publication jobs. The workflow keeps the existing release notes and attaches the archives and checksum file.
4. Verify the archives, checksums, and image index.
