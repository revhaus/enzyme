# Development and releases

How changes reach `main` and how a version reaches Maven Central.

## Branches

- `main` is protected: changes arrive through pull requests with a green CI (`.github/workflows/ci.yml`, every
  matrix row), merged with squash so that `main` has one commit per pull request.
- Work happens on topic branches (`feat/...`, `fix/...`, `perf/...`, `chore/...`); long experiments may live
  on a branch for weeks and merge `main` in from time to time.
- `release/<major>.<minor>.x` branches exist only for patch releases of an older line (below).

## Versions

There is no version in `build.sbt`: sbt-dynver (part of sbt-ci-release) derives it from git.

| state of the checkout | version |
|---|---|
| on the tag `v0.2.0` | `0.2.0` |
| 3 commits after it | `0.2.0+3-1a2b3c4d-SNAPSHOT` |
| uncommitted changes | the above with a timestamp: `0.2.0+3-1a2b3c4d+20260105-1200-SNAPSHOT` |
| no tag yet | `0.0.0+<n>-<sha>-SNAPSHOT` |

So a release is a tag; there is no "bump version" commit. Versioning is early-semver (`versionScheme`):
in `0.y.z` a new `y` may change configuration keys and behaviour, a new `z` only fixes.

## CHANGELOG

CHANGELOG.md follows Keep a Changelog. Every user-visible pull request adds a line under `## [Unreleased]`
(Added / Changed / Fixed / Removed). The release pull request renames that section to the version; the release
workflow fails if the tag has no section and uses the section as the GitHub release notes.

## Releasing a version

1. Pull request "Release X.Y.Z": in CHANGELOG.md rename `## [Unreleased]` to `## [X.Y.Z] - <date>` (add a new
   empty `## [Unreleased]` above it and update the compare links), update the version in the README examples.
   Merge.
2. Tag the merge commit and push the tag:
   ```
   git switch main && git pull
   git tag -s vX.Y.Z -m "Enzyme X.Y.Z"
   git push origin vX.Y.Z
   ```
3. `.github/workflows/release.yml` runs: the tag and CHANGELOG check, the full CI matrix, the packaged jar on
   clean Spark distributions (`scripts/smoke/dist.sh`: 4.3.0, 4.2.1, 4.1.4, 4.0.5, 3.5.0 on Scala 2.12), then waits for an
   approval in the `release` environment.
4. Approve. The `publish` job signs and uploads every matrix row to the Central Portal (`sbt ci-release`,
   `publishSigned` on the root aggregate); the `github-release` job creates the GitHub release with the notes.
5. After 15-30 minutes: `spark-shell --packages io.github.revhaus:enzyme-spark4.1_2.13:X.Y.Z` with the
   README quick start.

A failure before the approval publishes nothing: delete the tag (`git push --delete origin vX.Y.Z`,
`git tag -d vX.Y.Z`), fix through a pull request, tag again. Maven Central never takes a version twice: after
a publish a fix is a new version.

Tags with a suffix (`v0.2.0-RC1`) publish the same way and are marked as pre-releases on GitHub. Tags must be
`vX.Y.Z` or `vX.Y.Z-<pre-release>` (letters, digits, dots); the CHANGELOG section must have that exact heading.

### If publishing fails

A failed `publish` job does not mean nothing was published: Central may have accepted the bundle before the
runner lost the answer. Before anything else, look the version up under Deployments on central.sonatype.com
(or `https://repo1.maven.org/maven2/io/github/revhaus/`).

- **Not there (or the deployment failed validation):** drop a failed deployment in the portal, then re-run the
  failed jobs of the workflow.
- **Published or publishing:** do not re-run `publish` (Central refuses the same coordinates). Finish with the
  GitHub release by hand (the `github-release` job needs a successful `publish`, so re-running it alone
  does not work): `gh release create vX.Y.Z --title "Enzyme X.Y.Z" --notes-file <its CHANGELOG section>
  --verify-tag`. On a later re-run of the whole workflow the job does nothing when the release exists.

## Patch releases of an older line

Only when users of `0.1` need a fix before `0.2` is out:

```
git switch -c release/0.1.x v0.1.0          # once per line
git cherry-pick <the fix's commit on main>   # the fix lands on main first, through a normal pull request
# pull request into release/0.1.x with a CHANGELOG section 0.1.1, then
git tag -s v0.1.1 -m "Enzyme 0.1.1" && git push origin v0.1.1
```

The rule: a fix goes to `main` first and is cherry-picked back, never the other way round.

## A new Spark version

- New patch (4.1.5): bump the version in `build.sbt`; CI and the nightly lowest-patch job cover the line.
  Code changes are rare (an artifact runs on any patch of its minor).
- New minor (4.4): a branch with a new `SparkAxis` row, a shim under `spark/v4.4`, a row in `ci.yml` and the support
  table in README (`testAll` and `scripts/test_all.sh` pick up every matrix row by themselves); the artifact `enzyme-spark4.4_2.13` ships with the next
  release.

## CI

| workflow | trigger | what |
|---|---|---|
| `ci.yml` | pull request, push to `main`, called by `release.yml` | every matrix row |
| `nightly.yml` | daily, manual | lowest patches (`ENZYME_SPARK_VERSIONS="4.1=4.1.0,4.0=4.0.0,3.5=3.5.0"`), Java 21 on the Spark 4 rows, the packaged jar on clean distributions |
| `release.yml` | tag `v*` | the release above |

`ENZYME_SPARK_VERSIONS` also works locally, e.g. `ENZYME_SPARK_VERSIONS=3.5=3.5.0 sbt enzymeSpark352_12/test`.

## Dependencies

Dependabot updates the GitHub Actions weekly. For sbt plugins, test libraries and Spark patches, Scala
Steward can be enabled for the public repository (a pull request to `scala-steward-org/repos`, or the Scala
Steward GitHub Action); until then they are bumped by hand.

## One-time setup (owner)

1. Repository settings: protect `main` (pull request, the `CI` checks required, linear history); enable
   private vulnerability reporting (SECURITY.md).
2. Environment `release` with the owner as required reviewer, and its secrets:
   - `PGP_SECRET`: `gpg --armor --export-secret-keys <key id> | base64` (a key used only for releases;
     the public key on keyserver.ubuntu.com),
   - `PGP_PASSPHRASE`,
   - `SONATYPE_USERNAME`, `SONATYPE_PASSWORD`: a user token from central.sonatype.com (not the account
     password); the namespace `io.github.revhaus` is verified through the GitHub account.
3. Check that `homepage` / `scmInfo` in `build.sbt` name the actual repository.
