# Releasing Nabedra

A user request to publish Nabedra starts one manual development release of the thirteen
[ordered crates](../scripts/release/publish_order.txt) to crates.io and the
`nabedra` wheel and sdist to PyPI. Own version preparation, publication and verification
through completion. GitHub Releases and tags, npm, images and platform archives are
separate requests.

## Prepare the version

Use Linux or WSL with the repository's Rust toolchain, Bash, curl, Git, flock, and
Python 3.11+ with `build`, `twine` and venv support. For WSL on Windows, use an LF
checkout. Keep the release state on the Linux filesystem for artifact and build reuse.

```bash
git -c core.autocrlf=false fetch origin main
git -c core.autocrlf=false worktree add -b nabedra/release-prep ../nabedra-release origin/main
cd ../nabedra-release
python3 -m venv ~/.local/share/nabedra-release/venv
source ~/.local/share/nabedra-release/venv/bin/activate
python3 -m pip install build==1.3.0 twine==6.2.0
python3 scripts/release/prepare.py
```

With no argument, preparation checks fetched main, all thirteen crates and PyPI.
When main carries a prepared version ahead of the published versions, use it at
that SHA. Otherwise take the next patch above main and both registries. A partial
release at the current version resumes from its unique retained SHA. If that SHA
cannot be identified, recover it before proceeding.

Pass an explicit version as the sole argument to `prepare.py`. Shared versions
accept `MAJOR.MINOR.PATCH` and `MAJOR.MINOR.PATCH-rc.N`. An explicit version already
on a registry requires the resume procedure and the original SHA.

Run the guides with a release build of that version. Each snippet has to give the output that its page shows.
`--help` says what the script needs, and `PYTHON` is one that has PySpark, mypy and pyright:

```bash
python3 scripts/testing/guides.py --binary server/target/release/nabedra-db --pyspark PYTHON --types PYTHON
```

Commit and merge the version-only change through the usual repository path. The
request authorizes the development publication once that change is on main. Use the
full SHA on main containing the selected version. Recheck the version and changes if
main advanced during preparation.

## Verify and publish

Check out the release SHA with a clean worktree. The Git common directory locates
the original checkout's ignored `.env`. Set `NABEDRA_RELEASE_ENV` to an absolute path
if that file is elsewhere. The publisher reads `CARGO_REGISTRY_TOKEN` and
`PYPI_API_TOKEN` (or `PYPIP_TOKEN`) as literal assignments and supplies each credential
only to its upload command.

```bash
git -c core.autocrlf=false switch --detach "$SHA"
bash scripts/release/publish.sh "$SHA"
```

The publisher builds the wheel and sdist from committed sources, validates both
archives, and installs the wheel in a clean virtual environment. The installed client
creates a table, inserts a row and reads its exact values from the candidate's default OLAP server backed
by a fresh local object store. Cargo verifies packages as it uploads them in dependency order. The
publisher checks crates.io checksums and PyPI filenames and SHA-256 digests.

For a nonpublishing run on a main SHA, pass `--dry-run` before the SHA. Use
`--check-packages` for premerge package verification of a clean branch SHA. Both run
the installed smoke and Cargo's workspace dry run.

## Resume and report

Run the same command with the same SHA after a partial release. Keep the Python
archives and digest record under `${XDG_STATE_HOME:-$HOME/.local/state}/nabedra-release`
or the directory set by `NABEDRA_RELEASE_STATE`. Use the same state directory when
moving a retry to another machine. The publisher verifies the old archives before
skipping matching files and uploads only the missing files. If it reports a mismatch
or yank, stop and identify the conflicting artifact. If an upload landed and the
retained archives were lost, recover the original archives before attempting to
complete that version.

Report the SHA, version, Cargo and PyPI links, and the installed-client result. On a
partial failure, report the visible and outstanding packages with the retained archive
path. Record hands-on preparation and troubleshooting separately from index and
rate-limit waits.
