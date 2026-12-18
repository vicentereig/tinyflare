# Tinyflare CI

The [workflow](../.github/workflows/tinyflare.yml) checks pull requests and pushes to `main`. Manual runs can also enable **clients**. Both jobs use standard Ubuntu 24.04 runners with read-only repository access. [Checkout](https://github.com/actions/checkout/commit/de0fac2e4500dabe0009e67214ff5f5447ce83dd) runs at a fixed commit and discards its credentials. The workflow has no deployment step, registry push, hosted recording or cloud account configuration.

## What runs

* **Rust** installs Rust 1.95.0 with rustfmt and Clippy, fetches the locked crates and runs the [standalone workerd installer](../install-workerd.sh). The installer checks the platform archive's SHA-512 before extracting the binary. Tinyflare needs no Node.js or npm installation.
* The runner creates a Linux network namespace with only loopback, drops back to the runner user and passes a clean environment to [check.sh](../tests/ci/check.sh). The script checks formatting, treats Clippy warnings on all targets as errors, builds both binaries, checks default and companion CLI selection and runs the complete default Cargo suite with two test threads. The integration harnesses use fresh temporary state and ephemeral ports. Cargo works offline after preparation.
* The suite replays the checked-in [conformance cassette](conformance.md). The [coverage check](../tests/conformance/coverage.py) validates evidence against the pinned REST inventory and prints a summary. When the pinned schema exists locally, it also compares the regenerated inventory. CI needs no private recordings or `.data/` directory. Local evidence and public assertions establish no hosted parity.
* **Docker** builds the [release image](../Dockerfile) including its own offline Cargo tests. [Build contexts](https://docs.docker.com/reference/cli/docker/buildx/build/#build-context) pin the Rust and Debian base images by digest. The build needs network access for package installation and dependency downloads. The release test and compilation step runs with `--network=none`. The [image check](../tests/ci/image.sh) starts the packaged entrypoint with no external network or published ports. It verifies non-root execution, workerd, the SQLite file and the default asset Worker's 404 and 405 responses. The packaged `tinyflare-provision` then configures a local Worker that writes an edition to R2. After `docker restart`, the probe discovers the new port and checks the edition through both the persisted and default Workers without reapplying. The container owns the state and is removed on exit.

## Reproduce locally

From the repository root, prepare dependencies once with network access.

```sh
export RUSTUP_TOOLCHAIN=1.95.0
rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal --component rustfmt,clippy
cargo fetch --locked
sh install-workerd.sh
```

Run the checks with the cached dependencies. Local Bash runs inherit the host network. The Linux namespace is set up separately by the workflow.

```sh
bash tests/ci/check.sh
```

To check a local image, use the build step in the workflow or build with the repository Dockerfile, then supply the resulting image ID.

```sh
scratch=$(mktemp -d)
docker buildx build --load --iidfile "$scratch/image" .
bash tests/ci/image.sh "$(cat "$scratch/image")"
```

## Optional independent clients

With **clients** enabled, the runner prepares a Python 3.12 virtual environment and builds the [Rust Worker](../tests/workers-rs/Dockerfile) before network isolation. It runs the PyIceberg reader, selects the exact ignored catalog write test and exercises the compiled Worker locally, after upload and across restart. Missing clients or a renamed test fail the run. The cassette tools stay disabled.

To reproduce on Ubuntu 24.04 x86-64, use a fresh scratch directory and run the workflow's **Prepare optional clients** commands with `RUNNER_TEMP` set to that directory and `RUST_IMAGE` set to the workflow digest. Then run `bash tests/ci/check.sh yes "$RUNNER_TEMP"`.

The [wheel lock](../tests/ci/requirements.txt) targets CPython 3.12 on Linux x86-64. To update it, resolve `pyiceberg[pyarrow]`, `pyarrow` and `s3fs` together in an empty environment for that platform. Download wheels only, review all transitive versions, record each wheel's SHA-256 with `python -m pip hash` and repeat the workflow's hash-checked installation in a fresh environment. Keep the PyIceberg version aligned with the reader. Review image digests alongside changes to either Dockerfile's base tags.
