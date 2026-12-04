# cpad

Ingest and process data obtained via public records requests from the Chicago Police Department.

## Development

The preprocessing pipeline is in development, and its input data is unavailable in a public repository. Place input CSVs under `raw/` at the project root, using the source-specific paths in `import/`. Git ignores `raw/`, `db/`, `csv/`, and `private/`.

### Set up R and restore packages

Use R 4.4.1 from the repository root. With `rig`, run `rig add 4.4.1` if the version is missing, then select it in a shell for this project.

```sh
rig run -r 4.4.1 --shell
Rscript --version
```

Alternatively, put the `bin` directory of your R 4.4.1 installation first on `PATH` for this shell. `./make.sh` uses the `Rscript` on `PATH`. For RStudio, open the project with `rig rstudio 4.4.1 cpad.Rproj`.

The project defaults to using the upstream static Rust library for the pinned `polars` 1.14.0. On Apple Silicon with arm64 R, the installer verifies the download's SHA-256 checksum and links the library against R. Use an R-compatible C/C++ toolchain for source package builds, such as the Xcode Command Line Tools on macOS. If the static library is unavailable for your platform, the Rust source build requires Rust 1.95.0 or later.

```sh
Rscript -e 'renv::restore(prompt = FALSE)'
Rscript -e 'renv::status()'
```

### Change dependencies

Declare direct dependencies and their source or version constraints in `DESCRIPTION`. Use `renv::install("package")` or `renv::update("package")` with the package you intend to change. The manifest check loads the pipeline definition and lists targets. It can run before you have the input data. Snapshot and review the lockfile diff after the check passes.

```sh
Rscript -e 'targets::tar_manifest()'
Rscript -e 'renv::snapshot()'
Rscript -e 'renv::status()'
git diff -- DESCRIPTION renv.lock
```
