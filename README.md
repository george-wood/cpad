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

### Build and verify CPAD

Officer linkage also reads these two evidence files from the original data delivery.

- `raw/complaint/clear/clear_cpd_witness.csv`
- `raw/roster/misc/roster_1936-2017_2017-04.csv`

Each project needs the same private UID key across its rebuilds. Restore the existing `private/officer-uid.key` from secure storage. For a project issuing UIDs for the first time, initialize it once with OpenSSL.

```sh
(umask 077 && mkdir -p private && set -C && openssl rand -hex 32 > private/officer-uid.key)
```

The key and `private/officer.parquet` stay in the ignored `private/` directory. Retain the key securely because a different key issues different UIDs. A reviewed `private/officer-uid-registry.csv` can bind a corrected alias to its previously issued UID. Its columns are `first_name`, `middle_initial`, `last_name`, `appointed` (ISO date), `yob`, and `uid`. Back up and restore the registry together with the key if it exists.

```sh
Rscript tests/run.R
./make.sh
```

`targets` tracks the selected input files, linkage code, evidence, and private key inputs. The ten final tables are under `db/`, with match rates in `diagnostics.md`. Compare clean builds by schema and row values with duplicate counts preserved. The order of records and Parquet row groups can vary.

To check reproducibility, prepare two copies of the project with empty output and caches. Give both copies the same raw data, UID key, registry (if present), and locked R packages. Build with different Polars thread counts and compare using Python with DuckDB 2.0.1. The full comparison can use tens of gigabytes of temporary disk space.

```sh
(cd /path/to/build-1 && POLARS_MAX_THREADS=1 ./make.sh)
(cd /path/to/build-2 && POLARS_MAX_THREADS=7 ./make.sh)
python tests/verify-builds.py /path/to/build-1 /path/to/build-2
```

### Linkage columns

- `uid_status` and `uid_reason` report how each officer alias resolved. The lookup compares normalized names, appointment information, and birth year against source aliases and available evidence. Competing identities or insufficient evidence can leave `uid` null. A legacy numeric UID has a different format and may reflect different linkage.
- Every distinct normalized assignment receives an `assignment_row_id`. Records that differ only in editing metadata share that row ID. The nested `assignment_source_rows` records the CSV path and 1-based record number for each occurrence. The raw stage keeps the modifier fields for source audits. The analytical `aid` uses the resolved officer and operational shift fields. An operational shift change creates a new AID. Badge and other released variants sharing that shift keep their own row IDs. `aid_variant_count` and `aid_badge_ambiguous` describe the variants. A startup test checks the versioned assignment IDs against the locked Polars hashing behavior.
- Event matching examines the resolved officer’s eligible shifts within one hour before the start through three hours after the end. It prefers a present-for-duty shift and then the shortest distance to the shift interval. Equal best scores across distinct AIDs leave the event unresolved. `aid_match_status` records the outcome, `aid_candidate_count` counts tied best AIDs, and `strict` is true within one hour of either end of the shift, including the shift itself.
- For legacy contact cards, `uid_contact` uses the packet-relative CSV path and 1-based record number. Pair it with `role` for the officer row. Replacing or reordering records within a file can change these IDs. Stop rows keep the released `CONTACT_CARD_ID` and each officer is taken from the same CSV record as the stop details. Repeated stop IDs and roles can occur.
