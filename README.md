# cpad

Ingest and process data obtained via public records requests from the Chicago Police Department.

## Development

The preprocessing pipeline is in development, and its input data is unavailable in a public repository. Place input CSVs under `raw/` at the project root, using the source-specific paths in `import/`. Git ignores `raw/`, `db/`, `csv/`, `private/`, and the `targets` store `_targets/`.

Each source in `proc/spec.R` has an importer, `import/<name>.R`. Its `path()` lists the CSV files it reads, `columns()` names the raw columns of those files with the names they take, `types()`, where declared, gives the type of each such name that is not text, and `build(files = path())` reads only `files`, a list shaped like `path()`. `tests/test-importers.R` builds each importer from header-only CSVs of its `columns()`. It fails when the result lacks a column that the source's spec entry promises, or when `types()` gives a name that no column takes.

### Set up R and restore packages

Use R 4.6.1 from the repository root. With `rig`, run `rig add 4.6.1` if the version is missing, then select it in a shell for this project or make it the default with `rig default 4.6.1`.

```sh
rig run -r 4.6.1 --shell
Rscript --version
```

Alternatively, put the `bin` directory of your R 4.6.1 installation first on `PATH` for this shell. `./make.sh` uses the `Rscript` on `PATH`. Before anything else, it compares that R with the version recorded in `renv.lock`. It stops when the major or minor version differs and warns when only the patch level differs. The check runs R with `--vanilla`, so the project `.Rprofile` and renv do not start under the wrong R. For RStudio, open the project with `rig rstudio 4.6.1 cpad.Rproj`.

The lockfile pins `polars` 2.1.0 from the `v2.1.0` tag of `pola-rs/r-polars` (commit `8af96e2ecbb8567c67bb50b7677b81a45872e87a`). The project defaults to using the upstream static Rust library for it, which requires R 4.5.0 or later. On Apple Silicon with arm64 R, the installer verifies the download's SHA-256 checksum and links the library against R. Use an R-compatible C/C++ toolchain for source package builds, such as the Xcode Command Line Tools on macOS. If the static library is unavailable for your platform, the Rust source build requires Rust 1.97.0 or later.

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

The key and `private/officer.parquet` stay in the ignored `private/` directory. Retain the key securely because a different key issues different UIDs. A reviewed `private/officer-uid-registry.csv` can bind a corrected alias to its previously issued UID. Its columns are `first_name`, `middle_initial`, `last_name`, `appointed` (ISO date), `yob`, and `uid`. `./make.sh identity-apply` adds the reviewed merges of split identities to it (see [Split identities](#split-identities)). Back up and restore the registry together with the key if it exists.

```sh
Rscript tests/run.R
./make.sh
```

`targets` tracks the selected input files, linkage code, evidence, and private key inputs. The twenty-one final tables, the badge history (`db/badge.parquet`, see [Badge history](#badge-history)), and the tied shift candidates (`db/tie.parquet`, see [Linkage columns](#linkage-columns)) are under `db/`, with match rates and the probable split identities in `diagnostics.md`. Intermediate stages are under `db/stages/`. Hashing the assignment IDs and `accused_id` materializes temporary Parquet copies of the assignment stages and the accused files, with officer names, in the R session's temporary directory. Clean builds from the same inputs produce byte-identical Parquet files, `diagnostics.md`, `validation.md`, and `manifest.tsv`.

Every Parquet file under `db/`, including the stages, and `private/officer.parquet` uses zstd compression at level 3 and row groups of 262,144 rows. Rows are written in a total order. The leading sort key below comes first. Every remaining column follows in schema order, and nulls sort last. Nested columns, such as `assignment_source_rows` and the officer lookup's `sources`, are not part of the order, so a table with a nested column has a unique ID in its key. Before the UID join, the officer's last name, first name, appointment date, and birth year take the place of `uid`. The keys are declared in `proc/spec.R` and applied in `proc/parquet.R`.

The unique key, where a file has one, holds with nulls comparing equal. A source's key with `uid` holds among the rows with a `uid`, from the keyed stage on: an officer without a resolved UID can be several unresolved officers.

| File | Leading sort key | Unique key |
| --- | --- | --- |
| `db/arrest.parquet` and its stages | `dt`, `arrest_id`, `role` | `arrest_id`, `role`, `uid`, among the rows with a `uid` (keyed and event stages) |
| `db/assignment.parquet` | `uid`, `dt_start`, `aid` | `aid`, among the rows with an `aid` |
| `db/stages/keyed/assignment.parquet` | `uid`, `dt_start`, `assignment_row_id` | `assignment_row_id` |
| `db/stages/raw/assignment.parquet` | `last_name`, `first_name`, `appointed`, `yob`, `dt_start`, `assignment_row_id` | `assignment_row_id` |
| `db/award.parquet` | `uid`, `incident_start`, `award_id` | `award_id` |
| `db/stages/raw/award.parquet` | `last_name`, `first_name`, `appointed`, `yob`, `incident_start`, `award_id` | `award_id` |
| `db/badge.parquet` | `star`, `dt_start`, `uid` | `star`, `dt_start`, `uid`, `badge_source`, `dt_end` |
| `db/beat.parquet` | `beat`, `unit`, `dt_start` | |
| `db/complaint.parquet` | `complaint_date`, `complaint_id` | `complaint_id` |
| `db/complaint_accused.parquet` and its stages | `dt`, `complaint_id`, `accused_id` | `accused_id` |
| `db/complaint_allegation.parquet` | `complaint_id`, `accused_id`, `category_code` | `accused_id`, `category_code`, `category` |
| `db/complaint_force.parquet` | `complaint_id`, `force_id` | `complaint_id`, `force_id` |
| `db/complaint_penalty.parquet` | `complaint_id`, `accused_id`, `stage` | `accused_id`, `complaint_id`, `system`, `stage`, `penalty`, `days`, `status`, `code` |
| `db/contact.parquet` and its stages | `dt`, `contact_id`, `role` | `contact_id`, `role` |
| `db/force.parquet` and its stages | `dt`, `force_id` | `force_id`, `uid`, among the rows with a `uid` (keyed and event stages) |
| `db/force_action.parquet` | `force_id`, `person`, `resistance_type`, `action` | `force_id`, `person`, `resistance_type`, `action` |
| `db/force_charge.parquet` | `force_id`, `statute`, `description` | `force_id`, `statute`, `description` |
| `db/force_discharge.parquet` | every column, in schema order | every column |
| `db/force_review.parquet` | `force_id`, `field`, `recommendation` | `force_id`, `field`, `recommendation` |
| `db/force_status.parquet` and its stage | `force_id`, `dt`, `status`, `trr_status` | `force_id`, `status`, `trr_status`, `dt`, `uid`, among the rows with a `uid` (`db/force_status.parquet`) |
| `db/force_weapon.parquet` | `force_id`, `weapon_type`, `caliber`, `description` | `force_id`, `weapon_type`, `caliber`, `description` |
| `db/military.parquet` | `uid` | |
| `db/stages/raw/military.parquet` | `last_name`, `first_name`, `appointed`, `yob` | |
| `db/roster.parquet` | `last_name`, `first_name`, `middle_initial`, `appointed`, `yob` | |
| `db/stages/keyed/star.parquet` | `uid`, `star`, `dt_start` | |
| `db/stages/raw/star.parquet` | `last_name`, `first_name`, `appointed`, `yob`, `star`, `dt_start` | |
| `db/stop.parquet` and its stages | `dt`, `stop_id`, `role` | `stop_id`, `role` |
| `db/tie.parquet` | `uid`, `dt`, `aid` | `uid`, `dt`, `aid` |
| `db/warrant.parquet` and its stage | `date`, `warrant_id`, `role` | `warrant_id`, `role`, `uid`, among the rows with a `uid` (`db/warrant.parquet`) |
| `private/officer.parquet` | `first_name`, `middle_initial`, `last_name`, `appointed`, `yob` | `first_name`, `middle_initial`, `last_name`, `appointed`, `yob` |

To check reproducibility, prepare two copies of the project with empty output and caches. Give both copies the same raw data, UID key, registry (if present), and locked R packages. Build with different Polars thread counts and compare the file digests. The two lists match line for line.

```sh
(cd /path/to/build-1 && POLARS_MAX_THREADS=2 ./make.sh)
(cd /path/to/build-2 && POLARS_MAX_THREADS=7 ./make.sh)
digests() (cd "$1" && find db private/officer.parquet diagnostics.md -type f \( -name '*.parquet' -o -name '*.md' \) | LC_ALL=C sort | xargs shasum -a 256)
diff <(digests /path/to/build-1) <(digests /path/to/build-2) && echo identical
```

When digests differ, the slower logical comparison finds what differs, independent of row order and row groups. It runs the release diff below with nothing allowed to differ, which reports the tables, rows, and linkage columns that differ, and compares `diagnostics.md`, `validation.md`, and `manifest.tsv` byte for byte. It passes when every Parquet file has the same columns and rows in both builds, no officer alias lost or changed its issued UID, and the three records have the same bytes. It takes the release diff's DuckDB options and exit status, and uses Python with DuckDB 2.0.1.

```sh
python tests/verify-builds.py /path/to/build-1 /path/to/build-2
```

To see what a change to the pipeline did to the data, compare the build before it (OLD) with the build after it (NEW). The release diff reports counts, file and column names, and status and reason labels only, so its output can be shared.

```sh
python tests/verify-builds.py diff /path/to/old /path/to/new --allow stop
```

- Files: every Parquet file under `db/` and `private/officer.parquet`, whether it is in both builds and byte-identical, its rows, and its added, removed and retyped columns.
- Rows: for each file whose bytes differ, the rows only in OLD and only in NEW. Where a unique key is declared (in `db/assignment.parquet`, the AID), the keys whose rows changed, added or removed, and the columns that changed. A key with `uid` pairs only the rows with a `uid` and counts the others as rows with a null key. Otherwise, the identifiers on the changed rows.
- Officers: aliases added and removed, aliases whose UID changed, appeared or disappeared, `uid_reason` transitions, and UIDs issued and retired.
- Linkage: in each event table, rows paired on their columns other than the linkage columns, the pairs that gained or lost `uid` and `aid`, and `aid_match_status` transitions.

Every file outside the tables named by `--allow` must have the same columns and rows. A source name covers its stages, `officer` names the lookup, and a path names one file. No officer alias in both builds may lose or change its issued UID unless `--allow-uid-changes` is given. `--rename [TABLE:]OLD=NEW` compares a renamed column under its new name. The exit status is 0 when these expectations hold, 1 when one fails, and 2 when the builds cannot be compared. The script reads sources, stage paths, identifiers, and unique keys from `proc/spec.R` through `Rscript`, so run it from the checkout that built NEW. DuckDB keeps to `--memory-limit` (default 8GB) and spills under `--temp-dir`. On the full database a comparison takes about a minute and can spill about 15 GB. `Rscript tests/run.R` tests both comparisons when `CPAD_PYTHON` names a Python with DuckDB, or `python3` has it, and skips them otherwise.

### Repeats and variants

The event sources (arrest, complaint_accused, contact, force, and stop), complaint, complaint_allegation, complaint_penalty, force_status, and warrant declare `distinct = TRUE` in `proc/spec.R`. `proc/repeats.R` applies one rule to them, in two places. Force first applies its release rule at the keyed stage (see [Use-of-force reports](#use-of-force-reports)), which leaves one row per report and `uid`.

- A source row that repeats another row in every column, officer names included, is kept once. The raw stage drops these repeats when it is written, so `db/stages/raw/<name>.parquet` has none. In the current data this is stop, where some contact cards are released in more than one CSV record that differ only in one officer's star number. The rows of the card's other officers repeat exactly and are kept once.
- A source can also declare columns that may vary, in `vary`. Source rows that are identical in every other column, officer names included, become one row in the raw stage. A varying column keeps its value where all copies agree, with null counting as a value, and is null where they disagree. Exact repeats are the case without varying columns. Stop declares `star`, so the officer listed on one card in one role with two star numbers has one row with a null `star`. Neither number can be preferred: in the assignment records, most of these officers worked shifts under both star numbers within 30 days of the stop, and the others under neither. Stop is then unique by `stop_id` and `role`, which `proc/spec.R` declares as its unique key.
- After the UID join replaces the officer names, the keyed stage applies the same rule to the rows with a non-null `uid`, before AID linkage, and the event table keeps the keyed rows. Rows that are identical in every column other than `uid_reason` and the columns a source declares in `keyed_vary` become one row. It keeps their `uid_reason` where they agree. When they reach the officer through different `uid_reason` values, the reason is `officer_aliases`, as in the officer lookup. A `keyed_vary` column keeps its value where all copies agree, with null counting as a value, and is null where they disagree. A row that repeats another in every column is the case where nothing differs. In the current data, one officer is listed twice on an arrest in one role under two middle initials that resolve to the same UID, often through different `uid_reason` values. Arrest declares `race`, which differs between the two listings of some of these officers. Warrant declares `star`, `unit`, and `beat_assignment`, because one officer listed more than once in one role on a warrant can carry different values in them. Force status declares `star` and `rank`, because the older TRR releases can list one member twice in one action with two stars, and sometimes two ranks. Arrest and warrant are then unique by identifier, `role`, and `uid` among the rows with a `uid`, and force status by `force_id`, `status`, `trr_status`, `dt`, and `uid`, which `proc/spec.R` declares as their unique keys. The warrant and force status keyed stages run after the UID join and the star + date fallback.
- Rows with a null `uid` that become identical only because the names were dropped are all kept, because they can be different unresolved officers.

A row that differs from every other row in a column outside the columns that may differ, with null counting as a value, is never dropped or changed. The arrest importer also merges rows that are identical after its own parsing, before it joins its input files. Assignment keeps every occurrence of a released record in `assignment_source_rows` instead. For each distinct source, the `repeats_raw_<name>` target counts the importer's rows and the rows that the raw stage drops as exact repeats or collapses as variants, from the importer alone. The `removed_<name>` target adds the rows that the release rule supersedes, for force, and the rows that the keyed stage drops as exact repeats or collapses as variants. `validation.md` reports the repeats and the variants separately.

### Checks and build records

After every table and the officer lookup are built, `./make.sh` checks the files with `proc/integrity.R` and writes the counts to `validation.md`. Any failed check stops the build with a list of every failed check, after the report is written. The checks are:

- `uid` is null or 16 lowercase hexadecimal characters. `aid` is null or 24, and `assignment_row_id` is always 24.
- Every non-null `uid` is in `private/officer.parquet`. `uid` is non-null exactly when `uid_status` is `resolved`, and `uid_status` and `uid_reason` are never null.
- `aid` is unique among the non-null rows of `db/assignment.parquet`. Outside the event tables, `aid` is null exactly when `uid` is null.
- In each event table, every non-null `aid` is a shift in `db/assignment.parquet` with the event's `uid`, and the event time is inside the linkage window that `proc/aid.R` uses. `aid` is non-null exactly when `aid_match_status` is a `matched_*` status, and `aid_match_status` takes only the values `proc/aid.R` produces. Of the rows that are `no_assignment_records` or `no_eligible_assignment`, the `no_assignment_records` rows are exactly those whose `uid` has no eligible shift in `db/assignment.parquet`, and every `no_eligible_assignment` row has a `uid` with at least one.
- In each event table, every linked shift is eligible. `strict` is true exactly on the `matched_strict` rows, false exactly on the `matched_loose` rows, and otherwise null, and on the linked rows it is true exactly when the event time is inside the strict window that `proc/aid.R` uses. `aid_candidate_count` is never null, is 1 exactly when `aid` is non-null, and is above 1 exactly on the `ambiguous_assignment` rows.
- The identifier and unique key that `proc/spec.R` declares for each source hold in its raw, keyed, and event stages. A key with `uid` holds among the rows with a `uid`, in the keyed and event stages. Officer aliases are unique by first name, middle initial, last name, appointment date, and birth year, with nulls comparing equal.
- In the officer lookup, `sources` lists at least one source or else only labels, and names only the sources in `proc/spec.R` and the labels `clear`, `derived`, and `registry`, sorted and each once. `uid_sources` names only sources, sorted and each once. It is the union of the source names in `sources` over the aliases with the row's `uid`, or in the row's own `sources` when `uid` is null.
- No row of a distinct source's raw stage repeats another row in every column, and no two of its raw rows agree in every column outside its `vary` columns. In its keyed and event stages, no row with a non-null `uid` repeats another row, and no two such rows agree in every column outside `uid_reason` and its `keyed_vary` columns.
- The tied candidates are unique by `uid`, `dt`, and `aid`, with no null. Every `ambiguous_assignment` row of an event table has `aid_candidate_count` rows in `db/tie.parquet` for its `uid` and `dt`, every pair of `uid` and `dt` there is that of an `ambiguous_assignment` row, and every `aid` there is an eligible shift of the row's `uid` whose linkage window contains `dt`.
- The badge history has a whole-number star, a start date, and an `as_of` date on every row. Each row ends, if at all, on or after its start, and no row starts or ends after its `as_of`. `badge_source` names a declared release or observed source. Observed rows have a `uid` and `days`, and no `star_type`. The unique key holds, `overlap` matches a recomputation, and the rows reconcile with the keyed star stage, less the rows left out, and with the distinct officer and star pairs of each observed source.
- For each badge consumer, `uid_reason` is `badge_date` exactly on the rows that the star + date rule resolves when rerun from the raw stage, with the same `uid`. Where the keyed stage of a distinct consumer merges such rows, the merged row is `badge_date` when every copy is one of them and `officer_aliases` when a copy is resolved by name. On the consumer's rows resolved by name, the rule meets the consumer's `floor` (see [Star + date fallback](#star--date-fallback)).
- Every value of a column that a source declares in `references` is in the last stage of the source it names, and a null counts as a violation. The column is the unique key or the identifier of that source. A reference with `where` covers only the rows with the given values in other columns. In the current data, every `complaint_id` of the accused, allegation, penalty, and force-link tables is in `db/complaint.parquet`, every `accused_id` of the allegation and penalty tables is in `db/complaint_accused.parquet`, and every `force_id` of the action, charge, weapon, discharge, status, and review tables and of a `db/complaint_force.parquet` row whose `source` is `force` or `both` is in `db/force.parquet`.
- A source declared with `releases` has one row per record and release in its raw stage, of a release that its rule lists, and the rows of one record agree in the rule's `agree` columns, with null equal to null. For force these are `rd`, `cb`, `event`, `dt`, and `beat`, so one `force_id` names one incident. Its keyed and event stages keep every record of the raw stage, and a row with a null `uid` is the only row of its record.
- Each source has the same number of rows at its raw, keyed, and event stages, net of the exact repeats that a distinct source drops, the variants it collapses, and the rows that a release rule supersedes. The raw stage of a distinct source has the importer's rows less the repeats it dropped and the variants it collapsed, and its keyed and event stages have the raw rows less the rows that its release rule superseded and the repeats with a non-null `uid` that the keyed stage dropped and the variants it collapsed. The `removed_<name>` targets count the dropped and collapsed rows, so these checks stay exact. `db/assignment.parquet` has one row per distinct keyed `aid` plus the keyed rows without one, and `db/stages/keyed/assignment.parquet` lists as many source references in `assignment_source_rows` as the raw stage.

`validation.md` also lists, for each table, its rows, distinct identifiers, null `uid` and `aid`, fully duplicate rows, the exact repeats that the stage dropped, and the variants that it collapsed. For force, it counts the raw rows by release, the rows that the release rule supersedes, the rows of `db/force.parquet` by `release`, the reports by their number of rows, and the rows with a null `uid`. For the weapon, discharge, status, and review tables, it lists their importers' counts by release: the rows read, the rows left out because their report is in no report file, the free-text values set to null because they hold a line break, the p456008 discharges that take a p046360 description, and the status rows with a redacted member (`tally` in `proc/spec.R`). For the officer lookup, it counts the officers by number of supporting sources, the officers in assignment or roster, those in neither but in other sources, and the aliases in no source by label (see [Officer lookup](#officer-lookup)). For the badge history, it counts the rows by source, the roster rows left out, the rows without a `uid` or with `overlap`, and the star-days that two or more holders share, and for each badge consumer the outcomes of the fallback with its coverage and precision. It holds counts only. After validation passes, `./make.sh` writes `manifest.tsv`. It has one tab-separated line per file, sorted by path, with the columns `role` (`input` for each file under `raw/` that the pipeline reads, `output` for each Parquet file under `db/`), `path`, `bytes`, `rows` (outputs only), and `sha256`. The input digests are recomputed only when the files that an input target tracks change. Neither file depends on the build directory, the date, or the thread count.

`diagnostics.md`, `validation.md`, and `manifest.tsv` are the tracked records of a build. To confirm that a build matches the committed reference, build and then check that Git reports no change to them.

```sh
./make.sh
git status --short -- manifest.tsv validation.md diagnostics.md
git diff -- manifest.tsv validation.md diagnostics.md
```

Changed `input` lines mean the raw data differ. Changed `output` lines with unchanged inputs mean that the code or the R environment produced different bytes. `manifest.tsv` leaves out `private/`, so compare `private/officer.parquet` with the digest recipe above.

`./make.sh outdated` lists the targets that `./make.sh` would rerun, or reports that nothing is outdated. Input targets discover their files when they run, so a build always reruns them. The command therefore reruns only the input targets first, which updates their record of the input files in `_targets/` and writes no output, and then judges every other target against that record. A changed raw input or a new file that an importer would select makes its dependent targets outdated. Code is tracked through the `box` modules that the target commands use. `targets` hashes each module together with the modules it imports, so a change to a module file makes outdated every target whose command uses that module or a module that imports it, directly or through other modules, and the targets downstream of them. A module's hash includes its source references, which include the module file's modification time and the project directory. Touching a module file without changing it, or moving the project to another directory, therefore also marks the dependent targets outdated.

### Linkage columns

- `uid` identifies an officer with 16 lowercase hexadecimal characters. `uid_status` and `uid_reason` report how each officer alias resolved. The lookup compares normalized names, appointment information, and birth year against source aliases and available evidence. All aliases of one profile (first name, last name, appointment date, and birth year) share one UID, whatever their middle initials. Evidence of two people overrides this: two or more CLEAR employee numbers, a supplemental roster collision, two or more registry UIDs or a registry conflict, or verified aliases with different UIDs. Then only aliases with their own CLEAR or registry evidence resolve. An undated alias takes the UID of its name and appointment date when they have one birth year, through the dated alias with the same middle initial or, for a middle initial not seen there, when every dated alias has the same UID. With several birth years, it takes the UID only when every dated alias has the same one, as after a reviewed merge, with `uid_reason` `multiple_birth_years_one_uid`, and otherwise stays unresolved with `multiple_birth_years`. `uid_reason` is `middle_initial_variant` for aliases that resolve only through the shared profile, which with several birth years includes every undated alias once a dated alias is such a variant. Treating those aliases as unresolved, with reason `conflicting_middle_initial`, reproduces the stricter rule that requires evidence for every middle-initial variant. A placeholder that a source prints in place of an officer's name identifies no officer. In the current data, it is the first name `POLICE` and last name `OFFICER` of the roster release p058155, and `proc/officer.R` declares it. An alias with a placeholder name has no UID, with `uid_status` `unmatched` and `uid_reason` `placeholder_name`, even when its key is incomplete. It forms no profile, so the lookup adds no alias without a middle initial for it, and a registry row with a placeholder name stops the build. Competing identities or insufficient evidence can leave `uid` null. In a badge consumer, the star number and date can then resolve the row, with `uid_reason` `badge_date` (see [Star + date fallback](#star--date-fallback)). A legacy numeric UID has a different format and may reflect different linkage.
- Assignment has three stages. `db/stages/raw/assignment.parquet` has one row for every distinct normalized released record, with officer names. Records that differ only in editing metadata share that row. Its `assignment_row_id` identifies the record. The nested `assignment_source_rows` lists the CSV path, 1-based record number, and modifier fields of each occurrence. `db/stages/keyed/assignment.parquet` keeps the same rows and row IDs. It replaces the names with the UID columns, keeps only the path and record number in `assignment_source_rows`, and adds `aid`. This stage links each shift to its released records.
- `aid` identifies one operational shift of a resolved officer. It uses the UID and the operational shift fields, so an operational shift change creates a new AID. Badge and other released variants of one shift share the AID. `aid_variant_count` counts the variants and `aid_badge_ambiguous` is true when their badge numbers (`star`) differ. Rows without a resolved UID have a null AID.
- `db/assignment.parquet` has one row per AID, plus the rows with a null AID, unchanged. It omits `assignment_row_id` and `assignment_source_rows`. The AID fields are the same for every variant of a shift. Each other column keeps its value when all variants agree, with null counting as a value, and is otherwise null. When variants resolve through aliases with different `uid_reason` values, the reason is `officer_aliases`, as in the officer lookup.
- Event matching examines the resolved officer’s eligible shifts within one hour before the start through three hours after the end. It prefers a present-for-duty shift and then the shortest distance to the shift interval. Equal best scores across distinct AIDs leave the event unresolved, and `db/tie.parquet` lists the tied AIDs: one row per candidate, with `uid`, `dt`, and `aid`, sorted by them. Join it to an event table on `uid` and `dt`. The candidates depend only on the officer and the time, so a pair that several event tables share appears once. A shift in `db/assignment.parquet` is eligible when it has an AID, start and end times, and a duty status, and ends after it starts. `aid_match_status` records the outcome: `unresolved_uid` without a resolved officer, `missing_event_time` without an event time, `no_assignment_records` when the officer has no eligible shift on any date, `no_eligible_assignment` when the officer has eligible shifts but none whose window contains the event, including events outside the assignment window, `ambiguous_assignment` for a tie, and `matched_strict` or `matched_loose` for a link. `aid_candidate_count` counts tied best AIDs, the rows of the tied event in `db/tie.parquet`, and `strict` is true within one hour of either end of the shift, including the shift itself. `diagnostics.md` reports the shares of `no_assignment_records` and `no_eligible_assignment` among the events with a `uid` and a time in the assignment window, and the rows and officer-time pairs of `db/tie.parquet` with the share of pairs whose candidates all have the same start and end.
- For legacy contact cards, `contact_id` uses the packet-relative CSV path and 1-based record number. Pair it with `role` for the officer row. Replacing or reordering records within a file can change these IDs. Stop rows keep the released `CONTACT_CARD_ID` as `stop_id`, and each officer is taken from the same CSV record as the stop details. Pair it with `role` for the officer row: stop is unique by `stop_id` and `role`. Where the release lists an officer on one card in one role with two star numbers, the row has a null `star` (see [Repeats and variants](#repeats-and-variants)).

### Use-of-force reports

The force tables come from the tactical response report (TRR) files of four releases under `raw/trr/`: p046360, p456008, p461899, and p583646. `proc/force_files.R` reads them for the seven force importers. Each release has a report file (`_0`, or `_1` in p583646), an action file (`_2`), a discharge file (`_3`), a charge file (`_4`), a subject weapon file (`_5`), and a status file (`_6`). p583646 also has a review file (`_7`). In the older releases `_7` holds release notes. The other files are not read. p461899 lists no weapon, no discharge, and no status. A report names one officer, and a report can be in two releases.

- `db/force.parquet` is an event table with one row per report and officer `uid`, unique by `force_id` and `uid` among the rows with a `uid`. The importer gives one row per report and release, with the release in `release`. The raw stage keeps every release's row, with the officer's names, so that every release's spelling of the officer feeds the officer lookup. After the UID join, the release rule (`releases` in `proc/spec.R`, applied by `proc/releases.R`) makes one row of the rows of one report and `uid`. The releases from the newest are p583646, p461899, p456008, and p046360. The officer columns (`middle_initial`, `gender`, `race`, `age`, `appointed`, the assigned unit, unit detail and beat, `rank`, `duty_status`, `officer_injured`, `in_uniform`, and the current rank, unit and beat) and the UID columns come from the newest release that names that `uid`. The other columns come from the report's newest release, which `release` names. A report that no release resolves keeps one row, from its newest release, with a null `uid`. A row with a null `uid` is dropped when another release resolves the report. A report keeps two rows when its releases name its officer under two UIDs. In the current data there are 84,584 rows for 84,565 reports: 19 reports have two rows and 213 rows have a null `uid`.
- p456008 holds 1,337 reports of p583646 a second time, in a coded layout, under the p583646 ID plus 2,000,000. A p456008 report is such a copy when its ID is 2,000,000 or more, p583646 has a report with the ID 2,000,000 lower, and the two agree in `rd`, `cb`, `event`, `dt`, and `beat`, with null equal to null, as the importer parses them (`copy` in `proc/force_files.R`). These fields identify the incident. The officer's names are left out because a copy can name the officer where p583646 redacts the name. A copy takes the ID of its p583646 report in every force table: it is that report in an older release. A p456008 report with such an ID that is no copy keeps its ID. In the current data 4 do, and p583646 has no report at their lower ID. The released ID of one copy is also the ID of an unrelated p583646 report, which names that report alone once the copy takes its own ID. `diagnostics.md` counts the reports in both releases and the reports that keep an ID of 2,000,000 or more.
- A boolean is true for `Y`, `Yes`, `True`, or `TRUE` and false for any other value, and null when blank (`true_tokens` in `proc/force_files.R`). p461899 writes the officer's injury and the subject's armed and injury columns as `Yes` and `No`, and its other booleans as `Y` and `N`. The other releases write `True` and `False`.
- Every text column read from the TRR files loses its leading and trailing whitespace, such as a trailing space or tab, and a value with nothing left is null (`trimmed()` in `proc/force_files.R`). Whitespace inside a value stays, the booleans and dates are parsed from the released values, and the officer's names stay as released (`untrimmed`), because the officer lookup cleans them itself.
- `db/force_action.parquet` has one row per action of a report: a member or subject action (`person`) under one `resistance_type`, with `action` and `description`, unique by `force_id`, `person`, `resistance_type`, and `action`. `description` is the free text of an `OTHER (SPECIFY)` or `PERCEIVED AS (SPECIFY)` action, cut at 30 characters, in p046360 and p456008 only. A report's actions come from the newest release whose action file lists it. A row with every action column null records no action and is left out, so a report without an action has no row. In the current data there are 636,639 rows in 84,529 reports.
- `db/force_charge.parquet` has one row per charge against the report's subject, with `statute` and its `description`, unique in every column with nulls comparing equal. A report's charges come from the newest release whose charge file lists it. The charge file's CB and RD numbers are left out, because they are the report's own. The build stops when a charge row has another CB or RD number than its report, or no report in its release. In the current data there are 235,860 rows in 76,012 reports.
- `db/force_weapon.parquet` has one row per report, `weapon_type`, `caliber`, and `description` of the weapons or force that the subject used, unique in these columns with nulls comparing equal. `listings` counts the rows of the weapon file that the row stands for. A report's weapons come from the newest release whose weapon file lists it. `caliber` is in the older releases only, and `description` is free text. p583646 writes 12 weapon types. It has `CHEMICAL WEAPON`, `TASER / STUN GUN`, and `VEHICLE`, which the older releases lack, and lacks their `FIREARM - SHOTGUN`, `VERBAL THREAT (ASSAULT)`, and the two `VEHICLE - ...` types. In the current data there are 58,329 rows in 39,022 reports. 1,161 rows have `listings` above 1: 1,160 `HANDS/FISTS` rows without a description, which p583646 lists on several rows, and one `OTHER (SPECIFY)` row whose two rows differ only in edge whitespace.
- `db/force_discharge.parquet` has one row per weapon discharge of the report's officer: a Taser, chemical weapon, or firearm. Its columns are `weapon_type`, `description`, `make`, `model`, `barrel_length`, `caliber`, `shots`, `reloaded`, `cartridges_reloaded`, `handgun_worn`, `handgun_drawn`, `reload_method`, `sight_used`, `protective_cover`, `distance`, `object_struck`, and `position`, in the order of the older releases' file. It is unique in every column, with nulls comparing equal. A report's discharges come from the newest release whose discharge file lists it. `reloaded` and `sight_used` are booleans, read from `True` and `False`, and `shots` and `cartridges_reloaded` are whole numbers. Every release writes them so, and the build stops on any other value. `description`, `model`, `barrel_length`, `reload_method`, and `protective_cover` are free text. p583646 lacks `description`, `barrel_length`, and `caliber`, and its `cartridges_reloaded`, `handgun_worn`, `handgun_drawn`, `reload_method`, `sight_used`, `protective_cover`, `distance`, and `position` are null on every row. It writes `object_struck` as `SUBJECT`, `OBJECT`, `UNKNOWN`, `ANY OTHER COMBINATION`, or `OTHER PERSON`, where the older releases write `PERSON`, `OBJECT`, `UNKNOWN`, or `BOTH`, and p456008 also `ANIMAL`. It names the firearm makes differently from the older releases. In the current data there are 10,525 rows in 10,403 reports.
- The discharge file of p456008 is shifted one column to the left from `WEAPON_TYPE_DESCR` on. Each of those columns holds the value of the next, the last column is empty, and the description is lost. The importer shifts every p456008 row back and stops unless the last column is empty on every row and the column before it is filled on some (`repair` in `import/force_discharge.R`). Shifted back, the booleans and whole numbers must also read as such. A p456008 row then takes the description of the p046360 rows of its report that equal it in every other column, with nulls comparing equal, when they hold one distinct description. Otherwise its description is null. In the current data, 9,016 reports have one row in both releases. As released, 1,048 of these pairs differ outside the description. Shifted back, 4 differ, each in one free-text column: 3 in `model` and 1 in `barrel_length`. All 52 p046360 rows with a description pass it to their p456008 row, the newest release of each of their reports.
- `db/force_review.parquet` has one row per report, `field`, and `recommendation` of the reviews of a report, from the review file of p583646, the only release that has one. `field` names its column: `district_member` (`DISTRICT_MEM_RECOMMEND`), `district_supervisor` (`DISTRICT_SUP_RECOMMEND`), `fru` (`FRUREC`), `fru_district_actions` (`FRURECDISTACTIONS`), `fru_education_training` (`FRURECEDUCATIONTRAIN`), and `review_panel` (`REVPANELREC`). The release notes do not define them. Each column holds a list of options joined by a comma and a space. The table has one row per option, as released, and the options of each column are declared (`recommendations` in `import/force_review.R`). The build stops when a list is not a join of its column's options in exactly one way, each option once. A report without a recommendation has no row. In the current data there are 4,927 rows in 3,316 reports, and 6,825 of the 10,141 reports of the review file have no recommendation.
- `db/force_status.parquet` has one row per status action on a report by one department member, such as the report's submission, review, or approval. A report's statuses come from the newest release whose status file lists it, which `release` names. `status` is the action and `dt` its time. p583646 also writes `trr_status`, the report's status after the action, and the member's unit at the incident (`unit`). The older releases write the member's `star` and `age`, and p583646 writes neither. `rank`, `gender`, `race`, and `appointed` are the member's. `rank` is a title in the older releases and a code in p583646. `incident_date` is the date of the incident in the report file of the row's release. The member's names, and in p583646 the middle initial and birth year, are in the raw stage only. The older releases write `SUBMITTED`, `REVIEWED`, and `APPROVED`, and p583646 `SUBMITTED` and `APPROVED`, with 9 values of `trr_status`. The build stops on a time, appointment date, age, or birth year that does not parse.
- The status file of p583646 writes the member's last name in `FIRST_NME` and the first name in `LAST_NME`. The importer swaps them back (`swap` in `import/force_status.R`). The rule is checked against the report file. Among the rows of a named member who submits the report, with `status` and `trr_status` `SUBMITTED`, more must have the names of the report's officer swapped than as labelled, or the build stops. In the current data 9,759 of these 9,836 rows have the officer's names swapped, one of them also as labelled, and none only as labelled.
- p583646 writes `REDACTED` in place of a member's withheld names, middle initial, appointment date, and unit. These values are null (`redaction` in `import/force_status.R`), so such a member has no `uid`, with `uid_reason` `incomplete_officer_key`. The member is not taken to be the report's officer. In the current data 648 rows in 477 reports have a redacted member, all in p583646. `validation.md` counts them by release.
- The members join the officer lookup on the key of their release (`partition` in `proc/spec.R`). The older releases write no middle initial and no birth year, so their members join on first name, last name, and appointment date, and those of p583646 on the full key. A member that the name key leaves unresolved then takes the star + date fallback at `incident_date` (see [Star + date fallback](#star--date-fallback)). p583646 writes no star, so only the older releases take it. The members add no alias to the officer lookup and no evidence to the badge history. A member listed twice in one action with two stars is one row once resolved, with `star` and `rank` null where the two differ (see [Repeats and variants](#repeats-and-variants)).
- In the current data there are 264,892 rows in 84,558 reports: 41,430 from p583646, 223,461 from p456008, and 1 from p046360. 264,232 rows have a `uid`, 264 of them by star and date. The other 660 are the 648 redacted rows, 4 rows without a star whose name key leaves two officers, and 8 whose name key finds only unresolved aliases. 111 members listed twice in one p456008 action with two stars are one row each, 79 of them with two ranks. No status time is on a day before the incident, and 289 are earlier on the incident's day, 2 in p456008 and 287 in p583646. They are kept as released.
- In the weapon and discharge files, a free-text value that holds a line break is null (`one_line()` in `proc/force_files.R`). The rule runs after the trimming, so a value that a line break only ends keeps its text. In the current data 2 weapon descriptions of p046360 and 2 of p456008 hold a line break, each over 35,000 characters long, and no discharge value does. A row of the weapon, discharge, status, or review file whose report is in no report file refers to no report and is left out. In the current data one weapon row of p046360 and one of p456008 are, and 76 status rows of p046360 and 85 of p456008. The build stops on a row whose report only another release's report file lists.

The action, charge, weapon, discharge, status, and review tables refer to `db/force.parquet` by `force_id`. A join to `db/force.parquet` on `force_id` gives one row per report and `uid`, not one per action.

### Complaints

The complaint tables come from the case and accused files of two systems, stacked with the column `system`. CLEAR (`raw/complaint/clear/`) has the complaints made from 2000-01-01 to 2019-02-10, and CMS (`raw/complaint/cms/`) those made from 2019-02-11 to 2021-01-28. `proc/complaint_files.R` reads the files for the five importers.

- `db/complaint.parquet` has one row per complaint, by `complaint_id`. The case file can list a complaint on several rows. Rows that disagree in `city`, `state`, `beat`, `location_code`, `complainant_type`, `biased_language`, or `current_status` give one row with that column null (see [Repeats and variants](#repeats-and-variants)). A complaint that only the accused file names has a row with `in_case_file` false and every other column null. In the current data there are 6 such rows, all CLEAR.
- `db/complaint_accused.parquet` is an event table with one row per accused officer in a complaint, by `accused_id`. The CLEAR accused file has a row per allegation and penalty of each accusation, and its rows become one per `ACCUSATION_ID`, kept as `accusation_id`. The build stops if an accusation ID keeps two sets of officer fields. CMS has no accusation ID. An officer's rows in one complaint become one row, with `race`, `gender`, `unit_at_complaint`, `position_at_complaint`, `on_duty`, or `finding` null where they disagree.
- `db/complaint_allegation.parquet` has one row per accused officer and allegation category, unique by `accused_id`, `category_code`, and `category`. CMS also gives `recommended_finding`, null where the rows of one category disagree, and `finding`, the final finding (`FINAL_FINDING`) of that officer and category. Both are null in CLEAR, whose finding is per accusation, in `db/complaint_accused.parquet`. In `db/complaint_accused.parquet` a CMS `finding` is null where the officer's categories disagree, so this table keeps it per category.
- `db/complaint_penalty.parquet` has one row per accused officer and distinct released penalty record, with `accused_id`, `complaint_id`, `system`, `stage`, `penalty`, `days`, `status`, and `code`. It is unique in every column, with nulls comparing equal. The table does not tie a record to an allegation. An officer can have several records, such as an initial and a final CLEAR penalty or a recommended and a final CMS penalty. In the current data, 88,216 of the 142,232 CLEAR accused officers and 332 of the 5,831 CMS accused officers have a record.
- `db/complaint_force.parquet` has one row per complaint and use-of-force report that either file pairs, unique by `complaint_id` and `force_id`, with `system`, `cb`, `rd`, and `source`. The CLEAR case file lists the tactical response report of a case row in `TRR_NO`, with its CB and RD numbers. A force report names a complaint in `cr`. `source` is `complaint` for a pair that only the case file lists, `force` for one that only the force file names, and `both`. A `cr` that is no `complaint_id` gives no row. In the current data there are 2,627 pairs: 640 from the case file only, 1,921 from the force file only, and 66 from both. 150 of the pairs from the case file name a report that `db/force.parquet` lacks.

`complaint_id` is the released `LOG_NO` as text, trimmed. A CMS log keeps its year prefix, as in `2099-0000001`, so it is never a number. `accused_id` follows the recipe in [Identifier recipes](#identifier-recipes). A CMS officer has no accusation ID, so its `accused_id` rests on the officer's names, birth year, and star in the complaint.

Each system joins its officers on its own key (`partition` in `proc/spec.R`). CLEAR uses the full key: first name, middle initial, last name, appointment date, and birth year. CMS releases no usable appointment date, so it uses first name, middle initial, last name, and birth year. A key without an appointment date or year needs the birth year, on the row and on the alias, so a CMS row never resolves by name alone. A CMS row without a birth year has `uid_reason` `incomplete_officer_key`. Both systems then take the star + date fallback at `incident_start` and `incident_end` (see [Star + date fallback](#star--date-fallback)). An officer whose first and last names are both placeholder words, such as `UNKNOWN OFFICER`, is unnamed: both names are null and `name_placeholder` is true. `proc/complaint_files.R` lists the words. An unnamed officer has no last name, so the fallback cannot resolve it either. The accused officers with a first name, last name, and appointment date, all of them CLEAR, add their aliases to the officer lookup (see [Officer lookup](#officer-lookup)). Complaints add no evidence to the badge history.

The event time comes from the case file. `incident_start` and `incident_end` are the earliest and latest incident dates of the complaint's rows. `dt` is the earliest known time among its rows on `incident_start`. A CLEAR time of exactly 00:00 is unknown: the date is kept and the time is not. `midnight` is true when `dt` is null only for this reason. CMS times stay as released. A row without `dt` is kept, with `aid_match_status` `missing_event_time`. `diagnostics.md` counts the accused officers by system: unnamed, with a placeholder name, with a `uid`, by star + date, without an event time and of those by the midnight rule, and with an incident date in the assignment window.

The penalties come from the accused files. CLEAR gives `penalty` from `PENALTY_CD` and `days` from `NO_OF_DAYS`, a whole number. Before log 1000001, `PENALTY_DESC` is a coded label: `INITIAL` or `FINAL`, alone or followed by a dash and a status, as in `FINAL- No Penalty`. `stage` is `initial` or `final`. `status` is the text after the dash, trimmed, without its leading asterisks and any space after them, in upper case, or null when nothing is left. So `No Penalty` becomes `NO PENALTY`, and `**PENALTY NOT SERVED` becomes `PENALTY NOT SERVED`. CLEAR has no `code`. CMS gives a row with `stage` `recommended` for `RECOMMENDED_PENALTY` and one with `stage` `final` for `FINAL_PENALTY`. Each is released as `NNN - LABEL`. `code` keeps the three digits, and `cms_penalties` in `proc/complaint_files.R` gives each code in the CLEAR vocabulary.

| `code` | `penalty` | `days` | `status` |
| --- | --- | --- | --- |
| `000` | VIOLATION NOTED | | |
| `001`, `002`, `003`, `005`, `007`, `010`, `015`, `020`, `025`, `030` | SUSPENSION | the code as a number | |
| `100` | REPRIMAND | | |
| `200` | SUSPENSION | | SUSPENDED OVER 30 DAYS |
| `400` | SEPARATION | | |
| `600` | | | NO ACTION TAKEN / NOT SUSTAINED / EXONERATED / UNFOUNDED |

A null `penalty` is a released outcome without a penalty, such as the CLEAR status `NO PENALTY` or the CMS code `600`. The CMS file spells `600` with and without the spaces around its slashes, and `status` has one spelling. A row without a `penalty`, `days`, `status`, or `code` is no record and is left out. The build stops on a CLEAR label of an earlier log that does not fit, on `days` that are not a whole number, and on a CMS penalty without the code form or with a code that `cms_penalties` lacks.

Join complaints to force reports through `db/complaint_force.parquet`. Its `force_id`, `cb`, and `rd` are text, written as in `db/force.parquet`, so `force_id` joins `force.force_id`, `cb` joins `arrest.arrest_id`, and `rd` joins `arrest.rd` and `stop.rd`. `cb` and `rd` are the report's numbers in `db/force.parquet` when it has the report, null where the report's rows disagree, and otherwise those of the case row. `0` stays in `cb`, as in force. `force.cr` stays in `db/force.parquet` as released. The case file can list a report that the force file lacks, so only the rows whose `source` is `force` or `both` must name a report in `db/force.parquet`. `diagnostics.md` counts the penalty records by system and stage and by `penalty`, the accused officers with a record and with a penalty, the force-link rows by `source` and system with their matches in force, arrest, and stop, and the force reports whose `cr` is no `complaint_id`.

The tables leave out the narrative, the days to closure, the investigators, the witnesses, and the complainants. The TRR, CB, and RD numbers of the case file are only in `db/complaint_force.parquet`. From log 1000001, the CLEAR `FINDING_DESC` and `PENALTY_DESC` are free-text remarks, so `proc/complaint_files.R` keeps them only for earlier logs, where they are coded stage labels. `finding_stage` keeps the finding label, and the penalty label gives `stage` and `status`. From log 1000001 both are null, and a record whose only penalty field was a remark is left out.

- Some incident dates are implausible, such as a year centuries before the complaint. They are kept as released.
- A CMS officer listed with two spellings of a name or two birth years in one complaint has two `accused_id` values.
- A CLEAR date with a two-digit year that would fall after 2022 moves back a century, as in the roster files.

### Officer lookup

`private/officer.parquet` has one row per officer alias, unique by `first_name`, `middle_initial`, `last_name`, `appointed`, and `yob`, with nulls comparing equal. Its other columns are `uid`, `uid_reason`, `uid_status`, `appointed_year` (the year of `appointed`, for sources that release only the year), `sources`, and `uid_sources`. Each source declared `lookup = TRUE` in `proc/spec.R` adds the aliases of its raw stage: arrest, assignment, award, force, military, roster, and stop. The accused officers of complaints (complaint_accused) declare `lookup = "complete"` and add only their complete aliases, those with a first name, last name, and appointment date. Their other aliases, every CMS officer and the CLEAR officers without an appointment date, add nothing, not even an unresolved alias. An unresolved alias with a name and birth year would join the CMS rows on their key and make their `uid_reason` `officer_aliases`. The build stops when the raw stage of a source declared `lookup` lacks one of the five alias columns. The other sources add none. Star reads its aliases from roster files that roster also reads, so it declares `lookup = FALSE` although it has the five columns. Force status declares it too (see [Use-of-force reports](#use-of-force-reports)).

- `sources` lists the sources whose raw stage has the alias, sorted. A source has the alias when one of its records has these five values after the normalization that the UID join also applies: names trimmed, in upper case and null when empty, a middle initial without a trailing period, and the birth year as a whole number. A source declared `lookup = "complete"` has only its complete aliases.
- An alias in no source has a label instead, never beside a source name. The label is `clear` when the alias is in the CLEAR witness file, `registry` when it is in the UID registry, both when it is in both, and otherwise `derived`. A derived alias is the alias without a middle initial that the lookup adds to every profile, so that records without a middle initial join the officer.
- `uid_sources` lists the sources that support the officer, sorted: the source names in `sources` over the aliases that share the row's `uid`, without labels. Every alias of one officer has the same `uid_sources`, and its length is the number of supporting sources. An officer that no source supports, known only from the CLEAR witness file or the registry, has an empty list. An alias without a UID has the source names in its own `sources`.
- `proc/spec.R` declares assignment and roster `personnel`. `validation.md` counts the officers by number of supporting sources, the officers in assignment or roster, and those in neither but in other sources.

To review the officers that one source supports, or that are in neither assignment nor roster, filter on `uid_sources`.

```r
box::use(polars[pl])
officers <- pl$scan_parquet("private/officer.parquet")$
  filter(pl$col("uid")$is_not_null())$
  select("uid", "uid_sources")$
  unique(subset = "uid")
single <- officers$filter(pl$col("uid_sources")$list$len()$eq(1))
neither <- officers$filter(
  pl$col("uid_sources")$list$len()$gt(0),
  !pl$col("uid_sources")$list$contains("assignment"),
  !pl$col("uid_sources")$list$contains("roster")
)
```

The lookup is private. Its `sources` and `uid_sources` never reach a table under `db/`, which the UID join builds from the alias columns and the UID columns only.

### Badge history

`db/badge.parquet` records which officer held which star number (badge) over which days. It has no names. `proc/badge.R` builds it from the sources that `proc/spec.R` declares as `badge_evidence`.

- Released intervals. Star reads three roster files, each on its own: the star sheet p596580_4 (`badge_source` `p596580_star`, accurate as of 2020-10-07), the earlier star history p540798 (`p540798`, as of 2019-12-05), and the star columns of the title-change sheet p596580_2 (`p596580_title`, as of 2020-10-07). `db/stages/raw/star.parquet` has one row per released interval, with the officer alias, the star as released, `dt_start`, `dt_end`, `star_type`, `badge_source`, and `as_of`. The title-change sheet repeats an interval beside each title change, so only its distinct intervals are kept. `db/stages/keyed/star.parquet` replaces the alias with the UID columns. The badge history takes the place of a final star table.
- In the badge history, a star is a whole number without leading zeros. Rows without a star or a start date, and rows that end before they start, are left out, and the copies of one interval in one release are kept once. For each officer and star, only the intervals of the highest-ranked release that lists the pair are kept, in the order `p596580_star`, `p540798`, `p596580_title`. Rows without a `uid` are all kept.
- Observed use. For each officer, star, and observed source (assignment and stop), one row spans the first to the last day on which the source's rows resolved by name show the officer with the star. `days` counts the distinct days, and `as_of` is the last day the source observes any star.

Nothing is merged across sources, so sources that agree give rows that coincide. An open interval (null `dt_end`) runs to its own `as_of`. `overlap` is true when a row of another holder for the same star overlaps the row in time, a null `uid` counting as another holder. The file is unique by `star`, `dt_start`, `uid`, `badge_source`, and `dt_end`, with nulls comparing equal.

### Star + date fallback

A source declared `badge_consumer` in `proc/spec.R` (in the current data, warrant, at its `date`, the accused officers of complaints, at their `incident_start` and `incident_end`, and the members of the force statuses, at their report's `incident_date`) gives a row that the name key leaves unmatched or ambiguous a second chance when the row has a star and a date. The UID join finds the holders of the row's star on any of its dates in the badge history, with no tolerance.

- A holder without a `uid` blocks the match.
- A holder stays only if the row's normalized last name is the last name of one of the holder's aliases in the officer lookup.
- On a row that the name key leaves ambiguous, a holder stays only if it is one of the row's name-key candidates.
- When exactly one holder is left, the row takes its `uid`, `uid_status` is `resolved`, and `uid_reason` is `badge_date`. A source with only the appointment year, such as warrant, also takes the appointment date that the officer's aliases share.

A row with two or more holders left, a holder without a `uid`, no holder, or no holder with its last name keeps its name-key status and reason. `validation.md` counts these outcomes for each consumer. It also reruns the rule on the consumer's rows resolved by name that have a star and a date, as if the name were not known. Where the rule returns one officer, that officer must be the name-key `uid` on at least the share that the consumer declares as `floor` (0.995 for each), or the build fails. A source cannot be both badge evidence and a badge consumer, because the fallback would then resolve rows with evidence built from them. `proc/spec.R` stops with an error for such a declaration.

### Split identities

A UID comes from an officer's profile or CLEAR employee number (see [Identifier recipes](#identifier-recipes)), so a changed surname or a corrected appointment date gives one officer a second UID that the name key never links. `proc/identity.R` looks for such pairs of UIDs in the built files. Four signals point to one.

- Star: both UIDs hold one star on overlapping days in the badge history, an open interval running to its `as_of`. Unrelated officers hand a star over on a shared day, so this signal also needs the two UIDs to agree on at least three of first name, last name, appointment date, and birth year.
- Force: both UIDs are the officer of one use-of-force report.
- Activity: an alias of each UID has the same first name, last name, and birth year, and the first activity of one UID, its first shift in `db/assignment.parquet` or row in an event table, falls before its own earliest appointment date and on or after that of the other. An appointment date is not stable across source extracts, so a profile with a later date can begin after the officer's first recorded activity. A UID without an appointment date is on neither side.
- Name: an alias of each UID has the same first name, last name, and birth year, or the same first name, last name, and appointment date, and the activity signal does not find the pair. A pair with such aliases is found by activity or by name, never by both. `differs` tells the two kinds apart: it is `appointed` for the first and `yob` for the second, or `none` when the aliases of the two UIDs also share the other field.

A field agrees when the values of the two UIDs' aliases in the officer lookup have one in common. Nulls never match. A pair with any signal is a candidate. `diagnostics.md` counts the candidates by signal and by the field that differs, with the pairs found by more than one signal as combined, and the UIDs in them. The candidates depend only on the built files, so a pair disappears once it is merged.

Nothing is merged without a reviewed `merge` decision. Two commands of `proc/identity_review.R`, which are not targets, keep a private review sheet and turn its decisions into rows of the UID registry. Nothing in the build reads the sheet.

```sh
./make.sh identity-review
./make.sh identity-apply
./make.sh
```

`./make.sh identity-review` writes or refreshes `private/identity-review.csv`, with one row per candidate pair. Several values in one field are joined with `|`.

- `uid_a` and `uid_b` are the pair. The reviewer types `decision` (blank, `merge`, or `distinct`), `keep` (`a` or `b`, the UID that a merge keeps), and `note`. `keep` starts as the side with more shifts, then more event rows, then `a`.
- `applied` is true when every alias recorded for either side now has the UID that the row's merges keep.
- The evidence of the pair is `signal`, the signals that found it in the order star, force, activity, name (`star`, `force`, `activity`, `name`, `star|force`, `force|name`, and so on), `stars`, `star_overlap_days` (the longest overlap), `force_reports`, `activity_lead_days` (the days from the first activity of the UID appointed late to its earliest appointment date, 0 without the activity signal), `same_first_name`, `same_last_name`, `same_appointed`, `same_yob`, `fields_agree`, and `differs`: the field that differs when three agree, `none` when all four do, and otherwise `several`.
- Each side, with the suffix `_a` or `_b`, has the first names, last names, appointment dates, birth years, and middle initials of its aliases, its supporting sources (`sources`), whether an alias resolves through a CLEAR employee number (`clear`), its shifts in `db/assignment.parquet`, its rows in the event tables (`events`), the first and last date of either (`first_seen` and `last_seen`), and its aliases (`aliases`, each as first name, middle initial, last name, appointment date, and birth year joined with `/`).
- `shared_shift_days` counts the dates on which both UIDs have a shift, which one officer should not have. `events_a_in_shifts_b` counts the event rows of `uid_a` whose time lies within a shift that `uid_b` worked (present for duty), from its start to its end, and `events_b_in_shifts_a` the reverse. A row for a day off or another day not worked does not count. Events of one side inside the other's shifts are evidence for one person. None can also mean that the other side worked no recorded shift in that period. `clear_differs` is true when both sides rest on a CLEAR employee number. CLEAR then treats them as two employees, which is evidence against a merge.

A refresh keeps `decision`, `keep`, and `note` as typed. The evidence of a row is refreshed while its pair is a candidate and stays as it was once the pair is not, for example after a merge. Rows are never removed, and new candidates are appended with a blank decision. The previous sheet is kept as `private/identity-review.csv.bak`. An unknown `decision` or `keep` stops the command with the numbers of the rows that have it.

`./make.sh identity-apply` writes the `merge` rows to `private/officer-uid-registry.csv` and creates the file if needed. Merges that share a UID form a group, which must resolve to one surviving UID in the officer lookup. For each profile of a dropped UID, the command binds one row per middle initial of its aliases, or one row without a middle initial when they have none, to the surviving UID. With all its middle initials in the registry, a profile resolves entirely to the registry UID, including the alias without a middle initial, and its undated aliases follow its dated ones (see [Linkage columns](#linkage-columns)). A single middle initial is not enough when CLEAR verifies another. Rows that point at a dropped UID, from an earlier merge, are repointed to the survivor. Before writing, the command rebuilds the officer lookup in memory with the new registry. It stops if an alias of a merged UID would not take the surviving UID or another officer's alias would change its UID, and also when the registry already binds an alias of a dropped UID to another UID. Existing rows are kept, a second run changes nothing, and the previous registry is kept as `private/officer-uid-registry.csv.bak`. The next `./make.sh` rebuilds the lookup and every table with the merged UIDs, and the next refresh marks the row `applied`. To undo a merge, remove its rows from the registry and rebuild.

The registry cannot bind the aliases of two CLEAR employee numbers to one UID, which the lookup treats as a registry conflict that leaves both unresolved. A group that drops two UIDs resting on different employee numbers into one survivor stops at the check, and so does a later merge into a survivor whose registry rows already bind another employee number.

The review sheet and the registry hold officer names and UIDs, so they stay in `private/`. Back up the registry together with the UID key: without it, a rebuild issues the dropped UIDs again.

### Identifier recipes

`aid`, `assignment_row_id`, and `accused_id` are the first 24 lowercase hexadecimal characters (96 bits) of the SHA-256 digest of a canonical UTF-8 string. The stored value has no prefix. The canonical string is a domain label followed by every payload field in the order below, with no separators.

- A null field is `-:`.
- Any other field is the UTF-8 byte length of its rendered value in decimal, a colon, and the rendered value.
- Strings render as stored, dates as `YYYY-MM-DD`, timestamps as `YYYY-MM-DDTHH:MM:SS` without a time zone, booleans as `true` or `false`, and integers in decimal.

| ID | Label | Fields in order |
|---|---|---|
| `aid` | `CPAD AID v2:` | `uid`, `date`, `dt_start`, `dt_end`, `unit`, `watch`, `beat`, `vehicle`, `present_for_duty`, `absence_code` |
| `assignment_row_id` | `CPAD assignment row v2:` | `date`, `unit`, `watch`, `beat`, `vehicle`, `dt_start`, `dt_end`, `last_name`, `first_name`, `middle_initial`, `rank`, `star`, `gender`, `race`, `yob`, `appointed`, `present_for_duty`, `absence_code`, `absence_description` |
| `accused_id`, CLEAR | `CPAD complaint accused v1:` | `system`, `complaint_id`, `accusation_id` |
| `accused_id`, CMS | `CPAD complaint accused v1:` | `system`, `complaint_id`, `first_name`, `middle_initial`, `last_name`, `yob`, `star` |

The field values are those stored in the assignment stages, after the normalization in `import/assignment.R`. For example, a shift for UID `002cce80ec60e210` on 2020-01-01 from 08:00 to 16:00, in unit 1, watch 1, beat 11, and vehicle 5, present for duty and without an absence code, has this canonical string.

```text
CPAD AID v2:16:002cce80ec60e21010:2020-01-0119:2020-01-01T08:00:0019:2020-01-01T16:00:001:11:12:111:54:true-:
```

Its AID is `f3804faa7cff85761870aa23`.

```sh
printf '%s' 'CPAD AID v2:16:002cce80ec60e21010:2020-01-0119:2020-01-01T08:00:0019:2020-01-01T16:00:001:11:12:111:54:true-:' |
  shasum -a 256 | cut -c1-24
```

The fields of `accused_id` are those of `db/stages/raw/complaint_accused.parquet`: the names and birth year normalized as the UID join compares them, a placeholder name null, and the star as released, trimmed. The UID join then drops the names and birth year. For example, a CLEAR accusation `90000001` in log `1999901` has this canonical string.

```text
CPAD complaint accused v1:5:clear7:19999018:90000001
```

Its `accused_id` is `5396422e2fd2bbce96eb58dd`. A CMS officer `ALPHA ONE` with no middle initial, born in 1970, with star `1234`, in log `2099-0000001`, has the canonical string below and the `accused_id` `70c6a26a81f6404859d6c5db`.

```text
CPAD complaint accused v1:3:cms12:2099-00000015:ALPHA-:3:ONE4:19704:1234
```

A UID is the first 16 lowercase hexadecimal characters (64 bits) of HMAC-SHA256. The key is the ASCII text of the single 64-character line in `private/officer-uid.key`, without hex decoding. The message is `CPAD officer UID v1:profile:` followed by the normalized `first_name`, `last_name`, `appointed`, and `yob`, each encoded as an ID field above. When CLEAR employee numbers separate namesakes or link aliases, the message is `CPAD officer UID v1:clear:` followed by the normalized employee number. A registry UID must have 16 hexadecimal characters. `tests/test-assignment.R`, `tests/test-complaint.R`, and `tests/test-officer.R` pin these recipes with fixed vectors.
