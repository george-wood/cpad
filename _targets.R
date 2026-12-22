#' CPAD data pipeline, targets edition.
#'
#' A make-like pipeline built on the {targets} package. Gives proper
#' dependency tracking: change one raw CSV (or an import module) and
#' only the affected downstream parquet files rebuild.
#'
#' Layout:
#'   db/<name>.parquet            canonical "final" version of each source
#'   db/stages/raw/*.parquet      stage 1 intermediates (CSV -> parquet)
#'   db/stages/keyed/*.parquet    stage 2 intermediates (UID joined; for
#'                                assignment also AID assigned, one row per
#'                                released record)
#'   db/badge.parquet             badge history: released star intervals
#'                                and observed star use (`proc/badge.R`)
#'   db/tie.parquet               tied candidates: the shifts that share the
#'                                best rank for a tied event's officer and
#'                                time (`aid$ties()`)
#'   db/officer.parquet           officer table: one row per issued UID,
#'                                without names (`proc/officer_table.R`)
#'   db/stop_member.parquet       officer crosswalk: one row per anonymized
#'                                member ID of the public stop files and the
#'                                Stops Report, with the UID it names and how
#'                                (`proc/member.R`), without names
#'   private/stop_member.parquet  the crosswalk with the names of each UID's
#'                                aliases, not in manifest.tsv
#'   private/officer.parquet      officer lookup: one row per officer alias,
#'                                with names, its UID, and the sources of
#'                                each alias and officer
#'   diagnostics.md               event match rates
#'   validation.md                integrity checks and table facts
#'                                (`proc/integrity.R`); a failed check
#'                                stops the build
#'   manifest.tsv                 size, rows and SHA-256 of every raw input
#'                                read and every db/ output
#'
#' Every parquet file is zstd-compressed and written in a total row order
#' that starts with the sort key declared in `proc/spec.R` (see
#' `proc/parquet.R`), so clean builds produce byte-identical files.
#'
#' Sources declared `distinct` in `proc/spec.R` (the event sources, the
#' complaint tables, force_status and warrant) keep one copy of each exact
#' repeat of source rows in the raw stage, and collapse source rows that
#' differ only in the columns a source declares in `vary`. The keyed stage
#' makes one row of the rows with one non-null uid that differ only in
#' `uid_reason` and the columns the source declares in `keyed_vary`
#' (`proc/repeats.R`). A source declared with `releases` (force) first keeps
#' one row per record and uid at the keyed stage (`proc/releases.R`). For
#' `proc/integrity.R`, the repeats_raw_<name> targets count the rows that the
#' raw stage drops, from the importer alone, and the removed_<name> targets
#' add those that the release rule supersedes and those that the keyed stage
#' drops. The tally_<name> targets of the sources declared `tally` hold the
#' counts of their importers' `tally()`. A source declared with `changes`
#' (rank, and unit's p584936 rows) has its keyed stage end each change's
#' window the day before the next later change of its `uid`
#' (`proc/changes.R`). With `close` (unit), it also ends each open window of
#' the other rows, here p052262's, the day before the first change of its
#' `uid`.
#'
#' Each source's last stage writes directly to db/<name>.parquet, so the
#' canonical output is always at the same flat path regardless of how many
#' stages that source goes through:
#'   beat, complaint, complaint_allegation, complaint_force,
#'   complaint_penalty, force_action, force_charge, force_discharge,
#'   force_public_force, force_review, force_weapon
#'                                 (1 stage)   -> db/<name>.parquet
#'   award, education, force_status, military, rank, unit, warrant
#'                                 (2 stages)  -> db/<name>.parquet
#'   arrest, complaint_accused, contact, force, force_public, stop,
#'   stop_report                   (3 stages)  -> db/<name>.parquet
#'   assignment                    (3 stages, the last one row per AID)
#'                                             -> db/<name>.parquet
#' The exceptions are star, the badge roster source, and roster, the source
#' of the officers' demographics. Star's two stages stay under db/stages/, and
#' the badge history at db/badge.parquet takes the place of its final table.
#' The badge history also reads the keyed stages of the observed badge
#' evidence (assignment and stop), and the UID join of a badge consumer
#' (arrest, complaint_accused, complaint_investigator, force_public,
#' force_status, rank and warrant) reads the badge history. A source declared
#' `yob_fallback` (force_public) joins the rows that its key finds no alias
#' for, and that the star + date fallback leaves unresolved, again on its key
#' without the birth year.
#' Roster's raw stage, with names, stays under db/stages/, and the officer
#' table at db/officer.parquet takes the place of its final table.
#'
#' The sources declared with `members` name officers by anonymized member IDs:
#' stop's public rows and stop_report. The officer crosswalk at
#' db/stop_member.parquet reads their raw stages, stop's keyed stage (the
#' exact source), the arrest event table and the shift-level assignment table.
#' Stop's keyed stage leaves its public rows unmatched (`uid_reason`
#' `anonymized_member`) and its event stage resolves them through the
#' crosswalk; stop_report (key "member") resolves its rows through it at its
#' keyed stage. The badge history and the officer lookup read stop's raw and
#' keyed stages, before the crosswalk, so the crosswalk adds nothing to them,
#' and the arrest UID join reads the badge history, so the crosswalk comes
#' after it without a cycle.
#'
#' Source stages are generated from `spec$sources()` with one template, and
#' each source's importer is the module import/<name>.R. Input file targets
#' discover the CSVs selected by each importer and track their contents.
#' Because discovery happens when they run, every build reruns them.
#' `./make.sh outdated` reruns them alone and then sets
#' CPAD_INPUT_CUE=thorough, so the rest of the pipeline is judged against
#' that fresh record of the input files.
#'
#' Usage (prefer ./make.sh — it filters a benign polars stderr warning
#' that can't be suppressed from R):
#'   ./make.sh                # build everything
#'   ./make.sh outdated       # what's stale
#'   ./make.sh visnetwork     # inspect DAG
#'   ./make.sh destroy        # nuke targets metadata
#' Or directly:
#'   Rscript -e 'targets::tar_make()'
library(targets)
options(box.path = getwd())

box::use(
  fs[dir_create],
  proc/changes,
  proc/officer,
  proc/officer_table,
  proc/uid,
  proc/aid,
  proc/badge,
  proc/diagnostics,
  proc/identity,
  proc/integrity,
  proc/manifest,
  proc/member,
  proc/parquet,
  proc/releases,
  proc/repeats,
  proc/spec
)

tar_option_set(
  envir = globalenv(),
  format = "file"
)

specs <- spec$sources()

# Each source's importer, import/<name>.R, is bound to the source name, which
# the commands of its targets use. The modules of proc/ keep their names.
clash <- intersect(vapply(specs, function(s) s$name, character(1)),
                   sub("[.]R$", "", dir("proc", pattern = "[.]R$")))
if (length(clash)) {
  stop(sprintf("_targets.R: source `%s` has the name of a module in proc/.", clash[[1L]]),
       call. = FALSE)
}
for (s in specs) eval(bquote(box::use(import/.(as.name(s$name)))))
rm(s, clash)

# ---------------------------------------------------------------------------
# Sink helpers.
# ---------------------------------------------------------------------------

#' Sink a lazy frame to parquet and return its path (for {targets}
#' format = "file" tracking). Ensures the parent dir exists. Every file is
#' written in the total order that starts with `key` (declared in
#' `proc/spec.R`), with the fixed settings in `proc/parquet.R`.
sink_lf <- function(lf, out_path, key) {
  dir_create(dirname(out_path))
  parquet$write(lf, out_path, key)
  out_path
}

sink_officer <- function(paths, complete, clear, supplemental, uid_key, registry, out_path, key) {
  sink_lf(officer$generate_key(
    paths = paths,
    clear_path = clear,
    supplemental_path = supplemental,
    uid_key_path = uid_key,
    registry_path = if (length(registry)) registry else NULL,
    complete = complete
  ), out_path, key)
  Sys.chmod(out_path, "0600")
  out_path
}

# Sink a lazy frame with names to parquet, readable by its owner alone.
sink_private <- function(lf, out_path, key) {
  sink_lf(lf, out_path, key)
  Sys.chmod(out_path, "0600")
  out_path
}

# ---------------------------------------------------------------------------
# Pipeline — generated from spec$sources().
#
# Per source we emit:
#   input_<name>            always
#   <stage>_<name>          for each stage of spec$stages(): raw always,
#                           keyed iff spec$key != "none", event iff
#                           spec$event, shift iff spec$shift
#   repeats_raw_<name>      iff spec$distinct
#   removed_<name>          iff spec$distinct
#   tally_<name>            iff spec$tally
# once, from the badge roster source, badge_parquet (the badge history),
# once, from the event sources, tie_parquet (the tied candidates), once,
# from the sources declared with `members`, member_parquet (the officer
# crosswalk) and member_names_parquet (its private copy with names), and
# once, from the officer lookup and the source of the demographics,
# officer_table_parquet (the officer table).
#
# Target names are bare symbols; tar_target_raw + substitute preserves the
# symbols in each command so {targets} can see the edges via codetools.
# Output paths and sort keys are substituted as literals, so changing either
# in proc/spec.R changes the command and invalidates the target. Code is
# tracked through the box modules that the commands use: {targets} hashes
# each module with every module it imports, so an edit to a module file
# invalidates the targets whose commands use that module or one that imports
# it, directly or through other modules.
# ---------------------------------------------------------------------------

# The symbol of a source's target at one step, such as `raw_arrest`.
target_sym <- function(step, s) as.symbol(paste0(step, "_", s$name))

# The call of the function named `f` on the arguments `args`.
call_of <- function(f, args) as.call(c(list(as.symbol(f)), args))

# The targets of `specs` at one step, as a list of symbols named by source.
targets_of <- function(specs, step) {
  stats::setNames(lapply(specs, function(s) target_sym(step, s)),
                  vapply(specs, function(s) s$name, character(1)))
}

input_cue <- tar_cue(
  mode = if (identical(Sys.getenv("CPAD_INPUT_CUE"), "thorough")) "thorough" else "always"
)

input_targets <- lapply(specs, function(s) {
  tar_target_raw(
    paste0("input_", s$name),
    substitute(as.character(unlist(MOD$path(), use.names = FALSE)), list(MOD = as.symbol(s$name))),
    cue = input_cue
  )
})

officer_inputs <- list(
  tar_target(clear_officer_evidence, "raw/complaint/clear/clear_cpd_witness.csv"),
  tar_target(supplemental_officer_evidence, "raw/roster/misc/roster_1936-2017_2017-04.csv"),
  tar_target(officer_uid_key, "private/officer-uid.key"),
  tar_target_raw(
    "officer_registry",
    substitute(PATH[file.exists(PATH)], list(PATH = spec$registry_path())),
    cue = input_cue
  )
)

# The explicit list of raw target symbols gives targets dependency edges.
# Their names are the source names that the lookup records in `sources`.
# Only the sources declared `lookup` add aliases, and those declared
# "complete" (complaint_accused) only their complete aliases.
officer_target <- tar_target_raw(
  "officer_parquet",
  substitute(
    sink_officer(
      PATHS, COMPLETE, clear_officer_evidence, supplemental_officer_evidence,
      officer_uid_key, officer_registry, OUT, KEY
    ),
    list(PATHS = call_of("c", targets_of(spec$lookup_sources(specs), "raw")),
         COMPLETE = spec$complete_sources(specs),
         OUT = spec$officer_path(), KEY = spec$officer_order())
  )
)

# The officer table, one row per issued UID of the officer lookup, with the
# `demographics` columns of the raw stage of the source that declares them
# (roster), filled where it gives none from the raw stage of the source that
# declares `fill_demographics` (assignment). It holds no names and takes the
# place of the final table of the source of the demographics.
demographics_spec <- spec$demographics_source(specs)
fill_spec <- spec$fill_demographics_source(specs)
officer_table_target <- tar_target_raw(
  "officer_table_parquet",
  substitute(
    sink_lf(officer_table$build(officer_parquet, DEMOGRAPHICS, FILL), OUT, KEY),
    list(DEMOGRAPHICS = if (!is.null(demographics_spec)) {
      substitute(list(path = IN, columns = COLUMNS, name = NAME),
                 list(IN = target_sym("raw", demographics_spec), COLUMNS = demographics_spec$demographics,
                      NAME = demographics_spec$name))
    }, FILL = if (!is.null(fill_spec)) {
      substitute(list(path = IN, columns = COLUMNS, name = NAME),
                 list(IN = target_sym("raw", fill_spec), COLUMNS = fill_spec$fill_demographics,
                      NAME = fill_spec$name))
    }, OUT = spec$officer_table_path(), KEY = spec$officer_table_order())
  )
)

# The date that rules out later hires in a source's UID join, as a call
# (`spec$appointed_by_of()`): the source's column, or a list of the last stage
# of the source that gives the date, as its target, the date column and the
# columns that find a row's record in it.
appointed_by <- function(s) {
  dating <- s$appointed_by
  if (!is.list(dating)) return(dating)
  other <- Find(function(o) identical(o$name, dating$source), specs)
  written <- spec$stages(other)
  substitute(list(path = IN, column = COLUMN, by = BY),
             list(IN = target_sym(written[[length(written)]], other), COLUMN = dating$column, BY = dating$by))
}

# The UID join of a source's raw stage, as a call. A badge consumer's join
# also takes the star + date fallback from the badge history, and a source
# with a `partition` joins each row on the key of its value. A source with
# `appointed_by` rules out later hires, and one with `yob_fallback` joins the
# rows that its key finds no alias for again without the birth year. A
# regular source with `members` leaves its rows named by a member ID alone
# unmatched, for its event stage to resolve through the officer crosswalk,
# and a source with key "member" resolves every row through it.
uid_join <- function(s) {
  if (identical(s$key, "member")) {
    return(substitute(uid$join_member(IN, member_parquet, COLUMN),
                      list(IN = target_sym("raw", s), COLUMN = s$members$column)))
  }
  if (identical(s$key, "regular")) {
    consumer <- !is.null(s$badge_consumer)
    join <- substitute(
      uid$join(IN, ON, officer_path = officer_parquet, badge_path = BADGE, badge_dates = DATES),
      list(IN = target_sym("raw", s), ON = s$on, BADGE = if (consumer) quote(badge_parquet),
           DATES = s$badge_consumer$dates)
    )
    if (!is.null(s$partition)) join$partition <- s$partition
    if (!is.null(s$members)) join$member <- s$members$column
  } else {
    join <- substitute(uid$join_asof(IN, by = BY, officer_path = officer_parquet),
                       list(IN = target_sym("raw", s), BY = s$by))
  }
  if (!is.null(s$appointed_by)) join$appointed_by <- appointed_by(s)
  if (s$yob_fallback) join$yob_fallback <- TRUE
  join
}

# The release rule of a source with `releases` on the UID join `join`, as a
# call, or `join` for any other source.
release_rule <- function(s, join) {
  if (is.null(s$releases)) return(join)
  substitute(releases$keep(JOIN, ID, RULE), list(JOIN = join, ID = s$id, RULE = s$releases))
}

# Event links are selected from the shift-level intervals of the one source
# with a shift stage.
shift_sym <- target_sym("shift", spec$shift_source(specs))

# The rows that a source's stage writes, as a call.
#   raw    the importer's rows. A distinct source keeps one copy of each
#          exact repeat and collapses the rows that differ only in its
#          `vary` columns.
#   keyed  the UID join of the raw stage. A source with `releases` keeps one
#          row per record and uid (`proc/releases.R`). A distinct source
#          makes one row of the rows with one non-null uid that differ only in
#          `uid_reason` and its `keyed_vary` columns. A source with `changes`
#          then gets the end of each change's window (`proc/changes.R`), and a
#          source with a shift stage its AIDs, one row per released record.
#   shift  the keyed stage collapsed to one row per AID.
#   event  the keyed stage with each event linked to the shifts. A regular
#          source with `members` first resolves its rows named by a member
#          ID alone through the officer crosswalk.
stage_rows <- function(s, stage) {
  switch(
    stage,
    raw = {
      rows <- substitute(MOD$build(), list(MOD = as.symbol(s$name)))
      if (s$distinct) substitute(repeats$drop(ROWS, vary = VARY), list(ROWS = rows, VARY = s$vary))
      else rows
    },
    keyed = {
      rows <- release_rule(s, uid_join(s))
      if (s$distinct) {
        rows <- substitute(repeats$drop(ROWS, resolved = TRUE, vary = VARY),
                           list(ROWS = rows, VARY = s$keyed_vary))
      }
      if (!is.null(s$changes)) {
        rows <- substitute(changes$windows(ROWS, DATE, END),
                           list(ROWS = rows, DATE = s$changes$date, END = s$changes$end))
        if (!is.null(s$changes$where)) rows$where <- s$changes$where
        if (isTRUE(s$changes$close)) rows$close <- TRUE
      }
      if (s$shift) substitute(aid$assign(ROWS), list(ROWS = rows)) else rows
    },
    shift = substitute(aid$collapse(IN), list(IN = target_sym("keyed", s))),
    event = {
      keyed <- target_sym("keyed", s)
      if (identical(s$key, "regular") && !is.null(s$members)) {
        keyed <- substitute(uid$join_member(IN, member_parquet, COLUMN),
                            list(IN = keyed, COLUMN = s$members$column))
      }
      substitute(aid$join_asof(IN, assignment_path = SHIFT), list(IN = keyed, SHIFT = shift_sym))
    }
  )
}

# A source's target at one stage writes its rows to the stage's file. The raw
# stage also depends on the input files.
stage_target <- function(s, stage) {
  command <- substitute(
    sink_lf(ROWS, OUT, KEY),
    list(ROWS = stage_rows(s, stage), OUT = spec$stage_path(s, stage),
         KEY = spec$sort_key(s, stage))
  )
  if (identical(stage, "raw")) {
    command <- substitute(
      {
        INPUT
        COMMAND
      },
      list(INPUT = target_sym("input", s), COMMAND = command)
    )
  }
  tar_target_raw(paste0(stage, "_", s$name), command)
}

stage_targets <- unlist(lapply(specs, function(s) {
  lapply(spec$stages(s), function(stage) stage_target(s, stage))
}), recursive = FALSE)

# The badge history, from the keyed stages of the badge roster source and the
# observed badge evidence. Badge consumers' UID joins read it.
roster_specs <- Filter(spec$badge_roster, specs)
observed_specs <- Filter(function(s) identical(s$badge_evidence$kind, "observed"), specs)
badge_targets <- lapply(roster_specs, function(s) {
  evidence <- call_of("list", stats::setNames(
    lapply(observed_specs, function(e) {
      substitute(list(path = IN, date = DATE),
                 list(IN = target_sym("keyed", e), DATE = e$badge_evidence$date))
    }),
    vapply(observed_specs, function(e) e$name, character(1))
  ))
  tar_target_raw(
    "badge_parquet",
    substitute(
      sink_lf(badge$build(IN, PRECEDENCE, EVIDENCE), OUT, KEY),
      list(IN = target_sym("keyed", s), PRECEDENCE = s$badge_evidence$precedence,
           EVIDENCE = evidence, OUT = spec$badge_path(), KEY = spec$badge_order())
    )
  )
})

# Rows of each distinct source that its stages drop, for the row count checks
# in proc/integrity.R. The stage targets only write files, so these targets
# count from the same importer and UID join. repeats_raw_<name> counts the
# importer's rows, the exact repeats that the raw stage drops and the
# variants it collapses, from the importer alone. removed_<name> adds, for a
# source with `releases`, the rows that the release rule supersedes, and the
# exact repeats that the keyed stage drops and the variants it collapses,
# from the UID join of the raw stage and the officer lookup, or none for a
# source without a UID join.
distinct_specs <- Filter(function(s) s$distinct, specs)
repeats_targets <- unlist(lapply(distinct_specs, function(s) {
  keyed <- if (identical(s$key, "none")) {
    quote(c(keyed = 0, keyed_variants = 0))
  } else {
    substitute(repeats$tally(JOIN, resolved = TRUE, vary = VARY),
               list(JOIN = release_rule(s, uid_join(s)), VARY = s$keyed_vary))
  }
  if (!is.null(s$releases)) {
    keyed <- substitute(c(releases$tally(JOIN, ID, RULE), KEYED),
                        list(JOIN = uid_join(s), ID = s$id, RULE = s$releases, KEYED = keyed))
  }
  list(
    tar_target_raw(
      paste0("repeats_raw_", s$name),
      substitute(
        {
          INPUT
          repeats$tally(MOD$build(), vary = VARY)
        },
        list(INPUT = target_sym("input", s), MOD = as.symbol(s$name), VARY = s$vary)
      ),
      format = "rds"
    ),
    tar_target_raw(
      paste0("removed_", s$name),
      substitute(c(RAW, KEYED), list(RAW = target_sym("repeats_raw", s), KEYED = keyed)),
      format = "rds"
    )
  )
}), recursive = FALSE)

# The counts of the importer of each source declared `tally`, for the facts
# of proc/integrity.R: the rows it reads and leaves out and the values it
# changes by rule, from the importer alone.
tally_specs <- Filter(function(s) s$tally, specs)
tally_targets <- lapply(tally_specs, function(s) {
  tar_target_raw(
    paste0("tally_", s$name),
    substitute(
      {
        INPUT
        MOD$tally()
      },
      list(INPUT = target_sym("input", s), MOD = as.symbol(s$name))
    ),
    format = "rds"
  )
})

# The tied candidates of every event source, from the event tables and the
# shift-level assignment table, with the ranking of the event links.
event_specs <- spec$event_sources(specs)
events <- call_of("c", unname(targets_of(event_specs, "event")))
tie_targets <- if (length(event_specs)) list(tar_target_raw(
  "tie_parquet",
  substitute(
    sink_lf(aid$ties(EVT, assignment_path = SHIFT), OUT, KEY),
    list(EVT = events, SHIFT = shift_sym, OUT = spec$tie_path(), KEY = spec$tie_order())
  )
))

# The officer crosswalk of the sources declared with `members`
# (`proc/member.R`), from their raw stages, the keyed stages of those with a
# regular UID join, the arrest event table and the shift-level assignment
# table, and its private copy with the names of each UID's aliases in the
# officer lookup, readable by its owner alone and left out of manifest.tsv.
member_specs <- spec$member_sources(specs)
member_targets <- if (length(member_specs)) {
  sources_call <- call_of("list", stats::setNames(lapply(member_specs, function(s) {
    substitute(list(name = NAME, id = ID, members = MEMBERS, raw = RAW, keyed = KEYED),
               list(NAME = s$name, ID = s$id, MEMBERS = s$members, RAW = target_sym("raw", s),
                    KEYED = if (identical(s$key, "regular")) target_sym("keyed", s)))
  }), vapply(member_specs, function(s) s$name, character(1))))
  list(
    tar_target_raw(
      "member_parquet",
      substitute(
        sink_lf(member$build(SOURCES, ARREST, SHIFT), OUT, KEY),
        list(SOURCES = sources_call, ARREST = target_sym("event", spec$arrest_source(specs)), SHIFT = shift_sym,
             OUT = spec$member_path(), KEY = spec$member_order())
      )
    ),
    tar_target_raw(
      "member_names_parquet",
      substitute(
        sink_private(member$names_of(member_parquet, officer_parquet), OUT, KEY),
        list(OUT = spec$member_names_path(), KEY = spec$member_names_order())
      )
    )
  )
}

# Pipeline-health report. `diagnostics$build()` reads the files that
# proc/spec.R lays out: the event tables, the shift-level assignment table
# (for the coverage bounds) and the tied candidates; for the copied force
# reports, the raw stage of a force source with `releases`; for the accused
# officers of complaints by system, their raw stage; for the penalties and the
# pairs of a complaint and a force report, their tables and the complaint
# table; and for the probable split identities of proc/identity.R, the officer
# lookup, the badge history, the event and shift tables and the last stages
# of the badge consumers (the consumer signal). The block lists
# their targets, so the report re-renders only when one of them changes. Runs
# last in the DAG. The review sheet of `./make.sh identity-review` is not an
# input.
accused_spec <- spec$accused_source(specs)
force_spec <- spec$force_source(specs)
complaint_specs <- Filter(Negate(is.null), spec$complaint_sources(specs))
diagnostics_inputs <- call_of("c", c(
  unname(targets_of(event_specs, "event")), shift_sym,
  if (!is.null(force_spec$releases)) target_sym("raw", force_spec),
  if (!is.null(accused_spec)) target_sym("raw", accused_spec),
  lapply(unname(complaint_specs), function(s) target_sym(utils::tail(spec$stages(s), 1L), s)),
  if (length(event_specs)) quote(tie_parquet), if (length(roster_specs)) quote(badge_parquet),
  lapply(unname(identity$consumer_sources(specs)), function(s) target_sym(utils::tail(spec$stages(s), 1L), s)),
  quote(officer_parquet)
))
diagnostics_target <- tar_target_raw(
  "diagnostics_md",
  substitute(
    {
      IN
      diagnostics$build("diagnostics.md")
    },
    list(IN = diagnostics_inputs)
  )
)

# Integrity checks of every db/ output and the officer lookup. Writes
# validation.md and fails the build if any check fails. The rows removed
# from distinct sources reconcile their row counts, and the counts of the
# sources declared `tally` are among its facts. The badge checks rerun
# the star + date rule on each consumer's raw stage. `integrity$check()`
# reads the files of `spec$files()`; the block lists their targets, so the
# checks rerun when one of them changes.
file_target <- function(f) {
  if (f$stage %in% c("badge", "tie", "member", "member_names", "officer_table", "officer")) {
    as.symbol(paste0(f$stage, "_parquet"))
  } else {
    as.symbol(paste0(f$stage, "_", f$table))
  }
}
output_files <- spec$files(specs)
outputs <- call_of("c", lapply(Filter(function(f) !f$stage %in% c("officer", "member_names"), output_files),
                               file_target))
removed <- call_of("list", targets_of(distinct_specs, "removed"))
tallies <- call_of("list", targets_of(tally_specs, "tally"))
validation_target <- tar_target_raw(
  "validation_md",
  substitute(
    {
      IN
      integrity$validate("validation.md", removed = REMOVED, tallies = TALLIES)
    },
    list(IN = call_of("c", lapply(output_files, file_target)), REMOVED = removed, TALLIES = tallies)
  )
)

# Digests of the raw inputs rerun only when an input target's files change.
# The manifest itself is written after validation passes.
manifest_targets <- list(
  tar_target_raw(
    "manifest_inputs",
    substitute(
      manifest$inputs(c(IN, clear_officer_evidence, supplemental_officer_evidence)),
      list(IN = call_of("c", unname(targets_of(specs, "input"))))
    ),
    format = "rds"
  ),
  tar_target_raw(
    "manifest_tsv",
    substitute(
      {
        validation_md
        manifest$write(manifest_inputs, OUT, "manifest.tsv")
      },
      list(OUT = outputs)
    )
  )
)

c(
  input_targets,
  stage_targets,
  officer_inputs,
  list(officer_target, officer_table_target),
  badge_targets,
  repeats_targets,
  tally_targets,
  tie_targets,
  member_targets,
  list(diagnostics_target, validation_target),
  manifest_targets
)
