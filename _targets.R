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
#'   private/officer.parquet      officer UID table, with the sources of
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
#' Sources declared `distinct` in `proc/spec.R` (the event sources and
#' warrant) keep one copy of each exact repeat of source rows in the raw
#' stage, and collapse source rows that differ only in the columns a source
#' declares in `vary`. The keyed stage makes one row of the rows with one
#' non-null uid that differ only in `uid_reason` and the columns the source
#' declares in `keyed_vary` (`proc/repeats.R`). For `proc/integrity.R`, the
#' repeats_raw_<name> targets count the rows that the raw stage drops, from
#' the importer alone, and the removed_<name> targets add those that the
#' keyed stage drops.
#'
#' Each source's last stage writes directly to db/<name>.parquet, so the
#' canonical output is always at the same flat path regardless of how many
#' stages that source goes through:
#'   beat, roster                  (1 stage)   -> db/<name>.parquet
#'   award, military, warrant      (2 stages)  -> db/<name>.parquet
#'   arrest, contact, force, stop  (3 stages)  -> db/<name>.parquet
#'   assignment                    (3 stages, the last one row per AID)
#'                                             -> db/<name>.parquet
#' The exception is star, the badge roster source: its two stages stay under
#' db/stages/, and the badge history at db/badge.parquet takes the place of
#' its final table. The badge history also reads the keyed stages of the
#' observed badge evidence (assignment and stop), and the UID join of a
#' badge consumer (warrant) reads the badge history.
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
  proc/officer,
  proc/uid,
  proc/aid,
  proc/badge,
  proc/diagnostics,
  proc/integrity,
  proc/manifest,
  proc/parquet,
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

sink_officer <- function(paths, clear, supplemental, uid_key, registry, out_path, key) {
  sink_lf(officer$generate_key(
    paths = paths,
    clear_path = clear,
    supplemental_path = supplemental,
    uid_key_path = uid_key,
    registry_path = if (length(registry)) registry else NULL
  ), out_path, key)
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
# once, from the badge roster source, badge_parquet (the badge history), and
# once, from the event sources, tie_parquet (the tied candidates).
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
# Only the sources declared `lookup` add aliases.
officer_target <- tar_target_raw(
  "officer_parquet",
  substitute(
    sink_officer(
      PATHS, clear_officer_evidence, supplemental_officer_evidence,
      officer_uid_key, officer_registry, OUT, KEY
    ),
    list(PATHS = call_of("c", targets_of(spec$lookup_sources(specs), "raw")),
         OUT = spec$officer_path(), KEY = spec$officer_order())
  )
)

# The UID join of a source's raw stage, as a call. A badge consumer's join
# also takes the star + date fallback from the badge history.
uid_join <- function(s) {
  if (identical(s$key, "regular")) {
    consumer <- !is.null(s$badge_consumer)
    substitute(
      uid$join(IN, ON, officer_path = officer_parquet, badge_path = BADGE, badge_dates = DATES),
      list(IN = target_sym("raw", s), ON = s$on, BADGE = if (consumer) quote(badge_parquet),
           DATES = s$badge_consumer$dates)
    )
  } else {
    substitute(uid$join_asof(IN, by = BY, officer_path = officer_parquet),
               list(IN = target_sym("raw", s), BY = s$by))
  }
}

# Event links are selected from the shift-level intervals of the one source
# with a shift stage.
shift_sym <- target_sym("shift", spec$shift_source(specs))

# The rows that a source's stage writes, as a call.
#   raw    the importer's rows. A distinct source keeps one copy of each
#          exact repeat and collapses the rows that differ only in its
#          `vary` columns.
#   keyed  the UID join of the raw stage. A distinct source makes one row of
#          the rows with one non-null uid that differ only in `uid_reason`
#          and its `keyed_vary` columns. A source with a shift stage then
#          gets its AIDs, one row per released record.
#   shift  the keyed stage collapsed to one row per AID.
#   event  the keyed stage with each event linked to the shifts.
stage_rows <- function(s, stage) {
  switch(
    stage,
    raw = {
      rows <- substitute(MOD$build(), list(MOD = as.symbol(s$name)))
      if (s$distinct) substitute(repeats$drop(ROWS, vary = VARY), list(ROWS = rows, VARY = s$vary))
      else rows
    },
    keyed = {
      rows <- uid_join(s)
      if (s$distinct) {
        rows <- substitute(repeats$drop(ROWS, resolved = TRUE, vary = VARY),
                           list(ROWS = rows, VARY = s$keyed_vary))
      }
      if (s$shift) substitute(aid$assign(ROWS), list(ROWS = rows)) else rows
    },
    shift = substitute(aid$collapse(IN), list(IN = target_sym("keyed", s))),
    event = substitute(aid$join_asof(IN, assignment_path = SHIFT),
                       list(IN = target_sym("keyed", s), SHIFT = shift_sym))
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
consumer_specs <- Filter(function(s) !is.null(s$badge_consumer), specs)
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
# variants it collapses, from the importer alone. removed_<name> adds the
# exact repeats that the keyed stage drops and the variants it collapses,
# from the UID join of the raw stage and the officer lookup.
distinct_specs <- Filter(function(s) s$distinct, specs)
repeats_targets <- unlist(lapply(distinct_specs, function(s) {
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
      substitute(c(RAW, repeats$tally(JOIN, resolved = TRUE, vary = VARY)),
                 list(RAW = target_sym("repeats_raw", s), JOIN = uid_join(s), VARY = s$keyed_vary)),
      format = "rds"
    )
  )
}), recursive = FALSE)

# The tied candidates of every event source, from the event tables and the
# shift-level assignment table, with the ranking of the event links.
event_specs <- spec$event_sources(specs)
events <- call_of("c", unname(targets_of(event_specs, "event")))
event_names <- vapply(event_specs, function(s) s$name, character(1))
tie_targets <- if (length(event_specs)) list(tar_target_raw(
  "tie_parquet",
  substitute(
    sink_lf(aid$ties(EVT, assignment_path = SHIFT), OUT, KEY),
    list(EVT = events, SHIFT = shift_sym, OUT = spec$tie_path(), KEY = spec$tie_order())
  )
))

# Pipeline-health report. Depends on every event_* target plus the
# assignment file (for the coverage bounds) and the tied candidates, so it
# re-renders only when the underlying parquets change. Runs last in the DAG.
# With badge consumers, it also runs the star + date rule on each consumer's
# name-resolved rows, from its raw stage, the officer lookup and the badge
# history. With a badge history and a force table, it counts the probable
# split identities of proc/identity.R from them, the officer lookup, the
# shift-level assignment table and the event tables, which it already
# depends on. The review sheet of `./make.sh identity-review` is not an input.
consumers <- call_of("list", stats::setNames(
  lapply(consumer_specs, function(s) {
    substitute(list(raw = IN, on = ON, dates = DATES, floor = FLOOR),
               list(IN = target_sym("raw", s), ON = s$on,
                    DATES = s$badge_consumer$dates, FLOOR = s$badge_consumer$floor))
  }),
  vapply(consumer_specs, function(s) s$name, character(1))
))
force_spec <- spec$force_source(specs)
identity_files <- if (length(roster_specs) && !is.null(force_spec)) {
  substitute(
    list(officer_path = officer_parquet, badge_path = badge_parquet, force_path = FORCE,
         shift_path = SHIFT, event_paths = EVT),
    list(FORCE = target_sym("event", force_spec), SHIFT = shift_sym, EVT = events)
  )
}
diagnostics_target <- tar_target_raw(
  "diagnostics_md",
  if (length(consumer_specs)) {
    substitute(
      diagnostics$build(stats::setNames(EVT, NMS), SHIFT, "diagnostics.md",
                        badge = list(path = badge_parquet, officer_path = officer_parquet,
                                     consumers = CONSUMERS),
                        identity = IDENTITY, tie_path = tie_parquet),
      list(EVT = events, NMS = event_names, SHIFT = shift_sym, CONSUMERS = consumers,
           IDENTITY = identity_files)
    )
  } else {
    substitute(
      diagnostics$build(stats::setNames(EVT, NMS), SHIFT, "diagnostics.md",
                        identity = IDENTITY, tie_path = tie_parquet),
      list(EVT = events, NMS = event_names, SHIFT = shift_sym, IDENTITY = identity_files)
    )
  }
)

# Integrity checks of every db/ output and the officer lookup. Writes
# validation.md and fails the build if any check fails. The rows removed
# from distinct sources reconcile their row counts. The badge checks rerun
# the star + date rule on each consumer's raw stage.
output_syms <- c(unlist(lapply(specs, function(s) {
  lapply(spec$stages(s), function(stage) target_sym(stage, s))
})), if (length(roster_specs)) quote(badge_parquet), if (length(event_specs)) quote(tie_parquet))
tie_path <- if (length(event_specs)) quote(tie_parquet) else spec$tie_path()
outputs <- call_of("c", output_syms)
removed <- call_of("list", targets_of(distinct_specs, "removed"))
validation_target <- tar_target_raw(
  "validation_md",
  if (length(roster_specs)) {
    substitute(
      {
        OUT
        integrity$validate("validation.md", officer_path = officer_parquet, removed = REMOVED,
                           badge_path = badge_parquet, tie_path = TIE)
      },
      list(OUT = outputs, REMOVED = removed, TIE = tie_path)
    )
  } else {
    substitute(
      {
        OUT
        integrity$validate("validation.md", officer_path = officer_parquet, removed = REMOVED,
                           tie_path = TIE)
      },
      list(OUT = outputs, REMOVED = removed, TIE = tie_path)
    )
  }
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
  list(officer_target),
  badge_targets,
  repeats_targets,
  tie_targets,
  list(diagnostics_target, validation_target),
  manifest_targets
)
