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
#' declares in `keyed_vary` (`proc/repeats.R`). The removed_<name> targets
#' count those rows for `proc/integrity.R`.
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
#' Source stages are generated from `spec$sources()`. Input file targets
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
  import/arrest,
  import/assignment,
  import/award,
  import/beat,
  import/contact,
  import/force,
  import/military,
  import/roster,
  import/star,
  import/stop,
  import/warrant,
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
#   raw_<name>              always
#   keyed_<name>            iff spec$key != "none"
#   shift_<name>            iff spec$shift
#   event_<name>            iff spec$event
#   removed_<name>          iff spec$distinct
# once, from the badge roster source, badge_parquet (the badge history), and
# once, from the event sources, tie_parquet (the tied candidates).
#
# Target names are bare symbols; tar_target_raw + substitute preserves the
# symbols in each command so {targets} can see the edges via codetools.
# Output paths and sort keys are substituted as literals, so changing either
# in proc/spec.R changes the command and invalidates the target.
# ---------------------------------------------------------------------------

specs <- spec$sources()

input_cue <- tar_cue(
  mode = if (identical(Sys.getenv("CPAD_INPUT_CUE"), "thorough")) "thorough" else "always"
)

input_targets <- lapply(specs, function(s) {
  code <- c(paste0("import/", s$name, ".R"), "proc/utility.R")
  if (identical(s$name, "assignment")) {
    code <- c(code, "proc/assignment_id.R")
  }
  tar_target_raw(
    paste0("input_", s$name),
    substitute(
      c(CODE, as.character(unlist(MOD$path(), use.names = FALSE))),
      list(MOD = as.symbol(s$name), CODE = code)
    ),
    cue = input_cue
  )
})

# The rows of a distinct source with its exact repeats dropped and the rows
# that differ only in its `vary` columns collapsed, as a call. At the keyed
# stage (`resolved`), the rows with one non-null uid that differ only in
# `uid_reason` and the `keyed_vary` columns are collapsed.
distinct_rows <- function(s, frame, resolved = FALSE) {
  vary <- if (resolved) s$keyed_vary else s$vary
  if (resolved && length(vary)) {
    substitute(repeats$drop(FRAME, resolved = TRUE, vary = VARY), list(FRAME = frame, VARY = vary))
  } else if (resolved) {
    substitute(repeats$drop(FRAME, resolved = TRUE), list(FRAME = frame))
  } else if (length(vary)) {
    substitute(repeats$drop(FRAME, vary = VARY), list(FRAME = frame, VARY = vary))
  } else {
    substitute(repeats$drop(FRAME), list(FRAME = frame))
  }
}

# A distinct source keeps one copy of each repeated source row and collapses
# the rows that differ only in its `vary` columns.
raw_targets <- lapply(specs, function(s) {
  values <- list(
    INPUT = as.symbol(paste0("input_", s$name)),
    MOD = as.symbol(s$name),
    OUT = spec$raw_path(s),
    KEY = spec$sort_key(s, "raw"),
    ROWS = distinct_rows(s, substitute(MOD$build(), list(MOD = as.symbol(s$name))))
  )
  cmd <- if (isTRUE(s$distinct)) {
    substitute(
      {
        INPUT
        parquet_code
        repeats_code
        sink_lf(ROWS, OUT, KEY)
      },
      values
    )
  } else {
    substitute(
      {
        INPUT
        parquet_code
        sink_lf(MOD$build(), OUT, KEY)
      },
      values
    )
  }
  tar_target_raw(paste0("raw_", s$name), cmd)
})

officer_inputs <- list(
  tar_target(clear_officer_evidence, "raw/complaint/clear/clear_cpd_witness.csv"),
  tar_target(supplemental_officer_evidence, "raw/roster/misc/roster_1936-2017_2017-04.csv"),
  tar_target(officer_uid_key, "private/officer-uid.key"),
  tar_target(
    officer_registry,
    "private/officer-uid-registry.csv"[file.exists("private/officer-uid-registry.csv")],
    cue = input_cue
  ),
  tar_target(uid_code, c("proc/officer.R", "proc/uid.R", "proc/utility.R")),
  tar_target(aid_code, c("proc/aid.R", "proc/assignment_id.R")),
  tar_target(badge_code, "proc/badge.R"),
  tar_target(diagnostics_code, "proc/diagnostics.R"),
  tar_target(identity_code, c("proc/identity.R", "proc/spec.R")),
  tar_target(integrity_code, c("proc/integrity.R", "proc/spec.R")),
  tar_target(manifest_code, "proc/manifest.R"),
  tar_target(parquet_code, "proc/parquet.R"),
  tar_target(repeats_code, "proc/repeats.R")
)

# The explicit list of raw target symbols gives targets dependency edges.
# Their names are the source names that the lookup records in `sources`.
# A source declared `lookup = FALSE` adds no aliases.
lookup_specs <- Filter(function(s) !isFALSE(s$lookup), specs)
raw_syms <- stats::setNames(
  lapply(lookup_specs, function(s) as.symbol(paste0("raw_", s$name))),
  vapply(lookup_specs, function(s) s$name, character(1))
)
officer_target <- tar_target_raw(
  "officer_parquet",
  substitute(
    {
      uid_code
      parquet_code
      sink_officer(
        PATHS, clear_officer_evidence, supplemental_officer_evidence,
        officer_uid_key, officer_registry, "private/officer.parquet", KEY
      )
    },
    list(PATHS = as.call(c(list(quote(c)), raw_syms)), KEY = spec$officer_order())
  )
)

# The UID join of a source's raw stage, as a call. A badge consumer's join
# also takes the star + date fallback from the badge history.
uid_join <- function(s) {
  raw_sym <- as.symbol(paste0("raw_", s$name))
  if (identical(s$key, "regular") && !is.null(s$badge_consumer)) {
    substitute(
      uid$join(IN, ON, officer_path = officer_parquet, badge_path = badge_parquet,
               badge_dates = DATES),
      list(IN = raw_sym, ON = s$on, DATES = s$badge_consumer$dates)
    )
  } else if (identical(s$key, "regular")) {
    substitute(uid$join(IN, ON, officer_path = officer_parquet), list(IN = raw_sym, ON = s$on))
  } else {
    substitute(uid$join_asof(IN, by = BY, officer_path = officer_parquet),
               list(IN = raw_sym, BY = s$by))
  }
}

# The command of a target that runs a badge consumer's UID join also tracks
# proc/badge.R, after its first line.
with_badge_code <- function(s, cmd) {
  if (is.null(s$badge_consumer)) return(cmd)
  as.call(append(as.list(cmd), list(quote(badge_code)), after = 2L))
}

# A distinct source makes one row of the rows with one non-null uid that
# differ only in `uid_reason` and its `keyed_vary` columns.
keyed_targets <- lapply(
  Filter(function(s) s$key != "none", specs),
  function(s) {
    values <- list(JOIN = uid_join(s), OUT = spec$keyed_path(s), KEY = spec$sort_key(s, "keyed"),
                   ROWS = distinct_rows(s, uid_join(s), resolved = TRUE))
    cmd <- if (identical(s$name, "assignment")) {
      substitute(
        {
          uid_code
          aid_code
          parquet_code
          sink_lf(aid$assign(JOIN), OUT, KEY)
        },
        values
      )
    } else if (isTRUE(s$distinct)) {
      substitute(
        {
          uid_code
          parquet_code
          repeats_code
          sink_lf(ROWS, OUT, KEY)
        },
        values
      )
    } else {
      substitute(
        {
          uid_code
          parquet_code
          sink_lf(JOIN, OUT, KEY)
        },
        values
      )
    }
    tar_target_raw(paste0("keyed_", s$name), with_badge_code(s, cmd))
  }
)

# The badge history, from the keyed stages of the badge roster source and the
# observed badge evidence. Badge consumers' UID joins read it.
roster_specs <- Filter(spec$badge_roster, specs)
observed_specs <- Filter(function(s) identical(s$badge_evidence$kind, "observed"), specs)
consumer_specs <- Filter(function(s) !is.null(s$badge_consumer), specs)
badge_targets <- lapply(roster_specs, function(s) {
  evidence <- as.call(c(list(quote(list)), stats::setNames(
    lapply(observed_specs, function(e) {
      substitute(list(path = IN, date = DATE),
                 list(IN = as.symbol(paste0("keyed_", e$name)), DATE = e$badge_evidence$date))
    }),
    vapply(observed_specs, function(e) e$name, character(1))
  )))
  tar_target_raw(
    "badge_parquet",
    substitute(
      {
        badge_code
        parquet_code
        sink_lf(badge$build(IN, PRECEDENCE, EVIDENCE), OUT, KEY)
      },
      list(IN = as.symbol(paste0("keyed_", s$name)), PRECEDENCE = s$badge_evidence$precedence,
           EVIDENCE = evidence, OUT = spec$badge_path(), KEY = spec$badge_order())
    )
  )
})

# Rows of each distinct source: its importer's rows, the exact repeats that
# its raw and keyed stages drop and the variants that its raw and keyed
# stages collapse. The stage targets only write files, so this target counts
# from the same importer and UID join, for the row count checks in
# proc/integrity.R.
distinct_specs <- Filter(function(s) isTRUE(s$distinct), specs)
removed_targets <- lapply(distinct_specs, function(s) {
  values <- list(BUILD = substitute(MOD$build(), list(MOD = as.symbol(s$name))),
                 JOIN = uid_join(s), VARY = s$vary, KEYED = s$keyed_vary)
  tally <- if (length(s$vary) && length(s$keyed_vary)) {
    substitute(repeats$tally(BUILD, JOIN, vary = VARY, keyed_vary = KEYED), values)
  } else if (length(s$vary)) {
    substitute(repeats$tally(BUILD, JOIN, vary = VARY), values)
  } else if (length(s$keyed_vary)) {
    substitute(repeats$tally(BUILD, JOIN, keyed_vary = KEYED), values)
  } else {
    substitute(repeats$tally(BUILD, JOIN), values)
  }
  tar_target_raw(
    paste0("removed_", s$name),
    with_badge_code(s, substitute(
      {
        INPUT
        uid_code
        repeats_code
        TALLY
      },
      list(INPUT = as.symbol(paste0("input_", s$name)), TALLY = tally)
    )),
    format = "rds"
  )
})

# The shift stage collapses keyed assignment variants to one row per AID.
shift_targets <- lapply(Filter(function(s) isTRUE(s$shift), specs), function(s) {
  tar_target_raw(
    paste0("shift_", s$name),
    substitute(
      {
        aid_code
        parquet_code
        sink_lf(aid$collapse(IN), OUT, KEY)
      },
      list(IN = as.symbol(paste0("keyed_", s$name)), OUT = spec$shift_path(s),
           KEY = spec$sort_key(s, "shift"))
    )
  )
})

# Event links are selected from the shift-level assignment intervals.
event_targets <- lapply(Filter(function(s) s$event, specs), function(s) {
  keyed_sym <- as.symbol(paste0("keyed_", s$name))
  out_path <- spec$event_path(s)
  tar_target_raw(
    paste0("event_", s$name),
    substitute(
      {
        aid_code
        parquet_code
        sink_lf(aid$join_asof(IN, assignment_path = shift_assignment), OUT, KEY)
      },
      list(IN = keyed_sym, OUT = out_path, KEY = spec$sort_key(s, "event"))
    )
  )
})

# The tied candidates of every event source, from the event tables and the
# shift-level assignment table, with the ranking of the event links.
event_specs <- Filter(function(s) s$event, specs)
event_syms <- lapply(event_specs, function(s) {
  as.symbol(paste0("event_", s$name))
})
event_names <- vapply(event_specs, function(s) s$name, character(1))
tie_targets <- if (length(event_specs)) list(tar_target_raw(
  "tie_parquet",
  substitute(
    {
      aid_code
      parquet_code
      sink_lf(aid$ties(EVT, assignment_path = shift_assignment), OUT, KEY)
    },
    list(EVT = as.call(c(list(quote(c)), event_syms)), OUT = spec$tie_path(), KEY = spec$tie_order())
  )
))

# Pipeline-health report. Depends on every event_* target plus the
# assignment file (for the coverage bounds) and the tied candidates, so it
# re-renders only when the underlying parquets change. Runs last in the DAG.
# The match statuses it counts are the constants of proc/aid.R, so it also
# depends on aid_code.
# With badge consumers, it also runs the star + date rule on each consumer's
# name-resolved rows, from its raw stage, the officer lookup and the badge
# history. With a badge history and a force table, it counts the probable
# split identities of proc/identity.R from them, the officer lookup, the
# shift-level assignment table and the event tables, which it already
# depends on. The review sheet of `./make.sh identity-review` is not an input.
consumers <- as.call(c(list(quote(list)), stats::setNames(
  lapply(consumer_specs, function(s) {
    substitute(list(raw = IN, on = ON, dates = DATES, floor = FLOOR),
               list(IN = as.symbol(paste0("raw_", s$name)), ON = s$on,
                    DATES = s$badge_consumer$dates, FLOOR = s$badge_consumer$floor))
  }),
  vapply(consumer_specs, function(s) s$name, character(1))
)))
identity_files <- if (length(roster_specs) && "force" %in% event_names) {
  substitute(
    list(officer_path = officer_parquet, badge_path = badge_parquet, force_path = event_force,
         shift_path = shift_assignment, event_paths = EVT),
    list(EVT = as.call(c(list(quote(c)), event_syms)))
  )
}
diagnostics_target <- tar_target_raw(
  "diagnostics_md",
  if (length(consumer_specs)) {
    substitute(
      {
        diagnostics_code
        aid_code
        uid_code
        badge_code
        identity_code
        diagnostics$build(stats::setNames(EVT, NMS), shift_assignment, "diagnostics.md",
                          badge = list(path = badge_parquet, officer_path = officer_parquet,
                                       consumers = CONSUMERS),
                          identity = IDENTITY, tie_path = tie_parquet)
      },
      list(EVT = as.call(c(list(quote(c)), event_syms)), NMS = event_names, CONSUMERS = consumers,
           IDENTITY = identity_files)
    )
  } else {
    substitute(
      {
        diagnostics_code
        aid_code
        identity_code
        diagnostics$build(stats::setNames(EVT, NMS), shift_assignment, "diagnostics.md",
                          identity = IDENTITY, tie_path = tie_parquet)
      },
      list(
        EVT = as.call(c(list(quote(c)), event_syms)),
        NMS = event_names,
        IDENTITY = identity_files
      )
    )
  }
)

# Integrity checks of every db/ output and the officer lookup. Writes
# validation.md and fails the build if any check fails. The window and
# match statuses of event links are the constants of proc/aid.R, so the
# target also depends on aid_code. The rows removed from distinct sources
# reconcile their row counts. The badge checks rerun the star + date rule
# on each consumer's raw stage, with proc/uid.R and proc/badge.R.
output_syms <- c(unlist(lapply(specs, function(s) {
  lapply(spec$stages(s), function(stage) as.symbol(paste0(stage, "_", s$name)))
})), if (length(roster_specs)) quote(badge_parquet), if (length(event_specs)) quote(tie_parquet))
tie_path <- if (length(event_specs)) quote(tie_parquet) else spec$tie_path()
outputs <- as.call(c(list(quote(c)), output_syms))
removed <- as.call(c(list(quote(list)), stats::setNames(
  lapply(distinct_specs, function(s) as.symbol(paste0("removed_", s$name))),
  vapply(distinct_specs, function(s) s$name, character(1))
)))
validation_target <- tar_target_raw(
  "validation_md",
  if (length(roster_specs)) {
    substitute(
      {
        integrity_code
        aid_code
        uid_code
        badge_code
        repeats_code
        OUT
        integrity$validate("validation.md", officer_path = officer_parquet, removed = REMOVED,
                           badge_path = badge_parquet, tie_path = TIE)
      },
      list(OUT = outputs, REMOVED = removed, TIE = tie_path)
    )
  } else {
    substitute(
      {
        integrity_code
        aid_code
        repeats_code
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
input_syms <- lapply(specs, function(s) as.symbol(paste0("input_", s$name)))
manifest_targets <- list(
  tar_target_raw(
    "manifest_inputs",
    substitute(
      {
        manifest_code
        manifest$inputs(c(IN, clear_officer_evidence, supplemental_officer_evidence))
      },
      list(IN = as.call(c(list(quote(c)), input_syms)))
    ),
    format = "rds"
  ),
  tar_target_raw(
    "manifest_tsv",
    substitute(
      {
        manifest_code
        validation_md
        manifest$write(manifest_inputs, OUT, "manifest.tsv")
      },
      list(OUT = outputs)
    )
  )
)

c(
  input_targets,
  raw_targets,
  officer_inputs,
  list(officer_target),
  keyed_targets,
  badge_targets,
  removed_targets,
  shift_targets,
  event_targets,
  tie_targets,
  list(diagnostics_target, validation_target),
  manifest_targets
)
