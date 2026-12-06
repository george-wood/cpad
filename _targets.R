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
#' Sources declared `distinct` in `proc/spec.R` (the event sources) keep one
#' copy of each exact repeat: of source rows in the raw stage, and of rows
#' with a non-null uid in the keyed stage (`proc/repeats.R`). The raw stage
#' also collapses source rows that differ only in the columns a source
#' declares in `vary`. The removed_<name> targets count those rows for
#' `proc/integrity.R`.
#'
#' Each source's last stage writes directly to db/<name>.parquet, so the
#' canonical output is always at the same flat path regardless of how many
#' stages that source goes through:
#'   beat, roster                  (1 stage)   -> db/<name>.parquet
#'   award, military, warrant      (2 stages)  -> db/<name>.parquet
#'   arrest, contact, force, stop  (3 stages)  -> db/<name>.parquet
#'   assignment                    (3 stages, the last one row per AID)
#'                                             -> db/<name>.parquet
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
  import/stop,
  import/warrant,
  proc/officer,
  proc/uid,
  proc/aid,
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
# that differ only in its `vary` columns collapsed, as a call.
distinct_rows <- function(s, frame) {
  if (length(s$vary)) {
    substitute(repeats$drop(FRAME, vary = VARY), list(FRAME = frame, VARY = s$vary))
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
  tar_target(diagnostics_code, "proc/diagnostics.R"),
  tar_target(integrity_code, c("proc/integrity.R", "proc/spec.R")),
  tar_target(manifest_code, "proc/manifest.R"),
  tar_target(parquet_code, "proc/parquet.R"),
  tar_target(repeats_code, "proc/repeats.R")
)

# The explicit list of raw target symbols gives targets dependency edges.
# Their names are the source names that the lookup records in `sources`.
raw_syms <- stats::setNames(
  lapply(specs, function(s) as.symbol(paste0("raw_", s$name))),
  vapply(specs, function(s) s$name, character(1))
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

# The UID join of a source's raw stage, as a call.
uid_join <- function(s) {
  raw_sym <- as.symbol(paste0("raw_", s$name))
  if (identical(s$key, "regular")) {
    substitute(uid$join(IN, ON, officer_path = officer_parquet), list(IN = raw_sym, ON = s$on))
  } else {
    substitute(uid$join_asof(IN, by = BY, officer_path = officer_parquet),
               list(IN = raw_sym, BY = s$by))
  }
}

# A distinct source keeps one copy of each repeated row with a non-null uid.
keyed_targets <- lapply(
  Filter(function(s) s$key != "none", specs),
  function(s) {
    values <- list(JOIN = uid_join(s), OUT = spec$keyed_path(s), KEY = spec$sort_key(s, "keyed"))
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
          sink_lf(repeats$drop(JOIN, resolved = TRUE), OUT, KEY)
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
    tar_target_raw(paste0("keyed_", s$name), cmd)
  }
)

# Rows of each distinct source: its importer's rows, the exact repeats that
# its raw and keyed stages drop and the variants that its raw stage
# collapses. The stage targets only write files, so this target counts from
# the same importer and UID join, for the row count checks in
# proc/integrity.R.
distinct_specs <- Filter(function(s) isTRUE(s$distinct), specs)
removed_targets <- lapply(distinct_specs, function(s) {
  values <- list(BUILD = substitute(MOD$build(), list(MOD = as.symbol(s$name))),
                 JOIN = uid_join(s), VARY = s$vary)
  tally <- if (length(s$vary)) {
    substitute(repeats$tally(BUILD, JOIN, vary = VARY), values)
  } else {
    substitute(repeats$tally(BUILD, JOIN), values)
  }
  tar_target_raw(
    paste0("removed_", s$name),
    substitute(
      {
        INPUT
        uid_code
        repeats_code
        TALLY
      },
      list(INPUT = as.symbol(paste0("input_", s$name)), TALLY = tally)
    ),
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

# Pipeline-health report. Depends on every event_* target plus the
# assignment file (for the coverage bounds), so it re-renders only when
# the underlying parquets change. Runs last in the DAG.
event_specs <- Filter(function(s) s$event, specs)
event_syms <- lapply(event_specs, function(s) {
  as.symbol(paste0("event_", s$name))
})
event_names <- vapply(event_specs, function(s) s$name, character(1))
diagnostics_target <- tar_target_raw(
  "diagnostics_md",
  substitute(
    {
      diagnostics_code
      diagnostics$build(stats::setNames(EVT, NMS), shift_assignment, "diagnostics.md")
    },
    list(
      EVT = as.call(c(list(quote(c)), event_syms)),
      NMS = event_names
    )
  )
)

# Integrity checks of every db/ output and the officer lookup. Writes
# validation.md and fails the build if any check fails. The window and
# match statuses of event links are the constants of proc/aid.R, so the
# target also depends on aid_code. The rows removed from distinct sources
# reconcile their row counts.
output_syms <- unlist(lapply(specs, function(s) {
  lapply(spec$stages(s), function(stage) as.symbol(paste0(stage, "_", s$name)))
}))
outputs <- as.call(c(list(quote(c)), output_syms))
removed <- as.call(c(list(quote(list)), stats::setNames(
  lapply(distinct_specs, function(s) as.symbol(paste0("removed_", s$name))),
  vapply(distinct_specs, function(s) s$name, character(1))
)))
validation_target <- tar_target_raw(
  "validation_md",
  substitute(
    {
      integrity_code
      aid_code
      OUT
      integrity$validate("validation.md", officer_path = officer_parquet, removed = REMOVED)
    },
    list(OUT = outputs, REMOVED = removed)
  )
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
  removed_targets,
  shift_targets,
  event_targets,
  list(diagnostics_target, validation_target),
  manifest_targets
)
