#' CPAD data pipeline, targets edition.
#'
#' A make-like pipeline built on the {targets} package. Gives proper
#' dependency tracking: change one raw CSV (or an import module) and
#' only the affected downstream parquet files rebuild.
#'
#' Layout:
#'   db/<name>.parquet            canonical "final" version of each source
#'   db/stages/raw/*.parquet      stage 1 intermediates (CSV -> parquet)
#'   db/stages/keyed/*.parquet    stage 2 intermediates (UID joined)
#'   private/officer.parquet      officer UID table
#'
#' Each source's last stage writes directly to db/<name>.parquet, so the
#' canonical output is always at the same flat path regardless of how many
#' stages that source goes through:
#'   beat, roster                  (1 stage)   -> db/<name>.parquet
#'   assignment, award, military, warrant (2 stages) -> db/<name>.parquet
#'   arrest, contact, force, stop  (3 stages)  -> db/<name>.parquet
#'
#' Source stages are generated from `spec$sources()`. Input file targets
#' discover the CSVs selected by each importer and track their contents.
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
#' format = "file" tracking). Ensures the parent dir exists.
sink_lf <- function(lf, out_path) {
  dir_create(dirname(out_path))
  lf$sink_parquet(out_path)
  out_path
}

sink_officer <- function(paths, clear, supplemental, uid_key, registry, out_path) {
  dir_create(dirname(out_path))
  officer$generate_key(
    paths = paths,
    clear_path = clear,
    supplemental_path = supplemental,
    uid_key_path = uid_key,
    registry_path = if (length(registry)) registry else NULL
  )$collect()$write_parquet(out_path)
  Sys.chmod(out_path, "0600")
  out_path
}

# ---------------------------------------------------------------------------
# Pipeline — generated from spec$sources().
#
# Per source we emit:
#   raw_<name>              always
#   keyed_<name>            iff spec$key != "none"
#   event_<name>            iff spec$event
#
# Target names are bare symbols; tar_target_raw + substitute preserves the
# symbols in each command so {targets} can see the edges via codetools.
# ---------------------------------------------------------------------------

specs <- spec$sources()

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
    cue = tar_cue(mode = "always")
  )
})

raw_targets <- lapply(specs, function(s) {
  tar_target_raw(
    paste0("raw_", s$name),
    substitute(
      {
        INPUT
        sink_lf(MOD$build(), OUT)
      },
      list(
        INPUT = as.symbol(paste0("input_", s$name)),
        MOD = as.symbol(s$name),
        OUT = spec$raw_path(s)
      )
    )
  )
})

officer_inputs <- list(
  tar_target(clear_officer_evidence, "raw/complaint/clear/clear_cpd_witness.csv"),
  tar_target(supplemental_officer_evidence, "raw/roster/misc/roster_1936-2017_2017-04.csv"),
  tar_target(officer_uid_key, "private/officer-uid.key"),
  tar_target(
    officer_registry,
    "private/officer-uid-registry.csv"[file.exists("private/officer-uid-registry.csv")],
    cue = tar_cue(mode = "always")
  ),
  tar_target(uid_code, c("proc/officer.R", "proc/uid.R", "proc/utility.R")),
  tar_target(aid_code, c("proc/aid.R", "proc/assignment_id.R")),
  tar_target(diagnostics_code, "proc/diagnostics.R")
)

# The explicit list of raw target symbols gives targets dependency edges.
raw_syms <- lapply(specs, function(s) as.symbol(paste0("raw_", s$name)))
officer_target <- tar_target_raw(
  "officer_parquet",
  substitute(
    {
      uid_code
      sink_officer(
        PATHS, clear_officer_evidence, supplemental_officer_evidence,
        officer_uid_key, officer_registry, "private/officer.parquet"
      )
    },
    list(PATHS = as.call(c(list(quote(c)), raw_syms)))
  )
)

keyed_targets <- lapply(
  Filter(function(s) s$key != "none", specs),
  function(s) {
    raw_sym <- as.symbol(paste0("raw_", s$name))
    out_path <- spec$keyed_path(s)
    cmd <- if (identical(s$name, "assignment")) {
      substitute(
        {
          uid_code
          aid_code
          sink_lf(aid$assign(uid$join(IN, ON, officer_path = officer_parquet)), OUT)
        },
        list(IN = raw_sym, ON = s$on, OUT = out_path)
      )
    } else if (identical(s$key, "regular")) {
      substitute(
        {
          uid_code
          sink_lf(uid$join(IN, ON, officer_path = officer_parquet), OUT)
        },
        list(IN = raw_sym, ON = s$on, OUT = out_path)
      )
    } else {
      substitute(
        {
          uid_code
          sink_lf(uid$join_asof(IN, by = BY, officer_path = officer_parquet), OUT)
        },
        list(IN = raw_sym, BY = s$by, OUT = out_path)
      )
    }
    tar_target_raw(paste0("keyed_", s$name), cmd)
  }
)

# Event links are selected from the keyed assignment intervals.
event_targets <- lapply(Filter(function(s) s$event, specs), function(s) {
  keyed_sym <- as.symbol(paste0("keyed_", s$name))
  out_path <- spec$event_path(s)
  tar_target_raw(
    paste0("event_", s$name),
    substitute(
      {
        aid_code
        sink_lf(aid$join_asof(IN, assignment_path = keyed_assignment), OUT)
      },
      list(IN = keyed_sym, OUT = out_path)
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
      diagnostics$build(stats::setNames(EVT, NMS), keyed_assignment, "diagnostics.md")
    },
    list(
      EVT = as.call(c(list(quote(c)), event_syms)),
      NMS = event_names
    )
  )
)

c(
  input_targets,
  raw_targets,
  officer_inputs,
  list(officer_target),
  keyed_targets,
  event_targets,
  list(diagnostics_target)
)
