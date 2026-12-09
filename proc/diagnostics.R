'.__module__.'

#' Per-event-source match coverage report.
#'
#' Builds a small table of match rates across event sources and writes
#' it to a markdown file. Also prints the markdown to stdout so the
#' numbers are visible in the {targets} log when the diagnostic target
#' runs.
#'
#' Columns:
#'   rows          row count
#'   in timeframe  % with non-null uid AND dt inside the assignment
#'                 coverage window. The population for which a shift
#'                 match is even possible.
#'   strict match  among in-timeframe rows, % with non-null aid where
#'                 event.dt falls in the strict window
#'                 [dt_start - 1h, dt_end + 1h] of the matched shift.
#'   loose match   among in-timeframe rows, % with non-null aid where
#'                 event.dt falls in the loose-only band
#'                 (dt_end + 1h, dt_end + 3h] of the matched shift
#'                 (i.e., matched but outside the strict window).
#'   no assignment records
#'                 among in-timeframe rows, % whose officer has no
#'                 eligible shift in the assignment table
#'                 (`no_assignment_records`).
#'   no shift near event
#'                 among in-timeframe rows, % whose officer has eligible
#'                 shifts, none of which is within the linkage window of
#'                 the event (`no_eligible_assignment`).
#'
#' A line below the table counts the tied candidates (`aid$ties()`): their
#' rows, their officer-time pairs, and the share of the pairs whose candidate
#' shifts all have the same start and end.
#'
#' With a badge history and a force table, a second table counts the probable
#' split identities of `proc/identity.R`: the candidate pairs of UIDs by
#' differing field and signal, those found by several signals as combined,
#' and the UIDs in them.
#'
#' The files are those that `proc/spec.R` lays out, as for
#' `integrity$check()`.

box::use(
  polars[pl],
  proc/aid[match_statuses],
  proc/identity,
  proc/spec
)

# The earliest shift start (`lo`) and the latest shift end (`hi`) of the
# assignment table at `path`, with their dates as text, in a one-row polars
# frame. The bounds stay naive polars datetimes, like the event times they
# are compared with, so the report does not depend on the time zone.
assignment_bounds <- function(path) {
  pl$scan_parquet(path)$
    select(
      pl$min("dt_start")$alias("lo"),
      pl$max("dt_end")$alias("hi")
    )$
    with_columns(pl$col(c("lo", "hi"))$dt$date()$dt$to_string("%Y-%m-%d")$name$suffix("_date"))$
    collect()
}

rates <- function(path, bounds) {
  lf <- pl$scan_parquet(path)
  bound <- function(name) pl$lit(bounds$get_column(name))$first()
  in_tf <- pl$col("uid")$is_not_null() &
    pl$col("dt")$is_between(bound("lo"), bound("hi"))

  top <- as.data.frame(
    lf$select(
      pl$len()$alias("total"),
      in_tf$cast(pl$Float64)$mean()$alias("in_timeframe_rate")
    )$collect()
  )

  status <- pl$col("aid_match_status")
  panel <- as.data.frame(
    lf$filter(in_tf)$select(
      (pl$col("aid")$is_not_null() & pl$col("strict")$eq(TRUE))$
        cast(pl$Float64)$mean()$alias("strict_rate"),
      (pl$col("aid")$is_not_null() & pl$col("strict")$eq(FALSE))$
        cast(pl$Float64)$mean()$alias("loose_rate"),
      status$eq(match_statuses[["no_records"]])$cast(pl$Float64)$mean()$alias("no_records_rate"),
      status$eq(match_statuses[["no_shift"]])$cast(pl$Float64)$mean()$alias("no_shift_rate")
    )$collect()
  )

  c(
    total        = top$total,
    in_timeframe = top$in_timeframe_rate,
    strict       = panel$strict_rate,
    loose        = panel$loose_rate,
    no_records   = panel$no_records_rate,
    no_shift     = panel$no_shift_rate
  )
}

build_rows <- function(event_paths, results) {
  lapply(names(event_paths), function(s) {
    c(
      source    = s,
      rows      = format(results["total", s], big.mark = ","),
      timeframe = sprintf("%.1f%%", 100 * results["in_timeframe", s]),
      strict    = sprintf("%.1f%%", 100 * results["strict", s]),
      loose     = sprintf("%.1f%%", 100 * results["loose", s]),
      records   = sprintf("%.1f%%", 100 * results["no_records", s]),
      shift     = sprintf("%.1f%%", 100 * results["no_shift", s])
    )
  })
}

#' Render assignment bounds as a date range (no time-of-day).
fmt_window <- function(bounds) {
  dates <- as.data.frame(bounds$select("lo_date", "hi_date"))
  sprintf("%s to %s", dates$lo_date, dates$hi_date)
}

# The candidate pairs of `identity$candidates()` for the files of
# `identity$inputs()`, by differing field and signal, and the UIDs in them.
identity_lines <- function(files) {
  if (is.null(files)) return(character())
  n <- identity$tally(do.call(identity$candidates, files))
  label <- ifelse(rownames(n$pairs) %in% c("none", "several", "total"), rownames(n$pairs),
                  sprintf("`%s`", rownames(n$pairs)))
  cells <- apply(n$pairs, 1L, function(r) paste(format(r, big.mark = ",", trim = TRUE), collapse = " | "))
  c(
    "",
    "## Probable split identities",
    "",
    paste("A candidate is a pair of UIDs that are the officer of one use-of-force report (force),",
          "that hold one star on overlapping days and agree on at least three of first name, last name,",
          "appointment date and birth year (star), or that share a first name, last name and birth year",
          "on one alias each, while the first shift or event of one falls before its earliest appointment",
          "date and on or after that of the other (activity) or otherwise (name). A pair found by more",
          "than one signal counts as combined. See [Split identities](README.md#split-identities): nothing",
          "is merged without a reviewed decision."),
    "",
    paste("| differing field |", paste(colnames(n$pairs), collapse = " | "), "|"),
    paste0("|---|", paste(rep("---:", ncol(n$pairs)), collapse = "|"), "|"),
    sprintf("| %s | %s |", label, unname(cells)),
    "",
    sprintf("_UIDs in a candidate pair: %s._", format(n$uids, big.mark = ","))
  )
}

# The tied candidates at `path`: their rows, their (`uid`, `dt`) pairs, and
# the pairs whose candidates all have one start and one end in the shift-level
# assignment table at `assignment_path`.
tie_counts <- function(path, assignment_path) {
  shifts <- pl$scan_parquet(assignment_path)$select("aid", "dt_start", "dt_end")$
    filter(pl$col("aid")$is_not_null())
  pairs <- pl$scan_parquet(path)$join(shifts, on = "aid", how = "left")$
    group_by("uid", "dt")$
    agg(
      pl$len()$alias("candidates"),
      pl$struct("dt_start", "dt_end")$n_unique()$eq(1L)$alias("same")
    )
  as.list(as.data.frame(pairs$select(
    pl$col("candidates")$sum()$cast(pl$Float64)$alias("rows"),
    pl$len()$cast(pl$Float64)$alias("pairs"),
    pl$col("same")$sum()$cast(pl$Float64)$alias("same")
  )$collect()))
}

tie_line <- function(ties) {
  if (is.null(ties)) return(character())
  share <- if (ties$pairs == 0) "—" else sprintf("%.1f%%", 100 * ties$same / ties$pairs)
  c(
    "",
    paste(sprintf("_Tied candidates (`%s`): %s rows for %s officer-time pairs whose events are",
                  spec$tie_path(), format(ties$rows, big.mark = ","), format(ties$pairs, big.mark = ",")),
          sprintf("`%s`. In %s of the pairs, every candidate shift has the same start and end._",
                  match_statuses[["ambiguous"]], share))
  )
}

# Write the report's lines to `path` and print them.
write_markdown <- function(path, bounds, rows, identities = character(), ties = NULL) {
  lines <- c(
    "# CPAD pipeline diagnostics",
    "",
    sprintf("_Assignment window: %s._", fmt_window(bounds)),
    "",
    paste("Among the rows in timeframe, those with a `uid` and a time in the assignment window,",
          "_no assignment records_ is the share whose officer has no eligible shift in the assignment",
          "table and _no shift near event_ the share whose officer has eligible shifts but none whose",
          "linkage window contains the event."),
    "",
    paste("| source | rows | in timeframe | strict match | loose match | no assignment records |",
          "no shift near event |"),
    "|---|---:|---:|---:|---:|---:|---:|",
    vapply(rows, function(r) do.call(sprintf, c("| %s | %s | %s | %s | %s | %s | %s |",
                                                 as.list(unname(r)))), character(1)),
    tie_line(ties),
    identities
  )
  writeLines(lines)
  writeLines(lines, path)
}

#' Build the diagnostics report from the files that `sources` lay out under
#' `root`: the event tables, one row each in the order of the event sources,
#' the shift stage (for the coverage bounds) and the tied candidates; and for
#' the probable split identities, the files of `identity$inputs()`.
#'
#' @param out_path Where to write the markdown file.
#' @param sources The sources, as `spec$sources()` declares them.
#' @param root The directory that the paths of `proc/spec.R` are relative to.
#' @return out_path (so callers — including the {targets} target — can
#'   chain on it for `format = "file"` tracking).
#' @export
build <- function(out_path, sources = spec$sources(), root = ".") {
  sources <- spec$check_sources(sources)
  events <- spec$event_sources(sources)
  event_paths <- stats::setNames(
    vapply(events, function(s) file.path(root, spec$stage_path(s, "event")), character(1)),
    vapply(events, function(s) s$name, character(1))
  )
  assignment_path <- file.path(root, spec$stage_path(spec$shift_source(sources), "shift"))
  bounds <- assignment_bounds(assignment_path)
  results <- vapply(event_paths, \(p) rates(p, bounds), numeric(6))
  colnames(results) <- names(event_paths)
  rows <- build_rows(event_paths, results)
  ties <- if (length(events)) tie_counts(file.path(root, spec$tie_path()), assignment_path)
  identities <- identity_lines(identity$inputs(root, sources))
  write_markdown(out_path, bounds, rows, identities, ties)
  out_path
}
