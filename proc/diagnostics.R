'.__module__.'

#' Per-event-source match coverage report.
#'
#' Builds a small table of match rates across event sources and writes
#' it to a markdown file. Also prints a fixed-width version to stdout
#' so the numbers are visible in the {targets} log when the diagnostic
#' target runs.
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
#' With `tie_path`, a line below the table counts the tied candidates
#' (`aid$ties()`): their rows, their officer-time pairs, and the share of the
#' pairs whose candidate shifts all have the same start and end.
#'
#' With badge consumers, a second table checks the star + date fallback
#' (`proc/badge.R`) on each consumer's own rows that the name key resolves
#' and that have a star and a date, as if the name were not known:
#'   rows          those rows
#'   one officer   rows where the rule returns exactly one officer
#'   coverage      one officer / rows
#'   agrees        rows where that officer is the name-key uid
#'   precision     agrees / one officer
#'   floor         the least precision declared in proc/spec.R
#'
#' With `identity`, a third table counts the probable split identities of
#' `proc/identity.R`: the candidate pairs of UIDs by differing field and
#' signal, those found by several signals as combined, and the UIDs in them.

box::use(
  polars[pl],
  proc/aid[match_statuses],
  proc/badge,
  proc/identity,
  proc/spec,
  proc/uid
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

print_text <- function(bounds, rows) {
  cat(sprintf("Assignment window: %s\n\n", fmt_window(bounds)))

  cols <- c("source", "rows", "in timeframe", "strict match", "loose match",
            "no assignment records", "no shift near event")
  widths <- pmax(
    nchar(cols),
    vapply(seq_along(cols), function(i) {
      max(nchar(vapply(rows, `[[`, character(1), i)))
    }, integer(1))
  )

  pad <- function(x, w) format(x, width = w)
  cat(paste(mapply(pad, cols, widths), collapse = "  "), "\n", sep = "")
  cat(paste(strrep("-", widths), collapse = "  "), "\n", sep = "")
  for (r in rows) {
    cat(paste(mapply(pad, unname(r), widths), collapse = "  "), "\n", sep = "")
  }
}

# The badge self-check of each consumer in `settings$consumers`, a list
# named by source of `list(raw, on, dates, floor)`, with the badge history at
# `settings$path` and the officer lookup at `settings$officer_path`.
self_check <- function(settings) {
  pct <- function(part, whole) if (whole == 0) "—" else sprintf("%.2f%%", 100 * part / whole)
  lapply(names(settings$consumers), function(name) {
    consumer <- settings$consumers[[name]]
    n <- badge$tally(uid$badge_outcomes(consumer$raw, consumer$on, consumer$dates, settings$path,
                                        settings$officer_path))
    c(
      consumer  = name,
      rows      = format(n[["named"]], big.mark = ","),
      one       = format(n[["one"]], big.mark = ","),
      coverage  = pct(n[["one"]], n[["named"]]),
      agrees    = format(n[["agree"]], big.mark = ","),
      precision = pct(n[["agree"]], n[["one"]]),
      floor     = sprintf("%.2f%%", 100 * consumer$floor)
    )
  })
}

badge_lines <- function(checked) {
  if (is.null(checked)) return(character())
  c(
    "",
    "## Badge fallback self-check",
    "",
    paste("The star + date rule of `proc/badge.R` runs on each badge consumer's rows that the name",
          "key resolves and that have a star and a date, as if the name were not known. _One",
          "officer_ counts the rows where it returns exactly one officer and _agrees_ those where",
          "that officer is the name-key `uid`. Validation fails when precision is below the floor."),
    "",
    "| consumer | rows | one officer | coverage | agrees | precision | floor |",
    "|---|---:|---:|---:|---:|---:|---:|",
    vapply(checked, function(r) do.call(sprintf, c("| %s | %s | %s | %s | %s | %s | %s |",
                                                    as.list(unname(r)))), character(1))
  )
}

# The candidate pairs of `identity$candidates()` for the files in `settings`
# (`officer_path`, `badge_path`, `force_path`, `shift_path` and
# `event_paths`), by differing field and signal, and the UIDs in them.
identity_lines <- function(settings) {
  if (is.null(settings)) return(character())
  n <- identity$tally(identity$candidates(settings$officer_path, settings$badge_path,
                                          settings$force_path, settings$shift_path,
                                          settings$event_paths))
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
          "on one alias each while the first shift or event of one falls before its earliest appointment",
          "date and on or after that of the other (activity). A pair found by more than one signal counts",
          "as combined. See [Split identities](README.md#split-identities): nothing is merged without a",
          "reviewed decision."),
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

write_markdown <- function(path, bounds, rows, checked = NULL, identities = character(),
                           ties = NULL) {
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
    badge_lines(checked),
    identities
  )
  writeLines(lines, path)
}

#' Build the diagnostics report.
#'
#' @param event_paths Named character vector: names are source labels
#'   (used as table row labels), values are paths to event parquets.
#' @param assignment_path Path to assignment.parquet (for the coverage
#'   bounds).
#' @param out_path Where to write the markdown file.
#' @param badge Optional. For the badge self-check: `path`, the badge
#'   history; `officer_path`, the officer lookup; and `consumers`, a list
#'   named by source of `list(raw, on, dates, floor)`: the raw stage, the UID
#'   join key, the date columns and the floor of each badge consumer.
#' @param identity Optional. For the probable split identities: the officer
#'   lookup (`officer_path`), the badge history (`badge_path`), the force
#'   table (`force_path`), the shift-level assignment table (`shift_path`)
#'   and the event tables (`event_paths`).
#' @param tie_path Optional. The tied candidates, counted below the match
#'   rates.
#' @return out_path (so callers — including the {targets} target — can
#'   chain on it for `format = "file"` tracking).
#' @export
build <- function(event_paths, assignment_path, out_path, badge = NULL, identity = NULL,
                  tie_path = NULL) {
  bounds <- assignment_bounds(assignment_path)
  results <- vapply(event_paths, \(p) rates(p, bounds), numeric(6))
  colnames(results) <- names(event_paths)
  rows <- build_rows(event_paths, results)
  ties <- if (!is.null(tie_path)) tie_counts(tie_path, assignment_path)
  checked <- if (!is.null(badge) && length(badge$consumers)) self_check(badge)
  identities <- identity_lines(identity)

  print_text(bounds, rows)
  if (!is.null(ties)) cat(tie_line(ties)[-1L], "\n", sep = "")
  if (!is.null(checked)) cat("\n", paste(badge_lines(checked)[-1L], collapse = "\n"), "\n", sep = "")
  if (length(identities)) cat("\n", paste(identities[-1L], collapse = "\n"), "\n", sep = "")
  write_markdown(out_path, bounds, rows, checked, identities, ties)
  out_path
}
