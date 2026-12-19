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
#' With a force source that declares `releases`, a line says that its rows
#' are reports, one per report and officer `uid`, and counts from its raw
#' stage the reports of the copy rule of `proc/force_files.R`: those in both
#' the copying release and the release copied, and those of the copying
#' release with an ID at the offset or above that are no copy, with those of
#' them that the release copied has at the ID the offset lower.
#'
#' With the accused officers of complaints (`spec$accused_source()`), a table
#' counts their rows by system: unnamed, with a placeholder name, with a
#' `uid` and by star + date, without an event time and of those by the
#' midnight rule, and with an incident date in the assignment window.
#'
#' With the parking tickets (`spec$ticket_source()`), two tables count them by
#' year of issue and by agency: the share with a `uid` and the share left
#' ambiguous, and among the tickets in timeframe, the shares of the shift
#' links and of the two causes without a link, as in the first table.
#'
#' With the penalties of the accused officers (`spec$complaint_sources()`),
#' tables count their rows by system and stage and by system and `penalty`,
#' and the accused officers with a record and with a penalty. With the pairs
#' of a complaint and a force report, a table counts them by `source` and
#' system, with those whose report is in the force table and whose `cb` and
#' `rd` are in the arrest and stop tables, and a line counts the force
#' reports whose `cr` is no complaint.
#'
#' With a badge history and a force table, a further table counts the
#' probable split identities of `proc/identity.R`: the candidate pairs of UIDs
#' by differing field and signal, those found by several signals as combined,
#' and the UIDs in them. The consumer signal also reads the last stages of the
#' badge consumers with a name key.
#'
#' The files are those that `proc/spec.R` lays out, as for
#' `integrity$check()`.

box::use(
  polars[pl],
  proc/aid[match_statuses],
  proc/force_files,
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
          "appointment date and birth year (star), that share a first name, last name and birth year",
          "on one alias each while the first shift or event of one falls before its earliest appointment",
          "date and on or after that of the other (activity), that otherwise share a first name and",
          "last name with a birth year or an appointment date on one alias each (name), or one of which",
          "carries a star on rows of a badge consumer, resolved by name, on days when the badge history",
          "gives that star to the other alone, while they agree on at least two of the four fields",
          "(consumer). A pair found by more than one signal counts as combined. See",
          "[Split identities](README.md#split-identities): nothing is merged without a reviewed decision."),
    "",
    paste("| differing field |", paste(colnames(n$pairs), collapse = " | "), "|"),
    paste0("|---|", paste(rep("---:", ncol(n$pairs)), collapse = "|"), "|"),
    sprintf("| %s | %s |", label, unname(cells)),
    "",
    sprintf("_UIDs in a candidate pair: %s._", format(n$uids, big.mark = ","))
  )
}

# The accused officers of complaints by system, from the raw stage (names)
# and the event stage of `source` under `root`, with the dates of the
# assignment window in `bounds`.
accused_lines <- function(source, root, bounds) {
  if (is.null(source)) return(character())
  first <- function(name) pl$lit(bounds$get_column(name))$first()$dt$date()
  by_system <- function(stage, ...) {
    as.data.frame(pl$scan_parquet(file.path(root, spec$stage_path(source, stage)))$
                    group_by("system")$agg(...)$collect())
  }
  raw <- by_system(
    "raw",
    (pl$col("first_name")$is_null() & pl$col("last_name")$is_null())$sum()$alias("unnamed"),
    pl$col("name_placeholder")$sum()$alias("placeholder")
  )
  untimed <- pl$col("dt")$is_null()
  event <- by_system(
    "event",
    pl$len()$alias("rows"),
    pl$col("uid")$is_not_null()$sum()$alias("uid"),
    pl$col("uid_reason")$eq("badge_date")$sum()$alias("badge"),
    untimed$sum()$alias("untimed"),
    (untimed & pl$col("midnight")$fill_null(FALSE))$sum()$alias("midnight"),
    pl$col("incident_start")$is_between(first("lo"), first("hi"))$fill_null(FALSE)$sum()$alias("window")
  )
  n <- merge(event, raw, by = "system", all.x = TRUE)
  n <- n[order(n$system, method = "radix"), , drop = FALSE]
  number <- function(x) format(x, big.mark = ",", trim = TRUE)
  c(
    "",
    "## Accused officers of complaints",
    "",
    paste(sprintf("The rows of `%s` by system.", spec$stage_path(source, "event")),
          "_Unnamed_ counts the rows without a first and last name, placeholder names included.",
          "_By star + date_ counts the rows the fallback resolves (`badge_date`). Of the rows",
          "_without an event time_, _midnight rule_ counts those whose released time, exactly 00:00",
          "in CLEAR, is taken as unknown. _Incident date in window_ counts the rows whose",
          "`incident_start` is in the assignment window."),
    "",
    paste("| system | rows | unnamed | placeholder name | with uid | by star + date |",
          "without event time | midnight rule | incident date in window |"),
    "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    sprintf("| %s | %s | %s | %s | %s | %s | %s | %s | %s |", n$system, number(n$rows),
            number(n$unnamed), number(n$placeholder), number(n$uid), number(n$badge),
            number(n$untimed), number(n$midnight), number(n$window))
  )
}

# The parking tickets of the event stage of `source` under `root`, by year of
# issue and by agency, with the assignment window in `bounds`: the rows, the
# shares with a `uid` and left ambiguous, the rows in timeframe (with a `uid`
# and a time in the window), and among them the shares with a shift link, by
# kind, and without one, by cause.
ticket_lines <- function(source, root, bounds) {
  if (is.null(source)) return(character())
  bound <- function(name) pl$lit(bounds$get_column(name))$first()
  in_tf <- pl$col("uid")$is_not_null() & pl$col("dt")$is_between(bound("lo"), bound("hi"))$fill_null(FALSE)
  linked <- in_tf & pl$col("aid")$is_not_null()
  status <- pl$col("aid_match_status")
  frame <- pl$scan_parquet(file.path(root, spec$stage_path(source, "event")))$
    with_columns(pl$col("dt")$dt$year()$alias("year"))
  share <- function(part, whole) ifelse(whole == 0, "—", sprintf("%.1f%%", 100 * part / whole))
  table <- function(by) {
    n <- as.data.frame(frame$group_by(by)$agg(
      pl$len()$cast(pl$Float64)$alias("rows"),
      pl$col("uid")$is_not_null()$sum()$cast(pl$Float64)$alias("uid"),
      pl$col("uid_status")$eq("ambiguous")$sum()$cast(pl$Float64)$alias("ambiguous"),
      in_tf$sum()$cast(pl$Float64)$alias("window"),
      linked$sum()$cast(pl$Float64)$alias("aid"),
      (linked & pl$col("strict"))$sum()$cast(pl$Float64)$alias("strict"),
      (linked & !pl$col("strict"))$sum()$cast(pl$Float64)$alias("loose"),
      (in_tf & status$eq(match_statuses[["no_records"]]))$sum()$cast(pl$Float64)$alias("records"),
      (in_tf & status$eq(match_statuses[["no_shift"]]))$sum()$cast(pl$Float64)$alias("shift")
    )$sort(by, nulls_last = TRUE)$collect())
    c(
      "",
      paste(sprintf("| %s | rows | with uid | ambiguous | in timeframe | with aid | strict match |", by),
            "loose match | no assignment records | no shift near ticket |"),
      "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
      sprintf("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |", cell(as.character(n[[by]])),
              count_text(n$rows), share(n$uid, n$rows), share(n$ambiguous, n$rows), count_text(n$window),
              share(n$aid, n$window), share(n$strict, n$window), share(n$loose, n$window),
              share(n$records, n$window), share(n$shift, n$window))
    )
  }
  c(
    "",
    "## Parking tickets",
    "",
    paste(sprintf("The rows of `%s` by year of issue and by agency.", spec$stage_path(source, "event")),
          "A ticket names its officer by star alone, so _with uid_ is the share that the star + date",
          "rule resolves (`badge_date`) and _ambiguous_ the share whose star two or more officers held",
          "on the day. _In timeframe_ counts the tickets with a `uid` and a time in the assignment window.",
          "Among them, _with aid_ is the share linked to a shift, which _strict match_ and _loose match_",
          "split as in the first table, and _no assignment records_ and _no shift near ticket_ are the",
          "shares without a link, by cause."),
    table("year"),
    table("agency")
  )
}

# The file of the last stage of the source `s`.
last_stage <- function(s) spec$stage_path(s, utils::tail(spec$stages(s), 1L))

# A count as text, or a dash when it is NA.
count_text <- function(x) {
  ifelse(is.na(x), "—", format(x, big.mark = ",", trim = TRUE, scientific = FALSE))
}

# A label as a table cell, `(null)` when it is NA.
cell <- function(x) ifelse(is.na(x), "(null)", x)

# The penalty records of `source` under `root` by system and stage and by
# system and `penalty`, and the accused officers by system in the event
# stage of `accused` with a record and with a non-null `penalty`.
penalty_lines <- function(source, accused, root) {
  if (is.null(source)) return(character())
  frame <- pl$scan_parquet(file.path(root, last_stage(source)))
  by <- function(...) {
    columns <- c(...)
    as.data.frame(frame$group_by(!!!columns)$agg(pl$len()$alias("rows"))$
                    sort(!!!columns, nulls_last = TRUE)$collect())
  }
  stages <- by("system", "stage")
  penalties <- by("system", "penalty")
  officers <- as.data.frame(frame$group_by("system")$agg(
    pl$col("accused_id")$n_unique()$alias("records"),
    pl$col("accused_id")$filter(pl$col("penalty")$is_not_null())$n_unique()$alias("penalty")
  )$sort("system")$collect())
  if (!is.null(accused)) {
    totals <- as.data.frame(pl$scan_parquet(file.path(root, last_stage(accused)))$group_by("system")$
                              agg(pl$len()$alias("accused"))$collect())
    officers <- merge(officers, totals, by = "system", all = TRUE)
  } else {
    officers$accused <- NA_real_
  }
  officers <- officers[order(officers$system, method = "radix"), , drop = FALSE]
  c(
    "",
    "## Penalties of accused officers",
    "",
    paste(sprintf("The rows of `%s` by system and stage, and by system and `penalty`.", last_stage(source)),
          "A null `stage` is a CLEAR record of log 1000001 or later, whose remark is left out, or of an",
          "earlier log without a `PENALTY_DESC`. A null `penalty` is a released outcome without a penalty",
          "code, such as `FINAL- No Penalty` in CLEAR or code 600 in CMS. _With a record_ and _with a",
          "penalty_ count the accused officers with at least one row and with at least one non-null",
          "`penalty`."),
    "",
    "| system | stage | rows |",
    "|---|---|---:|",
    sprintf("| %s | %s | %s |", stages$system, cell(stages$stage), count_text(stages$rows)),
    "",
    "| system | penalty | rows |",
    "|---|---|---:|",
    sprintf("| %s | %s | %s |", penalties$system, cell(penalties$penalty), count_text(penalties$rows)),
    "",
    "| system | accused officers | with a record | with a penalty |",
    "|---|---:|---:|---:|",
    sprintf("| %s | %s | %s | %s |", officers$system, count_text(officers$accused),
            count_text(officers$records), count_text(officers$penalty))
  )
}

# The pairs of a complaint and a force report of `source` under `root`, by
# `source` and system, with the rows whose `force_id` is a report in the
# force event table and those whose `cb` and `rd` are in the arrest and stop
# event tables, among `event_paths` (a dash without the table), and the
# force reports whose `cr` is no `complaint_id` of the complaint table of
# `complaint`.
link_lines <- function(source, complaint, event_paths, root) {
  if (is.null(source)) return(character())
  frame <- pl$scan_parquet(file.path(root, last_stage(source)))
  keys <- c("source", "system")
  n <- frame$group_by(!!!keys)$agg(pl$len()$alias("rows"))
  # Each count: the event table, its column and the column of `frame` that
  # takes its values.
  matches <- list(force = c("force", "force_id", "force_id"), arrest_cb = c("arrest", "arrest_id", "cb"),
                  arrest_rd = c("arrest", "rd", "rd"), stop_rd = c("stop", "rd", "rd"))
  for (name in names(matches)) {
    m <- matches[[name]]
    if (!m[[1L]] %in% names(event_paths)) {
      n <- n$with_columns(pl$lit(NA_real_)$alias(name))
      next
    }
    values <- pl$scan_parquet(event_paths[[m[[1L]]]])$select(pl$col(m[[2L]])$alias(m[[3L]]))$
      drop_nulls()$unique()
    found <- frame$join(values, on = m[[3L]], how = "semi")$group_by(!!!keys)$agg(pl$len()$alias(name))
    n <- n$join(found, on = keys, how = "left")$with_columns(pl$col(name)$fill_null(0L))
  }
  n <- as.data.frame(n$sort(!!!keys)$collect())
  unnamed <- NULL
  if ("force" %in% names(event_paths) && !is.null(complaint)) {
    ids <- pl$scan_parquet(file.path(root, last_stage(complaint)))$select(pl$col("complaint_id")$alias("cr"))
    reports <- pl$scan_parquet(event_paths[["force"]])$filter(pl$col("cr")$is_not_null())$
      select("force_id", "cr")
    unnamed <- as.data.frame(pl$concat(
      reports$select(pl$col("force_id")$n_unique()$alias("reports")),
      reports$join(ids, on = "cr", how = "anti")$select(pl$col("force_id")$n_unique()$alias("unnamed")),
      how = "horizontal"
    )$collect())
  }
  c(
    "",
    "## Complaints and force reports",
    "",
    paste(sprintf("The rows of `%s` by `source` and system.", last_stage(source)),
          "_In force_ counts the rows whose `force_id` is a report in the force table, _`cb` an arrest_",
          "those whose `cb` is an `arrest_id`, and _`rd` in arrest_ and _`rd` in stop_ those whose `rd`",
          "is an `rd` of the arrest and stop tables."),
    "",
    "| source | system | rows | in force | `cb` an arrest | `rd` in arrest | `rd` in stop |",
    "|---|---|---:|---:|---:|---:|---:|",
    sprintf("| %s | %s | %s | %s | %s | %s | %s |", n$source, n$system, count_text(n$rows),
            count_text(n$force), count_text(n$arrest_cb), count_text(n$arrest_rd), count_text(n$stop_rd)),
    if (!is.null(unnamed)) c(
      "",
      sprintf("_Force reports with a `cr` that is no `complaint_id`: %s of the %s reports with a `cr`._",
              count_text(unnamed$unnamed), count_text(unnamed$reports))
    )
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

# The line on the force reports of `source` under `root`: its rows are
# reports, and the reports of the copy rule (`force_files$copy`) in its raw
# stage, where each copy has the ID of its report: the reports in both
# releases, and the reports of `copy$release` outside `copy$of` with an ID of
# `copy$offset` or more. None without a force source that declares
# `releases`.
force_line <- function(source, root) {
  if (is.null(source) || is.null(source$releases)) return(character())
  copy <- force_files$copy
  column <- source$releases$column
  raw <- pl$scan_parquet(file.path(root, spec$stage_path(source, "raw")))
  id <- pl$col("force_id")$cast(pl$Int64, strict = FALSE)
  of <- raw$filter(pl$col(column)$eq(copy$of))
  copying <- raw$filter(pl$col(column)$eq(copy$release))
  offset <- copying$filter(id$ge(copy$offset))$join(of$select("force_id"), on = "force_id", how = "anti")
  count <- function(frame) as.data.frame(frame$select(pl$len())$collect())[[1L]]
  n <- c(
    shared = count(copying$join(of$select("force_id"), on = "force_id", how = "semi")),
    offset = count(offset),
    unmatched = count(offset$select(id$sub(copy$offset)$alias(".id"))$
                        join(of$select(id$alias(".id")), on = ".id", how = "semi"))
  )
  text <- function(x) format(x, big.mark = ",", trim = TRUE)
  c(
    "",
    paste(sprintf("_A force row is a report and its officer's `uid`, not an action (`%s`).",
                  spec$final_path("force_action")),
          sprintf("Reports in both %s and %s, which holds them as copies under an ID %s higher: %s.",
                  copy$of, copy$release, text(copy$offset), text(n[["shared"]])),
          sprintf("Reports of %s with an ID of %s or more that are no copy: %s, of which %s have a %s",
                  copy$release, text(copy$offset), text(n[["offset"]]), text(n[["unmatched"]]), copy$of),
          sprintf("report at the ID %s lower._", text(copy$offset)))
  )
}

# Write the report's lines to `path` and print them.
write_markdown <- function(path, bounds, rows, identities = character(), ties = NULL,
                           accused = character(), complaints = character(), force = character(),
                           tickets = character()) {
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
    force,
    accused,
    tickets,
    complaints,
    identities
  )
  writeLines(lines)
  writeLines(lines, path)
}

#' Build the diagnostics report from the files that `sources` lay out under
#' `root`: the event tables, one row each in the order of the event sources,
#' the shift stage (for the coverage bounds) and the tied candidates; the raw
#' stage of the force source; the raw and event stages of the accused
#' officers of complaints; the event stage of the parking tickets; the tables
#' of `spec$complaint_sources()`; and for the probable split identities, the
#' files of `identity$inputs()`.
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
  accused <- accused_lines(spec$accused_source(sources), root, bounds)
  tables <- spec$complaint_sources(sources)
  complaints <- c(penalty_lines(tables$penalty, spec$accused_source(sources), root),
                  link_lines(tables$force_link, tables$complaint, event_paths, root))
  force <- force_line(spec$force_source(sources), root)
  tickets <- ticket_lines(spec$ticket_source(sources), root, bounds)
  write_markdown(out_path, bounds, rows, identities, ties, accused, complaints, force, tickets)
  out_path
}
