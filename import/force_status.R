'.__module__.'

box::use(
  polars[pl],
  proc/force_files,
  proc/officer,
  proc/utility[parse_first]
)

#' Path to data: the report file of each release, for the copies, the
#' reports, their officers and their incident dates, and the status file
#' (`proc/force_files.R`)
#' @export
path <- function() force_files$path(c("report", "status"))

#' Raw columns of the report and status files, with the names they take
#' @export
columns <- function() force_files$columns(c("report", "status"))

#' The redaction token, which p583646 writes in place of a member's withheld
#' values, and the columns that can hold it. A value equal to it is null. A
#' member whose names are null has an incomplete UID key and so a null `uid`.
#' @export
redaction <- list(token = "REDACTED", columns = c("first_name", "middle_initial", "last_name", "appointed", "unit"))

#' The name swap. The status file of `release` holds the member's last name in
#' `FIRST_NME` and the first name in `LAST_NME`, so its first name is read
#' from `LAST_NME` and its last name from `FIRST_NME`. The rule is guarded
#' against the report file of `release`: among its status rows whose columns
#' of `guard` hold the values given there, those of the member who submits the
#' report, the rows of a named member must have the names of the report's
#' officer, as the UID join normalizes them, more often with the names as the
#' rule reads them than with the names as labelled, or the build stops.
#' @export
swap <- list(release = "p583646", guard = c(status = "SUBMITTED", trr_status = "SUBMITTED"))

# The status time and the appointment date with the formats the status files
# write them in: the time as `YYYY-MM-DDTHH:MM:SS`, and the date as
# `YYYY-MM-DD` in the older releases and `YYYY-MON-DD` in p583646. The age
# and birth year are read as whole numbers (`force_files$types`), and the
# files cannot be read with any other value.
formats <- list(dt = list(formats = "%Y-%m-%dT%H:%M:%S", type = "datetime"),
                appointed = list(formats = c("%Y-%m-%d", "%Y-%b-%d"), type = "date"))

# Columns of the table, in order. A column that one layout lacks is null in
# its rows.
output <- c("force_id", "release", "status", "trr_status", "dt", "first_name", "middle_initial", "last_name",
            "star", "rank", "unit", "gender", "race", "age", "yob", "appointed", "incident_date")

# Whether a row holds the redaction token in any column of `redaction`.
redacted <- function() {
  pl$any_horizontal(!!!lapply(redaction$columns, function(name) pl$col(name)$eq(redaction$token)))$fill_null(FALSE)
}

# `rows` with each value of the redaction token null.
unredacted <- function(rows) {
  rows$with_columns(!!!lapply(redaction$columns, function(name) {
    pl$when(pl$col(name)$eq(redaction$token))$then(pl$lit(NA_character_))$otherwise(pl$col(name))$alias(name)
  }))
}

#' `rows`, rows of the status files after the redaction rule, with the names
#' of `swap$release` swapped back. Stops unless they read as `swap` assumes
#' against the officers of the report rows `reports` (`force_files$reports()`).
#' @export
swapped <- function(rows, reports) {
  ours <- pl$col("release")$eq(swap$release)
  officers <- officer$normalize(
    force_files$renumber(reports, force_files$copies(reports))$filter(ours)$
      select("force_id", "first_name", "last_name"),
    c("first_name", "last_name"), output = c(".first", ".last")
  )
  submitted <- Reduce(`&`, lapply(names(swap$guard), function(name) pl$col(name)$eq(swap$guard[[name]])))
  members <- officer$normalize(
    rows$filter(ours & submitted & pl$col("first_name")$is_not_null() & pl$col("last_name")$is_not_null())$
      select("force_id", "first_name", "last_name"),
    c("first_name", "last_name")
  )
  same <- function(first, last) (pl$col(first)$eq(pl$col(".first")) & pl$col(last)$eq(pl$col(".last")))$fill_null(FALSE)
  n <- as.data.frame(members$join(officers, on = "force_id", how = "inner")$select(
    pl$len()$alias("rows"), same("last_name", "first_name")$sum()$alias("swapped"),
    same("first_name", "last_name")$sum()$alias("labelled")
  )$collect())
  if (n$rows > 0 && n$swapped <= n$labelled) {
    stop(sprintf(paste("import/force_status.R: the names of the %s status file do not read as swapped: of its %d",
                       "rows of a named member who submits a report, %d have the names of the report's officer",
                       "with the names swapped and %d as labelled."),
                 swap$release, n$rows, n$swapped, n$labelled), call. = FALSE)
  }
  rows$with_columns(
    pl$when(ours)$then(pl$col("last_name"))$otherwise(pl$col("first_name"))$alias("first_name"),
    pl$when(ours)$then(pl$col("first_name"))$otherwise(pl$col("last_name"))$alias("last_name")
  )
}

#' `rows` with the status time and the appointment date parsed (`formats`).
#' Stops when a value does not parse. A redacted date is null before it is
#' parsed.
#' @export
parsed <- function(rows) {
  values <- lapply(names(formats), function(name) {
    parse_first(name, formats[[name]]$formats, formats[[name]]$type)$alias(name)
  })
  names(values) <- names(formats)
  n <- unlist(as.data.frame(rows$select(!!!lapply(names(values), function(name) {
    (pl$col(name)$is_not_null() & values[[name]]$is_null())$sum()$alias(name)
  }))$collect()))
  if (any(n > 0)) {
    stop(sprintf("import/force_status.R: %s hold values that do not parse.",
                 paste0("`", names(n)[n > 0], "`", collapse = ", ")), call. = FALSE)
  }
  rows$with_columns(!!!unname(values))
}

# The rows of the status files `files`, with the copies among the report rows
# `reports` under the ID of their p583646 report, the redaction token null,
# the names of `swap$release` swapped back and the dates parsed.
rows_of <- function(files, reports) {
  parsed(swapped(unredacted(force_files$detail_rows(files, "status", reports)), reports))
}

# The incident date of each report and release among the report rows
# `reports`, with each copy under the ID of its p583646 report.
incidents <- function(reports) {
  force_files$renumber(reports, force_files$copies(reports))$
    select("force_id", "release", pl$col("dt")$dt$date()$alias("incident_date"))$
    unique()
}

#' Read the data: one row per status action on a report by one department
#' member, with each copy under the ID of its p583646 report
#' (`proc/force_files.R`). A report's rows come from the newest release whose
#' status file lists it. A row whose report is in no report file is left out
#' (`reported()` in `proc/force_files.R`). The names of p583646 are swapped
#' back (`swap`), and the redaction token is null (`redaction`). The status
#' time, the appointment date, the age and the birth year are parsed, and the
#' build stops on a value that does not parse. `incident_date` is the date of
#' the incident in the report file of the row's release.
#' @export
build <- function(files = path()) {
  reports <- force_files$reports(files$report)
  rows <- force_files$reported(rows_of(files$status, reports), reports, "import/force_status.R")
  force_files$newest(rows)$
    join(incidents(reports), on = c("force_id", "release"), how = "left")$
    select(!!!output)
}

#' Counts for `validation.md`, by release, of the rows that the status files
#' `files$status` list: the rows read, the rows left out because their report
#' is in no report file, and the rows with a redacted member, a value equal to
#' the redaction token (`force_files$tally()`).
#' @export
tally <- function(files = path()) {
  reports <- force_files$reports(files$report)
  rows <- force_files$listed(force_files$detail_rows(files$status, "status", reports), reports)
  force_files$tally(rows, files$status, list(`rows with a redacted member` = redacted()$sum()))
}
