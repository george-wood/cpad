'.__module__.'

box::use(
  polars[pl],
  proc/force_files
)

#' Path to data: the report file of each release, for the copies and the
#' reports, and the subject weapon file (`proc/force_files.R`)
#' @export
path <- function() force_files$path(c("report", "weapon"))

#' Raw columns of the report and subject weapon files, with the names they
#' take
#' @export
columns <- function() force_files$columns(c("report", "weapon"))

# The columns that tell the rows of one report apart, and the columns of the
# table, in order.
key <- c("force_id", "weapon_type", "caliber", "description")
output <- c(key, "listings")

# The rows of the weapon files `files`, with the copies among the report rows
# `reports` under the ID of their p583646 report.
rows_of <- function(files, reports) force_files$detail_rows(files, "weapon", reports)

#' Read the data: one row per report and kind of weapon or force that the
#' subject used, with each copy under the ID of its p583646 report
#' (`proc/force_files.R`). A report's rows come from the newest release whose
#' weapon file lists it. A row whose report is in no report file is left out,
#' and a description that holds a line break is null (`reported()` and
#' `one_line()` in `proc/force_files.R`). The rows of one report that agree in
#' every column, nulls comparing equal, are one row, and `listings` counts
#' them.
#' @export
build <- function(files = path()) {
  reports <- force_files$reports(files$report)
  rows <- force_files$reported(rows_of(files$weapon, reports), reports, "import/force_weapon.R")
  force_files$newest(force_files$one_line(rows, "description"))$
    group_by(!!!key)$
    agg(pl$len()$cast(pl$Int32)$alias("listings"))$
    select(!!!output)
}

#' Counts for `validation.md`, by release, of the rows that the weapon files
#' `files$weapon` list: the rows read, the rows left out because their report
#' is in no report file, and the descriptions set to null because they hold a
#' line break (`force_files$tally()`).
#' @export
tally <- function(files = path()) {
  reports <- force_files$reports(files$report)
  rows <- force_files$listed(rows_of(files$weapon, reports), reports)
  force_files$tally(rows, files$weapon, list(
    `descriptions set to null: a line break` = force_files$broken("description")$sum()
  ))
}
