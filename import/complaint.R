'.__module__.'

box::use(
  polars[pl],
  proc/complaint_files
)

#' Path to data: the case file of each system, and its accused file and the
#' files of the people of a complaint for the logs that only they name
#' @export
path <- function() complaint_files$path(c("case", "accused", complaint_files$listed))

#' Raw columns of each file, with the names they take: every column of the
#' files of the people of a complaint, which tell the rows that record
#' someone
#' @export
columns <- function() {
  people <- unlist(lapply(complaint_files$systems, function(system) {
    stats::setNames(lapply(complaint_files$listed, complaint_files$columns, system = system),
                    paste0(system, "_", complaint_files$listed))
  }), recursive = FALSE)
  c(list(
    clear_case = complaint_files$columns("case", "clear"),
    clear_accused = complaint_files$columns("accused", "clear", "complaint_id"),
    cms_case = complaint_files$columns("case", "cms"),
    cms_accused = complaint_files$columns("accused", "cms", "complaint_id")
  ), people)
}

# Columns of the table, in order. A column that one system lacks is null in
# its rows.
output <- c(
  "complaint_id", "system", "in_case_file", "complaint_date", "incident_start", "incident_end", "dt",
  "midnight", "closed_date", "case_type", "category_code", "category", "complainant_type",
  "investigating_agency", "referred_to_agency", "current_status", "city", "state", "beat",
  "location_code", "biased_language", "bias_based_profiling", "alcohol_related", "pursuit_related",
  "violence_at_work", "domestic_violence", "police_shooting", "eeoc_no", "civil_suit_no",
  "suit_settled_date"
)

logs <- c("system", "complaint_id")

# The logs that the case file lacks, of `files` with the columns of
# `tables`, by `system` and `complaint_id`, each once, besides the logs of
# the case file `cased`: those that the accused file names (`accused`), the
# others that a row of a file of the people of a complaint that records
# someone names (`valued`), and the others that these files list only on
# rows with nothing but the log number (`listed`).
uncased <- function(files, tables, cased) {
  stacked <- function(table, read) pl$concat(!!!lapply(table, read, files = files, tables = tables))$unique()
  accused <- complaint_files$named_logs(files, tables, "accused")$join(cased, on = logs, how = "anti")
  valued <- stacked(complaint_files$listed, complaint_files$valued_logs)$
    join(cased, on = logs, how = "anti")$
    join(accused, on = logs, how = "anti")
  listed <- stacked(complaint_files$listed, complaint_files$named_logs)$
    join(cased, on = logs, how = "anti")$
    join(accused, on = logs, how = "anti")$
    join(valued, on = logs, how = "anti")
  list(accused = accused, valued = valued, listed = listed)
}

#' Read the data: one row per case row of each system, with the incident
#' dates of its log (`complaint_files$incidents()`), and a row with
#' `in_case_file` false and every other column null for each log that the
#' case file lacks and the accused file or a row of a file of the people of
#' a complaint that records someone names. A log that these files list only
#' on rows with nothing but the log number has no row. The raw stage keeps
#' one row per log (`vary` in `proc/spec.R`).
#' @export
build <- function(files = path()) {
  tables <- columns()
  case <- complaint_files$case_rows(files, tables)
  rows <- case$
    drop("incident_date", "incident_time", ".incident_dt", ".midnight")$
    join(complaint_files$incidents(case), on = logs, how = "left")$
    with_columns(pl$lit(TRUE)$alias("in_case_file"))
  found <- uncased(files, tables, case$select(!!!logs)$unique())
  stubs <- pl$concat(found$accused, found$valued)$
    with_columns(pl$lit(FALSE)$alias("in_case_file"))
  pl$concat(rows, stubs, how = "diagonal")$select(!!!output)
}

#' Counts for `validation.md`, by system: the logs that the case file lacks
#' and that have a row with `in_case_file` false, named by the accused file
#' or only by the files of the people of a complaint, and those that these
#' files list only on rows with nothing but the log number, which have none.
#' A named vector, each name the system and what it counts.
#' @export
tally <- function(files = path()) {
  tables <- columns()
  cased <- complaint_files$named_logs(files, tables, "case")
  found <- uncased(files, tables, cased)
  labels <- c(accused = "logs without a case row: a row, named by the accused file",
              valued = "logs without a case row: a row, named only by the people files",
              listed = "logs without a case row: no row, only rows with nothing but the log number")
  n <- lapply(found, function(frame) as.data.frame(frame$group_by("system")$agg(pl$len()$alias("n"))$collect()))
  count <- function(system, kind) as.numeric(sum(n[[kind]]$n[n[[kind]]$system == system]))
  stats::setNames(
    unlist(lapply(complaint_files$systems, function(system) vapply(names(labels), count, 0, system = system))),
    unlist(lapply(complaint_files$systems, function(system) sprintf("%s: %s", system, labels)))
  )
}
