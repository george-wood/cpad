'.__module__.'

box::use(
  polars[pl],
  proc/complaint_files
)

#' Path to data: the case file of each system, and its accused file for the
#' logs that only the accused file names
#' @export
path <- function() complaint_files$path(c("case", "accused"))

#' Raw columns of each file, with the names they take
#' @export
columns <- function() {
  list(
    clear_case = complaint_files$columns("case", "clear"),
    clear_accused = complaint_files$columns("accused", "clear", "complaint_id"),
    cms_case = complaint_files$columns("case", "cms"),
    cms_accused = complaint_files$columns("accused", "cms", "complaint_id")
  )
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

#' Read the data: one row per case row of each system, with the incident
#' dates of its log (`complaint_files$incidents()`), and a row with
#' `in_case_file` false and every other column null for each log that the
#' accused file names and the case file lacks. The raw stage keeps one row
#' per log (`vary` in `proc/spec.R`).
#' @export
build <- function(files = path()) {
  tables <- columns()
  case <- complaint_files$case_rows(files, tables)
  logs <- c("system", "complaint_id")
  rows <- case$
    drop("incident_date", "incident_time", ".incident_dt", ".midnight")$
    join(complaint_files$incidents(case), on = logs, how = "left")$
    with_columns(pl$lit(TRUE)$alias("in_case_file"))
  stubs <- complaint_files$accused_rows(files, tables)$
    select(!!!logs)$
    filter(pl$col("complaint_id")$is_not_null())$
    unique()$
    join(case$select(!!!logs)$unique(), on = logs, how = "anti")$
    with_columns(pl$lit(FALSE)$alias("in_case_file"))
  pl$concat(rows, stubs, how = "diagonal")$select(!!!output)
}
