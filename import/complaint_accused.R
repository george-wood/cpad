'.__module__.'

box::use(
  polars[pl],
  proc/complaint_files
)

#' Path to data: the accused file of each system, and its case file for the
#' incident dates
#' @export
path <- function() complaint_files$path(c("case", "accused"))

# The accused columns read, in the order of the table. CLEAR alone has
# `accusation_id`, `appointed` and `finding_stage`.
accused <- c(
  "complaint_id", "accusation_id", "first_name", "middle_initial", "last_name", "appointed", "yob",
  "star", "race", "gender", "unit_at_complaint", "current_unit", "position_at_complaint",
  "current_position", "on_duty", "arrested", "injury_condition", "finding", "finding_stage"
)

#' Raw columns of each file, with the names they take
#' @export
columns <- function() {
  incident <- c("complaint_id", "incident_date", "incident_time")
  list(
    clear_case = complaint_files$columns("case", "clear", incident),
    clear_accused = complaint_files$columns("accused", "clear", accused),
    cms_case = complaint_files$columns("case", "cms", incident),
    cms_accused = complaint_files$columns("accused", "cms", accused)
  )
}

# Columns of the table, in order. A column that one system lacks is null in
# its rows.
output <- c(
  "accused_id", "complaint_id", "system", "accusation_id", "first_name", "middle_initial",
  "last_name", "appointed", "yob", "star", "name_placeholder", "race", "gender", "unit_at_complaint",
  "current_unit", "position_at_complaint", "current_position", "on_duty", "arrested",
  "injury_condition", "finding", "finding_stage", "incident_start", "incident_end", "dt", "midnight"
)

#' Read the data: one row per accused officer in a complaint, with the
#' incident dates of its complaint (`complaint_files$incidents()`). The CLEAR
#' file has a row per allegation category and penalty of each accusation,
#' so its rows are made distinct, which leaves one row per `ACCUSATION_ID`,
#' or the build stops. A CMS officer has a row per allegation category of a
#' complaint, and the raw stage makes them one row (`vary` in `proc/spec.R`).
#' Rows without an incident time are kept.
#' @export
build <- function(files = path()) {
  tables <- columns()
  rows <- complaint_files$accused_rows(files, tables)$unique()
  clear <- pl$col("system")$eq("clear")
  counts <- as.data.frame(rows$filter(clear)$select(
    pl$len()$alias("rows"), pl$col("accusation_id")$n_unique()$alias("ids")
  )$collect())
  if (counts$rows != counts$ids) {
    stop(sprintf(paste("import/complaint_accused.R: %d CLEAR rows remain for %d accusation IDs after the",
                       "allegation and penalty columns are dropped. An ID has more than one combination",
                       "of the officer fields."), counts$rows, counts$ids), call. = FALSE)
  }
  incidents <- complaint_files$incidents(complaint_files$case_rows(files, tables))
  complaint_files$with_accused_id(rows)$
    join(incidents, on = c("system", "complaint_id"), how = "left")$
    select(!!!output)
}
