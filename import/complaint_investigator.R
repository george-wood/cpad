'.__module__.'

box::use(
  proc/complaint_files
)

#' Path to data: the investigator file of each system
#' @export
path <- function() complaint_files$path("investigator")

#' Raw columns of each file, with the names they take
#' @export
columns <- function() {
  list(
    clear_investigator = complaint_files$columns("investigator", "clear"),
    cms_investigator = complaint_files$columns("investigator", "cms")
  )
}

# Columns of the table, in order. CLEAR alone has `unit_at_complaint` and
# `investigator_type`.
output <- c(
  "complaint_id", "system", "assigned", "first_name", "middle_initial", "last_name", "appointed", "yob", "star",
  "name_placeholder", "race", "gender", "agency", "investigator_type", "unit_at_complaint", "current_unit",
  "current_position"
)

#' Read the data: one row per assignment of an investigator to a complaint,
#' as released, with the date of the assignment in `assigned`. Both systems
#' release that date without a time of day. Many investigators work for an
#' agency outside the department (`agency`). A row with nothing but its log
#' number records no investigator and is left out
#' (`complaint_files$listed_rows()`).
#' @export
build <- function(files = path()) {
  complaint_files$listed_rows(files, columns(), "investigator")$select(!!!output)
}

#' Counts for `validation.md`, by system: the rows read and the rows left out
#' because they hold nothing but the log number.
#' @export
tally <- function(files = path()) complaint_files$listed_tally(files, columns(), "investigator")
