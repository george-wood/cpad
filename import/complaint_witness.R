'.__module__.'

box::use(
  proc/complaint_files
)

#' Path to data: the department witness file of each system
#' @export
path <- function() complaint_files$path("witness")

#' Raw columns of each file, with the names they take
#' @export
columns <- function() {
  list(
    clear_witness = complaint_files$columns("witness", "clear"),
    cms_witness = complaint_files$columns("witness", "cms")
  )
}

# Columns of the table, in order. CMS releases no usable appointment date.
output <- c(
  "complaint_id", "system", "first_name", "middle_initial", "last_name", "appointed", "yob", "name_placeholder",
  "race", "gender", "unit_at_complaint", "current_unit", "position_at_complaint", "current_position"
)

#' Read the data: one row per department member listed as a witness in a
#' complaint, as released. A row with nothing but its log number records no
#' witness and is left out (`complaint_files$listed_rows()`).
#' @export
build <- function(files = path()) {
  complaint_files$listed_rows(files, columns(), "witness")$select(!!!output)
}

#' Counts for `validation.md`, by system: the rows read and the rows left out
#' because they hold nothing but the log number.
#' @export
tally <- function(files = path()) complaint_files$listed_tally(files, columns(), "witness")
