'.__module__.'

box::use(
  proc/complaint_files
)

#' Path to data: the complainant file of each system
#' @export
path <- function() complaint_files$path("complainant")

#' Raw columns of each file, with the names they take
#' @export
columns <- function() {
  list(
    clear_complainant = complaint_files$columns("complainant", "clear"),
    cms_complainant = complaint_files$columns("complainant", "cms")
  )
}

# Columns of the table, in order.
output <- c("complaint_id", "system", "civilian_race", "civilian_gender", "civilian_yob")

#' Read the data: one row per complainant of a complaint, as released. Two
#' identical rows can be two complainants, so every row is kept. A row with
#' nothing but its log number records no complainant and is left out
#' (`complaint_files$listed_rows()`).
#' @export
build <- function(files = path()) {
  complaint_files$listed_rows(files, columns(), "complainant")$select(!!!output)
}

#' Counts for `validation.md`, by system: the rows read and the rows left out
#' because they hold nothing but the log number.
#' @export
tally <- function(files = path()) complaint_files$listed_tally(files, columns(), "complainant")
