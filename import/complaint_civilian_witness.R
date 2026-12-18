'.__module__.'

box::use(
  proc/complaint_files
)

#' Path to data: the civilian witness file of each system
#' @export
path <- function() complaint_files$path("civilian_witness")

#' Raw columns of each file, with the names they take
#' @export
columns <- function() {
  list(
    clear_civilian_witness = complaint_files$columns("civilian_witness", "clear"),
    cms_civilian_witness = complaint_files$columns("civilian_witness", "cms")
  )
}

# Columns of the table, in order.
output <- c("complaint_id", "system", "civilian_race", "civilian_gender", "civilian_yob", "civilian_age")

#' Read the data: one row per civilian witness of a complaint, as released.
#' Two identical rows can be two witnesses, so every row is kept. A row with
#' nothing but its log number records no witness and is left out
#' (`complaint_files$listed_rows()`).
#' @export
build <- function(files = path()) {
  complaint_files$listed_rows(files, columns(), "civilian_witness")$select(!!!output)
}

#' Counts for `validation.md`, by system: the rows read and the rows left out
#' because they hold nothing but the log number.
#' @export
tally <- function(files = path()) complaint_files$listed_tally(files, columns(), "civilian_witness")
