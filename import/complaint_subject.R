'.__module__.'

box::use(
  proc/complaint_files
)

#' Path to data: the subject file of each system
#' @export
path <- function() complaint_files$path("subject")

#' Raw columns of each file, with the names they take
#' @export
columns <- function() {
  list(
    clear_subject = complaint_files$columns("subject", "clear"),
    cms_subject = complaint_files$columns("subject", "cms")
  )
}

# Columns of the table, in order.
output <- c("complaint_id", "system", "civilian_race", "civilian_gender", "civilian_yob",
            "civilian_injury_condition")

#' Read the data: one row per subject of a complaint, the person the incident
#' involved, as released, with the subject's injury. Two identical rows can be
#' two subjects, so every row is kept. A row with nothing but its log number
#' records no subject and is left out (`complaint_files$listed_rows()`).
#' @export
build <- function(files = path()) {
  complaint_files$listed_rows(files, columns(), "subject")$select(!!!output)
}

#' Counts for `validation.md`, by system: the rows read and the rows left out
#' because they hold nothing but the log number.
#' @export
tally <- function(files = path()) complaint_files$listed_tally(files, columns(), "subject")
