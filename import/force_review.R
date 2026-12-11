'.__module__.'

box::use(
  polars[pl],
  proc/force_files
)

#' Path to data: the report file of each release, for the copies and the
#' reports, and the review file of p583646 (`proc/force_files.R`)
#' @export
path <- function() force_files$path(c("report", "review"))

#' Raw columns of the report and review files, with the names they take
#' @export
columns <- function() force_files$columns(c("report", "review"))

#' The options of each column of the review file, by the name it takes, as
#' released. A column holds a list of its options, joined by `separator`. The
#' names of the columns are those of the release:
#'   district_member         DISTRICT_MEM_RECOMMEND
#'   district_supervisor     DISTRICT_SUP_RECOMMEND
#'   fru                     FRUREC
#'   fru_district_actions    FRURECDISTACTIONS
#'   fru_education_training  FRURECEDUCATIONTRAIN
#'   review_panel            REVPANELREC
#' @export
recommendations <- list(
  district_member = c("Individualized Training", "Other", "Review Department Directives",
                      "Review Legal / Training Bulletin", "Review Streaming Video", "Stress Reduction Seminar"),
  district_supervisor = c("Individualized Training", "Other", "Review Department Directives"),
  fru = c("Additional Training", "Complaint Log No.", "No Additional Training", "Refer to FRU Panel",
          "Subj to Curr COPA Complaint Inv."),
  fru_district_actions = c("Individual Debrief W/ Supervisor", "Other", "Review Department Directives",
                           "Review Legal / Training Bulletin", "Review Streaming Videos"),
  fru_education_training = c("Equipment/Weapons Training", "Force Mitigation Techniques", "Other",
                             "Tactics Training", "Use of Force Policy/Law Review"),
  review_panel = "Other"
)

#' The separator of the options in a list.
#' @export
separator <- ", "

# Columns of the table, in order.
output <- c("force_id", "field", "recommendation")

#' The ways to read `value` as options of `choices` joined by `separator`, each
#' a vector of options in the order of `value`.
#' @export
splits <- function(value, choices) {
  ways <- list()
  for (choice in choices) {
    if (identical(value, choice)) ways <- c(ways, list(choice))
    head <- paste0(choice, separator)
    if (startsWith(value, head)) {
      rest <- splits(substring(value, nchar(head) + 1L), choices)
      ways <- c(ways, lapply(rest, function(way) c(choice, way)))
    }
  }
  ways
}

# The rows of the review files `files`, with the copies among the report rows
# `reports` under the ID of their p583646 report.
rows_of <- function(files, reports) force_files$detail_rows(files, "review", reports)

#' Read the data: one row per report, column of the review file (`field`) and
#' option that it recommends (`recommendation`), as released, from the newest
#' release whose review file lists the report (`proc/force_files.R`). A report
#' without a recommendation has no row, and a row whose report is in no report
#' file is left out. Stops when a list is not a join of the options of its
#' column in exactly one way, or names an option twice.
#' @export
build <- function(files = path()) {
  reports <- force_files$reports(files$report)
  rows <- force_files$newest(force_files$reported(rows_of(files$review, reports), reports,
                                                  "import/force_review.R"))
  lists <- rows$
    unpivot(on = names(recommendations), index = "force_id", variable_name = "field", value_name = ".list")$
    filter(pl$col(".list")$is_not_null())
  released <- as.data.frame(lists$select("field", ".list")$unique()$sort("field", ".list")$collect())
  parts <- lapply(seq_len(nrow(released)), function(i) {
    ways <- splits(released$.list[[i]], recommendations[[released$field[[i]]]])
    if (length(ways) != 1L || anyDuplicated(ways[[1L]])) {
      stop(sprintf(paste("import/force_review.R: a list of `%s` is not a join of its declared options in",
                         "exactly one way, each once (%d ways)."), released$field[[i]], length(ways)),
           call. = FALSE)
    }
    data.frame(field = released$field[[i]], .list = released$.list[[i]], recommendation = ways[[1L]])
  })
  split <- do.call(rbind, c(list(data.frame(field = character(), .list = character(),
                                            recommendation = character())), parts))
  lists$join(pl$LazyFrame(!!!as.list(split)), on = c("field", ".list"), how = "inner")$select(!!!output)
}

#' Counts for `validation.md`, by release, of the rows that the review files
#' `files$review` list: the rows read and the rows left out because their
#' report is in no report file (`force_files$tally()`).
#' @export
tally <- function(files = path()) {
  reports <- force_files$reports(files$report)
  force_files$tally(force_files$listed(rows_of(files$review, reports), reports), files$review)
}
