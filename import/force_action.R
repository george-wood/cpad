'.__module__.'

box::use(
  polars[pl],
  proc/force_files
)

#' Path to data: the report file of each release, for the copies, and the
#' action file (`proc/force_files.R`)
#' @export
path <- function() force_files$path(c("report", "action"))

#' Raw columns of the report and action files, with the names they take
#' @export
columns <- function() force_files$columns(c("report", "action"))

# Columns of the table, in order.
output <- c("force_id", "person", "resistance_type", "action", "description")

#' Read the data: one row per action of a use-of-force report, a member or
#' subject action under one resistance type, with each copy under the ID of
#' its p583646 report (`proc/force_files.R`). A report's rows come from the
#' newest release whose action file lists it. A row with every action column
#' null records no action and is left out, so a report without an action has
#' no rows.
#' @export
build <- function(files = path()) {
  actions <- output[-1L]
  recorded <- pl$any_horizontal(!!!lapply(actions, function(name) pl$col(name)$is_not_null()))
  rows <- force_files$detail_rows(files$action, "action", force_files$reports(files$report))
  force_files$newest(rows)$
    filter(recorded)$
    select(!!!output)
}
