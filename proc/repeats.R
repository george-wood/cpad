'.__module__.'

#' Exact repeats in the stages of a source declared with `distinct = TRUE` in
#' `proc/spec.R`.
#'
#' The raw stage keeps one copy of each set of source rows that are identical
#' in every column, officer names included. The keyed stage, after the UID
#' join has replaced the names, keeps one copy of each set of identical rows
#' with a non-null `uid`. Rows with a null `uid` all pass through, because
#' rows that became identical only when their names were dropped can be
#' different unresolved officers. A row that differs in any column, null
#' counting as a value, is kept.

box::use(polars[pl])

compared <- function(frame, resolved) {
  if (resolved) frame$filter(pl$col("uid")$is_not_null()) else frame
}

rows <- function(frame) as.data.frame(frame$select(pl$len())$collect())[[1L]]

#' Drop exact repeats from a lazy frame. With `resolved = TRUE`, only rows
#' with a non-null `uid` are compared.
#' @export
drop <- function(frame, resolved = FALSE) {
  if (!resolved) return(frame$unique())
  pl$concat(compared(frame, TRUE)$unique(), frame$filter(pl$col("uid")$is_null()))
}

#' The number of rows that `drop()` removes from a lazy frame.
#' @export
removed <- function(frame, resolved = FALSE) {
  frame <- compared(frame, resolved)
  rows(frame) - rows(frame$unique())
}

#' Row counts of a source declared distinct. `source` is the lazy frame of
#' its importer and `keyed` the lazy UID join of its raw stage. Returns the
#' source rows and the rows removed at the raw and keyed stages.
#' @export
tally <- function(source, keyed) {
  c(source = rows(source), raw = removed(source), keyed = removed(keyed, resolved = TRUE))
}
