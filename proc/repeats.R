'.__module__.'

#' Exact repeats and variants in the stages of a source declared with
#' `distinct = TRUE` in `proc/spec.R`.
#'
#' The raw stage keeps one copy of each set of source rows that are identical
#' in every column, officer names included. A source can also declare
#' columns in `vary`. Source rows that are identical in every other column
#' then become one row, whose `vary` columns keep their value where all
#' copies agree, null counting as a value, and are null where they disagree.
#' Exact repeats are the case without `vary` columns. The keyed stage, after
#' the UID join has replaced the names, keeps one copy of each set of
#' identical rows with a non-null `uid`. Rows with a null `uid` all pass
#' through, because rows that became identical only when their names were
#' dropped can be different unresolved officers. A row that differs from
#' every other row in any column outside `vary` is kept unchanged.

box::use(polars[pl])

compared <- function(frame, resolved) {
  if (resolved) frame$filter(pl$col("uid")$is_not_null()) else frame
}

rows <- function(frame) as.data.frame(frame$select(pl$len())$collect())[[1L]]

# One row per distinct value of the columns outside `vary`.
collapse <- function(frame, vary) {
  columns <- names(frame$collect_schema())
  agreed <- lapply(vary, function(name) {
    column <- pl$col(name)
    pl$when(column$n_unique()$eq(1L))$then(column$first())$alias(name)
  })
  frame$group_by(!!!setdiff(columns, vary))$agg(!!!agreed)$select(!!!columns)
}

#' Drop exact repeats from a lazy frame, and collapse the rows that differ
#' only in the columns `vary`. With `resolved = TRUE`, only exact repeats
#' among the rows with a non-null `uid` are dropped.
#' @export
drop <- function(frame, resolved = FALSE, vary = character()) {
  if (resolved) {
    return(pl$concat(compared(frame, TRUE)$unique(), frame$filter(pl$col("uid")$is_null())))
  }
  if (length(vary)) collapse(frame, vary) else frame$unique()
}

#' The number of exact repeats that `drop()` removes from a lazy frame.
#' @export
removed <- function(frame, resolved = FALSE) {
  frame <- compared(frame, resolved)
  rows(frame) - rows(frame$unique())
}

#' Row counts of a source declared distinct. `source` is the lazy frame of
#' its importer, `keyed` the lazy UID join of its raw stage and `vary` the
#' columns its source rows may differ in. Returns the source rows, the exact
#' repeats removed at the raw stage, the further rows that the raw stage
#' merged into another row as variants, and the repeats removed at the
#' keyed stage.
#' @export
tally <- function(source, keyed, vary = character()) {
  n <- rows(source)
  distinct <- rows(source$unique())
  others <- setdiff(names(source$collect_schema()), vary)
  groups <- if (length(vary)) rows(source$select(!!!others)$unique()) else distinct
  c(source = n, raw = n - distinct, variants = distinct - groups,
    keyed = removed(keyed, resolved = TRUE))
}
