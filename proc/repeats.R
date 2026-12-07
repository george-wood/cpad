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
#' the UID join has replaced the names, applies the same rule to the rows with
#' a non-null `uid`, with `uid_reason` and the columns the source declares in
#' `keyed_vary` as the columns that may differ. `uid_reason` keeps its value
#' where all copies agree and is `officer_aliases` where they differ, as for
#' one officer reached through aliases with different reasons, and a
#' `keyed_vary` column is null where the copies disagree. Rows with a null
#' `uid` all pass through, because rows that became identical only when their
#' names were dropped can be different unresolved officers. A row that
#' differs from every other row in any column outside the columns that may
#' differ is kept unchanged.

box::use(polars[pl])

compared <- function(frame, resolved) {
  if (resolved) frame$filter(pl$col("uid")$is_not_null()) else frame
}

rows <- function(frame) as.data.frame(frame$select(pl$len())$collect())[[1L]]

# Columns in which the rows that `drop()` merges may differ: `vary`, and at
# the keyed stage also `uid_reason`.
merged <- function(vary, resolved) c(vary, if (resolved) "uid_reason")

#' The `uid_reason` of keyed copies that differ in it: one officer reached
#' through aliases with different reasons, as in `ranked()` in `proc/uid.R`
#' and `collapse()` in `proc/aid.R`.
#' @export
aliases_reason <- "officer_aliases"

# One row per distinct value of the columns outside `vary`, and with
# `resolved` also outside `uid_reason`, which keeps its value where the
# copies agree and is `aliases_reason` where they differ.
collapse <- function(frame, vary, resolved = FALSE) {
  columns <- names(frame$collect_schema())
  agreed <- lapply(vary, function(name) {
    column <- pl$col(name)
    pl$when(column$n_unique()$eq(1L))$then(column$first())$alias(name)
  })
  if (resolved) {
    reason <- pl$col("uid_reason")
    agreed <- c(agreed, list(pl$when(reason$n_unique()$eq(1L))$then(reason$first())$
                               otherwise(pl$lit(aliases_reason))$alias("uid_reason")))
  }
  frame$group_by(!!!setdiff(columns, merged(vary, resolved)))$agg(!!!agreed)$select(!!!columns)
}

#' Drop exact repeats from a lazy frame, and collapse the rows that differ
#' only in the columns `vary`. With `resolved = TRUE`, the keyed stage, only
#' the rows with a non-null `uid` are compared, and they may also differ in
#' `uid_reason`.
#' @export
drop <- function(frame, resolved = FALSE, vary = character()) {
  if (resolved) {
    return(pl$concat(collapse(compared(frame, TRUE), vary, resolved = TRUE),
                     frame$filter(pl$col("uid")$is_null())))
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
#' its importer, `keyed` the lazy UID join of its raw stage, `vary` the
#' columns its source rows may differ in and `keyed_vary` the further columns
#' its keyed rows may differ in. Returns the source rows, the exact repeats
#' removed at the raw stage, the further rows that the raw stage merged into
#' another row as variants, the exact repeats with a non-null `uid` removed
#' at the keyed stage, and the further rows with a non-null `uid` that the
#' keyed stage merged into another row as variants.
#' @export
tally <- function(source, keyed, vary = character(), keyed_vary = character()) {
  n <- rows(source)
  distinct <- rows(source$unique())
  others <- setdiff(names(source$collect_schema()), vary)
  groups <- if (length(vary)) rows(source$select(!!!others)$unique()) else distinct
  resolved <- compared(keyed, TRUE)
  kept <- rows(resolved$unique())
  outside <- setdiff(names(keyed$collect_schema()), merged(keyed_vary, TRUE))
  c(source = n, raw = n - distinct, variants = distinct - groups,
    keyed = rows(resolved) - kept, keyed_variants = kept - rows(resolved$select(!!!outside)$unique()))
}
