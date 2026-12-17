'.__module__.'

#' The officer table: one row per issued officer `uid`, without names.
#'
#' Every `uid` in a table under db/ is a row of it. `appointed` and `yob` come
#' from the aliases of the `uid` in the officer lookup, and the columns that a
#' source declares as `demographics` in `proc/spec.R` (roster: `race` and
#' `gender`) from the rows of that source's raw stage whose alias has the
#' `uid` in the lookup. A row's alias is its first name, middle initial, last
#' name, appointment date and birth year after `officer$normalize()`, which
#' the lookup stores. Each column keeps the value on which the rows with a
#' value agree, and is null where they hold two or more values or none. A
#' null is no value here, so the officer's undated alias, which resolves
#' through a dated alias of its name and appointment date, leaves the birth
#' year of the dated aliases standing. The officer's names stay in the
#' private lookup.

box::use(
  polars[pl],
  proc/officer
)

#' The columns that the officer table takes from the officer lookup, after
#' `uid`.
#' @export
lookup_columns <- function() c("appointed", "yob")

#' The columns of an officer alias that hold names, which the officer table
#' never has.
#' @export
name_columns <- function() setdiff(officer$key(), lookup_columns())

# The aggregations of `column` per `uid`: the value on which its rows with a
# value agree, or null where they hold two or more values or none; the number
# of its distinct values (`.n_<column>`); and whether a row has none
# (`.null_<column>`).
agreed <- function(column) {
  values <- pl$col(column)$drop_nulls()
  list(
    pl$when(values$n_unique()$eq(1L))$then(values$first())$alias(column),
    values$n_unique()$alias(paste0(".n_", column)),
    pl$col(column)$is_null()$any()$alias(paste0(".null_", column))
  )
}

aggregations <- function(columns) unlist(lapply(columns, agreed), recursive = FALSE)

#' One row per non-null `uid` of the officer lookup at `lookup`, with the
#' columns of the officer table and, for each column, `.n_<column>`, the
#' number of distinct values among the rows it comes from, and
#' `.null_<column>`, whether one of those rows has no value. With
#' `demographics`, a list of the `path` of a source's raw stage and its
#' `columns`, `.rows` counts the source's rows of the `uid`, and a `uid`
#' without one has null `columns` and null counts.
#' @export
values <- function(lookup, demographics = NULL) {
  aliases <- pl$scan_parquet(lookup)$filter(pl$col("uid")$is_not_null())
  out <- aliases$group_by("uid")$agg(!!!aggregations(lookup_columns()))
  if (is.null(demographics)) return(out)
  key <- officer$key()
  rows <- officer$normalize(pl$scan_parquet(demographics$path)$select(!!!key, !!!demographics$columns))$
    join(aliases$select(!!!key, "uid"), on = key, how = "inner", nulls_equal = TRUE)
  described <- rows$group_by("uid")$agg(pl$len()$alias(".rows"), !!!aggregations(demographics$columns))
  out$join(described, on = "uid", how = "left")
}

#' The officer table, as a lazy frame: `uid`, `appointed`, `yob` and the
#' `columns` of `demographics` (see `values()`), one row per non-null `uid`
#' of the officer lookup at `lookup`.
#' @export
build <- function(lookup, demographics = NULL) {
  values(lookup, demographics)$select("uid", !!!lookup_columns(), !!!demographics$columns)
}
