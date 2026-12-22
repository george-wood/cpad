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
#'
#' A source can declare `fill_demographics` (assignment: `race` and
#' `gender`). Where the source of the demographics gives a `uid` no value of
#' such a column, because it has no row of the `uid` or none with a value, the
#' column takes the value that the filling source's raw stage gives, by the
#' same rule, as released. A `uid` whose rows there hold two or more values
#' stays null. `<column>_source` names the source of each value, and is null
#' where the column is.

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

# The aggregations of `column` per `uid`, named after `name`: the value on
# which its rows with a value agree, or null where they hold two or more
# values or none (`name`); the number of its distinct values (`.n_<name>`);
# and whether a row has none (`.null_<name>`).
agreed <- function(column, name = column) {
  values <- pl$col(column)$drop_nulls()
  list(
    pl$when(values$n_unique()$eq(1L))$then(values$first())$alias(name),
    values$n_unique()$alias(paste0(".n_", name)),
    pl$col(column)$is_null()$any()$alias(paste0(".null_", name))
  )
}

aggregations <- function(columns, names = columns) {
  unlist(Map(agreed, columns, names), recursive = FALSE, use.names = FALSE)
}

#' The name under which `values()` keeps the value of `column` that the
#' filling source gives, with its counts `.n_<name>` and `.null_<name>`.
#' @export
fill_name <- function(column) paste0("fill_", column)

#' The column of the officer table that names the source of the value of
#' `column`.
#' @export
source_column <- function(column) paste0(column, "_source")

# The rows of the raw stage of `source`, a list of its `path` and `columns`,
# whose alias has a `uid` among `aliases`, with that `uid`. With `distinct`,
# the distinct rows as released.
uid_rows <- function(source, aliases, distinct = FALSE) {
  key <- officer$key()
  rows <- pl$scan_parquet(source$path)$select(!!!key, !!!source$columns)
  if (distinct) rows <- rows$unique()
  officer$normalize(rows)$join(aliases$select(!!!key, "uid"), on = key, how = "inner", nulls_equal = TRUE)
}

#' One row per non-null `uid` of the officer lookup at `lookup`, with the
#' columns of the officer table and, for each column, `.n_<column>`, the
#' number of distinct values among the rows it comes from, and
#' `.null_<column>`, whether one of those rows has no value. With
#' `demographics`, a list of the `path` of a source's raw stage, its
#' `columns` and the source's `name`, `.rows` counts the source's rows of the
#' `uid`, and a `uid` without one has null `columns` and null counts. With
#' `fill` as well, a list of the same for the source of `fill_demographics`,
#' each of its columns also has its values there, by the same rule, under
#' `fill_name()`, with `.fill_rows`, its distinct rows of the `uid` as
#' released, and a column without a value from `demographics` takes them,
#' with `source_column()` naming the source of the value.
#' @export
values <- function(lookup, demographics = NULL, fill = NULL) {
  aliases <- pl$scan_parquet(lookup)$filter(pl$col("uid")$is_not_null())
  out <- aliases$group_by("uid")$agg(!!!aggregations(lookup_columns()))
  if (is.null(demographics)) return(out)
  described <- uid_rows(demographics, aliases)$
    group_by("uid")$agg(pl$len()$alias(".rows"), !!!aggregations(demographics$columns))
  out <- out$join(described, on = "uid", how = "left")
  if (is.null(fill)) return(out)
  filled <- uid_rows(fill, aliases, distinct = TRUE)$
    group_by("uid")$agg(pl$len()$alias(".fill_rows"), !!!aggregations(fill$columns, fill_name(fill$columns)))
  out$join(filled, on = "uid", how = "left")$
    with_columns(!!!unlist(lapply(fill$columns, function(column) {
      none <- pl$col(paste0(".n_", column))$fill_null(0L)$eq(0L)
      value <- pl$when(none)$then(pl$col(fill_name(column)))$otherwise(pl$col(column))
      list(
        value$alias(column),
        pl$when(pl$col(column)$is_not_null())$then(pl$lit(demographics$name))$
          when(none & pl$col(fill_name(column))$is_not_null())$then(pl$lit(fill$name))$
          otherwise(pl$lit(NA_character_))$alias(source_column(column))
      )
    }), recursive = FALSE))
}

#' The officer table, as a lazy frame: `uid`, `appointed`, `yob`, the
#' `columns` of `demographics` and, with `fill`, the `source_column()` of each
#' of its columns (see `values()`), one row per non-null `uid` of the officer
#' lookup at `lookup`.
#' @export
build <- function(lookup, demographics = NULL, fill = NULL) {
  values(lookup, demographics, fill)$
    select("uid", !!!lookup_columns(), !!!demographics$columns,
           !!!if (!is.null(demographics) && !is.null(fill)) source_column(fill$columns))
}
