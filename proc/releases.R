'.__module__.'

#' The release rule of a source that releases its records more than once
#' (`releases` in `proc/spec.R`), at the keyed stage, after the UID join. The
#' rule names the column of each row's release (`column`), the releases from
#' the newest to the oldest (`order`) and the columns that describe the
#' officer (`officer`).
#'
#' The rows of one record and one non-null `uid` become one row. Its officer
#' columns and its UID columns come from the newest release that names that
#' `uid`, and its other columns, the release column included, from the
#' newest release of the record. A record that no release resolves keeps one
#' row, from its newest release, with a null `uid`. The rows with a null
#' `uid` of a record that another release resolves are dropped.

box::use(polars[pl])

#' The UID columns of the UID join, which come from the release that names
#' the `uid`.
#' @export
uid_columns <- c("uid", "uid_status", "uid_reason")

rows <- function(frame) as.data.frame(frame$select(pl$len())$collect())[[1L]]

# `frame` with the rank of each row's release in `.rank`, 1 for the newest,
# null for a release outside `rule$order`.
ranked <- function(frame, rule) {
  ranks <- pl$LazyFrame(!!!stats::setNames(list(rule$order, seq_along(rule$order)),
                                           c(rule$column, ".rank")))
  frame$join(ranks, on = rule$column, how = "left")
}

# Whether a row of a frame from `ranked()` is of the newest release among the
# rows with its values of the columns `...`.
newest_of <- function(...) pl$col(".rank")$eq(pl$col(".rank")$min()$over(...))

#' The rows of `frame` from the newest release of each value of `id` among
#' its rows, by the release order of `rule`.
#' @export
newest <- function(frame, id, rule) {
  ranked(frame, rule)$filter(newest_of(id))$drop(".rank")
}

#' The rows of `frame`, the UID join of a source's raw stage, after the
#' release rule `rule`, for the records identified by `id`. Stops when
#' `frame` lacks the release column or an officer or UID column.
#' @export
keep <- function(frame, id, rule) {
  columns <- names(frame$collect_schema())
  officer <- c(rule$officer, uid_columns)
  missing <- setdiff(c(rule$column, officer), columns)
  if (length(missing)) {
    stop(sprintf("The release rule needs the column `%s`.", missing[[1L]]), call. = FALSE)
  }
  frame <- ranked(frame, rule)
  resolved <- pl$col("uid")$is_not_null()
  report <- frame$filter(newest_of(id))$select(!!!setdiff(columns, officer))
  officers <- frame$filter(resolved)$filter(newest_of(id, "uid"))$select(id, !!!officer)
  unresolved <- frame$filter(newest_of(id) & !resolved$any()$over(id))$select(!!!columns)
  pl$concat(
    officers$join(report, on = id, how = "inner")$select(!!!columns),
    unresolved
  )
}

#' The rows of `frame`, the UID join of a source's raw stage, that the
#' release rule `rule` supersedes (`superseded`), collecting `frame` once.
#' @export
tally <- function(frame, id, rule) {
  frame <- frame$collect()$lazy()
  c(superseded = rows(frame) - rows(keep(frame, id, rule)))
}
