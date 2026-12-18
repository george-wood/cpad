'.__module__.'

#' The windows of a source of changes (`changes` in `proc/spec.R`), at the
#' keyed stage, after the UID join and the keyed rule of `proc/repeats.R`.
#' Each row records a change of an officer's value of the column `to` on the
#' date in the column `date`, from the value in the column `from`.
#'
#' The keyed stage adds the column `end`: the day before the next later date
#' of a change of the row's `uid`, so that the officer's next window starts on
#' the day after the end, as the released unit windows of p052262 mostly do. A
#' change whose next change takes effect the next day has a window of one day.
#' `end` is null on the rows of the officer's last date and on the rows
#' without a `uid`. Changes of one `uid` on one date share their `end`. The
#' column follows `date` in the schema.
#'
#' With `where`, a list of values named by column, only the rows whose value
#' in each such column is one of its values are changes: their windows end
#' the day before their next later change among those rows, and the other rows
#' keep their value of `end`, which the source then already has. With `close`
#' as well, the other rows with a `uid` and a date and without an `end`, whose
#' `uid` has a change, are open windows that the first change of the `uid`
#' closes: their `end` is the day before it.

box::use(polars[as_polars_series, pl])

#' Whether a row's value in each column of `where`, a list of values named by
#' column, is one of its values: TRUE on every row without `where`.
#' @export
selected <- function(where = NULL) {
  if (!length(where)) return(pl$lit(TRUE))
  pl$all_horizontal(!!!unname(Map(function(column, values) {
    pl$col(column)$is_in(pl$lit(as_polars_series(values))$implode())$fill_null(FALSE)
  }, names(where), where)))
}

#' `frame` with the column `end`: for each row with a `uid` and a date, the
#' day before the next later date of a row with its `uid`, and else null.
#' Without `where`, `end` is added after the column `date`. With `where`, only
#' the rows it selects are changes and take that end, and the other rows keep
#' their value of `end`; with `close` TRUE, those of them with a `uid` and a
#' date and a null `end`, whose `uid` has a change, take the day before the
#' first change of the `uid`. Stops when `frame` lacks `uid`, `date` or a
#' column of `where`, when it already has `end` without `where`, or lacks it
#' with `where`, when `close` is TRUE without `where`, and when a window that
#' `close` closes would end before its date.
#' @export
windows <- function(frame, date, end, where = NULL, close = FALSE) {
  columns <- names(frame$collect_schema())
  missing <- setdiff(c("uid", date, names(where)), columns)
  if (length(missing)) stop(sprintf("The windows need the column `%s`.", missing[[1L]]), call. = FALSE)
  if (!length(where) && end %in% columns) {
    stop(sprintf("The windows would overwrite the column `%s`.", end), call. = FALSE)
  }
  if (length(where) && !end %in% columns) {
    stop(sprintf("The windows of the rows `where` selects need the column `%s` of the other rows.", end),
         call. = FALSE)
  }
  if (close && !length(where)) stop("Only the windows of rows that `where` leaves out can close.", call. = FALSE)
  following <- pl$col(date)$shift(-1L)$over("uid", order_by = date)$dt$offset_by("-1d")
  dates <- frame$
    filter(pl$col("uid")$is_not_null() & pl$col(date)$is_not_null() & selected(where))$
    select("uid", date)$
    unique()$
    with_columns(following$alias(".end"))
  joined <- frame$join(dates, on = c("uid", date), how = "left")
  if (length(where)) {
    ends <- pl$when(selected(where))$then(pl$col(".end"))
    if (close) {
      # The open windows of the other rows end the day before the first change
      # of their `uid`, which must not be before their date. The rows are
      # collected once, for that count and the result.
      joined <- joined$collect()$lazy()
      firsts <- joined$filter(pl$col("uid")$is_not_null() & pl$col(date)$is_not_null() & selected(where))$
        group_by("uid")$agg(pl$col(date)$min()$alias(".first"))
      joined <- joined$join(firsts, on = "uid", how = "left")
      open <- !selected(where) & pl$col(date)$is_not_null() & pl$col(end)$is_null() &
        pl$col(".first")$is_not_null()
      closing <- pl$col(".first")$dt$offset_by("-1d")
      early <- as.data.frame(joined$filter(open & closing$lt(pl$col(date)))$select(pl$len())$collect())[[1L]]
      if (early > 0) {
        stop(sprintf("%d of the open windows would close before their `%s`.", early, date), call. = FALSE)
      }
      ends <- ends$when(open)$then(closing)
    }
    return(joined$with_columns(ends$otherwise(pl$col(end))$alias(end))$select(!!!columns))
  }
  at <- match(date, columns)
  joined$with_columns(pl$col(".end")$alias(end))$
    select(!!!c(columns[seq_len(at)], end, columns[-seq_len(at)]))
}
