'.__module__.'

#' The windows of a source of changes (`changes` in `proc/spec.R`), at the
#' keyed stage, after the UID join and the keyed rule of `proc/repeats.R`.
#' Each row records a change of an officer's value of the column `to` on the
#' date in the column `date`, from the value in the column `from`.
#'
#' The keyed stage adds the column `end`: the next later date of a change of
#' the row's `uid`. It is null on the rows of the officer's last date and on
#' the rows without a `uid`. Changes of one `uid` on one date share that next
#' later date, so a window and the next share their boundary day, as the
#' released star intervals of the badge history mostly do. The column follows
#' `date` in the schema.

box::use(polars[pl])

#' `frame` with the column `end` after the column `date`: for each row with a
#' `uid` and a date, the next later date of a row with its `uid`, and else
#' null. Stops when `frame` lacks `uid` or `date`, or already has `end`.
#' @export
windows <- function(frame, date, end) {
  columns <- names(frame$collect_schema())
  missing <- setdiff(c("uid", date), columns)
  if (length(missing)) stop(sprintf("The windows need the column `%s`.", missing[[1L]]), call. = FALSE)
  if (end %in% columns) stop(sprintf("The windows would overwrite the column `%s`.", end), call. = FALSE)
  dates <- frame$
    filter(pl$col("uid")$is_not_null() & pl$col(date)$is_not_null())$
    select("uid", date)$
    unique()$
    with_columns(pl$col(date)$shift(-1L)$over("uid", order_by = date)$alias(end))
  at <- match(date, columns)
  frame$join(dates, on = c("uid", date), how = "left")$
    select(!!!c(columns[seq_len(at)], end, columns[-seq_len(at)]))
}
