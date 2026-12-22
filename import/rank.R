'.__module__.'

#' Rank changes, one row per released change of an officer's rank (title).
#'
#' p584936 lists, for every current and former member, each change of title
#' with its effective date (`TITLE` sheet of the workbook, exported to
#' p584936_1.csv), accurate as of 2020-06-25. `rank_from` is the title before
#' the change and `rank` the title after it, both as released. The member's
#' star (`star`) and gender and race are as of the change, as released. The
#' release gives no birth year and no appointment date.
#'
#' The effective date is written as `YYYY/MM/DD`, and the build stops on a
#' value that does not parse.

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p584936 = data_files("rank/p584936", "p584936_1[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    p584936 = c(
      FIRST_NME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NME = "last_name",
      RACE = "race",
      SEX = "gender",
      STAR = "star",
      TITLE_FROM = "rank_from",
      TITLE_TO = "rank",
      EFFECTIVE_DATE = "dt_start"
    )
  )
}

#' The format of the effective date.
#' @export
date_format <- "%Y/%m/%d"

# Columns of the table, in order.
output <- c("rank_from", "rank", "dt_start", "first_name", "middle_initial", "last_name", "star",
            "gender", "race")

#' Read the data: one row per released change, with the effective date
#' parsed. Stops when a date does not parse.
#' @export
build <- function(files = path()) {
  rows <- scan_columns(files$p584936, columns()$p584936)
  date <- pl$col("dt_start")$str$to_date(format = date_format, strict = FALSE)
  n <- as.data.frame(rows$select((pl$col("dt_start")$is_not_null() & date$is_null())$sum()$alias("n"))$
                       collect())$n
  if (n > 0) {
    stop(sprintf("import/rank.R: %d values of `dt_start` do not parse as %s.", n, date_format),
         call. = FALSE)
  }
  rows$with_columns(date$alias("dt_start"))$select(!!!output)
}
