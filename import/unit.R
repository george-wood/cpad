'.__module__.'

#' Unit history, one row per released assignment window of an officer.
#'
#' p052262 lists, for current and former sworn members, each assignment to a
#' unit with its start and end date (`Sheet2` of the workbook, exported to
#' p052262_1.csv), from a query of 2016-10-12. `unit` is the assigned unit
#' number as released: the workbook stores it as a number and only displays
#' it with three digits, so the export writes it without leading zeros, as
#' the other sources write units. The window runs from `dt_start` to
#' `dt_end`, both as released, and an open window has no `dt_end`. The
#' member's gender, race, birth year and appointment date are as released.
#' The release leaves out the members whose status changed from sworn to
#' civilian.
#'
#' The dates are written as `YYYY/MM/DD`, and the build stops on a value of
#' `appointed`, `dt_start` or `dt_end` that does not parse.

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p052262 = data_files("unit/p052262", "p052262_1[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    p052262 = c(
      `Last Name` = "last_name",
      `First Name` = "first_name",
      `Middle Initial` = "middle_initial",
      Gender = "gender",
      Race = "race",
      `Year of Birth` = "yob",
      `Date of Appointment` = "appointed",
      `Assigned Unit Num.` = "unit",
      `Start Date` = "dt_start",
      `End Date` = "dt_end"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(yob = pl$Int32)
}

#' The format of the dates.
#' @export
date_format <- "%Y/%m/%d"

# The columns parsed as dates.
dates <- c("appointed", "dt_start", "dt_end")

# Columns of the table, in order.
output <- c("unit", "dt_start", "dt_end", "first_name", "middle_initial", "last_name", "gender", "race",
            "yob", "appointed")

#' Read the data: one row per released window, with the dates parsed. Stops
#' when a date does not parse.
#' @export
build <- function(files = path()) {
  rows <- scan_columns(files$p052262, columns()$p052262, types())
  parsed <- lapply(dates, function(column) pl$col(column)$str$to_date(format = date_format, strict = FALSE))
  unparsed <- Map(function(column, date) (pl$col(column)$is_not_null() & date$is_null())$sum()$alias(column),
                  dates, parsed)
  n <- unlist(as.data.frame(rows$select(!!!unname(unparsed))$collect()))
  if (any(n > 0)) {
    stop(sprintf("import/unit.R: %s do not parse as %s.",
                 paste(sprintf("%d values of `%s`", n[n > 0], names(n)[n > 0]), collapse = " and "),
                 date_format), call. = FALSE)
  }
  rows$with_columns(!!!unname(Map(function(column, date) date$alias(column), dates, parsed)))$
    select(!!!output)
}
