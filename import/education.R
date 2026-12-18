'.__module__.'

#' Education, one row per released record of a college that a member
#' attended.
#'
#' p606699 lists, for current and former members, each college with the
#' degree type, major, credits and graduation date (the education sheet of
#' the workbook, exported to p606699_2.csv), accurate as of 2020-10-01. Its
#' release notes say that education data in electronic format began in late
#' 2014 and that a record does not always hold every field. The member's
#' rank (`description`), star, race, gender, birth year and appointment date
#' are as in the military sheet of the same release (`import/military.R`):
#' the star is the current one, empty for a member no longer active, and the
#' rank the current or most recent one. Every value is as released: the
#' degree type is free text, and no value is trimmed.
#'
#' The dates are written as `YYYY/MM/DD`, and the credits as whole numbers.
#' The build stops on a value of `appointed` or `graduated` that does not
#' parse and on a value of `credits` that is not a whole number.

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p606699 = data_files("military/p606699", "p606699_2[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    p606699 = c(
      LAST_NME = "last_name",
      MI = "middle_initial",
      FIRST_NME = "first_name",
      DESCR = "description",
      STAR_NO = "star",
      RACE = "race",
      SEX = "gender",
      BIRTH_YEAR = "yob",
      APPOINTED_DATE = "appointed",
      COLLEGE_NAME = "college",
      DEGREE_TYPE = "degree_type",
      MAJOR = "major",
      NO_OF_CREDITS = "credits",
      GRADUATED_DATE = "graduated"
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

#' The form of the credits: a whole number without a sign or leading zeros.
#' @export
whole <- "^(0|[1-9][0-9]*)$"

#' Read the data: one row per released record, with the dates parsed and the
#' credits as whole numbers. Stops when a date does not parse or a credit is
#' not a whole number.
#' @export
build <- function(files = path()) {
  rows <- scan_columns(files$p606699, columns()$p606699, types())
  dates <- c("appointed", "graduated")
  parsed <- lapply(dates, function(column) pl$col(column)$str$to_date(format = date_format, strict = FALSE))
  unparsed <- c(
    Map(function(column, date) (pl$col(column)$is_not_null() & date$is_null())$sum()$alias(column), dates, parsed),
    list(credits = (pl$col("credits")$is_not_null() & !pl$col("credits")$str$contains(whole))$sum()$
           alias("credits"))
  )
  n <- unlist(as.data.frame(rows$select(!!!unname(unparsed))$collect()))
  if (any(n[dates] > 0)) {
    bad <- n[dates][n[dates] > 0]
    stop(sprintf("import/education.R: %s do not parse as %s.",
                 paste(sprintf("%d values of `%s`", bad, names(bad)), collapse = " and "), date_format),
         call. = FALSE)
  }
  if (n[["credits"]] > 0) {
    stop(sprintf("import/education.R: %d values of `credits` are not whole numbers.", n[["credits"]]),
         call. = FALSE)
  }
  rows$with_columns(!!!unname(Map(function(column, date) date$alias(column), dates, parsed)),
                    pl$col("credits")$cast(pl$Int32))
}
