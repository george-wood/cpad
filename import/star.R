'.__module__.'

#' Released star (badge number) intervals, one row per interval.
#'
#' Three roster files list the stars each officer held, each with an alias
#' and a start and end date. Each file is read on its own, with no join
#' between files: the badge history (`proc/badge.R`) compares them by
#' `badge_source`. An empty end date means the star was still held when the
#' release was drawn up, on its `as_of` date.
#'
#' - p596580_4 (`p596580_star`): the star sheet, one row per interval.
#' - p540798 (`p540798`): an earlier star history, one row per interval.
#' - p596580_2 (`p596580_title`): the title-change sheet, whose rows repeat
#'   the officer's star interval beside each title change. Its distinct
#'   intervals with a star are kept. It has no star type.
#'
#' Stars are kept as released. Appointment dates are parsed as in
#' `import/roster.R` (`roster_appointed()`), so the aliases match the roster's.

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files, roster_appointed]
)

#' Path to data
#' @export
path <- function() {
  list(
    p596580_4 = data_files("roster/p596580", "p596580_4[.]csv$"),
    p540798 = data_files("roster/p540798", "p540798_0[.]csv$"),
    p596580_2 = data_files("roster/p596580", "p596580_2[.]csv$")
  )
}

#' Each file's columns, renamed to the output columns
#' @export
columns <- function() {
  p596580 <- c(FIRST_NME = "first_name", MIDDLE_INITIAL = "middle_initial",
               LAST_NME = "last_name", APPOINTED_DATE = "appointed", YOB = "yob")
  list(
    p596580_4 = c(p596580, CPD_STAR_NO = "star", EFFECTIVE_DATE = "dt_start", END_DATE = "dt_end",
                  CPD_STAR_NO_TYPE = "star_type"),
    p540798 = c(`FIRST NAME` = "first_name", `MIDDLE INITIAL` = "middle_initial",
                `LAST NAME` = "last_name", `APPOINTED DATE` = "appointed",
                `YEAR OF BIRTH` = "yob", `STAR NUMBER` = "star", `EFFECTIVE DATE` = "dt_start",
                `END DATE` = "dt_end", `STAR TYPE` = "star_type"),
    p596580_2 = c(p596580, STAR_NO_TO = "star", STAR_EFFECTIVE_DATE = "dt_start",
                  STAR_END_DATE = "dt_end")
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(yob = pl$Int32)
}

#' Each file's `badge_source` and the date its release is accurate as of.
releases <- function() {
  list(
    p596580_4 = list(badge_source = "p596580_star", as_of = as.Date("2020-10-07")),
    p540798 = list(badge_source = "p540798", as_of = as.Date("2019-12-05")),
    p596580_2 = list(badge_source = "p596580_title", as_of = as.Date("2020-10-07"))
  )
}

output <- c("first_name", "middle_initial", "last_name", "appointed", "yob", "star",
            "dt_start", "dt_end", "star_type", "badge_source", "as_of")

read_release <- function(source, columns, release) {
  frame <- scan_columns(source, columns, types())$
    select(!!!unname(columns))$
    with_columns(
      roster_appointed(),
      pl$col(c("dt_start", "dt_end"))$str$to_date(format = "%Y/%m/%d", strict = FALSE),
      pl$lit(release$badge_source)$alias("badge_source"),
      pl$lit(release$as_of)$alias("as_of")
    )
  if (!"star_type" %in% columns) {
    frame <- frame$with_columns(pl$lit(NA_character_)$alias("star_type"))
  }
  frame$select(!!!output)
}

#' Read the data, apply schema, and wrangle
#' @export
build <- function(files = path()) {
  tables <- columns()
  releases <- releases()
  pl$concat(
    read_release(files$p596580_4, tables$p596580_4, releases$p596580_4),
    read_release(files$p540798, tables$p540798, releases$p540798),
    read_release(files$p596580_2, tables$p596580_2, releases$p596580_2)$
      filter(pl$col("star")$is_not_null())$
      unique(),
    how = "vertical"
  )
}
