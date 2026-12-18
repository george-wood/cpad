'.__module__.'

#' Unit history, one row per released assignment window or unit change of an
#' officer, with its release in `release`.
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
#' p584936 lists, for every current and former member, each change of unit
#' with its effective date (`UNIT` sheet of the workbook, exported to
#' p584936_3.csv), accurate as of 2020-06-25. `unit_from` is the unit before
#' the change and `unit` the unit after it, both as released, and `dt_start`
#' the effective date. The member's gender and race are as released. The
#' release gives no birth year, no appointment date and no end of the window.
#' Only the changes that p052262 cannot have are read: those after its query
#' date and on or before the as-of date of p584936. The others are left out
#' and counted by `tally()`, the changes dated before 1930, on a few
#' placeholder dates, apart from the rest, and any change without a date.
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
    p052262 = data_files("unit/p052262", "p052262_1[.]csv$"),
    p584936 = data_files("unit/p584936", "p584936_3[.]csv$")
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
    ),
    p584936 = c(
      FIRST_NME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NME = "last_name",
      RACE = "race",
      SEX = "gender",
      UNIT_FROM = "unit_from",
      UNIT_TO = "unit",
      EFFECTIVE_DATE = "dt_start"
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

#' The dates that bound the changes of p584936 that are read: the query date
#' of p052262 (`after`), the as-of date of p584936 (`as_of`), and the first
#' date that is not a placeholder (`placeholder`).
#' @export
bounds <- list(after = as.Date("2016-10-12"), as_of = as.Date("2020-06-25"),
               placeholder = as.Date("1930-01-01"))

# Columns of the table, in order.
output <- c("release", "unit_from", "unit", "dt_start", "dt_end", "first_name", "middle_initial", "last_name",
            "gender", "race", "yob", "appointed")

# The columns of the table that a release lacks, null, with their types.
absent <- list(unit_from = pl$String, dt_end = pl$Date, yob = pl$Int32, appointed = pl$Date)

# The rows of `release` from `file`, with the date columns `dates` parsed and
# the release in `release`. Stops when a date does not parse.
dated <- function(file, release, dates) {
  rows <- scan_columns(file, columns()[[release]], types())
  parsed <- lapply(dates, function(column) pl$col(column)$str$to_date(format = date_format, strict = FALSE))
  unparsed <- Map(function(column, date) (pl$col(column)$is_not_null() & date$is_null())$sum()$alias(column),
                  dates, parsed)
  n <- unlist(as.data.frame(rows$select(!!!unname(unparsed))$collect()))
  if (any(n > 0)) {
    stop(sprintf("import/unit.R: %s of %s do not parse as %s.",
                 paste(sprintf("%d values of `%s`", n[n > 0], names(n)[n > 0]), collapse = " and "),
                 release, date_format), call. = FALSE)
  }
  rows$with_columns(!!!unname(Map(function(column, date) date$alias(column), dates, parsed)),
                    pl$lit(release)$alias("release"))
}

# The changes of p584936 that are read.
read_change <- function() {
  date <- pl$col("dt_start")
  date$gt(pl$lit(bounds$after)) & date$le(pl$lit(bounds$as_of))
}

# The rows of `release` from `file`, every column of the table.
release_rows <- function(file, release) {
  rows <- if (identical(release, "p052262")) {
    dated(file, release, c("appointed", "dt_start", "dt_end"))
  } else {
    dated(file, release, "dt_start")$filter(read_change())
  }
  missing <- setdiff(names(absent), names(rows$collect_schema()))
  rows$with_columns(!!!lapply(missing, function(column) pl$lit(NA)$cast(absent[[column]])$alias(column)))$
    select(!!!output)
}

#' Read the data: one row per released window of p052262 and per change of
#' p584936 that is read, with the dates parsed. Stops when a date does not
#' parse.
#' @export
build <- function(files = path()) {
  pl$concat(release_rows(files$p052262, "p052262"), release_rows(files$p584936, "p584936"),
            how = "vertical")
}

#' Counts for `validation.md`: the rows read from the file of each release,
#' and the changes of p584936 left out: dated before 1930 (placeholder
#' dates), from 1930 to the query date of p052262, after the as-of date of
#' p584936, or without a date. A named vector, each name the release and what
#' it counts.
#' @export
tally <- function(files = path()) {
  date <- pl$col("dt_start")
  after <- pl$lit(bounds$after)
  placeholder <- pl$lit(bounds$placeholder)
  counts <- stats::setNames(list(
    pl$len(),
    date$lt(placeholder)$sum(),
    (date$ge(placeholder) & date$le(after))$sum(),
    date$gt(pl$lit(bounds$as_of))$sum(),
    date$is_null()$sum()
  ), c("rows read",
       sprintf("rows left out: dated before %s, a placeholder date", format(bounds$placeholder, "%Y")),
       sprintf("rows left out: dated from %s to %s, the query date of p052262",
               format(bounds$placeholder, "%Y"), bounds$after),
       sprintf("rows left out: dated after %s, the as-of date", bounds$as_of),
       "rows left out: without a date"))
  count <- function(release, counts) {
    n <- dated(files[[release]], release, "dt_start")$
      select(!!!unname(Map(function(x, i) x$cast(pl$Float64)$alias(paste0("n", i)), counts, seq_along(counts))))
    stats::setNames(unlist(as.data.frame(n$collect()), use.names = FALSE),
                    sprintf("%s: %s", release, names(counts)))
  }
  c(count("p052262", counts[1L]), count("p584936", counts))
}
