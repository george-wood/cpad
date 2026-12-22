'.__module__.'

#' Arrests, one row per arrest, officer and role, from three releases.
#'
#' p701162 lists the arrests dated 2012-01-01 to 2021-10-26 with the
#' officer's names, race and gender, the RD number and the arrestee's race,
#' age, gender, statute and charge type. p708085 lists the same arrests with
#' each officer's appointment date and birth year, and its rows are joined to
#' those of p701162 on the CB number, time, role and the officer's first and
#' last names. A p701162 row without such a p708085 row keeps a null
#' appointment date and birth year. Each packet's rows that are identical
#' after its parsing are merged before the join.
#'
#' p254353 (FOIA response P254353-120926) lists the arrests dated 2021-01-01
#' to 2026-11-27 in 16 CSVs, one per workbook
#' (raw/arrest/p254353/export/README.md), with the address, the officer's
#' names, appointment date, gender, race, birth year, star, title (`rank`) and
#' beat (`beat_assignment`, the officer's assigned beat, as in the assignment
#' records), and no RD number, arrestee or charge. The releases overlap in
#' 2021, and p701162 and p708085 supply every arrest through `boundary`,
#' their last arrest time. The p254353 rows dated on or before it are left
#' out, and the build stops if a p701162 row is dated after it.
#'
#' p254353 writes every value as text and a missing value as `null`
#' (`null_text`), which is null. It writes `REDACTED` (`redaction`) in place
#' of the first name, middle initial, last name, appointment date and star of
#' some officers. The names keep it: it is a placeholder name
#' (`proc/officer.R`), so such an officer has no UID. The appointment date and
#' star are null. The build stops on a datetime or appointment date that does
#' not parse. The other values are as released: the race codes and titles as
#' p254365 words them, and the beat with its leading zeros.
#'
#' The columns that a release lacks are null on its rows: the star, rank,
#' beat and address on the rows of p701162 and p708085, and the RD number,
#' the arrestee's columns and the charges on the rows of p254353.

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files, event_rows, parse_first]
)

#' Path to data
#' @export
path <- function() {
  list(
    p701162 = data_files("arrest/p701162"),
    p708085 = data_files("arrest/p708085"),
    p254353 = data_files("arrest/p254353", "^p254353_[0-9]{4}(_[0-9]{2})?[.]csv$")
  )
}

#' Raw columns of each packet, with the names they take
#' @export
columns <- function() {
  list(
    p701162 = c(
      `PO FIRST NAME`    = "first_name",
      `PO MIDDLE NAME`   = "middle_initial",
      `PO LAST NAME`     = "last_name",
      `PO RACE`          = "race",
      `PO GENDER`        = "gender",
      `ROLE`             = "role",
      `CB`               = "arrest_id",
      `RD`               = "rd",
      `ARREST DATE/TIME` = "dt",
      `ARRESTEE RACE`    = "civilian_race",
      `ARRESTEE AGE`     = "civilian_age",
      `ARRESTEE GENDER`  = "civilian_gender",
      `STATUTE`          = "statute",
      `CHARGE TYPE`      = "charge_type"
    ),
    p708085 = c(
      `CB NO`            = "arrest_id",
      `DATETIME`         = "dt",
      `EMPLOYEE ROLE`    = "role",
      `FIRST NAME`       = "first_name",
      `LAST NAME`        = "last_name",
      `APPOINTED DATE`   = "appointed",
      `YOB`              = "yob"
    ),
    p254353 = c(
      `CB No`                  = "arrest_id",
      `Date Time`              = "dt",
      `Address`                = "address",
      `Employee Role`          = "role",
      `Officer First Name`     = "first_name",
      `Officer Middle Initial` = "middle_initial",
      `Officer Last Name`      = "last_name",
      `Appointed Date`         = "appointed",
      `Officer Sex`            = "gender",
      `Officer Race`           = "race",
      `Officer Birth Year`     = "yob",
      `Star No`                = "star",
      `Title`                  = "rank",
      `Officer Beat`           = "beat_assignment"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(civilian_age = pl$Float64, yob = pl$Int32)
}

#' The last arrest time of p701162 and p708085, which supply every arrest
#' dated on or before it. p254353 supplies the arrests dated after it.
#' @export
boundary <- as.POSIXct("2021-10-26 23:55:00", tz = "UTC")

#' The text that p254353 writes for a missing value, which is null.
#' @export
null_text <- "null"

#' The token that p254353 writes in place of a withheld value, and the
#' columns in which it is null. The first name, middle initial and last name
#' keep it, as the placeholder name of `proc/officer.R`.
#' @export
redaction <- list(token = "REDACTED", columns = c("appointed", "star"),
                  names = c("first_name", "middle_initial", "last_name"))

# The formats of p254353's datetime, as p708085 writes it, and appointment
# date.
formats <- list(dt = "%d-%b-%Y %H:%M", appointed = "%d-%b-%Y")

# Columns of the stage, in order: those of p701162 joined with p708085, then
# those that only p254353 has.
output <- c("first_name", "middle_initial", "last_name", "race", "gender", "role", "arrest_id", "rd", "dt",
            "civilian_race", "civilian_age", "civilian_gender", "statute", "charge_type", "appointed", "yob",
            "star", "rank", "beat_assignment", "address")

# The columns that a release lacks, null on its rows, with their types.
absent <- list(
  earlier = list(star = pl$String, rank = pl$String, beat_assignment = pl$String, address = pl$String),
  p254353 = list(rd = pl$String, civilian_race = pl$String, civilian_age = pl$Float64,
                 civilian_gender = pl$String, statute = pl$String, charge_type = pl$String)
)

# `boundary` as a time without a time zone, as `dt` is stored.
boundary_time <- function() pl$lit(boundary)$dt$replace_time_zone(NULL)

# Whether a p254353 row is dated after `boundary`, which p254353 supplies,
# or has no date, which `event_rows()` drops.
supplied <- function() pl$col("dt")$gt(boundary_time()) | pl$col("dt")$is_null()

# `rows` with the null columns of `absent[[side]]`.
with_absent <- function(rows, side) {
  rows$with_columns(!!!unname(Map(function(type, name) pl$lit(NA)$cast(type)$alias(name), absent[[side]],
                                  names(absent[[side]]))))
}

# Scan an earlier packet with schema, drop the CB number `J`, and parse the
# time.
parsed <- function(x, columns) {
  scan_columns(x, columns, types())$
    filter(
      pl$col("arrest_id")$ne("J")
    )$
    with_columns(
      parse_first("dt", c("%d-%b-%Y %H:%M", "%Y-%m-%d %H:%M:%S"), "datetime")
    )
}

#' Scan csv with schema, wrangle, and keep each row once
query <- function(x, columns) {
  parsed(x, columns)$unique()
}

# The rows of p701162 joined with p708085, as the stage writes them.
earlier <- function(files) {
  tables <- columns()
  rows <- query(files$p701162, tables$p701162)$
    join(
      other = query(files$p708085, tables$p708085),
      on = c(
        "arrest_id",
        "dt",
        "role",
        "last_name",
        "first_name"
      ),
      how = "left"
    )$
    with_columns(
      pl$
        col("appointed")$
        str$strptime(
          pl$Date,
          format = "%Y-%m-%d",
          strict = FALSE
        )
    )
  with_absent(rows, "earlier")$select(!!!output)
}

# Stops when a p701162 row in `files` is dated after `boundary`: p254353
# supplies the arrests after it.
check_boundary <- function(files) {
  n <- as.data.frame(parsed(files, columns()$p701162)$
    select(pl$col("dt")$gt(boundary_time())$sum()$alias("n"))$collect())$n
  if (n > 0) {
    stop(sprintf(paste("import/arrest.R: %s rows of p701162 are dated after %s, the last arrest time of the",
                       "earlier releases, from which p254353 supplies the arrests (`boundary`)."),
                 format(n, big.mark = ","), format(boundary, "%Y-%m-%d %H:%M")), call. = FALSE)
  }
  invisible(TRUE)
}

# Whether a p254353 row, as released, names a redacted officer: the
# redaction token in any of its names, appointment date or star.
redacted <- function() {
  pl$any_horizontal(!!!lapply(c(redaction$names, redaction$columns), function(name) {
    pl$col(name)$eq(redaction$token)
  }))$fill_null(FALSE)
}

# The rows of p254353 in `files`, every value as released but `null_text`,
# which is null, with the datetime parsed. Stops when a datetime, or an
# appointment date other than the redaction token, does not parse.
released <- function(files) {
  rows <- scan_columns(as.character(files), columns()$p254353, types(), null_values = null_text)
  date <- pl$col("appointed")
  dates <- list(
    dt = pl$col("dt")$str$to_datetime(format = formats$dt, strict = FALSE),
    appointed = pl$when(date$eq(redaction$token))$then(pl$lit(NA_character_))$otherwise(date)$
      str$to_date(format = formats$appointed, strict = FALSE)
  )
  text <- list(dt = pl$col("dt"), appointed = pl$when(date$ne(redaction$token))$then(date))
  unparsed <- Map(function(x, value, name) (value$is_not_null() & x$is_null())$sum()$alias(name), dates, text,
                  names(dates))
  n <- unlist(as.data.frame(rows$select(!!!unname(unparsed))$collect()))
  if (any(n > 0)) {
    stop(sprintf("import/arrest.R: %s of p254353 do not parse as %s.",
                 paste(sprintf("%d values of `%s`", n[n > 0], names(n)[n > 0]), collapse = " and "),
                 paste(unlist(formats[names(n)[n > 0]]), collapse = " and ")), call. = FALSE)
  }
  rows$with_columns(dates$dt$alias("dt"))
}

# The rows of p254353 in `files` that the stage keeps, those dated after
# `boundary`, as it writes them: the redaction token null in the columns of
# `redaction` and the appointment date parsed.
later <- function(files) {
  rows <- released(files)$
    filter(supplied())$
    with_columns(!!!lapply(redaction$columns, function(name) {
      pl$when(pl$col(name)$eq(redaction$token))$then(pl$lit(NA_character_))$otherwise(pl$col(name))$alias(name)
    }))$
    with_columns(pl$col("appointed")$str$to_date(format = formats$appointed, strict = FALSE))
  with_absent(rows, "p254353")$select(!!!output)
}

#' Execute read, bind, filter and write dataset: the rows of p701162 joined
#' with p708085, and the rows of p254353 dated after `boundary`. A release
#' without files adds no row. Stops when a p701162 row is dated after
#' `boundary`, or a p254353 datetime or appointment date does not parse.
#' @export
build <- function(files = path()) {
  check_boundary(files$p701162)
  rows <- earlier(files)
  if (length(files$p254353)) rows <- pl$concat(rows, later(files$p254353), how = "vertical")
  event_rows(rows, "arrest$build()")
}

#' Counts for `validation.md`: the rows read from each release, and of
#' p254353 the rows left out because p701162 and p708085 supply their dates
#' and the rows kept that name a redacted officer. A named vector, each name
#' the release and what it counts.
#' @export
tally <- function(files = path()) {
  read <- function(release) {
    if (!length(files[[release]])) return(0)
    as.data.frame(scan_columns(files[[release]], columns()[[release]], types())$
                    select(pl$len()$cast(pl$Float64)$alias("n"))$collect())$n
  }
  later_counts <- if (length(files$p254353)) {
    unlist(as.data.frame(released(files$p254353)$select(
      pl$len()$cast(pl$Float64)$alias("read"),
      (!supplied())$cast(pl$Float64)$sum()$alias("before"),
      (supplied() & redacted())$cast(pl$Float64)$sum()$alias("redacted")
    )$collect()))
  } else {
    c(read = 0, before = 0, redacted = 0)
  }
  stats::setNames(
    c(read("p701162"), read("p708085"), later_counts[c("read", "before", "redacted")]),
    c("p701162: rows read", "p708085: rows read", "p254353: rows read",
      sprintf("p254353: rows left out: dated on or before %s, which p701162 and p708085 supply",
              format(boundary, "%Y-%m-%d %H:%M")),
      sprintf("p254353: rows kept with a redacted officer (names, appointment date and star `%s`)",
              redaction$token))
  )
}
