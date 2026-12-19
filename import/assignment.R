'.__module__.'

#' Assignment and attendance records, one row per distinct normalized released
#' record, from two releases.
#'
#' p602033 lists the records dated 2014-01-01 to 2020-12-12, and p254365 (FOIA
#' response P254365-120926) those dated 2020-01-01 to 2026-11-20, exported
#' from its 21 workbooks to 41 CSVs (raw/assignment/p254365/export/README.md).
#' The releases overlap in 2020, and p254365 supplies every record from
#' `boundary` on: the p602033 records dated on or after it are left out, as
#' are the p254365 records dated before it. A record without a date is kept.
#' The left-out p602033 records enter no stage. `replaced()` gives them to the
#' identity review (`proc/identity_review.R`), which compares them with the
#' p254365 records of the same days.
#'
#' p254365 also lists civilian members, with `Sworn` N, which are left out.
#' The build stops on a `Sworn` value other than Y or N. `Sworn` and the PTB
#' number are not kept. p254365 writes each member's current name and
#' appointment date on every record, also on records of the years before a
#' change.
#'
#' The releases write the same fields in two formats, normalized here to one:
#' the date as `01-DEC-2020` (p602033) or `2020-12-01` (p254365), the start
#' and end times as `HHMM`, without leading zeros in p602033, the duty status
#' as True and False or as Y and N, and the unit without or with leading
#' zeros, which p254365 rows lose (`005` becomes `5`, as the other sources
#' write units). As in p602033, a time, date or duty status that does not
#' parse is null. The beat loses its spaces and punctuation and the vehicle its
#' edge whitespace in both releases. The other values are as released:
#' p254365 words the titles (`rank`), the race codes and the absence
#' descriptions differently, writes the absence code `--` with the description
#' REDACTED, and writes placeholders in the beat and vehicle, such as NONE,
#' N/A and `.`, that p602033 writes rarely or never (it writes mostly DNA and
#' UNK). Its squad and team (`extension`) are kept and are null on p602033
#' records.

box::use(
  polars[pl],
  proc/assignment_id[row_label, with_id],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p602033 = data_files("assignment/p602033"),
    p254365 = data_files("assignment/p254365", "^p254365_[0-9]{4}_[0-9]+[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    p602033 = c(
      AA_DATE = "date",
      UNIT = "unit",
      WATCH = "watch",
      BEAT = "beat",
      CAR_VEHICLE_NUMER = "vehicle",
      START_TIME = "dt_start",
      END_TIME = "dt_end",
      LAST_NME = "last_name",
      FIRST_NME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      RANK = "rank",
      STAR_NO = "star",
      GENDER = "gender",
      RACE = "race",
      YEAR_OF_BIRTH = "yob",
      APPOINTMENT_DATE = "appointed",
      PRESENT_FOR_DUTY = "present_for_duty",
      ABSENCE_CD = "absence_code",
      ABSENCE_DESCR = "absence_description",
      MODIFIED_BY_LAST = "modified_by_last",
      MODIFIED_BY_FIRST = "modified_by_first",
      MODIFIED_DATE = "modified_date"
    ),
    p254365 = c(
      Date = "date",
      Unit = "unit",
      Watch = "watch",
      `Last Name` = "last_name",
      `First Name` = "first_name",
      MI = "middle_initial",
      Title = "rank",
      Star = "star",
      `Present for Duty` = "present_for_duty",
      `Absence Code` = "absence_code",
      `Absence Descr` = "absence_description",
      `Car No` = "vehicle",
      `Beat No` = "beat",
      Squad = "squad",
      Team = "team",
      `Start Time` = "dt_start",
      `End Time` = "dt_end",
      Sworn = "sworn",
      `Appointed Date` = "appointed",
      Sex = "gender",
      `Birth Year` = "yob",
      Race = "race",
      `PTB Number` = "ptb",
      `Modified By Last` = "modified_by_last",
      `Modified By First` = "modified_by_first",
      `Modified Date` = "modified_date"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(yob = pl$Int32)
}

#' The payload of `assignment_row_id`, in the order of its canonical string:
#' every normalized released column of p602033 except the modifier fields. It
#' is fixed here, apart from the column table, so that reordering the table
#' cannot change an ID.
#' @export
payload <- c(
  "date", "unit", "watch", "beat", "vehicle", "dt_start", "dt_end", "last_name", "first_name",
  "middle_initial", "rank", "star", "gender", "race", "yob", "appointed", "present_for_duty",
  "absence_code", "absence_description"
)

#' The released columns of p254365 that p602033 lacks and that are kept, in
#' the order in which they extend the canonical string of `assignment_row_id`.
#' They extend it only where one of them is non-null, so that the IDs of the
#' p602033 records, where both are null, stay as they were.
#' @export
extension <- c("squad", "team")

# The modifier fields, which each occurrence keeps in `assignment_source_rows`.
modifiers <- c("modified_by_last", "modified_by_first", "modified_date")

# The released columns that are read but not kept: p254365's `Sworn`, by
# which the civilians are left out, and its PTB number.
unkept <- c("sworn", "ptb")

#' The first date of the records that p254365 supplies. p602033 supplies the
#' records dated before it.
#' @export
boundary <- as.Date("2020-01-01")

# Each release's date format and its true duty status, as an expression of
# the released text.
formats <- list(
  p602033 = list(date = "%d-%b-%Y", duty = function(x) x$str$contains("True")),
  p254365 = list(date = "%Y-%m-%d", duty = function(x) x$eq("Y"))
)

# The columns of the normalized records, in order.
output <- c(payload, extension, "source_file", "source_row", modifiers)

# The released records of `release` in `files`, read with the CSV path
# (`source_file`) and the one-based record number excluding the header
# (`source_row`), every column as released.
scanned <- function(files, release) {
  table <- columns()[[release]]
  pl$concat(!!!lapply(as.character(files), function(file) {
    scan_columns(file, table, types(), row_index_name = "source_row", row_index_offset = 1L)$
      with_columns(pl$lit(file)$alias("source_file"))
  }))
}

# The records of `release` in `files`, normalized to the columns of
# `output`, with p254365's `Sworn` kept beside them. Every record is kept.
normalized <- function(files, release) {
  format <- formats[[release]]
  timed <- function(column) {
    pl$concat_str(pl$col(column)$str$zfill(4), pl$col("date"))$
      str$to_datetime(format = paste0("%H%M", format$date), strict = FALSE)
  }
  rows <- scanned(files, release)$
    with_columns(
      pl$col("appointed")$str$to_date(format = "%Y-%m-%d", strict = FALSE),
      timed("dt_start"),
      timed("dt_end"),
      pl$col("date")$str$to_date(format = format$date, strict = FALSE),
      format$duty(pl$col("present_for_duty")),
      pl$col("beat")$str$replace_all(pattern = " |[[:punct:]]", value = ""),
      pl$col("vehicle")$str$strip_chars()
    )$
    with_columns(
      pl$
        when(pl$col("dt_end")$lt(pl$col("dt_start")))$
        then(pl$col("dt_end")$dt$offset_by("1d"))$
        otherwise(pl$col("dt_end"))
    )
  if (identical(release, "p254365")) {
    rows <- rows$with_columns(unpadded())
  } else {
    rows <- rows$with_columns(!!!lapply(c(extension, "sworn"), function(column) {
      pl$lit(NA_character_)$alias(column)
    }))
  }
  rows$select(!!!output, "sworn")
}

#' The unit of p254365 without its leading zeros, as the other sources write
#' units: `005` becomes `5` and `610` stays. A unit of zeros keeps one.
#' @export
unpadded <- function() pl$col("unit")$str$replace(pattern = "^0+([0-9])", value = "${1}")

# Whether a record of `release` is dated on the side of `boundary` that the
# release supplies, or has no date.
supplied <- function(release) {
  date <- pl$col("date")
  side <- if (identical(release, "p602033")) date$lt(pl$lit(boundary)) else date$ge(pl$lit(boundary))
  side | date$is_null()
}

# Stops unless every `Sworn` of the p254365 records in `files` is Y or N.
check_sworn <- function(files) {
  if (!length(files)) return(invisible(TRUE))
  sworn <- pl$col("sworn")
  n <- as.data.frame(scanned(files, "p254365")$select(
    (sworn$is_null() | !sworn$is_in(pl$lit(c("Y", "N"))$implode()))$sum()$alias("n")
  )$collect())$n
  if (n > 0) {
    stop(sprintf("import/assignment.R: %s records of p254365 have a `Sworn` other than Y or N.",
                 format(n, big.mark = ",")), call. = FALSE)
  }
  invisible(TRUE)
}

#' The normalized released records of `files` that the stages keep: those of
#' p602033 dated before `boundary`, those of p254365 of sworn members dated on
#' or after it, and those without a date. Each has the CSV path
#' (`source_file`), the one-based record number excluding the header
#' (`source_row`) and the modifier fields. A release without files adds no
#' record. Stops on a p254365 `Sworn` other than Y or N.
#' @export
records <- function(files = path()) {
  check_sworn(files$p254365)
  kept <- list(
    p602033 = supplied("p602033"),
    p254365 = supplied("p254365") & pl$col("sworn")$eq("Y")
  )
  released <- names(kept)[vapply(names(kept), function(release) length(files[[release]]) > 0L, logical(1))]
  pl$concat(!!!lapply(released, function(release) {
    normalized(files[[release]], release)$filter(kept[[release]])$select(!!!output)
  }), how = "vertical")
}

#' The p602033 records of `files` dated on or after `boundary`, normalized as
#' `records()` gives them, which no stage keeps: p254365 supplies their days.
#' The identity review compares them with the p254365 records of those days.
#' @export
replaced <- function(files = path()) {
  normalized(files$p602033, "p602033")$
    filter(!supplied("p602033"))$
    select(!!!output)
}

#' Scan the assignment releases and preserve each normalized record once.
#' Grouping uses the payload and the `extension` values. Records that differ
#' only in the modifier fields share a row, and `assignment_source_rows`
#' lists every occurrence.
#' @export
build <- function(files = path(), chunk_size = 1e6) {
  # A list aggregation does not stream, so the grouping holds the records it
  # groups in memory. It therefore groups one year of `date` at a time. The
  # payload includes `date`, so the records of one payload share a year or
  # all lack a date. The records are written to a temporary folder for each
  # year, and one for the records without a date.
  dir <- tempfile("cpad-assignment-")
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)
  records(files)$sink_parquet(
    pl$PartitionBy(dir, key = pl$col("date")$dt$year()$alias("year"), include_key = FALSE)
  )
  years <- lapply(list.dirs(dir, recursive = FALSE), pl$scan_parquet, hive_partitioning = FALSE)
  # Releases without records write no folder.
  if (!length(years)) years <- list(records(files))
  source_row <- pl$struct("source_file", "source_row", !!!modifiers)
  rows <- pl$concat(!!!lapply(years, function(year) {
    distinct <- year$
      group_by(!!!payload, !!!extension)$
      agg(source_row$sort_by("source_file", "source_row")$alias("assignment_source_rows"))
    with_id(distinct, "assignment_row_id", row_label, payload, optional = extension,
            chunk_size = chunk_size)
  }))
  # Each row is one distinct record, so two records share an ID exactly when
  # there are fewer distinct IDs than rows.
  counts <- as.data.frame(rows$filter(pl$col("assignment_row_id")$is_not_null())$select(
    pl$col("assignment_row_id")$n_unique()$alias("ids"),
    pl$len()$alias("payloads")
  )$collect())
  if (counts$ids != counts$payloads) {
    stop(sprintf("`assignment_row_id` maps %s distinct payloads to %s distinct IDs.",
                 counts$payloads, counts$ids))
  }
  rows$
    select("assignment_row_id", !!!payload, !!!extension, "assignment_source_rows")$
    with_columns(
      pl$col("date")$sub(pl$col("appointed"))$dt$total_days()$alias("tenure")
    )
}

#' Counts for `validation.md`: for each release, the records read and those
#' left out because the other release supplies their dates, and for p254365
#' the records of civilian members left out and the units that lose leading
#' zeros, among the records kept. A named vector, each name the release and
#' what it counts.
#' @export
tally <- function(files = path()) {
  check_sworn(files$p254365)
  sworn <- pl$col("sworn")$eq("Y")
  day <- format(boundary)
  # The counts `counts`, expressions named by what they count, over the
  # released records of `release`, with only the date parsed.
  count <- function(release, counts) {
    labels <- paste0(release, ": ", names(counts))
    if (!length(files[[release]])) return(stats::setNames(numeric(length(counts)), labels))
    rows <- scanned(files[[release]], release)$
      with_columns(pl$col("date")$str$to_date(format = formats[[release]]$date, strict = FALSE))
    n <- rows$select(!!!unname(Map(function(x, i) x$cast(pl$Float64)$alias(paste0("n", i)), counts,
                                   seq_along(counts))))
    stats::setNames(unlist(as.data.frame(n$collect()), use.names = FALSE), labels)
  }
  c(
    count("p602033", stats::setNames(list(pl$len(), (!supplied("p602033"))$sum()), c(
      "rows read", sprintf("rows left out: dated on or after %s, which p254365 supplies", day)
    ))),
    count("p254365", stats::setNames(list(
      pl$len(),
      (!sworn)$sum(),
      (sworn & !supplied("p254365"))$sum(),
      (sworn & supplied("p254365") & pl$col("unit")$str$contains("^0[0-9]"))$sum()
    ), c(
      "rows read", "rows left out: civilian members (`Sworn` N)",
      sprintf("rows left out: dated before %s, which p602033 supplies", day),
      "units written without their leading zeros, of the rows kept"
    )))
  )
}
