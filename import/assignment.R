'.__module__.'

box::use(
  polars[pl],
  proc/assignment_id[row_label, with_id],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p602033 = data_files("assignment/p602033")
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
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(yob = pl$Int32)
}

#' The payload of `assignment_row_id`, in the order of its canonical string:
#' every normalized released column except the modifier fields. It is fixed
#' here, apart from the column table, so that reordering the table cannot
#' change an ID.
#' @export
payload <- c(
  "date", "unit", "watch", "beat", "vehicle", "dt_start", "dt_end", "last_name", "first_name",
  "middle_initial", "rank", "star", "gender", "race", "yob", "appointed", "present_for_duty",
  "absence_code", "absence_description"
)

# The modifier fields, which each occurrence keeps in `assignment_source_rows`.
modifiers <- c("modified_by_last", "modified_by_first", "modified_date")

#' The normalized released records of `files`, with the CSV path
#' (`source_file`), the one-based record number excluding the header
#' (`source_row`) and the modifier fields of each.
#' @export
records <- function(files = path()) {
  table <- columns()$p602033
  released <- lapply(as.character(files$p602033), function(file) {
    scan_columns(file, table, types(), row_index_name = "source_row",
                 row_index_offset = 1L)$
      with_columns(pl$lit(file)$alias("source_file"))
  })
  pl$concat(!!!released)$
    with_columns(
      pl$
        col("appointed")$
        str$to_date(format = "%Y-%m-%d", strict = FALSE),
      pl$
        concat_str(pl$col("dt_start")$str$zfill(4), pl$col("date"))$
        str$to_datetime(format = "%H%M%d-%b-%Y", strict = FALSE),
      pl$
        concat_str(pl$col("dt_end")$str$zfill(4), pl$col("date"))$
        str$to_datetime(format = "%H%M%d-%b-%Y", strict = FALSE),
      pl$
        col("date")$
        str$to_date(format = "%d-%b-%Y", strict = FALSE),
      pl$
        col("present_for_duty")$
        str$contains("True"),
      pl$
        col("beat")$
        str$replace_all(pattern = " |[[:punct:]]", value = ""),
      pl$
        col("vehicle")$
        str$strip_chars()
    )$
    with_columns(
      pl$
        when(
          pl$col("dt_end")$lt(pl$col("dt_start"))
        )$
        then(
          pl$col("dt_end")$dt$offset_by("1d")
        )$
        otherwise(
          pl$col("dt_end")
        )
    )
}

#' Scan the assignment release and preserve each normalized payload once.
#' Grouping uses the payload values. Records that differ only in the modifier
#' fields share a row, and `assignment_source_rows` lists every occurrence.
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
  # A release without records writes no folder.
  if (!length(years)) years <- list(records(files))
  source_row <- pl$struct("source_file", "source_row", !!!modifiers)
  rows <- pl$concat(!!!lapply(years, function(year) {
    distinct <- year$
      group_by(!!!payload)$
      agg(source_row$sort_by("source_file", "source_row")$alias("assignment_source_rows"))
    with_id(distinct, "assignment_row_id", row_label, payload, chunk_size = chunk_size)
  }))
  # Each row is one distinct payload, so two payloads share an ID exactly when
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
    select("assignment_row_id", !!!payload, "assignment_source_rows")$
    with_columns(
      pl$col("date")$sub(pl$col("appointed"))$dt$total_days()$alias("tenure")
    )
}
