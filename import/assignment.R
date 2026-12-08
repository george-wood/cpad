'.__module__.'

box::use(
  polars[pl],
  proc/assignment_id[row_label, with_id],
  proc/utility[scan_aliased, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p602033 = data_files("assignment/p602033")
  )
}

#' Define the schema
get_schema <- function() {
  list(
    AA_DATE = pl$String,
    UNIT = pl$String,
    WATCH = pl$String,
    BEAT = pl$String,
    CAR_VEHICLE_NUMER = pl$String,
    START_TIME = pl$String,
    END_TIME = pl$String,
    LAST_NME = pl$String,
    FIRST_NME = pl$String,
    MIDDLE_INITIAL = pl$String,
    RANK = pl$String,
    STAR_NO = pl$String,
    GENDER = pl$String,
    RACE = pl$String,
    YEAR_OF_BIRTH = pl$Int32,
    APPOINTMENT_DATE = pl$String,
    PRESENT_FOR_DUTY = pl$String,
    ABSENCE_CD = pl$String,
    ABSENCE_DESCR = pl$String,
    MODIFIED_BY_LAST = pl$String,
    MODIFIED_BY_FIRST = pl$String,
    MODIFIED_DATE = pl$String
  )
}

#' Alias for column names
alias <- function() {
  list(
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
}

#' Scan the assignment release and preserve each normalized payload once.
#' Grouping uses the payload values. Records that differ only in the modifier
#' fields share a row, and `assignment_source_rows` lists every occurrence.
#' Source row numbers are one-based CSV records, excluding the header.
#' @export
build <- function(source = path()$p602033, chunk_size = 1e6) {
  aliases <- alias()
  schema <- get_schema()
  released <- lapply(as.character(source), function(file) {
    scan_aliased(file, schema, aliases, row_index_name = "source_row",
                 row_index_offset = 1L)$
      with_columns(pl$lit(file)$alias("source_file"))
  })
  modifier_cols <- c("modified_by_last", "modified_by_first", "modified_date")
  payload_cols <- setdiff(unlist(aliases, use.names = FALSE), modifier_cols)
  source_row <- pl$struct("source_file", "source_row", !!!modifier_cols)

  distinct <- pl$concat(!!!released)$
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
    )$
    group_by(!!!payload_cols)$
    agg(source_row$sort_by("source_file", "source_row")$alias("assignment_source_rows"))

  rows <- with_id(distinct, "assignment_row_id", row_label, payload_cols,
                  chunk_size = chunk_size)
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
    select("assignment_row_id", !!!payload_cols, "assignment_source_rows")$
    with_columns(
      pl$col("date")$sub(pl$col("appointed"))$dt$total_days()$alias("tenure")
    )
}
