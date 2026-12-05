options(box.path = normalizePath(if (file.exists("proc/aid.R")) "." else ".."))
box::use(
  import/assignment, proc/aid, proc/assignment_id, polars[pl],
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

release_csv <- function(lines, path = tempfile(fileext = ".csv")) {
  header <- c(
    "AA_DATE", "UNIT", "WATCH", "BEAT", "CAR_VEHICLE_NUMER", "START_TIME",
    "END_TIME", "LAST_NME", "FIRST_NME", "MIDDLE_INITIAL", "RANK", "STAR_NO",
    "GENDER", "RACE", "YEAR_OF_BIRTH", "APPOINTMENT_DATE", "PRESENT_FOR_DUTY",
    "ABSENCE_CD", "ABSENCE_DESCR", "MODIFIED_BY_LAST", "MODIFIED_BY_FIRST",
    "MODIFIED_DATE"
  )
  writeLines(c(paste(header, collapse = ","), lines), path)
  path
}

sample_row <- function(star = "001", start = "0800", end = "1600",
                       unit = "1", first = "FIRST", duty = "True",
                       date = "01-Jan-2020", editor = "OTHER") {
  paste(date, unit, "1", "11", "5", start, end, "PERSON", first, "A", "PO",
        star, "G", "R", 1980, "2000-01-01", duty, "", "", editor, "SECOND",
        "2020-01-01", sep = ",")
}

key_sample <- function(raw) {
  aid$assign(raw$with_columns(
    pl$when(pl$col("first_name")$eq("FIRST"))$then(pl$lit("x"))$
      when(pl$col("first_name")$eq("OTHER"))$then(pl$lit("y"))$alias("uid")
  ))
}

collect_data <- function(lf) as.data.frame(lf$collect())

test_that("released payload IDs are stable and source occurrences remain traceable", {
  input <- release_csv(c(sample_row(), sample_row(), sample_row(star = "002")))
  another <- release_csv(sample_row(editor = "CHANGED"))
  shuffled <- release_csv(c(sample_row(star = "003", first = "OTHER"),
                            sample_row(star = "002"), sample_row()))
  raw <- assignment$build(c(input, another))
  columns <- c("star", "assignment_row_id", "aid", "aid_variant_count", "aid_badge_ambiguous")
  keyed <- collect_data(key_sample(raw)$select(!!!columns)$sort("star"))
  reordered <- collect_data(key_sample(assignment$build(c(another, shuffled)))$
                              select(!!!columns)$filter(pl$col("star")$ne("003"))$sort("star"))

  expect_identical(keyed, reordered)
  expect_identical(nrow(keyed), 2L)
  expect_equal(length(unique(keyed$assignment_row_id)), 2L)
  expect_identical(keyed$aid[[1]], keyed$aid[[2]])
  expect_equal(keyed$aid_variant_count, c(2, 2))
  expect_true(all(keyed$aid_badge_ambiguous))
  expect_identical(keyed$assignment_row_id[[1]],
                   "assignment-row-v1-17796818988581360385-17556311651775640493")
  expect_identical(keyed$aid[[1]], "aid-v1-9913432446961216954-8871802303181688035")

  refs <- collect_data(raw$
    select("star", "assignment_source_rows")$
    explode("assignment_source_rows", empty_as_null = FALSE)$
    unnest("assignment_source_rows")$
    sort("source_file", "source_row"))
  expect_equal(refs$source_row[refs$source_file == input], 1:3)
  expect_equal(refs$source_row[refs$source_file == another], 1L)
  expect_identical(refs$star[refs$source_file == input], c("001", "001", "002"))
  expect_identical(refs$modified_by_last[refs$source_file == another], "CHANGED")

  locations <- collect_data(key_sample(raw)$
    select("assignment_source_rows")$
    explode("assignment_source_rows", empty_as_null = FALSE)$
    unnest("assignment_source_rows")$
    sort("source_file", "source_row"))
  expect_identical(locations, refs[c("source_file", "source_row")])
})

test_that("analytical assignment IDs distinguish missing values and unresolved officers", {
  file <- release_csv(c(sample_row(star = "001", unit = ""),
                        sample_row(star = "002", unit = "null"),
                        sample_row(star = "003", start = ""),
                        sample_row(star = "004", first = "UNKNOWN")))
  keyed <- collect_data(key_sample(assignment$build(file))$
    select("star", "unit", "dt_start", "aid", "aid_variant_count", "aid_badge_ambiguous")$sort("star"))

  expect_true(is.na(keyed$unit[[1]]))
  expect_identical(keyed$unit[[2]], "null")
  expect_true(is.na(keyed$dt_start[[3]]))
  expect_equal(length(unique(keyed$aid[1:3])), 3L)
  expect_true(all(!is.na(keyed$aid[1:3])))
  expect_true(is.na(keyed$aid[[4]]))
  expect_true(is.na(keyed$aid_variant_count[[4]]))
  expect_true(is.na(keyed$aid_badge_ambiguous[[4]]))
  collision <- pl$DataFrame(payload_count = 2L)$lazy()$
    filter(assignment_id$one_payload(pl$col("payload_count")))
  expect_error(collision$collect(), "incomplete mapping")
})

test_that("event linkage checks every eligible shift and abstains from ties", {
  lines <- c(
    # Same start, different end. Repeated badge variants of the longer shift.
    sample_row(star = "001", end = "1000"),
    sample_row(star = "002", end = "1600"),
    sample_row(star = "003", end = "1600"),
    # This closer backward start has already exhausted its loose window
    # for the 13:00 test. The longer 08:00 shift is still eligible.
    sample_row(star = "004", start = "0900", end = "0930"),
    # A false-duty shift is nearer at 18:00, but true duty retains priority.
    sample_row(star = "005", start = "1700", end = "1800", duty = "False"),
    sample_row(star = "006", start = "2300", end = "0100", first = "OTHER"),
    sample_row(star = "007", start = "2100", end = "2200", first = "OTHER", duty = ""),
    sample_row(star = "008", start = "2000", end = "2000", first = "OTHER"),
    sample_row(star = "009", start = "1900", end = "", first = "OTHER"),
    sample_row(star = "010", start = "0800", end = "1000", duty = "False")
  )
  keyed <- key_sample(assignment$build(release_csv(lines)))
  shifts_path <- tempfile(fileext = ".parquet")
  keyed$sink_parquet(shifts_path)
  events_path <- tempfile(fileext = ".parquet")
  events <- pl$DataFrame(
    id = 1:15,
    uid = c(rep("x", 8), NA_character_, rep("y", 5), "x"),
    uid_status = c(rep("resolved", 8), "ambiguous", rep("resolved", 6)),
    dt = as.POSIXct(c(
      "2020-01-01 08:30:00", "2020-01-01 13:00:00", "2020-01-01 15:45:00",
      "2020-01-01 18:00:00", "2020-01-01 05:00:00", NA,
      "2020-01-01 13:00:00", "2020-01-01 07:00:00", "2020-01-01 13:00:00",
      "2020-01-02 04:00:00", "2020-01-02 04:00:01", "2020-01-01 20:30:00",
      "2020-01-01 22:30:00", "2020-01-02 02:00:00", "2020-01-01 19:15:00"
    ), tz = "UTC")
  )
  events$write_parquet(events_path)
  linked <- collect_data(aid$join_asof(events_path, assignment_path = shifts_path)$sort("id"))
  badge_aid <- collect_data(keyed$select("star", "aid")$sort("star"))$aid

  expect_identical(linked$id, 1:15)
  expect_identical(linked$uid_status[[9]], "ambiguous")
  expect_identical(linked$aid_match_status, c(
    "ambiguous_assignment", "matched_strict", "matched_strict", "matched_loose",
    "no_eligible_assignment", "missing_event_time", "matched_strict", "ambiguous_assignment",
    "unresolved_uid", "matched_loose", "no_eligible_assignment", "no_eligible_assignment",
    "matched_strict", "matched_strict", "matched_loose"
  ))
  expect_equal(linked$aid_candidate_count, c(2, 1, 1, 1, 0, 0, 1, 2, 0, 1, 0, 0, 1, 1, 1))
  expect_identical(linked$strict, c(NA, TRUE, TRUE, FALSE, NA, NA, TRUE, NA,
                                   NA, FALSE, NA, NA, TRUE, TRUE, FALSE))
  expect_identical(linked$aid, badge_aid[c(NA, 2, 2, 2, NA, NA, 2, NA, NA, 6, NA, NA, 6, 6, 5)])

  reversed <- key_sample(assignment$build(release_csv(rev(lines))))
  reversed$sink_parquet(shifts_path)
  events$sort("id", descending = TRUE)$write_parquet(events_path)
  expect_identical(collect_data(aid$join_asof(events_path, assignment_path = shifts_path)$sort("id")), linked)
})
