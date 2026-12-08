options(box.path = normalizePath(if (file.exists("proc/aid.R")) "." else ".."))
box::use(
  import/assignment, proc/aid, proc/assignment_id, proc/spec, polars[pl],
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_true, test_that]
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

# The importer's `files`, shaped like `assignment$path()`.
released <- function(files) list(p602033 = files)

sample_row <- function(star = "001", start = "0800", end = "1600",
                       unit = "1", first = "FIRST", duty = "True",
                       date = "01-Jan-2020", editor = "OTHER", middle = "A",
                       rank = "PO") {
  paste(date, unit, "1", "11", "5", start, end, "PERSON", first, middle, rank,
        star, "G", "R", 1980, "2000-01-01", duty, "", "", editor, "SECOND",
        "2020-01-01", sep = ",")
}

# Mirror the keyed schema: uid$join adds the UID columns and drops the names.
key_sample <- function(raw) {
  first <- pl$col("first_name")
  resolved <- pl$col("uid")$is_not_null()
  aid$assign(raw$
    with_columns(
      pl$when(first$eq("FIRST"))$then(pl$lit("x"))$
        when(first$eq("OTHER"))$then(pl$lit("y"))$alias("uid")
    )$
    with_columns(
      pl$when(resolved)$then(pl$lit("resolved"))$otherwise(pl$lit("unmatched"))$
        alias("uid_status"),
      pl$when(!resolved)$then(pl$lit("no_officer_candidate"))$
        when(pl$col("middle_initial")$is_null())$then(pl$lit("missing_middle_initial"))$
        otherwise(pl$lit("officer_profile"))$alias("uid_reason")
    )$
    drop("first_name", "middle_initial", "last_name", "yob"))
}

# Sink a keyed sample and its shift-level collapse. Return both paths.
shift_sample <- function(lines) {
  keyed <- tempfile(fileext = ".parquet")
  final <- tempfile(fileext = ".parquet")
  key_sample(assignment$build(released(release_csv(lines))))$sink_parquet(keyed)
  aid$collapse(keyed)$sink_parquet(final)
  list(keyed = keyed, final = final)
}

collect_data <- function(lf) as.data.frame(lf$collect())

test_that("the canonical encoding and SHA-256 prefix match fixed vectors", {
  # Expected IDs are the first 24 hex characters of SHA-256 over the strings
  # below, computed outside R (Python hashlib and shasum -a 256).
  frame <- pl$DataFrame(
    text = c("JOSÉ", NA), day = as.Date(c("1999-12-31", NA)),
    time = as.POSIXct(c("2021-03-04 05:06:07", NA), tz = "UTC"),
    flag = c(FALSE, NA), number = c(-7L, NA)
  )$with_columns(pl$col("time")$dt$replace_time_zone(NULL))
  fields <- c("text", "day", "time", "flag", "number")
  text <- as.data.frame(frame$select(
    assignment_id$canonical(frame$schema, "CPAD test v2:", fields)$alias("text")
  ))$text
  expect_identical(text, c(
    "CPAD test v2:5:JOSÉ10:1999-12-3119:2021-03-04T05:06:075:false2:-7",
    "CPAD test v2:-:-:-:-:-:"
  ))
  ids <- collect_data(assignment_id$with_id(frame$lazy(), "id", "CPAD test v2:", fields,
                                            chunk_size = 1))$id
  expect_identical(ids, c("2bccaad7e1237c370c2bc3b6", "cea533e8607fbd14d6287c98"))

  zoned <- frame$with_columns(pl$col("time")$dt$replace_time_zone("UTC"))
  expect_error(assignment_id$canonical(zoned$schema, "x", "time"), "Cannot encode")
  expect_error(assignment_id$canonical(pl$DataFrame(x = 1.5)$schema, "x", "x"), "Cannot encode")
})

test_that("released payload IDs are stable and source occurrences remain traceable", {
  input <- release_csv(c(sample_row(), sample_row(), sample_row(star = "002")))
  another <- release_csv(sample_row(editor = "CHANGED"))
  shuffled <- release_csv(c(sample_row(star = "003", first = "OTHER"),
                            sample_row(star = "002"), sample_row()))
  raw <- assignment$build(released(c(input, another)))
  columns <- c("star", "assignment_row_id", "aid", "aid_variant_count", "aid_badge_ambiguous")
  keyed <- collect_data(key_sample(raw)$select(!!!columns)$sort("star"))
  reordered <- collect_data(
    key_sample(assignment$build(released(c(another, shuffled)), chunk_size = 1))$
      select(!!!columns)$filter(pl$col("star")$ne("003"))$sort("star")
  )

  expect_identical(keyed, reordered)
  expect_identical(nrow(keyed), 2L)
  expect_equal(length(unique(keyed$assignment_row_id)), 2L)
  expect_identical(keyed$aid[[1]], keyed$aid[[2]])
  expect_equal(keyed$aid_variant_count, c(2, 2))
  expect_true(all(keyed$aid_badge_ambiguous))

  # Fixed vectors for the first row, computed outside R from these strings.
  expect_identical(
    as.data.frame(raw$filter(pl$col("star")$eq("001"))$select(
      assignment_id$canonical(raw$collect_schema(), assignment_id$row_label,
                              setdiff(names(raw), c("assignment_row_id", "assignment_source_rows", "tenure")))
    )$collect())[[1]],
    paste0("CPAD assignment row v2:10:2020-01-011:11:12:111:519:2020-01-01T08:00:00",
           "19:2020-01-01T16:00:006:PERSON5:FIRST1:A2:PO3:0011:G1:R4:198010:2000-01-01",
           "4:true-:-:")
  )
  expect_identical(keyed$assignment_row_id[[1]], "f05c81a1797570108484f1ea")
  # "CPAD AID v2:1:x10:2020-01-0119:2020-01-01T08:00:0019:2020-01-01T16:00:00"
  # followed by "1:11:12:111:54:true-:"
  expect_identical(keyed$aid[[1]], "d7354f62565b9ace0196c60d")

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

test_that("the row ID payload is a fixed list that the column table cannot reorder", {
  # README.md (Identifier recipes) and keys.toml list these fields in this order.
  payload <- c("date", "unit", "watch", "beat", "vehicle", "dt_start", "dt_end", "last_name",
               "first_name", "middle_initial", "rank", "star", "gender", "race", "yob", "appointed",
               "present_for_duty", "absence_code", "absence_description")
  expect_identical(assignment$payload, payload)
  # Every released column is in the payload or is a modifier field, which
  # `assignment_source_rows` keeps for each occurrence.
  released_columns <- unname(assignment$columns()$p602033)
  expect_true(all(payload %in% released_columns))
  expect_identical(setdiff(released_columns, payload),
                   c("modified_by_last", "modified_by_first", "modified_date"))
  raw <- assignment$build(released(release_csv(sample_row())))
  expect_identical(names(raw$collect_schema()),
                   c("assignment_row_id", payload, "assignment_source_rows", "tenure"))
})

test_that("grouping the records one year at a time matches one grouping of them all", {
  # The years meet between the first two dates. A shift on each side crosses
  # midnight, the one of 31 December into the next year. Two records have no
  # date that parses.
  first <- release_csv(c(
    sample_row(date = "31-Dec-2019"),
    sample_row(date = "01-Jan-2020"),
    sample_row(date = "01-Jan-2020", editor = "CHANGED"),
    sample_row(date = "31-Dec-2019", star = "002"),
    sample_row(date = "31-Dec-2019", start = "2300", end = "0700"),
    sample_row(date = "not a date")
  ))
  second <- release_csv(c(
    sample_row(date = "01-Jan-2020"),
    sample_row(date = "31-Dec-2019", star = "002", editor = "CHANGED"),
    sample_row(date = "01-Jan-2020", start = "2300", end = "0700"),
    sample_row(date = "")
  ))
  files <- released(c(first, second))
  occurrence <- pl$struct("source_file", "source_row", "modified_by_last", "modified_by_first",
                          "modified_date")
  expected <- assignment$records(files)$
    group_by(!!!assignment$payload)$
    agg(occurrence$sort_by("source_file", "source_row")$alias("assignment_source_rows"))
  built <- assignment$build(files, chunk_size = 2)$
    select(!!!assignment$payload, "assignment_source_rows")
  in_order <- function(lf) collect_data(lf$sort(!!!assignment$payload, nulls_last = TRUE))

  expect_identical(in_order(built), in_order(expected))
  # Six payloads: the repeat across files, the modifier variants and the two
  # records without a date each share one.
  rows <- in_order(built)
  expect_identical(nrow(rows), 6L)
  expect_identical(vapply(rows$assignment_source_rows, nrow, 1L), c(1L, 2L, 1L, 3L, 1L, 2L))
  expect_true(is.na(rows$date[[6]]))
})

test_that("analytical assignment IDs distinguish missing values and unresolved officers", {
  file <- release_csv(c(sample_row(star = "001", unit = ""),
                        sample_row(star = "002", unit = "null"),
                        sample_row(star = "003", start = ""),
                        sample_row(star = "004", first = "UNKNOWN")))
  keyed <- collect_data(key_sample(assignment$build(released(file)))$
    select("star", "unit", "dt_start", "aid", "aid_variant_count", "aid_badge_ambiguous")$sort("star"))

  expect_true(is.na(keyed$unit[[1]]))
  expect_identical(keyed$unit[[2]], "null")
  expect_true(is.na(keyed$dt_start[[3]]))
  expect_equal(length(unique(keyed$aid[1:3])), 3L)
  expect_true(all(grepl("^[0-9a-f]{24}$", keyed$aid[1:3])))
  expect_true(is.na(keyed$aid[[4]]))
  expect_true(is.na(keyed$aid_variant_count[[4]]))
  expect_true(is.na(keyed$aid_badge_ambiguous[[4]]))

  shared <- pl$DataFrame(id = c("a", "a", "b", NA), x = c(1L, 1L, 2L, 3L))$lazy()
  expect_identical(assignment_id$assert_unique(shared, "id", "x"), shared)
  collision <- pl$DataFrame(id = c("a", "a"), x = c(1L, 2L))$lazy()
  expect_error(assignment_id$assert_unique(collision, "id", "x"), "2 distinct payloads to 1")
})

test_that("the final assignment table has one row per shift", {
  paths <- shift_sample(c(
    # Badge variants of one shift.
    sample_row(star = "001"), sample_row(star = "002"),
    # One badge, but the rank and the officer alias differ.
    sample_row(star = "003", first = "OTHER"),
    sample_row(star = "003", first = "OTHER", middle = "", rank = "SGT"),
    # A separate shift with one released variant.
    sample_row(star = "004", start = "1700", end = "1800"),
    # Unresolved officers keep their released rows.
    sample_row(star = "005", first = "UNKNOWN"), sample_row(star = "006", first = "UNKNOWN")
  ))
  keyed <- collect_data(pl$scan_parquet(paths$keyed)$sort("star", "rank"))
  final <- collect_data(pl$scan_parquet(paths$final)$sort("star", "rank", nulls_last = TRUE))
  shifts <- final[!is.na(final$aid), ]

  expect_identical(nrow(keyed), 7L)
  expect_identical(nrow(final), 5L)
  expect_false(any(c("assignment_row_id", "assignment_source_rows") %in% names(final)))
  expect_identical(names(final), setdiff(names(keyed), c("assignment_row_id", "assignment_source_rows")))
  expect_identical(anyDuplicated(shifts$aid), 0L)
  expect_true(all(grepl("^[0-9a-f]{24}$", shifts$aid)))
  expect_identical(sort(shifts$aid), sort(unique(stats::na.omit(keyed$aid))))

  expect_identical(final$star, c("003", "004", "005", "006", NA))
  expect_identical(final$rank, c(NA, "PO", "PO", "PO", "PO"))
  expect_equal(final$aid_variant_count, c(2, 1, NA, NA, 2))
  expect_identical(final$aid_badge_ambiguous, c(FALSE, FALSE, NA, NA, TRUE))
  expect_identical(final$uid_reason, c("officer_aliases", "officer_profile", "no_officer_candidate",
                                       "no_officer_candidate", "officer_profile"))
  expect_identical(final$uid, c("y", "x", NA, NA, "x"))
  expect_equal(final$tenure, rep(7305, 5))
  expect_identical(final$aid[[5]], keyed$aid[keyed$star == "001"])

  # A single-variant shift passes through unchanged.
  output <- names(final)
  passed <- keyed[keyed$star == "004", output]
  row.names(passed) <- NULL
  single <- final[final$star %in% "004", ]
  row.names(single) <- NULL
  expect_identical(single, passed)

  # Grouped and pass-through rows share the keyed column types. Collapse only
  # the multi-variant shifts to check the grouped path's types on their own.
  dtypes <- function(path) vapply(pl$scan_parquet(path)$collect_schema(), format, "")
  expected <- dtypes(paths$keyed)[output]
  expect_identical(dtypes(paths$final), expected)
  multi_keyed <- tempfile(fileext = ".parquet")
  multi_final <- tempfile(fileext = ".parquet")
  pl$scan_parquet(paths$keyed)$filter(pl$col("aid_variant_count")$gt(1L))$sink_parquet(multi_keyed)
  aid$collapse(multi_keyed)$sink_parquet(multi_final)
  expect_identical(dtypes(multi_final), expected)
  expect_identical(nrow(collect_data(pl$scan_parquet(multi_final))), 2L)
})

test_that("assignment stages write distinct files and only the shift stage is final", {
  s <- spec$get("assignment")
  paths <- vapply(spec$stages(s), function(stage) spec$stage_path(s, stage), "", USE.NAMES = FALSE)
  expect_identical(paths, c("db/stages/raw/assignment.parquet",
                            "db/stages/keyed/assignment.parquet", "db/assignment.parquet"))
})

test_that("each assignment stage has the columns of its declared sort key", {
  s <- spec$get("assignment")
  lines <- c(sample_row(star = "001"), sample_row(star = "002"), sample_row(first = "UNKNOWN"))
  raw <- assignment$build(released(release_csv(lines)))
  paths <- shift_sample(lines)
  columns <- list(
    raw = names(raw$collect_schema()),
    keyed = names(pl$scan_parquet(paths$keyed)$collect_schema()),
    shift = names(pl$scan_parquet(paths$final)$collect_schema())
  )
  for (stage in names(columns)) {
    expect_identical(setdiff(spec$sort_key(s, stage), columns[[stage]]), character())
  }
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
  paths <- shift_sample(lines)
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
  linked <- collect_data(aid$join_asof(events_path, assignment_path = paths$final)$sort("id"))
  badge_aid <- collect_data(pl$scan_parquet(paths$keyed)$select("star", "aid")$sort("star"))$aid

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

  reversed <- shift_sample(rev(lines))
  events$sort("id", descending = TRUE)$write_parquet(events_path)
  expect_identical(
    collect_data(aid$join_asof(events_path, assignment_path = reversed$final)$sort("id")),
    linked
  )
})

test_that("events of officers without an eligible shift have no assignment records", {
  paths <- shift_sample(c(
    sample_row(star = "001"),
    # The other officer's shifts are all ineligible: no duty status, no
    # positive duration and no end.
    sample_row(star = "002", first = "OTHER", duty = ""),
    sample_row(star = "003", first = "OTHER", start = "1200", end = "1200"),
    sample_row(star = "004", first = "OTHER", start = "1300", end = "")
  ))
  events_path <- tempfile(fileext = ".parquet")
  pl$DataFrame(
    id = 1:6,
    uid = c("x", "x", "y", "z", NA, "z"),
    dt = as.POSIXct(c(
      "2020-01-01 10:00:00", "2020-03-01 10:00:00", "2020-01-01 12:00:00",
      "2020-01-01 10:00:00", "2020-01-01 10:00:00", NA
    ), tz = "UTC")
  )$write_parquet(events_path)
  linked <- collect_data(aid$join_asof(events_path, assignment_path = paths$final)$sort("id"))

  # An officer with an eligible shift on another date has no shift near the
  # event. Officers with only ineligible shifts, or none, have no records.
  expect_identical(linked$aid_match_status, unname(aid$match_statuses[c(
    "strict", "no_shift", "no_records", "no_records", "no_uid", "no_time"
  )]))
  expect_equal(linked$aid_candidate_count, c(1, 0, 0, 0, 0, 0))
  expect_identical(is.na(linked$aid), c(FALSE, TRUE, TRUE, TRUE, TRUE, TRUE))
  expect_identical(names(linked), c("id", "uid", "dt", "aid", "aid_candidate_count", "strict",
                                    "aid_match_status"))
})

test_that("tied events list their best-ranked candidate shifts, each pair once", {
  paths <- shift_sample(c(
    # 1 Jan: two shifts with the same start and end in different units.
    sample_row(star = "001", unit = "1", date = "01-Jan-2020"),
    sample_row(star = "002", unit = "2", date = "01-Jan-2020"),
    # 2 Jan: two overlapping shifts.
    sample_row(star = "003", unit = "1", start = "0800", end = "1600", date = "02-Jan-2020"),
    sample_row(star = "004", unit = "2", start = "1000", end = "1800", date = "02-Jan-2020"),
    # 3 Jan: one interval twice, but only one shift is present for duty.
    sample_row(star = "005", unit = "1", date = "03-Jan-2020"),
    sample_row(star = "006", unit = "2", date = "03-Jan-2020", duty = "False"),
    # 4 Jan: three units with one interval.
    sample_row(star = "007", unit = "1", date = "04-Jan-2020"),
    sample_row(star = "008", unit = "2", date = "04-Jan-2020"),
    sample_row(star = "009", unit = "3", date = "04-Jan-2020"),
    # 5 Jan: a gap between two shifts.
    sample_row(star = "010", unit = "1", start = "0600", end = "1000", date = "05-Jan-2020"),
    sample_row(star = "011", unit = "2", start = "1200", end = "1600", date = "05-Jan-2020")
  ))
  times <- as.POSIXct(c(
    # Inside both identical shifts, inside both overlapping shifts, and inside
    # only the later of them.
    "2020-01-01 12:00:00", "2020-01-02 12:00:00", "2020-01-02 17:00:00",
    # The duty class breaks the tie. A three-way tie. One hour after one shift
    # ends and one hour before the next starts.
    "2020-01-03 12:00:00", "2020-01-04 12:00:00", "2020-01-05 11:00:00"
  ), tz = "UTC")
  first <- tempfile(fileext = ".parquet")
  second <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(first, second)))
  pl$DataFrame(id = 1:6, uid = "x", dt = times)$write_parquet(first)
  # Another event source with two of the tied pairs, one of them twice, and a
  # pair of an unresolved officer.
  pl$DataFrame(id = 1:4, uid = c("x", "x", "x", NA), dt = times[c(1, 5, 5, 1)])$write_parquet(second)

  linked <- collect_data(aid$join_asof(first, assignment_path = paths$final)$sort("id"))
  expect_identical(linked$aid_match_status, c(
    "ambiguous_assignment", "ambiguous_assignment", "matched_strict", "matched_strict",
    "ambiguous_assignment", "ambiguous_assignment"
  ))
  expect_equal(linked$aid_candidate_count, c(2, 2, 1, 1, 3, 2))

  ties <- aid$ties(c(first, second), assignment_path = paths$final)
  expect_identical(names(ties$collect_schema()), c("uid", "dt", "aid"))
  tied <- collect_data(ties$sort("uid", "dt", "aid"))
  badge_aid <- stats::setNames(collect_data(pl$scan_parquet(paths$keyed)$select("star", "aid"))$aid,
                               collect_data(pl$scan_parquet(paths$keyed)$select("star"))$star)
  expected <- data.frame(
    dt = times[c(1, 1, 2, 2, 5, 5, 5, 6, 6)],
    aid = unname(badge_aid[c("001", "002", "003", "004", "007", "008", "009", "010", "011")])
  )
  expected <- expected[order(expected$dt, expected$aid), ]
  expect_identical(nrow(tied), 9L)
  expect_identical(anyDuplicated(tied), 0L)
  expect_true(all(tied$uid == "x"))
  expect_equal(as.numeric(tied$dt), as.numeric(expected$dt))
  expect_identical(tied$aid, expected$aid)
  # Each tied event has as many candidates as its `aid_candidate_count`.
  per_pair <- table(as.numeric(tied$dt))
  ambiguous <- linked[linked$aid_match_status == "ambiguous_assignment", ]
  expect_equal(as.vector(per_pair[as.character(as.numeric(ambiguous$dt))]), ambiguous$aid_candidate_count)
  # One source alone gives the same candidates for its pairs.
  alone <- collect_data(aid$ties(second, assignment_path = paths$final)$sort("uid", "dt", "aid"))
  expect_identical(alone$aid, expected$aid[as.numeric(expected$dt) %in% as.numeric(times[c(1, 5)])])
})
