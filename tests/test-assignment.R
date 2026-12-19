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

# A CSV of p254365's layout with the records `lines`.
new_csv <- function(lines, path = tempfile(fileext = ".csv")) {
  header <- c(
    "Date", "Unit", "Watch", "Last Name", "First Name", "MI", "Title", "Star", "Present for Duty",
    "Absence Code", "Absence Descr", "Car No", "Beat No", "Squad", "Team", "Start Time", "End Time",
    "Sworn", "Appointed Date", "Sex", "Birth Year", "Race", "PTB Number", "Modified By Last",
    "Modified By First", "Modified Date"
  )
  writeLines(c(paste(header, collapse = ","), lines), path)
  path
}

# The importer's `files`, shaped like `assignment$path()`: p602033 files and
# p254365 files, none by default.
released <- function(files, new = character()) list(p602033 = files, p254365 = new)

sample_row <- function(star = "001", start = "0800", end = "1600",
                       unit = "1", first = "FIRST", duty = "True",
                       date = "01-Jan-2019", editor = "OTHER", middle = "A",
                       rank = "PO") {
  paste(date, unit, "1", "11", "5", start, end, "PERSON", first, middle, rank,
        star, "G", "R", 1980, "2000-01-01", duty, "", "", editor, "SECOND",
        "2020-01-01", sep = ",")
}

# A record of p254365's layout. By default it is the record of `sample_row()`
# dated 2020-01-01, in that layout.
new_row <- function(date = "2020-01-01", unit = "001", star = "1", first = "FIRST", middle = "A",
                    duty = "Y", absence = "", description = "", vehicle = "5", beat = "11", squad = "",
                    team = "", start = "0800", end = "1600", sworn = "Y", appointed = "2000-01-01",
                    editor = "OTHER") {
  paste(date, unit, "1", "PERSON", first, middle, "PO", star, duty, absence, description, vehicle, beat,
        squad, team, start, end, sworn, appointed, "G", 1980, "R", 12345678, editor, "SECOND",
        "2021-01-01 10:00", sep = ",")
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
      assignment_id$canonical(raw$collect_schema(), assignment_id$row_label, assignment$payload,
                              assignment$extension)
    )$collect())[[1]],
    paste0("CPAD assignment row v2:10:2019-01-011:11:12:111:519:2019-01-01T08:00:00",
           "19:2019-01-01T16:00:006:PERSON5:FIRST1:A2:PO3:0011:G1:R4:198010:2000-01-01",
           "4:true-:-:")
  )
  expect_identical(keyed$assignment_row_id[[1]], "19fe95256f55e20704ea828e")
  # "CPAD AID v2:1:x10:2019-01-0119:2019-01-01T08:00:0019:2019-01-01T16:00:00"
  # followed by "1:11:12:111:54:true-:"
  expect_identical(keyed$aid[[1]], "3177536b8191f865b6ac7def")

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
  # The squad and team of p254365 extend it where one is non-null.
  expect_identical(assignment$extension, c("squad", "team"))
  # Every released column of p602033 is in the payload or is a modifier
  # field, which `assignment_source_rows` keeps for each occurrence. Those of
  # p254365 are also in the extension, or its `Sworn` and PTB number, which
  # are not kept.
  modifiers <- c("modified_by_last", "modified_by_first", "modified_date")
  released_columns <- unname(assignment$columns()$p602033)
  expect_true(all(payload %in% released_columns))
  expect_identical(setdiff(released_columns, payload), modifiers)
  new_columns <- unname(assignment$columns()$p254365)
  expect_true(all(c(payload, assignment$extension) %in% new_columns))
  expect_identical(sort(setdiff(new_columns, c(payload, assignment$extension))),
                   sort(c(modifiers, "sworn", "ptb")))
  raw <- assignment$build(released(release_csv(sample_row()), new_csv(new_row())))
  expect_identical(names(raw$collect_schema()),
                   c("assignment_row_id", payload, "squad", "team", "assignment_source_rows", "tenure"))
})

test_that("the p254365 layout parses to the columns and types of p602033", {
  # Header-only files of both layouts give no row and the stage's columns.
  empty <- assignment$build(released(release_csv(character()), new_csv(character())))
  expect_identical(nrow(collect_data(empty)), 0L)
  expect_identical(names(empty$collect_schema()),
                   c("assignment_row_id", assignment$payload, assignment$extension, "assignment_source_rows",
                     "tenure"))

  # The README's example record, released in each layout on its side of the
  # boundary, is parsed alike: the p602033 record of 2019-12-31 and the
  # p254365 record of 2020-01-01 differ only in their date.
  old <- release_csv(sample_row(date = "31-Dec-2019"))
  new <- new_csv(c(
    new_row(star = "001"),
    # An overnight shift, a day off with the redacted absence code, the
    # placeholders of the beat and the vehicle, a blank middle initial, a
    # squad and a team, and no appointment date.
    new_row(star = "002", start = "2300", end = "0700", duty = "N", absence = "--", description = "REDACTED",
            vehicle = "N/A", beat = "N/A", middle = " ", squad = "TEAM A", team = "A1", appointed = ""),
    new_row(star = "003", vehicle = " ", beat = ".", unit = "610", start = "", end = "")
  ))
  raw <- assignment$build(released(old, new))
  schema <- raw$collect_schema()
  reference <- assignment$build(released(old))$collect_schema()
  expect_identical(vapply(schema, format, ""), vapply(reference, format, ""))
  rows <- collect_data(raw$sort("date", "star")$with_columns(
    pl$col(c("dt_start", "dt_end"))$dt$strftime("%Y-%m-%d %H:%M")
  ))
  expect_equal(rows$date, as.Date(c("2019-12-31", "2020-01-01", "2020-01-01", "2020-01-01")))
  expect_identical(rows$unit, c("1", "1", "1", "610"))
  expect_identical(rows$dt_start, c("2019-12-31 08:00", "2020-01-01 08:00", "2020-01-01 23:00", NA))
  expect_identical(rows$dt_end, c("2019-12-31 16:00", "2020-01-01 16:00", "2020-01-02 07:00", NA))
  expect_identical(rows$present_for_duty, c(TRUE, TRUE, FALSE, TRUE))
  expect_identical(rows$absence_code, c(NA, NA, "--", NA))
  expect_identical(rows$absence_description, c(NA, NA, "REDACTED", NA))
  # The beat loses its spaces and punctuation and the vehicle its edge
  # whitespace, as in p602033. The placeholders are not mapped.
  expect_identical(rows$beat, c("11", "11", "NA", ""))
  expect_identical(rows$vehicle, c("5", "5", "N/A", ""))
  expect_identical(rows$middle_initial, c("A", "A", " ", "A"))
  expect_equal(rows$appointed, as.Date(c("2000-01-01", "2000-01-01", NA, "2000-01-01")))
  expect_identical(rows$yob, rep(1980L, 4))
  expect_identical(rows$squad, c(NA, NA, "TEAM A", NA))
  expect_identical(rows$team, c(NA, NA, "A1", NA))
  expect_false(any(c("sworn", "ptb") %in% names(rows)))

  # The p254365 record without a squad or team has the README's canonical
  # string and ID (Identifier recipes), as its p602033 twin would on that
  # date. A squad or team extends the string.
  text <- function(frame) {
    as.data.frame(frame$select(assignment_id$canonical(frame$collect_schema(), assignment_id$row_label,
                                                       assignment$payload, assignment$extension))$collect())[[1]]
  }
  example <- paste0("CPAD assignment row v2:10:2020-01-011:11:12:111:519:2020-01-01T08:00:00",
                    "19:2020-01-01T16:00:006:PERSON5:FIRST1:A2:PO3:0011:G1:R4:198010:2000-01-01",
                    "4:true-:-:")
  readme <- raw$filter(pl$col("star")$eq("001") & pl$col("date")$eq(as.Date("2020-01-01")))
  expect_identical(text(readme), example)
  expect_identical(collect_data(readme)$assignment_row_id, "f05c81a1797570108484f1ea")
  base <- readme$select(!!!assignment$payload)
  frame <- pl$concat(
    base$with_columns(pl$lit("TEAM A")$alias("squad"), pl$lit(NA_character_)$alias("team")),
    base$with_columns(pl$lit(NA_character_)$alias("squad"), pl$lit("A1")$alias("team"))
  )
  expect_identical(text(frame), paste0(example, c("6:TEAM A-:", "-:2:A1")))
  ids <- collect_data(assignment_id$with_id(frame, "id", assignment_id$row_label, assignment$payload,
                                            optional = assignment$extension))$id
  expect_identical(ids, c("f3348c66fdac7624f02a471e", "e967d1cc396a7e92736e9cf7"))
})

test_that("p254365 supplies the records from 2020-01-01 and p602033 those before it", {
  old <- release_csv(c(
    sample_row(date = "31-Dec-2019", start = "2300", end = "0700"),
    sample_row(date = "01-Jan-2020"),
    sample_row(date = "12-Dec-2020", star = "002"),
    sample_row(date = "")
  ))
  new <- new_csv(c(new_row(date = "2019-12-31"), new_row(date = "2020-01-01"), new_row(date = "2026-11-20")))
  files <- released(old, new)
  rows <- collect_data(assignment$records(files)$sort("date", nulls_last = TRUE))
  # The p602033 record of 2019-12-31, its shift into 2020 included, and the
  # one without a date are kept. None of p254365 before 2020 is.
  expect_identical(rows$source_file, c(old, new, new, old))
  expect_equal(rows$source_row, c(1L, 2L, 3L, 4L))
  expect_equal(rows$date, as.Date(c("2019-12-31", "2020-01-01", "2026-11-20", NA)))
  # The p602033 records that p254365 replaces are the review's.
  replaced <- collect_data(assignment$replaced(files)$sort("source_row"))
  expect_equal(replaced$source_row, c(2L, 3L))
  expect_identical(names(replaced), names(rows))
  expect_equal(replaced$date, as.Date(c("2020-01-01", "2020-12-12")))
  expect_equal(unname(assignment$tally(files)), c(4, 2, 3, 0, 1, 2))
  expect_identical(names(assignment$tally(files)), c(
    "p602033: rows read", "p602033: rows left out: dated on or after 2020-01-01, which p254365 supplies",
    "p254365: rows read", "p254365: rows left out: civilian members (`Sworn` N)",
    "p254365: rows left out: dated before 2020-01-01, which p602033 supplies",
    "p254365: units written without their leading zeros, of the rows kept"
  ))
  # The boundary leaves the IDs of the p602033 records it keeps as they were
  # built without p254365.
  ids <- function(files) {
    collect_data(assignment$build(files)$filter(pl$col("date")$lt(as.Date("2020-01-01")))$
                   select("assignment_row_id", "assignment_source_rows")$sort("assignment_row_id"))
  }
  alone <- release_csv(c(sample_row(date = "31-Dec-2019", start = "2300", end = "0700")))
  expect_identical(ids(files)$assignment_row_id, ids(released(alone))$assignment_row_id)
  expect_identical(nrow(ids(files)), 1L)
  expect_identical(spec$get("assignment")$tally, TRUE)
})

test_that("civilian members of p254365 are left out and counted", {
  new <- new_csv(c(new_row(star = "1"), new_row(star = "2", sworn = "N"), new_row(star = "3"),
                   new_row(star = "4", sworn = "N")))
  files <- released(release_csv(character()), new)
  rows <- collect_data(assignment$build(files))
  expect_identical(sort(rows$star), c("1", "3"))
  expect_equal(assignment$tally(files)[["p254365: rows left out: civilian members (`Sworn` N)"]], 2)
  # Any other `Sworn`, a blank among them, stops the build and the counts.
  for (sworn in c("", "y", "X")) {
    bad <- released(release_csv(character()), new_csv(c(new_row(), new_row(star = "2", sworn = sworn))))
    expect_error(assignment$build(bad), "1 records of p254365 have a `Sworn` other than Y or N", fixed = TRUE)
    expect_error(assignment$tally(bad), "1 records of p254365 have a `Sworn` other than Y or N", fixed = TRUE)
  }
})

test_that("p254365 units lose their leading zeros and p602033 units stay as released", {
  units <- c("005", "010", "610", "000", "044")
  new <- new_csv(vapply(seq_along(units), function(i) new_row(unit = units[[i]], star = as.character(i)), ""))
  old <- release_csv(c(sample_row(unit = "5", date = "31-Dec-2019"), sample_row(unit = "007", date = "30-Dec-2019")))
  rows <- collect_data(assignment$build(released(old, new))$sort("date", "star"))
  expect_identical(rows$unit, c("007", "5", "5", "10", "610", "0", "44"))
  expect_equal(assignment$tally(released(old, new))[["p254365: units written without their leading zeros, of the rows kept"]], 4)
  expect_identical(collect_data(pl$DataFrame(unit = c("005", "5", NA))$lazy()$select(assignment$unpadded()))$unit,
                   c("5", "5", NA))
})

test_that("grouping the records one year at a time matches one grouping of them all", {
  # The years meet between the first two dates. A shift on each side crosses
  # midnight, the one of 31 December into the next year. Two records have no
  # date that parses.
  first <- release_csv(c(
    sample_row(date = "31-Dec-2018"),
    sample_row(date = "01-Jan-2019"),
    sample_row(date = "01-Jan-2019", editor = "CHANGED"),
    sample_row(date = "31-Dec-2018", star = "002"),
    sample_row(date = "31-Dec-2018", start = "2300", end = "0700"),
    sample_row(date = "not a date")
  ))
  second <- release_csv(c(
    sample_row(date = "01-Jan-2019"),
    sample_row(date = "31-Dec-2018", star = "002", editor = "CHANGED"),
    sample_row(date = "01-Jan-2019", start = "2300", end = "0700"),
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
  expect_equal(final$tenure, rep(6940, 5))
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
      "2019-01-01 08:30:00", "2019-01-01 13:00:00", "2019-01-01 15:45:00",
      "2019-01-01 18:00:00", "2019-01-01 05:00:00", NA,
      "2019-01-01 13:00:00", "2019-01-01 07:00:00", "2019-01-01 13:00:00",
      "2019-01-02 04:00:00", "2019-01-02 04:00:01", "2019-01-01 20:30:00",
      "2019-01-01 22:30:00", "2019-01-02 02:00:00", "2019-01-01 19:15:00"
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
      "2019-01-01 10:00:00", "2019-03-01 10:00:00", "2019-01-01 12:00:00",
      "2019-01-01 10:00:00", "2019-01-01 10:00:00", NA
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
    sample_row(star = "001", unit = "1", date = "01-Jan-2019"),
    sample_row(star = "002", unit = "2", date = "01-Jan-2019"),
    # 2 Jan: two overlapping shifts.
    sample_row(star = "003", unit = "1", start = "0800", end = "1600", date = "02-Jan-2019"),
    sample_row(star = "004", unit = "2", start = "1000", end = "1800", date = "02-Jan-2019"),
    # 3 Jan: one interval twice, but only one shift is present for duty.
    sample_row(star = "005", unit = "1", date = "03-Jan-2019"),
    sample_row(star = "006", unit = "2", date = "03-Jan-2019", duty = "False"),
    # 4 Jan: three units with one interval.
    sample_row(star = "007", unit = "1", date = "04-Jan-2019"),
    sample_row(star = "008", unit = "2", date = "04-Jan-2019"),
    sample_row(star = "009", unit = "3", date = "04-Jan-2019"),
    # 5 Jan: a gap between two shifts.
    sample_row(star = "010", unit = "1", start = "0600", end = "1000", date = "05-Jan-2019"),
    sample_row(star = "011", unit = "2", start = "1200", end = "1600", date = "05-Jan-2019")
  ))
  times <- as.POSIXct(c(
    # Inside both identical shifts, inside both overlapping shifts, and inside
    # only the later of them.
    "2019-01-01 12:00:00", "2019-01-02 12:00:00", "2019-01-02 17:00:00",
    # The duty class breaks the tie. A three-way tie. One hour after one shift
    # ends and one hour before the next starts.
    "2019-01-03 12:00:00", "2019-01-04 12:00:00", "2019-01-05 11:00:00"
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
