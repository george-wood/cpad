options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  import/arrest, polars[pl], proc/officer, proc/repeats, proc/spec, proc/uid,
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

# Every value below is synthetic.

# A CSV with the header `header` and the records `rows`, lists of values in
# its order, written as released: every value quoted.
csv <- function(header, rows, path = tempfile(fileext = ".csv")) {
  line <- function(values) paste0('"', gsub('"', '""', values), '"', collapse = ",")
  writeLines(c(line(header), vapply(rows, line, character(1))), path)
  path
}

# A p701162 record and a p708085 record of one officer on one arrest.
earlier_row <- function(cb = "20000001", time = "26-OCT-2021 23:55", first = "ALEX", last = "EXAMPLE",
                        role = "FIRST ARRESTING OFFICER") {
  list(first, "B", last, "WHITE", "M", role, cb, "JA100001", time, "BLACK", "30", "M", "720 ILCS 5", "M")
}
earlier_link <- function(cb = "20000001", time = "26-OCT-2021 23:55", first = "ALEX", last = "EXAMPLE",
                         role = "FIRST ARRESTING OFFICER") {
  list(cb, time, role, first, last, "2001-02-03", "1975")
}

# A p254353 record: by default an officer resolved by name, after the
# boundary.
later_row <- function(cb = "30000001", time = "27-OCT-2021 00:07", address = "100 N EXAMPLE ST",
                      role = "FIRST ARRESTING OFFICER", first = "ALEX", middle = "B", last = "EXAMPLE",
                      appointed = "03-FEB-2001", sex = "M", race = "WHITE HISPANIC", yob = "1975", star = "1234",
                      title = "POLICE OFFICER", beat = "0111A") {
  list(cb, time, address, role, first, middle, last, appointed, sex, race, yob, star, title, beat)
}

# The importer's `files`, shaped like `arrest$path()`.
packets <- function(earlier = list(earlier_row()), links = list(earlier_link()), later = list(later_row())) {
  tables <- arrest$columns()
  list(p701162 = csv(names(tables$p701162), earlier), p708085 = csv(names(tables$p708085), links),
       p254353 = if (length(later)) csv(names(tables$p254353), later) else character())
}

collected <- function(files) {
  as.data.frame(arrest$build(files)$with_columns(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M"))$collect())
}

test_that("the p254353 layout parses to the columns and types of the earlier releases", {
  # Header-only files give no row and the stage's columns.
  empty <- arrest$build(packets(list(), list(), list()))
  stage <- c("first_name", "middle_initial", "last_name", "race", "gender", "role", "arrest_id", "rd", "dt",
             "civilian_race", "civilian_age", "civilian_gender", "statute", "charge_type", "appointed", "yob",
             "star", "rank", "beat_assignment", "address")
  expect_identical(names(empty$collect_schema()), stage)
  expect_identical(nrow(as.data.frame(empty$collect())), 0L)
  # The importer reads the 14 columns of p254353 and the earlier packets'
  # columns, which the stage keeps beside the new ones.
  expect_identical(unname(arrest$columns()$p254353),
                   c("arrest_id", "dt", "address", "role", "first_name", "middle_initial", "last_name", "appointed",
                     "gender", "race", "yob", "star", "rank", "beat_assignment"))

  files <- packets()
  built <- arrest$build(files)
  schema <- built$collect_schema()
  expect_identical(vapply(schema, format, ""), c(
    first_name = "String", middle_initial = "String", last_name = "String", race = "String", gender = "String",
    role = "String", arrest_id = "String", rd = "String", dt = "Datetime(time_unit='us', time_zone=NULL)",
    civilian_race = "String", civilian_age = "Float64", civilian_gender = "String", statute = "String",
    charge_type = "String", appointed = "Date", yob = "Int32", star = "String", rank = "String",
    beat_assignment = "String", address = "String"
  ))
  got <- collected(files)
  got <- got[order(got$dt), ]
  # The earlier row has its p708085 appointment date and birth year, and the
  # p254353 columns null.
  old <- got[1L, ]
  expect_identical(old$dt, "2021-10-26 23:55")
  expect_identical(old$arrest_id, "20000001")
  expect_equal(old$appointed, as.Date("2001-02-03"))
  expect_identical(old$yob, 1975L)
  expect_true(all(is.na(unlist(old[c("star", "rank", "beat_assignment", "address")]))))
  # The p254353 row has its values as released, the datetime and the
  # appointment date parsed, and the columns it lacks null.
  new <- got[2L, ]
  expect_identical(new$dt, "2021-10-27 00:07")
  expect_identical(unlist(new[c("arrest_id", "role", "first_name", "middle_initial", "last_name", "gender", "race",
                                "star", "rank", "beat_assignment", "address")], use.names = FALSE),
                   c("30000001", "FIRST ARRESTING OFFICER", "ALEX", "B", "EXAMPLE", "M", "WHITE HISPANIC", "1234",
                     "POLICE OFFICER", "0111A", "100 N EXAMPLE ST"))
  expect_equal(new$appointed, as.Date("2001-02-03"))
  expect_identical(new$yob, 1975L)
  expect_true(all(is.na(unlist(new[c("rd", "civilian_race", "civilian_age", "civilian_gender", "statute",
                                     "charge_type")]))))
  # Wording and edge spaces stay as released.
  spaced <- collected(packets(later = list(later_row(title = "POLICE OFFICER ASSIGNED AS ", middle = " ",
                                                     race = "ASIAN / PACIFIC ISLANDER"))))
  spaced <- spaced[spaced$arrest_id == "30000001", ]
  expect_identical(c(spaced$rank, spaced$middle_initial, spaced$race),
                   c("POLICE OFFICER ASSIGNED AS ", " ", "ASIAN / PACIFIC ISLANDER"))
  # Without p254353 files, the earlier releases alone.
  expect_identical(collected(packets(later = list()))$arrest_id, "20000001")
})

test_that("p254353 supplies the arrests after the boundary, and an earlier row after it stops the build", {
  expect_identical(format(arrest$boundary, "%Y-%m-%d %H:%M:%S", tz = "UTC"), "2021-10-26 23:55:00")
  # One CB at the boundary, which the earlier releases also list, one before
  # it and two after it, one of them a minute after.
  later <- list(
    later_row(cb = "20000001", time = "26-OCT-2021 23:55"),
    later_row(cb = "29999999", time = "01-JAN-2021 00:05"),
    later_row(cb = "30000001", time = "26-OCT-2021 23:56"),
    later_row(cb = "30000002", time = "27-NOV-2026 23:59", role = "ASSISTING ARRESTING OFFICER")
  )
  files <- packets(later = later)
  got <- collected(files)
  expect_identical(sort(got$arrest_id), c("20000001", "30000001", "30000002"))
  # The CB at the boundary is the earlier releases' row, with its RD number.
  expect_identical(got$rd[got$arrest_id == "20000001"], "JA100001")
  expect_true(is.na(got$star[got$arrest_id == "20000001"]))
  counts <- arrest$tally(files)
  expect_identical(names(counts), c(
    "p701162: rows read", "p708085: rows read", "p254353: rows read",
    "p254353: rows left out: dated on or before 2021-10-26 23:55, which p701162 and p708085 supply",
    "p254353: rows kept with a redacted officer (names, appointment date and star `REDACTED`)"
  ))
  expect_equal(unname(counts), c(1, 1, 4, 2, 0))

  late <- packets(earlier = list(earlier_row(), earlier_row(cb = "20000002", time = "27-OCT-2021 00:00")))
  expect_error(arrest$build(late), "1 rows of p701162 are dated after 2021-10-26 23:55")
})

test_that("p254353's null is null and its redacted officers keep the placeholder name without a date or star", {
  later <- list(
    later_row(cb = "30000001", middle = "null", appointed = "null", sex = "null", race = "null", yob = "null",
              star = "null", beat = "null"),
    later_row(cb = "30000002", first = "REDACTED", middle = "REDACTED", last = "REDACTED",
              appointed = "REDACTED", star = "REDACTED", yob = "1980"),
    later_row(cb = "30000003", first = "REDACTED", middle = "REDACTED", last = "REDACTED",
              appointed = "REDACTED", star = "REDACTED", time = "26-OCT-2021 10:00")
  )
  files <- packets(later = later)
  got <- collected(files)
  missing <- got[got$arrest_id == "30000001", ]
  expect_true(all(is.na(unlist(missing[c("middle_initial", "appointed", "gender", "race", "yob", "star",
                                         "beat_assignment")]))))
  expect_identical(c(missing$first_name, missing$rank), c("ALEX", "POLICE OFFICER"))
  withheld <- got[got$arrest_id == "30000002", ]
  expect_identical(unlist(withheld[c("first_name", "middle_initial", "last_name")], use.names = FALSE),
                   rep("REDACTED", 3))
  expect_true(is.na(withheld$appointed) && is.na(withheld$star))
  expect_identical(withheld$yob, 1980L)
  # The redacted row before the boundary is left out and not counted.
  expect_equal(unname(arrest$tally(files)[4:5]), c(1, 1))

  # A datetime or appointment date that does not parse stops the build.
  expect_error(arrest$build(packets(later = list(later_row(time = "2021-10-27 00:07")))),
               "1 values of `dt` of p254353 do not parse")
  expect_error(arrest$build(packets(later = list(later_row(appointed = "2001-02-03")))),
               "1 values of `appointed` of p254353 do not parse")
})

# A lookup of the aliases `rows` built by `officer$generate_key()`, and its
# path.
lookup_of <- function(rows) {
  dir <- tempfile("arrest-")
  dir.create(dir)
  key <- file.path(dir, "uid.key")
  writeLines(strrep("a", 64), key)
  stage <- file.path(dir, "stage.parquet")
  pl$DataFrame(!!!as.list(rows))$write_parquet(stage)
  path <- file.path(dir, "lookup.parquet")
  officer$generate_key(c(arrest = stage), uid_key_path = key)$collect()$write_parquet(path)
  path
}

aliases <- function(first, middle, last, appointed, yob) {
  data.frame(first_name = first, middle_initial = middle, last_name = last, appointed = as.Date(appointed),
             yob = as.integer(yob))
}

test_that("REDACTED is a placeholder name: no UID, with reason placeholder_name, also on an incomplete key", {
  frame <- pl$DataFrame(first_name = c("REDACTED", "REDACTED", "POLICE", "ALEX", NA),
                        last_name = c("REDACTED", "EXAMPLE", "OFFICER", "REDACTED", "REDACTED"))
  expect_identical(as.data.frame(frame$select(officer$placeholder_name()))[[1L]],
                   c(TRUE, FALSE, TRUE, FALSE, FALSE))

  # A redacted alias with a birth year and one without, as p254353 writes
  # them once their appointment date is null, and an officer.
  path <- lookup_of(aliases(c("REDACTED", "redacted ", "ALEX"), c("REDACTED", "REDACTED", "B"),
                            c("REDACTED", "REDACTED", "EXAMPLE"), c(NA, NA, "2001-02-03"), c(1980, NA, 1975)))
  map <- as.data.frame(pl$read_parquet(path))
  stand_in <- map[map$first_name == "REDACTED", ]
  expect_identical(nrow(stand_in), 2L)
  expect_true(all(is.na(stand_in$uid) & stand_in$uid_status == "unmatched" &
                    stand_in$uid_reason == "placeholder_name"))

  # In a table, a row with the placeholder name has no UID and the reason
  # placeholder_name, though its key has no appointment date, in both joins.
  rows <- transform(aliases(c("REDACTED", "ALEX", "BEA"), c("REDACTED", "B", NA), c("REDACTED", "EXAMPLE", "EXAMPLE"),
                            c(NA, "2001-02-03", NA), c(1980, 1975, 1970)), row = 1:3, yob_lower = 1960L)
  table <- tempfile(fileext = ".parquet")
  pl$DataFrame(!!!as.list(rows))$write_parquet(table)
  joined <- as.data.frame(uid$join(table, spec$get("arrest")$on, officer_path = path)$sort("row")$collect())
  expect_identical(joined$uid_reason, c("placeholder_name", "officer_profile", "incomplete_officer_key"))
  expect_identical(joined$uid_status, c("unmatched", "resolved", "unmatched"))
  expect_true(is.na(joined$uid[[1L]]))
  asof <- as.data.frame(uid$join_asof(table, by = c("last_name", "first_name", "appointed"),
                                      officer_path = path)$sort("row")$collect())
  expect_identical(asof$uid_reason[c(1L, 3L)], c("placeholder_name", "incomplete_officer_key"))
})

test_that("an officer listed twice on an arrest in one role with two stars or beats is one row", {
  s <- spec$get("arrest")
  expect_identical(s$keyed_vary, c("race", "star", "beat_assignment"))
  expect_identical(s$vary, character())
  # A keyed stage: one officer listed twice with two stars (a1), with two
  # beats (a2), with one beat and none (a3), and an unresolved officer
  # listed twice with two stars (a4), which the keyed stage keeps.
  keyed <- pl$DataFrame(
    arrest_id = c("a1", "a1", "a2", "a2", "a3", "a3", "a4", "a4"),
    role = "FIRST ARRESTING OFFICER",
    race = "WHITE",
    star = c("1", "2", "3", "3", "4", "4", "5", "6"),
    beat_assignment = c("0111A", "0111A", "0111A", "111", "0111A", NA, "0222", "0222"),
    uid = c("u1", "u1", "u2", "u2", "u3", "u3", NA, NA),
    uid_status = c(rep("resolved", 6), "unmatched", "unmatched"),
    uid_reason = c("officer_profile", "badge_date", rep("officer_profile", 4), "no_officer_candidate",
                   "no_officer_candidate")
  )
  kept <- as.data.frame(repeats$drop(keyed$lazy(), resolved = TRUE, vary = s$keyed_vary)$
                          sort("arrest_id", "star", nulls_last = TRUE)$collect())
  expect_identical(kept$arrest_id, c("a1", "a2", "a3", "a4", "a4"))
  expect_identical(kept$star, c(NA, "3", "4", "5", "6"))
  expect_identical(kept$beat_assignment, c("0111A", NA, NA, "0222", "0222"))
  expect_identical(kept$uid_reason[[1L]], repeats$aliases_reason)
  expect_equal(repeats$tally(keyed$lazy(), resolved = TRUE, vary = s$keyed_vary),
               c(keyed = 0, keyed_variants = 3))
})

test_that("arrest rows that the name key leaves unresolved take the star + date fallback at the arrest time", {
  s <- spec$get("arrest")
  expect_identical(s$badge_consumer, list(dates = "dt", floor = 0.995))
  expect_true(is.null(s$badge_evidence))
  expect_true(s$tally)
  # An officer and an officer of another last name, each with a star in the
  # badge history from 2021-01-01 to 2026-11-20.
  path <- lookup_of(aliases(c("ALEX", "CY"), c("B", "D"), c("EXAMPLE", "OTHER"), c("2001-02-03", "2001-02-03"),
                            c(1975, 1975)))
  map <- as.data.frame(pl$read_parquet(path))
  uid_b <- map$uid[map$middle_initial %in% "B"]
  uid_d <- map$uid[map$middle_initial %in% "D"]
  badge <- tempfile(fileext = ".parquet")
  badge_rows(list(list("1234", uid_b, "2021-01-01", "2026-11-20", "2026-11-20"),
                  list("5678", uid_d, "2021-01-01", "2026-11-20", "2026-11-20")))$write_parquet(badge)
  # 1: resolved by name. 2: no appointment date, with the officer's star.
  # 3: no appointment date, with the star of an officer of another last
  # name. 4: a row of an earlier release, without an appointment date or a
  # star. 5: an alias that the lookup lacks, with the officer's star. 6: as
  # 2, after the officer's last day with the star.
  rows <- data.frame(
    row = 1:6, first_name = "ALEX", middle_initial = c("B", "B", NA, "B", "Z", "B"), last_name = "EXAMPLE",
    appointed = as.Date(c("2001-02-03", NA, NA, NA, "1999-01-01", NA)), yob = c(1975L, NA, NA, NA, 1970L, NA),
    star = c("1234", "1234", "5678", NA, "01234", "1234"),
    dt = as.POSIXct(c("2021-10-27 00:07", "2022-01-01 23:59", "2022-01-01 10:00", "2021-01-01 10:00",
                      "2026-11-20 23:00", "2026-11-21 00:30"), tz = "UTC")
  )
  table <- tempfile(fileext = ".parquet")
  pl$DataFrame(!!!as.list(rows))$with_columns(pl$col("dt")$dt$replace_time_zone(NULL))$write_parquet(table)
  plain <- as.data.frame(uid$join(table, s$on, officer_path = path)$sort("row")$collect())
  expect_identical(plain$uid_reason, c("officer_profile", rep("incomplete_officer_key", 3), "no_officer_candidate",
                                       "incomplete_officer_key"))
  badged <- as.data.frame(uid$join(table, s$on, officer_path = path, badge_path = badge,
                                   badge_dates = s$badge_consumer$dates)$sort("row")$collect())
  expect_identical(badged$uid, c(uid_b, uid_b, NA, NA, uid_b, NA))
  expect_identical(badged$uid_status, c("resolved", "resolved", "unmatched", "unmatched", "resolved", "unmatched"))
  expect_identical(badged$uid_reason, c("officer_profile", "badge_date", "incomplete_officer_key",
                                        "incomplete_officer_key", "badge_date", "incomplete_officer_key"))
  # The rows resolved by star and date take the officer's appointment date
  # only where the source has none: arrest has one, so it stays as released.
  expect_equal(badged$appointed, rows$appointed)
})
