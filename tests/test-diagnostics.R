options(box.path = normalizePath(if (file.exists("proc/diagnostics.R")) "." else ".."))
box::use(
  polars[pl], proc/aid, proc/diagnostics,
  testthat[expect_identical, expect_true, test_that]
)

# The `columns` of a polars frame parsed from text as times without a time
# zone.
parsed <- function(frame, columns) {
  frame$with_columns(pl$col(columns)$str$to_datetime("%Y-%m-%d %H:%M"))
}

# A shift source and an event source, laid out by `proc/spec.R`.
sources <- list(
  list(name = "assignment", key = "regular", event = FALSE, shift = TRUE, order = c("uid", "dt_start", "aid")),
  list(name = "stop", key = "regular", event = TRUE, order = c("dt", "stop_id", "role"))
)

# The report and the console output for the shifts, the stop events and the
# tied candidates under `root`, built with the time zone `tz`.
report <- function(root, tz) {
  zone <- Sys.getenv("TZ", unset = NA)
  on.exit(if (is.na(zone)) Sys.unsetenv("TZ") else Sys.setenv(TZ = zone))
  Sys.setenv(TZ = tz)
  out <- tempfile("diagnostics-", tmpdir = root, fileext = ".md")
  printed <- utils::capture.output(invisible(diagnostics$build(out, sources, root)))
  list(text = readLines(out), printed = printed)
}

test_that("the assignment window and the events in it do not depend on the time zone", {
  root <- tempfile("cpad-diagnostics-")
  dir.create(file.path(root, "db"), recursive = TRUE)
  on.exit(unlink(root, recursive = TRUE))
  # The earliest shift starts in the hour that daylight saving time skips in
  # Chicago, and the latest ends half an hour before midnight.
  parsed(pl$DataFrame(aid = id24(1:2), dt_start = c("2015-03-08 02:30", "2020-12-13 16:00"),
                     dt_end = c("2015-03-08 10:30", "2020-12-13 23:30")),
        c("dt_start", "dt_end"))$write_parquet(file.path(root, "db/assignment.parquet"))
  # One event just outside and one just inside each bound.
  parsed(pl$DataFrame(uid = id16(1:4),
                     dt = c("2015-03-08 02:20", "2015-03-08 02:40", "2020-12-13 23:20", "2020-12-13 23:40"),
                     aid = NA_character_, strict = NA,
                     aid_match_status = aid$match_statuses[["no_records"]]),
        "dt")$write_parquet(file.path(root, "db/stop.parquet"))
  parsed(pl$DataFrame(uid = character(), dt = character(), aid = character()), "dt")$
    write_parquet(file.path(root, "db/tie.parquet"))
  utc <- report(root, "UTC")
  expect_identical(report(root, "America/Chicago"), utc)
  expect_true("_Assignment window: 2015-03-08 to 2020-12-13._" %in% utc$text)
  expect_true("| stop | 4 | 50.0% | 0.0% | 0.0% | 100.0% | 0.0% |" %in% utc$text)
})

test_that("the accused officers of complaints are counted by system", {
  root <- tempfile("cpad-diagnostics-")
  dir.create(file.path(root, "db/stages/raw"), recursive = TRUE)
  on.exit(unlink(root, recursive = TRUE))
  accused <- list(name = "complaint_accused", key = "regular", event = TRUE,
                  order = c("dt", "complaint_id", "accused_id"))
  parsed(pl$DataFrame(aid = id24(1), dt_start = "2015-01-01 08:00", dt_end = "2020-12-31 16:00"),
         c("dt_start", "dt_end"))$write_parquet(file.path(root, "db/assignment.parquet"))
  parsed(pl$DataFrame(uid = character(), dt = character(), aid = character(), strict = logical(),
                      aid_match_status = character()), "dt")$
    write_parquet(file.path(root, "db/stop.parquet"))
  parsed(pl$DataFrame(uid = character(), dt = character(), aid = character()), "dt")$
    write_parquet(file.path(root, "db/tie.parquet"))
  # Four CLEAR rows, one unnamed, one without a time by the midnight rule
  # and one in a log without case rows, and two CMS rows, one with a
  # placeholder name and one before the window.
  system <- c("clear", "clear", "clear", "clear", "cms", "cms")
  pl$DataFrame(system = system, first_name = c("A", NA, "C", "D", NA, "E"),
               last_name = c("A", NA, "C", "D", NA, "E"),
               name_placeholder = c(FALSE, FALSE, FALSE, FALSE, TRUE, FALSE))$
    write_parquet(file.path(root, "db/stages/raw/complaint_accused.parquet"))
  parsed(pl$DataFrame(
    system = system, uid = c(id16(1), NA, id16(3), NA, NA, id16(5)),
    uid_reason = c("officer_profile", "incomplete_officer_key", "badge_date", "no_officer_candidate",
                   "incomplete_officer_key", "badge_date"),
    dt = c("2016-01-01 10:00", "2016-01-01 10:00", NA, NA, NA, "2010-01-01 10:00"),
    midnight = c(FALSE, FALSE, TRUE, NA, FALSE, FALSE),
    incident_start = as.Date(c("2016-01-01", "2016-01-01", "2016-01-01", NA, "2016-01-01", "2010-01-01")),
    aid = NA_character_, strict = NA, aid_match_status = aid$match_statuses[["no_records"]]
  ), "dt")$write_parquet(file.path(root, "db/complaint_accused.parquet"))
  out <- tempfile("diagnostics-", tmpdir = root, fileext = ".md")
  utils::capture.output(diagnostics$build(out, c(sources, list(accused)), root))
  text <- readLines(out)
  expect_true("## Accused officers of complaints" %in% text)
  expect_true("| clear | 4 | 1 | 0 | 2 | 1 | 2 | 1 | 3 |" %in% text)
  expect_true("| cms | 2 | 1 | 1 | 1 | 1 | 1 | 0 | 1 |" %in% text)
  # The event table's share leaves out the row with a uid and no time.
  expect_true("| complaint_accused | 6 | 20.0% | 0.0% | 0.0% | 100.0% | 0.0% |" %in% text)
})
