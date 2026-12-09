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
