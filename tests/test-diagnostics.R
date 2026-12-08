options(box.path = normalizePath(if (file.exists("proc/diagnostics.R")) "." else ".."))
box::use(
  polars[pl], proc/aid, proc/diagnostics,
  testthat[expect_identical, expect_true, test_that]
)

naive <- function(frame, columns) {
  frame$with_columns(pl$col(columns)$str$to_datetime("%Y-%m-%d %H:%M"))
}

# The report and the console output for the shifts and stop events under
# `root`, built with the time zone `tz`.
report <- function(root, tz) {
  zone <- Sys.getenv("TZ", unset = NA)
  on.exit(if (is.na(zone)) Sys.unsetenv("TZ") else Sys.setenv(TZ = zone))
  Sys.setenv(TZ = tz)
  out <- tempfile("diagnostics-", tmpdir = root, fileext = ".md")
  printed <- utils::capture.output(invisible(diagnostics$build(
    c(stop = file.path(root, "stop.parquet")), file.path(root, "assignment.parquet"), out
  )))
  list(text = readLines(out), printed = printed)
}

test_that("the assignment window and the events in it do not depend on the time zone", {
  root <- tempfile("cpad-diagnostics-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  # The earliest shift starts in the hour that daylight saving time skips in
  # Chicago, and the latest ends half an hour before midnight.
  naive(pl$DataFrame(dt_start = c("2015-03-08 02:30", "2020-12-13 16:00"),
                     dt_end = c("2015-03-08 10:30", "2020-12-13 23:30")),
        c("dt_start", "dt_end"))$write_parquet(file.path(root, "assignment.parquet"))
  # One event just outside and one just inside each bound.
  naive(pl$DataFrame(uid = sprintf("%016x", 1:4),
                     dt = c("2015-03-08 02:20", "2015-03-08 02:40", "2020-12-13 23:20", "2020-12-13 23:40"),
                     aid = NA_character_, strict = NA,
                     aid_match_status = aid$match_statuses[["no_records"]]),
        "dt")$write_parquet(file.path(root, "stop.parquet"))
  utc <- report(root, "UTC")
  expect_identical(report(root, "America/Chicago"), utc)
  expect_true("_Assignment window: 2015-03-08 to 2020-12-13._" %in% utc$text)
  expect_true("| stop | 4 | 50.0% | 0.0% | 0.0% | 100.0% | 0.0% |" %in% utc$text)
})
