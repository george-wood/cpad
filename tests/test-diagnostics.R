options(box.path = normalizePath(if (file.exists("proc/diagnostics.R")) "." else ".."))
box::use(
  polars[pl], proc/aid, proc/diagnostics,
  testthat[expect_false, expect_identical, expect_true, test_that]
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

test_that("the penalties and the pairs of a complaint and a force report are counted", {
  root <- tempfile("cpad-diagnostics-")
  dir.create(file.path(root, "db/stages/raw"), recursive = TRUE)
  on.exit(unlink(root, recursive = TRUE))
  write <- function(frame, name) frame$write_parquet(file.path(root, "db", paste0(name, ".parquet")))
  # An event table of `n` events in the window, with the columns `...`.
  events <- function(n, ...) {
    parsed(pl$DataFrame(uid = NA_character_, dt = rep("2016-01-01 10:00", n), aid = NA_character_,
                        strict = NA, aid_match_status = aid$match_statuses[["no_records"]], ...), "dt")
  }
  parsed(pl$DataFrame(aid = id24(1), dt_start = "2015-01-01 08:00", dt_end = "2020-12-31 16:00"),
         c("dt_start", "dt_end"))$write_parquet(file.path(root, "db/assignment.parquet"))
  parsed(pl$DataFrame(uid = character(), dt = character(), aid = character()), "dt")$
    write_parquet(file.path(root, "db/tie.parquet"))
  write(events(2, rd = c("r1", "r2")), "stop")
  write(events(2, arrest_id = c("c1", "c4"), rd = c("r1", "r8")), "arrest")
  # Report f1 has two rows, f5 names a log that is no complaint and f6 none.
  write(events(6, force_id = c("f1", "f1", "f3", "f4", "f5", "f6"),
               cr = c("1999901", "1999901", "1999902", "2099-0000001", "1999999", NA)), "force")
  write(events(3, system = c("clear", "clear", "cms"), uid_reason = "no_officer_candidate", midnight = FALSE,
               incident_start = as.Date("2016-01-01")), "complaint_accused")
  pl$DataFrame(system = c("clear", "clear", "cms"), first_name = "A", last_name = "A",
               name_placeholder = FALSE)$
    write_parquet(file.path(root, "db/stages/raw/complaint_accused.parquet"))
  write(pl$DataFrame(complaint_id = c("1999901", "1999902", "2099-0000001"),
                     system = c("clear", "clear", "cms")), "complaint")
  # Officer a1 has a record of no penalty and a suspension, a2 a penalty
  # without a stage, a3 a recommended record of no penalty and a final
  # reprimand, and a4 only a record of no penalty.
  write(pl$DataFrame(accused_id = c("a1", "a1", "a2", "a3", "a3", "a4"),
                     system = c("clear", "clear", "clear", "cms", "cms", "cms"),
                     stage = c("final", "final", NA, "recommended", "final", "recommended"),
                     penalty = c(NA, "SUSPENSION", "REPRIMAND", NA, "REPRIMAND", NA)), "complaint_penalty")
  # Report f2 is in no force table and f3 has no CB number.
  write(pl$DataFrame(complaint_id = c("1999901", "1999901", "1999902", "2099-0000001"),
                     system = c("clear", "clear", "clear", "cms"), force_id = c("f1", "f2", "f3", "f4"),
                     cb = c("c1", "0", NA, "c4"), rd = c("r1", "r2", "r9", NA),
                     source = c("both", "complaint", "force", "force")), "complaint_force")
  table <- function(name, ...) list(name = name, key = "none", event = FALSE, order = c(...))
  event <- function(name, id) {
    list(name = name, key = "regular", event = TRUE, order = c("dt", id), id = id)
  }
  specs <- c(sources[1L], list(
    modifyList(sources[[2L]], list(id = "stop_id")), event("arrest", "arrest_id"), event("force", "force_id"),
    list(name = "complaint_accused", key = "regular", event = TRUE,
         order = c("dt", "complaint_id", "accused_id")),
    table("complaint", "complaint_id"), table("complaint_penalty", "complaint_id", "accused_id", "stage"),
    table("complaint_force", "complaint_id", "force_id")
  ))
  text <- function(specs) {
    out <- tempfile("diagnostics-", tmpdir = root, fileext = ".md")
    utils::capture.output(diagnostics$build(out, specs, root))
    readLines(out)
  }
  got <- text(specs)
  penalties <- got[seq(which(got == "## Penalties of accused officers"),
                       which(got == "## Complaints and force reports") - 1L)]
  expect_identical(grep("^[|] (clear|cms) [|]", penalties, value = TRUE), c(
    "| clear | final | 2 |", "| clear | (null) | 1 |", "| cms | final | 1 |", "| cms | recommended | 2 |",
    "| clear | REPRIMAND | 1 |", "| clear | SUSPENSION | 1 |", "| clear | (null) | 1 |",
    "| cms | REPRIMAND | 1 |", "| cms | (null) | 2 |",
    "| clear | 2 | 2 | 2 |", "| cms | 1 | 2 | 1 |"
  ))
  expect_identical(grep("^[|] (both|complaint|force) [|] (clear|cms) [|]", got, value = TRUE), c(
    "| both | clear | 1 | 1 | 1 | 1 | 1 |", "| complaint | clear | 1 | 0 | 0 | 0 | 1 |",
    "| force | clear | 1 | 1 | 0 | 0 | 0 |", "| force | cms | 1 | 1 | 1 | 0 | 0 |"
  ))
  unnamed <- "_Force reports with a `cr` that is no `complaint_id`: 1 of the 4 reports with a `cr`._"
  expect_true(unnamed %in% got)
  # Without an arrest table, its counts are dashes.
  got <- text(specs[-3L])
  expect_true("| both | clear | 1 | 1 | — | — | 1 |" %in% got)
})

test_that("the force line counts the reports in both releases of the copy rule and the offset IDs kept", {
  root <- tempfile("cpad-diagnostics-")
  dir.create(file.path(root, "db/stages/raw"), recursive = TRUE)
  on.exit(unlink(root, recursive = TRUE))
  parsed(pl$DataFrame(aid = id24(1), dt_start = "2015-01-01 08:00", dt_end = "2020-12-31 16:00"),
         c("dt_start", "dt_end"))$write_parquet(file.path(root, "db/assignment.parquet"))
  parsed(pl$DataFrame(uid = character(), dt = character(), aid = character()), "dt")$
    write_parquet(file.path(root, "db/tie.parquet"))
  parsed(pl$DataFrame(uid = NA_character_, dt = "2016-01-01 10:00", aid = NA_character_, strict = NA,
                      aid_match_status = aid$match_statuses[["no_records"]]), "dt")$
    write_parquet(file.path(root, "db/force.parquet"))
  # 7700001 is in both releases, so it counts as a copy and not as an ID of
  # 2,000,000 or more. p456008 keeps 9700002, whose ID less the offset is a
  # p583646 report, and 9700003, whose is not.
  pl$DataFrame(force_id = c("7700001", "7700001", "7700002", "9700002", "9700003"),
               release = c("p583646", "p456008", "p583646", "p456008", "p456008"))$
    write_parquet(file.path(root, "db/stages/raw/force.parquet"))
  force <- list(name = "force", key = "asof", by = "last_name", event = TRUE, distinct = TRUE,
                order = c("dt", "force_id"), id = "force_id",
                releases = list(column = "release", order = c("p583646", "p456008"), officer = "gender",
                                agree = "dt"))
  out <- tempfile("diagnostics-", tmpdir = root, fileext = ".md")
  utils::capture.output(diagnostics$build(out, c(sources[1L], list(force)), root))
  text <- paste(readLines(out), collapse = " ")
  expect_true(grepl("A force row is a report and its officer's `uid`, not an action", text, fixed = TRUE))
  expect_true(grepl(paste("Reports in both p583646 and p456008, which holds them as copies under an ID",
                          "2,000,000 higher: 1."), text, fixed = TRUE))
  expect_true(grepl(paste("Reports of p456008 with an ID of 2,000,000 or more that are no copy: 2, of which 1",
                          "have a p583646 report at the ID 2,000,000 lower."), text, fixed = TRUE))
})

test_that("the parking tickets are counted by year of issue and by agency", {
  root <- tempfile("cpad-diagnostics-")
  dir.create(file.path(root, "db"), recursive = TRUE)
  on.exit(unlink(root, recursive = TRUE))
  parsed(pl$DataFrame(aid = id24(1), dt_start = "2014-01-01 08:00", dt_end = "2016-12-31 16:00"),
         c("dt_start", "dt_end"))$write_parquet(file.path(root, "db/assignment.parquet"))
  parsed(pl$DataFrame(uid = character(), dt = character(), aid = character(), strict = logical(),
                      aid_match_status = character()), "dt")$
    write_parquet(file.path(root, "db/stop.parquet"))
  parsed(pl$DataFrame(uid = character(), dt = character(), aid = character()), "dt")$
    write_parquet(file.path(root, "db/tie.parquet"))
  # In 2013, before the window, one ticket with a uid and one ambiguous; in
  # 2015, a strict and a loose link, an officer without shifts and a ticket
  # without a uid; in 2016, an officer without a shift near the ticket.
  status <- aid$match_statuses
  parsed(pl$DataFrame(
    ticket_id = sprintf("t%d", 1:7),
    uid = c(id16(1), NA, id16(2), id16(3), id16(4), NA, id16(5)),
    uid_status = c("resolved", "ambiguous", "resolved", "resolved", "resolved", "unmatched", "resolved"),
    dt = c("2013-06-01 10:00", "2013-06-01 10:00", "2015-06-01 10:00", "2015-06-01 10:00", "2015-06-01 10:00",
           "2015-06-01 10:00", "2016-06-01 10:00"),
    agency = c("CPD", "CPD-Other", "CPD", "CPD-Other", "CPD", "CPD-Airport", "CPD-Airport"),
    aid = c(NA, NA, id24(1), id24(1), NA, NA, NA),
    strict = c(NA, NA, TRUE, FALSE, NA, NA, NA),
    aid_match_status = c(status[["no_shift"]], status[["no_uid"]], status[["strict"]], status[["loose"]],
                         status[["no_records"]], status[["no_uid"]], status[["no_shift"]])
  ), "dt")$write_parquet(file.path(root, "db/ticket.parquet"))
  ticket <- list(name = "ticket", key = "regular", event = TRUE, order = c("dt", "ticket_id"), id = "ticket_id")
  out <- tempfile("diagnostics-", tmpdir = root, fileext = ".md")
  utils::capture.output(diagnostics$build(out, c(sources, list(ticket)), root))
  text <- readLines(out)
  expect_true("## Parking tickets" %in% text)
  expect_identical(grep("^[|] (year|agency|[0-9]{4}|CPD[A-Za-z-]*) [|]", text, value = TRUE), c(
    paste("| year | rows | with uid | ambiguous | in timeframe | with aid | strict match | loose match |",
          "no assignment records | no shift near ticket |"),
    "| 2013 | 2 | 50.0% | 50.0% | 0 | — | — | — | — | — |",
    "| 2015 | 4 | 75.0% | 0.0% | 3 | 66.7% | 33.3% | 33.3% | 33.3% | 0.0% |",
    "| 2016 | 1 | 100.0% | 0.0% | 1 | 0.0% | 0.0% | 0.0% | 0.0% | 100.0% |",
    paste("| agency | rows | with uid | ambiguous | in timeframe | with aid | strict match | loose match |",
          "no assignment records | no shift near ticket |"),
    "| CPD | 3 | 100.0% | 0.0% | 2 | 50.0% | 50.0% | 0.0% | 50.0% | 0.0% |",
    "| CPD-Airport | 2 | 50.0% | 0.0% | 1 | 0.0% | 0.0% | 0.0% | 0.0% | 100.0% |",
    "| CPD-Other | 2 | 50.0% | 50.0% | 1 | 100.0% | 0.0% | 100.0% | 0.0% | 0.0% |"
  ))
  expect_true("| ticket | 7 | 57.1% | 25.0% | 25.0% | 25.0% | 25.0% |" %in% text)
  # Counts only: no UID or ticket number reaches the report.
  expect_false(any(grepl(paste(c(id16(1:5), sprintf("t%d", 1:7)), collapse = "|"), text)))
  # Without a ticket source, no section.
  utils::capture.output(diagnostics$build(out, sources, root))
  expect_false("## Parking tickets" %in% readLines(out))
})
