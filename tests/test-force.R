options(box.path = normalizePath(if (file.exists("proc/force_files.R")) "." else ".."))
box::use(
  polars[pl], proc/force_files, proc/releases, proc/spec,
  import/force, import/force_action, import/force_charge,
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

# Synthetic TRR files: every report ID, RD, CB and event number, statute and
# description is made up. No released report has an ID from 7700000 to
# 7700099 or from 9700000 to 9700099.

# A CSV of `table` ("report", "action", "charge") with every raw column of
# `proc/force_files.R` and one line per row of `rows`, lists of values named
# by raw column. A value not given is blank.
csv <- function(path, table, rows) {
  header <- names(force_files$columns(table)[[1L]])
  field <- function(x) if (is.null(x)) "" else paste0('"', gsub('"', '""', x, fixed = TRUE), '"')
  lines <- vapply(rows, function(r) paste(vapply(header, function(h) field(r[[h]]), ""), collapse = ","), "")
  writeLines(c(paste0('"', header, '"', collapse = ","), lines), path)
  path
}

# The files of `table` under `dir`, one per release of `rows` (rows named by
# release), named as the packets name them.
release_files <- function(dir, table, rows) {
  vapply(names(rows), function(release) {
    number <- switch(table, report = if (release == "p583646") "1" else "0", action = "2", charge = "4")
    csv(file.path(dir, sprintf("%s_%s.csv", release, number)), table, rows[[release]])
  }, character(1), USE.NAMES = FALSE)
}

# The report, action and charge files of a new directory, as the importers'
# `path()`.
trr <- function(reports, actions = list(), charges = list()) {
  dir <- tempfile("trr-")
  dir.create(dir)
  list(report = release_files(dir, "report", reports), action = release_files(dir, "action", actions),
       charge = release_files(dir, "charge", charges))
}

# A report of `release` on 2018-01-05 at `time`, written as the release writes
# it: `DATETIME` in p583646, `DTE` and `TMEMIL` in the others.
report_row <- function(release, id, rd, cb = NULL, event = NULL, time = "1030", beat = "T01", ...) {
  when <- if (release == "p583646") list(DATETIME = paste("2018-Jan-05", time)) else list(DTE = "2018-01-05", TMEMIL = time)
  c(list(TRR_REPORT_ID = id, RD_NO = rd, SUBJECT_CB_NO = cb, EVENT_NO = event, BEAT = beat), when, list(...))
}
action_row <- function(id, person = NULL, type = NULL, action = NULL, description = NULL) {
  list(TRR_REPORT_ID = id, PERSON = person, `Resistance Type` = type, ACTION = action, OTHERDESCR = description)
}
charge_row <- function(id, cb, rd, statute, description) {
  list(TRR_REPORT_ID = id, SUBJECT_CB_NO = cb, RD_NO = rd, STATUTE = statute, DESCR = description)
}

# p583646 has reports 7700001, 7700002 and 7700004, and 9700001, another
# incident. p456008 has a copy of 7700001 under 9700001, which is also the
# ID of the other p583646 report, and a copy of 7700004, whose CB number is
# null in both. Its report 9700002 has the ID of 7700002 plus 2,000,000 but
# another RD number, so it is no copy, and 7700003 is its own report. Report
# 7700005 is in p461899 and p046360.
reports <- function() {
  list(
    p583646 = list(report_row("p583646", "7700001", "RD-T1", "CB-T1", "EV-T1"),
                   report_row("p583646", "9700001", "RD-T9", "CB-T9", "EV-T9", time = "2200", beat = "T09"),
                   report_row("p583646", "7700002", "RD-T2", "CB-T2", "EV-T2"),
                   report_row("p583646", "7700004", "RD-T4", NULL, "EV-T4")),
    p461899 = list(report_row("p461899", "7700005", "RD-T5", "CB-T5")),
    p456008 = list(report_row("p456008", "9700001", "RD-T1", "CB-T1", "EV-T1"),
                   report_row("p456008", "9700002", "RD-T2-OTHER", "CB-T2", "EV-T2"),
                   report_row("p456008", "7700003", "RD-T3", "CB-T3", "EV-T3"),
                   report_row("p456008", "9700004", "RD-T4", NULL, "EV-T4")),
    p046360 = list(report_row("p046360", "7700005", "RD-T5", "CB-T5"))
  )
}

member <- "Member Action"
subject <- "Subject Action"
active <- "Active Resister"

# 7700002 records no action in p583646. The copy 9700001 lists one action
# more than its p583646 report, and the p583646 report 9700001 its own.
# 7700005 records no action in p461899 and one in p046360.
actions <- function() {
  list(
    p583646 = list(action_row("7700001", member, active, "HOLD"),
                   action_row("9700001", subject, "Assailant Battery", "PUNCH"),
                   action_row("7700002"),
                   action_row("7700004", member, "Passive Resister", "ESCORT")),
    p461899 = list(action_row("7700005")),
    p456008 = list(action_row("9700001", member, active, "HOLD"), action_row("9700001", member, active, "PUSH"),
                   action_row("9700002", subject, active, "PULL AWAY"),
                   action_row("7700003", member, active, "OTHER (SPECIFY)", "SYNTHETIC TEXT"),
                   action_row("9700004", member, "Passive Resister", "ESCORT")),
    p046360 = list(action_row("7700005", member, active, "HOLD"))
  )
}

# The copy 9700001 lists one charge more than its p583646 report. 7700004
# has a null statute and a null description, and 7700003 a null CB number.
charges <- function() {
  list(
    p583646 = list(charge_row("7700001", "CB-T1", "RD-T1", "S-T1", "D-T1"),
                   charge_row("9700001", "CB-T9", "RD-T9", "S-T9", "D-T9"),
                   charge_row("7700004", NULL, "RD-T4", NULL, "D-T4"),
                   charge_row("7700004", NULL, "RD-T4", "S-T4", NULL)),
    p456008 = list(charge_row("9700001", "CB-T1", "RD-T1", "S-T1", "D-T1"),
                   charge_row("9700001", "CB-T1", "RD-T1", "S-T2", "D-T2"),
                   charge_row("7700003", NULL, "RD-T3", "S-T3", "D-T3"),
                   charge_row("9700002", "CB-T2", "RD-T2-OTHER", "S-T2", "D-T2"))
  )
}

rows <- function(frame, ...) {
  frame <- frame$collect()
  if ("dt" %in% names(frame)) frame <- frame$with_columns(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M"))
  as.data.frame(frame$sort(..., nulls_last = TRUE))
}

test_that("a copy takes the ID of its p583646 report and a report that disagrees keeps its own", {
  files <- trr(reports())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force$build(files), "force_id", "release")
  expect_identical(names(got)[1:2], c("force_id", "release"))
  expect_identical(paste(got$force_id, got$release), c(
    "7700001 p456008", "7700001 p583646", "7700002 p583646", "7700003 p456008", "7700004 p456008",
    "7700004 p583646", "7700005 p046360", "7700005 p461899", "9700001 p583646", "9700002 p456008"
  ))
  # The ID of the copy that was also a p583646 report names one incident.
  expect_identical(got$rd[got$force_id == "9700001"], "RD-T9")
  expect_identical(got$dt[got$force_id == "7700001"], c("2018-01-05 10:30", "2018-01-05 10:30"))
  copies <- rows(force_files$copies(force_files$reports(files$report)), "force_id")
  expect_identical(paste(copies$force_id, copies$.original), c("9700001 7700001", "9700004 7700004"))
})

test_that("the copy rule compares the incident null-safe, as the importer parses it", {
  # The copy writes the time as the older releases do, and a time an hour
  # later is another incident.
  later <- reports()
  later$p456008[[1L]]$TMEMIL <- "1130"
  # A null CB number is no match for a value.
  unmatched <- reports()
  unmatched$p456008[[4L]]$SUBJECT_CB_NO <- "CB-T4"
  for (case in list(later, unmatched)) {
    files <- trr(case)
    copies <- rows(force_files$copies(force_files$reports(files$report)), "force_id")
    expect_identical(nrow(copies), 1L)
    unlink(dirname(files$report[[1L]]), recursive = TRUE)
  }
})

test_that("p461899 reads Yes as true, and every other token as before", {
  booleans <- c(NOTIFY_OEMC = "notify_oemc", POINJURED = "officer_injured", SUBJECT_ARMED = "civilian_armed",
                MEMBER_IN_UNIFORM = "in_uniform", SUBJECT_INJURED = "civilian_injured", DUTYSTATUS = "duty_status")
  files <- trr(list(
    p461899 = list(report_row("p461899", "7700011", "RD-T11", NOTIFY_OEMC = "Y", POINJURED = "Yes",
                              SUBJECT_ARMED = "No", MEMBER_IN_UNIFORM = "N", DUTYSTATUS = "yes")),
    p046360 = list(report_row("p046360", "7700012", "RD-T12", NOTIFY_OEMC = "True", POINJURED = "TRUE",
                              SUBJECT_ARMED = "False", MEMBER_IN_UNIFORM = "X", SUBJECT_INJURED = "N"))
  ))
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force$build(files), "force_id")[unname(booleans)]
  expect_identical(unname(unlist(got[1L, ])), c(TRUE, TRUE, FALSE, FALSE, NA, FALSE))
  expect_identical(unname(unlist(got[2L, ])), c(TRUE, TRUE, FALSE, FALSE, FALSE, NA))
  expect_identical(force_files$true_tokens, c("Y", "Yes", "True", "TRUE"))
})

test_that("the release rule keeps one row per report and uid", {
  rule <- list(column = "release", order = force_files$releases, officer = "gender", agree = "rd")
  frame <- pl$LazyFrame(
    force_id = c("F1", "F1", "F2", "F2", "F3", "F3", "F4", "F4"),
    release = c("p046360", "p456008", "p046360", "p456008", "p583646", "p461899", "p456008", "p046360"),
    rd = c("old", "new", "a", "b", "c", "d", "e", "f"),
    gender = c("M", "F", "M", "F", NA, "M", "F", "M"),
    uid = c("u1", "u1", "u2", "u3", NA, "u4", NA, NA),
    uid_status = c("resolved", "resolved", "resolved", "resolved", "unmatched", "resolved", "unmatched",
                   "unmatched"),
    uid_reason = c("officer_profile", "clear_employee", "officer_profile", "officer_profile",
                   "incomplete_officer_key", "officer_profile", "no_officer_candidate", "no_officer_candidate")
  )
  got <- rows(releases$keep(frame, "force_id", rule), "force_id", "uid")
  expect_identical(names(got), names(frame$collect_schema()))
  # F1: two releases, one uid. F2: two uids. F3: the newest release has a
  # null uid, which an older release resolves. F4: no release resolves it.
  expect_identical(got$force_id, c("F1", "F2", "F2", "F3", "F4"))
  expect_identical(got$uid, c("u1", "u2", "u3", "u4", NA))
  # The report columns and the release come from the report's newest release,
  # the officer and UID columns from the newest release naming the uid.
  expect_identical(got$release, c("p456008", "p456008", "p456008", "p583646", "p456008"))
  expect_identical(got$rd, c("new", "b", "b", "c", "e"))
  expect_identical(got$gender, c("F", "M", "F", "M", "F"))
  expect_identical(got$uid_reason, c("clear_employee", "officer_profile", "officer_profile", "officer_profile",
                                     "no_officer_candidate"))
  expect_identical(got$uid_status, c(rep("resolved", 4L), "unmatched"))
  expect_equal(releases$tally(frame, "force_id", rule), c(superseded = 3))
  expect_error(releases$keep(frame$drop("gender"), "force_id", rule), "needs the column `gender`")
  # The rows of the newest release of each report.
  newest <- rows(releases$newest(frame, "force_id", rule), "force_id")
  expect_identical(paste(newest$force_id, newest$release),
                   c("F1 p456008", "F2 p456008", "F3 p583646", "F4 p456008"))
})

test_that("the force rule's officer and agreement columns are columns of the report rows", {
  files <- trr(reports())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  rule <- spec$get("force")$releases
  columns <- names(force$build(files)$collect_schema())
  expect_true(all(c(rule$column, rule$officer, rule$agree) %in% columns))
  # The report columns, those outside the officer columns, include the
  # incident and the subject.
  expect_true(!any(c("rd", "cb", "dt", "civilian_race", "location") %in% rule$officer))
})

test_that("a report's actions come from the newest release that lists it, without the empty rows", {
  files <- trr(reports(), actions())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force_action$build(files), "force_id", "person", "resistance_type", "action")
  expect_identical(names(got), c("force_id", "person", "resistance_type", "action", "description"))
  expect_identical(paste(got$force_id, got$action), c(
    "7700001 HOLD", "7700003 OTHER (SPECIFY)", "7700004 ESCORT", "9700001 PUNCH", "9700002 PULL AWAY"
  ))
  expect_identical(got$description, c(NA, "SYNTHETIC TEXT", NA, NA, NA))
  # The key holds, and the importer keeps rows that share a key, so that a
  # description that is no function of the key fails the unique key.
  key <- spec$get("force_action")$unique
  expect_identical(key, c("force_id", "person", "resistance_type", "action"))
  expect_identical(anyDuplicated(got[key]), 0L)
  twice <- actions()
  twice$p046360 <- c(twice$p046360, list(action_row("7700005", member, active, "OTHER (SPECIFY)", "TEXT A"),
                                         action_row("7700005", member, active, "OTHER (SPECIFY)", "TEXT B")))
  twice$p461899 <- NULL
  files <- trr(reports(), twice)
  got <- rows(force_action$build(files), "force_id", "action", "description")
  expect_identical(got$description[got$force_id == "7700005"], c(NA, "TEXT A", "TEXT B"))
  unlink(dirname(files$report[[1L]]), recursive = TRUE)
})

test_that("a report's charges come from the newest release that lists them", {
  files <- trr(reports(), charges = charges())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force_charge$build(files), "force_id", "statute", "description")
  expect_identical(names(got), c("force_id", "statute", "description"))
  expect_identical(paste(got$force_id, got$statute, got$description), c(
    "7700001 S-T1 D-T1", "7700003 S-T3 D-T3", "7700004 S-T4 NA", "7700004 NA D-T4", "9700001 S-T9 D-T9",
    "9700002 S-T2 D-T2"
  ))
  expect_identical(spec$get("force_charge")$unique, c("force_id", "statute", "description"))
})

test_that("a charge with a report number other than its report's, or no report, stops the build", {
  other <- charges()
  other$p583646[[1L]]$SUBJECT_CB_NO <- "CB-T8"
  # The report 7700004 has a null CB number.
  filled <- charges()
  filled$p583646[[3L]]$SUBJECT_CB_NO <- "CB-T4"
  unreported <- charges()
  unreported$p583646 <- c(unreported$p583646, list(charge_row("7700003", NULL, NULL, "S-T3", "D-T3")))
  for (case in list(other, filled, unreported)) {
    files <- trr(reports(), charges = case)
    expect_error(force_charge$build(files)$collect(), "1 charge rows have no report in their release")
    unlink(dirname(files$report[[1L]]), recursive = TRUE)
  }
})

test_that("a text value loses its leading and trailing whitespace, and the officer's names stay as released", {
  # Spaces and a tab around report, action and charge values, whitespace
  # inside a value, and values of whitespace alone.
  padded <- reports()
  padded$p583646[[1L]] <- c(padded$p583646[[1L]], list(
    STN = " SYNTHETIC  ST\t", ASSGNBEAT = "\tB01 ", LOC = " \t ", NOTIFY_OEMC = " Y",
    POLAST = " TESTLAST ", POFIRST = "TESTFIRST\t", POMI = " Q"
  ))
  padded$p583646[[3L]]$POMI <- " \t"
  acted <- actions()
  acted$p583646[[1L]]$ACTION <- " HOLD\t"
  acted$p583646[[3L]] <- action_row("7700002", " ", "\t", " \t")
  acted$p583646[[4L]]$OTHERDESCR <- "\t "
  acted$p456008[[4L]]$OTHERDESCR <- "\tSYNTHETIC  TEXT "
  charged <- charges()
  charged$p583646[[1L]] <- charge_row("7700001", "CB-T1", "RD-T1\t", "\tS-T1 ", " D  T1\t")
  charged$p583646[[4L]]$DESCR <- "  "
  files <- trr(padded, acted, charged)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force$build(files), "force_id", "release")
  first <- got[got$force_id == "7700001" & got$release == "p583646", ]
  expect_identical(c(first$street, first$assigned_beat, first$location), c("SYNTHETIC  ST", "B01", NA))
  # The officer's names keep their whitespace in the raw rows, even whitespace
  # alone.
  expect_identical(c(first$last_name, first$first_name, first$middle_initial), c(" TESTLAST ", "TESTFIRST\t", " Q"))
  expect_identical(got$middle_initial[got$force_id == "7700002"], " \t")
  expect_identical(force_files$untrimmed, c("last_name", "first_name", "middle_initial"))
  # A parsed column reads the released value: a padded token is no true token.
  expect_identical(first$notify_oemc, FALSE)
  # An action row of whitespace alone records no action, as a blank row.
  got <- rows(force_action$build(files), "force_id", "person", "resistance_type", "action")
  expect_identical(paste(got$force_id, got$action), c(
    "7700001 HOLD", "7700003 OTHER (SPECIFY)", "7700004 ESCORT", "9700001 PUNCH", "9700002 PULL AWAY"
  ))
  expect_identical(got$description, c(NA, "SYNTHETIC  TEXT", NA, NA, NA))
  # The charge's RD number agrees with its report's once trimmed.
  got <- rows(force_charge$build(files), "force_id", "statute", "description")
  expect_identical(paste(got$force_id, got$statute, got$description), c(
    "7700001 S-T1 D  T1", "7700003 S-T3 D-T3", "7700004 S-T4 NA", "7700004 NA D-T4", "9700001 S-T9 D-T9",
    "9700002 S-T2 D-T2"
  ))
})

test_that("a copy that differs from its p583646 report only in edge whitespace is a copy", {
  padded <- reports()
  padded$p456008[[1L]]$RD_NO <- " RD-T1"
  padded$p456008[[1L]]$BEAT <- "T01\t"
  padded$p583646[[1L]]$EVENT_NO <- "EV-T1 "
  files <- trr(padded)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  copies <- rows(force_files$copies(force_files$reports(files$report)), "force_id")
  expect_identical(paste(copies$force_id, copies$.original), c("9700001 7700001", "9700004 7700004"))
  got <- rows(force$build(files), "force_id", "release")
  expect_identical(got$rd[got$force_id == "7700001"], c("RD-T1", "RD-T1"))
})
