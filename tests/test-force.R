options(box.path = normalizePath(if (file.exists("proc/force_files.R")) "." else ".."))
box::use(
  polars[pl], proc/force_files, proc/releases, proc/repeats, proc/spec, proc/uid,
  import/force, import/force_action, import/force_charge, import/force_discharge, import/force_review,
  import/force_status, import/force_weapon,
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

# Synthetic TRR files: every report ID, RD, CB and event number, statute,
# description, make, model and caliber, and every member's name, star and
# date, is made up. No released row of a TRR file has an ID from 7700000 to
# 7700099 or from 9700000 to 9700099, no status row or badge row a star from
# 990001 to 990009, and no status row or officer alias a name that begins
# with TEST.

# A CSV of `table` ("report", "action", "charge", "discharge", "weapon",
# "review") with every raw column of `proc/force_files.R` but those of
# `absent`, and one line per row of `rows`, lists of values named by raw
# column. A value not given is blank.
csv <- function(path, table, rows, absent = character()) {
  header <- setdiff(names(force_files$columns(table)[[1L]]), absent)
  field <- function(x) if (is.null(x)) "" else paste0('"', gsub('"', '""', x, fixed = TRUE), '"')
  lines <- vapply(rows, function(r) paste(vapply(header, function(h) field(r[[h]]), ""), collapse = ","), "")
  writeLines(c(paste0('"', header, '"', collapse = ","), lines), path)
  path
}

# The raw columns that the files of p583646 lack, and those that the status
# files of the older releases lack.
lacking <- list(discharge = c("WEAPON_TYPE_DESCR", "FIREARM_BARREL_LENGTH", "FIREARM_CALIBER"),
                weapon = "FIREARM_CALIBER", status = c("STAR", "MEMBERAGE"))
older <- list(status = c("TRR_STATUS", "MI", "UNIT_AT_INCIDENT", "YEAROFBIRTH"))

# The files of `table` under `dir`, one per release of `rows` (rows named by
# release), named and laid out as the packets name and lay them out.
release_files <- function(dir, table, rows) {
  vapply(names(rows), function(release) {
    number <- switch(table, report = if (release == "p583646") "1" else "0", action = "2", charge = "4",
                     discharge = "3", weapon = "5", status = "6", review = "7")
    absent <- if (release == "p583646") lacking[[table]] else c(character(), older[[table]])
    csv(file.path(dir, sprintf("%s_%s.csv", release, number)), table, rows[[release]], absent)
  }, character(1), USE.NAMES = FALSE)
}

# The report, action and charge files of a new directory, and the files of
# the tables of `...`, named by table, as the importers' `path()`.
trr <- function(reports, actions = list(), charges = list(), ...) {
  dir <- tempfile("trr-")
  dir.create(dir)
  details <- list(...)
  c(list(report = release_files(dir, "report", reports), action = release_files(dir, "action", actions),
         charge = release_files(dir, "charge", charges)),
    stats::setNames(lapply(names(details), function(table) release_files(dir, table, details[[table]])),
                    names(details)))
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

# A subject weapon row of report `id`.
weapon_row <- function(id, type = NULL, caliber = NULL, description = NULL) {
  list(TRR_REPORT_ID = id, WEAPON_TYPE = type, FIREARM_CALIBER = caliber, WEAPON_DESCRIPTION = description)
}

hands <- "HANDS/FISTS"
other <- "OTHER (SPECIFY)"

# p583646 lists the hands of 7700001 twice and its other weapon twice, once
# with a description of two lines, and the other weapon of 7700002 with a
# description that a line break ends. The copy 9700001 lists another weapon,
# and the copy 9700004 a weapon of 7700004, which p583646 does not list.
# p456008 lists one weapon of 7700003 twice, with a description that differs
# in edge whitespace, and p461899 no weapon. 7700009 is in no report file.
weapons <- function() {
  list(
    p583646 = list(weapon_row("7700001", hands), weapon_row("7700001", hands),
                   weapon_row("7700001", other, description = "SYNTHETIC LINE\nSYNTHETIC LINE"),
                   weapon_row("7700001", other),
                   weapon_row("7700002", other, description = "SYNTHETIC TEXT\n"),
                   weapon_row("9700001", "KNIFE")),
    p461899 = list(),
    p456008 = list(weapon_row("9700001", "FIREARM", "CAL-T"), weapon_row("9700004", hands),
                   weapon_row("9700002", "KNIFE"), weapon_row("7700003", "FIREARM", "CAL-T", "SYNTHETIC EDGE"),
                   weapon_row("7700003", "FIREARM", "CAL-T", " SYNTHETIC EDGE\t"), weapon_row("7700009", hands)),
    p046360 = list(weapon_row("7700005", other, description = "SYNTHETIC OLD"), weapon_row("7700009", hands))
  )
}

test_that("a report's weapons come from the newest release that lists them, with their listings", {
  files <- trr(reports(), weapon = weapons())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force_weapon$build(files), "force_id", "weapon_type", "caliber", "description")
  expect_identical(names(got), c("force_id", "weapon_type", "caliber", "description", "listings"))
  expect_identical(paste(got$force_id, got$weapon_type, got$caliber, got$description, got$listings), c(
    "7700001 HANDS/FISTS NA NA 2", "7700001 OTHER (SPECIFY) NA NA 2",
    "7700002 OTHER (SPECIFY) NA SYNTHETIC TEXT 1", "7700003 FIREARM CAL-T SYNTHETIC EDGE 2",
    "7700004 HANDS/FISTS NA NA 1", "7700005 OTHER (SPECIFY) NA SYNTHETIC OLD 1", "9700001 KNIFE NA NA 1",
    "9700002 KNIFE NA NA 1"
  ))
  expect_identical(class(got$listings), "integer")
  expect_identical(spec$get("force_weapon")$unique, c("force_id", "weapon_type", "caliber", "description"))
  # The rows read, the rows of 7700009 left out and the description of two
  # lines set to null, by release, from the newest.
  expect_identical(force_weapon$tally(files), c(
    `p583646: rows read` = 6, `p583646: rows left out: report in no report file` = 0,
    `p583646: descriptions set to null: a line break` = 1,
    `p461899: rows read` = 0, `p461899: rows left out: report in no report file` = 0,
    `p461899: descriptions set to null: a line break` = 0,
    `p456008: rows read` = 6, `p456008: rows left out: report in no report file` = 1,
    `p456008: descriptions set to null: a line break` = 0,
    `p046360: rows read` = 2, `p046360: rows left out: report in no report file` = 1,
    `p046360: descriptions set to null: a line break` = 0
  ))
})

test_that("a weapon whose report only another release's report file lists stops the build", {
  elsewhere <- weapons()
  elsewhere$p046360 <- c(elsewhere$p046360, list(weapon_row("7700003", hands)))
  files <- trr(reports(), weapon = elsewhere)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  expect_error(force_weapon$build(files)$collect(),
               "1 rows have a report that only the report file of another release lists", fixed = TRUE)
})

# A discharge row of report `id`, a firearm unless `...` says otherwise, with
# values named by the names the columns take. A value set to NULL is blank.
discharge_row <- function(id, ...) {
  raw <- force_files$columns("discharge")[[1L]]
  values <- utils::modifyList(list(
    force_id = id, weapon_type = "FIREARM", make = "MAKE-T", model = "MODEL-T", barrel_length = "4",
    caliber = "CAL-T", shots = "3", reloaded = "True", cartridges_reloaded = "0", handgun_worn = "WORN-T",
    handgun_drawn = "DRAWN-T", reload_method = "RELOAD-T", sight_used = "False", protective_cover = "COVER-T",
    distance = "DISTANCE-T", object_struck = "PERSON"
  ), list(...))
  stats::setNames(values, names(raw)[match(names(values), raw)])
}

# `row` as the p456008 file writes it: from the weapon type description on,
# each column holds the value of the next, and the last is blank.
shift <- function(row) {
  raw <- names(force_files$columns("discharge")[[1L]])
  moved <- raw[seq(match("WEAPON_TYPE_DESCR", raw), length(raw))]
  shifted <- row[setdiff(names(row), moved)]
  for (k in seq_len(length(moved) - 1L)) shifted[moved[[k]]] <- list(row[[moved[[k + 1L]]]])
  Filter(Negate(is.null), shifted)
}

# p046360 and p456008 also hold reports 7700006, 7700007, 7700008 and
# 7700010.
detail_reports <- function() {
  extra <- function(release) {
    lapply(c("06", "07", "08", "10"), function(n) report_row(release, paste0("77000", n), paste0("RD-T", n)))
  }
  all <- reports()
  all$p456008 <- c(all$p456008, extra("p456008"))
  all$p046360 <- c(all$p046360, extra("p046360"))
  all
}

# p583646 lists a Taser of 7700001, without the columns it lacks, and a model
# of two lines. Its copy 9700001 lists a firearm. p456008, shifted as it is
# released, lists a firearm of 7700003, which p046360 does not list, and one
# of 7700006, 7700007, 7700008 and 7700010 each. p046360 lists the firearm
# of 7700006 twice with one description, two firearms of 7700007 equal to
# that of p456008 but for their descriptions, a firearm of 7700008 with other
# shots, and two of 7700010, one with a description of two lines. 7700005
# has two firearms in p046360 alone, equal but for their descriptions.
discharges <- function() {
  list(
    p583646 = list(discharge_row("7700001", weapon_type = "TASER", make = "MAKE-T1", model = "SYNTHETIC\nMODEL",
                                 barrel_length = NULL, caliber = NULL, shots = "2", reloaded = "False",
                                 cartridges_reloaded = "1", sight_used = NULL, object_struck = "SUBJECT",
                                 position = "POSITION-T")),
    p461899 = list(),
    p456008 = lapply(list(discharge_row("9700001"), discharge_row("7700003", position = "POSITION-T"),
                          discharge_row("7700006"), discharge_row("7700007"), discharge_row("7700008", shots = "4"),
                          discharge_row("7700010", make = "MAKE-T10")),
                     shift),
    p046360 = list(discharge_row("7700005", description = "SYNTHETIC D"),
                   discharge_row("7700005", description = "SYNTHETIC E"),
                   discharge_row("7700006", description = "SYNTHETIC A"),
                   discharge_row("7700006", description = "SYNTHETIC A"),
                   discharge_row("7700007", description = "SYNTHETIC B ONE"),
                   discharge_row("7700007", description = "SYNTHETIC B TWO"),
                   discharge_row("7700008", description = "SYNTHETIC C"),
                   discharge_row("7700010", make = "MAKE-T10", description = "SYNTHETIC F"),
                   discharge_row("7700010", make = "MAKE-T10", description = "SYNTHETIC\nLINES"))
  )
}

test_that("the shifted p456008 discharges are shifted back, and take the description of p046360", {
  files <- trr(detail_reports(), discharge = discharges())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force_discharge$build(files), "force_id", "description")
  output <- unname(force_files$columns("discharge")[[1L]])
  expect_identical(names(got), output)
  expect_identical(spec$get("force_discharge")$unique, output)
  expect_identical(got$force_id,
                   c("7700001", "7700003", "7700005", "7700005", "7700006", "7700007", "7700008", "7700010"))
  # The p456008 firearm of 7700003 is back in its columns, with no
  # description: p046360 does not list it.
  firearm <- got[got$force_id == "7700003", ]
  expect_identical(
    unname(unlist(firearm[c("weapon_type", "make", "model", "barrel_length", "caliber", "handgun_worn",
                            "handgun_drawn", "reload_method", "protective_cover", "distance", "object_struck",
                            "position")])),
    c("FIREARM", "MAKE-T", "MODEL-T", "4", "CAL-T", "WORN-T", "DRAWN-T", "RELOAD-T", "COVER-T", "DISTANCE-T",
      "PERSON", "POSITION-T"))
  expect_identical(list(firearm$shots, firearm$reloaded, firearm$cartridges_reloaded, firearm$sight_used),
                   list(3L, TRUE, 0L, FALSE))
  # 7700006 takes the one description of its equal p046360 rows, 7700007 none
  # of two, and 7700008 none, since no p046360 row equals it. 7700010 takes
  # the description of one line: the line-break rule runs first. The rows of
  # 7700005 keep their own.
  expect_identical(got$description,
                   c(NA, NA, "SYNTHETIC D", "SYNTHETIC E", "SYNTHETIC A", NA, NA, "SYNTHETIC F"))
  expect_identical(got$shots, c(2L, 3L, 3L, 3L, 3L, 3L, 4L, 3L))
  # p583646 lacks the description, barrel length and caliber, its model of
  # two lines is null, and the copy 9700001 is superseded by 7700001.
  taser <- got[got$force_id == "7700001", ]
  expect_identical(unname(unlist(taser[c("weapon_type", "make", "model", "barrel_length", "caliber",
                                         "object_struck", "position")])),
                   c("TASER", "MAKE-T1", NA, NA, NA, "SUBJECT", "POSITION-T"))
  expect_identical(list(taser$reloaded, taser$cartridges_reloaded, taser$sight_used), list(FALSE, 1L, NA))
  expect_identical(force_discharge$tally(files), c(
    `p583646: rows read` = 1, `p583646: rows left out: report in no report file` = 0,
    `p583646: free-text values set to null: a line break` = 1,
    `p461899: rows read` = 0, `p461899: rows left out: report in no report file` = 0,
    `p461899: free-text values set to null: a line break` = 0,
    `p456008: rows read` = 6, `p456008: rows left out: report in no report file` = 0,
    `p456008: free-text values set to null: a line break` = 0,
    `p046360: rows read` = 9, `p046360: rows left out: report in no report file` = 0,
    `p046360: free-text values set to null: a line break` = 1,
    `p456008: rows that take the description of p046360` = 2
  ))
  expect_identical(force_discharge$repair, list(release = "p456008", from = "description", source = "p046360"))
})

test_that("an exact repeat of a discharge is kept, so that it fails the unique key", {
  twice <- discharges()
  twice$p583646 <- c(twice$p583646, twice$p583646)
  files <- trr(detail_reports(), discharge = twice)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force_discharge$build(files), "force_id")
  expect_identical(sum(got$force_id == "7700001"), 2L)
})

test_that("a p456008 discharge file shifted other than the repair assumes stops the build", {
  # Not shifted, with the last column filled on a row.
  unshifted <- discharges()
  unshifted$p456008 <- list(discharge_row("7700003", position = "POSITION-T"), discharge_row("7700006"))
  # Shifted, with the column before the last blank on every row.
  blank <- discharges()
  blank$p456008 <- lapply(list(discharge_row("7700003"), discharge_row("7700006")), shift)
  for (case in list(unshifted, blank)) {
    files <- trr(detail_reports(), discharge = case)
    expect_error(force_discharge$build(files),
                 "the discharge file of p456008 is not shifted as its repair assumes", fixed = TRUE)
    unlink(dirname(files$report[[1L]]), recursive = TRUE)
  }
  # Not shifted, with the last column blank: shifted back, the shots are in
  # the reloaded column and the caliber in the shots.
  unshifted$p456008 <- list(discharge_row("7700003"), discharge_row("7700006"))
  files <- trr(detail_reports(), discharge = unshifted)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  expect_error(force_discharge$build(files), paste("`reloaded`, `sight_used`, `shots`, `cartridges_reloaded` hold",
                                                   "values that are not booleans or whole numbers"), fixed = TRUE)
})

test_that("a discharge boolean or count outside its tokens stops the build", {
  cases <- list(list(field = "TOTAL_NUMBER_OF_SHOTS", value = "02", column = "`shots`"),
                list(field = "TOTAL_NUMBER_OF_SHOTS", value = "-1", column = "`shots`"),
                list(field = "NUMBER_OF_CATDRIDGE_RELOADED", value = "1.0", column = "`cartridges_reloaded`"),
                list(field = "FIREARM_RELOADED", value = "TRUE", column = "`reloaded`"),
                list(field = "SIGHT_USED", value = "Yes", column = "`sight_used`"))
  for (case in cases) {
    bad <- discharges()
    bad$p046360[[1L]][[case$field]] <- case$value
    files <- trr(detail_reports(), discharge = bad)
    expect_error(force_discharge$build(files),
                 paste(case$column, "hold values that are not booleans or whole numbers"), fixed = TRUE)
    unlink(dirname(files$report[[1L]]), recursive = TRUE)
  }
})

# A review row of report `id`, with lists named by raw column.
review_row <- function(id, ...) list(TRR_REPORT_ID = id, ...)

# 7700002 has no recommendation, and 7700009 is in no report file.
reviews <- function() {
  list(p583646 = list(
    review_row("7700001", FRUREC = "Additional Training, Refer to FRU Panel", DISTRICT_MEM_RECOMMEND = "Other"),
    review_row("7700002"),
    review_row("9700001", FRURECEDUCATIONTRAIN = "Use of Force Policy/Law Review", REVPANELREC = "Other"),
    review_row("7700004", FRURECDISTACTIONS = "Individual Debrief W/ Supervisor, Review Legal / Training Bulletin"),
    review_row("7700009", FRUREC = "Additional Training")
  ))
}

test_that("a review list splits into its declared options, and a report without one has no row", {
  files <- trr(reports(), review = reviews())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force_review$build(files), "force_id", "field", "recommendation")
  expect_identical(names(got), c("force_id", "field", "recommendation"))
  expect_identical(paste(got$force_id, got$field, got$recommendation, sep = " | "), c(
    "7700001 | district_member | Other", "7700001 | fru | Additional Training", "7700001 | fru | Refer to FRU Panel",
    "7700004 | fru_district_actions | Individual Debrief W/ Supervisor",
    "7700004 | fru_district_actions | Review Legal / Training Bulletin",
    "9700001 | fru_education_training | Use of Force Policy/Law Review", "9700001 | review_panel | Other"
  ))
  expect_identical(force_review$tally(files),
                   c(`p583646: rows read` = 5, `p583646: rows left out: report in no report file` = 1))
  expect_identical(names(force_review$recommendations),
                   unname(force_files$columns("review")[[1L]])[-1L])
  # No released option holds the separator, but the split reads one that
  # does, and finds every way to read a list.
  expect_true(!any(grepl(force_review$separator, unlist(force_review$recommendations), fixed = TRUE)))
  expect_identical(force_review$splits("T1, T2, T3", c("T1, T2", "T3")), list(c("T1, T2", "T3")))
  expect_identical(length(force_review$splits("T1, T2, T3", c("T1, T2", "T1", "T2", "T3"))), 2L)
  expect_identical(force_review$splits("T1,T2", c("T1", "T2")), list())
})

test_that("a review list that is not a join of declared options in one way, each once, stops the build", {
  # An option undeclared, or declared for another column, a separator
  # without its space, and an option twice.
  cases <- list(c(FRUREC = "Additional Training, Synthetic Option"), c(FRUREC = "Other"),
                c(FRUREC = "Additional Training,Refer to FRU Panel"), c(DISTRICT_MEM_RECOMMEND = "Other, Other"))
  for (case in cases) {
    bad <- reviews()
    bad$p583646[[2L]][[names(case)]] <- unname(case)
    files <- trr(reports(), review = bad)
    expect_error(force_review$build(files), "is not a join of its declared options in exactly one way",
                 fixed = TRUE)
    unlink(dirname(files$report[[1L]]), recursive = TRUE)
  }
})

# A status row of report `id`, with further values named by raw column. A
# value not given is blank.
status_row <- function(id, status, time, first = NULL, last = NULL, ...) {
  list(TRR_REPORT_ID = id, STATUS = status, STATDATETIME = time, FIRST_NME = first, LAST_NME = last, ...)
}

# The reports of `detail_reports()`, with the officer of 7700001 named and
# that of 7700004 redacted in p583646.
status_reports <- function() {
  all <- detail_reports()
  all$p583646[[1L]] <- c(all$p583646[[1L]], list(POFIRST = "TESTFIRST-B", POLAST = "TESTLAST-B"))
  all$p583646[[4L]] <- c(all$p583646[[4L]], list(POFIRST = "REDACTED", POLAST = "REDACTED"))
  all
}

# An older member listed with first name, last name and appointment date.
older_member <- function(id, status, time, first, last, appointed, star = NULL, rank = NULL, age = "47") {
  status_row(id, status, time, first, last, APPOINTED_DATE = appointed, STAR = star, RANK = rank, SEX = "M",
             MEMBERRACE = "R-T", MEMBERAGE = age)
}

# p583646 writes the last name in `FIRST_NME` and the first name in
# `LAST_NME`: the officer of 7700001 submits it, a redacted member approves
# it, and a member without an alias submits 7700002. p461899 and p046360
# list 7700005, p456008 and p046360 list 7700006, and p046360 lists 7700009,
# which is in no report file. In p456008, A submits 7700003 and reviews and
# approves it twice, each time with two stars, the review with two ranks; C
# without an alias of the first name submits 7700006, a month after the
# incident; and B submits 7700007.
statuses <- function() {
  a <- c("TESTFIRST-A", "TESTLAST-A", "2001-01-01")
  member <- function(id, status, time, who, ...) older_member(id, status, time, who[[1L]], who[[2L]], who[[3L]], ...)
  list(
    p583646 = list(
      status_row("7700001", "SUBMITTED", "2018-01-05T11:00:00", "TESTLAST-B", "TESTFIRST-B", TRR_STATUS = "SUBMITTED",
                 MI = "Q", YEAROFBIRTH = "1971", APPOINTED_DATE = "2002-Feb-02", RANK = "9161",
                 UNIT_AT_INCIDENT = "U-T1", SEX = "M", MEMBERRACE = "R-T"),
      status_row("7700001", "APPROVED", "2018-01-06T09:00:00", "REDACTED", "REDACTED", TRR_STATUS = "APPROVED",
                 MI = "REDACTED", YEAROFBIRTH = "1960", APPOINTED_DATE = "REDACTED", RANK = "9173",
                 UNIT_AT_INCIDENT = "REDACTED", SEX = "F", MEMBERRACE = "R-T"),
      status_row("7700002", "SUBMITTED", "2018-01-05T12:00:00", "TESTLAST-Z", "TESTFIRST-Z", TRR_STATUS = "SUBMITTED",
                 YEAROFBIRTH = "1975", APPOINTED_DATE = "2005-Mar-03", RANK = "9161", UNIT_AT_INCIDENT = "U-T2")
    ),
    p461899 = list(member("7700005", "SUBMITTED", "2018-01-05T11:00:00", a, "990001", "OFFICER")),
    p456008 = list(
      member("7700003", "SUBMITTED", "2018-01-05T11:00:00", a, "990001", "OFFICER"),
      member("7700003", "REVIEWED", "2018-01-05T12:00:00", a, "990001", "SERGEANT"),
      member("7700003", "REVIEWED", "2018-01-05T12:00:00", a, "990002", "OFFICER"),
      member("7700003", "APPROVED", "2018-01-05T13:00:00", a, "990001", "LIEUTENANT"),
      member("7700003", "APPROVED", "2018-01-05T13:00:00", a, "990002", "LIEUTENANT"),
      member("7700006", "SUBMITTED", "2018-02-05T11:00:00", c("TESTFIRST-X", "TESTLAST-C", "2003-03-03"), "990003"),
      member("7700007", "SUBMITTED", "2018-01-05T11:00:00", c("TESTFIRST-B", "TESTLAST-B", "2002-02-02"))
    ),
    p046360 = list(member("7700005", "SUBMITTED", "2018-01-05T11:00:00", a, "990001", "OFFICER"),
                   member("7700006", "SUBMITTED", "2018-01-05T11:00:00", a, "990001", "OFFICER"),
                   member("7700009", "SUBMITTED", "2018-01-05T11:00:00", a, "990001", "OFFICER"))
  )
}

# The officer lookup: A, B with the middle initial Q and birth year 1971, a
# namesake of B with the appointment date of B and another birth year, and C.
status_officers <- function() {
  pl$DataFrame(
    first_name = c("TESTFIRST-A", "TESTFIRST-B", "TESTFIRST-B", "TESTFIRST-C"),
    middle_initial = c(NA, "Q", NA, NA),
    last_name = c("TESTLAST-A", "TESTLAST-B", "TESTLAST-B", "TESTLAST-C"),
    appointed = as.Date(c("2001-01-01", "2002-02-02", "2002-02-02", "2003-03-03")),
    yob = c(1970L, 1971L, 1980L, 1972L),
    uid = id16(c(1, 2, 4, 3)), uid_reason = "officer_profile", uid_status = "resolved"
  )
}

# The keyed status stage of the status rows `raw`, as `_targets.R` builds it
# from the declaration in `proc/spec.R`, with the officer lookup and the
# badge history of `root`: C holds star 990003 in January 2018 only.
keyed_status <- function(raw, root) {
  s <- spec$get("force_status")
  write_at(status_officers(), root, spec$officer_path())
  write_at(badge_rows(list(list("990003", id16(3), "2018-01-01", "2018-01-31"))), root, spec$badge_path())
  path <- write_at(raw, root, spec$stage_path(s, "raw"))
  join <- uid$join(path, s$on, officer_path = file.path(root, spec$officer_path()),
                   badge_path = file.path(root, spec$badge_path()), badge_dates = s$badge_consumer$dates,
                   partition = s$partition)
  repeats$drop(join, resolved = TRUE, vary = s$keyed_vary)
}

status_output <- c("force_id", "release", "status", "trr_status", "dt", "first_name", "middle_initial", "last_name",
                   "star", "rank", "unit", "gender", "race", "age", "yob", "appointed", "incident_date")

test_that("both status layouts read into one schema, from the newest release that lists a report", {
  files <- trr(status_reports(), status = statuses())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  frame <- force_status$build(files)$collect()
  expect_identical(names(frame), status_output)
  types <- vapply(frame$schema, format, "")
  expect_identical(unname(types[c("dt", "appointed", "incident_date", "age", "yob", "star")]),
                   c("Datetime(time_unit='us', time_zone=NULL)", "Date", "Date", "Int32", "Int32", "String"))
  got <- rows(frame$lazy(), "force_id", "status", "dt", "star")
  # 7700005 from p461899, not p046360, 7700006 from p456008, and no row of
  # 7700009, which is in no report file.
  expect_identical(paste(got$force_id, got$release, got$status), c(
    "7700001 p583646 APPROVED", "7700001 p583646 SUBMITTED", "7700002 p583646 SUBMITTED",
    "7700003 p456008 APPROVED", "7700003 p456008 APPROVED", "7700003 p456008 REVIEWED", "7700003 p456008 REVIEWED",
    "7700003 p456008 SUBMITTED", "7700005 p461899 SUBMITTED", "7700006 p456008 SUBMITTED",
    "7700007 p456008 SUBMITTED"
  ))
  # The older layout has no trr_status, middle initial, unit or birth year,
  # and p583646 no star or age.
  old <- got[got$release != "p583646", ]
  new <- got[got$release == "p583646", ]
  expect_true(all(is.na(c(old$trr_status, old$middle_initial, old$unit, old$yob))))
  expect_true(all(is.na(c(new$star, new$age))))
  expect_identical(old$age[[1L]], 47L)
  expect_identical(new$yob[new$status == "SUBMITTED"], c(1971L, 1975L))
  expect_identical(format(new$appointed[new$force_id == "7700002"]), "2005-03-03")
  expect_identical(format(old$appointed[[1L]]), "2001-01-01")
  # The status time, and the incident date of the report in the row's release.
  expect_identical(got$dt[got$force_id == "7700006"], "2018-02-05 11:00")
  expect_identical(format(unique(got$incident_date)), "2018-01-05")
  # The rows read, the row of 7700009 left out and the redacted member, by
  # release, from the newest.
  expect_identical(force_status$tally(files), c(
    `p583646: rows read` = 3, `p583646: rows left out: report in no report file` = 0,
    `p583646: rows with a redacted member` = 1,
    `p461899: rows read` = 1, `p461899: rows left out: report in no report file` = 0,
    `p461899: rows with a redacted member` = 0,
    `p456008: rows read` = 7, `p456008: rows left out: report in no report file` = 0,
    `p456008: rows with a redacted member` = 0,
    `p046360: rows read` = 3, `p046360: rows left out: report in no report file` = 1,
    `p046360: rows with a redacted member` = 0
  ))
})

test_that("p583646 names are swapped back, and the build stops when they are not swapped", {
  files <- trr(status_reports(), status = statuses())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  got <- rows(force_status$build(files), "force_id", "status")
  new <- got[got$release == "p583646" & got$status == "SUBMITTED", ]
  expect_identical(paste(new$first_name, new$last_name), c("TESTFIRST-B TESTLAST-B", "TESTFIRST-Z TESTLAST-Z"))
  old <- got[got$force_id == "7700003" & got$status == "SUBMITTED", ]
  expect_identical(c(old$first_name, old$last_name), c("TESTFIRST-A", "TESTLAST-A"))
  expect_identical(force_status$swap,
                   list(release = "p583646", guard = c(status = "SUBMITTED", trr_status = "SUBMITTED")))
  # The guard reads the submissions alone: an approver of 7700001 with the
  # names of its officer as labelled does not count.
  approver <- statuses()
  approver$p583646 <- c(approver$p583646, list(status_row("7700001", "APPROVED", "2018-01-06T10:00:00", "TESTFIRST-B",
                                                          "TESTLAST-B", TRR_STATUS = "APPROVED")))
  files <- trr(status_reports(), status = approver)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE), add = TRUE)
  expect_identical(nrow(rows(force_status$build(files), "force_id", "status")), 12L)
  # The same file with the names as labelled: the officer of 7700001 has the
  # names of its submission as labelled, and the report of 7700002 names no
  # officer, so the rule would read them wrong. A redacted member who submits
  # 7700002 has no names to compare and is not counted.
  labelled <- statuses()
  labelled$p583646[[1L]][c("FIRST_NME", "LAST_NME")] <- list("TESTFIRST-B", "TESTLAST-B")
  labelled$p583646 <- c(labelled$p583646, list(status_row("7700002", "SUBMITTED", "2018-01-05T13:00:00", "REDACTED",
                                                          "REDACTED", TRR_STATUS = "SUBMITTED")))
  files <- trr(status_reports(), status = labelled)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE), add = TRUE)
  expect_error(force_status$build(files),
               paste("the names of the p583646 status file do not read as swapped: of its 2 rows of a named member",
                     "who submits a report, 0 have the names of the report's officer with the names swapped and 1 as",
                     "labelled"), fixed = TRUE)
})

test_that("a redacted member has null names, appointment date and unit, and a null uid", {
  files <- trr(status_reports(), status = statuses())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  raw <- force_status$build(files)$collect()
  got <- rows(raw$lazy(), "force_id", "status")
  redacted <- got[got$force_id == "7700001" & got$status == "APPROVED", ]
  expect_true(all(is.na(unlist(redacted[c("first_name", "middle_initial", "last_name", "appointed", "unit")]))))
  expect_identical(list(redacted$rank, redacted$gender, redacted$yob), list("9173", "F", 1960L))
  expect_identical(force_status$redaction$token, "REDACTED")
  root <- tempfile("cpad-status-")
  on.exit(unlink(root, recursive = TRUE), add = TRUE)
  keyed <- rows(keyed_status(raw, root), "force_id", "status")
  row <- keyed[keyed$force_id == "7700001" & keyed$status == "APPROVED", ]
  expect_identical(c(row$uid, row$uid_status, row$uid_reason), c(NA, "unmatched", "incomplete_officer_key"))
})

test_that("a status value that does not parse, or a report only another release lists, stops the build", {
  cases <- list(list(release = "p456008", row = 1L, field = "STATDATETIME", value = "2018-01-05 11:00:00",
                     message = "`dt` hold values that do not parse"),
                list(release = "p456008", row = 1L, field = "APPOINTED_DATE", value = "01/01/2001",
                     message = "`appointed` hold values that do not parse"),
                list(release = "p583646", row = 3L, field = "APPOINTED_DATE", value = "2005-03-03 00:00",
                     message = "`appointed` hold values that do not parse"),
                list(release = "p456008", row = 1L, field = "MEMBERAGE", value = "4X", message = "could not parse"),
                list(release = "p583646", row = 3L, field = "YEAROFBIRTH", value = "1975.5",
                     message = "could not parse"))
  for (case in cases) {
    bad <- statuses()
    bad[[case$release]][[case$row]][[case$field]] <- case$value
    files <- trr(status_reports(), status = bad)
    expect_error(force_status$build(files)$collect(), case$message, fixed = TRUE)
    unlink(dirname(files$report[[1L]]), recursive = TRUE)
  }
  elsewhere <- statuses()
  elsewhere$p046360 <- c(elsewhere$p046360, list(older_member("7700003", "SUBMITTED", "2018-01-05T11:00:00",
                                                              "TESTFIRST-A", "TESTLAST-A", "2001-01-01")))
  files <- trr(status_reports(), status = elsewhere)
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  expect_error(force_status$build(files)$collect(),
               "1 rows have a report that only the report file of another release lists", fixed = TRUE)
})

test_that("members resolve by their release's name key, then by star and incident date, and two stars are one row", {
  files <- trr(status_reports(), status = statuses())
  on.exit(unlink(dirname(files$report[[1L]]), recursive = TRUE))
  root <- tempfile("cpad-status-")
  on.exit(unlink(root, recursive = TRUE), add = TRUE)
  keyed <- keyed_status(force_status$build(files)$collect(), root)
  got <- rows(keyed, "force_id", "status")
  # The keyed stage drops the names, and the UID columns come last.
  expect_identical(names(got), c(setdiff(status_output, c("first_name", "middle_initial", "last_name", "yob")),
                                 "uid", "uid_status", "uid_reason"))
  member <- function(id, status) got[got$force_id == id & got$status == status, ]
  # An older member resolves by first name, last name and appointment date
  # alone, in p456008 and p461899, and B, whose namesake has another birth
  # year, is ambiguous there. In p583646, B resolves on the full key.
  expect_identical(member("7700003", "SUBMITTED")$uid, id16(1))
  expect_identical(member("7700005", "SUBMITTED")$uid, id16(1))
  expect_identical(c(member("7700007", "SUBMITTED")$uid, member("7700007", "SUBMITTED")$uid_reason),
                   c(NA, "multiple_uid_candidates"))
  expect_identical(member("7700001", "SUBMITTED")$uid, id16(2))
  expect_identical(member("7700002", "SUBMITTED")$uid_reason, "no_officer_candidate")
  # C has no alias with the first name, and holds the star on the incident
  # date, not on the status date.
  expect_identical(unlist(member("7700006", "SUBMITTED")[c("uid", "uid_status", "uid_reason")], use.names = FALSE),
                   c(id16(3), "resolved", "badge_date"))
  expect_identical(spec$get("force_status")$badge_consumer, list(dates = "incident_date", floor = 0.995))
  # A, listed twice in one review and in one approval with two stars, is one
  # row each, with the star null and the rank null where the two differ.
  review <- member("7700003", "REVIEWED")
  approval <- member("7700003", "APPROVED")
  expect_identical(c(nrow(review), nrow(approval)), c(1L, 1L))
  expect_identical(c(review$star, review$rank, approval$star, approval$rank), c(NA, NA, NA, "LIEUTENANT"))
  expect_identical(c(review$uid, approval$uid), id16(c(1, 1)))
  # The declared key holds among the rows with a uid.
  key <- spec$get("force_status")$unique
  expect_identical(key, c("force_id", "status", "trr_status", "dt", "uid"))
  resolved <- got[!is.na(got$uid), key]
  expect_identical(anyDuplicated(resolved), 0L)
  # The table sorts by report and time, refers to its report, and its
  # importer's counts go to validation.md.
  expect_identical(spec$get("force_status")[c("order", "references", "tally")],
                   list(order = c("force_id", "dt", "status", "trr_status"), references = c(force = "force_id"),
                        tally = TRUE))
})

test_that("the status members feed neither the officer lookup nor the badge history", {
  s <- spec$get("force_status")
  expect_true(isFALSE(s$lookup))
  expect_true(!"force_status" %in% vapply(spec$lookup_sources(), function(x) x$name, ""))
  expect_identical(s$badge_evidence, NULL)
  observed <- Filter(function(x) identical(x$badge_evidence$kind, "observed"), spec$sources())
  expect_identical(vapply(observed, function(x) x$name, ""), c("assignment", "stop"))
  # In the pipeline, the lookup and the badge history take no status target,
  # and the keyed status stage reads both.
  home <- setwd(normalizePath(if (file.exists("_targets.R")) "." else ".."))
  on.exit(setwd(home))
  commands <- targets::tar_manifest(names = c("officer_parquet", "badge_parquet", "keyed_force_status"))
  command <- stats::setNames(gsub("[[:space:]]", "", commands$command), commands$name)
  expect_true(!any(grepl("force_status", command[c("officer_parquet", "badge_parquet")], fixed = TRUE)))
  expect_true(all(vapply(c("officer_path=officer_parquet", "badge_path=badge_parquet"), grepl, logical(1),
                         command[["keyed_force_status"]], fixed = TRUE)))
})
