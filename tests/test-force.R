options(box.path = normalizePath(if (file.exists("proc/force_files.R")) "." else ".."))
box::use(
  polars[pl], proc/force_files, proc/releases, proc/spec,
  import/force, import/force_action, import/force_charge, import/force_discharge, import/force_review,
  import/force_weapon,
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

# Synthetic TRR files: every report ID, RD, CB and event number, statute,
# description, make, model and caliber is made up. No released row of a TRR
# file has an ID from 7700000 to 7700099 or from 9700000 to 9700099.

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

# The raw columns that the files of p583646 lack.
lacking <- list(discharge = c("WEAPON_TYPE_DESCR", "FIREARM_BARREL_LENGTH", "FIREARM_CALIBER"),
                weapon = "FIREARM_CALIBER")

# The files of `table` under `dir`, one per release of `rows` (rows named by
# release), named and laid out as the packets name and lay them out.
release_files <- function(dir, table, rows) {
  vapply(names(rows), function(release) {
    number <- switch(table, report = if (release == "p583646") "1" else "0", action = "2", charge = "4",
                     discharge = "3", weapon = "5", review = "7")
    absent <- if (release == "p583646") lacking[[table]] else character()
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
