options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  import/force_public, import/force_public_force, polars[pl], proc/force_files, proc/officer, proc/repeats,
  proc/spec, proc/uid,
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

# Every value below is synthetic: report, RD, CB and event numbers, names,
# stars and dates are made up.

# A CSV of the public reports with the released header, the columns of
# `force_public$columns()` and the PTB number, which the importer does not
# read, and one line per row of `rows`, lists of values named by raw column.
# Every value is quoted and a value not given is blank, as released.
public_csv <- function(rows, path = tempfile(fileext = ".csv")) {
  header <- append(names(force_public$columns()$public), "MEMBER_PTB_NO", after = 40L)
  field <- function(x) paste0('"', gsub('"', '""', if (is.null(x)) "" else x, fixed = TRUE), '"')
  lines <- vapply(rows, function(r) paste(vapply(header, function(h) field(r[[h]]), ""), collapse = ","), "")
  writeLines(c(paste0('"', header, '"', collapse = ","), lines), path)
  path
}

# A public report row of one officer, by default on 2018-01-05 at 10:30.
public_row <- function(id, rd = "RD-P1", cb = NULL, time = "05-JAN-2018 10:30", first = "TESTALEX",
                       last = "TESTONE", appointed = "2001-02-03", yob = "1975", star = "990001", ...) {
  list(REPORTNO = id, INCIDENTDATETIME = time, RDNo = rd, SUBJECT_CB_NO = cb, MemberFirstName = first,
       MemberLastName = last, APPOINTED_DATE = appointed, MEMBER_BIRTH_YEAR = yob, STAR_AT_INCIDENT = star, ...)
}

public_rows <- function(rows) {
  frame <- force_public$build(list(public = public_csv(rows)))$collect()
  as.data.frame(frame$with_columns(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M")))
}

test_that("the layout parses to the declared columns, without the PTB number, and REPORTNO stays text", {
  empty <- force_public$build(list(public = public_csv(list())))
  expect_identical(nrow(as.data.frame(empty$collect())), 0L)
  stage <- names(empty$collect_schema())
  expect_identical(length(force_public$columns()$public), 140L)
  expect_identical(length(stage), 140L)
  expect_true(!"MEMBER_PTB_NO" %in% names(force_public$columns()$public))
  expect_identical(stage[c(1:2, length(stage))], c("force_public_id", "dt", "subject_masked"))
  expect_true(all(c("weapons_discharged", "assigned_unit", "policy_compliance", "cr") %in% stage))
  expect_true(!any(force_public$discharged$columns %in% stage))

  rows <- public_rows(list(
    public_row("7700001", UNIT = "004", MEMBER_PTB_NO = "999", SUB_BIRTHYEAR = "0091",
               NUM_OF_WEAP_DISCHARGED_OLD_TRR = "2", STREETNAME = " TEST ST "),
    public_row("2018-00001", time = "31-DEC-2018 23:59", UNIT = "610", WEAPON_DISCHRG_COUNT_NEW_TRR = "1"),
    public_row("2018-00002", UNIT = "000", first = " TESTALEX ")
  ))
  expect_identical(rows$force_public_id, c("7700001", "2018-00001", "2018-00002"))
  expect_identical(rows$dt, c("2018-01-05 10:30", "2018-12-31 23:59", "2018-01-05 10:30"))
  expect_equal(rows$appointed, as.Date(rep("2001-02-03", 3)))
  expect_identical(rows$yob, rep(1975L, 3))
  expect_identical(rows$civilian_yob, c(91L, NA, NA))
  expect_identical(rows$assigned_unit, c("4", "610", "0"))
  expect_identical(rows$weapons_discharged, c(2L, 1L, NA))
  expect_identical(rows$street, c("TEST ST", NA, NA))
  # The officer's names stay as released for the UID join, which trims them.
  expect_identical(rows$first_name, c("TESTALEX", "TESTALEX", " TESTALEX "))

  bad <- list(public = public_csv(list(public_row("2018-00003", time = "2018-01-05 10:30"))))
  expect_error(force_public$build(bad), "values of `dt` do not parse", fixed = TRUE)
  both <- list(public = public_csv(list(public_row("2018-00004", NUM_OF_WEAP_DISCHARGED_OLD_TRR = "1",
                                                   WEAPON_DISCHRG_COUNT_NEW_TRR = "1"))))
  expect_error(force_public$build(both), "rows fill both", fixed = TRUE)
})

test_that("J is null in the masked columns, with subject_masked, and stays elsewhere", {
  masked <- public_row("2018-00010", rd = "J", EventNo = "J", SUBJSEX = "J", SUB_RACE = "J", SUB_BIRTHYEAR = "J",
                       SubjectActions = "J", TypeActivityNewTRR = "J", STREETNAME = "J")
  rows <- public_rows(list(masked, public_row("2018-00011", EventNo = "EV-1", SUBJSEX = "MALE")))
  expect_identical(rows$subject_masked, c(TRUE, FALSE))
  expect_identical(rows$rd, c(NA, "RD-P1"))
  expect_identical(rows$event, c(NA, "EV-1"))
  expect_identical(rows$civilian_gender, c(NA, "MALE"))
  expect_identical(rows$civilian_yob, c(NA_integer_, NA_integer_))
  expect_identical(rows$civilian_actions, c(NA_character_, NA_character_))
  # A column outside `masked` keeps a J.
  expect_identical(rows$street, c("J", NA))
  counts <- force_public$tally(list(public = public_csv(list(masked, public_row("2018-00011")))))
  expect_equal(unname(counts[c("rows read", "`J` set to null in `rd`", "`J` set to null in `civilian_zip`")]),
               c(2, 1, 0))
  expect_equal(unname(counts[[2L]]), 1)
})

test_that("Y, N, Yes and No are booleans, blank is null, and another token stops the build", {
  rows <- public_rows(list(
    public_row("2018-00020", MEMBER_ON_DUTY = "Y", SUBJECT_ARMED = "No", NOTIFICATION_OEMC_I = "Yes"),
    public_row("2018-00021", MEMBER_ON_DUTY = "N", SUBJECT_ARMED = "Yes")
  ))
  expect_identical(rows$duty_status, c(TRUE, FALSE))
  expect_identical(rows$civilian_armed, c(FALSE, TRUE))
  expect_identical(rows$notify_oemc, c(TRUE, NA))
  bad <- list(public = public_csv(list(public_row("2018-00022", MEMBER_ON_DUTY = "TRUE"))))
  expect_error(force_public$build(bad), "values of `duty_status` do not parse", fixed = TRUE)
})

test_that("an officer listed twice on a report with two stars is one row, and two officers keep two rows", {
  s <- spec$get("force_public")
  expect_identical(s$keyed_vary, "star")
  expect_true(s$distinct)
  expect_identical(s$unique, c("force_public_id", "uid"))
  # A keyed stage: one officer listed twice with two stars (r1), two officers
  # on one report (r2), and an unresolved officer listed twice (r3), which the
  # keyed stage keeps.
  keyed <- pl$DataFrame(
    force_public_id = c("2018-00030", "2018-00030", "2018-00031", "2018-00031", "2018-00032", "2018-00032"),
    star = c("990001", "990002", "990003", "990004", "990005", "990006"),
    uid = c("u1", "u1", "u2", "u3", NA, NA),
    uid_status = c(rep("resolved", 4), "unmatched", "unmatched"),
    uid_reason = c("officer_profile", "officer_profile", "officer_profile", "badge_date", "no_officer_candidate",
                   "no_officer_candidate")
  )
  kept <- as.data.frame(repeats$drop(keyed$lazy(), resolved = TRUE, vary = s$keyed_vary)$
                          sort("force_public_id", "star", nulls_last = TRUE)$collect())
  expect_identical(kept$force_public_id, c("2018-00030", "2018-00031", "2018-00031", "2018-00032", "2018-00032"))
  expect_identical(kept$star, c(NA, "990003", "990004", "990005", "990006"))
  expect_identical(kept$uid, c("u1", "u2", "u3", NA, NA))
})

# The officer lookup of the aliases `rows`, written with a test key.
lookup_of <- function(rows) {
  dir <- tempfile("force-public-")
  dir.create(dir)
  key <- file.path(dir, "uid.key")
  writeLines(strrep("a", 64), key)
  stage <- file.path(dir, "stage.parquet")
  pl$DataFrame(!!!as.list(rows))$write_parquet(stage)
  path <- file.path(dir, "lookup.parquet")
  officer$generate_key(c(force = stage), uid_key_path = key)$collect()$write_parquet(path)
  path
}

test_that("the officers join by name, then by star and date, then on the key without the birth year", {
  s <- spec$get("force_public")
  expect_identical(s$on, c("first_name", "last_name", "appointed", "yob"))
  expect_identical(s$badge_consumer, list(dates = "dt", floor = 0.995))
  expect_true(s$yob_fallback)
  expect_true(isFALSE(s$lookup))
  expect_true(is.null(s$appointed_by))
  # Officers A and B, and namesakes C1 and C2 appointed on one day. B holds
  # star 990002 through 2026.
  path <- lookup_of(data.frame(
    first_name = c("TESTA", "TESTB", "TESTC", "TESTC"), middle_initial = c("Q", "R", "S", "T"),
    last_name = c("TESTONE", "TESTTWO", "TESTTHREE", "TESTTHREE"),
    appointed = as.Date(c("2001-02-03", "2002-02-03", "2003-02-03", "2003-02-03")),
    yob = c(1975L, 1976L, 1977L, 1978L)
  ))
  map <- as.data.frame(pl$read_parquet(path))
  id <- function(mi) map$uid[map$middle_initial %in% mi]
  badge <- tempfile(fileext = ".parquet")
  badge_rows(list(list("990002", id("R"), "2010-01-01", "2026-12-31", "2026-12-31")))$write_parquet(badge)
  # 1: A by name. 2: A with another birth year: on the key without it. 3: B
  # with another birth year and B's star: by star and date, which comes
  # first. 4: C with a third birth year: two officers without it. 5: no such
  # officer. 6: A with another appointment date: no alias.
  rows <- data.frame(
    row = 1:6, first_name = c("TESTA", "testa ", "TESTB", "TESTC", "TESTZ", "TESTA"),
    last_name = c("TESTONE", "TESTONE", "TESTTWO", "TESTTHREE", "TESTONE", "TESTONE"),
    appointed = as.Date(c("2001-02-03", "2001-02-03", "2002-02-03", "2003-02-03", "2001-02-03", "2009-02-03")),
    yob = c(1975L, 1980L, 1981L, 1982L, 1975L, 1975L), star = c("990001", NA, "990002", NA, NA, NA),
    dt = as.POSIXct("2020-06-01 10:00", tz = "UTC")
  )
  table <- tempfile(fileext = ".parquet")
  pl$DataFrame(!!!as.list(rows))$with_columns(pl$col("dt")$dt$replace_time_zone(NULL))$write_parquet(table)
  join <- function(...) {
    as.data.frame(uid$join(table, s$on, officer_path = path, badge_path = badge, badge_dates = "dt", ...)$
                    sort("row")$collect())
  }
  plain <- join()
  # The name key matches A's alias and the one the lookup derives without
  # the middle initial, so its reason is officer_aliases.
  expect_identical(plain$uid_reason, c("officer_aliases", "no_officer_candidate", "badge_date",
                                       rep("no_officer_candidate", 3)))
  full <- join(yob_fallback = TRUE)
  expect_identical(full$uid, c(id("Q"), id("Q"), id("R"), NA, NA, NA))
  expect_identical(full$uid_status, c(rep("resolved", 3), rep("unmatched", 3)))
  expect_identical(full$uid_reason, c("officer_aliases", uid$birth_year_reason, "badge_date",
                                      rep("no_officer_candidate", 3)))
  expect_identical(uid$birth_year_reason, "birth_year_mismatch")
  # The rows keep their appointment date, and the names and birth year go.
  expect_equal(full$appointed, rows$appointed)
  expect_true(!any(c("first_name", "last_name", "yob") %in% names(full)))
})

test_that("yob_fallback needs a regular join on names, appointment date and birth year, without partition", {
  base <- list(name = "x", key = "regular", on = c("first_name", "last_name", "appointed", "yob"),
               event = FALSE, order = "x_id", yob_fallback = TRUE)
  expect_true(spec$check_sources(list(base))[[1L]]$yob_fallback)
  expect_identical(spec$check_sources(list(base[setdiff(names(base), "yob_fallback")]))[[1L]]$yob_fallback, FALSE)
  message <- "declares `yob_fallback` without a regular UID join"
  expect_error(spec$check_sources(list(modifyList(base, list(on = c("first_name", "last_name", "yob"))))),
               message, fixed = TRUE)
  expect_error(spec$check_sources(list(modifyList(base, list(key = "none")))), message, fixed = TRUE)
  expect_error(spec$check_sources(list(modifyList(base, list(yob_fallback = "yes")))),
               "declares `yob_fallback`, which must be TRUE or FALSE.", fixed = TRUE)
  parted <- modifyList(base, list(partition = "release", on = list(a = base$on)))
  expect_error(spec$check_sources(list(parted)), message, fixed = TRUE)
})

# A force report file of `release` with the header of the report files, one
# line per row of `rows`, lists of values named by raw column.
report_csv <- function(dir, release, rows) {
  header <- names(force_files$columns("report")[[1L]])
  field <- function(x) if (is.null(x)) "" else paste0('"', gsub('"', '""', x, fixed = TRUE), '"')
  lines <- vapply(rows, function(r) paste(vapply(header, function(h) field(r[[h]]), ""), collapse = ","), "")
  path <- file.path(dir, sprintf("%s_%s.csv", release, if (release == "p583646") "1" else "0"))
  writeLines(c(paste0('"', header, '"', collapse = ","), lines), path)
  path
}

# A force report on 2018-01-05 at `time`, as `release` writes it.
report_row <- function(release, id, rd, cb = NULL, time = "1030", first = "TESTALEX", last = "TESTONE",
                       appointed = "2001-02-03", yob = "1975") {
  when <- if (release == "p583646") list(DATETIME = paste("2018-Jan-05", time)) else {
    list(DTE = "2018-01-05", TMEMIL = time)
  }
  c(list(TRR_REPORT_ID = id, RD_NO = rd, SUBJECT_CB_NO = cb, POFIRST = first, POLAST = last,
         APPOINTED_DATE = appointed, POYRofBIRTH = yob), when)
}

# The link importer's `files`: the public reports and the force reports.
link_files <- function(public, p583646, p456008) {
  dir <- tempfile("force-public-force-")
  dir.create(dir)
  list(public = public_csv(public, file.path(dir, "TRRs_2018_test.csv")),
       report = c(report_csv(dir, "p583646", p583646), report_csv(dir, "p456008", p456008)))
}

test_that("a public report links by number and time, or by RD, date and officer, once on each side", {
  expect_identical(spec$get("force_public_force")$references,
                   c(force_public = "force_public_id", force = "force_id"))
  b <- list(first = "TESTB", last = "TESTTWO", appointed = "2002-02-03", yob = "1976")
  officer_b <- function(f, ...) do.call(f, c(list(...), b))
  files <- link_files(
    public = list(
      # By number and time, and a number of a force report at another time.
      public_row("7700001", rd = "RD-A1"),
      public_row("7700002", rd = "RD-A2-OTHER", time = "05-JAN-2018 11:00"),
      # 2018-00010 is the only best of 7700007 and links first. 2018-00011
      # agrees with 7700007 on time and CB, by appointment date and birth
      # year, and with 7700008 on time and name: it links to 7700008 once
      # 7700007 is linked. The CB numbers agree without the leading zero.
      public_row("2018-00010", rd = "RD-T7", cb = "012345"),
      public_row("2018-00011", rd = "RD-T7", cb = "12345", first = "TESTALEXX"),
      # Two public reports of one officer, time and RD tie for 7700013, so
      # neither links.
      officer_b(public_row, id = "2018-00013", rd = "RD-T3"),
      officer_b(public_row, id = "2018-00014", rd = "RD-T3"),
      # Officers that disagree, and a redacted force officer, who agrees.
      public_row("2018-00015", rd = "RD-T5"),
      public_row("2018-00016", rd = "RD-T6", time = "05-JAN-2018 09:00"),
      # The masked RD links to nothing.
      public_row("2018-00017", rd = "J", EventNo = "J")
    ),
    p583646 = list(
      report_row("p583646", "7700007", "RD-T7", "12345"),
      report_row("p583646", "7700008", "RD-T7", "99999", first = "TESTALEXX", appointed = "2003-01-01",
                 yob = "1980"),
      officer_b(report_row, release = "p583646", id = "7700013", rd = "RD-T3"),
      officer_b(report_row, release = "p583646", id = "7700015", rd = "RD-T5"),
      report_row("p583646", "7700016", "RD-T6", first = "REDACTED", last = "REDACTED", appointed = NULL),
      report_row("p583646", "7700017", NULL)
    ),
    p456008 = list(report_row("p456008", "7700001", "RD-A1"), report_row("p456008", "7700002", "RD-A2"))
  )
  links <- as.data.frame(force_public_force$build(files)$collect())
  links <- links[order(links$force_public_id), ]
  expect_identical(names(links), c("force_public_id", "force_id", "source"))
  expect_identical(links$force_public_id, c("2018-00010", "2018-00011", "2018-00016", "7700001"))
  expect_identical(links$force_id, c("7700007", "7700008", "7700016", "7700001"))
  expect_identical(links$source, c("incident", "incident", "incident", "id"))
  expect_true(!anyDuplicated(links$force_id))
  counts <- force_public_force$tally(files)
  expect_equal(unname(counts), c(1, 1, 3, 2, 1, 2, 1))
  expect_identical(names(counts)[[2L]],
                   "public reports whose number is a force report's without a row at its time")
})
