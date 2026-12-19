options(box.path = normalizePath(if (file.exists("proc/identity.R")) "." else ".."))
box::use(
  polars[pl], proc/diagnostics, proc/identity, proc/identity_review, proc/officer, proc/spec,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_match, expect_true,
           test_that]
)

# Lookup aliases written directly, with the columns the module reads.
alias <- function(first, last, appointed, yob, uid, middle = NA_character_, reason = "officer_profile") {
  data.frame(first_name = first, middle_initial = middle, last_name = last,
             appointed = as.Date(appointed), yob = as.integer(yob), uid = uid, uid_reason = reason)
}

write_lookup <- function(rows, root) {
  write_at(pl$DataFrame(!!!as.list(rows))$with_columns(
    pl$col("middle_initial")$cast(pl$String), pl$col("uid")$cast(pl$String),
    pl$Series("uid_sources", rep(list("roster"), nrow(rows)))$cast(pl$List(pl$String))
  ), root, identity_review$files$officer)
}

# Badge rows: star, uid, start, end (NA for an open interval) and as_of.
write_badge <- function(rows, root) write_at(badge_rows(rows), root, spec$badge_path())

# Event tables with `uid` and `dt`, and the force reports' `force_id`. The
# other columns are those the diagnostics read, the tickets' `uid_status` and
# agency among them, with the raw stages of the force reports, in one release,
# and of the accused officers of complaints, and the other complaint tables,
# empty.
write_events <- function(force, root, events = data.frame(uid = character(), dt = character())) {
  as_frame <- function(rows) {
    pl$DataFrame(!!!as.list(rows))$with_columns(
      pl$col("uid")$cast(pl$String),
      pl$col("dt")$cast(pl$String)$str$to_datetime("%Y-%m-%d %H:%M"),
      pl$lit(NA_character_)$alias("aid"), pl$lit(NA)$cast(pl$Boolean)$alias("strict"),
      pl$lit("no_assignment_records")$alias("aid_match_status"),
      !!!lapply(c("arrest_id", "rd", "cr"), function(name) pl$lit(NA_character_)$alias(name))
    )
  }
  text <- function(...) pl$DataFrame(!!!sapply(c(...), function(name) character(), simplify = FALSE))
  tables <- list(complaint = text("complaint_id", "system"),
                 complaint_penalty = text("accused_id", "system", "stage", "penalty"),
                 complaint_force = text("complaint_id", "system", "force_id", "cb", "rd", "source"))
  for (name in names(tables)) write_at(tables[[name]], root, spec$final_path(name))
  accused <- spec$accused_source()
  for (s in Filter(function(s) isTRUE(s$event), spec$sources())) {
    rows <- if (identical(s$name, "force")) force else events
    frame <- as_frame(rows)
    if (identical(s$name, "force")) {
      write_at(frame$select("force_id", pl$lit("p046360")$alias("release")), root, spec$stage_path(s, "raw"))
    }
    if (identical(s$name, "ticket")) {
      frame <- frame$with_columns(pl$lit("resolved")$alias("uid_status"), pl$lit("CPD")$alias("agency"))
    }
    if (identical(s$name, accused$name)) {
      frame <- frame$with_columns(
        pl$lit("clear")$alias("system"), pl$lit("officer_profile")$alias("uid_reason"),
        pl$lit(FALSE)$alias("midnight"), pl$col("dt")$dt$date()$alias("incident_start")
      )
      write_at(frame$select("system", pl$lit("ALPHA")$alias("first_name"),
                            pl$lit("ONE")$alias("last_name"), pl$lit(FALSE)$alias("name_placeholder")),
               root, spec$stage_path(s, "raw"))
    }
    if (!is.null(s$badge_consumer) && !spec$nameless(s)) frame <- consumer_columns(frame, s)
    write_at(frame, root, spec$stage_path(s, "event"))
  }
  for (s in Filter(function(s) !isTRUE(s$event), identity$consumer_sources())) {
    write_consumer(s$name, data.frame(uid = character(), star = character(), date = character()), root)
  }
}

# The columns that the consumer signal reads on the event table of a badge
# consumer: a null star and `uid_reason` where absent, and its dates from `dt`.
consumer_columns <- function(frame, s) {
  have <- names(frame)
  frame$with_columns(!!!c(
    if (!"star" %in% have) list(pl$lit(NA_character_)$alias("star")),
    if (!"uid_reason" %in% have) list(pl$lit("officer_profile")$alias("uid_reason")),
    lapply(setdiff(s$badge_consumer$dates, have), function(d) pl$col("dt")$dt$date()$alias(d))
  ))
}

# The last stage of the badge consumer `name` with the rows `rows`: `uid`,
# `star` and `date`, each of the consumer's dates, and `uid_reason`,
# `officer_profile` unless given.
write_consumer <- function(name, rows, root) {
  s <- spec$get(name)
  reason <- if (is.null(rows$uid_reason)) rep("officer_profile", nrow(rows)) else rows$uid_reason
  frame <- pl$DataFrame(uid = as.character(rows$uid), uid_reason = as.character(reason),
                        star = as.character(rows$star), date = as.Date(rows$date))$
    with_columns(!!!lapply(s$badge_consumer$dates, function(d) pl$col("date")$alias(d)))
  if (!"date" %in% s$badge_consumer$dates) frame <- frame$drop("date")
  write_at(frame, root, spec$stage_path(s, utils::tail(spec$stages(s), 1L)))
}

# Shifts: `uid` and `date`, each from midnight for 8 hours or for `hours`,
# `present_for_duty` from `present`, true by default, and no `aid`.
write_shifts <- function(rows, root) {
  shift <- Filter(function(s) isTRUE(s$shift), spec$sources())[[1L]]
  start <- pl$col("date")$cast(pl$Datetime("us"))
  hours <- if (is.null(rows$hours)) rep(8, nrow(rows)) else rows$hours
  present <- if (is.null(rows$present)) rep(TRUE, nrow(rows)) else rows$present
  write_at(pl$DataFrame(uid = rows$uid, date = as.Date(rows$date), hours = hours,
                           present_for_duty = present)$with_columns(
    pl$col("uid")$cast(pl$String), start$alias("dt_start"),
    (start + pl$duration(hours = pl$col("hours")))$alias("dt_end"), pl$lit(NA_character_)$alias("aid")
  )$drop("hours"), root, spec$stage_path(shift, "shift"))
}

force_rows <- function(...) {
  rows <- list(...)
  data.frame(force_id = vapply(rows, `[[`, "", 1), uid = vapply(rows, `[[`, "", 2),
             dt = "2012-03-01 10:00")
}

# Candidates: u1/u2 differ in last name and share two stars; u3/u4 differ in
# appointment date, u4's interval open; u5/u6 are unrelated and hand a star
# over on one day; u7/u8 differ in first name and share a force report;
# u9/u10 agree on nothing and share two; u11/u12 differ in birth year and
# share a star and a report; u13/u14 agree on everything; u15/u16 lack a birth
# year, which never matches. A holder without a UID overlaps u1. u3/u4 and
# u13/u14 also share a name and birth year on one alias each, and u11/u12 a
# name and appointment date.
officers <- function() {
  rbind(
    alias("ALPHA", "ONE", "2000-01-01", 1970, id16(1), "Q"), alias("ALPHA", "ONE", "2000-01-01", 1970, id16(1)),
    alias("ALPHA", "OTHER", "2000-01-01", 1970, id16(2)),
    alias("BRAVO", "TWO", "2001-01-01", 1971, id16(3), reason = "clear_employee"),
    alias("BRAVO", "TWO", "2001-02-01", 1971, id16(4), reason = "clear_employee"),
    alias("CHARLIE", "THREE", "2002-01-01", 1972, id16(5)), alias("DELTA", "FOUR", "2003-01-01", 1973, id16(6)),
    alias("ECHO", "FIVE", "2004-01-01", 1974, id16(7)), alias("FOXTROT", "FIVE", "2004-01-01", 1974, id16(8)),
    alias("GOLF", "SIX", "2005-01-01", 1975, id16(9)), alias("HOTEL", "SEVEN", "2006-01-01", 1976, id16(10)),
    alias("INDIA", "EIGHT", "2007-01-01", 1977, id16(11)), alias("INDIA", "EIGHT", "2007-01-01", 1978, id16(12)),
    alias("JULIET", "NINE", "2008-01-01", 1979, id16(13)), alias("JULIET", "NINE", "2008-01-01", 1979, id16(14)),
    alias("KILO", "TEN", "2009-01-01", NA, id16(15)), alias("KILO", "TEN", "2009-02-01", NA, id16(16))
  )
}

held <- function() {
  list(
    list("100", id16(1), "2010-01-01", "2010-12-31"), list("100", id16(2), "2010-06-01", "2011-06-30"),
    list("100", NA, "2010-02-01", "2010-03-01"),
    list("101", id16(1), "2012-01-01", "2012-01-20"), list("101", id16(2), "2012-01-11", "2012-03-01"),
    list("200", id16(3), "2009-01-01", "2010-12-31"), list("200", id16(4), "2010-12-01", NA, "2011-01-10"),
    list("300", id16(5), "2005-01-01", "2010-03-01"), list("300", id16(6), "2010-03-01", "2015-01-01"),
    list("400", id16(11), "2010-01-01", "2010-12-31"), list("400", id16(12), "2010-12-31", "2011-12-31"),
    list("500", id16(13), "2010-01-01", "2010-12-31"), list("500", id16(14), "2010-01-01", "2010-12-31"),
    list("600", id16(15), "2010-01-01", "2010-12-31"), list("600", id16(16), "2010-01-01", "2010-12-31")
  )
}

reports <- function() {
  force_rows(list("F1", id16(7)), list("F1", id16(8)), list("F1", NA_character_),
             list("F2", id16(9)), list("F2", id16(10)), list("F2", id16(10)),
             list("F3", id16(9)), list("F3", id16(10)), list("F4", id16(11)), list("F4", id16(12)),
             list("F5", id16(1)))
}

project <- function(lookup = officers(), badge = held(), force = reports(),
                    shifts = data.frame(uid = c(id16(c(1, 2, 2))), date = c("2010-06-05", "2010-06-05", "2010-06-06")),
                    events = data.frame(uid = id16(7), dt = "2013-01-01 09:00")) {
  root <- tempfile("identity")
  write_lookup(lookup, root)
  write_badge(badge, root)
  write_events(force, root, events)
  write_shifts(shifts, root)
  root
}

found_in <- function(root) do.call(identity$candidates, identity$inputs(root))

test_that("candidates come from shared stars of officers who agree on three fields and from force reports", {
  found <- found_in(project())
  expect_equal(found$uid_a, id16(c(1, 3, 7, 9, 11, 13)))
  expect_equal(found$uid_b, id16(c(2, 4, 8, 10, 12, 14)))
  expect_equal(found$signal, c("star", "star|name", "force", "force", "star|force|name", "star|name"))
  expect_equal(found$differs, c("last_name", "appointed", "first_name", "several", "yob", "none"))
  expect_equal(found$fields_agree, c(3L, 3L, 3L, 0L, 3L, 4L))
  # Two stars; the longest overlap runs from 2010-06-01 to 2010-12-31.
  expect_equal(found$stars, c(2L, 1L, 0L, 0L, 1L, 1L))
  expect_equal(found$star_overlap_days[1:2], c(214L, 31L))
  # An open interval runs to its as_of: 2010-12-01 to 2010-12-31.
  expect_equal(found$force_reports, c(0L, 0L, 1L, 2L, 1L, 0L))
  # Every officer was appointed before its first shift or event.
  expect_equal(found$activity_lead_days, rep(0L, 6))
  expect_equal(names(found), c("uid_a", "uid_b", "signal", "stars", "star_overlap_days", "force_reports",
                               "activity_lead_days", "consumer_rows", "consumer_days", "consumer_share",
                               "consumer_side", "same_first_name", "same_last_name", "same_appointed",
                               "same_yob", "fields_agree", "differs"))
  # No consumer row carries a star.
  expect_equal(found$consumer_rows, rep(0L, 6))
  expect_equal(found$consumer_side, rep("", 6))
  # The one-day handover, the officers without a birth year and the holder
  # without a UID give no candidate.
  expect_false(any(c(id16(5), id16(15)) %in% found$uid_a))
  expect_false(anyNA(c(found$uid_a, found$uid_b)))

  n <- identity$tally(found)
  expect_equal(n$uids, 12L)
  expect_equal(unname(n$pairs["total", ]), c(1, 2, 0, 0, 0, 3, 6))
  expect_equal(unname(n$pairs["last_name", ]), c(1, 0, 0, 0, 0, 0, 1))
  expect_equal(unname(n$pairs["yob", ]), c(0, 0, 0, 0, 0, 1, 1))
  expect_equal(rownames(n$pairs), c(identity$differences, "total"))
  expect_equal(colnames(n$pairs), c("star", "force", "activity", "name", "consumer", "combined", "total"))

  # A merged pair disappears: u2's aliases and stars now belong to u1.
  lookup <- officers()
  lookup$uid[lookup$uid == id16(2)] <- id16(1)
  badge <- lapply(held(), function(r) { if (identical(r[[2]], id16(2))) r[[2]] <- id16(1); r })
  expect_false(id16(1) %in% found_in(project(lookup, badge))$uid_a)
})

# Activity: u22, appointed in 2010 and in 2011, works from 2006-02-28 and
# shares a name and birth year with u21, appointed in 2005. u24 has an event
# in 2006 but u23 was appointed only in 2007. u26 starts on its appointment
# date. u28 agrees with u27 on each name field, but only across two aliases,
# and shares a force report with it. u29 has no appointment date, so neither
# u29 nor u30 is a side. u34 has only an event before its appointment, a
# report shared with u33.
late_officers <- function() {
  rbind(
    alias("MIKE", "LATE", "2005-01-01", 1980, id16(21)), alias("MIKE", "LATE", "2010-01-01", 1980, id16(22)),
    alias("MIKE", "LATE", "2011-01-01", 1980, id16(22)),
    alias("NOVEMBER", "AFTER", "2007-01-01", 1981, id16(23)),
    alias("NOVEMBER", "AFTER", "2010-01-01", 1981, id16(24)),
    alias("OSCAR", "ONTIME", "2000-01-01", 1982, id16(25)), alias("OSCAR", "ONTIME", "2010-01-01", 1982, id16(26)),
    alias("PAPA", "SPLIT", "2005-01-01", 1983, id16(27)), alias("PAPA", "JOINED", "2010-01-01", 1983, id16(28)),
    alias("ROMEO", "SPLIT", "2010-01-01", 1983, id16(28)),
    alias("SIERRA", "NODATE", NA, 1984, id16(29)), alias("SIERRA", "NODATE", "2010-01-01", 1984, id16(30)),
    alias("TANGO", "BOTH", "2005-01-01", 1985, id16(33)), alias("TANGO", "BOTH", "2010-01-01", 1985, id16(34))
  )
}

# u22 has a 36-hour shift from 2006-02-28 and an 8-hour shift on 2006-03-01,
# u21 an 8-hour shift on 2011-05-01. u22 was not present for duty on
# 2007-03-01, and its row for 2008-03-01 has a null `present_for_duty`; u21
# was not present on 2011-05-02.
late_shifts <- function() {
  data.frame(uid = id16(c(22, 22, 21, 26, 28, 29, 30, 22, 22, 21)),
             date = c("2006-02-28", "2006-03-01", "2011-05-01", "2010-01-01", "2006-03-01", "2006-03-01",
                      "2006-03-01", "2007-03-01", "2008-03-01", "2011-05-02"),
             hours = c(36, 8, 8, 8, 8, 8, 8, 8, 8, 8), present = c(rep(TRUE, 7), FALSE, NA, FALSE))
}

# Force rows: u21 at the start of u22's long shift, inside both of its shifts,
# inside only the long one, which the later short shift does not reach, and
# after both; u22 at the end of u21's shift; u24; u21 inside u22's two rows
# for days not worked and u22 inside u21's; and the shared reports of u27 and
# u28 and of u33 and u34.
late_events <- function() {
  data.frame(force_id = c("G1", "G2", "G3", "G4", "G5", "G6", "G7", "G8", "G9", "F8", "F8", "F9", "F9"),
             uid = id16(c(21, 21, 21, 21, 22, 24, 21, 21, 22, 27, 28, 33, 34)),
             dt = c("2006-02-28 00:00", "2006-03-01 07:00", "2006-03-01 10:00", "2006-03-01 13:00",
                    "2011-05-01 08:00", "2006-03-01 10:00", "2007-03-01 04:00", "2008-03-01 04:00",
                    "2011-05-02 04:00", "2012-01-01 10:00", "2012-01-01 10:00", "2006-03-01 10:00",
                    "2006-03-01 10:00"))
}

late_project <- function() {
  project(late_officers(), list(list("700", id16(25), "2001-01-01", "2001-12-31")), late_events(),
          late_shifts(), data.frame(uid = character(), dt = character()))
}

test_that("the activity signal pairs a UID active before its appointment with one appointed by then", {
  found <- found_in(late_project())
  expect_equal(found$uid_a, id16(c(21, 23, 25, 27, 29, 33)))
  expect_equal(found$uid_b, id16(c(22, 24, 26, 28, 30, 34)))
  # u27 and u28 agree on each name field across two aliases, which is no
  # activity or name signal, so only their report finds them. u23 was
  # appointed after u24's first event, u26 starts on its appointment date,
  # and u29 has no appointment date, so the activity signal finds none of
  # them, and their names and birth years find them by name.
  expect_equal(found$signal, c("activity", "name", "name", "force", "name", "force|activity"))
  expect_equal(found$fields_agree, rep(3L, 6))
  expect_equal(found$differs, rep("appointed", 6))
  # From u22's first shift on 2006-02-28 to its earliest appointment date,
  # 2010-01-01, and from u34's event on 2006-03-01.
  expect_equal(found$activity_lead_days, c(1403L, 0L, 0L, 0L, 0L, 1402L))
  expect_equal(found$force_reports, c(0L, 0L, 0L, 1L, 0L, 1L))

  n <- identity$tally(found)
  expect_equal(unname(n$pairs["appointed", ]), c(0, 1, 1, 3, 0, 1, 6))
  expect_equal(unname(n$pairs["total", ]), c(0, 1, 1, 3, 0, 1, 6))
  expect_equal(n$uids, 12L)
})

# Name: u41 and u42 share a name and birth year and differ in appointment
# date, and u42 works only from after its own appointment. u43 and u44 agree
# on first name, last name and birth year, but only across two aliases of
# u44. u45 and u46 share a name, a birth year and a force report, and u47 and
# u48 only a report.
namesake_officers <- function() {
  rbind(
    alias("UNIFORM", "ALIKE", "2001-01-01", 1990, id16(41)),
    alias("UNIFORM", "ALIKE", "2004-01-01", 1990, id16(42)),
    alias("VICTOR", "CROSS", "2001-01-01", 1991, id16(43)),
    alias("VICTOR", "APART", "2003-01-01", 1991, id16(44)),
    alias("WHISKEY", "CROSS", "2003-01-01", 1991, id16(44)),
    alias("XRAY", "SHARED", "2005-01-01", 1992, id16(45)), alias("XRAY", "SHARED", "2006-01-01", 1992, id16(46)),
    alias("YANKEE", "NORTH", "2007-01-01", 1993, id16(47)), alias("ZULU", "SOUTH", "2007-01-01", 1993, id16(48))
  )
}

namesake_project <- function(shifts = data.frame(uid = id16(c(41, 42)), date = c("2001-06-01", "2004-06-01"))) {
  project(namesake_officers(), list(list("800", id16(41), "2001-01-01", "2001-12-31")),
          force_rows(list("H1", id16(45)), list("H1", id16(46)), list("H2", id16(47)), list("H2", id16(48))),
          shifts, data.frame(uid = character(), dt = character()))
}

test_that("the name signal finds the pairs of one name and birth year that the activity signal does not", {
  found <- found_in(namesake_project())
  expect_equal(found$uid_a, id16(c(41, 45, 47)))
  expect_equal(found$uid_b, id16(c(42, 46, 48)))
  expect_equal(found$signal, c("name", "force|name", "force"))
  expect_equal(found$differs, c("appointed", "appointed", "several"))
  expect_equal(found$fields_agree, c(3L, 3L, 2L))
  expect_equal(found$activity_lead_days, c(0L, 0L, 0L))
  expect_equal(found$force_reports, c(0L, 1L, 1L))
  # u43 and u44 have no alias each with the same first name, last name and
  # birth year.
  expect_false(any(id16(c(43, 44)) %in% c(found$uid_a, found$uid_b)))

  n <- identity$tally(found)
  expect_equal(colnames(n$pairs), c("star", "force", "activity", "name", "consumer", "combined", "total"))
  expect_equal(unname(n$pairs["appointed", ]), c(0, 0, 0, 1, 0, 1, 2))
  expect_equal(unname(n$pairs["total", ]), c(0, 1, 0, 1, 0, 1, 3))
  expect_equal(n$uids, 6L)

  # A shift of u42 on 2002-06-01, before its own appointment and after that
  # of u41, is the activity evidence, and the activity signal alone finds the
  # pair.
  early <- data.frame(uid = id16(c(41, 42, 42)), date = c("2001-06-01", "2002-06-01", "2004-06-01"))
  found <- found_in(namesake_project(early))
  expect_equal(found$uid_a, id16(c(41, 45, 47)))
  expect_equal(found$signal, c("activity", "force|name", "force"))
  expect_equal(found$activity_lead_days, c(579L, 0L, 0L))
})

# Name by appointment date: u61 and u62 share a name and appointment date and
# differ in birth year. u63 and u64 share a name, but u63 has no appointment
# date, and u65 and u66 share a name and have none. u67 shares a name and
# birth year with u68 on one alias and a name and appointment date on
# another, and u68 works from 2005-06-01, before its own appointment and
# after that of u67. u69 and u70 share a name, an appointment date and a
# force report. u71 and u72 share a name and appointment date but no birth
# year, and u72 works from 2003-06-01, before its own appointment and after
# the earliest of u71: only a name and birth year let the activity signal
# find a pair.
dated_officers <- function() {
  rbind(
    alias("AMBER", "DATED", "2001-01-01", 1990, id16(61)), alias("AMBER", "DATED", "2001-01-01", 1993, id16(62)),
    alias("BERYL", "HALF", NA, 1991, id16(63)), alias("BERYL", "HALF", "2002-01-01", 1994, id16(64)),
    alias("CORAL", "NONE", NA, 1992, id16(65)), alias("CORAL", "NONE", NA, 1995, id16(66)),
    alias("DUNE", "EARLY", "2003-01-01", 1996, id16(67)), alias("DUNE", "EARLY", "2008-01-01", 1999, id16(67)),
    alias("DUNE", "EARLY", "2008-01-01", 1996, id16(68)),
    alias("EMBER", "REPORT", "2004-01-01", 1997, id16(69)), alias("EMBER", "REPORT", "2004-01-01", 1998, id16(70)),
    alias("FERN", "LATER", "2001-01-01", 1980, id16(71)), alias("FERN", "LATER", "2006-01-01", 1981, id16(71)),
    alias("FERN", "LATER", "2006-01-01", 1985, id16(72))
  )
}

dated_project <- function(shifts = data.frame(uid = id16(c(68, 72)), date = c("2005-06-01", "2003-06-01"))) {
  project(dated_officers(), list(list("900", id16(61), "2001-01-01", "2001-12-31")),
          force_rows(list("J1", id16(69)), list("J1", id16(70))), shifts,
          data.frame(uid = character(), dt = character()))
}

test_that("the name signal also finds the pairs of one name and appointment date, which differ in `yob`", {
  found <- found_in(dated_project())
  expect_equal(found$uid_a, id16(c(61, 67, 69, 71)))
  expect_equal(found$uid_b, id16(c(62, 68, 70, 72)))
  # The activity signal alone finds u67 and u68, which agree on every field.
  expect_equal(found$signal, c("name", "activity", "force|name", "name"))
  expect_equal(found$differs, c("yob", "none", "yob", "yob"))
  expect_equal(found$fields_agree, c(3L, 4L, 3L, 3L))
  # From u68's shift on 2005-06-01 to its earliest appointment date,
  # 2008-01-01.
  expect_equal(found$activity_lead_days, c(0L, 944L, 0L, 0L))
  # A null appointment date never matches, on one side or on both.
  expect_false(any(id16(63:66) %in% c(found$uid_a, found$uid_b)))

  n <- identity$tally(found)
  expect_equal(unname(n$pairs["yob", ]), c(0, 0, 0, 2, 0, 1, 3))
  expect_equal(unname(n$pairs["total", ]), c(0, 0, 1, 2, 0, 1, 4))
  expect_equal(n$uids, 8L)

  # Without a shift before its appointment, u68 pairs with u67 by name.
  found <- found_in(dated_project(data.frame(uid = id16(c(68, 72)), date = c("2008-06-01", "2003-06-01"))))
  expect_equal(found$signal, c("name", "name", "force|name", "name"))
  expect_equal(found$activity_lead_days, c(0L, 0L, 0L, 0L))
})

test_that("diagnostics count the candidates by differing field and signal", {
  root <- project()
  out <- file.path(root, "diagnostics.md")
  write_at(naive(pl$DataFrame(uid = character(), dt = at(character()), aid = character()), "dt"),
           root, spec$tie_path())
  utils::capture.output(diagnostics$build(out, root = root))
  lines <- readLines(out)
  start <- which(lines == "## Probable split identities")
  expect_equal(length(start), 1L)
  header <- which(lines == "| differing field | star | force | activity | name | consumer | combined | total |")
  expect_equal(length(header), 1L)
  table <- lines[header + 1L + seq_along(c(identity$differences, "total"))]
  expect_equal(sub("^\\| ([^|]*) \\|.*", "\\1", table),
               c("`first_name`", "`last_name`", "`appointed`", "`yob`", "none", "several", "total"))
  expect_true("| `last_name` | 1 | 0 | 0 | 0 | 0 | 0 | 1 |" %in% lines)
  expect_true("| `yob` | 0 | 0 | 0 | 0 | 0 | 1 | 1 |" %in% lines)
  expect_true("| none | 0 | 0 | 0 | 0 | 0 | 1 | 1 |" %in% lines)
  expect_true("| total | 1 | 2 | 0 | 0 | 0 | 3 | 6 |" %in% lines)
  expect_true("_UIDs in a candidate pair: 12._" %in% lines)
  # Counts only: no UID or name reaches the report.
  expect_false(any(grepl(paste(c(id16(1:16), "ALPHA", "OTHER"), collapse = "|"), lines)))
})

read_csv <- function(path) {
  utils::read.csv(path, colClasses = "character", na.strings = character(), check.names = FALSE)
}

test_that("the review sheet counts the event rows of each side inside the other's worked shifts", {
  root <- late_project()
  utils::capture.output(identity_review$review(root))
  rows <- read_csv(file.path(root, identity_review$files$sheet))
  expect_equal(rows$uid_a, id16(c(21, 23, 25, 27, 29, 33)))
  expect_equal(rows$activity_lead_days, c("1403", "0", "0", "0", "0", "1402"))
  # u21: the start of the long shift, inside both, inside the long one only,
  # but not inside u22's rows for days not worked, one with a null
  # `present_for_duty`. u27's report falls outside u28's shift, and u34 has no
  # shift. u23, u25 and u29 have no event.
  expect_equal(rows$events_a_in_shifts_b, c("3", "0", "0", "0", "0", "0"))
  # u22: the end of u21's shift, but not inside u21's row for a day not
  # worked. u23, u27 and u33 have no shift, and u26 and u30 no event.
  expect_equal(rows$events_b_in_shifts_a, c("1", "0", "0", "0", "0", "0"))
  # u29 and u30 both have a shift on 2006-03-01.
  expect_equal(rows$shared_shift_days, c("0", "0", "0", "0", "1", "0"))
  expect_equal(rows$appointed_b[1], "2010-01-01|2011-01-01")
  columns <- names(rows)
  expect_equal(match(c("activity_lead_days", "events_a_in_shifts_b", "events_b_in_shifts_a"), columns),
               match(c("force_reports", "shared_shift_days", "events_a_in_shifts_b"), columns) + 1L)
})

test_that("a refresh keeps typed decisions, refreshes candidates, freezes the others and appends", {
  root <- project()
  sheet <- file.path(root, identity_review$files$sheet)
  utils::capture.output(identity_review$review(root))
  first <- read_csv(sheet)
  expect_equal(first$uid_a, id16(c(1, 3, 7, 9, 11, 13)))
  expect_true(all(first$decision == "" & first$note == "" & first$applied == "FALSE"))
  # u2 has more shifts and u10 more event rows; the other pairs tie and keep a.
  expect_equal(first$keep, c("b", "a", "a", "b", "a", "a"))
  expect_equal(first$shifts_b[1], "2")
  expect_equal(first$shared_shift_days[1], "1")
  expect_equal(first$middle_initials_a[1], "Q")
  expect_equal(first$aliases_a[1], "ALPHA//ONE/2000-01-01/1970|ALPHA/Q/ONE/2000-01-01/1970")
  # u7 has a force report and an event in each other event source.
  expect_equal(first$events_a[3], as.character(length(spec$event_sources())))
  expect_equal(first$first_seen_a[3], "2012-03-01")
  expect_equal(first$last_seen_a[3], "2013-01-01")
  expect_equal(first$clear_differs, c("FALSE", "TRUE", rep("FALSE", 4)))

  # The reviewer's edits, as a spreadsheet would save them.
  edited <- first
  edited$decision[c(1, 4)] <- c("merge", "distinct")
  edited$keep[c(1, 4)] <- "a"
  edited$note[1] <- " Same officer, NAME change, 2011 "
  utils::write.csv(edited, sheet, row.names = FALSE)
  before <- readLines(sheet)
  # A further report of u9 and u10 refreshes their evidence.
  write_events(rbind(reports(), force_rows(list("F6", id16(9)), list("F6", id16(10)))), root)
  utils::capture.output(identity_review$review(root))
  second <- read_csv(sheet)
  expect_identical(second[c("decision", "keep", "note")], edited[c("decision", "keep", "note")])
  expect_equal(second$force_reports[4], "3")
  expect_identical(readLines(paste0(sheet, ".bak")), before)
  # Nothing changed, so a second refresh writes nothing.
  stamp <- tools::md5sum(c(sheet, paste0(sheet, ".bak")))
  utils::capture.output(identity_review$review(root))
  expect_identical(tools::md5sum(c(sheet, paste0(sheet, ".bak"))), stamp)

  # The merge of u1 and u2 took effect, and a new pair appears.
  lookup <- officers()
  lookup$uid[lookup$uid == id16(2)] <- id16(1)
  lookup <- rbind(lookup, alias("LIMA", "ELEVEN", "2010-01-01", 1980, id16(17)),
                  alias("LIMA", "TWELVE", "2010-01-01", 1980, id16(18)))
  write_lookup(lookup, root)
  write_badge(lapply(held(), function(r) { if (identical(r[[2]], id16(2))) r[[2]] <- id16(1); r }), root)
  write_events(rbind(reports(), force_rows(list("F7", id16(17)), list("F7", id16(18)))), root)
  utils::capture.output(identity_review$review(root))
  third <- read_csv(sheet)
  expect_equal(nrow(third), 7L)
  expect_equal(third$uid_a, id16(c(1, 3, 7, 9, 11, 13, 17)))
  # The merged row keeps its last evidence and is applied.
  frozen <- setdiff(names(second), "applied")
  expect_identical(third[1, frozen], second[1, frozen])
  expect_equal(third$applied, c("TRUE", rep("FALSE", 6)))
  expect_equal(third$decision[7], "")
  expect_equal(third$signal[7], "force")
  # Reverting the merge leaves the decision unapplied.
  write_lookup(officers(), root)
  utils::capture.output(identity_review$review(root))
  expect_equal(read_csv(sheet)$applied[1], "FALSE")
})

test_that("a sheet written before the activity signal refreshes with the new columns", {
  root <- project()
  sheet <- file.path(root, identity_review$files$sheet)
  utils::capture.output(identity_review$review(root))
  fresh <- read_csv(sheet)
  added <- c("activity_lead_days", "events_a_in_shifts_b", "events_b_in_shifts_a")
  # The sheet as the earlier version wrote it, without the new columns or the
  # name signal and with the star and force signals of u11 and u12 as `both`.
  # The reviewer merges u2 into u1.
  old <- fresh[setdiff(names(fresh), added)]
  old$signal <- sub("|name", "", old$signal, fixed = TRUE)
  old$signal[old$signal == "star|force"] <- "both"
  old$decision[1] <- "merge"
  old$keep[1] <- "a"
  old$note[1] <- "Same officer"
  utils::write.csv(old, sheet, row.names = FALSE)

  # The merge takes effect, and the officers of the activity signal join.
  lookup <- officers()
  lookup$uid[lookup$uid == id16(2)] <- id16(1)
  write_lookup(rbind(lookup, late_officers()), root)
  write_badge(lapply(held(), function(r) { if (identical(r[[2]], id16(2))) r[[2]] <- id16(1); r }), root)
  write_events(rbind(reports(), late_events()), root, data.frame(uid = id16(7), dt = "2013-01-01 09:00"))
  write_shifts(rbind(data.frame(uid = id16(1), date = "2010-06-05", hours = 8, present = TRUE), late_shifts()), root)
  utils::capture.output(identity_review$review(root))
  rows <- read_csv(sheet)
  expect_equal(names(rows), names(fresh))
  expect_equal(rows$uid_a, id16(c(1, 3, 7, 9, 11, 13, 21, 23, 25, 27, 29, 33)))
  expect_identical(rows[1:6, c("decision", "keep", "note")], old[c("decision", "keep", "note")])
  # The merged row keeps its evidence, is blank in the new columns and is
  # applied.
  kept <- setdiff(names(old), "applied")
  expect_identical(rows[1, kept], old[1, kept])
  expect_equal(unlist(rows[1, added], use.names = FALSE), rep("", 3))
  expect_equal(rows$applied[1], "TRUE")
  # The rows still candidates take the new evidence, `both` included.
  expect_equal(rows$signal[2:6], c("star|name", "force", "force", "star|force|name", "star|name"))
  for (column in added) expect_equal(rows[[column]][2:6], rep("0", 5))
  # New candidates follow, undecided.
  expect_equal(rows$signal[7:12], c("activity", "name", "name", "force", "name", "force|activity"))
  expect_equal(rows$activity_lead_days[7:12], c("1403", "0", "0", "0", "0", "1402"))
  expect_equal(rows$decision[7:12], rep("", 6))
})

test_that("a sheet written before the name signal keeps its rows and gains the name candidates", {
  root <- namesake_project()
  sheet <- file.path(root, identity_review$files$sheet)
  utils::capture.output(identity_review$review(root))
  fresh <- read_csv(sheet)
  expect_equal(fresh$uid_a, id16(c(41, 45, 47)))
  # The sheet as the earlier version wrote it: without u41 and u42, and with
  # the report of u45 and u46 as `force`. The reviewer finds both pairs of a
  # report distinct.
  old <- fresh[fresh$signal != "name", ]
  row.names(old) <- NULL
  old$signal <- sub("|name", "", old$signal, fixed = TRUE)
  old$decision <- rep("distinct", 2)
  old$note[2] <- "Two officers"
  utils::write.csv(old, sheet, row.names = FALSE)

  output <- utils::capture.output(identity_review$review(root))
  expect_match(output, paste("3 candidate pairs \\(0 star, 1 force, 0 activity, 1 name, 0 consumer, 0 release,",
                             "1 combined;",
                             "0 suggested for a merge\\)"))
  expect_match(output, "The sheet has 3 rows: 1 new, 0 no longer candidates")
  expect_false(any(grepl(paste(c(id16(41:48), "UNIFORM", "XRAY", "YANKEE"), collapse = "|"), output)))
  rows <- read_csv(sheet)
  expect_equal(rows$uid_a, id16(c(45, 47, 41)))
  # The existing rows keep what was typed. The row of u47 and u48 is as it
  # was, and the report of u45 and u46 now has the name signal as well.
  expect_identical(rows[2, ], old[2, ])
  expect_identical(rows[1, c("decision", "keep", "note")], old[1, c("decision", "keep", "note")])
  expect_equal(rows$signal[1], "force|name")
  # The name candidate follows, undecided.
  expect_equal(unlist(rows[3, c("signal", "differs", "decision", "note", "applied")], use.names = FALSE),
               c("name", "appointed", "", "", "FALSE"))
})

test_that("unknown decisions and keep values are rejected by row, without names or UIDs", {
  root <- project()
  sheet <- file.path(root, identity_review$files$sheet)
  utils::capture.output(identity_review$review(root))
  rows <- read_csv(sheet)
  check <- function(column, values, pattern) {
    edited <- rows
    edited[[column]][c(2, 5)] <- values
    utils::write.csv(edited, sheet, row.names = FALSE)
    message <- tryCatch(identity_review$review(root), error = conditionMessage)
    expect_match(message, pattern)
    expect_match(message, "rows 3, 6 \\(the header is row 1\\)")
    expect_false(grepl(paste(c(id16(1:16), "ALPHA", "BRAVO", "INDIA"), collapse = "|"), message))
    expect_error(identity_review$apply_merges(root), pattern)
  }
  check("decision", c("Merge", "yes"), "`decision` is not blank, merge or distinct")
  check("keep", c("", "c"), "`keep` is not a or b")
})

# Release: u82 is u81 under a new last name and u84 is u83 under a new
# appointment date, as p254365 writes them on the records of 2020. The
# left-out p602033 records of 2020 give u81's three shifts with star 9001 and
# u83's two with star 9002, and p254365 two and one of them under u82 and
# u84. u84 also has a shift of its own on a date of u83's. u85's shift with
# star 9003 matches a record of u86 of another first name and one of u87 with
# another star, which are no pair. A record of 2019 is not left out, and a
# left-out record of an alias outside the lookup has no UID.
release_officers <- function() {
  rbind(
    alias("MIKE", "OLD", "2005-01-01", 1980, id16(81)), alias("MIKE", "NEW", "2005-01-01", 1980, id16(82)),
    alias("NOVEMBER", "SAME", "2006-01-01", 1981, id16(83)),
    alias("NOVEMBER", "SAME", "2006-02-01", 1981, id16(84)),
    alias("OSCAR", "SEVEN", "2007-01-01", 1982, id16(85)), alias("PAPA", "SEVEN", "2007-01-01", 1982, id16(86)),
    alias("OSCAR", "EIGHT", "2007-01-01", 1982, id16(87))
  )
}

# p602033 records with the release's columns: first name, last name,
# appointment date, birth year, date, start and end time and star.
p602033_csv <- function(rows, root) {
  folder <- file.path(root, "raw", "assignment", "p602033")
  dir.create(folder, recursive = TRUE, showWarnings = FALSE)
  out <- data.frame(
    AA_DATE = rows$date, UNIT = "5", WATCH = "1", BEAT = "", CAR_VEHICLE_NUMER = "",
    START_TIME = rows$start, END_TIME = rows$end, LAST_NME = rows$last, FIRST_NME = rows$first,
    MIDDLE_INITIAL = "", RANK = "PO", STAR_NO = rows$star, GENDER = "M", RACE = "WHI",
    YEAR_OF_BIRTH = rows$yob, APPOINTMENT_DATE = rows$appointed, PRESENT_FOR_DUTY = "True",
    ABSENCE_CD = "", ABSENCE_DESCR = "", MODIFIED_BY_LAST = "", MODIFIED_BY_FIRST = "", MODIFIED_DATE = ""
  )
  utils::write.csv(out, file.path(folder, "p602033_test.csv"), row.names = FALSE, na = "")
}

released_602033 <- function() {
  data.frame(
    first = c(rep("MIKE", 4), rep("NOVEMBER", 2), "OSCAR", "ROMEO"),
    last = c(rep("OLD", 4), rep("SAME", 2), "SEVEN", "NINE"),
    appointed = c(rep("2005-01-01", 4), rep("2006-01-01", 2), "2007-01-01", "2008-01-01"),
    yob = c(rep(1980, 4), rep(1981, 2), 1982, 1983),
    date = c("31-DEC-2019", "01-JAN-2020", "02-JAN-2020", "03-JAN-2020", "01-JAN-2020", "02-JAN-2020",
             "01-JAN-2020", "01-JAN-2020"),
    start = "800", end = "1600", star = c(rep("9001", 4), rep("9002", 2), "9003", "9004")
  )
}

# The raw and keyed stages of the shift source with the p254365 records of
# 2020: UID, first name, birth year, date, end time and star, each from 8:00.
write_release_stages <- function(root) {
  rows <- data.frame(
    uid = id16(c(82, 82, 82, 82, 84, 84, 86, 87)),
    first_name = c("MIKE", "MIKE", "Mike ", "MIKE", "NOVEMBER", "NOVEMBER", "PAPA", "OSCAR"),
    yob = c(1980, 1980, 1980, 1980, 1981, 1981, 1982, 1982),
    date = c("2019-12-31", "2020-01-01", "2020-01-02", "2020-01-03", "2020-01-01", "2020-01-03", "2020-01-01",
             "2020-01-01"),
    end = c("16:00", "16:00", "16:00", "17:00", "16:00", "16:00", "16:00", "16:00"),
    star = c("9001", "9001", "9001", "9001", "9002", "9002", "9003", "9004")
  )
  shift <- spec$shift_source()
  raw <- pl$DataFrame(assignment_row_id = id24(seq_len(nrow(rows))), date = as.Date(rows$date),
                      dt_start = paste(rows$date, "08:00"), dt_end = paste(rows$date, rows$end),
                      unit = "5", star = rows$star, first_name = rows$first_name,
                      yob = as.integer(rows$yob))$
    with_columns(pl$col(c("dt_start", "dt_end"))$str$to_datetime("%Y-%m-%d %H:%M"))
  write_at(raw, root, spec$stage_path(shift, "raw"))
  write_at(pl$DataFrame(assignment_row_id = id24(seq_len(nrow(rows))), uid = rows$uid),
           root, spec$stage_path(shift, "keyed"))
}

release_project <- function() {
  root <- project(release_officers(), list(list("900", id16(85), "2007-01-01", NA)),
                  data.frame(force_id = character(), uid = character(), dt = character()),
                  data.frame(uid = id16(c(82, 83, 84, 84)),
                             date = c("2020-01-02", "2019-06-01", "2019-06-01", "2020-01-01")),
                  data.frame(uid = character(), dt = character()))
  # The UID join reads `uid_status` from the lookup.
  path <- file.path(root, identity_review$files$officer)
  pl$read_parquet(path)$with_columns(pl$lit("resolved")$alias("uid_status"))$write_parquet(path)
  p602033_csv(released_602033(), root)
  write_release_stages(root)
  root
}

test_that("the release signal pairs a UID of left-out p602033 records with one of p254365 on the same shifts", {
  root <- release_project()
  left_out <- identity_review$left_out_records(root)
  expect_equal(nrow(as.data.frame(left_out$collect())), 7L)
  pairs <- identity_review$release_pairs(root, left_out)
  expect_equal(pairs$uid_a, id16(c(81, 83)))
  expect_equal(pairs$uid_b, id16(c(82, 84)))
  # u81's shift on 2020-01-03 ends at 17:00 in p254365, and its record of
  # 2019 is not left out. u83's on 2020-01-02 has no p254365 record.
  expect_equal(pairs$release_shifts, c(2L, 1L))
  expect_equal(pairs$release_records, c(3L, 2L))
  expect_equal(pairs$release_side, c("a", "a"))
  expect_equal(nrow(identity_review$release_pairs(root, NULL)), 0L)
  expect_null(identity_review$left_out_records(tempfile("none")))

  sheet <- file.path(root, identity_review$files$sheet)
  output <- utils::capture.output(identity_review$review(root))
  expect_match(output, paste("2 candidate pairs \\(0 star, 0 force, 0 activity, 0 name, 0 consumer, 1 release,",
                             "1 combined;",
                             "1 suggested for a merge\\)"))
  expect_false(any(grepl(paste(c(id16(81:87), "MIKE", "NOVEMBER", "OLD", "SAME"), collapse = "|"), output)))
  rows <- read_csv(sheet)
  expect_equal(rows$signal, c("release", "name|release"))
  expect_equal(rows$release_shifts, c("2", "1"))
  expect_equal(rows$release_records, c("3", "2"))
  expect_equal(rows$differs, c("last_name", "appointed"))
  # The earlier UID is kept, though u82 and u84 have more shifts.
  expect_equal(rows$keep, c("a", "a"))
  # u83 and u84 have a shift on 2019-06-01 each.
  expect_equal(rows$shared_shift_days, c("0", "1"))
  expect_equal(rows$suggestion, c("merge", ""))
  expect_equal(rows$suggestion_basis, c(
    "release: 2 of 3 left-out shifts match; last_name differs",
    "release: 1 of 2 left-out shifts match; appointed differs; no merge: the two have shifts on one date"
  ))
  expect_equal(match(c("consumer_rows", "consumer_days", "consumer_share", "consumer_side", "release_shifts",
                       "release_records"), names(rows)),
               match("activity_lead_days", names(rows)) + 1:6)
})

# Consumer: u91 is u92 under a new last name, known only from a consumer
# whose rows carry u92's star 700. u93 carries u94's star, but the two agree
# only on the birth year. u95 carries u96's star, which a holder without a UID
# also holds in June. u97 carries a star that u98 and u99 both hold. u100
# carries a star that it holds itself beside u101.
consumer_officers <- function() {
  rbind(
    alias("QUEBEC", "NEWNAME", "2015-01-01", 1990, id16(91)), alias("QUEBEC", "OLDNAME", "2015-01-01", 1990, id16(92)),
    alias("ROMEO", "ALONE", "2010-01-01", 1985, id16(93)), alias("SIERRA", "OTHER", "2011-01-01", 1985, id16(94)),
    alias("TANGO", "BLOCK", "2012-01-01", 1986, id16(95)), alias("TANGO", "BLOCKED", "2012-01-01", 1986, id16(96)),
    alias("UNIFORM", "TIE", "2013-01-01", 1987, id16(97)), alias("UNIFORM", "TIED", "2013-01-01", 1987, id16(98)),
    alias("VICTOR", "THIRD", "2013-01-01", 1987, id16(99)),
    alias("WHISKEY", "SELF", "2014-01-01", 1988, id16(100)), alias("WHISKEY", "SELFE", "2014-01-01", 1988, id16(101))
  )
}

consumer_badge <- function() {
  list(
    list("700", id16(92), "2016-01-01", "2016-12-31"), list("702", id16(94), "2016-01-01", "2016-12-31"),
    list("703", id16(96), "2016-01-01", "2016-12-31"), list("703", NA, "2016-06-01", "2016-06-30"),
    list("704", id16(98), "2016-01-01", "2016-12-31"), list("704", id16(99), "2016-01-01", "2016-12-31"),
    list("705", id16(100), "2016-01-01", "2016-12-31"), list("705", id16(101), "2016-01-01", "2016-12-31")
  )
}

consumer_project <- function() {
  project(consumer_officers(), consumer_badge(), data.frame(force_id = character(), uid = character(), dt = character()),
          data.frame(uid = id16(199), date = "2016-01-01"), data.frame(uid = character(), dt = character()))
}

test_that("the consumer signal pairs a UID whose consumer rows carry a star that another UID alone holds", {
  root <- consumer_project()
  # Consumer x, dated by `d`: u91's star 700 on two days, once as 0700; a star
  # that nobody holds; a row resolved by star and date, which does not count;
  # a star that is no whole number; and a row without a UID. Consumer y, dated
  # by `d1` and `d2`: u91's star 700 on a day before u92 holds it and on a day
  # of x.
  x <- data.frame(
    uid = c(id16(c(91, 91, 91, 91, 91, 93, 95, 95, 97, 100)), NA),
    uid_reason = c("officer_profile", "officer_profile", "officer_profile", "badge_date", rep("officer_profile", 7)),
    star = c("700", "0700", "999", "700", "abc", "702", "703", "703", "704", "705", "700"),
    d = as.Date(c("2016-02-01", "2016-03-01", "2016-04-01", "2016-05-01", "2016-05-02", "2016-02-01",
                  "2016-02-01", "2016-06-15", "2016-02-01", "2016-02-01", "2016-02-01"))
  )
  y <- data.frame(uid = id16(91), uid_reason = "officer_profile", star = "700",
                  d1 = as.Date("2015-06-01"), d2 = as.Date("2016-02-01"))
  files <- identity$inputs(root)
  files$consumers <- list(
    x = list(path = write_at(pl$DataFrame(!!!as.list(x)), root, "x.parquet"), dates = "d"),
    y = list(path = write_at(pl$DataFrame(!!!as.list(y)), root, "y.parquet"), dates = c("d1", "d2"))
  )
  found <- do.call(identity$candidates, files)
  expect_equal(found$uid_a, id16(c(91, 95, 100)))
  expect_equal(found$uid_b, id16(c(92, 96, 101)))
  # u100 and u101 also hold one star, and agree on three fields.
  expect_equal(found$signal, c("consumer", "consumer", "star|consumer"))
  expect_equal(found$consumer_side, c("a", "a", "a"))
  # u91: three rows on two days, of four starred rows. u95: the row in June
  # meets the holder without a UID, one of two starred rows.
  expect_equal(found$consumer_rows, c(3L, 1L, 1L))
  expect_equal(found$consumer_days, c(2L, 1L, 1L))
  expect_equal(found$consumer_share, c(0.75, 0.5, 1))
  expect_equal(found$differs, c("last_name", "last_name", "last_name"))
  # u93 and u94 agree on one field only, and u97's star has two other holders.
  expect_false(any(id16(c(93, 94, 97, 98, 99)) %in% c(found$uid_a, found$uid_b)))

  n <- identity$tally(found)
  expect_equal(unname(n$pairs["last_name", ]), c(0, 0, 0, 0, 2, 1, 3))

  # Seen from the other side: u92's rows carrying a star that u91 alone holds.
  files$consumers <- list(x = list(
    path = write_at(pl$DataFrame(uid = id16(92), uid_reason = "officer_profile", star = "706",
                                 d = as.Date("2016-02-01")), root, "z.parquet"), dates = "d"))
  write_badge(c(consumer_badge(), list(list("706", id16(91), "2016-01-01", "2016-12-31"))), root)
  found <- do.call(identity$candidates, files)
  expect_equal(found$uid_a[found$signal == "consumer"], id16(91))
  expect_equal(found$consumer_side[found$signal == "consumer"], "b")

  # The consumers of the build: those with a name key, each at its last stage.
  consumers <- identity$inputs(root)$consumers
  expect_equal(names(consumers), c("arrest", "complaint_accused", "complaint_investigator", "force_status",
                                   "rank", "warrant"))
  expect_equal(consumers$arrest$path, file.path(root, "db/arrest.parquet"))
  expect_equal(consumers$complaint_accused$dates, c("incident_start", "incident_end"))
  expect_false("ticket" %in% names(consumers))
})

# Consumer pairs on the review sheet: each new name has three rank changes
# with the star of the old, alone, but u114 on two days only, u115 also with a
# star that nobody holds, u117 and u118 differ in birth year, u119 and u120
# have a shift on one date, and u121 and u122 rest on CLEAR employee numbers.
suggested_project <- function() {
  lookup <- rbind(
    alias("ALPHA", "NEWNAME", "2015-01-01", 1990, id16(111)), alias("ALPHA", "OLDNAME", "2015-01-01", 1990, id16(112)),
    alias("BRAVO", "NEWNAME", "2015-01-01", 1991, id16(113)), alias("BRAVO", "OLDNAME", "2015-01-01", 1991, id16(114)),
    alias("CHARLIE", "NEWNAME", "2015-01-01", 1992, id16(115)),
    alias("CHARLIE", "OLDNAME", "2015-01-01", 1992, id16(116)),
    alias("DELTA", "SAME", "2015-01-01", 1993, id16(117)), alias("DELTA", "SAME", "2015-01-01", 1994, id16(118)),
    alias("ECHO", "NEWNAME", "2015-01-01", 1995, id16(119)), alias("ECHO", "OLDNAME", "2015-01-01", 1995, id16(120)),
    alias("FOXTROT", "NEWNAME", "2015-01-01", 1996, id16(121), reason = "clear_employee"),
    alias("FOXTROT", "OLDNAME", "2015-01-01", 1996, id16(122), reason = "clear_employee")
  )
  badge <- lapply(1:6, function(i) list(as.character(810 + i), id16(110 + 2 * i), "2016-01-01", "2016-12-31"))
  root <- project(lookup, badge, data.frame(force_id = character(), uid = character(), dt = character()),
                  data.frame(uid = id16(c(112, 119, 120)), date = c("2016-06-01", "2016-05-01", "2016-05-01")),
                  data.frame(uid = character(), dt = character()))
  days <- c("2016-02-01", "2016-03-01", "2016-04-01")
  write_consumer("rank", data.frame(
    uid = c(rep(id16(c(111, 113, 115, 117, 119, 121)), each = 3), id16(115)),
    star = c(rep(as.character(811:816), each = 3), "999"),
    date = c(days, "2016-02-01", "2016-02-01", "2016-03-01", rep(days, 4), "2016-05-01")
  ), root)
  root
}

test_that("a pair of the consumer signal is suggested for a merge on most starred rows over several days", {
  root <- suggested_project()
  output <- utils::capture.output(identity_review$review(root))
  expect_match(output, paste("6 candidate pairs \\(0 star, 0 force, 0 activity, 0 name, 5 consumer, 0 release,",
                             "1 combined; 1 suggested for a merge\\)"))
  expect_false(any(grepl(paste(c(id16(111:122), "ALPHA", "NEWNAME", "OLDNAME"), collapse = "|"), output)))
  rows <- read_csv(file.path(root, identity_review$files$sheet))
  expect_equal(rows$uid_a, id16(seq(111, 121, 2)))
  expect_equal(rows$signal, c("consumer", "consumer", "consumer", "name|consumer", "consumer", "consumer"))
  expect_equal(rows$consumer_rows, rep("3", 6))
  expect_equal(rows$consumer_days, c("3", "2", "3", "3", "3", "3"))
  expect_equal(rows$consumer_share, c("1", "1", "0.75", "1", "1", "1"))
  expect_equal(rows$consumer_side, rep("a", 6))
  # u112, the holder, has the shift: a merge keeps it.
  expect_equal(rows$keep[1], "b")
  expect_equal(rows$suggestion, c("merge", rep("", 5)))
  stem <- "consumer: 3 rows of uid_a on %s days, %s%% of its starred rows; %s differs"
  expect_equal(rows$suggestion_basis, c(
    sprintf(stem, 3, 100, "last_name"),
    paste0(sprintf(stem, 2, 100, "last_name"), "; no merge: the star coincides on under 3 days"),
    paste0(sprintf(stem, 3, 75, "last_name"), "; no merge: under 80% of the starred rows coincide"),
    paste0(sprintf(stem, 3, 100, "yob"), "; no merge: no shared birth year"),
    paste0(sprintf(stem, 3, 100, "last_name"), "; no merge: the two have shifts on one date"),
    paste0(sprintf(stem, 3, 100, "last_name"), "; no merge: both rest on a CLEAR employee number")
  ))
})

# ---------------------------------------------------------------------------
# Merges into the registry.
# ---------------------------------------------------------------------------

fixture <- function() {
  dir <- tempfile("identity-lookup")
  dir.create(dir)
  key <- file.path(dir, "uid.key")
  writeLines(strrep("b", 64), key)
  list(dir = dir, key = key, stage = file.path(dir, "stage.parquet"), clear = file.path(dir, "clear.csv"))
}

staged <- function(first, middle, last, yob, date = "2001-05-01") {
  data.frame(first_name = first, middle_initial = middle, last_name = last,
             appointed = as.Date(date), yob = as.integer(yob))
}

# Build the lookup from the staged aliases, write it to the project at `root`
# and return it with the inputs that `apply_merges()` rebuilds it from.
build_lookup <- function(f, rows, root, clear = FALSE, registry = NULL) {
  pl$DataFrame(!!!as.list(rows))$with_columns(pl$col("middle_initial")$cast(pl$String))$
    write_parquet(f$stage)
  inputs <- list(paths = c(assignment = f$stage), clear_path = if (clear) f$clear, uid_key_path = f$key)
  lookup <- officer$generate_key(inputs$paths, clear_path = inputs$clear_path, uid_key_path = f$key,
                                 registry_path = registry)$collect()
  write_at(lookup, root, identity_review$files$officer)
  list(inputs = inputs, lookup = as.data.frame(lookup))
}

uid_of <- function(lookup, first, last, middle, yob) {
  i <- which(lookup$first_name == first & lookup$last_name == last & lookup$middle_initial %in% middle &
               lookup$yob %in% yob)
  stopifnot(length(i) == 1L)
  lookup$uid[i]
}

# A minimal sheet: one row per pair, the UIDs in order.
write_sheet <- function(root, pairs, keep, decision = "merge") {
  ordered <- t(apply(pairs, 1L, sort, method = "radix"))
  keep <- ifelse(ordered[, 1] == pairs[, 1], keep, c(a = "b", b = "a")[keep])
  path <- file.path(root, identity_review$files$sheet)
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  utils::write.csv(data.frame(uid_a = ordered[, 1], uid_b = ordered[, 2], decision = decision,
                              keep = unname(keep), note = ""), path, row.names = FALSE)
}

# One officer under two surnames. The old profile has two middle initials, the
# alias without a middle initial and three undated aliases, one with a
# middle initial seen nowhere else. An unrelated officer completes the lookup.
renamed <- function() {
  rbind(
    staged("JORDAN", "Q", "NEWNAME", 1975),
    staged("JORDAN", c("Q", "R"), "OLDNAME", 1975),
    staged("JORDAN", c("Q", "S", NA), "OLDNAME", NA),
    staged("MORGAN", "T", "ELSEWHERE", 1980, "1999-01-01")
  )
}

test_that("a merge moves every alias of the dropped profile to the kept UID, idempotently", {
  f <- fixture()
  root <- tempfile("identity")
  built <- build_lookup(f, renamed(), root)
  kept <- uid_of(built$lookup, "JORDAN", "NEWNAME", "Q", 1975)
  dropped <- uid_of(built$lookup, "JORDAN", "OLDNAME", "Q", 1975)
  other <- uid_of(built$lookup, "MORGAN", "ELSEWHERE", "T", 1980)
  old <- built$lookup$first_name == "JORDAN" & built$lookup$last_name == "OLDNAME"
  expect_equal(sum(old), 6L)
  expect_true(all(built$lookup$uid[old] == dropped))

  # The pair is a candidate through a force report and goes through review.
  write_badge(list(list("900", other, "2010-01-01", "2010-12-31")), root)
  write_events(force_rows(list("F1", kept), list("F1", dropped)), root)
  write_shifts(data.frame(uid = kept, date = "2010-01-01"), root)
  utils::capture.output(identity_review$review(root))
  sheet <- file.path(root, identity_review$files$sheet)
  rows <- read_csv(sheet)
  expect_equal(nrow(rows), 1L)
  expect_equal(rows$differs, "last_name")
  expect_equal(rows$keep, if (rows$uid_a == kept) "a" else "b")
  rows$decision <- "merge"
  utils::write.csv(rows, sheet, row.names = FALSE)

  output <- utils::capture.output(identity_review$apply_merges(root, inputs = built$inputs))
  expect_match(output, "wrote 1 merges .* \\(2 registry rows added, 0 repointed\\)")
  expect_false(any(grepl(paste(c(kept, dropped, "JORDAN", "NAME"), collapse = "|"), output)))
  path <- file.path(root, identity_review$files$registry)
  registry <- read_csv(path)
  # One row per middle initial of the dated profile, none for the alias
  # without one or the undated aliases.
  expect_equal(names(registry), c(officer$key(), "uid"))
  expect_equal(registry$middle_initial, c("Q", "R"))
  expect_true(all(registry$last_name == "OLDNAME" & registry$yob == "1975" & registry$uid == kept))
  expect_false(file.exists(paste0(path, ".bak")))
  if (.Platform$OS.type == "unix") expect_equal(format(file.mode(path)), "600")

  # A second run changes nothing.
  stamp <- tools::md5sum(path)
  output <- utils::capture.output(identity_review$apply_merges(root, inputs = built$inputs))
  expect_match(output, "already holds the 1 merges")
  expect_identical(tools::md5sum(path), stamp)
  expect_false(file.exists(paste0(path, ".bak")))

  # Built with the registry, every alias of the old profile has the kept UID:
  # both middle initials, the alias without one, and the undated aliases.
  rebuilt <- build_lookup(f, renamed(), root, registry = path)$lookup
  old <- rebuilt$first_name == "JORDAN" & rebuilt$last_name == "OLDNAME"
  expect_true(all(rebuilt$uid[rebuilt$first_name == "JORDAN"] == kept))
  reasons <- stats::setNames(rebuilt$uid_reason[old], paste(rebuilt$middle_initial[old], rebuilt$yob[old]))
  expect_equal(unname(reasons[c("Q 1975", "R 1975", "NA 1975", "Q NA", "NA NA", "S NA")]),
               c("registered_alias", "registered_alias", "missing_middle_initial", "unique_birth_year",
                 "unique_birth_year", "middle_initial_variant"))
  expect_equal(uid_of(rebuilt, "MORGAN", "ELSEWHERE", "T", 1980), other)

  # After the build, the row is frozen and applied, and apply changes nothing.
  write_events(force_rows(list("F1", kept)), root)
  utils::capture.output(identity_review$review(root))
  after <- read_csv(sheet)
  expect_equal(after$applied, "TRUE")
  expect_identical(after[setdiff(names(after), "applied")], rows[setdiff(names(rows), "applied")])
  utils::capture.output(identity_review$apply_merges(root, inputs = built$inputs))
  expect_identical(tools::md5sum(path), stamp)
})

test_that("one registry row per middle initial is needed when CLEAR verifies a variant", {
  f <- fixture()
  root <- tempfile("identity")
  utils::write.csv(data.frame(
    FIRST_NAME = "Jordan", MIDDLE_NAME = "R", LAST_NAME = "Oldname", APPOINTED_DATE = "2001-05-01",
    BIRTH_YEAR = 1975, EMPLOYEE_NO = "77"
  ), f$clear, row.names = FALSE)
  built <- build_lookup(f, renamed(), root, clear = TRUE)
  kept <- uid_of(built$lookup, "JORDAN", "NEWNAME", "Q", 1975)
  dropped <- uid_of(built$lookup, "JORDAN", "OLDNAME", "R", 1975)
  expect_equal(built$lookup$uid_reason[built$lookup$middle_initial %in% "R" & built$lookup$yob %in% 1975],
               "clear_employee")
  # A row for one middle initial leaves the verified variant on the old UID.
  partial <- file.path(f$dir, "partial.csv")
  utils::write.csv(transform(staged("JORDAN", "Q", "OLDNAME", 1975), uid = kept), partial, row.names = FALSE)
  one <- build_lookup(f, renamed(), tempfile("identity"), clear = TRUE, registry = partial)$lookup
  expect_equal(uid_of(one, "JORDAN", "OLDNAME", "R", 1975), dropped)
  expect_true(is.na(uid_of(one, "JORDAN", "OLDNAME", NA, 1975)))

  write_sheet(root, cbind(kept, dropped), "a")
  utils::capture.output(identity_review$apply_merges(root, inputs = built$inputs))
  path <- file.path(root, identity_review$files$registry)
  expect_equal(read_csv(path)$middle_initial, c("Q", "R"))
  rebuilt <- build_lookup(f, renamed(), root, clear = TRUE, registry = path)$lookup
  expect_true(all(rebuilt$uid[rebuilt$first_name == "JORDAN"] == kept))
})

# Three profiles of one officer, appointed on three dates, and an unrelated one.
three <- function() {
  rbind(
    staged("CASEY", "M", "DOE", 1970, "1995-01-01"),
    staged("CASEY", c("M", "N"), "DOE", 1970, "1995-01-02"),
    staged("CASEY", NA, "DOE", 1970, "1995-01-03"),
    staged("RILEY", "P", "ELSEWHERE", 1972, "1996-01-01")
  )
}

test_that("merges that share a UID form groups with one survivor, and chains repoint the registry", {
  f <- fixture()
  root <- tempfile("identity")
  built <- build_lookup(f, three(), root)
  u <- vapply(c("1995-01-01", "1995-01-02", "1995-01-03"), function(d) {
    built$lookup$uid[built$lookup$first_name == "CASEY" & built$lookup$appointed == as.Date(d)][1]
  }, character(1))
  other <- uid_of(built$lookup, "RILEY", "ELSEWHERE", "P", 1972)
  path <- file.path(root, identity_review$files$registry)
  apply_rows <- function(pairs, keep) {
    write_sheet(root, pairs, keep)
    tryCatch(utils::capture.output(identity_review$apply_merges(root, inputs = built$inputs)),
             error = conditionMessage)
  }

  # A UID dropped into two others, or a cycle, has no single survivor.
  message <- apply_rows(rbind(c(u[1], u[2]), c(u[2], u[3])), c("a", "b"))
  expect_match(message, "merges on rows 2, 3 share UIDs but do not resolve")
  message <- apply_rows(rbind(c(u[1], u[2]), c(u[2], u[3]), c(u[3], u[1])), c("b", "b", "b"))
  expect_match(message, "rows 2, 3, 4")
  expect_false(file.exists(path))
  # The kept UID must be in the lookup.
  message <- apply_rows(rbind(c(id16(99), u[2])), "a")
  expect_match(message, "the UID that the merges on rows 2 keep is not in the officer lookup")

  # One group: the first profile keeps its UID and absorbs both others.
  output <- apply_rows(rbind(c(u[1], u[2]), c(u[3], u[1])), c("a", "b"))
  expect_match(output, "wrote 2 merges .* \\(3 registry rows added, 0 repointed\\)")
  registry <- read_csv(path)
  expect_equal(registry$appointed, c("1995-01-02", "1995-01-02", "1995-01-03"))
  expect_equal(registry$middle_initial, c("M", "N", ""))
  expect_true(all(registry$uid == u[1]))
  merged <- build_lookup(f, three(), root, registry = path)
  expect_true(all(merged$lookup$uid[merged$lookup$first_name == "CASEY"] == u[1]))

  # A later merge drops the survivor into the officer's other UID: its rows
  # are repointed, and its own aliases get rows.
  built <- merged
  original <- readLines(path)
  output <- apply_rows(rbind(c(u[1], other), c(u[1], u[2]), c(u[3], u[1])), c("b", "a", "b"))
  expect_match(output, "wrote 3 merges .* \\(1 registry rows added, 3 repointed\\)")
  expect_identical(readLines(paste0(path, ".bak")), original)
  registry <- read_csv(path)
  expect_true(all(registry$uid == other))
  chained <- build_lookup(f, three(), root, registry = path)$lookup
  expect_true(all(chained$uid == other))
})

test_that("an alias bound elsewhere stops the merge, and so does a merge the registry cannot express", {
  f <- fixture()
  root <- tempfile("identity")
  built <- build_lookup(f, three(), root)
  u <- vapply(c("1995-01-01", "1995-01-02", "1995-01-03"), function(d) {
    built$lookup$uid[built$lookup$first_name == "CASEY" & built$lookup$appointed == as.Date(d)][1]
  }, character(1))
  other <- uid_of(built$lookup, "RILEY", "ELSEWHERE", "P", 1972)
  path <- file.path(root, identity_review$files$registry)
  # An alias of the dropped UID is already bound to an unrelated UID.
  utils::write.csv(transform(staged("CASEY", "N", "DOE", 1970, "1995-01-02"), uid = other), path,
                   row.names = FALSE, na = "")
  original <- tools::md5sum(path)
  write_sheet(root, rbind(c(u[1], u[2])), "a")
  message <- tryCatch(identity_review$apply_merges(root, inputs = built$inputs), error = conditionMessage)
  expect_match(message, "already binds 1 aliases .* rows 2 drop to a UID that no merge drops")
  expect_identical(tools::md5sum(path), original)
  unlink(path)

  # Two employee numbers bound to one UID are a registry conflict, so a group
  # that merges two CLEAR-verified UIDs into a third cannot be expressed.
  utils::write.csv(data.frame(
    FIRST_NAME = "Casey", MIDDLE_NAME = c("M", "M"), LAST_NAME = "Doe",
    APPOINTED_DATE = c("1995-01-02", "1995-01-03"), BIRTH_YEAR = 1970, EMPLOYEE_NO = c("11", "12")
  ), f$clear, row.names = FALSE)
  rows <- rbind(three(), staged("CASEY", "M", "DOE", 1970, "1995-01-03"))
  built <- build_lookup(f, rows, root, clear = TRUE)
  write_sheet(root, rbind(c(u[1], u[2]), c(u[1], u[3])), c("a", "a"))
  message <- tryCatch(identity_review$apply_merges(root, inputs = built$inputs), error = conditionMessage)
  expect_match(message, "aliases of the merges on rows 2, 3 would not take the surviving UID \\(conflicting_registry: [0-9]+\\)")
  expect_match(message, "Nothing changed")
  expect_false(any(grepl(paste(c(u, other, "CASEY", "DOE"), collapse = "|"), message)))
  expect_false(file.exists(path))
  # Either merge alone binds one employee number and resolves.
  write_sheet(root, rbind(c(u[1], u[2]), c(u[1], u[3])), c("a", "a"), c("merge", ""))
  utils::capture.output(identity_review$apply_merges(root, inputs = built$inputs))
  merged <- build_lookup(f, rows, root, clear = TRUE, registry = path)$lookup
  expect_true(all(merged$uid[merged$appointed %in% as.Date(c("1995-01-01", "1995-01-02"))] == u[1]))
})

test_that("without merge decisions nothing is written", {
  root <- project()
  utils::capture.output(identity_review$review(root))
  output <- utils::capture.output(identity_review$apply_merges(root, inputs = list()))
  expect_match(output, "no merge decisions")
  expect_false(file.exists(file.path(root, identity_review$files$registry)))
})
