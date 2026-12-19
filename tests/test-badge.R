options(box.path = normalizePath(if (file.exists("proc/badge.R")) "." else ".."))
box::use(
  polars[as_polars_df, as_polars_series, pl], proc/badge, proc/integrity, proc/officer_table, proc/repeats,
  proc/spec, proc/uid,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_true, test_that]
)

# Officers: u3 and u4 are namesakes who share an appointment year and birth
# year, so a source keyed on the appointment year cannot tell them apart. u6
# and u7 share a last name with u3 and u1, and the last alias has no UID.
day <- function(x) as.Date(x)
officers <- function() {
  pl$DataFrame(
    first_name = c("A", "B", "C", "C", "D", "F", "H", "E"),
    middle_initial = NA_character_,
    last_name = c("ONE", "TWO", "SMITH", "SMITH", "FIVE", "SMITH", "ONE", "NULLMAN"),
    appointed = day(c("2000-01-01", "2001-01-01", "2002-03-01", "2002-06-01", "2003-01-01",
                      "2004-01-01", "2005-01-01", "2006-01-01")),
    yob = c(1970L, 1971L, 1972L, 1972L, 1973L, 1980L, 1975L, 1976L),
    uid = c(id16(c(1:7)), NA),
    uid_reason = c(rep("officer_profile", 7), "supplemental_roster_collision"),
    uid_status = c(rep("resolved", 7), "ambiguous"),
    appointed_year = c(2000L, 2001L, 2002L, 2002L, 2003L, 2004L, 2005L, 2006L),
    sources = rep(list("seen"), 8),
    uid_sources = rep(list("seen"), 8)
  )$with_columns(pl$col("middle_initial")$cast(pl$String),
                 pl$col(c("sources", "uid_sources"))$cast(pl$List(pl$String)))
}

on <- c("first_name", "middle_initial", "last_name", "appointed_year", "yob")

# Badge rows written directly, for the rule.
rule_history <- function() {
  badge_rows(list(
    list("100", id16(1), "2010-01-01", "2010-12-31"),
    list("300", id16(3), "2010-01-01", "2010-12-31"), list("300", id16(4), "2010-06-01", "2011-06-30"),
    list("400", id16(1), "2010-01-01", "2010-12-31"), list("400", NA, "2010-03-01", "2010-04-01"),
    list("600", id16(6), "2010-01-01", "2010-12-31"),
    list("700", id16(3), "2010-01-01", "2010-12-31"),
    list("800", id16(3), "2010-01-01", "2010-12-31"), list("800", id16(6), "2010-01-01", "2010-12-31"),
    list("920", id16(3), "2010-01-01", "2010-01-31"), list("920", id16(4), "2010-03-01", "2010-03-31"),
    list("950", id16(1), "2010-01-01", NA, "2010-06-30"),
    list("970", id16(7), "2010-01-01", "2010-12-31")
  ))
}

# Consumer rows: `Z` is in no alias, so its rows are unmatched by name; C
# SMITH is ambiguous between u3 and u4; A ONE resolves by name to u1.
consumer_rows <- function() {
  rows <- list(
    list("r01", "Z", "ONE", "0100", "2010-05-01", NA),             # unique, after normalizing
    list("r02", "Z", "SMITH", "300", "2010-07-01", NA),            # tie
    list("r03", "Z", "ONE", "400", "2010-03-15", NA),              # unknown holder blocks
    list("r04", "Z", "ONE", "400", "2010-05-01", NA),              # unique
    list("r05", "Z", "NOBODY", "100", "2010-05-01", NA),           # surname mismatch
    list("r06", "C", "SMITH", "600", "2010-05-01", NA),            # not a name-key candidate
    list("r07", "C", "SMITH", "700", "2010-05-01", NA),            # a name-key candidate
    list("r08", "C", "SMITH", "800", "2010-05-01", NA),            # candidates narrow a tie
    list("r09", "Z", "SMITH", "800", "2010-05-01", NA),            # the same tie, unmatched row
    list("r10", "Z", "ONE", "950", "2010-06-30", NA),              # open interval, at as_of
    list("r11", "Z", "ONE", "950", "2010-07-01", NA),              # open interval, after as_of
    list("r12", "Z", "ONE", "999", "2010-05-01", NA),              # no holder
    list("r13", "Z", "ONE", NA, "2010-05-01", NA),                 # no star
    list("r14", "Z", "ONE", "100", NA, NA),                        # no date
    list("r15", "A", "ONE", "970", "2010-05-01", NA),              # resolved by name; rule disagrees
    list("r16", "A", "ONE", "100", "2010-05-01", NA),              # resolved by name; rule agrees
    list("r17", "Z", "ONE", "100", "2012-01-01", "2010-05-01"),    # holder at the second date only
    list("r18", "Z", "SMITH", "920", "2010-01-15", "2010-03-15")   # one holder at each date
  )
  frame <- do.call(rbind, lapply(rows, function(r) {
    data.frame(consumer_id = r[[1]], first_name = r[[2]], last_name = r[[3]], star = r[[4]],
               date = day(r[[5]]), issued = day(r[[6]]))
  }))
  yob <- ifelse(frame$last_name == "SMITH", 1972L, 1970L)
  ay <- ifelse(frame$last_name == "SMITH", 2002L, 2000L)
  as_polars_df(frame)$with_columns(
    pl$lit(NA_character_)$alias("middle_initial"),
    pl$Series("appointed_year", ay), pl$Series("yob", yob)
  )
}

rule_root <- function() {
  root <- tempfile("cpad-badge-")
  write_at(officers(), root, "private/officer.parquet")
  write_at(rule_history(), root, "db/badge.parquet")
  write_at(consumer_rows(), root, "raw/consumer.parquet")
  root
}

outcomes_of <- function(root, dates) {
  assessed <- uid$badge_outcomes(file.path(root, "raw/consumer.parquet"), on, dates,
                                 file.path(root, "db/badge.parquet"),
                                 file.path(root, "private/officer.parquet"))
  rows <- as.data.frame(assessed$select("consumer_id", ".badge_outcome", ".badge_uid")$
                          sort("consumer_id")$collect())
  list(outcome = stats::setNames(rows$.badge_outcome, rows$consumer_id),
       uid = stats::setNames(rows$.badge_uid, rows$consumer_id),
       tally = badge$tally(assessed))
}

test_that("star numbers are normalized to whole numbers without leading zeros", {
  raw <- c(" 0123 ", "123.0", "1230.00", "100", "5", "0", "000", "", "  ", "12a", "1.5", "-12",
           "1e3", NA)
  got <- as.data.frame(pl$DataFrame(star = raw)$select(badge$normalize_star(pl$col("star"))))$star
  expect_identical(got, c("123", "123", "1230", "100", "5", rep(NA_character_, 9)))
})

test_that("the spec declares one roster, observed evidence and a consumer, and rejects both roles", {
  sources <- spec$sources()
  roles <- vapply(sources, function(s) {
    if (spec$badge_roster(s)) "roster"
    else if (!is.null(s$badge_evidence)) "observed"
    else if (!is.null(s$badge_consumer)) "consumer"
    else ""
  }, character(1))
  names(roles) <- vapply(sources, function(s) s$name, character(1))
  expect_identical(roles[roles != ""],
                   c(arrest = "consumer", assignment = "observed", complaint_accused = "consumer",
                     complaint_investigator = "consumer", force_status = "consumer", rank = "consumer",
                     star = "roster", stop = "observed", ticket = "consumer", warrant = "consumer"))
  star <- spec$get("star")
  expect_true(isFALSE(star$lookup))
  expect_identical(spec$stage_path(star, "keyed"), "db/stages/keyed/star.parquet")
  expect_identical(spec$stage_path(star, "raw"), "db/stages/raw/star.parquet")
  expect_identical(spec$badge_path(), "db/badge.parquet")
  expect_identical(spec$get("warrant")$badge_consumer, list(dates = "date", floor = 0.995))
  expect_identical(spec$get("arrest")$badge_consumer, list(dates = "dt", floor = 0.995))
  expect_identical(spec$get("rank")$badge_consumer, list(dates = "dt_start", floor = 0.995))
  expect_identical(spec$get("complaint_accused")$badge_consumer,
                   list(dates = c("incident_start", "incident_end"), floor = 0.995))

  roster <- list(name = "star", key = "regular", event = FALSE, order = "uid",
                 badge_evidence = list(kind = "roster", precedence = "a"))
  both <- list(name = "both", key = "regular", event = FALSE, order = "uid",
               badge_evidence = list(kind = "observed", date = "d"),
               badge_consumer = list(dates = "d", floor = 0.9))
  expect_error(spec$check_sources(list(roster, both)),
               "source `both` is declared as both badge evidence and a badge consumer")
  # The roster is evidence too.
  expect_error(spec$check_sources(list(modifyList(roster, list(badge_consumer = list(dates = "d", floor = 1))))),
               "both badge evidence and a badge consumer")
  consumer <- list(name = "c", key = "regular", event = FALSE, order = "uid",
                   badge_consumer = list(dates = "d", floor = 0.9))
  expect_identical(length(spec$check_sources(list(roster, consumer))), 2L)
  expect_error(spec$check_sources(list(consumer)), "exactly one badge roster source, not 0")
  expect_error(spec$check_sources(list(roster, modifyList(consumer, list(key = "asof", by = "last_name")))),
               "without a regular UID join")
  expect_error(spec$check_sources(list(roster, modifyList(consumer, list(badge_consumer = list(dates = "d", floor = 0))))),
               "floor")
  # The integrity checks reject such a spec too.
  expect_error(integrity$check(list(roster, both), root = tempfile()), "both badge evidence")
})

# The keyed roster stage, as `uid$join` writes it, without the names.
keyed_roster <- function(rows) {
  frame <- do.call(rbind, lapply(rows, function(r) {
    data.frame(star = r[[1]], uid = r[[2]], dt_start = day(r[[3]]), dt_end = day(r[[4]]),
               badge_source = r[[5]], star_type = r[[6]])
  }))
  as_of <- c(p596580_star = "2020-10-07", p540798 = "2019-12-05", p596580_title = "2020-10-07")
  as_polars_df(frame)$with_columns(
    pl$Series("as_of", day(as_of[frame$badge_source])),
    pl$Series("uid_status", ifelse(is.na(frame$uid), "ambiguous", "resolved")),
    pl$Series("uid_reason", ifelse(is.na(frame$uid), "supplemental_roster_collision", "officer_profile"))
  )
}

precedence <- c("p596580_star", "p540798", "p596580_title")

built <- function(roster, evidence = list()) {
  root <- tempfile("cpad-badge-")
  on.exit(unlink(root, recursive = TRUE))
  path <- write_at(roster, root, "keyed_star.parquet")
  paths <- lapply(names(evidence), function(name) {
    list(path = write_at(evidence[[name]], root, paste0(name, ".parquet")), date = "date")
  })
  names(paths) <- names(evidence)
  as.data.frame(badge$build(path, precedence, paths)$
                  sort("star", "dt_start", "uid", "badge_source", nulls_last = TRUE)$collect())
}

test_that("each officer and star keeps the intervals of the highest-ranked release", {
  rows <- built(keyed_roster(list(
    list("10", id16(1), "2000-01-01", "2005-12-31", "p596580_star", "PO"),
    list("10", id16(1), "1999-01-01", NA, "p540798", "PO"),             # superseded
    list("10", id16(1), "2001-01-01", "2002-01-01", "p596580_title", NA),  # superseded
    list("20", id16(2), "2003-01-01", NA, "p540798", "PO"),             # the pair's best release
    list("20", id16(2), "2003-02-01", "2004-01-01", "p596580_title", NA),  # superseded
    list("30", id16(3), "2006-01-01", "2006-12-31", "p596580_title", NA),  # only release
    list("40", NA, "2007-01-01", "2007-12-31", "p596580_star", "PO"),     # no uid: every
    list("40", NA, "2008-01-01", NA, "p540798", "PO")                     # release is kept
  )))
  expect_identical(paste(rows$star, rows$badge_source),
                   c("10 p596580_star", "20 p540798", "30 p596580_title", "40 p596580_star",
                     "40 p540798"))
  # Open intervals keep a null end and run to their own release's as_of.
  expect_equal(rows$dt_end[rows$star == "20"], day(NA))
  expect_equal(rows$as_of[rows$badge_source == "p540798"], day(c("2019-12-05", "2019-12-05")))
  expect_true(all(is.na(rows$days)))
})

test_that("repeated, inverted, starless and undated intervals are left out", {
  rows <- built(keyed_roster(list(
    list("10", id16(1), "2000-01-01", "2005-12-31", "p596580_star", "PO"),
    list("010", id16(1), "2000-01-01", "2005-12-31", "p596580_star", "PO"),  # a repeat once normalized
    list("11", id16(1), "2006-01-01", "2006-12-31", "p596580_star", "PO"),
    list("11", id16(1), "2006-01-01", "2006-12-31", "p596580_star", "SGT"),  # type differs: null
    list("12", id16(1), "2007-05-01", "2007-01-01", "p596580_star", "PO"),   # ends before it starts
    list("13", id16(2), "2007-05-01", "2007-01-01", "p596580_star", "PO"),   # inverted, so the
    list("13", id16(2), "2007-01-01", "2007-12-31", "p540798", "PO"),        # next release counts
    list("0", id16(1), "2008-01-01", NA, "p596580_star", "PO"),              # no star
    list("14", id16(1), NA, NA, "p596580_star", "PO"),                       # no start
    list("15", id16(1), "2009-01-01", "2009-01-01", "p596580_star", "PO")    # one day is kept
  )))
  expect_identical(paste(rows$star, rows$badge_source),
                   c("10 p596580_star", "11 p596580_star", "13 p540798", "15 p596580_star"))
  expect_identical(rows$star_type, c("PO", NA, "PO", "PO"))
})

test_that("observed use adds one span per officer and star from rows resolved by name", {
  seen <- pl$DataFrame(
    uid = c(id16(1), id16(1), id16(1), id16(1), NA, id16(2)),
    uid_status = c("resolved", "resolved", "resolved", "resolved", "unmatched", "resolved"),
    star = c("10", "010", "10", "11", "10", NA),
    date = day(c("2001-01-03", "2001-01-01", "2001-01-03", "2001-02-01", "2001-03-01", "2001-04-01"))
  )
  rows <- built(keyed_roster(list(list("10", id16(1), "2000-01-01", "2005-12-31", "p596580_star", "PO"))),
                list(seen = seen))
  observed <- rows[rows$badge_source == "seen", ]
  expect_identical(observed$star, c("10", "11"))
  expect_equal(observed$dt_start, day(c("2001-01-01", "2001-02-01")))
  expect_equal(observed$dt_end, day(c("2001-01-03", "2001-02-01")))
  expect_identical(observed$days, c(2L, 1L))
  expect_equal(observed$as_of, day(c("2001-02-01", "2001-02-01")))
  expect_true(all(is.na(observed$star_type)))
})

test_that("overlap marks rows that another holder's row for the star overlaps", {
  rows <- built(keyed_roster(list(
    list("10", id16(1), "2000-01-01", "2005-12-31", "p596580_star", "PO"),
    list("10", id16(3), "2005-12-31", NA, "p596580_star", "PO"),        # shares one day with u1
    list("11", id16(1), "2000-01-01", "2005-12-31", "p596580_star", "PO"),
    list("11", id16(3), "2006-01-01", "2006-12-31", "p596580_star", "PO"),  # the next day
    list("12", id16(2), "2000-01-01", NA, "p540798", "PO"),             # open to 2019-12-05
    list("12", NA, "2019-12-05", "2019-12-31", "p596580_star", "PO"),  # an unknown holder
    list("13", id16(4), "2000-01-01", "2000-12-31", "p596580_star", "PO"),
    list("13", id16(5), "2001-01-01", "2001-12-31", "p596580_star", "PO")
  )), list(seen = pl$DataFrame(uid = id16(1), uid_status = "resolved", star = "10",
                               date = day(c("2003-01-01", "2003-06-01")))))
  flag <- stats::setNames(rows$overlap, paste(rows$star, rows$uid, rows$badge_source))
  # The observed span overlaps only its own officer's roster row.
  expect_identical(unname(flag[c(paste("10", id16(1), "p596580_star"), paste("10", id16(3), "p596580_star"),
                                 paste("10", id16(1), "seen"))]), c(TRUE, TRUE, FALSE))
  expect_identical(unname(flag[grepl("^1[13] ", names(flag))]), rep(FALSE, 4L))
  expect_identical(unname(flag[grepl("^12 ", names(flag))]), c(TRUE, TRUE))
})

test_that("each branch of the star + date rule, at one date", {
  root <- rule_root()
  on.exit(unlink(root, recursive = TRUE))
  got <- outcomes_of(root, "date")
  expected <- c(r01 = "resolved", r02 = "tie", r03 = "unknown_holder", r04 = "resolved",
                r05 = "surname_mismatch", r06 = "not_a_name_candidate", r07 = "resolved",
                r08 = "resolved", r09 = "tie", r10 = "resolved", r11 = "no_holder", r12 = "no_holder",
                r15 = "resolved", r16 = "resolved", r17 = "no_holder", r18 = "resolved")
  expect_identical(got$outcome, expected)
  expect_identical(unname(got$uid[c("r01", "r04", "r07", "r08", "r10", "r15", "r16", "r18")]),
                   id16(c(1, 1, 3, 3, 1, 7, 1, 3)))
  expect_true(all(is.na(got$uid[got$outcome != "resolved"])))
  expect_equal(got$tally, c(unresolved = 14, resolved = 6, tie = 2, unknown_holder = 1,
                            no_holder = 3, surname_mismatch = 1, not_a_name_candidate = 1,
                            named = 2, one = 2, agree = 1))
})

test_that("a holder at any declared date counts", {
  root <- rule_root()
  on.exit(unlink(root, recursive = TRUE))
  got <- outcomes_of(root, c("date", "issued"))
  expect_identical(unname(got$outcome[c("r17", "r18")]), c("resolved", "tie"))
  expect_identical(unname(got$uid["r17"]), id16(1))
  expect_equal(got$tally[c("unresolved", "resolved", "tie", "no_holder")],
               c(unresolved = 14, resolved = 6, tie = 3, no_holder = 2))
})

test_that("the UID join resolves only the rows the rule settles and keeps the rest", {
  root <- rule_root()
  on.exit(unlink(root, recursive = TRUE))
  plain <- as.data.frame(uid$join(file.path(root, "raw/consumer.parquet"), on,
                                  officer_path = file.path(root, "private/officer.parquet"))$
                           sort("consumer_id")$collect())
  joined <- as.data.frame(uid$join(file.path(root, "raw/consumer.parquet"), on,
                                   officer_path = file.path(root, "private/officer.parquet"),
                                   badge_path = file.path(root, "db/badge.parquet"),
                                   badge_dates = "date")$sort("consumer_id")$collect())
  expect_identical(names(joined), names(plain))
  expect_identical(nrow(joined), 18L)
  settled <- c("r01", "r04", "r07", "r08", "r10", "r18")
  is_settled <- joined$consumer_id %in% settled
  expect_identical(joined$uid[is_settled], id16(c(1, 1, 3, 3, 1, 3)))
  expect_true(all(joined$uid_status[is_settled] == "resolved"))
  expect_true(all(joined$uid_reason[is_settled] == "badge_date"))
  # The officer's appointment date replaces the candidates' date.
  expect_equal(joined$appointed[is_settled],
                   day(c("2000-01-01", "2000-01-01", "2002-03-01", "2002-03-01", "2000-01-01",
                         "2002-03-01")))
  expect_equal(plain$appointed[plain$consumer_id == "r07"], day(NA))
  # Every other row keeps its name-key result.
  expect_identical(joined[!is_settled, ], plain[!is_settled, ])
  expect_identical(plain$uid_reason[plain$consumer_id %in% c("r06", "r07")],
                   rep("multiple_uid_candidates", 2L))
  expect_identical(plain$uid[plain$consumer_id %in% c("r15", "r16")], id16(c(1, 1)))
})

# ---------------------------------------------------------------------------
# The integrity checks of the badge history and of a consumer.
# ---------------------------------------------------------------------------

check_sources <- spec$check_sources(list(
  list(name = "consumer", key = "regular", on = on, event = FALSE, order = "consumer_id",
       id = "consumer_id", badge_consumer = list(dates = "date", floor = 0.5)),
  list(name = "seen", key = "regular", on = spec$officer_order(), event = FALSE, lookup = TRUE,
       order = c("uid", "date"), badge_evidence = list(kind = "observed", date = "date")),
  list(name = "star", key = "regular", on = spec$officer_order(), event = FALSE, lookup = FALSE,
       order = c("uid", "star", "dt_start"),
       badge_evidence = list(kind = "roster", precedence = precedence))
))

alias <- function(i) {
  frame <- as.data.frame(officers()$select("first_name", "middle_initial", "last_name", "appointed", "yob"))
  frame[i, , drop = FALSE]
}

# The database of `check_sources`, built with `uid$join`, `badge$build` and
# `officer_table$build`.
badge_db <- function() {
  root <- tempfile("cpad-badge-db-")
  officer <- write_at(officers(), root, "private/officer.parquet")
  write_at(officer_table$build(officer)$collect(), root, spec$officer_table_path())
  star_spec <- check_sources[[3L]]
  seen_spec <- check_sources[[2L]]
  consumer_spec <- check_sources[[1L]]
  intervals <- data.frame(
    who = c(1, 1, 1, 3, 4, 2, 8, 1, 7),
    star = c("100", "100", "100", "700", "0", "200", "400", "400", "970"),
    dt_start = day(c("2010-01-01", "2009-01-01", "2010-01-01", "2010-01-01", "2010-01-01",
                     "2010-05-01", "2010-03-01", "2010-01-01", "2010-01-01")),
    dt_end = day(c("2010-12-31", NA, "2010-12-31", "2010-12-31", NA, "2010-01-01", "2010-04-01",
                   "2010-12-31", "2010-12-31")),
    badge_source = c("p596580_star", "p540798", rep("p596580_star", 7)),
    star_type = c("PO", "PO", "PO", "PO", "PO", "PO", "PO", "PO", "PO")
  )
  as_of <- c(p596580_star = "2020-10-07", p540798 = "2019-12-05")
  raw_star <- cbind(alias(intervals$who), intervals[-1L], as_of = day(as_of[intervals$badge_source]))
  write_at(as_polars_df(raw_star), root, spec$stage_path(star_spec, "raw"))
  write_at(uid$join(file.path(root, spec$stage_path(star_spec, "raw")), star_spec$on,
                 officer_path = officer)$collect(), root, spec$stage_path(star_spec, "keyed"))
  raw_seen <- cbind(alias(c(1, 1, 2)), star = c("100", "100", "200"),
                    date = day(c("2010-02-01", "2010-02-03", "2010-02-01")))
  raw_seen <- rbind(raw_seen, data.frame(first_name = "Z", middle_initial = NA, last_name = "ONE",
                                         appointed = day("2000-01-01"), yob = 1970L, star = "300",
                                         date = day("2010-02-01")))
  write_at(as_polars_df(raw_seen), root, spec$stage_path(seen_spec, "raw"))
  write_at(uid$join(file.path(root, spec$stage_path(seen_spec, "raw")), seen_spec$on,
                 officer_path = officer)$collect(), root, spec$stage_path(seen_spec, "keyed"))
  badge_path <- file.path(root, spec$badge_path())
  write_at(badge$build(file.path(root, spec$stage_path(star_spec, "keyed")), precedence,
                    list(seen = list(path = file.path(root, spec$stage_path(seen_spec, "keyed")),
                                     date = "date")))$collect(), root, spec$badge_path())
  ids <- c("r01", "r03", "r05", "r07", "r12", "r13", "r15", "r16")
  rows <- consumer_rows()$filter(pl$col("consumer_id")$is_in(pl$lit(as_polars_series(ids))$implode()))
  write_at(rows, root, spec$stage_path(consumer_spec, "raw"))
  write_at(uid$join(file.path(root, spec$stage_path(consumer_spec, "raw")), consumer_spec$on,
                 officer_path = officer, badge_path = badge_path, badge_dates = "date")$collect(),
        root, spec$stage_path(consumer_spec, "keyed"))
  root
}

badge_failures <- function(root, sources = check_sources) {
  failures(integrity$check(sources, root = root))
}

edit <- function(root, path, f) {
  frame <- pl$read_parquet(file.path(root, path))
  f(frame)$write_parquet(file.path(root, path))
}

test_that("a valid badge history and consumer pass, with their facts", {
  root <- badge_db()
  on.exit(unlink(root, recursive = TRUE))
  result <- integrity$check(check_sources, root = root)
  expect_identical(badge_failures(root), character())
  facts <- stats::setNames(result$badge$value, result$badge$fact)
  expect_identical(unname(facts[c(
    "rows from `p596580_star`", "rows from `p540798`", "rows from `seen`", "keyed star rows",
    "roster rows left out: no star or no start date", "roster rows left out: end before start",
    "roster rows left out: repeated in one release",
    "roster rows left out: superseded by a higher-ranked release",
    "rows without a `uid` (an unknown holder)"
  )]), c("5", "0", "2", "9", "1", "1", "1", "1", "1"))
  expect_identical(unname(facts[c(
    "`consumer`: rows the name key leaves unresolved, with a star and a date",
    "`consumer`: resolved by star and date (`badge_date`)",
    "`consumer`: left unresolved: a holder without a `uid`",
    "`consumer`: left unresolved: no holder",
    "`consumer`: left unresolved: no holder with the row's last name",
    "`consumer`: rows resolved by name, with a star and a date",
    "`consumer`: the rule returns one officer (coverage)",
    "`consumer`: that officer is the name-key `uid` (precision)",
    "`consumer`: least precision (`floor` in `proc/spec.R`)"
  )]), c("5", "2", "1", "1", "1", "2", "2 (100.00%)", "1 (50.00%)", "50.00%"))
  # The report holds counts only.
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = check_sources, root = root))
  report <- readLines(out)
  expect_true("## Badge history and fallback" %in% report)
  expect_true(!any(grepl("SMITH|NOBODY|ONE\\b", report)))
})

test_that("a wrong overlap flag, a missing row or a changed badge_date row fails", {
  overlap <- "db/badge.parquet: `overlap` is true exactly when a row of another holder for the same star overlaps in time"
  roster <- paste("db/badge.parquet: roster rows are the keyed star rows less those without a star or start date,",
                  "with an end before the start, repeated in one release, or superseded by a higher-ranked release")
  observed <- paste("db/badge.parquet: observed rows are the distinct (`uid`, `star`) pairs of each observed",
                    "source's rows resolved by name with a star and a date")
  settled <- paste("db/consumer.parquet: `uid_reason` is `badge_date` exactly on the rows that the star + date",
                   "rule resolves from the raw stage, with its `uid`")
  root <- badge_db()
  on.exit(unlink(root, recursive = TRUE))
  edit(root, "db/badge.parquet", function(frame) frame$with_columns(!pl$col("overlap")))
  expect_identical(badge_failures(root), overlap)

  root2 <- badge_db()
  on.exit(unlink(root2, recursive = TRUE), add = TRUE)
  edit(root2, "db/badge.parquet", function(frame) {
    frame$filter(!(pl$col("badge_source")$eq("seen") & pl$col("star")$eq("200")))
  })
  expect_identical(badge_failures(root2), observed)
  edit(root2, "db/badge.parquet", function(frame) frame$filter(!pl$col("star")$eq("970")))
  expect_identical(sort(badge_failures(root2)), sort(c(observed, roster)))

  root3 <- badge_db()
  on.exit(unlink(root3, recursive = TRUE), add = TRUE)
  edit(root3, "db/consumer.parquet", function(frame) {
    frame$with_columns(pl$when(pl$col("uid_reason")$eq("badge_date") & pl$col("consumer_id")$eq("r07"))$
                         then(pl$lit(id16(4)))$otherwise(pl$col("uid"))$alias("uid"))
  })
  expect_identical(badge_failures(root3), settled)
})

# The consumer declared distinct with a varying `star`, its raw rows edited
# by `f`, and its keyed stage merged as `_targets.R` merges it.
merging <- check_sources
merging[[1L]]$distinct <- TRUE
merging[[1L]]$keyed_vary <- "star"

merged_db <- function(f) {
  root <- badge_db()
  consumer <- merging[[1L]]
  edit(root, spec$stage_path(consumer, "raw"), f)
  raw <- file.path(root, spec$stage_path(consumer, "raw"))
  join <- uid$join(raw, consumer$on, officer_path = file.path(root, "private/officer.parquet"),
                   badge_path = file.path(root, spec$badge_path()), badge_dates = "date")
  write_at(repeats$drop(join, resolved = TRUE, vary = "star")$collect(), root,
        spec$stage_path(consumer, "keyed"))
  list(root = root,
       removed = list(consumer = c(repeats$tally(pl$scan_parquet(raw)),
                                   repeats$tally(join, resolved = TRUE, vary = "star"))))
}

merged_failures <- function(db) {
  failures(integrity$check(merging, root = db$root, removed = db$removed))
}

test_that("a row the rule resolves keeps badge_date through a keyed merge unless a named row joins it", {
  settled <- paste("db/consumer.parquet: `uid_reason` is `badge_date` exactly on the rows that the star +",
                   "date rule resolves from the raw stage, with its `uid`, and `officer_aliases` where the",
                   "keyed stage merges such a row with a row resolved by name")
  reason <- function(root, id) {
    frame <- pl$read_parquet(file.path(root, "db/consumer.parquet"))$
      filter(pl$col("consumer_id")$eq(id))
    as.data.frame(frame$select("uid", "uid_reason", "star"))
  }
  # r16, resolved by name to u1, becomes a second listing of r01, which the
  # rule resolves to u1: the merged row is officer_aliases, with no star.
  named <- merged_db(function(frame) {
    frame$with_columns(pl$when(pl$col("consumer_id")$eq("r16"))$then(pl$lit("r01"))$
                         otherwise(pl$col("consumer_id"))$alias("consumer_id"))
  })
  on.exit(unlink(named$root, recursive = TRUE))
  expect_equal(named$removed$consumer[["keyed_variants"]], 1)
  expect_identical(reason(named$root, "r01"),
                   data.frame(uid = id16(1), uid_reason = "officer_aliases", star = NA_character_))
  expect_identical(merged_failures(named), character())
  edit(named$root, "db/consumer.parquet", function(frame) {
    frame$with_columns(pl$when(pl$col("consumer_id")$eq("r01"))$then(pl$lit("badge_date"))$
                         otherwise(pl$col("uid_reason"))$alias("uid_reason"))
  })
  expect_identical(merged_failures(named), settled)

  # A second listing of r01 under another unknown name and the same star,
  # which the rule also resolves to u1: one badge_date row.
  ruled <- merged_db(function(frame) {
    copy <- frame$filter(pl$col("consumer_id")$eq("r01"))$
      with_columns(pl$lit("Y")$alias("first_name"), pl$lit("100")$alias("star"))
    pl$concat(frame, copy)
  })
  on.exit(unlink(ruled$root, recursive = TRUE), add = TRUE)
  expect_equal(ruled$removed$consumer[["keyed_variants"]], 1)
  expect_identical(reason(ruled$root, "r01"),
                   data.frame(uid = id16(1), uid_reason = "badge_date", star = NA_character_))
  expect_identical(merged_failures(ruled), character())
  edit(ruled$root, "db/consumer.parquet", function(frame) {
    frame$with_columns(pl$when(pl$col("consumer_id")$eq("r01"))$then(pl$lit("officer_aliases"))$
                         otherwise(pl$col("uid_reason"))$alias("uid_reason"))
  })
  expect_identical(merged_failures(ruled), settled)
})

test_that("the fallback comes before ruling out later hires, and the checks follow that order", {
  # A namesake of u1 first appointed in 2011, after every date, so that A ONE
  # has two candidates on its name alone. r16's star resolves it by star and
  # date, although ruling out the later hire would resolve it too. r15's star
  # belongs to no candidate, so ruling out the later hire resolves it.
  dated <- merging
  dated[[1L]]$on <- c("first_name", "middle_initial", "last_name")
  dated[[1L]]$appointed_by <- "date"
  consumer <- dated[[1L]]
  root <- badge_db()
  on.exit(unlink(root, recursive = TRUE))
  officer_path <- file.path(root, "private/officer.parquet")
  later <- officers()$filter(pl$col("uid")$eq(id16(1)))$with_columns(
    pl$lit(day("2011-01-01"))$alias("appointed"), pl$lit(2011L)$alias("appointed_year"),
    pl$lit(1985L)$alias("yob"), pl$lit(id16(9))$alias("uid")
  )
  pl$concat(pl$read_parquet(officer_path), later)$write_parquet(officer_path)
  write_at(officer_table$build(officer_path)$collect(), root, spec$officer_table_path())
  raw <- file.path(root, spec$stage_path(consumer, "raw"))
  join <- uid$join(raw, consumer$on, officer_path = officer_path, badge_path = file.path(root, spec$badge_path()),
                   badge_dates = "date", appointed_by = "date")
  write_at(repeats$drop(join, resolved = TRUE, vary = "star")$collect(), root, spec$stage_path(consumer, "keyed"))
  keyed <- as.data.frame(pl$read_parquet(file.path(root, spec$stage_path(consumer, "keyed")))$
                           filter(pl$col("consumer_id")$is_in(pl$lit(c("r15", "r16"))$implode()))$
                           sort("consumer_id")$select("uid", "uid_reason"))
  expect_identical(keyed, data.frame(uid = id16(c(1, 1)), uid_reason = c(uid$later_hires_reason, "badge_date")))
  removed <- list(consumer = c(repeats$tally(pl$scan_parquet(raw)), repeats$tally(join, resolved = TRUE, vary = "star")))
  result <- integrity$check(dated, root = root, removed = removed)
  expect_identical(failures(result), character())
  facts <- stats::setNames(result$later_hires$value, result$later_hires$fact)
  expect_identical(unname(facts[["`consumer`: resolved by ruling out later hires (`later_hires_ruled_out`)"]]), "1")
})

test_that("precision below the consumer's floor fails validation", {
  root <- badge_db()
  on.exit(unlink(root, recursive = TRUE))
  strict <- check_sources
  strict[[1L]]$badge_consumer$floor <- 0.995
  gate <- paste("db/consumer.parquet: on rows resolved by name, the star + date rule returns the name-key",
                "`uid` on at least 99.5% of the rows where it returns one officer (violations: disagreements",
                "beyond 0.5%)")
  expect_identical(badge_failures(root, strict), gate)
  out <- file.path(root, "validation.md")
  expect_error(integrity$validate(out, sources = strict, root = root), gate, fixed = TRUE)
})

# A consumer without a name key, beside the sources of `check_sources`, and
# the database of `badge_db()` with its raw stage and its keyed stage as
# `_targets.R` joins it. Its made-up rows: stars 100 and 0700 that one holder
# held on the day, late in it for k2, star 400, which a holder without a
# `uid` blocks, star 999 that no one held, no star, and star 200 of the
# observed source.
nameless_sources <- spec$check_sources(c(check_sources, list(
  list(name = "nameless", key = "regular", on = character(), event = FALSE, order = c("dt", "nameless_id"),
       id = "nameless_id", unique = "nameless_id", badge_consumer = list(dates = "dt"))
)))

nameless_db <- function() {
  root <- badge_db()
  s <- nameless_sources[[4L]]
  rows <- pl$DataFrame(
    nameless_id = sprintf("k%d", 1:6), star = c("100", "0700", "400", "999", NA, "200"),
    dt = c("2010-06-01 08:00", "2010-06-01 23:00", "2010-03-15 08:00", "2010-06-01 08:00", "2010-06-01 08:00",
           "2010-02-01 08:00")
  )$with_columns(pl$col("dt")$str$to_datetime("%Y-%m-%d %H:%M"))
  raw <- write_at(rows, root, spec$stage_path(s, "raw"))
  write_at(uid$join(raw, s$on, badge_path = file.path(root, spec$badge_path()), badge_dates = "dt")$collect(),
           root, spec$stage_path(s, "keyed"))
  root
}

test_that("a consumer without a name key passes when each row has the rule's UID columns, with its facts", {
  root <- nameless_db()
  on.exit(unlink(root, recursive = TRUE))
  keyed <- as.data.frame(pl$read_parquet(file.path(root, "db/nameless.parquet"))$sort("nameless_id"))
  expect_identical(keyed$uid, c(id16(c(1, 3)), NA, NA, NA, id16(2)))
  expect_identical(keyed$uid_reason, c("badge_date", "badge_date", "no_resolved_officer_candidate",
                                       "no_officer_candidate", "incomplete_officer_key", "badge_date"))
  result <- integrity$check(nameless_sources, root = root)
  expect_identical(failures(result), character())
  facts <- stats::setNames(result$badge$value, result$badge$fact)
  expect_identical(unname(facts[c(
    "`nameless`: rows with a star and a date, without a name key",
    "`nameless`: resolved by star and date (`badge_date`)",
    "`nameless`: left unresolved: two or more holders",
    "`nameless`: left unresolved: a holder without a `uid`",
    "`nameless`: left unresolved: no holder"
  )]), c("5", "3", "0", "1", "1"))
  # It has no rows resolved by name, so no precision.
  expect_false(any(grepl("^`nameless`: .*(precision|coverage|floor)", result$badge$fact)))

  rule <- paste("db/nameless.parquet: `uid`, `uid_status` and `uid_reason` are those that the star + date rule",
                "alone gives the row's `star` at `dt`")
  set <- function(id, ...) {
    values <- list(...)
    edit(root, "db/nameless.parquet", function(frame) {
      frame$with_columns(!!!unname(Map(function(value, column) {
        pl$when(pl$col("nameless_id")$eq(id))$then(pl$lit(value))$otherwise(pl$col(column))$alias(column)
      }, values, names(values))))
    })
  }
  check <- function() failures(integrity$check(nameless_sources, root = root))
  # A resolved row left unmatched, a blocked row taken as ambiguous, a row
  # resolved to another officer, and a blocked row resolved to an officer who
  # held the star, each on its own.
  set("k1", uid = NA_character_, uid_status = "unmatched", uid_reason = "no_officer_candidate")
  expect_identical(check(), rule)
  set("k1", uid = id16(1), uid_status = "resolved", uid_reason = "badge_date")
  expect_identical(check(), character())
  set("k3", uid_status = "ambiguous")
  expect_identical(check(), rule)
  set("k3", uid_status = "unmatched")
  set("k6", uid = id16(1))
  expect_identical(check(), rule)
  set("k6", uid = id16(2))
  set("k3", uid = id16(1), uid_status = "resolved", uid_reason = "badge_date")
  expect_identical(check(), rule)
})
