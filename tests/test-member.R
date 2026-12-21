options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  polars[as_polars_df, pl],
  proc/member,
  proc/spec,
  proc/uid,
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

# Every value below is synthetic: member IDs, UIDs and codes are made up.

# Scores as `member$score()` returns them, from vectors.
scores <- function(member_id, n, uid, k, k2) {
  as_polars_df(data.frame(member_id = member_id, n = as.integer(n), uid = uid, k = as.integer(k),
                          k2 = as.integer(k2)))$lazy()
}
decided_ids <- function(frame, rule) sort(as.data.frame(member$decided(frame, rule)$collect())$member_id)

test_that("each rule decides at its thresholds, in whole numbers, and fails just below them", {
  arrest <- member$rules$arrest
  frame <- scores(
    c("n_edge", "n_short", "share_edge", "share_short", "margin_edge", "margin_short", "tie", "none"),
    c(3, 2, 5, 10, 10, 10, 4, 4),
    c("u1", "u2", "u3", "u4", "u5", "u6", "u7", NA),
    c(3, 2, 4, 7, 8, 8, 4, 0),
    c(0, 0, 1, 0, 5, 6, 4, 0)
  )
  # 3 of 3; 4 of 5 is 80% with a margin of 60%; 8 of 10 over 5 is a margin of 30%.
  expect_identical(decided_ids(frame, arrest), c("margin_edge", "n_edge", "share_edge"))
  unit <- member$rules$unit
  frame <- scores(c("n_edge", "n_short", "margin_edge", "margin_short"), c(5, 4, 10, 10),
                  c("u1", "u2", "u3", "u4"), c(5, 4, 8, 8), c(0, 0, 6, 7))
  expect_identical(decided_ids(frame, unit), c("margin_edge", "n_edge"))
  beat <- member$rules$beat
  frame <- scores(c("n_edge", "n_short", "share_edge", "share_short", "margin_short"), c(2, 1, 5, 5, 10),
                  c("u1", "u2", "u3", "u4", "u5"), c(2, 1, 3, 2, 6), c(0, 0, 0, 0, 4))
  expect_identical(decided_ids(frame, beat), c("n_edge", "share_edge"))
})

test_that("the top officer has the most evidence and then the least uid, and a tie has no margin", {
  days <- as_polars_df(data.frame(member_id = "m", day = c("1", "2", "3", "4")))$lazy()
  hits <- as_polars_df(data.frame(member_id = "m", day = c("1", "2", "3", "4", "1", "2", "3", "4"),
                                  uid = c(rep("u_b", 4), rep("u_a", 4))))$lazy()
  scored <- as.data.frame(member$score(days, hits)$collect())
  expect_identical(scored$uid, "u_a")
  expect_identical(c(scored$n, scored$k, scored$k2), c(4L, 4L, 4L))
  expect_identical(nrow(as.data.frame(member$decided(member$score(days, hits), member$rules$beat)$collect())), 0L)
  # Leaving out the top officer makes the runner-up the top one.
  dropped <- as.data.frame(member$score(days, hits, pl$DataFrame(uid = "u_a")$lazy())$collect())
  expect_identical(c(dropped$uid, as.character(dropped$k2)), c("u_b", "0"))
})

test_that("a pass names no officer it would name twice, and later passes leave the named officers out", {
  # m1 and m2 both point to u_shared; m3 points to u_taken first and u_next
  # second. u_taken is left out from the start, so m3 takes u_next.
  days <- as_polars_df(data.frame(member_id = rep(c("m1", "m2", "m3"), each = 5),
                                  day = rep(as.character(1:5), 3)))
  hits <- as_polars_df(data.frame(
    member_id = c(rep("m1", 5), rep("m2", 5), rep("m3", 10)),
    day = c(as.character(1:5), as.character(1:5), as.character(1:5), as.character(1:5)),
    uid = c(rep("u_shared", 10), rep("u_taken", 5), rep("u_next", 5))
  ))
  named <- as.data.frame(member$passes(days, hits, pl$DataFrame(uid = "u_taken"), member$rules$unit))
  expect_identical(named$member_id, "m3")
  expect_identical(named$uid, "u_next")
  # A first pass names m4; the second pass, without m4's officer, names m5.
  days <- as_polars_df(data.frame(member_id = rep(c("m4", "m5"), each = 5), day = rep(as.character(1:5), 2)))
  hits <- as_polars_df(data.frame(member_id = c(rep("m4", 5), rep("m5", 10)),
                                  day = c(as.character(1:5), as.character(1:5), as.character(1:5)),
                                  uid = c(rep("u_four", 5), rep("u_four", 5), rep("u_five", 5))))
  named <- as.data.frame(member$passes(days, hits, pl$DataFrame(uid = character()), member$rules$unit))
  expect_identical(named$member_id, c("m4", "m5"))
  expect_identical(named$uid, c("u_four", "u_five"))
  expect_identical(named$pass, c(1L, 2L))
})

test_that("the codes compare without leading zeros or other characters", {
  frame <- pl$DataFrame(x = c("0111A", " 011 ", "000", "1-2-3", "0", NA, "J", "00012345"))
  codes <- as.data.frame(frame$select(member$beat_code(pl$col("x"))$alias("beat"),
                                      member$unit_code(pl$col("x"))$alias("unit"),
                                      member$arrest_code(pl$col("x"))$alias("cb")))
  expect_identical(codes$beat, c("111A", "11", NA, "123", NA, NA, "J", "12345"))
  expect_identical(codes$unit, c(NA, "11", "0", NA, "0", NA, NA, "12345"))
  expect_identical(codes$cb, c(NA, "11", NA, NA, NA, NA, NA, "12345"))
})

# ---------------------------------------------------------------------------
# The whole crosswalk on a synthetic build.
# ---------------------------------------------------------------------------

# One stop row: a member ID in a role on a day of 2022 (or `date`), with its
# submitting beat and unit, a cited arrest and its keyed `uid`.
row <- function(member_id, role, day, beat = NA, unit = NA, cb = NA, uid = NA, hour = 12L,
                date = "2022-01-01", id = NULL) {
  data.frame(member_id = member_id, role = role,
             dt = as.POSIXct(date, tz = "UTC") + (day - 1) * 86400 + hour * 3600,
             submitting_beat = beat, submitting_unit = unit,
             enforcement_type = ifelse(is.na(cb), NA, "ARR"), enforcement_id = cb,
             uid = uid, stringsAsFactors = FALSE)
}

synthetic <- function() {
  rows <- rbind(
    # Exact: e1's named rows have one uid; e2's two, a conflict that no
    # other source can settle, though its unit evidence would name u_unit.
    row("e1", "first", 1:2, uid = "u_e1", date = "2020-06-01"),
    row("e2", "first", 1, uid = "u_x", date = "2020-06-01"),
    row("e2", "second", 2, uid = "u_y", date = "2020-06-01"),
    row("e2", "first", 1:5, unit = "044"),
    # Arrests: a1 cites three arrests of u_a1 (one also of u_p).
    row("a1", "first", 1:3, cb = c("0001", "0002", "0003")),
    # Too few arrests: a2 cites two.
    row("a2", "second", 1:2, cb = c("0004", "0005")),
    # The beat check: r1's arrests name u_r_arrest, its beat u_r_beat.
    row("r1", "first", 1:3, cb = c("0006", "0007", "0008"), beat = "0222"),
    # Units: u1 is alone in unit 011 on five days; d1 and d2 share unit 033
    # and its one officer, so no pass names either.
    row("u1", "first", 1:5, unit = "011"),
    row("d1", "first", 1:5, unit = "033"),
    row("d2", "second", 1:5, unit = "033"),
    # Beats: b_low on two days, b_high on four, b_cited on two with an
    # arrest of its beat officer, b_early before 7 on two days whose officer
    # worked the day before.
    row("b_low", "first", 10:11, beat = "1234"),
    row("b_high", "first", 10:13, beat = "2345"),
    row("b_cited", "first", 10:11, beat = "3456", cb = c("0009", NA)),
    row("b_early", "first", 20:21, beat = "4567", hour = 3L),
    # The supervisor alone.
    row("s1", "supervisor", 1:3, beat = "5678", unit = "055")
  )
  rows$stop_id <- sprintf("card%03d", seq_len(nrow(rows)))
  rows$created_by_id <- ifelse(seq_len(nrow(rows)) == 1L, "c1", NA)
  rows$modified_by_id <- NA_character_
  report <- row("sr1", c("first", "first"), 15:16, beat = "678A")
  report$stop_report_id <- c("r1", "r2")
  report$individual_report_number <- c("i1", "i2")
  report$disposition_cb <- NA_character_
  report$created_by_id <- "c2"
  shift <- function(uid, day, unit = NA, beat = NA) {
    data.frame(date = as.Date("2022-01-01") + day - 1, uid = uid, unit = unit, beat = beat,
               present_for_duty = TRUE)
  }
  roster <- rbind(
    shift("u_unit", 1:5, unit = "44"), shift("u_u1", 1:5, unit = "11"), shift("u_d", 1:5, unit = "33"),
    shift("u_r_beat", 1:3, beat = "222"), shift("u_b_low", 10:11, beat = "1234"),
    shift("u_b_high", 10:13, beat = "2345"), shift("u_b_cited", 10:11, beat = "3456"),
    shift("u_b_early", 19:20, beat = "4567"), shift("u_sr", 15:16, beat = "678A"),
    shift("u_s1", 1:3, beat = "5678", unit = "55"), shift("u_later", 40, unit = "99")
  )
  arrests <- data.frame(arrest_id = c("1", "1", "2", "3", "4", "5", "6", "7", "8", "9"),
                        uid = c("u_a1", "u_p", "u_a1", "u_a1", "u_a2", "u_a2", "u_r_arrest", "u_r_arrest",
                                "u_r_arrest", "u_b_cited"))
  root <- tempfile("member-")
  dir.create(root)
  write <- function(frame, name) {
    path <- file.path(root, name)
    as_polars_df(frame)$write_parquet(path)
    path
  }
  named_rows <- !is.na(rows$uid)
  keyed <- rows
  keyed$uid_status <- ifelse(named_rows, "resolved", "unmatched")
  keyed$uid_reason <- ifelse(named_rows, "officer_profile", uid$anonymized_reason)
  sources <- list(
    stop = list(name = "stop", id = "stop_id", members = spec$get("stop")$members,
                raw = write(rows[setdiff(names(rows), "uid")], "raw_stop.parquet"),
                keyed = write(keyed, "keyed_stop.parquet")),
    stop_report = list(name = "stop_report", id = "stop_report_id", members = spec$get("stop_report")$members,
                       raw = write(report[setdiff(names(report), "uid")], "raw_stop_report.parquet"), keyed = NULL)
  )
  list(sources = sources, arrest = write(arrests, "arrest.parquet"), shift = write(roster, "shift.parquet"),
       root = root)
}

test_that("the crosswalk names each member ID by the strongest source that decides it", {
  s <- synthetic()
  on.exit(unlink(s$root, recursive = TRUE))
  built <- member$build(s$sources, s$arrest, s$shift)$collect()
  expect_identical(names(built), member$columns)
  got <- as.data.frame(built$sort("member_id"))
  by_id <- function(id, column) got[[column]][got$member_id == id]
  expect_identical(nrow(got), length(unique(got$member_id)))
  # Exact, and the conflict left unnamed and not inferred.
  expect_identical(c(by_id("e1", "uid"), by_id("e1", "source"), by_id("e1", "confidence")),
                   c("u_e1", "exact", "exact"))
  expect_identical(c(by_id("e2", "uid"), by_id("e2", "source")), c(NA_character_, NA_character_))
  # Arrests, with the threshold of three.
  expect_identical(c(by_id("a1", "uid"), by_id("a1", "source"), by_id("a1", "confidence")),
                   c("u_a1", "arrest", "high"))
  expect_equal(c(by_id("a1", "evidence_n"), by_id("a1", "evidence_share"), by_id("a1", "runner_up_share")),
               c(3, 1, 1 / 3))
  expect_true(is.na(by_id("a2", "uid")))
  # The beat check replaces r1's arrest name.
  expect_identical(c(by_id("r1", "uid"), by_id("r1", "source"), by_id("r1", "beat_check")),
                   c("u_r_beat", "beat", "replaced"))
  # Units, with the duplicate rule.
  expect_identical(c(by_id("u1", "uid"), by_id("u1", "source"), by_id("u1", "beat_check")),
                   c("u_u1", "unit", "undecided"))
  expect_true(all(is.na(c(by_id("d1", "uid"), by_id("d2", "uid")))))
  # Beats and the low tier.
  expect_identical(c(by_id("b_low", "uid"), by_id("b_low", "confidence")), c("u_b_low", "low"))
  expect_identical(c(by_id("b_high", "uid"), by_id("b_high", "confidence")), c("u_b_high", "high"))
  expect_identical(c(by_id("b_cited", "uid"), by_id("b_cited", "confidence")), c("u_b_cited", "high"))
  expect_identical(by_id("b_early", "uid"), "u_b_early")
  expect_identical(c(by_id("sr1", "uid"), by_id("sr1", "source")), c("u_sr", "beat"))
  # The supervisor alone and the creators are rows without a uid.
  for (id in c("s1", "c1", "c2")) expect_true(is.na(by_id(id, "uid")))
  expect_identical(c(by_id("s1", "stops_as_supervisor"), by_id("s1", "stops_as_first_officer")), c(3L, 0L))
  expect_identical(c(by_id("c1", "stops_as_first_officer"), by_id("c2", "stops_as_supervisor")), c(0L, 0L))
  expect_true(is.na(by_id("c1", "first_stop")))
  expect_identical(by_id("e2", "stops_as_first_officer"), 6L)
  # Without leaving named officers out, the run still decides the same IDs here.
  again <- as.data.frame(member$build(s$sources, s$arrest, s$shift, exclude = FALSE)$collect()$sort("member_id"))
  expect_identical(again$member_id, got$member_id)
})

test_that("the rows named by a member ID take the crosswalk's uid and reason", {
  s <- synthetic()
  on.exit(unlink(s$root, recursive = TRUE))
  path <- file.path(s$root, "stop_member.parquet")
  member$build(s$sources, s$arrest, s$shift)$collect()$write_parquet(path)
  resolved <- as.data.frame(uid$join_member(s$sources$stop$keyed, path)$collect())
  reason <- function(id) unique(resolved$uid_reason[resolved$member_id == id])
  expect_identical(reason("e1"), "officer_profile")
  expect_identical(reason("a1"), uid$member_reasons[["arrest"]])
  expect_identical(reason("u1"), uid$member_reasons[["unit"]])
  expect_identical(reason("b_high"), uid$member_reasons[["beat"]])
  expect_identical(reason("b_low"), uid$member_reasons[["beat_low"]])
  expect_identical(reason("d1"), uid$member_reasons[["unmatched"]])
  # e2's named rows keep their uid; its anonymized rows are unmatched.
  expect_identical(sort(unique(resolved$uid_reason[resolved$member_id == "e2"])),
                   c("member_unmatched", "officer_profile"))
  expect_identical(all(is.na(resolved$uid) == (resolved$uid_status == "unmatched")), TRUE)
  # A source without UID columns resolves every row.
  report <- as.data.frame(uid$join_member(s$sources$stop_report$raw, path)$collect())
  expect_identical(unique(report$uid_reason), uid$member_reasons[["beat_low"]])
  expect_identical(unique(report$uid), "u_sr")
})

test_that("a source declares members with an event stage and a regular or member UID join", {
  base <- list(name = "m", key = "member", event = TRUE, order = c("dt", "m_id"),
               members = list(column = "member_id"))
  expect_identical(spec$check_sources(list(base))[[1L]]$members$column, "member_id")
  expect_error(spec$check_sources(list(base[names(base) != "members"])), "has key \"member\" without `members`",
               fixed = TRUE)
  expect_error(spec$check_sources(list(modifyList(base, list(event = FALSE)))),
               "declares `members` without an event stage", fixed = TRUE)
  with_members <- function(members) {
    s <- base
    s$members <- members
    list(s)
  }
  expect_error(spec$check_sources(with_members(list(column = "a", beats = "b"))),
               "declares `members`, which must be", fixed = TRUE)
  expect_error(spec$check_sources(with_members(list(beat = "b"))), "declares `members`, which must be",
               fixed = TRUE)
  expect_error(spec$check_sources(with_members(list(column = "a", arrest = list(where = list(x = "y"))))),
               "declares `members`, which must be", fixed = TRUE)
  two <- modifyList(base, list(key = "regular"))
  expect_error(spec$check_sources(list(two, modifyList(two, list(name = "n")))), "members", fixed = TRUE)
})
