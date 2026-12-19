options(box.path = normalizePath(if (file.exists("proc/repeats.R")) "." else ".."))
box::use(
  polars[pl], proc/officer, proc/repeats, proc/spec, proc/uid,
  testthat[expect_equal, expect_identical, expect_true, test_that]
)

rows <- function(frame) {
  frame <- frame$collect()
  as.data.frame(frame$sort(!!!names(frame), nulls_last = TRUE))
}

without_names <- function(frame) {
  row.names(frame) <- NULL
  frame
}

test_that("a source row that repeats another in every column is kept once", {
  source <- pl$LazyFrame(
    stop_id = c("s1", "s1", "s1", "s2", "s2", "s3", "s3"),
    role = c("first", "first", "first", "first", "second", "first", "first"),
    last_name = c("ALPHA", "ALPHA", "ALPHA", "BETA", "BETA", "GAMMA", "GAMMA"),
    star = c("1", "1", "1", "2", "2", NA, "3")
  )
  kept <- rows(repeats$drop(source))
  # Three copies of s1 become one. Rows that differ in a column, or only by
  # a null, are all kept.
  expect_identical(kept$stop_id, c("s1", "s2", "s2", "s3", "s3"))
  expect_identical(kept$star, c("1", "2", "2", "3", NA))
  expect_equal(nrow(rows(source)) - nrow(kept), 2L)
  expect_equal(nrow(unique(kept)), nrow(kept))
})

# A raw event stage in which one officer appears under two spellings of one
# name, two officers resolve to no UID, and one source row is repeated.
fixture <- function() {
  dir <- tempfile("repeats-")
  dir.create(dir)
  paths <- list(key = file.path(dir, "uid.key"), stage = file.path(dir, "stage.parquet"),
                lookup = file.path(dir, "lookup.parquet"), raw = file.path(dir, "raw.parquet"))
  writeLines(strrep("a", 64), paths$key)
  pl$DataFrame(first_name = "ALICE", middle_initial = "D", last_name = "EXAMPLE",
               appointed = as.Date("2000-06-01"), yob = 1950L)$write_parquet(paths$stage)
  officer$generate_key(paths$stage, uid_key_path = paths$key)$collect()$write_parquet(paths$lookup)
  source <- pl$LazyFrame(
    force_id = "f1",
    action = c("hold", "hold", "hold", "push", "hold", "hold"),
    first_name = c("Alice", " ALICE ", "Alice", "Alice", "NOBODY", "SOMEBODY"),
    middle_initial = "D",
    last_name = c("Example", "EXAMPLE", "Example", "Example", "EXAMPLE", "EXAMPLE"),
    appointed = as.Date("2000-06-01"), yob = 1950L
  )
  repeats$drop(source)$collect()$write_parquet(paths$raw)
  c(paths, list(source = source, keyed = uid$join(paths$raw, officer$key(), officer_path = paths$lookup)))
}

test_that("after the UID join, a repeated row with a non-null uid is kept once", {
  f <- fixture()
  on.exit(unlink(dirname(f$raw), recursive = TRUE))
  # The repeated source row (the third) is dropped from the raw stage.
  expect_equal(nrow(rows(pl$scan_parquet(f$raw))), 5L)
  keyed <- rows(f$keyed)
  expect_equal(names(keyed), c("force_id", "action", "appointed", "uid", "uid_status", "uid_reason"))
  resolved <- keyed[!is.na(keyed$uid), ]
  # The two spellings of one officer become identical rows once the names
  # are replaced by the UID.
  expect_equal(nrow(resolved), 3L)
  expect_equal(nrow(unique(resolved)), 2L)

  kept <- rows(repeats$drop(f$keyed, resolved = TRUE))
  expect_identical(kept[!is.na(kept$uid), "action"], c("hold", "push"))
  expect_equal(nrow(keyed) - nrow(kept), 1L)
  expect_equal(c(repeats$tally(f$source), repeats$tally(f$keyed, resolved = TRUE)),
               c(source = 6, raw = 1, variants = 0, keyed = 1, keyed_variants = 0))
})

test_that("rows with a null uid that repeat only after the names are dropped are all kept", {
  f <- fixture()
  on.exit(unlink(dirname(f$raw), recursive = TRUE))
  keyed <- rows(f$keyed)
  unresolved <- keyed[is.na(keyed$uid), ]
  # NOBODY and SOMEBODY may be two different officers.
  expect_equal(nrow(unresolved), 2L)
  expect_equal(nrow(unique(unresolved)), 1L)
  kept <- rows(repeats$drop(f$keyed, resolved = TRUE))
  expect_identical(without_names(kept[is.na(kept$uid), ]), without_names(unresolved))
  expect_equal(nrow(kept), 4L)
  # Comparing every row would merge them.
  expect_equal(nrow(keyed) - nrow(unique(keyed)), 2L)
})

test_that("rows that differ only in vary columns become one row, null where the copies disagree", {
  source <- pl$LazyFrame(
    stop_id = c("s1", "s1", "s2", "s2", "s3", "s3", "s4", "s4", "s5", "s6", "s6"),
    role = "first",
    last_name = c("A", "A", "B", "B", "C", "C", "D", "E", "F", "G", "G"),
    star = c("1", "2", "3", "3", "4", NA, "5", "6", "7", "8", "8"),
    unit = c("u", "u", "u", "v", "u", "u", "u", "u", "u", "w", "w")
  )
  kept <- rows(repeats$drop(source, vary = c("star", "unit")))
  expect_identical(names(kept), c("stop_id", "role", "last_name", "star", "unit"))
  # s1 disagrees on `star` and s3 too, null counting as a value: null. s2
  # agrees on `star` and keeps it, but not on `unit`. s4 differs in a column
  # outside `vary`, so both rows stay unchanged, as does the single row s5.
  # The exact repeat s6 keeps its values.
  expect_identical(kept$stop_id, c("s1", "s2", "s3", "s4", "s4", "s5", "s6"))
  expect_identical(kept$star, c(NA, "3", NA, "5", "6", "7", "8"))
  expect_identical(kept$unit, c("u", NA, "u", "u", "u", "u", "w"))

  # With `star` alone varying, s2 differs in `unit` and is untouched.
  star_only <- rows(repeats$drop(source, vary = "star"))
  expect_identical(star_only$stop_id, c("s1", "s2", "s2", "s3", "s4", "s4", "s5", "s6"))
  expect_identical(star_only$star, c(NA, "3", "3", NA, "5", "6", "7", "8"))

  # Without `vary`, only the exact repeat goes.
  expect_equal(nrow(rows(repeats$drop(source))), 10L)
  keyed <- pl$LazyFrame(uid = c("x", "x", NA, NA))
  expect_equal(c(repeats$tally(source, vary = c("star", "unit")),
                 repeats$tally(keyed, resolved = TRUE)),
               c(source = 11, raw = 1, variants = 3, keyed = 1, keyed_variants = 0))
  expect_equal(c(repeats$tally(source), repeats$tally(keyed, resolved = TRUE)),
               c(source = 11, raw = 1, variants = 0, keyed = 1, keyed_variants = 0))
})

# A keyed stage: one officer listed twice on an arrest in one role, with rows
# that differ in `uid_reason`, in a varying column, in another column, or
# not at all, and two unresolved officers. On a8, the star + date rule
# resolved one listing and the name key the other.
keyed_rows <- function() {
  pl$LazyFrame(
    arrest_id = c("a1", "a1", "a2", "a2", "a3", "a3", "a4", "a4", "a5", "a5", "a6", "a7", "a7", "a8",
                  "a8"),
    role = "first",
    race = c("W", "B", "W", "W", "W", "W", "W", "B", "W", "W", NA, "W", "B", "W", "W"),
    charge = c("x", "x", "x", "x", "x", "y", "x", "x", "x", "x", "x", "x", "x", "x", "x"),
    uid = c("u1", "u1", "u1", "u1", "u2", "u2", NA, NA, "u3", "u3", "u4", "u5", "u5", "u6", "u6"),
    uid_status = c(rep("resolved", 6), "unmatched", "unmatched", rep("resolved", 7)),
    uid_reason = c("officer_profile", "clear_employee", "middle_initial_variant", "officer_profile",
                   "officer_profile", "clear_employee", "no_officer_candidate", "no_officer_candidate",
                   "officer_profile", "officer_profile", "officer_profile", "clear_employee",
                   "clear_employee", "badge_date", "officer_profile")
  )
}

test_that("at the keyed stage, rows of one uid that differ only in uid_reason and keyed_vary become one row", {
  keyed <- keyed_rows()
  kept <- rows(repeats$drop(keyed, resolved = TRUE, vary = "race"))
  expect_identical(names(kept), names(keyed$collect_schema()))
  # a1 disagrees on `race`, which is null, and a2 agrees and keeps it. Their
  # `uid_reason` values differ, so both become `officer_aliases`, as does
  # a8, whose `badge_date` row meets a row resolved by name. a7 agrees on
  # `uid_reason` and keeps it. a3 differs in `charge`, so both rows stay
  # unchanged. The unresolved officers of a4 all pass through, and the exact
  # repeat a5 is kept once.
  expect_identical(kept$arrest_id, c("a1", "a2", "a3", "a3", "a4", "a4", "a5", "a6", "a7", "a8"))
  expect_identical(kept$race, c(NA, "W", "W", "W", "B", "W", "W", NA, NA, "W"))
  expect_identical(kept$uid_reason, c("officer_aliases", "officer_aliases", "officer_profile",
                                      "clear_employee", "no_officer_candidate",
                                      "no_officer_candidate", "officer_profile", "officer_profile",
                                      "clear_employee", "officer_aliases"))
  expect_identical(kept$uid_reason[kept$arrest_id == "a8"], repeats$aliases_reason)
  expect_identical(kept$charge[kept$arrest_id == "a3"], c("x", "y"))

  # Without a varying column, a1 and a7 differ in `race` and stay as they are.
  plain <- rows(repeats$drop(keyed, resolved = TRUE))
  expect_identical(plain$arrest_id,
                   c("a1", "a1", "a2", "a3", "a3", "a4", "a4", "a5", "a6", "a7", "a7", "a8"))
  expect_identical(plain$race[plain$arrest_id == "a1"], c("B", "W"))
  expect_identical(plain$uid_reason[plain$arrest_id %in% c("a1", "a2", "a8")],
                   c("clear_employee", "officer_profile", "officer_aliases", "officer_aliases"))

  # The tally counts the exact repeat and the rows collapsed as variants apart.
  source <- pl$LazyFrame(x = c(1, 1, 2))
  expect_equal(c(repeats$tally(source), repeats$tally(keyed, resolved = TRUE, vary = "race")),
               c(source = 3, raw = 1, variants = 0, keyed = 1, keyed_variants = 4))
  expect_equal(c(repeats$tally(source), repeats$tally(keyed, resolved = TRUE)),
               c(source = 3, raw = 1, variants = 0, keyed = 1, keyed_variants = 2))
  expect_equal(nrow(kept), nrow(rows(keyed)) - 1 - 4)
})

test_that("the event sources, complaint tables, warrant and rank are distinct, with their varying columns and keys", {
  sources <- spec$sources()
  names <- vapply(sources, function(s) s$name, "")
  distinct <- vapply(sources, function(s) isTRUE(s$distinct), logical(1))
  events <- vapply(sources, function(s) isTRUE(s$event), logical(1))
  # The pairs of a complaint and a force report are unique by construction,
  # and the actions and charges of a force report by their key. Two
  # identical rows of complainants, subjects or civilian witnesses can be two
  # people.
  tables <- c("complaint", "complaint_allegation", "complaint_investigator", "complaint_penalty",
              "complaint_witness", "force_status", "rank", "warrant")
  expect_identical(distinct, events | names %in% tables)
  vary <- Filter(function(s) length(s$vary) > 0L, sources)
  expect_identical(vapply(vary, function(s) s$name, ""),
                   c("complaint", "complaint_accused", "complaint_allegation", "stop"))
  stop <- spec$get("stop")
  expect_identical(stop$vary, "star")
  expect_identical(stop$unique, c("stop_id", "role"))
  keyed_vary <- Filter(function(s) length(s$keyed_vary) > 0L, sources)
  expect_identical(vapply(keyed_vary, function(s) s$name, ""),
                   c("arrest", "complaint_investigator", "force_public", "force_status", "warrant"))
  expect_identical(spec$get("complaint_investigator")$keyed_vary, "star")
  expect_identical(spec$get("force_public")$keyed_vary, "star")
  expect_identical(spec$get("arrest")$keyed_vary, c("race", "star", "beat_assignment"))
  expect_identical(spec$get("warrant")$keyed_vary, c("star", "unit", "beat_assignment"))
  expect_identical(spec$get("force_status")$keyed_vary, c("star", "rank"))
  # Arrest and warrant are unique by identifier, role and uid among the rows
  # with a uid, from the keyed stage on, force by identifier and uid, and
  # the force statuses by report, status, trr_status, time and uid.
  for (name in c("arrest", "warrant", "force", "force_status")) {
    s <- spec$get(name)
    expected <- if (name == "force_status") c("force_id", "status", "trr_status", "dt", "uid")
    else c(s$id, if (name != "force") "role", "uid")
    expect_identical(s$unique, expected)
    expect_true(spec$resolved_key(s$unique))
    expect_identical(spec$unique_key(s, "raw"), NULL)
    expect_identical(spec$unique_key(s, "keyed"), s$unique)
  }
  expect_identical(spec$unique_key(stop, "raw"), stop$unique)
})
