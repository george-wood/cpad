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
    uid_contact = c("s1", "s1", "s1", "s2", "s2", "s3", "s3"),
    role = c("first", "first", "first", "first", "second", "first", "first"),
    last_name = c("ALPHA", "ALPHA", "ALPHA", "BETA", "BETA", "GAMMA", "GAMMA"),
    star = c("1", "1", "1", "2", "2", NA, "3")
  )
  kept <- rows(repeats$drop(source))
  # Three copies of s1 become one. Rows that differ in a column, or only by
  # a null, are all kept.
  expect_identical(kept$uid_contact, c("s1", "s2", "s2", "s3", "s3"))
  expect_identical(kept$star, c("1", "2", "2", "3", NA))
  expect_equal(repeats$removed(source), 2)
  expect_equal(repeats$removed(repeats$drop(source)), 0)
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
    uid_force = "f1",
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
  expect_equal(names(keyed), c("uid_force", "action", "appointed", "uid", "uid_status", "uid_reason"))
  resolved <- keyed[!is.na(keyed$uid), ]
  # The two spellings of one officer become identical rows once the names
  # are replaced by the UID.
  expect_equal(nrow(resolved), 3L)
  expect_equal(nrow(unique(resolved)), 2L)

  kept <- rows(repeats$drop(f$keyed, resolved = TRUE))
  expect_identical(kept[!is.na(kept$uid), "action"], c("hold", "push"))
  expect_equal(repeats$removed(f$keyed, resolved = TRUE), 1)
  expect_equal(repeats$tally(f$source, f$keyed), c(source = 6, raw = 1, variants = 0, keyed = 1))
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
  expect_equal(repeats$removed(f$keyed), 2)
})

test_that("rows that differ only in vary columns become one row, null where the copies disagree", {
  source <- pl$LazyFrame(
    uid_contact = c("s1", "s1", "s2", "s2", "s3", "s3", "s4", "s4", "s5", "s6", "s6"),
    role = "first",
    last_name = c("A", "A", "B", "B", "C", "C", "D", "E", "F", "G", "G"),
    star = c("1", "2", "3", "3", "4", NA, "5", "6", "7", "8", "8"),
    unit = c("u", "u", "u", "v", "u", "u", "u", "u", "u", "w", "w")
  )
  kept <- rows(repeats$drop(source, vary = c("star", "unit")))
  expect_identical(names(kept), c("uid_contact", "role", "last_name", "star", "unit"))
  # s1 disagrees on `star` and s3 too, null counting as a value: null. s2
  # agrees on `star` and keeps it, but not on `unit`. s4 differs in a column
  # outside `vary`, so both rows stay unchanged, as does the single row s5.
  # The exact repeat s6 keeps its values.
  expect_identical(kept$uid_contact, c("s1", "s2", "s3", "s4", "s4", "s5", "s6"))
  expect_identical(kept$star, c(NA, "3", NA, "5", "6", "7", "8"))
  expect_identical(kept$unit, c("u", NA, "u", "u", "u", "u", "w"))

  # With `star` alone varying, s2 differs in `unit` and is untouched.
  star_only <- rows(repeats$drop(source, vary = "star"))
  expect_identical(star_only$uid_contact, c("s1", "s2", "s2", "s3", "s4", "s4", "s5", "s6"))
  expect_identical(star_only$star, c(NA, "3", "3", NA, "5", "6", "7", "8"))

  # Without `vary`, only the exact repeat goes.
  expect_equal(nrow(rows(repeats$drop(source))), 10L)
  keyed <- pl$LazyFrame(uid = c("x", "x", NA, NA))
  expect_equal(repeats$tally(source, keyed, vary = c("star", "unit")),
               c(source = 11, raw = 1, variants = 3, keyed = 1))
  expect_equal(repeats$tally(source, keyed), c(source = 11, raw = 1, variants = 0, keyed = 1))
})

test_that("the event sources drop exact repeats, and stop collapses its star variants", {
  distinct <- vapply(spec$sources(), function(s) isTRUE(s$distinct), logical(1))
  events <- vapply(spec$sources(), function(s) isTRUE(s$event), logical(1))
  expect_identical(distinct, events)
  vary <- Filter(function(s) length(s$vary) > 0L, spec$sources())
  expect_identical(vapply(vary, function(s) s$name, ""), "stop")
  stop <- spec$get("stop")
  expect_identical(stop$vary, "star")
  expect_identical(stop$unique, c("uid_contact", "role"))
})
