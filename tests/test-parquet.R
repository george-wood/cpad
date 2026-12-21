options(box.path = normalizePath(if (file.exists("proc/parquet.R")) "." else ".."))
box::use(
  proc/parquet, proc/spec, polars[pl],
  testthat[expect_error, expect_false, expect_identical, expect_true, test_that]
)

# Enough rows for several row groups, with full duplicates, null keys, ties
# on the leading key, doubles, non-ASCII strings and a nested column.
sample_frame <- function(n = 600000L) {
  set.seed(7)
  pick <- function(values) sample(values, n, replace = TRUE)
  pl$DataFrame(
    group = pick(c("a", "b", NA)),
    day = pick(as.Date("2020-01-01") + c(0:3, NA)),
    flag = pick(c(TRUE, FALSE, NA)),
    count = pick(c(1L, 2L, NA)),
    value = pick(c(-1.5, 0, 2.25, NA)),
    note = pick(c("x", "y", "é", NA))
  )$with_columns(
    pl$when(pl$int_range(pl$len())$mod(5L)$eq(0L))$then(pl$lit(NA_character_))$
      otherwise(pl$int_range(pl$len())$cast(pl$String))$alias("id"),
    pl$concat_list(pl$struct(pl$col("note"), pl$col("count")))$alias("nested")
  )
}

# The same rows in a different order, split into irregular chunks.
shuffled <- function(frame, seed) {
  set.seed(seed)
  rows <- frame$sample(fraction = 1, shuffle = TRUE, seed = seed)
  cuts <- c(0L, sort(sample(rows$height - 1L, 5L)), rows$height)
  pieces <- lapply(seq_len(length(cuts) - 1L), function(i) {
    rows$slice(cuts[[i]], cuts[[i + 1L]] - cuts[[i]])$lazy()
  })
  pl$concat(!!!pieces, rechunk = FALSE)
}

test_that("the writer produces identical bytes and the declared order from shuffled input", {
  frame <- sample_frame()
  key <- c("group", "day", "id")
  paths <- replicate(3, tempfile(fileext = ".parquet"))
  on.exit(unlink(paths))
  parquet$write(shuffled(frame, 1L), paths[[1]], key)
  parquet$write(shuffled(frame, 2L), paths[[2]], key)
  parquet$write(frame$lazy(), paths[[3]], key)

  digests <- unname(tools::md5sum(paths))
  expect_identical(digests[[2]], digests[[1]])
  expect_identical(digests[[3]], digests[[1]])

  order <- parquet$order_by(frame$lazy()$collect_schema(), key)
  expect_identical(order, c(key, "flag", "count", "value", "note"))
  written <- pl$read_parquet(paths[[1]])
  expect_true(written$equals(frame$sort(!!!order, nulls_last = TRUE)))
  expect_true(as.vector(written$tail(1)$select(pl$col("group")$is_null())$to_series()))
})

test_that("sort keys must exist and must not be nested", {
  schema <- sample_frame(10L)$lazy()$collect_schema()
  expect_error(parquet$order_by(schema, c("group", "missing")), "missing: missing")
  expect_error(parquet$order_by(schema, "nested"), "must not be nested")
  expect_error(parquet$write(sample_frame(10L)$lazy(), tempfile(), "missing"), "missing")
})

test_that("every output file declares a sort key", {
  files <- spec$files()
  for (f in files) {
    expect_true(is.character(f$order) && length(f$order) > 0L && !anyDuplicated(f$order))
    # The file at db/<name>.parquet always uses the final key.
    if (!f$stage %in% c("badge", "tie", "member", "member_names", "officer_table", "officer") &&
          identical(f$path, spec$final_path(f$table))) {
      expect_identical(f$order, spec$get(f$table)$order)
    }
  }
  # Each stage of each source, then the badge history, the tied candidates,
  # the officer crosswalk and its private copy, the officer table and the
  # officer lookup, each at its own path.
  staged <- unlist(lapply(spec$sources(), function(s) {
    vapply(spec$stages(s), function(stage) spec$stage_path(s, stage), "")
  }), use.names = FALSE)
  paths <- vapply(files, function(f) f$path, "")
  expect_identical(paths, c(staged, spec$badge_path(), spec$tie_path(), spec$member_path(),
                            spec$member_names_path(), spec$officer_table_path(), spec$officer_path()))
  expect_identical(anyDuplicated(paths), 0L)
  assignment <- spec$get("assignment")
  expect_identical(spec$sort_key(assignment, "raw"),
                   c("last_name", "first_name", "appointed", "yob", "dt_start", "assignment_row_id"))
  expect_identical(spec$sort_key(assignment, "keyed"), c("uid", "dt_start", "assignment_row_id"))
  expect_identical(spec$sort_key(assignment, "shift"), c("uid", "dt_start", "aid"))
  expect_identical(spec$sort_key(spec$get("award"), "keyed"), c("uid", "incident_start", "award_id"))
  expect_identical(spec$sort_key(spec$get("arrest"), "raw"), c("dt", "arrest_id", "role"))
  # The badge roster source has no final table; the badge history has its own key.
  star <- spec$get("star")
  expect_identical(spec$sort_key(star, "raw"),
                   c("last_name", "first_name", "appointed", "yob", "star", "dt_start"))
  expect_identical(spec$sort_key(star, "keyed"), c("uid", "star", "dt_start"))
  expect_false(spec$final_path(star$name) %in%
                 vapply(spec$stages(star), function(stage) spec$stage_path(star, stage), ""))
  expect_identical(spec$badge_order(), c("star", "dt_start", "uid"))
  expect_true(all(spec$badge_order() %in% spec$badge_unique()))
  # The tied candidates and the officer table are sorted by their unique key.
  expect_identical(spec$tie_order(), c("uid", "dt", "aid"))
  expect_identical(spec$tie_unique(), spec$tie_order())
  expect_identical(spec$officer_table_order(), "uid")
  expect_identical(spec$officer_table_unique(), spec$officer_table_order())
  # Roster, whose final table the officer table replaces, keeps its key in
  # its raw stage.
  roster <- spec$get("roster")
  expect_identical(spec$sort_key(roster, "raw"), roster$order)
  expect_false(spec$final_path(roster$name) %in% paths)
  expect_error(spec$stage_path(assignment, "other"), "unknown stage")
})

test_that("source identifiers are distinct and not named like the officer uid", {
  ids <- unlist(lapply(spec$sources(), function(s) s$id))
  expect_identical(anyDuplicated(ids), 0L)
  expect_identical(grep("^uid", ids, value = TRUE), character())
  expect_identical(c(spec$get("contact")$id, spec$get("stop")$id), c("contact_id", "stop_id"))
})
