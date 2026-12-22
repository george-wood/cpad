options(box.path = normalizePath(if (file.exists("proc/officer_table.R")) "." else ".."))
box::use(
  proc/officer_table, proc/parquet, proc/spec, polars[pl],
  testthat[expect_equal, expect_error, expect_identical, expect_true, test_that]
)

# An officer lookup of normalized aliases, as `officer$generate_key()` stores
# them. u1 has a dated and an undated alias, u2 two appointment dates (as
# after a reviewed merge) and one birth year, u3 two birth years, and u4 one
# alias. The last alias is unresolved.
lookup <- function() {
  pl$DataFrame(
    first_name = c("ALPHA", "ALPHA", "BRAVO", "BRAVO", "CHARLIE", "CHARLIE", "DELTA", "ECHO"),
    middle_initial = c(NA, NA, "Q", NA, NA, NA, NA, NA),
    last_name = c("ONE", "ONE", "TWO", "TWO", "THREE", "THREE", "FOUR", "FIVE"),
    appointed = as.Date(c("2000-01-01", "2000-01-01", "2001-01-01", "2001-06-01", "2002-01-01",
                          "2002-01-01", "2003-01-01", "2004-01-01")),
    yob = c(1970L, NA, 1971L, 1971L, 1972L, 1973L, 1974L, 1975L),
    uid = c(id16(1), id16(1), id16(2), id16(2), id16(3), id16(3), id16(4), NA),
    uid_reason = c("officer_profile", "unique_birth_year", "registered_alias", "registered_alias",
                   "multiple_birth_years_one_uid", "multiple_birth_years_one_uid", "officer_profile",
                   "conflicting_middle_initial"),
    uid_status = c(rep("resolved", 7), "ambiguous")
  )
}

# Roster rows as released, before normalizing. u1's two rows agree, once with
# its undated alias; u2's disagree in race; u3 has none; u4's rows agree only
# where both have a value; the unresolved alias's row gives nothing.
roster <- function() {
  pl$DataFrame(
    last_name = c(" one ", "ONE", "TWO", "Two", "FOUR", "FOUR", "FIVE"),
    first_name = c("alpha", "ALPHA", "BRAVO", "BRAVO", "DELTA", "DELTA", "ECHO"),
    middle_initial = c(NA, NA, "Q.", NA, NA, NA, NA),
    appointed = as.Date(c("2000-01-01", "2000-01-01", "2001-01-01", "2001-06-01", "2003-01-01",
                          "2003-01-01", "2004-01-01")),
    yob = c(1970L, NA, 1971L, 1971L, 1974L, 1974L, 1975L),
    race = c("WHITE", "WHITE", "BLACK", "HISPANIC", "ASIAN", NA, "WHITE"),
    gender = c("M", "M", "F", "F", "F", "F", "M")
  )
}

written <- function() {
  root <- tempfile("cpad-officer-table-")
  dir.create(root)
  paths <- c(lookup = file.path(root, "officer.parquet"), roster = file.path(root, "roster.parquet"))
  lookup()$write_parquet(paths[["lookup"]])
  roster()$write_parquet(paths[["roster"]])
  paths
}

demographics <- function(paths) list(path = paths[["roster"]], columns = c("race", "gender"))

test_that("the officer table has one row per issued uid, with the values its rows agree on", {
  paths <- written()
  on.exit(unlink(dirname(paths[[1L]]), recursive = TRUE))
  table <- as.data.frame(officer_table$build(paths[["lookup"]], demographics(paths))$sort("uid")$collect())
  expect_identical(names(table), c("uid", "appointed", "yob", "race", "gender"))
  expect_identical(table$uid, id16(1:4))
  # Two appointment dates or two birth years give null; an undated alias
  # leaves the birth year of the dated alias.
  expect_equal(table$appointed, as.Date(c("2000-01-01", NA, "2002-01-01", "2003-01-01")))
  expect_identical(table$yob, c(1970L, 1971L, NA, 1974L))
  # The roster rows join on the normalized alias: u2's rows disagree in race,
  # u3 has none, and u4's row without a race leaves the other's.
  expect_identical(table$race, c("WHITE", NA, NA, "ASIAN"))
  expect_identical(table$gender, c("M", "F", NA, "F"))
  # The columns above hold no name of an alias.
  expect_identical(officer_table$name_columns(), c("first_name", "middle_initial", "last_name"))
  expect_identical(intersect(names(table), officer_table$name_columns()), character())
})

test_that("the counts behind each value are kept for the facts", {
  paths <- written()
  on.exit(unlink(dirname(paths[[1L]]), recursive = TRUE))
  values <- as.data.frame(officer_table$values(paths[["lookup"]], demographics(paths))$sort("uid")$collect())
  expect_equal(values$.n_appointed, c(1, 2, 1, 1))
  expect_equal(values$.n_yob, c(1, 1, 2, 1))
  expect_identical(values$.null_yob, c(TRUE, FALSE, FALSE, FALSE))
  expect_equal(values$.rows, c(2, 2, NA, 2))
  expect_equal(values$.n_race, c(1, 2, NA, 1))
  expect_identical(values$.null_race, c(FALSE, FALSE, NA, TRUE))
  expect_equal(values$.n_gender, c(1, 1, NA, 1))
})

test_that("without a source of demographics the table has the lookup's columns only", {
  paths <- written()
  on.exit(unlink(dirname(paths[[1L]]), recursive = TRUE))
  table <- as.data.frame(officer_table$build(paths[["lookup"]])$sort("uid")$collect())
  expect_identical(names(table), c("uid", "appointed", "yob"))
  expect_identical(table$uid, id16(1:4))
  # The parquet writer gives the same bytes from either row order.
  out <- file.path(dirname(paths[[1L]]), c("a.parquet", "b.parquet"))
  frame <- officer_table$build(paths[["lookup"]], demographics(paths))
  parquet$write(frame, out[[1L]], spec$officer_table_order())
  parquet$write(frame$sort("uid", descending = TRUE), out[[2L]], spec$officer_table_order())
  expect_identical(unname(tools::md5sum(out[[1L]])), unname(tools::md5sum(out[[2L]])))
  expect_identical(pl$read_parquet(out[[1L]])$get_column("uid")$to_r_vector(), id16(1:4))
})

test_that("roster gives the officer table race and gender, and keeps its names in a stage", {
  roster_spec <- spec$get("roster")
  expect_identical(roster_spec$demographics, c("race", "gender"))
  expect_identical(spec$demographics_source()$name, "roster")
  expect_identical(spec$stage_path(roster_spec, "raw"), "db/stages/raw/roster.parquet")
  expect_identical(spec$sort_key(roster_spec, "raw"),
                   c("last_name", "first_name", "middle_initial", "appointed", "yob"))
  paths <- vapply(spec$files(), function(f) f$path, "")
  expect_true(!spec$final_path("roster") %in% paths)
  expect_true(all(c(spec$officer_table_path(), spec$officer_path()) %in% paths))
  table <- Find(function(f) identical(f$path, spec$officer_table_path()), spec$files())
  expect_identical(table[c("table", "stage", "unique", "order", "resolved")],
                   list(table = "officer_table", stage = "officer_table", unique = "uid", order = "uid",
                        resolved = FALSE))
  expect_identical(spec$officer_table_path(), "db/officer.parquet")
  # In the pipeline, the officer table reads the lookup and the raw roster
  # and assignment stages, and the checks and the manifest read the officer
  # table.
  home <- setwd(normalizePath(if (file.exists("_targets.R")) "." else ".."))
  on.exit(setwd(home))
  commands <- targets::tar_manifest(names = c("officer_table_parquet", "raw_roster", "validation_md",
                                              "manifest_tsv"))
  command <- stats::setNames(gsub("[[:space:]]", "", commands$command), commands$name)
  expect_true(grepl(paste0('officer_table$build(officer_parquet,list(path=raw_roster,columns=c("race","gender"),',
                           'name="roster"),list(path=raw_assignment,columns=c("race","gender"),name="assignment"))'),
                    command[["officer_table_parquet"]], fixed = TRUE))
  expect_identical(spec$fill_demographics_source()$name, "assignment")
  expect_identical(spec$get("assignment")$fill_demographics, c("race", "gender"))
  expect_true(grepl('"db/officer.parquet","uid")', command[["officer_table_parquet"]], fixed = TRUE))
  expect_true(grepl('"db/stages/raw/roster.parquet"', command[["raw_roster"]], fixed = TRUE))
  expect_true(all(vapply(c("validation_md", "manifest_tsv"), function(name) {
    grepl("officer_table_parquet", command[[name]], fixed = TRUE)
  }, logical(1))))
})

test_that("a source declares demographics with lookup, once, and never a name or uid", {
  plain <- list(name = "plain", key = "none", event = FALSE, order = "x", lookup = TRUE,
                demographics = c("race", "gender"))
  expect_identical(spec$check_sources(list(plain))[[1L]]$demographics, c("race", "gender"))
  for (bad in list("last_name", c("race", "uid"), c("race", "race"), character(), NA_character_)) {
    declared <- plain
    declared$demographics <- bad
    expect_error(spec$check_sources(list(declared)),
                 "source `plain` declares `demographics`, which must name distinct columns", fixed = TRUE)
  }
  for (lookup in list(FALSE, NULL)) {
    without <- plain
    without$lookup <- lookup
    expect_error(spec$check_sources(list(without)), "source `plain` declares `demographics` without `lookup`",
                 fixed = TRUE)
  }
  expect_error(spec$check_sources(list(plain, modifyList(plain, list(name = "other")))),
               "at most one source declares `demographics`, not 2", fixed = TRUE)
  # The officer table stands in for its final table.
  filled <- spec$check_sources(list(plain))[[1L]]
  expect_identical(spec$stage_path(filled, "raw"), "db/stages/raw/plain.parquet")
  expect_identical(spec$stage_path(spec$check_sources(list(plain[names(plain) != "demographics"]))[[1L]], "raw"),
                   "db/plain.parquet")
  expect_identical(spec$demographics_source(list(filled))$name, "plain")
  expect_identical(spec$demographics_source(list()), NULL)
})

# Assignment rows as released, before normalizing, which fill what the
# roster does not give: u3, without a roster row, has one race and two
# genders; u2's race, which its roster rows give in two values, and u4's,
# which they give, are not filled.
assignment <- function() {
  pl$DataFrame(
    last_name = c("THREE", "three", "TWO", "FOUR"),
    first_name = c("CHARLIE", "Charlie", "BRAVO", "DELTA"),
    middle_initial = c(NA, NA, "Q", NA),
    appointed = as.Date(c("2002-01-01", "2002-01-01", "2001-01-01", "2003-01-01")),
    yob = c(1972L, 1973L, 1971L, 1974L),
    race = c("BLACK", "BLACK", "WHITE", "WHITE"),
    gender = c("F", "M", "F", "F")
  )
}

fill <- function(paths) {
  list(path = paths[["assignment"]], columns = c("race", "gender"), name = "assignment")
}

test_that("assignment fills the race and gender that the roster does not give, and names each value's source", {
  paths <- written()
  on.exit(unlink(dirname(paths[[1L]]), recursive = TRUE))
  paths[["assignment"]] <- file.path(dirname(paths[[1L]]), "assignment.parquet")
  assignment()$write_parquet(paths[["assignment"]])
  given <- c(demographics(paths), name = "roster")
  table <- as.data.frame(officer_table$build(paths[["lookup"]], given, fill(paths))$sort("uid")$collect())
  expect_identical(names(table), c("uid", "appointed", "yob", "race", "gender", "race_source", "gender_source"))
  # u3 takes its one assignment race; its two genders give none. u2's race
  # stays null where its roster rows disagree.
  expect_identical(table$race, c("WHITE", NA, "BLACK", "ASIAN"))
  expect_identical(table$race_source, c("roster", NA, "assignment", "roster"))
  expect_identical(table$gender, c("M", "F", NA, "F"))
  expect_identical(table$gender_source, c("roster", "roster", NA, "roster"))
  values <- as.data.frame(officer_table$values(paths[["lookup"]], given, fill(paths))$sort("uid")$collect())
  expect_equal(values$.n_fill_gender, c(NA, 1, 2, 1))
  expect_equal(values$.fill_rows, c(NA, 1, 2, 1))
  # Without the fill, the table is as before.
  expect_identical(names(as.data.frame(officer_table$build(paths[["lookup"]], given)$collect())),
                   c("uid", "appointed", "yob", "race", "gender"))
})

test_that("a source fills demographics with lookup, once, only columns of the source of the demographics", {
  roster <- list(name = "roster", key = "none", event = FALSE, order = "x", lookup = TRUE,
                 demographics = c("race", "gender"))
  filler <- list(name = "filler", key = "none", event = FALSE, order = "x", lookup = TRUE,
                 fill_demographics = c("race", "gender"))
  checked <- spec$check_sources(list(roster, filler))
  expect_identical(spec$fill_demographics_source(checked)$name, "filler")
  # The filling source keeps its final table.
  expect_identical(spec$stage_path(checked[[2L]], "raw"), "db/filler.parquet")
  expect_error(spec$check_sources(list(filler)), "only besides a source of the `demographics`", fixed = TRUE)
  expect_error(spec$check_sources(list(roster, filler, modifyList(filler, list(name = "other")))),
               "at most one source declares `fill_demographics`", fixed = TRUE)
  expect_error(spec$check_sources(list(roster, modifyList(filler, list(fill_demographics = "age")))),
               "columns that are not `demographics`", fixed = TRUE)
  expect_error(spec$check_sources(list(roster, modifyList(filler, list(fill_demographics = c("race", "race"))))),
               "declares `fill_demographics`, which must name distinct columns", fixed = TRUE)
  expect_error(spec$check_sources(list(roster, modifyList(filler, list(lookup = FALSE)))),
               "declares `fill_demographics` without `lookup`", fixed = TRUE)
})
