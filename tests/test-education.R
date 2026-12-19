options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  import/education, import/military, polars[pl], proc/officer, proc/spec, proc/uid,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_null, expect_true, test_that]
)

# The columns of the released education sheet, in its order.
released <- c("LAST_NME", "MI", "FIRST_NME", "DESCR", "STAR_NO", "RACE", "SEX", "BIRTH_YEAR", "APPOINTED_DATE",
              "COLLEGE_NAME", "DEGREE_TYPE", "MAJOR", "NO_OF_CREDITS", "GRADUATED_DATE")

# A CSV at `file` of made-up records: each argument of `...` is a released
# column, and every other column holds the values of the first officer. A
# value is quoted, and an empty value is an empty field.
education_csv <- function(file, ...) {
  given <- list(...)
  n <- length(given[[1L]])
  first <- c(LAST_NME = "EXAMPLE", MI = "Q", FIRST_NME = "ALPHA", DESCR = "GRADE A", STAR_NO = "0045",
             RACE = "TEST", SEX = "X", BIRTH_YEAR = "1970", APPOINTED_DATE = "1999/12/31",
             COLLEGE_NAME = "COLLEGE A", DEGREE_TYPE = "DEGREE B", MAJOR = "MAJOR C", NO_OF_CREDITS = "120",
             GRADUATED_DATE = "1995/06/01")
  field <- function(x) ifelse(x == "", "", paste0('"', gsub('"', '""', x), '"'))
  cells <- vapply(released, function(column) {
    field(if (is.null(given[[column]])) rep(first[[column]], n) else given[[column]])
  }, character(n))
  writeLines(c(paste(released, collapse = ","), apply(matrix(cells, nrow = n), 1L, paste, collapse = ",")), file)
  list(p606699 = file)
}

# Five made-up records: the first officer at a college with spaces at its
# edges and twice at another, once in a record that repeats another, under a
# middle initial with a trailing space, and a second officer, without a
# star, an appointment date or a degree, with credits of zero and a
# graduation date after the as-of date of the release.
valid_csv <- function(file) {
  education_csv(
    file,
    LAST_NME = c("EXAMPLE", "EXAMPLE", "EXAMPLE", "EXAMPLE", "SAMPLE"),
    MI = c("Q", "Q ", "Q ", "Q", ""),
    FIRST_NME = c("ALPHA", "ALPHA", "ALPHA", "ALPHA", "BRAVO"),
    DESCR = c("GRADE A", "GRADE A", "GRADE A", "GRADE A", "GRADE B"),
    STAR_NO = c("0045", "0045", "0045", "0045", ""),
    SEX = c("X", "X", "X", "X", "Y"),
    BIRTH_YEAR = c("1970", "1970", "1970", "1970", "1980"),
    APPOINTED_DATE = c("1999/12/31", "1999/12/31", "1999/12/31", "1999/12/31", ""),
    COLLEGE_NAME = c(" COLLEGE A ", "COLLEGE, B", "COLLEGE, B", "COLLEGE, B", ""),
    DEGREE_TYPE = c("DEGREE B", "NONE", "NONE", "DEGREE B", ""),
    MAJOR = c("MAJOR C", "", "", "MAJOR  D", ""),
    NO_OF_CREDITS = c("120", "", "", "9999", "0"),
    GRADUATED_DATE = c("1995/06/01", "", "", "2003/01/31", "2027/05/15")
  )
}

test_that("the education importer keeps every released record and value, and parses the dates and credits", {
  files <- valid_csv(tempfile("education-", fileext = ".csv"))
  on.exit(unlink(files$p606699))
  built <- education$build(files)
  schema <- built$collect_schema()
  expect_identical(names(schema), c("last_name", "middle_initial", "first_name", "description", "star", "race",
                                    "gender", "yob", "appointed", "college", "degree_type", "major", "credits",
                                    "graduated"))
  types <- vapply(names(schema), function(name) format(schema[[name]]), character(1))
  expect_identical(unname(types[c("yob", "appointed", "credits", "graduated")]), c("Int32", "Date", "Int32", "Date"))
  expect_true(all(types[setdiff(names(types), c("yob", "appointed", "credits", "graduated"))] == "String"))
  out <- as.data.frame(built$collect())
  # One row per released record, the repeated record too.
  expect_identical(nrow(out), 5L)
  expect_equal(out$appointed, as.Date(c(rep("1999-12-31", 4L), NA)))
  # A graduation date after the as-of date is kept.
  expect_equal(out$graduated, as.Date(c("1995-06-01", NA, NA, "2003-01-31", "2027-05-15")))
  expect_identical(out$credits, c(120L, NA, NA, 9999L, 0L))
  # Values as released: nothing is trimmed, the star keeps its leading
  # zeros, the degree type is free text, and an empty field is null.
  expect_identical(out$college, c(" COLLEGE A ", "COLLEGE, B", "COLLEGE, B", "COLLEGE, B", NA))
  expect_identical(out$middle_initial, c("Q", "Q ", "Q ", "Q", NA))
  expect_identical(out$degree_type, c("DEGREE B", "NONE", "NONE", "DEGREE B", NA))
  expect_identical(out$major, c("MAJOR C", NA, NA, "MAJOR  D", NA))
  expect_identical(out$star, c(rep("0045", 4L), NA))
  expect_identical(out$yob, c(rep(1970L, 4L), 1980L))
  expect_identical(c(out$description[[5L]], out$race[[5L]], out$gender[[5L]]), c("GRADE B", "TEST", "Y"))
  # The raw stage has the columns of its declared sort key.
  expect_identical(setdiff(spec$sort_key(spec$get("education"), "raw"), names(out)), character())
})

test_that("the education importer reads the education sheet of p606699, and military its military sheet", {
  dir <- tempfile("education-path-")
  release <- file.path(dir, "raw/military/p606699")
  dir.create(release, recursive = TRUE)
  on.exit(unlink(dir, recursive = TRUE))
  for (sheet in 0:4) writeLines("X", file.path(release, sprintf("p606699_%d.csv", sheet)))
  home <- setwd(dir)
  on.exit(setwd(home), add = TRUE, after = FALSE)
  expect_identical(lapply(education$path(), as.character), list(p606699 = "raw/military/p606699/p606699_2.csv"))
  expect_identical(lapply(military$path(), as.character), list(p606699 = "raw/military/p606699/p606699_3.csv"))
})

test_that("the education importer stops on a date in another format", {
  file <- tempfile("education-", fileext = ".csv")
  on.exit(unlink(file))
  education_csv(file, APPOINTED_DATE = c("1999/12/31", "1999-12-31", "1999/12/31"),
                GRADUATED_DATE = c("06/01/1995", "1995/06/01", "2017/02/30"))
  expect_error(education$build(list(p606699 = file)),
               paste("import/education.R: 1 values of `appointed` and 2 values of `graduated` do not parse as",
                     "%Y/%m/%d."), fixed = TRUE)
  education_csv(file, GRADUATED_DATE = c("1995/06/01", "1995/13/01"))
  expect_error(education$build(list(p606699 = file)),
               "import/education.R: 1 values of `graduated` do not parse as %Y/%m/%d.", fixed = TRUE)
  expect_equal(education$date_format, "%Y/%m/%d")
})

test_that("the education importer stops on credits that are not whole numbers", {
  file <- tempfile("education-", fileext = ".csv")
  on.exit(unlink(file))
  for (credits in c("12.5", "12.0", "012", "-3", "+3", " 12", "12 ", "1e2", "TWELVE")) {
    education_csv(file, NO_OF_CREDITS = c("120", credits, ""))
    expect_error(education$build(list(p606699 = file)),
                 "import/education.R: 1 values of `credits` are not whole numbers.", fixed = TRUE)
  }
  education_csv(file, NO_OF_CREDITS = c("0", "7", "9999", ""))
  expect_identical(as.data.frame(education$build(list(p606699 = file))$collect())$credits, c(0L, 7L, 9999L, NA))
})

test_that("education joins on the full key, outside the officer lookup, and has no event", {
  s <- spec$get("education")
  expect_identical(s$key, "regular")
  expect_identical(s$on, officer$key())
  expect_identical(s$lookup, FALSE)
  expect_identical(s$event, FALSE)
  expect_identical(s$distinct, FALSE)
  expect_identical(s$tally, FALSE)
  expect_null(s$id)
  expect_null(s$badge_consumer)
  expect_null(s$badge_evidence)
  expect_identical(s$unique, c("uid", "college", "degree_type", "major"))
  expect_identical(spec$stages(s), c("raw", "keyed"))
  expect_identical(spec$stage_path(s, "raw"), "db/stages/raw/education.parquet")
  expect_identical(spec$stage_path(s, "keyed"), "db/education.parquet")
  expect_identical(spec$sort_key(s, "keyed"), "uid")
  expect_identical(spec$sort_key(s, "raw"), c("last_name", "first_name", "appointed", "yob"))
  expect_null(spec$unique_key(s, "raw"))
  expect_identical(spec$unique_key(s, "keyed"), c("uid", "college", "degree_type", "major"))
  expect_false("education" %in% vapply(spec$lookup_sources(), function(x) x$name, character(1)))
  # In the pipeline, the officer lookup reads the raw stage of military, the
  # sibling sheet, and not that of education, whose keyed stage joins on the
  # full key.
  home <- setwd(normalizePath(if (file.exists("_targets.R")) "." else ".."))
  on.exit(setwd(home))
  commands <- targets::tar_manifest(names = c("officer_parquet", "keyed_education"))
  command <- stats::setNames(gsub("[[:space:]]", "", commands$command), commands$name)
  expect_true(grepl("raw_military", command[["officer_parquet"]], fixed = TRUE))
  expect_false(grepl("education", command[["officer_parquet"]], fixed = TRUE))
  expect_true(grepl('uid$join(raw_education,c("first_name","middle_initial","last_name","appointed","yob")',
                    command[["keyed_education"]], fixed = TRUE))
  expect_false(grepl("aid$", command[["keyed_education"]], fixed = TRUE))
})

# Lookup aliases written directly, with the columns the UID join reads: one
# officer under a middle initial and without one, and a second officer.
write_lookup <- function(path) {
  rows <- data.frame(
    first_name = c("ALPHA", "ALPHA", "BRAVO"), middle_initial = c("Q", NA, NA),
    last_name = c("EXAMPLE", "EXAMPLE", "SAMPLE"), appointed = as.Date(c("1999-12-31", "1999-12-31", "2005-01-01")),
    yob = c(1970L, 1970L, 1980L), uid = sprintf("%016x", c(1, 1, 2)), uid_status = "resolved",
    uid_reason = "officer_profile"
  )
  pl$DataFrame(!!!as.list(rows))$with_columns(pl$col("middle_initial")$cast(pl$String))$write_parquet(path)
  path
}

test_that("an education record takes the uid of its officer's alias and loses the names and birth year", {
  dir <- tempfile("education-uid-")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE))
  files <- valid_csv(file.path(dir, "education.csv"))
  raw <- file.path(dir, "raw.parquet")
  education$build(files)$collect()$write_parquet(raw)
  lookup <- write_lookup(file.path(dir, "officer.parquet"))
  s <- spec$get("education")
  joined <- uid$join(raw, s$on, officer_path = lookup)
  expect_identical(names(joined$collect_schema()),
                   c("description", "star", "race", "gender", "appointed", "college", "degree_type", "major",
                     "credits", "graduated", "uid", "uid_status", "uid_reason"))
  # `row` tells the records apart.
  numbered <- file.path(dir, "numbered.parquet")
  education$build(files)$with_row_index("row")$collect()$write_parquet(numbered)
  got <- as.data.frame(uid$join(numbered, s$on, officer_path = lookup)$sort("row")$collect())
  # The middle initial with a trailing space matches its alias, and a record
  # without an appointment date has an incomplete key.
  expect_identical(got$uid, c(rep(sprintf("%016x", 1), 4L), NA))
  expect_identical(got$uid_status, c(rep("resolved", 4L), "unmatched"))
  expect_identical(got$uid_reason, c(rep("officer_profile", 4L), "incomplete_officer_key"))
  expect_identical(got$college, c(" COLLEGE A ", "COLLEGE, B", "COLLEGE, B", "COLLEGE, B", NA))
  # The repeated record breaks the unique key among the rows with a uid.
  key <- got[!is.na(got$uid), s$unique]
  expect_identical(sum(duplicated(key)), 1L)
  expect_identical(sum(duplicated(key[-3L, ])), 0L)
})
