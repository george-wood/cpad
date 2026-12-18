options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  import/unit, polars[pl], proc/spec,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_null, test_that]
)

# A made-up export of the unit sheet, with its header: one officer with a
# closed and an open window, one without a middle initial or a unit, and one
# row without dates. `units` and `dates` give the unit and the three dates of
# each row.
unit_csv <- function(file, units = c("7", "", "044"),
                     dates = list(c("1999/12/31", "2001/02/03", "2003/04/05"),
                                  c("1999/12/31", "2003/04/06", ""),
                                  c("2010/01/01", "", ""))) {
  header <- paste("Last Name,First Name,Middle Initial,Gender,Race,Year of Birth,Date of Appointment,",
                  "Assigned Unit Num.,Start Date,End Date", sep = "")
  rows <- vapply(seq_along(units), function(i) {
    sprintf("EXAMPLE,ALPHA,%s,X,TEST,%s,%s,%s,%s,%s", c("Q", "Q", "")[[i]], c("1970", "1970", "")[[i]],
            dates[[i]][[1L]], units[[i]], dates[[i]][[2L]], dates[[i]][[3L]])
  }, character(1))
  writeLines(c(header, rows), file)
  file
}

test_that("the unit importer keeps the released values and parses the dates", {
  file <- unit_csv(tempfile("unit-", fileext = ".csv"))
  on.exit(unlink(file))
  built <- unit$build(list(p052262 = file))
  expect_identical(names(built$collect_schema()),
                   c("unit", "dt_start", "dt_end", "first_name", "middle_initial", "last_name", "gender",
                     "race", "yob", "appointed"))
  out <- as.data.frame(built$collect())
  expect_equal(out$dt_start, as.Date(c("2001-02-03", "2003-04-06", NA)))
  expect_equal(out$dt_end, as.Date(c("2003-04-05", NA, NA)))
  expect_equal(out$appointed, as.Date(c("1999-12-31", "1999-12-31", "2010-01-01")))
  expect_identical(out$yob, c(1970L, 1970L, NA))
  # Values as released: the unit is text, kept as written, and an empty field
  # is null.
  expect_identical(out$unit, c("7", NA, "044"))
  expect_identical(out$middle_initial, c("Q", "Q", NA))
  expect_identical(c(out$gender[[1L]], out$race[[1L]]), c("X", "TEST"))
  # The raw stage has the columns of its declared sort key.
  expect_identical(setdiff(spec$sort_key(spec$get("unit"), "raw"), names(out)), character())
})

test_that("the unit importer stops on a date in another format", {
  dates <- list(c("1999/12/31", "2001-02-03", "2003/04/05"), c("12/31/1999", "2003/04/06", "06-04-2003"),
                c("2010/01/01", "", ""))
  file <- unit_csv(tempfile("unit-", fileext = ".csv"), dates = dates)
  on.exit(unlink(file))
  expect_error(unit$build(list(p052262 = file)),
               paste("import/unit.R: 1 values of `appointed` and 1 values of `dt_start` and 1 values of",
                     "`dt_end` do not parse as %Y/%m/%d."), fixed = TRUE)
  expect_equal(unit$date_format, "%Y/%m/%d")
  one <- unit_csv(tempfile("unit-", fileext = ".csv"),
                  dates = list(c("1999/12/31", "2001/02/03", "2003/04/31"), dates[[3L]], dates[[3L]]))
  on.exit(unlink(one), add = TRUE)
  expect_error(unit$build(list(p052262 = one)),
               "import/unit.R: 1 values of `dt_end` do not parse as %Y/%m/%d.", fixed = TRUE)
})

test_that("the unit history joins on the full key, outside the officer lookup, with released windows", {
  s <- spec$get("unit")
  expect_identical(s$key, "regular")
  expect_identical(s$on, c("first_name", "middle_initial", "last_name", "appointed", "yob"))
  expect_identical(s$lookup, FALSE)
  expect_identical(s$event, FALSE)
  expect_identical(s$distinct, FALSE)
  expect_null(s$badge_consumer)
  expect_null(s$changes)
  expect_identical(s$intervals, list(start = "dt_start", end = "dt_end", value = "unit", as_of = "2016-10-12"))
  expect_identical(s$unique, c("uid", "dt_start", "dt_end", "unit"))
  expect_identical(spec$stages(s), c("raw", "keyed"))
  expect_identical(spec$stage_path(s, "raw"), "db/stages/raw/unit.parquet")
  expect_identical(spec$stage_path(s, "keyed"), "db/unit.parquet")
  expect_identical(spec$sort_key(s, "keyed"), c("uid", "dt_start"))
  expect_identical(spec$sort_key(s, "raw"), c("last_name", "first_name", "appointed", "yob", "dt_start"))
  expect_identical(spec$unique_key(s, "raw"), NULL)
  expect_false("unit" %in% vapply(spec$lookup_sources(), function(x) x$name, character(1)))
})
