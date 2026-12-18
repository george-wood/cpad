options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  import/unit, polars[pl], proc/spec,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_null, test_that]
)

# A made-up export of the unit sheet of p052262, with its header: one officer
# with a closed and an open window, one without a middle initial or a unit,
# and one row without dates. `units` and `dates` give the unit and the three
# dates of each row.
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

# A made-up export of the unit sheet of p584936, with its header: changes on
# a placeholder date, before and on the query date of p052262, the day after
# it, on and after the as-of date, and without a date. `dates` gives the
# effective date of each row.
changes_csv <- function(file, dates = c("1907/01/04", "2001/02/03", "2016/10/12", "2016/10/13", "2020/06/25",
                                        "2020/06/26", "")) {
  header <- "FIRST_NME,MIDDLE_INITIAL,LAST_NME,RACE,SEX,UNIT_FROM,UNIT_TO,EFFECTIVE_DATE"
  rows <- sprintf("ALPHA,%s,EXAMPLE,TEST,X,%s,%s,%s", c("Q", "Q", "Q", "", "Q", "Q", "Q"),
                  c("", "1", "2", "3", "", "5", "6"), c("1", "2", "3", "044", "7", "8", "9"), dates)
  writeLines(c(header, rows), file)
  file
}

test_that("the unit importer keeps the released values, parses the dates and reads the later changes", {
  windows <- unit_csv(tempfile("unit-", fileext = ".csv"))
  changes <- changes_csv(tempfile("unit-", fileext = ".csv"))
  on.exit(unlink(c(windows, changes)))
  built <- unit$build(list(p052262 = windows, p584936 = changes))
  expect_identical(names(built$collect_schema()),
                   c("release", "unit_from", "unit", "dt_start", "dt_end", "first_name", "middle_initial",
                     "last_name", "gender", "race", "yob", "appointed"))
  out <- as.data.frame(built$collect())
  # The windows of p052262, then the changes of p584936 after its query date
  # and on or before the as-of date.
  expect_identical(out$release, c(rep("p052262", 3L), rep("p584936", 2L)))
  expect_equal(out$dt_start, as.Date(c("2001-02-03", "2003-04-06", NA, "2016-10-13", "2020-06-25")))
  expect_equal(out$dt_end, as.Date(c("2003-04-05", NA, NA, NA, NA)))
  expect_equal(out$appointed, as.Date(c("1999-12-31", "1999-12-31", "2010-01-01", NA, NA)))
  expect_identical(out$yob, c(1970L, 1970L, NA, NA, NA))
  # Values as released: the units are text, kept as written, and an empty
  # field is null. p052262 has no unit before the window.
  expect_identical(out$unit, c("7", NA, "044", "044", "7"))
  expect_identical(out$unit_from, c(NA, NA, NA, "3", NA))
  expect_identical(out$middle_initial, c("Q", "Q", NA, NA, "Q"))
  expect_identical(c(out$gender[[4L]], out$race[[4L]], out$first_name[[4L]]), c("X", "TEST", "ALPHA"))
  # The raw stage has the columns of its declared sort key.
  expect_identical(setdiff(spec$sort_key(spec$get("unit"), "raw"), names(out)), character())
})

test_that("the unit importer counts the rows it reads and the changes it leaves out", {
  windows <- unit_csv(tempfile("unit-", fileext = ".csv"))
  changes <- changes_csv(tempfile("unit-", fileext = ".csv"))
  on.exit(unlink(c(windows, changes)))
  expect_identical(unit$tally(list(p052262 = windows, p584936 = changes)), c(
    `p052262: rows read` = 3,
    `p584936: rows read` = 7,
    `p584936: rows left out: dated before 1930, a placeholder date` = 1,
    `p584936: rows left out: dated from 1930 to 2016-10-12, the query date of p052262` = 2,
    `p584936: rows left out: dated after 2020-06-25, the as-of date` = 1,
    `p584936: rows left out: without a date` = 1
  ))
  expect_identical(unit$bounds, list(after = as.Date("2016-10-12"), as_of = as.Date("2020-06-25"),
                                     placeholder = as.Date("1930-01-01")))
  # 1930-01-01 is the first date that is not a placeholder.
  edges <- changes_csv(tempfile("unit-", fileext = ".csv"),
                       dates = c("1929/12/31", "1930/01/01", "2016/10/12", "2016/10/13", "2020/06/25",
                                 "2020/06/26", "2020/06/27"))
  on.exit(unlink(edges), add = TRUE)
  expect_identical(unname(unit$tally(list(p052262 = windows, p584936 = edges))), c(3, 7, 1, 2, 2, 0))
})

test_that("the unit importer stops on a date in another format", {
  changes <- changes_csv(tempfile("unit-", fileext = ".csv"))
  on.exit(unlink(changes))
  dates <- list(c("1999/12/31", "2001-02-03", "2003/04/05"), c("12/31/1999", "2003/04/06", "06-04-2003"),
                c("2010/01/01", "", ""))
  file <- unit_csv(tempfile("unit-", fileext = ".csv"), dates = dates)
  on.exit(unlink(file), add = TRUE)
  expect_error(unit$build(list(p052262 = file, p584936 = changes)),
               paste("import/unit.R: 1 values of `appointed` and 1 values of `dt_start` and 1 values of",
                     "`dt_end` of p052262 do not parse as %Y/%m/%d."), fixed = TRUE)
  expect_equal(unit$date_format, "%Y/%m/%d")
  one <- unit_csv(tempfile("unit-", fileext = ".csv"),
                  dates = list(c("1999/12/31", "2001/02/03", "2003/04/31"), dates[[3L]], dates[[3L]]))
  on.exit(unlink(one), add = TRUE)
  expect_error(unit$build(list(p052262 = one, p584936 = changes)),
               "import/unit.R: 1 values of `dt_end` of p052262 do not parse as %Y/%m/%d.", fixed = TRUE)
  # A change's date in another format stops the build, wherever it falls,
  # and so do the counts.
  windows <- unit_csv(tempfile("unit-", fileext = ".csv"))
  on.exit(unlink(windows), add = TRUE)
  for (date in c("1907-01-04", "2017/02/30")) {
    bad <- changes_csv(tempfile("unit-", fileext = ".csv"),
                       dates = c(date, "2001/02/03", "2016/10/12", "2016/10/13", "2020/06/25", "2020/06/26", ""))
    on.exit(unlink(bad), add = TRUE)
    message <- "import/unit.R: 1 values of `dt_start` of p584936 do not parse as %Y/%m/%d."
    expect_error(unit$build(list(p052262 = windows, p584936 = bad)), message, fixed = TRUE)
    expect_error(unit$tally(list(p052262 = windows, p584936 = bad)), message, fixed = TRUE)
  }
})

test_that("the unit history joins each release on its key, outside the officer lookup", {
  s <- spec$get("unit")
  expect_identical(s$key, "regular")
  expect_identical(s$on, list(p052262 = c("first_name", "middle_initial", "last_name", "appointed", "yob"),
                              p584936 = c("first_name", "middle_initial", "last_name")))
  expect_identical(s$partition, "release")
  expect_identical(s$lookup, FALSE)
  expect_identical(s$event, FALSE)
  expect_identical(s$distinct, FALSE)
  expect_identical(s$tally, TRUE)
  expect_null(s$badge_consumer)
  # The windows of p052262 are kept as released, except the open ones, which
  # the officer's first p584936 change closes, and those of p584936 end the
  # day before the officer's next change.
  expect_identical(s$intervals, list(start = "dt_start", end = "dt_end", value = "unit", as_of = "2016-10-12",
                                     where = list(release = "p052262")))
  expect_identical(s$changes, list(date = "dt_start", end = "dt_end", from = "unit_from", to = "unit",
                                   where = list(release = "p584936"), close = TRUE))
  expect_identical(as.character(unit$bounds$after), s$intervals$as_of)
  expect_identical(s$unique, c("uid", "dt_start", "dt_end", "unit"))
  expect_identical(spec$stages(s), c("raw", "keyed"))
  expect_identical(spec$stage_path(s, "raw"), "db/stages/raw/unit.parquet")
  expect_identical(spec$stage_path(s, "keyed"), "db/unit.parquet")
  expect_identical(spec$sort_key(s, "keyed"), c("uid", "dt_start"))
  expect_identical(spec$sort_key(s, "raw"), c("last_name", "first_name", "appointed", "yob", "dt_start"))
  expect_identical(spec$unique_key(s, "raw"), NULL)
  expect_false("unit" %in% vapply(spec$lookup_sources(), function(x) x$name, character(1)))
  # In the pipeline, the keyed stage derives the p584936 windows and closes
  # the open p052262 windows, and rank's closes none.
  home <- setwd(normalizePath(if (file.exists("_targets.R")) "." else ".."))
  on.exit(setwd(home))
  commands <- targets::tar_manifest(names = c("keyed_unit", "keyed_rank"))
  command <- stats::setNames(gsub("[[:space:]]", "", commands$command), commands$name)
  expect_true(grepl('changes$windows(', command[["keyed_unit"]], fixed = TRUE))
  expect_true(grepl('"dt_start","dt_end",where=list(release="p584936"),close=TRUE)', command[["keyed_unit"]],
                    fixed = TRUE))
  expect_true(grepl('changes$windows(', command[["keyed_rank"]], fixed = TRUE))
  expect_false(grepl("close", command[["keyed_rank"]], fixed = TRUE))
})
