options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  import/rank, polars[pl], proc/changes, proc/spec,
  testthat[expect_equal, expect_error, expect_identical, test_that]
)

# Made-up changes, out of order: the first officer changes twice on one day,
# the second once, the third once with a date and once without, and one row
# has no uid. `row` tells the rows apart.
grades <- function() {
  pl$DataFrame(
    grade_from = c("P1", NA, "P1", "X", NA, NA, "P1", NA),
    grade = c("P2", "P1", "D", "P3", "P1", NA, "P2", "P1"),
    dt_start = as.Date(c("2005-06-01", "2001-01-01", "2005-06-01", "2010-01-01", "2003-01-01",
                         "2004-01-01", NA, "2002-01-01")),
    uid = c("u1", "u1", "u1", "u1", "u2", NA, "u3", "u3"),
    row = 1:8
  )$lazy()
}

test_that("a change's window ends on the next later date of its uid, shared on one day", {
  windowed <- changes$windows(grades(), "dt_start", "dt_end")
  expect_identical(names(windowed$collect_schema()), c("grade_from", "grade", "dt_start", "dt_end", "uid", "row"))
  out <- as.data.frame(windowed$sort("row")$collect())
  # The two changes of one day end on the next date, the officer's last date
  # stays open, and so do the rows without a uid or a date.
  expect_equal(out$dt_end, as.Date(c("2010-01-01", "2005-06-01", "2010-01-01", NA, NA, NA, NA, NA)))
  expect_identical(out[c("grade_from", "grade", "dt_start", "uid")],
                   as.data.frame(grades()$sort("row")$collect())[c("grade_from", "grade", "dt_start", "uid")])
  # The date column may be anywhere: the end follows it.
  moved <- changes$windows(grades()$select("dt_start", "uid", "grade"), "dt_start", "dt_end")
  expect_identical(names(moved$collect_schema()), c("dt_start", "dt_end", "uid", "grade"))
})

test_that("the windows need a uid and a date, and keep an existing end column", {
  expect_error(changes$windows(grades()$drop("uid"), "dt_start", "dt_end"),
               "The windows need the column `uid`.", fixed = TRUE)
  expect_error(changes$windows(grades(), "dt", "dt_end"), "The windows need the column `dt`.", fixed = TRUE)
  expect_error(changes$windows(grades(), "dt_start", "row"),
               "The windows would overwrite the column `row`.", fixed = TRUE)
})

# A made-up export of the TITLE sheet, with its header.
title_csv <- function(dates, file) {
  header <- "FIRST_NME,MIDDLE_INITIAL,LAST_NME,RACE,SEX,STAR,TITLE_FROM,TITLE_TO,EFFECTIVE_DATE"
  rows <- sprintf("ALPHA,%s,EXAMPLE,TEST,X,%s,%s,GRADE B,%s", c("Q", "", ""), c("0045", "", "7"),
                  c("GRADE A", "", "GRADE C"), dates)
  writeLines(c(header, rows), file)
  file
}

test_that("the rank importer keeps the released values and parses the effective date", {
  file <- title_csv(c("2001/02/03", "1999/12/31", ""), tempfile("rank-", fileext = ".csv"))
  on.exit(unlink(file))
  built <- rank$build(list(p584936 = file))
  expect_identical(names(built$collect_schema()),
                   c("rank_from", "rank", "dt_start", "first_name", "middle_initial", "last_name", "star",
                     "gender", "race"))
  out <- as.data.frame(built$collect())
  expect_equal(out$dt_start, as.Date(c("2001-02-03", "1999-12-31", NA)))
  # Values as released: the star keeps its leading zeros and an empty field is null.
  expect_identical(out$star, c("0045", NA, "7"))
  expect_identical(out$rank_from, c("GRADE A", NA, "GRADE C"))
  expect_identical(out$rank, rep("GRADE B", 3L))
  expect_identical(out$middle_initial, c("Q", NA, NA))
  expect_identical(c(out$gender[[1L]], out$race[[1L]]), c("X", "TEST"))
  # The raw stage has the columns of its declared sort key.
  expect_identical(setdiff(spec$sort_key(spec$get("rank"), "raw"), names(out)), character())
})

test_that("the rank importer stops on an effective date in another format", {
  file <- title_csv(c("2001/02/03", "2001-02-03", "03/02/2001"), tempfile("rank-", fileext = ".csv"))
  on.exit(unlink(file))
  expect_error(rank$build(list(p584936 = file)),
               "import/rank.R: 2 values of `dt_start` do not parse as %Y/%m/%d.", fixed = TRUE)
  expect_equal(rank$date_format, "%Y/%m/%d")
})
