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

test_that("a change's window ends the day before the next later date of its uid, shared on one day", {
  windowed <- changes$windows(grades(), "dt_start", "dt_end")
  expect_identical(names(windowed$collect_schema()), c("grade_from", "grade", "dt_start", "dt_end", "uid", "row"))
  out <- as.data.frame(windowed$sort("row")$collect())
  # The two changes of one day end the day before the next date, the
  # officer's last date stays open, and so do the rows without a uid or a
  # date.
  expect_equal(out$dt_end, as.Date(c("2009-12-31", "2005-05-31", "2009-12-31", NA, NA, NA, NA, NA)))
  # A change whose next change takes effect the next day has a window of one
  # day.
  daily <- pl$DataFrame(dt_start = as.Date(c("2001-01-01", "2001-01-02")), uid = "u1")$lazy()
  expect_equal(as.data.frame(changes$windows(daily, "dt_start", "dt_end")$sort("dt_start")$collect())$dt_end,
               as.Date(c("2001-01-01", NA)))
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

# The made-up changes as two releases: rows 1, 2 and 8 are released windows
# of `old`, with their own end, and the others changes of `new`. Row 1 shares
# its uid and date with the change of row 3.
released <- function() {
  grades()$with_columns(
    pl$Series("release", c("old", "old", "new", "new", "new", "new", "new", "old")),
    pl$Series("dt_end", as.Date(c("2005-07-01", NA, NA, NA, NA, NA, NA, "2002-06-30")))
  )
}

test_that("with where only the rows it selects are changes, and the other rows keep their end", {
  where <- list(release = "new")
  windowed <- changes$windows(released(), "dt_start", "dt_end", where = where)
  expect_identical(names(windowed$collect_schema()), names(released()$collect_schema()))
  out <- as.data.frame(windowed$sort("row")$collect())
  # The changes of the first officer end the day before its next change among
  # them, and the released windows keep their end, even on the date of a
  # change.
  expect_equal(out$dt_end, as.Date(c("2005-07-01", NA, "2009-12-31", NA, NA, NA, NA, "2002-06-30")))
  # A row whose release is null is not a change.
  nulled <- released()$with_columns(pl$when(pl$col("row")$eq(4L))$then(pl$lit(NA_character_))$
                                      otherwise(pl$col("release"))$alias("release"))
  out <- as.data.frame(changes$windows(nulled, "dt_start", "dt_end", where = where)$sort("row")$collect())
  expect_equal(out$dt_end, as.Date(c("2005-07-01", NA, NA, NA, NA, NA, NA, "2002-06-30")))
  # Two values of one column select the rows of either, here every row, as
  # without `where`, and two columns the rows that match both.
  both <- changes$windows(released(), "dt_start", "dt_end", where = list(release = c("old", "new")))
  expect_equal(as.data.frame(both$sort("row")$collect())$dt_end,
               as.Date(c("2009-12-31", "2005-05-31", "2009-12-31", NA, NA, NA, NA, NA)))
  two <- changes$windows(released(), "dt_start", "dt_end", where = list(release = "new", grade = "D"))
  expect_equal(as.data.frame(two$sort("row")$collect())$dt_end,
               as.Date(c("2005-07-01", NA, NA, NA, NA, NA, NA, "2002-06-30")))
  expect_error(changes$windows(released()$drop("dt_end"), "dt_start", "dt_end", where = where),
               "The windows of the rows `where` selects need the column `dt_end` of the other rows.", fixed = TRUE)
  expect_error(changes$windows(released()$drop("release"), "dt_start", "dt_end", where = where),
               "The windows need the column `release`.", fixed = TRUE)
})

# Made-up released windows of `old` and changes of `new`: the first officer
# has a closed window, an open one and one without a start before its two
# changes, the second two open windows before its change, the third an open
# window and no change, and two rows have no uid.
closable <- function() {
  pl$DataFrame(
    release = c("old", "old", "old", "new", "new", "old", "old", "new", "old", "old", "new"),
    dt_start = as.Date(c("2001-01-01", "2003-01-01", NA, "2012-01-01", "2010-01-01", "2002-01-01", "2004-01-01",
                         "2011-01-01", "2004-01-01", "2002-01-01", "2011-01-01")),
    dt_end = as.Date(c("2002-12-31", NA, NA, NA, NA, NA, NA, NA, NA, NA, NA)),
    uid = c("u1", "u1", "u1", "u1", "u1", "u2", "u2", "u2", "u3", NA, NA),
    row = 1:11
  )$lazy()
}

test_that("with close the first change of a uid ends its other open windows the day before", {
  where <- list(release = "new")
  windowed <- changes$windows(closable(), "dt_start", "dt_end", where = where, close = TRUE)
  expect_identical(names(windowed$collect_schema()), names(closable()$collect_schema()))
  out <- as.data.frame(windowed$sort("row")$collect())
  # The open windows with a start of the first two officers end the day
  # before their first change, both of the second officer's on one day; the
  # closed window keeps its end, and the window without a start, the officer
  # without a change and the rows without a uid stay open.
  expect_equal(out$dt_end, as.Date(c("2002-12-31", "2009-12-31", NA, NA, "2011-12-31", "2010-12-31", "2010-12-31",
                                     NA, NA, NA, NA)))
  kept_columns <- c("release", "dt_start", "uid")
  expect_identical(out[kept_columns], as.data.frame(closable()$collect())[kept_columns])
  # Without close, the open windows stay open.
  kept <- as.data.frame(changes$windows(closable(), "dt_start", "dt_end", where = where)$sort("row")$collect())
  expect_equal(kept$dt_end, as.Date(c("2002-12-31", NA, NA, NA, "2011-12-31", NA, NA, NA, NA, NA, NA)))
  # A window that starts the day before the first change closes on its start.
  daily <- pl$DataFrame(release = c("old", "new"), dt_start = as.Date(c("2001-01-01", "2001-01-02")),
                        dt_end = as.Date(c(NA, NA)), uid = "u1")$lazy()
  closed <- changes$windows(daily, "dt_start", "dt_end", where = where, close = TRUE)
  expect_equal(as.data.frame(closed$sort("dt_start")$collect())$dt_end, as.Date(c("2001-01-01", NA)))
  # A window that would close before its start stops the build, and close
  # needs where.
  late <- closable()$with_columns(pl$when(pl$col("row")$eq(7L))$then(pl$lit(as.Date("2011-01-01")))$
                                    otherwise(pl$col("dt_start"))$alias("dt_start"))
  expect_error(changes$windows(late, "dt_start", "dt_end", where = where, close = TRUE),
               "1 of the open windows would close before their `dt_start`.", fixed = TRUE)
  expect_error(changes$windows(closable()$drop("dt_end"), "dt_start", "dt_end", close = TRUE),
               "Only the windows of rows that `where` leaves out can close.", fixed = TRUE)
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
