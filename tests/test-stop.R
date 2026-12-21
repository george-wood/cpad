box::use(polars[pl], proc/utility[expand_officer_roles])

testthat::test_that("repeated stop card IDs retain each source record's own officers", {
  source <- pl$DataFrame(
    stop_id = c("shared", "shared", "shared"),
    street = c("MAIN", "OTHER", "OTHER"),
    first.last_name = c("ALPHA", "BETA", "BETA"),
    first.star = c("001", "002", "002"),
    second.last_name = c("GAMMA", NA_character_, NA_character_),
    second.star = c("003", NA_character_, NA_character_)
  )
  rows <- expand_officer_roles(source$lazy(), names(source))$
    sort("street", "role")$
    collect() |>
    as.data.frame()
  testthat::expect_identical(rows$stop_id, rep("shared", 4L))
  testthat::expect_identical(rows$street, c("MAIN", "MAIN", "OTHER", "OTHER"))
  testthat::expect_identical(rows$role, c("first", "second", "first", "first"))
  testthat::expect_identical(rows$last_name, c("ALPHA", "GAMMA", "BETA", "BETA"))
  testthat::expect_identical(rows$star, c("001", "003", "002", "002"))
})

# ---------------------------------------------------------------------------
# The two ISR releases and the Stops Report, on synthetic files. Every value
# is made up.
# ---------------------------------------------------------------------------

box::use(import/stop, import/stop_report, proc/spec)

# A CSV with the raw columns of `table` and one row per element of `values`
# (a list of named character vectors, by raw column), blank elsewhere, with a
# byte-order mark before the header when `bom`.
layout_csv <- function(table, values, file, bom = FALSE) {
  quote <- function(x) ifelse(is.na(x), "", paste0('"', gsub('"', '""', x), '"'))
  header <- paste(quote(names(table)), collapse = ",")
  lines <- vapply(values, function(v) {
    cells <- rep(NA_character_, length(table))
    cells[match(names(v), names(table))] <- v
    paste(quote(cells), collapse = ",")
  }, "")
  con <- file(file, "wb")
  if (bom) writeBin(as.raw(c(0xef, 0xbb, 0xbf)), con)
  writeLines(c(header, lines), con, sep = "\n")
  close(con)
  file
}

# A p646845 card and a public card, by raw column.
old_card <- function(id, first = "ALPHA", time = "05-MAR-2021 14:30") {
  c(CONTACT_CARD_ID = id, CONTACT_DATE_TIME = time, FO_LAST = first, FO_FIRST = "A", FO_STAR = "1",
    SUPV_LAST = "SIGMA", SUPV_FIRST = "S", BEAT = "0111", RACE = "BLACK")
}
public_card <- function(id, time, fo = "900001", so = NA, supv = "900009", race = "BLK", beat = "0111",
                        unit = "011") {
  c(CONTACT_CARD_ID = id, CONTACT_DATE = time, CONTACT_HOUR = "14", FO_EMPLOYEE_ID = fo, SO_EMPLOYEE_ID = so,
    SUPV_EMPLOYEE_ID = supv, RACE_CODE_CD = race, BEAT = beat, SUBMITTING_UNIT = unit, CPD_UNIT_NO = unit,
    CREATED_BY = "900100", EVENT_NO = "123", GANG = "GANG ONE", NAME = "LISTED GANG")
}

stop_files <- function(dir, public, old = list(old_card("1")), bom = TRUE) {
  list(
    p646845 = layout_csv(stop$columns()$p646845, old, file.path(dir, "p646845.csv")),
    public = unname(unlist(Map(function(rows, i) {
      layout_csv(stop$columns()$public, rows, file.path(dir, sprintf("%d-ISR-part%d.csv", 2020 + i, i)),
                 bom = bom && i == 1L)
    }, public, seq_along(public))))
  )
}

testthat::test_that("the public files are selected by name, without the dictionaries, zips or the Stops Report", {
  dir <- tempfile("isr-")
  on.exit(unlink(dir, recursive = TRUE))
  for (path in c("raw/isr/public/2016-ISR.csv", "raw/isr/public/2019-ISR-Jan-Jun.csv",
                 "raw/isr/public/2026_Ped_Stops_Reports_Feb3-Sep30.csv",
                 "raw/isr/public/dictionary/ISR-Data-Dictionary.csv", "raw/isr/public/zip/2016-ISR.csv",
                 "raw/isr/public/SOURCE.md", "raw/isr/p646845/p646845.csv")) {
    dir.create(dirname(file.path(dir, path)), recursive = TRUE, showWarnings = FALSE)
    writeLines("x", file.path(dir, path))
  }
  home <- setwd(dir)
  on.exit(setwd(home), add = TRUE, after = FALSE)
  testthat::expect_identical(as.character(stop$path()$public),
                             c("raw/isr/public/2016-ISR.csv", "raw/isr/public/2019-ISR-Jan-Jun.csv"))
  testthat::expect_identical(as.character(stop$path()$p646845), "raw/isr/p646845/p646845.csv")
  testthat::expect_identical(as.character(stop_report$path()$public),
                             "raw/isr/public/2026_Ped_Stops_Reports_Feb3-Sep30.csv")
})

testthat::test_that("both time formats parse, a BOM is no part of the header, and codes get their zeros", {
  dir <- tempfile("isr-")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE))
  files <- stop_files(dir, list(
    list(public_card("10", "02-APR-2021 14:30")),
    list(public_card("11", "4/2/2021 9:05", beat = "111", unit = "11"))
  ))
  # The times are naive: formatted in polars, they do not depend on the session's time zone.
  rows <- as.data.frame(stop$build(files)$filter(pl$col("member_id")$is_not_null())$
                          filter(pl$col("stop_id")$ne("1"))$sort("stop_id", "role")$
                          with_columns(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M"))$collect())
  testthat::expect_identical(rows$dt[rows$role == "first"], c("2021-04-02 14:30", "2021-04-02 09:05"))
  testthat::expect_identical(unique(rows$beat), "0111")
  testthat::expect_identical(unique(rows$submitting_unit), "011")
  testthat::expect_identical(unique(rows$unit), "011")
  testthat::expect_identical(unique(rows$gang), "GANG ONE")
  testthat::expect_identical(unique(rows$gang_name), "LISTED GANG")
  testthat::expect_identical(unique(rows$created_by_id), "900100")
  testthat::expect_identical(unique(rows$contact_hour), 14L)
  # A time in neither format stops the build.
  bad <- stop_files(dir, list(list(public_card("12", "2021-04-02T14:30"))))
  testthat::expect_error(stop$build(bad)$collect(), "do not parse")
  # A file without the public header stops the build.
  writeLines("CONTACT_CARD_ID,CONTACT_DATE", bad$public[[1L]])
  testthat::expect_error(stop$build(bad), "does not have the 169 columns")
})

testthat::test_that("p646845 keeps its cards, gaining member IDs, and the public files add the others", {
  dir <- tempfile("isr-")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE))
  files <- stop_files(dir, list(list(
    public_card("1", "05-MAR-2021 14:30", fo = "900001", so = "900002", supv = "900009"),
    public_card("2", "06-MAR-2021 10:00", fo = "900003"),
    public_card("3", "06-MAY-2021 10:00", fo = "900004", so = "900005", race = "WHT")
  )), bom = FALSE)
  rows <- as.data.frame(stop$build(files)$sort("stop_id", "role")$collect())
  # Card 1 is p646845's, with its names, and takes the public member IDs of
  # its roles; the public second officer, without a p646845 row, adds none.
  one <- rows[rows$stop_id == "1", ]
  testthat::expect_identical(one$role, c("first", "supervisor"))
  testthat::expect_identical(one$last_name, c("ALPHA", "SIGMA"))
  testthat::expect_identical(one$member_id, c("900001", "900009"))
  testthat::expect_true(all(is.na(one$created_by_id)))
  # Cards 2 (before 2021-03-26) and 3 come from the public files, without names.
  testthat::expect_identical(rows$role[rows$stop_id == "3"], c("first", "second", "supervisor"))
  testthat::expect_true(all(is.na(rows$last_name[rows$stop_id %in% c("2", "3")])))
  testthat::expect_identical(unique(rows$civilian_race[rows$stop_id == "3"]), "WHITE")
  testthat::expect_identical(unique(rows$civilian_race[rows$stop_id == "1"]), "BLACK")
  testthat::expect_identical(names(rows)[ncol(rows)], "member_id")
  tally <- stop$tally(files)
  testthat::expect_identical(unname(tally[c("p646845: rows read", "public: cards read",
                                            "public: cards left out: held by p646845")]), c(1, 3, 1))
  testthat::expect_identical(unname(tally[grep("^public: cards kept", names(tally))]), c(1, 1))
  testthat::expect_identical(unname(tally[["public: member IDs of the cards left out whose role has no p646845 officer row"]]), 1)
})

testthat::test_that("each race code takes its label, and a code without one stops the build", {
  testthat::expect_identical(unname(stop$race_labels[c("WHI", "WHT", "BLK", "WWH")]),
                             c("WHITE", "WHITE", "BLACK", "WHITE HISPANIC"))
  dir <- tempfile("isr-")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE))
  files <- stop_files(dir, list(list(public_card("5", "06-MAY-2021 10:00", race = "ZZZ"))), bom = FALSE)
  testthat::expect_error(stop$build(files)$collect(), "race code without a label")
})

sr_row <- function(report, individual, members = c("900001", "900002", "900009"), date = "05-FEB-26",
                   hour = "13", flag = "Y", type = "OnView", beat = "111A") {
  c(REPORT_NUMBER = report, INDIVIDUAL_REPORT_NUMBER = individual, EVENTNUMBER = "2603600001",
    `STOP EVENT TYPE` = type, START_DATE = date, START_HOUR = hour, SUBMITTING_BEAT_CD = beat,
    REPORTING_MEMBER_1_ID = members[[1]], REPORTING_MEMBER_2_ID = members[[2]], APPROVED_BY_ID = members[[3]],
    PATDOWN_CONDUCTED_I = flag, SEARCH_CONDUCTED_I = "N", AGE = "30", RD_NO = "J", BEAT = "0111")
}

testthat::test_that("the Stops Report has one row per report, person and role, with its own layout", {
  dir <- tempfile("sr-")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE))
  file <- layout_csv(stop_report$columns()$public, list(
    sr_row("R1", "I1"), sr_row("R1", "I2", members = c("900001", NA, "900009")),
    sr_row("R2", NA, type = "Dispersal", beat = "0222")
  ), file.path(dir, "2026_Ped_Stops_Reports_Feb3-Sep30.csv"), bom = TRUE)
  rows <- as.data.frame(stop_report$build(list(public = file))$sort("stop_report_id", "individual_report_number",
                                                                     "role")$
                          with_columns(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M"))$collect())
  testthat::expect_identical(nrow(rows), 8L)
  key <- paste(rows$stop_report_id, rows$individual_report_number, rows$role)
  testthat::expect_identical(anyDuplicated(key), 0L)
  testthat::expect_identical(rows$role[rows$stop_report_id == "R2"], c("first", "second", "supervisor"))
  testthat::expect_true(all(is.na(rows$individual_report_number[rows$stop_report_id == "R2"])))
  testthat::expect_identical(unique(rows$dt), "2026-02-05 13:00")
  testthat::expect_identical(unique(rows$submitting_beat), c("0111A", "0222"))
  testthat::expect_identical(unique(rows$pat_down), TRUE)
  testthat::expect_identical(unique(rows$search), FALSE)
  testthat::expect_identical(unique(rows$rd), "J")
  testthat::expect_identical(unique(rows$civilian_age), 30L)
  testthat::expect_identical(spec$get("stop_report")$unique, c("stop_report_id", "individual_report_number", "role"))
  tally <- stop_report$tally(list(public = file))
  testthat::expect_identical(unname(tally[c("rows read", "reports read")]), c(3, 2))
  testthat::expect_identical(unname(tally[["rows without an individual report number (dispersal reports)"]]), 1)
  testthat::expect_identical(unname(tally[["rows without a `second` member ID, which have no row"]]), 1)
  # A flag outside Y and N, a date or hour that does not parse, or another
  # header stops the build.
  for (bad in list(sr_row("R3", "I3", flag = "X"), sr_row("R3", "I3", date = "2026-02-05"),
                   sr_row("R3", "I3", hour = "24"))) {
    layout_csv(stop_report$columns()$public, list(bad), file)
    testthat::expect_error(stop_report$build(list(public = file)), "do not parse")
  }
  writeLines("REPORT_NUMBER,START_DATE", file)
  testthat::expect_error(stop_report$build(list(public = file)), "does not have the 142 columns")
})
