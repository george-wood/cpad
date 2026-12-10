options(box.path = normalizePath(if (file.exists("proc/complaint_files.R")) "." else ".."))
box::use(
  polars[pl],
  proc/complaint_files,
  proc/officer,
  proc/uid,
  import/complaint,
  import/complaint_accused,
  import/complaint_allegation,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_true, test_that]
)

# Synthetic complaint files: every log number, accusation ID, name and star
# below is made up.

# A CSV of `rows`, each a named list of values by raw column, with the
# columns `header`. A column that a row leaves out is blank, a value with a
# comma, quote or line break is quoted, and `<FF>` in a value is the invalid
# UTF-8 byte 0xFF. `bom` prefixes the UTF-8 byte-order mark and `eol` ends
# each line.
write_csv <- function(path, header, rows, bom = FALSE, eol = "\n") {
  field <- function(x) {
    if (grepl("[\",\r\n]", x)) paste0('"', gsub('"', '""', x, fixed = TRUE), '"') else x
  }
  line <- function(values) paste(vapply(values, field, ""), collapse = ",")
  body <- vapply(rows, function(r) {
    line(vapply(header, function(h) if (is.null(r[[h]])) "" else r[[h]], ""))
  }, "")
  chunks <- strsplit(paste0(paste(c(line(header), body), collapse = eol), eol), "<FF>", fixed = TRUE)[[1L]]
  bytes <- unlist(lapply(seq_along(chunks), function(i) {
    c(if (i > 1L) as.raw(0xff), charToRaw(enc2utf8(chunks[[i]])))
  }))
  if (bom) bytes <- c(as.raw(c(0xef, 0xbb, 0xbf)), bytes)
  writeBin(bytes, path)
  path
}

# The raw columns of a file, with the columns that no importer reads.
header <- function(table, system, extra) c(names(complaint_files$columns(table, system)), extra)

# Text that only columns no importer reads hold: the narrative, the
# penalties and, from log 1000001, the CLEAR finding remark.
secret <- "SECRET TEXT"

clear_case <- function() {
  row <- function(log, date, time, ...) {
    modifyList(list(LOG_NO = log, INCIDENT_DATE = date, INCIDENT_TIME = time, COMPLAINT_DATE = "5-Jan-15",
                    CLOSED_DATE = "10-FEB-16", CITY = "CHICAGO", STATE = "IL", CATEGORY_CODE = "01A",
                    CATEGORY = "CATEGORY A", CURRENT_STATUS = "CLOSED",
                    NARRATIVE = paste(secret, "\nON TWO LINES"), DAYS_TO_CLOSURE = "400"), list(...))
  }
  list(
    # Log 1999901 has four case rows over three dates. One row has another
    # beat.
    row(" 1999901 ", "1/02/2015", "8:00 AM", BEAT_OF_INCIDENT = "1111"),
    row("1999901", "01/01/2015", "02:00 PM", BEAT_OF_INCIDENT = "1111"),
    row("1999901", "1/1/2015", "9:30 AM", BEAT_OF_INCIDENT = "1112"),
    row("1999901", "01/03/2015", "1:00 AM", BEAT_OF_INCIDENT = "1111"),
    # Log 1999902 has a time of 00:00 on its first date and a known time on
    # the next.
    row("1999902", "01/01/2015", "12:00 AM"),
    row("1999902", "01/02/2015", "10:00 AM"),
    # An early log, with an invalid byte in its city and a line break in its
    # category, and a complaint date with a two-digit year in the 1960s.
    row("999901", "6/15/2010", "11:15 PM", CITY = "CHI<FF>CAGO", CATEGORY = "LINE ONE\nLINE TWO",
        COMPLAINT_DATE = "01-MAR-67")
  )
}

clear_accused <- function(race = "WHITE") {
  row <- function(log, id, ...) {
    modifyList(list(LOG_NO = log, ACCUSATION_ID = id, RACE = "WHITE", GENDER = "M", FINDING_CD = "NS",
                    PENALTY_CODE = "R", PENALTY_DESC = secret), list(...))
  }
  list(
    # One accusation in two allegation categories.
    row("1999901", "90000001", FIRST_NAME = "alpha", LAST_NAME = " One ", APPOINTED_DATE = "1-JAN-00",
        BIRTH_YEAR = "1970", STAR_NO = "1234", ALLEGATION_CATEGORY_CD = "01A",
        ALLEGATION_CATEGORY_DESC = "CATEGORY A", FINDING_DESC = secret),
    row("1999901", "90000001", FIRST_NAME = "alpha", LAST_NAME = " One ", APPOINTED_DATE = "1-JAN-00",
        BIRTH_YEAR = "1970", STAR_NO = "1234", ALLEGATION_CATEGORY_CD = "02B",
        ALLEGATION_CATEGORY_DESC = "CATEGORY B", FINDING_DESC = secret, RACE = race),
    # An unnamed officer in a log that the case file lacks.
    row("1999903", "90000002", ALLEGATION_CATEGORY_CD = "01A", ALLEGATION_CATEGORY_DESC = "CATEGORY A"),
    # An early log, whose finding description is a stage label.
    row("999901", "90000003", FIRST_NAME = "BRAVO", LAST_NAME = "TWO", APPOINTED_DATE = "15-Jun-45",
        ALLEGATION_CATEGORY_CD = "03C", ALLEGATION_CATEGORY_DESC = "CATEGORY C",
        FINDING_DESC = "STAGE LABEL")
  )
}

cms_case <- function() {
  row <- function(log, time) {
    list(LOG_NO = log, INCIDENT_DATE = "3/01/2020", INCIDENT_TIME = time, COMPLAINT_DATE = "03/02/2020",
         CLOSED_DATE = "NULL", CITY = "CHICAGO", STATE = "IL", EEOC_NO = "NULL", CURRENT_STATUS = "OPEN",
         APPOINTED_DATE = "1/1/1900", NARRATIVE = secret)
  }
  list(row("2099-0000001", "12:00 AM"), row("2099-0000002", "NULL"))
}

cms_accused <- function() {
  row <- function(...) {
    modifyList(list(LOG_NO = "2099-0000001", MIDDLE_INITIAL = "NULL", BIRTH_YEAR = "NULL",
                    STAR_NO = "NULL", RACE = "WHITE", GENDER = "M", FINAL_FINDING = "NS",
                    APPOINTED_DATE = "1/1/1900"), list(...))
  }
  list(
    # One officer in two allegation categories, with two recommended
    # findings in the first.
    row(FIRST_NAME = "ALPHA", LAST_NAME = "ONE", BIRTH_YEAR = "1970", STAR_NO = "1234",
        ALLEGATION_CATEGORY_CODE = "C1", ALLEGATION_CATEGORY = "ONE", RECOMMENDED_FINDING = "NS"),
    row(FIRST_NAME = "ALPHA", LAST_NAME = "ONE", BIRTH_YEAR = "1970", STAR_NO = "1234",
        ALLEGATION_CATEGORY_CODE = "C1", ALLEGATION_CATEGORY = "ONE", RECOMMENDED_FINDING = "SU"),
    row(FIRST_NAME = "ALPHA", LAST_NAME = "ONE", BIRTH_YEAR = "1970", STAR_NO = "1234",
        ALLEGATION_CATEGORY_CODE = "C2", ALLEGATION_CATEGORY = "TWO", RECOMMENDED_FINDING = "NS"),
    # A placeholder name.
    row(FIRST_NAME = "Unknown", LAST_NAME = "OFFICER", ALLEGATION_CATEGORY_CODE = "C1",
        ALLEGATION_CATEGORY = "ONE"),
    row(LOG_NO = "2099-0000002", FIRST_NAME = "CHARLIE", LAST_NAME = "THREE",
        ALLEGATION_CATEGORY_CODE = "C1", ALLEGATION_CATEGORY = "ONE")
  )
}

# The four files under a new directory, as an importer's `path()`. CMS files
# start with a byte-order mark and end lines with CR LF.
files <- function(accused = clear_accused()) {
  dir <- tempfile("complaint-")
  dir.create(dir)
  write <- function(name, rows, table, system, extra, ...) {
    write_csv(file.path(dir, name), header(table, system, extra), rows, ...)
  }
  list(
    clear_case = write("clear_case_info.csv", clear_case(), "case", "clear",
                       c("NARRATIVE", "DAYS_TO_CLOSURE")),
    clear_accused = write("clear_accused.csv", accused, "accused", "clear",
                          c("PENALTY_CODE", "PENALTY_DESC"), eol = "\r\n"),
    cms_case = write("cms_case_info.csv", cms_case(), "case", "cms", c("APPOINTED_DATE", "NARRATIVE"),
                     bom = TRUE, eol = "\r\n"),
    cms_accused = write("cms_accused.csv", cms_accused(), "accused", "cms", "APPOINTED_DATE",
                        bom = TRUE, eol = "\r\n")
  )
}

# An importer's rows, sorted, as a data frame, with `dt` as text.
built <- function(mod, ...) {
  frame <- mod$build(...)$collect()
  if ("dt" %in% names(frame)) frame <- frame$with_columns(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M"))
  as.data.frame(frame$sort(pl$all(), nulls_last = TRUE))
}

test_that("the case files give a row per case row and a stub per log only the accused files name", {
  got <- built(complaint, files())
  expect_equal(nrow(got), 10L)
  # The CMS year prefix stays, and LOG_NO is trimmed text.
  expect_identical(sort(unique(got$complaint_id)),
                   c("1999901", "1999902", "1999903", "2099-0000001", "2099-0000002", "999901"))
  expect_identical(table(got$system)[["cms"]], 2L)
  stub <- got[got$complaint_id == "1999903", ]
  expect_identical(nrow(stub), 1L)
  expect_false(stub$in_case_file)
  expect_true(all(got$in_case_file[got$complaint_id != "1999903"]))
  outside <- setdiff(names(got), c("complaint_id", "system", "in_case_file"))
  expect_true(all(vapply(stub[outside], is.na, logical(1))))

  early <- got[got$complaint_id == "999901", ]
  expect_identical(early$city, "CHI�CAGO")
  expect_identical(early$category, "LINE ONE\nLINE TWO")
  expect_equal(early$complaint_date, as.Date("1967-03-01"))
  first <- got[got$complaint_id == "1999901", ]
  expect_equal(unique(first$complaint_date), as.Date("2015-01-05"))
  expect_equal(unique(first$closed_date), as.Date("2016-02-10"))
  expect_identical(sort(unique(first$beat)), c("1111", "1112"))
  # The CMS null token is null, and the byte-order mark leaves LOG_NO named.
  cms <- got[got$system == "cms", ]
  expect_true(all(is.na(cms$eeoc_no) & is.na(cms$closed_date)))
  expect_equal(cms$complaint_date, as.Date(c("2020-03-02", "2020-03-02")))
})

test_that("a log's incident dates span its case rows, and its time is the earliest on its first date", {
  got <- built(complaint, files())
  log <- function(id) unique(got[got$complaint_id == id, c("incident_start", "incident_end", "dt", "midnight")])
  first <- log("1999901")
  expect_identical(nrow(first), 1L)
  expect_equal(first$incident_start, as.Date("2015-01-01"))
  expect_equal(first$incident_end, as.Date("2015-01-03"))
  expect_identical(first$dt, "2015-01-01 09:30")
  expect_false(first$midnight)
  # CLEAR: a time of 00:00 is unknown, and a known time on a later date does
  # not stand in for it.
  midnight <- log("1999902")
  expect_equal(midnight$incident_start, as.Date("2015-01-01"))
  expect_equal(midnight$incident_end, as.Date("2015-01-02"))
  expect_true(is.na(midnight$dt))
  expect_true(midnight$midnight)
  # CMS: a time of 00:00 stays, and a null time is unknown.
  cms <- log("2099-0000001")
  expect_identical(cms$dt, "2020-03-01 00:00")
  expect_false(cms$midnight)
  untimed <- log("2099-0000002")
  expect_true(is.na(untimed$dt))
  expect_false(untimed$midnight)
})

test_that("the accused files give one row per accused officer with a fixed accused_id", {
  got <- built(complaint_accused, files())
  expect_equal(nrow(got), 6L)
  expect_identical(table(got$system)[["clear"]], 3L)
  expect_identical(sort(got$accusation_id[got$system == "clear"]), c("90000001", "90000002", "90000003"))
  # CLEAR: the system, log and accusation ID. CMS: the system, log, names,
  # birth year and star, after the placeholder name is null.
  expect_identical(got$accused_id[got$accusation_id %in% "90000001"], "5396422e2fd2bbce96eb58dd")
  alpha <- got[got$system == "cms" & got$first_name %in% "ALPHA", ]
  expect_identical(alpha$accused_id, "70c6a26a81f6404859d6c5db")
  placeholder <- got[got$name_placeholder %in% TRUE, ]
  expect_identical(placeholder$accused_id, "c9e7c9473f9a4076ccb732e9")
  expect_true(is.na(placeholder$first_name) && is.na(placeholder$last_name))
  expect_identical(sum(got$name_placeholder), 1L)
  expect_identical(anyDuplicated(got$accused_id), 0L)

  # Names and birth year are normalized as the UID join compares them.
  one <- got[got$accusation_id %in% "90000001", ]
  expect_identical(c(one$first_name, one$last_name, one$star), c("ALPHA", "ONE", "1234"))
  expect_identical(one$yob, 1970L)
  expect_equal(one$appointed, as.Date("2000-01-01"))
  expect_equal(got$appointed[got$accusation_id %in% "90000003"], as.Date("1945-06-15"))
  # The finding description is a stage label before log 1000001 only.
  expect_identical(got$finding_stage[got$accusation_id %in% "90000003"], "STAGE LABEL")
  expect_true(all(is.na(got$finding_stage[!got$accusation_id %in% "90000003"])))
  # The incident dates of the complaint, none for a log without case rows.
  expect_identical(one$dt, "2015-01-01 09:30")
  stub <- got[got$accusation_id %in% "90000002", ]
  expect_true(is.na(stub$incident_start) && is.na(stub$dt) && is.na(stub$midnight))
  expect_true(is.na(got$dt[got$first_name %in% "CHARLIE"]))
})

test_that("a CLEAR accusation ID with two sets of officer fields stops the build", {
  expect_error(complaint_accused$build(files(clear_accused(race = "BLACK"))),
               "4 CLEAR rows remain for 3 accusation IDs", fixed = TRUE)
})

test_that("the allegations give a row per accused officer, category and recommended finding", {
  got <- built(complaint_allegation, files())
  accused <- built(complaint_accused, files())
  # The raw stage makes the two recommended findings of one category one row.
  expect_equal(nrow(got), 9L)
  expect_true(all(got$accused_id %in% accused$accused_id))
  expect_true(all(accused$accused_id %in% got$accused_id))
  alpha <- got[got$accused_id == "70c6a26a81f6404859d6c5db", ]
  expect_identical(alpha$category_code, c("C1", "C1", "C2"))
  expect_identical(alpha$recommended_finding, c("NS", "SU", "NS"))
  expect_identical(sort(got$category_code[got$accused_id == "5396422e2fd2bbce96eb58dd"]), c("01A", "02B"))
})

test_that("no importer output holds the narrative, the penalties or a finding remark", {
  paths <- files()
  for (mod in list(complaint, complaint_accused, complaint_allegation)) {
    got <- built(mod, paths)
    text <- unlist(lapply(got, function(x) if (is.character(x)) x), use.names = FALSE)
    expect_false(any(grepl(secret, text, fixed = TRUE)))
    expect_false(any(c("narrative", "penalty", "days_to_closure") %in% tolower(names(got))))
  }
})

# Lookup aliases written directly, with the columns the UID join reads.
write_lookup <- function(path) {
  rows <- data.frame(
    first_name = c("ALPHA", "BRAVO"), middle_initial = c("Q", NA), last_name = c("ONE", "TWO"),
    appointed = as.Date(c("2000-01-01", "2001-01-01")), yob = c(1970L, NA), uid = id16(1:2),
    uid_status = "resolved", uid_reason = "officer_profile"
  )
  pl$DataFrame(!!!as.list(rows))$with_columns(pl$col("middle_initial")$cast(pl$String))$write_parquet(path)
  path
}

# Accused rows of both systems: system, first and last name, middle
# initial, appointment date, birth year and star, on 2015-03-01.
write_rows <- function(path, rows) {
  frame <- do.call(rbind, lapply(rows, function(r) {
    data.frame(system = r[[1]], first_name = r[[2]], middle_initial = r[[3]], last_name = r[[4]],
               appointed = as.Date(r[[5]]), yob = as.integer(r[[6]]), star = r[[7]])
  }))
  frame$row <- seq_len(nrow(frame))
  pl$DataFrame(!!!as.list(frame))$with_columns(
    pl$col(c("system", "middle_initial", "star"))$cast(pl$String),
    pl$lit(as.Date("2015-03-01"))$alias("incident_start"),
    pl$lit(as.Date("2015-03-01"))$alias("incident_end")
  )$write_parquet(path)
  path
}

on <- list(clear = c("first_name", "middle_initial", "last_name", "appointed", "yob"),
           cms = c("first_name", "middle_initial", "last_name", "yob"))

test_that("each system's rows join on its own key, and a CMS row never by name alone", {
  dir <- tempfile("complaint-uid-")
  dir.create(dir)
  lookup <- write_lookup(file.path(dir, "officer.parquet"))
  rows <- write_rows(file.path(dir, "accused.parquet"), list(
    list("clear", "ALPHA", "Q", "ONE", "2000-01-01", 1970, NA),
    list("cms", "ALPHA", "Q", "ONE", NA, 1970, "800"),
    list("clear", "ALPHA", "Q", "ONE", "1999-01-01", 1970, NA),
    list("cms", "BRAVO", NA, "TWO", NA, NA, "700"),
    list("clear", "BRAVO", NA, "TWO", "2001-01-01", NA, "700")
  ))
  joined <- function(...) {
    as.data.frame(uid$join(rows, on, officer_path = lookup, partition = "system", ...)$sort("row")$collect())
  }
  got <- joined()
  # The CMS key leaves out the appointment date, and CLEAR's needs it.
  expect_identical(got$uid, c(id16(1), id16(1), NA, NA, id16(2)))
  expect_identical(got$uid_reason, c("officer_profile", "officer_profile", "no_officer_candidate",
                                     "incomplete_officer_key", "officer_profile"))
  expect_identical(got$system, c("clear", "cms", "clear", "cms", "clear"))
  # A CMS row without a birth year resolves only by its star and date.
  history <- file.path(dir, "badge.parquet")
  badge_rows(list(list("700", id16(2), "2015-01-01", "2015-12-31"),
                  list("800", id16(1), "2015-01-01", "2015-12-31")))$write_parquet(history)
  badged <- joined(badge_path = history, badge_dates = c("incident_start", "incident_end"))
  expect_identical(badged$uid[4], id16(2))
  expect_identical(badged$uid_reason[4], "badge_date")
  outcomes <- as.data.frame(uid$badge_outcomes(rows, on, c("incident_start", "incident_end"), history,
                                               lookup, partition = "system")$sort("row")$collect())
  # The rule's outcomes beside each row's own name-key result.
  expect_identical(outcomes$row, c(2L, 4L, 5L))
  expect_identical(outcomes$uid_status, c("resolved", "unmatched", "resolved"))
  expect_identical(outcomes$.badge_uid, id16(c(1, 2, 2)))
})

test_that("a CMS row keeps its own reason when the accused officers feed the lookup with complete aliases", {
  dir <- tempfile("complaint-uid-")
  dir.create(dir)
  key <- file.path(dir, "uid.key")
  writeLines(strrep("c", 64), key)
  # A CLEAR officer with a complete alias, the same officer without an
  # appointment date in CLEAR, and the officer in CMS, which releases no
  # appointment date.
  rows <- write_rows(file.path(dir, "accused.parquet"), list(
    list("clear", "ALPHA", "Q", "ONE", "2000-01-01", 1970, NA),
    list("clear", "ALPHA", "Q", "ONE", NA, 1970, NA),
    list("cms", "ALPHA", "Q", "ONE", NA, 1970, "800")
  ))
  joined <- function(complete) {
    lookup <- file.path(dir, "officer.parquet")
    officer$generate_key(c(complaint_accused = rows), uid_key_path = key, complete = complete)$collect()$
      write_parquet(lookup)
    list(lookup = as.data.frame(pl$read_parquet(lookup)),
         rows = as.data.frame(uid$join(rows, on, officer_path = lookup, partition = "system")$sort("row")$collect()))
  }
  got <- joined("complaint_accused")
  # The lookup has the complete alias and the one it derives without a
  # middle initial, and no alias without an appointment date.
  expect_equal(nrow(got$lookup), 2L)
  expect_false(anyNA(got$lookup$appointed))
  expect_identical(got$rows$uid[c(1L, 3L)], rep(unique(got$lookup$uid), 2))
  expect_identical(got$rows$uid_reason, c("officer_profile", "incomplete_officer_key", "officer_profile"))
  # Read with every alias, the unresolved alias would join the CMS row beside
  # the resolved one and make its reason `officer_aliases`.
  every <- joined(character())
  expect_equal(nrow(every$lookup), 3L)
  expect_identical(every$rows$uid, got$rows$uid)
  expect_identical(every$rows$uid_reason[3L], "officer_aliases")
})

test_that("a system without a key stops the UID join, naming it", {
  dir <- tempfile("complaint-uid-")
  dir.create(dir)
  lookup <- write_lookup(file.path(dir, "officer.parquet"))
  for (system in c("other", NA)) {
    rows <- write_rows(file.path(dir, "accused.parquet"), list(
      list("clear", "ALPHA", "Q", "ONE", "2000-01-01", 1970, NA),
      list(system, "ALPHA", "Q", "ONE", NA, 1970, NA)
    ))
    name <- if (is.na(system)) "null" else "`other`"
    expect_error(uid$join(rows, on, officer_path = lookup, partition = "system"),
                 paste("The UID join has no key for the system value", name), fixed = TRUE)
  }
})
