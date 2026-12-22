options(box.path = normalizePath(if (file.exists("proc/complaint_files.R")) "." else ".."))
box::use(
  polars[pl],
  proc/complaint_files,
  proc/integrity,
  proc/officer,
  proc/spec,
  proc/uid,
  import/complaint,
  import/complaint_accused,
  import/complaint_allegation,
  import/complaint_force,
  import/complaint_penalty,
  import/force,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_true, test_that]
)

# Synthetic complaint and force files: every log number, accusation ID, name,
# star and report, CB and RD number below is made up.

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

# Text that only columns no importer reads hold: the narrative and, from log
# 1000001, the CLEAR finding and penalty remarks.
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
    # beat. Two rows list one tactical response report, which the force file
    # also pairs with the log, and one row a report that the force file
    # lacks.
    row(" 1999901 ", "1/02/2015", "8:00 AM", BEAT_OF_INCIDENT = "1111", TRR_NO = "900001",
        CB_NO = "80000001", RD_NO = "ZZ700001"),
    row("1999901", "01/01/2015", "02:00 PM", BEAT_OF_INCIDENT = "1111", TRR_NO = "900001",
        CB_NO = "80000001", RD_NO = "ZZ700001"),
    row("1999901", "1/1/2015", "9:30 AM", BEAT_OF_INCIDENT = "1112", TRR_NO = "900005", CB_NO = "0",
        RD_NO = "ZZ700005"),
    row("1999901", "01/03/2015", "1:00 AM", BEAT_OF_INCIDENT = "1111"),
    # Log 1999902 has a time of 00:00 on its first date and a known time on
    # the next. It lists a report whose CB and RD numbers the force file
    # gives otherwise.
    row("1999902", "01/01/2015", "12:00 AM", TRR_NO = "900004", CB_NO = "80000009", RD_NO = "ZZ700009"),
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
                    PENALTY_CD = "REPRIMAND", PENALTY_DESC = secret), list(...))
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
    # An early log, whose finding and penalty descriptions are stage labels.
    row("999901", "90000003", FIRST_NAME = "BRAVO", LAST_NAME = "TWO", APPOINTED_DATE = "15-Jun-45",
        ALLEGATION_CATEGORY_CD = "03C", ALLEGATION_CATEGORY_DESC = "CATEGORY C",
        FINDING_DESC = "STAGE LABEL", PENALTY_DESC = "FINAL")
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

# Use-of-force reports in two releases, with the report columns of
# `import/force.R`. Report 900001 names CLEAR log 1999901, which lists it too,
# report 900002 CMS log 2099-0000001, report 900006 log 1999903, which only
# the accused file names, report 900007 log 1999911, which only a file of the
# people of a complaint names, report 900008 log 1999912, which these files
# list only on rows with nothing but the log number, and report 900003 a log
# that is no complaint.
# Report 900004, which CLEAR log 1999902 lists, names no complaint, and its
# rows of the two releases give two CB numbers.
force_reports <- function() {
  row <- function(id, ...) {
    modifyList(list(TRR_REPORT_ID = id, DATETIME = "2015-Jan-01 1000", POLAST = "ONE", POFIRST = "ALPHA",
                    RD_NO = sub("^9", "ZZ7", id), SUBJECT_CB_NO = sub("^9", "8000", id)), list(...))
  }
  list(
    p046360 = list(
      row("900001", CR_NO_OBTAINED = "1999901", SUBJECT_CB_NO = "80000001", RD_NO = "ZZ700001"),
      row("900002", CR_NO_OBTAINED = "2099-0000001", SUBJECT_CB_NO = "0", RD_NO = NULL),
      row("900003", CR_NO_OBTAINED = "1999999"),
      row("900006", CR_NO_OBTAINED = "1999903"),
      row("900007", CR_NO_OBTAINED = "1999911"),
      row("900008", CR_NO_OBTAINED = "1999912"),
      row("900004", SUBJECT_CB_NO = "80000004", RD_NO = "ZZ700004")
    ),
    p456008 = list(
      row("900001", CR_NO_OBTAINED = "1999901", SUBJECT_CB_NO = "80000001", RD_NO = "ZZ700001",
          POLAST = "TWO"),
      row("900004", SUBJECT_CB_NO = "80000044", RD_NO = "ZZ700004", POLAST = "TWO")
    )
  )
}

# Rows of the files of the people of a complaint, by system and table. Each
# lists every case log of its system with nothing but its log number, as the
# released files do. The CLEAR witness file also lists log 1999903, which the
# accused file names, with a witness. Four logs only these files name: CLEAR
# log 1999911, with a complainant and a subject, CMS log 2099-0000004, with a
# witness and a row with
# nothing but the log number in the subject file, and CLEAR log 1999912 and
# CMS log 2099-0000003, only on rows with nothing but the log number.
people <- function() {
  logs <- list(clear = c("1999901", "1999902", "999901"), cms = c("2099-0000001", "2099-0000002"))
  rows <- lapply(stats::setNames(nm = complaint_files$systems), function(system) {
    lapply(stats::setNames(nm = complaint_files$listed), function(table) {
      lapply(logs[[system]], function(log) list(LOG_NO = log))
    })
  })
  rows$clear$witness <- c(rows$clear$witness, list(list(LOG_NO = "1999903", GENDER = "MALE")))
  rows$clear$complainant <- c(rows$clear$complainant, list(list(LOG_NO = "1999911", RACE = "WHITE")))
  rows$clear$civilian_witness <- c(rows$clear$civilian_witness, list(list(LOG_NO = "1999912")))
  rows$clear$subject <- c(rows$clear$subject,
                          list(list(LOG_NO = "1999912"), list(LOG_NO = "1999911", GENDER = "FEMALE")))
  rows$cms$investigator <- c(rows$cms$investigator, list(list(LOG_NO = "2099-0000003")))
  rows$cms$witness <- c(rows$cms$witness, list(list(LOG_NO = "2099-0000004", GENDER = "M")))
  rows$cms$subject <- c(rows$cms$subject, list(list(LOG_NO = "2099-0000004")))
  rows
}

# The complaint files under a new directory, and with `reports`, rows named by
# release, the force report file of each release, as an importer's `path()`.
# The files of the people of a complaint hold `listed`, rows by system and
# table. CMS files start with a byte-order mark and end lines with CR LF.
files <- function(accused = clear_accused(), cms = cms_accused(), reports = NULL, listed = people()) {
  dir <- tempfile("complaint-")
  dir.create(dir)
  write <- function(name, rows, table, system, extra, ...) {
    write_csv(file.path(dir, name), header(table, system, extra), rows, ...)
  }
  out <- list(
    clear_case = write("clear_case_info.csv", clear_case(), "case", "clear",
                       c("NARRATIVE", "DAYS_TO_CLOSURE", "TRR_NO", "CB_NO", "RD_NO")),
    clear_accused = write("clear_accused.csv", accused, "accused", "clear", character(), eol = "\r\n"),
    cms_case = write("cms_case_info.csv", cms_case(), "case", "cms", c("APPOINTED_DATE", "NARRATIVE"),
                     bom = TRUE, eol = "\r\n"),
    cms_accused = write("cms_accused.csv", cms, "accused", "cms", "APPOINTED_DATE",
                        bom = TRUE, eol = "\r\n")
  )
  for (system in complaint_files$systems) {
    for (table in complaint_files$listed) {
      stem <- if (identical(table, "witness")) "cpd_witness" else table
      cms_file <- identical(system, "cms")
      out[[paste0(system, "_", table)]] <- write(sprintf("%s_%s.csv", system, stem), listed[[system]][[table]],
                                                 table, system, character(), bom = cms_file,
                                                 eol = if (cms_file) "\r\n" else "\n")
    }
  }
  if (is.null(reports)) return(out)
  columns <- names(force$columns()$report)
  c(out, list(report = vapply(names(reports), function(release) {
    write_csv(file.path(dir, paste0(release, "_0.csv")), columns, reports[[release]])
  }, character(1), USE.NAMES = FALSE)))
}

# An importer's rows, sorted, as a data frame, with `dt` as text.
built <- function(mod, ...) {
  frame <- mod$build(...)$collect()
  if ("dt" %in% names(frame)) frame <- frame$with_columns(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M"))
  as.data.frame(frame$sort(pl$all(), nulls_last = TRUE))
}

test_that("the case files give a row per case row and a stub per log only the other files name", {
  got <- built(complaint, files())
  expect_equal(nrow(got), 12L)
  # The CMS year prefix stays, and LOG_NO is trimmed text.
  expect_identical(sort(unique(got$complaint_id)),
                   c("1999901", "1999902", "1999903", "1999911", "2099-0000001", "2099-0000002", "2099-0000004",
                     "999901"))
  expect_identical(table(got$system)[["cms"]], 3L)
  # A stub for the log of the accused file, named by a witness file too, and
  # for the logs with a row of the people files that records someone, beside
  # a row with nothing but the log number or not. A log that these files list
  # only on rows with nothing but the log number has none.
  stubs <- c("1999903", "1999911", "2099-0000004")
  expect_false(any(c("1999912", "2099-0000003") %in% got$complaint_id))
  stub <- got[got$complaint_id %in% stubs, ]
  expect_identical(nrow(stub), 3L)
  expect_identical(stub$system[order(stub$complaint_id)], c("clear", "clear", "cms"))
  expect_false(any(stub$in_case_file))
  expect_true(all(got$in_case_file[!got$complaint_id %in% stubs]))
  outside <- setdiff(names(got), c("complaint_id", "system", "in_case_file"))
  expect_true(all(vapply(stub[outside], function(x) all(is.na(x)), logical(1))))
  # Without the people files' logs, only the accused file's log has a stub.
  bare <- lapply(people(), function(system) lapply(system, function(rows) rows[1]))
  accused_only <- built(complaint, files(listed = bare))
  expect_identical(accused_only$complaint_id[!accused_only$in_case_file], "1999903")
  # The importer counts the stubs and the logs that have none, by system.
  expect_true(spec$get("complaint")$tally)
  expect_equal(complaint$tally(files()), c(
    `clear: logs without a case row: a row, named by the accused file` = 1,
    `clear: logs without a case row: a row, named only by the people files` = 1,
    `clear: logs without a case row: no row, only rows with nothing but the log number` = 1,
    `cms: logs without a case row: a row, named by the accused file` = 0,
    `cms: logs without a case row: a row, named only by the people files` = 1,
    `cms: logs without a case row: no row, only rows with nothing but the log number` = 1
  ))

  early <- got[got$complaint_id == "999901", ]
  expect_identical(early$city, "CHI�CAGO")
  expect_identical(early$category, "LINE ONE\nLINE TWO")
  expect_equal(early$complaint_date, as.Date("1967-03-01"))
  first <- got[got$complaint_id == "1999901", ]
  expect_equal(unique(first$complaint_date), as.Date("2015-01-05"))
  expect_equal(unique(first$closed_date), as.Date("2016-02-10"))
  expect_identical(sort(unique(first$beat)), c("1111", "1112"))
  # The CMS null token is null, and the byte-order mark leaves LOG_NO named.
  cms <- got[got$system == "cms" & got$in_case_file, ]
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

test_that("the CMS final finding is per allegation category, and null for CLEAR", {
  cms <- lapply(cms_accused(), function(r) {
    if (identical(r$ALLEGATION_CATEGORY_CODE, "C2")) modifyList(r, list(FINAL_FINDING = "EX")) else r
  })
  got <- built(complaint_allegation, files(cms = cms))
  expect_identical(names(got)[6:7], c("recommended_finding", "finding"))
  expect_equal(nrow(got), 9L)
  alpha <- got[got$accused_id == "70c6a26a81f6404859d6c5db", ]
  expect_identical(alpha$category_code, c("C1", "C1", "C2"))
  expect_identical(alpha$finding, c("NS", "NS", "EX"))
  expect_true(all(is.na(got$finding[got$system == "clear"])))
  expect_true(all(got$finding[got$system == "cms"] %in% c("NS", "EX")))
})

# CLEAR accused rows of the penalty tests, one accusation each unless `id`
# repeats, with the penalty fields given.
clear_penalties <- function(...) {
  lapply(list(...), function(r) {
    modifyList(list(RACE = "WHITE", GENDER = "M", FINDING_CD = "SU", ALLEGATION_CATEGORY_CD = "01A",
                    ALLEGATION_CATEGORY_DESC = "CATEGORY A"), r)
  })
}

# The penalty rows of `accused`, in CLEAR, by accusation ID.
clear_penalty_rows <- function(accused) {
  paths <- files(accused)
  got <- built(complaint_penalty, paths)
  ids <- built(complaint_accused, paths)[c("accused_id", "accusation_id")]
  got <- merge(ids, got[got$system == "clear", ], by = "accused_id")
  got[order(got$accusation_id, got$stage), setdiff(names(got), "accused_id")]
}

test_that("a CLEAR penalty description gives the stage and status before log 1000001, and nothing after", {
  got <- clear_penalty_rows(clear_penalties(
    # The stage alone, and the stage with a status, in two categories.
    list(LOG_NO = "999902", ACCUSATION_ID = "90000011", PENALTY_CD = "SUSPENSION", NO_OF_DAYS = "5",
         PENALTY_DESC = "INITIAL"),
    list(LOG_NO = "999902", ACCUSATION_ID = "90000011", ALLEGATION_CATEGORY_CD = "02B",
         PENALTY_CD = "SUSPENSION", NO_OF_DAYS = "45", PENALTY_DESC = "FINAL- SUSPENDED OVER 30 DAYS"),
    # A record of no penalty, a null description with a penalty, and a
    # stage with a dash and no status.
    list(LOG_NO = "999903", ACCUSATION_ID = "90000012", PENALTY_DESC = "FINAL- No Penalty"),
    list(LOG_NO = "999904", ACCUSATION_ID = "90000013", PENALTY_CD = "REPRIMAND"),
    list(LOG_NO = "999909", ACCUSATION_ID = "90000019", PENALTY_CD = "REPRIMAND", PENALTY_DESC = "INITIAL- "),
    # No penalty field, and the stage alone: no record.
    list(LOG_NO = "999905", ACCUSATION_ID = "90000014"),
    list(LOG_NO = "999906", ACCUSATION_ID = "90000015", PENALTY_DESC = "FINAL"),
    # From log 1000001 the description is a remark, even one that looks
    # like a label, and a remark alone is no record.
    list(LOG_NO = "1999904", ACCUSATION_ID = "90000016", PENALTY_CD = "SUSPENSION", NO_OF_DAYS = "10",
         PENALTY_DESC = secret),
    list(LOG_NO = "1999905", ACCUSATION_ID = "90000017", PENALTY_DESC = secret),
    list(LOG_NO = "1999906", ACCUSATION_ID = "90000018", PENALTY_CD = "VIOLATION NOTED",
         PENALTY_DESC = "FINAL- No Penalty")
  ))
  rownames(got) <- NULL
  expect_identical(got$accusation_id, c("90000011", "90000011", "90000012", "90000013", "90000016",
                                        "90000018", "90000019"))
  expect_identical(got$stage, c("final", "initial", "final", NA, NA, NA, "initial"))
  expect_identical(got$penalty, c("SUSPENSION", "SUSPENSION", NA, "REPRIMAND", "SUSPENSION",
                                  "VIOLATION NOTED", "REPRIMAND"))
  expect_identical(got$days, c(45L, 5L, NA, NA, 10L, NA, NA))
  expect_identical(got$status, c("SUSPENDED OVER 30 DAYS", NA, "NO PENALTY", NA, NA, NA, NA))
  expect_true(all(is.na(got$code)))
  expect_identical(got$complaint_id, c("999902", "999902", "999903", "999904", "1999904", "1999906",
                                       "999909"))
})

test_that("a CLEAR penalty description that is no stage label stops the build before log 1000001 only", {
  label <- function(log) {
    clear_penalties(list(LOG_NO = log, ACCUSATION_ID = "90000021", PENALTY_CD = "REPRIMAND",
                         PENALTY_DESC = "PENDING"))
  }
  expect_error(complaint_penalty$build(files(label("999907"))),
               "1 CLEAR rows of logs before 1000001 have a PENALTY_DESC", fixed = TRUE)
  expect_identical(built(complaint_penalty, files(label("1999907")))$penalty, "REPRIMAND")
})

test_that("the CLEAR days are whole numbers, and any other value stops the build", {
  days <- function(value) {
    clear_penalties(list(LOG_NO = "1999908", ACCUSATION_ID = "90000022", PENALTY_CD = "SUSPENSION",
                         NO_OF_DAYS = value))
  }
  got <- complaint_penalty$build(files(days("999")))$collect()
  expect_identical(format(got$schema$days), format(pl$Int32))
  expect_identical(as.data.frame(got)$days, 999L)
  for (value in c("2.5", "-3", "TEN")) {
    expect_error(complaint_penalty$build(files(days(value))),
                 "1 CLEAR rows have a NO_OF_DAYS that is not a whole number.", fixed = TRUE)
  }
})

# The released CMS penalty of each code: the code, a dash and a label.
cms_labels <- c("000" = "VIOLATION NOTED", "100" = "REPRIMAND", "200" = "SUSPENDED OVER 30 DAYS",
                "400" = "SEPARATION", "600" = "NO ACTION TAKEN / NOT SUSTAINED / EXONERATED / UNFOUNDED")
cms_penalty <- function(code) {
  label <- if (code %in% names(cms_labels)) cms_labels[[code]] else paste(as.integer(code), "DAY SUSPENSION")
  paste(code, "-", label)
}

# CMS accused rows of one officer of log 2099-0000001, one allegation
# category per penalty, with recommended penalties `recommended` and final
# penalties `final`.
cms_penalties <- function(recommended, final = rep(NA, length(recommended))) {
  Map(function(r, f, i) {
    row <- list(LOG_NO = "2099-0000001", FIRST_NAME = "DELTA", LAST_NAME = "FOUR", MIDDLE_INITIAL = "NULL",
                BIRTH_YEAR = "1980", STAR_NO = "98765", RACE = "WHITE", GENDER = "M",
                ALLEGATION_CATEGORY_CODE = sprintf("P%02d", i), ALLEGATION_CATEGORY = "PENALTY",
                RECOMMENDED_PENALTY = r)
    if (!is.na(f)) row$FINAL_PENALTY <- f
    row
  }, recommended, final, seq_along(recommended))
}

test_that("each CMS penalty code gives its penalty, days and status, and both spellings of 600 one record", {
  days <- c(1L, 2L, 3L, 5L, 7L, 10L, 15L, 20L, 25L, 30L)
  map <- data.frame(
    code = c("000", sprintf("%03d", days), "100", "200", "400", "600"),
    penalty = c("VIOLATION NOTED", rep("SUSPENSION", 10), "REPRIMAND", "SUSPENSION", "SEPARATION", NA),
    days = c(NA, days, NA, NA, NA, NA),
    status = c(rep(NA, 12), "SUSPENDED OVER 30 DAYS", NA,
               "NO ACTION TAKEN / NOT SUSTAINED / EXONERATED / UNFOUNDED")
  )
  expect_identical(complaint_files$cms_penalties, map)
  values <- c(vapply(map$code, cms_penalty, ""),
              "600 - NO ACTION TAKEN/NOT SUSTAINED/EXONERATED/UNFOUNDED")
  final <- c(rep(NA, nrow(map)), "100 - REPRIMAND")
  got <- built(complaint_penalty, files(cms = c(cms_accused(), cms_penalties(values, final))))
  got <- got[got$system == "cms", ]
  expect_identical(unique(got$complaint_id), "2099-0000001")
  expect_identical(length(unique(got$accused_id)), 1L)
  recommended <- got[got$stage == "recommended", ]
  recommended <- recommended[order(recommended$code), c("code", "penalty", "days", "status")]
  rownames(recommended) <- NULL
  expect_identical(recommended, map[c("code", "penalty", "days", "status")])
  final <- got[got$stage == "final", ]
  expect_identical(c(final$code, final$penalty), c("100", "REPRIMAND"))
  expect_identical(nrow(got), nrow(map) + 1L)
})

test_that("a CMS penalty with an unknown code or without the code form stops the build", {
  unknown <- cms_penalties(c("100 - REPRIMAND", "999 - NEW", "998 - NEW"))
  expect_error(complaint_penalty$build(files(cms = unknown)),
               "CMS penalty codes not in `complaint_files$cms_penalties`: 998, 999.", fixed = TRUE)
  for (value in c("REPRIMAND", "10 - REPRIMAND", "100 REPRIMAND")) {
    expect_error(complaint_penalty$build(files(cms = cms_penalties(value))),
                 "1 CMS penalties do not have the form `NNN - LABEL`.", fixed = TRUE)
  }
})

test_that("a CLEAR status is upper case without leading asterisks, and a CMS status stays as it is", {
  got <- clear_penalty_rows(clear_penalties(
    # Mixed case, leading asterisks, and asterisks followed by a space.
    list(LOG_NO = "999911", ACCUSATION_ID = "90000031", PENALTY_DESC = "FINAL- No Penalty"),
    list(LOG_NO = "999912", ACCUSATION_ID = "90000032", PENALTY_DESC = "FINAL- **Penalty Not Served"),
    list(LOG_NO = "999913", ACCUSATION_ID = "90000033", PENALTY_DESC = "INITIAL- ** NOT SERVED"),
    # Asterisks after the start stay, and a status of asterisks alone is null.
    list(LOG_NO = "999914", ACCUSATION_ID = "90000034", PENALTY_DESC = "FINAL- NOT * SERVED*"),
    list(LOG_NO = "999915", ACCUSATION_ID = "90000035", PENALTY_CD = "REPRIMAND", PENALTY_DESC = "FINAL- **")
  ))
  expect_identical(got$accusation_id, c("90000031", "90000032", "90000033", "90000034", "90000035"))
  expect_identical(got$stage, c("final", "final", "initial", "final", "final"))
  expect_identical(got$status, c("NO PENALTY", "PENALTY NOT SERVED", "NOT SERVED", "NOT * SERVED*", NA))
  # A CMS status stays as `cms_penalties` gives it.
  got <- built(complaint_penalty, files(cms = cms_penalties(c(cms_penalty("200"), cms_penalty("600")))))
  cms <- got[got$system == "cms", ]
  cms <- cms[order(cms$code), ]
  expect_identical(cms$code, c("200", "600"))
  expect_identical(cms$status, c("SUSPENDED OVER 30 DAYS",
                                 "NO ACTION TAKEN / NOT SUSTAINED / EXONERATED / UNFOUNDED"))
})

test_that("the penalty rows are distinct records with the accused_id of complaint_accused", {
  cms <- lapply(cms_accused(), function(r) {
    if (identical(r$FIRST_NAME, "ALPHA")) modifyList(r, list(RECOMMENDED_PENALTY = "100 - REPRIMAND")) else r
  })
  paths <- files(cms = cms)
  got <- built(complaint_penalty, paths)
  accused <- built(complaint_accused, paths)
  expect_identical(names(got), c("accused_id", "complaint_id", "system", "stage", "penalty", "days",
                                 "status", "code"))
  # One record per accusation or officer, though the officer has rows in
  # two categories. The CLEAR remarks leave no stage.
  expect_identical(anyDuplicated(got), 0L)
  expect_identical(nrow(got), 4L)
  expect_identical(sort(got$accused_id[got$system == "clear"]),
                   sort(accused$accused_id[accused$system == "clear"]))
  expect_identical(got$accused_id[got$complaint_id == "1999901"], "5396422e2fd2bbce96eb58dd")
  expect_identical(got$stage[got$complaint_id == "999901"], "final")
  expect_true(all(is.na(got$stage[got$complaint_id %in% c("1999901", "1999903")])))
  alpha <- got[got$system == "cms", ]
  expect_identical(alpha$accused_id, "70c6a26a81f6404859d6c5db")
  expect_identical(c(alpha$stage, alpha$penalty, alpha$code), c("recommended", "REPRIMAND", "100"))
  key <- merge(got, accused, by = c("accused_id", "complaint_id", "system"))
  expect_identical(nrow(key), nrow(got))
})

# The pairs of a complaint and a force report of the test files, as rows of
# text: complaint, report, CB and RD numbers and source.
force_links <- function(paths = files(reports = force_reports())) {
  got <- built(complaint_force, paths)
  got[order(got$complaint_id, got$force_id), ]
}

test_that("complaint_force pairs a complaint and a report from the case file, the force file or both", {
  got <- force_links()
  rownames(got) <- NULL
  expect_identical(names(got), c("complaint_id", "system", "force_id", "cb", "rd", "source"))
  expect_identical(got$complaint_id, c("1999901", "1999901", "1999902", "1999903", "1999911", "2099-0000001"))
  expect_identical(got$force_id, c("900001", "900005", "900004", "900006", "900007", "900002"))
  expect_identical(got$system, c("clear", "clear", "clear", "clear", "clear", "cms"))
  expect_identical(got$source, c("both", "complaint", "complaint", "force", "force", "force"))
  # The force file's numbers when it has the report, null where its rows
  # disagree, and otherwise those of the case row. `0` stays, as in force.
  expect_identical(got$cb, c("80000001", "0", NA, "800000006", "800000007", "0"))
  expect_identical(got$rd, c("ZZ700001", "ZZ700005", "ZZ700004", "ZZ700006", "ZZ700007", NA))
  # A report whose `cr` is no complaint, or that names none, gives no row
  # from the force file, nor does one whose log has no stub.
  expect_false(any(got$force_id %in% c("900003", "900008")))
  expect_identical(anyDuplicated(got[c("complaint_id", "force_id")]), 0L)
})

test_that("complaint_force pairs the force file names are those of the force importer", {
  paths <- files(reports = force_reports())
  reports <- as.data.frame(force$build(paths)$select("force_id", "cr")$unique()$collect())
  logs <- built(complaint, paths)$complaint_id
  named <- reports[!is.na(reports$cr) & reports$cr %in% logs, ]
  got <- force_links(paths)
  from_force <- got[got$source %in% c("force", "both"), ]
  expect_identical(sort(paste(from_force$complaint_id, from_force$force_id)),
                   sort(paste(named$cr, named$force_id)))
  expect_true(all(from_force$force_id %in% reports$force_id))
})

test_that("no importer output holds the narrative, the penalties or a finding remark", {
  paths <- files(reports = force_reports())
  for (mod in list(complaint, complaint_accused, complaint_allegation, complaint_penalty, complaint_force)) {
    got <- built(mod, paths)
    text <- unlist(lapply(got, function(x) if (is.character(x)) x), use.names = FALSE)
    expect_false(any(grepl(secret, text, fixed = TRUE)))
    expect_false(any(c("narrative", "days_to_closure", "penalty_label") %in% tolower(names(got))))
  }
  for (mod in list(complaint, complaint_accused, complaint_allegation, complaint_force)) {
    expect_false(any(c("penalty", "days", "trr_no", "cb_no", "rd_no") %in% tolower(names(built(mod, paths)))))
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
