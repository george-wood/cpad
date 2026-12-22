options(box.path = normalizePath(if (file.exists("proc/complaint_files.R")) "." else ".."))
box::use(
  polars[pl],
  proc/complaint_files,
  proc/spec,
  proc/uid,
  import/complaint_civilian_witness,
  import/complaint_complainant,
  import/complaint_investigator,
  import/complaint_subject,
  import/complaint_witness,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_true, test_that]
)

# Synthetic files of the people of a complaint: every log number, name,
# star, employee number, unit and date below is made up.

# A CSV of `rows`, each a named list of values by raw column, with the
# columns `header`. A column that a row leaves out is blank, or `NULL` with
# `null`, and a value with a comma or quote is quoted. `bom` prefixes the
# UTF-8 byte-order mark and `eol` ends each line.
write_csv <- function(path, header, rows, bom = FALSE, eol = "\n", null = "") {
  field <- function(x) if (grepl("[\",]", x)) paste0('"', gsub('"', '""', x, fixed = TRUE), '"') else x
  line <- function(values) paste(vapply(values, field, ""), collapse = ",")
  body <- vapply(rows, function(r) {
    line(vapply(header, function(h) if (is.null(r[[h]])) null else r[[h]], ""))
  }, "")
  bytes <- charToRaw(enc2utf8(paste0(paste(c(line(header), body), collapse = eol), eol)))
  if (bom) bytes <- c(as.raw(c(0xef, 0xbb, 0xbf)), bytes)
  writeBin(bytes, path)
  path
}

# The employee number of the CLEAR witness, which no table may carry.
employee <- "99000001"

# Rows of each file, by table and system. Every log has a row in every file,
# and a log without such a person a row with nothing but its log number.
people <- function() {
  list(
    witness = list(
      clear = list(
        list(LOG_NO = "1999901", FIRST_NAME = "alpha", MIDDLE_NAME = "Q", LAST_NAME = " One ", EMPLOYEE_NO = employee,
             RACE = "WHITE", GENDER = "MALE", BIRTH_YEAR = "1970", APPOINTED_DATE = "1-JAN-00",
             UNIT_ASSIGNED_AT_COMPLAINT = "007", CURRENT_UNIT_ASSIGNED = "044",
             POSITION_AT_COMPLAINT = "POLICE OFFICER", CURRENT_POSITION = "SERGEANT OF POLICE"),
        list(LOG_NO = "1999902"),
        list(LOG_NO = " 1999903 ")
      ),
      cms = list(
        list(LOG_NO = "2099-0000001", FIRST_NAME = "BRAVO", LAST_NAME = "TWO", RACE = "WHI", GENDER = "M",
             BIRTH_YEAR = "1980", APPOINTED_DATE = "00:00.0", UNIT_ASSIGNED_AT_COMPLAINT = "7",
             CURRENT_UNIT_ASSIGNED = "7", POSITION_AT_COMPLAINT = "POLICE OFFICER",
             CURRENT_POSITION = "POLICE OFFICER"),
        list(LOG_NO = "2099-0000001", FIRST_NAME = "Unknown", LAST_NAME = "OFFICER", RACE = "U"),
        list(LOG_NO = "2099-0000002")
      )
    ),
    investigator = list(
      clear = list(
        list(LOG_NO = "1999901", FIRST_NAME = "ALPHA", MIDDLE_INITIAL = "Q", LAST_NAME = "ONE", STAR_NO = "1234",
             RACE = "WHI", GENDER = "M", AGENCY = "BIA", UNIT_ASSIGNED_AT_COMPLAINT = "121",
             CURRENT_UNIT_ASSIGNED = "121", INVESTIGATOR_TYPE = "INVESTIGATOR",
             CURRENT_POSITION = "SERGEANT OF POLICE", APPOINTED_DATE = "1-JAN-00", ASSIGN_DATETIME = "15-MAR-15"),
        list(LOG_NO = "1999902", FIRST_NAME = "CHARLIE", LAST_NAME = "THREE", RACE = "BLK", GENDER = "F",
             AGENCY = "IPRA", UNIT_ASSIGNED_AT_COMPLAINT = "113", INVESTIGATOR_TYPE = "SUPERVISING INVESTIGATOR",
             APPOINTED_DATE = "05-May-05", ASSIGN_DATETIME = "2-FEB-16")
      ),
      cms = list(
        list(LOG_NO = "2099-0000001", FIRST_NAME = "DELTA", LAST_NAME = "FOUR", RACE = "BLK", GENDER = "F",
             AGENCY = "COPA", BIRTH_YEAR = "1985", CURRENT_UNIT_ASSIGNED = "999",
             CURRENT_POSITION = "INVESTIGATOR 3 COPA", APPOINTED_DATE = "3/1/2017", ASSIGN_DATETIME = "3/02/2020"),
        list(LOG_NO = "2099-0000002")
      )
    ),
    complainant = list(
      clear = list(
        # Two complainants with the same recorded details.
        list(LOG_NO = "1999901", RACE = "BLACK", GENDER = "MALE", BIRTH_YEAR = "1980"),
        list(LOG_NO = "1999901", RACE = "BLACK", GENDER = "MALE", BIRTH_YEAR = "1980"),
        list(LOG_NO = "1999902"),
        list(LOG_NO = "1999903", GENDER = "FEMALE")
      ),
      cms = list(
        list(LOG_NO = "2099-0000001", RACE = "Black or African American", GENDER = "Male", BIRTH_YEAR = "1990"),
        list(LOG_NO = "2099-0000002")
      )
    ),
    subject = list(
      clear = list(
        list(LOG_NO = "1999901", RACE = "WHITE", GENDER = "FEMALE", BIRTH_YEAR = "1975",
             INJURY_CONDITION = "INJURED, NOT HOSPITALIZED"),
        list(LOG_NO = "1999902"), list(LOG_NO = "1999903")
      ),
      cms = list(
        list(LOG_NO = "2099-0000001", INJURY_CONDITION = "No Injury"),
        list(LOG_NO = "2099-0000002")
      )
    ),
    civilian_witness = list(
      clear = list(
        list(LOG_NO = "1999901", RACE = "BLACK", GENDER = "FEMALE", BIRTH_YEAR = "1960", AGE = "55"),
        list(LOG_NO = "1999902"), list(LOG_NO = "1999903")
      ),
      cms = list(
        list(LOG_NO = "2099-0000001", GENDER = "Female", BIRTH_YEAR = "2001", AGE = "19"),
        list(LOG_NO = "2099-0000002")
      )
    )
  )
}

# The raw columns of a file, with the columns that no importer reads.
extra <- list(witness = list(clear = "EMPLOYEE_NO", cms = "APPOINTED_DATE"))

# The files of `table` under a new directory, from `rows` (shaped like an
# element of `people()`), as an importer's `path()`. CMS files start with a
# byte-order mark, end lines with CR LF and write NULL for a blank.
files <- function(table, rows = people()[[table]]) {
  dir <- tempfile("complaint-people-")
  dir.create(dir)
  stats::setNames(lapply(complaint_files$systems, function(system) {
    header <- c(names(complaint_files$columns(table, system)), extra[[table]][[system]])
    cms <- identical(system, "cms")
    write_csv(file.path(dir, paste0(system, "_", table, ".csv")), header, rows[[system]], bom = cms,
              eol = if (cms) "\r\n" else "\n", null = if (cms) "NULL" else "")
  }), paste0(complaint_files$systems, "_", table))
}

# An importer's rows, sorted, as a data frame.
built <- function(mod, ...) as.data.frame(mod$build(...)$collect()$sort(pl$all(), nulls_last = TRUE))

test_that("the people of a complaint are read from one file of each system", {
  expect_identical(complaint_files$listed, c("witness", "investigator", "complainant", "subject", "civilian_witness"))
  stems <- c(witness = "cpd_witness", investigator = "investigator", complainant = "complainant",
             subject = "subject", civilian_witness = "civilian_witness")
  root <- tempfile("people-root-")
  for (system in complaint_files$systems) {
    dir.create(file.path(root, "raw", "complaint", system), recursive = TRUE)
    for (stem in stems) {
      for (name in sprintf(c("%s_%s.csv", "%s_%s_old.csv", "%s_%s.txt"), system, stem)) {
        writeLines("LOG_NO", file.path(root, "raw", "complaint", system, name))
      }
    }
  }
  home <- setwd(root)
  on.exit(setwd(home), add = TRUE)
  for (table in complaint_files$listed) {
    got <- complaint_files$path(table)
    expect_identical(names(got), paste0(complaint_files$systems, "_", table))
    expect_identical(unname(vapply(got, basename, "")),
                     sprintf("%s_%s.csv", complaint_files$systems, stems[[table]]))
  }
})

test_that("the department witnesses keep the released values, without the employee number", {
  got <- built(complaint_witness, files("witness"))
  expect_identical(names(got), c("complaint_id", "system", "first_name", "middle_initial", "last_name", "appointed",
                                 "yob", "name_placeholder", "race", "gender", "unit_at_complaint", "current_unit",
                                 "position_at_complaint", "current_position"))
  # The rows with nothing but a log number are left out.
  expect_identical(got$complaint_id, c("1999901", "2099-0000001", "2099-0000001"))
  expect_identical(got$system, c("clear", "cms", "cms"))
  alpha <- got[got$system == "clear", ]
  expect_identical(c(alpha$first_name, alpha$middle_initial, alpha$last_name), c("ALPHA", "Q", "ONE"))
  expect_identical(alpha$yob, 1970L)
  expect_equal(alpha$appointed, as.Date("2000-01-01"))
  # Units and positions as released, the leading zeros of a unit included.
  expect_identical(c(alpha$unit_at_complaint, alpha$current_unit, alpha$race, alpha$gender),
                   c("007", "044", "WHITE", "MALE"))
  # CMS: its appointment date is not read, NULL is null, and a placeholder
  # name is null with `name_placeholder` true.
  cms <- got[got$system == "cms", ]
  expect_true(all(is.na(cms$appointed)))
  expect_true(all(is.na(cms$middle_initial)))
  expect_identical(cms$name_placeholder, c(FALSE, TRUE))
  expect_true(is.na(cms$first_name[2]) && is.na(cms$last_name[2]))
  text <- unlist(lapply(got, as.character), use.names = FALSE)
  expect_false(any(grepl(employee, text, fixed = TRUE)))
  expect_false(any(grepl("employee", names(got))))
})

test_that("the investigators keep their agency and the date of their assignment", {
  got <- built(complaint_investigator, files("investigator"))
  expect_identical(names(got), c("complaint_id", "system", "assigned", "first_name", "middle_initial", "last_name",
                                 "appointed", "yob", "star", "name_placeholder", "race", "gender", "agency",
                                 "investigator_type", "unit_at_complaint", "current_unit", "current_position"))
  expect_identical(got$complaint_id, c("1999901", "1999902", "2099-0000001"))
  # The assignment is a date in both systems, each in its own format.
  expect_equal(got$assigned, as.Date(c("2015-03-15", "2016-02-02", "2020-03-02")))
  expect_equal(got$appointed, as.Date(c("2000-01-01", "2005-05-05", "2017-03-01")))
  expect_identical(got$agency, c("BIA", "IPRA", "COPA"))
  expect_identical(got$star, c("1234", NA, NA))
  expect_identical(got$yob, c(NA, NA, 1985L))
  expect_identical(got$investigator_type, c("INVESTIGATOR", "SUPERVISING INVESTIGATOR", NA))
  expect_identical(got$unit_at_complaint, c("121", "113", NA))
})

test_that("a date or birth year that does not parse stops the build, and a repeated row is kept for the raw stage", {
  rows <- people()$investigator
  repeated <- rows
  repeated$clear <- c(rows$clear, rows$clear[1])
  expect_identical(nrow(built(complaint_investigator, files("investigator", repeated))), 4L)
  wrong <- rows
  wrong$clear[[1]]$ASSIGN_DATETIME <- "2015-03-15"
  expect_error(complaint_investigator$build(files("investigator", wrong)),
               "proc/complaint_files.R: 1 values of `assigned` of clear do not parse.", fixed = TRUE)
  # A birth year of two digits is a whole number, kept as released.
  wrong <- rows
  wrong$cms[[1]]$BIRTH_YEAR <- "85"
  expect_identical(built(complaint_investigator, files("investigator", wrong))$yob, c(NA, NA, 85L))
  wrong$cms[[1]]$APPOINTED_DATE <- "01-MAR-17"
  wrong$cms[[1]]$BIRTH_YEAR <- "1985.5"
  expect_error(complaint_investigator$build(files("investigator", wrong)),
               "1 values of `appointed` and 1 values of `yob` of cms do not parse.", fixed = TRUE)
})

test_that("the complainants, subjects and civilian witnesses keep every row with a value", {
  complainants <- built(complaint_complainant, files("complainant"))
  expect_identical(names(complainants), c("complaint_id", "system", "civilian_race", "civilian_gender", "civilian_yob"))
  # Two complainants of one log with the same details are two rows, and a
  # row with one value is kept.
  expect_identical(complainants$complaint_id, c("1999901", "1999901", "1999903", "2099-0000001"))
  expect_identical(complainants$civilian_yob, c(1980L, 1980L, NA, 1990L))
  expect_identical(complainants$civilian_gender, c("MALE", "MALE", "FEMALE", "Male"))
  subjects <- built(complaint_subject, files("subject"))
  expect_identical(names(subjects), c("complaint_id", "system", "civilian_race", "civilian_gender", "civilian_yob",
                                      "civilian_injury_condition"))
  expect_identical(subjects$civilian_injury_condition, c("INJURED, NOT HOSPITALIZED", "No Injury"))
  witnesses <- built(complaint_civilian_witness, files("civilian_witness"))
  expect_identical(names(witnesses), c("complaint_id", "system", "civilian_race", "civilian_gender", "civilian_yob",
                                       "civilian_age"))
  expect_identical(witnesses$civilian_age, c(55L, 19L))
  expect_identical(witnesses$civilian_race, c("BLACK", NA))
  wrong <- people()$civilian_witness
  wrong$clear[[1]]$AGE <- "FIFTY"
  expect_error(complaint_civilian_witness$build(files("civilian_witness", wrong)),
               "1 values of `civilian_age` of clear do not parse.", fixed = TRUE)
})

test_that("each importer counts the rows it reads and those with nothing but the log number", {
  expect_equal(complaint_complainant$tally(files("complainant")),
               c(`clear: rows read` = 4, `clear: rows left out: nothing but the log number` = 1,
                 `cms: rows read` = 2, `cms: rows left out: nothing but the log number` = 1))
  expect_equal(unname(complaint_witness$tally(files("witness"))), c(3, 2, 3, 1))
  expect_equal(unname(complaint_investigator$tally(files("investigator"))), c(2, 0, 2, 1))
  expect_equal(unname(complaint_subject$tally(files("subject"))), c(3, 2, 2, 1))
  expect_equal(unname(complaint_civilian_witness$tally(files("civilian_witness"))), c(3, 2, 2, 1))
})

test_that("the people tables refer to the complaints, and only the two officer tables join officers", {
  names <- c("complaint_civilian_witness", "complaint_complainant", "complaint_investigator", "complaint_subject",
             "complaint_witness")
  for (name in names) {
    s <- spec$get(name)
    expect_identical(s$references, c(complaint = "complaint_id"))
    # `complaint_id` is the identifier of the complaints, not of these rows.
    expect_identical(s$id, NULL)
    expect_true(s$tally)
    expect_identical(s$lookup, FALSE)
    expect_false(s$event)
  }
  expect_false(any(names %in% vapply(spec$lookup_sources(), function(s) s$name, "")))
  # The civilians keep every row and have no unique key.
  for (name in c("complaint_civilian_witness", "complaint_complainant", "complaint_subject")) {
    s <- spec$get(name)
    expect_identical(s$key, "none")
    expect_false(s$distinct)
    expect_identical(s$unique, NULL)
    expect_identical(spec$stage_path(s, "raw"), sprintf("db/%s.parquet", name))
  }
  witness <- spec$get("complaint_witness")
  expect_identical(witness$on, list(clear = c("first_name", "middle_initial", "last_name", "appointed", "yob"),
                                    cms = c("first_name", "middle_initial", "last_name", "yob")))
  expect_identical(witness$unique, c("complaint_id", "uid"))
  expect_identical(witness$badge_consumer, NULL)
  investigator <- spec$get("complaint_investigator")
  key <- c("first_name", "middle_initial", "last_name", "appointed")
  expect_identical(investigator$on, list(clear = key, cms = key))
  expect_identical(investigator$badge_consumer, list(dates = "assigned", floor = 0.995))
  expect_identical(investigator$keyed_vary, "star")
  expect_identical(spec$stage_path(investigator, "keyed"), "db/complaint_investigator.parquet")
})

# Lookup aliases written directly, with the columns the UID join reads.
write_lookup <- function(path) {
  rows <- data.frame(
    first_name = c("ALPHA", "ALPHA", "ECHO"), middle_initial = c("Q", "Q", NA), last_name = c("ONE", "ONE", "FIVE"),
    appointed = as.Date(c("2000-01-01", "2000-01-01", "2003-01-01")), yob = c(1970L, NA, 1975L),
    uid = sprintf("%016x", c(1, 1, 2)), uid_status = "resolved", uid_reason = "officer_profile"
  )
  pl$DataFrame(!!!as.list(rows))$with_columns(pl$col("middle_initial")$cast(pl$String))$write_parquet(path)
  path
}

test_that("an investigator joins on names and appointment date, then on star and the date of assignment", {
  dir <- tempfile("complaint-people-uid-")
  dir.create(dir)
  lookup <- write_lookup(file.path(dir, "officer.parquet"))
  # The officer without a birth year, with another birth year, an officer by
  # star and date only, and an investigator of another agency.
  rows <- pl$DataFrame(
    system = c("clear", "clear", "clear", "cms"), first_name = c("ALPHA", "ALPHA", "ECHO", "DELTA"),
    middle_initial = c("Q", "Q", NA, NA), last_name = c("ONE", "ONE", "FIVE", "FOUR"),
    appointed = as.Date(c("2000-01-01", "2000-01-01", NA, "2017-03-01")), yob = c(NA, 1971L, NA, NA),
    star = c(NA, NA, "5678", "5678"), assigned = as.Date(c("2015-03-15", "2015-03-15", "2015-03-15", "2020-03-02")),
    row = 1:4
  )$with_columns(pl$col(c("middle_initial", "star"))$cast(pl$String))
  path <- file.path(dir, "investigator.parquet")
  rows$write_parquet(path)
  history <- file.path(dir, "badge.parquet")
  badge_rows(list(list("5678", sprintf("%016x", 2), "2010-01-01", NA, "2020-12-31")))$write_parquet(history)
  s <- spec$get("complaint_investigator")
  got <- as.data.frame(uid$join(path, s$on, officer_path = lookup, partition = s$partition, badge_path = history,
                                badge_dates = s$badge_consumer$dates)$sort("row")$collect())
  expect_identical(got$uid, c(sprintf("%016x", c(1, 1, 2)), NA))
  expect_identical(got$uid_reason, c("officer_profile", "officer_profile", "badge_date", "no_officer_candidate"))
  expect_false(any(c("first_name", "middle_initial", "last_name", "yob") %in% names(got)))
  expect_true(all(c("appointed", "star", "assigned") %in% names(got)))
})
