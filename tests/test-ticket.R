options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  import/ticket, polars[pl], proc/badge, proc/spec, proc/uid,
  testthat[expect_equal, expect_error, expect_false, expect_identical, expect_true, test_that]
)

# The columns of the released file, in its order.
released <- c(
  "ticket_number", "issue_date", "violation_location", "license_plate_number", "license_plate_state",
  "license_plate_type", "zipcode", "violation_code", "violation_description", "unit", "unit_description",
  "vehicle_make", "fine_level1_amount", "fine_level2_amount", "current_amount_due", "total_payments",
  "ticket_queue", "ticket_queue_date", "notice_level", "notice_number", "hearing_disposition", "officer",
  "normalized_address", "year", "month", "hour", "ward", "tract_id", "blockgroup_geoid",
  "community_area_number", "community_area_name", "geocode_accuracy", "geocode_accuracy_type",
  "geocoded_address", "geocoded_lng", "geocoded_lat"
)

# A CSV at `file` of made-up tickets: each argument of `...` is a released
# column, every other column holds `filler`. A value is quoted, and an empty
# value is an empty field.
tickets_csv <- function(file, ..., filler = "X") {
  given <- list(...)
  n <- length(given[[1L]])
  field <- function(x) ifelse(x == "", "", paste0('"', gsub('"', '""', x), '"'))
  cells <- vapply(released, function(column) {
    field(if (is.null(given[[column]])) rep(filler, n) else given[[column]])
  }, character(n))
  writeLines(c(paste(released, collapse = ","), apply(matrix(cells, nrow = n), 1L, paste, collapse = ",")), file)
  list(parking = file)
}

# Four valid made-up tickets, two of the agency CPD.
valid_csv <- function(file) {
  tickets_csv(
    file,
    ticket_number = c("TEST-00001", "TEST-00002", "TEST-00003", "TEST-00004"),
    issue_date = c("2015-01-01 08:30:00", "2016-02-29 23:59:59", "1999-12-31 00:00:00", "2015-01-01 08:30:00"),
    violation_location = c("100 W TEST ST", " 200 N EXAMPLE AVE", "", "300 S SAMPLE RD"),
    violation_code = c("0000001A", "0000002B", "", "0000001A"),
    violation_description = c("TEST VIOLATION", "OTHER, VIOLATION ", "", "TEST VIOLATION"),
    unit = c("901", "902", "903", "901"),
    unit_description = c("CPD", "CPD-Other", "CPD-Airport", "CPD"),
    officer = c("0123", " 45", "T12", ""),
    license_plate_state = c("ZZ", "", "YY", "ZZ"),
    license_plate_type = c("PAS", "TRK", "", "PAS"),
    vehicle_make = c("MAKE", "OTHER", "", "MAKE"),
    fine_level1_amount = c("50", "25.5", "", "0"),
    fine_level2_amount = c("100", "51", "", "0"),
    current_amount_due = c("0", "-10.25", "122", "0"),
    total_payments = c("50.00", "0", "", "0"),
    ticket_queue = c("Paid", "Notice", "Dismissed", "Paid"),
    ticket_queue_date = c("2015-02-01 00:00:00", "", "2000-01-15 00:00:00", "2015-02-01 00:00:00"),
    notice_level = c("", "VIOL", "SEIZ", ""),
    hearing_disposition = c("", "Liable", "Not Liable", ""),
    ward = c("1", "", "50", "1"),
    community_area_number = c("32", "", "8", "32"),
    community_area_name = c("AREA A", "", "AREA B", "AREA A")
  )
}

test_that("the ticket importer keeps the released values, parses times and amounts, and reads no left-out column", {
  files <- valid_csv(tempfile("ticket-", fileext = ".csv"))
  on.exit(unlink(files$parking))
  built <- ticket$build(files)
  schema <- built$collect_schema()
  expect_identical(names(schema), c(
    "ticket_id", "dt", "violation_code", "violation_description", "address", "ward", "community_area",
    "community_area_name", "unit", "agency", "star", "license_plate_state", "license_plate_type",
    "vehicle_make", "fine_level1_amount", "fine_level2_amount", "current_amount_due", "total_payments",
    "ticket_queue", "ticket_queue_date", "notice_level", "hearing_disposition"
  ))
  types <- vapply(names(schema), function(name) format(schema[[name]]), character(1))
  expect_identical(unname(types[c("dt", "ticket_queue_date", ticket$amounts)]),
                   c("Datetime(time_unit='us', time_zone=NULL)", "Date", rep("Float64", 4L)))
  expect_true(all(types[setdiff(names(types), c("dt", "ticket_queue_date", ticket$amounts))] == "String"))
  out <- as.data.frame(built$with_columns(pl$col("dt")$dt$to_string("%Y-%m-%d %H:%M:%S"))$collect())
  expect_identical(out$dt, c("2015-01-01 08:30:00", "2016-02-29 23:59:59", "1999-12-31 00:00:00",
                             "2015-01-01 08:30:00"))
  expect_equal(out$ticket_queue_date, as.Date(c("2015-02-01", NA, "2000-01-15", "2015-02-01")))
  expect_equal(out$fine_level1_amount, c(50, 25.5, NA, 0))
  expect_equal(out$current_amount_due, c(0, -10.25, 122, 0))
  expect_equal(out$total_payments, c(50, 0, NA, 0))
  # Values as released: the star keeps its leading zeros, spaces and letters,
  # text keeps its spaces, codes stay text, and an empty field is null.
  expect_identical(out$star, c("0123", " 45", "T12", NA))
  expect_identical(out$address, c("100 W TEST ST", " 200 N EXAMPLE AVE", NA, "300 S SAMPLE RD"))
  expect_identical(out$violation_description, c("TEST VIOLATION", "OTHER, VIOLATION ", NA, "TEST VIOLATION"))
  expect_identical(out$violation_code, c("0000001A", "0000002B", NA, "0000001A"))
  expect_identical(c(out$ward, out$community_area), c("1", NA, "50", "1", "32", NA, "8", "32"))
  expect_identical(out$agency, c("CPD", "CPD-Other", "CPD-Airport", "CPD"))
  expect_identical(out$notice_level, c(NA, "VIOL", "SEIZ", NA))
  # The plate, the ZIP code, the notice number and ProPublica's derived and
  # geocoded columns are not read.
  left_out <- c("license_plate_number", "zipcode", "notice_number", "normalized_address", "year", "month", "hour",
                "tract_id", "blockgroup_geoid", grep("^geocode", released, value = TRUE))
  expect_identical(length(left_out), 14L)
  expect_identical(intersect(left_out, names(out)), character())
  expect_false(any(vapply(out, function(column) is.character(column) && any(column %in% "X"), logical(1))))
  # The raw stage has the columns of its declared sort key.
  expect_identical(setdiff(spec$sort_key(spec$get("ticket"), "raw"), names(out)), character())
  expect_identical(ticket$tally(files),
                   c(`CPD: rows read` = 2, `CPD-Other: rows read` = 1, `CPD-Airport: rows read` = 1))
})

test_that("the ticket importer stops on a value that does not parse and on a ticket of another agency", {
  file <- tempfile("ticket-", fileext = ".csv")
  on.exit(unlink(file))
  bad <- function(...) {
    given <- modifyList(list(ticket_number = c("TEST-00001", "TEST-00002", "TEST-00003"),
                             issue_date = rep("2015-01-01 08:30:00", 3L),
                             unit_description = rep("CPD", 3L), ticket_queue_date = rep("", 3L),
                             fine_level1_amount = rep("50", 3L), fine_level2_amount = rep("100", 3L),
                             current_amount_due = rep("0", 3L), total_payments = rep("0", 3L)),
                        list(...))
    ticket$build(do.call(tickets_csv, c(list(file), given)))$collect()
  }
  expect_identical(nrow(as.data.frame(bad())), 3L)
  expect_error(bad(issue_date = c("01/01/2015 08:30", "2015-01-01 08:30:00", "2015-01-01 08:30")),
               "import/ticket.R: 2 values of `dt` do not parse.", fixed = TRUE)
  expect_error(bad(ticket_queue_date = c("2015-02-01 13:00:00", "2015-02-01", "")),
               "import/ticket.R: 2 values of `ticket_queue_date` do not parse.", fixed = TRUE)
  expect_error(bad(fine_level1_amount = c("$50", "1,000", "50"), total_payments = c("0", "1e3", ".5")),
               "import/ticket.R: 2 values of `fine_level1_amount` and 2 values of `total_payments` do not parse.",
               fixed = TRUE)
  expect_error(bad(unit_description = c("CPD", "DOF", "")),
               "import/ticket.R: 2 tickets have an agency other than CPD, CPD-Other, CPD-Airport.", fixed = TRUE)
  expect_identical(ticket$formats$dt, "%Y-%m-%d %H:%M:%S")
})

test_that("tickets join on no name, link to shifts, and feed neither the lookup nor the badge history", {
  s <- spec$get("ticket")
  expect_identical(s[c("key", "on", "event", "distinct", "lookup", "tally", "id", "unique", "order")],
                   list(key = "regular", on = character(), event = TRUE, distinct = FALSE, lookup = FALSE,
                        tally = TRUE, id = "ticket_id", unique = "ticket_id", order = c("dt", "ticket_id")))
  expect_identical(s$badge_consumer, list(dates = "dt"))
  expect_identical(s$badge_evidence, NULL)
  expect_true(spec$nameless(s))
  expect_false(any(vapply(Filter(function(x) !identical(x$name, "ticket"), spec$sources()), spec$nameless,
                          logical(1))))
  expect_identical(spec$ticket_source()$name, "ticket")
  expect_false("ticket" %in% vapply(spec$lookup_sources(), function(x) x$name, ""))
  expect_identical(vapply(spec$stages(s), function(stage) spec$stage_path(s, stage), ""),
                   c(raw = "db/stages/raw/ticket.parquet", keyed = "db/stages/keyed/ticket.parquet",
                     event = "db/ticket.parquet"))
  # In the pipeline, the lookup and the badge history take no ticket target,
  # and the keyed ticket stage reads the badge history but not the lookup.
  home <- setwd(normalizePath(if (file.exists("_targets.R")) "." else ".."))
  on.exit(setwd(home))
  commands <- targets::tar_manifest(names = c("officer_parquet", "badge_parquet", "keyed_ticket"))
  command <- stats::setNames(gsub("[[:space:]]", "", commands$command), commands$name)
  expect_false(any(grepl("ticket", command[c("officer_parquet", "badge_parquet")], fixed = TRUE)))
  expect_true(grepl("badge_path=badge_parquet", command[["keyed_ticket"]], fixed = TRUE))
  expect_false(grepl("officer", command[["keyed_ticket"]], fixed = TRUE))
})

test_that("only a badge consumer declares an empty `on`, and then no `floor`", {
  roster <- list(name = "star", key = "regular", event = FALSE, order = "uid",
                 badge_evidence = list(kind = "roster", precedence = "a"))
  nameless <- list(name = "nameless", key = "regular", on = character(), event = FALSE, order = "x_id",
                   badge_consumer = list(dates = "d"))
  expect_true(spec$nameless(spec$check_sources(list(roster, nameless))[[2L]]))
  expect_error(spec$check_sources(list(roster, modifyList(nameless, list(badge_consumer = NULL)))),
               paste("source `nameless` declares an empty `on` without `badge_consumer`: without a name key,",
                     "only the star + date fallback can resolve its rows."), fixed = TRUE)
  expect_error(spec$check_sources(list(roster, modifyList(nameless, list(badge_consumer = list(floor = 0.9))))),
               paste("source `nameless` is a badge consumer without a name key, which has no rows resolved",
                     "by name and declares no `floor`."), fixed = TRUE)
  # A consumer with a name key still needs its floor.
  named <- modifyList(nameless, list(on = c("first_name", "last_name")))
  expect_error(spec$check_sources(list(roster, named)),
               "source `nameless` is a badge consumer whose `floor` is not a share in (0, 1].", fixed = TRUE)
  expect_false(spec$nameless(list(key = "regular", on = c("last_name"))))
  expect_false(spec$nameless(list(key = "none")))
})

# Badge rows written directly: star 100 held by u1 in 2010, star 300 by u3
# in 2010 and by u4 from 2010-06-01, and star 400 by u1 and by a holder
# without a uid in March 2010.
ticket_badge <- function() {
  badge_rows(list(
    list("100", id16(1), "2010-01-01", "2010-12-31"),
    list("300", id16(3), "2010-01-01", "2010-12-31"), list("300", id16(4), "2010-06-01", "2011-06-30"),
    list("400", id16(1), "2010-01-01", "2010-12-31"), list("400", NA, "2010-03-01", "2010-04-01")
  ))
}

# Made-up tickets, with a time of issue and a last name that no rule reads.
ticket_rows <- function() {
  pl$DataFrame(
    ticket_id = sprintf("t%02d", 1:12),
    star = c("0100", "100.0", "300", "300", "400", "999", "100", "T12", NA, "100", "0", "100"),
    dt = c("2010-12-31 23:59", "2010-05-01 10:00", "2010-07-01 12:00", "2010-02-01 12:00", "2010-03-15 12:00",
           "2010-05-01 12:00", "2011-01-01 00:00", "2010-05-01 12:00", "2010-05-01 12:00", NA,
           "2010-05-01 12:00", "2010-05-01 18:00"),
    last_name = "NOBODY"
  )$with_columns(pl$col("dt")$str$to_datetime("%Y-%m-%d %H:%M"))
}

test_that("a ticket takes the UID columns that the star + date rule alone gives it on the day of issue", {
  root <- tempfile("cpad-ticket-")
  on.exit(unlink(root, recursive = TRUE))
  raw <- write_at(ticket_rows(), root, "raw/ticket.parquet")
  badge_path <- write_at(ticket_badge(), root, spec$badge_path())
  joined <- as.data.frame(uid$join(raw, character(), badge_path = badge_path, badge_dates = "dt")$
                            sort("ticket_id")$collect())
  expect_identical(nrow(joined), 12L)
  expect_identical(setdiff(names(joined), names(ticket_rows())), c("uid", "uid_status", "uid_reason"))
  expect_identical(joined$star, as.data.frame(ticket_rows())$star)
  # t01 at the last minute of the interval's last day, t02 and t12 on one day
  # with the star written otherwise, t04 before the second holder.
  resolved <- c("t01", "t02", "t04", "t12")
  is_resolved <- joined$ticket_id %in% resolved
  expect_identical(joined$uid[is_resolved], id16(c(1, 1, 3, 1)))
  expect_true(all(joined$uid_status[is_resolved] == "resolved" & joined$uid_reason[is_resolved] == "badge_date"))
  expect_true(all(is.na(joined$uid[!is_resolved])))
  expect_identical(
    stats::setNames(paste(joined$uid_status, joined$uid_reason), joined$ticket_id)[!is_resolved],
    c(t03 = "ambiguous multiple_uid_candidates", t05 = "unmatched no_resolved_officer_candidate",
      t06 = "unmatched no_officer_candidate", t07 = "unmatched no_officer_candidate",
      t08 = "unmatched incomplete_officer_key", t09 = "unmatched incomplete_officer_key",
      t10 = "unmatched incomplete_officer_key", t11 = "unmatched incomplete_officer_key")
  )
  # The outcomes count the rows with a star and a date, none resolved by name.
  n <- badge$tally(uid$badge_outcomes(raw, character(), "dt", badge_path))
  expect_equal(n, c(unresolved = 8, resolved = 4, tie = 1, unknown_holder = 1, no_holder = 2,
                    surname_mismatch = 0, not_a_name_candidate = 0, named = 0, one = 0, agree = 0))
  expect_error(uid$join(raw, character()), "A UID join without a name key needs the badge history.",
               fixed = TRUE)
})
