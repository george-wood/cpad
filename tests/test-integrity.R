options(box.path = normalizePath(if (file.exists("proc/integrity.R")) "." else ".."))
box::use(
  proc/aid, proc/integrity, proc/manifest, proc/spec, polars[pl],
  testthat[expect_equal, expect_error, expect_identical, expect_match, expect_true, test_that]
)

# A small database with one shift source, one event source that drops exact
# repeats and one source without a UID join, laid out by `proc/spec.R` under
# a temporary root, with tied candidates and no tied event. `removed` gives
# the event source's importer rows and the rows its raw and keyed stages
# dropped or collapsed, as `repeats$tally()` returns them.
sources <- list(
  list(name = "assignment", key = "regular", event = FALSE, shift = TRUE, personnel = TRUE,
       lookup = TRUE, order = c("uid", "dt_start", "aid"), id = "assignment_row_id",
       unique = "assignment_row_id"),
  list(name = "contact", key = "regular", event = TRUE, distinct = TRUE, lookup = TRUE,
       order = c("dt", "contact_id", "role"), id = "contact_id", unique = c("contact_id", "role")),
  list(name = "beat", key = "none", event = FALSE, order = c("beat", "unit"))
)
removed <- list(contact = c(source = 4, raw = 0, variants = 0, keyed = 0, keyed_variants = 0))

# `frame` with `n[i]` source references in `assignment_source_rows` on row
# `i`, numbered from `first`, as the raw and keyed assignment stages list them.
with_references <- function(frame, n, first = 1L) {
  references <- pl$DataFrame(.row = rep(seq_along(n), n), source_file = "raw/assignment/a.csv",
                             source_row = first - 1L + seq_len(sum(n)))$
    group_by(".row")$agg(pl$struct("source_file", "source_row")$alias("assignment_source_rows"))$
    sort(".row")
  frame$with_columns(references$get_column("assignment_source_rows"))
}

tables <- function() {
  shift_start <- at(c("2020-01-01 08:00:00", "2020-01-01 08:00:00", "2020-01-01 20:00:00", "2020-01-01 08:00:00"))
  shift_end <- at(c("2020-01-01 16:00:00", "2020-01-01 16:00:00", "2020-01-02 04:00:00", "2020-01-01 16:00:00"))
  keyed_assignment <- naive(pl$DataFrame(
    assignment_row_id = id24(101:104),
    star = c("1", "2", "3", "4"),
    dt_start = shift_start, dt_end = shift_end,
    uid = c(id16(1), id16(1), id16(2), NA),
    uid_status = c("resolved", "resolved", "resolved", "unmatched"),
    uid_reason = c("officer_profile", "officer_profile", "officer_profile", "no_officer_candidate"),
    aid = c(id24(1), id24(1), id24(2), NA),
    present_for_duty = c(TRUE, TRUE, TRUE, TRUE)
  ), c("dt_start", "dt_end"))
  # The second record was released twice.
  references <- c(1L, 2L, 1L, 1L)
  event_times <- at(c("2020-01-01 09:00:00", "2020-01-02 06:30:00", "2020-01-01 10:00:00", "2020-03-01 12:00:00"))
  raw_contact <- naive(pl$DataFrame(
    contact_id = c("c1", "c1", "c2", "c3"), role = c("a", "b", "a", "a"),
    dt = event_times, last_name = c("ONE", "TWO", "NONE", "ONE")
  ), "dt")
  keyed_contact <- raw_contact$drop("last_name")$with_columns(
    pl$Series("uid", c(id16(1), id16(2), NA, id16(1))),
    pl$Series("uid_status", c("resolved", "resolved", "unmatched", "resolved")),
    pl$Series("uid_reason", c("officer_profile", "officer_profile", "no_officer_candidate", "officer_profile"))
  )
  list(
    "private/officer.parquet" = pl$DataFrame(
      first_name = c("A", "B", "C", "C"), middle_initial = c(NA, "X", NA, "Y"),
      last_name = c("ONE", "TWO", "THREE", "THREE"),
      appointed = as.Date(c("2000-01-01", "2001-01-01", "2002-01-01", "2002-01-01")),
      yob = c(1970L, 1971L, NA, NA),
      uid = c(id16(1), id16(2), id16(3), NA),
      uid_reason = c("officer_profile", "officer_profile", "officer_profile", "conflicting_middle_initial"),
      uid_status = c("resolved", "resolved", "resolved", "ambiguous"),
      # One officer in assignment and contact, one only in contact, one in no
      # source and an unresolved alias.
      sources = list(c("assignment", "contact"), "contact", "derived", "assignment"),
      uid_sources = list(c("assignment", "contact"), "contact", character(), "assignment")
    ),
    "db/stages/raw/assignment.parquet" = with_references(naive(pl$DataFrame(
      assignment_row_id = id24(101:104), last_name = c("ONE", "ONE", "TWO", "NONE"),
      star = c("1", "2", "3", "4"), dt_start = shift_start, dt_end = shift_end
    ), c("dt_start", "dt_end")), references),
    "db/stages/keyed/assignment.parquet" = with_references(keyed_assignment, references),
    "db/assignment.parquet" = keyed_assignment$slice(1L, 3L)$drop("assignment_row_id"),
    "db/stages/raw/contact.parquet" = raw_contact,
    "db/stages/keyed/contact.parquet" = keyed_contact,
    "db/contact.parquet" = keyed_contact$with_columns(
      pl$Series("aid", c(id24(1), id24(2), NA, NA)),
      pl$Series("aid_candidate_count", c(1, 1, 0, 0)),
      pl$Series("strict", c(TRUE, FALSE, NA, NA)),
      pl$Series("aid_match_status", c("matched_strict", "matched_loose", "unresolved_uid",
                                      "no_eligible_assignment"))
    ),
    "db/tie.parquet" = naive(pl$DataFrame(uid = character(), dt = at(character()), aid = character()), "dt"),
    "db/beat.parquet" = pl$DataFrame(beat = c("11", "11"), unit = c("1", "1")),
    # One row per issued UID, with the appointment date and birth year of its
    # aliases: the third officer's alias has no birth year.
    "db/officer.parquet" = pl$DataFrame(
      uid = id16(1:3), appointed = as.Date(c("2000-01-01", "2001-01-01", "2002-01-01")),
      yob = c(1970L, 1971L, NA)
    )
  )
}

# Write the database under a new root, applying `edits` (functions of a
# DataFrame, named by path) first. Returns the root.
fixture <- function(edits = list()) {
  write_tree(tables(), tempfile("cpad-integrity-"), function(frame, path) {
    if (is.null(edits[[path]])) frame else edits[[path]](frame)
  })
}

run <- function(root, specs = sources, counts = removed) {
  integrity$check(specs, root = root, removed = counts)
}

set_value <- function(column, row, value) {
  function(frame) {
    values <- frame$get_column(column)$to_r_vector()
    values[[row]] <- value
    frame$with_columns(pl$Series(column, values)$cast(frame$schema[[column]]))
  }
}

# Set one row of the list columns `sources` and `uid_sources`.
set_sources <- function(row, sources, uid_sources = sources) {
  function(frame) {
    for (column in c("sources", "uid_sources")) {
      values <- as.list(frame$get_column(column)$to_r_vector())
      values[row] <- list(if (column == "sources") sources else uid_sources)
      frame <- frame$with_columns(pl$Series(column, values)$cast(pl$List(pl$String)))
    }
    frame
  }
}

expect_failures <- function(edits, expected, specs = sources, counts = removed) {
  root <- fixture(edits)
  on.exit(unlink(root, recursive = TRUE))
  expect_identical(sort(failures(run(root, specs, counts))), sort(expected))
  # validate() writes the report and names every failed check.
  out <- file.path(root, "validation.md")
  for (failure in expected) {
    expect_error(integrity$validate(out, sources = specs, root = root, removed = counts),
                 failure, fixed = TRUE)
  }
  expect_true(any(grepl(sprintf("%d of", length(expected)), readLines(out), fixed = TRUE)))
}

window <- aid$window_us

test_that("a valid database passes every check and the report is deterministic", {
  root <- fixture()
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root)
  expect_identical(failures(result), character())
  expect_true(nrow(result$checks) > 30L)
  out <- file.path(root, "validation.md")
  printed <- utils::capture.output(
    returned <- integrity$validate(out, sources = sources, root = root, removed = removed)
  )
  expect_identical(returned, out)
  expect_match(printed, "all [0-9]+ checks pass")
  first <- readLines(out)
  utils::capture.output(integrity$validate(out, sources = sources, root = root, removed = removed))
  expect_identical(readLines(out), first)
  expect_match(first[[3L]], "^All [0-9]+ checks pass\\.$")
  # Counts only: no officer names or other values from the officer lookup.
  expect_true(!any(grepl("ONE|TWO|THREE", first)))
  facts <- result$facts
  expect_identical(facts$table[[3L]], "db/assignment.parquet")
  expect_equal(facts$identifiers[[3L]], 2)
  expect_equal(facts$null_aid[[3L]], 1)
  # Officers by supporting sources: the labels do not count as sources.
  expect_identical(result$officers$count, c(3, 1, 1, 1, 1, 1, 4, 0, 1, 0))
  expect_true(all(c(
    "## Officer sources",
    "| officers (distinct `uid`) | 3 |",
    "| officers with 0 supporting sources | 1 |",
    "| officers with 1 supporting source | 1 |",
    "| officers with 2 supporting sources | 1 |",
    "| officers in `assignment` | 1 |",
    "| officers not in `assignment`, only in other sources | 1 |",
    "| aliases in no source, labelled `derived` | 1 |"
  ) %in% first))
})

officer_check <- function(check) paste0("private/officer.parquet: ", check)
labelled <- officer_check("`sources` lists at least one source, or else only labels")
sources_named <- officer_check(paste(
  "`sources` names only sources in `proc/spec.R` and the labels `clear`, `derived` and `registry`,",
  "sorted and each once"
))
uid_sources_named <- officer_check("`uid_sources` names only sources in `proc/spec.R`, sorted and each once")
union_rule <- officer_check(paste(
  "`uid_sources` is the union of the source names in `sources` over the aliases with the",
  "row's `uid`, or in the row's `sources` when `uid` is null"
))

test_that("every officer alias has sources or labels, from the declared names", {
  path <- "private/officer.parquet"
  # No source and no label, or a label beside a source.
  expect_failures(setNames(list(set_sources(4L, character())), path), labelled)
  expect_failures(setNames(list(set_sources(4L, c("assignment", "clear"), "assignment")), path), labelled)
  # A name that is neither a declared source nor a label, and unsorted names.
  expect_failures(setNames(list(set_sources(2L, "ticket", character())), path), sources_named)
  expect_failures(setNames(list(set_sources(1L, c("contact", "assignment"), c("assignment", "contact"))), path),
                  sources_named)
  # uid_sources holds sources only, sorted.
  expect_failures(setNames(list(set_sources(3L, "derived")), path), c(uid_sources_named, union_rule))
  expect_failures(setNames(list(set_sources(1L, c("assignment", "contact"), c("contact", "assignment"))), path),
                  c(uid_sources_named, union_rule))
})

test_that("uid_sources must be the union of the source names over the aliases of one uid", {
  path <- "private/officer.parquet"
  expect_failures(setNames(list(set_sources(1L, c("assignment", "contact"), "assignment")), path),
                  union_rule)
  # An alias without a uid keeps its own source names.
  expect_failures(setNames(list(set_sources(4L, "assignment", c("assignment", "contact"))), path),
                  union_rule)
  # An officer that no source supports has an empty list.
  expect_failures(setNames(list(set_sources(3L, "derived", "contact")), path), union_rule)
  # Two aliases of one officer: the union covers both, without the label. The
  # third officer is then no longer issued, and leaves the officer table.
  two <- function(frame) set_sources(3L, "derived", character())(set_value("uid", 3L, id16(2))(frame))
  merged <- list("db/officer.parquet" = function(frame) frame$head(2L))
  expect_failures(c(setNames(list(two), path), merged), union_rule)
  root <- fixture(c(setNames(list(function(frame) set_sources(3L, "derived", "contact")(two(frame))), path),
                    merged))
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root)
  expect_identical(failures(result), character())
  expect_identical(result$officers$count[1:4], c(2, 0, 1, 1))
  # Without the columns, every check fails as a missing column.
  missing <- fixture(setNames(list(function(frame) frame$drop("uid_sources")), path))
  on.exit(unlink(missing, recursive = TRUE), add = TRUE)
  bad <- failures(run(missing))
  expect_equal(length(bad), 4L)
  expect_true(all(grepl("(column `uid_sources` is missing)", bad, fixed = TRUE)))
})

test_that("events at the window and strict edges link; one microsecond beyond does not", {
  statuses <- aid$match_statuses
  expect_identical(length(unique(statuses)), 7L)
  expect_identical(unname(aid$matched_statuses), c("matched_strict", "matched_loose"))
  expect_true(all(aid$matched_statuses %in% statuses))

  shifts <- tempfile(fileext = ".parquet")
  events <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(shifts, events)))
  # Times in microseconds since the epoch, as naive datetimes.
  us <- function(frame, columns) {
    frame$with_columns(pl$col(columns)$cast(pl$Int64)$cast(pl$Datetime("us")))
  }
  start <- 1577865600 * 1e6
  end <- start + 8 * 3600 * 1e6
  us(pl$DataFrame(aid = id24(1), uid = id16(1), dt_start = start, dt_end = end,
                  present_for_duty = TRUE), c("dt_start", "dt_end"))$write_parquet(shifts)
  edges <- c(
    start - window[["before"]], start - window[["before"]] - 1,
    end + window[["strict"]], end + window[["strict"]] + 1,
    end + window[["after"]], end + window[["after"]] + 1
  )
  us(pl$DataFrame(id = seq_along(edges), uid = id16(1), dt = edges), "dt")$write_parquet(events)
  linked <- as.data.frame(aid$join_asof(events, assignment_path = shifts)$sort("id")$collect())
  expect_identical(linked$aid, id24(1)[c(1, NA, 1, 1, 1, NA)])
  expect_identical(linked$aid_match_status,
                   unname(statuses[c("strict", "no_shift", "strict", "loose", "loose", "no_shift")]))
})

strict_check <- paste("db/contact.parquet: `strict` is true exactly on the matched_strict rows, false",
                      "exactly on the matched_loose rows and null on the others")
window_check <- paste("db/contact.parquet: `strict` is true exactly when the event time is inside the",
                      "strict window of the linked shift (1 h before the shift start to 1 h after its end)")
one_check <- "db/contact.parquet: `aid_candidate_count` is never null, and 1 exactly when `aid` is non-null"
tied_check <- "db/contact.parquet: `aid_candidate_count` is above 1 exactly on the ambiguous_assignment rows"
eligible_check <- "db/contact.parquet: the linked shift is an eligible shift in db/assignment.parquet"
references_check <- paste("assignment stages: the keyed stage has as many source references in",
                          "`assignment_source_rows` as the raw stage")

records_check <- paste(
  "db/contact.parquet: `aid_match_status` is no_assignment_records exactly on the rows with a `uid`",
  "that has no eligible shift in db/assignment.parquet, among the rows that are no_assignment_records",
  "or no_eligible_assignment"
)
nearby_check <- paste("db/contact.parquet: every no_eligible_assignment row has a `uid` with at least one",
                      "eligible shift in db/assignment.parquet")

test_that("no_assignment_records marks exactly the events of officers without an eligible shift", {
  path <- "db/contact.parquet"
  no_records <- set_value("aid_match_status", 4L, "no_assignment_records")
  # Officer 1 has an eligible shift, so its event has assignment records.
  expect_failures(setNames(list(no_records), path), records_check)
  # Officer 3 has no shift, so its event is never no_eligible_assignment.
  officer_3 <- set_value("uid", 4L, id16(3))
  expect_failures(setNames(list(officer_3), path), c(records_check, nearby_check))
  root <- fixture(setNames(list(function(frame) no_records(officer_3(frame))), path))
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root)
  expect_identical(failures(result), character())
  checks <- result$checks
  checked <- checks$checked[paste(checks$table, checks$check, sep = ": ") %in% c(records_check, nearby_check)]
  expect_equal(checked, c(1, 0))
  # A row without a uid is unresolved, not without assignment records.
  unresolved <- function(frame) {
    set_value("uid_status", 4L, "unmatched")(set_value("uid", 4L, NA_character_)(frame))
  }
  expect_failures(setNames(list(function(frame) no_records(unresolved(frame))), path), records_check)

  # A shift without a duty status, or that does not end after it starts, is
  # not eligible: officer 1 then has no eligible shift, and the first event
  # links to an ineligible shift.
  shifts <- "db/assignment.parquet"
  expect_failures(setNames(list(set_value("present_for_duty", 1L, NA)), shifts),
                  c(records_check, nearby_check, eligible_check))
  instant <- function(frame) {
    first <- pl$int_range(pl$len())$eq(0L)
    frame$with_columns(pl$when(first)$then(pl$col("dt_start"))$otherwise(pl$col("dt_end"))$alias("dt_end"))
  }
  expect_failures(setNames(list(instant), shifts), c(records_check, nearby_check, eligible_check))
})

in_officer_table <- paste("db/officer.parquet: every non-null `uid` of the other files under db/ is in",
                          "db/officer.parquet")

test_that("a malformed uid fails its format check", {
  expect_failures(
    list("db/stages/keyed/contact.parquet" = set_value("uid", 4L, "ZZZZZZZZZZZZZZZZ")),
    c("db/stages/keyed/contact.parquet: `uid` is null or 16 lowercase hex characters",
      "db/stages/keyed/contact.parquet: every `uid` is in the officer lookup", in_officer_table)
  )
})

test_that("a uid missing from the officer lookup fails the officer link", {
  expect_failures(
    list("db/stages/keyed/contact.parquet" = set_value("uid", 4L, id16(9))),
    c("db/stages/keyed/contact.parquet: every `uid` is in the officer lookup", in_officer_table)
  )
})

table_check <- function(check) paste0("db/officer.parquet: ", check)
issued_check <- table_check("the `uid` values are the distinct non-null `uid` values of private/officer.parquet")
no_names <- table_check("no column holds officer names (`first_name`, `middle_initial` or `last_name`)")

test_that("the officer table has exactly the issued uids, every other uid, and no names", {
  path <- "db/officer.parquet"
  root <- fixture()
  on.exit(unlink(root, recursive = TRUE))
  checks <- run(root)$checks
  of_table <- checks[checks$table == path, ]
  expect_identical(of_table$check, c(
    "`uid` is null or 16 lowercase hex characters", "every `uid` is in the officer lookup",
    "unique key uid holds", "`uid` is never null",
    "the `uid` values are the distinct non-null `uid` values of private/officer.parquet",
    "every non-null `uid` of the other files under db/ is in db/officer.parquet",
    "no column holds officer names (`first_name`, `middle_initial` or `last_name`)"
  ))
  # Checked: 3 rows, 3 issued uids, the 11 rows with a uid in the keyed and
  # final assignment and contact tables (3, 2, 3 and 3), and 3 columns.
  expect_equal(of_table$checked, c(3, 3, 3, 3, 3, 11, 3))
  # An issued uid without a row, which no other file has.
  expect_failures(setNames(list(function(frame) frame$head(2L)), path), issued_check)
  # A uid that the lookup never issued, in place of an issued one or beside
  # them all.
  never <- table_check("every `uid` is in the officer lookup")
  expect_failures(setNames(list(set_value("uid", 3L, id16(9))), path), c(issued_check, never))
  beside <- function(frame) pl$concat(frame, set_value("uid", 1L, id16(9))(frame$head(1L)))
  expect_failures(setNames(list(beside), path), c(issued_check, never))
  # The first officer, who has shifts and contacts, missing.
  expect_failures(setNames(list(function(frame) frame$tail(2L)), path), c(issued_check, in_officer_table))
  # A row without a uid, and a uid twice.
  expect_failures(setNames(list(set_value("uid", 3L, NA_character_)), path),
                  c(table_check("`uid` is never null"), issued_check))
  expect_failures(setNames(list(set_value("uid", 3L, id16(2))), path),
                  c(table_check("unique key uid holds"), issued_check))
  # A name column.
  expect_failures(setNames(list(function(frame) frame$with_columns(pl$lit("ONE")$alias("last_name"))), path),
                  no_names)
  # A uid in the tied candidates that the officer table lacks.
  tie <- list("db/tie.parquet" = function(frame) {
    naive(pl$DataFrame(uid = id16(9), dt = at("2020-03-01 12:00:00"), aid = id24(1)), "dt")
  })
  tied_root <- fixture(tie)
  on.exit(unlink(tied_root, recursive = TRUE), add = TRUE)
  expect_true(in_officer_table %in% failures(run(tied_root)))
  # Without `uid`, the checks of uid report the missing column.
  missing <- fixture(setNames(list(function(frame) frame$drop("uid")), path))
  on.exit(unlink(missing, recursive = TRUE), add = TRUE)
  missing_uid <- "^db/officer\\.parquet: .*\\(column `uid` is missing\\)$"
  expect_identical(sum(grepl(missing_uid, failures(run(missing)))), 4L)
})

test_that("the officer table facts count nulls and disagreements, from the lookup and the roster", {
  # A roster that gives race and gender: the first officer's two rows agree,
  # once with a lowercase name; the second's disagree in race; the third has
  # none; the unresolved alias's row gives nothing.
  roster <- list(name = "roster", key = "none", event = FALSE, lookup = TRUE, demographics = c("race", "gender"),
                 order = c("last_name", "first_name", "middle_initial", "appointed", "yob"))
  specs <- c(sources, list(roster))
  rows <- pl$DataFrame(
    first_name = c("a", "A", "B", "B", "C"), middle_initial = c(NA, NA, "X", "X", "Y"),
    last_name = c("one", "ONE", "TWO", "TWO", "THREE"),
    appointed = as.Date(c("2000-01-01", "2000-01-01", "2001-01-01", "2001-01-01", "2002-01-01")),
    yob = c(1970L, 1970L, 1971L, 1971L, NA), race = c("WHITE", "WHITE", "BLACK", "HISPANIC", "ASIAN"),
    gender = c("M", "M", "F", "F", "M")
  )
  described <- list("db/officer.parquet" = function(frame) {
    frame$with_columns(pl$Series("race", c("WHITE", NA, NA)), pl$Series("gender", c("M", "F", NA)))
  })
  root <- fixture(described)
  on.exit(unlink(root, recursive = TRUE))
  write_at(rows, root, "db/stages/raw/roster.parquet")
  result <- run(root, specs)
  expect_identical(failures(result), character())
  facts <- stats::setNames(result$officer_table$count, result$officer_table$fact)
  expect_equal(unname(facts[c(
    "officers (rows of db/officer.parquet)", "officers without a `roster` row",
    "`appointed`: null", "`appointed`: officers whose aliases hold two or more values",
    "`yob`: null", "`yob`: officers with an alias without one",
    "`race`: null", "`race`: officers whose `roster` rows hold two or more values",
    "`race`: officers with a `roster` row without one", "`gender`: null",
    "`gender`: officers whose `roster` rows hold two or more values"
  )]), c(3, 1, 0, 0, 1, 1, 2, 1, 0, 1, 0))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = specs, root = root, removed = removed))
  report <- readLines(out)
  expect_true(all(c("## Officer table", "| officers without a `roster` row | 1 |", "| `race`: null | 2 |")
                  %in% report))
  # Counts only: no names, and no race of an officer.
  expect_true(!any(grepl("ONE|TWO|THREE|WHITE|BLACK|HISPANIC", report)))
  # The roster has no final table: its raw stage, with names, is a stage.
  expect_true("db/stages/raw/roster.parquet" %in% result$facts$table)
  expect_true(!"db/roster.parquet" %in% result$facts$table)
})

test_that("assignment fills the officer table where the roster gives no value, and each value names its source", {
  # The roster gives the first two officers race and gender, in two races for
  # the second; assignment gives the third, who has no roster row, both.
  roster <- list(name = "roster", key = "none", event = FALSE, lookup = TRUE, demographics = c("race", "gender"),
                 order = c("last_name", "first_name", "middle_initial", "appointed", "yob"))
  specs <- c(list(modifyList(sources[[1L]], list(fill_demographics = c("race", "gender")))), sources[-1L],
             list(roster))
  rows <- pl$DataFrame(
    first_name = c("A", "B", "B"), middle_initial = c(NA, "X", "X"), last_name = c("ONE", "TWO", "TWO"),
    appointed = as.Date(c("2000-01-01", "2001-01-01", "2001-01-01")), yob = c(1970L, 1971L, 1971L),
    race = c("WHITE", "BLACK", "HISPANIC"), gender = c("M", "F", "F")
  )
  # The raw assignment stage names the third officer on its last record.
  named <- function(frame) {
    frame$with_columns(
      pl$Series("first_name", c("A", "A", "B", "C")), pl$Series("middle_initial", c(NA, NA, "X", NA)),
      pl$Series("last_name", c("ONE", "ONE", "TWO", "THREE")),
      pl$Series("appointed", as.Date(c("2000-01-01", "2000-01-01", "2001-01-01", "2002-01-01"))),
      pl$Series("yob", c(1970L, 1970L, 1971L, NA)), pl$Series("race", c("BLACK", "BLACK", "WHITE", "ASIAN")),
      pl$Series("gender", c("F", "F", "M", "M"))
    )
  }
  described <- function(frame) {
    frame$with_columns(pl$Series("race", c("WHITE", NA, "ASIAN")), pl$Series("gender", c("M", "F", "M")),
                       pl$Series("race_source", c("roster", NA, "assignment")),
                       pl$Series("gender_source", c("roster", "roster", "assignment")))
  }
  edits <- list("db/stages/raw/assignment.parquet" = named, "db/officer.parquet" = described)
  root <- fixture(edits)
  on.exit(unlink(root, recursive = TRUE))
  write_at(rows, root, "db/stages/raw/roster.parquet")
  result <- run(root, specs)
  expect_identical(failures(result), character())
  facts <- stats::setNames(result$officer_table$count, result$officer_table$fact)
  expect_equal(unname(facts[c(
    "officers without a `roster` row", "`race`: null", "`race`: officers whose `roster` rows hold two or more values",
    "`race`: officers without a `roster` value", "`race`: officers without a `roster` value, filled from `assignment`",
    "`race`: officers without a `roster` value, whose `assignment` rows hold two or more values",
    "`race`: officers without a `roster` value, without a `assignment` row", "`gender`: null",
    "`gender`: officers without a `roster` value, filled from `assignment`"
  )]), c(1, 1, 1, 1, 1, 0, 0, 0, 1))
  # A source column that names no source beside a value, or one beside none.
  check <- table_check("`race_source` is `roster` or `assignment` exactly where `race` has a value")
  expect_identical(check %in% paste(result$checks$table, result$checks$check, sep = ": "), TRUE)
  for (value in list(NA_character_, "roster ")) {
    bad <- fixture(list("db/stages/raw/assignment.parquet" = named, "db/officer.parquet" = function(frame) {
      set_value("race_source", 1L, value)(described(frame))
    }))
    write_at(rows, bad, "db/stages/raw/roster.parquet")
    expect_identical(failures(run(bad, specs)), check)
    unlink(bad, recursive = TRUE)
  }
})

test_that("a source that rules out later hires checks the dates of the rows it resolves so", {
  # Contact joins on the last name alone and rules out later hires by `dt`.
  specs <- sources
  specs[[2L]] <- modifyList(specs[[2L]], list(on = "last_name", appointed_by = "dt"))
  ruled <- function(frame) set_value("uid_reason", 2L, "later_hires_ruled_out")(frame)
  edits <- list("db/stages/keyed/contact.parquet" = ruled, "db/contact.parquet" = ruled)
  root <- fixture(edits)
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs)
  expect_identical(failures(result), character())
  check <- paste("db/contact.parquet: every row with `uid_reason` `later_hires_ruled_out` is dated, by `dt`, on or",
                 "after the first appointment date of its `uid` in private/officer.parquet")
  expect_identical(check %in% paste(result$checks$table, result$checks$check, sep = ": "), TRUE)
  values <- stats::setNames(result$later_hires$value, result$later_hires$fact)
  expect_identical(unname(values), c("4", "1", "0"))
  expect_match(names(values)[[2L]], "`contact`: resolved by ruling out later hires", fixed = TRUE)
  # The officer of that row first appointed after its date.
  late <- list("private/officer.parquet" = set_value("appointed", 2L, as.Date("2021-01-01")))
  expect_failures(c(edits, late), check, specs = specs)
  late_root <- fixture(c(edits, late))
  on.exit(unlink(late_root, recursive = TRUE), add = TRUE)
  expect_identical(run(late_root, specs)$later_hires$value, c("4", "1", "1"))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = specs, root = root, removed = removed))
  expect_true(all(c("## Later hires", "| `contact`: rows with a `uid` first appointed after their date | 0 |")
                  %in% readLines(out)))
})

test_that("a repeated AID in the shift stage fails uniqueness and the row count", {
  expect_failures(
    list("db/assignment.parquet" = function(frame) pl$concat(frame, frame$head(1L))),
    c("db/assignment.parquet: `aid` is unique among non-null rows",
      "assignment stages: the shift stage has one row per distinct keyed `aid` plus the keyed rows without one")
  )
})

test_that("an event AID without a shift fails the event link", {
  expect_failures(
    list("db/contact.parquet" = function(frame) {
      matched <- set_value("aid_candidate_count", 4L, 1)(set_value("strict", 4L, TRUE)(frame))
      set_value("aid_match_status", 4L, "matched_strict")(set_value("aid", 4L, id24(9))(matched))
    }),
    "db/contact.parquet: every non-null `aid` is a shift in db/assignment.parquet"
  )
})

test_that("an event linked to another officer's shift fails", {
  expect_failures(
    list("db/contact.parquet" = set_value("uid", 2L, id16(1))),
    "db/contact.parquet: the linked shift has the event's `uid`"
  )
})

test_that("an event outside the linkage window fails", {
  root <- fixture()
  on.exit(unlink(root, recursive = TRUE))
  checks <- run(root)$checks$check
  inside <- checks[grepl("inside the linkage window", checks, fixed = TRUE)][[1L]]
  late <- at("2020-01-01 16:00:00") + window[["after"]] / 1e6 + 1
  expect_failures(
    list("db/contact.parquet" = function(frame) {
      frame$with_columns(
        pl$when(pl$int_range(pl$len())$eq(0L))$then(pl$lit(late)$dt$replace_time_zone(NULL))$
          otherwise(pl$col("dt"))$alias("dt")
      )
    }),
    c(paste0("db/contact.parquet: ", inside), window_check)
  )
})

test_that("strict agrees with the matched statuses and with the strict window of the linked shift", {
  path <- "db/contact.parquet"
  # A loose match with a strict status, and a strict flag on an unlinked row.
  expect_failures(setNames(list(set_value("aid_match_status", 2L, "matched_strict")), path), strict_check)
  expect_failures(setNames(list(set_value("strict", 3L, TRUE)), path), strict_check)
  # The second event, 2.5 h after its shift ends, marked strict, and the
  # first, inside its shift, marked loose.
  late <- function(frame) set_value("strict", 2L, TRUE)(set_value("aid_match_status", 2L, "matched_strict")(frame))
  early <- function(frame) set_value("strict", 1L, FALSE)(set_value("aid_match_status", 1L, "matched_loose")(frame))
  expect_failures(setNames(list(late), path), window_check)
  expect_failures(setNames(list(early), path), window_check)
  # A strict match at the end of the strict window passes; one second later
  # it fails.
  at_time <- function(time) function(frame) {
    frame$with_columns(
      pl$when(pl$int_range(pl$len())$eq(0L))$then(pl$lit(time)$dt$replace_time_zone(NULL))$
        otherwise(pl$col("dt"))$alias("dt")
    )
  }
  edge <- at("2020-01-01 16:00:00") + window[["strict"]] / 1e6
  root <- fixture(setNames(list(at_time(edge)), path))
  on.exit(unlink(root, recursive = TRUE))
  expect_identical(failures(run(root)), character())
  expect_failures(setNames(list(at_time(edge + 1)), path), window_check)
})

test_that("aid_candidate_count is 1 exactly on the linked rows and above 1 exactly on the tied rows", {
  path <- "db/contact.parquet"
  expect_failures(setNames(list(set_value("aid_candidate_count", 3L, 1)), path), one_check)
  expect_failures(setNames(list(set_value("aid_candidate_count", 3L, NA)), path), one_check)
  expect_failures(setNames(list(set_value("aid_candidate_count", 4L, 2)), path), tied_check)
  expect_failures(setNames(list(set_value("aid_candidate_count", 1L, 2)), path), c(one_check, tied_check))
})

test_that("an event linked to a shift that is not eligible fails", {
  # The second shift, without a duty status: its officer has no other event.
  expect_failures(list("db/assignment.parquet" = set_value("present_for_duty", 2L, NA)), eligible_check)
  # Without `strict`, every linkage check fails as a missing column.
  root <- fixture(list("db/contact.parquet" = function(frame) frame$drop("strict")))
  on.exit(unlink(root, recursive = TRUE))
  bad <- failures(run(root))
  expect_equal(length(bad), 5L)
  expect_true(all(grepl("(column `strict` is missing)", bad, fixed = TRUE)))
})

test_that("a keyed assignment stage that loses a source reference fails", {
  first <- function(frame) frame$with_columns(pl$col("assignment_source_rows")$list$head(1L))
  expect_failures(list("db/stages/keyed/assignment.parquet" = first), references_check)
  root <- fixture()
  on.exit(unlink(root, recursive = TRUE))
  checks <- run(root)$checks
  expect_equal(checks$checked[paste(checks$table, checks$check, sep = ": ") == references_check], 5)
  missing <- fixture(list("db/stages/raw/assignment.parquet" = function(frame) frame$drop("assignment_source_rows")))
  on.exit(unlink(missing, recursive = TRUE), add = TRUE)
  expect_identical(failures(run(missing)), paste(references_check, "(column `assignment_source_rows` is missing)"))
})

test_that("a repeated declared key fails, with nulls comparing equal", {
  expect_failures(
    list("db/stages/raw/contact.parquet" = set_value("role", 2L, "a")),
    "db/stages/raw/contact.parquet: unique key (contact_id, role) holds"
  )
  # Officer aliases that differ only by a null in the same key column collide.
  expect_failures(
    list("private/officer.parquet" = set_value("middle_initial", 4L, NA_character_)),
    "private/officer.parquet: unique key (first_name, middle_initial, last_name, appointed, yob) holds"
  )
})

row_count <- paste("contact stages: row count is equal at the raw, keyed and event stages,",
                   "net of the rows with a non-null `uid` that the keyed stage removed as exact repeats",
                   "or collapsed as variants")
importer_rows <- "contact stages: the raw stage has the importer's rows less the exact repeats removed"

test_that("a stage that adds rows fails the row count check", {
  expect_failures(
    list("db/stages/keyed/contact.parquet" = function(frame) {
      pl$concat(frame, set_value("role", 1L, "z")(frame$tail(1L)))
    }),
    row_count
  )
})

test_that("the rows removed as exact repeats reconcile the stage row counts", {
  # The importer read five rows and the raw stage dropped one. The keyed
  # stage dropped the last row and the event stage kept the keyed rows.
  dropped <- function(frame) frame$head(3L)
  edits <- list("db/stages/keyed/contact.parquet" = dropped, "db/contact.parquet" = dropped)
  counts <- list(contact = c(source = 5, raw = 1, variants = 0, keyed = 1, keyed_variants = 0))
  root <- fixture(edits)
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, counts = counts)
  expect_identical(failures(result), character())
  facts <- result$facts
  expect_equal(facts$removed[grepl("contact", facts$table)], c(1, 1, NA))
  expect_true(all(is.na(facts$removed[!grepl("contact", facts$table)])))
  # The keyed stage reports the rows it collapsed as variants, here none.
  expect_equal(facts$variants[grepl("contact", facts$table)], c(NA, 0, NA))
  expect_true(all(is.na(facts$variants[!grepl("contact", facts$table)])))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = sources, root = root, removed = counts))
  expect_true("| db/stages/keyed/contact.parquet | 3 | 2 | 1 | — | 0 | 1 | 0 |" %in% readLines(out))
  # The row the keyed stage dropped can also be a variant it collapsed.
  collapsed <- list(contact = c(source = 5, raw = 1, variants = 0, keyed = 0, keyed_variants = 1))
  result <- run(root, counts = collapsed)
  expect_identical(failures(result), character())
  expect_equal(result$facts$variants[grepl("contact", result$facts$table)], c(NA, 1, NA))

  # Unaccounted rows fail the exact count checks, which never loosen to bounds.
  expect_failures(edits, row_count,
                  counts = list(contact = c(source = 5, raw = 1, variants = 0, keyed = 0, keyed_variants = 0)))
  expect_failures(edits, importer_rows,
                  counts = list(contact = c(source = 4, raw = 1, variants = 0, keyed = 1, keyed_variants = 0)))
  expect_error(run(root, counts = list()), "rows removed from distinct source contact are not given")
})

test_that("an exact repeat fails in the raw stage and, with a non-null uid, in later stages", {
  # Without a unique key the repeats are checked on their own.
  keyless <- sources
  keyless[[2L]]$unique <- NULL
  repeated <- function(row) function(frame) pl$concat(frame, frame$slice(row - 1L, 1L))
  expect_failures(
    list("db/stages/raw/contact.parquet" = repeated(1L)),
    "db/stages/raw/contact.parquet: no row repeats another row in every column",
    specs = keyless, counts = list(contact = c(source = 5, raw = 0, variants = 0, keyed = 1, keyed_variants = 0))
  )
  expect_failures(
    list("db/stages/keyed/contact.parquet" = repeated(1L), "db/contact.parquet" = repeated(1L)),
    c("db/stages/keyed/contact.parquet: no row with a non-null `uid` repeats another row in every column",
      "db/contact.parquet: no row with a non-null `uid` repeats another row in every column",
      paste("db/stages/keyed/contact.parquet: no two rows with a non-null `uid` agree in every",
            "column other than `uid_reason`"),
      paste("db/contact.parquet: no two rows with a non-null `uid` agree in every column other",
            "than `uid_reason`"),
      row_count),
    specs = keyless
  )
  # A repeat with a null uid can be two unresolved officers: only the row
  # count, which it adds to, fails.
  edits <- list("db/stages/keyed/contact.parquet" = repeated(3L), "db/contact.parquet" = repeated(3L))
  expect_failures(edits, row_count, specs = keyless)
  root <- fixture(edits)
  on.exit(unlink(root, recursive = TRUE))
  facts <- run(root, specs = keyless)$facts
  expect_equal(facts$duplicates[grepl("contact", facts$table)], c(0, 1, 1))
})

test_that("raw rows that agree outside the vary columns fail, and collapsed variants reconcile", {
  varying <- sources
  varying[[2L]]$vary <- "last_name"
  # The importer read six rows. The raw stage dropped one exact repeat and
  # collapsed one row into another that differed only in `last_name`.
  counts <- list(contact = c(source = 6, raw = 1, variants = 1, keyed = 0, keyed_variants = 0))
  root <- fixture()
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs = varying, counts = counts)
  expect_identical(failures(result), character())
  facts <- result$facts
  expect_equal(facts$variants[grepl("contact", facts$table)], c(1, 0, NA))
  collapsed <- paste("contact stages: the raw stage has the importer's rows less the exact repeats",
                     "removed and the rows collapsed as `last_name` variants")
  expect_true(collapsed %in% paste(result$checks$table, result$checks$check, sep = ": "))
  expect_failures(list(), collapsed, specs = varying,
                  counts = list(contact = c(source = 6, raw = 1, variants = 0, keyed = 0, keyed_variants = 0)))

  # Without a unique key, a raw row that differs from another only in
  # `last_name` fails on its own.
  varying[[2L]]$unique <- NULL
  expect_failures(
    list("db/stages/raw/contact.parquet" = function(frame) {
      pl$concat(frame, set_value("last_name", 1L, "OTHER")(frame$head(1L)))
    }),
    "db/stages/raw/contact.parquet: no two rows agree in every column other than `last_name`",
    specs = varying, counts = list(contact = c(source = 5, raw = 0, variants = 0, keyed = 1, keyed_variants = 0))
  )
})

test_that("the manifest lists raw inputs and outputs sorted by path with digests", {
  root <- tempfile("cpad-manifest-")
  dir.create(file.path(root, "raw", "b"), recursive = TRUE)
  dir.create(file.path(root, "db"))
  old <- setwd(root)
  on.exit({ setwd(old); unlink(root, recursive = TRUE) })
  writeLines("x,y", "raw/b/z.csv")
  writeLines("x", "raw/a.csv")
  pl$DataFrame(x = 1:3)$write_parquet("db/t.parquet")
  inputs <- manifest$inputs(list(c("import/x.R", "raw/b/z.csv"), "raw/a.csv", "raw/a.csv"))
  manifest$write(inputs, "db/t.parquet", "manifest.tsv")
  lines <- readLines("manifest.tsv")
  fields <- strsplit(lines, "\t", fixed = TRUE)
  expect_identical(fields[[1L]], c("role", "path", "bytes", "rows", "sha256"))
  expect_identical(vapply(fields[-1L], `[[`, "", 2L), c("db/t.parquet", "raw/a.csv", "raw/b/z.csv"))
  expect_identical(vapply(fields[-1L], `[[`, "", 1L), c("output", "input", "input"))
  expect_identical(vapply(fields[-1L], `[[`, "", 4L), c("3", "", ""))
  expect_identical(fields[[3L]][[3L]], as.character(file.size("raw/a.csv")))
  expect_identical(fields[[3L]][[5L]], digest::digest("raw/a.csv", algo = "sha256", file = TRUE))
})

# A tied event: officer 1 has two shifts with one interval on 1 March, which
# both contain the fourth contact row, and the tied candidates list them.
# `tie` sets the candidates.
march <- function(time) at(paste("2020-03-01", time))
tied_shifts <- function() {
  with_references(naive(pl$DataFrame(
    assignment_row_id = id24(105:106), star = c("5", "6"),
    dt_start = march("08:00:00"), dt_end = march("16:00:00"),
    uid = id16(1), uid_status = "resolved", uid_reason = "officer_profile",
    aid = id24(3:4), present_for_duty = TRUE
  ), c("dt_start", "dt_end")), c(1L, 1L), first = 6L)
}
candidates <- function(aids, uids = id16(1), dt = march("12:00:00")) {
  function(frame) naive(pl$DataFrame(uid = uids, dt = dt, aid = aids), "dt")
}
tied <- function(tie = candidates(id24(3:4))) {
  added <- function(extra) function(frame) pl$concat(frame, extra$select(!!!names(frame)))
  list(
    "db/stages/raw/assignment.parquet" = added(tied_shifts()$with_columns(pl$lit("ONE")$alias("last_name"))),
    "db/stages/keyed/assignment.parquet" = added(tied_shifts()),
    "db/assignment.parquet" = added(tied_shifts()),
    "db/contact.parquet" = function(frame) {
      set_value("aid_candidate_count", 4L, 2)(set_value("aid_match_status", 4L, "ambiguous_assignment")(frame))
    },
    "db/tie.parquet" = tie
  )
}
tie_count <- paste("db/contact.parquet: every ambiguous_assignment row has `aid_candidate_count` rows in",
                   "db/tie.parquet for its `uid` and `dt`")
tie_pair <- paste("db/tie.parquet: every (`uid`, `dt`) pair is the `uid` and `dt` of an ambiguous_assignment",
                  "row in an event table")
tie_shift <- paste("db/tie.parquet: every `aid` is an eligible shift in db/assignment.parquet with the row's",
                   "`uid`, and `dt` is inside its linkage window (1 h before the shift start to 3 h after its end)")

test_that("the tied candidates of each tied event pass, and each tie check fails on a doctored table", {
  root <- fixture(tied())
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root)
  expect_identical(failures(result), character())
  checks <- result$checks
  checked <- function(check) checks$checked[paste(checks$table, checks$check, sep = ": ") == check]
  expect_equal(c(checked(tie_count), checked(tie_pair), checked(tie_shift)), c(1, 1, 2))
  expect_equal(result$facts$rows[result$facts$table == "db/tie.parquet"], 2)

  # A missing candidate, or a candidate count that the table does not match.
  expect_failures(tied(candidates(id24(3))), tie_count)
  wrong <- tied()
  wrong[["db/contact.parquet"]] <- function(frame) set_value("aid_candidate_count", 4L, 3)(tied()[["db/contact.parquet"]](frame))
  expect_failures(wrong, tie_count)
  # A pair whose events are not tied: the second contact row links to its shift.
  expect_failures(tied(candidates(id24(c(3, 4, 2)), id16(c(1, 1, 2)),
                                  c(march("12:00:00"), march("12:00:00"), at("2020-01-02 06:30:00")))),
                  tie_pair)
  # Another officer's shift, and a shift of the officer far from the event.
  expect_failures(tied(candidates(id24(c(3, 2)))), tie_shift)
  expect_failures(tied(candidates(id24(c(3, 1)))), tie_shift)
  # A repeated candidate, and a null one.
  expect_failures(tied(candidates(id24(c(3, 4, 4)))),
                  c("db/tie.parquet: unique key (uid, dt, aid) holds", tie_count))
  expect_failures(tied(candidates(c(id24(3), NA))),
                  c("db/tie.parquet: `uid`, `dt` and `aid` are never null",
                    "db/tie.parquet: `aid` is null exactly when `uid` is null", tie_shift))
})

agree_check <- function(path, columns = "`uid_reason`") {
  sprintf("%s: no two rows with a non-null `uid` agree in every column other than %s", path, columns)
}

test_that("after the raw stage, rows of one uid that agree outside uid_reason and keyed_vary fail", {
  keyless <- sources
  keyless[[2L]]$unique <- NULL
  keyed <- "db/stages/keyed/contact.parquet"
  event <- "db/contact.parquet"
  # The first row again, with another `uid_reason`.
  reason <- function(frame) pl$concat(frame, set_value("uid_reason", 1L, "clear_employee")(frame$head(1L)))
  expect_failures(setNames(list(reason, reason), c(keyed, event)),
                  c(agree_check(keyed), agree_check(event), row_count), specs = keyless)
  # The first row again in another role: with `role` in `keyed_vary`, it agrees
  # in every other column. Without, only the row count fails.
  role <- function(frame) pl$concat(frame, set_value("role", 1L, "z")(frame$head(1L)))
  varying <- keyless
  varying[[2L]]$keyed_vary <- "role"
  expect_failures(setNames(list(role, role), c(keyed, event)),
                  c(agree_check(keyed, "`uid_reason` and `role`"),
                    agree_check(event, "`uid_reason` and `role`"), row_count), specs = varying)
  expect_failures(setNames(list(role, role), c(keyed, event)), row_count, specs = keyless)
  # Rows with a null uid are never compared.
  unresolved <- function(frame) pl$concat(frame, set_value("uid_reason", 1L, "incomplete_officer_key")(frame$slice(2L, 1L)))
  expect_failures(setNames(list(unresolved, unresolved), c(keyed, event)), row_count, specs = varying)
})

test_that("a unique key with uid holds among the rows with a uid, from the keyed stage on", {
  resolved <- sources
  resolved[[2L]]$unique <- c("contact_id", "role", "uid")
  counts <- list(contact = c(source = 5, raw = 0, variants = 0, keyed = 0, keyed_variants = 0))
  # An unresolved officer listed twice in one role on one card, under another
  # name in the raw stage.
  third <- function(frame) frame$slice(2L, 1L)
  unresolved <- list(
    "db/stages/raw/contact.parquet" = function(frame) pl$concat(frame, set_value("last_name", 1L, "OTHER")(third(frame))),
    "db/stages/keyed/contact.parquet" = function(frame) pl$concat(frame, third(frame)),
    "db/contact.parquet" = function(frame) pl$concat(frame, third(frame))
  )
  root <- fixture(unresolved)
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs = resolved, counts = counts)
  expect_identical(failures(result), character())
  key <- "unique key (contact_id, role, uid) holds among the rows with a non-null `uid`"
  checks <- result$checks
  expect_identical(checks$table[checks$check == key], c("db/stages/keyed/contact.parquet", "db/contact.parquet"))
  expect_equal(checks$checked[checks$check == key], c(3, 3))
  # Fully duplicate rows include the unresolved rows outside the key.
  expect_equal(result$facts$duplicates[grepl("contact", result$facts$table)], c(0, 1, 1))
  # The same rows break a key without uid at every stage.
  expect_failures(unresolved, sprintf("%s: unique key (contact_id, role) holds",
                                      c("db/stages/raw/contact.parquet", "db/stages/keyed/contact.parquet",
                                        "db/contact.parquet")),
                  counts = counts)
  # A resolved officer listed twice in one role, a minute apart, breaks it.
  later <- function(frame) {
    pl$concat(frame, frame$head(1L)$with_columns(pl$col("dt")$add(pl$duration(minutes = 1))))
  }
  expect_failures(setNames(rep(list(later), 3L), names(unresolved)),
                  sprintf("%s: %s", c("db/stages/keyed/contact.parquet", "db/contact.parquet"), key),
                  specs = resolved, counts = counts)
})

test_that("a source with releases checks its releases, their agreement and the rows its rule keeps", {
  # The first card in releases r3 and r2, with two officers, and the others
  # in r1, at the places `place`.
  released <- sources
  released[[2L]]$releases <- list(column = "release", order = c("r3", "r2", "r1"), officer = "role",
                                  agree = "place")
  counts <- list(contact = c(removed$contact, superseded = 0))
  paths <- c("db/stages/raw/contact.parquet", "db/stages/keyed/contact.parquet", "db/contact.parquet")
  stages <- function(edit = function(frame) frame, raw = edit) {
    stats::setNames(list(raw, edit, edit), paths)
  }
  with_release <- function(release = c("r3", "r2", "r1", "r1"), place = c("p1", "p1", "p2", "p3")) {
    function(frame) frame$with_columns(pl$Series("release", release), pl$Series("place", place))
  }
  then <- function(first, second) function(frame) second(first(frame))
  root <- fixture(stages(with_release()))
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, released, counts)
  expect_identical(failures(result), character())
  facts <- stats::setNames(result$releases$value, result$releases$fact)
  expect_identical(unname(facts[c(
    "`contact`: rows of db/stages/raw/contact.parquet with `release` `r1`",
    "`contact`: rows superseded by the release rule",
    "`contact`: rows of db/contact.parquet with `release` `r3`",
    "`contact`: `contact_id` values with 1 row in db/contact.parquet",
    "`contact`: `contact_id` values with 2 rows in db/contact.parquet",
    "`contact`: rows of db/contact.parquet with a null `uid`"
  )]), c("2", "0", "1", "2", "1", "1"))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = released, root = root, removed = counts))
  expect_true("## Releases" %in% readLines(out))
  # Without the rule, there are no release facts, and without the rows it
  # superseded the checks cannot run.
  expect_identical(run(root)$releases, NULL)
  expect_error(run(root, released), "rows removed from distinct source contact are not given")

  raw <- paths[[1L]]
  agree <- paste(raw, "the rows of one `contact_id` agree in `place`, null equal to null", sep = ": ")
  # A null place agrees with a null place, not with a value.
  nulls <- fixture(stages(with_release(place = c(NA, NA, "p2", "p3"))))
  expect_identical(failures(run(nulls, released, counts)), character())
  unlink(nulls, recursive = TRUE)
  expect_failures(stages(with_release(place = c(NA, "p1", "p2", "p3"))), agree, released, counts)
  # A release outside the order, and a card twice in one release.
  expect_failures(stages(with_release(c("r3", "r2", "r9", "r1"))),
                  paste(raw, "`release` is one of `r3`, `r2` or `r1`", sep = ": "), released, counts)
  expect_failures(stages(with_release(c("r3", "r3", "r1", "r1"))),
                  paste(raw, "(`contact_id`, `release`) is unique", sep = ": "), released, counts)
  # A card that the later stages lack.
  renamed <- then(with_release(), set_value("contact_id", 4L, "c4"))
  expect_failures(stages(renamed, with_release()),
                  sprintf("%s: every `contact_id` of %s has a row", paths[-1L], raw), released, counts)
  # The unresolved card is a third release of the first, beside its resolved rows.
  beside <- then(with_release(place = c("p1", "p1", "p1", "p3")),
                 then(set_value("contact_id", 3L, "c1"), set_value("role", 3L, "c")))
  expect_failures(stages(beside),
                  sprintf("%s: a row with a null `uid` is the only row of its `contact_id`", paths[-1L]),
                  released, counts)
  # The rows the rule superseded enter the row counts.
  expect_failures(stages(with_release()),
                  paste("contact stages: row count is equal at the raw, keyed and event stages, net of the",
                        "rows that the release rule superseded and the rows with a non-null `uid` that the",
                        "keyed stage removed as exact repeats or collapsed as variants"),
                  released, list(contact = c(removed$contact, superseded = 1)))
})

test_that("a source of changes checks the end of each window and counts its changes", {
  # Three officers: the first changes twice on one day and then from a value
  # it never had, the third changes without a `grade_from`, and one row has no
  # uid.
  grade <- list(name = "grade", key = "regular", event = FALSE, order = c("uid", "dt_start"),
                changes = list(date = "dt_start", end = "dt_end", from = "grade_from", to = "grade"))
  specs <- c(sources, list(grade))
  keyed <- pl$DataFrame(
    grade_from = c(NA, "P1", "P1", "X", NA, NA, NA, NA),
    grade = c("P1", "P2", "D", "P3", "P1", "P1", "P2", NA),
    dt_start = as.Date(c("2001-01-01", "2005-06-01", "2005-06-01", "2010-01-01", "2003-01-01", "2002-01-01",
                         "2004-01-01", "2004-01-01")),
    dt_end = as.Date(c("2005-05-31", "2009-12-31", "2009-12-31", NA, NA, "2003-12-31", NA, NA)),
    uid = c(id16(c(1, 1, 1, 1, 2, 3, 3)), NA),
    uid_status = c(rep("resolved", 7L), "unmatched"),
    uid_reason = c(rep("officer_profile", 7L), "no_officer_candidate")
  )
  build <- function(edit = function(frame) frame) {
    root <- fixture()
    write_at(keyed$select("grade_from", "grade", "dt_start", pl$lit("ONE")$alias("last_name")), root,
             "db/stages/raw/grade.parquet")
    write_at(edit(keyed), root, "db/grade.parquet")
    root
  }
  check <- paste("db/grade.parquet: `dt_end` is the day before the next later `dt_start` of a row with the",
                 "row's `uid`, and null on the officer's last `dt_start` and on the rows without a `uid` or a",
                 "`dt_start`")
  of_check <- function(result) {
    checks <- result$checks
    row <- checks[paste(checks$table, checks$check, sep = ": ") == check, ]
    c(row$checked, row$failed)
  }
  root <- build()
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs)
  expect_identical(failures(result), character())
  expect_equal(of_check(result), c(8, 0))
  expect_identical(result$changes$value, c("7", "4", "3", "2", "1", "4", "2", "1", "1", "1", "5"))
  expect_identical(result$changes$fact[c(7L, 9L)],
                   c("`grade`: of them, `grade_from` is a `grade` of the changes on the previous date",
                     "`grade`: of them, without a `grade_from`"))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = specs, root = root, removed = removed))
  expect_true(all(c("## Changes", "| `grade`: rows with a `uid` | 7 |",
                    "| `grade`: pairs of `uid` and `dt_start` with two or more rows | 1 |") %in% readLines(out)))
  # Without a source of changes, there are no change facts.
  expect_identical(run(root)$changes, NULL)

  # An end on the officer's last date, an end on the next change's date, a
  # change that ends apart from the other change of its day, an end without a
  # uid, a missing end, and ends that belong to another officer.
  cases <- list(
    list(edit = set_value("dt_end", 4L, as.Date("2011-01-01")), failed = 1),
    list(edit = set_value("dt_end", 2L, as.Date("2010-01-01")), failed = 1),
    list(edit = set_value("dt_end", 3L, as.Date("2005-06-01")), failed = 1),
    list(edit = set_value("dt_end", 8L, as.Date("2005-01-01")), failed = 1),
    list(edit = set_value("dt_end", 1L, as.Date(NA)), failed = 1),
    list(edit = set_value("uid", 7L, id16(2)), failed = 2)
  )
  for (case in cases) {
    doctored <- build(case$edit)
    result <- run(doctored, specs)
    expect_identical(failures(result), check)
    expect_equal(of_check(result), c(8, case$failed))
    unlink(doctored, recursive = TRUE)
  }
  missing <- build(function(frame) frame$drop("dt_end"))
  expect_identical(failures(run(missing, specs)), paste(check, "(column `dt_end` is missing)"))
  unlink(missing, recursive = TRUE)
})

test_that("a source of intervals checks its as-of date and counts its released windows", {
  # The first officer's windows meet the next on the day after, on the end
  # day and before the end, one ends the day before it starts and shares its
  # start with an open window; the second has a one-day window, a gap, an
  # open window without a value and a later window; one row has no uid and no
  # dates, one no start, and two without a uid share a start. The rows are
  # out of order.
  post <- list(name = "post", key = "regular", event = FALSE, order = c("uid", "dt_start"),
               intervals = list(start = "dt_start", end = "dt_end", value = "post", as_of = "2016-10-12"))
  specs <- c(sources, list(post))
  keyed <- pl$DataFrame(
    post = c("C", "A", "D", NA, "B", "A", "C", "B", "A", "E", "A", "B"),
    dt_start = as.Date(c("2002-06-30", "2001-01-01", "2002-12-01", "2007-01-01", "2002-01-01", "2005-01-01",
                         "2002-12-01", "2008-01-01", NA, NA, "2001-01-01", "2001-01-01")),
    dt_end = as.Date(c("2002-12-31", "2001-12-31", NA, NA, "2002-06-30", "2005-01-01", "2002-11-30",
                       "2009-01-01", NA, "2003-01-01", "2001-06-30", NA)),
    uid = c(id16(c(1, 1, 1, 2, 1, 2, 1, 2)), NA, id16(3), NA, NA),
    uid_status = c(rep("resolved", 8L), "unmatched", "resolved", "unmatched", "unmatched"),
    uid_reason = c(rep("officer_profile", 8L), "no_officer_candidate", "officer_profile",
                   rep("no_officer_candidate", 2L))
  )
  build <- function(edit = function(frame) frame) {
    root <- fixture()
    write_at(keyed$select("post", "dt_start", "dt_end", pl$lit("ONE")$alias("last_name")), root,
             "db/stages/raw/post.parquet")
    write_at(edit(keyed), root, "db/post.parquet")
    root
  }
  check <- "db/post.parquet: no `dt_start` or `dt_end` is after 2016-10-12, the `as_of` of the release"
  of_check <- function(result) {
    checks <- result$checks
    row <- checks[paste(checks$table, checks$check, sep = ": ") == check, ]
    c(row$checked, row$failed)
  }
  root <- build()
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs)
  expect_identical(failures(result), character())
  expect_equal(of_check(result), c(12, 0))
  expect_identical(result$intervals$value,
                   c("9", "2", "4", "1", "1", "1", "1", "1", "2", "1", "6", "1", "2", "1", "1", "1"))
  expect_identical(result$intervals$fact[c(3L, 7L, 11L, 16L)],
                   c("`post`: rows without a `dt_end`: open windows",
                     "`post`: of them, `dt_end` is the day before `dt_start`",
                     "`post`: pairs of consecutive windows of one `uid`, by `dt_start`",
                     "`post`: of them, the next starts later than the day after the first's `dt_end`"))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = specs, root = root, removed = removed))
  expect_true(all(c("## Intervals", "| `post`: rows with a `uid` | 9 |",
                    "| `post`: pairs of `uid` and `dt_start` with two or more rows | 1 |") %in% readLines(out)))
  # Without a source of intervals, there are no interval facts.
  expect_identical(run(root)$intervals, NULL)

  # A start after the as-of date, an end after it, and both on one row.
  cases <- list(
    list(edit = set_value("dt_start", 10L, as.Date("2016-10-13")), failed = 1),
    list(edit = set_value("dt_end", 8L, as.Date("2017-01-01")), failed = 1),
    list(edit = function(frame) {
      set_value("dt_end", 4L, as.Date("2020-01-01"))(set_value("dt_start", 4L, as.Date("2019-01-01"))(frame))
    }, failed = 1)
  )
  for (case in cases) {
    doctored <- build(case$edit)
    result <- run(doctored, specs)
    expect_identical(failures(result), check)
    expect_equal(of_check(result), c(12, case$failed))
    unlink(doctored, recursive = TRUE)
  }
  # The as-of date itself is not after it.
  edge <- build(set_value("dt_end", 8L, as.Date("2016-10-12")))
  expect_identical(failures(run(edge, specs)), character())
  unlink(edge, recursive = TRUE)
  missing <- build(function(frame) frame$drop("post"))
  expect_identical(failures(run(missing, specs)), paste(check, "(column `post` is missing)"))
  unlink(missing, recursive = TRUE)
})

test_that("a source of released windows and later changes checks and counts each release apart", {
  # The released windows of `old` and the changes of `new`, whose windows end
  # the day before the next change. The first officer's open window is
  # followed by two changes, the first from its post; the second officer's two
  # windows share their latest start, one open, and its change starts from a
  # post of neither; the third officer's closed window is followed by a change
  # without a `post_from` and a later one. Each release has a row without a
  # uid. The changes are dated after the as-of date of `old`. The rows are out
  # of order.
  post <- list(name = "post", key = "regular", event = FALSE, order = c("uid", "dt_start"),
               changes = list(date = "dt_start", end = "dt_end", from = "post_from", to = "post",
                              where = list(release = "new")),
               intervals = list(start = "dt_start", end = "dt_end", value = "post", as_of = "2016-10-12",
                                where = list(release = "old")))
  specs <- c(sources, list(post))
  keyed <- pl$DataFrame(
    release = c("new", "old", "old", "new", "new", "old", "old", "new", "old", "new", "new", "old"),
    post_from = c("C", NA, NA, "B", "X", NA, NA, "G", NA, NA, "A", NA),
    post = c("D", "A", "B", "C", "F", "A", "E", "H", "A", "G", "B", "C"),
    dt_start = as.Date(c("2017-07-01", "2001-01-01", "2002-01-01", "2017-03-01", "2018-01-01", "2003-01-01",
                         "2003-01-01", "2020-01-01", "2004-01-01", "2019-01-01", "2018-05-01", "2001-01-01")),
    dt_end = as.Date(c(NA, "2001-12-31", NA, "2017-06-30", NA, NA, "2002-12-31", NA, "2010-01-01", "2019-12-31",
                       NA, NA)),
    uid = c(id16(c(1, 1, 1, 1, 2, 2, 2, 3, 3, 3)), NA, NA),
    uid_status = c(rep("resolved", 10L), "unmatched", "unmatched"),
    uid_reason = c(rep("officer_profile", 10L), rep("no_officer_candidate", 2L))
  )
  build <- function(edit = function(frame) frame) {
    root <- fixture()
    write_at(keyed$select("release", "post", "dt_start", pl$lit("ONE")$alias("last_name")), root,
             "db/stages/raw/post.parquet")
    write_at(edit(keyed), root, "db/post.parquet")
    root
  }
  ends <- paste("db/post.parquet: `dt_end` is the day before the next later `dt_start` of a row with the row's",
                "`uid`, and null on the officer's last `dt_start` and on the rows without a `uid` or a",
                "`dt_start`, among the rows whose `release` is `new`")
  late <- paste("db/post.parquet: no `dt_start` or `dt_end` is after 2016-10-12, the `as_of` of the release,",
                "among the rows whose `release` is `old`")
  of_check <- function(result, check) {
    checks <- result$checks
    row <- checks[paste(checks$table, checks$check, sep = ": ") == check, ]
    c(row$checked, row$failed)
  }
  root <- build()
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs)
  expect_identical(failures(result), character())
  expect_equal(of_check(result, ends), c(6, 0))
  expect_equal(of_check(result, late), c(6, 0))
  expect_identical(result$changes$value,
                   c("6", "5", "2", "3", "0", "0", "2", "2", "0", "0", "0", "1", "5", "2", "3", "1", "1", "1"))
  expect_identical(result$changes$fact[c(1L, 2L, 13L, 14L, 15L, 16L, 17L, 18L)], c(
    "`post`: rows whose `release` is `new`: the changes",
    "`post`: rows with a `uid`",
    "`post`: other rows with a `uid` and a `dt_start`",
    "`post`: of them, without a `dt_end` and followed by a later change of their `uid`",
    "`post`: first changes of a `uid` after its other rows: the changes on its first `dt_start` of a change",
    "`post`: of them, `post_from` is a `post` of the `uid`'s other rows on their latest `dt_start` before the change",
    "`post`: of them, `post_from` differs from every such `post`",
    "`post`: of them, without a `post_from`"
  ))
  expect_identical(result$intervals$value,
                   c("6", "5", "0", "3", "0", "0", "1", "1", "0", "2", "1", "2", "0", "2", "0", "0", "0"))
  expect_identical(result$intervals$fact[1:2],
                   c("`post`: rows whose `release` is `old`: the windows", "`post`: rows with a `uid`"))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = specs, root = root, removed = removed))
  expect_true(all(c("| `post`: rows whose `release` is `new`: the changes | 6 |",
                    "| `post`: rows whose `release` is `old`: the windows | 6 |") %in% readLines(out)))

  # A change that ends on the next change rather than the day before, and one
  # that ends apart from it fail; a released window's end and a change's date
  # after the as-of date of `old` do not; a released window after it does.
  cases <- list(
    list(edit = set_value("dt_end", 4L, as.Date("2017-07-01")), failed = c(1, 0)),
    list(edit = set_value("dt_end", 10L, as.Date("2019-06-30")), failed = c(1, 0)),
    list(edit = set_value("dt_end", 2L, as.Date("2001-06-30")), failed = c(0, 0)),
    list(edit = set_value("dt_end", 3L, as.Date("2017-02-28")), failed = c(0, 1)),
    list(edit = set_value("dt_start", 12L, as.Date("2016-10-13")), failed = c(0, 1))
  )
  for (case in cases) {
    doctored <- build(case$edit)
    result <- run(doctored, specs)
    expect_identical(failures(result), c(ends, late)[case$failed > 0])
    expect_equal(c(of_check(result, ends)[[2L]], of_check(result, late)[[2L]]), case$failed)
    unlink(doctored, recursive = TRUE)
  }
  missing <- build(function(frame) frame$drop("release"))
  expect_identical(failures(run(missing, specs)),
                   paste(c(ends, late), "(column `release` is missing)"))
  unlink(missing, recursive = TRUE)
})

test_that("changes that close the released open windows check the closing and allow its ends", {
  # The released windows of `old` and the changes of `new`. The first officer's
  # open window closes the day before its first change, and its window
  # without a start stays open; both open windows of the second officer close
  # the day before its one change; the third officer has no change, and its
  # open window stays open, as does the open window without a uid.
  post <- list(name = "post", key = "regular", event = FALSE, order = c("uid", "dt_start"),
               changes = list(date = "dt_start", end = "dt_end", from = "post_from", to = "post",
                              where = list(release = "new"), close = TRUE),
               intervals = list(start = "dt_start", end = "dt_end", value = "post", as_of = "2016-10-12",
                                where = list(release = "old")))
  specs <- c(sources, list(post))
  keyed <- pl$DataFrame(
    release = c("old", "old", "new", "new", "old", "old", "new", "old", "old", "old", "new"),
    post_from = c(NA, NA, "B", "C", NA, NA, "X", NA, NA, NA, "A"),
    post = c("A", "B", "C", "D", "A", "E", "F", "G", "H", "C", "B"),
    dt_start = as.Date(c("2001-01-01", "2002-01-01", "2017-03-01", "2017-07-01", "2003-01-01", "2005-01-01",
                         "2018-01-01", "2004-01-01", NA, "2001-01-01", "2018-05-01")),
    dt_end = as.Date(c("2001-12-31", "2017-02-28", "2017-06-30", NA, "2017-12-31", "2017-12-31", NA, NA, NA, NA,
                       NA)),
    uid = c(id16(c(1, 1, 1, 1, 2, 2, 2, 3, 1)), NA, NA),
    uid_status = c(rep("resolved", 9L), "unmatched", "unmatched"),
    uid_reason = c(rep("officer_profile", 9L), rep("no_officer_candidate", 2L))
  )
  build <- function(edit = function(frame) frame) {
    root <- fixture()
    write_at(keyed$select("release", "post", "dt_start", pl$lit("ONE")$alias("last_name")), root,
             "db/stages/raw/post.parquet")
    write_at(edit(keyed), root, "db/post.parquet")
    root
  }
  ends <- paste("db/post.parquet: `dt_end` is the day before the next later `dt_start` of a row with the row's",
                "`uid`, and null on the officer's last `dt_start` and on the rows without a `uid` or a",
                "`dt_start`, among the rows whose `release` is `new`")
  closing <- paste("db/post.parquet: every row with a `uid` and a `dt_start` that is not a change has a `dt_end`",
                   "when its `uid` has a change, as the day before the first change closes an open window, the",
                   "changes being the rows whose `release` is `new`")
  late <- paste("db/post.parquet: no `dt_start` or `dt_end` is after 2016-10-12, the `as_of` of the release, but",
                "the `dt_end` of a row with a `uid` and a `dt_start`, the day before the first change of its `uid`,",
                "among the rows whose `release` is `old`")
  of_check <- function(result, check) {
    checks <- result$checks
    row <- checks[paste(checks$table, checks$check, sep = ": ") == check, ]
    c(row$checked, row$failed)
  }
  root <- build()
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs)
  expect_identical(failures(result), character())
  expect_equal(of_check(result, ends), c(4, 0))
  expect_equal(of_check(result, closing), c(4, 0))
  expect_equal(of_check(result, late), c(7, 0))
  # No other row is left open once a change follows it.
  expect_identical(result$changes$value[14L], "0")
  n <- length(result$intervals$value)
  expect_identical(result$intervals$value[c(4L, n - 3L, n - 2L, n - 1L, n)], c("3", "3", "3", "2", "1"))
  expect_identical(result$intervals$fact[(n - 3L):n], c(
    "`post`: rows whose `dt_end` is the day before the first change of their `uid`: windows the change closes",
    "`post`: of them, `dt_end` is after 2016-10-12, the `as_of`",
    "`post`: `uid`s with a window that their first change closes",
    "`post`: of them, with two or more such windows"
  ))

  # An open window that a change follows fails the closing check. An end after
  # the as-of date fails on the change's own date, on a window without a start,
  # of an officer without a change and of a row without a uid; an end on or
  # before the as-of date passes as released.
  cases <- list(
    list(edit = set_value("dt_end", 2L, NA), failed = c(0, 1, 0)),
    list(edit = set_value("dt_end", 6L, NA), failed = c(0, 1, 0)),
    list(edit = set_value("dt_end", 2L, as.Date("2017-03-01")), failed = c(0, 0, 1)),
    list(edit = set_value("dt_end", 9L, as.Date("2017-02-28")), failed = c(0, 0, 1)),
    list(edit = set_value("dt_end", 8L, as.Date("2017-02-28")), failed = c(0, 0, 1)),
    list(edit = set_value("dt_end", 10L, as.Date("2017-02-28")), failed = c(0, 0, 1)),
    list(edit = set_value("dt_end", 2L, as.Date("2009-06-30")), failed = c(0, 0, 0))
  )
  for (case in cases) {
    doctored <- build(case$edit)
    result <- run(doctored, specs)
    expect_identical(failures(result), c(ends, closing, late)[case$failed > 0])
    expect_equal(c(of_check(result, ends)[[2L]], of_check(result, closing)[[2L]], of_check(result, late)[[2L]]),
                 case$failed)
    unlink(doctored, recursive = TRUE)
  }
  missing <- build(function(frame) frame$drop("release"))
  expect_identical(failures(run(missing, specs)),
                   paste(c(ends, closing, late), "(column `release` is missing)"))
  unlink(missing, recursive = TRUE)
})

test_that("a reference to another source fails on a value that source lacks, or a null", {
  parent <- list(name = "parent", key = "none", event = FALSE, order = "parent_id", unique = "parent_id")
  child <- list(name = "child", key = "none", event = FALSE, order = c("parent_id", "item"),
                references = c(parent = "parent_id"))
  specs <- c(sources, list(parent, child))
  check <- "db/child.parquet: every `parent_id` is in db/parent.parquet"
  for (case in list(list(values = c("p1", "p2", "p1"), failed = 0), list(values = c("p1", "p3", NA), failed = 2))) {
    root <- fixture()
    write_at(pl$DataFrame(parent_id = c("p1", "p2")), root, "db/parent.parquet")
    write_at(pl$DataFrame(parent_id = case$values, item = 1:3), root, "db/child.parquet")
    result <- run(root, specs)
    checks <- result$checks
    row <- checks[paste(checks$table, checks$check, sep = ": ") == check, ]
    expect_identical(nrow(row), 1L)
    expect_equal(c(row$checked, row$failed), c(3, case$failed))
    expect_identical(failures(result), if (case$failed) check else character())
    unlink(root, recursive = TRUE)
  }
})

test_that("the importer counts of a source declared tally are required and listed, in their order", {
  counted <- sources
  counted[[3L]]$tally <- TRUE
  root <- fixture()
  on.exit(unlink(root, recursive = TRUE))
  expect_error(run(root, counted), "The counts of source beat, which declares `tally`, are not given.",
               fixed = TRUE)
  counts <- list(beat = c(`r2: rows read` = 3, `r2: rows left out` = 1, `r1: rows read` = 12345))
  result <- integrity$check(counted, root = root, removed = removed, tallies = counts)
  expect_identical(failures(result), character())
  expect_identical(result$tallies$fact, c("`beat`: r2: rows read", "`beat`: r2: rows left out",
                                          "`beat`: r1: rows read"))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = counted, root = root, removed = removed,
                                           tallies = counts))
  lines <- readLines(out)
  expect_true(all(c("## Importer counts", "| `beat`: r2: rows left out | 1 |", "| `beat`: r1: rows read | 12,345 |")
                  %in% lines))
  # Without a source declared tally, there is no such section.
  expect_identical(run(root)$tallies, NULL)
  utils::capture.output(integrity$validate(out, sources = sources, root = root, removed = removed))
  expect_true(!"## Importer counts" %in% readLines(out))
})

test_that("the force reports of complaint_force are checked on the rows from the force file only", {
  # The declared complaint_force reference to force, beside a force table
  # that only holds its identifier.
  link <- Find(function(s) identical(s$name, "complaint_force"), spec$sources())
  link$references <- link$references["force"]
  force <- list(name = "force", key = "none", event = FALSE, order = "force_id", id = "force_id",
                unique = "force_id")
  specs <- c(sources, list(force, link))
  check <- paste("db/complaint_force.parquet: every `force_id` is in db/force.parquet, among the rows",
                 "whose `source` is `force` or `both`")
  pairs <- function(force_id) {
    pl$DataFrame(complaint_id = c("c1", "c2", "c3", "c4"), system = "clear", force_id = force_id,
                 cb = NA_character_, rd = NA_character_, source = c("force", "both", "complaint", "force"))
  }
  # A report that the force table lacks fails on a row from the force file,
  # or a null, and not on a row from the case file alone.
  cases <- list(list(force_id = c("f1", "f2", "f9", "f1"), failed = 0),
                list(force_id = c("f1", "f2", "f9", "f8"), failed = 1),
                list(force_id = c(NA, "f9", "f1", "f2"), failed = 2))
  for (case in cases) {
    root <- fixture()
    write_at(pl$DataFrame(force_id = c("f1", "f2")), root, "db/force.parquet")
    write_at(pairs(case$force_id), root, "db/complaint_force.parquet")
    result <- run(root, specs)
    checks <- result$checks
    row <- checks[paste(checks$table, checks$check, sep = ": ") == check, ]
    expect_identical(nrow(row), 1L)
    expect_equal(c(row$checked, row$failed), c(3, case$failed))
    expect_identical(failures(result), if (case$failed) check else character())
    unlink(root, recursive = TRUE)
  }
  # Without `source`, the check reports the column as missing.
  root <- fixture()
  write_at(pl$DataFrame(force_id = c("f1", "f2")), root, "db/force.parquet")
  write_at(pairs(c("f1", "f2", "f9", "f1"))$drop("source"), root, "db/complaint_force.parquet")
  expect_identical(failures(run(root, specs)), paste(check, "(column `source` is missing)"))
  unlink(root, recursive = TRUE)
})
