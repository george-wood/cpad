options(box.path = normalizePath(if (file.exists("proc/integrity.R")) "." else ".."))
box::use(
  proc/aid, proc/integrity, proc/manifest, polars[pl],
  testthat[expect_equal, expect_error, expect_identical, expect_match, expect_true, test_that]
)

# A small database with one shift source, one event source that drops exact
# repeats and one source without a UID join, laid out by `proc/spec.R` under
# a temporary root. `removed` gives the event source's importer rows and the
# rows its raw and keyed stages dropped or collapsed, as `repeats$tally()`
# returns them.
sources <- list(
  list(name = "assignment", key = "regular", event = FALSE, shift = TRUE, personnel = TRUE,
       id = "assignment_row_id", unique = "assignment_row_id"),
  list(name = "contact", key = "regular", event = TRUE, distinct = TRUE, id = "contact_id",
       unique = c("contact_id", "role")),
  list(name = "beat", key = "none", event = FALSE)
)
removed <- list(contact = c(source = 4, raw = 0, variants = 0, keyed = 0))

uid <- function(i) sprintf("%016x", i)
aid24 <- function(i) sprintf("%024x", i)
at <- function(x) as.POSIXct(x, tz = "UTC")
naive <- function(frame, columns) {
  frame$with_columns(pl$col(columns)$dt$replace_time_zone(NULL))
}

tables <- function() {
  shift_start <- at(c("2020-01-01 08:00:00", "2020-01-01 08:00:00", "2020-01-01 20:00:00", "2020-01-01 08:00:00"))
  shift_end <- at(c("2020-01-01 16:00:00", "2020-01-01 16:00:00", "2020-01-02 04:00:00", "2020-01-01 16:00:00"))
  keyed_assignment <- naive(pl$DataFrame(
    assignment_row_id = aid24(101:104),
    star = c("1", "2", "3", "4"),
    dt_start = shift_start, dt_end = shift_end,
    uid = c(uid(1), uid(1), uid(2), NA),
    uid_status = c("resolved", "resolved", "resolved", "unmatched"),
    uid_reason = c("officer_profile", "officer_profile", "officer_profile", "no_officer_candidate"),
    aid = c(aid24(1), aid24(1), aid24(2), NA),
    present_for_duty = c(TRUE, TRUE, TRUE, TRUE)
  ), c("dt_start", "dt_end"))
  event_times <- at(c("2020-01-01 09:00:00", "2020-01-02 06:30:00", "2020-01-01 10:00:00", "2020-03-01 12:00:00"))
  raw_contact <- naive(pl$DataFrame(
    contact_id = c("c1", "c1", "c2", "c3"), role = c("a", "b", "a", "a"),
    dt = event_times, last_name = c("ONE", "TWO", "NONE", "ONE")
  ), "dt")
  keyed_contact <- raw_contact$drop("last_name")$with_columns(
    pl$Series("uid", c(uid(1), uid(2), NA, uid(1))),
    pl$Series("uid_status", c("resolved", "resolved", "unmatched", "resolved")),
    pl$Series("uid_reason", c("officer_profile", "officer_profile", "no_officer_candidate", "officer_profile"))
  )
  list(
    "private/officer.parquet" = pl$DataFrame(
      first_name = c("A", "B", "C", "C"), middle_initial = c(NA, "X", NA, "Y"),
      last_name = c("ONE", "TWO", "THREE", "THREE"),
      appointed = as.Date(c("2000-01-01", "2001-01-01", "2002-01-01", "2002-01-01")),
      yob = c(1970L, 1971L, NA, NA),
      uid = c(uid(1), uid(2), uid(3), NA),
      uid_reason = c("officer_profile", "officer_profile", "officer_profile", "conflicting_middle_initial"),
      uid_status = c("resolved", "resolved", "resolved", "ambiguous"),
      # One officer in assignment and contact, one only in contact, one in no
      # source and an unresolved alias.
      sources = list(c("assignment", "contact"), "contact", "derived", "assignment"),
      uid_sources = list(c("assignment", "contact"), "contact", character(), "assignment")
    ),
    "db/stages/raw/assignment.parquet" = naive(pl$DataFrame(
      assignment_row_id = aid24(101:104), last_name = c("ONE", "ONE", "TWO", "NONE"),
      star = c("1", "2", "3", "4"), dt_start = shift_start, dt_end = shift_end
    ), c("dt_start", "dt_end")),
    "db/stages/keyed/assignment.parquet" = keyed_assignment,
    "db/assignment.parquet" = keyed_assignment$slice(1L, 3L)$drop("assignment_row_id"),
    "db/stages/raw/contact.parquet" = raw_contact,
    "db/stages/keyed/contact.parquet" = keyed_contact,
    "db/contact.parquet" = keyed_contact$with_columns(
      pl$Series("aid", c(aid24(1), aid24(2), NA, NA)),
      pl$Series("aid_match_status", c("matched_strict", "matched_loose", "unresolved_uid",
                                      "no_eligible_assignment"))
    ),
    "db/beat.parquet" = pl$DataFrame(beat = c("11", "11"), unit = c("1", "1"))
  )
}

# Write the database under a new root, applying `edits` (functions of a
# DataFrame, named by path) first. Returns the root.
fixture <- function(edits = list()) {
  root <- tempfile("cpad-integrity-")
  frames <- tables()
  for (path in names(frames)) {
    frame <- frames[[path]]
    if (!is.null(edits[[path]])) frame <- edits[[path]](frame)
    dir.create(dirname(file.path(root, path)), recursive = TRUE, showWarnings = FALSE)
    frame$write_parquet(file.path(root, path))
  }
  root
}

run <- function(root, specs = sources, counts = removed) {
  integrity$check(specs, root = root, removed = counts)
}

failures <- function(result) {
  checks <- result$checks
  bad <- is.na(checks$failed) | checks$failed != 0
  paste(checks$table[bad], checks$check[bad], sep = ": ")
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
  # Two aliases of one officer: the union covers both, without the label.
  two <- function(frame) set_sources(3L, "derived", character())(set_value("uid", 3L, uid(2))(frame))
  expect_failures(setNames(list(two), path), union_rule)
  root <- fixture(setNames(list(function(frame) set_sources(3L, "derived", "contact")(two(frame))), path))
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
  us(pl$DataFrame(aid = aid24(1), uid = uid(1), dt_start = start, dt_end = end,
                  present_for_duty = TRUE), c("dt_start", "dt_end"))$write_parquet(shifts)
  edges <- c(
    start - window[["before"]], start - window[["before"]] - 1,
    end + window[["strict"]], end + window[["strict"]] + 1,
    end + window[["after"]], end + window[["after"]] + 1
  )
  us(pl$DataFrame(id = seq_along(edges), uid = uid(1), dt = edges), "dt")$write_parquet(events)
  linked <- as.data.frame(aid$join_asof(events, assignment_path = shifts)$sort("id")$collect())
  expect_identical(linked$aid, aid24(1)[c(1, NA, 1, 1, 1, NA)])
  expect_identical(linked$aid_match_status,
                   unname(statuses[c("strict", "no_shift", "strict", "loose", "loose", "no_shift")]))
})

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
  officer_3 <- set_value("uid", 4L, uid(3))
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
  # not eligible: officer 1 then has no eligible shift.
  shifts <- "db/assignment.parquet"
  expect_failures(setNames(list(set_value("present_for_duty", 1L, NA)), shifts),
                  c(records_check, nearby_check))
  instant <- function(frame) {
    first <- pl$int_range(pl$len())$eq(0L)
    frame$with_columns(pl$when(first)$then(pl$col("dt_start"))$otherwise(pl$col("dt_end"))$alias("dt_end"))
  }
  expect_failures(setNames(list(instant), shifts), c(records_check, nearby_check))
})

test_that("a malformed uid fails its format check", {
  expect_failures(
    list("db/stages/keyed/contact.parquet" = set_value("uid", 4L, "ZZZZZZZZZZZZZZZZ")),
    c("db/stages/keyed/contact.parquet: `uid` is null or 16 lowercase hex characters",
      "db/stages/keyed/contact.parquet: every `uid` is in the officer lookup")
  )
})

test_that("a uid missing from the officer lookup fails the officer link", {
  expect_failures(
    list("db/stages/keyed/contact.parquet" = set_value("uid", 4L, uid(9))),
    "db/stages/keyed/contact.parquet: every `uid` is in the officer lookup"
  )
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
      set_value("aid_match_status", 4L, "matched_strict")(set_value("aid", 4L, aid24(9))(frame))
    }),
    "db/contact.parquet: every non-null `aid` is a shift in db/assignment.parquet"
  )
})

test_that("an event linked to another officer's shift fails", {
  expect_failures(
    list("db/contact.parquet" = set_value("uid", 2L, uid(1))),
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
    paste0("db/contact.parquet: ", inside)
  )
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
                   "net of the repeats with a non-null `uid` removed at the keyed stage")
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
  counts <- list(contact = c(source = 5, raw = 1, variants = 0, keyed = 1))
  root <- fixture(edits)
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, counts = counts)
  expect_identical(failures(result), character())
  facts <- result$facts
  expect_equal(facts$removed[grepl("contact", facts$table)], c(1, 1, NA))
  expect_true(all(is.na(facts$removed[!grepl("contact", facts$table)])))
  expect_true(all(is.na(facts$variants)))
  out <- file.path(root, "validation.md")
  utils::capture.output(integrity$validate(out, sources = sources, root = root, removed = counts))
  expect_true("| db/stages/keyed/contact.parquet | 3 | 2 | 1 | — | 0 | 1 | — |" %in% readLines(out))

  # Unaccounted rows fail the exact count checks, which never loosen to bounds.
  expect_failures(edits, row_count,
                  counts = list(contact = c(source = 5, raw = 1, variants = 0, keyed = 0)))
  expect_failures(edits, importer_rows,
                  counts = list(contact = c(source = 4, raw = 1, variants = 0, keyed = 1)))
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
    specs = keyless, counts = list(contact = c(source = 5, raw = 0, variants = 0, keyed = 1))
  )
  expect_failures(
    list("db/stages/keyed/contact.parquet" = repeated(1L), "db/contact.parquet" = repeated(1L)),
    c("db/stages/keyed/contact.parquet: no row with a non-null `uid` repeats another row in every column",
      "db/contact.parquet: no row with a non-null `uid` repeats another row in every column",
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
  counts <- list(contact = c(source = 6, raw = 1, variants = 1, keyed = 0))
  root <- fixture()
  on.exit(unlink(root, recursive = TRUE))
  result <- run(root, specs = varying, counts = counts)
  expect_identical(failures(result), character())
  facts <- result$facts
  expect_equal(facts$variants[grepl("contact", facts$table)], c(1, NA, NA))
  collapsed <- paste("contact stages: the raw stage has the importer's rows less the exact repeats",
                     "removed and the rows collapsed as `last_name` variants")
  expect_true(collapsed %in% paste(result$checks$table, result$checks$check, sep = ": "))
  expect_failures(list(), collapsed, specs = varying,
                  counts = list(contact = c(source = 6, raw = 1, variants = 0, keyed = 0)))

  # Without a unique key, a raw row that differs from another only in
  # `last_name` fails on its own.
  varying[[2L]]$unique <- NULL
  expect_failures(
    list("db/stages/raw/contact.parquet" = function(frame) {
      pl$concat(frame, set_value("last_name", 1L, "OTHER")(frame$head(1L)))
    }),
    "db/stages/raw/contact.parquet: no two rows agree in every column other than `last_name`",
    specs = varying, counts = list(contact = c(source = 5, raw = 0, variants = 0, keyed = 1))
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
