options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  proc/officer, proc/spec,
  testthat[expect_error, expect_identical, expect_null, test_that]
)

# A source without a UID join and an event source with a regular UID join,
# each with the required fields only.
plain <- list(name = "plain", key = "none", event = FALSE, order = "x")
joined <- list(name = "joined", key = "regular", event = TRUE, order = c("dt", "joined_id"))
named <- function(sources) vapply(sources, function(s) s$name, character(1))

test_that("a source declares only the documented fields and every required one", {
  expect_error(spec$check_sources(list(c(plain, list(distinkt = TRUE)))),
               "source `plain` declares `distinkt`, which is not a field of a source", fixed = TRUE)
  for (field in c("event", "order")) {
    expect_error(spec$check_sources(list(plain[names(plain) != field])),
                 sprintf("source `plain` lacks the required field `%s`", field), fixed = TRUE)
  }
  expect_error(spec$check_sources(list(plain[names(plain) != "key"])), "source `plain` needs `key`",
               fixed = TRUE)
  expect_error(spec$check_sources(list(modifyList(joined, list(key = "asof")))),
               "source `joined` lacks the field `by`", fixed = TRUE)
  for (lookup in list("yes", "Complete", NA, c(TRUE, TRUE), c("complete", "complete"))) {
    expect_error(spec$check_sources(list(modifyList(plain, list(lookup = lookup)))),
                 "source `plain` declares `lookup`, which must be TRUE, FALSE or \"complete\"",
                 fixed = TRUE)
  }
  for (tally in list("yes", NA, c(TRUE, TRUE))) {
    expect_error(spec$check_sources(list(modifyList(plain, list(tally = tally)))),
                 "source `plain` declares `tally`, which must be TRUE or FALSE", fixed = TRUE)
  }
})

test_that("a source declared lookup = \"complete\" feeds the lookup with its complete aliases only", {
  complete <- modifyList(joined, list(name = "complete", lookup = "complete"))
  every <- modifyList(plain, list(lookup = TRUE))
  filled <- spec$check_sources(list(every, complete, joined))
  expect_identical(filled[[2L]]$lookup, "complete")
  expect_identical(named(spec$lookup_sources(filled)), c("plain", "complete"))
  expect_identical(spec$complete_sources(filled), "complete")
  expect_identical(spec$complete_sources(filled[c(1L, 3L)]), character())
})

test_that("only a distinct source declares vary and keyed_vary", {
  for (field in c("vary", "keyed_vary")) {
    declared <- c(joined, stats::setNames(list("star"), field))
    expect_error(spec$check_sources(list(declared)),
                 sprintf("source `joined` declares `%s` without `distinct = TRUE`", field), fixed = TRUE)
    distinct <- spec$check_sources(list(c(declared, list(distinct = TRUE))))
    expect_identical(distinct[[1L]][[field]], "star")
  }
})

test_that("a source with releases declares its rule with an identifier, a UID join and distinct", {
  rule <- list(column = "release", order = c("new", "old"), officer = "gender", agree = "dt")
  released <- c(joined, list(id = "joined_id", distinct = TRUE, releases = rule))
  expect_identical(spec$check_sources(list(released))[[1L]]$releases, rule)
  malformed <- "source `joined` declares `releases`, which must be a list of one `column`"
  for (bad in list(rule[-4L], c(rule, list(extra = "x")), modifyList(rule, list(order = c("new", "new"))),
                   modifyList(rule, list(column = c("a", "b"))), modifyList(rule, list(officer = character())))) {
    expect_error(spec$check_sources(list(c(joined, list(id = "joined_id", distinct = TRUE, releases = bad)))),
                 malformed, fixed = TRUE)
  }
  without <- "source `joined` declares `releases` without an `id`, a UID join and `distinct = TRUE`"
  for (field in c("id", "distinct")) {
    expect_error(spec$check_sources(list(released[names(released) != field])), without, fixed = TRUE)
  }
  expect_error(spec$check_sources(list(modifyList(released, list(key = "none")))), without, fixed = TRUE)
  # Force declares the rule, newest release first, and its officer and
  # agreement columns are report columns.
  force <- spec$get("force")
  expect_identical(force$releases$order, c("p583646", "p461899", "p456008", "p046360"))
  expect_identical(force$releases$agree, c("rd", "cb", "event", "dt", "beat"))
})

test_that("a source of changes declares four distinct columns and a UID join", {
  rule <- list(date = "dt_start", end = "dt_end", from = "grade_from", to = "grade")
  changing <- c(joined, list(changes = rule))
  expect_identical(spec$check_sources(list(changing))[[1L]]$changes, rule)
  # It may select the rows that are changes.
  scoped <- c(rule, list(where = list(release = "new", kind = c("a", "b"))))
  expect_identical(spec$check_sources(list(c(joined, list(changes = scoped))))[[1L]]$changes, scoped)
  # With `where`, it may close the open windows of the other rows, or say it
  # does not.
  for (close in c(TRUE, FALSE)) {
    closing <- c(scoped, list(close = close))
    expect_identical(spec$check_sources(list(c(joined, list(changes = closing))))[[1L]]$changes, closing)
  }
  malformed <- paste("source `joined` declares `changes`, which must be a list of four distinct columns:",
                     "`date`, `end`, `from` and `to`, and optionally `where`, a list of values named by distinct",
                     "columns, and with it `close`, TRUE or FALSE.")
  for (bad in list(rule[-2L], c(rule, list(extra = "x")), unlist(rule), modifyList(rule, list(end = "dt_start")),
                   modifyList(rule, list(from = c("a", "b"))), modifyList(rule, list(to = "")),
                   stats::setNames(rule, c("date", "stop", "from", "to")),
                   c(rule, list(day_before = TRUE)), c(rule, list(where = "new")),
                   c(rule, list(where = list())), c(rule, list(where = list("new"))),
                   c(rule, list(where = list(release = character()))), c(rule, list(where = list(release = NA))),
                   c(rule, list(where = list(release = "a", release = "b"))),
                   c(rule, list(where = list(release = "a"), where = list(release = "b"))),
                   c(rule, list(close = TRUE)), c(scoped, list(close = NA)), c(scoped, list(close = "yes")),
                   c(scoped, list(close = c(TRUE, TRUE))), c(scoped, list(close = TRUE, close = TRUE)))) {
    expect_error(spec$check_sources(list(c(joined, list(changes = bad)))), malformed, fixed = TRUE)
  }
  expect_error(spec$check_sources(list(modifyList(changing, list(key = "none")))),
               "source `joined` declares `changes` without a UID join", fixed = TRUE)
  # Rank declares the windows of its changes, on the name key alone.
  rank <- spec$get("rank")
  expect_identical(rank$changes, list(date = "dt_start", end = "dt_end", from = "rank_from", to = "rank"))
  expect_identical(rank$on, c("first_name", "middle_initial", "last_name"))
  expect_identical(rank$lookup, FALSE)
  expect_identical(spec$stage_path(rank, "keyed"), "db/rank.parquet")
})

test_that("a source of intervals declares three distinct columns, its as-of date and a UID join", {
  rule <- list(start = "dt_start", end = "dt_end", value = "post", as_of = "2016-10-12")
  spanning <- c(joined, list(intervals = rule))
  expect_identical(spec$check_sources(list(spanning))[[1L]]$intervals, rule)
  # It may select the rows that are windows.
  scoped <- c(rule, list(where = list(release = "old")))
  expect_identical(spec$check_sources(list(c(joined, list(intervals = scoped))))[[1L]]$intervals, scoped)
  malformed <- paste("source `joined` declares `intervals`, which must be a list of three distinct columns,",
                     "`start`, `end` and `value`, and the date `as_of` as \"YYYY-MM-DD\", and optionally `where`,",
                     "a list of values named by distinct columns.")
  for (bad in list(rule[-4L], c(rule, list(extra = "x")), unlist(rule), modifyList(rule, list(end = "dt_start")),
                   modifyList(rule, list(value = c("a", "b"))), modifyList(rule, list(start = "")),
                   modifyList(rule, list(as_of = "2016/10/12")), modifyList(rule, list(as_of = "2016-02-30")),
                   modifyList(rule, list(as_of = "2016-10-12 x")),
                   modifyList(rule, list(as_of = as.Date("2016-10-12"))),
                   stats::setNames(rule, c("start", "stop", "value", "as_of")),
                   c(rule, list(day_before = TRUE)), c(rule, list(where = "old")),
                   c(rule, list(where = list(release = ""))), c(scoped, list(close = TRUE)))) {
    expect_error(spec$check_sources(list(c(joined, list(intervals = bad)))), malformed, fixed = TRUE)
  }
  expect_error(spec$check_sources(list(modifyList(spanning, list(key = "none")))),
               "source `joined` declares `intervals` without a UID join", fixed = TRUE)
})

test_that("the defaults are filled once and the selectors read them", {
  filled <- spec$check_sources(list(plain, joined))
  expect_identical(filled[[1L]][c("shift", "distinct", "personnel", "lookup", "tally", "vary", "keyed_vary")],
                   list(shift = FALSE, distinct = FALSE, personnel = FALSE, lookup = FALSE, tally = FALSE,
                        vary = character(), keyed_vary = character()))
  expect_null(filled[[1L]]$on)
  expect_identical(filled[[2L]]$on, officer$key())
  expect_identical(spec$check_sources(filled), filled)
  expect_identical(named(spec$event_sources(filled)), "joined")
  expect_identical(spec$lookup_sources(filled), list())
  expect_error(spec$shift_source(filled), "exactly one source with a shift stage, not 0", fixed = TRUE)
  expect_null(spec$force_source(filled))

  # The pipeline's sources: the eight sources of the officer lookup, of
  # which the accused officers of complaints add only complete aliases, the
  # event sources and the one shift source.
  expect_identical(named(spec$lookup_sources()),
                   c("arrest", "assignment", "award", "complaint_accused", "force", "military", "roster",
                     "stop"))
  expect_identical(spec$complete_sources(), "complaint_accused")
  expect_identical(named(spec$event_sources()),
                   c("arrest", "complaint_accused", "contact", "force", "force_public", "stop", "stop_report"))
  expect_identical(named(spec$member_sources()), c("stop", "stop_report"))
  expect_identical(spec$arrest_source()$name, "arrest")
  expect_identical(spec$member_path(), "db/stop_member.parquet")
  expect_identical(spec$member_names_path(), "private/stop_member.parquet")
  expect_identical(spec$shift_source()$name, "assignment")
  expect_identical(spec$force_source()$name, "force")
  expect_identical(spec$accused_source()$name, "complaint_accused")
  expect_null(spec$accused_source(filled))
  expect_identical(spec$officer_path(), "private/officer.parquet")
  expect_identical(spec$officer_table_path(), "db/officer.parquet")
  expect_identical(spec$registry_path(), "private/officer-uid-registry.csv")
})

test_that("a source's last stage writes its final table and its other stages db/stages/", {
  path <- function(s) {
    vapply(spec$stages(s), function(stage) spec$stage_path(s, stage), "", USE.NAMES = FALSE)
  }
  filled <- spec$check_sources(list(plain, joined))
  expect_identical(path(filled[[1L]]), "db/plain.parquet")
  expect_identical(path(filled[[2L]]),
                   c("db/stages/raw/joined.parquet", "db/stages/keyed/joined.parquet",
                     "db/joined.parquet"))
  # An event stage before a shift stage is not the last stage.
  both <- spec$check_sources(list(modifyList(joined, list(shift = TRUE))))[[1L]]
  expect_identical(path(both)[3:4], c("db/stages/event/joined.parquet", "db/joined.parquet"))
  # The badge history stands in for the badge roster's final table, and the
  # officer table for roster's.
  expect_identical(path(spec$get("star")),
                   c("db/stages/raw/star.parquet", "db/stages/keyed/star.parquet"))
  expect_identical(path(spec$get("roster")), "db/stages/raw/roster.parquet")
  expect_error(spec$stage_path(filled[[1L]], "keyed"), "unknown stage of source plain: keyed",
               fixed = TRUE)
})

test_that("a partition selects a key per value, and a reference names another source's unique key", {
  keys <- list(a = c("first_name", "last_name", "yob"), b = officer$key())
  split <- modifyList(joined, list(on = keys, partition = "system"))
  expect_identical(spec$check_sources(list(split))[[1L]]$on, keys)
  expect_error(spec$check_sources(list(modifyList(split, list(key = "asof", by = "last_name")))),
               "source `joined` declares `partition` without a regular UID join", fixed = TRUE)
  for (on in list(officer$key(), unname(keys), list(a = "yob", a = "yob"), list(a = 1))) {
    expect_error(spec$check_sources(list(modifyList(split, list(on = NULL)) |> c(list(on = on)))),
                 "source `joined` declares `partition`, so `on` must be a list of keys", fixed = TRUE)
  }
  expect_error(spec$check_sources(list(modifyList(joined, list(on = keys)))),
               "source `joined` declares a list of keys in `on` without `partition`", fixed = TRUE)
  expect_error(spec$check_sources(list(modifyList(split, list(partition = c("a", "b"))))),
               "source `joined` declares `partition`, which must name one column", fixed = TRUE)

  parent <- modifyList(plain, list(name = "parent", unique = "parent_id"))
  child <- modifyList(plain, list(name = "child", references = c(parent = "parent_id")))
  expect_identical(spec$check_sources(list(parent, child))[[2L]]$references, c(parent = "parent_id"))
  refused <- list(
    list(parent = "other_id"), list(nowhere = "parent_id"), list(child = "parent_id")
  )
  for (references in refused) {
    target <- names(references)
    expect_error(spec$check_sources(list(parent, modifyList(child, list(references = unlist(references))))),
                 sprintf(paste("source `child` refers to `%s` by `%s`, which is not the unique key or the",
                               "identifier of another source"), target, references[[1L]]), fixed = TRUE)
  }
  wide <- modifyList(parent, list(unique = c("parent_id", "role")))
  expect_error(spec$check_sources(list(wide, child)), "which is not the unique key", fixed = TRUE)
  expect_error(spec$check_sources(list(parent, modifyList(child, list(references = "parent_id")))),
               "source `child` declares `references`, which must name a column", fixed = TRUE)

  # A reference can name the identifier of a source whose unique key is
  # wider, and cover only the rows that `where` selects.
  identified <- modifyList(wide, list(id = "parent_id"))
  expect_identical(spec$check_sources(list(identified, child))[[2L]]$references, c(parent = "parent_id"))
  selected <- list(parent = list(column = "parent_id", where = list(kind = c("a", "b"))))
  narrow <- child
  narrow$references <- selected
  expect_identical(spec$check_sources(list(identified, narrow))[[2L]]$references, selected)
  expect_identical(spec$reference_column(selected$parent), "parent_id")
  expect_identical(spec$reference_where(selected$parent), list(kind = c("a", "b")))
  expect_identical(spec$reference_column("parent_id"), "parent_id")
  expect_identical(spec$reference_where("parent_id"), NULL)
  malformed <- list(
    list(column = "parent_id"), list(column = "parent_id", where = list()),
    list(column = "parent_id", where = list(kind = character())),
    list(column = "parent_id", where = c(kind = "a")),
    list(column = c("parent_id", "other_id"), where = list(kind = "a")),
    list(column = "parent_id", where = list(kind = "a", kind = "b")),
    list(column = "parent_id", where = list(kind = "a"), extra = "x"), list("parent_id")
  )
  for (reference in malformed) {
    narrow$references <- list(parent = reference)
    expect_error(spec$check_sources(list(identified, narrow)),
                 "source `child` declares `references`, which must name a column", fixed = TRUE)
  }
  narrow$references <- list(parent = list(column = "other_id", where = list(kind = "a")))
  expect_error(spec$check_sources(list(identified, narrow)),
               "source `child` refers to `parent` by `other_id`, which is not the unique key", fixed = TRUE)
})
