options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(
  polars[pl],
  proc/officer,
  proc/spec,
  proc/utility[column_types, event_rows, parse_first, roster_appointed, yob_lower]
)

# The importer contract. Each source in proc/spec.R has an importer,
# import/<name>.R. Its `columns()` lists, for each element of its `path()`,
# the raw columns of those files with the names they take. An element whose
# files have several layouts lists one table per layout, named by the end of
# the file name that selects it (contact's year). `build(files = path())`
# reads only `files`, a list shaped like `path()`. For each source, the test
# writes a header-only CSV for each table, calls `build()` on them in an empty
# working directory, so that an importer that reads its own `path()` fails,
# and checks that the result has every column the source's spec entry
# promises. Each name in an importer's `types()` must be a name that one of
# its columns takes.

importer <- function(name) {
  env <- new.env()
  eval(bquote(box::use(mod = import/.(as.name(name)))), env)
  env$mod
}

# A CSV with the raw columns of `table` and no rows.
header_csv <- function(table, file) {
  writeLines(paste0('"', gsub('"', '""', names(table)), '"', collapse = ","), file)
  file
}

# One CSV per table of `tables` (an importer's `columns()`) in `dir`, as a
# list shaped like the importer's `path()`.
synthetic_files <- function(tables, dir) {
  stats::setNames(lapply(names(tables), function(element) {
    layouts <- tables[[element]]
    if (!is.list(layouts)) return(header_csv(layouts, file.path(dir, paste0(element, ".csv"))))
    vapply(names(layouts), function(layout) {
      header_csv(layouts[[layout]], file.path(dir, paste0(element, "_", layout, ".csv")))
    }, character(1), USE.NAMES = FALSE)
  }), names(tables))
}

# The columns that a source's importer must build, by the spec field that
# promises them.
promised <- function(s) {
  evidence <- s$badge_evidence
  list(
    `raw sort key` = spec$sort_key(s, "raw"),
    id = s$id,
    `unique key` = spec$unique_key(s, "raw"),
    references = unique(unlist(lapply(s$references, function(reference) {
      c(spec$reference_column(reference), names(spec$reference_where(reference)))
    }), use.names = FALSE)),
    `UID join key` = switch(s$key, none = NULL, regular = c(unique(unlist(s$on)), s$partition),
                            asof = c(s$by, "yob_lower"), member = s$members$column),
    members = if (!is.null(s$members)) {
      m <- s$members
      c(m$column, m$beat, m$unit, if (!is.null(m$arrest)) {
        c(spec$reference_column(m$arrest), names(spec$reference_where(m$arrest)))
      }, m$others, "role")
    },
    `event time` = if (s$event) "dt",
    vary = s$vary,
    keyed_vary = s$keyed_vary,
    `release rule` = if (!is.null(s$releases)) c(s$releases$column, s$releases$officer, s$releases$agree),
    changes = if (!is.null(s$changes)) {
      c(s$changes$date, s$changes$from, s$changes$to, if (length(s$changes$where)) s$changes$end,
        names(s$changes$where))
    },
    intervals = if (!is.null(s$intervals)) {
      c(s$intervals$start, s$intervals$end, s$intervals$value, names(s$intervals$where))
    },
    `officer lookup key` = if (!isFALSE(s$lookup)) officer$key(),
    `badge consumer star and dates` = if (!is.null(s$badge_consumer)) {
      c("star", s$badge_consumer$dates)
    },
    `badge evidence` = switch(
      if (is.null(evidence)) "none" else evidence$kind,
      none = NULL,
      observed = c("star", evidence$date),
      roster = c("star", "dt_start", "dt_end", "star_type", "badge_source", "as_of")
    )
  )
}

for (s in spec$sources()) {
  title <- sprintf("the %s importer builds the columns its spec entry promises", s$name)
  testthat::test_that(title, {
    mod <- importer(s$name)
    dir <- tempfile("importer-")
    dir.create(dir)
    on.exit(unlink(dir, recursive = TRUE), add = TRUE)
    files <- synthetic_files(mod$columns(), dir)
    home <- setwd(dir)
    on.exit(setwd(home), add = TRUE, after = FALSE)

    built <- tryCatch(mod$build(files)$collect(), error = function(e) e)
    if (inherits(built, "error")) {
      testthat::fail(sprintf("import/%s.R: build() fails on its header-only files: %s", s$name,
                             conditionMessage(built)))
    } else {
      columns <- promised(s)
      for (field in names(columns)) {
        missing <- setdiff(columns[[field]], names(built))
        testthat::expect(
          length(missing) == 0L,
          sprintf("import/%s.R: build() lacks the %s column %s.", s$name, field,
                  paste0("`", missing, "`", collapse = ", "))
        )
      }
    }
  })
}

# A name in `types()` that no column takes is ignored when the files are
# scanned (`column_types()`), so a misspelled name would read its column as
# text.
testthat::test_that("every name in an importer's types() is a name that one of its columns takes", {
  for (s in spec$sources()) {
    mod <- importer(s$name)
    if (!"types" %in% names(mod)) next
    unused <- setdiff(names(mod$types()), unlist(mod$columns(), use.names = FALSE))
    testthat::expect(
      length(unused) == 0L,
      sprintf("import/%s.R: types() names %s, which no column of columns() takes.", s$name,
              paste0("`", unused, "`", collapse = ", "))
    )
  }
})

testthat::test_that("scan types are text unless the name a column takes has a type", {
  types <- column_types(c(A = "a", B = "yob", C = "c"), list(yob = pl$Int32, other = pl$Float64))
  testthat::expect_identical(names(types), c("A", "B", "C"))
  testthat::expect_identical(vapply(types, format, character(1)),
                             c(A = "String", B = "Int32", C = "String"))
})

testthat::test_that("the shared parsers take the first format that fits", {
  frame <- pl$DataFrame(
    appointed = c("01/02/03", "2001/02/03", "12/31/45", "x"),
    dt = c("2020-01-02 03:04", "02-Jan-2020 03:04", NA, "2020-01-02 03:04"),
    age = c(30L, 30L, 30L, NA)
  )
  parsed <- frame$select(
    roster_appointed(),
    parse_first("dt", c("%Y-%m-%d %H:%M", "%d-%b-%Y %H:%M"), "datetime"),
    "age"
  )$with_columns(yob_lower())
  testthat::expect_equal(as.data.frame(parsed)$appointed,
                         as.Date(c("2003-01-02", "2001-02-03", "1945-12-31", NA)))
  testthat::expect_identical(
    as.data.frame(parsed$select(pl$col("dt")$dt$strftime("%Y-%m-%d %H:%M")))$dt,
    c("2020-01-02 03:04", "2020-01-02 03:04", NA, "2020-01-02 03:04")
  )
  testthat::expect_identical(as.data.frame(parsed)$yob_lower, c(1989L, 1989L, NA, NA))
})

testthat::test_that("rows without an event time are dropped, with a warning when many", {
  # One of 21 rows is less than 5%.
  few <- pl$LazyFrame(dt = c(NA, seq_len(20)))
  testthat::expect_no_warning(kept <- event_rows(few, "few"))
  testthat::expect_equal(as.data.frame(kept$select(pl$len())$collect())[[1]], 20)
  many <- pl$LazyFrame(dt = c(1, NA, NA, 4))
  testthat::expect_warning(kept <- event_rows(many, "many"), "many: dropped 2 of 4 rows")
  testthat::expect_identical(as.data.frame(kept$collect())$dt, c(1, 4))
  testthat::expect_no_warning(event_rows(pl$LazyFrame(dt = numeric()), "empty"))
})
