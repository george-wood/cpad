'.__module__.'

box::use(
  fs[dir_ls],
  polars[pl]
)

#' List the CSV files in the packet folders `path` under the raw-data root,
#' searched recursively, in sorted order. `pattern` is a regular expression
#' matched against the file name only, never against a folder, and a file
#' is selected only if its name also ends in `.csv`. Directories are never
#' selected. With `recurse = FALSE`, only the files directly in `path`.
#'
#' Renamed from `ls` to avoid shadowing `base::ls` — reading
#' `ls("arrest/p701162")` in an import module looked like an R primitive.
#' @export
data_files <- function(path, pattern = "[.]csv$", base = "raw", recurse = TRUE) {
  files <- dir_ls(path = file.path(base, path), type = "file", recurse = recurse)
  name <- basename(files)
  sort(files[grepl("[.]csv$", name) & grepl(pattern, name)], method = "radix")
}

#' Rename `lf`'s columns per `alias`, dropping entries whose old names are
#' absent from the frame so the same alias can cover heterogeneous sources.
#'
#' `alias` is a named character vector or list in the form
#' `c(OLD = "new", ...)`.
#' @export
rename_aliased <- function(lf, alias) {
  present <- alias[intersect(names(alias), names(lf))]
  do.call(lf$rename, as.list(present))
}

#' The scan types of the raw columns of `columns`, in their order: text,
#' unless `types` gives the type of the name a column takes, in the form
#' `list(yob = pl$Int32, ...)`. Names in `types` that no column of `columns`
#' takes are ignored, so one list can serve every packet of an importer.
#' @export
column_types <- function(columns, types = list()) {
  type <- function(name) if (is.null(types[[name]])) pl$String else types[[name]]
  stats::setNames(lapply(unname(columns), type), names(columns))
}

#' Scan a CSV (or multiple CSVs), reading the raw columns of `columns` with
#' the types of `column_types()`, and rename them per `columns`.
#'
#' `columns` names each raw column the importer reads once, with the name it
#' takes, in the form `c(RAW = "new", ...)`. A raw column that `columns`
#' leaves out keeps its inferred type and its raw name. Extra `...` are
#' forwarded to `pl$scan_csv()` (e.g. `missing_columns`, `null_values`).
#' @export
scan_columns <- function(source, columns, types = list(), ...) {
  lf <- pl$scan_csv(
    source,
    schema_overrides = column_types(columns, types),
    try_parse_dates = FALSE,
    ...
  )
  rename_aliased(lf, columns)
}

#' Parse the text column `x` (a name or an expression) with the first of
#' `formats` that fits each value, as a date or, with `type = "datetime"`, a
#' datetime. A value that fits none of them is null.
#' @export
parse_first <- function(x, formats, type = c("date", "datetime")) {
  type <- match.arg(type)
  if (is.character(x)) x <- pl$col(x)
  pl$coalesce(!!!lapply(formats, function(format) {
    if (identical(type, "date")) x$str$to_date(format = format, strict = FALSE)
    else x$str$to_datetime(format = format, strict = FALSE)
  }))
}

#' The appointment date of the roster files, `appointed`, as `import/roster.R`
#' and `import/star.R` both parse it, so that their aliases match: the first
#' of `%m/%d/%y` and `%Y/%m/%d` that fits, with a date after 2022 moved back a
#' century.
#' @export
roster_appointed <- function() {
  date <- parse_first("appointed", c("%m/%d/%y", "%Y/%m/%d"))
  pl$when(date$gt(as.Date("2022-12-31")))$then(date$dt$offset_by("-100y"))$
    otherwise(date)$alias("appointed")
}

#' The least birth year that an officer's age `age` at the event time `dt`
#' allows, as `yob_lower`: the year of `dt`, less the age, less one. The asof
#' UID join (`proc/uid.R`) takes the nearest birth year on or above it.
#' @export
yob_lower <- function(age = "age") {
  pl$col("dt")$dt$year()$
    sub(pl$col(age)$cast(pl$Int32))$
    sub(1)$
    cast(pl$Int32)$
    alias("yob_lower")
}

#' Expand dotted officer aliases into one row per populated role: a role
#' whose column `present` (after the role's prefix) is non-null.
#' @export
expand_officer_roles <- function(lf, columns, present = "last_name") {
  columns <- unique(columns)
  role_cols <- columns[grepl(".", columns, fixed = TRUE)]
  base_cols <- setdiff(columns, role_cols)
  roles <- unique(sub("\\..*$", "", role_cols))

  role_frames <- lapply(roles, function(role) {
    prefix <- paste0(role, ".")
    source_cols <- role_cols[startsWith(role_cols, prefix)]
    role_fields <- unname(Map(
      function(source, name) pl$col(source)$alias(name),
      source_cols,
      substring(source_cols, nchar(prefix) + 1L)
    ))
    lf$select(base_cols, pl$lit(role)$alias("role"), !!!role_fields)
  })

  pl$concat(!!!role_frames, how = "vertical")$
    filter(pl$col(present)$is_not_null())
}

#' Drop the rows of an event source without an event time (`dt`), and warn
#' if they are more than `threshold` of its rows. Returns the filtered lazy
#' frame.
#'
#' Few rows should lack a time, so a high dropout rate signals upstream
#' schema drift, such as a packet whose date columns the importer does not
#' read (the kind that produced the contact 2014/2015 data-loss bug). One
#' query counts the rows and the rows kept. `label` is surfaced in the
#' warning so callers know which source fired.
#' @export
event_rows <- function(lf, label, threshold = 0.05) {
  keep <- pl$col("dt")$is_not_null()
  counts <- as.data.frame(lf$select(pl$len()$alias("before"), keep$sum()$alias("after"))$collect())
  before <- counts$before
  dropped <- before - counts$after
  if (before > 0L && dropped / before > threshold) {
    warning(sprintf(
      paste0(
        "%s: dropped %d of %d rows without an event time (%.1f%%). ",
        "Unusually high — possible upstream schema drift."
      ),
      label, dropped, before, 100 * dropped / before
    ))
  }
  lf$filter(keep)
}
