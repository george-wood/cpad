'.__module__.'

box::use(
  fs[dir_ls],
  polars[pl]
)

#' List the CSV files in the packet folders `path` under the raw-data root,
#' searched recursively, in sorted order. `pattern` is a regular expression
#' matched against the file name only, never against a folder, and a file
#' is selected only if its name also ends in `.csv`. Directories are never
#' selected.
#'
#' Renamed from `ls` to avoid shadowing `base::ls` — reading
#' `ls("arrest/p701162")` in an import module looked like an R primitive.
#' @export
data_files <- function(path, pattern = "[.]csv$", base = "raw") {
  files <- dir_ls(path = file.path(base, path), type = "file", recurse = TRUE)
  name <- basename(files)
  sort(files[grepl("[.]csv$", name) & grepl(pattern, name)], method = "radix")
}

#' Rename `lf`'s columns per `alias`, dropping entries whose old names are
#' absent from the frame so the same alias can cover heterogeneous sources.
#'
#' `alias` is a named list in the form `list(OLD = "new", ...)`.
#' @export
rename_aliased <- function(lf, alias) {
  present <- alias[intersect(names(alias), names(lf))]
  do.call(lf$rename, present)
}

#' Scan a CSV (or multiple CSVs) and rename its columns per an alias.
#'
#' Extra `...` are forwarded to `pl$scan_csv()` (e.g. `missing_columns`,
#' `null_values`).
#' @export
scan_aliased <- function(source, schema, alias, ...) {
  lf <- pl$scan_csv(
    source,
    schema_overrides = schema,
    try_parse_dates = FALSE,
    ...
  )
  rename_aliased(lf, alias)
}

#' Expand dotted officer aliases into one row per populated role.
#' @export
expand_officer_roles <- function(lf, columns) {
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
    filter(pl$col("last_name")$is_not_null())
}

#' Apply a `should rarely fire` filter and warn if the dropout rate
#' exceeds `threshold`. Returns the filtered lazy frame.
#'
#' Intended for canary filters like `dt is_not_null` after a melt,
#' where a high dropout rate signals upstream schema drift (the kind
#' that produced the contact 2014/2015 data-loss bug). `label` is
#' surfaced in the warning so callers know which site fired.
#' @export
assert_low_drop <- function(lf, keep, label, threshold = 0.05) {
  result <- lf$filter(keep)
  before <- as.data.frame(lf$select(pl$len())$collect())[[1]]
  after  <- as.data.frame(result$select(pl$len())$collect())[[1]]
  dropped <- before - after
  if (before > 0L && dropped / before > threshold) {
    warning(sprintf(
      paste0(
        "%s: filter dropped %d of %d rows (%.1f%%). ",
        "Unusually high — possible upstream schema drift."
      ),
      label, dropped, before, 100 * dropped / before
    ))
  }
  result
}
