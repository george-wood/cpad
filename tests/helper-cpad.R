# Helpers that several test files share. testthat sources this file before
# the tests in both `test_dir()` and `test_file()`, so it sets `box.path`
# itself. Every value they make is synthetic.
options(box.path = normalizePath(if (file.exists("proc/spec.R")) "." else ".."))
box::use(polars[as_polars_df, pl], proc/badge)

# A UID (16 lowercase hexadecimal characters) and an AID or assignment row
# ID (24) from integers.
id16 <- function(i) sprintf("%016x", i)
id24 <- function(i) sprintf("%024x", i)

# Datetimes in UTC, and the `columns` of a polars frame without a time zone,
# as the stages store them.
at <- function(x) as.POSIXct(x, tz = "UTC")
naive <- function(frame, columns) {
  frame$with_columns(pl$col(columns)$dt$replace_time_zone(NULL))
}

# Write the polars DataFrame `frame` at `path` under `root`. Returns the file.
write_at <- function(frame, root, path) {
  dir.create(dirname(file.path(root, path)), recursive = TRUE, showWarnings = FALSE)
  frame$write_parquet(file.path(root, path))
  file.path(root, path)
}

# Write `frames`, polars DataFrames named by path, under `root`, each
# passed through `edit(frame, path)` first. Returns the root.
write_tree <- function(frames, root = tempfile("cpad-"), edit = function(frame, path) frame) {
  for (path in names(frames)) write_at(edit(frames[[path]], path), root, path)
  root
}

# Badge history rows written directly, with the columns of `badge$columns`:
# each a list of star, uid, start, end (NA for an open interval) and as_of,
# 2020-01-01 when left out, as released roster rows.
badge_rows <- function(rows) {
  frame <- do.call(rbind, lapply(rows, function(r) {
    data.frame(star = r[[1]], uid = r[[2]], dt_start = as.Date(r[[3]]), dt_end = as.Date(r[[4]]),
               as_of = as.Date(if (length(r) > 4L) r[[5]] else "2020-01-01"))
  }))
  as_polars_df(frame)$with_columns(
    pl$col("uid")$cast(pl$String), pl$lit("p596580_star")$alias("badge_source"),
    pl$lit(NA_character_)$alias("star_type"), pl$lit(NA_integer_)$cast(pl$Int32)$alias("days"),
    pl$lit(FALSE)$alias("overlap")
  )$select(!!!badge$columns)
}

# The failed checks of a result of `integrity$check()`, as "table: check".
failures <- function(result) {
  checks <- result$checks
  bad <- is.na(checks$failed) | checks$failed != 0
  paste(checks$table[bad], checks$check[bad], sep = ": ")
}
