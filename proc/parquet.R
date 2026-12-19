'.__module__.'

#' Deterministic Parquet output.
#'
#' Every pipeline table is written in a total row order with fixed writer
#' settings, so clean builds produce byte-identical files. The order is the
#' declared sort key, then every other column that can be compared, in schema
#' order. Nulls sort last. Nested columns are left out of the order. A table
#' with a nested column therefore needs a unique ID in its key.
#'
#' The streaming sink needs the explicit row group size. Without it, row
#' group boundaries depend on the thread count.

box::use(polars[pl])

compression_level <- 3L
row_group_size <- 262144L

nested <- function(dtype) {
  inherits(dtype, c("polars_dtype_list", "polars_dtype_array", "polars_dtype_struct"))
}

#' Columns that define the total row order of a frame schema.
#' @export
order_by <- function(schema, key) {
  absent <- setdiff(key, names(schema))
  if (length(absent)) stop("Sort key columns are missing: ", paste(absent, collapse = ", "))
  if (any(vapply(schema[key], nested, logical(1)))) stop("Sort key columns must not be nested.")
  rest <- setdiff(names(schema), key)
  c(key, rest[!vapply(schema[rest], nested, logical(1))])
}

#' Write a lazy frame to `path` in its total order with zstd compression.
#' @export
write <- function(frame, path, key) {
  order <- order_by(frame$collect_schema(), key)
  frame$
    sort(!!!order, nulls_last = TRUE)$
    sink_parquet(path, compression = "zstd", compression_level = compression_level,
                 row_group_size = row_group_size)
  invisible(path)
}
