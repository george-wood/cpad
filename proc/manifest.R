'.__module__.'

#' Build manifest.
#'
#' Lists every raw input file the pipeline reads and every Parquet output
#' under `db/`, with its size in bytes and SHA-256 digest, and for outputs
#' the row count. The file is tab-separated with a header line and sorted
#' by path, so it changes only when an input or output changes.

box::use(
  digest[digest],
  polars[pl]
)

# Size and SHA-256 digest of each file, sorted by path.
describe <- function(paths) {
  paths <- sort(unique(as.character(paths)), method = "radix")
  data.frame(
    path = paths,
    bytes = file.size(paths),
    sha256 = vapply(paths, function(path) digest(path, algo = "sha256", file = TRUE),
                    character(1), USE.NAMES = FALSE)
  )
}

#' Describe the files under `raw/` among the values of the input targets.
#' Other values, such as the code files an input target tracks, are left out.
#' @export
inputs <- function(files) {
  files <- as.character(unlist(files, use.names = FALSE))
  describe(files[startsWith(files, "raw/")])
}

#' Write the manifest of `inputs` (from `inputs()`) and the Parquet files
#' `outputs` to `path`. Returns `path`.
#' @export
write <- function(inputs, outputs, path = "manifest.tsv") {
  outputs <- describe(outputs)
  outputs$rows <- vapply(outputs$path, function(file) {
    as.data.frame(pl$scan_parquet(file)$select(pl$len())$collect())[[1L]]
  }, numeric(1), USE.NAMES = FALSE)
  entries <- rbind(
    data.frame(role = rep("input", nrow(inputs)), inputs[c("path", "bytes")],
               rows = rep(NA_real_, nrow(inputs)), sha256 = inputs$sha256),
    data.frame(role = rep("output", nrow(outputs)), outputs[c("path", "bytes", "rows", "sha256")])
  )
  entries <- entries[order(entries$path, method = "radix"), ]
  whole <- function(x) ifelse(is.na(x), "", sprintf("%.0f", x))
  writeLines(c(
    paste("role", "path", "bytes", "rows", "sha256", sep = "\t"),
    paste(entries$role, entries$path, whole(entries$bytes), whole(entries$rows),
          entries$sha256, sep = "\t")
  ), path)
  path
}
