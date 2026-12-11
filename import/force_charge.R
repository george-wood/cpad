'.__module__.'

box::use(
  polars[pl],
  proc/force_files
)

#' Path to data: the report file of each release, for the copies and the
#' report numbers, and the charge file (`proc/force_files.R`)
#' @export
path <- function() force_files$path(c("report", "charge"))

#' Raw columns of the report and charge files, with the names they take
#' @export
columns <- function() force_files$columns(c("report", "charge"))

# Columns of the table, in order. The charge file's CB and RD numbers are
# the report's own, so they are left out.
output <- c("force_id", "statute", "description")

# The report numbers of the charge file.
numbers <- c("cb", "rd")

#' Read the data: one row per charge against the subject of a use-of-force
#' report, a statute and its description, with each copy under the ID of its
#' p583646 report (`proc/force_files.R`). A report's charges come from the
#' newest release whose charge file lists it. Stops when a charge row has no
#' report in its release's report file, or a CB or RD number other than its
#' report's.
#' @export
build <- function(files = path()) {
  reports <- force_files$reports(files$report)
  charges <- force_files$detail_rows(files$charge, "charge", reports)
  reported <- force_files$renumber(reports, force_files$copies(reports))$
    select("force_id", "release", !!!lapply(numbers, function(name) {
      pl$col(name)$alias(paste0(".report_", name))
    }))$
    with_columns(pl$lit(TRUE)$alias(".reported"))
  differs <- lapply(numbers, function(name) {
    pl$col(name)$is_not_null() & pl$col(name)$ne_missing(pl$col(paste0(".report_", name)))
  })
  exceptions <- as.data.frame(
    charges$join(reported, on = c("force_id", "release"), how = "left")$
      filter(pl$any_horizontal(pl$col(".reported")$is_null(), !!!differs))$
      select(pl$len())$
      collect()
  )[[1L]]
  if (exceptions > 0) {
    stop(sprintf(paste("import/force_charge.R: %d charge rows have no report in their release, or a CB",
                       "or RD number other than their report's."), exceptions), call. = FALSE)
  }
  force_files$newest(charges)$select(!!!output)
}
