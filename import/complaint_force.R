'.__module__.'

box::use(
  polars[pl],
  proc/complaint_files,
  import/complaint,
  import/force
)

#' Path to data: the files of `import/complaint.R`, for the complaint IDs and
#' the CLEAR case file's tactical response reports, and those of
#' `import/force.R`, for the reports and the complaints they name
#' @export
path <- function() c(complaint$path(), force$path())

# The CLEAR case file's numbers of the tactical response report of a case
# row, by the raw column of the force report file that holds the same number,
# so that they take the name that `import/force.R` gives it.
case_numbers <- c(TRR_NO = "TRR_REPORT_ID", CB_NO = "SUBJECT_CB_NO", RD_NO = "RD_NO")

# The report numbers that a row takes from the force report file when the
# report is there, and otherwise from the case file.
numbers <- c("cb", "rd")

#' Raw columns of each file, with the names they take: those of
#' `import/complaint.R` and `import/force.R`, and the report numbers of the
#' CLEAR case file
#' @export
columns <- function() {
  tables <- c(complaint$columns(), force$columns())
  report <- force$columns()$report
  tables$clear_case <- c(tables$clear_case, stats::setNames(report[case_numbers], names(case_numbers)))
  tables
}

# Columns of the table, in order.
output <- c("complaint_id", "system", "force_id", "cb", "rd", "source")

#' Read the data: one row per complaint and use-of-force report that the
#' CLEAR case file or the force report file pairs. The case file pairs a log
#' with the report of `TRR_NO`. The force file pairs a report with the
#' complaint of its `cr`, when that is a `complaint_id` of
#' `import/complaint.R`. `source` is `complaint`, `force` or `both`. `cb` and
#' `rd` are the report's numbers in the force file when the report is there,
#' null where its rows disagree, and otherwise those of the case row.
#' @export
build <- function(files = path()) {
  tables <- columns()
  logs <- complaint$build(files)$select("complaint_id", "system")$unique()
  reports <- force$build(files)$select("force_id", "cr", !!!numbers)$unique()
  case <- complaint_files$case_rows(files, list(
    clear_case = tables$clear_case[c("LOG_NO", names(case_numbers))],
    cms_case = complaint_files$columns("case", "cms", "complaint_id")
  ))
  listed <- case$
    filter(pl$col("force_id")$is_not_null())$
    select("complaint_id", "system", "force_id", !!!lapply(numbers, function(name) {
      pl$col(name)$alias(paste0(".case_", name))
    }))$
    unique()$
    with_columns(pl$lit(TRUE)$alias(".complaint"))
  named <- reports$
    filter(pl$col("cr")$is_not_null())$
    select(pl$col("cr")$alias("complaint_id"), "force_id")$
    unique()$
    join(logs, on = "complaint_id", how = "inner")$
    with_columns(pl$lit(TRUE)$alias(".force"))
  agreed <- lapply(numbers, function(name) {
    pl$when(pl$col(name)$n_unique()$eq(1L))$then(pl$col(name)$first())$alias(name)
  })
  reported <- reports$select("force_id", !!!numbers)$unique()$group_by("force_id")$agg(!!!agreed)$
    with_columns(pl$lit(TRUE)$alias(".reported"))
  found <- pl$col(".reported")$fill_null(FALSE)
  listed$
    join(named, on = c("complaint_id", "system", "force_id"), how = "full", coalesce = TRUE)$
    join(reported, on = "force_id", how = "left")$
    with_columns(
      !!!lapply(numbers, function(name) {
        pl$when(found)$then(pl$col(name))$otherwise(pl$col(paste0(".case_", name)))$alias(name)
      }),
      pl$when(pl$col(".complaint") & pl$col(".force"))$then(pl$lit("both"))$
        when(pl$col(".complaint"))$then(pl$lit("complaint"))$
        otherwise(pl$lit("force"))$alias("source")
    )$
    select(!!!output)
}
