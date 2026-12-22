'.__module__.'

box::use(
  polars[pl],
  proc/complaint_files
)

#' Path to data: the accused file of each system
#' @export
path <- function() complaint_files$path("accused")

#' Raw columns of each file, with the names they take: the fields of
#' `accused_id` and the allegation. The CLEAR finding is per accusation, in
#' `import/complaint_accused.R`, so only CMS gives `finding` here.
#' @export
columns <- function() {
  fields <- complaint_files$accused_fields
  allegation <- c("category_code", "category", "recommended_finding")
  list(
    clear_accused = complaint_files$columns("accused", "clear", c(fields$clear, allegation)),
    cms_accused = complaint_files$columns("accused", "cms", c(fields$cms, allegation, "finding"))
  )
}

# Columns of the table, in order. CLEAR has no recommended or final finding.
output <- c("accused_id", "complaint_id", "system", "category_code", "category", "recommended_finding",
            "finding")

#' Read the data: one row per accused officer in a complaint and allegation
#' category, with the `accused_id` of `import/complaint_accused.R`. A CMS
#' officer and category with two recommended findings become one row at the
#' raw stage (`vary` in `proc/spec.R`).
#' @export
build <- function(files = path()) {
  rows <- complaint_files$accused_rows(files, columns())
  complaint_files$with_accused_id(rows)$select(!!!output)$unique()
}
