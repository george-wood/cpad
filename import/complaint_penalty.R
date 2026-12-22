'.__module__.'

box::use(
  polars[pl],
  proc/complaint_files
)

#' Path to data: the accused file of each system
#' @export
path <- function() complaint_files$path("accused")

# The penalty columns of each system, by the names they take.
penalties <- list(clear = c("penalty", "days", "penalty_label"),
                  cms = c(recommended = "recommended_penalty", final = "final_penalty"))

#' Raw columns of each file, with the names they take: the fields of
#' `accused_id` and the penalties
#' @export
columns <- function() {
  fields <- complaint_files$accused_fields
  list(
    clear_accused = complaint_files$columns("accused", "clear", c(fields$clear, penalties$clear)),
    cms_accused = complaint_files$columns("accused", "cms", c(fields$cms, penalties$cms))
  )
}

# Columns of the table, in order. CLEAR has no code.
output <- c("accused_id", "complaint_id", "system", "stage", "penalty", "days", "status", "code")

# A CLEAR `PENALTY_DESC` of a log before `remark_log`: the stage, INITIAL or
# FINAL, alone or followed by a dash and the status.
label_pattern <- "^(INITIAL|FINAL)(-(.*))?$"

# The leading asterisks of a CLEAR status, with any space after them.
asterisks <- "^[*]+\\s*"

# A CMS penalty: the code, a dash and its label.
cms_pattern <- "^([0-9]{3}) - .+$"

# The penalty records of the CLEAR rows `rows`, with `stage` (lower case) and
# `status` (the label after the stage, trimmed, without its leading
# `asterisks` and in upper case, null when empty) from `PENALTY_DESC`, which
# `complaint_files` keeps only before `remark_log`, and `days` as an integer.
# Stops when a description does not have the stage pattern or a number of
# days is not a whole number.
clear_rows <- function(rows) {
  label <- pl$col("penalty_label")
  stage <- label$str$extract(label_pattern, 1L)
  status <- label$str$extract(label_pattern, 3L)$str$strip_chars()$
    str$replace(asterisks, "")$str$to_uppercase()
  days <- pl$col("days")
  n <- as.data.frame(rows$select(
    (label$is_not_null() & stage$is_null())$sum()$alias("labels"),
    (days$is_not_null() & !days$str$contains("^[0-9]+$"))$sum()$alias("days")
  )$collect())
  if (n$labels > 0) {
    stop(sprintf(paste("import/complaint_penalty.R: %d CLEAR rows of logs before %d have a PENALTY_DESC",
                       "that is neither INITIAL or FINAL nor one of them followed by a dash and a status."),
                 n$labels, complaint_files$remark_log), call. = FALSE)
  }
  if (n$days > 0) {
    stop(sprintf("import/complaint_penalty.R: %d CLEAR rows have a NO_OF_DAYS that is not a whole number.",
                 n$days), call. = FALSE)
  }
  rows$with_columns(
    stage$str$to_lowercase()$alias("stage"),
    pl$when(status$ne(""))$then(status)$alias("status"),
    days$cast(pl$Int32)$alias("days"),
    pl$lit(NA_character_)$alias("code")
  )
}

# The penalty records of the CMS rows `rows`: a row with `stage` recommended
# for `RECOMMENDED_PENALTY` and one with `stage` final for `FINAL_PENALTY`,
# with the code and its `penalty`, `days` and `status` in
# `complaint_files$cms_penalties`. Stops when a penalty does not have the form
# `NNN - LABEL` or its code is not in the table.
cms_rows <- function(rows) {
  stages <- penalties$cms
  long <- pl$concat(!!!lapply(names(stages), function(stage) {
    rows$select("accused_id", "complaint_id", "system", pl$lit(stage)$alias("stage"),
                pl$col(stages[[stage]])$alias(".penalty"))
  }))$
    filter(pl$col(".penalty")$is_not_null())$
    with_columns(pl$col(".penalty")$str$extract(cms_pattern, 1L)$alias("code"))
  codes <- as.data.frame(long$group_by("code")$agg(pl$len()$alias("n"))$collect())
  unparsed <- sum(codes$n[is.na(codes$code)])
  if (unparsed > 0) {
    stop(sprintf("import/complaint_penalty.R: %d CMS penalties do not have the form `NNN - LABEL`.",
                 unparsed), call. = FALSE)
  }
  map <- complaint_files$cms_penalties
  unknown <- sort(setdiff(codes$code, map$code))
  if (length(unknown)) {
    stop(sprintf("import/complaint_penalty.R: CMS penalty codes not in `complaint_files$cms_penalties`: %s.",
                 paste(unknown, collapse = ", ")), call. = FALSE)
  }
  long$join(pl$DataFrame(!!!as.list(map))$lazy(), on = "code", how = "left")$drop(".penalty")
}

#' Read the data: one row per accused officer in a complaint and distinct
#' released penalty record, with the `accused_id` of
#' `import/complaint_accused.R`. A record without a penalty, days, status or
#' code, such as a CLEAR row whose only penalty field was a remark, is left
#' out.
#' @export
build <- function(files = path()) {
  rows <- complaint_files$with_accused_id(complaint_files$accused_rows(files, columns())$unique())
  system <- pl$col("system")
  record <- pl$any_horizontal(!!!lapply(c("penalty", "days", "status", "code"), function(name) {
    pl$col(name)$is_not_null()
  }))
  pl$concat(clear_rows(rows$filter(system$eq("clear"))), cms_rows(rows$filter(system$eq("cms"))),
            how = "diagonal")$
    filter(record)$
    select(!!!output)$
    unique()
}
