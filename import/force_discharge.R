'.__module__.'

box::use(
  polars[pl],
  proc/force_files
)

#' Path to data: the report file of each release, for the copies and the
#' reports, and the discharge file (`proc/force_files.R`)
#' @export
path <- function() force_files$path(c("report", "discharge"))

#' Raw columns of the report and discharge files, with the names they take
#' @export
columns <- function() force_files$columns(c("report", "discharge"))

# Columns of the table, in order: those of the discharge file of the older
# releases.
output <- unname(force_files$columns("discharge")[[1L]])

#' The repair of a shifted discharge file. The file of `release` is shifted
#' one column to the left from `from` on: each of its columns from `from`
#' holds the value of the next column, its last column is empty, and the
#' value of `from` is lost. The repair shifts every row of `release` back by
#' one column (`shifted_back()`). Its `from`, the weapon type description, is
#' then the description of the rows of `source` with the report's ID that
#' equal the repaired row in every other column, when they hold exactly one
#' distinct description, and is otherwise null (`carried()`).
#' @export
repair <- list(release = "p456008", from = "description", source = "p046360")

# The boolean columns, with their tokens, and the integer columns, which are
# whole numbers without a sign or leading zeros. Every release writes them
# so. The free-text columns are null where they hold a line break
# (`force_files$one_line()`).
booleans <- c("reloaded", "sight_used")
tokens <- c(true = "True", false = "False")
integers <- c("shots", "cartridges_reloaded")
free_text <- c("description", "model", "barrel_length", "reload_method", "protective_cover")

count <- function(frame) as.data.frame(frame$select(pl$len())$collect())[[1L]]

# The rows of the discharge files `files`, with the copies among the report
# rows `reports` under the ID of their p583646 report.
rows_of <- function(files, reports) force_files$detail_rows(files, "discharge", reports)

# The columns that the repair moves, from `repair$from` to the last.
moved <- output[seq(match(repair$from, output), length(output))]

# Whether a row is of the shifted release.
shifted <- function() pl$col("release")$eq(repair$release)

#' `rows`, rows of the discharge files, with every row of `repair$release`
#' shifted back by one column and its `repair$from` null. Stops unless those
#' rows are shifted as the repair assumes: the last column empty on every row
#' and the column before it filled on some.
#' @export
shifted_back <- function(rows) {
  last <- moved[[length(moved)]]
  n <- as.data.frame(rows$filter(shifted())$select(
    pl$len()$alias("rows"), pl$col(last)$is_not_null()$sum()$alias("last"),
    pl$col(moved[[length(moved) - 1L]])$is_not_null()$sum()$alias("before")
  )$collect())
  if (n$rows > 0 && (n$last > 0 || n$before == 0)) {
    stop(sprintf(paste("import/force_discharge.R: the discharge file of %s is not shifted as its repair",
                       "assumes: `%s` is filled on %d of its %d rows, and the column before it on %d."),
                 repair$release, last, n$last, n$rows, n$before), call. = FALSE)
  }
  rows$with_columns(!!!lapply(seq_along(moved), function(k) {
    back <- if (k == 1L) pl$lit(NA_character_) else pl$col(moved[[k - 1L]])
    pl$when(shifted())$then(back)$otherwise(pl$col(moved[[k]]))$alias(moved[[k]])
  }))
}

#' `rows`, rows of `shifted_back()`, with the `repair$from` of each row of
#' `repair$release` carried from the rows of `repair$source` with its ID that
#' equal it in every other column, nulls comparing equal, when they hold
#' exactly one distinct non-null value, and null otherwise.
#' @export
carried <- function(rows) {
  others <- setdiff(names(rows$collect_schema()), c("release", repair$from))
  values <- rows$filter(pl$col("release")$eq(repair$source))$
    group_by(!!!others)$
    agg(pl$col(repair$from)$drop_nulls()$unique()$alias(".carried"))$
    filter(pl$col(".carried")$list$len()$eq(1L))$
    with_columns(pl$col(".carried")$list$first())
  rows$join(values, on = others, how = "left", nulls_equal = TRUE)$
    with_columns(pl$when(shifted())$then(pl$col(".carried"))$otherwise(pl$col(repair$from))$alias(repair$from))$
    drop(".carried")
}

# `rows` with the repair and the line-break rule, which runs first, so that a
# description that a line break makes null is not carried.
repaired <- function(rows) carried(force_files$one_line(shifted_back(rows), free_text))

#' Read the data: one row per weapon discharge by the reporting officer, a
#' Taser, chemical weapon or firearm, with each copy under the ID of its
#' p583646 report (`proc/force_files.R`). A report's rows come from the
#' newest release whose discharge file lists it, after the repair of the
#' shifted p456008 file (`repair`). A row whose report is in no report file is
#' left out, and a free-text value that holds a line break is null. p583646
#' lacks the description, barrel length and caliber, which are null there.
#' The booleans and integers are parsed. Stops when one holds a value outside
#' its type.
#' @export
build <- function(files = path()) {
  reports <- force_files$reports(files$report)
  rows <- repaired(force_files$reported(rows_of(files$discharge, reports), reports,
                                        "import/force_discharge.R"))
  whole <- "^(0|[1-9][0-9]*)$"
  outside <- c(lapply(booleans, function(name) !pl$col(name)$is_in(pl$lit(unname(tokens))$implode())),
               lapply(integers, function(name) !pl$col(name)$str$contains(whole)))
  names(outside) <- c(booleans, integers)
  n <- unlist(as.data.frame(rows$select(!!!lapply(names(outside), function(name) {
    outside[[name]]$fill_null(FALSE)$sum()$alias(name)
  }))$collect()))
  if (any(n > 0)) {
    stop(sprintf("import/force_discharge.R: %s hold values that are not booleans or whole numbers.",
                 paste0("`", names(n)[n > 0], "`", collapse = ", ")), call. = FALSE)
  }
  force_files$newest(rows)$
    with_columns(
      !!!lapply(booleans, function(name) pl$col(name)$eq(tokens[["true"]])),
      !!!lapply(integers, function(name) pl$col(name)$cast(pl$Int32))
    )$
    select(!!!output)
}

#' Counts for `validation.md`, by release, of the rows that the discharge
#' files `files$discharge` list: the rows read, the rows left out because
#' their report is in no report file, and the free-text values set to null
#' because they hold a line break, after the repair, and the rows of
#' `repair$release` that take a description from `repair$source`
#' (`force_files$tally()`).
#' @export
tally <- function(files = path()) {
  reports <- force_files$reports(files$report)
  rows <- shifted_back(force_files$listed(rows_of(files$discharge, reports), reports))
  broken <- pl$sum_horizontal(!!!lapply(free_text, function(name) force_files$broken(name)$fill_null(FALSE)))
  taken <- count(carried(force_files$one_line(rows$filter(pl$col(".listed"))$drop(".listed"), free_text))$
                   filter(shifted() & pl$col(repair$from)$is_not_null()))
  c(force_files$tally(rows, files$discharge, list(`free-text values set to null: a line break` = broken$sum())),
    stats::setNames(taken, sprintf("%s: rows that take the description of %s", repair$release, repair$source)))
}
