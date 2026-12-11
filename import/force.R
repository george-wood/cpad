'.__module__.'

box::use(
  proc/force_files
)

#' Path to data: the report file of each release (`proc/force_files.R`)
#' @export
path <- function() force_files$path("report")

#' Raw columns of the report files, with the names they take
#' @export
columns <- function() force_files$columns("report")

#' Columns that are not text
#' @export
types <- function() force_files$types

#' Read the data: one row per report and release, with the release in
#' `release` and each copy under the ID of its p583646 report
#' (`proc/force_files.R`). The keyed stage keeps one row per report and `uid`
#' (`releases` in `proc/spec.R`).
#'
#' The `dt` filter at the bottom is a canary: a high dropout rate signals
#' upstream schema drift (e.g. a packet whose date columns aren't covered by
#' `columns()`).
#' @export
build <- function(files = path()) force_files$report_rows(files$report)
