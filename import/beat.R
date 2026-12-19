'.__module__.'

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p621077 = data_files("beat/p621077", "_1[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    p621077 = c(
      BEAT = "beat",
      DESCR = "description",
      CPD_UNIT_NO = "unit",
      UNIT_NAME = "unit_name",
      RADIO_ZONE = "radio_zone",
      START_DATE = "dt_start",
      END_DATE = "dt_end"
    )
  )
}

#' Read the data, apply schema, and write dataset
#' @export
build <- function(files = path()) {
  scan_columns(files$p621077, columns()$p621077)$
    with_columns(
      pl$
        col(c("dt_start", "dt_end"))$
        str$to_datetime(
          format = "%Y-%m-%dT%H:%M:%S",
          strict = FALSE
        )
    )
}
