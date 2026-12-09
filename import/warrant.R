'.__module__.'

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p638148 = data_files("warrant/p638148", "_1[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    p638148 = c(
      WARRANT_NO = "warrant_id",
      WARRANT_TYPE = "type",
      WARRANT_EXECUTED_DATE = "date",
      CITY = "city",
      STATE = "state",
      ZIP = "zip",
      BEAT = "beat",
      AREA = "area",
      STREET_NO = "street_number",
      STREET_DIR = "street_direction",
      STREET_NME = "street",
      LAST_NME = "last_name",
      FIRST_NME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      YOB = "yob",
      YEAR_APPOINTED = "appointed_year",
      CPD_STAR_NO = "star",
      UNIT_NO = "unit",
      BEAT_NO = "beat_assignment",
      ROLE = "role",
      WARRANT_ISSUED_DATE = "issued",
      ARREST_MADE_I = "arrest",
      PROPERTY_RECOVERED_I = "property_recovered"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(
    yob = pl$Int32,
    appointed_year = pl$Int32,
    arrest = pl$Boolean,
    property_recovered = pl$Boolean
  )
}

#' Read the data, apply schema, and write dataset
#' @export
build <- function(files = path()) {
  scan_columns(files$p638148, columns()$p638148, types())$
    with_columns(
      pl$
        col(c("date", "issued"))$
        str$to_date(
          format = "%d-%b-%y",
          strict = FALSE
        )
    )$
    unique()
}
