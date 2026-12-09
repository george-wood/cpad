'.__module__.'

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files]
)

#' Path to data
#' @export
path <- function() {
  list(
    p606699 = data_files("military/p606699", "_3[.]csv$")
  )
}

#' Raw columns, with the names they take
#' @export
columns <- function() {
  list(
    p606699 = c(
      LAST_NME = "last_name",
      MI = "middle_initial",
      FIRST_NME = "first_name",
      DESCR = "description",
      STAR_NO = "star",
      RACE = "race",
      SEX = "gender",
      BIRTH_YEAR = "yob",
      APPOINTED_DATE = "appointed",
      ACT_BRANCH = "active_branch",
      ACT_RANK = "active_rank",
      ACT_DATE_DISCHARGED = "active_discharged",
      ACT_DISCHARGE_TYPE = "active_discharge_type",
      START_DATE = "reserve_start",
      RES_BRANCH = "reserve_branch",
      RES_RANK = "reserve_rank",
      RES_DATE_DISCHARGED = "reserve_discharged",
      RES_DISCHARGE_TYPE = "reserve_discharge_type"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(yob = pl$Int32)
}

#' Read the data, apply schema, and write dataset
#' @export
build <- function(files = path()) {
  scan_columns(files$p606699, columns()$p606699, types())$
    with_columns(
      pl$col(c("appointed", "active_discharged", "reserve_start", "reserve_discharged"))$
        str$strptime(pl$Date, format = "%Y-%m-%d")
    )$
    unique()
}
