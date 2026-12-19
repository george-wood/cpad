'.__module__.'

box::use(
  polars[pl],
  proc/utility[scan_columns, data_files, roster_appointed]
)

#' Path to data
#' @export
path <- function() {
  list(
    p058155 = data_files("roster/p058155"),
    p540798 = data_files("roster/p540798"),
    p596580 = data_files("roster/p596580")
  )
}

#' Raw columns of each packet, with the names they take
#' @export
columns <- function() {
  list(
    p058155 = c(
      `First Name` = "first_name",
      `Middle Initital` = "middle_initial",
      `Last Name` = "last_name",
      `Appointed Date` = "appointed",
      `D.O.B.` = "yob",
      `Race` = "race",
      `Gender` = "gender"
    ),
    p540798 = c(
      `FIRST NAME` = "first_name",
      `MIDDLE INITIAL` = "middle_initial",
      `LAST NAME` = "last_name",
      `APPOINTED DATE` = "appointed",
      `YEAR OF BIRTH` = "yob",
      `RACE` = "race",
      `SEX` = "gender"
    ),
    p596580 = c(
      FIRST_NME = "first_name",
      MIDDLE_INITIAL = "middle_initial",
      LAST_NME = "last_name",
      APPOINTED_DATE = "appointed",
      YOB = "yob",
      RACE_DESCR = "race",
      SEX_CODE_CD = "gender"
    )
  )
}

#' Columns that are not text
#' @export
types <- function() {
  list(yob = pl$Int32)
}

#' Key columns
key <- function() {
  c(
    "last_name",
    "first_name",
    "middle_initial",
    "appointed",
    "yob",
    "race",
    "gender"
  )
}

#' Read the data, apply schema, and wrangle
#' @export
build <- function(files = path()) {
  tables <- columns()
  pl$
    concat(
      !!!lapply(
        names(tables),
        \(packet)
        scan_columns(
          files[[packet]],
          tables[[packet]],
          types(),
          missing_columns = "insert"
        )$
          select(key())
      ),
      how = "vertical"
    )$
    with_columns(roster_appointed())$
    unique()
}
