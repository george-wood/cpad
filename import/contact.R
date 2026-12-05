'.__module__.'

box::use(
  fs[path_rel],
  polars[pl],
  proc/utility[scan_aliased, data_files, assert_low_drop, expand_officer_roles]
)

packet_path <- "contact/p058306"

#' Path to data
#' @export
path <- function() {
  list(
    p058306 = data_files(packet_path)
  )
}

#' Legacy (2012/2013) schema: UPPERCASE column names with spaces/periods.
schema_legacy <- function() {
  list(
    DATE = pl$String,
    TIME = pl$String,
    `ST NUM` = pl$String,
    DIR = pl$String,
    `STREET NAME` = pl$String,
    DIST = pl$String,
    BEAT = pl$String,
    `CONTACT TYPE DESCRIPTION` = pl$String,
    `1st P.O. LAST NAME` = pl$String,
    `1st P.O. FIRST NAME` = pl$String,
    `1ST P.O. SEX` = pl$String,
    `1ST P.O. RACE` = pl$String,
    `1st P.O. AGE` = pl$Int32,
    `2nd P.O. LAST NAME ` = pl$String,
    `2nd P.O.FIRST NAME ` = pl$String,
    `2ND P.O. SEX` = pl$String,
    `2ND P.O. RACE` = pl$String,
    `2nd P.O. AGE ` = pl$Int32,
    `SUBJECT SEX` = pl$String,
    `SUBJECT RACE` = pl$String,
    `SUBJECT AGE` = pl$String,
    `SUBJECT HEIGHT` = pl$Float64,
    `SUBJECT WEIGHT` = pl$Float64,
    `SUBJECT BUILD ` = pl$String,
    `SUBJECT HAIRCOLOR` = pl$String,
    `SUBJECT HAIRSTYLE` = pl$String,
    `SUBJECT COMPLEXION` = pl$String,
    `SUBJECT CLOTHING DESCRIPTION` = pl$String
  )
}

alias_legacy <- function() {
  list(
    DATE = "date",
    TIME = "dt",
    `ST NUM` = "street_number",
    DIR = "direction",
    `STREET NAME` = "street",
    DIST = "district",
    BEAT = "beat",
    `CONTACT TYPE DESCRIPTION` = "contact_type",
    `1st P.O. LAST NAME` = "first.last_name",
    `1st P.O. FIRST NAME` = "first.first_name",
    `1ST P.O. SEX` = "first.gender",
    `1ST P.O. RACE` = "first.race",
    `1st P.O. AGE` = "first.age",
    `2nd P.O. LAST NAME ` = "second.last_name",
    `2nd P.O.FIRST NAME ` = "second.first_name",
    `2ND P.O. SEX` = "second.gender",
    `2ND P.O. RACE` = "second.race",
    `2nd P.O. AGE ` = "second.age",
    `SUBJECT SEX` = "civilian_gender",
    `SUBJECT RACE` = "civilian_race",
    `SUBJECT AGE` = "civilian_age",
    `SUBJECT HEIGHT` = "civilian_height",
    `SUBJECT WEIGHT` = "civilian_weight",
    `SUBJECT BUILD ` = "civilian_build",
    `SUBJECT HAIRCOLOR` = "civilian_hair_color",
    `SUBJECT HAIRSTYLE` = "civilian_hairstyle",
    `SUBJECT COMPLEXION` = "civilian_complexion",
    `SUBJECT CLOTHING DESCRIPTION` = "civilian_clothing"
  )
}

#' Modern (2014/2015) schema: Title/CamelCase names.
schema_modern <- function() {
  list(
    `Contact Date` = pl$String,
    `Time of Stop` = pl$String,
    `Street Number` = pl$String,
    `Street Direction` = pl$String,
    `Street Name` = pl$String,
    District = pl$String,
    Beat = pl$String,
    `Contact Type` = pl$String,
    FirstPOLN = pl$String,
    FirstPOFN = pl$String,
    FirstPOSex = pl$String,
    FirstPORace = pl$String,
    `FirstPOAge (on date of stop)` = pl$Int32,
    SecPOLN = pl$String,
    SecPOFN = pl$String,
    SecPOSex = pl$String,
    SecPORace = pl$String,
    `SecPOAge (on date of stop)` = pl$Int32,
    SubSex = pl$String,
    SubRace = pl$String,
    SubAge = pl$String,
    SubHeight = pl$Float64,
    SubWeight = pl$Float64,
    SubBuild = pl$String,
    `SubHair Color` = pl$String,
    `SubHair Style` = pl$String,
    SubComplexion = pl$String,
    `SubClothing Description` = pl$String
  )
}

alias_modern <- function() {
  list(
    `Contact Date` = "date",
    `Time of Stop` = "dt",
    `Street Number` = "street_number",
    `Street Direction` = "direction",
    `Street Name` = "street",
    District = "district",
    Beat = "beat",
    `Contact Type` = "contact_type",
    FirstPOLN = "first.last_name",
    FirstPOFN = "first.first_name",
    FirstPOSex = "first.gender",
    FirstPORace = "first.race",
    `FirstPOAge (on date of stop)` = "first.age",
    SecPOLN = "second.last_name",
    SecPOFN = "second.first_name",
    SecPOSex = "second.gender",
    SecPORace = "second.race",
    `SecPOAge (on date of stop)` = "second.age",
    SubSex = "civilian_gender",
    SubRace = "civilian_race",
    SubAge = "civilian_age",
    SubHeight = "civilian_height",
    SubWeight = "civilian_weight",
    SubBuild = "civilian_build",
    `SubHair Color` = "civilian_hair_color",
    `SubHair Style` = "civilian_hairstyle",
    SubComplexion = "civilian_complexion",
    `SubClothing Description` = "civilian_clothing"
  )
}

#' 2015 CSVs have a typo: `FirtsPORace` instead of `FirstPORace`. We
#' handle that by scanning 2015 files with a variant schema/alias that
#' maps the typo'd column to `first.race`. Doing it this way (rather than
#' reading both columns and coalescing post-scan) sidesteps a polars lazy
#' bug where a coalesce over a `missing_columns = "insert"` null column
#' silently fails to materialize, producing ~524k null officer races.
schema_modern_2015 <- function() {
  s <- schema_modern()
  names(s)[names(s) == "FirstPORace"] <- "FirtsPORace"
  s
}
alias_modern_2015 <- function() {
  a <- alias_modern()
  names(a)[names(a) == "FirstPORace"] <- "FirtsPORace"
  a
}

#' Unified alias. Used internally by `melt()` to discover the canonical
#' role/base column split; a single map is enough because legacy and
#' modern both map to the same canonical names.
alias <- function() c(alias_legacy(), alias_modern())

#' Read each file using its header convention. The packet-relative path and
#' 1-based CSV record number distinguish even identical cards.
#' @export
query <- function(files = path()$p058306, packet_root = file.path("raw", packet_path)) {
  year <- sub(".*_([0-9]{4})\\.csv$", "\\1", basename(files))
  conventions <- list(
    "2012" = list(schema_legacy, alias_legacy),
    "2013" = list(schema_legacy, alias_legacy),
    "2014" = list(schema_modern, alias_modern),
    "2015" = list(schema_modern_2015, alias_modern_2015)
  )
  stopifnot(length(files) > 0L, all(year %in% names(conventions)))

  scans <- Map(function(file, convention) {
    scan_aliased(
      file,
      convention[[1]](),
      convention[[2]](),
      missing_columns = "insert",
      row_index_name = "source_row",
      row_index_offset = 1L
    )$
      with_columns(
        pl$concat_str(
          pl$lit(paste0("p058306/", path_rel(file, start = packet_root))),
          pl$col("source_row"),
          separator = ":"
        )$alias("uid_contact")
      )$
      drop("source_row")
  }, files, conventions[year])

  pl$concat(!!!scans, how = "diagonal")$
    with_columns(
      pl$concat_str("dt", "date")
    )$
    with_columns(
      pl$coalesce(
        pl$
          col("dt")$
          str$to_datetime(
            format = "%H:%M:%S%Y-%m-%d",
            strict = FALSE
          ),
        pl$
          col("dt")$
          str$to_datetime(
            format = "%H:%M%d-%b-%y",
            strict = FALSE
          )
      ),
      pl$coalesce(
        pl$
          col("date")$
          str$to_date(
            format = "%Y-%m-%d",
            strict = FALSE
          ),
        pl$
          col("date")$
          str$to_date(
            format = "%d-%b-%y",
            strict = FALSE
          )
      )
    )
}

#' Emit one row per populated officer role.
#' @export
melt <- function(q) {
  expand_officer_roles(q, c("uid_contact", unname(unlist(alias()))))$
    with_columns(
      pl$col("dt")$dt$year()$
        sub(pl$col("age")$cast(pl$Int32))$
        sub(1)$
        cast(pl$Int32)$
        alias("yob_lower")
    )$
    drop("age")
}

#' Wrapper: scan, wrangle, and assert we didn't silently drop a pile of
#' rows to the `dt is_not_null` filter — that's the canary for future
#' schema drift (the kind that produced the 2014/2015 data-loss bug).
#' @export
build <- function() {
  assert_low_drop(
    melt(query()),
    pl$col("dt")$is_not_null(),
    "contact$build(): dt_is_not_null"
  )
}
