'.__module__.'

box::use(
  polars[pl],
  proc/badge,
  proc/officer,
  proc/spec
)

comparison_key <- function(columns) paste0(".uid_key_", columns)

# Keep original source fields while normalizing the match columns.
with_key <- function(frame, columns) {
  officer$normalize(frame, columns, output = comparison_key(columns))
}

lookup <- function(path, columns) with_key(pl$scan_parquet(path), columns)

# Every equally ranked alias participates. Multiple aliases for one UID may
# collapse, but multiple UIDs or disputed aliases keep the result unresolved.
# `candidates` adds the distinct candidate UIDs in `.uid_candidates`.
ranked <- function(frame, grouping, appointed = FALSE, candidates = FALSE) {
  aggregations <- list(
    pl$col("uid")$drop_nulls()$n_unique()$alias(".uid_count"),
    pl$col("uid")$drop_nulls()$min()$alias(".uid_candidate"),
    pl$col("uid_status")$eq("ambiguous")$any()$alias(".uid_disputed"),
    pl$col("uid_reason")$n_unique()$alias(".uid_reason_count"),
    pl$col("uid_reason")$min()$alias(".uid_reason_candidate")
  )
  if (appointed) {
    aggregations <- c(aggregations, list(
      pl$when(pl$col("appointed")$n_unique()$eq(1))$then(pl$col("appointed")$min())$
        otherwise(pl$lit(as.Date(NA)))$alias("appointed")
    ))
  }
  if (candidates) {
    aggregations <- c(aggregations, list(
      pl$col("uid")$drop_nulls()$unique()$sort()$alias(".uid_candidates")
    ))
  }
  frame$group_by(!!!grouping)$agg(!!!aggregations)$
    with_columns(
      pl$when(pl$col(".uid_count")$gt(1) | pl$col(".uid_disputed"))$
        then(pl$lit("ambiguous"))$
        when(pl$col(".uid_count")$eq(1))$then(pl$lit("resolved"))$
        otherwise(pl$lit("unmatched"))$alias("uid_status")
    )$
    with_columns(
      pl$when(pl$col("uid_status")$eq("resolved"))$then(pl$col(".uid_candidate"))$
        otherwise(pl$lit(NA_character_))$alias("uid"),
      pl$when(pl$col(".uid_count")$gt(1))$then(pl$lit("multiple_uid_candidates"))$
        when(pl$col(".uid_reason_count")$eq(1))$then(pl$col(".uid_reason_candidate"))$
        when(pl$col("uid_status")$eq("ambiguous"))$then(pl$lit("disputed_officer_candidates"))$
        when(pl$col("uid_status")$eq("unmatched"))$then(pl$lit("no_resolved_officer_candidate"))$
        otherwise(pl$lit("officer_aliases"))$alias("uid_reason")
    )$
    select(!!!c(grouping, "uid", "uid_status", "uid_reason", if (appointed) "appointed",
                if (candidates) ".uid_candidates"))
}

# A key is incomplete without its first or last name or the appointment
# date or year it has. A key without either also needs the birth year it
# has, so that a key of names and birth year never resolves by name alone. A
# key of names alone, as rank's, needs only the first and last names.
incomplete_key <- function(columns) {
  dated <- any(c("appointed", "appointed_year") %in% columns)
  required <- intersect(columns, c("first_name", "last_name", "appointed", "appointed_year",
                                   if (!dated) "yob"))
  if (!length(required)) return(pl$lit(FALSE))
  pl$any_horizontal(!!!lapply(comparison_key(required), function(name) {
    pl$col(name)$is_null()
  }))
}

finalize <- function(result, original, validate, drop) {
  result <- result$drop(!!!intersect(unique(drop), names(result)))
  if (validate) {
    count <- function(lf) as.data.frame(lf$select(pl$len())$collect())[[1]]
    if (count(result) != count(original)) stop("Officer UID join changed the row count.")
  }
  result
}

# The rows of the source at `db`, or with `where` those it selects.
source_rows <- function(db, where = NULL) {
  frame <- pl$scan_parquet(db)
  if (is.null(where)) frame else frame$filter(where)
}

# The keys of `on` for the source at `db`, a list named by the values of its
# column `partition`, with each key's rows selected in `where`. Stops when a
# row's value is null or has no key in `on`.
partitions <- function(db, on, partition) {
  values <- as.data.frame(pl$scan_parquet(db)$select(pl$col(partition)$unique())$collect())[[1L]]
  unknown <- setdiff(values, names(on))
  if (length(unknown)) {
    stop(sprintf("The UID join has no key for the %s value%s %s.", partition,
                 if (length(unknown) > 1L) "s" else "",
                 paste(ifelse(is.na(unknown), "null", sprintf("`%s`", unknown)), collapse = ", ")),
         call. = FALSE)
  }
  lapply(stats::setNames(names(on), names(on)), function(value) {
    list(on = on[[value]], where = pl$col(partition)$eq(value))
  })
}

# The name-key join of `db` before its key columns are dropped: the source
# columns, the comparison keys, `uid`, `uid_status`, `uid_reason`, the
# candidates' `appointed` when the source has none and, with `candidates`, the
# candidate UIDs in `.uid_candidates`. With `where`, only the rows it selects.
name_key <- function(db, on, officer_path, candidates = FALSE, where = NULL) {
  original <- source_rows(db, where)
  keys <- comparison_key(on)
  matched <- ranked(
    lookup(officer_path, on)$filter(!incomplete_key(on)), keys,
    appointed = !"appointed" %in% names(original), candidates = candidates
  )
  with_key(original, on)$join(matched, on = keys, how = "left", nulls_equal = TRUE)$
    with_columns(
      pl$col("uid_status")$fill_null("unmatched"),
      pl$when(incomplete_key(on))$then(pl$lit("incomplete_officer_key"))$
        otherwise(pl$col("uid_reason")$fill_null("no_officer_candidate"))$alias("uid_reason")
    )
}

# A row that the badge resolves takes the appointment date that every alias
# of its officer in the lookup shares, or else null.
officer_appointed <- function(frame, officer_path) {
  dates <- pl$scan_parquet(officer_path)$
    filter(pl$col("uid")$is_not_null())$
    group_by("uid")$
    agg(pl$when(pl$col("appointed")$drop_nulls()$n_unique()$eq(1))$
          then(pl$col("appointed")$drop_nulls()$min())$
          otherwise(pl$lit(as.Date(NA)))$alias(".uid_appointed"))
  frame$join(dates, on = "uid", how = "left")$
    with_columns(pl$when(pl$col(".badge_settled"))$then(pl$col(".uid_appointed"))$
                   otherwise(pl$col("appointed"))$alias("appointed"))$
    drop(".uid_appointed")
}

#' Join UID to other data using all equally ranked exact candidates.
#' An appointment-year key with no birth year needs an existing missing-year
#' alias in the lookup. It cannot infer a birth year from the coarse date.
#' A key with a birth year but without an appointment date or year needs
#' the birth year, on the row and on the alias. A key of names alone needs
#' only the first and last names. With `badge_path`, the badge history, rows
#' that the name key leaves unresolved take the star + date fallback of
#' `proc/badge.R` at the date columns `badge_dates`. A source without
#' `appointed` then gives a row the fallback resolves its officer's
#' appointment date. With `partition`, a column, `on` is a list of keys named
#' by its values, and each row joins on the key of its value
#' (`spec$check_sources()`). An empty `on` joins on no name: every row takes
#' the UID columns that the star + date rule alone gives it at `badge_dates`
#' (`badge$unnamed()`), which needs `badge_path`.
#' @export
join <- function(db, on, validate = TRUE,
                 officer_path = spec$officer_path(),
                 badge_path = NULL, badge_dates = NULL, partition = NULL, where = NULL) {
  if (missing(on)) on <- officer$key()
  if (!is.null(partition)) {
    parts <- lapply(partitions(db, on, partition), function(p) {
      join(db, p$on, validate, officer_path, badge_path, badge_dates, where = p$where)
    })
    return(pl$concat(!!!unname(parts), how = "vertical"))
  }
  original <- source_rows(db, where)
  if (!length(on)) {
    if (is.null(badge_path)) stop("A UID join without a name key needs the badge history.", call. = FALSE)
    return(finalize(badge$unnamed(original, badge_dates, badge_path), original, validate, character()))
  }
  keys <- comparison_key(on)
  result <- name_key(db, on, officer_path, candidates = !is.null(badge_path), where = where)
  if (!is.null(badge_path)) {
    result <- badge$settle(result, keys, badge_dates, badge_path, officer_path)
    if (!"appointed" %in% names(original)) result <- officer_appointed(result, officer_path)
    result <- result$drop(".uid_candidates", ".badge_settled")
  }
  finalize(result, original, validate,
    c(keys, setdiff(unique(c(on, officer$key())), "appointed"))
  )
}

#' The outcome of the star + date rule on every row of `db` with a star and a
#' date, beside the name-key `uid` and `uid_status` (see `badge$assess()`),
#' for the checks and diagnostics of a badge consumer. With `partition`, as
#' in `join()`, each row takes the key of its value, and the comparison keys
#' are left out. With an empty `on`, every row with a star and a date is
#' unmatched by name, and the outcome is that of the rule alone
#' (`badge$assess_unnamed()`).
#' @export
badge_outcomes <- function(db, on, dates, badge_path,
                           officer_path = spec$officer_path(), partition = NULL) {
  if (is.null(partition) && !length(on)) return(badge$assess_unnamed(pl$scan_parquet(db), dates, badge_path))
  assess <- function(on, where = NULL) {
    badge$assess(name_key(db, on, officer_path, candidates = TRUE, where = where), comparison_key(on),
                 dates, badge_path, officer_path)
  }
  if (is.null(partition)) return(assess(on))
  parts <- lapply(partitions(db, on, partition), function(p) {
    assess(p$on, p$where)$drop(!!!comparison_key(p$on))
  })
  pl$concat(!!!unname(parts), how = "vertical")
}

#' Join UID at the nearest eligible birth year on or above the source bound.
#' A same-year tie remains ambiguous. Only a missing bound or a group without
#' known birth years uses by-only fallback.
#' @export
join_asof <- function(db, validate = TRUE, tolerance = NULL,
                      left_on = "yob_lower", right_on = "yob", ..., by,
                      officer_path = spec$officer_path()) {
  original <- pl$scan_parquet(db)
  keys <- comparison_key(by)
  source <- with_key(original, by)$with_columns(
    pl$col(left_on)$cast(pl$Int32, strict = FALSE)$alias(".uid_lower")
  )
  officer_rows <- lookup(officer_path, by)$filter(!incomplete_key(by))$with_columns(
    pl$col(right_on)$cast(pl$Int32, strict = FALSE)$alias(".uid_year")
  )
  by_year <- ranked(
    officer_rows$filter(pl$col(".uid_year")$is_not_null()),
    c(keys, ".uid_year")
  )$sort(".uid_year")
  primary <- source$sort(".uid_lower")$join_asof(
    other = by_year,
    left_on = ".uid_lower", right_on = ".uid_year", by = keys,
    strategy = "forward", tolerance = tolerance, check_sortedness = FALSE,
    ...
  )

  # Known birth years outrank aliases with missing birth year on a by-only
  # fallback. Groups that have no comparable years still participate.
  has_year <- pl$col(".uid_year")$is_not_null()$any()$over(!!!keys)
  fallback <- officer_rows$
    with_columns(has_year$alias(".uid_has_year"))$
    filter(!pl$col(".uid_has_year") | pl$col(".uid_year")$is_not_null())
  fallback <- ranked(fallback, c(keys, ".uid_has_year"))$rename(
    uid = ".uid_fallback", uid_status = ".uid_fallback_status",
    uid_reason = ".uid_fallback_reason"
  )
  result <- primary$join(fallback, on = keys, how = "left")$
    with_columns(
      (
        pl$col("uid_status")$is_null() &
          (pl$col(".uid_lower")$is_null() | !pl$col(".uid_has_year")$fill_null(TRUE))
      )$alias(".uid_use_fallback")
    )$
    with_columns(
      pl$when(pl$col(".uid_use_fallback"))$then(pl$col(".uid_fallback"))$
        otherwise(pl$col("uid"))$alias("uid"),
      pl$when(pl$col(".uid_use_fallback"))$then(pl$col(".uid_fallback_status")$fill_null("unmatched"))$
        otherwise(pl$col("uid_status")$fill_null("unmatched"))$alias("uid_status"),
      pl$when(incomplete_key(by))$then(pl$lit("incomplete_officer_key"))$
        when(pl$col(".uid_use_fallback") & pl$col(".uid_fallback_status")$eq("resolved"))$
        then(pl$lit("unique_officer_without_birth_year"))$
        when(pl$col(".uid_use_fallback") & pl$col(".uid_fallback_reason")$is_not_null())$
        then(pl$col(".uid_fallback_reason"))$
        when(pl$col("uid_reason")$is_not_null())$then(pl$col("uid_reason"))$
        when(pl$col(".uid_has_year")$fill_null(FALSE))$then(pl$lit("no_birth_year_in_range"))$
        otherwise(pl$lit("no_officer_candidate"))$alias("uid_reason")
    )
  finalize(result, original, validate, c(
    keys, setdiff(by, "appointed"), left_on, right_on,
    ".uid_lower", ".uid_year", ".uid_has_year", ".uid_use_fallback",
    ".uid_fallback", ".uid_fallback_status", ".uid_fallback_reason"
  ))
}
