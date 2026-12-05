'.__module__.'

box::use(
  polars[pl],
  proc/officer
)

comparison_key <- function(columns) paste0(".uid_key_", columns)

# Keep original source fields while normalizing the match columns.
with_key <- function(frame, columns) {
  officer$normalize(frame, columns, output = comparison_key(columns))
}

lookup <- function(path, columns) {
  frame <- pl$scan_parquet(path)
  if (!"uid_status" %in% names(frame)) {
    frame <- frame$with_columns(
      pl$when(pl$col("uid")$is_not_null())$then(pl$lit("resolved"))$
        otherwise(pl$lit("unmatched"))$alias("uid_status"),
      pl$lit("officer_lookup")$alias("uid_reason")
    )
  }
  with_key(frame, columns)
}

# Every equally ranked alias participates. Multiple aliases for one UID may
# collapse, but multiple UIDs or disputed aliases keep the result unresolved.
ranked <- function(frame, grouping, appointed = FALSE) {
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
    select(!!!c(grouping, "uid", "uid_status", "uid_reason", if (appointed) "appointed"))
}

incomplete_key <- function(columns) {
  required <- intersect(columns, c("first_name", "last_name", "appointed", "appointed_year"))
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

#' Join UID to other data using all equally ranked exact candidates.
#' An appointment-year key with no birth year needs an existing missing-year
#' alias in the lookup. It cannot infer a birth year from the coarse date.
#' @export
join <- function(db, on, validate = TRUE,
                 officer_path = "private/officer.parquet") {
  if (missing(on)) on <- officer$key()
  original <- pl$scan_parquet(db)
  keys <- comparison_key(on)
  source <- with_key(original, on)
  candidates <- ranked(
    lookup(officer_path, on)$filter(!incomplete_key(on)), keys,
    appointed = !"appointed" %in% names(original)
  )
  result <- source$join(candidates, on = keys, how = "left", nulls_equal = TRUE)$
    with_columns(
      pl$col("uid_status")$fill_null("unmatched"),
      pl$when(incomplete_key(on))$then(pl$lit("incomplete_officer_key"))$
        otherwise(pl$col("uid_reason")$fill_null("no_officer_candidate"))$alias("uid_reason")
    )
  finalize(result, original, validate,
    c(keys, setdiff(unique(c(on, officer$key())), "appointed"))
  )
}

#' Join UID at the nearest eligible birth year on or above the source bound.
#' A same-year tie remains ambiguous. Only a missing bound or a group without
#' known birth years uses by-only fallback.
#' @export
join_asof <- function(db, validate = TRUE, tolerance = NULL,
                      left_on = "yob_lower", right_on = "yob", ..., by,
                      officer_path = "private/officer.parquet") {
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
