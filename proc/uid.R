'.__module__.'

box::use(
  polars[pl],
  proc/badge,
  proc/officer,
  proc/spec
)

comparison_key <- function(columns) paste0(".uid_key_", columns)

#' The `uid_reason` of a row that resolves only because the officers
#' appointed after its date are ruled out (see `join()`).
#' @export
later_hires_reason <- "later_hires_ruled_out"

#' The `uid_reason` of a row that resolves on its key without the birth year
#' because the key with it finds no alias (see `join()`).
#' @export
birth_year_reason <- "birth_year_mismatch"

#' The `uid_reason` at the keyed stage of a row that names its officer by an
#' anonymized member ID alone, without a name, which the event stage resolves
#' through the officer crosswalk (see `join()` and `join_member()`).
#' @export
anonymized_reason <- "anonymized_member"

#' The `uid_reason` of a row resolved through the officer crosswalk
#' (`proc/member.R`), by the crosswalk's `source` and `confidence`: named by
#' the exact join, the arrests, the unit or the beat, by the beat at low
#' confidence, or unresolved (see `join_member()`).
#' @export
member_reasons <- c(exact = "member_exact", arrest = "member_arrest", unit = "member_unit",
                    beat = "member_beat", beat_low = "member_beat_low", unmatched = "member_unmatched")

#' The `uid_reason` of `member_reasons` of each row of the officer crosswalk,
#' by its `source` and `confidence`, as an expression: `member_unmatched`
#' without a source.
#' @export
member_reason <- function() {
  source <- pl$col("source")
  reason <- pl$when(source$eq("beat") & pl$col("confidence")$eq("low"))$then(pl$lit(member_reasons[["beat_low"]]))
  for (name in c("exact", "arrest", "unit", "beat")) {
    reason <- reason$when(source$eq(name))$then(pl$lit(member_reasons[[name]]))
  }
  reason$otherwise(pl$lit(member_reasons[["unmatched"]]))
}

# Keep original source fields while normalizing the match columns.
with_key <- function(frame, columns) {
  officer$normalize(frame, columns, output = comparison_key(columns))
}

# The aliases of the lookup at `path` with the comparison keys of `columns`
# and `.uid_hired`, the earliest appointment date of the alias's officer: the
# earliest among the aliases of its `uid`, so that a reappointed officer
# keeps the first date, or the alias's own without a `uid`.
lookup <- function(path, columns) {
  with_key(pl$scan_parquet(path), columns)$with_columns(
    pl$when(pl$col("uid")$is_not_null())$then(pl$col("appointed")$min()$over("uid"))$
      otherwise(pl$col("appointed"))$alias(".uid_hired")
  )
}

# Whether a key has the appointment date or year, which rules out later
# hires by itself.
dated_key <- function(columns) any(c("appointed", "appointed_year") %in% columns)

# The rows of `frame` with `.uid_date`, the date by which a candidate must
# have been appointed: the column `appointed_by` of the rows or, for a list
# of a `path`, a `column` and `by`, that column of the file at `path` on the
# row's values of `by`, which must be unique there.
dated <- function(frame, appointed_by) {
  if (is.character(appointed_by)) {
    return(frame$with_columns(pl$col(appointed_by)$cast(pl$Date)$alias(".uid_date")))
  }
  other <- pl$scan_parquet(appointed_by$path)$
    select(!!!appointed_by$by, pl$col(appointed_by$column)$cast(pl$Date)$alias(".uid_date"))
  frame$join(other, on = appointed_by$by, how = "left")
}

# Before the first appointment date of a key's candidates.
before_all <- as.Date("0001-01-01")

# The candidates of each row as of its date, with the officers appointed
# after it ruled out. `rows` have the comparison keys `keys` and `.uid_date`,
# and `aliases` the keys and `.uid_hired`. A key's candidates change only on
# their appointment dates, so `rows` gains `.uid_epoch`, the latest of them on
# or before the row's date, or `before_all`, and `eligible` repeats each alias
# for each epoch of its key on or after its appointment date, and for
# `before_all` when it has none. A row without a date gets no epoch.
as_of_dates <- function(rows, aliases, keys) {
  epochs <- aliases$filter(pl$col(".uid_hired")$is_not_null())$
    select(!!!keys, pl$col(".uid_hired")$alias(".uid_epoch"))$
    unique()
  latest <- rows$filter(pl$col(".uid_date")$is_not_null())$select(!!!keys, ".uid_date")$unique()$
    join(epochs, on = keys, nulls_equal = TRUE)$
    filter(pl$col(".uid_epoch")$le(pl$col(".uid_date")))$
    group_by(!!!keys, ".uid_date")$
    agg(pl$col(".uid_epoch")$max())
  eligible <- pl$concat(
    aliases$join(epochs, on = keys, nulls_equal = TRUE)$
      filter(pl$col(".uid_hired")$is_null() | pl$col(".uid_hired")$le(pl$col(".uid_epoch"))),
    aliases$filter(pl$col(".uid_hired")$is_null())$with_columns(pl$lit(before_all)$alias(".uid_epoch")),
    how = "vertical"
  )
  list(
    rows = rows$join(latest, on = c(keys, ".uid_date"), how = "left", nulls_equal = TRUE)$
      with_columns(pl$when(pl$col(".uid_date")$is_not_null())$
                     then(pl$col(".uid_epoch")$fill_null(pl$lit(before_all)))$
                     otherwise(pl$lit(as.Date(NA)))$alias(".uid_epoch")),
    eligible = eligible
  )
}

# The rows of `frame`, the result of a join, with the outcome of their
# candidates as of their date, `ruled`, a frame of `by` and the `uid` it
# resolves to in `.uid_ruled` (and `.uid_ruled_appointed`). Drops `.uid_date`
# and the columns of `drop`. `apply_ruled()` applies the outcome.
attach_ruled <- function(frame, ruled, by, drop = character()) {
  frame$join(ruled, on = by, how = "left", nulls_equal = TRUE)$drop(!!!c(".uid_date", drop))
}

# The rows of `frame`, with the outcome of ruling out later hires in
# `.uid_ruled` (see `attach_ruled()`), applied where it resolves the row and
# the join did not, or resolved it to another officer, unless the star + date
# fallback resolved the row (`.badge_settled`). Such a row takes that `uid`,
# `uid_status` resolved and `uid_reason` `later_hires_reason`, and with
# `.uid_ruled_appointed` its `appointed`. Drops the `.uid_ruled` columns.
apply_ruled <- function(frame) {
  schema <- names(frame$collect_schema())
  appointed <- ".uid_ruled_appointed" %in% schema
  applies <- pl$col(".uid_ruled")$is_not_null() &
    (pl$col("uid_status")$ne("resolved") | pl$col("uid")$ne_missing(pl$col(".uid_ruled")))
  if (".badge_settled" %in% schema) applies <- applies & pl$col(".badge_settled")$not()
  frame$
    with_columns(
      pl$when(applies)$then(pl$col(".uid_ruled"))$otherwise(pl$col("uid"))$alias("uid"),
      pl$when(applies)$then(pl$lit("resolved"))$otherwise(pl$col("uid_status"))$alias("uid_status"),
      pl$when(applies)$then(pl$lit(later_hires_reason))$otherwise(pl$col("uid_reason"))$alias("uid_reason"),
      !!!if (appointed) list(
        pl$when(applies)$then(pl$col(".uid_ruled_appointed"))$otherwise(pl$col("appointed"))$alias("appointed")
      )
    )$
    drop(!!!c(".uid_ruled", if (appointed) ".uid_ruled_appointed"))
}

# The rows of `joined`, the name-key join on the comparison keys `keys` of
# rows with `.uid_date`, with the outcome of their candidates from `aliases`
# as of their date in `.uid_ruled` (see `join()`), for `apply_ruled()`. With
# `appointed`, `.uid_ruled_appointed` is the appointment date that the
# aliases of that officer as of the row's date share.
rule_out_later_hires <- function(joined, aliases, keys, appointed) {
  epoch <- as_of_dates(joined, aliases, keys)
  ruled <- ranked(epoch$eligible, c(keys, ".uid_epoch"), appointed = appointed)$
    filter(pl$col("uid_status")$eq("resolved"))$
    select(!!!keys, ".uid_epoch", pl$col("uid")$alias(".uid_ruled"),
           !!!if (appointed) list(pl$col("appointed")$alias(".uid_ruled_appointed")))
  attach_ruled(epoch$rows, ruled, c(keys, ".uid_epoch"), drop = ".uid_epoch")
}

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

# A row whose key has the first and last names and whose normalized names
# are a placeholder name (`officer$placeholder_name()`) identifies no
# officer. Its reason is `placeholder_name`, which takes precedence over an
# incomplete key, as in the lookup.
placeholder_key <- function(columns) {
  if (!all(c("first_name", "last_name") %in% columns)) return(pl$lit(FALSE))
  officer$placeholder_name(comparison_key("first_name"), comparison_key("last_name"))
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
# With `appointed_by` and a key without the appointment date or year, the
# rows also have the outcome of ruling out later hires in `.uid_ruled`, not
# yet applied (`rule_out_later_hires()`, `apply_ruled()`).
name_key <- function(db, on, officer_path, candidates = FALSE, where = NULL, appointed_by = NULL) {
  ruled <- !is.null(appointed_by) && !dated_key(on)
  original <- source_rows(db, where)
  if (ruled) original <- dated(original, appointed_by)
  keys <- comparison_key(on)
  aliases <- lookup(officer_path, on)$filter(!incomplete_key(on))
  appointed <- !"appointed" %in% names(original)
  matched <- ranked(aliases, keys, appointed = appointed, candidates = candidates)
  joined <- with_key(original, on)$join(matched, on = keys, how = "left", nulls_equal = TRUE)$
    with_columns(
      pl$col("uid_status")$fill_null("unmatched"),
      pl$when(placeholder_key(on))$then(pl$lit("placeholder_name"))$
        when(incomplete_key(on))$then(pl$lit("incomplete_officer_key"))$
        otherwise(pl$col("uid_reason")$fill_null("no_officer_candidate"))$alias("uid_reason")
    )
  if (ruled) rule_out_later_hires(joined, aliases, keys, appointed) else joined
}

# The rows of `result`, a join on the comparison keys of `on` before they are
# dropped, with the key without the birth year applied: a row whose key finds
# no alias (`no_officer_candidate`) and that the star + date fallback leaves
# unresolved takes the `uid` of the aliases of its key without the birth year
# where they have one `uid` and none is disputed, with `uid_status` resolved
# and `uid_reason` `birth_year_reason`.
without_birth_year <- function(result, on, officer_path) {
  key <- setdiff(on, "yob")
  keys <- comparison_key(key)
  resolved <- ranked(lookup(officer_path, key)$filter(!incomplete_key(key)), keys)$
    filter(pl$col("uid_status")$eq("resolved"))$
    select(!!!keys, pl$col("uid")$alias(".uid_birth_year"))
  applies <- pl$col("uid_reason")$eq("no_officer_candidate")$fill_null(FALSE) &
    pl$col("uid")$is_null() & pl$col(".uid_birth_year")$is_not_null()
  result$join(resolved, on = keys, how = "left", nulls_equal = TRUE)$
    with_columns(
      pl$when(applies)$then(pl$col(".uid_birth_year"))$otherwise(pl$col("uid"))$alias("uid"),
      pl$when(applies)$then(pl$lit("resolved"))$otherwise(pl$col("uid_status"))$alias("uid_status"),
      pl$when(applies)$then(pl$lit(birth_year_reason))$otherwise(pl$col("uid_reason"))$alias("uid_reason")
    )$
    drop(".uid_birth_year")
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
#' only the first and last names. A row with a placeholder name
#' (`officer$placeholder_name()`) has the reason `placeholder_name`, also
#' when its key is incomplete. With `badge_path`, the badge history, rows
#' that the name key leaves unresolved take the star + date fallback of
#' `proc/badge.R` at the date columns `badge_dates`. A source without
#' `appointed` then gives a row the fallback resolves its officer's
#' appointment date. With `partition`, a column, `on` is a list of keys named
#' by its values, and each row joins on the key of its value
#' (`spec$check_sources()`).
#'
#' With `appointed_by`, a key without the appointment date or year rules out
#' later hires. `appointed_by` names the column of the row's date, or is a
#' list of the `path` of another table, its date `column` and the columns
#' `by` that find the row's record in it. A candidate whose officer was first
#' appointed after the row's date, by the earliest appointment date among the
#' aliases of its `uid` (an alias without a `uid` by its own), is left out of
#' the row's candidates. When the candidates left have one `uid` and none is
#' disputed, the row resolves to it, with `uid_reason` `later_hires_reason`,
#' where it would otherwise be unresolved. Otherwise the row keeps the outcome
#' of all its candidates, also when every candidate was appointed after its
#' date. A candidate without an appointment date stays, and a row without a
#' date keeps the outcome of all its candidates. With `badge_path`, the star +
#' date fallback comes first, on the outcome of all the candidates: the rule
#' applies only to the rows that the fallback leaves unresolved.
#'
#' With `yob_fallback`, on a key `on` of the first name, last name,
#' appointment date and birth year, a row whose key finds no alias
#' (`no_officer_candidate`) and that the star + date fallback leaves
#' unresolved joins again on the key without the birth year. Where that
#' key's aliases have one `uid` and none is disputed, the row resolves to it,
#' with `uid_reason` `birth_year_reason`: the lookup has the officer's name
#' and appointment date, but not with the row's birth year.
#'
#' With `member`, a column of anonymized member IDs, a row without a first or
#' last name and with a member ID is unmatched, with `uid_reason`
#' `anonymized_reason`, for `join_member()` to resolve.
#' @export
join <- function(db, on, validate = TRUE,
                 officer_path = spec$officer_path(),
                 badge_path = NULL, badge_dates = NULL, partition = NULL, where = NULL,
                 appointed_by = NULL, yob_fallback = FALSE, member = NULL) {
  if (missing(on)) on <- officer$key()
  if (!is.null(partition)) {
    parts <- lapply(partitions(db, on, partition), function(p) {
      join(db, p$on, validate, officer_path, badge_path, badge_dates, where = p$where,
           appointed_by = appointed_by, yob_fallback = yob_fallback, member = member)
    })
    return(pl$concat(!!!unname(parts), how = "vertical"))
  }
  original <- source_rows(db, where)
  keys <- comparison_key(on)
  result <- name_key(db, on, officer_path, candidates = !is.null(badge_path), where = where,
                     appointed_by = appointed_by)
  if (!is.null(badge_path)) {
    result <- badge$settle(result, keys, badge_dates, badge_path, officer_path)
    if (!"appointed" %in% names(original)) result <- officer_appointed(result, officer_path)
  }
  if (".uid_ruled" %in% names(result$collect_schema())) result <- apply_ruled(result)
  if (yob_fallback) result <- without_birth_year(result, on, officer_path)
  if (!is.null(badge_path)) result <- result$drop(".uid_candidates", ".badge_settled")
  if (!is.null(member)) result <- anonymized(result, member)
  finalize(result, original, validate,
    c(keys, setdiff(unique(c(on, officer$key())), "appointed"))
  )
}

# The rows of `result`, a join before its key columns are dropped, with the
# rows that name no officer but by a member ID in the column `member`
# unmatched, with `uid_reason` `anonymized_reason`.
anonymized <- function(result, member) {
  named <- intersect(c("first_name", "last_name"), names(result$collect_schema()))
  anonymous <- pl$col(member)$is_not_null() &
    pl$all_horizontal(!!!lapply(named, function(name) pl$col(name)$is_null()))
  result$with_columns(
    pl$when(anonymous)$then(pl$lit(NA_character_))$otherwise(pl$col("uid"))$alias("uid"),
    pl$when(anonymous)$then(pl$lit("unmatched"))$otherwise(pl$col("uid_status"))$alias("uid_status"),
    pl$when(anonymous)$then(pl$lit(anonymized_reason))$otherwise(pl$col("uid_reason"))$alias("uid_reason")
  )
}

#' The rows of `db`, a path or a lazy frame, resolved through the officer
#' crosswalk at `member_path` (`proc/member.R`) by their member ID in the
#' column `column`. Rows without UID columns all resolve so; rows with them,
#' only those with `uid_reason` `anonymized_reason` (see `join()`), and the
#' others keep theirs. A resolved row takes the crosswalk's `uid` for its
#' member ID, `uid_status` resolved where it has one and unmatched otherwise,
#' and the `uid_reason` of `member_reasons` for the crosswalk's `source` and
#' `confidence`: `member_unmatched` for a member ID without a `uid` or not in
#' the crosswalk, or a row without one.
#' @export
join_member <- function(db, member_path, column = "member_id") {
  frame <- if (is.character(db)) pl$scan_parquet(db) else db
  if (!"uid_reason" %in% names(frame$collect_schema())) {
    frame <- frame$with_columns(pl$lit(NA_character_)$alias("uid"), pl$lit("unmatched")$alias("uid_status"),
                                pl$lit(anonymized_reason)$alias("uid_reason"))
  }
  crosswalk <- pl$scan_parquet(member_path)$select(
    pl$col("member_id")$alias(column), pl$col("uid")$alias(".member_uid"), member_reason()$alias(".member_reason")
  )
  pending <- pl$col("uid_reason")$eq(anonymized_reason)$fill_null(FALSE)
  found <- pl$col(".member_uid")$is_not_null()
  frame$join(crosswalk, on = column, how = "left", validate = "m:1")$
    with_columns(
      pl$when(pending)$then(pl$col(".member_uid"))$otherwise(pl$col("uid"))$alias("uid"),
      pl$when(pending & found)$then(pl$lit("resolved"))$when(pending)$then(pl$lit("unmatched"))$
        otherwise(pl$col("uid_status"))$alias("uid_status"),
      pl$when(pending)$then(pl$col(".member_reason")$fill_null(pl$lit(member_reasons[["unmatched"]])))$
        otherwise(pl$col("uid_reason"))$alias("uid_reason")
    )$
    drop(".member_uid", ".member_reason")
}

#' The outcome of the star + date rule on every row of `db` with a star and a
#' date, beside the name-key `uid` and `uid_status` (see `badge$assess()`),
#' for the checks and diagnostics of a badge consumer. With `partition`, as
#' in `join()`, each row takes the key of its value, and the comparison keys
#' are left out. The fallback comes before ruling out later hires (see
#' `join()`), so the name-key outcome is that of all the candidates.
#' @export
badge_outcomes <- function(db, on, dates, badge_path,
                           officer_path = spec$officer_path(), partition = NULL) {
  assess <- function(on, where = NULL) {
    badge$assess(name_key(db, on, officer_path, candidates = TRUE, where = where),
                 comparison_key(on), dates, badge_path, officer_path)
  }
  if (is.null(partition)) return(assess(on))
  parts <- lapply(partitions(db, on, partition), function(p) {
    assess(p$on, p$where)$drop(!!!comparison_key(p$on))
  })
  pl$concat(!!!unname(parts), how = "vertical")
}

#' Join UID at the nearest eligible birth year on or above the source bound.
#' A same-year tie remains ambiguous. Only a missing bound or a group without
#' known birth years uses by-only fallback. A row with a placeholder name has
#' the reason `placeholder_name`, as in `join()`. With `appointed_by`, as in
#' `join()`, `by` without the appointment date rules out later hires: the
#' join also runs on the candidates as of the row's date, and where that
#' resolves the row and the join on all candidates did not, or resolved it to
#' another officer, the row takes that outcome, with `uid_reason`
#' `later_hires_reason`.
#' @export
join_asof <- function(db, validate = TRUE, tolerance = NULL,
                      left_on = "yob_lower", right_on = "yob", ..., by,
                      officer_path = spec$officer_path(), appointed_by = NULL) {
  original <- pl$scan_parquet(db)
  ruled <- !is.null(appointed_by) && !dated_key(by)
  keys <- comparison_key(by)
  source <- with_key(if (ruled) dated(original, appointed_by) else original, by)$with_columns(
    pl$col(left_on)$cast(pl$Int32, strict = FALSE)$alias(".uid_lower")
  )
  officer_rows <- lookup(officer_path, by)$filter(!incomplete_key(by))$with_columns(
    pl$col(right_on)$cast(pl$Int32, strict = FALSE)$alias(".uid_year")
  )
  if (!ruled) {
    result <- nearest_year(source, officer_rows, keys, by, tolerance, ...)
  } else {
    source <- source$with_row_index(".uid_row")
    epoch <- as_of_dates(source, officer_rows, keys)
    as_of <- nearest_year(epoch$rows$filter(pl$col(".uid_epoch")$is_not_null()), epoch$eligible,
                          c(keys, ".uid_epoch"), by, tolerance, ...)$
      filter(pl$col("uid_status")$eq("resolved"))$
      select(".uid_row", pl$col("uid")$alias(".uid_ruled"))
    result <- apply_ruled(attach_ruled(nearest_year(source, officer_rows, keys, by, tolerance, ...), as_of,
                                       ".uid_row", drop = ".uid_row"))
  }
  finalize(result, original, validate, c(
    keys, setdiff(by, "appointed"), left_on, right_on,
    ".uid_lower", ".uid_year", ".uid_has_year", ".uid_use_fallback",
    ".uid_fallback", ".uid_fallback_status", ".uid_fallback_reason"
  ))
}

# The join of `source` at the nearest eligible birth year (see
# `join_asof()`), from the candidate `officer_rows`, both with the columns
# `keys`, `.uid_lower` and `.uid_year`. `by` are the key columns, for an
# incomplete key.
nearest_year <- function(source, officer_rows, keys, by, tolerance, ...) {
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
      pl$when(placeholder_key(by))$then(pl$lit("placeholder_name"))$
        when(incomplete_key(by))$then(pl$lit("incomplete_officer_key"))$
        when(pl$col(".uid_use_fallback") & pl$col(".uid_fallback_status")$eq("resolved"))$
        then(pl$lit("unique_officer_without_birth_year"))$
        when(pl$col(".uid_use_fallback") & pl$col(".uid_fallback_reason")$is_not_null())$
        then(pl$col(".uid_fallback_reason"))$
        when(pl$col("uid_reason")$is_not_null())$then(pl$col("uid_reason"))$
        when(pl$col(".uid_has_year")$fill_null(FALSE))$then(pl$lit("no_birth_year_in_range"))$
        otherwise(pl$lit("no_officer_candidate"))$alias("uid_reason")
    )
  result
}
