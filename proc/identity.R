'.__module__.'

#' Probable split identities: one officer who holds two UIDs.
#'
#' A UID is issued for an officer profile (first name, last name, appointment
#' date and birth year) or for a CLEAR employee number (`proc/officer.R`). A
#' changed surname or a corrected date therefore gives an officer a second UID
#' that the name key never links. Four signals in the built files point to
#' such pairs of UIDs:
#'
#' - Star: the two UIDs hold one star on overlapping days in the badge
#'   history, an open interval running to its `as_of`. Unrelated officers
#'   hand a star over on a shared day, so the signal also needs the UIDs to
#'   agree on at least three of first name, last name, appointment date and
#'   birth year.
#' - Force: the two UIDs are the officer of one use-of-force report.
#' - Activity: an alias of each UID has the same first name, last name and
#'   birth year, and the first shift or event row of one UID falls before its
#'   own earliest appointment date and on or after that of the other. An
#'   appointment date is not stable across source extracts, so a profile with
#'   a later date can begin after the officer's first recorded activity.
#' - Name: an alias of each UID has the same first name, last name and birth
#'   year, or the same first name, last name and appointment date, and the
#'   activity signal does not find the pair, so `signal` never lists both
#'   activity and name. `differs` tells the two kinds apart: it is
#'   `appointed` for the first and `yob` for the second, or `none` when the
#'   aliases of the two UIDs also share the other field.
#'
#' A field agrees when the sets of its values over the lookup aliases of the
#' two UIDs intersect. Nulls never match. `candidates()` is a function of the
#' built files only, so a pair disappears once it is merged.
#'
#' The review sheet adds a fifth signal, which the build does not compute:
#'
#' - Release: in 2020, which both assignment releases cover, a p602033 record
#'   that the release boundary leaves out and a p254365 record give one shift
#'   of one member under an alias of each UID. `proc/identity_review.R` finds
#'   these pairs and passes them to `candidates()` in `release`.
#'
#' `diagnostics.md` counts the candidates (`proc/diagnostics.R`), and
#' `proc/identity_review.R` writes them to a private review sheet and turns
#' its reviewed decisions into rows of the UID registry.

box::use(
  polars[pl],
  proc/spec
)

#' The fields whose agreement a pair records in `same_<field>`.
#' @export
fields <- c("first_name", "last_name", "appointed", "yob")

#' The signals, in the order in which `signal` lists those that found a pair,
#' joined with `|`: for example `star`, `activity`, `force|activity` or
#' `star|name`.
#' @export
signals <- c("star", "force", "activity", "name")

#' The signals of the review sheet: `signals` and then `release`, which only
#' the review computes (`proc/identity_review.R`).
#' @export
review_signals <- c(signals, "release")

#' Values of `differs`: the one field that differs when three agree, `none`
#' when all four agree and otherwise `several`.
#' @export
differences <- c(fields, "none", "several")

# Pairs of UIDs that hold one star on overlapping days, with the distinct
# stars and the largest inclusive overlap in days. Rows without a `uid` are
# left out.
star_pairs <- function(badge_path) {
  day <- function(column) column$cast(pl$Int32)
  held <- pl$scan_parquet(badge_path)$
    filter(pl$col("uid")$is_not_null())$
    select("star", pl$col("uid")$alias("uid_a"), day(pl$col("dt_start"))$alias("start_a"),
           day(pl$coalesce("dt_end", "as_of"))$alias("end_a"))$
    unique()
  held$join(held$rename(uid_a = "uid_b", start_a = "start_b", end_a = "end_b"), on = "star")$
    filter(pl$col("uid_a")$lt(pl$col("uid_b")) & pl$col("start_a")$le(pl$col("end_b")) &
             pl$col("start_b")$le(pl$col("end_a")))$
    group_by("uid_a", "uid_b")$
    agg(
      pl$col("star")$n_unique()$cast(pl$Int32)$alias("stars"),
      (pl$min_horizontal("end_a", "end_b") - pl$max_horizontal("start_a", "start_b") + 1L)$
        max()$cast(pl$Int32)$alias("star_overlap_days")
    )
}

# Pairs of UIDs that are the officer of one use-of-force report, with the
# number of such reports.
force_pairs <- function(force_path) {
  id <- spec$force_source()$id
  officers <- pl$scan_parquet(force_path)$
    filter(pl$col("uid")$is_not_null())$
    select(id, pl$col("uid")$alias("uid_a"))$
    unique()
  officers$join(officers$rename(uid_a = "uid_b"), on = id)$
    filter(pl$col("uid_a")$lt(pl$col("uid_b")))$
    group_by("uid_a", "uid_b")$
    agg(pl$col(id)$n_unique()$cast(pl$Int32)$alias("force_reports"))
}

# The pairs of distinct UIDs among the lookup aliases `aliases` with the same
# first name, last name and `third` field, the birth year by default, on one
# alias each, as `uid` and `other`, each pair both ways round. Nulls never
# match.
namesakes <- function(aliases, third = "yob") {
  name <- c("first_name", "last_name", third)
  named <- aliases$drop_nulls(!!!name)$select("uid", !!!name)$unique()
  named$join(named$rename(uid = "other"), on = name)$
    filter(pl$col("uid")$ne(pl$col("other")))$
    select("uid", "other")$
    unique()
}

# Pairs of UIDs with the same first name, last name and birth year, or the
# same first name, last name and appointment date, on one alias each, flagged
# in `same_name`.
name_pairs <- function(officer_path) {
  uid <- pl$col("uid")
  aliases <- pl$scan_parquet(officer_path)$filter(uid$is_not_null())
  pl$concat(namesakes(aliases), namesakes(aliases, "appointed"), how = "vertical")$
    filter(uid$lt(pl$col("other")))$
    unique()$
    select(uid$alias("uid_a"), pl$col("other")$alias("uid_b"), pl$lit(TRUE)$alias("same_name"))
}

# Pairs of UIDs with the same first name, last name and birth year on one
# alias each, of which one, the late side, has its first activity (a shift
# `date` or an event `dt`) before its own earliest appointment date and on or
# after that of the other, with the days from that first activity to the late
# side's earliest appointment date. Only one UID of a pair can be the late
# side, and a UID without an appointment date is neither.
activity_pairs <- function(officer_path, shift_path, event_paths) {
  day <- function(column) column$cast(pl$Int32)
  aliases <- pl$scan_parquet(officer_path)$filter(pl$col("uid")$is_not_null())
  appointed <- aliases$group_by("uid")$
    agg(day(pl$col("appointed"))$min()$alias("appointed"))$
    filter(pl$col("appointed")$is_not_null())
  dated <- c(list(pl$scan_parquet(shift_path)$select("uid", day(pl$col("date"))$alias("day"))),
             lapply(event_paths, function(path) {
               pl$scan_parquet(path)$select("uid", day(pl$col("dt")$cast(pl$Date))$alias("day"))
             }))
  first <- pl$concat(!!!dated, how = "vertical")$
    filter(pl$col("uid")$is_not_null())$
    group_by("uid")$
    agg(pl$col("day")$min()$alias("first"))
  late <- appointed$join(first, on = "uid")$filter(pl$col("first")$lt(pl$col("appointed")))
  uid <- pl$col("uid")
  other <- pl$col("other")
  late$join(namesakes(aliases), on = "uid")$
    join(appointed$rename(uid = "other", appointed = "appointed_other"), on = "other")$
    filter(pl$col("appointed_other")$le(pl$col("first")))$
    group_by(pl$when(uid$lt(other))$then(uid)$otherwise(other)$alias("uid_a"),
             pl$when(uid$lt(other))$then(other)$otherwise(uid)$alias("uid_b"))$
    agg((pl$col("appointed") - pl$col("first"))$max()$cast(pl$Int32)$alias("activity_lead_days"))
}

# Whether the sets of each field's values over the lookup aliases of the two
# UIDs of a pair intersect, in `same_<field>`.
agreement <- function(pairs, officer_path) {
  aliases <- pl$scan_parquet(officer_path)$filter(pl$col("uid")$is_not_null())
  for (field in fields) {
    same <- paste0("same_", field)
    values <- aliases$filter(pl$col(field)$is_not_null())$
      select(pl$col("uid")$alias("uid_a"), field)$
      unique()
    shared <- pairs$select("uid_a", "uid_b")$
      join(values, on = "uid_a")$
      join(values$rename(uid_a = "uid_b"), on = c("uid_b", field))$
      select("uid_a", "uid_b")$
      unique()$
      with_columns(pl$lit(TRUE)$alias(same))
    pairs <- pairs$join(shared, on = c("uid_a", "uid_b"), how = "left")$
      with_columns(pl$col(same)$fill_null(FALSE))
  }
  pairs
}

#' Candidate pairs of UIDs that may be one officer, from the officer lookup,
#' the badge history, the force table, the shift stage and the event stages
#' (`event_paths`). One row per unordered pair of distinct UIDs (`uid_a`
#' before `uid_b`), sorted by them:
#' - `signal`: the `signals` that found the pair, in their order, joined with
#'   `|`.
#' - `stars`: the distinct stars that both hold on overlapping intervals,
#'   an interval ending at `dt_end` or else `as_of`, and `star_overlap_days`
#'   the largest inclusive overlap in days.
#' - `force_reports`: the reports on which both are the officer.
#' - `activity_lead_days`: for the activity signal, the days from the late
#'   side's first activity, its first shift `date` or event `dt`, to its
#'   earliest appointment date, and otherwise 0.
#' - `same_first_name`, `same_last_name`, `same_appointed` and `same_yob`:
#'   whether the sets of the field's values over the two UIDs' lookup aliases
#'   intersect, nulls never matching. `fields_agree` counts them and
#'   `differs` is one of `differences`.
#' A pair is a candidate when it shares a force report, a star and at least
#' three fields, or the first name, last name and birth year or appointment
#' date of one alias each. The activity signal finds a pair with the first
#' name, last name and birth year of one alias each when the first activity
#' of one UID falls before its own earliest appointment date and on or after
#' that of the other, and the name signal finds the pairs of the last kind
#' that it does not.
#'
#' With `release`, a lazy frame of pairs (`uid_a` before `uid_b`) with the
#' counts `release_shifts` and `release_records` of the release signal, a
#' pair with `release_shifts` above 0 is also a candidate, `signal` lists
#' `release` last, and both counts follow `activity_lead_days`, 0 for the
#' other pairs.
#' @export
candidates <- function(officer_path, badge_path, force_path, shift_path, event_paths, release = NULL) {
  counts <- c("stars", "star_overlap_days", "force_reports", "activity_lead_days",
              if (!is.null(release)) c("release_shifts", "release_records"))
  same <- paste0("same_", fields)
  on <- c("uid_a", "uid_b")
  pairs <- star_pairs(badge_path)$
    join(force_pairs(force_path), on = on, how = "full", coalesce = TRUE)$
    join(activity_pairs(officer_path, shift_path, event_paths), on = on, how = "full", coalesce = TRUE)$
    join(name_pairs(officer_path), on = on, how = "full", coalesce = TRUE)
  if (!is.null(release)) {
    pairs <- pairs$join(release$select(!!!on, pl$col(c("release_shifts", "release_records"))$cast(pl$Int32)),
                        on = on, how = "full", coalesce = TRUE)
  }
  pairs <- pairs$with_columns(pl$col(counts)$fill_null(0L), pl$col("same_name")$fill_null(FALSE))
  agreed <- agreement(pairs, officer_path)$
    with_columns(Reduce(`+`, lapply(same, function(s) pl$col(s)$cast(pl$Int32)))$alias("fields_agree"))
  activity <- pl$col("activity_lead_days")$gt(0L)
  used <- if (is.null(release)) signals else review_signals
  found_by <- list(
    star = pl$col("stars")$gt(0L) & pl$col("fields_agree")$ge(3L),
    force = pl$col("force_reports")$gt(0L),
    activity = activity,
    name = pl$col("same_name") & !activity,
    release = if (!is.null(release)) pl$col("release_shifts")$gt(0L)
  )[used]
  differs <- pl$when(pl$col("fields_agree")$eq(4L))$then(pl$lit("none"))$
    when(pl$col("fields_agree")$lt(3L))$then(pl$lit("several"))
  for (field in fields) differs <- differs$when(!pl$col(paste0("same_", field)))$then(pl$lit(field))
  found <- agreed$
    filter(Reduce(`|`, found_by))$
    with_columns(
      pl$concat_str(!!!lapply(used, function(s) pl$when(found_by[[s]])$then(pl$lit(s))),
                    separator = "|", ignore_nulls = TRUE)$alias("signal"),
      differs$otherwise(pl$lit(NA_character_))$alias("differs")
    )$
    select(!!!c("uid_a", "uid_b", "signal", counts, same, "fields_agree", "differs"))$
    sort("uid_a", "uid_b")
  as.data.frame(found$collect())
}

#' Candidate pairs by differing field (rows, in the order of `differences`)
#' and signal (columns): one column for each of `signals`, in their order,
#' with the pairs that it alone found, then `combined` with the pairs found
#' by more than one. With totals, in `pairs`, and the number of distinct UIDs
#' in them, in `uids`.
#' @export
tally <- function(found) {
  signal <- ifelse(found$signal %in% signals, found$signal, "combined")
  pairs <- unclass(table(factor(found$differs, differences), factor(signal, c(signals, "combined"))))
  pairs <- cbind(pairs, total = rowSums(pairs))
  list(pairs = rbind(pairs, total = colSums(pairs)), uids = length(unique(c(found$uid_a, found$uid_b))))
}

#' The files that `candidates()` reads under `root`, as its arguments: the
#' officer lookup, the badge history, the event stage of the force source,
#' the shift stage and the event stages, in the order of `sources`. NULL
#' without a badge roster or a force source.
#' @export
inputs <- function(root = ".", sources = spec$sources()) {
  force <- spec$force_source(sources)
  if (is.null(force) || !any(vapply(sources, spec$badge_roster, logical(1)))) return(NULL)
  list(
    officer_path = file.path(root, spec$officer_path()),
    badge_path = file.path(root, spec$badge_path()),
    force_path = file.path(root, spec$stage_path(force, "event")),
    shift_path = file.path(root, spec$stage_path(spec$shift_source(sources), "shift")),
    event_paths = vapply(spec$event_sources(sources),
                         function(s) file.path(root, spec$stage_path(s, "event")), character(1))
  )
}
