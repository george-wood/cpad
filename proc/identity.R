'.__module__.'

#' Probable split identities: one officer who holds two UIDs.
#'
#' A UID is issued for an officer profile (first name, last name, appointment
#' date and birth year) or for a CLEAR employee number (`proc/officer.R`). A
#' changed surname or a corrected date therefore gives an officer a second UID
#' that the name key never links. Five signals in the built files point to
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
#' - Consumer: rows of a badge consumer with a name key (`badge_consumer` in
#'   `proc/spec.R`) that the name key resolves to one UID carry a star on
#'   days when the badge history gives that star to exactly one other UID,
#'   and no holder without a UID. A source that is not badge evidence adds no
#'   star to the history, so the star signal does not see a UID that only
#'   such a source has. Unrelated officers can be listed with each other's
#'   star, so the signal also needs the UIDs to agree on at least two of
#'   first name, last name, appointment date and birth year. The signal reads
#'   the built files only and feeds neither the badge history nor the lookup.
#'
#' A field agrees when the sets of its values over the lookup aliases of the
#' two UIDs intersect. Nulls never match. `candidates()` is a function of the
#' built files only, so a pair disappears once it is merged.
#'
#' The review sheet adds a sixth signal, which the build does not compute:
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
  proc/badge[normalize_star],
  proc/spec
)

#' The fields whose agreement a pair records in `same_<field>`.
#' @export
fields <- c("first_name", "last_name", "appointed", "yob")

#' The signals, in the order in which `signal` lists those that found a pair,
#' joined with `|`: for example `star`, `activity`, `force|activity` or
#' `star|name`.
#' @export
signals <- c("star", "force", "activity", "name", "consumer")

#' The least number of the `fields` on which the two UIDs of a pair of the
#' consumer signal agree.
#' @export
consumer_fields <- 2L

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

# Pairs of UIDs of the consumer signal from the badge consumers `consumers`,
# each a list of the `path` of its last stage and its `dates` columns. A row
# with a `uid` that is not `badge_date`, a whole-number star and a date is
# starred. It coincides with another UID when, on its dates, the badge
# history gives its star to that UID, to no third UID other than the row's
# own and to no holder without a UID. For each pair, from the side whose
# rows coincide with the other (`consumer_side`, the side with more such
# rows, then the larger share, then `a`): `consumer_rows`, the starred rows
# that coincide, `consumer_days`, the distinct days on which the other side
# holds the star, and `consumer_share`, the rows as a share of the side's
# starred rows in all the consumers.
consumer_pairs <- function(badge_path, consumers) {
  empty <- pl$DataFrame(uid_a = character(), uid_b = character(), consumer_side = character(),
                        consumer_rows = integer(), consumer_days = integer(), consumer_share = numeric())
  if (!length(consumers)) return(empty$lazy())
  dated <- pl$concat(!!!unname(Map(function(consumer, i) {
    rows <- pl$scan_parquet(consumer$path)$
      filter(pl$col("uid")$is_not_null() & pl$col("uid_reason")$ne("badge_date"))$
      with_row_index(".row")$
      select(pl$lit(i)$cast(pl$Int32)$alias(".source"), ".row", "uid",
             normalize_star(pl$col("star"))$alias("star"), !!!consumer$dates)
    pl$concat(!!!lapply(consumer$dates, function(date) {
      rows$select(".source", ".row", "uid", "star", pl$col(date)$cast(pl$Date)$alias("day"))
    }), how = "vertical")
  }, consumers, seq_along(consumers))), how = "vertical")$
    filter(pl$col("star")$is_not_null() & pl$col("day")$is_not_null())
  row <- c(".source", ".row", "uid")
  starred <- dated$select(!!!row)$unique()$group_by("uid")$agg(pl$len()$alias(".starred"))
  held <- dated$
    join(pl$scan_parquet(badge_path)$select("star", pl$col("uid")$alias(".holder"), pl$col("dt_start"),
                                            pl$coalesce("dt_end", "as_of")$alias(".end")), on = "star")$
    filter(pl$col("dt_start")$le(pl$col("day")) & pl$col("day")$le(pl$col(".end")))
  another <- pl$col(".holder")$is_not_null() & pl$col(".holder")$ne(pl$col("uid"))
  coinciding <- held$group_by(!!!row)$
    agg(pl$col(".holder")$is_null()$any()$alias(".unknown"),
        pl$col(".holder")$filter(another)$n_unique()$alias(".others"),
        pl$col(".holder")$filter(another)$min()$alias("other"))$
    filter(!pl$col(".unknown") & pl$col(".others")$eq(1L))$
    select(!!!row, "other")
  days <- held$join(coinciding, on = row)$
    filter(pl$col(".holder")$eq(pl$col("other")))$
    select("uid", "other", "day")$
    unique()$
    group_by("uid", "other")$
    agg(pl$len()$cast(pl$Int32)$alias("consumer_days"))
  first <- pl$col("uid")$lt(pl$col("other"))
  coinciding$group_by("uid", "other")$
    agg(pl$len()$cast(pl$Int32)$alias("consumer_rows"))$
    join(days, on = c("uid", "other"))$
    join(starred, on = "uid")$
    select(pl$when(first)$then(pl$col("uid"))$otherwise(pl$col("other"))$alias("uid_a"),
           pl$when(first)$then(pl$col("other"))$otherwise(pl$col("uid"))$alias("uid_b"),
           pl$when(first)$then(pl$lit("a"))$otherwise(pl$lit("b"))$alias("consumer_side"),
           "consumer_rows", "consumer_days",
           (pl$col("consumer_rows")$cast(pl$Float64) / pl$col(".starred")$cast(pl$Float64))$alias("consumer_share"))$
    group_by("uid_a", "uid_b")$
    agg(pl$col(c("consumer_side", "consumer_rows", "consumer_days", "consumer_share"))$
          sort_by("consumer_rows", "consumer_share", "consumer_side", descending = c(TRUE, TRUE, FALSE))$
          first())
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
#' - `consumer_rows`, `consumer_days`, `consumer_share` and `consumer_side`:
#'   for the side whose consumer rows carry a star that the badge history
#'   gives to the other side alone (`consumer_side`, `a` or `b`), those rows,
#'   the distinct days of them and their share of the side's starred rows,
#'   and otherwise 0, 0, 0 and blank (see `consumer_pairs()`).
#' - `same_first_name`, `same_last_name`, `same_appointed` and `same_yob`:
#'   whether the sets of the field's values over the two UIDs' lookup aliases
#'   intersect, nulls never matching. `fields_agree` counts them and
#'   `differs` is one of `differences`.
#' A pair is a candidate when it shares a force report, a star and at least
#' three fields, the first name, last name and birth year or appointment
#' date of one alias each, or consumer rows and at least `consumer_fields`
#' fields. The activity signal finds a pair with the first name, last name
#' and birth year of one alias each when the first activity of one UID falls
#' before its own earliest appointment date and on or after that of the
#' other, and the name signal finds the pairs of that kind that it does not.
#' `consumers` lists the badge consumers with a name key, each as the `path`
#' of its last stage and its `dates` columns (see `inputs()`).
#'
#' With `release`, a lazy frame of pairs (`uid_a` before `uid_b`) with the
#' counts `release_shifts` and `release_records` of the release signal, a
#' pair with `release_shifts` above 0 is also a candidate, `signal` lists
#' `release` last, and both counts follow `consumer_side`, 0 for the other
#' pairs.
#' @export
candidates <- function(officer_path, badge_path, force_path, shift_path, event_paths, consumers = list(),
                       release = NULL) {
  counts <- c("stars", "star_overlap_days", "force_reports", "activity_lead_days", "consumer_rows",
              "consumer_days", if (!is.null(release)) c("release_shifts", "release_records"))
  evidence <- append(counts, c("consumer_share", "consumer_side"), after = 6L)
  same <- paste0("same_", fields)
  on <- c("uid_a", "uid_b")
  pairs <- star_pairs(badge_path)$
    join(force_pairs(force_path), on = on, how = "full", coalesce = TRUE)$
    join(activity_pairs(officer_path, shift_path, event_paths), on = on, how = "full", coalesce = TRUE)$
    join(name_pairs(officer_path), on = on, how = "full", coalesce = TRUE)$
    join(consumer_pairs(badge_path, consumers), on = on, how = "full", coalesce = TRUE)
  if (!is.null(release)) {
    pairs <- pairs$join(release$select(!!!on, pl$col(c("release_shifts", "release_records"))$cast(pl$Int32)),
                        on = on, how = "full", coalesce = TRUE)
  }
  pairs <- pairs$with_columns(pl$col(counts)$fill_null(0L), pl$col("same_name")$fill_null(FALSE),
                              pl$col("consumer_share")$fill_null(0), pl$col("consumer_side")$fill_null(""))
  agreed <- agreement(pairs, officer_path)$
    with_columns(Reduce(`+`, lapply(same, function(s) pl$col(s)$cast(pl$Int32)))$alias("fields_agree"))
  activity <- pl$col("activity_lead_days")$gt(0L)
  used <- if (is.null(release)) signals else review_signals
  found_by <- list(
    star = pl$col("stars")$gt(0L) & pl$col("fields_agree")$ge(3L),
    force = pl$col("force_reports")$gt(0L),
    activity = activity,
    name = pl$col("same_name") & !activity,
    consumer = pl$col("consumer_rows")$gt(0L) & pl$col("fields_agree")$ge(consumer_fields),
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
    select(!!!c("uid_a", "uid_b", "signal", evidence, same, "fields_agree", "differs"))$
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
#' the shift stage and the event stages, in the order of `sources`, and the
#' badge consumers of `consumer_sources()`, named by source, each as the path
#' of its last stage and its `dates` columns. NULL without a badge roster or
#' a force source.
#' @export
inputs <- function(root = ".", sources = spec$sources()) {
  force <- spec$force_source(sources)
  if (is.null(force) || !any(vapply(sources, spec$badge_roster, logical(1)))) return(NULL)
  consumers <- consumer_sources(sources)
  list(
    officer_path = file.path(root, spec$officer_path()),
    badge_path = file.path(root, spec$badge_path()),
    force_path = file.path(root, spec$stage_path(force, "event")),
    shift_path = file.path(root, spec$stage_path(spec$shift_source(sources), "shift")),
    event_paths = vapply(spec$event_sources(sources),
                         function(s) file.path(root, spec$stage_path(s, "event")), character(1)),
    consumers = stats::setNames(lapply(consumers, function(s) {
      list(path = file.path(root, spec$stage_path(s, utils::tail(spec$stages(s), 1L))),
           dates = s$badge_consumer$dates)
    }), vapply(consumers, function(s) s$name, character(1)))
  )
}

#' The badge consumers whose rows can carry both a UID resolved by name and a
#' star, those with a name key, in the order of `sources`: the sources that
#' the consumer signal reads.
#' @export
consumer_sources <- function(sources = spec$sources()) {
  Filter(function(s) !is.null(s$badge_consumer) && !spec$nameless(s), sources)
}
