'.__module__.'

#' Badge (star) history and the star + date fallback.
#'
#' The badge history (`spec$badge_path()`) has one row per piece of evidence
#' that an officer held a star over a span of days. It holds no names.
#'
#' - Roster rows are the released intervals of the badge roster source (star,
#'   in `proc/spec.R`). A row needs a star and a start date, and an end date,
#'   if any, on or after the start. Copies of one interval in one release are
#'   kept once, and a star type that differs among them becomes null. For each
#'   officer and star, only the intervals of the highest-ranked release that
#'   lists the pair are kept (`precedence`). Rows without a `uid` are all
#'   kept: nothing shows that two of them belong to one officer.
#' - Observed rows give, for each officer, star and observed evidence source,
#'   the first and last day the source shows the officer using the star, from
#'   its rows resolved by name. `days` counts the distinct days observed, and
#'   `as_of` is the last day the source observes any star.
#'
#' Nothing is merged across sources. An open interval (null `dt_end`) runs to
#' its own `as_of`. `overlap` is true when a row of another holder (another
#' `uid`, a null `uid` counting as one more holder) for the same star overlaps
#' the row in time.
#'
#' The fallback applies to rows of a badge consumer that the name key leaves
#' unresolved and that have a star and at least one date:
#' 1. The holders are the `uid` values of the badge rows for the star whose
#'    span, from `dt_start` to `dt_end` or else `as_of`, contains any of the
#'    row's dates, with no tolerance.
#' 2. A holder without a `uid` blocks the match (`unknown_holder`).
#' 3. A holder stays only if the row's normalized last name is the last name
#'    of one of the holder's aliases in the officer lookup
#'    (`surname_mismatch` when none stays).
#' 4. On a row the name key leaves ambiguous, a holder stays only if it is one
#'    of the row's name-key candidates (`not_a_name_candidate` when none stays).
#' 5. Exactly one holder left resolves the row: `uid` is that holder,
#'    `uid_status` resolved and `uid_reason` `badge_date`. Two or more
#'    (`tie`), or no holder at all (`no_holder`), leave the row unchanged.
#'
#' A consumer without a name key (an empty `on` in `proc/spec.R`) takes the
#' rule alone on every row, without steps 3 and 4, which need a name. Its
#' outcome gives the row its UID columns (`unnamed_status`).

box::use(
  polars[pl],
  proc/officer,
  proc/spec
)

#' Columns of the badge history, in order.
#' @export
columns <- c("star", "uid", "dt_start", "dt_end", "as_of", "badge_source", "star_type", "days",
             "overlap")

#' Outcomes of the star + date rule.
#' @export
outcome_labels <- c("resolved", "tie", "unknown_holder", "no_holder", "surname_mismatch",
                    "not_a_name_candidate")

#' The UID columns that the rule alone gives a row of a consumer without a
#' name key, by its `outcome`: one holder resolves the row, two or more
#' holders with a `uid` leave it ambiguous, and a holder without a `uid`, which
#' blocks the match, or no holder leave it unmatched. A row without a star or
#' a date has no outcome (NA) and an incomplete key.
#' @export
unnamed_status <- data.frame(
  outcome = c("resolved", "tie", "unknown_holder", "no_holder", NA),
  uid_status = c("resolved", "ambiguous", "unmatched", "unmatched", "unmatched"),
  uid_reason = c("badge_date", "multiple_uid_candidates", "no_resolved_officer_candidate", "no_officer_candidate",
                 "incomplete_officer_key")
)

#' A star number normalized for comparison: digits, optionally followed by a
#' decimal point and zeros, without leading zeros. Null when empty, not a
#' whole number, or zero.
#' @export
normalize_star <- function(column) {
  text <- column$cast(pl$String)$str$strip_chars()
  digits <- text$str$replace("[.]0+$", "")$str$strip_chars_start("0")
  pl$when(text$str$contains("^[0-9]+([.]0+)?$") & digits$ne(""))$then(digits)$
    otherwise(pl$lit(NA_character_))
}

key <- spec$badge_unique()

# The usable roster intervals of the keyed roster stage at `path`, ranked by
# `precedence` (highest first).
roster_rows <- function(path, precedence) {
  frame <- pl$scan_parquet(path)
  released <- as.data.frame(frame$select(pl$col("badge_source")$unique())$collect())$badge_source
  unknown <- setdiff(released, precedence)
  if (length(unknown) || anyNA(released)) {
    stop("The badge roster lists a `badge_source` without a rank in proc/spec.R.", call. = FALSE)
  }
  ranks <- pl$LazyFrame(badge_source = precedence, .badge_rank = seq_along(precedence))
  frame$
    select(normalize_star(pl$col("star"))$alias("star"), "uid", "dt_start", "dt_end", "as_of",
           "badge_source", "star_type")$
    filter(pl$col("star")$is_not_null() & pl$col("dt_start")$is_not_null())$
    filter(pl$col("dt_end")$is_null() | pl$col("dt_end")$ge(pl$col("dt_start")))$
    group_by(!!!key, "as_of")$
    agg(pl$when(pl$col("star_type")$n_unique()$eq(1))$then(pl$col("star_type")$first())$
          otherwise(pl$lit(NA_character_))$alias("star_type"))$
    join(ranks, on = "badge_source", how = "left")$
    with_columns(pl$col(".badge_rank")$min()$over("uid", "star")$alias(".badge_top"))$
    filter(pl$col("uid")$is_null() | pl$col(".badge_rank")$eq(pl$col(".badge_top")))$
    with_columns(pl$lit(NA_integer_)$cast(pl$Int32)$alias("days"))
}

# The span of each officer's observed use of each star in the keyed stage at
# `path`, from its rows resolved by name, dated by the column `date`.
observed_rows <- function(path, name, date) {
  pl$scan_parquet(path)$
    filter(pl$col("uid_status")$eq("resolved"))$
    select("uid", normalize_star(pl$col("star"))$alias("star"),
           pl$col(date)$cast(pl$Date)$alias(".badge_date"))$
    filter(pl$col("star")$is_not_null() & pl$col(".badge_date")$is_not_null())$
    group_by("uid", "star")$
    agg(
      pl$col(".badge_date")$min()$alias("dt_start"),
      pl$col(".badge_date")$max()$alias("dt_end"),
      pl$col(".badge_date")$n_unique()$cast(pl$Int32)$alias("days")
    )$
    with_columns(
      pl$col("dt_end")$max()$alias("as_of"),
      pl$lit(name)$alias("badge_source"),
      pl$lit(NA_character_)$alias("star_type")
    )
}

# `overlap`: another holder's row for the same star overlaps the row in time.
flag_overlap <- function(frame) {
  spans <- frame$with_columns(pl$coalesce("dt_end", "as_of")$alias(".badge_end"))
  others <- spans$select(
    "star", pl$col("uid")$alias(".badge_other"), pl$col("dt_start")$alias(".badge_other_start"),
    pl$col(".badge_end")$alias(".badge_other_end")
  )$unique()
  hits <- spans$select(!!!key, ".badge_end")$
    join(others, on = "star")$
    filter(
      pl$col("uid")$ne_missing(pl$col(".badge_other")) &
        pl$col("dt_start")$le(pl$col(".badge_other_end")) &
        pl$col(".badge_other_start")$le(pl$col(".badge_end"))
    )$
    select(!!!key)$unique()$
    with_columns(pl$lit(TRUE)$alias("overlap"))
  spans$join(hits, on = key, how = "left", nulls_equal = TRUE)$
    with_columns(pl$col("overlap")$fill_null(FALSE))
}

#' The badge history: the keyed stage of the badge roster source at `roster`,
#' whose `badge_source` values rank as in `precedence`, and the observed
#' evidence in `evidence`, a list named by source of `list(path, date)`, the
#' keyed stage and the column that dates each row.
#' @export
build <- function(roster, precedence, evidence = list()) {
  frames <- c(
    list(roster_rows(roster, precedence)),
    lapply(names(evidence), function(name) {
      observed_rows(evidence[[name]]$path, name, evidence[[name]]$date)
    })
  )
  frame <- pl$concat(!!!lapply(frames, function(f) f$select(!!!setdiff(columns, "overlap"))),
                     how = "vertical")
  flag_overlap(frame)$select(!!!columns)
}

# ---------------------------------------------------------------------------
# The star + date fallback.
# ---------------------------------------------------------------------------

# The outcome of the rule for each case in `cases`, unique by the columns
# `by`, with the normalized star in `.badge_star`, the normalized last name in
# `.badge_last_name` and the name-key candidates of an ambiguous row in
# `.badge_candidates` (null otherwise). Returns `by`, `.badge_outcome` and the
# resolved `.badge_uid`, for the cases with at least one holder. Without
# names (`named` FALSE), the cases need neither the last name nor the
# candidates, and no holder is left out by them.
outcomes <- function(cases, by, dates, badge_path, officer_path, named = TRUE) {
  badge <- pl$scan_parquet(badge_path)$select(
    pl$col("star")$alias(".badge_star"), pl$col("uid")$alias(".badge_uid"),
    pl$col("dt_start")$alias(".badge_start"), pl$coalesce("dt_end", "as_of")$alias(".badge_end")
  )
  dated <- pl$concat(!!!lapply(dates, function(date) {
    cases$select(!!!unique(c(by, ".badge_star")), pl$col(date)$cast(pl$Date)$alias(".badge_date"))
  }), how = "vertical")$filter(pl$col(".badge_date")$is_not_null())
  held <- dated$join(badge, on = ".badge_star")$
    filter(pl$col(".badge_start")$le(pl$col(".badge_date")) &
             pl$col(".badge_date")$le(pl$col(".badge_end")))$
    select(!!!by, ".badge_uid")$unique()
  if (named) {
    surnames <- officer$normalize(pl$scan_parquet(officer_path)$select("uid", "last_name"), "last_name")$
      filter(pl$col("uid")$is_not_null() & pl$col("last_name")$is_not_null())$
      unique()$
      select(pl$col("uid")$alias(".badge_uid"), pl$col("last_name")$alias(".badge_last_name"),
             pl$lit(TRUE)$alias(".badge_surname"))
    checked <- held$
      join(cases$select(!!!by, ".badge_last_name", ".badge_candidates"), on = by, how = "left",
           nulls_equal = TRUE)$
      join(surnames, on = c(".badge_uid", ".badge_last_name"), how = "left")$
      with_columns(
        pl$col(".badge_surname")$fill_null(FALSE),
        (pl$col(".badge_candidates")$is_null() |
           pl$col(".badge_candidates")$list$contains(pl$col(".badge_uid")))$
          fill_null(FALSE)$alias(".badge_member")
      )
  } else {
    checked <- held$with_columns(pl$lit(TRUE)$alias(".badge_surname"), pl$lit(TRUE)$alias(".badge_member"))
  }
  kept <- pl$col(".badge_surname") & pl$col(".badge_member")
  checked$group_by(!!!by)$
    agg(
      pl$col(".badge_uid")$is_null()$any()$alias(".badge_unknown"),
      pl$col(".badge_uid")$filter(pl$col(".badge_surname"))$n_unique()$alias(".badge_named"),
      pl$col(".badge_uid")$filter(kept)$n_unique()$alias(".badge_kept"),
      pl$col(".badge_uid")$filter(kept)$min()$alias(".badge_one")
    )$
    with_columns(
      pl$when(pl$col(".badge_unknown"))$then(pl$lit("unknown_holder"))$
        when(pl$col(".badge_named")$eq(0))$then(pl$lit("surname_mismatch"))$
        when(pl$col(".badge_kept")$eq(0))$then(pl$lit("not_a_name_candidate"))$
        when(pl$col(".badge_kept")$gt(1))$then(pl$lit("tie"))$
        otherwise(pl$lit("resolved"))$alias(".badge_outcome")
    )$
    select(
      !!!by, ".badge_outcome",
      pl$when(pl$col(".badge_outcome")$eq("resolved"))$then(pl$col(".badge_one"))$
        otherwise(pl$lit(NA_character_))$alias(".badge_uid")
    )
}

#' The outcome of the star + date rule for each row of `frame` that has a
#' star and at least one of the `dates`. `frame` is the result of a name-key
#' UID join, with `uid` and `uid_status`, the normalized last name in the
#' column `last_name` and the name-key candidate UIDs in the list column
#' `candidates`. The columns `by` determine the name-key result of a row.
#' Returns those rows with `.badge_outcome` (one of `outcome_labels`) and the
#' resolved `.badge_uid`. On rows the name key resolves, candidates are not
#' required, so the outcome is what the rule alone gives.
#' @export
assess <- function(frame, by, dates, badge_path, officer_path,
                   last_name = ".uid_key_last_name", candidates = ".uid_candidates") {
  absent <- setdiff(c("star", "uid", "uid_status", last_name, candidates, dates), names(frame))
  if (length(absent)) {
    stop("The star + date fallback needs the columns ", paste(absent, collapse = ", "), ".",
         call. = FALSE)
  }
  by <- unique(c(by, "star", dates))
  rows <- frame$
    with_columns(
      normalize_star(pl$col("star"))$alias(".badge_star"),
      pl$col(last_name)$alias(".badge_last_name"),
      pl$when(pl$col("uid_status")$eq("ambiguous"))$then(pl$col(candidates))$
        otherwise(pl$lit(NULL)$cast(pl$List(pl$String)))$alias(".badge_candidates")
    )$
    filter(pl$col(".badge_star")$is_not_null() &
             pl$any_horizontal(!!!lapply(dates, function(date) pl$col(date)$is_not_null())))
  cases <- rows$select(!!!by, ".badge_star", ".badge_last_name", ".badge_candidates")$
    unique(subset = by)
  rows$
    join(outcomes(cases, by, dates, badge_path, officer_path), on = by, how = "left",
         nulls_equal = TRUE)$
    with_columns(pl$col(".badge_outcome")$fill_null("no_holder"))$
    drop(".badge_star", ".badge_last_name", ".badge_candidates")
}

#' Apply the fallback to the rows of `frame` that the name key leaves
#' unresolved (see `assess()` for the columns). A resolved row takes the
#' holder's `uid`, `uid_status` resolved and `uid_reason` `badge_date`, and
#' `.badge_settled` marks it. Every other row is unchanged.
#' @export
settle <- function(frame, by, dates, badge_path, officer_path, ...) {
  by <- unique(c(by, "star", dates))
  resolved <- assess(frame$filter(pl$col("uid_status")$ne("resolved")), by, dates, badge_path,
                     officer_path, ...)$
    filter(pl$col(".badge_outcome")$eq("resolved"))$
    select(!!!by, ".badge_uid")$
    unique()
  settled <- pl$col(".badge_uid")$is_not_null() & pl$col("uid_status")$ne("resolved")
  frame$
    join(resolved, on = by, how = "left", nulls_equal = TRUE)$
    with_columns(
      pl$when(settled)$then(pl$col(".badge_uid"))$otherwise(pl$col("uid"))$alias("uid"),
      pl$when(settled)$then(pl$lit("resolved"))$otherwise(pl$col("uid_status"))$alias("uid_status"),
      pl$when(settled)$then(pl$lit("badge_date"))$otherwise(pl$col("uid_reason"))$alias("uid_reason"),
      settled$fill_null(FALSE)$alias(".badge_settled")
    )$
    drop(".badge_uid")
}

# The rows of `frame`, a consumer without a name key, with the outcome of the
# rule alone at the `dates` in `.badge_outcome`, null on a row without a star
# or a date, and the resolved `.badge_uid`. The cases are the distinct pairs
# of a normalized star and the days of the dates, so a time of day plays no
# part.
unnamed_outcomes <- function(frame, dates, badge_path) {
  day <- function(date) paste0(".badge_day_", date)
  days <- day(dates)
  by <- c(".badge_star", days)
  rows <- frame$with_columns(
    normalize_star(pl$col("star"))$alias(".badge_star"),
    !!!lapply(dates, function(date) pl$col(date)$cast(pl$Date)$alias(day(date)))
  )
  usable <- pl$col(".badge_star")$is_not_null() &
    pl$any_horizontal(!!!lapply(days, function(d) pl$col(d)$is_not_null()))
  cases <- rows$filter(usable)$select(!!!by)$unique()
  rows$
    join(outcomes(cases, by, days, badge_path, named = FALSE), on = by, how = "left", nulls_equal = TRUE)$
    with_columns(pl$when(usable)$then(pl$col(".badge_outcome")$fill_null("no_holder"))$alias(".badge_outcome"))$
    drop(!!!by)
}

#' The UID join of `frame`, a consumer without a name key (an empty `on` in
#' `proc/spec.R`): each row takes the `uid`, `uid_status` and `uid_reason`
#' that the rule alone gives its star at the `dates` (`unnamed_status`). The
#' row's last name and name-key candidates play no part.
#' @export
unnamed <- function(frame, dates, badge_path) {
  outcome <- pl$col(".badge_outcome")
  column <- function(name) {
    known <- !is.na(unnamed_status$outcome)
    value <- pl$lit(unnamed_status[[name]][!known])
    for (i in rev(which(known))) {
      value <- pl$when(outcome$eq(unnamed_status$outcome[[i]]))$then(pl$lit(unnamed_status[[name]][[i]]))$
        otherwise(value)
    }
    value$alias(name)
  }
  unnamed_outcomes(frame, dates, badge_path)$
    with_columns(
      pl$when(outcome$eq("resolved"))$then(pl$col(".badge_uid"))$otherwise(pl$lit(NA_character_))$alias("uid"),
      column("uid_status"), column("uid_reason")
    )$
    drop(".badge_outcome", ".badge_uid")
}

#' The rows of `frame`, a consumer without a name key, that have a star and a
#' date, with the outcome of the rule alone, as `assess()` returns the rows
#' that the name key leaves unmatched: `uid` null, `uid_status` unmatched,
#' `.badge_outcome` and the resolved `.badge_uid`.
#' @export
assess_unnamed <- function(frame, dates, badge_path) {
  unnamed_outcomes(frame, dates, badge_path)$
    filter(pl$col(".badge_outcome")$is_not_null())$
    with_columns(pl$lit(NA_character_)$alias("uid"), pl$lit("unmatched")$alias("uid_status"))
}

#' Counts of the rule's outcomes on the rows that `assess()` returns. For the
#' rows the name key leaves unresolved: their number (`unresolved`) and the
#' rows of each outcome. For the rows it resolves: their number (`named`),
#' the rows where the rule returns one officer (`one`) and those where that
#' officer is the name-key `uid` (`agree`).
#' @export
tally <- function(assessed) {
  counts <- as.data.frame(assessed$
    group_by(pl$col("uid_status")$eq("resolved")$alias("named"), ".badge_outcome")$
    agg(pl$len()$alias("n"), pl$col(".badge_uid")$eq(pl$col("uid"))$fill_null(FALSE)$sum()$alias("agree"))$
    collect())
  sum_of <- function(x) as.numeric(sum(x))
  unresolved <- counts[!counts$named, , drop = FALSE]
  named <- counts[counts$named, , drop = FALSE]
  c(
    unresolved = sum_of(unresolved$n),
    stats::setNames(vapply(outcome_labels, function(label) {
      sum_of(unresolved$n[unresolved$.badge_outcome == label])
    }, numeric(1)), outcome_labels),
    named = sum_of(named$n),
    one = sum_of(named$n[named$.badge_outcome == "resolved"]),
    agree = sum_of(named$agree)
  )
}
