'.__module__.'

#' The officer crosswalk: one row per anonymized member ID of the sources
#' that declare `members` in proc/spec.R (the public ISR files and the Stops
#' Report), with the officer `uid` it names and how, built from CPAD's own
#' tables. It rebuilds the method of the prototype crosswalk of 2026-12-18
#' (private/isr-crosswalk-prototype/), on UIDs in place of names.
#'
#' Sources, from the strongest, each over the member IDs that the ones
#' before it leave unnamed:
#' - `exact`: the rows of a source with a regular UID join that the name key
#'   resolves and that carry a member ID (p646845's cards, whose card and
#'   role the public files share). A member ID whose rows with a `uid` all
#'   have one `uid` names it. One whose rows give two or more is in conflict:
#'   it is unnamed and the inferred sources skip it. One whose rows give
#'   none, as an incomplete name key leaves them, is open to them.
#' - `arrest`: the cited arrests of a member ID's first- and second-officer
#'   rows (`arrest` in `members`, as CB numbers without leading zeros) that
#'   the arrest table holds with at least one resolved officer. The officer on
#'   the most of them names the member ID when they are at least `rules$arrest`
#'   `n`, the officer is on at least `share` percent of them, and the margin
#'   over the runner-up is at least `margin` percent of them. Any officer can
#'   be named, as in the prototype.
#' - `unit`: the stop-days of a member ID's first- and second-officer rows
#'   from `evidence_from`, by the submitting unit: the officer present for
#'   duty in that unit in the shift table on the day or the day before, on
#'   the most of them, by `rules$unit`. The officers that `exact` and `arrest`
#'   name, and those named in an earlier pass, are not candidates. Each pass
#'   names the member IDs that the rule decides, but where it names one
#'   officer for two or more of them, which it names for none, until a pass
#'   names none.
#' - `beat`: as `unit`, by the submitting beat (upper case, letters and digits
#'   alone, without leading zeros), the day before only for a stop before
#'   `early_hour`, with the Stops Report's rows too, by `rules$beat`. First the
#'   rule scores the member IDs that `arrest` and `unit` name, with only the
#'   officers that `exact` names left out: `beat_check` is `confirmed` where
#'   it names the same officer and `undecided` where it decides nothing.
#'   Where it names another officer, the earlier name is dropped, and the
#'   member ID joins the unnamed ones that the beat passes then score, with
#'   the officers of `exact` and the remaining `arrest` and `unit` names left
#'   out: `beat_check` is `replaced` on such a member ID that the beat names,
#'   and `disagreed` on one that it leaves unnamed.
#' A top officer tied with the runner-up never passes a margin. Every count
#' is of distinct stop-days or arrests, and the shares compare whole numbers.
#'
#' `confidence` is `exact` for the exact source, `low` for a member ID that
#' the beat names on fewer than `low_days` stop-days when none of its cited
#' arrests names that officer, and `high` otherwise. `evidence_n` is the
#' rows with the `uid` (exact) or the arrests or stop-days of the rule, and
#' `evidence_share` and `runner_up_share` the shares of them of the officer
#' named and of the runner-up (exact: the share of the member ID's rows with
#' the `uid`, and no runner-up). The counts are of the rows of each source:
#' the records on which the member ID is the first or second officer or the
#' supervisor, and the first and last date of them. A member ID only in the
#' `others` columns, such as a creator's, has a row with no records and no
#' `uid`.

box::use(
  polars[pl],
  proc/officer,
  proc/spec,
  proc/uid[anonymized_reason]
)

#' The rules of the inferred sources: the least evidence `n` (cited arrests
#' or stop-days), the least share of it of the top officer, and the least
#' margin of the top officer over the runner-up, both in percent of it.
#' @export
rules <- list(
  arrest = c(n = 3L, share = 80L, margin = 30L),
  unit = c(n = 5L, share = 80L, margin = 20L),
  beat = c(n = 2L, share = 60L, margin = 30L)
)

#' A beat-named member ID with fewer stop-days than this, none of whose
#' cited arrests names its officer, is of low confidence.
#' @export
low_days <- 4L

#' The first date of the unit and beat evidence.
#' @export
evidence_from <- as.Date("2021-01-01")

#' The roles whose rows are evidence.
#' @export
evidence_roles <- c("first", "second")

#' A stop before this hour can follow a shift of the day before: its beat
#' evidence matches the officers of both days.
#' @export
early_hour <- 7L

#' The sources of the crosswalk, from the strongest.
#' @export
methods <- c("exact", "arrest", "unit", "beat")

#' The last date of the stop cards that name their officers (p646845). The
#' checks of `proc/integrity.R` count the coverage and the arrest check of the
#' rows dated after it apart, where the exact source has no evidence.
#' @export
named_until <- as.Date("2021-03-26")

# The count columns of each role.
role_columns <- c(first = "stops_as_first_officer", second = "stops_as_second_officer",
                  supervisor = "stops_as_supervisor")

#' The columns of the crosswalk, in order.
#' @export
columns <- c("member_id", "uid", "source", "confidence", "evidence_n", "evidence_share", "runner_up_share",
             "beat_check", unname(role_columns), "first_stop", "last_stop")

# ---------------------------------------------------------------------------
# Codes.
# ---------------------------------------------------------------------------

#' A beat as the beat rule compares it: upper case, letters and digits alone,
#' without leading zeros, and null when nothing is left.
#' @export
beat_code <- function(x) {
  code <- x$str$to_uppercase()$str$replace_all("[^A-Z0-9]", "")$str$replace("^0+", "")
  pl$when(code$str$len_chars()$gt(0L))$then(code)
}

#' A unit as the unit rule compares it: digits alone, without leading zeros,
#' and otherwise null.
#' @export
unit_code <- function(x) {
  code <- x$str$strip_chars()
  pl$when(code$str$contains("^[0-9]+$"))$then(code$str$replace("^0+([0-9])", "${1}"))
}

#' A CB number as the arrest rule compares it: digits alone, not all zeros,
#' without leading zeros, and otherwise null.
#' @export
arrest_code <- function(x) {
  code <- x$str$strip_chars()
  pl$when(code$str$contains("^[0-9]*[1-9][0-9]*$"))$then(code$str$replace("^0+", ""))
}

# Whether a row's value in each column of `where` is one of its values.
in_where <- function(where) {
  Reduce(`&`, lapply(names(where), function(column) {
    pl$col(column)$is_in(pl$lit(where[[column]])$implode())$fill_null(FALSE)
  }))
}

# ---------------------------------------------------------------------------
# Inputs. Each source of `sources` is a list of its `name`, the paths of its
# `raw` and, with a regular UID join, `keyed` stages, its identifier `id` and
# its `members` (see `build()`).
# ---------------------------------------------------------------------------

#' The evidence rows of `sources`: one per row of a first or second officer
#' with a member ID, with its `date` and `hour`, its submitting `beat` and
#' `unit` as the rules compare them, and the CB number of its cited arrest
#' (`cb`), each null where the source has none.
#' @export
evidence <- function(sources) {
  pl$concat(!!!lapply(unname(sources), function(s) {
    m <- s$members
    code <- function(column, f) if (is.null(column)) pl$lit(NA_character_) else f(pl$col(column))
    cited <- if (is.null(m$arrest)) pl$lit(NA_character_) else {
      cb <- arrest_code(pl$col(spec$reference_column(m$arrest)))
      where <- spec$reference_where(m$arrest)
      if (is.null(where)) cb else pl$when(in_where(where))$then(cb)
    }
    pl$scan_parquet(s$raw)$
      filter(pl$col("role")$is_in(pl$lit(evidence_roles)$implode()) & pl$col(m$column)$is_not_null())$
      select(
        pl$col(m$column)$alias("member_id"),
        pl$col("dt")$cast(pl$Date)$alias("date"),
        pl$col("dt")$dt$hour()$cast(pl$Int32)$alias("hour"),
        code(m$beat, beat_code)$cast(pl$String)$alias("beat"),
        code(m$unit, unit_code)$cast(pl$String)$alias("unit"),
        cited$cast(pl$String)$alias("cb")
      )
  }), how = "vertical")
}

#' The exact evidence of `sources`: for each member ID on a row of a keyed
#' stage that the name key handled (not `uid$anonymized_reason`), its `rows`,
#' those with a `uid` (`named`), the distinct UIDs among them (`uids`) and the
#' least of them (`uid`).
#' @export
exact_evidence <- function(sources) {
  keyed <- Filter(function(s) !is.null(s$keyed), unname(sources))
  if (!length(keyed)) {
    return(pl$LazyFrame(member_id = character(), rows = integer(), named = integer(), uids = integer(),
                        uid = character()))
  }
  rows <- pl$concat(!!!lapply(keyed, function(s) {
    pl$scan_parquet(s$keyed)$
      filter(pl$col(s$members$column)$is_not_null() & pl$col("uid_reason")$ne(anonymized_reason))$
      select(pl$col(s$members$column)$alias("member_id"), "uid")
  }), how = "vertical")
  rows$group_by("member_id")$agg(
    pl$len()$cast(pl$Int32)$alias("rows"),
    pl$col("uid")$is_not_null()$sum()$cast(pl$Int32)$alias("named"),
    pl$col("uid")$drop_nulls()$n_unique()$cast(pl$Int32)$alias("uids"),
    pl$col("uid")$drop_nulls()$min()$alias("uid")
  )
}

#' Every member ID of `sources`, in a role or an `others` column, with the
#' records of each role that name it (`role_columns`) and the first and last
#' date of them, 0 and null for a member ID in no role.
#' @export
member_rows <- function(sources) {
  roles <- pl$concat(!!!lapply(unname(sources), function(s) {
    pl$scan_parquet(s$raw)$filter(pl$col(s$members$column)$is_not_null())$select(
      pl$col(s$members$column)$alias("member_id"), "role",
      pl$concat_str(pl$lit(s$name), pl$col(s$id)$cast(pl$String), separator = "\x1f")$alias("record"),
      pl$col("dt")$cast(pl$Date)$alias("date")
    )
  }), how = "vertical")
  counted <- roles$group_by("member_id")$agg(
    !!!unname(Map(function(role, name) {
      pl$col("record")$filter(pl$col("role")$eq(role))$n_unique()$cast(pl$Int32)$alias(name)
    }, names(role_columns), role_columns)),
    pl$col("date")$min()$alias("first_stop"),
    pl$col("date")$max()$alias("last_stop")
  )
  others <- unlist(lapply(unname(sources), function(s) {
    lapply(s$members$others, function(column) {
      pl$scan_parquet(s$raw)$select(pl$col(column)$alias("member_id"))$drop_nulls()
    })
  }), recursive = FALSE)
  every <- pl$concat(roles$select("member_id"), !!!others, how = "vertical")$unique()
  every$join(counted, on = "member_id", how = "left")$
    with_columns(pl$col(unname(role_columns))$fill_null(0L))
}

#' The officers present for duty in the shift table at `shift_path`, from the
#' day before `evidence_from`: their `date`, `uid`, and `unit` and `beat` as
#' the rules compare them.
#' @export
roster <- function(shift_path) {
  pl$scan_parquet(shift_path)$
    filter(pl$col("uid")$is_not_null() & pl$col("present_for_duty")$fill_null(FALSE) &
             pl$col("date")$ge(pl$lit(evidence_from - 1L)))$
    select("date", "uid", unit_code(pl$col("unit"))$alias("unit"), beat_code(pl$col("beat"))$alias("beat"))
}

#' The resolved officers of each arrest of the event table at `arrest_path`:
#' its CB number as the arrest rule compares it (`cb`) and `uid`, once each.
#' @export
arrest_officers <- function(arrest_path) {
  pl$scan_parquet(arrest_path)$
    filter(pl$col("uid")$is_not_null())$
    select(arrest_code(pl$col("arrest_id"))$alias("cb"), "uid")$
    drop_nulls()$unique()
}

# ---------------------------------------------------------------------------
# Rules. `days` has one row per member ID and piece of evidence (`day`: a
# stop-day, or the CB number of an arrest), and `hits` one per member ID,
# piece of evidence and candidate officer (`uid`).
# ---------------------------------------------------------------------------

#' The arrest evidence of the member IDs of `ids` in `evidence`: their cited
#' arrests that `arrests` holds (`days`) and the officers of each (`hits`).
#' @export
arrest_evidence <- function(evidence, arrests, ids) {
  days <- evidence$filter(pl$col("cb")$is_not_null())$join(ids, on = "member_id", how = "semi")$
    select("member_id", pl$col("cb")$alias("day"))$unique()$
    join(arrests$select(pl$col("cb")$alias("day"))$unique(), on = "day", how = "semi")
  hits <- days$join(arrests$rename(cb = "day"), on = "day")$select("member_id", "day", "uid")$unique()
  list(days = days, hits = hits)
}

#' The unit or beat evidence (`by`) of the member IDs of `ids` in `evidence`
#' from `evidence_from` to the last date of `roster`, shifted by `shift` days
#' (a placebo test): their stop-days (`days`) and the officers present for
#' duty in the unit or beat on the day or the day before (`hits`). A unit
#' stop always matches the day before; a beat stop only before `early_hour`.
#' @export
place_evidence <- function(evidence, roster, ids, by = c("unit", "beat"), shift = 0L) {
  by <- match.arg(by)
  last <- roster$select(pl$col("date")$max())
  stops <- evidence$filter(pl$col(by)$is_not_null() & pl$col("date")$ge(pl$lit(evidence_from)))$
    join(ids, on = "member_id", how = "semi")$
    join(last$rename(date = ".last"), how = "cross")$
    filter(pl$col("date")$le(pl$col(".last")))$
    select("member_id", pl$col("date")$dt$offset_by(sprintf("%dd", shift))$alias("day"), by,
           pl$col("hour")$lt(early_hour)$fill_null(FALSE)$alias(".early"))$
    unique()
  before <- if (identical(by, "unit")) stops else stops$filter(pl$col(".early"))
  on <- pl$concat(
    stops$select("member_id", "day", by, pl$col("day")$alias("date")),
    before$select("member_id", "day", by, pl$col("day")$dt$offset_by("-1d")$alias("date")),
    how = "vertical"
  )
  present <- roster$filter(pl$col(by)$is_not_null())$select("date", by, "uid")$unique()
  list(days = stops$select("member_id", "day")$unique(),
       hits = on$join(present, on = c("date", by))$select("member_id", "day", "uid")$unique())
}

#' For each member ID of `days`, its evidence `n`, the top officer `uid` among
#' `hits` without the officers of `drop` (a frame of `uid`), the evidence `k`
#' that names it and the evidence `k2` that names the runner-up, 0 without
#' one. The top officer is the one with the most evidence, and of those the
#' least `uid`.
#' @export
score <- function(days, hits, drop = NULL) {
  if (!is.null(drop)) hits <- hits$join(drop$select("uid")$unique(), on = "uid", how = "anti")
  n <- days$group_by("member_id")$agg(pl$col("day")$n_unique()$cast(pl$Int32)$alias("n"))
  top <- hits$group_by("member_id", "uid")$agg(pl$len()$cast(pl$Int32)$alias("k"))$
    group_by("member_id")$agg(
      pl$col("uid")$sort_by("k", "uid", descending = c(TRUE, FALSE))$first()$alias("uid"),
      pl$col("k")$max()$alias("k"),
      pl$col("k")$sort(descending = TRUE)$slice(1L, 1L)$first()$alias("k2")
    )
  n$join(top, on = "member_id", how = "left")$
    with_columns(pl$col("k")$fill_null(0L), pl$col("k2")$fill_null(0L))
}

#' The scores of `scores` that `rule` decides: at least `n` pieces of
#' evidence, the top officer's share of them at least `share` percent, and its
#' margin over the runner-up at least `margin` percent, in whole numbers.
#' @export
decided <- function(scores, rule) {
  n <- pl$col("n")
  k <- pl$col("k")
  scores$filter(
    pl$col("uid")$is_not_null() & n$ge(rule[["n"]]) &
      (k * 100L)$ge(n * rule[["share"]]) & ((k - pl$col("k2")) * 100L)$ge(n * rule[["margin"]])
  )
}

#' The member IDs that the passes of `rule` name on the evidence `days` and
#' `hits` (data frames), with the officers of `drop` (a data frame of `uid`)
#' left out. Each pass scores the member IDs not yet named without the
#' officers of `drop` and those already named, and names those that `rule`
#' decides, but where it names one officer for two or more member IDs,
#' which it names for none. The passes stop when one names none. Returns
#' the scores of the member IDs named, with their `pass`.
#' @export
passes <- function(days, hits, drop, rule) {
  named <- NULL
  pass <- 0L
  repeat {
    pass <- pass + 1L
    taken <- if (is.null(named)) drop$select("uid") else pl$concat(drop$select("uid"), named$select("uid"))
    open <- if (is.null(named)) days$lazy() else days$lazy()$join(named$lazy(), on = "member_id", how = "anti")
    picked <- decided(score(open, hits$lazy(), taken$lazy()), rule)$
      filter(pl$len()$over("uid")$eq(1L))$
      with_columns(pl$lit(pass)$alias("pass"))$
      collect()
    if (!picked$height) break
    named <- if (is.null(named)) picked else pl$concat(named, picked, how = "vertical")
  }
  if (is.null(named)) {
    named <- pl$DataFrame(member_id = character(), n = integer(), uid = character(), k = integer(),
                          k2 = integer(), pass = integer())
  }
  named
}

# ---------------------------------------------------------------------------
# The crosswalk.
# ---------------------------------------------------------------------------

# The rows of the crosswalk of the member IDs that a rule names (`named`,
# scores), from `method`, with their shares and `beat_check`.
named_rows <- function(named, method, beat_check = NULL) {
  n <- pl$col("n")
  named$lazy()$select(
    "member_id", "uid", pl$lit(method)$alias("source"),
    pl$col("n")$alias("evidence_n"),
    (pl$col("k") / n)$alias("evidence_share"),
    (pl$col("k2") / n)$alias("runner_up_share"),
    if (is.null(beat_check)) pl$lit(NA_character_)$alias("beat_check") else beat_check$alias("beat_check")
  )
}

#' The crosswalk of the member IDs of `sources` (see the module), with the
#' arrests of the event table at `arrest_path` and the shifts of the shift
#' table at `shift_path`. Each source of `sources` is a list of its `name`,
#' its identifier column `id`, its `members` (`spec$sources()`), the path of
#' its `raw` stage and, with a regular UID join, of its `keyed` stage. With
#' `exclude = FALSE`, no officer is left out of a rule's candidates, for a
#' check. Returns a lazy frame with the `columns`, one row per member ID.
#' @export
build <- function(sources, arrest_path, shift_path, exclude = TRUE) {
  crosswalk(sources, arrest_path, shift_path, exclude)$rows
}

#' The crosswalk of `build()`, as a list of its `rows` (a lazy frame) and the
#' scores and evidence behind them, for checks: the `exact` evidence, the
#' scores of the member IDs that `arrest`, `unit` and `beat` name (with their
#' `pass`), the beat rule's decisions on the arrest and unit names
#' (`beat_check`), and the evidence frames `evidence`, `roster` and the
#' arrest evidence `arrests` (days and hits).
#' @export
crosswalk <- function(sources, arrest_path, shift_path, exclude = TRUE) {
  exact <- exact_evidence(sources)$collect()
  named <- exact$filter(pl$col("uids")$eq(1L))
  conflicted <- exact$filter(pl$col("uids")$gt(1L))$select("member_id")
  members <- member_rows(sources)$collect()
  ids <- evidence(sources)$select("member_id")$unique()$
    join(named$lazy(), on = "member_id", how = "anti")$
    join(conflicted$lazy(), on = "member_id", how = "anti")$
    collect()
  rows <- evidence(sources)$join(ids$lazy(), on = "member_id", how = "semi")$collect()
  shifts <- roster(shift_path)$collect()
  arrests <- arrest_officers(arrest_path)$
    join(rows$lazy()$select("cb")$drop_nulls()$unique(), on = "cb", how = "semi")$collect()
  nobody <- pl$DataFrame(uid = character())
  pool <- function(frame) if (exclude) frame$select("uid") else nobody

  # Arrests: any officer can be named.
  cited <- arrest_evidence(rows$lazy(), arrests$lazy(), ids$lazy())
  cited <- list(days = cited$days$collect(), hits = cited$hits$collect())
  by_arrest <- decided(score(cited$days$lazy(), cited$hits$lazy()), rules$arrest)$
    with_columns(pl$lit(1L)$alias("pass"))$collect()

  # Units: the officers named so far are left out.
  open <- ids$join(by_arrest, on = "member_id", how = "anti")
  unit <- lapply(place_evidence(rows$lazy(), shifts$lazy(), open$lazy(), "unit"), function(x) x$collect())
  by_unit <- passes(unit$days, unit$hits, pool(pl$concat(named$select("uid"), by_arrest$select("uid"))),
                    rules$unit)

  # The beat rule on the arrest and unit names, with the exact officers left
  # out.
  inferred <- pl$concat(by_arrest$select("member_id", "uid"), by_unit$select("member_id", "uid"))
  checked <- lapply(place_evidence(rows$lazy(), shifts$lazy(), inferred$select("member_id")$lazy(), "beat"),
                    function(x) x$collect())
  check <- decided(score(checked$days$lazy(), checked$hits$lazy(), pool(named)$lazy()), rules$beat)$
    select("member_id", pl$col("uid")$alias(".beat_uid"))$collect()
  verdict <- inferred$join(check, on = "member_id", how = "left")$with_columns(
    pl$when(pl$col(".beat_uid")$is_null())$then(pl$lit("undecided"))$
      when(pl$col(".beat_uid")$eq(pl$col("uid")))$then(pl$lit("confirmed"))$
      otherwise(pl$lit("disagreed"))$alias("beat_check")
  )
  disagreed <- verdict$filter(pl$col("beat_check")$eq("disagreed"))$select("member_id")
  kept <- function(scores) {
    scores$join(disagreed, on = "member_id", how = "anti")$
      join(verdict$select("member_id", "beat_check"), on = "member_id", how = "left")
  }
  by_arrest <- kept(by_arrest)
  by_unit <- kept(by_unit)

  # Beats: the member IDs still unnamed, with the officers named so far left
  # out.
  remaining <- ids$join(by_arrest, on = "member_id", how = "anti")$join(by_unit, on = "member_id", how = "anti")
  beat <- lapply(place_evidence(rows$lazy(), shifts$lazy(), remaining$lazy(), "beat"), function(x) x$collect())
  taken <- pl$concat(named$select("uid"), by_arrest$select("uid"), by_unit$select("uid"))
  by_beat <- passes(beat$days, beat$hits, pool(taken), rules$beat)$
    join(cited$hits$select("member_id", "uid")$unique()$with_columns(pl$lit(TRUE)$alias(".arrested")),
         on = c("member_id", "uid"), how = "left")$
    with_columns(
      pl$when(pl$col("member_id")$is_in(disagreed$get_column("member_id")$implode()))$
        then(pl$lit("replaced"))$alias("beat_check"),
      (pl$col("n")$lt(low_days) & pl$col(".arrested")$is_null())$alias(".low")
    )

  exact_rows <- named$lazy()$select(
    "member_id", "uid", pl$lit("exact")$alias("source"), pl$lit("exact")$alias("confidence"),
    pl$col("named")$alias("evidence_n"), (pl$col("named") / pl$col("rows"))$alias("evidence_share"),
    pl$lit(NA_real_)$alias("runner_up_share"), pl$lit(NA_character_)$alias("beat_check")
  )
  high <- function(frame) frame$with_columns(pl$lit("high")$alias("confidence"))
  beat_rows <- named_rows(by_beat, "beat", pl$col("beat_check"))$
    join(by_beat$lazy()$select("member_id", ".low"), on = "member_id")$
    with_columns(pl$when(pl$col(".low"))$then(pl$lit("low"))$otherwise(pl$lit("high"))$alias("confidence"))$
    drop(".low")
  resolved <- pl$concat(
    exact_rows,
    high(named_rows(by_arrest, "arrest", pl$col("beat_check")))$select(!!!names(exact_rows$collect_schema())),
    high(named_rows(by_unit, "unit", pl$col("beat_check")))$select(!!!names(exact_rows$collect_schema())),
    beat_rows$select(!!!names(exact_rows$collect_schema())),
    how = "vertical"
  )
  dropped <- disagreed$join(by_beat, on = "member_id", how = "anti")$lazy()$
    select("member_id", pl$lit("disagreed")$alias(".dropped"))
  out <- members$lazy()$
    join(resolved, on = "member_id", how = "left")$
    join(dropped, on = "member_id", how = "left")$
    with_columns(pl$coalesce(pl$col("beat_check"), pl$col(".dropped"))$alias("beat_check"))$
    select(!!!columns)
  list(rows = out, exact = exact, arrest = by_arrest, unit = by_unit, beat = by_beat, beat_check = verdict,
       evidence = rows, roster = shifts, arrests = cited)
}

#' The crosswalk at `member_path` with names: one row per member ID and alias
#' of its `uid` in the officer lookup at `officer_path`, with the alias's key
#' columns, and one row without them for a member ID without a `uid`.
#' @export
names_of <- function(member_path, officer_path) {
  aliases <- pl$scan_parquet(officer_path)$filter(pl$col("uid")$is_not_null())$select("uid", !!!officer$key())
  pl$scan_parquet(member_path)$
    select("member_id", "uid", "source", "confidence")$
    join(aliases, on = "uid", how = "left")
}
