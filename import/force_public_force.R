'.__module__.'

#' The force report of each public tactical response report that is one.
#'
#' The public reports (`import/force_public.R`) and the force reports of the
#' FOIA releases (`import/force.R`) number their reports in two ways. The
#' public reports of 2015 to 2017 carry integer numbers, the numbers of the
#' reports of p046360 and p456008, and those from late 2016 on numbers of the
#' form YYYY-NNNNN that no release uses: p583646 numbers its reports in a
#' series of its own. A public report links to a force report by one of two
#' rules, named in `source`:
#'
#' - `id`: its number is the force report's `force_id`, and one of its rows
#'   has the time of the force report.
#' - `incident`: one of its rows and one of the force report's rows share the
#'   RD number and the incident date, and their officers agree: the same
#'   first and last names, or the same appointment date and birth year, or
#'   either side's officer has a placeholder name (`officer$placeholder_name()`),
#'   as a redacted p583646 officer does. Among the pairs that agree, a pair
#'   ranks by the same incident time first, then the same CB number, leading
#'   zeros aside, then the same names. A pair links when it is the only pair
#'   of the best rank of both its public report and its force report. The
#'   rule then sets the linked reports aside and repeats on the pairs left
#'   until no pair links, so that a report whose best pair was another
#'   report's tie can link to its next best. The force reports that `id`
#'   links take no part.
#'
#' Each public report and each force report has at most one link. The officers
#' are compared as released, not by `uid`, as an importer reads only the raw
#' files.

box::use(
  polars[pl],
  import/force,
  import/force_public,
  proc/officer
)

#' Path to data: the files of `import/force_public.R` and `import/force.R`
#' @export
path <- function() c(force_public$path(), force$path())

#' Raw columns of each file, with the names they take: those of
#' `import/force_public.R` and `import/force.R`
#' @export
columns <- function() c(force_public$columns(), force$columns())

# Columns of the table, in order.
output <- c("force_public_id", "force_id", "source")

# The columns that each side's rows give the rules, and the officer columns
# among them.
compared <- c("rd", "cb", "dt", "first_name", "last_name", "appointed", "yob")
officers <- c("first_name", "last_name", "appointed", "yob")

# The rows of a side, `frame`, with its identifier as `id`, the compared
# columns with the officer columns normalized as in the UID join
# (`officer$normalize()`), the CB number without leading zeros and the
# incident date, each column prefixed with `prefix`.
side <- function(frame, id, prefix) {
  rows <- officer$normalize(frame$select(pl$col(id)$alias("id"), !!!compared), officers)$
    with_columns(
      pl$col("cb")$str$replace(pattern = "^0+", value = "")$alias("cb"),
      pl$col("dt")$dt$date()$alias("date"),
      officer$placeholder_name()$alias("placeholder")
    )
  rows$select(!!!lapply(names(rows$collect_schema()), function(name) {
    pl$col(name)$alias(paste0(prefix, name))
  }))
}

# Whether two columns are equal, false where either is null.
same <- function(name) pl$col(paste0("p.", name))$eq(pl$col(paste0("f.", name)))$fill_null(FALSE)

# The pairs of `candidates` that are the only pair of the best `score` of both
# their public report and their force report.
mutual_best <- function(candidates) {
  candidates$
    with_columns(
      pl$col("score")$max()$over("force_public_id")$alias(".public_best"),
      pl$col("score")$max()$over("force_id")$alias(".force_best"),
      pl$col("score")$count()$over("force_public_id", "score")$alias(".public_count"),
      pl$col("score")$count()$over("force_id", "score")$alias(".force_count")
    )$
    filter(pl$col("score")$eq(pl$col(".public_best")) & pl$col("score")$eq(pl$col(".force_best")) &
             pl$col(".public_count")$eq(1L) & pl$col(".force_count")$eq(1L))$
    select("force_public_id", "force_id")
}

# The links of `candidates`, a data frame of pairs with their `score`: each
# round links the mutual best pairs of the reports that the rounds before
# left unlinked, numbered in `round`, until a round links none.
rounds <- function(candidates, links = NULL) {
  open <- candidates
  if (!is.null(links)) {
    open <- open$join(links, on = "force_public_id", how = "anti")$join(links, on = "force_id", how = "anti")
  }
  found <- mutual_best(open)
  if (!found$height) return(links)
  found <- found$with_columns(pl$lit(if (is.null(links)) 1L else max(as.vector(links$get_column("round"))) + 1L)$
                                alias("round"))
  rounds(candidates, if (is.null(links)) found else pl$concat(links, found))
}

# The links of the files, by rule: the `id` links, the public reports whose
# number is a `force_id` without a row at its time, and the `incident` links
# with their round, as data frames.
links <- function(files) {
  public <- side(force_public$build(files), "force_public_id", "p.")
  reports <- side(force$build(files), "force_id", "f.")
  numbered <- public$join(reports, left_on = "p.id", right_on = "f.id", how = "inner")
  by_id <- numbered$filter(pl$col("p.dt")$eq(pl$col("f.dt")))$
    select(pl$col("p.id")$alias("force_public_id"), pl$col("p.id")$alias("force_id"))$
    unique()$collect()
  other_time <- numbered$select(pl$col("p.id")$alias("force_public_id"))$unique()$
    join(by_id$lazy(), on = "force_public_id", how = "anti")$collect()
  score <- same("dt")$cast(pl$Int32)$mul(4L)$add(same("cb")$cast(pl$Int32)$mul(2L))$
    add((same("first_name") & same("last_name"))$cast(pl$Int32))
  agree <- (same("first_name") & same("last_name")) | (same("appointed") & same("yob")) |
    pl$col("p.placeholder") | pl$col("f.placeholder")
  candidates <- public$join(by_id$lazy(), left_on = "p.id", right_on = "force_public_id", how = "anti")$
    join(reports$join(by_id$lazy(), left_on = "f.id", right_on = "force_id", how = "anti"),
         left_on = c("p.rd", "p.date"), right_on = c("f.rd", "f.date"), how = "inner")$
    filter(agree)$
    group_by(pl$col("p.id")$alias("force_public_id"), pl$col("f.id")$alias("force_id"))$
    agg(score$max()$alias("score"))$
    collect()
  incident <- rounds(candidates)
  if (is.null(incident)) incident <- candidates$select("force_public_id", "force_id", pl$lit(1L)$alias("round"))$clear()
  list(id = by_id, other_time = other_time, incident = incident, candidates = candidates)
}

#' Read the data: one row per public report that is a force report, with its
#' `force_public_id`, the `force_id` of the force report and the rule that
#' links them in `source`, `id` or `incident`. Stops when a force report
#' would have two links.
#' @export
build <- function(files = path()) {
  found <- links(files)
  rows <- pl$concat(
    found$id$with_columns(pl$lit("id")$alias("source")),
    found$incident$select("force_public_id", "force_id", pl$lit("incident")$alias("source")),
    how = "vertical"
  )
  twice <- rows$filter(pl$col("force_id")$is_duplicated() | pl$col("force_public_id")$is_duplicated())$height
  if (twice) stop(sprintf("import/force_public_force.R: %d rows link a report twice.", twice), call. = FALSE)
  rows$select(!!!output)$lazy()
}

#' The links of each rule, the public reports whose number is a `force_id`
#' without a row at its time, the incident links of the first round and of
#' the later rounds, and the public and force reports with a pair that agrees
#' left unlinked
#' @export
tally <- function(files = path()) {
  found <- links(files)
  first <- if (found$incident$height) sum(as.vector(found$incident$get_column("round")) == 1L) else 0L
  linked <- found$incident
  unlinked <- function(id) {
    found$candidates$select(id)$unique()$join(linked$select(id), on = id, how = "anti")$height
  }
  c(
    "public reports linked by number and time (`id`)" = found$id$height,
    "public reports whose number is a force report's without a row at its time" = found$other_time$height,
    "public reports linked by RD, date and officer (`incident`)" = linked$height,
    "`incident` links of the first round" = first,
    "`incident` links of the later rounds" = linked$height - first,
    "public reports with an agreeing pair left unlinked" = unlinked("force_public_id"),
    "force reports with an agreeing pair left unlinked" = unlinked("force_id")
  )
}
