'.__module__.'

#' Shared source specifications for the CPAD pipeline. Single source of
#' truth for: the set of sources, each source's join kind, its join
#' key columns, whether it gets an event (AID) or shift stage, whether
#' exact repeats are dropped, whether it lists personnel, where each of its
#' stage outputs lives on disk, the row order of each output file, each
#' source's identifier and unique key, the columns that refer to another
#' source's rows, the release rule of a source released more than once, the
#' windows of a source of changes, the released windows of a source of
#' intervals, the sources that feed the badge history or take the star + date
#' fallback, the source of the officers' demographics, the table of tied shift
#' candidates, the officer crosswalk of anonymized member IDs and the officer
#' table.
#'
#' Consumed by `_targets.R` to build the DAG programmatically — change
#' the table here and both the target graph and the path layout pick it
#' up automatically. Sort keys reach the target commands literally, so a
#' key change invalidates the affected targets.

box::use(
  proc/officer
)

#' Per-source spec.
#'
#' Fields. `name`, `key`, `event` and `order` are required, and `by` for an
#' asof UID join. `check_sources()` rejects any other field name and fills
#' the defaults of the optional fields.
#'   name     character. Source name (also the final parquet stem).
#'   key      "none" | "regular" | "asof" | "member". Whether/how the UID
#'            stage joins. "member" resolves every row by its anonymized
#'            member ID through the officer crosswalk (`members`).
#'   on       character vector, optional (default `officer$key()`). Join key
#'            for regular UID joins. With `partition`, a list of such keys
#'            named by the values of the partition column.
#'   partition character, optional, only with a regular UID join and a list
#'            `on`. The column whose value selects the join key of each row
#'            in `on`. Every value needs a key: the UID join stops at a null
#'            or another value.
#'   by       character vector. Asof-join `by` columns for asof UID joins.
#'   event    logical. Whether the source gets an AID (event) stage.
#'   shift    logical, optional (default FALSE). Whether the keyed stage is
#'            collapsed to one row per AID in a final shift stage. That stage
#'            has one row per non-null `aid` plus the rows without one.
#'   distinct logical, optional (default FALSE). Whether exact repeats are
#'            dropped (`proc/repeats.R`). The raw stage keeps one copy of
#'            each set of source rows that are identical in every column.
#'            The keyed stage, before AID linkage, makes one row of each set
#'            of rows with a non-null `uid` that are identical in every
#'            column other than `uid_reason` and `keyed_vary`. Its
#'            `uid_reason` is theirs where they agree and `officer_aliases`
#'            where they differ. Rows with a null `uid` are all kept.
#'   vary     character, optional, only with `distinct`. Columns in which
#'            otherwise identical source rows may differ. The raw stage
#'            collapses such rows to one row, whose `vary` columns keep
#'            their value where all copies agree and are null where they
#'            disagree.
#'   keyed_vary character, optional, only with `distinct`. Columns in which
#'            otherwise identical rows with one non-null `uid` may differ
#'            at the keyed stage, besides `uid_reason`. They keep their value
#'            where all copies agree and are null where they disagree.
#'   order    character vector. Leading sort key of the final table.
#'   stages   named list, optional. Leading sort keys of intermediate stage
#'            files ("raw", "keyed") that differ from `order`, usually
#'            because a column such as `uid` does not exist yet. Before the
#'            UID join, the officer name, appointment date and birth year
#'            stand in for `uid`.
#'   id       character, optional. Column that identifies the source record
#'            or event. Never null in the raw, keyed and event stages, which
#'            keep the source's rows. Several rows can share one value.
#'   unique   character, optional. Columns that are unique together in the
#'            raw, keyed and event stages, with nulls comparing equal.
#'            Declared only where it holds. A key with `uid` holds among the
#'            rows with a non-null `uid`, in the stages after the UID join
#'            (`unique_key()`).
#'   personnel logical, optional (default FALSE). Whether the source lists
#'            department personnel: assignment records or the roster.
#'            `validation.md` counts the officers in these sources and the
#'            officers supported only by others.
#'   lookup   TRUE, FALSE or "complete", optional (default FALSE). Whether
#'            the aliases in the source's raw stage feed the officer lookup.
#'            Its raw stage must then have every column of `officer$key()`,
#'            or the lookup stops. With "complete", only its complete aliases
#'            feed it, those with a first name, last name and appointment
#'            date. Its other aliases add nothing, not even an unresolved
#'            alias. Star has the columns but declares FALSE: its aliases come
#'            from roster files that roster already reads, and the lookup does
#'            not depend on it.
#'   badge_evidence list, optional. The source is evidence for the badge
#'            history at `badge_path()`, built by `proc/badge.R`.
#'            kind = "roster": the keyed stage has one row per released star
#'              interval, with `star`, `dt_start`, `dt_end`, `star_type`,
#'              `badge_source` and `as_of`. `precedence` lists the
#'              `badge_source` values from the highest rank to the lowest.
#'              The badge history stands in for the source's final table, so
#'              its keyed stage is written under db/stages/.
#'            kind = "observed": the history adds, for each officer and
#'              star, the first and last day the keyed stage shows the star in
#'              use, from the rows resolved by name, dated by the column `date`.
#'   badge_consumer list, optional. Rows that the name key leaves unresolved
#'            take the star + date fallback of `proc/badge.R`, at the dates in
#'            the columns `dates`. Needs key = "regular". `floor` is the least
#'            share of the source's own name-resolved rows, among those where
#'            the rule returns one officer, on which that officer is the
#'            name-key `uid`. `validation.md` fails the build below it. A
#'            source cannot be both badge evidence and a badge consumer.
#'   demographics character, optional, only with `lookup`. Columns of the
#'            source's raw stage that the officer table at
#'            `officer_table_path()` takes for each `uid`, from the rows whose
#'            alias has the `uid` in the officer lookup
#'            (`proc/officer_table.R`). They cannot be `uid` or a column of
#'            `officer$key()`, so the table holds no names. The officer table
#'            stands in for the source's final table, so its stages are
#'            written under db/stages/. At most one source declares it.
#'   fill_demographics character, optional, only with `lookup`. Columns of the
#'            source of the `demographics` that the officer table takes from
#'            this source's raw stage for a `uid` that the source of the
#'            demographics gives no value, from the rows whose alias has the
#'            `uid` in the officer lookup (`proc/officer_table.R`). At most
#'            one source declares it, and only besides a source of the
#'            demographics. The source stays in its usual stages.
#'   appointed_by character or list, optional, only with a UID join whose key
#'            (`on`, a key of `on` with `partition`, or `by`) lacks the
#'            appointment date and year. The date of a row by which its
#'            officer must have been appointed: a column of the source, or a
#'            list of another `source`, its date `column` and the columns `by`
#'            of its unique key or identifier that find the row's record in
#'            its last stage. On such a key the UID join rules out the
#'            candidates first appointed after that date (`uid$join()`), on
#'            the rows that the star + date fallback, which comes first,
#'            leaves unresolved.
#'            `validation.md` counts the rows that resolve so and checks that
#'            none is dated before its officer's first appointment date.
#'   yob_fallback logical, optional (default FALSE), only with a regular UID
#'            join without `partition` on a key `on` with the first name, last
#'            name, appointment date and birth year. A row whose key finds no
#'            alias and that the star + date fallback leaves unresolved joins
#'            again on `on` without the birth year, and resolves where that
#'            key's aliases have one `uid` and none is disputed, with
#'            `uid_reason` `birth_year_mismatch` (`uid$join()`).
#'            `validation.md` counts the rows that resolve so and checks that
#'            each has the appointment date of an alias of its `uid`.
#'   releases list, optional, only with an `id`, a UID join and `distinct`.
#'            The source has a row per record and release, its release in the
#'            column `column`, and the keyed stage applies the release rule of
#'            `proc/releases.R`: one row per record and non-null `uid`.
#'            `order` lists the releases from the newest to the oldest. The
#'            columns of `officer` and the UID columns come from the newest
#'            release that names the `uid`, and the other columns from the
#'            newest release of the record. A record that no release resolves
#'            keeps one row, from its newest release, with a null `uid`.
#'            `agree` names the columns in which the releases of one record
#'            agree, null equal to null. `validation.md` checks the releases
#'            and the agreement and counts the rows the rule supersedes.
#'   changes  list, optional, only with a UID join. Each row records a change
#'            of an officer's value of the column `to`, from the value in the
#'            column `from`, on the date in the column `date`. The keyed
#'            stage adds the column `end`, after `date`: the day before the
#'            next later date of a change of the row's `uid`, so that the next
#'            window starts on the day after the end, null on the officer's
#'            last date and without a `uid` (`proc/changes.R`). With `where`, a
#'            list of values named by column, only the rows whose value in
#'            each such column is one of its values are changes: `end` is
#'            derived on them, from their dates alone, and the other rows keep
#'            the value of `end` that the source gives them. With `where`,
#'            `close` TRUE (optional, default FALSE) ends each other row with
#'            a `uid` and a date and without an `end`, whose `uid` has a
#'            change, the day before the first change of the `uid`, which
#'            must not be before its date. `validation.md` checks `end`, and
#'            with `close` that no such row is left open, and counts the
#'            changes that share a date, that do not start from the officer's
#'            previous value, and that lack a value, and with `where` how the
#'            first change of an officer follows the officer's other rows.
#'   intervals list, optional, only with a UID join. Each row is a window of
#'            an officer's value of the column `value`, released with its
#'            first day in the column `start` and its last in the column `end`,
#'            null for an open window. `as_of` is the date, "YYYY-MM-DD", on
#'            which the release was drawn. The windows are kept as released,
#'            except the open ones that the source's `changes` with `close` end.
#'            With `where`, as in `changes`, only the rows it selects are
#'            windows. `validation.md` checks that no `start` or `end` is after
#'            `as_of`, but an `end` that `close` gives, and counts the windows
#'            without a start, an end or a value, those that end before or on
#'            their start, those that share a `uid` and start, how each window
#'            of a `uid` meets the next, and those that `close` ends.
#'   tally    logical, optional (default FALSE). Whether the importer counts,
#'            with `tally()`, the rows it reads and leaves out and the values
#'            it changes by rule, as a named numeric vector. A tally_<name>
#'            target holds the counts, and `validation.md` lists them.
#'   references character or list, optional. Columns that refer to the rows
#'            of other sources, named by source: each names the unique key of
#'            that source, a single column, or its identifier. `validation.md`
#'            checks that every value of the column in the source's last stage
#'            is in the last stage of the named source. An entry can instead
#'            be a list of the `column` and `where`, a list of values named by
#'            column: the check then covers only the rows whose value in each
#'            such column is one of its values.
#'   members  list, optional, only with an event stage and a regular or
#'            "member" UID join. The source names officers by an anonymized
#'            member ID in the column `column`, one row per record and role
#'            (`role`: first, second or supervisor), which the officer
#'            crosswalk at `member_path()` resolves (`proc/member.R`). With a
#'            regular UID join, the rows without an officer name and with a
#'            member ID have `uid_reason` `uid$anonymized_reason` at the keyed
#'            stage, and the event stage resolves them through the crosswalk;
#'            the rows that the name key resolves and that carry a member ID
#'            are the crosswalk's exact evidence. With key "member", the keyed
#'            stage resolves every row through the crosswalk. The crosswalk
#'            takes the first and second officers' rows as evidence: `beat`
#'            and `unit` name the columns of the submitting beat and unit, and
#'            `arrest` the column of the cited arrest's CB number, or a list of
#'            the `column` and `where`, as in `references`. `others` names the
#'            other columns of member IDs, such as the creator's, which the
#'            crosswalk lists without resolving. At most one source declares
#'            a regular UID join with `members`.
#' `proc/parquet.R` completes each key into a total order. `proc/integrity.R`
#' checks `id`, `unique`, `distinct`, `vary`, `keyed_vary`, `releases`,
#' `changes`, `intervals`, `references` and `members` in the built files.
#' @export
sources <- function() {
  k <- officer$key()
  officer_name <- c("last_name", "first_name", "appointed", "yob")
  name_date <- c("first_name", "last_name", "appointed")
  name_mi_date <- c("first_name", "middle_initial", "last_name", "appointed")
  # The columns of the officer's weapon discharges, in the order of the
  # discharge file of the older releases.
  discharge <- c("force_id", "weapon_type", "description", "make", "model", "barrel_length", "caliber", "shots",
                 "reloaded", "cartridges_reloaded", "handgun_worn", "handgun_drawn", "reload_method", "sight_used",
                 "protective_cover", "distance", "object_struck", "position")
  # Arrest, force, stop and warrant have several rows per identifier, and
  # arrest and warrant also per identifier and role. The event sources and
  # warrant drop exact repeats. Stop also collapses an officer listed on one
  # card in one role with two star numbers, which makes it unique by
  # identifier and role. An officer listed twice in one role on an arrest or
  # a warrant becomes one row at the keyed stage, which makes them unique by
  # identifier, role and `uid` among the rows with a `uid`. Force has a row
  # per report and release until its release rule keeps one row per report
  # and `uid` at the keyed stage, which makes it unique by identifier and
  # `uid` among the rows with a `uid`. A report has two rows only where two
  # releases name its officer under two UIDs. The actions and the charges of
  # a force report are unique by report and action, and in every column. Its
  # subject weapons are one row per report, weapon type, caliber and
  # description, with a count of their listings, its weapon discharges are
  # unique in every column, and its review recommendations by field and
  # recommendation. Its status actions drop exact repeats too, and a member
  # listed twice in one action becomes one row at the keyed stage, which
  # makes them unique by report, status, `trr_status`, time and `uid` among
  # the rows with a `uid`. Their importers count the rows they leave out and
  # the values they set to null (`tally`).
  # Assignment keeps every released record in
  # `assignment_source_rows` instead. Its two releases meet on 2020-01-01,
  # from which p254365 supplies every record, and its importer counts the
  # p602033 records it leaves out for that and the p254365 records of
  # civilian members (`tally`). The sources declared `lookup` feed the
  # officer lookup. Beat has no officer names, contact no middle initial,
  # appointment date or birth year, and warrant the appointment year in
  # place of the date.
  #
  # The complaint tables stack CLEAR and CMS by `system`. A complaint has one
  # row per log, a stub for a log that only the accused file or a row of a
  # file of the people of a complaint that records someone names, and its
  # case rows that disagree in a place or status field have it null. Its
  # importer counts the stubs and the logs listed only on empty rows. CMS
  # releases no usable appointment date, so its accused officers join on
  # name and birth year, and CLEAR's on the full key. Both then take the
  # star + date fallback at the incident dates. A CMS officer listed with
  # different values in a `vary` column is one row. Only the complete
  # aliases of the accused officers feed the lookup, which leaves out every
  # CMS officer and the CLEAR officers without an appointment date: an
  # unresolved alias with a name and birth year would join the CMS rows and
  # make their `uid_reason` `officer_aliases`. Complaints add no evidence to
  # the badge history. The penalties of the accused officers are unique only
  # in every column. A complaint and a force report are paired by the CLEAR
  # case file or by the report's `cr`, and only the pairs from the force file
  # must name a report in the force table.
  #
  # The people of a complaint come from one file of each system each. The
  # department witnesses join on the key of their system, as the accused
  # officers do, and have no star. The investigators join on their names and
  # appointment date in both systems: most CLEAR investigators have no birth
  # year, and a key with it would resolve them only through an alias without
  # one. Those the name leaves unresolved take the star + date fallback at the
  # date of their assignment. Many investigators work for an agency outside
  # the department and resolve to no officer. Neither feeds the officer
  # lookup, so that the lookup and the other tables stay as they are. An
  # investigator listed twice on one log, date and role with two stars is one
  # row, with a null `star`. The complainants, subjects and civilian
  # witnesses keep every row, as two identical rows can be two people, and
  # have no unique key. Each importer counts the rows it leaves out (`tally`).
  check_sources(list(
    # The arrests of three releases. p701162, joined with p708085 for the
    # officers' appointment dates and birth years, supplies every arrest
    # through its last arrest time, and p254353 those after it, which its
    # importer counts with the p254353 rows it leaves out and those of a
    # redacted officer (`tally`). An officer listed twice on an arrest in one
    # role, under two middle initials or with two races, stars or beats, is
    # one row at the keyed stage, null where they differ. The officers whom
    # the name key leaves unresolved take the star + date fallback at the
    # arrest time, which only p254353's stars allow. The key has the
    # appointment date, so no later hire is ruled out.
    list(name = "arrest", key = "regular", on = k, event = TRUE, distinct = TRUE, lookup = TRUE, tally = TRUE,
         keyed_vary = c("race", "star", "beat_assignment"), order = c("dt", "arrest_id", "role"),
         id = "arrest_id", unique = c("arrest_id", "role", "uid"),
         badge_consumer = list(dates = "dt", floor = 0.995)),
    list(name = "assignment", key = "regular", on = k, event = FALSE, shift = TRUE,
         personnel = TRUE, lookup = TRUE, tally = TRUE, fill_demographics = c("race", "gender"),
         order = c("uid", "dt_start", "aid"),
         stages = list(raw = c(officer_name, "dt_start", "assignment_row_id"),
                       keyed = c("uid", "dt_start", "assignment_row_id")),
         id = "assignment_row_id", unique = "assignment_row_id",
         badge_evidence = list(kind = "observed", date = "date")),
    list(name = "award", key = "regular", on = k, event = FALSE, lookup = TRUE,
         order = c("uid", "incident_start", "award_id"),
         stages = list(raw = c(officer_name, "incident_start", "award_id")),
         id = "award_id", unique = "award_id"),
    list(name = "beat", key = "none", event = FALSE,
         order = c("beat", "unit", "dt_start")),
    list(name = "complaint", key = "none", event = FALSE, distinct = TRUE, tally = TRUE,
         vary = c("city", "state", "beat", "location_code", "complainant_type", "biased_language",
                  "current_status"),
         order = c("complaint_date", "complaint_id"), id = "complaint_id", unique = "complaint_id"),
    list(name = "complaint_accused", key = "regular",
         on = list(clear = k, cms = c("first_name", "middle_initial", "last_name", "yob")),
         partition = "system", event = TRUE, distinct = TRUE, lookup = "complete",
         vary = c("race", "gender", "unit_at_complaint", "position_at_complaint", "on_duty", "finding"),
         order = c("dt", "complaint_id", "accused_id"), id = "accused_id", unique = "accused_id",
         references = c(complaint = "complaint_id"), appointed_by = "incident_start",
         badge_consumer = list(dates = c("incident_start", "incident_end"), floor = 0.995)),
    list(name = "complaint_allegation", key = "none", event = FALSE, distinct = TRUE,
         vary = "recommended_finding", order = c("complaint_id", "accused_id", "category_code"),
         unique = c("accused_id", "category_code", "category"),
         references = c(complaint = "complaint_id", complaint_accused = "accused_id")),
    list(name = "complaint_civilian_witness", key = "none", event = FALSE, tally = TRUE,
         order = "complaint_id", references = c(complaint = "complaint_id")),
    list(name = "complaint_complainant", key = "none", event = FALSE, tally = TRUE,
         order = "complaint_id", references = c(complaint = "complaint_id")),
    list(name = "complaint_force", key = "none", event = FALSE,
         order = c("complaint_id", "force_id"), unique = c("complaint_id", "force_id"),
         references = list(complaint = "complaint_id",
                           force = list(column = "force_id", where = list(source = c("force", "both"))))),
    list(name = "complaint_investigator", key = "regular",
         on = list(clear = name_mi_date, cms = name_mi_date), partition = "system", event = FALSE,
         distinct = TRUE, keyed_vary = "star", lookup = FALSE, tally = TRUE,
         order = c("complaint_id", "assigned", "uid"),
         stages = list(raw = c("complaint_id", "assigned", officer_name)),
         unique = c("complaint_id", "uid", "assigned", "investigator_type"),
         references = c(complaint = "complaint_id"),
         badge_consumer = list(dates = "assigned", floor = 0.995)),
    list(name = "complaint_penalty", key = "none", event = FALSE, distinct = TRUE,
         order = c("complaint_id", "accused_id", "stage"),
         unique = c("accused_id", "complaint_id", "system", "stage", "penalty", "days", "status", "code"),
         references = c(complaint = "complaint_id", complaint_accused = "accused_id")),
    list(name = "complaint_subject", key = "none", event = FALSE, tally = TRUE,
         order = "complaint_id", references = c(complaint = "complaint_id")),
    list(name = "complaint_witness", key = "regular",
         on = list(clear = k, cms = c("first_name", "middle_initial", "last_name", "yob")),
         partition = "system", event = FALSE, distinct = TRUE, lookup = FALSE, tally = TRUE,
         order = c("complaint_id", "uid"), stages = list(raw = c("complaint_id", officer_name)),
         unique = c("complaint_id", "uid"), references = c(complaint = "complaint_id"),
         appointed_by = list(source = "complaint", column = "complaint_date", by = "complaint_id")),
    list(name = "contact", key = "asof", by = c("last_name", "first_name"), event = TRUE,
         distinct = TRUE, order = c("dt", "contact_id", "role"), id = "contact_id",
         unique = c("contact_id", "role"), appointed_by = "date"),
    # The education sheet of p606699, beside its military sheet: one row per
    # released record of a college that a member attended. Its officers join
    # on the full key, as military's do, but never feed the officer lookup,
    # so that the lookup and the other tables stay as they are. The release
    # repeats no record, so the source is not distinct. An officer can have
    # several records of one college, and of one college and degree type,
    # but one of a college, degree type and major.
    list(name = "education", key = "regular", on = k, event = FALSE, lookup = FALSE,
         order = "uid", stages = list(raw = officer_name),
         unique = c("uid", "college", "degree_type", "major")),
    # A force report names one officer. Its officer columns are the fields of
    # that officer, as the release that names the `uid` gives them: the middle
    # initial, gender, race, age and appointment date, the assignment, rank
    # and duty at the incident, and the current rank, unit and beat. They come
    # with the `uid` they describe, so that a report whose newest release
    # redacts or renames the officer keeps the fields of the officer that an
    # older release names. The incident, its place, the notifications and the
    # subject come from the newest release. The releases of one report agree
    # in its RD, CB and event numbers, its time and its beat, which identify
    # the incident.
    list(name = "force", key = "asof", by = c("last_name", "first_name", "appointed"),
         event = TRUE, distinct = TRUE, lookup = TRUE, order = c("dt", "force_id"), id = "force_id",
         unique = c("force_id", "uid"),
         releases = list(
           column = "release", order = c("p583646", "p461899", "p456008", "p046360"),
           officer = c("middle_initial", "gender", "race", "age", "appointed", "assigned_unit",
                       "assigned_unit_detail", "assigned_beat", "rank", "duty_status", "officer_injured",
                       "in_uniform", "current_rank", "current_unit", "current_beat"),
           agree = c("rd", "cb", "event", "dt", "beat")
         )),
    list(name = "force_action", key = "none", event = FALSE,
         order = c("force_id", "person", "resistance_type", "action"),
         unique = c("force_id", "person", "resistance_type", "action"),
         references = c(force = "force_id")),
    list(name = "force_charge", key = "none", event = FALSE,
         order = c("force_id", "statute", "description"),
         unique = c("force_id", "statute", "description"),
         references = c(force = "force_id")),
    list(name = "force_discharge", key = "none", event = FALSE, tally = TRUE,
         order = discharge, unique = discharge, references = c(force = "force_id")),
    # The public tactical response reports, one row per report and officer
    # as released. A report number names one report of one officer, but 29
    # name two rows, most of them two officers. Their officers join on first
    # name, last name, appointment date and birth year, as the release gives
    # no middle initial. A row whose key finds no alias takes the star + date
    # fallback at the incident time, and one that it leaves unresolved the
    # key without the birth year (`yob_fallback`). The officers never feed
    # the officer lookup or the badge history, so that the lookup and the
    # other tables stay as they are. An officer listed twice on one report
    # with two stars is one row, with a null `star`. The importer counts the
    # rows whose subject fields the release masks (`tally`).
    list(name = "force_public", key = "regular", on = c("first_name", "last_name", "appointed", "yob"),
         event = TRUE, distinct = TRUE, keyed_vary = "star", lookup = FALSE, tally = TRUE,
         order = c("dt", "force_public_id"), id = "force_public_id", unique = c("force_public_id", "uid"),
         badge_consumer = list(dates = "dt", floor = 0.995), yob_fallback = TRUE),
    # The force report of each public report that is one: by report number
    # and time for the integer numbers of the older releases, and by RD,
    # incident date and officer for p583646. Each side has at most one link.
    list(name = "force_public_force", key = "none", event = FALSE, tally = TRUE,
         order = c("force_public_id", "force_id"), unique = "force_public_id",
         references = c(force_public = "force_public_id", force = "force_id")),
    list(name = "force_review", key = "none", event = FALSE, tally = TRUE,
         order = c("force_id", "field", "recommendation"),
         unique = c("force_id", "field", "recommendation"),
         references = c(force = "force_id")),
    # The status actions of a force report: its submission, review and
    # approval, each by one department member. The older releases release
    # no middle initial or birth year, so their members join on first name,
    # last name and appointment date, and those of p583646 on the full key.
    # A member whom the name key leaves unresolved takes the star + date
    # fallback at the report's incident date, since the star is as of the
    # incident. The members never feed the officer lookup or the badge
    # history. A member listed twice in one action with two stars is one row,
    # with `star` and `rank` null where the two disagree.
    list(name = "force_status", key = "regular",
         on = list(p583646 = k, p461899 = name_date, p456008 = name_date, p046360 = name_date),
         partition = "release", event = FALSE, distinct = TRUE, keyed_vary = c("star", "rank"),
         lookup = FALSE, tally = TRUE, order = c("force_id", "dt", "status", "trr_status"),
         unique = c("force_id", "status", "trr_status", "dt", "uid"), references = c(force = "force_id"),
         badge_consumer = list(dates = "incident_date", floor = 0.995)),
    list(name = "force_weapon", key = "none", event = FALSE, tally = TRUE,
         order = c("force_id", "weapon_type", "caliber", "description"),
         unique = c("force_id", "weapon_type", "caliber", "description"),
         references = c(force = "force_id")),
    list(name = "military", key = "regular", on = k, event = FALSE, lookup = TRUE,
         order = "uid", stages = list(raw = officer_name)),
    # The rank changes of p584936, one row per released change of an
    # officer's title. The release gives no birth year or appointment date,
    # so its officers join on first name, middle initial and last name alone,
    # a weaker key than any other source's: a name resolves only when its
    # aliases with a `uid` all have the same one and none is disputed, so a
    # name that two officers share stays unresolved. A row the name leaves
    # unresolved takes the star + date fallback at the date of the change.
    # The officers never feed the officer lookup. Each change's window ends
    # the day before the officer's next change.
    list(name = "rank", key = "regular", on = c("first_name", "middle_initial", "last_name"),
         event = FALSE, distinct = TRUE, lookup = FALSE, order = c("uid", "dt_start"),
         stages = list(raw = c("last_name", "first_name", "middle_initial", "dt_start")),
         unique = c("uid", "dt_start", "rank_from", "rank"),
         changes = list(date = "dt_start", end = "dt_end", from = "rank_from", to = "rank"),
         badge_consumer = list(dates = "dt_start", floor = 0.995), appointed_by = "dt_start"),
    # The roster lists each officer with names, race and gender. Its race and
    # gender give those of the officer table, which replaces its final table,
    # so its rows with names stay in its raw stage.
    list(name = "roster", key = "none", event = FALSE, personnel = TRUE, lookup = TRUE,
         demographics = c("race", "gender"),
         order = c("last_name", "first_name", "middle_initial", "appointed", "yob")),
    # Star holds the released star intervals of three roster files, one row
    # per interval. Its aliases repeat roster's, so they stay out of the
    # lookup, and the badge history replaces its final table.
    list(name = "star", key = "regular", on = k, event = FALSE, lookup = FALSE,
         order = c("uid", "star", "dt_start"),
         stages = list(raw = c(officer_name, "star", "dt_start")),
         badge_evidence = list(kind = "roster",
                               precedence = c("p596580_star", "p540798", "p596580_title"))),
    # The investigatory stop reports of two releases. p646845 names the
    # officers of the cards to 2021-03-26. The public files name them by an
    # anonymized member ID alone, and supply every card that p646845 does
    # not hold, which their importer counts with the cards it leaves out
    # (`tally`). The public rows have no officer name, so they add no alias,
    # no badge evidence and no officer to the lookup: the officer crosswalk
    # resolves them at the event stage (`members`). The p646845 rows carry
    # the member ID that the public files give their card and role, and those
    # with a `uid` are the crosswalk's exact evidence.
    list(name = "stop", key = "regular", on = k, event = TRUE, distinct = TRUE, vary = "star",
         lookup = TRUE, tally = TRUE, order = c("dt", "stop_id", "role"), id = "stop_id",
         unique = c("stop_id", "role"),
         badge_evidence = list(kind = "observed", date = "dt"),
         members = list(column = "member_id", beat = "submitting_beat", unit = "submitting_unit",
                        arrest = list(column = "enforcement_id", where = list(enforcement_type = "ARR")),
                        others = c("created_by_id", "modified_by_id"))),
    # The public Stops Report of 2026-02-03 to 2026-09-30: one row per report,
    # person and officer role, the officers by member ID alone, resolved
    # through the officer crosswalk at the keyed stage. A dispersal report
    # names no person and has one person row without an individual report
    # number. The importer counts them and the masked values (`tally`).
    list(name = "stop_report", key = "member", event = TRUE, distinct = TRUE, tally = TRUE,
         order = c("dt", "stop_report_id", "individual_report_number", "role"), id = "stop_report_id",
         unique = c("stop_report_id", "individual_report_number", "role"),
         members = list(column = "member_id", beat = "submitting_beat", arrest = "disposition_cb",
                        others = "created_by_id")),
    # The unit history of two releases, by `release`. p052262 has one row per
    # released assignment window of an officer, from its start to its end as
    # released, drawn on 2016-10-12. Its officers join on the full key. p584936
    # adds the changes of unit after that date, to its as-of date 2020-06-25,
    # one row per change, which the importer counts with those it leaves out
    # (`tally`). Its officers join on first name, middle initial and last name
    # alone, as rank's, and each change's window ends the day before the
    # officer's next p584936 change, as rank's do and as p052262's windows end
    # the day before the next starts. The officer's first p584936 change
    # closes the officer's open p052262 windows, which then end the day
    # before it, after the as-of date of p052262 (`close`). The officers never
    # feed the officer lookup, so that the lookup and the other tables stay as
    # they are. Neither release has a star, so there is no star + date
    # fallback. One officer's windows can share a start, and are unique by
    # start, end and unit.
    list(name = "unit", key = "regular",
         on = list(p052262 = k, p584936 = c("first_name", "middle_initial", "last_name")),
         partition = "release", event = FALSE, lookup = FALSE, tally = TRUE, order = c("uid", "dt_start"),
         stages = list(raw = c(officer_name, "dt_start")), unique = c("uid", "dt_start", "dt_end", "unit"),
         appointed_by = "dt_start",
         changes = list(date = "dt_start", end = "dt_end", from = "unit_from", to = "unit",
                        where = list(release = "p584936"), close = TRUE),
         intervals = list(start = "dt_start", end = "dt_end", value = "unit", as_of = "2016-10-12",
                          where = list(release = "p052262"))),
    # warrant's CSV ships YEAR_APPOINTED (Int32), not a full Date, so its
    # join key swaps `appointed` for `appointed_year` against the
    # `appointed_year` column generated in `proc/officer.R`.
    list(
      name = "warrant", key = "regular",
      on = c("first_name", "middle_initial", "last_name", "appointed_year", "yob"),
      event = FALSE, distinct = TRUE, keyed_vary = c("star", "unit", "beat_assignment"),
      order = c("date", "warrant_id", "role"), id = "warrant_id",
      unique = c("warrant_id", "role", "uid"),
      badge_consumer = list(dates = "date", floor = 0.995)
    )
  ))
}

# The fields a source can declare, documented at `sources()`.
fields <- c("name", "key", "on", "partition", "by", "event", "shift", "distinct", "vary",
            "keyed_vary", "order", "stages", "id", "unique", "personnel", "lookup", "badge_evidence",
            "badge_consumer", "demographics", "fill_demographics", "appointed_by", "yob_fallback", "releases",
            "changes", "intervals", "tally", "references", "members")

#' Check the fields of `sources` and return `sources` with the defaults of
#' their optional fields filled in. Stops, naming the field, when a source
#' declares a field outside `fields`, lacks a required field, declares a
#' logical field that is not TRUE or FALSE or a `lookup` that is not TRUE,
#' FALSE or "complete", or declares `vary` or `keyed_vary` without
#' `distinct`, or a malformed `releases` or one without an `id`, a UID join
#' and `distinct`, or a malformed `changes` or one without a UID join, or a
#' malformed `intervals` or one without a UID join. Stops
#' when a source declares `partition`
#' without a regular UID join and a list of keys in `on` named by distinct
#' values, or such a list without `partition`, and when a reference does not
#' name another source's unique key or identifier. Stops when a source is both badge
#' evidence and a badge consumer, when a badge field is malformed, or when
#' badge evidence or consumers lack exactly one roster. Stops when a source
#' declares `demographics` without `lookup`, or naming `uid`, a column of
#' `officer$key()` or a column twice, and when two sources declare it. Stops
#' when a source declares `fill_demographics` without `lookup` or naming a
#' column twice or a column that the source of the demographics does not
#' declare, or when two sources declare it or one does without a source of
#' the demographics. Stops when a source declares a malformed `appointed_by`,
#' one without a UID join on a key that lacks the appointment date and year,
#' or one that names a source by columns that are not its unique key or
#' identifier, and when a source declares `yob_fallback` without a regular UID
#' join on a key with the first name, last name, appointment date and birth
#' year, or with `partition`. Stops when a source declares a malformed
#' `members` or one without an event stage and a regular or "member" UID join,
#' key "member" without `members`, or when two sources declare `members` with
#' a regular UID join.
#' @export
check_sources <- function(sources) {
  fail <- function(name, ...) {
    stop(sprintf("proc/spec.R: source `%s` %s", name, paste0(...)), call. = FALSE)
  }
  text <- function(x) is.character(x) && length(x) > 0L && !anyNA(x) && all(nzchar(x))
  flag <- function(x) is.logical(x) && length(x) == 1L && !is.na(x)
  # A `where` is a list of values named by distinct columns.
  where_ok <- function(where) {
    is.list(where) && length(where) > 0L && text(names(where)) && !anyDuplicated(names(where)) &&
      all(vapply(where, text, logical(1)))
  }
  # A reference names one column, or is a list of the `column` and `where`.
  reference_ok <- function(x) {
    if (!is.list(x)) return(text(x) && length(x) == 1L)
    length(x) == 2L && setequal(names(x), c("column", "where")) && text(x$column) &&
      length(x$column) == 1L && where_ok(x$where)
  }
  # The fields of a `changes` or `intervals` rule: the `required` ones, each
  # one column or value, and the optional ones of `optional`.
  rule_ok <- function(rule, required, optional) {
    one <- function(x) text(x) && length(x) == 1L
    is.list(rule) && all(required %in% names(rule)) && all(names(rule) %in% c(required, optional)) &&
      !anyDuplicated(names(rule)) && all(vapply(rule[required], one, logical(1))) &&
      (is.null(rule$where) || where_ok(rule$where))
  }
  defaults <- list(shift = FALSE, distinct = FALSE, personnel = FALSE, lookup = FALSE, tally = FALSE,
                   yob_fallback = FALSE, vary = character(), keyed_vary = character())
  rosters <- character()
  badged <- FALSE
  described <- character()
  filled <- character()
  crosswalked <- character()
  for (i in seq_along(sources)) {
    s <- sources[[i]]
    if (!text(s$name) || length(s$name) != 1L) {
      stop(sprintf("proc/spec.R: source %d has no `name`.", i), call. = FALSE)
    }
    unknown <- setdiff(names(s), fields)
    if (length(unknown)) {
      fail(s$name, "declares `", unknown[[1L]], "`, which is not a field of a source.")
    }
    if (!identical(length(s$key), 1L) || !s$key %in% c("none", "regular", "asof", "member")) {
      fail(s$name, "needs `key`, one of \"none\", \"regular\", \"asof\" or \"member\".")
    }
    if (is.null(s$event)) fail(s$name, "lacks the required field `event`.")
    if (is.null(s$order)) fail(s$name, "lacks the required field `order`.")
    if (!text(s$order)) fail(s$name, "declares `order`, which must name columns.")
    if (identical(s$key, "asof") && is.null(s$by)) {
      fail(s$name, "lacks the field `by`, which an asof UID join requires.")
    }
    for (field in c("event", "shift", "distinct", "personnel", "tally", "yob_fallback")) {
      if (!is.null(s[[field]]) && !flag(s[[field]])) {
        fail(s$name, "declares `", field, "`, which must be TRUE or FALSE.")
      }
    }
    if (!is.null(s$lookup) && !flag(s$lookup) && !identical(s$lookup, "complete")) {
      fail(s$name, "declares `lookup`, which must be TRUE, FALSE or \"complete\".")
    }
    for (field in c("vary", "keyed_vary")) {
      if (length(s[[field]]) && !isTRUE(s$distinct)) {
        fail(s$name, "declares `", field, "` without `distinct = TRUE`.")
      }
    }
    if (!is.null(s$partition)) {
      if (!text(s$partition) || length(s$partition) != 1L) {
        fail(s$name, "declares `partition`, which must name one column.")
      }
      if (!identical(s$key, "regular")) fail(s$name, "declares `partition` without a regular UID join.")
      if (!is.list(s$on) || !length(s$on) || !text(names(s$on)) || anyDuplicated(names(s$on)) ||
            !all(vapply(s$on, text, logical(1)))) {
        fail(s$name, "declares `partition`, so `on` must be a list of keys named by distinct values ",
             "of `", s$partition, "`.")
      }
    } else if (is.list(s$on)) {
      fail(s$name, "declares a list of keys in `on` without `partition`.")
    }
    rule <- s$releases
    if (!is.null(rule)) {
      if (!is.list(rule) || !setequal(names(rule), c("column", "order", "officer", "agree")) ||
            length(rule) != 4L || !text(rule$column) || length(rule$column) != 1L || !text(rule$order) ||
            anyDuplicated(rule$order) || !text(rule$officer) || !text(rule$agree)) {
        fail(s$name, "declares `releases`, which must be a list of one `column`, distinct `order` ",
             "values and the `officer` and `agree` columns.")
      }
      if (identical(s$key, "none") || is.null(s$id) || !isTRUE(s$distinct)) {
        fail(s$name, "declares `releases` without an `id`, a UID join and `distinct = TRUE`.")
      }
    }
    changes <- s$changes
    if (!is.null(changes)) {
      columns <- c("date", "end", "from", "to")
      if (!rule_ok(changes, columns, c("where", "close")) || anyDuplicated(unlist(changes[columns])) ||
            !is.null(changes$close) && !(flag(changes$close) && !is.null(changes$where))) {
        fail(s$name, "declares `changes`, which must be a list of four distinct columns: `date`, `end`, ",
             "`from` and `to`, and optionally `where`, a list of values named by distinct columns, and ",
             "with it `close`, TRUE or FALSE.")
      }
      if (identical(s$key, "none")) fail(s$name, "declares `changes` without a UID join.")
    }
    intervals <- s$intervals
    if (!is.null(intervals)) {
      if (!rule_ok(intervals, c("start", "end", "value", "as_of"), "where") ||
            anyDuplicated(unlist(intervals[c("start", "end", "value")])) ||
            !grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", intervals$as_of) ||
            is.na(as.Date(intervals$as_of, format = "%Y-%m-%d"))) {
        fail(s$name, "declares `intervals`, which must be a list of three distinct columns, `start`, `end` ",
             "and `value`, and the date `as_of` as \"YYYY-MM-DD\", and optionally `where`, a list of values ",
             "named by distinct columns.")
      }
      if (identical(s$key, "none")) fail(s$name, "declares `intervals` without a UID join.")
    }
    if (!is.null(s$references) && (!text(names(s$references)) ||
                                     !all(vapply(s$references, reference_ok, logical(1))))) {
      fail(s$name, "declares `references`, which must name a column for each source it refers to.")
    }
    evidence <- s$badge_evidence
    consumer <- s$badge_consumer
    if (!is.null(evidence) && !is.null(consumer)) {
      fail(s$name, "is declared as both badge evidence and a badge consumer. The star + date ",
           "fallback cannot resolve a source's rows with a badge history built from them.")
    }
    if (!is.null(evidence)) {
      badged <- TRUE
      if (identical(s$key, "none")) fail(s$name, "is badge evidence without a UID join.")
      if (identical(evidence$kind, "roster")) {
        if (!text(evidence$precedence) || anyDuplicated(evidence$precedence)) {
          fail(s$name, "is a badge roster without distinct `precedence` values.")
        }
        rosters <- c(rosters, s$name)
      } else if (identical(evidence$kind, "observed")) {
        if (!text(evidence$date) || length(evidence$date) != 1L) {
          fail(s$name, "is observed badge evidence without one `date` column.")
        }
      } else {
        fail(s$name, "declares badge evidence of a kind other than \"roster\" or \"observed\".")
      }
    }
    if (!is.null(consumer)) {
      badged <- TRUE
      if (!identical(s$key, "regular")) fail(s$name, "is a badge consumer without a regular UID join.")
      if (!text(consumer$dates) || anyDuplicated(consumer$dates)) {
        fail(s$name, "is a badge consumer without distinct `dates` columns.")
      }
      floor <- consumer$floor
      if (!is.numeric(floor) || length(floor) != 1L || is.na(floor) || floor <= 0 || floor > 1) {
        fail(s$name, "is a badge consumer whose `floor` is not a share in (0, 1].")
      }
    }
    if (!is.null(s$demographics)) {
      if (!text(s$demographics) || anyDuplicated(s$demographics) ||
            any(s$demographics %in% c("uid", officer$key()))) {
        fail(s$name, "declares `demographics`, which must name distinct columns other than `uid` and ",
             "the officer key, so that the officer table holds no names.")
      }
      if (is.null(s$lookup) || isFALSE(s$lookup)) {
        fail(s$name, "declares `demographics` without `lookup`, so its aliases are not in the officer lookup.")
      }
      described <- c(described, s$name)
    }
    if (!is.null(s$fill_demographics)) {
      if (!text(s$fill_demographics) || anyDuplicated(s$fill_demographics)) {
        fail(s$name, "declares `fill_demographics`, which must name distinct columns.")
      }
      if (is.null(s$lookup) || isFALSE(s$lookup)) {
        fail(s$name, "declares `fill_demographics` without `lookup`, so its aliases are not in the officer ",
             "lookup.")
      }
      filled <- c(filled, s$name)
    }
    if (!is.null(s$appointed_by)) {
      dating <- s$appointed_by
      if (!(text(dating) && length(dating) == 1L) &&
            !(is.list(dating) && length(dating) == 3L && setequal(names(dating), c("source", "column", "by")) &&
                text(dating$source) && length(dating$source) == 1L && text(dating$column) &&
                length(dating$column) == 1L && text(dating$by))) {
        fail(s$name, "declares `appointed_by`, which must name one date column, or be a list of another ",
             "`source`, its date `column` and the columns `by` that find a row's record in it.")
      }
      keys <- if (identical(s$key, "asof")) list(s$by) else if (is.list(s$on)) s$on else {
        list(if (is.null(s$on)) officer$key() else s$on)
      }
      if (identical(s$key, "none") ||
            all(vapply(keys, function(k) !is.null(k) && any(c("appointed", "appointed_year") %in% k), logical(1)))) {
        fail(s$name, "declares `appointed_by` without a UID join on a key that lacks the appointment date and ",
             "year.")
      }
    }
    if (isTRUE(s$yob_fallback) &&
          (!identical(s$key, "regular") || !is.null(s$partition) ||
             !all(c("first_name", "last_name", "appointed", "yob") %in% (if (is.null(s$on)) officer$key() else s$on)))) {
      fail(s$name, "declares `yob_fallback` without a regular UID join, without `partition`, on a key with the ",
           "first name, last name, appointment date and birth year.")
    }
    members <- s$members
    if (!is.null(members)) {
      one <- function(x) is.null(x) || (text(x) && length(x) == 1L)
      if (!is.list(members) || !all(names(members) %in% c("column", "beat", "unit", "arrest", "others")) ||
            anyDuplicated(names(members)) || is.null(members$column) || !one(members$column) ||
            !one(members$beat) || !one(members$unit) ||
            !(is.null(members$arrest) || reference_ok(members$arrest)) ||
            !(is.null(members$others) || text(members$others))) {
        fail(s$name, "declares `members`, which must be a list of one `column` and optionally one `beat` and one ",
             "`unit` column, an `arrest` column or a list of its `column` and `where`, and `others` columns.")
      }
      if (!isTRUE(s$event) || !s$key %in% c("regular", "member")) {
        fail(s$name, "declares `members` without an event stage and a regular or \"member\" UID join.")
      }
      if (identical(s$key, "regular")) crosswalked <- c(crosswalked, s$name)
    } else if (identical(s$key, "member")) {
      fail(s$name, "has key \"member\" without `members`.")
    }
    for (field in names(defaults)) {
      if (is.null(s[[field]])) s[[field]] <- defaults[[field]]
    }
    if (identical(s$key, "regular") && is.null(s$on)) s$on <- officer$key()
    sources[[i]] <- s
  }
  if (badged && length(rosters) != 1L) {
    stop(sprintf("proc/spec.R: badge evidence and consumers need exactly one badge roster source, not %d.",
                 length(rosters)), call. = FALSE)
  }
  if (length(described) > 1L) {
    stop(sprintf("proc/spec.R: at most one source declares `demographics`, not %d.", length(described)),
         call. = FALSE)
  }
  if (length(crosswalked) > 1L) {
    stop(sprintf("proc/spec.R: at most one source declares `members` with a regular UID join, not %d.",
                 length(crosswalked)), call. = FALSE)
  }
  if (length(filled) > 1L || length(filled) && !length(described)) {
    stop(sprintf("proc/spec.R: at most one source declares `fill_demographics`, and only besides a source of the %s",
                 "`demographics`."), call. = FALSE)
  }
  if (length(filled)) {
    fill <- sources[[which(vapply(sources, function(s) s$name, character(1)) == filled)]]$fill_demographics
    columns <- Find(function(s) !is.null(s$demographics), sources)$demographics
    if (!all(fill %in% columns)) {
      stop(sprintf("proc/spec.R: source `%s` declares `fill_demographics` with columns that are not `demographics`.",
                   filled), call. = FALSE)
    }
  }
  declared <- vapply(sources, function(s) s$name, character(1))
  for (s in sources) {
    dating <- s$appointed_by
    if (is.list(dating)) {
      referred <- sources[declared == dating$source]
      if (!length(referred) || identical(dating$source, s$name) ||
            !(identical(referred[[1L]]$unique, dating$by) || identical(referred[[1L]]$id, dating$by))) {
        fail(s$name, "declares `appointed_by` on `", dating$source, "` by `", paste(dating$by, collapse = "`, `"),
             "`, which is not the unique key or the identifier of another source.")
      }
    }
    for (target in names(s$references)) {
      column <- reference_column(s$references[[target]])
      referred <- sources[declared == target]
      if (!length(referred) || identical(target, s$name) ||
            !(identical(referred[[1L]]$unique, column) || identical(referred[[1L]]$id, column))) {
        fail(s$name, "refers to `", target, "` by `", column, "`, which is not the unique key or the ",
             "identifier of another source.")
      }
    }
  }
  sources
}

# The sources of `specs`, checked by `check_sources()`, for which `field` is
# TRUE.
having <- function(specs, field) specs[vapply(specs, function(s) s[[field]], logical(1))]

#' The sources whose raw stage feeds the officer lookup (`lookup` TRUE or
#' "complete").
#' @export
lookup_sources <- function(specs = sources()) Filter(function(s) !isFALSE(s$lookup), specs)

#' The names of the lookup sources whose aliases feed the officer lookup only
#' when complete (`lookup = "complete"`), as `officer$generate_key()` takes
#' them.
#' @export
complete_sources <- function(specs = sources()) {
  complete <- Filter(function(s) identical(s$lookup, "complete"), specs)
  vapply(complete, function(s) s$name, character(1))
}

#' The sources with an event (AID) stage.
#' @export
event_sources <- function(specs = sources()) having(specs, "event")

#' The source with a shift stage, whose shifts the event AIDs link to. Stops
#' unless there is exactly one.
#' @export
shift_source <- function(specs = sources()) {
  shift <- having(specs, "shift")
  if (length(shift) != 1L) {
    stop(sprintf("proc/spec.R: event links need exactly one source with a shift stage, not %d.",
                 length(shift)), call. = FALSE)
  }
  shift[[1L]]
}

#' The source of the use-of-force reports, whose event stage gives the force
#' signal of the probable split identities (`proc/identity.R`), or NULL
#' without one.
#' @export
force_source <- function(specs = sources()) {
  Find(function(s) identical(s$name, "force"), event_sources(specs))
}

#' The sources that name officers by anonymized member IDs (`members`), whose
#' rows the officer crosswalk takes as evidence and resolves.
#' @export
member_sources <- function(specs = sources()) Filter(function(s) !is.null(s$members), specs)

#' The source of the arrests, whose event stage gives the arrest evidence of
#' the officer crosswalk (`proc/member.R`), or NULL without one.
#' @export
arrest_source <- function(specs = sources()) {
  Find(function(s) identical(s$name, "arrest"), event_sources(specs))
}

#' The source of the accused officers of complaints, whose rows
#' `diagnostics.md` counts by system, or NULL without one.
#' @export
accused_source <- function(specs = sources()) {
  Find(function(s) identical(s$name, "complaint_accused"), event_sources(specs))
}

#' The complaint tables whose rows `diagnostics.md` counts, besides the
#' accused officers: the complaints (`complaint`), the penalties of the
#' accused officers (`penalty`) and the pairs of a complaint and a force
#' report (`force_link`). Each is NULL without one.
#' @export
complaint_sources <- function(specs = sources()) {
  named <- function(name) Find(function(s) identical(s$name, name), specs)
  list(complaint = named("complaint"), penalty = named("complaint_penalty"),
       force_link = named("complaint_force"))
}

#' The column of a reference of a source's `references`: the entry itself, or
#' the `column` of an entry with `where`.
#' @export
reference_column <- function(reference) if (is.list(reference)) reference$column else reference

#' The values that select the rows a reference covers, named by column, or
#' NULL when it covers every row.
#' @export
reference_where <- function(reference) if (is.list(reference)) reference$where

#' Path of the badge history, the table of star evidence that `proc/badge.R`
#' builds from the badge evidence sources.
#' @export
badge_path <- function() "db/badge.parquet"

#' Leading sort key of the badge history.
#' @export
badge_order <- function() c("star", "dt_start", "uid")

#' Unique key of the badge history, with nulls comparing equal.
#' @export
badge_unique <- function() c("star", "dt_start", "uid", "badge_source", "dt_end")

#' Whether a source holds the released star intervals of the badge history.
#' @export
badge_roster <- function(s) identical(s$badge_evidence$kind, "roster")

#' The source whose raw stage gives the officer table its `demographics`
#' columns, or NULL without one.
#' @export
demographics_source <- function(specs = sources()) {
  Find(function(s) !is.null(s$demographics), specs)
}

#' The source whose raw stage fills the officer table's `fill_demographics`
#' columns where the source of the demographics gives none, or NULL without
#' one.
#' @export
fill_demographics_source <- function(specs = sources()) {
  Find(function(s) !is.null(s$fill_demographics), specs)
}

#' The date that rules out later hires in the UID join of source `s`, as
#' `uid$join()` takes it: NULL, the column of `appointed_by`, or for a date of
#' another source, a list of the `path` of that source's last stage under
#' `root`, its date `column` and `by`.
#' @export
appointed_by_of <- function(s, specs = sources(), root = ".") {
  dating <- s$appointed_by
  if (!is.list(dating)) return(dating)
  other <- Find(function(o) identical(o$name, dating$source), specs)
  written <- stages(other)
  list(path = file.path(root, stage_path(other, written[[length(written)]])), column = dating$column,
       by = dating$by)
}

# Whether another table stands in for a source's final table: the badge
# history for the badge roster source and the officer table for the source of
# the demographics. Such a source writes all its stages under db/stages/.
stood_in <- function(s) badge_roster(s) || !is.null(s$demographics)

#' Path of the tied candidates: for each officer-time pair of the event
#' sources whose best-ranked shifts are two or more distinct AIDs, one row per
#' candidate AID (`aid$ties()`).
#' @export
tie_path <- function() "db/tie.parquet"

#' Leading sort key of the tied candidates.
#' @export
tie_order <- function() c("uid", "dt", "aid")

#' Unique key of the tied candidates.
#' @export
tie_unique <- function() c("uid", "dt", "aid")

#' Path of the officer crosswalk: one row per anonymized member ID of the
#' sources that declare `members`, with the `uid` that `proc/member.R` gives
#' it, without names.
#' @export
member_path <- function() "db/stop_member.parquet"

#' Leading sort key of the officer crosswalk.
#' @export
member_order <- function() "member_id"

#' Unique key of the officer crosswalk.
#' @export
member_unique <- function() "member_id"

#' Path of the officer crosswalk with names: one row per member ID and alias
#' of its `uid` in the officer lookup, or one row without names for a member
#' ID without a `uid`. It is private.
#' @export
member_names_path <- function() "private/stop_member.parquet"

#' Leading sort key of `private/stop_member.parquet`.
#' @export
member_names_order <- function() c("member_id", officer$key())

#' Unique key of `private/stop_member.parquet`, with nulls comparing equal.
#' @export
member_names_unique <- function() c("member_id", officer$key())

#' Path of the officer table, one row per issued officer `uid`, without
#' names, which `proc/officer_table.R` builds from the officer lookup and the
#' source of the demographics. Every `uid` under db/ is in it.
#' @export
officer_table_path <- function() "db/officer.parquet"

#' Leading sort key of the officer table.
#' @export
officer_table_order <- function() "uid"

#' Unique key of the officer table.
#' @export
officer_table_unique <- function() "uid"

#' Path of the officer lookup, one row per officer alias, with names. It is
#' private.
#' @export
officer_path <- function() "private/officer.parquet"

#' Path of the reviewed UID registry, which the officer lookup reads when it
#' exists. It is private.
#' @export
registry_path <- function() "private/officer-uid-registry.csv"

#' Leading sort key of `private/officer.parquet`, one row per officer alias.
#' @export
officer_order <- function() officer$key()

#' Unique key of `private/officer.parquet`, with nulls comparing equal.
#' @export
officer_unique <- function() officer$key()

#' Labels that the `sources` of `private/officer.parquet` give an alias in no
#' source's raw stage, in place of source names (see `officer$generate_key()`).
#' @export
officer_labels <- function() officer$labels()

#' Final (canonical) output path — flat, regardless of stage count.
#' @export
final_path <- function(name) paste0("db/", name, ".parquet")

#' Stages a source writes, in build order: "raw", then "keyed" for a source
#' with a UID join, then "event" or "shift" where declared.
#' @export
stages <- function(s) {
  c("raw", if (s$key != "none") "keyed", if (s$event) "event", if (s$shift) "shift")
}

#' Output path of a source at one of its `stages()`. Its last stage writes
#' its final table at `final_path()`, so the canonical output is at the same
#' flat path however many stages the source has. The badge roster source has
#' no final table: the badge history stands in for it. Nor has the source of
#' the demographics, for which the officer table stands in. Every other stage
#' writes db/stages/<stage>/<name>.parquet.
#' @export
stage_path <- function(s, stage) {
  written <- stages(s)
  if (length(stage) != 1L || !stage %in% written) {
    stop("unknown stage of source ", s$name, ": ", paste(stage, collapse = ", "))
  }
  if (identical(stage, written[[length(written)]]) && !stood_in(s)) final_path(s$name)
  else paste0("db/stages/", stage, "/", s$name, ".parquet")
}

#' Leading sort key of a source's output at one stage. The final table
#' uses `order`. An intermediate stage uses its `stages` entry if declared.
#' @export
sort_key <- function(s, stage) {
  final <- identical(stage_path(s, stage), final_path(s$name))
  if (final || is.null(s$stages[[stage]])) s$order else s$stages[[stage]]
}

#' Whether a source's unique key holds only among the rows with a non-null
#' `uid`: a key that contains `uid`. The keys of the badge history, the tied
#' candidates, the officer table and the officer lookup hold on every row.
#' @export
resolved_key <- function(key) "uid" %in% key

#' Unique key of a source at one stage, or NULL. The key holds in the stages
#' that keep the source's rows, not in a shift stage, which has one row per
#' non-null `aid`. A key with `uid` holds among the rows with a non-null
#' `uid`, so it applies from the keyed stage on.
#' @export
unique_key <- function(s, stage) {
  if (identical(stage, "shift") || (identical(stage, "raw") && resolved_key(s$unique))) NULL
  else s$unique
}

#' One entry per output file: each of the `stages()` of each source, in the
#' order of `specs`, then the badge history when a source is the badge roster,
#' the tied candidates when a source is an event source, the officer crosswalk
#' and its private copy with names when a source declares `members`, the
#' officer table and the officer lookup. Each entry has
#'   path     the file, relative to the project root.
#'   table    the source's name, or "badge", "tie", "stop_member" (the
#'            officer crosswalk, db/stop_member.parquet), "stop_member_names"
#'            (private/stop_member.parquet), "officer_table" (the officer
#'            table, db/officer.parquet) or "officer" (the officer lookup,
#'            private/officer.parquet).
#'   stage    the source's stage, or "badge", "tie", "member",
#'            "member_names", "officer_table" or "officer".
#'   id       the source's `id`, "member_id" for the officer crosswalk, or
#'            NULL. A shift stage has none.
#'   unique   the unique key (`unique_key()`), or NULL.
#'   resolved whether the unique key holds only among the rows with a
#'            non-null `uid`: a source's key with `uid` (`resolved_key()`).
#'            The keys of the badge history, the tied candidates, the
#'            officer crosswalk, the officer table and the officer lookup
#'            hold on every row.
#'   order    the leading sort key (`sort_key()`).
#' `proc/integrity.R` checks these files, `_targets.R` lists their targets,
#' and `tests/verify-builds.py` compares them.
#' @export
files <- function(specs = sources()) {
  entry <- function(path, table, stage, id, unique, order, resolved = FALSE) {
    list(path = path, table = table, stage = stage, id = id, unique = unique, resolved = resolved,
         order = order)
  }
  staged <- unlist(lapply(specs, function(s) {
    lapply(stages(s), function(stage) {
      key <- unique_key(s, stage)
      entry(stage_path(s, stage), s$name, stage, if (stage != "shift") s$id, key, sort_key(s, stage),
            length(key) > 0L && resolved_key(key))
    })
  }), recursive = FALSE)
  c(
    staged,
    if (any(vapply(specs, badge_roster, logical(1)))) {
      list(entry(badge_path(), "badge", "badge", NULL, badge_unique(), badge_order()))
    },
    if (length(event_sources(specs))) {
      list(entry(tie_path(), "tie", "tie", NULL, tie_unique(), tie_order()))
    },
    if (length(member_sources(specs))) {
      list(entry(member_path(), "stop_member", "member", "member_id", member_unique(), member_order()),
           entry(member_names_path(), "stop_member_names", "member_names", "member_id", member_names_unique(),
                 member_names_order()))
    },
    list(entry(officer_table_path(), "officer_table", "officer_table", NULL, officer_table_unique(),
               officer_table_order()),
         entry(officer_path(), "officer", "officer", NULL, officer_unique(), officer_order()))
  )
}

#' Look up a single source spec by name. Errors if unknown.
#' @export
get <- function(name) {
  for (s in sources()) if (identical(s$name, name)) return(s)
  stop("unknown source: ", name)
}
