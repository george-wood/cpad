"""Compare two CPAD builds.

  python tests/verify-builds.py BUILD1 BUILD2
      Exact multiset comparison and integrity summaries. Stops at the first
      difference.

  python tests/verify-builds.py diff OLD NEW [options]
      Release diff: what changed from OLD to NEW, in counts only, and whether
      the stated expectations hold. Exit status 0 when they hold, 1 when one
      fails, 2 when the builds cannot be compared.

Sources, stage paths, identifiers and unique keys come from proc/spec.R of
this checkout, which the script reads through Rscript.
"""
import argparse
import filecmp
import os
import re
import subprocess
import sys
import time
import traceback
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple

import duckdb

repo = Path(__file__).resolve().parents[1]
officer_path = "private/officer.parquet"
linkage_cols = ("uid", "uid_status", "uid_reason", "aid", "aid_match_status",
                "aid_candidate_count", "strict")
keyed_assignment = Path("db/stages/keyed/assignment.parquet")


# ---------------------------------------------------------------------------
# The pipeline's source specification, read from proc/spec.R.
# ---------------------------------------------------------------------------

class SpecError(Exception):
    pass


class FileSpec(NamedTuple):
    path: str        # relative to the build root
    source: str      # source name, "badge", "tie" or "officer"
    stage: str       # raw, keyed, event, shift, badge, tie or officer
    id: tuple        # identifier column, if declared for this stage
    unique: tuple    # unique key, if declared for this stage
    order: tuple     # leading sort key of this file
    among: str       # "uid" when the unique key holds among the rows with a uid


class Spec(NamedTuple):
    sources: tuple
    files: dict      # path -> FileSpec

    def final(self, source):
        """The source's last stage: db/<name>.parquet, except for the badge
        roster source, whose stages stay under db/stages/, and the badge
        history."""
        return [f.path for f in self.files.values() if f.source == source][-1]

    def stage(self, source, stage):
        return next(f.path for f in self.files.values() if (f.source, f.stage) == (source, stage))

    def event_sources(self):
        return tuple(f.source for f in self.files.values() if f.stage == "event")

    def officer_unique(self):
        return self.files[officer_path].unique


# One tab-separated line per output file: path, source, stage, identifier,
# unique key, sort key and whether the key holds among the rows with a uid,
# as proc/integrity.R applies them. Identifier and unique key hold in the
# stages that keep the source's rows, not in a shift stage, which has one row
# per non-null `aid`, and a key with `uid` from the keyed stage on. The badge
# history, when a source declares the badge roster, is the table "badge", and
# the tied candidates, when a source is an event source, the table "tie".
spec_r = r"""
options(box.path = getwd())
box::use(proc/spec)
line <- function(...) writeLines(paste(c("cpad-spec", ...), collapse = "\t"))
joined <- function(x) paste(x, collapse = ",")
for (s in spec$sources()) for (stage in spec$stages(s)) {
  key <- spec$unique_key(s, stage)
  line(spec$stage_path(s, stage), s$name, stage, joined(if (stage != "shift") s$id),
       joined(key), joined(spec$sort_key(s, stage)),
       if (length(key) && spec$resolved_key(key)) "uid" else "")
}
if (any(vapply(spec$sources(), spec$badge_roster, logical(1)))) {
  line(spec$badge_path(), "badge", "badge", "", joined(spec$badge_unique()),
       joined(spec$badge_order()), "")
}
if (any(vapply(spec$sources(), function(s) isTRUE(s$event), logical(1)))) {
  line(spec$tie_path(), "tie", "tie", "", joined(spec$tie_unique()), joined(spec$tie_order()), "")
}
line("private/officer.parquet", "officer", "officer", "", joined(spec$officer_unique()),
     joined(spec$officer_order()), "")
"""


def read_spec(root=repo):
    try:
        result = subprocess.run(["Rscript", "-e", spec_r], cwd=root, capture_output=True,
                                text=True, timeout=300)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise SpecError(f"cannot run Rscript to read proc/spec.R: {error}") from None
    rows = [line.split("\t")[1:] for line in result.stdout.splitlines()
            if line.startswith("cpad-spec\t")]
    if result.returncode != 0 or not rows:
        tail = "\n".join(result.stderr.strip().splitlines()[-5:])
        raise SpecError(f"cannot read proc/spec.R through Rscript in {root}:\n{tail}")
    files, sources = {}, []
    for path, source, stage, ident_, unique, order, among in rows:
        split = lambda text: tuple(x for x in text.split(",") if x)
        files[path] = FileSpec(path, source, stage, split(ident_), split(unique), split(order), among)
        if source != "officer" and source not in sources:
            sources.append(source)
    return Spec(tuple(sources), files)


# ---------------------------------------------------------------------------
# SQL helpers.
# ---------------------------------------------------------------------------

def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def ident(name):
    return '"' + str(name).replace('"', '""') + '"'


def parquet(path):
    return f"read_parquet({literal(path)})"


def query(db, sql):
    return db.execute(sql).fetchall()


def val(db, sql):
    return query(db, sql)[0][0]


def columns(db, path):
    return query(db, f"DESCRIBE SELECT * FROM {parquet(path)}")


def schema(db, path):
    return query(db, f"SELECT * EXCLUDE(file_name) FROM parquet_schema({literal(path)})")


# ---------------------------------------------------------------------------
# Exact comparison (the default mode).
# ---------------------------------------------------------------------------

def multiset_differences(db, left, right, cols):
    # Signed multiplicities cancel only for exactly equal complete tuples.
    # SQL grouping treats matching nulls as equal and includes nested values.
    identifiers = ", ".join(ident(c) for c in cols)
    return val(db, f"""
        SELECT count(*) FROM (
            SELECT {identifiers}
            FROM (
                SELECT {identifiers}, 1 AS audit_delta FROM {parquet(left)}
                UNION ALL
                SELECT {identifiers}, -1 AS audit_delta FROM {parquet(right)}
            )
            GROUP BY ALL
            HAVING sum(audit_delta) <> 0
        )
    """)


def assignment_differences(db, left, right):
    # Compares keyed assignment stages. The independently checked non-null
    # unique row ID makes this a 1:1 comparison. DuckDB's struct comparison
    # is null-safe, including lists.
    return val(db, f"""
        SELECT count(*) FROM {parquet(left)} AS l
        FULL OUTER JOIN {parquet(right)} AS r USING (assignment_row_id)
        WHERE l IS DISTINCT FROM r
    """)


def check_and_summarize(db, root, spec):
    assignment = parquet(root / "db/assignment.parquet")
    keyed = parquet(root / keyed_assignment)
    officer = parquet(root / officer_path)
    staged = parquet(root / "db/stages/raw/assignment.parquet")
    n, unique_rows, occurrences, distinct_aid, unresolved, multi, badges = query(db, f"""
        SELECT count(*), count(DISTINCT assignment_row_id),
               sum(len(assignment_source_rows)), count(DISTINCT aid),
               count(*) FILTER (WHERE aid IS NULL),
               count(DISTINCT aid) FILTER (WHERE aid_variant_count > 1),
               count(DISTINCT aid) FILTER (WHERE aid_badge_ambiguous)
        FROM {keyed}
    """)[0]
    assert n == unique_rows, f"{root.name}: duplicate or null assignment row IDs"
    assert distinct_aid + unresolved == val(db, f"SELECT count(*) FROM {assignment}"), \
        f"{root.name}: final assignment is not one row per AID plus unresolved rows"
    assert (n, occurrences) == query(db, f"""
        SELECT count(*), sum(len(assignment_source_rows)) FROM {staged}
    """)[0], f"{root.name}: assignment rows or source occurrences were lost"
    assert 0 == val(db, f"""
        SELECT count(*) FROM {staged} AS raw
        FULL OUTER JOIN {keyed} AS keyed USING (assignment_row_id)
        WHERE raw.assignment_row_id IS NULL OR keyed.assignment_row_id IS NULL
           OR list_transform(raw.assignment_source_rows, lambda ref : struct_pack(
                  source_file := ref.source_file, source_row := ref.source_row
              )) IS DISTINCT FROM keyed.assignment_source_rows
    """), f"{root.name}: assignment source references differ from the raw stage"
    print(f"{root.name}: assignment_rows={n} source_occurrences={occurrences} "
          f"distinct_aids={distinct_aid} "
          f"rows_without_aid={unresolved} multi_variant_aids={multi} "
          f"badge_ambiguous_aids={badges}", flush=True)

    aliases, people, unresolved_aliases = query(db, f"""
        SELECT count(*), count(DISTINCT uid), count(*) FILTER (WHERE uid IS NULL)
        FROM {officer}
    """)[0]
    assert aliases == val(db, f"SELECT count(*) FROM (SELECT DISTINCT "
                          f"{', '.join(map(ident, spec.officer_unique()))} FROM {officer})")
    assert 0 == val(db, f"""
        SELECT count(*) FROM {officer}
        WHERE uid_status IS NULL OR (uid_status = 'resolved') <> (uid IS NOT NULL)
    """)
    print(f"{root.name}: officer_aliases={aliases} distinct_uids={people} "
          f"unresolved_aliases={unresolved_aliases}", flush=True)
    events = spec.event_sources()
    linked = " UNION ALL ".join(
        f"SELECT uid, aid, dt, strict FROM {parquet(root / spec.final(name))} "
        "WHERE aid IS NOT NULL" for name in events
    )
    assert 0 == val(db, f"""
        SELECT count(*) FROM ({linked}) AS event
        ANTI JOIN (
            SELECT uid, aid, dt_start, dt_end
            FROM {assignment}
            WHERE aid IS NOT NULL AND present_for_duty IS NOT NULL AND dt_start < dt_end
        ) AS shift
        ON event.uid = shift.uid AND event.aid = shift.aid
        AND event.dt BETWEEN shift.dt_start - INTERVAL 1 HOUR
                         AND shift.dt_end + INTERVAL 3 HOUR
        AND event.strict IS NOT DISTINCT FROM (event.dt <= shift.dt_end + INTERVAL 1 HOUR)
    """), f"{root.name}: orphan event AID or inconsistent shift window"

    for name in spec.sources:
        source_path = root / spec.final(name)
        source = parquet(source_path)
        cols = [col[0] for col in columns(db, source_path)]
        if "uid" in cols:
            assert 0 == val(db, f"""
                SELECT count(*) FROM {source} AS events
                ANTI JOIN (SELECT DISTINCT uid FROM {officer}) AS officers USING (uid)
                WHERE events.uid IS NOT NULL
            """), name
        if name not in events:
            continue
        assert 0 == val(db, f"""
            SELECT count(*) FROM {source}
            WHERE aid_match_status IS NULL OR aid_candidate_count IS NULL
                OR (aid IS NULL) <> (strict IS NULL)
                OR (aid IS NOT NULL) <> (aid_candidate_count = 1)
                OR (aid_candidate_count > 1) <> (aid_match_status = 'ambiguous_assignment')
                OR (aid_match_status = 'matched_strict') <> coalesce(strict, false)
                OR (aid_match_status = 'matched_loose') <> coalesce(NOT strict, false)
        """), name
        # The event stage keeps the keyed rows. The keyed stage can have fewer
        # rows than the raw stage because it drops exact repeats.
        keyed_path = root / spec.stage(name, "keyed")
        assert val(db, f"SELECT count(*) FROM {source}") == val(db, f"SELECT count(*) FROM {parquet(keyed_path)}")
        statuses = query(db, f"SELECT aid_match_status, count(*) FROM {source} GROUP BY 1 ORDER BY 1")
        print(f"{root.name}: {name} " + " ".join(f"{status}={n}" for status, n in statuses), flush=True)


def verify(db, first, second, spec):
    for root in (first, second):
        finals = (Path(spec.final(source)) for source in spec.sources)
        expected = {path.name for path in finals if path.parent == Path("db")}
        actual = {path.name for path in (root / "db").glob("*.parquet")}
        assert expected == actual, f"{root.name}: wrong final Parquet inventory"
        check_and_summarize(db, root, spec)

    events = spec.event_sources()
    for name in (*spec.sources, "officer"):
        rel = Path(officer_path) if name == "officer" else Path(spec.final(name))
        left, right = first / rel, second / rel
        assert schema(db, left) == schema(db, right), f"{name}: schema mismatch"

        names = [c[0] for c in columns(db, left)]
        differences = multiset_differences(db, left, right, names)
        print(f"{name}: full row differences={differences}", flush=True)
        assert differences == 0, name
        if name == "assignment":
            differences = assignment_differences(db, first / keyed_assignment,
                                                 second / keyed_assignment)
            print(f"{name}: keyed row differences={differences}", flush=True)
            assert differences == 0, name

        if name in events or name == "officer":
            # Event tables: the leading sort key (time, identifier and role)
            # with the linkage columns. Officer lookup: the alias key with
            # the UID columns.
            keys = (*spec.files[spec.final(name)].order, *linkage_cols) if name in events else (
                *spec.officer_unique(), "uid", "uid_status", "uid_reason"
            )
            differences = multiset_differences(db, left, right, keys)
            print(f"{name}: key/linkage multiset differences={differences}", flush=True)
            assert differences == 0, name

    assert (first / "diagnostics.md").read_bytes() == (second / "diagnostics.md").read_bytes()
    print(f"Verified all {len(spec.sources)} final tables, officer aliases, event links, "
          "and diagnostics.")


# ---------------------------------------------------------------------------
# Release diff.
#
# Everything printed is a count, a file or column name, a column type, or a
# `uid_status`, `uid_reason` or `aid_match_status` value that looks like a
# status label. Row values never reach the output.
# ---------------------------------------------------------------------------

label_pattern = re.compile(r"[a-z][a-z0-9_]{0,63}")
absent = "(absent)"
delta, mult = "_cpad_delta", "_cpad_n"


def label(value):
    """A status or reason value as printed: snake_case labels only."""
    if value is None:
        return "(null)"
    if isinstance(value, str) and label_pattern.fullmatch(value):
        return value
    return "(other value)"


def count(n):
    return "—" if n is None else f"{n:,}"


def plural(n, word):
    return f"{count(n)} {word}{'' if n == 1 else 's'}"


def redact(text):
    """An error message without quoted text, which can hold row values."""
    text = re.sub(r"'(?:[^']|'')*'", "'…'", str(text))
    text = re.sub(r'"(?:[^"]|"")*"', '"…"', text)
    return (text.splitlines() or [""])[0]


started = time.monotonic()


def progress(message):
    print(f"[diff {time.monotonic() - started:6.1f}s] {message}", file=sys.stderr, flush=True)


class Rename(NamedTuple):
    table: str       # None for every table
    old: str
    new: str


def parse_rename(text):
    match = re.fullmatch(r"(?:([^:=]+):)?([^:=]+)=([^:=]+)", text)
    if not match:
        raise argparse.ArgumentTypeError("expected [TABLE:]OLD_COLUMN=NEW_COLUMN")
    return Rename(*match.groups())


def inventory(root):
    files = sorted(path.relative_to(root).as_posix() for path in (root / "db").rglob("*.parquet"))
    if (root / officer_path).is_file():
        files.append(officer_path)
    return files


def table_name(rel, spec):
    entry = spec.files.get(rel)
    return entry.source if entry else Path(rel).stem


def same_bytes(left, right):
    if os.path.samefile(left, right):
        return True
    return filecmp.cmp(left, right, shallow=False)


class FileDiff:
    """One Parquet file in the two builds, and every count reported for it."""

    def __init__(self, rel, table, entry):
        self.rel, self.table, self.entry = rel, table, entry
        self.in_old = self.in_new = False
        self.bytes_equal = None
        self.rows_old = self.rows_new = None
        self.added, self.removed, self.retyped, self.renamed = [], [], [], []
        self.reordered = False
        self.compared, self.old_expr, self.old_name = [], {}, {}
        self.n_columns = 0
        self.only_old = self.only_new = 0
        self.notes = []
        self.key = self.identifier = self.linkage = None

    @property
    def both(self):
        return self.in_old and self.in_new

    @property
    def schema_equal(self):
        return not (self.added or self.removed or self.retyped or self.reordered)

    @property
    def content_equal(self):
        if not self.both:
            return False
        if self.bytes_equal:
            return True
        return self.schema_equal and self.only_old == 0 and self.only_new == 0

    def why(self):
        if not self.in_old:
            return "only in NEW"
        if not self.in_new:
            return "only in OLD"
        reasons = []
        if not self.schema_equal:
            reasons.append("columns differ")
        if self.only_old or self.only_new:
            reasons.append("rows differ")
        return " and ".join(reasons)


class ReleaseDiff:
    def __init__(self, db, old, new, spec, renames):
        self.db, self.old, self.new, self.spec, self.renames = db, old, new, spec, renames
        self.used_renames = set()
        self.files = []
        self.officer = None

    # -- files -------------------------------------------------------------

    def run(self):
        old_files, new_files = inventory(self.old), inventory(self.new)
        for rel in sorted(set(old_files) | set(new_files), key=lambda r: (r == officer_path, r)):
            f = FileDiff(rel, table_name(rel, self.spec), self.spec.files.get(rel))
            f.in_old, f.in_new = rel in old_files, rel in new_files
            progress(rel)
            self.compare_file(f)
            self.files.append(f)
        self.officer = self.compare_officers()
        return self

    def rename_map(self, table):
        out = {}
        for i, r in enumerate(self.renames):
            if r.table in (None, table):
                out[r.old] = (r.new, i)
        return out

    def compare_file(self, f):
        db, rel = self.db, f.rel
        old_path, new_path = self.old / rel, self.new / rel
        old_cols = columns(db, old_path) if f.in_old else []
        new_cols = columns(db, new_path) if f.in_new else []
        if f.in_old:
            f.rows_old = val(db, f"SELECT count(*) FROM {parquet(old_path)}")
        if f.in_new:
            f.rows_new = val(db, f"SELECT count(*) FROM {parquet(new_path)}")
        if not f.both:
            return
        f.bytes_equal = same_bytes(old_path, new_path)
        if f.bytes_equal:
            f.compared = [name for name, *_ in new_cols]
            f.n_columns = len(f.compared)
            return

        renames = self.rename_map(f.table)
        old_types, old_order = {}, []
        for name, dtype, *_ in old_cols:
            target = name
            if name in renames:
                target, index = renames[name]
                self.used_renames.add(index)
                f.renamed.append((name, target))
            if target in old_types:
                raise ValueError(f"{rel}: renaming leaves two OLD columns named {target}")
            old_types[target] = dtype
            old_order.append(target)
            f.old_name[target] = name
            f.old_expr[target] = ident(name) if name == target else f"{ident(name)} AS {ident(target)}"
        new_types = {name: dtype for name, dtype, *_ in new_cols}
        new_order = [name for name, *_ in new_cols]
        f.added = [n for n in new_order if n not in old_types]
        f.removed = [n for n in old_order if n not in new_types]
        f.retyped = [(n, old_types[n], new_types[n]) for n in new_order
                     if n in old_types and old_types[n] != new_types[n]]
        shared = [n for n in new_order if n in old_types]
        f.reordered = shared != [n for n in old_order if n in new_types]
        f.compared = [n for n in shared if old_types[n] == new_types[n]]
        f.n_columns = len(set(old_order) | set(new_order))
        if not f.compared:
            f.notes.append("no column with the same name and type in both builds")
            return
        if {delta, mult} & set(f.compared):
            raise ValueError(f"{rel}: a column name collides with the comparison columns")

        progress(f"{rel}: comparing rows on {len(f.compared)} columns")
        names = ", ".join(map(ident, f.compared))
        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE diff AS
            SELECT {names}, sum({delta})::BIGINT AS {mult}
            FROM (
                SELECT {', '.join(f.old_expr[n] for n in f.compared)}, 1::TINYINT AS {delta}
                FROM {parquet(old_path)}
                UNION ALL
                SELECT {names}, -1::TINYINT AS {delta} FROM {parquet(new_path)}
            )
            GROUP BY ALL
            HAVING sum({delta}) <> 0
        """)
        f.only_old, f.only_new = query(db, f"""
            SELECT coalesce(sum({mult}) FILTER (WHERE {mult} > 0), 0),
                   coalesce(-sum({mult}) FILTER (WHERE {mult} < 0), 0)
            FROM diff
        """)[0]
        if f.only_old or f.only_new:
            self.compare_keys(f)
            if f.entry is not None and f.entry.stage == "event":
                f.linkage = self.compare_linkage(f)
        db.execute("DROP TABLE diff")

    # -- rows by key -------------------------------------------------------

    def compare_keys(self, f):
        """Pairs differing rows by the declared unique key, or else counts
        the declared identifiers that the differing rows carry. Rows outside
        the key (a null aid in a shift stage, a null uid for a key that holds
        among the rows with a uid) are counted, not paired."""
        entry, db = f.entry, self.db
        if entry is None:
            return
        if entry.stage == "shift":
            key, origin = ("aid",), "one row per non-null aid (shift stage)"
        elif entry.unique:
            key, origin = entry.unique, "unique key in proc/spec.R"
            if entry.among:
                origin += f", among the rows with a non-null {entry.among}"
        else:
            key = origin = None
        if key is None:
            if entry.id:
                self.compare_identifiers(f, entry.id[0])
            return
        missing = [k for k in key if k not in f.compared]
        if missing:
            f.notes.append(f"key column {', '.join(missing)} is missing or retyped in one build; "
                           "rows are not paired by key")
            return

        on = lambda a, b: " AND ".join(f"{a}.{ident(k)} IS NOT DISTINCT FROM {b}.{ident(k)}"
                                       for k in key)
        keys = ", ".join(map(ident, key))
        if entry.stage == "shift":
            unkeyed = " OR ".join(f"{ident(k)} IS NULL" for k in key)
        elif entry.among:
            unkeyed = f"{ident(entry.among)} IS NULL"
        else:
            unkeyed = "false"
        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE diffkeys AS
            SELECT {keys},
                   coalesce(sum({mult}) FILTER (WHERE {mult} > 0), 0) AS o,
                   coalesce(-sum({mult}) FILTER (WHERE {mult} < 0), 0) AS w
            FROM diff WHERE NOT ({unkeyed}) GROUP BY ALL
        """)
        k = dict(zip(
            ("pairs", "multi", "multi_old", "multi_new", "gone", "gone_rows", "new", "new_rows"),
            query(db, """
                SELECT count(*) FILTER (WHERE o = 1 AND w = 1),
                       count(*) FILTER (WHERE o > 0 AND w > 0 AND NOT (o = 1 AND w = 1)),
                       coalesce(sum(o) FILTER (WHERE o > 0 AND w > 0 AND NOT (o = 1 AND w = 1)), 0),
                       coalesce(sum(w) FILTER (WHERE o > 0 AND w > 0 AND NOT (o = 1 AND w = 1)), 0),
                       count(*) FILTER (WHERE w = 0), coalesce(sum(o) FILTER (WHERE w = 0), 0),
                       count(*) FILTER (WHERE o = 0), coalesce(sum(w) FILTER (WHERE o = 0), 0)
                FROM diffkeys
            """)[0]))
        k["key"], k["origin"] = key, origin
        k["unkeyed_old"], k["unkeyed_new"] = (0, 0) if unkeyed == "false" else query(db, f"""
            SELECT coalesce(sum({mult}) FILTER (WHERE {mult} > 0), 0),
                   coalesce(-sum({mult}) FILTER (WHERE {mult} < 0), 0)
            FROM diff WHERE {unkeyed}
        """)[0]

        # Which columns changed: one-to-one keys compare the two rows; keys
        # with several rows on a side compare each column's set of values.
        content = [c for c in f.compared if c not in key]
        changed = dict.fromkeys(content, 0)
        identity = {c: [0, 0, 0] for c in ("uid", "aid") if c in content}
        if content and k["pairs"]:
            exprs = [f"count(*) FILTER (WHERE o.{ident(c)} IS DISTINCT FROM w.{ident(c)})" for c in content]
            for c in identity:
                o, w = f"o.{ident(c)}", f"w.{ident(c)}"
                exprs += [f"count(*) FILTER (WHERE {o} IS NULL AND {w} IS NOT NULL)",
                          f"count(*) FILTER (WHERE {o} IS NOT NULL AND {w} IS NULL)",
                          f"count(*) FILTER (WHERE {o} <> {w})"]
            result = query(db, f"""
                WITH k AS (SELECT {keys} FROM diffkeys WHERE o = 1 AND w = 1),
                     r AS (SELECT d.* FROM diff AS d SEMI JOIN k ON {on('d', 'k')}),
                     o AS (SELECT * FROM r WHERE {mult} > 0),
                     w AS (SELECT * FROM r WHERE {mult} < 0)
                SELECT {', '.join(exprs)} FROM o JOIN w ON {on('o', 'w')}
            """)[0]
            for i, c in enumerate(content):
                changed[c] += result[i]
            for j, c in enumerate(identity):
                identity[c] = list(result[len(content) + 3 * j:len(content) + 3 * j + 3])
        if content and k["multi"]:
            sets = ", ".join(f"array_agg(DISTINCT {ident(c)} ORDER BY {ident(c)} NULLS LAST) "
                             f"AS {ident(c)}" for c in content)
            result = query(db, f"""
                WITH k AS (SELECT {keys} FROM diffkeys
                           WHERE o > 0 AND w > 0 AND NOT (o = 1 AND w = 1)),
                     r AS (SELECT d.* FROM diff AS d SEMI JOIN k ON {on('d', 'k')}),
                     g AS (SELECT {keys}, {mult} > 0 AS _cpad_old, {sets} FROM r GROUP BY ALL)
                SELECT {', '.join(f'count(*) FILTER (WHERE o.{ident(c)} IS DISTINCT FROM w.{ident(c)})'
                                  for c in content)}
                FROM g AS o JOIN g AS w ON {on('o', 'w')} AND o._cpad_old AND NOT w._cpad_old
            """)[0]
            for i, c in enumerate(content):
                changed[c] += result[i]
        k["changed"] = {c: n for c, n in changed.items() if n}
        k["identity"] = identity
        f.key = k
        db.execute("DROP TABLE diffkeys")

    def compare_identifiers(self, f, column):
        if column not in f.compared:
            f.notes.append(f"identifier {column} is missing or retyped in one build")
            return
        db, c = self.db, ident(column)
        touched = val(db, f"SELECT count(DISTINCT {c}) FROM diff")
        gone = val(db, f"""
            SELECT count(*) FROM (SELECT DISTINCT {c} FROM diff WHERE {mult} > 0) AS d
            ANTI JOIN (SELECT DISTINCT {c} FROM {parquet(self.new / f.rel)}) AS n
            ON d.{c} IS NOT DISTINCT FROM n.{c}
        """)
        new = val(db, f"""
            SELECT count(*) FROM (SELECT DISTINCT {c} FROM diff WHERE {mult} < 0) AS d
            ANTI JOIN (SELECT DISTINCT {f.old_expr[column]} FROM {parquet(self.old / f.rel)}) AS o
            ON d.{c} IS NOT DISTINCT FROM o.{c}
        """)
        f.identifier = {"column": column, "touched": touched, "gone": gone, "new": new}

    # -- event linkage -----------------------------------------------------

    def compare_linkage(self, f):
        """Pairs the differing rows of an event table by every column other
        than the linkage columns. Rows that share all of those columns are
        paired in order of their linkage values, after identical rows have
        cancelled."""
        db = self.db
        link = [c for c in linkage_cols if c in f.compared]
        content = [c for c in f.compared if c not in linkage_cols]
        if not content or not link:
            f.notes.append("linkage not compared: no linkage or no other columns in both builds")
            return None
        has = lambda c: c in link
        order = ", ".join(f"{ident(c)} NULLS LAST" for c in link)
        pick = lambda side, c: f"{side}.{ident(c)}" if has(c) else "NULL"
        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE linked AS
            WITH e AS (
                SELECT struct_pack({', '.join(f'{ident(c)} := {ident(c)}' for c in content)}) AS _cpad_c,
                       {', '.join(map(ident, link))}, {mult} > 0 AS _cpad_old,
                       unnest(range(abs({mult}))) AS _cpad_copy
                FROM diff
            ),
            o AS (SELECT *, row_number() OVER (PARTITION BY _cpad_c ORDER BY {order}) AS _cpad_rn,
                         count(*) OVER (PARTITION BY _cpad_c) AS _cpad_k FROM e WHERE _cpad_old),
            w AS (SELECT *, row_number() OVER (PARTITION BY _cpad_c ORDER BY {order}) AS _cpad_rn,
                         count(*) OVER (PARTITION BY _cpad_c) AS _cpad_k FROM e WHERE NOT _cpad_old)
            SELECT o._cpad_rn IS NOT NULL AS in_old, w._cpad_rn IS NOT NULL AS in_new,
                   coalesce(o._cpad_k, 0) > 1 OR coalesce(w._cpad_k, 0) > 1 AS ambiguous,
                   {pick('o', 'uid')} AS o_uid, {pick('w', 'uid')} AS w_uid,
                   {pick('o', 'aid')} AS o_aid, {pick('w', 'aid')} AS w_aid,
                   {pick('o', 'aid_match_status')} AS o_status,
                   {pick('w', 'aid_match_status')} AS w_status
            FROM o FULL JOIN w ON o._cpad_c IS NOT DISTINCT FROM w._cpad_c AND o._cpad_rn = w._cpad_rn
        """)
        names = ("paired", "ambiguous", "unpaired_old", "unpaired_new",
                 "uid_gained", "uid_lost", "uid_replaced", "aid_gained", "aid_lost", "aid_replaced")
        out = dict(zip(names, query(db, """
            SELECT count(*) FILTER (WHERE in_old AND in_new),
                   count(*) FILTER (WHERE in_old AND in_new AND ambiguous),
                   count(*) FILTER (WHERE NOT in_new), count(*) FILTER (WHERE NOT in_old),
                   count(*) FILTER (WHERE in_old AND in_new AND o_uid IS NULL AND w_uid IS NOT NULL),
                   count(*) FILTER (WHERE in_old AND in_new AND o_uid IS NOT NULL AND w_uid IS NULL),
                   count(*) FILTER (WHERE in_old AND in_new AND o_uid <> w_uid),
                   count(*) FILTER (WHERE in_old AND in_new AND o_aid IS NULL AND w_aid IS NOT NULL),
                   count(*) FILTER (WHERE in_old AND in_new AND o_aid IS NOT NULL AND w_aid IS NULL),
                   count(*) FILTER (WHERE in_old AND in_new AND o_aid <> w_aid)
            FROM linked
        """)[0]))
        out["has"] = {c: has(c) for c in ("uid", "aid", "aid_match_status")}
        out["unchanged"] = f.rows_old - f.only_old
        if has("aid_match_status"):
            transitions = {}

            def add(old, new, n):
                pair = (old, new)
                transitions[pair] = transitions.get(pair, 0) + n

            # Rows identical in both builds keep their status.
            totals = query(db, f"""
                SELECT {ident(f.old_name['aid_match_status'])}, count(*)
                FROM {parquet(self.old / f.rel)} GROUP BY 1
            """)
            changed = dict(query(db, f"""
                SELECT aid_match_status, sum({mult}) FROM diff WHERE {mult} > 0 GROUP BY 1
            """))
            for status, n in totals:
                kept = n - changed.get(status, 0)
                if kept:
                    add(label(status), label(status), kept)
            for in_old, in_new, old, new, n in query(db, """
                SELECT in_old, in_new, o_status, w_status, count(*) FROM linked GROUP BY ALL
            """):
                add(label(old) if in_old else absent, label(new) if in_new else absent, n)
            out["transitions"] = transitions
        db.execute("DROP TABLE linked")
        return out

    # -- officers ----------------------------------------------------------

    def compare_officers(self):
        old, new = self.old / officer_path, self.new / officer_path
        missing = [side for side, path in (("OLD", old), ("NEW", new)) if not path.is_file()]
        if missing:
            return {"error": f"{officer_path} is missing in {' and '.join(missing)}"}
        progress(f"{officer_path}: comparing aliases")
        db = self.db
        renames = self.rename_map("officer")
        # OLD's column name for each NEW name, after renames.
        old_names = {renames.get(c[0], (c[0],))[0]: c[0] for c in columns(db, old)}
        new_names = {c[0] for c in columns(db, new)}
        key = self.spec.officer_unique()
        needed = (*key, "uid", "uid_reason")
        missing = [c for c in needed if c not in old_names or c not in new_names]
        if missing:
            return {"error": f"column {', '.join(missing)} is missing in a build"}
        old_sel = ", ".join(f"{ident(old_names[c])} AS {ident(c)}" for c in needed)
        new_sel = ", ".join(map(ident, needed))
        keys = ", ".join(map(ident, key))
        db.execute(f"""
            CREATE OR REPLACE TEMP TABLE alias_old AS SELECT {old_sel} FROM {parquet(old)};
            CREATE OR REPLACE TEMP TABLE alias_new AS SELECT {new_sel} FROM {parquet(new)};
            CREATE OR REPLACE TEMP TABLE alias AS
            SELECT o.uid AS o_uid, w.uid AS w_uid, o.uid_reason AS o_reason,
                   w.uid_reason AS w_reason, o._cpad_in IS NOT NULL AS in_old,
                   w._cpad_in IS NOT NULL AS in_new
            FROM (SELECT *, true AS _cpad_in FROM alias_old) AS o
            FULL JOIN (SELECT *, true AS _cpad_in FROM alias_new) AS w
            ON {' AND '.join(f'o.{ident(c)} IS NOT DISTINCT FROM w.{ident(c)}' for c in key)}
        """)
        out = dict(zip(("rows_old", "keys_old", "rows_new", "keys_new"), query(db, f"""
            SELECT (SELECT count(*) FROM alias_old),
                   (SELECT count(*) FROM (SELECT DISTINCT {keys} FROM alias_old)),
                   (SELECT count(*) FROM alias_new),
                   (SELECT count(*) FROM (SELECT DISTINCT {keys} FROM alias_new))
        """)[0]))
        out.update(zip(
            ("both", "added", "removed", "uid_same", "uid_changed", "uid_gained", "uid_lost",
             "uid_none"),
            query(db, """
                SELECT count(*) FILTER (WHERE in_old AND in_new),
                       count(*) FILTER (WHERE NOT in_old), count(*) FILTER (WHERE NOT in_new),
                       count(*) FILTER (WHERE in_old AND in_new AND o_uid = w_uid),
                       count(*) FILTER (WHERE in_old AND in_new AND o_uid <> w_uid),
                       count(*) FILTER (WHERE in_old AND in_new AND o_uid IS NULL AND w_uid IS NOT NULL),
                       count(*) FILTER (WHERE in_old AND in_new AND o_uid IS NOT NULL AND w_uid IS NULL),
                       count(*) FILTER (WHERE in_old AND in_new AND o_uid IS NULL AND w_uid IS NULL)
                FROM alias
            """)[0]))
        transitions = {}
        for in_old, in_new, o, w, n in query(db, """
            SELECT in_old, in_new, o_reason, w_reason, count(*) FROM alias GROUP BY ALL
        """):
            pair = (label(o) if in_old else absent, label(w) if in_new else absent)
            transitions[pair] = transitions.get(pair, 0) + n
        out["transitions"] = transitions
        out.update(zip(("uids_old", "uids_new", "issued", "retired"), query(db, """
            WITH o AS (SELECT DISTINCT uid FROM alias_old WHERE uid IS NOT NULL),
                 w AS (SELECT DISTINCT uid FROM alias_new WHERE uid IS NOT NULL)
            SELECT (SELECT count(*) FROM o), (SELECT count(*) FROM w),
                   (SELECT count(*) FROM w ANTI JOIN o USING (uid)),
                   (SELECT count(*) FROM o ANTI JOIN w USING (uid))
        """)[0]))
        db.execute("DROP TABLE alias; DROP TABLE alias_old; DROP TABLE alias_new")
        return out


# -- report ----------------------------------------------------------------

def table(rows, header, right=()):
    widths = [max(len(str(r[i])) for r in (header, *rows)) for i in range(len(header))]
    fmt = lambda r: "  ".join(
        str(v).rjust(widths[i]) if i in right else str(v).ljust(widths[i]) for i, v in enumerate(r)
    ).rstrip()
    return [fmt(header), *map(fmt, rows)]


def transition_lines(transitions, indent="    "):
    rows = [(old, "->", new, count(n)) for (old, new), n in sorted(transitions.items())]
    return [indent + line for line in table(rows, ("OLD", "", "NEW", "count"), right={3})]


def report(diff, args, allowed):
    out = ["CPAD release diff: OLD -> NEW",
           "Counts, file and column names, and status labels only.",
           "Sources, identifiers and unique keys: proc/spec.R (read with Rscript).",
           "Allowed to differ: " + (", ".join(sorted(allowed)) or "nothing"),
           "Issued uid lost or changed: " + ("allowed" if args.allow_uid_changes else "fails")]
    if diff.renames:
        out.append("Renamed columns (OLD -> NEW): " + ", ".join(
            f"{r.table + ':' if r.table else ''}{r.old} -> {r.new}" for r in diff.renames))

    # 1. Files.
    rows = []
    for f in diff.files:
        if not f.both:
            cols = "—"
        elif f.schema_equal:
            cols = "same" if not f.renamed else "same after renames"
        else:
            parts = [f"+{len(f.added)}" if f.added else "", f"-{len(f.removed)}" if f.removed else "",
                     f"~{len(f.retyped)}" if f.retyped else "", "reordered" if f.reordered else ""]
            cols = " ".join(p for p in parts if p)
        content = ("identical" if f.content_equal else "differ") if f.both else "—"
        rows.append((f.rel, "yes" if f.in_old else "no", "yes" if f.in_new else "no",
                     {True: "identical", False: "differ", None: "—"}[f.bytes_equal],
                     content, count(f.rows_old), count(f.rows_new), cols))
    out += ["", "1. Files", ""]
    out += table(rows, ("file", "OLD", "NEW", "bytes", "content", "rows OLD", "rows NEW",
                        "columns"), right={5, 6})
    details = []
    for f in diff.files:
        parts = []
        if f.added:
            parts.append("added " + ", ".join(f.added))
        if f.removed:
            parts.append("removed " + ", ".join(f.removed))
        if f.retyped:
            parts.append("retyped " + ", ".join(f"{n} ({a} -> {b})" for n, a, b in f.retyped))
        if f.reordered:
            parts.append("column order changed")
        if f.renamed:
            parts.append("renamed " + ", ".join(f"{a} -> {b}" for a, b in f.renamed))
        if parts:
            details.append(f"  {f.rel}: " + "; ".join(parts))
    if details:
        out += ["", "Column changes:"] + details

    # 2. Rows.
    out += ["", "2. Rows (files present in both builds whose bytes differ)", ""]
    differing = [f for f in diff.files if f.both and not f.bytes_equal]
    if not differing:
        out.append("  none")
    for f in differing:
        out.append(f.rel)
        out.append(f"  compared on {len(f.compared)} of {f.n_columns} columns"
                   + ("" if len(f.compared) == f.n_columns else
                      " (those in both builds with the same type)"))
        if not (f.only_old or f.only_new):
            out.append("  rows identical as a multiset" +
                       ("" if f.schema_equal else " on the compared columns"))
        else:
            out.append(f"  rows only in OLD: {count(f.only_old)}   rows only in NEW: "
                       f"{count(f.only_new)}   net: {f.only_new - f.only_old:+,}")
        if f.key:
            k = f.key
            out.append(f"  key ({', '.join(k['key'])}), {k['origin']}:")
            out.append(f"    same key, different content: {plural(k['pairs'] + k['multi'], 'key')}")
            if k["multi"]:
                out.append(f"      one row on each side: {plural(k['pairs'], 'key')}")
                out.append(f"      several rows on a side: {plural(k['multi'], 'key')} "
                           f"({count(k['multi_old'])} OLD rows, {count(k['multi_new'])} NEW rows)")
            out.append(f"    key only in OLD: {plural(k['gone'], 'key')} "
                       f"({plural(k['gone_rows'], 'row')})")
            out.append(f"    key only in NEW: {plural(k['new'], 'key')} "
                       f"({plural(k['new_rows'], 'row')})")
            if k["unkeyed_old"] or k["unkeyed_new"]:
                out.append(f"    rows with a null key: {count(k['unkeyed_old'])} OLD, "
                           f"{count(k['unkeyed_new'])} NEW")
            if k["changed"]:
                out.append("    columns that differ within a key (keys):")
                rows = []
                for c, n in sorted(k["changed"].items(), key=lambda x: (-x[1], x[0])):
                    extra = ""
                    if c in k["identity"] and any(k["identity"][c]):
                        g, l, r = k["identity"][c]
                        extra = f"gained {count(g)}, lost {count(l)}, replaced {count(r)}"
                    rows.append((c, count(n), extra))
                out += ["      " + line for line in table(rows, ("column", "keys", ""), right={1})]
        if f.identifier:
            i = f.identifier
            out.append(f"  identifier {i['column']} (no unique key declared): "
                       f"{plural(i['touched'], 'identifier')} on differing rows; "
                       f"{count(i['gone'])} no longer in NEW; {count(i['new'])} not in OLD")
        for note in f.notes:
            out.append(f"  note: {note}")

    # 3. Officers.
    out += ["", f"3. Officers ({officer_path})", ""]
    o = diff.officer
    if "error" in o:
        out.append(f"  not compared: {o['error']}")
    else:
        out.append(f"  aliases: OLD {count(o['rows_old'])}, NEW {count(o['rows_new'])}; "
                   f"in both {count(o['both'])}, added {count(o['added'])}, "
                   f"removed {count(o['removed'])}")
        if o["keys_old"] != o["rows_old"] or o["keys_new"] != o["rows_new"]:
            out.append(f"  warning: aliases are not unique by their key (distinct keys: "
                       f"OLD {count(o['keys_old'])}, NEW {count(o['keys_new'])})")
        out.append(f"  issued uid changed: {count(o['uid_changed'])}")
        out.append(f"  uid gained: {count(o['uid_gained'])}   uid lost: {count(o['uid_lost'])}")
        out.append(f"  uid unchanged: {count(o['uid_same'])}   unresolved in both: "
                   f"{count(o['uid_none'])}")
        out.append(f"  distinct uids: OLD {count(o['uids_old'])}, NEW {count(o['uids_new'])}; "
                   f"issued {count(o['issued'])}, retired {count(o['retired'])}")
        out.append("  uid_reason, OLD -> NEW (aliases):")
        out += transition_lines(o["transitions"])

    # 4. Linkage.
    out += ["", "4. Event linkage", ""]
    events = [f for f in diff.files if f.entry is not None and f.entry.stage == "event"]
    if not events:
        out.append("  no event table in either build")
    for f in events:
        if not f.both:
            out.append(f"{f.rel}: only in {'OLD' if f.in_old else 'NEW'}")
            continue
        if f.content_equal:
            out.append(f"{f.rel}: identical ({count(f.rows_new)} rows)")
            continue
        out.append(f.rel)
        l = f.linkage
        if l is None:
            out.append("  not compared" + ("" if f.only_old or f.only_new else
                                           ": rows identical on the compared columns"))
            continue
        out.append(f"  rows in both builds: {count(l['unchanged'] + l['paired'])} "
                   f"({count(l['unchanged'])} unchanged, {count(l['paired'])} with changed linkage)")
        if l["ambiguous"]:
            out.append(f"    of the changed, {count(l['ambiguous'])} share every other column "
                       "with another row and are paired in linkage order")
        out.append(f"  rows only in OLD: {count(l['unpaired_old'])}   rows only in NEW: "
                   f"{count(l['unpaired_new'])}   (no row with the same non-linkage columns)")
        for c in ("uid", "aid"):
            if l["has"][c]:
                out.append(f"  {c}: gained {count(l[c + '_gained'])}, lost {count(l[c + '_lost'])}, "
                           f"replaced {count(l[c + '_replaced'])}")
        if "transitions" in l:
            out.append("  aid_match_status, OLD -> NEW (rows):")
            out += transition_lines(l["transitions"])
    return out


def verdict(diff, args, allowed):
    lines, failed = [], 0

    def check(ok, text, details=()):
        nonlocal failed
        failed += not ok
        lines.append(("PASS  " if ok else "FAIL  ") + text)
        lines.extend("        " + d for d in details)

    unexpected = [f for f in diff.files if not f.content_equal
                  and f.table not in allowed and f.rel not in allowed]
    check(not unexpected,
          f"content is identical outside the allowed set ({len(unexpected)} other files differ)",
          [f"{f.rel}: {f.why()}" for f in unexpected])
    o = diff.officer
    if "error" in o:
        if args.allow_uid_changes:
            lines.append(f"SKIP  issued UIDs not compared: {o['error']}")
        else:
            check(False, f"issued UIDs cannot be compared: {o['error']}",
                  ["pass --allow-uid-changes to accept this"])
    else:
        broken = o["uid_changed"] + o["uid_lost"]
        text = (f"no alias in both builds lost or changed its issued uid "
                f"({count(o['uid_changed'])} changed, {count(o['uid_lost'])} lost)")
        if args.allow_uid_changes:
            lines.append(("NOTE  " if broken else "PASS  ") + text + " [allowed]")
        else:
            check(broken == 0, text)

    notes = []
    changed = [f.rel for f in diff.files if not f.content_equal]
    notes.append(f"{len(changed)} of {len(diff.files)} files differ in content"
                 + (": " + ", ".join(changed) if changed else ""))
    rebytes = [f.rel for f in diff.files if f.both and f.content_equal and not f.bytes_equal]
    if rebytes:
        notes.append("same content, different bytes: " + ", ".join(rebytes))
    quiet = sorted(a for a in allowed
                   if not any(not f.content_equal and a in (f.table, f.rel) for f in diff.files))
    if quiet:
        notes.append("allowed but unchanged: " + ", ".join(quiet))
    unused = [r for i, r in enumerate(diff.renames) if i not in diff.used_renames]
    if unused:
        notes.append("renames that matched no column: " + ", ".join(
            f"{r.table + ':' if r.table else ''}{r.old}={r.new}" for r in unused))
    out = ["", "5. Verdict", ""] + lines + [f"note  {n}" for n in notes]
    out += ["", f"VERDICT: {'PASS' if not failed else 'FAIL'}"
            + (f" ({failed} expectation{'s' if failed > 1 else ''} failed)" if failed else "")]
    return out, failed


def connect(spill, args):
    return duckdb.connect(config={
        "threads": args.threads,
        "memory_limit": args.memory_limit,
        "temp_directory": spill,
        "preserve_insertion_order": False,
    })


def diff_main(argv):
    parser = argparse.ArgumentParser(
        prog="verify-builds.py diff",
        description="Report what changed from the OLD build to the NEW build, in counts only, "
                    "and check expectations. Exit status: 0 when every expectation holds, 1 when "
                    "one fails, 2 when the builds cannot be compared.")
    parser.add_argument("old", type=Path, metavar="OLD", help="build root before the change")
    parser.add_argument("new", type=Path, metavar="NEW", help="build root after the change")
    parser.add_argument("--allow", action="append", default=[], metavar="NAME[,NAME...]",
                        help="tables (a source name, which covers its stages, or 'officer') or "
                             "files (a path such as db/stages/raw/stop.parquet) whose content may "
                             "differ; every other file must have identical content (repeatable)")
    parser.add_argument("--allow-uid-changes", action="store_true",
                        help="do not fail when an alias in both builds loses or changes its "
                             "issued uid")
    parser.add_argument("--rename", action="append", default=[], type=parse_rename,
                        metavar="[TABLE:]OLD=NEW",
                        help="compare OLD's column OLD as NEW's column NEW, in TABLE (a source "
                             "name or 'officer') or in every table (repeatable)")
    parser.add_argument("--memory-limit", default="8GB",
                        help="DuckDB memory limit (default: %(default)s)")
    parser.add_argument("--threads", type=int, default=4, help="DuckDB threads (default: %(default)s)")
    parser.add_argument("--temp-dir", type=Path, default=None,
                        help="directory for DuckDB's spill files (default: the system temporary "
                             "directory); the spill directory is removed afterwards")
    args = parser.parse_args(argv)

    old, new = args.old.resolve(), args.new.resolve()
    for side, root in (("OLD", old), ("NEW", new)):
        if not (root / "db").is_dir():
            parser.error(f"{side} has no db/ directory")
    try:
        spec = read_spec()
    except SpecError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    names = {n for item in args.allow for n in item.split(",") if n}
    known = set(spec.sources) | {"officer"}
    for root in (old, new):
        for rel in inventory(root):
            known |= {rel, table_name(rel, spec)}
    unknown = sorted(names - known)
    if unknown:
        parser.error(f"--allow names no table or file in either build: {', '.join(unknown)}")

    try:
        with TemporaryDirectory(prefix="cpad-diff-", dir=args.temp_dir) as spill:
            with connect(spill, args) as db:
                diff = ReleaseDiff(db, old, new, spec, args.rename).run()
    except Exception as error:  # Messages can quote values; print them redacted.
        print("".join(traceback.format_tb(error.__traceback__)), file=sys.stderr, end="")
        print(f"error: {type(error).__name__}: {redact(error)}", file=sys.stderr)
        return 2
    lines = report(diff, args, names)
    tail, failed = verdict(diff, args, names)
    print("\n".join(lines + tail))
    return 1 if failed else 0


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "diff":
        sys.exit(diff_main(sys.argv[2:]))
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("first_build", type=Path)
    parser.add_argument("second_build", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("run the verifier without Python optimization")
    if args.first_build.resolve() == args.second_build.resolve():
        parser.error("provide two independent build directories")
    spec = read_spec()
    with TemporaryDirectory(prefix="cpad-verify-") as spill:
        with duckdb.connect(config={
            "threads": 2,
            "memory_limit": "3GB",
            "temp_directory": spill,
            "preserve_insertion_order": False,
        }) as db:
            verify(db, args.first_build.resolve(), args.second_build.resolve(), spec)


if __name__ == "__main__":
    main()
