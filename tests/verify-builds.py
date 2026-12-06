"""Exact multiset comparison and integrity summaries for two CPAD builds."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

sources = ("arrest", "assignment", "award", "beat", "contact", "force",
           "military", "roster", "stop", "warrant")
event_keys = {
    "arrest": ("uid_arrest", "dt", "role"),
    "contact": ("uid_contact", "role"),
    "force": ("uid_force", "dt"),
    "stop": ("uid_contact", "dt", "role"),
}
officer_cols = ("first_name", "middle_initial", "last_name", "appointed", "yob")
linkage_cols = ("uid", "uid_status", "uid_reason", "aid", "aid_match_status",
                "aid_candidate_count", "strict")
keyed_assignment = Path("db/stages/keyed/assignment.parquet")


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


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


def multiset_differences(db, left, right, cols):
    # Signed multiplicities cancel only for exactly equal complete tuples.
    # SQL grouping treats matching nulls as equal and includes nested values.
    identifiers = ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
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


def check_and_summarize(db, root):
    assignment = parquet(root / "db/assignment.parquet")
    keyed = parquet(root / keyed_assignment)
    officer = parquet(root / "private/officer.parquet")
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
                          f"{', '.join(officer_cols)} FROM {officer})")
    assert 0 == val(db, f"""
        SELECT count(*) FROM {officer}
        WHERE uid_status IS NULL OR (uid_status = 'resolved') <> (uid IS NOT NULL)
    """)
    print(f"{root.name}: officer_aliases={aliases} distinct_uids={people} "
          f"unresolved_aliases={unresolved_aliases}", flush=True)
    linked = " UNION ALL ".join(
        f"SELECT uid, aid, dt, strict FROM {parquet(root / 'db' / (name + '.parquet'))} "
        "WHERE aid IS NOT NULL" for name in event_keys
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

    for name in sources:
        source_path = root / "db" / f"{name}.parquet"
        source = parquet(source_path)
        cols = [col[0] for col in columns(db, source_path)]
        if "uid" in cols:
            assert 0 == val(db, f"""
                SELECT count(*) FROM {source} AS events
                ANTI JOIN (SELECT DISTINCT uid FROM {officer}) AS officers USING (uid)
                WHERE events.uid IS NOT NULL
            """), name
        if name not in event_keys:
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
        raw_path = root / "db" / "stages" / "raw" / f"{name}.parquet"
        assert val(db, f"SELECT count(*) FROM {source}") == val(db, f"SELECT count(*) FROM {parquet(raw_path)}")
        statuses = query(db, f"SELECT aid_match_status, count(*) FROM {source} GROUP BY 1 ORDER BY 1")
        print(f"{root.name}: {name} " + " ".join(f"{status}={n}" for status, n in statuses), flush=True)


def verify(db, first, second):
    for root in (first, second):
        expected = {source + ".parquet" for source in sources}
        actual = {path.name for path in (root / "db").glob("*.parquet")}
        assert expected == actual, f"{root.name}: wrong final Parquet inventory"
        check_and_summarize(db, root)

    for name in (*sources, "officer"):
        rel = Path("private/officer.parquet") if name == "officer" else Path("db") / f"{name}.parquet"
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

        if name in event_keys or name == "officer":
            keys = (*event_keys[name], *linkage_cols) if name in event_keys else (
                *officer_cols, "uid", "uid_status", "uid_reason"
            )
            differences = multiset_differences(db, left, right, keys)
            print(f"{name}: key/linkage multiset differences={differences}", flush=True)
            assert differences == 0, name

    assert (first / "diagnostics.md").read_bytes() == (second / "diagnostics.md").read_bytes()
    print("Verified all 10 final tables, officer aliases, event links, and diagnostics.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first_build", type=Path)
    parser.add_argument("second_build", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("run the verifier without Python optimization")
    if args.first_build.resolve() == args.second_build.resolve():
        parser.error("provide two independent build directories")
    with TemporaryDirectory(prefix="cpad-verify-") as spill:
        with duckdb.connect(config={
            "threads": 2,
            "memory_limit": "3GB",
            "temp_directory": spill,
            "preserve_insertion_order": False,
        }) as db:
            verify(db, args.first_build.resolve(), args.second_build.resolve())


if __name__ == "__main__":
    main()
