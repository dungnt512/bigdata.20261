"""Offline SQLite oracle to test grains and SQL; NOT the distributed submission."""
import argparse
import json
from pathlib import Path
import sqlite3
from etl.normalize import normalize_work


def build(records, connection):
    normalized = {}
    rejected = 0
    for record in records:
        try:
            row = normalize_work(record)
        except ValueError:
            rejected += 1
            continue
        key = row[0]["work_id"]
        version = (record.get("updated_date") or "", json.dumps(record, sort_keys=True))
        if key not in normalized or version > normalized[key][0]:
            normalized[key] = (version, row)
    with connection:
        for table in ("works", "work_authors", "work_author_institutions", "work_topics", "work_references"):
            connection.execute(f"DROP TABLE IF EXISTS {table}")
        connection.execute("CREATE TABLE works(work_id TEXT PRIMARY KEY, publication_year INT, title TEXT, cited_by_count INT, is_oa BOOLEAN, source_id TEXT, primary_topic_id TEXT)")
        connection.execute("CREATE TABLE work_authors(work_id TEXT, author_id TEXT, PRIMARY KEY(work_id,author_id))")
        connection.execute("CREATE TABLE work_author_institutions(work_id TEXT, author_id TEXT, institution_id TEXT, PRIMARY KEY(work_id,author_id,institution_id))")
        connection.execute("CREATE TABLE work_topics(work_id TEXT, topic_id TEXT, PRIMARY KEY(work_id,topic_id))")
        connection.execute("CREATE TABLE work_references(work_id TEXT, referenced_work_id TEXT, PRIMARY KEY(work_id,referenced_work_id))")
        for _, (work, authors, affiliations, topics, references) in normalized.values():
            connection.execute("INSERT INTO works VALUES (?,?,?,?,?,?,?)", tuple(work.values()))
            for table, rows in (("work_authors",authors),("work_author_institutions",affiliations),("work_topics",topics),("work_references",references)):
                if rows:
                    connection.executemany(f"INSERT INTO {table} VALUES ({','.join('?' for _ in rows[0])})", rows)
    total, internal = connection.execute("SELECT COUNT(*), COUNT(w.work_id) FROM work_references r LEFT JOIN works w ON r.referenced_work_id=w.work_id").fetchone()
    return dict(works=len(normalized), rejected=rejected, references=total,
                internal_references=internal, citation_closure=internal/total if total else None)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=Path("tests/fixtures/works.jsonl"))
    parser.add_argument("--output", type=Path, default=Path("results/local/demo.db"))
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(args.output) as connection:
        report = build([json.loads(line) for line in args.input.read_text(encoding="utf-8").splitlines() if line.strip()], connection)
        for path in sorted(Path("analytics/sql").glob("*.sql")):
            if path.name.startswith(("07_", "08_")):
                continue  # Require real institution/topic dimensions; covered by test fixture.
            rows = connection.execute(path.read_text(encoding="utf-8")).fetchall()
            print(path.name, rows[:5])
    args.output.with_suffix(".dq.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
