"""Count "companies with two or more active projects" on raw rows and on golden records.

Reproduces the sample-data numbers quoted in the article. It reads the two CSV
files in the GraphRAGGoldenData repo and needs no database, no model and no
packages beyond the Python standard library.

Usage (from the root of the GraphRAGGoldenData repo):

    python raw_vs_golden_check.py raw_data/Companies.csv raw_data/Projects.csv

Raw view:    one company per raw company row, one project per raw project row.
Golden view: one company per duplicate cluster (DEDUP_PARENT_ID), one project
             per project cluster (DEDUP_CLUSTER_ID).
"""
import csv
import sys
from collections import defaultdict


def read(path):
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def main(companies_path, projects_path):
    companies = read(companies_path)
    projects = read(projects_path)

    row_of = {}      # company id used by projects -> raw company row
    cluster_of = {}  # company id used by projects -> golden company
    row_cluster = {}
    for company in companies:
        row_cluster[company["SOURCE_ID"]] = company["DEDUP_PARENT_ID"]
        src = company["COMPANY_ID_SRC"].strip()
        if src:
            row_of[src] = company["SOURCE_ID"]
            cluster_of[src] = company["DEDUP_PARENT_ID"]

    raw_counts = defaultdict(set)
    golden_counts = defaultdict(set)
    for project in projects:
        if project["IS_ACTIVE"].strip().lower() != "true":
            continue
        src = project["COMPANY_ID_SRC"].strip()
        if src in row_of:
            raw_counts[row_of[src]].add(project["SOURCE_ID"])
            golden_counts[cluster_of[src]].add(project["DEDUP_CLUSTER_ID"] or project["SOURCE_ID"])

    raw_answer = {row: len(ids) for row, ids in raw_counts.items() if len(ids) >= 2}
    golden_answer = {cid: len(ids) for cid, ids in golden_counts.items() if len(ids) >= 2}

    raw_by_cluster = defaultdict(list)
    for row, count in raw_answer.items():
        raw_by_cluster[row_cluster[row]].append(count)

    outcome = {"correct": 0, "missing": 0, "listed more than once": 0, "listed once, wrong count": 0}
    for cid, true_count in golden_answer.items():
        seen = raw_by_cluster.get(cid, [])
        if not seen:
            outcome["missing"] += 1
        elif len(seen) > 1:
            outcome["listed more than once"] += 1
        elif seen[0] != true_count:
            outcome["listed once, wrong count"] += 1
        else:
            outcome["correct"] += 1

    print(f"Raw company rows:        {len(companies)}")
    print(f"Golden companies:        {len(set(row_cluster.values()))}")
    print()
    print("Companies with two or more active projects")
    print(f"  Golden records return: {len(golden_answer)} companies")
    print(f"  Raw rows return:       {len(raw_answer)} rows")
    print()
    print(f"How the raw answer treats those {len(golden_answer)} companies")
    for label, count in outcome.items():
        print(f"  {label:<26}{count}")
    print(f"  {'wrong in total':<26}{len(golden_answer) - outcome['correct']}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
