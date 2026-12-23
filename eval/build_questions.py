#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Build the fixed question set for the raw-versus-golden evaluation.

100 questions, 25 in each of four categories. Every question comes from a
template. Entities (company, contact, project, city, stage, job title) are
picked with a fixed random seed from the golden CSV files, so nobody chooses
them by hand. Each question carries a gold Cypher query written in this file.

Run this once, before any model run. It reads golden/*.csv only. It does not
call the model and it does not need Neo4j.

    python eval/build_questions.py
"""
import json
import random
from pathlib import Path

import pandas as pd

SEED = 42
ROOT = Path(__file__).resolve().parent.parent
GOLDEN = ROOT / "golden"
OUT = Path(__file__).resolve().parent / "questions.json"

MAX_ROWS = 50  # the prompt in graph_rag.py tells the model to prefer LIMIT 50


def read(name: str) -> pd.DataFrame:
    return pd.read_csv(GOLDEN / name, dtype=str, keep_default_na=False)


def lit(value: str) -> str:
    """Cypher string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def main() -> None:
    rng = random.Random(SEED)

    companies = read("golden_companies.csv")
    projects = read("golden_projects.csv")
    contacts = read("golden_contacts.csv")
    cp = read("company_project_links.csv")[["golden_company_id", "golden_project_id"]].drop_duplicates()
    cc = read("company_contact_links.csv")[["golden_company_id", "golden_contact_id"]].drop_duplicates()

    co = companies.set_index("golden_company_id")
    pr = projects.set_index("golden_project_id")
    ct = contacts.set_index("golden_contact_id")

    company_name = co["COMPANY_NAME"].to_dict()
    assert len(set(company_name.values())) == len(company_name), "golden company names must be unique"

    # company id -> project ids / contact ids
    projects_of = cp.groupby("golden_company_id")["golden_project_id"].apply(list).to_dict()
    contacts_of = cc.groupby("golden_company_id")["golden_contact_id"].apply(list).to_dict()
    company_of_project = cp.set_index("golden_project_id")["golden_company_id"].to_dict()
    company_of_contact = cc.set_index("golden_contact_id")["golden_company_id"].to_dict()

    def is_active(pid: str) -> bool:
        return pr.at[pid, "IS_ACTIVE"].strip().lower() == "true"

    def active_projects_of(cid: str) -> list:
        return [p for p in projects_of.get(cid, []) if is_active(p)]

    # Names that identify exactly one golden record, so a lookup by name is not ambiguous.
    project_name_counts = projects["PROJECT_NAME"].value_counts()
    contact_name_counts = contacts["FULL_NAME"].value_counts()
    unique_projects = sorted(p for p in pr.index if project_name_counts[pr.at[p, "PROJECT_NAME"]] == 1)
    unique_contacts = sorted(c for c in ct.index if contact_name_counts[ct.at[c, "FULL_NAME"]] == 1)

    all_companies = sorted(co.index)
    with_projects = sorted(c for c in all_companies if projects_of.get(c))
    with_active = sorted(c for c in all_companies if active_projects_of(c))
    cities = sorted(co["CITY_NAME"].unique())
    stages = sorted(pr["PROJECT_STAGE_STANDARD"].unique())
    titles = sorted(ct["JOB_TITLE"].unique())

    def companies_in(city: str) -> list:
        return [c for c in all_companies if co.at[c, "CITY_NAME"] == city]

    def pick(pool: list, n: int) -> list:
        assert len(pool) >= n, f"pool too small: {len(pool)} < {n}"
        return rng.sample(pool, n)

    questions = []

    def add(category: str, template: str, question: str, gold: str) -> None:
        questions.append({"category": category, "template": template, "question": question, "gold_cypher": gold})

    # ------------------------------------------------------------------
    # 1. Single hop: one record, or one relationship. No aggregation.
    # ------------------------------------------------------------------
    cat = "single_hop"
    for c in pick(all_companies, 3):
        n = company_name[c]
        add(cat, "company_city", f"Which city is {n} based in?",
            f"MATCH (c:Company) WHERE c.name = {lit(n)} RETURN c.city AS city")
    for c in pick(all_companies, 3):
        n = company_name[c]
        add(cat, "company_website", f"What is the website of {n}?",
            f"MATCH (c:Company) WHERE c.name = {lit(n)} RETURN c.website AS website")
    for k in pick(unique_contacts, 3):
        n = ct.at[k, "FULL_NAME"]
        add(cat, "contact_job_title", f"What is the job title of {n}?",
            f"MATCH (k:Contact) WHERE k.full_name = {lit(n)} RETURN k.job_title AS job_title")
    for k in pick(unique_contacts, 3):
        n = ct.at[k, "FULL_NAME"]
        add(cat, "contact_email", f"What is the email address of {n}?",
            f"MATCH (k:Contact) WHERE k.full_name = {lit(n)} RETURN k.email AS email")
    for p in pick(unique_projects, 3):
        n = pr.at[p, "PROJECT_NAME"]
        add(cat, "project_stage", f"What stage is the project {n} in?",
            f"MATCH (p:Project) WHERE p.name = {lit(n)} RETURN p.stage AS stage")
    for c in pick(with_projects, 3):
        n = company_name[c]
        add(cat, "company_projects", f"Which projects does {n} participate in?",
            f"MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) WHERE c.name = {lit(n)} RETURN DISTINCT p.name AS project")
    for c in pick(all_companies, 2):
        n = company_name[c]
        add(cat, "company_contacts", f"Who are the contacts at {n}?",
            f"MATCH (c:Company)-[:EMPLOYS]->(k:Contact) WHERE c.name = {lit(n)} RETURN DISTINCT k.full_name AS contact")
    for k in pick(unique_contacts, 3):
        n = ct.at[k, "FULL_NAME"]
        add(cat, "contact_company", f"Which company does {n} work for?",
            f"MATCH (c:Company)-[:EMPLOYS]->(k:Contact) WHERE k.full_name = {lit(n)} RETURN c.name AS company")
    for p in pick([p for p in unique_projects if p in company_of_project], 2):
        n = pr.at[p, "PROJECT_NAME"]
        add(cat, "project_company", f"Which company participates in the project {n}?",
            f"MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) WHERE p.name = {lit(n)} RETURN c.name AS company")

    # ------------------------------------------------------------------
    # 2. Multihop: two relationships, or one relationship with a filter at each end.
    # ------------------------------------------------------------------
    cat = "multihop"
    pool = [k for k in unique_contacts if projects_of.get(company_of_contact.get(k))]
    for k in pick(pool, 5):
        n = ct.at[k, "FULL_NAME"]
        add(cat, "contact_company_projects",
            f"Which projects does the company that employs {n} participate in?",
            "MATCH (k:Contact)<-[:EMPLOYS]-(c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE k.full_name = {lit(n)} RETURN DISTINCT p.name AS project")
    pool = [p for p in unique_projects if contacts_of.get(company_of_project.get(p))]
    for p in pick(pool, 5):
        n = pr.at[p, "PROJECT_NAME"]
        add(cat, "project_company_contacts",
            f"Who are the contacts at the company that participates in the project {n}?",
            "MATCH (p:Project)<-[:PARTICIPATES_IN]-(c:Company)-[:EMPLOYS]->(k:Contact) "
            f"WHERE p.name = {lit(n)} RETURN DISTINCT k.full_name AS contact")
    pool = [city for city in cities if any(active_projects_of(c) for c in companies_in(city))]
    for city in pick(pool, 4):
        add(cat, "city_companies_with_active_project",
            f"Which companies based in {city} have at least one active project?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE c.city = {lit(city)} AND p.is_active = 'true' RETURN DISTINCT c.name AS company")
    pool = [city for city in cities
            if 1 <= len({pr.at[p, "PROJECT_NAME"] for c in companies_in(city) for p in active_projects_of(c)}) <= MAX_ROWS]
    for city in pick(pool, 4):
        add(cat, "city_active_projects",
            f"Which active projects belong to companies based in {city}?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE c.city = {lit(city)} AND p.is_active = 'true' RETURN DISTINCT p.name AS project")

    def companies_with(stage: str, title: str) -> list:
        return [c for c in all_companies
                if any(pr.at[p, "PROJECT_STAGE_STANDARD"] == stage for p in projects_of.get(c, []))
                and any(ct.at[k, "JOB_TITLE"] == title for k in contacts_of.get(c, []))]

    def contacts_with(stage: str, title: str) -> set:
        return {ct.at[k, "FULL_NAME"]
                for c in all_companies
                if any(pr.at[p, "PROJECT_STAGE_STANDARD"] == stage for p in projects_of.get(c, []))
                for k in contacts_of.get(c, []) if ct.at[k, "JOB_TITLE"] == title}

    combos = [(s, t) for s in stages for t in titles]
    pool = [(s, t) for s, t in combos if 1 <= len(companies_with(s, t)) <= MAX_ROWS]
    for stage, title in pick(pool, 4):
        add(cat, "stage_and_job_title_companies",
            f"Which companies have a project in the {stage} stage and employ a contact with the job title {title}?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE p.stage = {lit(stage)} "
            "MATCH (c)-[:EMPLOYS]->(k:Contact) "
            f"WHERE k.job_title = {lit(title)} RETURN DISTINCT c.name AS company")
    pool = [(s, t) for s, t in combos if 1 <= len(contacts_with(s, t)) <= MAX_ROWS]
    for stage, title in pick(pool, 3):
        add(cat, "stage_and_job_title_contacts",
            f"Which contacts with the job title {title} work at companies that have a project in the {stage} stage?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE p.stage = {lit(stage)} "
            "MATCH (c)-[:EMPLOYS]->(k:Contact) "
            f"WHERE k.job_title = {lit(title)} RETURN DISTINCT k.full_name AS contact")

    # ------------------------------------------------------------------
    # 3. Aggregation: counts, sums, averages, thresholds on counts, top one.
    # ------------------------------------------------------------------
    cat = "aggregation"
    for c in pick(with_projects, 3):
        n = company_name[c]
        add(cat, "count_company_projects", f"How many projects does {n} have?",
            f"MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) WHERE c.name = {lit(n)} RETURN count(DISTINCT p) AS projects")
    for c in pick(all_companies, 3):
        n = company_name[c]
        add(cat, "count_company_contacts", f"How many contacts does {n} employ?",
            f"MATCH (c:Company)-[:EMPLOYS]->(k:Contact) WHERE c.name = {lit(n)} RETURN count(DISTINCT k) AS contacts")
    for city in pick(cities, 2):
        add(cat, "count_city_companies", f"How many companies are based in {city}?",
            f"MATCH (c:Company) WHERE c.city = {lit(city)} RETURN count(c) AS companies")
    add(cat, "count_all_companies", "How many companies are there?",
        "MATCH (c:Company) RETURN count(c) AS companies")
    add(cat, "count_all_projects", "How many projects are there?",
        "MATCH (p:Project) RETURN count(p) AS projects")
    add(cat, "count_active_projects", "How many active projects are there?",
        "MATCH (p:Project) WHERE p.is_active = 'true' RETURN count(p) AS projects")
    for n_min in (2, 3, 5):
        add(cat, "companies_with_n_projects", f"Which companies have {n_min} or more projects?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WITH c, count(DISTINCT p) AS n WHERE n >= {n_min} RETURN c.name AS company")
    for n_min in (2, 3, 4):
        add(cat, "companies_with_n_active_projects", f"Which companies have {n_min} or more active projects?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) WHERE p.is_active = 'true' "
            f"WITH c, count(DISTINCT p) AS n WHERE n >= {n_min} RETURN c.name AS company")
    # Top one: only asked because first place is not tied in the golden data (checked below).
    project_counts = sorted((len(set(projects_of.get(c, []))) for c in all_companies), reverse=True)
    contact_counts = sorted((len(set(contacts_of.get(c, []))) for c in all_companies), reverse=True)
    assert project_counts[0] > project_counts[1] and contact_counts[0] > contact_counts[1], "tie for first place"
    add(cat, "company_most_projects", "Which company has the most projects?",
        "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
        "WITH c, count(DISTINCT p) AS n RETURN c.name AS company ORDER BY n DESC LIMIT 1")
    add(cat, "company_most_contacts", "Which company employs the most contacts?",
        "MATCH (c:Company)-[:EMPLOYS]->(k:Contact) "
        "WITH c, count(DISTINCT k) AS n RETURN c.name AS company ORDER BY n DESC LIMIT 1")
    # Per-company counts in a city. Only cities with two or more companies, all with projects,
    # so "each company" means the same thing with MATCH and with OPTIONAL MATCH.
    pool = [city for city in cities
            if len(companies_in(city)) >= 2 and all(projects_of.get(c) for c in companies_in(city))]
    for city in pick(pool, 2):
        add(cat, "projects_per_company_in_city", f"How many projects does each company based in {city} have?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE c.city = {lit(city)} RETURN c.name AS company, count(DISTINCT p) AS projects")
    add(cat, "projects_per_stage", "How many projects are in each stage?",
        "MATCH (p:Project) RETURN p.stage AS stage, count(p) AS projects")
    add(cat, "contacts_per_job_title", "How many contacts have each job title?",
        "MATCH (k:Contact) RETURN k.job_title AS job_title, count(k) AS contacts")
    for c in pick(with_projects, 1):
        n = company_name[c]
        add(cat, "sum_company_project_value", f"What is the total estimated value of the projects of {n}?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE c.name = {lit(n)} RETURN sum(toFloat(p.estimated_value_usd)) AS total_value")
    for stage in pick(stages, 1):
        add(cat, "avg_stage_project_value", f"What is the average estimated value of projects in the {stage} stage?",
            f"MATCH (p:Project) WHERE p.stage = {lit(stage)} RETURN avg(toFloat(p.estimated_value_usd)) AS average_value")

    # ------------------------------------------------------------------
    # 4. Ambiguous fields: the answer depends on picking the right field, unit, or type.
    #    ACV is stored in millions. Estimated ACV and project value are stored in dollars.
    #    All three are stored as text. is_active is the text 'true' or 'false'.
    # ------------------------------------------------------------------
    cat = "ambiguous_fields"
    for millions in (1, 2, 5, 15):
        add(cat, "acv_above_millions", f"Which companies have an ACV above {millions} million?",
            f"MATCH (c:Company) WHERE toFloat(c.acv_usd) > {millions} RETURN c.name AS company")
    for text, dollars in (("500000", 500000), ("1000000", 1000000),
                          ("2 million dollars", 2000000), ("10 million dollars", 10000000)):
        add(cat, "estimated_acv_above", f"Which companies have an estimated ACV above {text}?",
            f"MATCH (c:Company) WHERE toFloat(c.estimated_acv) > {dollars} RETURN c.name AS company")
    for c in pick(all_companies, 3):
        n = company_name[c]
        add(cat, "company_acv", f"What is the ACV of {n}?",
            f"MATCH (c:Company) WHERE c.name = {lit(n)} RETURN c.acv_usd AS acv")
    for c in pick(all_companies, 3):
        n = company_name[c]
        add(cat, "company_estimated_acv", f"What is the estimated ACV of {n}?",
            f"MATCH (c:Company) WHERE c.name = {lit(n)} RETURN c.estimated_acv AS estimated_acv")
    for c in pick(with_active, 4):
        n = company_name[c]
        add(cat, "company_active_projects", f"Which projects of {n} are active?",
            "MATCH (c:Company)-[:PARTICIPATES_IN]->(p:Project) "
            f"WHERE c.name = {lit(n)} AND p.is_active = 'true' RETURN DISTINCT p.name AS project")
    for millions in (20, 22, 24):
        add(cat, "project_value_above_millions",
            f"Which projects have an estimated value above {millions} million dollars?",
            f"MATCH (p:Project) WHERE toFloat(p.estimated_value_usd) > {millions * 1000000} RETURN DISTINCT p.name AS project")
    # The four ranking queries skip empty values. In Cypher a missing number sorts first in
    # descending order, so without the guard an empty row would win "highest" on the raw graph.
    acv = sorted(float(v) for v in co["ACV_USD"])
    est = sorted(float(v) for v in co["ESTIMATED_ACV"])
    assert acv[-1] > acv[-2] and est[-1] > est[-2] and acv[2] < acv[3] and est[-5] > est[-6], "tie at a ranking boundary"
    add(cat, "highest_acv", "Which company has the highest ACV?",
        "MATCH (c:Company) WHERE c.acv_usd IS NOT NULL AND c.acv_usd <> '' "
        "RETURN c.name AS company ORDER BY toFloat(c.acv_usd) DESC LIMIT 1")
    add(cat, "highest_estimated_acv", "Which company has the highest estimated ACV?",
        "MATCH (c:Company) WHERE c.estimated_acv IS NOT NULL AND c.estimated_acv <> '' "
        "RETURN c.name AS company ORDER BY toFloat(c.estimated_acv) DESC LIMIT 1")
    add(cat, "three_lowest_acv", "Which three companies have the lowest ACV?",
        "MATCH (c:Company) WHERE c.acv_usd IS NOT NULL AND c.acv_usd <> '' "
        "RETURN c.name AS company ORDER BY toFloat(c.acv_usd) ASC LIMIT 3")
    add(cat, "five_highest_estimated_acv", "Which five companies have the highest estimated ACV?",
        "MATCH (c:Company) WHERE c.estimated_acv IS NOT NULL AND c.estimated_acv <> '' "
        "RETURN c.name AS company ORDER BY toFloat(c.estimated_acv) DESC LIMIT 5")

    # ------------------------------------------------------------------
    prefixes = {"single_hop": "SH", "multihop": "MH", "aggregation": "AG", "ambiguous_fields": "AF"}
    counters = {k: 0 for k in prefixes}
    for q in questions:
        counters[q["category"]] += 1
        q["id"] = f"{prefixes[q['category']]}-{counters[q['category']]:02d}"
    assert counters == {k: 25 for k in prefixes}, counters
    assert len({q["question"] for q in questions}) == len(questions), "duplicate question text"

    ordered = [{"id": q["id"], "category": q["category"], "template": q["template"],
                "question": q["question"], "gold_cypher": q["gold_cypher"]} for q in questions]
    OUT.write_text(json.dumps({"seed": SEED, "max_true_rows": MAX_ROWS, "questions": ordered}, indent=2) + "\n")
    print(f"Wrote {len(ordered)} questions to {OUT}")
    for k, v in counters.items():
        print(f"  {k}: {v}")


if __name__ == "__main__":
    main()
