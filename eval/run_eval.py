#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Raw-versus-golden evaluation for the Text2Cypher demo.

The same 100 generated Cypher queries are run on two graphs:
  golden  the repo's golden records (duplicates resolved)
  raw     the same source rows with no entity resolution (every row is its own record)

Only the data changes between the two. The model, the prompt, and the query
text are the same.

Steps (run them in this order, or use "all"):

    python eval/run_eval.py build-data
    python eval/run_eval.py check-gold --clear-local-db
    python eval/run_eval.py generate
    python eval/run_eval.py run --clear-local-db
    python eval/run_eval.py score

WARNING: check-gold and run load the graph with the repo's loader, which
deletes everything in the target database first. This script refuses to talk
to any Neo4j that is not on this machine, and it needs --clear-local-db.
Use a database that holds nothing else.
"""
import argparse
import csv
import json
import os
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))

import pandas as pd  # noqa: E402

from scoring import is_correct  # noqa: E402

WORK = HERE / "work"
RESULTS = HERE / "results"
QUESTIONS = HERE / "questions.json"
SETUPS = ("golden", "raw")
CATEGORIES = ("single_hop", "multihop", "aggregation", "ambiguous_fields")
CATEGORY_TITLES = {"single_hop": "Single hop", "multihop": "Multihop",
                   "aggregation": "Aggregation", "ambiguous_fields": "Ambiguous fields"}

MODEL = os.getenv("OLLAMA_MODEL", "llama3.2")
OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://localhost:11434")
GENERATION_OPTIONS = {"temperature": 0, "seed": 42}
QUERY_TIMEOUT_S = 30
MAX_RESULT_ROWS = 2000


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------
def load_questions() -> list:
    return json.loads(QUESTIONS.read_text())["questions"]


def read_json(path: Path):
    return json.loads(path.read_text())


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, default=str) + "\n")


def neo4j_settings() -> dict:
    uri = os.getenv("NEO4J_URI", "bolt://127.0.0.1:7687")
    host = (urlparse(uri).hostname or "").lower()
    if host not in ("localhost", "127.0.0.1", "::1"):
        sys.exit(f"Refusing to run: NEO4J_URI points at '{host}', not this machine. "
                 "The loader deletes the whole database, so this script only uses a local one.")
    password = os.getenv("NEO4J_PASSWORD", "")
    if not password:
        sys.exit("Set NEO4J_PASSWORD for the local database.")
    return {"uri": uri,
            "user": os.getenv("NEO4J_USERNAME") or os.getenv("NEO4J_USER", "neo4j"),
            "password": password,
            "database": os.getenv("NEO4J_DATABASE", "neo4j")}


def open_driver(settings: dict):
    from neo4j import GraphDatabase
    return GraphDatabase.driver(settings["uri"], auth=(settings["user"], settings["password"]))


def plain(value):
    """Make a Neo4j value JSON-friendly."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    labels = getattr(value, "labels", None)
    if labels is not None:  # a node
        return {"_labels": sorted(labels), **{k: plain(v) for k, v in dict(value).items()}}
    if hasattr(value, "type") and hasattr(value, "nodes"):  # a relationship
        return {"_type": value.type, **{k: plain(v) for k, v in dict(value).items()}}
    return str(value)


def run_query(driver, database: str, cypher: str) -> dict:
    """Run one read query. Returns {"columns", "rows"} or {"error"}."""
    from neo4j import READ_ACCESS, Query
    try:
        with driver.session(database=database, default_access_mode=READ_ACCESS) as session:
            result = session.run(Query(cypher, timeout=QUERY_TIMEOUT_S))
            columns = list(result.keys())
            rows = []
            for record in result:
                if len(rows) >= MAX_RESULT_ROWS:
                    return {"error": f"more than {MAX_RESULT_ROWS} rows"}
                rows.append([plain(v) for v in record.values()])
            return {"columns": columns, "rows": rows}
    except Exception as e:  # a bad query is a wrong answer, not a crash
        return {"error": f"{type(e).__name__}: {str(e)[:400]}"}


def graph_counts(driver, database: str) -> dict:
    out = {}
    for label in ("Company", "Project", "Contact"):
        out[label] = run_query(driver, database, f"MATCH (n:{label}) RETURN count(n)")["rows"][0][0]
    for rel in ("PARTICIPATES_IN", "EMPLOYS"):
        out[rel] = run_query(driver, database, f"MATCH ()-[r:{rel}]->() RETURN count(r)")["rows"][0][0]
    return out


def load_graph(setup: str, settings: dict) -> None:
    """Load one setup with the repo's own loader. This deletes the database content first."""
    os.environ["NEO4J_DATABASE"] = settings["database"]
    from neo4j_kg import load_knowledge_graph
    load_knowledge_graph(golden_dir=WORK / setup, uri=settings["uri"], user=settings["user"],
                         password=settings["password"], clear_first=True)


def name_map() -> dict:
    """Every company name in the raw file -> the golden name of its cluster."""
    raw = pd.read_csv(ROOT / "raw_data" / "Companies.csv", dtype=str, keep_default_na=False)
    golden = pd.read_csv(WORK / "golden" / "golden_companies.csv", dtype=str, keep_default_na=False)
    golden_name = golden.set_index("golden_company_id")["COMPANY_NAME"].to_dict()
    mapping = {}
    for row in raw.itertuples():
        name = row.COMPANY_NAME.strip()
        target = golden_name[row.DEDUP_PARENT_ID]
        assert mapping.get(name, target) == target, f"name {name!r} belongs to two companies"
        mapping[name] = target
    return mapping


# ----------------------------------------------------------------------
# Steps
# ----------------------------------------------------------------------
def step_build_data(_args) -> None:
    """Build both sets of loader files with the repo's own pipeline."""
    from golden_records import run_pipeline
    raw_dir = ROOT / "raw_data"

    # golden: the pipeline as published.
    run_pipeline(raw_dir / "Companies.csv", raw_dir / "Projects.csv", raw_dir / "Contacts.csv", WORK / "golden")

    # raw: the same pipeline, but every row is its own cluster, so nothing is merged.
    unresolved = WORK / "raw_input"
    unresolved.mkdir(parents=True, exist_ok=True)
    companies = pd.read_csv(raw_dir / "Companies.csv", dtype=str, keep_default_na=False)
    projects = pd.read_csv(raw_dir / "Projects.csv", dtype=str, keep_default_na=False)
    companies["DEDUP_PARENT_ID"] = companies["SOURCE_ID"]
    projects["DEDUP_CLUSTER_ID"] = projects["SOURCE_ID"]
    companies.to_csv(unresolved / "Companies.csv", index=False)
    projects.to_csv(unresolved / "Projects.csv", index=False)
    run_pipeline(unresolved / "Companies.csv", unresolved / "Projects.csv", raw_dir / "Contacts.csv", WORK / "raw")

    # The rebuilt golden files must equal the ones committed in golden/.
    for name in ("golden_companies.csv", "golden_projects.csv", "golden_contacts.csv",
                 "company_project_links.csv", "company_contact_links.csv"):
        a = pd.read_csv(WORK / "golden" / name, dtype=str, keep_default_na=False)
        b = pd.read_csv(ROOT / "golden" / name, dtype=str, keep_default_na=False)
        if not a.equals(b):
            sys.exit(f"Rebuilt {name} differs from the committed golden/{name}.")
    for setup in SETUPS:
        n = {f: len(pd.read_csv(WORK / setup / f"golden_{f}.csv", dtype=str)) for f in ("companies", "projects", "contacts")}
        print(f"{setup}: {n}")


def step_check_gold(args) -> None:
    """Run the gold queries on the golden graph. Each true answer must have 1 to 50 rows and no empty cell."""
    settings = neo4j_settings()
    if not args.clear_local_db:
        sys.exit("This step reloads the graph, which deletes the local database content. Add --clear-local-db.")
    load_graph("golden", settings)
    driver = open_driver(settings)
    limit = read_json(QUESTIONS)["max_true_rows"]
    truth, problems = {}, []
    for q in load_questions():
        result = run_query(driver, settings["database"], q["gold_cypher"])
        truth[q["id"]] = result
        if "error" in result:
            problems.append(f"{q['id']}: {result['error']}")
        elif not 1 <= len(result["rows"]) <= limit:
            problems.append(f"{q['id']}: {len(result['rows'])} rows")
        elif any(v is None or v == "" for row in result["rows"] for v in row):
            problems.append(f"{q['id']}: empty cell in the true answer")
        elif len({json.dumps(r) for r in result["rows"]}) != len(result["rows"]):
            problems.append(f"{q['id']}: duplicate rows in the true answer")
    driver.close()
    if problems:
        sys.exit("Gold query problems:\n  " + "\n  ".join(problems))
    write_json(RESULTS / "truth.json", truth)
    sizes = sorted(len(t["rows"]) for t in truth.values())
    print(f"All {len(truth)} gold queries are fine. True answer rows: min {sizes[0]}, median {sizes[len(sizes) // 2]}, max {sizes[-1]}.")


def step_generate(args) -> None:
    """Ask the model for one Cypher query per question. Saved once and reused for both graphs."""
    out = RESULTS / "generated.json"
    if out.exists() and not args.force:
        sys.exit(f"{out} exists. The queries are generated once. Use --force to throw them away and start over.")
    from ollama import Client
    from graph_rag import CYPHER_SYSTEM_PROMPT, _is_read_only_cypher, _strip_cypher

    client = Client(host=OLLAMA_HOST)
    generated = {}
    questions = load_questions()
    started = time.time()
    for i, q in enumerate(questions, 1):
        t0 = time.time()
        try:
            response = client.chat(
                model=MODEL,
                messages=[{"role": "system", "content": CYPHER_SYSTEM_PROMPT},
                          {"role": "user", "content": q["question"]}],
                options=GENERATION_OPTIONS,
            )
            raw = response["message"]["content"] or ""
        except Exception as e:
            sys.exit(f"Model call failed on {q['id']}: {e}")
        cypher = _strip_cypher(raw)
        generated[q["id"]] = {
            "question": q["question"],
            "model_output": raw,
            "cypher": cypher,
            "passes_read_only_check": bool(cypher) and _is_read_only_cypher(cypher),
            "seconds": round(time.time() - t0, 2),
        }
        print(f"[{i}/{len(questions)}] {q['id']} {generated[q['id']]['seconds']}s", flush=True)

    try:
        digest = next((m.get("digest") for m in client.list()["models"]
                       if (m.get("model") or m.get("name") or "").split(":")[0] == MODEL.split(":")[0]), None)
    except Exception:
        digest = None
    write_json(out, {
        "model": MODEL, "model_digest": digest, "options": GENERATION_OPTIONS,
        "prompt": "CYPHER_SYSTEM_PROMPT from graph_rag.py, unchanged",
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "total_seconds": round(time.time() - started, 1),
        "queries": generated,
    })
    print(f"Wrote {out}")


def step_run(args) -> None:
    """Load each graph and run the gold queries and the generated queries on it."""
    settings = neo4j_settings()
    if not args.clear_local_db:
        sys.exit("This step reloads the graph, which deletes the local database content. Add --clear-local-db.")
    generated = read_json(RESULTS / "generated.json")["queries"]
    questions = load_questions()
    for setup in SETUPS:
        load_graph(setup, settings)
        driver = open_driver(settings)
        before = graph_counts(driver, settings["database"])
        out = {}
        for q in questions:
            g = generated[q["id"]]
            if g["passes_read_only_check"]:
                gen_result = run_query(driver, settings["database"], g["cypher"])
            else:
                gen_result = {"error": "rejected by the repo's read-only check"}
            out[q["id"]] = {"gold": run_query(driver, settings["database"], q["gold_cypher"]), "generated": gen_result}
        after = graph_counts(driver, settings["database"])
        driver.close()
        if before != after:
            sys.exit(f"The {setup} graph changed while queries ran: {before} -> {after}. Results are not valid.")
        write_json(RESULTS / f"run_{setup}.json", {"graph": before, "results": out})
        print(f"{setup}: graph {before}; ran {len(out)} questions")


def step_score(_args) -> None:
    questions = load_questions()
    generated = read_json(RESULTS / "generated.json")
    runs = {s: read_json(RESULTS / f"run_{s}.json") for s in SETUPS}
    truth = read_json(RESULTS / "truth.json")
    names = name_map()

    # The true answer is the gold query on the golden graph. It was run twice (check-gold and run).
    # Both runs must agree under the strict rule, which ignores row order and float noise in the last digits.
    for q in questions:
        again = runs["golden"]["results"][q["id"]]["gold"]
        assert is_correct(truth[q["id"]], again, strict=True), f"truth changed for {q['id']}"

    rows = []
    for q in questions:
        qid = q["id"]
        row = {"id": qid, "category": q["category"], "template": q["template"], "question": q["question"],
               "true_rows": len(truth[qid]["rows"])}
        for setup in SETUPS:
            result = runs[setup]["results"][qid]
            for who in ("generated", "gold"):
                r = result[who]
                row[f"{who}_on_{setup}"] = is_correct(truth[qid], r, name_map=names)
                row[f"{who}_on_{setup}_strict"] = is_correct(truth[qid], r, strict=True)
                row[f"{who}_on_{setup}_rows"] = len(r["rows"]) if "rows" in r else "error"
        row["generated_cypher"] = generated["queries"][qid]["cypher"]
        rows.append(row)

    assert all(r["gold_on_golden"] and r["gold_on_golden_strict"] for r in rows)

    def tally(key: str) -> dict:
        out = {c: sum(1 for r in rows if r["category"] == c and r[key]) for c in CATEGORIES}
        out["overall"] = sum(out.values())
        return out

    keys = ["generated_on_raw", "generated_on_golden", "gold_on_raw",
            "generated_on_raw_strict", "generated_on_golden_strict", "gold_on_raw_strict"]
    scores = {k: tally(k) for k in keys}
    per_category = {c: sum(1 for r in rows if r["category"] == c) for c in CATEGORIES}

    errors = {s: sum(1 for r in rows if r[f"generated_on_{s}_rows"] == "error") for s in SETUPS}
    rejected = sum(1 for v in generated["queries"].values() if not v["passes_read_only_check"])
    flips = {
        "right_on_golden_wrong_on_raw": [r["id"] for r in rows if r["generated_on_golden"] and not r["generated_on_raw"]],
        "wrong_on_golden_right_on_raw": [r["id"] for r in rows if not r["generated_on_golden"] and r["generated_on_raw"]],
        "right_on_both": sum(1 for r in rows if r["generated_on_golden"] and r["generated_on_raw"]),
        "wrong_on_both": sum(1 for r in rows if not r["generated_on_golden"] and not r["generated_on_raw"]),
    }

    write_json(RESULTS / "scores.json", {
        "questions_per_category": per_category, "scores": scores, "flips": flips,
        "generated_queries_with_errors": errors, "generated_queries_rejected_by_read_only_check": rejected,
        "graphs": {s: runs[s]["graph"] for s in SETUPS},
        "model": generated["model"], "model_digest": generated.get("model_digest"),
        "options": generated["options"], "generated_at": generated["generated_at"],
        "python": platform.python_version(),
    })
    with open(RESULTS / "per_question.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    def line(label: str, key: str) -> str:
        s = scores[key]
        cells = " | ".join(f"{s[c]} of {per_category[c]}" for c in CATEGORIES)
        return f"| {label} | {cells} | {s['overall']} of {len(rows)} |"

    head = "| Setup | " + " | ".join(CATEGORY_TITLES[c] for c in CATEGORIES) + " | Overall |"
    rule = "|---|" + "---|" * (len(CATEGORIES) + 1)
    md = [
        "# Results", "",
        f"Model: {generated['model']} (digest {generated.get('model_digest')}), options {generated['options']}.",
        f"Queries generated at {generated['generated_at']}. One query per question, run on both graphs.",
        f"Graphs: golden {runs['golden']['graph']}; raw {runs['raw']['graph']}.", "",
        "## Main rule (lenient): duplicate rows and company name variants are not counted as errors", "",
        head, rule,
        line("Model's queries on raw records", "generated_on_raw"),
        line("Model's queries on golden records", "generated_on_golden"),
        line("Gold queries on raw records", "gold_on_raw"), "",
        "## Strict rule: duplicate rows and name variants count as errors", "",
        head, rule,
        line("Model's queries on raw records", "generated_on_raw_strict"),
        line("Model's queries on golden records", "generated_on_golden_strict"),
        line("Gold queries on raw records", "gold_on_raw_strict"), "",
        "## Same query, two graphs (main rule)", "",
        f"- Right on both: {flips['right_on_both']}",
        f"- Right on golden, wrong on raw: {len(flips['right_on_golden_wrong_on_raw'])}",
        f"- Wrong on golden, right on raw: {len(flips['wrong_on_golden_right_on_raw'])}",
        f"- Wrong on both: {flips['wrong_on_both']}", "",
        f"Generated queries that failed to run: golden {errors['golden']}, raw {errors['raw']}. "
        f"Rejected by the read-only check: {rejected}.", "",
    ]
    (RESULTS / "summary.md").write_text("\n".join(md))
    print("\n".join(md))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["build-data", "check-gold", "generate", "run", "score", "all"])
    parser.add_argument("--clear-local-db", action="store_true",
                        help="Allow the loader to delete everything in the local Neo4j database.")
    parser.add_argument("--force", action="store_true", help="generate: discard saved queries and generate again.")
    args = parser.parse_args()
    steps = {"build-data": step_build_data, "check-gold": step_check_gold, "generate": step_generate,
             "run": step_run, "score": step_score}
    order = list(steps) if args.step == "all" else [args.step]
    for name in order:
        print(f"== {name}")
        steps[name](args)


if __name__ == "__main__":
    main()
