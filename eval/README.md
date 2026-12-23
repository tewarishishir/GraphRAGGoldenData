# Raw versus golden: a small evaluation

This folder measures one thing. Does the Text2Cypher demo in this repo answer more questions correctly on golden records than on the same data with its duplicates left in?

Everything runs on the synthetic sample data in this repo. Nothing here uses real customer data.

## What is compared

| Setup | Data in the graph |
|---|---|
| golden | The repo's golden records. 50 raw company rows become 30 companies. 150 raw project rows become 138 projects. |
| raw | The same source rows with no entity resolution. Every raw row is its own record: 50 companies, 150 projects. |

Both graphs are built by the repo's own pipeline (`golden_records.py`) and loaded by the repo's own loader (`neo4j_kg.py`). For the raw setup the cluster ID of every row is set to the row's own ID, so nothing is merged. Contacts are the same in both.

The model, the prompt, and the query text are the same in both setups. The model writes one Cypher query per question. That one query is saved and then run on both graphs. Only the data changes.

- Model: `llama3.2` through Ollama, the repo's default.
- Prompt: `CYPHER_SYSTEM_PROMPT` from `graph_rag.py`, unchanged.
- Sampling: temperature 0, seed 42. The demo app uses Ollama's default sampling. The evaluation fixes it so a run can be repeated.
- The repo's own `_strip_cypher` and `_is_read_only_cypher` are applied, as in the app. A query the read-only check rejects counts as a wrong answer.

## The questions

100 questions, 25 in each category. `build_questions.py` writes them to `questions.json`.

| Category | What it means here |
|---|---|
| Single hop | One record or one relationship. No aggregation. |
| Multihop | Two relationships, or one relationship with a filter at each end. |
| Aggregation | Counts, sums, averages, thresholds on counts, top one. |
| Ambiguous fields | The answer depends on picking the right field, unit, or type. ACV is stored in millions. Estimated ACV and project value are stored in dollars. All three are stored as text. `is_active` is the text `true` or `false`. |

Rules used to build the set:

1. Every question comes from a template. There are 40 templates.
2. Companies, contacts, projects, cities, stages, and job titles are picked by a random draw with a fixed seed (42). Nobody picks them by hand, and the draw does not look at which companies have duplicates.
3. Questions use the golden company name.
4. A contact or project is only asked about by name if that name belongs to exactly one golden record.
5. Every true answer has between 1 and 50 rows. The prompt tells the model to prefer `LIMIT 50`, and an empty true answer would let a broken query pass.
6. "Top" questions are only asked where the golden data has no tie at the cut.
7. Each question has a gold Cypher query, a reference query fixed before the model ran. The true answer is that query's result on the golden graph.

The questions and the scoring rules were fixed before the model was run. The question texts and the model's queries were not changed after seeing results. Two corrections were made after checking the first scoring by hand. Both are listed under "Checked result by result" below.

## Scoring

The code is in `scoring.py`. Run `python eval/scoring.py` to test it.

Main rule (lenient). A generated result is correct when some choice of its columns, one per gold column, gives the same set of rows as the true answer.

- Column names, column order, extra columns, and row order are ignored.
- Duplicate rows are ignored.
- A spelling variant of a company name counts as that company's golden name.
- Numbers match as numbers, also when one side returns them as text.
- A column of lists (`collect`) may be unwound into rows first, but only when that column is one of the columns being compared.

This rule is chosen to favor the raw setup. A raw answer is not marked wrong for listing a company twice or for using another spelling of its name. It is marked wrong only when a fact is wrong: a wrong number, a missing row, an extra row, or one company split into rows with different values.

Second rule (strict). The same, but duplicate rows count as errors and a name variant is a different name. It is reported next to the main rule.

A third line is reported for reference: the gold queries run on the raw graph. That is the best any query writer could do on raw data. The gap between it and 100 is caused by the data alone, not by the model.

## Results

Run of 2026-12-23. `llama3.2` (Ollama model digest `a80c4f17acd5`), temperature 0, seed 42. Neo4j 2026.11.0 on a laptop. One query per question, run on both graphs.

Main rule (lenient):

| Setup | Single hop | Multihop | Aggregation | Ambiguous fields | Overall |
|---|---|---|---|---|---|
| Model's queries on raw records | 15 of 25 | 10 of 25 | 9 of 25 | 13 of 25 | 47 of 100 |
| Model's queries on golden records | 20 of 25 | 16 of 25 | 22 of 25 | 19 of 25 | 77 of 100 |
| Gold queries on raw records | 20 of 25 | 14 of 25 | 11 of 25 | 18 of 25 | 63 of 100 |

Strict rule:

| Setup | Single hop | Multihop | Aggregation | Ambiguous fields | Overall |
|---|---|---|---|---|---|
| Model's queries on raw records | 9 of 25 | 5 of 25 | 7 of 25 | 3 of 25 | 24 of 100 |
| Model's queries on golden records | 16 of 25 | 9 of 25 | 22 of 25 | 11 of 25 | 58 of 100 |
| Gold queries on raw records | 18 of 25 | 10 of 25 | 9 of 25 | 10 of 25 | 47 of 100 |

The same 100 queries on the two graphs, main rule:

- Right on both: 47
- Right on golden, wrong on raw: 30
- Wrong on golden, right on raw: 0
- Wrong on both: 23

Why the 23 were wrong on golden records. All 23 are faults in the query. None is an invented fact.

| Fault | Questions | Count |
|---|---|---|
| Returned whole project records, not names, against the prompt's own rule | MH-01 to MH-05 | 5 |
| Wrong unit: compared ACV, stored in millions, with a number in dollars. Zero rows came back | AF-01 to AF-04 | 4 |
| Wrong pattern: asked for a project the question did not need, or matched contact to contact | SH-03, SH-07, SH-08, SH-09 | 4 |
| `OPTIONAL MATCH` used where a filter was needed, so extra companies came back | MH-19 to MH-22 | 4 |
| Ranking question with no `ORDER BY` and `LIMIT`. All 30 companies came back | AF-22, AF-24 | 2 |
| `sum` or `avg` on a number stored as text. Neo4j refused the query | AG-24, AG-25 | 2 |
| Cypher syntax error | SH-12, AG-21 | 2 |

Why answers were wrong on raw records. In the 30 that flipped, the same query that was right on golden records returned a wrong fact on raw records: a count that included duplicates, one company split into rows with partial counts, projects or contacts missing because they hang on another copy of the company, or two copies of a record that disagree. In 29 of the 30 the gold query is wrong on raw records too, so the data causes the error, not the query. In the other one (AG-03) the model grouped by company record and got two partial counts.

## Checked result by result

After the first scoring, all 100 results on the golden graph were read against the query and the true answer. So were the raw results for the 30 questions that flipped and for the 18 that were counted right with rows that differ from the golden run.

Two corrections came out of that. The first scoring is kept in `results/summary_before_hand_check.md`.

1. A scoring gap. Unwinding a list column drops rows whose list is empty. In MH-22 that removed two wrong companies from the answer through a column that was not being compared, and the answer was counted as right on both graphs. Unwinding is now allowed only on a column that is being compared. Effect: golden 78 to 77, raw 48 to 47.
2. Four gold ranking queries (AF-22 to AF-25) did not skip empty values. In Cypher a missing number sorts first in descending order, so on the raw graph an empty copy of a company won "highest". The gold queries now skip empty values. The true answers did not change. Effect: only the gold-queries-on-raw line, 61 to 63.

One judgment call to know about. In MH-01 to MH-05 the model returned whole project records instead of project names. The prompt tells it not to, and the rule compares values, so these are marked wrong on both graphs. The records do contain the right projects on the golden graph. If a whole record counted as its name, the scores would be golden 82 and raw 49. The reported numbers use the rule as written, which gives the smaller gap.

The lenient rule is generous to the raw graph. Example: for "Which companies have 2 or more projects?" the raw graph returned 28 rows for 19 real companies, several with wrong counts. Only the company names are compared, duplicates are ignored, and name variants are mapped, so it is counted as right.

## How to run

You need Python with `pandas`, `neo4j`, and `ollama`, a local Neo4j, and Ollama with `llama3.2` pulled.

> **Warning.** The loader deletes everything in the target database before loading. `run_eval.py` refuses any Neo4j that is not on this machine and needs the `--clear-local-db` flag. Use a local database that holds nothing else.

```bash
export NEO4J_PASSWORD=...            # your local database password
python eval/build_questions.py       # writes eval/questions.json
python eval/scoring.py               # tests the scoring rules
python eval/run_eval.py build-data   # builds both sets of loader files
python eval/run_eval.py check-gold --clear-local-db
python eval/run_eval.py generate     # 100 model calls, saved to results/generated.json
python eval/run_eval.py run --clear-local-db
python eval/run_eval.py score        # writes results/summary.md
```

## Files in results/

| File | Content |
|---|---|
| `summary.md` | The score tables. |
| `summary_before_hand_check.md` | The score tables from the first scoring, before the two corrections. |
| `scores.json` | The same numbers, plus graph sizes, model, and settings. |
| `per_question.csv` | One line per question: right or wrong in each setup, and the generated query. |
| `generated.json` | The model's raw output and the query taken from it, per question. |
| `truth.json` | The true answer for each question. |
| `run_golden.json`, `run_raw.json` | Every result table, for the gold query and the generated query, on each graph. |

## A check with no model and no database

`raw_vs_golden_check.py` reads the two raw CSV files and nothing else. For the question "which companies have two or more active projects" it counts what a correct query returns on golden records and on raw rows.

```bash
python eval/raw_vs_golden_check.py raw_data/Companies.csv raw_data/Projects.csv
```

Result on the sample data: 19 companies on golden records. On raw rows, 25 rows come back, and 13 of the 19 companies are missing, split, or carry the wrong count.

## Limits

- One model, one prompt, one run. A second run with other sampling settings would give somewhat different numbers.
- Synthetic data. The duplicates were generated, so they are cleaner than real ones. Real duplicate rates and real name variants differ.
- 25 questions per category is a small sample. One question is 4 points.
- Templates make the wording regular. Real users phrase questions in more ways.
- Execution accuracy only. A query can be right for the wrong reason, and the short text summary the app writes is not scored.
- No vector RAG baseline. This evaluation compares the same Text2Cypher system on two versions of the data.

## How this was built

The harness code, the question templates, and the gold queries were drafted with an AI coding assistant (Claude) and run on the author's laptop. The assistant also did the result-by-result check described above. Everything needed to repeat that check is in `results/per_question.csv` and the two run files.
