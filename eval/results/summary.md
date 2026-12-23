# Results

Model: llama3.2 (digest a80c4f17acd55265feec403c7aef86be0c25983ab279d83f3bcd3abbcb5b8b72), options {'temperature': 0, 'seed': 42}.
Queries generated at 2026-12-23T16:26:22+00:00. One query per question, run on both graphs.
Graphs: golden {'Company': 30, 'Project': 138, 'Contact': 400, 'PARTICIPATES_IN': 138, 'EMPLOYS': 400}; raw {'Company': 50, 'Project': 150, 'Contact': 400, 'PARTICIPATES_IN': 150, 'EMPLOYS': 400}.

## Main rule (lenient): duplicate rows and company name variants are not counted as errors

| Setup | Single hop | Multihop | Aggregation | Ambiguous fields | Overall |
|---|---|---|---|---|---|
| Model's queries on raw records | 15 of 25 | 10 of 25 | 9 of 25 | 13 of 25 | 47 of 100 |
| Model's queries on golden records | 20 of 25 | 16 of 25 | 22 of 25 | 19 of 25 | 77 of 100 |
| Gold queries on raw records | 20 of 25 | 14 of 25 | 11 of 25 | 18 of 25 | 63 of 100 |

## Strict rule: duplicate rows and name variants count as errors

| Setup | Single hop | Multihop | Aggregation | Ambiguous fields | Overall |
|---|---|---|---|---|---|
| Model's queries on raw records | 9 of 25 | 5 of 25 | 7 of 25 | 3 of 25 | 24 of 100 |
| Model's queries on golden records | 16 of 25 | 9 of 25 | 22 of 25 | 11 of 25 | 58 of 100 |
| Gold queries on raw records | 18 of 25 | 10 of 25 | 9 of 25 | 10 of 25 | 47 of 100 |

## Same query, two graphs (main rule)

- Right on both: 47
- Right on golden, wrong on raw: 30
- Wrong on golden, right on raw: 0
- Wrong on both: 23

Generated queries that failed to run: golden 4, raw 4. Rejected by the read-only check: 0.
