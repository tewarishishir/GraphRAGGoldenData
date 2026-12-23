#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""
Scoring rules for the raw-versus-golden evaluation.

A result is a table: a list of column names and a list of rows.
The true answer is the gold query's result on the golden graph.

Main rule ("lenient"). A generated result is correct when some choice of its
columns, one per gold column, gives the same set of rows as the true answer.
  - Column names and column order are ignored. Extra columns are ignored.
  - Row order is ignored.
  - Duplicate rows are ignored.
  - A spelling variant of a company name counts as that company's golden name.
  - Numbers match as numbers, also when one side returns them as text.
  - A column of lists (collect) may be unwound into rows before comparing,
    but only when that column is one of the columns being compared.

Second rule ("strict"). Same, but duplicate rows count and a name variant is a
different name.

Run this file to test the rules:

    python eval/scoring.py
"""
from collections import Counter
from itertools import permutations

MAX_COLUMNS_TRIED = 8  # a generated result wider than this is compared on its first 8 columns


def _number(value):
    return float(f"{float(value):.9g}")


def _as_number(text: str):
    try:
        number = float(text)
    except ValueError:
        return None
    if number != number or number in (float("inf"), float("-inf")):
        return None
    return _number(number)


def normalize(value, name_map=None, keep_duplicates=False):
    """Turn one cell into a hashable value that compares the way the rules say."""
    if value is None:
        return None
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        if value != value:
            return None
        return _number(value)
    if isinstance(value, str):
        text = value.strip()
        number = _as_number(text)
        if number is not None:
            return number
        if name_map:
            return name_map.get(text, text)
        return text
    if isinstance(value, (list, tuple)):
        items = [normalize(v, name_map, keep_duplicates) for v in value]
        if not keep_duplicates:
            items = list(set(items))
        return ("list", tuple(sorted(items, key=repr)))
    if isinstance(value, dict):
        items = sorted((str(k), normalize(v, name_map, keep_duplicates)) for k, v in value.items())
        return ("map", tuple(items))
    return ("other", repr(value))


def _unwound(columns, rows):
    """Yield (rows, None), then (rows with list column i unwound, i) for each list column."""
    yield rows, None
    for i in range(len(columns)):
        if any(isinstance(r[i], (list, tuple)) for r in rows):
            out = []
            for r in rows:
                if isinstance(r[i], (list, tuple)):
                    out.extend(r[:i] + [item] + r[i + 1:] for item in r[i])
                else:
                    out.append(r)
            yield out, i


def is_correct(gold, generated, *, strict=False, name_map=None) -> bool:
    """gold and generated are {"columns": [...], "rows": [[...], ...]}."""
    if not generated or "rows" not in generated or "rows" not in gold:
        return False
    names = None if strict else name_map
    gold_rows = [tuple(normalize(v, names, strict) for v in row) for row in gold["rows"]]
    want = Counter(gold_rows) if strict else set(gold_rows)
    width = len(gold["columns"])
    gen_columns = list(generated["columns"])[:MAX_COLUMNS_TRIED]
    if len(gen_columns) < width:
        return False
    for rows, unwound_column in _unwound(gen_columns, [list(r)[:MAX_COLUMNS_TRIED] for r in generated["rows"]]):
        cells = [[normalize(v, names, strict) for v in row] for row in rows]
        for chosen in permutations(range(len(gen_columns)), width):
            # Unwinding a list drops rows whose list is empty. That must not be used to
            # remove rows from the answer through a column that is not being compared.
            if unwound_column is not None and unwound_column not in chosen:
                continue
            got = [tuple(row[i] for i in chosen) for row in cells]
            if (Counter(got) if strict else set(got)) == want:
                return True
    return False


def _self_test() -> None:
    def t(columns, rows):
        return {"columns": columns, "rows": rows}

    gold = t(["company", "projects"], [["Acme LLC", 5], ["Bolt Co", 2]])
    # Column names, column order, row order, and extra columns do not matter.
    assert is_correct(gold, t(["n", "id", "name"], [[2, "x2", "Bolt Co"], [5, "x1", "Acme LLC"]]))
    # A wrong count is wrong.
    assert not is_correct(gold, t(["name", "n"], [["Acme LLC", 4], ["Bolt Co", 2]]))
    # A company split across two rows is wrong, also when the names are variants.
    split = t(["name", "n"], [["Acme LLC", 3], ["ACME", 2], ["Bolt Co", 2]])
    assert not is_correct(gold, split, name_map={"ACME": "Acme LLC"})
    # A missing row is wrong. An extra row is wrong.
    assert not is_correct(gold, t(["name", "n"], [["Acme LLC", 5]]))
    assert not is_correct(gold, t(["name", "n"], [["Acme LLC", 5], ["Bolt Co", 2], ["Cog Inc", 1]]))

    names = t(["company"], [["Acme LLC"], ["Bolt Co"]])
    dup = t(["c.name"], [["Acme LLC"], ["Acme LLC"], ["Bolt Co"]])
    variant = t(["c.name"], [["Acme LLC"], ["ACME"], ["Bolt Co"]])
    # Lenient: duplicate rows and name variants are forgiven. Strict: they are not.
    assert is_correct(names, dup) and not is_correct(names, dup, strict=True)
    assert is_correct(names, variant, name_map={"ACME": "Acme LLC"})
    assert not is_correct(names, variant, strict=True, name_map={"ACME": "Acme LLC"})
    assert not is_correct(names, variant)  # without the name map a variant is a different name
    # A collected list may be unwound into rows.
    assert is_correct(names, t(["city", "companies"], [["Austin", ["Bolt Co", "Acme LLC"]]]))
    assert is_correct(names, t(["companies"], [[["Bolt Co", "Acme LLC"]]]), strict=True)
    # An empty list in a column that is not compared must not hide a wrong row.
    padded = t(["company", "contacts"], [["Acme LLC", ["Ann"]], ["Bolt Co", ["Bob"]], ["Cog Inc", []]])
    assert not is_correct(names, padded)
    # Numbers match as numbers, also when returned as text.
    assert is_correct(t(["acv"], [["1.98"]]), t(["acv"], [[1.98]]))
    assert is_correct(t(["n"], [[5]]), t(["count"], [[5.0]]))
    assert not is_correct(t(["acv"], [["1.98"]]), t(["acv"], [[""]]))
    assert not is_correct(t(["acv"], [["1.98"]]), t(["acv"], [["1.98"], [""]]))
    # Errors and empty results.
    assert not is_correct(names, {"error": "SyntaxError"})
    assert not is_correct(names, t(["company"], []))
    assert not is_correct(names, t([], []))
    print("scoring self-test passed")


if __name__ == "__main__":
    _self_test()
