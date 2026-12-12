"""Replay the frozen JSONL fixtures against a Rust oracle."""

import json
import subprocess
import sys
from dataclasses import dataclass


def unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON field {key!r}")
        obj[key] = value
    return obj


@dataclass(frozen=True)
class Number:
    token: str


def unexpected_number(token):
    raise ValueError(f"expected a JSON number, got {token!r}")


def read_row(line, field, number):
    try:
        row = json.loads(
            line,
            object_pairs_hook=unique_object,
            parse_int=Number,
            parse_float=Number,
            parse_constant=unexpected_number,
        )
        keys = {"id", field, "want"} if field == "input" else {"id", field}
        if not isinstance(row, dict) or row.keys() != keys:
            raise ValueError(f"expected fields {', '.join(sorted(keys))}")
        if not isinstance(row["id"], str) or not row["id"]:
            raise ValueError("expected a nonempty string id")
        if any(not isinstance(row[key], dict) for key in keys - {"id"}):
            raise ValueError("expected object values for fields other than id")
        return row
    except ValueError as error:
        raise ValueError(f"line {number}: {error}") from error


def canonical(obj):
    if isinstance(obj, dict):
        return "{" + ",".join(json.dumps(key) + ":" + canonical(obj[key]) for key in sorted(obj)) + "}"
    if isinstance(obj, list):
        return "[" + ",".join(map(canonical, obj)) + "]"
    if isinstance(obj, Number):
        return obj.token
    return json.dumps(obj)


def run(fixture, binary):
    expected = {}
    requests = []
    with open(fixture, "rb") as source:
        for number, line in enumerate(source, 1):
            if not line.strip():
                continue
            row = read_row(line, "input", number)
            case_id = row["id"]
            if case_id in expected:
                raise ValueError(f"line {number}: duplicate fixture id {case_id!r}")
            expected[case_id] = row["want"]
            requests.append(canonical({"id": case_id, "input": row["input"]}))
    if not expected:
        raise ValueError("empty fixture")

    process = subprocess.run(
        [binary],
        input=("\n".join(requests) + "\n").encode(),
        stdout=subprocess.PIPE,
        timeout=60,
    )
    results = {}
    failures = int(process.returncode != 0)
    for number, line in enumerate(process.stdout.splitlines(), 1):
        try:
            row = read_row(line, "result", number)
            case_id = row["id"]
            if case_id not in expected or case_id in results:
                raise ValueError(f"line {number}: unexpected or duplicate id {case_id!r}")
            results[case_id] = row["result"]
        except ValueError as error:
            failures += 1
            print(f"{fixture}: {error}", file=sys.stderr)

    compared = differences = 0
    for case_id, want in expected.items():
        if case_id not in results:
            print(f"case {case_id!r}: missing result", file=sys.stderr)
            continue
        compared += 1
        recorded = canonical(want)
        actual = canonical(results[case_id])
        if recorded != actual:
            differences += 1
            print(
                f"case {case_id!r}: difference\n  recorded {recorded}\n  Rust     {actual}",
                file=sys.stderr,
            )
    skipped = len(expected) - compared
    print(
        f"{fixture}: planned={len(expected)} executed={len(results)} "
        f"compared={compared} skipped={skipped} differences={differences} "
        f"process_errors={failures}"
    )
    return 1 if skipped or differences or failures else 0


if __name__ == "__main__":
    try:
        sys.exit(run(*sys.argv[1:]))
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        sys.exit(f"golden comparison: {error}")