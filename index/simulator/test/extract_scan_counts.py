import argparse
import csv
import re
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT = SCRIPT_DIR / "run.log"
DEFAULT_OUTPUT = SCRIPT_DIR / "scan_counts.csv"
DEFAULT_SUMMARY_OUTPUT = SCRIPT_DIR / "scan_count_group_averages.csv"
RESULT_COUNT = 100
HALF_COUNT = 50
SCAN_COUNT_PATTERN = re.compile(
    r"query_index\s*:\s*(\d+),\s*range\s*:\s*(-?\d+)\s*-\s*(-?\d+),\s*scan_count\s*:\s*(\d+)"
)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Extract query ranges and scan_count values from a SPA run log."
    )
    parser.add_argument("input", nargs="?", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--summary-output", type=Path, default=DEFAULT_SUMMARY_OUTPUT)
    return parser.parse_args()


def extract_rows(log_path):
    rows = []
    with log_path.open("r", encoding="UTF-8") as log:
        for line_number, line in enumerate(log, start=1):
            match = SCAN_COUNT_PATTERN.search(line)
            if not match:
                continue
            query_index, range_start, range_end, scan_count = match.groups()
            rows.append(
                {
                    "query_index": query_index,
                    "range_start": range_start,
                    "range_end": range_end,
                    "scan_count": scan_count,
                    "line_number": line_number,
                }
            )
    return rows


def write_csv(rows, output_path):
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "query_index",
        "range_start",
        "range_end",
        "scan_count",
        "line_number",
    ]
    with output_path.open("w", encoding="UTF-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def calculate_group_averages(rows):
    if len(rows) != RESULT_COUNT:
        raise ValueError(f"expected {RESULT_COUNT} scan_count values, extracted {len(rows)}")

    first_rows = rows[:HALF_COUNT]
    last_rows = rows[HALF_COUNT:]
    return [
        {
            "data_type": "first_50",
            "count": len(first_rows),
            "average": sum(int(row["scan_count"]) for row in first_rows)
            / len(first_rows),
        },
        {
            "data_type": "last_50",
            "count": len(last_rows),
            "average": sum(int(row["scan_count"]) for row in last_rows)
            / len(last_rows),
        },
    ]


def write_group_averages(summaries, output_path):
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["data_type", "count", "average"]
    with output_path.open("w", encoding="UTF-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(summaries)


def main():
    args = parse_args()
    input_path = args.input.resolve()
    output_path = args.output.resolve()
    summary_output_path = args.summary_output.resolve()
    rows = extract_rows(input_path)
    write_csv(rows, output_path)
    summaries = calculate_group_averages(rows)
    write_group_averages(summaries, summary_output_path)
    print(f"extracted {len(rows)} scan_count values")
    print(f"wrote {output_path}")
    print(f"wrote {summary_output_path}")
    for summary in summaries:
        print(f"{summary['data_type']}: count = {summary['count']}, average = {summary['average']:.2f}")


if __name__ == "__main__":
    main()
