import ast
import csv
import os
import re


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_CSV = os.path.join(BASE_DIR, "spa_run_log_summary.csv")

FIELDNAMES = [
    "log_file",
    "category",
    "run_name",
    "dataset",
    "column",
    "initialization_time",
    "warmup_time",
    "indexsize",
    "spa_avg_blks",
    "avg_blks_ratio",
    "search_time",
]


def find_run_logs(base_dir):
    run_logs = []
    for root, _, files in os.walk(base_dir):
        if "run.log" in files:
            run_logs.append(os.path.join(root, "run.log"))
    return sorted(run_logs)


def parse_float(pattern, text):
    match = re.search(pattern, text)
    if match:
        return match.group(1)
    return ""


def parse_summary(text):
    for marker in ("summary is ", "spa summary after train is "):
        if marker in text:
            summary_text = text.split(marker, 1)[1].strip()
            try:
                return ast.literal_eval(summary_text)
            except (SyntaxError, ValueError):
                return {}
    return {}


def parse_run_log(log_file):
    rel_path = os.path.relpath(log_file, BASE_DIR)
    parts = rel_path.split(os.sep)
    row = {
        "log_file": rel_path,
        "category": parts[0] if len(parts) > 1 else "",
        "run_name": parts[1] if len(parts) > 2 else os.path.basename(os.path.dirname(log_file)),
        "dataset": "",
        "column": "",
        "initialization_time": "",
        "warmup_time": "",
        "indexsize": "",
        "spa_avg_blks": "",
        "avg_blks_ratio": "",
        "search_time": "",
    }

    with open(log_file, "r", encoding="UTF-8") as log:
        for line in log:
            value = parse_float(r"spa metadata initialization time is ([0-9.eE+-]+) s", line)
            if value:
                row["initialization_time"] = value
                continue

            value = parse_float(r"spa train warmup time is ([0-9.eE+-]+) s", line)
            if value:
                row["warmup_time"] = value
                continue

            if "spa summary after train is" in line:
                summary = parse_summary(line)
                if summary.get("indexsize"):
                    row["indexsize"] = summary["indexsize"]
                continue

            if "spa avg blks is" in line:
                match = re.search(r"for dataset (.*?), column (.*?), spa avg blks is", line)
                if match:
                    row["dataset"] = match.group(1)
                    row["column"] = match.group(2)
                row["spa_avg_blks"] = parse_float(r"spa avg blks is ([0-9.eE+-]+)", line)
                row["avg_blks_ratio"] = parse_float(r"avg blks ratio is ([0-9.eE+-]+)", line)
                row["search_time"] = parse_float(r"search time is ([0-9.eE+-]+)", line)
                summary = parse_summary(line)
                if summary.get("indexsize"):
                    row["indexsize"] = summary["indexsize"]

    return row


def write_csv(rows, output_csv):
    with open(output_csv, "w", encoding="UTF-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)


def main():
    run_logs = find_run_logs(BASE_DIR)
    rows = [parse_run_log(log_file) for log_file in run_logs]
    write_csv(rows, OUTPUT_CSV)
    print(f"found {len(run_logs)} run.log files")
    print(f"wrote {len(rows)} rows to {OUTPUT_CSV}")


if __name__ == "__main__":
    main()
