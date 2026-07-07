import argparse
import ast
import csv
import os
import re


FIELDNAMES = [
    "workload_type",
    "initialization_time",
    "calibration_time",
    "warmup_time",
    "indexsize",
    "spa_avg_blks",
    "avg_blks_ratio",
]


def parse_args():
    parser = argparse.ArgumentParser(description="Extract SPA metrics from log files and write CSV.")
    parser.add_argument("logs", nargs="+", help="SPA log files to parse.")
    parser.add_argument("-o", "--output", default="spa_log_summary.csv", help="Output CSV path.")
    return parser.parse_args()


def parse_workload_type(line):
    match = re.search(r"test on prelog\s+(.+?)\s*$", line)
    if not match:
        return None
    prelog = match.group(1).strip()
    name = os.path.basename(prelog)
    return os.path.splitext(name)[0]


def parse_float_after(pattern, line):
    match = re.search(pattern, line)
    if not match:
        return None
    return match.group(1)


def extract_summary(line):
    marker = "summary is "
    if marker not in line:
        return None
    text = line.split(marker, 1)[1].strip()
    try:
        return ast.literal_eval(text)
    except (SyntaxError, ValueError):
        return None


def extract_indexsize(line):
    summary = extract_summary(line)
    if not summary:
        return None
    return summary.get("indexsize")


def empty_row(log_file):
    return {
        "log_file": log_file,
        "workload_type": "",
        "initialization_time": "",
        "calibration_time": "",
        "warmup_time": "",
        "indexsize": "",
        "spa_avg_blks": "",
        "avg_blks_ratio": "",
    }


def is_complete(row):
    return any(row[field] for field in FIELDNAMES)


def parse_log_file(log_file):
    rows = []
    row = empty_row(log_file)
    with open(log_file, "r", encoding="UTF-8") as log:
        for line in log:
            workload_type = parse_workload_type(line)
            if workload_type is not None:
                if is_complete(row):
                    rows.append(row)
                row = empty_row(log_file)
                row["workload_type"] = workload_type
                continue
            value = parse_float_after(r"spa metadata initialization time is ([0-9.eE+-]+) s", line)
            if value is not None:
                row["initialization_time"] = value
                continue
            value = parse_float_after(r"calibration time is ([0-9.eE+-]+) s", line)
            if value is not None:
                row["calibration_time"] = value
                continue
            value = parse_float_after(r"spa train warmup time is ([0-9.eE+-]+) s", line)
            if value is not None:
                row["warmup_time"] = value
                continue
            if "spa avg blks is" in line and "avg blks ratio is" in line:
                value = parse_float_after(r"spa avg blks is ([0-9.eE+-]+)", line)
                if value is not None:
                    row["spa_avg_blks"] = value
                value = parse_float_after(r"avg blks ratio is ([0-9.eE+-]+)", line)
                if value is not None:
                    row["avg_blks_ratio"] = value
                indexsize = extract_indexsize(line)
                if indexsize is not None:
                    row["indexsize"] = indexsize
    if is_complete(row):
        rows.append(row)
    return rows


def main():
    args = parse_args()
    rows = []
    for log_file in args.logs:
        rows.extend(parse_log_file(log_file))
    fieldnames = ["log_file"] + FIELDNAMES
    should_write_header = not os.path.exists(args.output) or os.path.getsize(args.output) == 0
    with open(args.output, "a", encoding="UTF-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        if should_write_header:
            writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
