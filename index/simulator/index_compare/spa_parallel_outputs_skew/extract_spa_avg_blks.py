import argparse
import csv
import os
import re


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_OUTPUT = os.path.join(BASE_DIR, "spa_avg_blks_summary.csv")
SPA_AVG_BLKS_PATTERN = re.compile(r"spa avg blks is ([0-9.eE+-]+)")


def parse_args():
    parser = argparse.ArgumentParser(description="Extract spa avg blks from run.log files.")
    parser.add_argument("-o", "--output", default=DEFAULT_OUTPUT, help="Output CSV path.")
    return parser.parse_args()


def find_run_logs():
    run_logs = []
    for root, _, files in os.walk(BASE_DIR):
        if "run.log" in files:
            run_logs.append(os.path.join(root, "run.log"))
    return sorted(run_logs)


def parse_dataset_name(dataset_name):
    match = re.fullmatch(r"(.+)_alpha_([0-9]+(?:_[0-9]+)*)_(uniform_point|uniform_range)", dataset_name)
    if not match:
        return "", "", ""
    dataset, alpha_text, workload_type = match.groups()
    return dataset, alpha_text.replace("_", "."), workload_type


def extract_spa_avg_blks(log_file):
    value = None
    with open(log_file, "r", encoding="UTF-8") as log:
        for line in log:
            match = SPA_AVG_BLKS_PATTERN.search(line)
            if match:
                value = match.group(1)
    return value


def build_rows():
    rows = []
    skipped = []
    for log_file in find_run_logs():
        spa_avg_blks = extract_spa_avg_blks(log_file)
        if spa_avg_blks is None:
            skipped.append(os.path.relpath(log_file, BASE_DIR))
            continue
        relative_path = os.path.relpath(log_file, BASE_DIR)
        parts = relative_path.split(os.sep)
        dataset_name = parts[0] if len(parts) >= 3 else ""
        run_name = parts[-2] if len(parts) >= 2 else ""
        dataset, alpha, workload_type = parse_dataset_name(dataset_name)
        rows.append(
            {
                "dataset_name": dataset_name,
                "dataset": dataset,
                "alpha": alpha,
                "workload_type": workload_type,
                "run_name": run_name,
                "spa_avg_blks": spa_avg_blks,
                "log_file": relative_path,
            }
        )
    rows.sort(key=lambda row: (row["dataset"], float(row["alpha"]) if row["alpha"] else float("inf"), row["workload_type"], row["dataset_name"]))
    return rows, skipped


def write_csv(rows, output_file):
    fieldnames = ["dataset_name", "dataset", "alpha", "workload_type", "run_name", "spa_avg_blks", "log_file"]
    with open(output_file, "w", encoding="UTF-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main():
    args = parse_args()
    output_file = os.path.abspath(args.output)
    rows, skipped = build_rows()
    write_csv(rows, output_file)
    print(f"wrote {len(rows)} rows to {output_file}")
    if skipped:
        print(f"skipped {len(skipped)} run.log files without spa avg blks")


if __name__ == "__main__":
    main()
