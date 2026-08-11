import argparse
import csv
import re
from pathlib import Path


TARGET_LABELS = {"1e-05", "0.0001", "0.001", "point"}
INIT_RE = re.compile(r"spa metadata initialization time is (?P<value>[\d.eE+-]+) s")
WARMUP_RE = re.compile(r"spa train warmup time is (?P<value>[\d.eE+-]+) s")
METRIC_RE = re.compile(
    r"for dataset (?P<dataset>.*?), column (?P<column>.*?), (?P<label>1e-05|0\.0001|0\.001|point) rangesearch, "
    r"spa avg blks is (?P<spa_avg_blks>[\d.eE+-]+), avg blks ratio is (?P<avg_blks_ratio>[\d.eE+-]+), "
    r"search time is (?P<search_time>[\d.eE+-]+)"
)


def normalize_path(path):
    return Path(str(path).replace("\\", "/"))


def dataset_name(dataset_path):
    parts = [part for part in Path(dataset_path).parts if part]
    return parts[-1] if parts else ""


def parse_log(log_path, root):
    rows = []
    initialization_time = ""
    warmup_time = ""
    for line_number, line in enumerate(log_path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
        init_match = INIT_RE.search(line)
        if init_match:
            initialization_time = init_match.group("value")

        warmup_match = WARMUP_RE.search(line)
        if warmup_match:
            warmup_time = warmup_match.group("value")

        match = METRIC_RE.search(line)
        if not match:
            continue

        data = match.groupdict()
        if data["label"] not in TARGET_LABELS:
            continue

        rows.append(
            {
                "dataset_name": dataset_name(data["dataset"]),
                "case": log_path.parent.name,
                "log_path": log_path.relative_to(root).as_posix(),
                "line_number": line_number,
                "dataset_path": data["dataset"],
                "column": data["column"],
                "initialization_time_s": initialization_time,
                "warmup_time_s": warmup_time,
                "range_type": data["label"],
                "spa_avg_blks": data["spa_avg_blks"],
                "avg_blks_ratio": data["avg_blks_ratio"],
                "search_time_s": data["search_time"],
            }
        )

    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=Path(__file__).resolve().parent)
    parser.add_argument("--output", default="spa_range_log_summary.csv")
    args = parser.parse_args()

    root = normalize_path(args.root).resolve()
    output_path = normalize_path(args.output)
    if not output_path.is_absolute():
        output_path = root / output_path

    rows = []
    for path in sorted(root.glob("**/run.log")):
        rows.extend(parse_log(path, root))

    fieldnames = [
        "dataset_name",
        "case",
        "log_path",
        "line_number",
        "dataset_path",
        "column",
        "initialization_time_s",
        "warmup_time_s",
        "range_type",
        "spa_avg_blks",
        "avg_blks_ratio",
        "search_time_s",
    ]

    with output_path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"wrote {len(rows)} rows to {output_path}")


if __name__ == "__main__":
    main()
