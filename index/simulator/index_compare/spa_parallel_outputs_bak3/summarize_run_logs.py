import argparse
import csv
import re
from pathlib import Path


INIT_RE = re.compile(r"spa metadata initialization time is (?P<value>[\d.eE+-]+) s")
WARMUP_RE = re.compile(r"spa train warmup time is (?P<value>[\d.eE+-]+) s")
METRIC_RE = re.compile(
    r"for dataset (?P<dataset>.*?), column (?P<column>.*?), (?:(?P<label>.*?) )?spa avg blks is (?P<spa_avg_blks>[\d.eE+-]+), "
    r"(?:(?:total blks is (?P<total_blks>[\d.eE+-]+), )?)avg blks ratio is (?P<avg_blks_ratio>[\d.eE+-]+), "
    r"search time is (?P<search_time>[\d.eE+-]+)"
)


def normalize_path(path):
    return Path(str(path).replace("\\", "/"))


def workload_type(path):
    text = path.as_posix().lower()
    if "uniform" in text:
        return "uniform"
    if "cluster" in text:
        return "cluster"
    return "unknown"


def dataset_name(dataset_path):
    parts = [part for part in Path(dataset_path).parts if part]
    return parts[-1] if parts else ""


def clean_label(label):
    return (label or "").strip().rstrip(",").strip()


def parse_log(log_path, root):
    text = log_path.read_text(encoding="utf-8", errors="replace")
    lines = text.splitlines()
    init_time = ""
    warmup_time = ""
    metrics = []

    for line_number, line in enumerate(lines, 1):
        init_match = INIT_RE.search(line)
        if init_match:
            init_time = init_match.group("value")

        warmup_match = WARMUP_RE.search(line)
        if warmup_match:
            warmup_time = warmup_match.group("value")

        metric_match = METRIC_RE.search(line)
        if metric_match:
            data = metric_match.groupdict()
            data["line_number"] = line_number
            data["label"] = clean_label(data.get("label"))
            metrics.append(data)

    kind = workload_type(log_path)
    rows = []
    for metric_index, metric in enumerate(metrics[:3], 1):
        rows.append(
            {
                "dataset_name": dataset_name(metric.get("dataset", "")),
                "workload_type": kind,
                "case": log_path.parent.name,
                "log_path": log_path.relative_to(root).as_posix(),
                "metric_index": metric_index,
                "dataset_path": metric.get("dataset", ""),
                "column": metric.get("column", ""),
                "initialization_time_s": init_time,
                "warmup_time_s": warmup_time,
                "metric_label": metric.get("label") or "summary",
                "spa_avg_blks": metric.get("spa_avg_blks", ""),
                "total_blks": metric.get("total_blks") or "",
                "avg_blks_ratio": metric.get("avg_blks_ratio", ""),
                "search_time_s": metric.get("search_time", ""),
            }
        )

    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=Path(__file__).resolve().parent)
    parser.add_argument("--output", default="spa_run_log_summary.csv")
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
        "workload_type",
        "case",
        "log_path",
        "metric_index",
        "dataset_path",
        "column",
        "initialization_time_s",
        "warmup_time_s",
        "metric_label",
        "spa_avg_blks",
        "total_blks",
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
