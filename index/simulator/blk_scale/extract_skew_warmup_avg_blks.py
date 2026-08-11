import argparse
import csv
import re
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT = SCRIPT_DIR / "skew_data_spa.log"
DEFAULT_OUTPUT = SCRIPT_DIR / "skew_spa_avg_blks.csv"
PROCESSING_PATTERN = re.compile(
    r"processing file \d+/\d+, workload \d+/\d+: (.+?\.parquet), (uniform_point|uniform_range),"
)
WARMUP_PATTERN = re.compile(r"SPA warmup average scanned blocks per query: ([0-9.eE+-]+)")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Extract SPA warmup average scanned blocks per query from skew_data.log."
    )
    parser.add_argument("input", nargs="?", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT)
    return parser.parse_args()


def alpha_from_stem(stem):
    if not stem.startswith("alpha_"):
        raise ValueError(f"unexpected parquet file name: {stem}.parquet")
    return stem[len("alpha_"):].replace("_", ".")


def extract_rows(log_path):
    rows = []
    current = None
    with log_path.open("r", encoding="UTF-8") as log:
        for line_number, line in enumerate(log, start=1):
            processing_match = PROCESSING_PATTERN.search(line)
            if processing_match:
                parquet_path, workload_type = processing_match.groups()
                parquet_file = Path(parquet_path).name
                current = {
                    "parquet_file": parquet_file,
                    "alpha": alpha_from_stem(Path(parquet_file).stem),
                    "workload_type": workload_type,
                }
                continue

            warmup_match = WARMUP_PATTERN.search(line)
            if not warmup_match:
                continue
            if current is None:
                raise ValueError(f"warmup value at line {line_number} has no processing context")
            rows.append(
                {
                    **current,
                    "spa_warmup_average_scanned_blocks_per_query": warmup_match.group(1),
                }
            )
            current = None
    return rows


def validate_rows(rows):
    if len(rows) != 22:
        raise ValueError(f"expected 22 rows, extracted {len(rows)}")
    workloads_by_file = {}
    for row in rows:
        workloads_by_file.setdefault(row["parquet_file"], set()).add(row["workload_type"])
    expected_workloads = {"uniform_point", "uniform_range"}
    invalid = {
        parquet_file: sorted(workloads)
        for parquet_file, workloads in workloads_by_file.items()
        if workloads != expected_workloads
    }
    if len(workloads_by_file) != 11 or invalid:
        raise ValueError(
            f"expected 11 parquet files with uniform_point and uniform_range, got {workloads_by_file}"
        )


def write_csv(rows, output_path):
    fieldnames = [
        "parquet_file",
        "alpha",
        "workload_type",
        "spa_warmup_average_scanned_blocks_per_query",
    ]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="UTF-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main():
    args = parse_args()
    input_path = args.input.resolve()
    output_path = args.output.resolve()
    rows = extract_rows(input_path)
    validate_rows(rows)
    write_csv(rows, output_path)
    print(f"wrote {len(rows)} rows to {output_path}")


if __name__ == "__main__":
    main()
