import argparse
import csv
import json
import os
import time
import traceback
from bisect import bisect_left
from contextlib import redirect_stderr, redirect_stdout
from multiprocessing import Process, Queue, cpu_count

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "../../.."))


DATASETS = {
    "storesales": {
        "dataset_name": "storesales",
        "datasetdir": "/mydata/bigdata/data/StoreSales/",
        "column": "ss_ticket_number",
        "workloads": [
            ("uniform_range", "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_range.workload"),
            ("uniform_point", "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_point.workload"),
            ("cluster_range", "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware.workload"),
            ("cluster_point", "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware_point.workload"),
            ("cluster_mix", "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload"),
            ("uniform_mix", "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload"),
        ],
    },
    "wiki": {
        "dataset_name": "wiki",
        "datasetdir": "/mydata/bigdata/data/Wikipedia/",
        "column": "pagecount",
    },
    "maps": {
        "dataset_name": "maps",
        "datasetdir": "/mydata/bigdata/data/Maps/",
        "column": "lon",
    },
}

WORKLOADS = [
    ("uniform_range", "./prelogs/my_new1/uniform/test/{prefix}_uniform_range_test.workload"),
    ("uniform_point", "./prelogs/my_new1/uniform/test/{prefix}_uniform_point_test.workload"),
    ("cluster_range", "./prelogs/my_new1/cluster/test/{prefix}_workloadAware_range_test.workload"),
    ("cluster_point", "./prelogs/my_new1/cluster/test/{prefix}_workloadAware_point_test.workload"),
    ("cluster_mix", "./prelogs/my_new1/mix/test/{prefix}_cluster_mix_test.workload"),
    ("uniform_mix", "./prelogs/my_new1/mix/test/{prefix}_uniform_mix_test.workload"),
]


def resolve_path(path):
    if os.path.isabs(path):
        return path
    return os.path.abspath(os.path.join(SCRIPT_DIR, path))


def parse_int_token(value):
    value = value.strip()
    try:
        return int(value)
    except ValueError:
        return int(float(value))


def parse_workload_queries(workload_file):
    queries = []
    with open(workload_file, "r", encoding="UTF-8") as workload:
        for line in workload:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("range:"):
                values = line.split(":", 1)[1].split(",")
                if len(values) < 2:
                    continue
                start = parse_int_token(values[0])
                end = parse_int_token(values[1])
                queries.append((min(start, end), max(start, end)))
            elif line.startswith("point:"):
                value = parse_int_token(line.split(":", 1)[1].split(",")[0])
                queries.append((value, value))
    return queries


def coerce_scalar(value):
    if hasattr(value, "as_py"):
        value = value.as_py()
    if value is None:
        return None
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
        try:
            return int(value)
        except ValueError:
            return None
    return int(value)


def list_data_files(datasetdir, max_files, file_offset):
    files = sorted(os.listdir(datasetdir))[file_offset:]
    if max_files is not None:
        files = files[:max_files]
    result = []
    for name in files:
        path = os.path.join(datasetdir, name)
        if os.path.isfile(path):
            result.append(path)
    return result


def block_key(file, row_group_index):
    return "{}-{}".format(file, row_group_index)


def load_block_values(datasetdir, column, max_files, file_offset):
    import pyarrow.parquet as pp

    blocks = []
    loaded_values = 0
    files = list_data_files(datasetdir, max_files, file_offset)
    for file in files:
        parquet_file = pp.ParquetFile(file)
        schema_names = list(parquet_file.schema_arrow.names)
        if column not in schema_names:
            raise ValueError("column {} not found in {}".format(column, file))
        for row_group_index in range(parquet_file.num_row_groups):
            row_group = parquet_file.read_row_group(row_group_index, columns=[column]).column(column)
            values = sorted(value for value in {coerce_scalar(value) for value in row_group} if value is not None)
            loaded_values += len(values)
            blocks.append((block_key(file, row_group_index), values))
    return blocks, loaded_values


def values_match_range(values, low, high):
    pos = bisect_left(values, low)
    return pos < len(values) and values[pos] <= high


def evaluate_workload(blocks, workload_file):
    queries = parse_workload_queries(workload_file)
    total_blocks = 0
    query_count = len(queries)
    start_time = time.time()
    for low, high in queries:
        query_blocks = 0
        for _, values in blocks:
            if values_match_range(values, low, high):
                query_blocks += 1
        total_blocks += query_blocks
    elapsed = time.time() - start_time
    avg_blocks = total_blocks / query_count if query_count else 0
    return {
        "query_count": query_count,
        "avg_blocks": avg_blocks,
        "evaluation_time_seconds": elapsed,
    }


def write_workload_log(log_file, result):
    os.makedirs(os.path.dirname(log_file), exist_ok=True)
    with open(log_file, "w", encoding="UTF-8") as log:
        for key in sorted(result.keys()):
            log.write("{}={}\n".format(key, result[key]))


def write_summary_csv(summary_file, rows):
    os.makedirs(os.path.dirname(summary_file), exist_ok=True)
    fieldnames = [
        "dataset",
        "column",
        "workload",
        "workload_file",
        "query_count",
        "total_blocks",
        "avg_blocks",
        "avg_blocks_ratio",
        "load_time_seconds",
        "evaluation_time_seconds",
        "status",
        "error",
    ]
    with open(summary_file, "w", encoding="UTF-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key, "") for key in fieldnames})


def dataset_workload_paths(dataset_key):
    patterns = DATASETS[dataset_key].get("workloads", WORKLOADS)
    return [(name, resolve_path(pattern.format(prefix=dataset_key))) for name, pattern in patterns]


def run_dataset(dataset_key, config, workload_filter, max_files, file_offset, run_root, queue):
    dataset_name = config["dataset_name"]
    dataset_dir = config["datasetdir"]
    column = config["column"]
    dataset_run_dir = os.path.join(run_root, dataset_name)
    dataset_log_file = os.path.join(dataset_run_dir, "dataset.log")
    rows = []
    try:
        os.makedirs(dataset_run_dir, exist_ok=True)
        with open(dataset_log_file, "w", encoding="UTF-8") as dataset_log:
            with redirect_stdout(dataset_log), redirect_stderr(dataset_log):
                print("dataset={}".format(dataset_name), flush=True)
                print("datasetdir={}".format(dataset_dir), flush=True)
                print("column={}".format(column), flush=True)
                print("max_files={}".format(max_files), flush=True)
                print("file_offset={}".format(file_offset), flush=True)
                start_load = time.time()
                blocks, loaded_values = load_block_values(dataset_dir, column, max_files, file_offset)
                load_time = time.time() - start_load
                row_group_count = len(blocks)
                print("total_blocks={}".format(row_group_count), flush=True)
                print("loaded_blocks={}".format(len(blocks)), flush=True)
                print("loaded_distinct_values={}".format(loaded_values), flush=True)
                print("load_time_seconds={}".format(load_time), flush=True)
                for workload_name, workload_file in dataset_workload_paths(dataset_key):
                    if workload_filter and workload_name not in workload_filter:
                        continue
                    workload_log_file = os.path.join(dataset_run_dir, workload_name, "run.log")
                    row = {
                        "dataset": dataset_name,
                        "column": column,
                        "workload": workload_name,
                        "workload_file": workload_file,
                        "total_blocks": row_group_count,
                        "load_time_seconds": load_time,
                    }
                    try:
                        print("start workload={}".format(workload_name), flush=True)
                        metrics = evaluate_workload(blocks, workload_file)
                        row.update(metrics)
                        row["avg_blocks_ratio"] = metrics["avg_blocks"] / row_group_count if row_group_count else 0
                        row["status"] = "ok"
                        row["error"] = ""
                        write_workload_log(workload_log_file, row)
                        print("finish workload={} avg_blocks={} avg_blocks_ratio={}".format(workload_name, row["avg_blocks"], row["avg_blocks_ratio"]), flush=True)
                    except Exception:
                        row["status"] = "failed"
                        row["error"] = traceback.format_exc()
                        write_workload_log(workload_log_file, row)
                        print(row["error"], flush=True)
                    rows.append(row)
        write_summary_csv(os.path.join(dataset_run_dir, "summary.csv"), rows)
        queue.put({"dataset": dataset_name, "status": "ok", "rows": rows})
    except Exception:
        error = traceback.format_exc()
        os.makedirs(dataset_run_dir, exist_ok=True)
        with open(dataset_log_file, "a", encoding="UTF-8") as dataset_log:
            dataset_log.write(error)
        queue.put({"dataset": dataset_name, "status": "failed", "rows": rows, "error": error})


def parse_csv_values(value, valid_values):
    if value == "all":
        return set(valid_values)
    result = set(item.strip() for item in value.split(",") if item.strip())
    invalid = sorted(result - set(valid_values))
    if invalid:
        raise ValueError("invalid values: {}".format(",".join(invalid)))
    return result


def run_processes(tasks, max_workers):
    queue = Queue()
    pending = list(tasks)
    running = []
    results = []
    failed = False
    while pending or running:
        while pending and len(running) < max_workers:
            args = pending.pop(0)
            process = Process(target=run_dataset, args=(*args, queue))
            process.start()
            running.append((process, args[0]))
            print("started dataset {} pid {}".format(args[0], process.pid), flush=True)
        next_running = []
        for process, dataset_key in running:
            process.join(timeout=0.2)
            if process.is_alive():
                next_running.append((process, dataset_key))
            else:
                print("finished dataset {} exit code {}".format(dataset_key, process.exitcode), flush=True)
                if process.exitcode != 0:
                    failed = True
        running = next_running
    while not queue.empty():
        result = queue.get()
        results.append(result)
        if result.get("status") != "ok":
            failed = True
    return results, failed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-root", default=os.path.join(SCRIPT_DIR, "true_block_scan_outputs"))
    parser.add_argument("--datasets", default="all")
    parser.add_argument("--workloads", default="all")
    parser.add_argument("--max-files", type=int, default=10)
    parser.add_argument("--file-offset", type=int, default=0)
    parser.add_argument("--workers", type=int, default=min(18, cpu_count()))
    args = parser.parse_args()

    dataset_keys = parse_csv_values(args.datasets, DATASETS.keys())
    workload_names = [name for name, _ in WORKLOADS]
    workload_filter = parse_csv_values(args.workloads, workload_names)
    run_root = os.path.abspath(args.run_root)
    os.makedirs(run_root, exist_ok=True)

    tasks = [
        (dataset_key, DATASETS[dataset_key], workload_filter, args.max_files, args.file_offset, run_root)
        for dataset_key in DATASETS.keys()
        if dataset_key in dataset_keys
    ]
    results, failed = run_processes(tasks, max(1, args.workers))
    rows = []
    for result in results:
        rows.extend(result.get("rows", []))
    write_summary_csv(os.path.join(run_root, "summary.csv"), rows)
    with open(os.path.join(run_root, "summary.json"), "w", encoding="UTF-8") as output:
        json.dump(rows, output, indent=2, ensure_ascii=False)
    print("summary csv {}".format(os.path.join(run_root, "summary.csv")), flush=True)
    print("summary json {}".format(os.path.join(run_root, "summary.json")), flush=True)
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
