import argparse
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
import json
from pathlib import Path
import random
import sys
import time
import traceback

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

WORKLOAD_TYPES = (
    "maps_uniform_point",
    "maps_uniform_range",
    "maps_cluster_point",
    "maps_cluster_range",
)

def _parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-dir", default="/mydata/bigdata/data/Maps/")
    parser.add_argument("--column", default="lon")
    parser.add_argument("--groups", type=int, default=4)
    parser.add_argument("--seed-start", type=int, default=10)
    parser.add_argument("--train-queries", type=int, default=1000)
    parser.add_argument("--test-queries", type=int, default=100)
    parser.add_argument("--selectivity", type=float, default=0.00001)
    parser.add_argument("--max-files", type=int, default=10)
    parser.add_argument("--file-offset", type=int, default=0)
    parser.add_argument("--spa-deposit-factor", type=float, default=0.1)
    parser.add_argument("--spa-reinvest-factor", type=float, default=0.5)
    parser.add_argument("--spa-max-index-count", type=int)
    parser.add_argument("--spa-max-index-bytes", type=int, default=int(120067696 / 0.62 * 2))
    parser.add_argument("--output-dir", default="/opt/code/Sieve_Space_Allocation_my/index/simulator/index_compare/logs/")
    parser.add_argument("--skip-generation", action="store_true")
    parser.add_argument("--workloads-only", action="store_true")
    return parser.parse_args()


def _workload_paths(workload_dir, workload_type, seed):
    stem = f"{workload_type}_seed_{seed}"
    return workload_dir / f"{stem}_train.workload", workload_dir / f"{stem}_test.workload"


def _generate_workload_pair(workload_type, seed, train_path, test_path, data, args):
    from workload.gen_workload_2txt import (
        TrainPredictWorkloadWriter,
        gen_uniform_point_workload_split,
        gen_uniform_range_workload_split,
        generate_point_query_clustered,
        generate_query_clustered,
    )

    all_data, individual_data, data_size = data
    random.seed(seed)
    if workload_type == "maps_uniform_point":
        with open(train_path, "w", encoding="UTF-8") as train_file, open(test_path, "w", encoding="UTF-8") as test_file:
            gen_uniform_point_workload_split(
                train_file,
                test_file,
                all_data,
                individual_data,
                data_size,
                train_query_amount=args.train_queries,
                test_query_amount=args.test_queries,
            )
        return
    if workload_type == "maps_uniform_range":
        with open(train_path, "w", encoding="UTF-8") as train_file, open(test_path, "w", encoding="UTF-8") as test_file:
            gen_uniform_range_workload_split(
                train_file,
                test_file,
                all_data,
                individual_data,
                data_size,
                selectivities=[args.selectivity],
                train_query_amount=args.train_queries,
                test_query_amount=args.test_queries,
            )
        return
    chunk_size = args.train_queries + args.test_queries
    writer = TrainPredictWorkloadWriter(
        open(train_path, "w", encoding="UTF-8"),
        open(test_path, "w", encoding="UTF-8"),
        chunk_size=chunk_size,
        train_size=args.train_queries,
    )
    if workload_type == "maps_cluster_point":
        generate_point_query_clustered(
            writer,
            args.dataset_dir,
            args.column,
            all_data,
            individual_data,
            data_size,
            randomseed=seed,
            cluster_amount=1,
            queries_in_each_cluster=chunk_size,
        )
    else:
        generate_query_clustered(
            writer,
            args.dataset_dir,
            args.column,
            all_data,
            individual_data,
            data_size,
            selectivities=[args.selectivity],
            randomseed=seed,
            cluster_amount=1,
            queries_in_each_cluster=chunk_size,
        )
    writer.close()


def _generate_all_workloads(workload_dir, args):
    from workload.gen_workload_2txt import _obtain_data

    data = _obtain_data(
        str(Path(args.dataset_dir).expanduser().resolve()) + "/",
        args.column,
        max_files=args.max_files,
        file_offset=args.file_offset,
    )
    tasks = []
    for seed in range(args.seed_start, args.seed_start + args.groups):
        for workload_type in WORKLOAD_TYPES:
            train_path, test_path = _workload_paths(workload_dir, workload_type, seed)
            _generate_workload_pair(workload_type, seed, train_path, test_path, data, args)
            tasks.append((workload_type, seed, train_path, test_path))
    return tasks


def _load_workload_tasks(workload_dir, args):
    tasks = []
    missing = []
    for seed in range(args.seed_start, args.seed_start + args.groups):
        for workload_type in WORKLOAD_TYPES:
            train_path, test_path = _workload_paths(workload_dir, workload_type, seed)
            if not train_path.is_file() or not test_path.is_file():
                missing.extend(str(path) for path in (train_path, test_path) if not path.is_file())
            else:
                tasks.append((workload_type, seed, train_path, test_path))
    if missing:
        raise FileNotFoundError("missing workload files:\n" + "\n".join(missing))
    return tasks


def _run_logged(log_file, operation):
    started = time.time()
    succeeded = True
    with open(log_file, "w", encoding="UTF-8") as log:
        with redirect_stdout(log), redirect_stderr(log):
            print(f"started_at {datetime.now().isoformat()}", flush=True)
            try:
                operation()
            except Exception:
                traceback.print_exc()
                succeeded = False
            print(f"elapsed_seconds {time.time() - started}", flush=True)
            print(f"status {'success' if succeeded else 'failed'}", flush=True)
    return succeeded


def _run_spa(task, log_dir, args):
    from index.simulator.index_compare.workload_aware_compare_spa import build_spa, replay_workload, spa_total_row_groups

    workload_type, seed, train_path, test_path = task
    log_file = log_dir / f"{workload_type}_seed_{seed}.log"

    def operation():
        spa = build_spa(
            args.dataset_dir,
            args.column,
            max_files=args.max_files,
            file_offset=args.file_offset,
            deposit_factor=args.spa_deposit_factor,
            reinvest_factor=args.spa_reinvest_factor,
            max_index_count=args.spa_max_index_count,
            max_index_bytes=args.spa_max_index_bytes,
        )
        started = time.time()
        spa.warmup_from_workload(str(test_path), args.column)
        print(f"spa train warmup time is {time.time() - started} s")
        # print(f"spa summary after train is {spa.summary()}")
        # average_time, average_blocks = replay_workload(
        #     spa,
        #     str(test_path),
        #     args.column,
        #     datasetdir=args.dataset_dir,
        #     emit_segments=True,
        #     readonly=True,
        # )
        # total_blocks = spa_total_row_groups(spa, args.column)
        # average_blocks_ratio = average_blocks / total_blocks if total_blocks else 0
        # print(
        #     f"for dataset {args.dataset_dir}, column {args.column}, spa avg blks is {average_blocks}, "
        #     f"avg blks ratio is {average_blocks_ratio}, search time is {average_time}, summary is {spa.summary()}"
        # )

    return _run_logged(
        log_file,
        operation,
    ), log_file


def main():
    args = _parse_args()
    if args.groups <= 0:
        raise ValueError("groups must be greater than zero")
    run_name = datetime.now().strftime("maps_random_%Y%m%d_%H%M%S")
    output_dir = Path(args.output_dir).expanduser().resolve() if args.output_dir else SCRIPT_DIR / "experiment_logs" / run_name
    workload_dir = output_dir / "workloads"
    spa_log_dir = output_dir / "logs" / "spa"
    workload_dir.mkdir(parents=True, exist_ok=True)
    spa_log_dir.mkdir(parents=True, exist_ok=True)

    generation_log = output_dir / "logs" / "generation.log"
    if args.skip_generation:
        tasks = _load_workload_tasks(workload_dir, args)
    else:
        generated_tasks = []
        succeeded = _run_logged(generation_log, lambda: generated_tasks.extend(_generate_all_workloads(workload_dir, args)))
        if not succeeded:
            print(f"workload generation failed: {generation_log}")
            return 1
        tasks = generated_tasks

    results = []
    if not args.workloads_only:
        for task in tasks:
            workload_type, seed, train_path, test_path = task
            for algorithm, runner, log_dir in (
                # ("qdtree", _run_qdtree, qdtree_log_dir),
                # ("sieve_all_variants", _run_sieve, sieve_log_dir),
                ("spa", _run_spa, spa_log_dir),
            ):
                print(f"running {algorithm} {workload_type} seed {seed}", flush=True)
                succeeded, log_file = runner(task, log_dir, args)
                results.append(
                    {
                        "algorithm": algorithm,
                        "workload_type": workload_type,
                        "seed": seed,
                        "train_workload": str(train_path),
                        "test_workload": str(test_path),
                        "log_file": str(log_file),
                        "status": "success" if succeeded else "failed",
                    }
                )
                print(f"finished {algorithm} {workload_type} seed {seed}: {'success' if succeeded else 'failed'}", flush=True)

    summary = {
        "output_dir": str(output_dir),
        "dataset_dir": str(Path(args.dataset_dir).expanduser().resolve()),
        "column": args.column,
        "groups": args.groups,
        "seeds": list(range(args.seed_start, args.seed_start + args.groups)),
        "workload_types": list(WORKLOAD_TYPES),
        "spa": {
            "deposit_factor": args.spa_deposit_factor,
            "reinvest_factor": args.spa_reinvest_factor,
            "max_index_count": args.spa_max_index_count,
            "max_index_bytes": args.spa_max_index_bytes,
        },
        "results": results,
    }
    summary_file = output_dir / "summary.json"
    with open(summary_file, "w", encoding="UTF-8") as file:
        json.dump(summary, file, ensure_ascii=False, indent=2)
    print(f"output directory: {output_dir}")
    print(f"summary file: {summary_file}")
    return int(any(result["status"] == "failed" for result in results))


if __name__ == "__main__":
    sys.exit(main())
