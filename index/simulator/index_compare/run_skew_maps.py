#!/usr/bin/env python3
"""
WSieve 倾斜数据实验 — maps 数据集版（仅使用1个parquet文件）。
maps × 11 倾斜度 × 6 工作负载 × 3 Sieve 大小。
工作负载存放在 workloads_skew_maps0 目录下。
"""

import os, sys, time, csv, gc, shutil, tempfile
from concurrent.futures import ProcessPoolExecutor, as_completed, TimeoutError, wait

PROJECT_ROOT = os.path.abspath(os.path.dirname(__file__))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from param import args
from gen_workload_2txt import (
    _obtain_data, gen_uniform_range_workload_split,
    gen_uniform_point_workload_split, gen_uniform_workload,
    generate_query_clustered, generate_point_query_clustered,
    generate_query_clustered_mix,
)

SKEWED_DATA_DIR = os.path.join(PROJECT_ROOT, "skewed_data")
RESULTS_DIR     = os.path.join(PROJECT_ROOT, "results")
RESULTS_CSV     = os.path.join(RESULTS_DIR, "skew_maps_results.csv")
# 修改工作负载目录为新的独立目录，避免与之前的三数据集实验冲突
WORKLOAD_SKEW_DIR = os.path.join(PROJECT_ROOT, "workloads_skew_maps0")
SKEW_COL = "key"

ALPHAS   = [0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0, 2.5, 3.0]
ONLY_CLUSTER = True    # 若为 True，则只处理 cluster_* 类型的工作负载，用于补跑
DATASETS = [
    ("maps", 70000),   # maps 数据集，segment error 为 70000
]
SIEVE_SIZES = [("0.1", 1000), ("1", 10000), ("10", 100000)]
MAX_WORKERS = 1
BATCH_TIMEOUT = 3600

# 只使用第一个 parquet 文件
MAX_DATA_FILES = {"maps": 1}

os.makedirs(RESULTS_DIR, exist_ok=True)
os.makedirs(WORKLOAD_SKEW_DIR, exist_ok=True)

FIELDNAMES = [
    "dataset","alpha","workload_type","sieve_size","partition_num",
    "init_time_s","train_time_s","origin_avg_blocks",
    "origin_avg_search_time_s","avg_blocks","avg_search_time_s",
    "n_train","n_predict",
]


def load_q(filepath):
    qs = []
    if not os.path.exists(filepath): return qs
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or "selectivity" in line.lower() or "Selectivity" in line:
                continue
            if "range" in line:
                p = line.split(":")[1]; lo, hi = p.split(",")
                qs.append((int(lo), int(hi)))
    return qs


def make_data_subset(original_dir, ds_name):
    max_files = MAX_DATA_FILES.get(ds_name, 0)
    if max_files <= 0:
        return original_dir
    all_files = sorted(os.listdir(original_dir))
    if len(all_files) <= max_files:
        return original_dir
    subset_dir = tempfile.mkdtemp(prefix="%s_subset_" % ds_name)
    for f in all_files[:max_files]:
        src = os.path.join(original_dir, f)
        dst = os.path.join(subset_dir, f)
        os.symlink(src, dst)
    print("    using %d/%d files for %s" % (max_files, len(all_files), ds_name))
    return subset_dir + "/"


def generate_wls(ds_name, alpha, data_dir):
    a_str = str(alpha).replace(".", "_")
    base = os.path.join(WORKLOAD_SKEW_DIR, ds_name, "alpha_" + a_str)
    os.makedirs(base, exist_ok=True)

    expected_files = [
        "uniform_range_train","uniform_range_test","uniform_point_train","uniform_point_test",
        "uniform_mix_train","uniform_mix_test","cluster_range_train","cluster_range_test",
        "cluster_point_train","cluster_point_test","cluster_mix_train","cluster_mix_test",
    ]
    all_exist = all(os.path.exists(os.path.join(base, f)) for f in expected_files)
    if all_exist:
        print("    workloads already exist, skip generation")
        paths = {}
        for wl in ["uniform_range","uniform_point","uniform_mix","cluster_range","cluster_point","cluster_mix"]:
            paths[wl] = (os.path.join(base, wl + "_train"), os.path.join(base, wl + "_test"))
        return paths

    import contextlib
    with open(os.devnull, 'w') as devnull:
        with contextlib.redirect_stdout(devnull):
            all_data, individual_data, data_size = _obtain_data(data_dir, SKEW_COL)

    sizel = len(individual_data)
    train_n = min(1000, sizel); test_n = min(100, sizel)
    print("    unique=%s, train_q=%s, test_q=%s" % (sizel, train_n, test_n))
    paths = {}

    with open(os.devnull, 'w') as dv, contextlib.redirect_stdout(dv):
        tf, pf = os.path.join(base, "uniform_range_train"), os.path.join(base, "uniform_range_test")
        with open(tf, "w+") as ft, open(pf, "w+") as fp:
            gen_uniform_range_workload_split(ft, fp, all_data, individual_data, data_size,
                selectivities=[0.00001], train_query_amount=train_n, test_query_amount=test_n)
        paths["uniform_range"] = (tf, pf)

        tf, pf = os.path.join(base, "uniform_point_train"), os.path.join(base, "uniform_point_test")
        with open(tf, "w+") as ft, open(pf, "w+") as fp:
            gen_uniform_point_workload_split(ft, fp, all_data, individual_data, data_size,
                train_query_amount=train_n, test_query_amount=test_n)
        paths["uniform_point"] = (tf, pf)

        tf, pf = os.path.join(base, "uniform_mix_train"), os.path.join(base, "uniform_mix_test")
        with open(tf, "w+") as ft, open(pf, "w+") as fp:
            gen_uniform_workload(ft, fp, all_data, individual_data, data_size,
                selectivities=[0.00001, 0], train_query_amount=train_n, test_query_amount=test_n)
        paths["uniform_mix"] = (tf, pf)

        tf = os.path.join(base, "cluster_range")
        with open(tf, "w+") as f:
            generate_query_clustered(f, data_dir, SKEW_COL, all_data, individual_data, data_size,
                selectivities=[0.00001], randomseed=0, cluster_amount=20,
                queries_in_each_cluster=50, percentage=1)
        all_q = load_q(tf); sp = int(len(all_q) * 0.9)
        tff, pff = tf + "_train", tf + "_test"
        with open(tff, "w+") as f: f.writelines(["selectivity point start\n"] + ["range:%d,%d\n" % q for q in all_q[:sp]])
        with open(pff, "w+") as f: f.writelines(["selectivity point start\n"] + ["range:%d,%d\n" % q for q in all_q[sp:]])
        paths["cluster_range"] = (tff, pff)

        tf = os.path.join(base, "cluster_point")
        with open(tf, "w+") as f:
            generate_point_query_clustered(f, data_dir, SKEW_COL, all_data, individual_data, data_size,
                randomseed=0, cluster_amount=20, queries_in_each_cluster=50, percentage=1)
        all_q = load_q(tf); sp = int(len(all_q) * 0.9)
        tff, pff = tf + "_train", tf + "_test"
        with open(tff, "w+") as f: f.writelines(["selectivity point start\n"] + ["range:%d,%d\n" % q for q in all_q[:sp]])
        with open(pff, "w+") as f: f.writelines(["selectivity point start\n"] + ["range:%d,%d\n" % q for q in all_q[sp:]])
        paths["cluster_point"] = (tff, pff)

        tf, pf = os.path.join(base, "cluster_mix_train"), os.path.join(base, "cluster_mix_test")
        with open(tf, "w+") as ft, open(pf, "w+") as fp:
            generate_query_clustered_mix(ft, fp, all_data, individual_data, data_size,
                selectivities=[0.00001, 0.000001, 0.0000001, 0],
                randomseed=0, cluster_amount=20, queries_in_each_cluster=15, percentage=1)
        paths["cluster_mix"] = (tf, pf)

    return paths


def _worker_task(task):
    (ds_name, alpha, wl_type, data_dir, seg_error,
     sieve_label, pnum, train_path, pred_path) = task

    sys.path.insert(0, PROJECT_ROOT)
    from param import args
    from index.learnedIndexDemo.IndexOnTheLake import RootLakeIndex

    args.segment_error = seg_error; args.partition_num = pnum

    train_q = load_q(train_path); pred_q = load_q(pred_path)
    if not train_q or not pred_q:
        return None

    import contextlib
    with open(os.devnull, 'w') as devnull:
        with contextlib.redirect_stdout(devnull):
            t0 = time.time()
            lake = RootLakeIndex(data_dir, [SKEW_COL])
            lake.generateIndexes()
            init_t = time.time() - t0

    n_pred = len(pred_q)
    with open(os.devnull, 'w') as devnull:
        with contextlib.redirect_stdout(devnull):
            ob = sum(len(lake.range_search([lo, hi], SKEW_COL)) for lo, hi in pred_q)

    t0 = time.time()
    for lo, hi in pred_q: lake.range_search([lo, hi], SKEW_COL)
    ot = (time.time() - t0) / n_pred if n_pred else 0

    t0 = time.time()
    lake.regenerate_by_workload(SKEW_COL, train_q)
    train_t = time.time() - t0

    wb = sum(len(lake.range_search([lo, hi], SKEW_COL)) for lo, hi in pred_q)

    t0 = time.time()
    for lo, hi in pred_q: lake.range_search([lo, hi], SKEW_COL)
    wt = (time.time() - t0) / n_pred if n_pred else 0

    print("  [%s a=%.2f] %-16s sieve-%s | init=%7.1fs | train=%5.1fs | blocks=%8.1f | time=%.4fs" % (
        ds_name, alpha, wl_type, sieve_label, init_t, train_t,
        wb/n_pred if n_pred else 0, wt))

    return {
        "dataset": ds_name, "alpha": alpha, "workload_type": wl_type,
        "sieve_size": sieve_label, "partition_num": pnum,
        "init_time_s": round(init_t, 2), "train_time_s": round(train_t, 2),
        "origin_avg_blocks": round(ob / n_pred, 2) if n_pred else 0,
        "origin_avg_search_time_s": round(ot, 6),
        "avg_blocks": round(wb / n_pred, 2) if n_pred else 0,
        "avg_search_time_s": round(wt, 6),
        "n_train": len(train_q), "n_predict": len(pred_q),
    }


def _cleanup(subset_dir, original_dir):
    if subset_dir != original_dir and os.path.isdir(subset_dir):
        shutil.rmtree(subset_dir, ignore_errors=True)


def main():
    print("=" * 60)
    print("WSieve Skew Experiment — maps dataset (1 file), 6 workloads")
    print("Datasets: %s" % [d[0] for d in DATASETS])
    print("Alphas: %s" % ALPHAS)
    print("Workload dir: %s" % WORKLOAD_SKEW_DIR)
    print("=" * 60)

    all_results = []; done = set(); retry_tasks = []
    if os.path.exists(RESULTS_CSV):
        with open(RESULTS_CSV, "r", newline="") as f:
            for row in csv.DictReader(f):
                key = (row["dataset"], float(row["alpha"]), row["workload_type"], row["sieve_size"])
                done.add(key); all_results.append(row)
        print("Loaded %d existing results, will skip" % len(all_results))

    total_tasks = 0
    for ds_name, seg_error in DATASETS:
        for alpha in ALPHAS:
            a_str = str(alpha).replace(".", "_")
            data_dir = os.path.join(SKEWED_DATA_DIR, ds_name, "alpha_" + a_str) + "/"
            if not os.path.isdir(data_dir): continue
            for wl_type in ["uniform_range","uniform_point","uniform_mix",
                             "cluster_range","cluster_point","cluster_mix"]:
                for sl, pn in SIEVE_SIZES:
                    if (ds_name, alpha, wl_type, sl) not in done:
                        total_tasks += 1
    print("Remaining: %d tasks\n" % total_tasks)

    for ds_name, seg_error in DATASETS:
        for alpha in ALPHAS:
            a_str = str(alpha).replace(".", "_")
            original_dir = os.path.join(SKEWED_DATA_DIR, ds_name, "alpha_" + a_str) + "/"
            if not os.path.isdir(original_dir): continue

            print("=" * 50)
            print("Dataset: %s, Alpha: %.2f" % (ds_name, alpha))
            print("=" * 50)

            subset_dir = make_data_subset(original_dir, ds_name)

            print("  Generating workloads...")
            t0 = time.time()
            wl_paths = generate_wls(ds_name, alpha, subset_dir)
            print("  Done (%.1fs)" % (time.time() - t0))

            tasks = []
            for wl_type, (train_path, pred_path) in wl_paths.items():
                # 补跑模式：只保留 cluster 类型
                if ONLY_CLUSTER and not wl_type.startswith("cluster"):
                    continue
                for sl, pn in SIEVE_SIZES:
                    if (ds_name, alpha, wl_type, sl) in done:
                        continue
                    tasks.append((ds_name, alpha, wl_type, subset_dir, seg_error,
                                  sl, pn, train_path, pred_path))

            if not tasks:
                print("  All done, skip")
                _cleanup(subset_dir, original_dir)
                continue

            print("  Running %d tasks (timeout %ds)..." % (len(tasks), BATCH_TIMEOUT))
            try:
                pool = ProcessPoolExecutor(max_workers=MAX_WORKERS)
                futures = {pool.submit(_worker_task, t): t for t in tasks}
                done, not_done = wait(futures.keys(), timeout=BATCH_TIMEOUT)
                for future in done:
                    try:
                        res = future.result()
                        if res: all_results.append(res)
                    except Exception as e:
                        t = futures[future]
                        print("  ERROR [%s a=%.2f %s sieve-%s]: %s" % (t[0],t[1],t[2],t[5],e))
                for future in not_done:
                    t = futures[future]
                    print("  TIMEOUT [%s a=%.2f %s sieve-%s]" % (t[0],t[1],t[2],t[5]))
                    retry_tasks.append(t)
                with open(RESULTS_CSV, "w", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=FIELDNAMES)
                    w.writeheader(); w.writerows(all_results)
                pool.shutdown(wait=False)
                try:
                    for p in list(pool._processes.values()):
                        try: p.terminate()
                        except: pass
                except Exception:
                    pass
            except Exception as e:
                print("  POOL CRASHED (%s), sequential fallback..." % type(e).__name__)
                for t in tasks:
                    if (t[0], t[1], t[2], t[5]) in done: continue
                    try:
                        res = _worker_task(t)
                        if res: all_results.append(res)
                    except Exception as e2:
                        print("  ERROR: %s" % e2)
                        retry_tasks.append(t)
                with open(RESULTS_CSV, "w", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=FIELDNAMES)
                    w.writeheader(); w.writerows(all_results)

            print("  -> %d total" % len(all_results))
            _cleanup(subset_dir, original_dir)
            gc.collect()

    # 重试超时任务（串行）
    if retry_tasks:
        print("\n" + "=" * 60)
        print("Retrying %d timed-out tasks (sequential)..." % len(retry_tasks))
        for t in retry_tasks:
            # t 结构：(ds_name, alpha, wl_type, old_subset_dir, seg_error, sieve_label, pnum, train_path, pred_path)
            ds_name, alpha, wl_type, _, seg_error, sieve_label, pnum, train_path, pred_path = t
            # 重建原始数据目录
            a_str = str(alpha).replace(".", "_")
            original_dir = os.path.join(SKEWED_DATA_DIR, ds_name, "alpha_" + a_str) + "/"
            if not os.path.isdir(original_dir):
                print(f"  SKIP: {original_dir} not found")
                continue
            # 重新创建子集（会基于 TARGET_FILE 或 MAX_DATA_FILES）
            new_subset_dir = make_data_subset(original_dir, ds_name)
            # 构建新任务
            new_task = (ds_name, alpha, wl_type, new_subset_dir, seg_error,
                        sieve_label, pnum, train_path, pred_path)
            try:
                res = _worker_task(new_task)
                if res:
                    all_results.append(res)
                    print(f"  RETRY OK [{ds_name} a={alpha:.2f} {wl_type} sieve-{sieve_label}]")
            except Exception as e:
                print(f"  RETRY FAIL [{ds_name} a={alpha:.2f} {wl_type} sieve-{sieve_label}]: {e}")
            finally:
                # 清理新子集
                _cleanup(new_subset_dir, original_dir)
            # 及时保存
            with open(RESULTS_CSV, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=FIELDNAMES)
                w.writeheader()
                w.writerows(all_results)

if __name__ == "__main__":
    main()