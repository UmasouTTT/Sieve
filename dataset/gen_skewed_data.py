#!/usr/bin/env python3
"""
生成不同倾斜度（Zipf alpha）的 parquet 数据集。

倾斜原理:
  对排序后的唯一值按 Zipf 分布采样:
    P(rank_i) ∝ 1 / (rank_i ^ alpha)
  - alpha 越小越均匀（alpha=1 接近均匀）
  - alpha 越大越倾斜（alpha=3 极端集中在前几个值）

输出: {output_dir}/{dataset}/alpha_{alpha}/
每个目录下包含与原始数据相同行数的 parquet 文件。
"""

import os
import sys
import time
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pp

PROJECT_ROOT = os.path.abspath(os.path.dirname(__file__))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from gen_workload_2txt import _obtain_data, _list_files

# ==================== 配置 ====================
MAX_FILES = 10          # 读取前 N 个 parquet 文件
ROWS_PER_FILE = 40_000_000  # 每个文件的行数（Maps 是 40M，其他可能不同）
OUTPUT_DIR = os.path.join(PROJECT_ROOT, "skewed_data")

ALPHAS = [0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0, 2.5, 3.0]

DATASETS = [
    {
        "name": "maps",
        "directory": "/mydata/bigdata/data/Maps/",
        "column": "lon",
    },
    # {
    #     "name": "storesales",
    #     "directory": "/mydata/bigdata/data/StoreSales/",
    #     "column": "ss_ticket_number",
    # },
    # {
    #     "name": "wiki",
    #     "directory": "/mydata/bigdata/data/Wikipedia/",
    #     "column": "pagecount",
    # },
]


def generate_skewed_parquet(unique_values, zipf_probs, total_rows, output_path, column_name="key"):
    """
    根据 Zipf 概率分布生成单个倾斜 parquet 文件。

    Args:
        unique_values: 排序后的唯一值数组
        zipf_probs: 每个唯一值对应的采样概率（已归一化）
        total_rows: 目标总行数
        output_path: 输出文件路径
        column_name: 列名
    """
    # 按概率采样
    sampled_indices = np.random.choice(
        len(unique_values),
        size=total_rows,
        p=zipf_probs,
        replace=True
    )
    sampled_values = unique_values[sampled_indices]

    # 随机打乱（真实数据不排序）
    np.random.shuffle(sampled_values)

    # 写入 parquet
    table = pa.table({column_name: pa.array(sampled_values, type=pa.int64())})
    pp.write_table(table, output_path, row_group_size=50000)
    return output_path


def build_zipf_distribution(n_unique, alpha):
    """
    构建 Zipf 分布概率。

    P(rank_i) = (1/i^alpha) / sum(1/j^alpha)  其中 i 从 1 开始
    """
    ranks = np.arange(1, n_unique + 1, dtype=np.float64)
    weights = 1.0 / (ranks ** alpha)
    probs = weights / weights.sum()
    return probs


def main():
    print("=" * 70)
    print("倾斜数据集生成")
    print(f"Alpha 值: {ALPHAS}")
    print(f"max_files: {MAX_FILES}")
    print(f"输出目录: {OUTPUT_DIR}")
    print("=" * 70)

    for ds in DATASETS:
        name = ds["name"]
        directory = ds["directory"]
        column = ds["column"]

        print(f"\n{'#'*50}")
        print(f"# 数据集: {name}")
        print(f"{'#'*50}")

        # 1. 读取原始数据，获取所有唯一值
        print(f"  读取 {name} 原始数据 (前 {MAX_FILES} 个文件)...")
        t0 = time.time()
        all_data, individual_data_list, data_size = _obtain_data(
            directory, column, max_files=MAX_FILES, file_offset=0
        )
        print(f"  读取完成: {time.time()-t0:.1f}s, "
              f"总行数={data_size}, 唯一值数={len(individual_data_list)}")

        unique_vals = np.array(individual_data_list, dtype=np.int64)
        n_unique = len(unique_vals)

        # 2. 对每个 alpha 生成倾斜数据
        for alpha in ALPHAS:
            alpha_str = str(alpha).replace(".", "_")
            out_dir = os.path.join(OUTPUT_DIR, name, f"alpha_{alpha_str}")
            os.makedirs(out_dir, exist_ok=True)

            # 检查是否已存在
            existing = os.listdir(out_dir)
            if len(existing) >= MAX_FILES:
                print(f"  alpha={alpha}: 已存在 {len(existing)} 个文件，跳过")
                continue

            print(f"  alpha={alpha}: 生成 {MAX_FILES} 个倾斜 parquet 文件...")
            t0 = time.time()

            # 构建 Zipf 概率分布
            probs = build_zipf_distribution(n_unique, alpha)

            # 确定每个文件的行数
            # 原始数据每个文件行数可能不同，这里统一用总行数/文件数
            rows_per_file = data_size // MAX_FILES

            for i in range(MAX_FILES):
                out_path = os.path.join(out_dir, f"{i}.parquet")
                if os.path.exists(out_path):
                    continue
                # 每个文件使用相同的分布但独立的随机采样
                generate_skewed_parquet(unique_vals, probs, rows_per_file, out_path)
                if (i + 1) % 2 == 0:
                    print(f"    已生成 {i+1}/{MAX_FILES} 个文件...")

            print(f"  alpha={alpha}: 完成 ({time.time()-t0:.1f}s)")

    print(f"\n{'='*70}")
    print("所有倾斜数据集生成完成！")
    print(f"输出: {OUTPUT_DIR}")
    print(f"{'='*70}")


if __name__ == "__main__":
    main()
