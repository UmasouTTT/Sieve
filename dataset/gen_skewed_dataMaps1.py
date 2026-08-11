#!/usr/bin/env python3
"""
生成不同倾斜度（Zipf alpha）的 parquet 数据集（仅针对 Maps 的 1.parquet）。
采用【原始数据名次映射法（Rank Mapping）】：
1. 提取原始数据的全局排序索引；
2. 采样生成 Zipf 倾斜数据并排序；
3. 将新排序数据按原始数据的相对名次填回对应 Block；
4. 将全量 800 个 Block 的数据范围写入日志文件。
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

# ==================== 配置 ====================
ORIGINAL_PARQUET_PATH = "/mydata/bigdata/data/Maps/1.parquet"  # 原始 1.parquet 路径
COLUMN_NAME = "lon"  # 目标列名
OUTPUT_DIR = os.path.join(PROJECT_ROOT, "skewed_data_Maps1")  # 输出目录
LOG_FILE_PATH = os.path.join(OUTPUT_DIR, "block_range.log")  # 日志保存路径

ALPHAS = [0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0, 2.5, 3.0]


def inspect_and_log_parquet_ranges(file_path, log_file, column_name="lon", label=""):
    """读取 Parquet 文件的元数据，将全部 800 个 Block 的行数、Min、Max 写入日志文件"""
    pf = pp.ParquetFile(file_path)
    num_rg = pf.num_row_groups

    log_file.write("=" * 80 + "\n")
    log_file.write(f"检查文件数据范围: {label}\n")
    log_file.write(f" 文件路径: {file_path}\n")
    log_file.write(f" 总块数 (Row Groups): {num_rg}\n")
    log_file.write("=" * 80 + "\n")
    log_file.write(f"{'块ID (Block)':<12} | {'行数 (Rows)':<10} | {'最小值 (Min)':<18} | {'最大值 (Max)':<18}\n")
    log_file.write("-" * 80 + "\n")

    for i in range(num_rg):
        rg_meta = pf.metadata.row_group(i)
        num_rows = rg_meta.num_rows

        # 寻找对应的列元数据
        col_idx = 0
        for c_idx in range(rg_meta.num_columns):
            if rg_meta.column(c_idx).path_in_schema == column_name:
                col_idx = c_idx
                break

        col_stats = rg_meta.column(col_idx).statistics

        if col_stats is not None and col_stats.has_min_max:
            b_min = col_stats.min
            b_max = col_stats.max
        else:
            table_chunk = pf.read_row_group(i, columns=[column_name])
            arr = table_chunk.column(column_name).to_numpy()
            b_min = arr.min()
            b_max = arr.max()

        log_file.write(f"Block {i:<6} | {num_rows:<10} | {b_min:<18} | {b_max:<18}\n")

    log_file.write("=" * 80 + "\n\n")
    log_file.flush()


def build_zipf_distribution(n_unique, alpha):
    """构建 Zipf 分布概率 P(rank_i) = (1/i^alpha) / sum(1/j^alpha)"""
    ranks = np.arange(1, n_unique + 1, dtype=np.float64)
    weights = 1.0 / (ranks ** alpha)
    probs = weights / weights.sum()
    return probs


def generate_skewed_parquet_rank_mapped(unique_values, zipf_probs, orig_sort_indices, output_path, column_name="lon"):
    """
    根据【名次映射法】生成倾斜数据：
    1. 按 Zipf 分布采样数据；
    2. 对采样出的新数据进行排序；
    3. 按原始数据的排序名次（orig_sort_indices）将新数据填回对应位置。
    """
    total_rows = len(orig_sort_indices)

    # 1. 采样生成 Zipf 倾斜数据
    sampled_indices = np.random.choice(
        len(unique_values),
        size=total_rows,
        p=zipf_probs,
        replace=True
    )
    sampled_values = unique_values[sampled_indices]

    # 2. 对新数据进行排序
    sampled_values.sort()

    # 3. 按照原始数据的名次（Rank）还原回原始位置
    mapped_values = np.empty_like(sampled_values)
    mapped_values[orig_sort_indices] = sampled_values

    # 4. 写入 parquet，指定 row_group_size 为 50000
    table = pa.table({column_name: pa.array(mapped_values, type=pa.int64())})
    pp.write_table(table, output_path, row_group_size=50000)
    return output_path


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print("=" * 70)
    print("倾斜数据集生成与数据范围检查")
    print(f"日志输出路径: {LOG_FILE_PATH}")
    print("=" * 70)

    # 打开日志文件
    with open(LOG_FILE_PATH, "w", encoding="utf-8") as log_file:

        # 1. 检查并记录【原始文件】全量 800 个 Block 的数据范围
        if os.path.exists(ORIGINAL_PARQUET_PATH):
            print(f"正在分析原始文件全量 Block 数据范围 -> 写入日志...")
            inspect_and_log_parquet_ranges(
                ORIGINAL_PARQUET_PATH,
                log_file,
                column_name=COLUMN_NAME,
                label="原始文件 1.parquet"
            )
            print("原始文件分析完成！")
        else:
            print(f"找不到原始文件: {ORIGINAL_PARQUET_PATH}")
            return

        # 2. 读取原始数据，提取全局排序索引（Rank Index）
        print(f"读取原始数据并计算全局名次索引 (Argsort)...")
        t0 = time.time()
        table = pp.read_table(ORIGINAL_PARQUET_PATH, columns=[COLUMN_NAME])
        raw_data = table.column(COLUMN_NAME).to_numpy().astype(np.int64)

        data_size = len(raw_data)

        # 得到原始数据的全局名次索引：orig_sort_indices[i] 表示第 i 小的数在原始数组中的原始下标
        orig_sort_indices = np.argsort(raw_data)

        unique_vals = np.unique(raw_data)
        unique_vals.sort()
        n_unique = len(unique_vals)
        print(f"计算完成 ({time.time() - t0:.1f}s) | 总行数={data_size}, 唯一值数={n_unique}\n")

        # 3. 循环生成各 alpha 文件，并将全部 800 个 Block 写入日志
        for alpha in ALPHAS:
            alpha_str = str(alpha).replace(".", "_")
            out_path = os.path.join(OUTPUT_DIR, f"alpha_{alpha_str}.parquet")

            print(f"生成 alpha={alpha:<4} ...", end="", flush=True)
            t0 = time.time()

            probs = build_zipf_distribution(n_unique, alpha)
            generate_skewed_parquet_rank_mapped(
                unique_vals, probs, orig_sort_indices, out_path, column_name=COLUMN_NAME
            )
            gen_time = time.time() - t0

            # 将全量 800 个 Block 的范围记录到日志文件
            inspect_and_log_parquet_ranges(
                out_path,
                log_file,
                column_name=COLUMN_NAME,
                label=f"新生成文件 (alpha={alpha})"
            )

            print(f" 完成 ({gen_time:.1f}s) | 已完成名次映射并记录 800 个 Block 到日志")

    print("\n" + "=" * 70)
    print("所有文件生成与数据范围校验完毕！")
    print(f"完整校验报告请查看日志文件: {LOG_FILE_PATH}")
    print("=" * 70)


if __name__ == "__main__":
    main()