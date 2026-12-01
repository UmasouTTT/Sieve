"""Sieve 实验框架使用的 Qd-tree 数据记录访问适配器（纯 int 数据集专属优化版）。

所有数据值域、查询边界、记录值全程使用整数运算，完全规避浮点精度误差，
半开区间 [low, high) 在整数场景下语义绝对严谨。
"""

from __future__ import annotations

from bisect import bisect_right
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import shutil
import sys
import time
from typing import Dict, Iterable, List, Optional, Sequence, Tuple
import uuid
import ctypes
import gc

PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from index.index import Index
from index.qdtree.physical_layout import (
    FileLayoutPlan,
    PhysicalBlockRef,
    plan_physical_layout,
    write_parquet_layout,
)


RangeQuery = List[int]
Record = Tuple[int, ...]
KDNode = List[object]


DEFAULT_ROW_GROUP_SIZE = 50000


def _parse_int_token(value: str) -> int:
    """解析 workload 中的整数 token，兼容整数型浮点写法（如 1.0）。"""
    value = value.strip()
    try:
        decimal_value = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"无法解析整数查询值: {value!r}") from exc
    integral_value = decimal_value.to_integral_value()
    if decimal_value != integral_value:
        raise ValueError(f"旧版 Qd-tree 只支持整数查询值: {value!r}")
    return int(integral_value)


def parse_workload_queries(workload_file: str) -> List[RangeQuery]:
    """读取 Sieve workload 日志，返回一维闭区间查询列表。

    支持格式：
    - range:start,end -> [min(start, end), max(start, end)]
    - point:value     -> [value, value]
    """
    queries: List[RangeQuery] = []
    with open(workload_file, "r", encoding="UTF-8") as workload:
        for line in workload:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("range:"):
                values = line.split(":", 1)[1].split(",")
                if len(values) < 2:
                    continue
                start = _parse_int_token(values[0])
                end = _parse_int_token(values[1])
                queries.append([min(start, end), max(start, end)])
            elif line.startswith("point:"):
                value = _parse_int_token(line.split(":", 1)[1].split(",")[0])
                queries.append([value, value])
    return queries


class RootQdTreeIndex(Index):
    """兼容 Index 接口的 Qd-tree 封装（纯 int 优化版）。

    对外接口与原版本完全一致：generateIndexes()、range_search()、point_search()。
    内部全程使用整数运算，半开区间 [low, high) 语义严谨。
    """

    def __init__(
        self,
        directory,
        columns,
        workload_file,
        min_block_size=DEFAULT_ROW_GROUP_SIZE,
        interval_extension=1,
        max_files=None,
        file_offset=0,
        output_directory=None,
        target_file_count=None,
        compression="snappy",
        overwrite=False,
    ):
        if len(columns) != 1:
            raise ValueError("旧版 Qd-tree Parquet 布局只支持一个整数列")
        super(RootQdTreeIndex, self).__init__(directory, columns)
        self.directory = directory
        self.columns = columns
        self.column = columns[0]
        self.workload_file = workload_file
        self.min_block_size = min_block_size
        if not isinstance(interval_extension, int) or isinstance(interval_extension, bool):
            raise ValueError("interval_extension must be an integer")
        self.interval_extension = interval_extension
        self.max_files = None if max_files is None else int(max_files)
        self.file_offset = int(file_offset)
        self.target_file_count = (
            None if target_file_count is None else int(target_file_count)
        )
        self.compression = compression
        self.overwrite = bool(overwrite)
        self.layout_directory = str(
            self._resolve_output_directory(output_directory).resolve()
        )

        if self.file_offset < 0:
            raise ValueError("file_offset must be non-negative")
        if self.max_files is not None and self.max_files <= 0:
            raise ValueError("max_files must be positive when provided")
        if self.interval_extension <= 0:
            raise ValueError("interval_extension must be positive")
        if self.target_file_count is not None and self.target_file_count <= 0:
            raise ValueError("target_file_count must be positive when provided")
        if Path(self.layout_directory) == Path(self.directory).expanduser().resolve():
            raise ValueError("输出目录不能与源数据目录相同")

        self.indexs: Dict[str, List[KDNode]] = {col: [] for col in columns}
        self.leaf_highs: Dict[str, List[int]] = {col: [] for col in columns}
        self.column_record_counts: Dict[str, int] = {col: 0 for col in columns}
        self.indexsize = 0
        self.selected_source_files: List[str] = []
        self.layout_plan: Optional[FileLayoutPlan] = None
        self.leaf_physical_blocks: Dict[str, List[PhysicalBlockRef]] = {
            col: [] for col in columns
        }
        self.tree_build_seconds = 0.0
        self.refine_tree_seconds = 0.0
        self.parquet_write_seconds = 0.0

    def _resolve_output_directory(self, output_directory) -> Path:
        """生成 ``<源目录名>_qdtree/<workload名>`` 形式的默认输出路径。"""

        if output_directory:
            return Path(output_directory).expanduser()
        source = Path(self.directory).expanduser().resolve()
        workload_stem = Path(self.workload_file).stem
        return source.parent / f"{source.name}_qdtree" / workload_stem

    @staticmethod
    def _write_json(path: Path, payload: Dict[str, object]) -> None:
        """以稳定 UTF-8 格式写入物理布局元数据。"""

        with open(path, "w", encoding="UTF-8") as output:
            json.dump(payload, output, ensure_ascii=False, indent=2, sort_keys=True)
            output.write("\n")

    def _prepare_output_directory(
        self, final_directory: Path, allow_replace: bool = False
    ) -> Path:
        """创建同盘临时目录，并保护不属于旧版 Qd-tree 的已有目录。"""

        final_directory.parent.mkdir(parents=True, exist_ok=True)
        if final_directory.exists():
            if not self.overwrite and not allow_replace:
                raise FileExistsError(
                    f"输出目录已存在；确认内容后使用 overwrite=True: {final_directory}"
                )
            if not final_directory.is_dir():
                raise ValueError(f"输出路径存在但不是目录: {final_directory}")
            marker = final_directory / "layout_manifest.json"
            if any(final_directory.iterdir()):
                if not marker.is_file():
                    raise ValueError(
                        f"拒绝覆盖不含 layout_manifest.json 的非空目录: {final_directory}"
                    )
                with open(marker, "r", encoding="UTF-8") as source:
                    marker_payload = json.load(source)
                if marker_payload.get("format") != "qdtree-record-layout-manifest":
                    raise ValueError(
                        f"拒绝覆盖非旧版 Qd-tree records 布局: {final_directory}"
                    )

        staging_name = f".{final_directory.name}.building-{os.getpid()}-{uuid.uuid4().hex}"
        staging_directory = final_directory.parent / staging_name
        staging_directory.mkdir(parents=False, exist_ok=False)
        return staging_directory

    @staticmethod
    def _publish_output_directory(
        staging_directory: Path, final_directory: Path
    ) -> None:
        """全部 Parquet 和元数据校验成功后发布最终布局目录。"""

        if final_directory.exists():
            shutil.rmtree(final_directory)
        os.replace(str(staging_directory), str(final_directory))

    @staticmethod
    def _print_layout_progress(status: str, details: Dict[str, object]) -> None:
        """实时打印逐文件 Parquet 写入状态。"""

        detail_text = " ".join(f"{key}={value}" for key, value in details.items())
        print(
            f"Qd-tree parquet {status}{' ' + detail_text if detail_text else ''}",
            flush=True,
        )

    def _list_files(self) -> List[str]:
        """按排序后顺序返回 Parquet 文件路径。"""
        if os.path.isfile(self.directory):
            if not self.directory.lower().endswith(".parquet"):
                raise ValueError(f"源数据文件不是 Parquet 文件: {self.directory}")
            files = [self.directory]
            files = files[self.file_offset:]
            if self.max_files is not None:
                files = files[: self.max_files]
            return files
        files = sorted(
            file_name
            for file_name in os.listdir(self.directory)
            if file_name.lower().endswith(".parquet")
            and os.path.isfile(os.path.join(self.directory, file_name))
        )
        files = files[self.file_offset:]
        if self.max_files is not None:
            files = files[: self.max_files]
        if self.directory.endswith("/") or self.directory.endswith("\\"):
            return [self.directory + f for f in files]
        return [os.path.join(self.directory, f) for f in files]

    def _read_column_values(self, column: str) -> "np.ndarray":
        """读取单列数据，返回一维整数数组。

        全程整数类型，无浮点转换，匹配一维 Qd-tree 输入格式。
        """
        import numpy as np
        import pyarrow.parquet as pp

        chunks = []
        total_records = 0
        files = self._list_files()
        self.selected_source_files = list(files)
        print(
            f"Qd-tree read column {column}, file count {len(files)}, "
            f"max_files {self.max_files}, file_offset {self.file_offset}",
            flush=True,
        )
        for file_idx, file in enumerate(files, 1):
            table = pp.ParquetFile(file)
            before = total_records
            print(
                f"Qd-tree reading file {file_idx}/{len(files)}: {file}, "
                f"row groups {table.num_row_groups}",
                flush=True,
            )
            for rg_idx in range(table.num_row_groups):
                chunk = (
                    table.read_row_group(rg_idx, columns=[column])
                    .column(column)
                    .to_numpy()
                )
                chunks.append(chunk)
                total_records += len(chunk)
            print(
                f"Qd-tree finished file {file_idx}/{len(files)}, "
                f"added records {total_records - before}, total records {total_records}",
                flush=True,
            )
        if not chunks:
            return np.empty(0, dtype=np.int64)
        return np.concatenate(chunks)

    def _to_qdtree_queries(self, queries: Iterable[RangeQuery]) -> List[Tuple[int, int]]:
        """Sieve 闭区间 → Qd-tree 半开区间 [lo, hi + interval_extension)。

        整数场景下标准转换：闭区间 [a, b] 对应半开区间 [a, b+1)。
        """
        res = []
        for q in queries:
            lo = int(q[0])
            hi = int(q[1]) + self.interval_extension
            res.append((lo, hi))
        return res

    @staticmethod
    def _node_domain(node: Sequence[object]) -> Tuple[int, int]:
        """从 Qd-tree 叶子节点提取一维半开值域（整数）。

        适配简化版一维 Qd-tree：node[0] 直接是区间二元组。
        """
        domain = node[0]
        return int(domain[0]), int(domain[1])

    def _node_records(self, node: Sequence[object]) -> List[Record]:
        """提取叶子内的记录列表，保持整数类型。

        适配简化版一维 Qd-tree：node[2] 是一维整数列表。
        """
        return [(int(v),) for v in node[2]]

    @staticmethod
    def _print_linux_memory() -> None:
        with open("/proc/self/status", "r", encoding="UTF-8") as status_file:
            process_memory = next(
                int(line.split()[1])
                for line in status_file
                if line.startswith("VmRSS:")
            )
        with open("/proc/meminfo", "r", encoding="UTF-8") as memory_file:
            memory_info = {
                line.split(":", 1)[0]: int(line.split()[1])
                for line in memory_file
                if line.startswith(("MemTotal:", "MemAvailable:"))
            }
        gib = 1024 * 1024
        print(
            f"Linux memory after kdnodes: process_rss={process_memory / gib:.2f}GiB, "
            f"server_used={(memory_info['MemTotal'] - memory_info['MemAvailable']) / gib:.2f}GiB, "
            f"server_available={memory_info['MemAvailable'] / gib:.2f}GiB, "
            f"server_total={memory_info['MemTotal'] / gib:.2f}GiB",
            flush=True,
        )

    def _build_column(self, column: str, workload_queries: List[RangeQuery]) -> None:
        """为单列构建 Qd-tree 索引。"""
        from index.qdtree.qd_tree import Qd_tree_greedy

        dataset = self._read_column_values(column)
        self.column_record_counts[column] = len(dataset)
        print(f"Qd-tree column {column} loaded records {len(dataset)}", flush=True)

        min_val = int(dataset.min())
        max_val = int(dataset.max()) + self.interval_extension
        domains = (min_val, max_val)
        print(
            f"Qd-tree column {column} domain [{min_val}, {max_val}), "
            f"workload queries {len(workload_queries)}",
            flush=True,
        )

        queryset = self._to_qdtree_queries(workload_queries)
        min_block = self.min_block_size
        print(f"Qd-tree building column {column}, min_block_size {min_block}", flush=True)
        kdnodes = Qd_tree_greedy(dataset, queryset, domains, min_block, return_numpy=True)
        del dataset
        print(
            f"Qd-tree greedy build finished for column {column}, "
            f"raw leaf count {len(kdnodes)}",
            flush=True,
        )

        kdnodes.sort(key=lambda node: self._node_domain(node)[0])

        self.indexs[column] = kdnodes
        self.leaf_highs[column] = [self._node_domain(node)[1] for node in kdnodes]
        self.indexsize += len(kdnodes) * 24 + sum(int(node[1]) * 8 for node in kdnodes)
        print(
            f"Qd-tree column {column} finalized leaf count {len(kdnodes)}, "
            f"estimated size {self.indexsize}B",
            flush=True,
        )
        for leaf_index, node in enumerate(kdnodes, 1):
            low, high = self._node_domain(node)
            print(
                f"Qd-tree leaf {leaf_index}/{len(kdnodes)} column {column}: "
                f"min {low}, max {high - self.interval_extension}, records {int(node[1])}",
                flush=True,
            )

    def _persist_leaf_records(self, allow_replace: bool = False, row_group_rows: Optional[int] = None) -> None:
        """在所有叶子 records 已构建后统一规划并写入 Parquet。"""

        column = self.column
        nodes = self.indexs.get(column, [])
        if not nodes:
            self.parquet_write_seconds = 0.0
            print("Qd-tree has no leaves, skip parquet layout", flush=True)
            return
        if not self.selected_source_files:
            self.selected_source_files = self._list_files()
        output_file_count = (
            len(self.selected_source_files)
            if self.target_file_count is None
            else self.target_file_count
        )
        print(
            f"Qd-tree planning parquet layout, leaves {len(nodes)}, target files {output_file_count}, total records {sum(int(node[1]) for node in nodes)}",
            flush=True,
        )
        plan = plan_physical_layout(nodes, output_file_count, row_group_rows=row_group_rows)
        final_directory = Path(self.layout_directory)
        staging_directory = self._prepare_output_directory(
            final_directory, allow_replace=allow_replace
        )
        try:
            write_started = time.perf_counter()
            write_parquet_layout(
                column,
                nodes,
                plan,
                staging_directory,
                compression=self.compression,
                progress_callback=self._print_layout_progress,
            )
            write_seconds = time.perf_counter() - write_started
            manifest = plan.to_dict(column)
            manifest.update(
                {
                    "workload_file": str(Path(self.workload_file).expanduser().resolve()),
                    "source_files": [
                        str(Path(path).expanduser().resolve())
                        for path in self.selected_source_files
                    ],
                    "compression": self.compression,
                    "tree_build_seconds": self.tree_build_seconds,
                    "refine_tree_seconds": self.refine_tree_seconds,
                    "parquet_write_seconds": write_seconds,
                }
            )
            self._write_json(staging_directory / "layout_manifest.json", manifest)
            self._write_json(
                staging_directory / "metrics.json",
                {
                    "format": "qdtree-record-layout-metrics",
                    "format_version": 1,
                    "column": column,
                    "layout_directory": str(final_directory),
                    "workload_file": str(
                        Path(self.workload_file).expanduser().resolve()
                    ),
                    "leaf_count": len(nodes),
                    "row_group_count": sum(
                        len(planned_file.row_groups) for planned_file in plan.files
                    ),
                    "file_count": len(plan.files),
                    "total_rows": plan.total_rows,
                    "tree_build_seconds": self.tree_build_seconds,
                    "refine_tree_seconds": self.refine_tree_seconds,
                    "parquet_write_seconds": write_seconds,
                },
            )
            self._publish_output_directory(staging_directory, final_directory)
        except Exception:
            if staging_directory.exists():
                shutil.rmtree(staging_directory)
            raise

        self.layout_plan = plan
        self.leaf_physical_blocks[column] = list(plan.leaf_blocks)
        for node in nodes:
            node[2] = None
        self.indexsize = sum(len(column_leaves) * 24 for column_leaves in self.indexs.values())
        self.parquet_write_seconds = write_seconds
        row_group_count = sum(
            len(planned_file.row_groups) for planned_file in plan.files
        )
        print(
            f"qdtree parquet write time is {write_seconds} s, layout {final_directory}, files {len(plan.files)}, row groups {row_group_count}",
            flush=True,
        )

    def persist_leaf_records_by_50000(self, allow_replace: bool = False) -> None:
        self._persist_leaf_records(allow_replace=allow_replace, row_group_rows=DEFAULT_ROW_GROUP_SIZE)

    def generateIndexes(self, workload_queries: Optional[List[RangeQuery]] = None) -> None:
        """构建所有目标列的 Qd-tree；可直接传入内存查询列表。"""
        tree_build_started = time.perf_counter()
        self.tree_build_seconds = 0.0
        self.refine_tree_seconds = 0.0
        print(
            f"Qd-tree generateIndexes start, workload file {self.workload_file}, "
            f"columns {self.columns}",
            flush=True,
        )

        if workload_queries is None:
            workload_queries = parse_workload_queries(self.workload_file)
        else:
            workload_queries = [
                [int(min(query[0], query[1])), int(max(query[0], query[1]))]
                for query in workload_queries
            ]

        print(f"Qd-tree parsed workload queries {len(workload_queries)}", flush=True)
        for col in self.columns:
            self._build_column(col, workload_queries)
        self.tree_build_seconds = time.perf_counter() - tree_build_started
        print(
            f"qdtree tree build time is {self.tree_build_seconds} s",
            flush=True,
        )
        write_started = time.perf_counter()
        self.persist_leaf_records_by_50000()
        print(f"Qd-tree write time : {time.perf_counter() - write_started} s")
        print(f"Qd-tree size is {self.indexsize}B", flush=True)












    def _block_records(self, column: str, block: PhysicalBlockRef) -> List[Record]:
        import pyarrow.parquet as pq

        file_path = Path(self.layout_directory) / block.relative_file
        parquet_file = pq.ParquetFile(str(file_path))
        records: List[Record] = []
        try:
            for row_group in range(
                block.row_group, block.row_group + block.row_group_count
            ):
                values = parquet_file.read_row_group(
                    row_group, columns=[column]
                ).column(column)
                records.extend((int(value),) for value in values.to_pylist())
        finally:
            close = getattr(parquet_file, "close", None)
            if close is not None:
                close()
        if len(records) != block.row_count:
            raise RuntimeError("Qd-tree 叶子落盘行数与内存元数据不一致")
        return records

    def range_search(self, data_range, column):
        if column not in self.indexs:
            return []
        blocks = self.leaf_physical_blocks.get(column, [])
        q_low = int(min(data_range[0], data_range[1]))
        q_high = int(max(data_range[0], data_range[1])) + self.interval_extension
        nodes = self.indexs[column]
        result = []
        start = bisect_right(self.leaf_highs[column], q_low)
        for node_index in range(start, len(nodes)):
            low, high = self._node_domain(nodes[node_index])
            if low >= q_high:
                break
            if high > q_low:
                records = nodes[node_index][2]
                if records is not None:
                    result.extend((int(value),) for value in records)
                elif len(blocks) == len(nodes):
                    result.extend(self._block_records(column, blocks[node_index]))
                else:
                    raise RuntimeError("Qd-tree 叶子 records 尚未完成 Parquet 落盘")
        return result

    def range_search_leaf_infos(self, data_range, column):
        """返回与闭区间查询相交的叶子边界及叶内记录数。"""

        if column not in self.indexs:
            return []

        q_low = int(min(data_range[0], data_range[1]))
        q_high = int(max(data_range[0], data_range[1])) + self.interval_extension

        nodes = self.indexs[column]
        leaf_highs = self.leaf_highs[column]
        result = []

        start = bisect_right(leaf_highs, q_low)
        for i in range(start, len(nodes)):
            node = nodes[i]
            low, high = self._node_domain(node)
            if low >= q_high:
                break
            if high > q_low:
                result.append(int(node[1]))

        return sum(result)

    def range_search_leaf_infos2(self, data_range, column):
        """返回与闭区间查询相交的叶子边界及叶内记录数。"""

        if column not in self.indexs:
            return []

        q_low = int(min(data_range[0], data_range[1]))
        q_high = int(max(data_range[0], data_range[1])) + self.interval_extension

        nodes = self.indexs[column]
        leaf_highs = self.leaf_highs[column]
        result = []

        start = bisect_right(leaf_highs, q_low)
        for i in range(start, len(nodes)):
            node = nodes[i]
            low, high = self._node_domain(node)
            if low >= q_high:
                break
            if high > q_low:
                result.append(node)

        return result

    def range_search_blocks(self, data_range, column):
        """返回相交叶子落盘后的 ``absolute_file_path-rgid`` 列表。"""

        if column not in self.indexs:
            return []
        blocks = self.leaf_physical_blocks.get(column, [])
        if len(blocks) != len(self.indexs[column]):
            raise RuntimeError("Qd-tree 叶子 records 尚未完成 Parquet 落盘")

        q_low = int(min(data_range[0], data_range[1]))
        q_high = int(max(data_range[0], data_range[1])) + self.interval_extension
        nodes = self.indexs[column]
        leaf_highs = self.leaf_highs[column]
        result = []
        start = bisect_right(leaf_highs, q_low)
        for leaf_index in range(start, len(nodes)):
            node = nodes[leaf_index]
            low, high = self._node_domain(node)
            if low >= q_high:
                break
            if high > q_low:
                block = blocks[leaf_index]
                file_path = str(
                    (Path(self.layout_directory) / block.relative_file).resolve()
                )
                result.extend(
                    f"{file_path}-{row_group}"
                    for row_group in range(
                        block.row_group, block.row_group + block.row_group_count
                    )
                )
        return result

    def point_search(self, value, column):
        """点查询复用范围查询路径。"""
        return self.range_search_leaf_infos([value, value], column)
