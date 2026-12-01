"""旧版 Qd-tree 叶子 records 的 Parquet 物理布局工具。

该模块复用 Qd-tree V2 的核心落盘约束：所有叶子先在内存中构建完成，再统一规划
目标文件和 row group；一个叶子的 records 不会跨文件，超大叶子会拆成同一文件内
连续的多个 row group。旧版叶子只保存索引列值，因此输出 schema 仅包含索引列。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence


PYARROW_MAX_ROW_GROUP_ROWS = 64 * 1024 * 1024
QDTREE_TARGET_ROW_GROUP_ROWS = 1024 * 1024


@dataclass(frozen=True)
class PhysicalBlockRef:
    """一个旧版叶子对应的 Parquet 文件和连续 row group 范围。"""

    relative_file: str
    row_group: int
    row_count: int
    row_group_count: int = 1

    @property
    def block_id(self) -> str:
        """返回与 Sieve 物理块标识兼容的相对 ``file-rgid`` 字符串。"""

        return "{}-{}".format(self.relative_file, self.row_group)

    def to_dict(self) -> Dict[str, object]:
        return {
            "relative_file": self.relative_file,
            "row_group": self.row_group,
            "row_count": self.row_count,
            "row_group_count": self.row_group_count,
        }


@dataclass
class PlannedRowGroup:
    """一个叶子分片在目标文件中的 row group 计划。"""

    leaf_index: int
    bid: int
    row_group: int
    row_count: int
    low: int
    high: int
    leaf_offset: int

    def to_dict(self) -> Dict[str, int]:
        return {
            "leaf_index": self.leaf_index,
            "bid": self.bid,
            "row_group": self.row_group,
            "row_count": self.row_count,
            "low": self.low,
            "high": self.high,
            "leaf_offset": self.leaf_offset,
        }


@dataclass
class PlannedFile:
    """一个目标 Parquet 文件及其按顺序写入的完整叶子行组。"""

    relative_file: str
    row_count: int = 0
    row_groups: List[PlannedRowGroup] = field(default_factory=list)

    def to_dict(self) -> Dict[str, object]:
        return {
            "relative_file": self.relative_file,
            "row_count": self.row_count,
            "row_group_count": len(self.row_groups),
            "row_groups": [row_group.to_dict() for row_group in self.row_groups],
        }


@dataclass
class FileLayoutPlan:
    """写盘前已经确定的全部文件、row group 和叶子物理引用。"""

    target_file_count: int
    target_rows_per_file: int
    total_rows: int
    files: List[PlannedFile]
    leaf_blocks: List[PhysicalBlockRef]

    def to_dict(self, column: str) -> Dict[str, object]:
        return {
            "format": "qdtree-record-layout-manifest",
            "format_version": 2,
            "column": column,
            "total_rows": self.total_rows,
            "leaf_count": len(self.leaf_blocks),
            "row_group_count": sum(
                len(planned_file.row_groups) for planned_file in self.files
            ),
            "target_file_count": self.target_file_count,
            "target_rows_per_file": self.target_rows_per_file,
            "files": [planned_file.to_dict() for planned_file in self.files],
            "leaf_blocks": [block.to_dict() for block in self.leaf_blocks],
        }


def _node_records(node: object) -> Sequence[object]:
    """从 ``[domain, size, records]`` 节点结构中读取 records。"""

    records = node[2]
    if records is None:
        raise ValueError("Qd-tree 叶子 records 已释放，无法执行 Parquet 写入")
    return records


def _node_low(node: object) -> int:
    return int(node[0][0])


def _node_high(node: object) -> int:
    return int(node[0][1])


def _node_row_count(node: object) -> int:
    return int(node[1])


def _split_row_group_counts(row_count: int, row_group_rows: int) -> List[int]:
    if row_count <= 0:
        raise ValueError("Qd-tree 叶子 records 不能为空")
    if row_group_rows <= 0:
        raise ValueError("row_group_rows 必须为正整数")
    full_group_count, remainder = divmod(row_count, row_group_rows)
    if full_group_count == 0:
        return [row_count]
    counts = [row_group_rows] * full_group_count
    if remainder:
        counts[-1] += remainder
    return counts


def plan_physical_layout(
    nodes: Sequence[object], target_file_count: int, row_group_rows: Optional[int] = None
) -> FileLayoutPlan:
    """按叶子顺序把 records 分配到指定数量的非空文件和 row group。"""

    if target_file_count <= 0:
        raise ValueError("target_file_count 必须为正整数")
    if not nodes:
        raise ValueError("没有 Qd-tree 叶子可供物理布局")
    if row_group_rows is not None and row_group_rows <= 0:
        raise ValueError("row_group_rows 必须为正整数")
    target_file_count = min(target_file_count, len(nodes))

    total_rows = sum(_node_row_count(node) for node in nodes)
    target_rows = (total_rows + target_file_count - 1) // target_file_count
    files = [PlannedFile(relative_file="data/part-00000.parquet")]
    leaf_blocks: List[PhysicalBlockRef] = []
    current_file_index = 0

    for leaf_index, node in enumerate(nodes):
        current_file = files[current_file_index]
        remaining_leaves = len(nodes) - leaf_index
        unopened_files = target_file_count - current_file_index - 1
        should_switch = bool(current_file.row_groups) and (
            current_file.row_count >= target_rows
            or remaining_leaves == unopened_files
        )
        if should_switch and current_file_index < target_file_count - 1:
            current_file_index += 1
            current_file = PlannedFile(
                relative_file="data/part-{:05d}.parquet".format(current_file_index)
            )
            files.append(current_file)

        low = _node_low(node)
        high = _node_high(node)
        row_count = _node_row_count(node)
        if row_count <= 0:
            raise ValueError("Qd-tree 叶子 records 不能为空")
        first_row_group_id = len(current_file.row_groups)
        actual_row_group_rows = min(
            PYARROW_MAX_ROW_GROUP_ROWS,
            QDTREE_TARGET_ROW_GROUP_ROWS if row_group_rows is None else row_group_rows,
        )
        leaf_offset = 0
        for chunk_row_count in _split_row_group_counts(row_count, actual_row_group_rows):
            current_file.row_groups.append(
                PlannedRowGroup(
                    leaf_index=leaf_index,
                    bid=leaf_index,
                    row_group=len(current_file.row_groups),
                    row_count=chunk_row_count,
                    low=low,
                    high=high,
                    leaf_offset=leaf_offset,
                )
            )
            leaf_offset += chunk_row_count
        current_file.row_count += row_count
        leaf_blocks.append(
            PhysicalBlockRef(
                relative_file=current_file.relative_file,
                row_group=first_row_group_id,
                row_count=row_count,
                row_group_count=len(current_file.row_groups) - first_row_group_id,
            )
        )

    if len(files) != target_file_count or any(not item.row_groups for item in files):
        raise ValueError("文件规划未能生成预期数量的非空文件")
    if sum(item.row_count for item in files) != total_rows:
        raise ValueError("文件规划行数与叶子 records 总行数不一致")
    return FileLayoutPlan(
        target_file_count=target_file_count,
        target_rows_per_file=target_rows,
        total_rows=total_rows,
        files=files,
        leaf_blocks=leaf_blocks,
    )


def write_parquet_layout(
    column: str,
    nodes: Sequence[object],
    plan: FileLayoutPlan,
    output_directory: Path,
    *,
    compression: str = "snappy",
    progress_callback: Optional[Callable[[str, Dict[str, object]], None]] = None,
) -> None:
    """按完整物理计划把旧版叶子 records 逐叶写成 Parquet row group。"""

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ModuleNotFoundError as exc:
        raise RuntimeError("写入旧版 Qd-tree Parquet 布局需要安装 pyarrow") from exc

    data_directory = output_directory / "data"
    data_directory.mkdir(parents=True, exist_ok=False)
    if progress_callback is not None:
        progress_callback("数据目录已创建", {"path": str(data_directory)})

    schema = pa.schema(
        [pa.field(column, pa.int64(), nullable=False)]
    )
    parquet_compression = None if compression.lower() == "none" else compression
    for file_index, planned_file in enumerate(plan.files, start=1):
        file_path = output_directory / Path(planned_file.relative_file)
        file_started = time.perf_counter()
        if progress_callback is not None:
            progress_callback(
                "文件开始",
                {
                    "file_index": "{}/{}".format(file_index, len(plan.files)),
                    "path": str(file_path),
                    "row_groups": len(planned_file.row_groups),
                    "rows": planned_file.row_count,
                },
            )

        writer = pq.ParquetWriter(
            str(file_path),
            schema,
            compression=parquet_compression,
            write_statistics=True,
        )
        try:
            for row_group in planned_file.row_groups:
                records = _node_records(nodes[row_group.leaf_index])
                expected_leaf_rows = plan.leaf_blocks[row_group.leaf_index].row_count
                if len(records) != expected_leaf_rows:
                    raise ValueError(
                        "BID {} 的 records 行数与物理计划不一致".format(
                            row_group.bid
                        )
                    )
                chunk_end = row_group.leaf_offset + row_group.row_count
                if chunk_end > len(records):
                    raise ValueError(
                        "BID {} 的 records 行数与物理计划不一致".format(
                            row_group.bid
                        )
                    )
                values = records[row_group.leaf_offset:chunk_end]
                leaf_table = pa.Table.from_arrays(
                    [pa.array(values, type=pa.int64())],
                    schema=schema,
                )
                writer.write_table(
                    leaf_table,
                    row_group_size=row_group.row_count,
                )
        finally:
            writer.close()

        parquet_file = pq.ParquetFile(str(file_path))
        try:
            metadata = parquet_file.metadata
        finally:
            close = getattr(parquet_file, "close", None)
            if close is not None:
                close()
        if metadata.num_row_groups != len(planned_file.row_groups):
            raise ValueError(
                "文件 {} 的实际 row-group 数 {} 与计划值 {} 不一致".format(
                    file_path,
                    metadata.num_row_groups,
                    len(planned_file.row_groups),
                )
            )
        for row_group_id, planned_group in enumerate(planned_file.row_groups):
            actual_rows = metadata.row_group(row_group_id).num_rows
            if actual_rows != planned_group.row_count:
                raise ValueError(
                    "文件 {} 行组 {} 的实际行数 {} 与叶子 records 行数 {} 不一致".format(
                        file_path,
                        row_group_id,
                        actual_rows,
                        planned_group.row_count,
                    )
                )
        if progress_callback is not None:
            progress_callback(
                "文件完成",
                {
                    "file_index": "{}/{}".format(file_index, len(plan.files)),
                    "path": str(file_path),
                    "row_groups": metadata.num_row_groups,
                    "rows": metadata.num_rows,
                    "bytes": file_path.stat().st_size,
                    "seconds": "{:.6f}".format(time.perf_counter() - file_started),
                },
            )


__all__ = [
    "FileLayoutPlan",
    "PhysicalBlockRef",
    "PYARROW_MAX_ROW_GROUP_ROWS",
    "QDTREE_TARGET_ROW_GROUP_ROWS",
    "plan_physical_layout",
    "write_parquet_layout",
]
