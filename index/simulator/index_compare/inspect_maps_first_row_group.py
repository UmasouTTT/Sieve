"""读取指定 Parquet 文件的首个 row group 元数据。"""

from __future__ import annotations

import os

import pyarrow.parquet as pp


def inspect_first_parquet_row_group(parquet_path: str, column: str) -> None:
    """打印首个 parquet 文件的首个 row group 行数以及指定列属性。"""
    table = pp.ParquetFile(parquet_path)
    metadata = pp.read_metadata(parquet_path)

    if table.num_row_groups == 0:
        print("parquet_path={}, no row group found".format(parquet_path))
        return

    first_row_group = metadata.row_group(0)
    schema = table.schema_arrow
    column_index = schema.get_field_index(column)

    print("parquet_path={}".format(parquet_path))
    print("first_row_group_num_rows={}".format(first_row_group.num_rows))
    print("row_group_count={}".format(table.num_row_groups))

    if column_index == -1:
        print("column={} not found in schema".format(column))
        return

    field = schema.field(column_index)
    print("column_name={}".format(field.name))
    print("column_type={}".format(field.type))
    print("column_nullable={}".format(field.nullable))
    print("column_metadata={}".format(field.metadata))

    first_column_chunk = first_row_group.column(column_index)
    print("column_physical_type={}".format(first_column_chunk.physical_type))
    print("column_compression={}".format(first_column_chunk.compression))
    print("column_num_values={}".format(first_column_chunk.num_values))
    print("column_total_compressed_size={}".format(first_column_chunk.total_compressed_size))
    print("column_total_uncompressed_size={}".format(first_column_chunk.total_uncompressed_size))


if __name__ == "__main__":
    directory = "/mydata/bigdata/data/Wikipedia/"
    column = "pagecount"  

    parquet_files = sorted(
        [os.path.join(directory, file_name) for file_name in os.listdir(directory) if file_name.endswith(".parquet")]
    )
    if not parquet_files:
        raise FileNotFoundError("no parquet files found in {}".format(directory))

    inspect_first_parquet_row_group(parquet_files[0], column)
