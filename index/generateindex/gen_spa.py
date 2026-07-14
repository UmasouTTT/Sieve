import os  # 导入 os，用于稳定地定位项目根目录。
import sys  # 导入 sys，用于把项目根目录加入模块搜索路径。
import time  # 导入 time，用于统计 SPA 初始化和 workload 回放耗时。

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))  # 定位 Sieve_Space_Allocation 项目根目录。
if PROJECT_ROOT not in sys.path:  # 避免重复插入项目根目录。
    sys.path.insert(0, PROJECT_ROOT)  # 将项目根目录放到 sys.path 最前。

from param import args  # 导入项目统一命令行参数对象。
from index.spaIndex import RootSPAIndex  # 导入 SPA 的 Index 适配器。
from index.spaceAllocator.spa_cost_calibration import calibrate_spa_costs  # 导入 SPA 成本自动标定逻辑。

CALIBRATION_RANDOM_SEED = 0  # 固定标定随机种子，保证实验可复现。
CALIBRATION_MIN_BLOCKS = 4  # 标定时至少随机采样 4 个 row group。
CALIBRATION_MAX_BLOCKS = 16  # 标定时至多随机采样 16 个 row group。


def resolve_dataset_directory():  # 根据命令行参数推导数据集目录。
    is_single_file = args.singleFile  # 读取是否使用单文件/子目录数据集的开关。
    if args.wltype == "tpch" or args.wltype == "tpcds":  # 处理 TPC-H 和 TPC-DS 数据集。
        if is_single_file:  # 如果使用单文件版本。
            return "/mydata/bigdata/data/{}_{}/{}sub/".format(  # 返回单文件子目录路径。
                args.wltype, args.sf, args.table  # 填入 workload 类型、规模因子和表名。
            )
        return "/mydata/bigdata/data/{}_{}/{}/".format(args.wltype, args.sf, args.table)  # 返回完整表目录路径。
    if args.wltype == "wiki":  # 处理 Wikipedia 数据集。
        if is_single_file:  # 如果使用单文件子集版本。
            return "/mydata/bigdata/data/wikipediasub/"  # 返回 Wikipedia 子集目录。
        return "/mydata/bigdata/data/wikipedia/"  # 返回完整 Wikipedia 数据目录。
    if args.wltype == "openstreet":  # 处理 OpenStreetMap 数据集。
        args.column = "lon"  # OpenStreetMap 实验默认索引经度列。
        return "/mydata/bigdata/data/openstreet/parquet/"  # 返回 OpenStreetMap Parquet 目录。
    if args.wltype == "worse_data":  # 处理 worst-case 合成数据集。
        args.column = "liuid"  # worst-case 数据默认列名。
        return "/mydata/bigdata/data/worse_data/"  # 返回 worst-case 数据目录。
    raise ValueError("unsupported wltype: {}".format(args.wltype))  # 未知 workload 类型直接报错。


def optional_limit(value):  # 将命令行中的资源上限参数转换为 None 或正整数。
    return None if value is None or int(value) < 0 else int(value)  # 负数表示不限制，非负数表示实际上限。


def apply_calibrated_costs(spa, costs):  # 把自动标定出的成本写回到当前 SPA 对象。
    spa.allocator.cost_model.scan_cost = costs.scan_cost  # 更新 tscan：真实扫描单个 row group 的平均时间。
    spa.allocator.cost_model.build_cost = costs.build_cost  # 更新 tbuild：真实构建单块索引的平均时间。
    spa.allocator.cost_model.probe_cost = costs.probe_cost  # 更新 tprobe：真实 probe 单块索引的平均 CPU 时间。


if __name__ == "__main__":  # 仅在脚本直接执行时运行入口逻辑。
    directory = resolve_dataset_directory()  # 根据参数解析数据目录。
    column = args.column  # 读取目标索引列。
    starttime = time.time()  # 记录开始时间。
    spa = RootSPAIndex(  # 创建 SPA 根索引对象。
        directory,  # 传入数据目录。
        [column],  # 传入单列列表，保持与项目其它索引接口一致。
        deposit_factor=args.spa_deposit_factor,  # 传入 fd：无命中扫描后的预算充值比例。
        reinvest_factor=args.spa_reinvest_factor,  # 传入 fr：成功跳过后的收益再投资比例。
        scan_cost=0.0,  # 先占位为 0，稍后通过真实随机采样的 row group 自动标定 tscan。
        build_cost=0.0,  # 先占位为 0，稍后通过真实随机采样的 row group 自动标定 tbuild。
        probe_cost=0.0,  # 先占位为 0，稍后通过真实随机采样的 row group 自动标定 tprobe。
        max_index_count=optional_limit(args.spa_max_index_count),  # 传入索引数量上限；负数转为无限制。
        max_index_bytes=optional_limit(args.spa_max_index_bytes),  # 传入索引空间上限；负数转为无限制。
        print_progress=True,  # 打开进度输出，方便长时间构建时观察状态。
    )  # SPA 索引对象创建结束。
    spa.generateIndexes()  # 初始化 row group min/max 元数据，此时不预建 block 索引。
    costs = calibrate_spa_costs(  # 真实访问所有 row group 来自动标定三类成本。
        spa,  # 传入已经加载完元数据的 SPA 对象。
        column,  # 传入需要标定的列名。
        random_seed=CALIBRATION_RANDOM_SEED,  # 使用固定随机种子保证实验可复现。
        min_sample_blocks=CALIBRATION_MIN_BLOCKS,  # 规定最少采样多少个 row group。
        max_sample_blocks=CALIBRATION_MAX_BLOCKS,  # 规定最多采样多少个 row group。
        fallback_scan_cost=args.spa_scan_cost,  # 仅在完全无法采样时，才退回命令行里的旧成本值。
        fallback_build_cost=args.spa_build_cost,  # 仅在完全无法采样时，才退回命令行里的旧成本值。
        fallback_probe_cost=args.spa_probe_cost,  # 仅在完全无法采样时，才退回命令行里的旧成本值。
    )  # 自动标定流程结束。
    apply_calibrated_costs(spa, costs)  # 把真实测得的成本写回当前 SPA 对象。
    print(  # 输出本次真实标定的结果，便于实验日志对照。
        "spa calibrated costs for dir {}, column {} are scan_cost={}, build_cost={}, probe_cost={}, sampled_blocks={}, probe_iterations={}, scan_measurement_time={} s, build_measurement_time={} s, probe_measurement_time={} s, used_fallback={}".format(
            directory,
            column,
            costs.scan_cost,
            costs.build_cost,
            costs.probe_cost,
            costs.sampled_blocks,
            costs.probe_iterations,
            costs.scan_measurement_time,
            costs.build_measurement_time,
            costs.probe_measurement_time,
            costs.used_fallback,
        )
    )
    if args.spa_workload_file:  # 如果命令行传入了 workload 文件。
        spa.warmup_from_workload(args.spa_workload_file, column)  # 两遍分析整个 workload，并只物化最终选中的索引。
    # 索引落盘暂时停用；需要时可显式调用 spa.save_indexes(output_file)。
    # spa_index_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spa_indexes.pkl")
    # spa_index_file_bytes = spa.save_indexes(spa_index_file)
    # print("spa index file bytes is {}, dump file is {}".format(spa_index_file_bytes, spa_index_file))
    endtime = time.time()  # 记录结束时间。
    print(  # 输出实验摘要。
        "for dir {}, column {}, gen spa time is {}, summary is {}".format(
            directory, column, endtime - starttime, spa.summary()
        )
    )
