import argparse

parser = argparse.ArgumentParser(description='IndexOnLake')

# -- learned index --
parser.add_argument('--segment_error', type=int, default=100,
                    help='error for Fiting index')

parser.add_argument('--sieve_gap_percent', type=float, default=0.01,
                    help="sieve gap percent")

parser.add_argument('--largegapth', type=int, default=10,
                    help='largegapth')

# SPA 参数：fd，无命中扫描后按 fd * tscan 给列预算充值。
parser.add_argument('--spa_deposit_factor', type=float, default=0.1,
                    help='SPA fd: fraction of scan time deposited after a no-match scan')

# SPA 参数：fr，索引成功跳过 block 后按 fr * (tscan - tprobe) 再投资。
parser.add_argument('--spa_reinvest_factor', type=float, default=0.5,
                    help='SPA fr: fraction of saved scan time reinvested after a helpful index probe')

# SPA 参数：tscan，扫描一个 row group 的归一化成本。
parser.add_argument('--spa_scan_cost', type=float, default=1.0,
                    help='SPA cost model tscan')

# SPA 参数：tbuild，构建一个 row group 级 SPA 索引的归一化成本。
parser.add_argument('--spa_build_cost', type=float, default=1.0,
                    help='SPA cost model tbuild')

# SPA 参数：tprobe，探测一个已有 SPA 索引的归一化成本。
parser.add_argument('--spa_probe_cost', type=float, default=0.01,
                    help='SPA cost model tprobe')

# SPA 资源限制：最多保留多少个 row group 索引；负数表示不限制。
parser.add_argument('--spa_max_index_count', type=int, default=-1,
                    help='maximum number of SPA row-group indexes; negative means unlimited')

# SPA 资源限制：最多保留多少估算索引字节；负数表示不限制。
parser.add_argument('--spa_max_index_bytes', type=int, default=-1,
                    help='maximum estimated SPA index bytes; negative means unlimited')

# SPA 生成脚本参数：可选 workload 文件；传入后 gen_spa.py 会回放查询来预热索引。
parser.add_argument('--spa_workload_file', type=str, default="",
                    help='optional workload file replayed by gen_spa.py')

args = parser.parse_args()
