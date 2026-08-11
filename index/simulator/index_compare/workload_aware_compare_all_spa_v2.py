"""Run StoreSales, Wikipedia and Maps SPA v2 workload-aware experiments in parallel."""

import os
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from workload_aware_compare_spa_v2 import run_dataset_configs_in_parallel


if __name__ == "__main__":
    train_ss_prelogs = ["./prelogs/generated_one_tenth/store_sales.workload"]
    train_wiki_prelogs = ["./prelogs/generated_one_tenth/wiki.workload"]
    train_maps_prelogs = ["./prelogs/generated_one_tenth/maps.workload"]
    ss_prelogs = ["./prelogs/store_sales_100.workload"]
    wiki_prelogs = ["./prelogs/wiki.workload"]
    maps_prelogs = ["./prelogs/maps.workload"]
    spa_budget_ratio = 0.62

    dataset_configs = [
        # {
        #     "dataset_name": "ss_spa",
        #     "datasetdir": "/mydata/bigdata/data/StoreSales/",
        #     "column": "ss_ticket_number",
        #     "max_files": -1,
        #     "file_offset": 0,
        #     "max_index_bytes": 72 * 1024 * 1024 / spa_budget_ratio * 64 / 25,
        #     "train_prelogs": train_ss_prelogs,
        #     "predict_prelogs": ss_prelogs,
        # },
        {
            "dataset_name": "wiki_spa",
            "datasetdir": "/mydata/bigdata/data/Wikipedia/",
            "column": "pagecount",
            "max_files": -1,
            "file_offset": 0,
            "max_index_bytes": 600 * 1024 * 1024 / spa_budget_ratio * 64 / 38,
            "train_prelogs": train_wiki_prelogs,
            "predict_prelogs": wiki_prelogs,
        },
        {
            "dataset_name": "maps_spa",
            "datasetdir": "/mydata/bigdata/data/Maps/",
            "column": "lon",
            "max_files": -1,
            "file_offset": 0,
            "max_index_bytes": 1000 * 1024 * 1024 / spa_budget_ratio * 64 / 32,
            "train_prelogs": train_maps_prelogs,
            "predict_prelogs": maps_prelogs,
        },
    ]

    run_dataset_configs_in_parallel(dataset_configs)
