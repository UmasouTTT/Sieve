"""Run StoreSales, Wikipedia and Maps SPA workload-aware experiments in parallel."""

import os
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from workload_aware_compare_spa import run_dataset_configs_in_parallel


if __name__ == "__main__":
    ss_train_prelogs = [
        "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_range.workload",
        "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_point.workload",
        "./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware.workload",
        "./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware_point.workload",
        "./prelogs/100GB/cluster/mix/with_predict/train/storesales_cluster_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",
    ]
    ss_predict_prelogs = [
        "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_range.workload",
        "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_point.workload",
        "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware.workload",
        "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware_point.workload",
        "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",
    ]
    wiki_train_prelogs = [
        "./prelogs/my_new1/uniform/train/wiki_uniform_range_train.workload",
        "./prelogs/my_new1/uniform/train/wiki_uniform_point_train.workload",
        "./prelogs/my_new1/cluster/train/wiki_workloadAware_range_train.workload",
        "./prelogs/my_new1/cluster/train/wiki_workloadAware_point_train.workload",
        "./prelogs/my_new1/mix/train/wiki_cluster_mix_train.workload",
        "./prelogs/my_new1/mix/train/wiki_uniform_mix_train.workload",
    ]
    wiki_predict_prelogs = [
        "./prelogs/my_new1/uniform/test/wiki_uniform_range_test.workload",
        "./prelogs/my_new1/uniform/test/wiki_uniform_point_test.workload",
        "./prelogs/my_new1/cluster/test/wiki_workloadAware_range_test.workload",
        "./prelogs/my_new1/cluster/test/wiki_workloadAware_point_test.workload",
        "./prelogs/my_new1/mix/test/wiki_cluster_mix_test.workload",
        "./prelogs/my_new1/mix/test/wiki_uniform_mix_test.workload",
    ]
    maps_train_prelogs = [
        "./prelogs/my_new1/uniform/train/maps_uniform_range_train.workload",
        "./prelogs/my_new1/uniform/train/maps_uniform_point_train.workload",
        "./prelogs/my_new1/cluster/train/maps_workloadAware_range_train.workload",
        "./prelogs/my_new1/cluster/train/maps_workloadAware_point_train.workload",
        "./prelogs/my_new1/mix/train/maps_cluster_mix_train.workload",
        "./prelogs/my_new1/mix/train/maps_uniform_mix_train.workload",
    ]
    maps_predict_prelogs = [
        "./prelogs/my_new1/uniform/test/maps_uniform_range_test.workload",
        "./prelogs/my_new1/uniform/test/maps_uniform_point_test.workload",
        "./prelogs/my_new1/cluster/test/maps_workloadAware_range_test.workload",
        "./prelogs/my_new1/cluster/test/maps_workloadAware_point_test.workload",
        "./prelogs/my_new1/mix/test/maps_cluster_mix_test.workload",
        "./prelogs/my_new1/mix/test/maps_uniform_mix_test.workload",
    ]

    dataset_configs = [
        {
            "dataset_name": "ss_spa",
            "datasetdir": "/mydata/bigdata/data/StoreSales/",
            "column": "ss_ticket_number",
            "max_files": 10,
            "file_offset": 0,
            "train_prelogs": ss_train_prelogs,
            "predict_prelogs": ss_predict_prelogs,
        },
        {
            "dataset_name": "wiki_spa",
            "datasetdir": "/mydata/bigdata/data/Wikipedia/",
            "column": "pagecount",
            "max_files": 10,
            "file_offset": 0,
            "train_prelogs": wiki_train_prelogs,
            "predict_prelogs": wiki_predict_prelogs,
        },
        {
            "dataset_name": "maps_spa",
            "datasetdir": "/mydata/bigdata/data/Maps/",
            "column": "lon",
            "max_files": 10,
            "file_offset": 0,
            "train_prelogs": maps_train_prelogs,
            "predict_prelogs": maps_predict_prelogs,
        },
    ]

    run_dataset_configs_in_parallel(dataset_configs)
