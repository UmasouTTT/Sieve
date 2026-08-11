"""Run StoreSales, Wikipedia and Maps SPA workload-aware experiments in parallel."""

import os
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from workload_aware_compare_spa import run_dataset_configs_in_parallel


if __name__ == "__main__":
    # ss_train_prelogs = [
    #     "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_range.workload",
    #     "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_point.workload",
    #     "./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware.workload",
    #     "./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware_point.workload",
    #     "./prelogs/100GB/cluster/mix/with_predict/train/storesales_cluster_mix.workload",
    #     "./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",
    # ]
    # ss_predict_prelogs = [
    #     "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_range.workload",
    #     "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_point.workload",
    #     "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware.workload",
    #     "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware_point.workload",
    #     "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",
    #     "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",
    # ]
    # wiki_train_prelogs = [
    #     "./prelogs/my_new1/uniform/train/wiki_uniform_range_train.workload",
    #     "./prelogs/my_new1/uniform/train/wiki_uniform_point_train.workload",
    #     "./prelogs/my_new1/cluster/train/wiki_workloadAware_range_train.workload",
    #     "./prelogs/my_new1/cluster/train/wiki_workloadAware_point_train.workload",
    #     "./prelogs/my_new1/mix/train/wiki_cluster_mix_train.workload",
    #     "./prelogs/my_new1/mix/train/wiki_uniform_mix_train.workload",
    # ]
    # wiki_predict_prelogs = [
    #     "./prelogs/my_new1/uniform/test/wiki_uniform_range_test.workload",
    #     "./prelogs/my_new1/uniform/test/wiki_uniform_point_test.workload",
    #     "./prelogs/my_new1/cluster/test/wiki_workloadAware_range_test.workload",
    #     "./prelogs/my_new1/cluster/test/wiki_workloadAware_point_test.workload",
    #     "./prelogs/my_new1/mix/test/wiki_cluster_mix_test.workload",
    #     "./prelogs/my_new1/mix/test/wiki_uniform_mix_test.workload",
    # ]
    # maps_train_prelogs = [
    #     "./prelogs/my_new1/uniform/train/maps_uniform_range_train.workload",
    #     "./prelogs/my_new1/uniform/train/maps_uniform_point_train.workload",
    #     "./prelogs/my_new1/cluster/train/maps_workloadAware_range_train.workload",
    #     "./prelogs/my_new1/cluster/train/maps_workloadAware_point_train.workload",
    #     "./prelogs/my_new1/mix/train/maps_cluster_mix_train.workload",
    #     "./prelogs/my_new1/mix/train/maps_uniform_mix_train.workload",
    # ]
    # maps_predict_prelogs = [
    #     "./prelogs/my_new1/uniform/test/maps_uniform_range_test.workload",
    #     "./prelogs/my_new1/uniform/test/maps_uniform_point_test.workload",
    #     "./prelogs/my_new1/cluster/test/maps_workloadAware_range_test.workload",
    #     "./prelogs/my_new1/cluster/test/maps_workloadAware_point_test.workload",
    #     "./prelogs/my_new1/mix/test/maps_cluster_mix_test.workload",
    #     "./prelogs/my_new1/mix/test/maps_uniform_mix_test.workload",
    # ]

    # dataset_configs = [
    #     {
    #         "dataset_name": "ss_spa",
    #         "datasetdir": "/mydata/bigdata/data/StoreSales/",
    #         "column": "ss_ticket_number",
    #         "max_files": 10,
    #         "file_offset": 0,
    #         "train_prelogs": ss_train_prelogs,
    #         "predict_prelogs": ss_predict_prelogs,
    #     },
    #     {
    #         "dataset_name": "wiki_spa",
    #         "datasetdir": "/mydata/bigdata/data/Wikipedia/",
    #         "column": "pagecount",
    #         "max_files": 10,
    #         "file_offset": 0,
    #         "train_prelogs": wiki_train_prelogs,
    #         "predict_prelogs": wiki_predict_prelogs,
    #     },
    #     {
    #         "dataset_name": "maps_spa",
    #         "datasetdir": "/mydata/bigdata/data/Maps/",
    #         "column": "lon",
    #         "max_files": 10,
    #         "file_offset": 0,
    #         "train_prelogs": maps_train_prelogs,
    #         "predict_prelogs": maps_predict_prelogs,
    #     },
    # ]
    dataset_configs = [
        {
            "dataset_name": "maps_alpha_0_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_point_test",
            "max_index_bytes": 5386803103 / 0.62
        },
        {
            "dataset_name": "maps_alpha_0_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_range_test",
            "max_index_bytes": 5386803052 / 0.62
        },
        
        {
            "dataset_name": "maps_alpha_0_25_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_25/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_point_test",
            "max_index_bytes": 5339745457 / 0.62
        },
        {
            "dataset_name": "maps_alpha_0_25_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_25/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_range_test",
            "max_index_bytes": 5339745457 / 0.62
        },
        
        {
            "dataset_name": "maps_alpha_0_5_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_5/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_point_test",
            "max_index_bytes": 5008288202 / 0.62
        },
        {
            "dataset_name": "maps_alpha_0_5_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_5/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_range_test",
            "max_index_bytes": 5008288202 / 0.62
        },      
                
        {
            "dataset_name": "maps_alpha_0_75_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_75/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_point_test",
            "max_index_bytes": 3871003600 / 0.62
        },
        {
            "dataset_name": "maps_alpha_0_75_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_75/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_range_test",
            "max_index_bytes": 3871003583 / 0.62
        },        
        
        {
            "dataset_name": "maps_alpha_1_0_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_point_test",
            "max_index_bytes": 1541400864 / 0.62
        },
        {
            "dataset_name": "maps_alpha_1_0_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_range_test",
            "max_index_bytes": 1541400864 / 0.62
        },        
        
        {
            "dataset_name": "maps_alpha_1_25_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_25/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_point_test",
            "max_index_bytes": 214792601 / 0.62
        },
        {
            "dataset_name": "maps_alpha_1_25_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_25/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_range_test",
            "max_index_bytes": 214792121 / 0.62
        },        
        
        {
            "dataset_name": "maps_alpha_1_5_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_5/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_point_test",
            "max_index_bytes": 39809469 / 0.62
        },
        {
            "dataset_name": "maps_alpha_1_5_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_5/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_range_test",
            "max_index_bytes": 39809629 / 0.62
        },        
        
        {
            "dataset_name": "maps_alpha_1_75_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_75/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_point_test",
            "max_index_bytes": 20551454 / 0.62
        },
        {
            "dataset_name": "maps_alpha_1_75_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_75/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_range_test",
            "max_index_bytes": 20551454 / 0.62
        },        
        
        {
            "dataset_name": "maps_alpha_2_0_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_point_test",
            "max_index_bytes": 17273503 / 0.62
        },
        {
            "dataset_name": "maps_alpha_2_0_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_range_test",
            "max_index_bytes": 17273503 / 0.62
        },        
        
        {
            "dataset_name": "maps_alpha_2_5_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_5/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_point_test",
            "max_index_bytes": 437954 / 0.62
        },
        {
            "dataset_name": "maps_alpha_2_5_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_5/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_range_test",
            "max_index_bytes": 437954 / 0.62
        },        
        
        {
            "dataset_name": "maps_alpha_3_0_uniform_point",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_3_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_point_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_point_test",
            "max_index_bytes": 137412 / 0.62
        },
        {
            "dataset_name": "maps_alpha_3_0_uniform_range",
            "datasetdir": "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_3_0/",
            "column": "key",
            "max_files": 1,
            "file_offset": 1,
            "train_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_range_train",
            "predict_prelogs": "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_range_test",
            "max_index_bytes": 137412 / 0.62
        },        
        
          
    ]
    run_dataset_configs_in_parallel(dataset_configs, max_parallel_processes=8)
