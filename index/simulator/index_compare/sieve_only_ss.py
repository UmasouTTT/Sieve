from sieve_only import DEFAULT_A, dynamic_threshold_with_train


if __name__ == "__main__":
    directory = "/mydata/data_100/StoreSales/"
    column = "ss_ticket_number"
    segment_error = 100
    predict_prelogs = [
        "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_range.workload",
        "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_point.workload",
        "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware.workload",
        "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware_point.workload",
        "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",
    ]

    for prelog in predict_prelogs:
        print("test on prelog {}".format(prelog), flush=True)
        dynamic_threshold_with_train(directory, column, prelog, DEFAULT_A, segment_error)
