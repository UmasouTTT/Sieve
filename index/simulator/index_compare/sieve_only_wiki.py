from sieve_only import DEFAULT_A, dynamic_threshold_with_train


if __name__ == "__main__":
    directory = "/mydata/bigdata/data/Wikipedia/"
    column = "pagecount"
    segment_error = 100
    predict_prelogs = [
        "./prelogs/my_new1/uniform/test/wiki_uniform_range_test.workload",  # uniform range 测试 workload。
        "./prelogs/my_new1/uniform/test/wiki_uniform_point_test.workload",  # uniform point 测试 workload。
        "./prelogs/my_new1/cluster/test/wiki_workloadAware_range_test.workload",  # cluster range 测试 workload。
        "./prelogs/my_new1/cluster/test/wiki_workloadAware_point_test.workload",  # cluster point 测试 workload。
        "./prelogs/my_new1/mix/test/wiki_cluster_mix_test.workload",  # cluster mix 测试 workload。
        "./prelogs/my_new1/mix/test/wiki_uniform_mix_test.workload",  # uniform mix 测试 workload。
    ]

    for prelog in predict_prelogs:
        print("test on prelog {}".format(prelog), flush=True)
        dynamic_threshold_with_train(directory, column, prelog, DEFAULT_A, segment_error)
