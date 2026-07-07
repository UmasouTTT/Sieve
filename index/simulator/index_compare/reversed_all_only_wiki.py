from reversed_all_only import dynamic_threshold_with_train


if __name__ == "__main__":
    directory = "/mydata/bigdata/data/Wikipedia/"
    column = "pagecount"
    predict_prelogs = [
        "./prelogs/my_new1/uniform/test/wiki_uniform_range_test.workload",
        "./prelogs/my_new1/uniform/test/wiki_uniform_point_test.workload",
        "./prelogs/my_new1/cluster/test/wiki_workloadAware_range_test.workload",
        "./prelogs/my_new1/cluster/test/wiki_workloadAware_point_test.workload",
        "./prelogs/my_new1/mix/test/wiki_cluster_mix_test.workload",
        "./prelogs/my_new1/mix/test/wiki_uniform_mix_test.workload",
    ]

    for prelog in predict_prelogs:
        print("test on prelog {}".format(prelog), flush=True)
        dynamic_threshold_with_train(directory, column, prelog)

