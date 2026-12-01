"""Sieve 实验使用的 Qd-tree 工具包。

该包有意隔离在 index/qdtree 下，避免改动原有 Sieve 索引实现。实验脚本应通过
index.qdtree.qdTreeIndex.RootQdTreeIndex 访问 Qd-tree，而不是直接导入 qd_tree。
"""
