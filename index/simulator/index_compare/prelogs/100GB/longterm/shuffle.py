import random

input_file = "wiki_cluster_longterm_mix.workload"

with open(input_file, 'r', encoding='utf-8') as f:
    lines = f.readlines()

total_lines = len(lines)
print(f"文件总行数: {total_lines}")

# 按块处理
shuffled_lines = []

block1 = lines[0:600]
print(len(block1))
block2 = lines[600:1800]
print(len(block2))
block3 = lines[1800:]
print(len(block3))

random.shuffle(block1)
shuffled_lines.extend(block1)

random.shuffle(block2)
shuffled_lines.extend(block2)

random.shuffle(block3)
shuffled_lines.extend(block3)




# 写入输出文件
with open("./shuffle/{}".format(input_file), 'w+', encoding='utf-8') as f:
    f.writelines(shuffled_lines)