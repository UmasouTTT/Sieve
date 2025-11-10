import copy

import numpy as np
from matplotlib import pyplot as plt


plt.figure(figsize=(8, 3.5))

datasetnum = 3
index_num = 6
bar_width = 22
realbarwidth = 15
fontsize = 13

_y = [0.0001, 0.001, 0.01, 0.1, 1]
_ylabel = ["0.01", "0.1", "1", "10", "100"]

x_ticks = []
xs = [[] for i in range(index_num)]

for i in range(datasetnum):#四种选择度
    start = i * bar_width * (index_num + 1)
    tempx = [start + j * bar_width for j in range(index_num)]
    for j in range(len(tempx)):
        xs[j].append(tempx[j])
    if index_num % 2 == 1:
        x_ticks.append(tempx[int(index_num/2)])
    else:
        x_ticks.append((tempx[int(index_num/2)] + tempx[int(index_num/2)-1])/2)

x_names = ["Wikipedia(Sparse)", "Maps(Sparse)", "StoreSales(Dense)"]
# indexsearchtime = [
#     [23/100, 99/1000, 4/1000],
#     [38/1000, 910/1000, 7/1000],
#     [20/1000, 6/1000, 0.122/1000],
#     [10/1000, 36/1000, 0.17/1000],
#     [12/1000, 188/1000, 0.17/1000],
#     [19/1000, 256/1000, 0.2/1000],
#     [0.2/1000, 0.6/1000, 0.03/1000]
# ]#以秒为单位
# 代入log算sieve
indexsearchtime = [
    [0,0,0],
    [2349.01/1000, 2864.46/1000, 985.25/1000],
    [0,0,0],
    [2503.25/1000, 2928.88/1000, 986.22/1000],
    [0,0,0],
    [2625.67/1000, 3028.86/1000, 1012.06/1000]
]#以秒为单位

# indexsearchtimetxt = [
#     ["23\nms", "99\nms", "4\nms"],
#     ["38\nms", "0.9\nms", "7\nms"],
#     ["2\nms", "6\nms", "0.1\nms"],
#     ["0.2\nms", "0.8\nms", "0.1\nms"],
#     ["0.2\nms", "0.9\nms", "0.1\nms"],
#     ["0.3\nms", "0.9\nms", "0.1\nms"]
# ]#wiki sieve的三种有点奇怪 调一下

indexsearchtimetxt = [[str(round(num, 1)) + "\ns" for num in sublist] for sublist in indexsearchtime]

executetime = [
    [45.07,   29.51,  2.04],
    [28.70,   12.44,  1.98 ],
    [23.32,   9.63,   1.98 ],
    [16.29,   6.32,   1.98 ],
    [14.94,   5.58,   1.97 ],
    [10.75,   4.11,   1.98 ],
]

labels =['Sieve-0.1', 'WSieve-0.1', 'Sieve-1', 'WSieve-1',  'Sieve-10', 'WSieve-10']
# colors = ["#696969", "#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#946cbd", "#8c564b"]
colors = ["#2ca02c", "#95cf95", "#d62728", "#ea9393",  "#946cbd", "#c9b5de",  "#8c564b"]
plt.ylim((1, 1800))
plt.yscale('log')
for i in range(index_num):
    if i in [1, 3, 5]:
        plt.bar(xs[i], executetime[i], width=realbarwidth, label=labels[i], color=colors[i], hatch="/")
    else:
        plt.bar(xs[i], executetime[i], width=realbarwidth, label=labels[i], color=colors[i])

for i in range(datasetnum):
    start = i * bar_width * (index_num + 1)
    tempx = [start + j * bar_width for j in range(index_num)]
    for j in range(len(tempx)):
        if j in [1, 3, 5]:
            plt.text(tempx[j], 1, indexsearchtimetxt[j][i], color='black', ha='center', va='center', fontsize=11.5, fontweight='semibold', bbox=dict(facecolor='#E6E6FA', edgecolor='#708090', pad=0.5, linewidth=0.3))

for i in range(datasetnum):
    start = i * bar_width * (index_num + 1)
    tempx = [start + j * bar_width for j in range(index_num)]
    for j in range(len(tempx)):
        plt.text(tempx[j], executetime[j][i] * 1.23, executetime[j][i], ha='center', rotation=0, fontsize=10, color=colors[j])
        plt.text(tempx[j], executetime[j][i] * 1, "s", ha='center', rotation=0, fontsize=10, color=colors[j])

plt.legend(bbox_to_anchor=(0.87, 1.02), loc='upper center', ncol=1, borderpad=0.4, handletextpad=0.3, columnspacing=1, fontsize=fontsize, borderaxespad=0.5, frameon=False, handlelength=1.5)
plt.minorticks_off()  # 去掉最小的刻度
# plt.title("ss_ticket_number")
plt.xticks(x_ticks, x_names, rotation=0, fontsize=fontsize)
plt.yticks(fontsize=fontsize, rotation=0)
plt.tick_params('x', pad=11) #设置ticks到坐标轴的距离
plt.tick_params('y', pad=1) #设置ticks到坐标轴的距离
# plt.xlabel('Dataset', fontsize=fontsize+2)
plt.ylabel('Query end to end time\n(indexing+executing)', fontsize=fontsize+4, fontweight='bold', labelpad=1)#labelpad设置lab与坐标轴的距离
plt.tight_layout()
plt.savefig("cluster_p2p_point_query.pdf", bbox_inches='tight')
plt.show()