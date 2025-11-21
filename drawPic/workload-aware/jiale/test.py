executetime = [
    [43.29,   36.67,  2.06,],
    [43.29,   34.77,  2.06,],
    [32.24,   13.29,  1.99,],
    [32.24,   12.78,  1.99,],
    [28.59,   9.19,   1.99,],
    [28.59,   9.07,   1.99,],
]

# 39.65
# 53.36
# 48.02

# 9.04
# 7.98
# 5.18

max_ratio = 0
for i in [0, 2, 4]:
    for j in range(3):
        t = (executetime[i][j] - executetime[i+1][j]) / executetime[i][j]
        max_ratio = max(max_ratio, t)

print(round(max_ratio * 100, 2))