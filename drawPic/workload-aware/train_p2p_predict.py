import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from sklearn.model_selection import train_test_split
from sklearn.linear_model import LinearRegression
from sklearn.ensemble import RandomForestRegressor
from xgboost import XGBRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.preprocessing import PolynomialFeatures
from sklearn.pipeline import Pipeline
import warnings

warnings.filterwarnings('ignore')

# 假设您有两个数组：data_sizes 和 execution_times
# 这里我创建示例数据，您可以用自己的数据替换这些数组
# data_sizes = [您的数据量数组]
# execution_times = [您的执行时间数组]

# 创建示例数据（请用您的实际数据替换这部分）
# np.random.seed(42)
# data_sizes = np.random.exponential(scale=50, size=1000)
# data_sizes = np.clip(data_sizes, 1, 200)  # 限制在1-200GB范围内
# execution_times = 2 + 0.5 * data_sizes + 0.01 * data_sizes ** 1.5 + np.random.normal(0, 5, 1000)
# execution_times = np.abs(execution_times)  # 确保时间为正
data_sizes = [27000, 48000, 180, 6000, 819, 161, 47, 62000, 12000, 172, 10000, 2100, 340, 4.8, 4900, 73, 13, 13, 7.6,
              7.1, 7, 47000, 48000, 43000, 26000, 19000, 18000, 16000, 77000, 32000, 79000, 19000, 4200, 2300, 1800,
              4900, 67.2, 1200, 14, 8.2, 7.77, 7.68, 47000, 48000, 47000, 39000, 38000, 38000, 38000, 77000, 31000,
              78000, 19000, 5000, 4000, 4000, 4900, 74, 4800, 16.5, 11, 11, 11, 47000, 48000, 48000, 46000, 46000, 46000,
              46000, 76000, 37000, 79000, 27000, 17000, 16000, 16000, 4900, 133, 5400, 72.7, 67, 67, 67]
execution_times = [275, 481, 3.8, 60.9, 10.47, 3.6, 2.46, 1067, 204, 4.7, 175, 37.5, 15.5, 2.08, 56.4, 2.7, 2.1, 2.1, 2.0,
                   2.0, 2.0, 464, 480, 432, 258, 190, 175, 162, 1336, 548, 1357, 318, 73.1, 39.6, 31.7, 56.8, 2.7, 15.6,
                   2.1, 2.0, 2.0, 2.0, 465, 481, 466, 388, 380, 377, 375, 1352, 543, 1372, 336, 95.4, 70.2, 68.9, 57.3, 2.8,
                   55.9, 2.1, 2.0, 2.0, 2.0, 467, 480, 479, 457, 457, 457, 457, 1313, 641, 1370, 467, 296, 286, 281, 56.7,
                   3.4, 62.3, 2.7, 2.7, 2.7, 2.7]
dataset_labels = [1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3,
               1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3,
               1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3,
               1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3,]
print(len(data_sizes), len(execution_times), len(dataset_labels))

data = pd.DataFrame({
    'data_size': data_sizes,
    'dataset_label': dataset_labels,
    'execution_time': execution_times
})

print("数据统计信息:")
print(data.describe())
print("\n数据集标签分布:")
print(data['dataset_label'].value_counts().sort_index())

# 2. 特征工程和数据预处理
# 分离特征和目标变量
X = data[['data_size', 'dataset_label']]
y = data['execution_time']

# 划分训练集和测试集
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.01, random_state=42)

print(f"\n训练集大小: {X_train.shape[0]}")
print(f"测试集大小: {X_test.shape[0]}")



models = {
    # "Linear Regression": NonNegativeRegressor(RandomForestRegressor(n_estimators=100, random_state=42)),
    "Random Forest": RandomForestRegressor(n_estimators=100, random_state=42),
    "XGBoost": XGBRegressor(n_estimators=100, random_state=42)
}

results = {}

for name, model in models.items():
    # 训练模型
    model.fit(X_train, y_train)
    y_pred = model.predict(X_test)

    # 评估
    mae = mean_absolute_error(y_test, y_pred)
    mse = mean_squared_error(y_test, y_pred)
    rmse = np.sqrt(mse)
    r2 = r2_score(y_test, y_pred)

    results[name] = {
        'model': model,
        'mae': mae,
        'mse': mse,
        'rmse': rmse,
        'r2': r2
    }

    print(f"\n{name} 性能:")
    print(f"MAE: {mae:.2f}")
    print(f"MSE: {mse:.2f}")
    print(f"RMSE: {rmse:.2f}")
    print(f"R²: {r2:.4f}")

# 找出最佳模型
best_model_name = max(results, key=lambda x: results[x]['r2'])
best_model = results[best_model_name]['model']
print(f"\n最佳模型: {best_model_name}")

# 4. 可视化结果
plt.figure(figsize=(15, 10))

# 实际vs预测值散点图
plt.subplot(2, 2, 1)

y_pred_best = best_model.predict(X_test)

plt.scatter(y_test, y_pred_best, alpha=0.5)
plt.plot([y_test.min(), y_test.max()], [y_test.min(), y_test.max()], 'r--')
plt.xlabel('实际执行时间')
plt.ylabel('预测执行时间')
plt.title(f'{best_model_name}: 实际vs预测值')
plt.grid(True)

# 数据量与执行时间关系（按数据集标签分组）
plt.subplot(2, 2, 2)
for label in sorted(data['dataset_label'].unique()):
    mask = X_test['dataset_label'] == label
    plt.scatter(X_test[mask]['data_size'], y_test[mask], alpha=0.5, label=f'数据集{label}实际')

    # 创建预测曲线
    test_data = pd.DataFrame({
        'data_size': np.linspace(X_test['data_size'].min(), X_test['data_size'].max(), 100),
        'dataset_label': label
    })

    if 'Categorical' in best_model_name:
        test_data_str = test_data.copy()
        test_data_str['dataset_label'] = test_data_str['dataset_label'].astype(str)
        pred_curve = best_model.predict(test_data_str)
    else:
        pred_curve = best_model.predict(test_data)

    plt.plot(test_data['data_size'], pred_curve, label=f'数据集{label}预测')

plt.xlabel('数据量')
plt.ylabel('执行时间')
plt.title('数据量与执行时间关系（按数据集标签分组）')
plt.legend()
plt.grid(True)

# 残差图
plt.subplot(2, 2, 3)
residuals = y_test - y_pred_best
plt.scatter(y_pred_best, residuals, alpha=0.5)
plt.axhline(y=0, color='r', linestyle='--')
plt.xlabel('预测值')
plt.ylabel('残差')
plt.title('残差分析')
plt.grid(True)

# 模型性能比较
plt.subplot(2, 2, 4)
model_names = list(results.keys())
r2_scores = [results[name]['r2'] for name in model_names]
plt.bar(range(len(model_names)), r2_scores)
plt.xticks(range(len(model_names)), model_names, rotation=45, ha='right')
plt.title('模型R²分数比较')
plt.ylabel('R²分数')
plt.grid(True)

plt.tight_layout()
plt.show()

# 5. 使用最佳模型进行预测示例
print("\n预测示例:")
sample_data = pd.DataFrame({
    'data_size': [27000, 180, 62000, 172, 4900, 73],
    'dataset_label': [1, 1, 2, 2, 3, 3]
})


predictions = best_model.predict(sample_data)

for i, (_, row) in enumerate(sample_data.iterrows()):
    print(
        f"数据量: {row['data_size']:.1f}, 数据集标签: {row['dataset_label']} → 预测执行时间: {predictions[i]:.2f}秒")

# 6. 特征重要性分析（对于树模型）

# 7. 保存模型（可选）
import joblib

joblib.dump(best_model, 'block_num/query_time_predictor_with_label.pkl')
print("\n最佳模型已保存为 'query_time_predictor_with_label.pkl'")

