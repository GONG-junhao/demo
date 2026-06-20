"""
电商用户行为二分类模型训练脚本（序列预测版本）
- 任务: 预测用户在未来 30 分钟内是否会购买（基于当前 pv/cart/fav 行为）
- 模型: RandomForestClassifier
- 评估: 5折交叉验证
- 输出: 训练好的 Pipeline 保存为 model.pkl

新标签定义消除了 data leakage：
  - label=1: 当前行为是 pv/cart/fav，且未来 30 分钟内有同一 (user_id, item_id) 的 buy
  - label=0: 当前行为是 pv/cart/fav，但未来 30 分钟内没有 buy
"""

import os
import pathlib
import numpy as np
import polars as pl
import pandas as pd
from sklearn.pipeline import Pipeline
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.impute import SimpleImputer
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import cross_val_score, StratifiedKFold
from sklearn.metrics import classification_report, accuracy_score, f1_score, roc_auc_score
import joblib

# 配置
BASE_DIR = pathlib.Path(__file__).parent
DATA_FILE = str(BASE_DIR / "training_sample_20k.parquet")
MODEL_FILE = str(BASE_DIR / "model.pkl")
RANDOM_STATE = 42
N_SPLITS = 5  # 5折交叉验证


def load_and_prepare_data():
    """
    加载数据并准备特征矩阵
    返回: X_df (特征DataFrame), y (标签数组), feature_cols
    """
    print(f"[INFO] 读取训练数据: {DATA_FILE}")
    df = pl.read_parquet(DATA_FILE)
    print(f"[OK] 数据加载完成: {df.shape[0]:,} 行, {len(df.columns)} 列")
    print(f"   字段: {df.columns}")
    
    # 转换为 pandas DataFrame
    df_pd = df.to_pandas()
    
    # 从 timestamp 提取时间特征
    df_pd['hour'] = (df_pd['timestamp'] % 1000000 // 10000)  # 提取小时
    df_pd['day'] = df_pd['timestamp'] // 100000000  # 提取日期
    
    # 分离特征和标签
    X_df = df_pd.drop(columns=['label'])
    y = df_pd['label'].values
    
    print(f"\n[STAT] 特征形状: {X_df.shape[0]:,} 行 x {X_df.shape[1]} 列")
    print(f"   特征字段: {list(X_df.columns)}")
    print(f"   正样本比例: {y.mean():.2%}")
    print(f"   数据类型:\n{X_df.dtypes}")
    
    return X_df, y


def build_pipeline():
    """
    构建 sklearn Pipeline:
    - ColumnTransformer: 分别处理数值和类别特征
    - RandomForestClassifier: 分类器
    
    特征分类:
    - 数值特征: timestamp, hour, day, user_id, item_id, category_id
    - 类别特征: behavior_type (使用 OneHotEncoder)
    """
    # 数值特征列表
    numerical_cols = ["timestamp", "hour", "day", 
                      "user_id", "item_id", "category_id"]
    
    # 类别特征列表
    categorical_cols = ["behavior_type"]
    
    # 数值特征处理: 缺失值填充(中位数) -> 标准化
    numerical_transformer = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler", StandardScaler())
    ])
    
    # 类别特征处理: 缺失值填充(最常见值) -> OneHotEncoder
    categorical_transformer = Pipeline(steps=[
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("encoder", OneHotEncoder(handle_unknown="ignore", sparse_output=False))
    ])
    
    # 组合所有特征转换
    col_transformer = ColumnTransformer(
        transformers=[
            ("num", numerical_transformer, numerical_cols),
            ("cat", categorical_transformer, categorical_cols),
        ],
        remainder="drop"
    )
    
    # 完整 Pipeline: 特征转换 -> 分类器
    full_pipeline = Pipeline(steps=[
        ("preprocessor", col_transformer),
        ("classifier", RandomForestClassifier(
            n_estimators=100,
            max_depth=20,
            min_samples_split=10,
            min_samples_leaf=5,
            random_state=RANDOM_STATE,
            n_jobs=-1
        ))
    ])
    
    return full_pipeline, numerical_cols, categorical_cols


def get_feature_names_after_preprocessing(numerical_cols, categorical_cols):
    """
    获取预处理后的特征名称
    """
    # 数值特征名称保持不变
    feature_names = list(numerical_cols)
    
    # OneHotEncoder 后的特征名称
    # behavior_type 有 3 个类别: pv, cart, fav（新标签定义中不包含 buy）
    ohe_features = [f"behavior_type_{cat}" for cat in 
                    ['cart', 'fav', 'pv']]
    feature_names.extend(ohe_features)
    
    return feature_names


def train_model():
    """训练模型主函数"""
    # 1. 加载和准备数据
    print("=" * 60)
    print("电商用户行为二分类模型训练")
    print("=" * 60)
    
    X_df, y = load_and_prepare_data()
    
    # 2. 构建 Pipeline
    print("\n" + "=" * 60)
    print("构建 Pipeline...")
    print("=" * 60)
    
    full_pipeline, numerical_cols, categorical_cols = build_pipeline()
    print("[OK] Pipeline 构建完成")
    print(f"   步骤: {[step[0] for step in full_pipeline.steps]}")
    print(f"   数值特征: {numerical_cols}")
    print(f"   类别特征: {categorical_cols}")
    
    # 3. 5折交叉验证
    print("\n" + "=" * 60)
    print("执行 5 折交叉验证...")
    print("=" * 60)
    
    cv = StratifiedKFold(n_splits=N_SPLITS, shuffle=True, random_state=RANDOM_STATE)
    
    # 交叉验证 (准确率)
    cv_scores_acc = cross_val_score(full_pipeline, X_df, y, cv=cv, 
                                    scoring="accuracy", n_jobs=-1)
    print(f"\n[RESULT] 交叉验证准确率:")
    print(f"   均值: {cv_scores_acc.mean():.4f}")
    print(f"   标准差: {cv_scores_acc.std():.4f}")
    print(f"   95% 置信区间: [{cv_scores_acc.mean() - 2*cv_scores_acc.std():.4f}, "
          f"{cv_scores_acc.mean() + 2*cv_scores_acc.std():.4f}]")
    for i, score in enumerate(cv_scores_acc):
        print(f"   Fold {i+1}: {score:.4f}")
    
    # 交叉验证 (F1)
    cv_scores_f1 = cross_val_score(full_pipeline, X_df, y, cv=cv, 
                                   scoring="f1", n_jobs=-1)
    print(f"\n[RESULT] 交叉验证 F1 分数:")
    print(f"   均值: {cv_scores_f1.mean():.4f}")
    print(f"   标准差: {cv_scores_f1.std():.4f}")
    for i, score in enumerate(cv_scores_f1):
        print(f"   Fold {i+1}: {score:.4f}")
    
    # 交叉验证 (AUC)
    cv_scores_auc = cross_val_score(full_pipeline, X_df, y, cv=cv, 
                                    scoring="roc_auc", n_jobs=-1)
    print(f"\n[RESULT] 交叉验证 AUC 分数:")
    print(f"   均值: {cv_scores_auc.mean():.4f}")
    print(f"   标准差: {cv_scores_auc.std():.4f}")
    print(f"   95% 置信区间: [{cv_scores_auc.mean() - 2*cv_scores_auc.std():.4f}, "
          f"{cv_scores_auc.mean() + 2*cv_scores_auc.std():.4f}]")
    for i, score in enumerate(cv_scores_auc):
        print(f"   Fold {i+1}: {score:.4f}")
    
    # 4. 在全部数据上训练模型
    print("\n" + "=" * 60)
    print("在全部数据上训练模型...")
    print("=" * 60)
    
    full_pipeline.fit(X_df, y)
    print("[OK] 模型训练完成")
    
    # 5. 特征重要性分析
    classifier = full_pipeline.named_steps["classifier"]
    feature_importance = classifier.feature_importances_
    
    # 获取预处理后的特征名称
    all_feature_names = get_feature_names_after_preprocessing(
        numerical_cols, categorical_cols)
    
    print(f"\n[INFO] 预处理后特征总数: {len(all_feature_names)}")
    print(f"   特征名称: {all_feature_names}")
    
    # 打印前15个重要特征
    top_n = min(15, len(feature_importance))
    top_indices = np.argsort(feature_importance)[-top_n:]
    
    print(f"\n[INFO] Top {top_n} 重要特征:")
    for idx in top_indices[::-1]:
        feat_name = all_feature_names[idx] if idx < len(all_feature_names) else f"feature_{idx}"
        print(f"   {feat_name:30s}: {feature_importance[idx]:.4f}")
    
    # 6. 保存模型
    print("\n" + "=" * 60)
    print("保存模型...")
    print("=" * 60)
    
    joblib.dump(full_pipeline, MODEL_FILE)
    file_size = os.path.getsize(MODEL_FILE) / 1024 / 1024
    print(f"[OK] 模型已保存到: {MODEL_FILE}")
    print(f"   文件大小: {file_size:.2f} MB")
    
    # 7. 最终总结
    print("\n" + "=" * 60)
    print("训练完成总结")
    print("=" * 60)
    print(f"   训练样本数: {len(y):,}")
    print(f"   原始特征数: {X_df.shape[1]}")
    print(f"   编码后特征数: {feature_importance.shape[0]}")
    print(f"   交叉验证准确率: {cv_scores_acc.mean():.4f} (+/- {cv_scores_acc.std():.4f})")
    print(f"   交叉验证 F1: {cv_scores_f1.mean():.4f} (+/- {cv_scores_f1.std():.4f})")
    print(f"   交叉验证 AUC: {cv_scores_auc.mean():.4f} (+/- {cv_scores_auc.std():.4f})")
    print(f"   模型文件: {MODEL_FILE}")
    print("\n[DONE] 所有任务完成!")


if __name__ == "__main__":
    train_model()