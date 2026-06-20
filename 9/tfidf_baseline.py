import warnings
import numpy as np
import pandas as pd
import matplotlib
matplotlib.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
matplotlib.rcParams["axes.unicode_minus"] = False
import matplotlib.pyplot as plt
import lightgbm as lgb
import shap
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.preprocessing import OrdinalEncoder
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, roc_auc_score
from scipy.sparse import hstack, csr_matrix, issparse

warnings.filterwarnings("ignore", category=UserWarning)

# ── 1. 读取数据 ────────────────────────────────────────
df = pd.read_csv("d:/vscode-demo/9/batch_1000_features.csv")

# ── 2. TF-IDF 稀疏矩阵 ─────────────────────────────────
tfidf = TfidfVectorizer(analyzer="char", max_features=500)
X_text_sparse = tfidf.fit_transform(df["review"].fillna(""))

# ── 3. 稠密特征数字化 ──────────────────────────────────
llm_cols = ["cat", "sentiment", "category"]
df[llm_cols] = df[llm_cols].fillna("Unknown")
encoder = OrdinalEncoder()
X_dense = encoder.fit_transform(df[llm_cols])

# ── 4. Sparse-Dense 融合 ──────────────────────────────
X_fused = hstack([X_text_sparse, csr_matrix(X_dense)])
y = df["label"]

# ── 5. 消融实验 ────────────────────────────────────────
datasets = {
    "Baseline A (TF-IDF only)": X_text_sparse,
    "Baseline B (LLM only)":   csr_matrix(X_dense),
    "Fused C (TF-IDF + LLM)":  X_fused,
}

print("=" * 60)
print(f"{'实验组':<28s} {'维度':>6s}  {'Accuracy':>10s}  {'AUC':>8s}")
print("-" * 60)

models = {}
scores = {}
for name, X in datasets.items():
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )
    clf = lgb.LGBMClassifier(n_estimators=100, random_state=42, verbose=-1)
    clf.fit(X_train, y_train)
    y_pred = clf.predict(X_test)
    y_proba = clf.predict_proba(X_test)[:, 1]

    acc = accuracy_score(y_test, y_pred)
    auc = roc_auc_score(y_test, y_proba)
    scores[name] = {"acc": acc, "auc": auc}
    models[name] = clf

    # 只保留 Fused C 的测试集供 SHAP 使用
    if "Fused" in name:
        X_test_fused = X_test
        y_test_fused = y_test

    print(f"{name:<28s} {X.shape[1]:>6d}  {acc:>10.4f}  {auc:>8.4f}")

print("=" * 60)

# ── 6. SHAP 分析 (基于 Fused C) ────────────────────────
print("\n>>> SHAP 分析 (Fused C)")
clf_c = models["Fused C (TF-IDF + LLM)"]

explainer = shap.TreeExplainer(clf_c)

# 取前 200 条测试样本计算 SHAP（加速），也可全量
X_sample = X_test_fused[:200]
shap_values = explainer.shap_values(X_sample)

# 二分类：shap_values 是 list [class0_array, class1_array]，取正类
if isinstance(shap_values, list):
    sv = shap_values[1]
else:
    sv = shap_values
if issparse(sv):
    sv = sv.toarray()

expected_value = explainer.expected_value
if isinstance(expected_value, (list, np.ndarray)):
    expected_value = float(expected_value[1]) if len(expected_value) > 1 else float(expected_value[0])
else:
    expected_value = float(expected_value)

# ── 7. 构建特征名 ──────────────────────────────────────
tfidf_names = [f"字_{c}" for c in tfidf.get_feature_names_out()]
feature_names = tfidf_names + llm_cols

# ── 8. 绘制第 0 条样本的瀑布图 ──────────────────────────
row_data = np.asarray(X_sample[0].todense()).flatten()

explanation = shap.Explanation(
    values=sv[0],
    base_values=expected_value,
    data=row_data,
    feature_names=feature_names
)
shap.plots.waterfall(explanation, max_display=15, show=False)
plt.tight_layout()
plt.savefig("d:/vscode-demo/9/shap_waterfall.png", dpi=150, bbox_inches="tight")
plt.close()
print("瀑布图已保存至: d:/vscode-demo/9/shap_waterfall.png")

# ── 9. LLM 特征 vs TF-IDF 特征的 SHAP 贡献对比 ────────
# 取绝对 SHAP 均值，看哪类特征整体推动力更大
shap_abs_mean = np.abs(sv).mean(axis=0)

tfidf_contribution = shap_abs_mean[:500].sum()
llm_contribution = shap_abs_mean[500:].sum()

print(f"\nTF-IDF 特征 (500维) 总 |SHAP|: {tfidf_contribution:.4f}")
print(f"LLM 特征   (  3维) 总 |SHAP|: {llm_contribution:.4f}")
print(f"LLM 单维平均贡献: {llm_contribution/3:.4f}  vs  TF-IDF 单维平均: {tfidf_contribution/500:.4f}")

# 列出贡献 Top 10 的特征名
top10 = np.argsort(shap_abs_mean)[::-1][:10]
print("\n|SHAP| 贡献 Top 10 特征:")
for rank, idx in enumerate(top10, 1):
    print(f"  {rank:2d}. {feature_names[idx]:12s}  |SHAP|={shap_abs_mean[idx]:.4f}")
