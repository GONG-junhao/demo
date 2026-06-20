import os
import sys
import json
from openai import OpenAI

# ── 安全读取密钥 ──────────────────────────────────────────
api_key = os.getenv("SILICONFLOW_API_KEY")
if not api_key:
    print("错误: 环境变量 SILICONFLOW_API_KEY 未设置")
    sys.exit(1)

client = OpenAI(
    api_key=api_key,
    base_url="https://api.siliconflow.cn/v1"
)

# ── Prompt 模板 ───────────────────────────────────────────
SYSTEM_PROMPT = """你是专业的电商数据流清洗组件。你的唯一职责是从用户评价文本中提取结构化特征，输出严格的 JSON 对象。

字段约束:
- sentiment: 情感倾向，仅限 [正面, 负面, 中性] 之一
- category: 问题归属，仅限 [物流, 质量, 价格, 服务, 综合] 之一
- summary: 核心诉求概括，严格 ≤15 个汉字，不得包含标点符号

请仅返回一个纯净的 JSON 对象，绝不要包含诸如"好的"、"这是你的JSON"等任何额外解释性文本，也不要包含 Markdown 代码块标记。"""

USER_TEMPLATE = "评价内容:\n{review}"

# ── 测试数据（真实评价）───────────────────────────────────
test_review = (
    "做父母一定要有刘墉这样的心态，不断地学习，不断地进步，不断地给自己补充新鲜血液，"
    "让自己保持一颗年轻的心。我想，这是他能很好的和孩子沟通的一个重要因素。读刘墉的文章，"
    "总能让我看到一个快乐的平易近人的父亲，他始终站在和孩子同样的高度，给孩子创造着一个"
    "充满爱和自由的生活环境。很喜欢刘墉在字里行间流露出的做父母的那种小狡黠，让人总是"
    "忍俊不禁，父母和子女之间有时候也是一种战斗，武力争斗过于低级了，智力较量才更有趣味。"
    "所以，做父母的得加把劲了，老思想老观念注定会一败涂地，生命不息，学习不止。"
    "家庭教育，真的是乐在其中。"
)

# ── API 调用 ──────────────────────────────────────────────
response = client.chat.completions.create(
    model="deepseek-ai/DeepSeek-V4-Flash",
    messages=[
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": USER_TEMPLATE.format(review=test_review)}
    ],
    response_format={"type": "json_object"},
    temperature=0.1
)

# ── 解析 & 验证 ───────────────────────────────────────────
raw = response.choices[0].message.content
print("=" * 60)
print("【原始返回字符串】")
print(raw)
print("=" * 60)

try:
    data = json.loads(raw)
except json.JSONDecodeError as e:
    print(f"JSON 解析失败: {e}")
    sys.exit(1)

print("\n【反序列化后的 Python 字典】")
print(json.dumps(data, ensure_ascii=False, indent=2))
print("=" * 60)

# ── 逐字段验证 ────────────────────────────────────────────
print("\n【逐字段验证】")

SENTIMENT_VALUES = {"正面", "负面", "中性"}
CATEGORY_VALUES = {"物流", "质量", "价格", "服务", "综合"}

sentiment = data.get("sentiment", "")
category = data.get("category", "")
summary = data.get("summary", "")

# 验证 sentiment
if sentiment in SENTIMENT_VALUES:
    print(f"  ✅ sentiment = '{sentiment}' (在合法范围内)")
else:
    print(f"  ❌ sentiment = '{sentiment}' (非法值，允许: {SENTIMENT_VALUES})")

# 验证 category
if category in CATEGORY_VALUES:
    print(f"  ✅ category  = '{category}' (在合法范围内)")
else:
    print(f"  ❌ category  = '{category}' (非法值，允许: {CATEGORY_VALUES})")

# 验证 summary 长度
if len(summary) <= 15:
    print(f"  ✅ summary   = '{summary}' (长度 {len(summary)}，≤15)")
else:
    print(f"  ❌ summary   = '{summary}' (长度 {len(summary)}，超过15)")
