# M2 实时事件流 - Producer & Consumer 使用说明

## 📁 文件清单

| 文件 | 说明 |
|------|------|
| `producer.py` | 数据生产者（生成实时事件流） |
| `consumer.py` | 数据消费者（监听并统计事件） |
| `streaming_logs.jsonl` | 生成的事件数据文件（JSON Lines 格式） |

---

## 🚀 快速开始

### 方式 1：分别启动（推荐）

**步骤 1：启动 Producer（数据生产者）**
```bash
# 持续运行
python 5/producer.py

# 运行 60 秒后自动停止
python 5/producer.py --max-seconds 60
```

**步骤 2：启动 Consumer（数据消费者）**
```bash
# 在新终端中运行
python 5/consumer.py

# 自定义滑动窗口为 20 秒
python 5/consumer.py --window 20
```

---

### 方式 2：一行命令同时启动

**Windows PowerShell:**
```powershell
Start-Process python -ArgumentList "5/producer.py","--max-seconds","60"
python 5/consumer.py
```

**Windows CMD:**
```cmd
start cmd /k "python 5/producer.py --max-seconds 60 && python 5/consumer.py"
```

---

## 📊 Consumer 输出示例

```
⏱️  [  10.5s] 已处理:    300 条 | 错误:   0 条
📊 滑动窗口统计（最近 10 秒）
  👁️  点击 (view):        242 次
  🛒 加购 (cart):         46 次
  💰 购买 (purchase):     12 次
  📦 总计:               300 条
------------------------------------------------------------
```

---

## ⚙️ 参数说明

### Producer 参数

| 参数 | 说明 | 默认值 |
|------|------|--------|
| `--max-seconds` | 最大运行秒数（0=无限运行） | 0 |
| `--output` | 输出文件路径 | `streaming_logs.jsonl` |
| `--m1-data` | M1 数据文件路径 | `d:/vscode-demo/4/m1_final_clean.parquet` |

### Consumer 参数

| 参数 | 说明 | 默认值 |
|------|------|--------|
| `--file` | 要监听的 JSONL 文件路径 | `d:/vscode-demo/5/streaming_logs.jsonl` |
| `--window` | 滑动窗口大小（秒） | 10 |

---

## 🛑 停止程序

按 **Ctrl+C** 可随时优雅停止程序，会显示最终统计信息。

---

## 🔍 技术实现

### Consumer 核心机制

1. **文件轮询（Polling）**
   - 每 0.1 秒检查文件是否有新内容
   - 通过 `file.seek()` 定位到上次读取位置

2. **滑动窗口统计**
   - 维护一个时间窗口内的事件列表
   - 自动清理超过窗口时间的旧事件
   - 实时计算窗口内的 view/cart/purchase 数量

3. **异常处理**
   - JSON 解析错误容忍（跳过错误行）
   - 文件不存在时友好提示
   - Ctrl+C 安全退出并输出最终统计

---

## 📈 性能指标

测试数据（Producer 运行 30 秒）：
- **Producer 速率**: ~30-35 条/秒
- **Consumer 处理延迟**: < 0.1 秒
- **滑动窗口统计更新频率**: 每 2 秒
- **内存占用**: 滑动窗口内事件数 × 事件大小

---

## 💡 使用场景

1. **实时大屏监控**
   - Consumer 可作为数据源接入 Grafana/Superset
   - 展示实时点击率、转化率等指标

2. **流处理测试**
   - 验证 Flink/Spark Streaming 管道的数据接入
   - 模拟真实用户行为流

3. **数据分析原型**
   - 快速生成测试数据探索分析逻辑
   - 验证业务漏斗模型的合理性
