# 大数据分析全链路系统

> **轻量级高性能数据栈 + 大语言模型 API 集成项目**
>
> 端到端管线: 流式日志生成 → 实时 ML/LLM 推理 → 持久化存储 → REST API → 交互式可视化看板

---

## 目录

- [项目简介与核心特色](#项目简介与核心特色)
- [系统架构与数据流拓扑](#系统架构与数据流拓扑)
- [快速开始与部署指南](#快速开始与部署指南)
- [配置说明](#配置说明)
- [项目目录树说明](#项目目录树说明)

---

## 项目简介与核心特色

本项目基于 **轻量级高性能数据栈**（Polars、DuckDB、FastAPI、ECharts）与 **大语言模型 API 调用**，构建了一套完整的端到端大数据分析系统。项目以高校课程实验为背景，演示从数据模拟生成、流式处理、机器学习/大模型推理、持久化存储到前后端解耦可视化看板的完整工程实践能力。

### 核心技术特色

1. **千万级脱敏日志极速 ETL**
   基于 Polars Lazy API 实现哈希分桶去重（支持亿级数据），30 分钟会话窗口切分，Snappy 压缩 Parquet 输出。内建 Pandas 分块回退机制，避免大数据量下的内存溢出。

2. **流式背压管道与 ML/LLM 实时特征预测**
   有界队列（`queue.Queue`）连接多线程生产者与 Micro-Batch 消费者。水位线背压检测（85% 触发 / 30% 释放）驱动生产者指数退避。sklearn RandomForest 模型实时打分，预测用户购买概率。

3. **高并发大模型调用容错设计**
   基于 `asyncio` + `AsyncOpenAI` 实现 20 路并发异步批量提取，配合 `tenacity` 指数退避重试（最多 10 次），从容应对 SiliconFlow API 的限流、连接错误与服务端瞬态故障。

4. **前后端解耦的动态可视化看板**
   FastAPI 提供 RESTful API，从内存 DataFrame 中实时聚合查询。ECharts 单页应用实现点击下钻、正则检索、情感筛选——零构建步骤，单个 HTML 文件即用即开。

---

## 系统架构与数据流拓扑

```mermaid
graph TB
    subgraph Data_Generation["一、数据生成与批处理 ETL"]
        A1[CSV 数据生成器<br/>1/generate_csv.py] -->|原始 CSV| A2[Polars 清洗<br/>1/clean_data.py]
        A2 -->|清洗后 Parquet| A3[哈希分桶去重<br/>m1_pipeline/pipeline.py]
        A3 -->|m1_final_clean.parquet<br/>754 MB| A4[ML 样本构建<br/>7/extract_sample.py]
        A4 -->|2万条标注样本| A5[RandomForest 训练<br/>7/train_model.py]
        A5 -->|model.pkl<br/>16 MB| STORE[("模型存储<br/>pipeline.pkl + model.pkl")]
    end

    subgraph Streaming_Pipeline["二、实时流式管道 (dir 6/)"]
        B1[EventProducer<br/>文件流式读取] -->|事件| B2[("queue.Queue<br/>有界队列, 容量 1000")]
        B2 -->|Micro-Batch| B3[Consumer 线程组<br/>batch_size=50, timeout=0.5s]
        B3 -->|sklearn Pipeline| B4[ML 推理<br/>RandomForest 预测]
        B4 -->|predicted_label<br/>buy_probability| B5[(scored_events.csv)]
        B6[Monitor 监控线程<br/>0.5s 采样] -.->|背压标志位| B1
        B2 -.->|队列深度| B6
    end

    subgraph LLM_Pipeline["三、大模型特征提取 (dir 9/)"]
        C1[online_shopping_10_cats.csv<br/>万余条评论] --> C2[batch_extract.py<br/>异步并发, 20 路]
        C2 -->|SiliconFlow API| C3[DeepSeek-V4-Flash]
        C3 -->|情感 / 类别 / 摘要| C4[(batch_1000_features.csv)]
        C4 --> C5[tfidf_baseline.py<br/>TF-IDF vs LLM 消融实验]
        C5 --> C6[SHAP 瀑布图]
    end

    subgraph Dashboard["四、交互式可视化看板 (dir 9/dashboard/)"]
        D1[("batch_1000_features.csv<br/>内存 DataFrame")] --> D2[FastAPI<br/>server.py]
        D2 -->|REST JSON| D3[ECharts 单页应用<br/>frontend/index.html]
        D3 --> D4[品类分布统计]
        D3 --> D5[情感分析概览]
        D3 --> D6[正则检索 + 评论列表]
    end

    A3 -.->|可选输入| B1
    STORE --> B4
    C4 --> D1
```

**端到端数据流总览:**

```
原始 CSV → 清洗 → 去重 → 会话切分 → [流式管道 + ML 打分] → scored_events.csv
                                 → [大模型特征提取] → batch_1000_features.csv → FastAPI → ECharts 看板
```

---

## 快速开始与部署指南

### 环境要求

- Python **3.10+**（开发基于 3.13）
- Windows / Linux / macOS 均可
- 可选：一个 SiliconFlow API Key（仅大模型功能需要，注册地址: siliconflow.cn）

### 1. 克隆/下载项目

```bash
git clone <仓库地址> bigdata-pipeline
cd bigdata-pipeline
```

### 2. 创建虚拟环境

```bash
# Windows
python -m venv .venv
.venv\Scripts\activate

# Linux / macOS
python3 -m venv .venv
source .venv/bin/activate
```

### 3. 安装依赖

```bash
pip install -r requirements.txt
```

`requirements.txt` 仅包含 **17 个直接导入的核心包**，采用 `>=` 宽松版本约束（非 `pip freeze` 全量导出），避免依赖冲突。

### 4. 一键启动

```bash
# 仅启动交互式仪表盘（FastAPI + 自动打开浏览器）
python run_app.py

# 同时启动仪表盘 + 实时流式管道
python run_app.py --with-pipeline --pipeline-qps 100 --pipeline-threads 8

# 自定义端口，不自动打开浏览器
python run_app.py --port 8080 --no-browser

# 流式管道启用 ML 模型预测
python run_app.py --with-pipeline --pipeline-with-ml
```

`run_app.py` 启动流程:

1. **环境自检**: 验证数据文件、前端页面、端口占用状态
2. **异步进程管理**: 以子进程方式启动 `uvicorn` 服务器
3. **健康检查轮询**: 轮询 `/api/health` 接口，等待服务就绪
4. **自动唤起浏览器**: 服务就绪后自动打开 `http://127.0.0.1:8000`
5. **优雅终止**: `Ctrl+C` → 依次终止所有子进程，不留孤儿进程

### 5. 各子系统独立运行

```bash
# M1 批处理 ETL 管线
python run_m1_pipeline.py --input ./data --output ./output

# 流式管道（独立模式）
cd 6
python run_pipeline.py --mode coordinator --qps 100 --threads 4

# 大模型批量特征提取（需要 API Key）
cd 9
python batch_extract.py

# 仪表盘（手动启动）
cd 9/dashboard
uvicorn server:app --reload --port 8000
```

---

## 配置说明

### 大模型 API 密钥

`9/` 目录下的大模型调用脚本（`batch_extract.py`、`llm_extract.py`、`test_chat.py`）从环境变量读取 API Key：

```bash
# Windows (cmd)
set SILICONFLOW_API_KEY=sk-你的密钥

# Windows (PowerShell)
$env:SILICONFLOW_API_KEY="sk-你的密钥"

# Linux / macOS
export SILICONFLOW_API_KEY="sk-你的密钥"
```

也可在项目根目录创建 `.env` 文件：

```
SILICONFLOW_API_KEY=sk-你的密钥
SILICONFLOW_BASE_URL=https://api.siliconflow.cn/v1
```

| 环境变量 | 默认值 | 说明 |
|----------|--------|------|
| `SILICONFLOW_API_KEY` | （必填） | SiliconFlow API 密钥 |
| `SILICONFLOW_BASE_URL` | `https://api.siliconflow.cn/v1` | API 基础地址 |

### 仪表盘服务参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--port` | `8000` | FastAPI 监听端口 |
| `--host` | `127.0.0.1` | 绑定地址 |
| `--no-browser` | `false` | 禁止自动打开浏览器 |
| `--no-reload` | `false` | 禁用 uvicorn 热重载 |

### 流式管道参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--pipeline-qps` | `30` | 每秒生产事件数 |
| `--pipeline-threads` | `4` | 消费者线程数 |
| `--pipeline-queue-size` | `1000` | 有界队列容量 |
| `--pipeline-batch-size` | `50` | Micro-Batch 大小 |
| `--pipeline-max-seconds` | `0` | 最大运行秒数（0 = 无限） |
| `--pipeline-with-ml` | `false` | 启用 RandomForest 实时预测 |

---

## 项目目录树说明

```
bigdata-pipeline/
|
|-- run_app.py                      # 一键启动脚本（仪表盘 + 可选流式管道）
|-- run_m1_pipeline.py              # M1 批处理 ETL 命令行入口
|-- requirements.txt                # 精编核心依赖（17 个包, >= 版本约束）
|-- m1_final_clean.parquet          # 最终清洗 & 会话化输出（754 MB）
|-- pipeline.pkl                    # sklearn 预处理 Pipeline（离线拟合）
|-- pipeline_stats.json             # Pipeline 拟合统计量
|
|-- m1_pipeline/                    # 可复用 ETL 工具包（基于 Polars）
|   |-- pipeline.py                 #   核心逻辑: Extract → Transform → Load
|   |-- config.py                   #   PipelineConfig 数据类配置
|   |-- logging_config.py          #   统一日志配置
|   |-- README.md                   #   工具包文档
|
|-- 1/                              # 阶段一: 合成数据生成与清洗
|   |-- generate_csv.py             #   生成含刻意异常噪声的百万行 CSV
|   |-- clean_data.py               #   Polars Lazy 清洗 + SHA256 脱敏
|
|-- 2/                              # 阶段二: Polars vs DuckDB 性能对比
|   |-- check_missing.py            #   缺失值分析
|   |-- check_uv.py                 #   独立访客数统计（Polars vs DuckDB）
|   |-- check_timestamp.py          #   时间戳范围与异常检测
|   |-- check_hourly.py             #   按小时行为分布统计
|
|-- 3/                              # 阶段三: 高级数据处理（Jupyter 实验）
|   |-- dedup_hash_partition.ipynb  #   哈希分桶去重
|   |-- session_partition_full.ipynb#   全量数据会话识别
|   |-- bot_detection.ipynb         #   机器人/异常用户检测
|   |-- funnel_analysis.ipynb       #   PV → 收藏/加购 → 购买转化漏斗
|
|-- 4/                              # 阶段四: 数据优化与校验
|   |-- remove_redundant_cols.py    #   冗余列裁剪与空间节省报告
|   |-- session_split.py            #   分块 Pandas 会话切分器
|   |-- m1_tester.py                #   跨组 Parquet 格式校验工具
|
|-- 5/                              # 阶段五: 流式模拟 v1（文件 IPC）
|   |-- producer.py                 #   JSONL 事件生产者（含状态转移模型）
|   |-- consumer.py                 #   FileTailer + 滑动窗口统计消费者
|   |-- generate_streaming_events.py#   离线批量生成流式事件
|   |-- README.md                   #   v1 流式系统使用说明
|
|-- 6/                              # 阶段六: 流式管道 v2（队列 + 多线程）
|   |-- run_pipeline.py             #   统一入口（coordinator / producer / consumer）
|   |-- coordinator.py              #   编排器: 生产者 + 消费者 + 监控
|   |-- producer.py                 #   QueueWriter + DisturbanceModel（抖动/突发）
|   |-- consumer.py                 #   Micro-Batch ConsumerManager + ML 推理
|   |-- monitor.py                  #   队列深度监控 + 背压检测
|   |-- shared_queue.py             #   线程安全有界队列封装
|   |-- offline_fit.py              #   sklearn Pipeline 离线拟合
|   |-- UserBehavior.csv            #   流式管道输入数据集
|
|-- 7/                              # 阶段七: 机器学习模型训练
|   |-- extract_sample.py           #   标注样本构建（30 分钟窗口匹配）
|   |-- train_model.py              #   RandomForest + 交叉验证 + 模型保存
|   |-- model.pkl                   #   训练好的模型文件（16 MB）
|   |-- training_sample_20k.parquet #   2 万条正负均衡训练样本
|
|-- 9/                              # 阶段九: 大模型特征提取、NLP、可视化看板
|   |-- batch_extract.py            #   异步批量大模型特征提取（20 路并发）
|   |-- llm_extract.py              #   单条评论大模型提取
|   |-- tfidf_baseline.py           #   TF-IDF vs LLM 特征消融对比实验
|   |-- check_model.py              #   SiliconFlow 可用模型探测
|   |-- test_chat.py                #   API 连通性冒烟测试
|   |-- batch_1000_features.csv     #   1000 条含大模型增强特征的评论
|   |-- online_shopping_10_cats.csv #   原始评论数据（10 个商品品类）
|   |-- shap_waterfall.png          #   SHAP 模型可解释性瀑布图
|   |-- dashboard/                  #   FastAPI + ECharts 交互式分析看板
|   |   |-- server.py               #     FastAPI 后端（REST API + 静态文件服务）
|   |   |-- frontend/index.html     #     ECharts 单页应用（单个 HTML，零构建）
|
|-- experiment_metrics.csv          # 流式管道实验运行指标
|-- backpressure_metrics.csv        # 队列深度 / 背压监控数据
```

---

## 技术栈总览

| 层级 | 技术选型 | 用途 |
|------|---------|------|
| **数据处理** | Polars, Pandas, PyArrow | ETL、数据清洗、Parquet 读写 |
| **分析引擎** | DuckDB | 进程内 SQL 分析、性能对比 |
| **流式计算** | `queue.Queue`, `threading` | 有界队列、多线程消费 |
| **机器学习** | scikit-learn, LightGBM, SHAP | 分类预测、特征重要性、可解释性 |
| **大模型接入** | OpenAI SDK (SiliconFlow), httpx, tenacity | 异步特征提取、指数退避重试 |
| **API 服务** | FastAPI, uvicorn | RESTful 接口、静态文件托管 |
| **前端可视化** | ECharts (CDN), 原生 HTML/CSS/JS | 交互式数据看板 |
| **序列化** | Parquet (Snappy), joblib, pickle | 高效存储与模型持久化 |
