# ETF 每周净申购跟踪看板

跟踪沪深两市主要宽基 / 行业主题 ETF 的**每周净申购金额**，并额外提供「机构与个人净申购对比」看板。
纯静态页面 + 一个 Python 抓取脚本，无需后端、无需数据库，可直接部署到 GitHub Pages。

当前分组（12 个）：沪深300、上证50、中证500、中证A500、中证1000、中证2000、科创50、创业板指、
科创创业50、红利、半导体、通信。

![净流入数据](screenshots/overview.png)

![机构与个人净申购对比](screenshots/institution.png)

---

## 目录结构

```
etf-flow/
├─ index.html                  看板页面（四个 Tab：净流入数据 / 机构与个人 / ETF明细 / 口径与更新）
├─ assets/
│  ├─ style.css                样式
│  └─ app.js                   渲染逻辑（原生 JS + 手写 SVG 图表，无任何外部依赖 / CDN）
├─ data/
│  ├─ etf_data.js              数据载荷（window.ETF_DATA = {...}），页面直接读取
│  ├─ etf_data.json            同一份数据的 JSON 版，便于二次分析
│  ├─ etf_meta.json            每只 ETF 的标的指数缓存（跟踪标的），避免重复抓取
│  ├─ panel_shares.json        逐日份额面板（入库存档，周更只补最近 60 天）
│  ├─ patch/                   个别标的的备用渠道补数（格式见「常见问题」）
│  └─ cache/                   本地抓取缓存（.gitignore，不入库）
├─ scripts/
│  ├─ etf_pipeline.py          抓取 + 计算 + 输出数据的全部逻辑
│  ├─ merge_patch.py           把 data/patch/*.json 合并进份额面板
│  └─ requirements.txt         依赖（仅 requests）
├─ screenshots/                README 用的页面截图
└─ .github/workflows/weekly.yml  每周五自动更新并提交
```

`data/etf_data.js` 用 `window.ETF_DATA` 的形式而不是 `fetch JSON`，是为了**双击 index.html 也能直接打开**
（浏览器对 `file://` 的 fetch 有跨域限制）。

---

## 本地使用

```bash
pip install -r scripts/requirements.txt

# 首次 / 需要补历史时：全量回溯（约 3~6 分钟，带本地缓存）
python scripts/etf_pipeline.py --full

# 每周例行更新：重算最新交易日
python scripts/etf_pipeline.py --weekly

# 不联网，仅用本地缓存重算页面数据（改前端时用）
python scripts/etf_pipeline.py --offline
```

本地预览（直接双击 `index.html` 也可以）：

```bash
python -m http.server 8000
# 打开 http://127.0.0.1:8000
```

抓取结果会缓存到 `data/cache/`，重复运行只补新增部分，因此第二次之后通常 1 分钟内完成。

---

## 部署到 GitHub Pages

1. 新建仓库，把本目录全部文件推上去（`data/cache/` 已被忽略，不必上传）。
2. 仓库 **Settings → Pages → Build and deployment → Source** 选 `Deploy from a branch`，
   Branch 选 `main`、目录选 `/ (root)`，保存。
3. 约 1 分钟后访问 `https://<用户名>.github.io/<仓库名>/`。

### 每周自动更新

`.github/workflows/weekly.yml` 已配置：

- 每周五 17:30（北京时间）自动运行 `python scripts/etf_pipeline.py --full`；
- 数据有变化时自动 commit & push，Pages 随之刷新；
- 也可以在 Actions 页面点 **Run workflow** 手动触发。

> 想让机器人有推送权限：仓库 Settings → Actions → General → Workflow permissions 选择
> **Read and write permissions**。

---

## 数据口径（摘要）

| 项目 | 说明 |
| --- | --- |
| 样本 | 沪深两市全部 ETF，按标的指数归入 12 个分组；单只最新规模 ≥ **10 亿元** |
| 份额 | 上交所「ETF 基金规模」/ 深交所「基金规模」每日披露的基金总份额（万份） |
| 净值 | 天天基金披露的每日单位净值 |
| 净申购 | `Σ 每日(份额变动 × 当日单位净值)`，单位亿元，正值净申购、负值净赎回 |
| 区间 | 本周 / 上周 / 近 20 个交易日 / 近三个月 / 今年以来 |
| 机构·个人 | 取最近一期定期报告的机构持有份额占比：≥60% 全算机构，<40% 全算个人，40%~60% 对半 |
| 累计图 | 全部样本自 2025-11 起逐日累加 |

更完整的口径说明（含半导体、通信、红利各自包含的指数清单、已知局限）见页面「口径与更新」Tab。

---

## 改造指引

- **调整分组规则**：编辑 `scripts/etf_pipeline.py` 顶部的 `GROUPS`（`track_kw` 匹配标的指数名，
  `name_kw` 匹配基金全称，`exclude` 为剔除词）。改完跑一次 `--offline` 即可看到页面变化
  （若新增标的会重新抓取）。
- **调整规模门槛**：`MIN_SCALE_YI`（默认 10 亿元）。
- **机构 / 个人阈值**：`INST_HIGH = 60`、`INST_LOW = 40`。
- **个别基金归类不对**：在 `OVERRIDES` 里加一行 `"代码": "分组key"` 强制指定。

## 常见问题

- **深市个别 ETF 抓取失败**：深交所接口会按 IP 限流（严重时整站临时拒绝访问）。脚本会先自动冷却重试；
  仍缺数据时，可用 iFinD / Wind 等渠道补一份日频份额，放到 `data/patch/{代码}.json`
  （格式 `{"2026-11-26": 2652209.0}`，单位**万份**），然后执行：

  ```bash
  python scripts/merge_patch.py          # 合并进 data/panel_shares.json
  python scripts/etf_pipeline.py --offline   # 用本地面板重算页面数据
  ```

  下次交易所接口恢复后，正常跑 `--full` 即可把日频数据补齐（面板只补缺失日期，不会覆盖）。
- **最新交易日不是今天**：份额数据由交易所收盘后披露，通常 T 日 18:00 后才有 T 日数据，
  盘中运行时展示的是上一交易日。
- **数据对不上 Wind / Choice**：ETF 的份额口径以交易所披露为准；净值按日加权与「区间末份额差 × 期末净值」
  会有小幅差异，属正常。
- **`data/panel_shares.json` 是什么**：逐日份额面板（入库存档）。有了它，每周只需抓最近 60 天，
  抓取失败也不会丢历史；文件约 0.8MB，每周增量很小。
