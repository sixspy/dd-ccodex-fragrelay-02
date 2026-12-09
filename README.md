# FragRelay（46-fragrelay）

**所属领域**：系统与存储  
**子方向**：畸形字节流对抗编解码 — 应急 Mesh 通信行业  
**帧机理**：分片突发 + 齐套位图重装（非 TLV、非 COBS/SLIP、非定宽 XOR 梳）

## 产品页面

空口时延板 · 残片冷库 · 正式报文册 · 拼包预览 · 突发片投喂（登录门禁在前）

## 一键起栈（交付）

```bash
docker compose up -d --build
```

浏览器访问：<http://localhost:15011>  
默认操作员：`mesh01` / `mesh01`  
SQLite 路径：环境变量 `FRAGRELAY_DB`（默认 `data/fragrelay.sqlite`）

## 本地开发

```bash
pip install -r requirements.txt
set FRAGRELAY_DB=data/fragrelay.sqlite   # Windows
python -m uvicorn backend.fragrelay.app:app --reload --port 15011
pytest
```

## 主链路

1. 操作员登录 Mesh 控制台（默认落在《空口时延板》）
2. 向网关投喂分片（序号 + 总片数 + 载荷 + 校验和）
3. 位图累计齐套且实收片无缺孔，才在《正式报文册》升册（种子演示会话 `MSG-SEED-001`）
4. 缺孔会话留在《残片冷库》当草稿；补齐后一次入账
5. 超时残片进入《残片冷库》；空口样本记入《空口时延板》

## 齐套判定（fragrelay-02 主链路）

**规则**：`bitmap_mask + ingress_rows` 同源判定。位图声明满格但
`fragment_ingress` 缺孔时，`is_complete=false`、齐套灯熄灭、正式报文零增。

| 面 | 字段 | 取值 |
| --- | --- | --- |
| 位图满格面 | `mask_full` / `mask_only_missing` | 声明是否满格；声明层缺孔 |
| 正式升册面 | `promotion_permitted` / `formal_delta` | 只有验证齐套才放行 |
| 齐套灯面 | `light` / `source` | `green`/`off`，来源统一 |

- 同源端点：`GET /api/session/{key}/verdict`（位图板、预览、正式册共用同一 verdict）
- 重算端点：`POST /api/session/{key}/recompute`（返回 `elapsed_ms`、
  `budget_ms`、`within_budget`）
- 缺孔风暴预算：单会话重算墙钟 ≤ **25 ms**（`FRAGRELAY_RECOMPUTE_BUDGET_MS` 可覆盖）
- 争用：正式表 `message_uid` 唯一 + `INSERT OR IGNORE` + `BEGIN IMMEDIATE`，
  两网关同喊齐套只出一条正式

## 已接线切口

`cut02`（位图谎称齐套）、`cut12`（双网关争用）、`cut14`（越阈齐套绿）、
`cut15`（冷库混读假绿）现为可执行守门，其余 `cut01`…`cut11`、`cut13` 仍为
`pending` 空桩。见根目录 `CUTS.md`。

## 后端布局

`backend/fragrelay/`：`app.py`、`db.py`、`auth.py`、`seed.py`、`burst/`（`fragment.py`、`bitmap.py` + 15 cuts）、`mesh/`、`coldfrag/`、`airperf/`、`relay/`、`routes/`、`cut_registry.py`

## 端口与 compose

- 宿主机与容器均暴露 **15011**
- compose 将命名卷挂载到 `/app/data`，与 `FRAGRELAY_DB` 默认路径一致