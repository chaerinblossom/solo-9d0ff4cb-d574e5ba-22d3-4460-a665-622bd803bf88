# 并发写入观测台（隔离级别沙箱）

给数据库工程师的一个小工具：在改隔离级别之前，先看看**同一组并发写入**在不同隔离级别下会留下什么数据。

两个会话（A、B）按可编辑的脚本交错执行 SQL。同一组脚本、同一份初始数据，分别在
**READ COMMITTED** 和 **SERIALIZABLE** 下各跑一轮，页面上并排展示：

- 每一步的执行时间线（完成 / 出错 / 被阻塞 / 解除阻塞）；
- 每个事务的结局（已提交 / 已回滚 / 40001 中止）；
- 两轮事务都结束后，核对查询查到的最终数据。

每步有两种推进方式：

| 模式 | 含义 |
| --- | --- |
| `complete`（默认） | 等这条语句执行完成再推进下一步 |
| `blocked` | 语句在后台执行，等数据库确认它**被另一会话阻塞**（`pg_blocking_pids()`）就推进下一步；语句仍在飞，持锁会话可以继续走完自己的 `COMMIT` |

每轮有超时（默认 5 秒）：超时立即结束本轮，取消卡住的语句并**回滚未提交的事务**。
重跑总是从“初始数据 SQL”重新开始，两轮之间、两次运行之间互不影响。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8080
```

`web` 依赖 `db` 的健康检查，数据库就绪后页面即可用。端口默认 `127.0.0.1:8080`
（本工具不做任何鉴权，会原样执行你贴的 SQL，请勿暴露到公共网络）。

## 门店退货查询试跑（预备语句执行计划轨迹）

页面右上角 **「退货查询试跑 →」**（或直接打开 `/plan-lab`）是给“连接反复使用后
查询变慢、执行计划何时变了”用的入口。它不复用上面的隔离级别沙箱，而是一条
专用会话：

- 页面上逐次输入门店编号，每点一次「查询一次」，就在**同一条 PostgreSQL 会话**
  上对**同一条预备语句** `store_returns_q(int)` 执行一次
  `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE`；
- 因此数据库**只为这条语句选一次计划并实际执行一次**（`EXPLAIN ANALYZE` 会真正
  执行；这里不返回结果集，避免为了取结果再执行第二遍）；
- 每次查询记入轨迹：实际执行计划树（各节点估计行 → 实际行、耗时、buffer）、
  执行耗时、规划耗时、往返耗时，以及本次用的是**定制计划**还是**通用计划**——
  以会话内 `pg_prepared_statements.custom_plans / generic_plans` 执行前后的
  计数差为准（每次执行恰好一个计数 +1）；
- **刷新页面只读记录**：`GET /api/plan-lab/state` 只回放内存中的轨迹，
  不执行预备语句、不新增轨迹；
- 「调整样例分布并更新统计」用**另一条连接**执行 `UPDATE ret_orders` +
  `ANALYZE`，不碰查询会话；`ANALYZE` 返回的时刻作为“统计更新完成”写入轨迹，
  之后继续用原会话查询；
- 连接断开（如 `pg_terminate_backend`）时保留全部记录，轨迹里追加
  「连接中断」事件，状态标为中断，查询返回 410；可以「重新连接」建立新会话
  （记录保留）继续，或「结束试跑」释放连接；结束后记录仍可查看。

样例表 `ret_orders` 有 15 万行退货单，`store_id` 上有普通索引。初始分布集中在
1 号店（约 13.5 万单），其余 49 个门店各约 2000 单。默认 `plan_cache_mode=auto`
下：前 5 次执行走定制计划（1 号店 → 并行顺序扫描），第 6 次起改为通用计划
（1 号店 → bitmap 索引扫描，明显变慢）。把分布调整为「均衡」或「集中在 7 号店」
并 `ANALYZE` 后，同一会话的后续查询会在新统计上重新选计划，轨迹里能直接看到
计划形状、类型和耗时的变化。

网页与接口（全部在 `app/plan_lab.py`）：

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| GET | `/plan-lab` | 页面 |
| GET | `/api/plan-lab/state` | 只读快照（刷新用） |
| GET | `/api/plan-lab/distributions` | 可选的门店分布 |
| POST | `/api/plan-lab/start` | 重置样例数据、建立专用会话并 PREPARE |
| POST | `/api/plan-lab/query` | `{store_id}`：选一次计划、执行一次 |
| POST | `/api/plan-lab/redistribute` | `{distribution}`：另一条连接改分布 + ANALYZE |
| POST | `/api/plan-lab/reconnect` | 断开后用新连接继续（保留记录） |
| POST | `/api/plan-lab/end` | 结束试跑、释放连接（保留记录） |

自测（覆盖上面每条行为）：

```bash
docker compose exec web python tests/plan_lab_selftest.py
```

## 页面与脚本语法

页面上三段可编辑内容：

1. **初始数据 SQL**：每轮开始前在控制连接上执行（可多条语句），负责把库重置到相同起点；
2. **交错脚本**：见下；
3. **核对查询**：两轮事务都结束后，在新连接上执行并展示结果。

交错脚本由步骤组成，每个步骤一行头部 + 一段 SQL：

```sql
@A complete
UPDATE accounts SET balance = balance - 100 WHERE id = 1;

@B blocked
UPDATE accounts SET balance = balance - 200 WHERE id = 1;

@A complete
COMMIT;
```

- 头部：`@A` 或 `@B`，模式可写 `complete` / `blocked`（也接受 `完成` / `阻塞`），省略时是 `complete`；
- 事务由引擎按本轮隔离级别自动 `BEGIN ISOLATION LEVEL ...`，**脚本里不要写 `BEGIN`**，
  用 `COMMIT` / `ROLLBACK` 结束事务；脚本结束仍未提交的事务会被引擎回滚并记在时间线里；
- 一个步骤里可以写多条语句（结果只展示最后一条的），但建议一步一条，时间线更清晰。

## 内置样例

页面顶部可一键载入：

1. **两人同时撤班（写偏斜）**：`alice`、`bob` 两人在岗，规则是“至少留一人在岗”。
   两人同时撤班：各自确认在岗人数 ≥ 2 才撤。READ COMMITTED 下两笔都成功，
   核对查询显示 `on_duty_count = 0`——**无人值守**；SERIALIZABLE 下后提交者收到
   `40001 could not serialize access`，事务中止，仍有一人在岗。
2. **行锁等待（blocked 模式）**：两个会话更新同一行。B 用 `blocked` 模式确认被 A
   阻塞即推进，让 A 先提交。READ COMMITTED 下 B 在 A 的结果上继续（余额 700）；
   SERIALIZABLE 下 B 解除阻塞时收到 40001（余额 900）。
3. **超时回滚（演示）**：B 用 `complete` 模式等 A 的行锁，而 A 的 `COMMIT` 排在 B 之后
   永远轮不到 → 本轮超时，引擎取消卡住的语句并回滚两个事务，余额保持 1000。
   超时后立刻重跑，仍从初始数据开始。

## 自测

栈起来之后，在容器里跑端到端自测（覆盖：写偏斜两种结局、锁等待的阻塞确认与解除、
超时回滚、超时后重跑、blocked 模式未阻塞分支、脚本解析器）：

```bash
docker compose up -d --build
docker compose exec web python tests/selftest.py
docker compose exec web python tests/plan_lab_selftest.py
```

也可以对着任意可达的 PostgreSQL 跑：

```bash
pip install -r app/requirements.txt
PGHOST=... PGDATABASE=... PGUSER=... PGPASSWORD=... python tests/selftest.py
```

## 实现要点

- `app/engine.py`：执行引擎。每个会话一条连接（`autocommit=True`，事务边界完全由
  SQL 语句控制），语句在工作线程里执行；`blocked` 模式通过控制连接轮询
  `pg_blocking_pids()` 确认阻塞；超时用 `pg_cancel` 取消在飞语句；收尾先回滚
  “没有在飞语句”的事务（可能借此解除另一会话的阻塞），再等在飞语句结束。
- 事务结局以服务器命令标签为准：`COMMIT` 一个已失败的事务时 PostgreSQL 实际返回
  `ROLLBACK`，页面会如实显示为回滚；`40001` / `40P01` 记为“已中止”。
- `app/script_parser.py`：`@A complete` / `@B blocked` 头部解析，带行号报错。
- `app/main.py`：Flask 页面与 `/api/run`。所有请求共用一个沙箱库，同一时刻只允许
  一轮实验在跑（其余请求收到 409）。
- `app/plan_lab.py`：退货查询试跑。单例 `PlanLab` 持有专用会话（一条连接
  `autocommit`）与轨迹；所有操作在同一把锁下串行；统计更新用临时连接，
  快照另用只读连接读概况，二者都不碰专用会话。
- `tests/selftest.py`：隔离级别沙箱的端到端自测。
- `tests/plan_lab_selftest.py`：试跑页面的端到端自测（逐次执行、计划类型切换、
  刷新只读、统计更新、断开与重连、结束释放连接）。

## 限制与说明

- 只支持两个会话；`blocked` 确认是 50ms 轮询，时间线精度有限；
- 引擎**不会**自动重试 40001（重试策略属于应用层，可在脚本里自行表达）；
- 单步可含多条语句，但只展示最后一条的结果；
- 初始数据 SQL 在 `postgres` 超级用户下执行，能力不设限——这是本地沙箱，不是多租户服务；
- 数据不持久化：每轮重置，容器删除即清空。
