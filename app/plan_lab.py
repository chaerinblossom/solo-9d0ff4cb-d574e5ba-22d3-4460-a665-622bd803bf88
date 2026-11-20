"""退货单查询：同一会话里反复执行同一条预备语句，观察执行计划的变化。

一次“试跑”（trial）由三部分组成：

  1. 一条长期存活的专用会话（一条连接，autocommit），会话里只 PREPARE 一条语句
     ``store_returns_q(int)``：按门店统计退货单数与金额；
  2. 轨迹 events：会话建立、每次查询、样例分布调整、连接断开、结束试跑；
  3. 每次查询只做一件事——``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE``：
     数据库为该预备语句选一次计划并实际执行一次；结果集不返回（避免为了拿结果
     再执行第二遍），计划树里每个节点的 Actual Rows 就是这次执行的真实行数。

通用 / 定制计划类型以 ``pg_prepared_statements.custom_plans / generic_plans``
在同一次执行前后的计数器差值为准（每次执行恰好只应有一个计数 +1）。

“调整样例分布”用另一条连接执行 UPDATE + ANALYZE，不碰上面的专用会话；
ANALYZE 返回的时刻写入轨迹（``stats_updated_at``），之后继续用原会话查询。

状态保存在 Web 进程内存里：刷新页面只读取已记录的数据，不会执行预备语句，
也不会新增轨迹。连接断开时保留全部记录并追加 disconnect 事件，
可以重新连接（新会话、保留记录）后继续，或结束试跑释放连接。
"""
from __future__ import annotations

import threading
import time
from datetime import datetime, timezone

import psycopg2

STATEMENT_NAME = "store_returns_q"
STATEMENT_SQL = (
    "SELECT count(*) AS return_count, "
    "coalesce(sum(amount), 0)::numeric(12,2) AS return_amount "
    "FROM ret_orders WHERE store_id = $1"
)

SAMPLE_ROWS = 150_000
SAMPLE_TABLE = "ret_orders"

DISTRIBUTIONS = [
    {
        "id": "hot-1",
        "name": "集中在 1 号店（约 90%）",
        "description": "1 号店约 13.5 万单，其余门店各约 2000 单",
        "expr": "CASE WHEN {col} % 10 < 9 THEN 1 ELSE 2 + ({col} * 7) % 49 END",
    },
    {
        "id": "hot-7",
        "name": "集中在 7 号店（约 90%）",
        "description": "7 号店约 13.5 万单，其余门店各约 2000 单",
        "expr": "CASE WHEN {col} % 10 < 9 THEN 7 ELSE 1 + ({col} * 11) % 49 END",
    },
    {
        "id": "even",
        "name": "均衡分布（1–50 号店）",
        "description": "50 个门店，每店约 3000 单",
        "expr": "1 + {col} % 50",
    },
]
DISTRIBUTION_BY_ID = {d["id"]: d for d in DISTRIBUTIONS}
SEED_DISTRIBUTION = "hot-1"

SEED_SQL = f"""DROP TABLE IF EXISTS {SAMPLE_TABLE};
CREATE TABLE {SAMPLE_TABLE} (
    order_id    bigint PRIMARY KEY,
    store_id    integer NOT NULL,
    amount      numeric(10,2) NOT NULL,
    returned_at timestamptz NOT NULL
);
CREATE INDEX {SAMPLE_TABLE}_store_idx ON {SAMPLE_TABLE} (store_id);
INSERT INTO {SAMPLE_TABLE} (order_id, store_id, amount, returned_at)
SELECT g, {{expr}},
       (5 + (g * 37) % 49500)::numeric / 100,
       now() - ((g * 13) % 365) * interval '1 day'
FROM generate_series(1, {{rows}}) g;
ANALYZE {SAMPLE_TABLE};
"""

STATUS_LABELS = {
    "new": "未开始",
    "idle": "未建立会话",
    "live": "运行中",
    "broken": "连接已中断",
    "ended": "已结束",
}


class PlanLabError(Exception):
    """可直接映射为 HTTP 响应的业务错误。"""

    def __init__(self, message, status_code=400):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


def _now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _err_info(exc):
    pgcode = getattr(exc, "pgcode", None)
    diag = getattr(exc, "diag", None)
    msg = getattr(diag, "message_primary", None) if diag else None
    return pgcode, (msg or str(exc).strip())


def _is_disconnect(exc):
    """连接层面的错误才判定为断开。

    有 SQLSTATE 的错误（例如 57014 语句被取消、42P01 表不存在）是语句/事务错误，
    连接仍然可用；没有 SQLSTATE 的 InterfaceError / OperationalError
    （服务器关闭了连接、连接对象已坏）才算断开。
    """
    if getattr(exc, "pgcode", None):
        return False
    return isinstance(exc, (psycopg2.InterfaceError, psycopg2.OperationalError))


def _plan_nodes(plan, depth=0):
    """把 EXPLAIN (FORMAT JSON) 的计划树摊平成便于表格展示的节点列表。"""
    node = {
        "depth": depth,
        "node_type": plan.get("Node Type"),
        "relation": plan.get("Relation Name"),
        "index": plan.get("Index Name"),
        "est_rows": plan.get("Plan Rows"),
        "actual_rows": plan.get("Actual Rows"),
        "actual_total_ms": plan.get("Actual Total Time"),
        "loops": plan.get("Actual Loops"),
        "shared_hit": plan.get("Shared Hit Blocks"),
        "shared_read": plan.get("Shared Read Blocks"),
    }
    for key in ("Index Cond", "Recheck Cond", "Filter", "Hash Cond", "Join Type"):
        if key in plan:
            node[key] = plan[key]
    nodes = [node]
    for child in plan.get("Plans", []) or []:
        nodes.extend(_plan_nodes(child, depth + 1))
    return nodes


def _plan_shape(nodes):
    return " → ".join(n["node_type"] or "?" for n in nodes)


class PlanLab:
    """单次试跑的全部状态；所有操作串行化（同一时刻一件事）。"""

    def __init__(self):
        self.lock = threading.RLock()
        self.conninfo = None
        self.conn = None
        self.status = "new"
        self.pid = None
        self.plan_cache_mode = None
        self.trial_started_at = None
        self.session_started_at = None
        self.session_ended_at = None
        self.session_end_reason = None
        self.distribution = None
        self.last_stats_at = None
        self.events = []
        self.seq = 0
        self._mono0 = time.monotonic()

    # ---- 轨迹 ----

    def _event(self, kind, message, **fields):
        self.seq += 1
        ev = {
            "seq": self.seq,
            "at": _now_iso(),
            "elapsed_ms": round((time.monotonic() - self._mono0) * 1000, 1),
            "kind": kind,
            "message": message,
        }
        ev.update(fields)
        self.events.append(ev)
        return ev

    def _last_query(self):
        for ev in reversed(self.events):
            if ev["kind"] == "query":
                return ev
        return None

    # ---- 连接 ----

    def _close_quietly(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

    def _mark_broken(self, exc, context):
        pgcode, msg = _err_info(exc)
        self._close_quietly()
        self.status = "broken"
        self.session_ended_at = _now_iso()
        self.session_end_reason = "disconnect"
        self._event(
            "disconnect",
            f"数据库连接已断开（{context}时检测到）；已有记录保留，可重新连接后继续",
            pgcode=pgcode, error=msg, pid=self.pid,
        )

    def _open_session(self, kind):
        """建立专用会话并准备语句；失败时关闭连接并抛出。"""
        conn = psycopg2.connect(**self.conninfo)
        try:
            conn.autocommit = True
            cur = conn.cursor()
            # 显式用 auto（服务器默认），让 PostgreSQL 按“前 5 次定制、之后通用”选计划；
            # 每次执行的实际类型仍以 pg_prepared_statements 的计数差为准。
            cur.execute("SET plan_cache_mode = auto")
            cur.execute(f"PREPARE {STATEMENT_NAME}(int) AS {STATEMENT_SQL}")
            cur.execute("SHOW plan_cache_mode")
            plan_cache_mode = cur.fetchone()[0]
            cur.execute("SELECT pg_backend_pid()")
            pid = cur.fetchone()[0]
            cur.close()
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise
        self.conn = conn
        self.pid = pid
        self.plan_cache_mode = plan_cache_mode
        self.session_started_at = _now_iso()
        self.session_ended_at = None
        self.session_end_reason = None
        self.status = "live"
        self._event(
            kind,
            f"会话已建立（pid {pid}），预备语句 {STATEMENT_NAME} 已准备好",
            pid=pid, statement=STATEMENT_NAME, plan_cache_mode=plan_cache_mode,
            statement_sql=STATEMENT_SQL,
        )

    # ---- 生命周期 ----

    def start(self, conninfo):
        """开始一次新试跑：清空记录、重置样例数据、建立专用会话并 PREPARE。"""
        with self.lock:
            if self.status == "live":
                raise PlanLabError("试跑会话仍在运行，请先结束试跑", 409)
            self._close_quietly()
            self.conninfo = conninfo
            self.status = "idle"
            self.pid = None
            self.plan_cache_mode = None
            self.trial_started_at = None
            self.session_started_at = None
            self.session_ended_at = None
            self.session_end_reason = None
            self.distribution = None
            self.last_stats_at = None
            self.events = []
            self.seq = 0
            self._mono0 = time.monotonic()

            dist = DISTRIBUTION_BY_ID[SEED_DISTRIBUTION]
            self._event(
                "trial_start",
                "开始试跑：重置样例数据（初始分布：" + dist["name"] + "），然后建立专用会话",
                sample_rows=SAMPLE_ROWS, distribution=dist["id"],
            )

            seed_ms = None
            try:
                ctl = psycopg2.connect(**conninfo)
                try:
                    ctl.autocommit = True
                    cur = ctl.cursor()
                    t0 = time.monotonic()
                    cur.execute(SEED_SQL.format(
                        expr=dist["expr"].format(col="g"), rows=SAMPLE_ROWS))
                    seed_ms = round((time.monotonic() - t0) * 1000, 1)
                    cur.execute(
                        f"SELECT count(*), count(DISTINCT store_id) FROM {SAMPLE_TABLE}")
                    rows, stores = cur.fetchone()
                    cur.close()
                finally:
                    ctl.close()
            except Exception as exc:
                pgcode, msg = _err_info(exc)
                self._event("seed_error", "样例数据初始化失败", pgcode=pgcode, error=msg)
                raise PlanLabError(f"样例数据初始化失败：{msg}", 500)

            self.distribution = dist["id"]
            self._event(
                "sample_seed",
                f"样例数据已重置：{rows} 行退货单，{stores} 个门店",
                rows=rows, stores=stores, distribution=dist["id"], duration_ms=seed_ms,
            )

            try:
                self._open_session("session_ready")
            except Exception as exc:
                pgcode, msg = _err_info(exc)
                self._close_quietly()
                self.status = "idle"
                self._event("session_error", "建立专用会话失败", pgcode=pgcode, error=msg)
                raise PlanLabError(f"建立专用会话失败：{msg}", 500)

            self.trial_started_at = self.session_started_at
            return self.snapshot()

    def reconnect(self):
        """连接中断后，用一条新连接继续同一次试跑（保留全部记录，不重置数据）。

        空闲时被服务器单方面断开的情况，页面只读刷新看不出来（状态仍是 live）；
        这里先探测原连接，已死则按中断处理，仍然存活才拒绝。
        """
        with self.lock:
            if self.status == "live" and self.conn is not None:
                alive = True
                try:
                    cur = self.conn.cursor()
                    cur.execute("SELECT 1")
                    cur.close()
                except Exception as exc:
                    if not _is_disconnect(exc):
                        raise
                    alive = False
                    self._mark_broken(exc, "重新连接")
                if alive:
                    raise PlanLabError("当前会话仍在运行，无需重新连接", 409)
            if self.status != "broken":
                raise PlanLabError("只有连接已中断的试跑可以重新连接", 409)
            self._event("reconnect", "重新连接：沿用当前样例数据，建立新会话并重新准备语句")
            try:
                self._open_session("session_ready")
            except Exception as exc:
                pgcode, msg = _err_info(exc)
                self._event("session_error", "重新连接失败", pgcode=pgcode, error=msg)
                raise PlanLabError(f"重新连接失败：{msg}", 500)
            return self.snapshot()

    def end(self):
        """结束试跑：释放连接，记录保留。"""
        with self.lock:
            if self.status == "new":
                raise PlanLabError("尚未开始试跑", 409)
            if self.status == "ended" and self.conn is None:
                return self.snapshot()
            # 空闲时服务器可能已单方面断开：先探一下，断开则如实标记
            if self.conn is not None:
                try:
                    cur = self.conn.cursor()
                    cur.execute("SELECT 1")
                    cur.close()
                except Exception as exc:
                    if _is_disconnect(exc):
                        self._mark_broken(exc, "结束试跑")
            self._close_quietly()
            was_broken = self.status == "broken"
            self.status = "ended"
            self.session_ended_at = _now_iso()
            self.session_end_reason = "ended"
            self._event(
                "end",
                "结束试跑，连接已释放；记录保留"
                + ("（该会话此前已中断，无法再继续查询）" if was_broken else ""),
                pid=self.pid,
            )
            return self.snapshot()

    # ---- 查询 ----

    def _counters(self, cur):
        cur.execute(
            "SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE name = %s",
            (STATEMENT_NAME,))
        row = cur.fetchone()
        if row is None:
            raise PlanLabError(
                f"会话里找不到预备语句 {STATEMENT_NAME}（会话状态异常，请重新连接）", 409)
        return {"custom": int(row[0]), "generic": int(row[1])}

    def query(self, store_id):
        """点一次查询：数据库选一次计划、实际执行一次，记录计划与耗时。"""
        with self.lock:
            if self.status != "live" or self.conn is None:
                raise PlanLabError("试跑会话不在运行中，请开始试跑或重新连接", 409)
            cur = self.conn.cursor()
            try:
                before = self._counters(cur)
                t0 = time.monotonic()
                cur.execute(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
                    f"EXECUTE {STATEMENT_NAME}(%s)", (store_id,))
                raw = cur.fetchone()[0]
                wall_ms = round((time.monotonic() - t0) * 1000, 2)
                after = self._counters(cur)
            except Exception as exc:
                try:
                    cur.close()
                except Exception:
                    pass
                if _is_disconnect(exc) or getattr(self.conn, "closed", 1):
                    self._mark_broken(exc, f"查询门店 {store_id}")
                    raise PlanLabError(
                        "数据库连接已断开：已有记录保留，可重新连接后继续", 410)
                pgcode, msg = _err_info(exc)
                self._event(
                    "query_error", f"查询门店 {store_id} 时出错",
                    store_id=store_id, pgcode=pgcode, error=msg)
                raise PlanLabError(f"查询出错：{msg}", 500)
            else:
                try:
                    cur.close()
                except Exception:
                    pass

            doc = raw[0] if isinstance(raw, list) else raw
            plan = doc.get("Plan", {})
            nodes = _plan_nodes(plan)
            plan_shape = _plan_shape(nodes)

            dc = after["custom"] - before["custom"]
            dg = after["generic"] - before["generic"]
            if dc == 1 and dg == 0:
                plan_type = "custom"
            elif dc == 0 and dg == 1:
                plan_type = "generic"
            else:
                plan_type = "unknown"

            prev = self._last_query()
            plan_changed = bool(prev and prev.get("plan_shape") != plan_shape)
            type_changed = bool(prev and prev.get("plan_type") != plan_type)
            plan_label = {"custom": "定制计划", "generic": "通用计划"}.get(plan_type, "类型未识别")

            detail = "；".join(
                f"{d['node_type']} 实际 {d['actual_rows']} 行 / {d['actual_total_ms']:.2f} ms"
                for d in nodes if d.get("actual_total_ms") is not None)
            note = ""
            if type_changed:
                note = f"（计划类型由 {prev['plan_type']} 变为 {plan_type}）"
            elif plan_changed:
                note = "（执行计划形状与上一次不同）"
            return self._event(
                "query",
                f"查询门店 {store_id}：{plan_label}，执行 "
                f"{doc.get('Execution Time', 0):.2f} ms{note}",
                store_id=store_id,
                plan_type=plan_type,
                plan_shape=plan_shape,
                plan_changed=plan_changed,
                plan_type_changed=type_changed,
                execution_ms=doc.get("Execution Time"),
                planning_ms=doc.get("Planning Time"),
                wall_ms=wall_ms,
                nodes=nodes,
                plan_json=doc,
                counters=after,
                plan_delta={"custom": dc, "generic": dg},
                shared_hit=plan.get("Shared Hit Blocks"),
                shared_read=plan.get("Shared Read Blocks"),
                detail=detail,
            )

    # ---- 样例分布 ----

    def redistribute(self, distribution_id):
        """用另一条连接调整样例退货单的门店分布并 ANALYZE，完成时刻写入轨迹。"""
        with self.lock:
            if self.status == "ended":
                raise PlanLabError("试跑已结束，请先开始新的试跑", 409)
            if self.trial_started_at is None:
                raise PlanLabError("请先开始试跑（需要样例数据表）", 409)
            dist = DISTRIBUTION_BY_ID.get(distribution_id)
            if dist is None:
                raise PlanLabError(f"未知的分布：{distribution_id}", 400)

            conn = None
            try:
                conn = psycopg2.connect(**self.conninfo)
                conn.autocommit = True
                cur = conn.cursor()
                aux_pid = conn.get_backend_pid()
                t0 = time.monotonic()
                cur.execute(
                    f"UPDATE {SAMPLE_TABLE} SET store_id = "
                    + dist["expr"].format(col="order_id"))
                rows_updated = cur.rowcount
                update_ms = round((time.monotonic() - t0) * 1000, 1)
                t1 = time.monotonic()
                cur.execute(f"ANALYZE {SAMPLE_TABLE}")
                analyze_ms = round((time.monotonic() - t1) * 1000, 1)
                stats_updated_at = _now_iso()  # ANALYZE 返回的时刻
                cur.execute(
                    f"SELECT count(*), count(DISTINCT store_id) FROM {SAMPLE_TABLE}")
                rows, stores = cur.fetchone()
                cur.close()
            except Exception as exc:
                pgcode, msg = _err_info(exc)
                self._event("distribution_error", "调整样例分布失败",
                            distribution=dist["id"], pgcode=pgcode, error=msg)
                raise PlanLabError(f"调整样例分布失败：{msg}", 500)
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

            self.distribution = dist["id"]
            self.last_stats_at = stats_updated_at
            return self._event(
                "stats_update",
                f"样例分布已调整为「{dist['name']}」（另一条连接 pid {aux_pid}），"
                f"统计更新完成于 {stats_updated_at}",
                distribution=dist["id"],
                distribution_name=dist["name"],
                rows_updated=rows_updated,
                update_ms=update_ms,
                analyze_ms=analyze_ms,
                stats_updated_at=stats_updated_at,
                aux_pid=aux_pid,
                trial_pid=self.pid,
                rows=rows,
                stores=stores,
            )

    # ---- 只读快照 ----

    def _summary(self):
        """用一条新的只读连接读样例数据概况与专用会话是否仍在线。

        只查 pg_stat_activity，不碰专用会话本身。
        """
        if self.conninfo is None:
            return None, None, "尚未配置数据库"
        ci = dict(self.conninfo)
        ci["connect_timeout"] = min(int(ci.get("connect_timeout") or 10), 2)
        conn = None
        try:
            conn = psycopg2.connect(**ci)
            conn.autocommit = True
            cur = conn.cursor()
            presence = None
            if self.pid is not None and self.status in ("live", "broken"):
                cur.execute(
                    "SELECT state FROM pg_stat_activity WHERE pid = %s", (self.pid,))
                presence = bool(cur.fetchone())
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SAMPLE_TABLE,))
            if not cur.fetchone()[0]:
                cur.close()
                return {"exists": False}, presence, None
            cur.execute(
                f"SELECT count(*), count(DISTINCT store_id) FROM {SAMPLE_TABLE}")
            rows, stores = cur.fetchone()
            cur.execute(
                f"SELECT store_id, count(*) AS returns FROM {SAMPLE_TABLE} "
                "GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5")
            top = [{"store_id": r[0], "returns": r[1]} for r in cur.fetchall()]
            cur.execute(
                "SELECT last_analyze, analyze_count FROM pg_stat_user_tables "
                "WHERE schemaname = 'public' AND relname = %s", (SAMPLE_TABLE,))
            stat_row = cur.fetchone()
            cur.close()
            last_analyze = stat_row[0].isoformat() if stat_row and stat_row[0] else None
            analyze_count = stat_row[1] if stat_row else None
            return {
                "exists": True,
                "rows": rows,
                "stores": stores,
                "top_stores": top,
                "last_analyze": last_analyze,
                "analyze_count": analyze_count,
            }, presence, None
        except Exception as exc:
            return None, None, f"无法读取样例数据概况：{exc}"
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def snapshot(self, with_summary=True):
        with self.lock:
            state = {
                "status": self.status,
                "status_label": STATUS_LABELS.get(self.status, self.status),
                "trial": {
                    "started_at": self.trial_started_at,
                    "sample_rows": SAMPLE_ROWS,
                    "sample_table": SAMPLE_TABLE,
                    "initial_distribution": SEED_DISTRIBUTION,
                    "distribution": self.distribution,
                    "last_stats_at": self.last_stats_at,
                    "query_count": sum(1 for e in self.events if e["kind"] == "query"),
                },
                "session": {
                    "pid": self.pid,
                    "started_at": self.session_started_at,
                    "ended_at": self.session_ended_at,
                    "end_reason": self.session_end_reason,
                    "statement_name": STATEMENT_NAME,
                    "statement_sql": STATEMENT_SQL,
                    "plan_cache_mode": self.plan_cache_mode,
                },
                "events": list(self.events),
            }
        summary, session_present, summary_error = (None, None, None)
        if with_summary:
            summary, session_present, summary_error = self._summary()
        state["summary"] = summary
        state["summary_error"] = summary_error
        state["session_present"] = session_present
        return state
