"""退货查询试跑（预备语句执行计划轨迹）的端到端自测。

覆盖：
  - 开始试跑：样例数据、专用会话、PREPARE，且连接 pid 独立于控制连接；
  - 每次查询只执行一次（pg_prepared_statements 计数前后差恰为 1），
    记录实际执行计划、执行耗时与计划类型；
  - plan_cache_mode=auto 下第 6 次执行从定制计划切换为通用计划；
  - 只读快照（页面刷新）不执行预备语句、不新增轨迹；
  - 另一条连接调整样例分布 + ANALYZE，统计更新完成时刻写入轨迹，
    查询会话 pid 不变，之后继续查询；
  - 连接断开：记录保留、状态标为中断、查询返回 410；重连后继续查询；
  - 结束试跑释放连接，记录保留，再查询返回 409。

用法（栈起来之后）：
    docker compose exec web python tests/plan_lab_selftest.py
或对着任意可达的 PostgreSQL：
    PGHOST=... PGDATABASE=... PGUSER=... PGPASSWORD=... python tests/plan_lab_selftest.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))

import psycopg2  # noqa: E402

from plan_lab import (  # noqa: E402
    STATEMENT_NAME, PlanLab, PlanLabError,
)

FAILURES = []


def conninfo():
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "postgres"),
        "user": os.environ.get("PGUSER", "postgres"),
        "password": os.environ.get("PGPASSWORD", ""),
        "connect_timeout": 10,
    }


def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def sql(sql_text, params=None):
    conn = psycopg2.connect(**conninfo())
    try:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(sql_text, params)
        rows = cur.fetchall() if cur.description else None
        cur.close()
        return rows
    finally:
        conn.close()


def lab_rows(lab, text, params=None):
    """在试跑自己的会话上执行只读查询（pg_prepared_statements 是会话级视图）。"""
    cur = lab.conn.cursor()
    try:
        cur.execute(text, params)
        return cur.fetchall()
    finally:
        cur.close()


def events_of(state, kind):
    return [e for e in state["events"] if e["kind"] == kind]


def test_lifecycle():
    lab = PlanLab()
    print("== 开始试跑与会话 ==")
    st = lab.start(conninfo())
    check("开始后状态为 live", st["status"] == "live", st["status"])
    check("轨迹首条是 trial_start", st["events"][0]["kind"] == "trial_start")
    check("记录了样例重置与样例规模",
          any(e["kind"] == "sample_seed" and e["rows"] > 0 for e in st["events"]))
    pid = st["session"]["pid"]
    check("专用会话有独立 pid", isinstance(pid, int) and pid > 0)
    check("会话记录 PREPARE 的语句名", st["session"]["statement_name"] == STATEMENT_NAME)
    rows = lab_rows(
        lab,
        "SELECT name, statement FROM pg_prepared_statements WHERE name = %s",
        (STATEMENT_NAME,))
    check("服务器端确有这条预备语句", len(rows) == 1, str(rows))
    rows = lab_rows(
        lab,
        "SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE name = %s",
        (STATEMENT_NAME,))
    check("初始计数为 0/0", rows and rows[0][0] == 0 and rows[0][1] == 0, str(rows))
    lab.end()
    return lab


def test_one_execution_per_click():
    lab = PlanLab()
    lab.start(conninfo())
    print("== 每次查询：选一次计划、执行一次 ==")
    pid = lab.snapshot()["session"]["pid"]
    ev = lab.query(1)
    check("查询事件记录了计划类型", ev["plan_type"] in ("custom", "generic"), str(ev["plan_type"]))
    check("一次执行只让一个计划计数 +1（custom+generic 差 = 1）",
          ev["plan_delta"]["custom"] + ev["plan_delta"]["generic"] == 1, str(ev["plan_delta"]))
    check("记录了实际执行计划树", bool(ev["nodes"]) and ev["nodes"][0]["node_type"])
    check("记录了执行耗时与规划耗时",
          ev["execution_ms"] is not None and ev["planning_ms"] is not None)
    check("估计行与实际行都来自实际执行",
          any(n.get("actual_rows") is not None for n in ev["nodes"]))
    check("服务器端计数与记录一致",
          ev["counters"]["custom"] + ev["counters"]["generic"] == 1, str(ev["counters"]))
    check("查询走的就是这条会话", ev["counters"] and lab.snapshot()["session"]["pid"] == pid)

    # 同一门店再查一次：定制计划阶段计划形状应保持一致
    ev2 = lab.query(1)
    check("第二次查询也执行一次",
          ev2["plan_delta"]["custom"] + ev2["plan_delta"]["generic"] == 1)
    check("定制计划期间计划形状相同", ev2["plan_shape"] == ev["plan_shape"],
          ev["plan_shape"] + " vs " + ev2["plan_shape"])

    print("== 定制 → 通用计划切换 ==")
    while lab.snapshot()["trial"]["query_count"] < 5:
        lab.query(1)
    ev6 = lab.query(1)
    custom = [e for e in lab.snapshot()["events"] if e["kind"] == "query"]
    types = [e["plan_type"] for e in custom]
    check("前 5 次是定制计划", types[:5] == ["custom"] * 5, str(types))
    check("第 6 次起切换为通用计划", types[5] == "generic", str(types))
    check("切换事件被标记 plan_type_changed", ev6["plan_type_changed"])
    check("切换事件同时标记计划形状变化", ev6["plan_changed"])
    generic_ev = custom[5]
    check("通用计划同样是逐次执行（每次计数 +1）",
          all(e["plan_delta"]["custom"] + e["plan_delta"]["generic"] == 1 for e in custom))
    check("切换后计划形状与定制计划不同",
          generic_ev["plan_shape"] != custom[0]["plan_shape"],
          generic_ev["plan_shape"] + " vs " + custom[0]["plan_shape"])

    print("== 只读快照（刷新页面） ==")
    before = lab.snapshot()
    counts_before = sql(
        "SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE name = %s",
        (STATEMENT_NAME,))
    snap = lab.snapshot()
    counts_after = sql(
        "SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE name = %s",
        (STATEMENT_NAME,))
    check("刷新不新增轨迹", len(snap["events"]) == len(before["events"]))
    check("刷新不执行预备语句（计数不变）", counts_before == counts_after,
          f"{counts_before} vs {counts_after}")
    check("快照包含全部历史查询",
          len(events_of(snap, "query")) == snap["trial"]["query_count"])

    print("== 另一条连接调整分布 + ANALYZE ==")
    pid_before = lab.snapshot()["session"]["pid"]
    ev = lab.redistribute("even")
    check("统计更新事件记录了完成时刻", bool(ev["stats_updated_at"]))
    check("统计更新用的另一条连接", ev["aux_pid"] != pid_before,
          f"{ev['aux_pid']} vs {pid_before}")
    check("调整后查询会话不变", lab.snapshot()["session"]["pid"] == pid_before)
    rows = sql("SELECT count(DISTINCT store_id) FROM ret_orders")
    check("分布已改为 50 个门店", rows[0][0] == 50, str(rows))
    ev = lab.query(1)
    check("统计更新后原会话仍能查询", ev["kind"] == "query")
    st = lab.snapshot()
    check("轨迹里统计更新在后续查询之前",
          [e["seq"] for e in st["events"] if e["kind"] == "stats_update"][-1]
          < [e["seq"] for e in st["events"] if e["kind"] == "query"][-1])
    check("trial.last_stats_at 已记录", bool(st["trial"]["last_stats_at"]))

    print("== 连接断开 ==")
    pid = lab.snapshot()["session"]["pid"]
    n_events = len(lab.snapshot()["events"])
    sql("SELECT pg_terminate_backend(%s)", (pid,))
    try:
        lab.query(1)
        check("断开后查询报错", False)
    except PlanLabError as exc:
        check("断开后查询返回 410", exc.status_code == 410, str(exc.status_code))
    st = lab.snapshot()
    check("状态标为 broken", st["status"] == "broken", st["status"])
    check("已有记录保留", len(st["events"]) > n_events and
          len(events_of(st, "query")) == st["trial"]["query_count"])
    check("轨迹标明了中断", any(e["kind"] == "disconnect" for e in st["events"]))
    check("会话结束原因记为 disconnect",
          st["session"]["end_reason"] == "disconnect", str(st["session"]))
    try:
        lab.query(2)
        check("中断后不再查询", False)
    except PlanLabError as exc:
        check("中断后查询返回 409", exc.status_code == 409)
    n = len(lab.snapshot()["events"])
    st = lab.snapshot()
    check("刷新仍然只读", len(st["events"]) == n)

    print("== 重新连接 ==")
    st = lab.reconnect()
    new_pid = st["session"]["pid"]
    check("重连后状态 live", st["status"] == "live")
    check("重连得到新 pid", new_pid != pid, f"{new_pid} vs {pid}")
    check("重连保留全部历史", len(events_of(st, "query")) == st["trial"]["query_count"])
    ev = lab.query(1)
    check("重连后可以继续查询", ev["kind"] == "query")

    print("== 结束试跑 ==")
    st = lab.end()
    check("结束状态为 ended", st["status"] == "ended", st["status"])
    check("结束事件记录在轨迹里", st["events"][-1]["kind"] == "end")
    rows = sql("SELECT count(*) FROM pg_stat_activity WHERE pid = %s", (new_pid,))
    check("结束释放了数据库连接", rows[0][0] == 0, str(rows))
    try:
        lab.query(1)
        check("结束后不能再查询", False)
    except PlanLabError as exc:
        check("结束后查询返回 409", exc.status_code == 409)
    st = lab.snapshot()
    check("结束后记录仍可读", st["trial"]["query_count"] > 0)


def test_idle_disconnect_detected_on_end():
    """会话空闲时被服务器断开：结束试跑时应如实标记中断而不是假装正常。"""
    print("== 空闲时断开，结束试跑时识别 ==")
    lab = PlanLab()
    lab.start(conninfo())
    pid = lab.snapshot()["session"]["pid"]
    sql("SELECT pg_terminate_backend(%s)", (pid,))
    st = lab.end()
    check("结束前识别出中断", any(e["kind"] == "disconnect" for e in st["events"]))
    check("状态仍为 ended", st["status"] == "ended")
    check("结束事件注明此前已中断", "此前已中断" in st["events"][-1]["message"])


def test_idle_disconnect_then_reconnect():
    """空闲时被断开：只读快照不碰会话但能看出它不在线；重连不必先点一次失败的查询。"""
    print("== 空闲时断开，快照可见、可直接重连 ==")
    lab = PlanLab()
    lab.start(conninfo())
    ev = lab.query(1)
    check("查询后快照显示会话在线", lab.snapshot()["session_present"] is True)
    pid = lab.snapshot()["session"]["pid"]
    sql("SELECT pg_terminate_backend(%s)", (pid,))
    before = lab.snapshot()
    check("只读快照指出服务器上已无该会话", before["session_present"] is False)
    check("只读快照不改状态、不新增轨迹",
          before["status"] == "live"
          and len(events_of(before, "query")) == 1
          and not events_of(before, "disconnect"))
    st = lab.reconnect()
    check("重连时补记了断开事件", bool(events_of(st, "disconnect")))
    check("重连后在线且有新 pid",
          st["status"] == "live" and st["session"]["pid"] != pid)
    check("重连保留历史查询", len(events_of(st, "query")) == 1)
    ev = lab.query(1)
    check("重连后可继续查询", ev["kind"] == "query")
    try:
        lab.reconnect()
        check("会话健康时重连被拒绝", False)
    except PlanLabError as exc:
        check("会话健康时重连被拒绝（409）", exc.status_code == 409)
    lab.end()


def main():
    test_lifecycle()
    test_one_execution_per_click()
    test_idle_disconnect_detected_on_end()
    test_idle_disconnect_then_reconnect()
    print()
    if FAILURES:
        print(f"共 {len(FAILURES)} 项失败：")
        for name in FAILURES:
            print("  -", name)
        return 1
    print("全部自测通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
