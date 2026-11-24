"""주간 실행 기록 (결정 126, handoff_prep_2026-11-24.md 3절 3·4번). Airflow 메타데이터와 logs/retries.log에서 그대로 읽는다. 추정하지 않는다.

python measure/weekly_runs.py [시작 월요일 YYYY-MM-DD]   (호스트 .venv, 이번 주까지)
주 = 한국 시간 월요일 00:00 ~ 다음 월요일 00:00. 정기 회차는 실행 예정 시각(run_after)으로, 그 밖(수동, 백필, Asset)은 실제 시작 시각으로 주에 넣는다.
기본 시작 주: 주간 정기 DAG의 첫 정기 회차가 있는 주.
열:
  runs / scheduled: 그 주 DAG 실행 수 / 그중 정기(scheduled) 회차
  success / failed / other: 실행의 끝 상태(other = running, queued 등)
  late_max_h: 정기 회차가 예정 시각보다 늦게 시작한 시간의 최대(시간). PC가 꺼져 있다 켜지면 커진다
  airflow_recovered: Airflow 재시도로 살아난 작업 수. 시도 번호 2 이상으로 성공했고, 그 작업에 ops.failure_log(최종 실패 때만
                     on_failure_callback이 남김) 줄이 없는 것. Airflow는 재시도 전 시도를 이력에 failed로 남겨(2026-11-24 확인),
                     이력만으로는 사람이 손으로 다시 돌린 것과 구분되지 않는다. 그래서 바로 앞 시도가 failed이고 2026-11-24 이후 시작한 것만 센다.
                     한계: 최종 실패 없이 실패한 시도를 사람이 바로 다시 돌리면 자동 복구로 세인다
  script_recovered: 수집 스크립트 안 재시도로 살아난 호출 수(logs/retries.log, DAG 이름 = 스크립트 이름)
  missing: 주간 정기 DAG(molit_rent, seoul_api)의 정기 회차가 그 주에 없으면 1(catchup=False라 채우지 않는다, 결정 126)
"""
import collections
import datetime
import json
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import ROOT, read_env  # noqa: E402

KST = ZoneInfo("Asia/Seoul")
WEEKLY = ("molit_rent", "seoul_api")
COLS = ["week", "dag_id", "runs", "scheduled", "success", "failed", "other", "late_max_h",
        "airflow_recovered", "script_recovered", "missing"]

RUNS = """
SELECT dag_id, run_id, run_type, state, run_after, start_date FROM dag_run
WHERE (CASE WHEN run_type = 'scheduled' THEN run_after ELSE coalesce(start_date, run_after) END) >= %(start)s
  AND (CASE WHEN run_type = 'scheduled' THEN run_after ELSE coalesce(start_date, run_after) END) < %(end)s
"""
RETRY_SINCE = "2026-11-24"  # Airflow 재시도를 처음 켠 날(결정 126). 그 전의 시도 2 이상은 사람이 다시 돌린 것이다
RETRIED = f"""
SELECT ti.dag_id, ti.run_id, ti.task_id, ti.map_index FROM task_instance ti
WHERE ti.state = 'success' AND ti.try_number > 1 AND ti.start_date >= '{RETRY_SINCE}'
  AND EXISTS (SELECT 1 FROM task_instance_history h WHERE h.dag_id = ti.dag_id AND h.run_id = ti.run_id
              AND h.task_id = ti.task_id AND h.map_index = ti.map_index AND h.try_number = ti.try_number - 1
              AND h.state = 'failed')
"""
FAILED = "SELECT DISTINCT dag_id, run_id, task_id, map_index FROM ops.failure_log"


def monday(d):
    return (d - datetime.timedelta(days=d.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)


def script_recoveries():
    path = ROOT / "logs" / "retries.log"
    lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    return [(datetime.datetime.fromisoformat(r["at"]), r["script"]) for r in map(json.loads, lines)]


def rows(start, end):
    url = read_env("DATABASE_URL").rsplit("/", 1)[0] + "/airflow"
    with psycopg.connect(url) as conn:
        runs = conn.execute(RUNS, {"start": start, "end": end}).fetchall()
        retried = conn.execute(RETRIED).fetchall()
    with psycopg.connect(read_env("DATABASE_URL")) as conn:
        failed = set(conn.execute(FAILED).fetchall())
    recovered = collections.Counter((d, r) for d, r, t, m in retried if (d, r, t, m) not in failed)
    scripts = script_recoveries()
    weeks = collections.defaultdict(lambda: collections.defaultdict(list))
    for dag_id, run_id, run_type, state, run_after, started in runs:
        at = run_after if run_type == "scheduled" else (started or run_after)
        weeks[monday(at.astimezone(KST))][dag_id].append((run_id, run_type, state, run_after, started))
    out, w = [], start
    while w < end:
        nxt = w + datetime.timedelta(days=7)
        for dag_id in sorted(set(weeks[w]) | set(WEEKLY)):
            rs = weeks[w].get(dag_id, [])
            sched = [r for r in rs if r[1] == "scheduled"]
            late = [(r[4] - r[3]).total_seconds() / 3600 for r in sched if r[4]]
            out.append({
                "week": w.date().isoformat(), "dag_id": dag_id, "runs": len(rs), "scheduled": len(sched),
                "success": sum(r[2] == "success" for r in rs), "failed": sum(r[2] == "failed" for r in rs),
                "other": sum(r[2] not in ("success", "failed") for r in rs),
                "late_max_h": round(max(late), 1) if late else "",
                "airflow_recovered": sum(recovered[(dag_id, r[0])] for r in rs),
                "script_recovered": sum(1 for at, s in scripts if s == dag_id and w <= at < nxt),
                "missing": int(dag_id in WEEKLY and not sched),
            })
        w = nxt
    return out


def main():
    now = datetime.datetime.now(KST)
    if len(sys.argv) > 1:
        start = datetime.datetime.fromisoformat(sys.argv[1]).replace(tzinfo=KST)
    else:
        url = read_env("DATABASE_URL").rsplit("/", 1)[0] + "/airflow"
        with psycopg.connect(url) as conn:
            start = conn.execute("SELECT min(run_after) FROM dag_run WHERE run_type = 'scheduled' AND dag_id = ANY(%s)",
                                 [list(WEEKLY)]).fetchone()[0].astimezone(KST)
    start, end = monday(start), monday(now) + datetime.timedelta(days=7)
    print("\t".join(COLS))
    for r in rows(start, end):
        print("\t".join(str(r[c]) for c in COLS))


if __name__ == "__main__":
    main()
