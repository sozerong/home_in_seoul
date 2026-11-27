"""S1 재측정 (혼잡도 SQL 이전 뒤, 측정 13과 같은 질문). 원천이 쓰는 필드 이름을 바꾸면(DPTRE_STTN -> STTN_NM)?

실제 raw, stg_dbt, wh는 건드리지 않는다. raw_s1 스키마에 옛 수집일(10-21 원본)과 새 수집일(11-03, 키 개명)을 넣고
dbt를 --vars '{raw_schema: raw_s1, build_suffix: _s1}'로 혼잡도 정제 모델과 그 시험만 빌드한다(stg_dbt_s1).
① 대조군: 두 수집일 모두 원본          지금 코드
② 11-03 개명                         지금 코드          -> 11-03 배치만 거절돼야 한다(congestion_raw_keys_present)
③ ②와 같음                           고친 코드(사본)    -> 두 수집일 모두 처리돼야 한다
2026-11-27: 측정 23 때는 ②가 빌드를 멈췄다. 결정 75(관문) 뒤로 키 누락은 그 배치만 거절하므로 ②의 기대를 바꿨다.
같은 날 선택도 stg_dbt 전체에서 혼잡도 모델로 좁혔다(측정 23 뒤 전월세·상가 정제가 stg_dbt에 들어와 raw_s1에 없는 원본을 읽는다).
고친 코드는 dbt 프로젝트를 임시 폴더에 복사해 두 줄(매크로 별칭, congestion_rows의 coalesce)만 바꾼 것이다.
실행(Airflow 컨테이너 안): python -m measure.s1_sql
"""
import json
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import psycopg

from common import read_env

DBT = "/opt/airflow/dbt-venv/bin/dbt"
PROJECT = Path("/opt/project/warehouse/dbt")
OLD, NEW = "2026-10-21", "2026-11-03"
# 2026-11-27(결정 128): 묶음에 csv·xlsx 이름이 들어 바꿔 끼울 글자도 바뀌었다. 고치는 줄은 여전히 두 줄이다
FIX = [("macros/congestion_keys.sql", "['DPTRE_STTN', '출발역', '역명']", "['DPTRE_STTN', '출발역', '역명', 'STTN_NM']"),
       ("models/stg_dbt/congestion_rows.sql", "coalesce(r.raw ->> 'DPTRE_STTN', r.raw ->> '출발역', r.raw ->> '역명', '')",
        "coalesce(r.raw ->> 'STTN_NM', r.raw ->> 'DPTRE_STTN', r.raw ->> '출발역', r.raw ->> '역명', '')")]


def load(conn, rename):
    conn.execute("DROP SCHEMA IF EXISTS raw_s1 CASCADE; CREATE SCHEMA raw_s1; "
                 "CREATE TABLE raw_s1.congestion (LIKE raw.congestion INCLUDING ALL)")
    conn.execute("INSERT INTO raw_s1.congestion SELECT * FROM raw.congestion WHERE collected_date = ANY(%s)",
                 [[OLD, NEW]])
    if rename:
        conn.execute("UPDATE raw_s1.congestion SET raw = raw - 'DPTRE_STTN' || jsonb_build_object('STTN_NM', raw -> 'DPTRE_STTN') "
                     "WHERE collected_date = %s", [NEW])


def build(project):
    conn_vars = json.dumps({"raw_schema": "raw_s1", "build_suffix": "_s1"})
    started = time.perf_counter()
    out = subprocess.run([DBT, "build", "--select", "+congestion", "+congestion_quarantine", "source:raw.congestion", "--vars", conn_vars, "--target-path",
                          "target/s1", "--log-path", "logs/mut", "--project-dir", str(project)],
                         cwd=project, capture_output=True, text=True)
    lines = [l for l in out.stdout.splitlines() if any(w in l for w in ("FAIL", "ERROR", "WARN", "Done."))]
    return out.returncode, time.perf_counter() - started, lines


def main():
    url = read_env("DATABASE_URL")
    results = []
    with psycopg.connect(url, autocommit=True) as conn, tempfile.TemporaryDirectory() as tmp:
        fixed = Path(tmp) / "dbt"
        shutil.copytree(PROJECT, fixed, ignore=shutil.ignore_patterns("target", "logs"))
        for path, old, new in FIX:
            f = fixed / path
            text = f.read_text(encoding="utf-8")
            assert text.count(old) == 1, (path, old)
            f.write_text(text.replace(old, new), encoding="utf-8")
        try:
            for case, rename, project in (("①", False, PROJECT), ("②", True, PROJECT), ("③", True, fixed)):
                load(conn, rename)
                conn.execute("DROP SCHEMA IF EXISTS stg_dbt_s1 CASCADE")
                rc, seconds, lines = build(project)
                rows = conn.execute("SELECT collected_date::text, count(*), count(*) FILTER (WHERE sttn_nm = '') "
                                    "FROM stg_dbt_s1.congestion GROUP BY 1 ORDER BY 1").fetchall() if rc == 0 else []
                same = None
                if rc == 0:
                    same = conn.execute("SELECT count(*) FROM ((SELECT * FROM stg_dbt_s1.congestion EXCEPT ALL "
                                        "SELECT * FROM stg_dbt.congestion WHERE collected_date = ANY(%s)) UNION ALL "
                                        "(SELECT * FROM stg_dbt.congestion WHERE collected_date = ANY(%s) EXCEPT ALL "
                                        "SELECT * FROM stg_dbt_s1.congestion)) d", [[OLD, NEW], [OLD, NEW]]).fetchone()[0]
                gate = conn.execute("SELECT batch_key, failed_checks FROM stg_dbt_s1.batch_status_congestion WHERE NOT approved "
                                    "ORDER BY 1").fetchall() if rc == 0 else None
                results.append((case, rc, seconds, rows, same, lines, gate))
                print(f"{case} 종료코드 {rc}, {seconds:.1f}초, 수집일별 (행, 역이름 빈 행) {rows}, 실제 stg_dbt와 차이 {same}, 거절 배치 {gate}")
                for line in lines:
                    print("   ", line.split("  ", 1)[-1][:200])
        finally:
            for s in ("raw_s1", "stg_dbt_s1"):
                conn.execute(f"DROP SCHEMA IF EXISTS {s} CASCADE")
    first, second, third = results
    ok = (first[1] == 0 and first[4] == 0 and first[6] == []
          and second[1] == 0 and [k for k, _ in second[6]] == [NEW] and "congestion_raw_keys_present" in second[6][0][1] and NEW not in [r[0] for r in second[3]]
          and third[1] == 0 and third[4] == 0 and third[6] == [])
    print("기대대로:", ok)
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
