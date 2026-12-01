"""전월세 실거래가(오피스텔, 연립다세대) 주간 수집·원본 적재 DAG. 결정 18, 21, 72.

매주 월요일 13:00(한국 시간)에 돈다(PC가 켜져 있는 시간, 결정 34). data interval이 끝나는 달의 **전달부터 N개월**을 서울 25개 구 x 2개 출처로
다시 받아 원본 표(raw.rent)에 넣는다. 정제는 wh_load의 dbt가 한다(결정 72). N은 Airflow Variable `rent_recent_months`(없으면 3). 이번 달은 아직 진행 중이라 뺀다.
작업 하나 = 처리 단위 하나 (출처, 구, 계약년월). 실패하면 그 칸만 다시 돌린다.
재시도(결정 126): 스크립트가 일시 오류를 3번 시도하고, 다 쓰면 Airflow가 5분 뒤 2번 더 돌린다. 영구 오류(종료 코드 3)는 재시도 없이 바로 실패한다(dags/api_task.py).
"""
import pendulum
from airflow.sdk import DAG, Variable, task

from alerting import notify_failure
from api_task import RETRY_ARGS, ApiBashOperator
from assets import RAW_RENT

SEOUL_GU = ["11110", "11140", "11170", "11200", "11215", "11230", "11260", "11290", "11305", "11320",
            "11350", "11380", "11410", "11440", "11470", "11500", "11530", "11545", "11560", "11590",
            "11620", "11650", "11680", "11710", "11740"]  # 서울 25개 구 (법정동 코드 앞 5자리, stg.sbiz_store에서 확인)
KINDS = ["offi", "rh"]

# 수집일(D)은 작업이 실제로 도는 순간에 한 번 정해 수집과 원본 적재에 같이 넘긴다.
# 며칠 뒤 이 작업만 다시 돌려도 "실제로 받은 날"이 붙는다. 종료 코드가 0이 아니면 바로 멈춘다(set -e).
COMMAND = (
    'set -euo pipefail; cd /opt/project; D=$(date +%F); '
    'python -m ingestion.molit_rent "$KIND" "$GU" "$YM" --collected-date "$D"; '
    'python -m transform.rent_raw "$KIND" "$D" "$GU" "$YM"'
)

with DAG(
    dag_id="molit_rent",
    schedule="0 13 * * 1",
    start_date=pendulum.datetime(2026, 10, 1, tz="Asia/Seoul"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "on_failure_callback": notify_failure},
    tags=["rent", "weekly"],
):

    @task
    def plan(data_interval_end=None, dag_run=None):
        """처리 단위 목록을 만든다: data interval이 끝나는 달의 전달부터 N개월 x 25개 구 x 2개 출처.

        Airflow 3에서 logical_date 없이 수동 실행하면 data interval이 없다(None). 그때는 실행 예정 시각(run_after)을 쓴다.
        """
        n = int(Variable.get("rent_recent_months", default=3))
        end = data_interval_end or dag_run.run_after
        this_month = pendulum.instance(end).in_timezone("Asia/Seoul").start_of("month")
        months = [this_month.subtract(months=i).format("YYYYMM") for i in range(1, n + 1)]
        return [{"KIND": kind, "GU": gu, "YM": ym} for ym in months for kind in KINDS for gu in SEOUL_GU]

    cells = ApiBashOperator.partial(
        task_id="collect_and_clean",
        **RETRY_ARGS,
        bash_command=COMMAND,
        append_env=True,  # 컨테이너의 환경 변수(DATABASE_URL 등)를 지우지 않고 KIND, GU, YM만 더한다
        max_active_tis_per_dagrun=4,  # 공공데이터포털에 한꺼번에 몰리지 않게
        map_index_template="{{ task.env['KIND'] }}_{{ task.env['GU'] }}_{{ task.env['YM'] }}",
    ).expand(env=plan())

    @task(outlets=[RAW_RENT])
    def rent_updated():
        """모든 칸이 성공한 뒤 raw.rent 갱신을 한 번만 알린다. 칸마다 알리면 wh_load가 여러 번 돈다."""

    cells >> rent_updated()
