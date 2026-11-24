"""API 수집 작업의 재시도 규칙 (결정 126, 결정 21을 바꿈).

수집 스크립트가 일시 오류를 먼저 3번 시도하고(2초, 4초 쉼), 그래도 안 되면 종료 코드 1로 끝난다. 그때 Airflow가 5분 뒤 2번 더 돌린다.
영구 오류(HTTP 4xx, API 오류 코드)는 스크립트가 종료 코드 3(common.PERMANENT_RC)으로 끝나고, 여기서 AirflowFailException으로 바꿔
Airflow 재시도 없이 바로 실패시킨다(CLAUDE.md 단계 7 "영구 오류는 바로 실패").
확인: docker compose run --rm --no-deps --entrypoint python airflow-scheduler dags/api_task.py
"""
import datetime

from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.standard.operators.bash import BashOperator

PERMANENT_RC = 3  # common.PERMANENT_RC와 같은 값. 수집 스크립트와 DAG가 서로를 불러오지 않게 두 곳에 둔다
RETRY_ARGS = {"retries": 2, "retry_delay": datetime.timedelta(minutes=5)}


class ApiBashOperator(BashOperator):
    """BashOperator와 같되, 종료 코드 3이면 재시도 없이 실패한다."""

    def _run_inline_command(self, *args, **kwargs):
        result = super()._run_inline_command(*args, **kwargs)
        if result.exit_code == PERMANENT_RC:
            raise AirflowFailException(f"영구 오류(종료 코드 {PERMANENT_RC}), 재시도하지 않습니다")
        return result


if __name__ == "__main__":
    from airflow.exceptions import AirflowException

    def run(code):
        try:
            ApiBashOperator(task_id="t", bash_command=f"exit {code}").execute({})
        except Exception as e:  # noqa: BLE001  어떤 예외인지가 시험 대상이다
            return type(e)
        return None

    assert run(0) is None
    assert run(PERMANENT_RC) is AirflowFailException
    assert run(1) is AirflowException  # 일시 오류를 다 쓴 경우: 평범한 실패라 Airflow가 다시 돈다
    print("selftest 통과: 종료 코드 0 성공, 3 재시도 없는 실패, 1 재시도되는 실패")
