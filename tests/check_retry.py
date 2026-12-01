"""수집 스크립트의 재시도 분류 확인 (결정 126). 네트워크와 DB 없이 requests.get을 바꿔 끼워 본다.

1. 일시 오류 1번(연결 오류) 뒤 성공: 결과를 돌려주고 logs/retries.log 자리에 한 줄(시도 2, 오류 이름)을 남긴다.
2. 영구 오류(HTTP 401, API 오류 코드): 다시 시도하지 않고 PermanentError. run_main이 종료 코드 3으로 끝낸다.
3. 일시 오류 3번: RuntimeError(종료 코드 1, Airflow가 다시 돈다).
실행(호스트 .venv 또는 Airflow 컨테이너): python -m tests.check_retry
"""
import json
import tempfile
from pathlib import Path
from unittest import mock

import requests

import common
from ingestion import molit_rent, seoul_api

OK_SEOUL = b"<x><RESULT><CODE>INFO-000</CODE></RESULT></x>"


def resp(status, body=b""):
    r = mock.Mock(status_code=status, content=body, text=body.decode())
    return r


def calls(*outcomes):
    """requests.get 대신: 차례로 예외를 던지거나 응답을 돌려준다. 몇 번 불렸는지 센다."""
    it = iter(outcomes)

    def get(*a, **k):
        get.n += 1
        o = next(it)
        if isinstance(o, Exception):
            raise o
        return o
    get.n = 0
    return get


def main():
    with tempfile.TemporaryDirectory() as tmp, mock.patch.object(common, "ROOT", Path(tmp)), \
            mock.patch("time.sleep"):
        log = Path(tmp) / "logs" / "retries.log"

        get = calls(requests.ConnectionError("x"), resp(200, OK_SEOUL))
        with mock.patch("requests.get", get):
            seoul_api.fetch("http://example")
        rec = json.loads(log.read_text(encoding="utf-8").splitlines()[-1])
        assert get.n == 2 and rec["script"] == "seoul_api" and rec["attempts"] == 2 and rec["errors"] == ["ConnectionError"], rec

        get = calls(requests.Timeout("x"), resp(200, b"<ok/>"))
        with mock.patch("requests.get", get):
            assert molit_rent.get_page("S", {}) == b"<ok/>"
        assert json.loads(log.read_text(encoding="utf-8").splitlines()[-1])["script"] == "molit_rent"

        for module, call, bad in ((seoul_api, lambda: seoul_api.fetch("u"), resp(401)),
                                  (seoul_api, lambda: seoul_api.fetch("u"), resp(200, b"<RESULT><CODE>INFO-100</CODE></RESULT>")),
                                  (molit_rent, lambda: molit_rent.get_page("S", {}), resp(403, b"forbidden"))):
            get = calls(bad)
            with mock.patch("requests.get", get):
                try:
                    call()
                    raise AssertionError("영구 오류인데 통과")
                except common.PermanentError:
                    assert get.n == 1  # 다시 시도하지 않았다

        get = calls(*[requests.ConnectionError("x")] * 3)
        with mock.patch("requests.get", get):
            try:
                seoul_api.fetch("u")
                raise AssertionError("일시 오류 3번인데 통과")
            except common.PermanentError:
                raise AssertionError("일시 오류를 영구 오류로 분류함")
            except RuntimeError:
                assert get.n == 3

        lines_before = len(log.read_text(encoding="utf-8").splitlines())

    def boom():
        raise common.PermanentError("시험")
    try:
        common.run_main(boom)
    except SystemExit as e:
        assert e.code == common.PERMANENT_RC == 3
    assert lines_before == 2  # 복구된 두 번만 기록, 영구 오류와 다 쓴 일시 오류는 기록하지 않음
    print("check_retry 통과: 일시 오류 복구는 한 줄 기록, 영구 오류는 재시도 없이 종료 코드 3, 일시 오류 3번은 RuntimeError")


if __name__ == "__main__":
    main()
