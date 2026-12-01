"""서울교통공사 지하철 혼잡도 레이크 파일을 파싱만 해서 raw.congestion에 원천 모양 그대로 넣는다 (결정 42, 60, 128).

row 하나 = jsonb 한 칸(키: 원천의 머리 이름 그대로, 값: 글자, 공백 그대로). 이름 대응·정제·검증·격리는 dbt의 stg_dbt 모델이 한다.
같은 수집일 폴더에서 두 종류를 읽는다(결정 128).
  - API XML(subwConfusion_p*.xml): 기준일을 주지 않아 base_date는 null.
  - 분기 파일(서울교통공사_지하철혼잡도정보_YYYYMMDD.csv/.xlsx): 기준일은 파일 이름의 날짜. csv는 CP949, xlsx는 요일 시트 3개라
    source_file을 '파일명#시트명'으로 두고 시트마다 row를 센다. xlsx 셀이 숫자면 글자로 바꿔 담는다(역번호 150 -> '150').
여기서 하는 검사는 둘뿐이다: 읽을 파일이 없으면 실패, row가 0개면 실패. 필드 검사(CF1)는 SQL 쪽 테스트다.
처리 단위는 수집일 하나이고, 그 수집일 행을 지우고 다시 넣는다(멱등).
사용법: python -m transform.congestion_raw 수집일YYYY-MM-DD [--dry-run]   (--dry-run: DB 없이 파일별 행 수와 키만 출력)
"""
import argparse
import collections
import csv
import datetime
import re
import xml.etree.ElementTree as ET

from common import ROOT

PERIOD_FILE = re.compile(r"_(\d{8})\.(csv|xlsx)$")  # 명세서(.xls, 실제로는 HTML)는 읽지 않는다


def text(value):
    """xlsx 셀 값을 XML·csv와 같은 글자로. 빈 칸은 ''."""
    return "" if value is None else str(value)


def read_rows(day):
    """(source_file, base_date, row_no, raw) 차례로."""
    folder = ROOT / "lake" / "seoul_subway_congestion" / f"collected_date={day}"
    xml_files = sorted(folder.glob("subwConfusion_p*.xml"))
    period_files = sorted(p for p in folder.glob("*") if PERIOD_FILE.search(p.name))
    if not xml_files and not period_files:
        raise SystemExit(f"레이크에 파일이 없습니다: {folder} (subwConfusion_p*.xml 또는 *_YYYYMMDD.csv/.xlsx)")
    for path in xml_files:
        for row_no, element in enumerate(ET.parse(path).getroot().iter("row"), start=1):
            yield path.name, None, row_no, {child.tag: child.text or "" for child in element}
    for path in period_files:
        stamp, kind = PERIOD_FILE.search(path.name).groups()
        base_date = datetime.datetime.strptime(stamp, "%Y%m%d").date()
        if kind == "csv":
            with path.open(encoding="cp949", newline="") as f:
                rows = csv.reader(f)
                header = next(rows)
                for row_no, values in enumerate(rows, start=1):
                    yield path.name, base_date, row_no, dict(zip(header, values))
        else:
            import openpyxl  # 분기 xlsx가 있을 때만 필요하다(requirements.txt)
            book = openpyxl.load_workbook(path, read_only=True, data_only=True)
            for sheet in book.worksheets:
                rows = sheet.iter_rows(values_only=True)
                header = [text(h) for h in next(rows)]
                row_no = 0
                for values in rows:
                    if all(v is None for v in values):  # 시트 끝의 빈 줄
                        continue
                    row_no += 1
                    yield f"{path.name}#{sheet.title}", base_date, row_no, {h: text(v) for h, v in zip(header, values)}


def dry_run(day):
    seen = collections.OrderedDict()
    for name, base_date, _, raw in read_rows(day):
        n, keys = seen.get(name, (0, None))
        assert keys is None or list(raw) == keys, f"{name}: row마다 키가 다릅니다"
        seen[name] = (n + 1, list(raw))
    for name, (n, keys) in seen.items():
        base = PERIOD_FILE.search(name.split("#")[0])
        print(f"{name}\t기준일 {base.group(1) if base else '없음(API)'}\t{n}행\t키 {len(keys)}개: {', '.join(keys[:6])} ... {keys[-1]}")
    print(f"합계 {sum(n for n, _ in seen.values())}행")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("collected_date", type=datetime.date.fromisoformat)
    parser.add_argument("--dry-run", action="store_true")
    a = parser.parse_args()
    day = a.collected_date
    if a.dry_run:
        return dry_run(day)
    import psycopg
    from psycopg.types.json import Jsonb

    from common import read_env
    rows = [(day, name, base_date, row_no, Jsonb(raw)) for name, base_date, row_no, raw in read_rows(day)]
    if not rows:
        raise SystemExit(f"row가 0개입니다 (수집일 {day})")
    with psycopg.connect(read_env("DATABASE_URL")) as conn:  # 정상 종료면 커밋, 예외면 롤백
        conn.execute("DELETE FROM raw.congestion WHERE collected_date = %s", (day,))
        with conn.cursor().copy("COPY raw.congestion (collected_date, source_file, base_date, row_no, raw) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
    print(f"혼잡도 원본 (수집일 {day}): {len(rows)}행 적재")


if __name__ == "__main__":
    main()
