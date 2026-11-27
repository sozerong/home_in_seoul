# 지시서: 혼잡도 실제 형식 변경(2026 분기 xlsx)과 기준일 (결정 128, 2026-11-27)

이 지시서는 Claude Code가 CLAUDE.md 1절 방식(한 단계씩, 만들기 전 설명, 단계 끝 체크포인트)으로 진행한다. 커밋은 사용자가 한다.

## 0. 왜 하는가

| 무엇 | 내용 |
|---|---|
| 서류의 약점 | "원천 필드명 1개 변경 시 SQL 2줄"은 필드명을 일부러 바꾼 시험(S1)에서 잰 값이다. 관측 기간에 파이프라인이 읽는 원천의 필드 변경은 0회였다. |
| 실제로 일어난 변경 | 서울교통공사 혼잡도 분기 파일이 2025 csv에서 2026 xlsx로 바뀌었다. 신원 키 5개와 시간 키 39개의 이름이 모두 바뀌었고, 파일 하나가 요일 시트 3개로 나뉘었고, 역번호가 시트마다 글자와 숫자로 섞였다. |
| 그 사이 생긴 실제 문제 | API(subwConfusion)는 20251130 분기에서 갱신이 멈췄고 기준일을 주지 않는다. 하류는 max(collected_date)를 최신으로 보므로(wh/fact_congestion.sql 6행), 매주 받는 API가 옛 분기를 새 수집일로 계속 덮는다. 상품의 혼잡도는 20251130 분기 값인데 상품에는 수집일만 보인다. |
| 고른 방법 (결정 128 B) | 원본 표에 기준일(base_date)을 두고, 분기 파일은 파일 이름에서 기준일을 읽고, 관문과 하류는 기준일로 최신을 고르고, 상품에 기준일을 보인다. |
| 측정할 것 | 실제 변경을 흡수하는 데 계층마다 몇 줄을 고쳤는지(측정 71). "SQL 2줄"보다 커져도 그대로 적는다. |

## 1. 지금 상태 (2026-11-27, 대화 세션이 끝낸 것, 커밋 전)

- `transform/congestion_raw.py`: 같은 수집일 폴더의 API XML과 분기 파일(*_YYYYMMDD.csv는 CP949, *_YYYYMMDD.xlsx는 시트 3개)을 함께 읽는다. xlsx는 source_file을 '파일명#시트명'으로 두고 시트마다 row를 센다. 셀 값은 글자로 담는다. `--dry-run`은 DB 없이 파일별 행 수와 키를 낸다.
- `warehouse/sql/09_raw_congestion.sql`: `base_date date` 칸(CREATE에 추가, 이미 있는 표는 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`).
- `requirements.txt`: `openpyxl==3.1.5`(작업 이미지에 xlsx 라이브러리가 없었다).
- DB 없이 확인한 것(같은 레포 파일로 다시 볼 수 있음):
  - `python -m transform.congestion_raw 2026-10-21 --dry-run`: API 1,000 + 671행, csv 3개 각 1,671행, xlsx 2개 x 시트 3개 각 557행, 합계 10,026행. 모든 파일이 키 44개.
  - 20251130 분기는 API 1,671행과 csv 1,671행이 키를 위치로 맞추고 앞뒤 공백을 빼면 완전히 같다.
  - xlsx 역번호는 글자로 바꾼 뒤 모두 숫자 글자(소수점 0개). xlsx 시간 칸 130,338개는 모두 숫자로 읽힌다.
- 아직 DB에는 아무것도 넣지 않았다. 아래 2절 전에 2026-10-21 수집일을 다시 적재하면 관문에서 중복(CF2)으로 거절될 것이다.

## 2. 키 대응 (위치로 확인한 실제 머리, API : csv : xlsx)

| 뜻 | API | csv (2025) | xlsx (2026) |
|---|---|---|---|
| 요일 | DOW_SE | 요일구분 | 구분 |
| 호선 | LINE | 호선 | 호선 |
| 역번호 | STTN_NO | 역번호 | 역번호 |
| 역 이름 | DPTRE_STTN | 출발역 | 역명 |
| 방향 | UP_DOWN_SE | 상하구분 | 상하구분 |
| 05:30 | TIME0530 | 5시30분 | 05:30~06:00 |
| 06:00 ~ 23:30 | TIMEhhmm | h시mm분(앞자리 0 없음) | hh:mm~hh:mm |
| 00:00 | TIME0000 | 00시00분 | 24:00~24:30 |
| 00:30 | TIME0030 | 00시30분 | 24:30~25:00 |

## 3. 단계

### 단계 A. 이미지와 원본 표
- 작업 이미지를 다시 만든다(openpyxl). 원본 표 DDL을 적용한다(README의 run_sql 방식).
- 적재 전에 비교 기준을 남긴다: 지금 운영 결과 `congestion`(stg_dbt)과 `fact_congestion`, `dong_station`을 비교용 스키마에 복사한다. 이것이 V2의 "변경 전"이다.
- [체크포인트] `\d raw.congestion`에 base_date가 있고, 기존 행의 base_date는 모두 null. 비교용 복사본 행 수를 알려 준다.

### 단계 B. 키 별칭과 시각 대응 (SQL만)
- `macros/congestion_keys.sql`: 신원 키 묶음에 csv·xlsx 이름을 더한다(2절 표, 순서는 API, csv, xlsx). 시간 키도 39개 묶음마다 세 이름을 갖게 하고, 묶음마다 시각(05:30 ... 00:30)을 함께 돌려주는 매크로를 둔다. "시간 키는 별칭 없음" 주석을 고친다.
- `stg_dbt/congestion_rows.sql`: 신원 키 5줄을 coalesce(raw->>'API이름', raw->>'csv이름', raw->>'xlsx이름')로. `r.base_date`를 함께 낸다.
- `stg_dbt/congestion_cells.sql`: 시간 키를 IN 목록으로 거르는 대신 (키, 시각) 대응 표와 조인한다. base_date와 시각을 낸다.
- `stg_dbt/congestion.sql`: 시각을 키 글자 위치(substr(c.key, 5, 2))가 아니라 대응 표에서 받는다. 한 행 설명에 기준일을 더한다.
- `stg_dbt.yml` 단위 시험: 입력에 base_date를 더하고, csv 이름과 xlsx 이름 row가 같은 결과로 풀리는 경우를 하나씩 더한다.
- [체크포인트] 데이터는 아직 API만 있다. 빌드 뒤 `congestion` 결과가 단계 A 복사본과 양방향 EXCEPT ALL로 0행 차이인지(V2). 단위 시험 통과.

### 단계 C. 관문을 (수집일, 기준일) 단위로
- `stg_dbt/batch_status_congestion.sql`: 배치 하나 = (수집일, 기준일). batch_key에 기준일을 붙이고 period 칸에 기준일을 넣는다(지금은 null). CF2 중복은 기준일까지 묶어 센다. CF4(원본 10% 넘게 줄어듦)는 같은 계열끼리만 견준다: API(기준일 null)는 수집일 순서로 지금처럼, 분기 파일은 기준일마다 한 배치라 이 검사를 하지 않는다. 이 선택은 decisions.md에 적는다.
- `stg_dbt/congestion.sql`의 관문 조건도 (수집일, 기준일)로.
- 운영 카드용 합집합 `batch_status`와 `tests/batch_status_every_source.sql`이 깨지지 않는지 본다.
- 이제 2026-10-21 수집일을 다시 적재한다(`python -m transform.congestion_raw 2026-10-21`, 10,026행 예상).
- [체크포인트] 2026-10-21의 배치가 6개(API 1, 기준일 5)로 보이고 모두 승인되는지. V1: 기준일 20251130(csv)과 같은 수집일의 API 배치가 정제 결과(요일, 호선, 역번호, 역 이름, 방향, 시각, 혼잡도)에서 0행 차이인지. V3: xlsx 두 분기의 통과 칸 수.

### 단계 D. 하류와 상품
- `wh/fact_congestion.sql`: 최신을 기준일로 고른다(기준일이 큰 것, 같으면 수집일이 늦은 것, 기준일이 없는 API는 맨 뒤). 기준일 칸을 낸다.
- `mart/dong_station.sql`: `congestion_base_date`를 더한다. 수집일 칸은 그대로 둔다.
- `docs/product_contract.json`, `docs/public_columns.json`, `docs/data_contract.md`: 새 컬럼 추가(결정 120에 따라 추가는 사유 표시 대상이 아님. 확인).
- 역 대응 시험(`congestion_station_all_mapped`, `map_congestion_station_pair_unique`)이 2026 역명으로도 통과하는지 본다. 실패하면 고치기 전에 원인을 failure_analysis.md에 남긴다.
- 공개는 하지 않는다. 혼잡도는 공공누리 3유형(변경금지, data_sources.md 5절)이라 새 분기 파생값을 공개 사이트에 낼지는 [사용자 결정]. 데이터 버전 공개는 결정 119대로 사람이 한다.
- [체크포인트] V4: `dong_station`의 혼잡도 기준일이 2026-06-30이고, 단계 A 복사본과 비교해 혼잡도 칸만 바뀌었는지(다른 칸 0행 차이).

### 단계 E. 측정과 기록
- 측정 71: `git diff --numstat`을 계층별로 나눈다(받는 쪽 Python, 원본 DDL, 키 별칭 매크로, 정제 SQL, 관문 SQL, 하류 SQL, 계약 문서, 시험). S1 시험의 "SQL 2줄"과 나란히 적고, 왜 커졌는지(형식, 시트 구조, 기준일)를 한 줄씩 적는다. V1~V4 결과와 조건을 함께.
- 리니지: 지도를 다시 만든 뒤 `raw.congestion`의 새 키와 base_date가 `dong_station`까지 이어지는지 MCP로 한 번 조회해 적는다.
- `docs/decisions.md` 결정 128에 단계 C의 CF4 선택과 결과를 이어 적는다. 만난 오류는 failure_analysis.md(F-47부터).
- `measure/raw_shape_check.py` 29행처럼 원본 표 컬럼을 나열한 스크립트가 있다. 새 칸 때문에 깨지는지 확인하고, 고칠 일이 생기면 먼저 묻는다(CLAUDE.md 3절 8번과 같은 원칙).
- [체크포인트] 측정 71을 사용자에게 보여 준다. 서류 문장(이력서 항목2, 오답1)은 이 숫자를 보고 사용자와 다시 정한다.

## 4. 이번에 하지 않는 것
- API 혼잡도 수집 중단: API는 계속 받는다. 기준일이 없는 배치는 하류에서 맨 뒤로 밀릴 뿐이다. 중단할지는 측정 뒤 [사용자 결정].
- 분기 파일 자동 수집(다운로드 센서): 지금은 2026-10-21에 손으로 받은 파일을 쓴다. 다음 분기 파일이 나오면 다시 본다.
