-- 한 행 = 혼잡도 원본 row 하나 (raw.congestion). 신원 필드 5개를 다듬고 행 단위 규칙(CV1~CV4)에 걸린 사유를 붙인다.
-- 규칙은 docs/rules.md 3절, 옛 transform/congestion.py의 clean()과 같다. 정제 결과(congestion)와 격리(congestion_quarantine)가 함께 읽는다.
-- 원천 키 이름이 바뀌면 coalesce(raw->>'새이름', raw->>'옛이름')으로 별칭을 더한다(결정 64).
-- 이름 순서는 API, 분기 csv(2025), 분기 xlsx(2026)이고 macros/congestion_keys.sql의 묶음과 같다(결정 128).
{{ config(materialized='view') }}

with src as (
    select r.collected_date, r.source_file, r.base_date, r.row_no, r.raw,
           {{ py_strip("coalesce(r.raw ->> 'DOW_SE', r.raw ->> '요일구분', r.raw ->> '구분', '')") }} as dow,  -- Python strip()과 같은 공백 문자
           {{ py_strip("coalesce(r.raw ->> 'LINE', r.raw ->> '호선', '')") }} as line,
           {{ py_strip("coalesce(r.raw ->> 'STTN_NO', r.raw ->> '역번호', '')") }} as sttn_no,
           {{ py_strip("coalesce(r.raw ->> 'DPTRE_STTN', r.raw ->> '출발역', r.raw ->> '역명', '')") }} as sttn_nm,
           {{ py_strip("coalesce(r.raw ->> 'UP_DOWN_SE', r.raw ->> '상하구분', '')") }} as direction
    from {{ source('raw', 'congestion') }} r
)
select s.*,
       array_remove(array[
           case when s.dow = '' or s.line = '' or s.sttn_no = '' or s.sttn_nm = '' or s.direction = '' then 'CV1' end,
           case when (s.dow <> '' and s.dow not in ('평일', '토요일', '일요일'))
                  or (s.direction <> '' and s.direction not in ('상선', '하선', '내선', '외선')) then 'CV2' end,
           case when s.line <> '' and s.line not in ('1호선', '2호선', '3호선', '4호선', '5호선', '6호선', '7호선', '8호선')
                then 'CV3' end,
           case when s.sttn_no <> '' and s.sttn_no !~ '^[0-9]{3,4}$' then 'CV4' end
       ], null)::text[] as reasons  -- 사유는 규칙 번호 순서(정렬됨)
from src s
