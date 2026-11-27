-- 한 행 = 요일 x 호선 x 역(원래 역번호) x 방향 x 30분 구간, 가장 최근 배치 하나. 역사_ID는 map_congestion_station으로 얻는다.
-- 최근 = 기준일이 큰 배치, 같으면 수집일이 늦은 배치. 기준일이 없는 API 배치는 맨 뒤(결정 128): API는 20251130 분기에서
-- 갱신이 멈췄는데 매주 새 수집일로 들어와, 수집일로 고르면 옛 분기가 새 분기를 덮는다.
{{ config(materialized='view') }}

select c.dow, c.line, c.sttn_no, c.sttn_nm, c.direction, c.slot, c.congestion, c.collected_date, c.base_date
from {{ ref('congestion') }} c  -- stg_dbt: 원본(raw.congestion)을 SQL로 정제한 것 (결정 42, 2026-11-13 이전)
where {{ congestion_batch_key('c') }} = (
    select {{ congestion_batch_key('l') }} from {{ ref('congestion') }} l
    order by l.base_date desc nulls last, l.collected_date desc limit 1)
