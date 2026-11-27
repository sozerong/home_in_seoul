-- 한 행 = 수집일 x 기준일 x 요일 x 호선 x 역(원래 역번호) x 방향 x 30분 구간. 값이 0~300인 칸만(CV5).
-- 기준일(base_date)은 분기 파일의 날짜, API는 주지 않아 null(결정 128). 맨 끝 칸이라 앞의 칸은
-- 옛 stg.congestion(transform/congestion.py)과 이름, 순서, 타입이 같다(설계서 2.3). 매번 전체를 다시 만든다(결정 62).
select c.collected_date, c.source_file, c.row_no, c.dow, c.line, c.sttn_no,
       lpad(c.sttn_no, 4, '0')::char(4) as sttn_no4,  -- CC2
       c.sttn_nm, c.direction,
       c.slot,  -- CC4: TIME0730, 7시30분, 07:30~08:00 -> 07:30 (congestion_cells)
       c.number::numeric(5, 1) as congestion,
       c.base_date
from {{ ref('congestion_cells') }} c
where c.number between 0 and 300
  and {{ congestion_batch_key('c') }} in (select batch_key from {{ ref('batch_status_congestion') }} where source = 'congestion' and approved)  -- 관문(결정 75, 128)
