-- 격리. 행 단위(CV1~CV4)는 원본 row 하나에 한 줄(raw 전체), 칸 단위(CV5)는 칸 하나에 한 줄(신원 필드 5개 + 그 칸, 원문 그대로).
-- 신원 필드는 그 row가 쓴 이름 그대로 담는다(API, csv, xlsx, 결정 128). 옛 stg.congestion_quarantine과 같은 모양. quarantined_at은 빌드 시각이다.
select r.collected_date, r.source_file, r.row_no, r.reasons, r.raw, now() as quarantined_at
from {{ ref('congestion_rows') }} r
where cardinality(r.reasons) > 0
  and {{ congestion_batch_key('r') }} in (select batch_key from {{ ref('batch_status_congestion') }} where source = 'congestion' and approved)  -- 관문(결정 75, 128)
union all
select c.collected_date, c.source_file, c.row_no, array['CV5']::text[],
       jsonb_strip_nulls(jsonb_build_object(
           {%- for group in congestion_id_keys() %}{% for k in group %}'{{ k }}', c.raw -> '{{ k }}', {% endfor %}{% endfor %}c.key, c.raw -> c.key)),
       now()
from {{ ref('congestion_cells') }} c
where (c.number is null or c.number not between 0 and 300)
  and {{ congestion_batch_key('c') }} in (select batch_key from {{ ref('batch_status_congestion') }} where source = 'congestion' and approved)
