-- 혼잡도 배치 관문 (결정 75~77, 128). 한 행 = (수집일, 기준일). 정제(congestion, congestion_quarantine)는 이 모델만 읽는다.
-- 같은 수집일 폴더에 API(기준일 null)와 분기 파일(기준일마다 하나)이 함께 오므로 배치를 기준일까지 나눈다(결정 128).
-- 출처마다 관문을 나눠, 다른 출처 원본의 변화가 리니지에서 이 출처 정제에 닿지 않게 한다(failure_analysis F-7 처방 A, 결정 97).
-- 열: source, batch_key, collected_date, period(기준일), approved, failed_checks, checked_at (운영 카드용 합집합 batch_status와 같음)
with cong_raw as (  -- CF1(1) 쓰는 키 없음 또는 별칭 둘 이상, CF4 재료
    select r.collected_date, r.base_date, {{ congestion_batch_key('r') }} as batch_key, count(*) as raw_rows,
           count(*) filter (where false
           {%- for group in congestion_id_keys() + congestion_time_keys() %}
              or not (r.raw ?| array['{{ group | join("', '") }}'])
              {%- if group | length > 1 %}
              or ({% for k in group %}(r.raw ? '{{ k }}')::int{{ " + " if not loop.last }}{% endfor %}) > 1
              {%- endif %}
           {%- endfor %}) as missing_keys
    from {{ source('raw', 'congestion') }} r
    group by r.collected_date, r.base_date
),
cong_shrink as (  -- CF4: API 배치만, 직전 수집일의 API 배치(승인 여부와 무관)보다 원본 row가 10% 넘게 줄었음.
                  -- 분기 파일은 기준일마다 한 배치라 견줄 직전 배치가 없어 검사하지 않는다(결정 128)
    select batch_key,
           case when base_date is null
                then raw_rows < lag(raw_rows) over (partition by base_date is null order by collected_date) * 0.9 end as shrunk
    from cong_raw
),
cong_bad as (  -- CF3: 행 단위 격리(CV1~CV4)는 39칸으로 센다(옛 transform/congestion.py와 같다)
    select {{ congestion_batch_key('r') }} as batch_key, 39 * count(*) as cells from {{ ref('congestion_rows') }} r
    where cardinality(reasons) > 0 group by 1
),
cong_cells as (  -- CF3 칸 단위(CV5)와 통과 칸
    select {{ congestion_batch_key('c') }} as batch_key,
           count(*) filter (where number between 0 and 300) as good_cells,
           count(*) filter (where number is null or number not between 0 and 300) as bad_cells
    from {{ ref('congestion_cells') }} c group by 1
),
cong_dup as (  -- CF2 같은 칸 중복. 시간 키 이름이 원천마다 달라 시각(slot)으로 센다
    select batch_key, count(*) as dup_cells from (
        select {{ congestion_batch_key('c') }} as batch_key from {{ ref('congestion_cells') }} c
        where number between 0 and 300
        group by collected_date, base_date, dow, line, sttn_no, direction, slot
        having count(*) > 1
    ) d group by batch_key
),
cong as (
    select r.collected_date, r.base_date, r.batch_key,
           array_remove(array[
               case when r.missing_keys > 0 then 'congestion_raw_keys_present' end,
               case when s.shrunk then 'congestion_raw_shrink' end,
               case when coalesce(d.dup_cells, 0) > 0 then 'congestion_cell_unique' end,
               case when (coalesce(b.cells, 0) + coalesce(c.bad_cells, 0))::numeric
                         / nullif(coalesce(b.cells, 0) + coalesce(c.bad_cells, 0) + coalesce(c.good_cells, 0), 0) > 0.05
                    then 'congestion_quarantine_ratio' end
           ], null)::text[] as failed_checks
    from cong_raw r
    join cong_shrink s using (batch_key)
    left join cong_bad b using (batch_key)
    left join cong_cells c using (batch_key)
    left join cong_dup d using (batch_key)
)
select 'congestion' as source, batch_key, collected_date, base_date::text as period,
       cardinality(failed_checks) = 0 as approved, failed_checks, now() as checked_at
from cong
