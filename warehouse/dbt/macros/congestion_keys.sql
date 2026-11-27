{#- 혼잡도 원천 키 목록 (결정 64, 128). 정제 모델(stg_dbt/congestion_rows, congestion_cells), 관문, 테스트가 함께 쓴다.
    키마다 별칭 묶음이다. 순서는 API(subwConfusion XML), 분기 csv(2025), 분기 xlsx(2026). 같은 이름은 한 번만 적는다:
    관문(CF1)은 한 row에 같은 묶음의 이름이 둘 이상 있으면 거절하므로, csv와 xlsx가 같은 이름을 두 번 적으면 안 된다.
    원천이 이름을 바꾸면(S1) 그 묶음에 새 이름을 더하고, congestion_rows의 그 줄 coalesce에 새 이름을 더한다.
    키 이름은 모델 SQL에 글자로 있어 리니지 파서가 키 단위로 읽는다. -#}
{% macro congestion_id_keys() -%}
    {{ return([['DOW_SE', '요일구분', '구분'], ['LINE', '호선'], ['STTN_NO', '역번호'], ['DPTRE_STTN', '출발역', '역명'],
               ['UP_DOWN_SE', '상하구분']]) }}
{%- endmacro %}

{#- 05:30부터 30분 간격 39칸. 마지막 두 칸은 다음 날 00:00, 00:30.
    한 묶음 = [API, csv, xlsx]: TIME0530 / 5시30분 / 05:30~06:00 ... TIME0000 / 00시00분 / 24:00~24:30.
    csv는 0시만 앞자리 0이 있고(00시00분) 나머지는 없다(5시30분). xlsx는 자정 뒤를 24시, 25시로 적는다. -#}
{% macro congestion_time_keys() -%}
    {% set keys = [] %}
    {% for i in range(39) %}
        {% set m = 330 + 30 * i %}
        {% set h = (m // 60) % 24 %}
        {% do keys.append(['TIME%02d%02d' | format(h, m % 60),
                           ('%02d시%02d분' if h == 0 else '%d시%02d분') | format(h, m % 60),
                           '%02d:%02d~%02d:%02d' | format(m // 60, m % 60, (m + 30) // 60, (m + 30) % 60)]) %}
    {% endfor %}
    {{ return(keys) }}
{%- endmacro %}

{#- 시간 키(어느 이름이든) -> 30분 구간 시작 시각. 시간 키가 아니면 null. congestion_cells가 거르기와 시각에 함께 쓴다.
    ponytail: (키, 시각) 대응 표 대신 CASE. 리니지 파서가 키 컬럼 하나만 보면 되고 표가 하나 늘지 않는다 -#}
{% macro congestion_slot(key_col) -%}
    case
    {%- for group in congestion_time_keys() %}
        {%- set m = 330 + 30 * loop.index0 %}
        when {{ key_col }} in ('{{ group | join("', '") }}') then time '{{ '%02d:%02d' | format((m // 60) % 24, m % 60) }}'
    {%- endfor %}
    end
{%- endmacro %}

{#- 관문 배치 키(결정 128): 배치 하나 = (수집일, 기준일). API는 기준일이 없어 수집일만('2026-10-21'), 분기 파일은 '2026-10-21/2026-06-30'.
    관문(batch_status_congestion)과 정제·격리의 관문 조건이 같은 식을 쓴다. -#}
{% macro congestion_batch_key(alias) -%}
    {{ alias }}.collected_date::text || coalesce('/' || {{ alias }}.base_date::text, '')
{%- endmacro %}
