{#- 스냅샷 한 장에서 금액 n(원)을 시장가로 냈을 때의 체결 비용(bp, 중간가 대비). docs/12 §4.
    prices/sizes = 먹는 쪽 호가 배열(매수면 매도 호가), sign = 매수 1 / 매도 -1.
    15단계로 n 을 못 채우면 채운 만큼의 값(하한)이 나온다 - 판정은 exec_filled 로 따로 한다. -#}
{%- macro exec_cost_bp(prices, sizes, mid, sign, n) -%}
    {{ sign }} * (arraySum(arrayMap((c, cum) -> least(c, greatest({{ n }} - (cum - c), 0)), arrayMap((p, s) -> p * s, {{ prices }}, {{ sizes }}), arrayCumSum(arrayMap((p, s) -> p * s, {{ prices }}, {{ sizes }}))))
      / arraySum(arrayMap((c, cum, p) -> least(c, greatest({{ n }} - (cum - c), 0)) / p, arrayMap((p, s) -> p * s, {{ prices }}, {{ sizes }}), arrayCumSum(arrayMap((p, s) -> p * s, {{ prices }}, {{ sizes }})), {{ prices }}))
      / {{ mid }} - 1) * 10000
{%- endmacro -%}

{#- 15단계 누적 금액이 n 이상인가. (filled < n 으로 판정하면 부동소수 오차를 미충족으로 센다, docs/12 §4 정정) -#}
{%- macro exec_filled(prices, sizes, n) -%}
    arraySum(arrayMap((p, s) -> p * s, {{ prices }}, {{ sizes }})) >= {{ n }}
{%- endmacro -%}
