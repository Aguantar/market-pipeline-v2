import json
DS = {"type": "grafana-clickhouse-datasource", "uid": "mp2-clickhouse"}
def tgt(sql): return [{"datasource": DS, "rawSql": sql, "format": 1, "queryType": "table", "editorType": "sql", "refId": "A"}]
def stat(i, title, sql, x, w, steps, unit=None, decimals=None, desc="", mode="value"):
    d = {"color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": steps}}
    if unit: d["unit"] = unit
    if decimals is not None: d["decimals"] = decimals
    return {"id": i, "type": "stat", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": 4, "w": w, "x": x, "y": 2},
            "options": {"colorMode": mode, "graphMode": "none", "justifyMode": "center", "reduceOptions": {"calcs": ["lastNotNull"]}}, "fieldConfig": {"defaults": d, "overrides": []}, "targets": tgt(sql)}
# 색은 상태를 뜻하는 칸에만 배경으로 쓴다(넓은 종목 수, 갱신 후 경과). 나머지는 배경 없이 글자색만: 처리량 = 파랑, 비용 = 보라, 종목 수 = 기본.
BLUE = [{"color": "#5794F2", "value": None}]
PURPLE = [{"color": "#B877D9", "value": None}]
PLAIN = [{"color": "text", "value": None}]
NOW, PROF, OB = "mp2.mart_market_cost_now", "mp2.mart_market_cost_profile", "mp2.stg_upbit_orderbook"
# 거래소 간 비교(docs/12 §29): 최근 14일의 매수. 7일 넘게 Binance 상위 10종목에 들었고 Upbit 에서 1,000만 원을 대부분(80%) 채운 종목만 그래프에 올린다
XC = "mp2.mart_exchange_cost_daily WHERE side = 'buy' AND day_utc >= today() - 14"
XC_OK = "GROUP BY market HAVING uniqExact(day_utc) >= 7 AND sum(both_filled_10m) >= 0.8 * sum(pairs)"
def share(k): return f"if(sum(both_filled_{k}) = 0, NULL, sumIf(binance_cheaper_with_fee_{k} * both_filled_{k}, both_filled_{k} > 0) / sum(both_filled_{k}))"
MIN_DAYS = 7   # 평소 값의 근거가 이보다 짧은 종목(새 상장)은 "자료 부족" 으로 표시하고 "평소보다 넓은 종목" 수에서 뺀다 (docs/12 §23)
BASIS = f"if(days < {MIN_DAYS}, concat('⚠ 자료 부족 (', toString(days), '일)'), concat(toString(days), '일'))"
BASIS_COL = {"matcher": {"id": "byName", "options": "basis"}, "properties": [{"id": "displayName", "value": "평소 값 근거"}, {"id": "custom.width", "value": 140}]}
TODAY = "toStartOfDay(now('Asia/Seoul'))"   # 오늘 0시 KST
COST = ("WITH arrayMap((p, s) -> p * s, ask_prices, ask_sizes) AS c, arrayCumSum(c) AS cum, "
        "arrayMap((ci, cu) -> least(ci, greatest(10000000 - (cu - ci), 0)), c, cum) AS take ")
def color(name, col, disp=None, extra=()):
    props = [{"id": "color", "value": {"fixedColor": col, "mode": "fixed"}}] + ([{"id": "displayName", "value": disp}] if disp else []) + list(extra)
    return {"matcher": {"id": "byName", "options": name}, "properties": props}
def unit(name, u, dec=None, disp=None):
    props = [{"id": "unit", "value": u}] + ([{"id": "decimals", "value": dec}] if dec is not None else []) + ([{"id": "displayName", "value": disp}] if disp else [])
    return {"matcher": {"id": "byName", "options": name}, "properties": props}
panels = [
 {"id": 20, "type": "text", "title": "", "gridPos": {"h": 2, "w": 24, "x": 0, "y": 0}, "options": {"mode": "markdown", "content":
  "**체결 비용** = 시장가로 살 때 화면 가격보다 불리하게 체결되는 정도 (스프레드 + 호가를 먹는 비용)  ·  숫자·막대·표는 매시 05분 갱신, 선 그래프는 실시간  ·  실제 체결의 약 16% 는 호가 변화로 계산값과 어긋남"}},
 stat(3, "⚠ 평소보다 넓은 종목", f"SELECT countIf(isFinite(spread_vs_usual) AND spread_vs_usual > 1.5) AS wide FROM {NOW} WHERE market IN (SELECT market FROM {PROF} WHERE days >= {MIN_DAYS})", 0, 4,
      [{"color": "green", "value": None}, {"color": "orange", "value": 1}, {"color": "red", "value": 10}], mode="background_solid"),
 stat(13, "오늘 수집 (체결 + 호가)", f"SELECT ((SELECT sum(trades) FROM mp2.int_upbit_ohlcv_1m WHERE window_start >= {TODAY}) + (SELECT sum(snapshots) FROM mp2.int_upbit_orderbook_1m WHERE window_start >= {TODAY})) / 1e4 AS events",
      4, 4, BLUE, "suffix:만 건", 0, "오늘 0시(KST)부터 수집한 Upbit 체결 건수 + 호가 스냅샷 수. 매시 05분 갱신."),
 stat(14, "오늘 거래대금", f"SELECT sum(amount) / 1e12 AS amount FROM mp2.int_upbit_ohlcv_1m WHERE window_start >= {TODAY}", 8, 4, BLUE, "suffix:조 원", 2, "오늘 0시(KST)부터 Upbit 원화 마켓 체결 금액 합계. 매시 05분 갱신."),
 stat(2, "스프레드 비용", f"SELECT median(half_spread_bp) / 100 AS spread_pct FROM {NOW}", 12, 3, PURPLE, "percent", 3, "종목 중앙값(직전 60분). 반 스프레드 = 한 번 살 때 내는 몫."),
 stat(4, "1,000만 총비용", f"SELECT medianIf(buy_total_bp_10m, isFinite(buy_total_bp_10m)) / 100 AS cost_pct FROM {NOW}", 15, 3, PURPLE, "percent", 3, "종목 중앙값(직전 60분). 스프레드 비용 + 호가 비용 + 거래 수수료 0.05%."),
 stat(1, "종목 수", f"SELECT count() AS markets FROM {NOW}", 18, 3, PLAIN, "locale", 0),
 stat(10, "갱신 후 경과", f"SELECT dateDiff('second', max(computed_at), now()) AS age FROM {NOW}", 21, 3,
      [{"color": "green", "value": None}, {"color": "orange", "value": 4500}, {"color": "red", "value": 7800}], "s", 0, "매시 05분 갱신. 75분까지 초록, 넘으면 주황, 130분을 넘으면 빨강.", mode="background_solid"),
 {"id": 12, "type": "timeseries", "title": "$market 스프레드 비용 (실시간)", "datasource": DS, "gridPos": {"h": 8, "w": 12, "x": 0, "y": 6},
  "options": {"legend": {"displayMode": "list", "placement": "bottom", "calcs": ["lastNotNull"]}, "tooltip": {"mode": "multi"}},
  "fieldConfig": {"defaults": {"custom": {"drawStyle": "line", "fillOpacity": 15, "lineWidth": 3, "lineInterpolation": "stepAfter"}, "unit": "percent", "decimals": 3, "min": 0},
                  "overrides": [color("now", "#3274D9", "지금"), color("usual", "green", "평소", [{"id": "custom.fillOpacity", "value": 0}, {"id": "custom.lineWidth", "value": 2}]),
                                color("wide_line", "red", "평소의 1.5배 (넘으면 비쌈)", [{"id": "custom.fillOpacity", "value": 0}, {"id": "custom.lineWidth", "value": 2}, {"id": "custom.lineStyle", "value": {"dash": [10, 8], "fill": "dash"}}])]},
  "targets": tgt(f"SELECT $__timeInterval(ts) AS time, avg((best_ask - best_bid) / mid * 100 / 2) AS now, "
                 f"(SELECT half_spread_bp_p50 / 100 FROM {PROF} WHERE market = '${{market}}') AS usual, usual * 1.5 AS wide_line "
                 f"FROM {OB} WHERE market = '${{market}}' AND $__timeFilter(ts) GROUP BY time ORDER BY time")},
 {"id": 7, "type": "barchart", "title": "$market 금액별 매수 비용: 지금 vs 평소", "datasource": DS, "gridPos": {"h": 8, "w": 12, "x": 12, "y": 6},
  "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "stacking": "none", "xField": "size", "showValue": "always", "barWidth": 0.8, "groupWidth": 0.7, "tooltip": {"mode": "multi"}},
  "fieldConfig": {"defaults": {"custom": {"fillOpacity": 85}, "unit": "percent", "decimals": 3, "min": 0},
                  "overrides": [color("now", "#E02F44", "지금 (직전 60분)"), color("usual", "#3274D9", "평소 (14일)")]},
  "targets": tgt(f"SELECT t.1 AS size, t.2 AS now, t.3 AS usual FROM (SELECT arrayJoin([('300만 원', (half_spread_bp + buy_depth_bp_3m) / 100, (usual_half_spread_bp + usual_buy_depth_bp_3m) / 100), "
                 f"('1,000만 원', (half_spread_bp + buy_depth_bp_10m) / 100, (usual_half_spread_bp + usual_buy_depth_bp_10m) / 100), "
                 f"('3,000만 원', (half_spread_bp + buy_depth_bp_30m) / 100, (usual_half_spread_bp + usual_buy_depth_bp_30m) / 100)]) AS t FROM {NOW} WHERE market = '${{market}}')")},
 {"id": 5, "type": "timeseries", "title": "$market 1,000만 원 매수 비용 (실시간)", "datasource": DS, "gridPos": {"h": 8, "w": 12, "x": 0, "y": 14}, "options": {"legend": {"displayMode": "list", "placement": "bottom", "calcs": ["lastNotNull"]}, "tooltip": {"mode": "multi"}},
  "fieldConfig": {"defaults": {"custom": {"fillOpacity": 15, "lineWidth": 2}, "decimals": 3, "unit": "percent", "min": 0},
                  "overrides": [color("cost", "#3274D9", "지금"), color("usual", "green", "평소", [{"id": "custom.fillOpacity", "value": 0}, {"id": "custom.lineWidth", "value": 2}])]},
  "targets": tgt(COST + f"SELECT $__timeInterval(ts) AS time, avgIf((arraySum(take) / arraySum(arrayMap((t, p) -> t / p, take, ask_prices)) / mid - 1) * 100, cum[-1] >= 10000000) AS cost, "
                 f"(SELECT (half_spread_bp_p50 + buy_depth_bp_10m_p50) / 100 FROM {PROF} WHERE market = '${{market}}') AS usual "
                 f"FROM {OB} WHERE market = '${{market}}' AND $__timeFilter(ts) GROUP BY time ORDER BY time")},
 {"id": 6, "type": "timeseries", "title": "$market 15단계 호가 잔량 (억 원)", "datasource": DS, "gridPos": {"h": 8, "w": 9, "x": 12, "y": 14},
  "options": {"legend": {"displayMode": "list", "placement": "bottom", "calcs": ["lastNotNull"]}, "tooltip": {"mode": "multi"}},
  "fieldConfig": {"defaults": {"custom": {"drawStyle": "line", "fillOpacity": 20, "lineWidth": 2}, "unit": "suffix:억", "decimals": 1, "min": 0},
                  "overrides": [color("ask_krw", "orange", "매도 호가 (살 때 먹는 물량)"), color("bid_krw", "green", "매수 호가 (팔 때 먹는 물량)")]},
  "targets": tgt(f"SELECT $__timeInterval(ts) AS time, avg(arraySum(arrayMap((p, s) -> p * s, ask_prices, ask_sizes))) / 1e8 AS ask_krw, avg(arraySum(arrayMap((p, s) -> p * s, bid_prices, bid_sizes))) / 1e8 AS bid_krw "
                 f"FROM {OB} WHERE market = '${{market}}' AND $__timeFilter(ts) GROUP BY time ORDER BY time")},
 {"id": 11, "type": "stat", "title": "호가 수집", "datasource": DS, "gridPos": {"h": 8, "w": 3, "x": 21, "y": 14},
  "options": {"colorMode": "value", "graphMode": "none", "justifyMode": "center", "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}, "textMode": "value"},
  "fieldConfig": {"defaults": {"color": {"mode": "thresholds"}, "mappings": [{"options": {"0": {"index": 0, "text": "🔴 STALE"}, "1": {"index": 1, "text": "🟢 LIVE"}}, "type": "value"}],
                               "thresholds": {"mode": "absolute", "steps": [{"color": "red", "value": None}, {"color": "green", "value": 1}]}}, "overrides": []},
  "targets": tgt("SELECT if(max(recv_ts) >= now() - INTERVAL 5 MINUTE, 1, 0) AS status FROM mp2.raw_upbit_orderbook WHERE ts >= now() - INTERVAL 30 MINUTE")},
 {"id": 8, "type": "table", "title": "지금 평소보다 비싼 종목 (직전 60분)", "datasource": DS, "gridPos": {"h": 8, "w": 24, "x": 0, "y": 22},
  "options": {"showHeader": True, "sortBy": [{"desc": True, "displayName": "평소 대비 배수"}]},
  "fieldConfig": {"defaults": {"custom": {"cellOptions": {"type": "auto"}}},
                  "overrides": [{"matcher": {"id": "byName", "options": "market"}, "properties": [{"id": "displayName", "value": "종목"}, {"id": "custom.width", "value": 130}]}, {"matcher": {"id": "byName", "options": "x"}, "properties": [{"id": "displayName", "value": "평소 대비 배수"}, {"id": "decimals", "value": 2}, {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                 {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": "transparent", "value": None}, {"color": "orange", "value": 1.5}, {"color": "dark-red", "value": 3}]}}]},
                                unit("spread_now", "percent", 3, "스프레드 지금"), unit("spread_usual", "percent", 3, "스프레드 평소"),
                                unit("cost10_now", "percent", 3, "1,000만 매수 지금"), unit("cost10_usual", "percent", 3, "1,000만 매수 평소"), unit("total10_now", "percent", 3, "수수료 포함 지금"),
                                unit("tick_pct", "percent", 3, "호가 한 칸"), unit("mid_last", "locale", None, "가격 (원)"), unit("amt_today", "suffix:억", 1, "오늘 거래대금 (억 원)"), BASIS_COL,
                                {"matcher": {"id": "byName", "options": "driver"}, "properties": [{"id": "displayName", "value": "스프레드를 정하는 것"},
                                 {"id": "mappings", "value": [{"type": "value", "options": {"tick_bound": {"text": "호가 단위", "index": 0}, "liquidity": {"text": "유동성", "index": 1}}}]}]}]},
  "targets": tgt(f"SELECT n.market AS market, spread_vs_usual AS x, half_spread_bp / 100 AS spread_now, usual_half_spread_bp / 100 AS spread_usual, buy_cost_bp_10m / 100 AS cost10_now, usual_buy_cost_bp_10m / 100 AS cost10_usual, buy_total_bp_10m / 100 AS total10_now, "
                 f"tick_bp_p50 / 100 AS tick_pct, spread_driver AS driver, mid_last, toFloat64(v.amt) / 1e8 AS amt_today, d.basis AS basis FROM {NOW} n "
                 f"LEFT JOIN (SELECT market AS dm, {BASIS} AS basis FROM {PROF}) d ON n.market = d.dm "
                 f"LEFT JOIN (SELECT market, sum(amount) AS amt FROM mp2.int_upbit_ohlcv_1m WHERE window_start >= {TODAY} GROUP BY market) v ON n.market = v.market "
                 f"WHERE isFinite(spread_vs_usual) ORDER BY spread_vs_usual DESC LIMIT 50")},
 {"id": 9, "type": "table", "title": "종목별 평소 비용 (최근 14일, 매일 00:30 UTC 갱신)", "datasource": DS, "gridPos": {"h": 10, "w": 24, "x": 0, "y": 30},
  "options": {"showHeader": True, "sortBy": [{"desc": True, "displayName": "스프레드 비용"}]},
  "fieldConfig": {"defaults": {}, "overrides": [{"matcher": {"id": "byName", "options": "market"}, "properties": [{"id": "displayName", "value": "종목"}, {"id": "custom.width", "value": 130}]}, unit("spread", "percent", 3, "스프레드 비용"), unit("spread_p90", "percent", 3, "나쁠 때 (상위 10%)"), unit("tick_pct", "percent", 3, "호가 한 칸"),
                                unit("ticks", "none", 2, "스프레드 칸 수"), unit("d3", "percent", 3, "호가 비용 300만"), unit("d10", "percent", 3, "호가 비용 1,000만"), unit("d30", "percent", 3, "호가 비용 3,000만"),
                                unit("wide", "percentunit", 1, "넓었던 시간 비율"), unit("max_krw", "locale", 0, "계산 가능 최대 금액 (원)"), unit("mid", "locale", None, "가격 (원)"), BASIS_COL,
                                {"matcher": {"id": "byName", "options": "driver"}, "properties": [{"id": "displayName", "value": "스프레드를 정하는 것"},
                                 {"id": "mappings", "value": [{"type": "value", "options": {"tick_bound": {"text": "호가 단위", "index": 0}, "liquidity": {"text": "유동성", "index": 1}}}]}]}]},
  "targets": tgt(f"SELECT market, mid_p50 AS mid, half_spread_bp_p50 / 100 AS spread, half_spread_bp_p90 / 100 AS spread_p90, tick_bp_p50 / 100 AS tick_pct, spread_ticks_p50 AS ticks, spread_driver AS driver, "
                 f"buy_depth_bp_3m_p50 / 100 AS d3, buy_depth_bp_10m_p50 / 100 AS d10, buy_depth_bp_30m_p50 / 100 AS d30, wide_share AS wide, max_answerable_krw AS max_krw, {BASIS} AS basis FROM {PROF} ORDER BY half_spread_bp_p50 DESC")},
 {"id": 30, "type": "row", "title": "거래소 간 비교  ·  같은 금액을 Binance 에서 사면 (최근 14일, 매일 00:30 UTC 갱신, 호가 100단계 사진 5분마다)", "collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": 40}, "panels": []},
 {"id": 31, "type": "barchart", "title": "1,000만 원 매수의 체결 비용 (수수료 제외)", "datasource": DS, "gridPos": {"h": 9, "w": 12, "x": 0, "y": 41},
  "description": "같은 종목을 같은 원화 금액만큼 시장가로 살 때 화면 가격보다 불리하게 체결되는 정도. 날짜별 중앙값의 중앙값. Binance 는 그 분의 Upbit KRW-USDT 종가로 환산.",
  "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "stacking": "none", "xField": "m", "showValue": "always", "barWidth": 0.8, "groupWidth": 0.7, "tooltip": {"mode": "multi"}},
  "fieldConfig": {"defaults": {"custom": {"fillOpacity": 85}, "unit": "percent", "decimals": 3, "min": 0}, "overrides": [color("upbit", "#3274D9", "Upbit"), color("binance", "#F2CC0C", "Binance")]},
  "targets": tgt(f"SELECT replaceOne(market, 'KRW-', '') AS m, quantileExact(0.5)(upbit_cost_bp_10m_p50) / 100 AS upbit, quantileExact(0.5)(binance_cost_bp_10m_p50) / 100 AS binance FROM {XC} AND both_filled_10m > 0 {XC_OK} ORDER BY upbit")},
 {"id": 32, "type": "barchart", "title": "수수료를 더해도 Binance 가 싼 시간의 비율 (금액별)", "datasource": DS, "gridPos": {"h": 9, "w": 12, "x": 12, "y": 41},
  "description": "각 거래소에 이미 돈이 있는 사람 기준: 체결 비용 + 시장가 수수료(Upbit 0.05%, Binance 0.1%, 2026-12-31 확인). 50% 를 넘으면 그 금액에서는 Binance 가 더 자주 싸다. 원화를 Binance 로 옮기는 비용은 넣지 않았다(옮기면 항상 Upbit 이 싸다). 두 거래소가 모두 그 금액을 다 채운 시점만 센다.",
  "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "stacking": "none", "xField": "m", "showValue": "never", "barWidth": 0.85, "groupWidth": 0.75, "tooltip": {"mode": "multi"}},
  "fieldConfig": {"defaults": {"custom": {"fillOpacity": 85, "thresholdsStyle": {"mode": "dashed"}}, "unit": "percentunit", "decimals": 0, "min": 0, "max": 1,
                               "thresholds": {"mode": "absolute", "steps": [{"color": "transparent", "value": None}, {"color": "#CCCCDC", "value": 0.5}]}},
                  "overrides": [color("s3", "#8AB8FF", "300만"), color("s10", "#5794F2", "1,000만"), color("s30", "#B877D9", "3,000만"), color("s100", "#FF780A", "1억")]},
  "targets": tgt(f"SELECT replaceOne(market, 'KRW-', '') AS m, {share('3m')} AS s3, {share('10m')} AS s10, {share('30m')} AS s30, {share('100m')} AS s100 FROM {XC} {XC_OK} ORDER BY s10")},
 {"id": 33, "type": "table", "title": "종목별 비교 (최근 14일, 매수)  ·  Binance 는 거래대금 상위 10종목만 수집해 날마다 종목이 바뀐다", "datasource": DS, "gridPos": {"h": 10, "w": 24, "x": 0, "y": 50},
  "description": "짝 = Binance 호가 사진 한 장과 같은 분의 Upbit 값. 비용은 수수료 제외(날짜별 중앙값의 중앙값), 'Binance 쌈' 은 수수료(Upbit 0.05%, Binance 0.1%)를 더해 Binance 가 쌌던 짝의 비율. 빈 칸은 두 거래소가 모두 채운 짝이 없는 것.",
  "options": {"showHeader": True, "sortBy": [{"desc": True, "displayName": "짝 수"}]},
  "fieldConfig": {"defaults": {"custom": {"minWidth": 100}}, "overrides": [{"matcher": {"id": "byName", "options": "m"}, "properties": [{"id": "displayName", "value": "종목"}]},
      unit("days", "none", 0, "날 수"), unit("n", "locale", 0, "짝 수"), unit("us", "percent", 3, "스프레드 Upbit"), unit("bs", "percent", 3, "스프레드 Binance"),
      unit("u10", "percent", 3, "1,000만 Upbit"), unit("b10", "percent", 3, "1,000만 Binance"), unit("u100", "percent", 3, "1억 Upbit"), unit("b100", "percent", 3, "1억 Binance"),
      unit("f100", "percentunit", 1, "1억 둘 다 채움"), unit("s10", "percentunit", 1, "Binance 쌈 1천만"), unit("s100", "percentunit", 1, "Binance 쌈 1억")]},
  "targets": tgt(f"SELECT replaceOne(market, 'KRW-', '') AS m, uniqExact(day_utc) AS days, sum(pairs) AS n, quantileExact(0.5)(upbit_half_spread_bp_p50) / 100 AS us, quantileExact(0.5)(binance_half_spread_bp_p50) / 100 AS bs, "
                 f"quantileExactIf(0.5)(upbit_cost_bp_10m_p50, both_filled_10m > 0) / 100 AS u10, quantileExactIf(0.5)(binance_cost_bp_10m_p50, both_filled_10m > 0) / 100 AS b10, "
                 f"if(sum(both_filled_100m) = 0, NULL, quantileExactIf(0.5)(upbit_cost_bp_100m_p50, both_filled_100m > 0) / 100) AS u100, if(sum(both_filled_100m) = 0, NULL, quantileExactIf(0.5)(binance_cost_bp_100m_p50, both_filled_100m > 0) / 100) AS b100, "
                 f"sum(both_filled_100m) / sum(pairs) AS f100, {share('10m')} AS s10, {share('100m')} AS s100 FROM {XC} GROUP BY market ORDER BY n DESC")},
]
dash = {"annotations": {"list": []}, "editable": True, "id": None, "uid": "mp2-exec-cost", "title": "체결 비용 · 종목별 유동성", "tags": ["mp2", "exec-cost"], "schemaVersion": 39, "version": 1,
        "timezone": "Asia/Seoul", "time": {"from": "now-1h", "to": "now"}, "refresh": "30s",
        "templating": {"list": [{"name": "market", "label": "종목", "type": "query", "datasource": DS, "query": f"SELECT market FROM {PROF} ORDER BY market", "refresh": 1, "sort": 0,
                                 "current": {"text": "KRW-BTC", "value": "KRW-BTC", "selected": True}, "multi": False, "includeAll": False}]},
        "panels": panels}
open("grafana/provisioning/dashboards/json/exec-cost.json", "w").write(json.dumps(dash, ensure_ascii=False, indent=2) + "\n")
print(len(panels), "panels")
