"""기간 비교 해설 (F806): 규칙 기반 문장과, 설정되어 있으면 생성형 AI 해설.

- 규칙 기반 문장은 항상 만든다. 문장의 수치는 comparison.json 의 값 그대로다.
- AI 해설은 GMS(OpenAI 호환 chat/completions)에 같은 수치를 주고 받은 글이다.
  키가 없거나 호출이 실패하면 리포트는 규칙 기반 문장만으로 만들어지고, 사유를 남긴다.
  (해설은 실행마다 달라질 수 있으므로 metrics_hash 에는 들어가지 않는다.)

환경 변수: REPORT_AI_COMMENTARY(auto|off), GMS_API_KEY, GMS_BASE_URL, GMS_CHAT_MODEL,
          GMS_TIMEOUT_SECONDS, GMS_MAX_RETRIES, GMS_CHAT_EXTRA_PARAMS
"""
from __future__ import annotations

import json
import os
import socket
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Mapping

import batch_common as bc

DEFAULT_GMS_BASE_URL = "https://api.openai.com/v1"
RETRYABLE_STATUS = {408, 409, 429, 500, 502, 503, 504}
MAX_AI_CHARS = 700

SYSTEM_PROMPT = (
    "너는 뉴스 큐레이션 서비스의 데이터 분석가다. 주어진 집계 수치만 근거로 일간 변화를 해설한다. "
    "수치에 없는 원인이나 사건을 추측하지 않는다."
)
USER_TEMPLATE = (
    "아래 JSON 은 뉴스 기사 수집량을 날짜별로 집계해 비교한 결과다.\n"
    "규칙:\n"
    "1. 한국어 3~4문장, 목록·마크다운·제목 없이 문장으로만 쓴다.\n"
    "2. 숫자는 JSON 에 있는 값만 그대로 인용한다. 새로 계산하거나 반올림을 바꾸지 않는다.\n"
    "3. 전체 기사 수의 변화, 변화가 큰 분야, 눈에 띄는 키워드 순서로 쓴다.\n"
    "4. 값이 null 이면 그 비교는 할 수 없다고만 쓴다.\n\n"
    "{facts}"
)


# --------------------------------------------------------------------------- 규칙 기반
def rule_based(comparison: Mapping[str, Any]) -> list[str]:
    base, totals, basis = comparison["base_date"], comparison["totals"], comparison["basis"]
    period, checks = comparison["period"], comparison["checks"]
    lines: list[str] = []
    if totals["base"] is None:
        return [f"기준일 {base} 의 일간 결과가 없어 비교하지 못했습니다. 일간 리포트를 먼저 만들어야 합니다."]

    if totals["delta"] is None:
        lines.append(f"기준일 {base} 기사 수는 {totals['base']:,}건입니다. "
                     f"전일({basis['previous_day']}) 일간 결과가 없어 전일 대비는 계산하지 않았습니다.")
    else:
        direction = "늘었습니다" if totals["delta"] > 0 else "줄었습니다" if totals["delta"] < 0 else "같습니다"
        pct = "" if totals["delta_pct"] is None else f", {totals['delta_pct']:+.1f}%"
        lines.append(f"기준일 {base} 기사 수는 {totals['base']:,}건으로 전일({basis['previous_day']}, "
                     f"{totals['previous_day']:,}건)보다 {totals['delta']:+,}건{pct} {direction}.")
    if totals["prev_avg"] is not None:
        lines.append(f"기준일보다 앞선 {totals['prev_days']}일(결과가 있는 날짜)의 평균은 {totals['prev_avg']:,.1f}건이며, "
                     f"기준일은 평균보다 {totals['delta_vs_avg']:+,.1f}건입니다.")

    moved = [item for item in comparison["category_change"] if item["delta"]]
    if moved:
        up = max(moved, key=lambda item: item["delta"])
        down = min(moved, key=lambda item: item["delta"])
        parts = []
        if up["delta"] > 0:
            parts.append(f"가장 많이 늘어난 분야는 {up['category']}({up['prev_count']:,} → {up['base_count']:,}건, {up['delta']:+,})")
        if down["delta"] < 0:
            parts.append(f"가장 많이 줄어든 분야는 {down['category']}({down['prev_count']:,} → {down['base_count']:,}건, {down['delta']:+,})")
        if parts:
            lines.append("전일 대비 " + ", ".join(parts) + "입니다.")

    rising = comparison["rising_keywords"][:3]
    if rising:
        lines.append("직전 평균보다 많이 늘어난 키워드는 " + ", ".join(
            f"{item['keyword']}({item['base_count']}건, 평균 {item['prev_avg']:.1f}건)" for item in rising) + "입니다.")
    fresh = comparison["new_keywords"][:3]
    if fresh:
        lines.append("비교 기간의 이전 날짜에 없다가 기준일에 반복된 키워드는 " + ", ".join(
            f"{item['keyword']}({item['base_count']}건)" for item in fresh) + "입니다.")

    available = [item for item in comparison["dates"] if item["result"] != bc.STATUS_MISSING]
    sentence = f"비교 기간 {period['days']}일 중 일간 결과가 있는 날짜는 {len(available)}일입니다."
    if checks["mismatched_dates"]:
        sentence += (" 일간 결과와 DB 재조회 건수가 다른 날짜: " + ", ".join(checks["mismatched_dates"])
                     + " (결과를 만든 뒤 데이터가 바뀌었으므로 그 날짜를 다시 실행해야 합니다).")
    elif any(item["matches_db"] is not None for item in available):
        sentence += " 결과가 있는 모든 날짜에서 일간 결과와 DB 재조회 건수가 일치합니다."
    if checks["missing_dates_with_data"]:
        sentence += (" DB 에는 기사가 있는데 일간 결과가 없는 날짜: "
                     + ", ".join(checks["missing_dates_with_data"]) + ".")
    lines.append(sentence)
    return lines


# --------------------------------------------------------------------------- 생성형 AI
def build_facts(comparison: Mapping[str, Any]) -> dict:
    """모델에 주는 수치. 리포트의 표와 같은 값만 고른다."""
    changes = sorted((item for item in comparison["category_change"] if item["delta"] is not None),
                     key=lambda item: -abs(item["delta"]))[:5]
    return {
        "base_date": comparison["base_date"],
        "previous_day": comparison["basis"]["previous_day"],
        "period": comparison["period"],
        "totals": comparison["totals"],
        "daily_article_counts": [{"date": item["date"], "result": item["result"],
                                  "article_count": item["input_count"]} for item in comparison["dates"]],
        "category_changes_vs_previous_day": [
            {key: item[key] for key in ("category", "base_count", "prev_count", "delta", "prev_avg")}
            for item in changes],
        "rising_keywords": comparison["rising_keywords"][:5],
        "new_keywords": comparison["new_keywords"][:5],
    }


def _post_chat(url: str, api_key: str, payload: dict, timeout: float,
               opener: Callable[..., Any]) -> dict:
    request = urllib.request.Request(
        url, data=json.dumps(payload, ensure_ascii=False).encode("utf-8"), method="POST",
        headers={"Content-Type": "application/json; charset=utf-8", "Accept": "application/json",
                 "Authorization": f"Bearer {api_key}", "User-Agent": "news-batch/1.0"})
    with opener(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def ai_commentary(comparison: Mapping[str, Any], env: Mapping[str, str] | None = None, *,
                  opener: Callable[..., Any] | None = None,
                  sleep: Callable[[float], None] = time.sleep) -> tuple[str | None, str, str]:
    """(해설 글 또는 None, 출처, 사유). 실패해도 예외를 올리지 않는다 — 해설이 없다고 배치가 실패하면 안 된다."""
    env = os.environ if env is None else env
    mode = str(env.get("REPORT_AI_COMMENTARY", "") or "auto").strip().lower()
    api_key = str(env.get("GMS_API_KEY", "") or env.get("GMS_KEY", "") or "").strip()
    model = str(env.get("GMS_CHAT_MODEL", "") or "gpt-5-nano").strip()
    if mode == "off":
        return None, "rule", "REPORT_AI_COMMENTARY=off"
    if not api_key:
        return None, "rule", "GMS_API_KEY 가 없어 규칙 기반 해설만 사용"
    if comparison["totals"]["base"] is None:
        return None, "rule", "기준일 결과가 없어 생성하지 않음"

    base_url = str(env.get("GMS_BASE_URL", "") or DEFAULT_GMS_BASE_URL).rstrip("/")
    timeout = float(str(env.get("GMS_TIMEOUT_SECONDS", "") or "30"))
    retries = int(str(env.get("GMS_MAX_RETRIES", "") or "2"))
    payload: dict[str, Any] = {
        "model": model,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": USER_TEMPLATE.format(
                facts=json.dumps(build_facts(comparison), ensure_ascii=False, indent=1))},
        ],
    }
    extra = str(env.get("GMS_CHAT_EXTRA_PARAMS", "") or "").strip()
    if extra:
        try:
            payload.update(json.loads(extra))
        except ValueError:
            return None, "rule", "GMS_CHAT_EXTRA_PARAMS 가 JSON 이 아님"

    opener = opener or urllib.request.urlopen
    attempt = 0
    while True:
        try:
            response = _post_chat(f"{base_url}/chat/completions", api_key, payload, timeout, opener)
            text = response["choices"][0]["message"]["content"]
            text = " ".join(str(text).split())
            if not text:
                return None, "rule", "모델 응답이 비어 있음"
            if len(text) > MAX_AI_CHARS:
                text = text[:MAX_AI_CHARS].rstrip() + "…"
            return text, f"gms:{model}", ""
        except urllib.error.HTTPError as exc:
            reason, retryable = f"HTTP {exc.code}", exc.code in RETRYABLE_STATUS
        except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, OSError) as exc:
            reason, retryable = f"네트워크 오류: {type(exc).__name__}", True
        except (KeyError, IndexError, TypeError, ValueError) as exc:
            reason, retryable = f"응답 형식 오류: {type(exc).__name__}", False
        if not retryable or attempt >= retries:
            return None, "rule", f"GMS 호출 실패 ({reason})"
        sleep(min(2 ** attempt, 8))
        attempt += 1


def generate(comparison: Mapping[str, Any], env: Mapping[str, str] | None = None, **kwargs: Any) -> dict:
    """리포트에 싣는 해설 묶음 (commentary.json 으로도 저장한다)."""
    text, source, note = ai_commentary(comparison, env, **kwargs)
    return {"base_date": comparison["base_date"], "rule_based": rule_based(comparison),
            "ai_text": text, "source": source, "note": note}
