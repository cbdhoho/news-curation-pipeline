"""결과물 생성 (F803·F806): 집계 결과(JSON)를 사람이 읽는 PDF 로 만든다.

- 일간 리포트: 요약 수치, 짧은 설명, 분야별 기사 수 차트, 반복 키워드 차트, 표, 대조 결과
- 기간 비교 리포트: 날짜별 입력·집계 대조표, 추이 차트, 분야 구성, 전일 대비 변화, 키워드 추이, 해설

PDF 에는 생성 시각을 넣지 않는다(CreationDate 제거). 같은 지표로 다시 만들면 같은 파일이 나오므로
재실행 결과를 파일 해시로 비교할 수 있다. 실행 시각은 metrics.json 의 run 과 _runs.jsonl 에 남는다.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Mapping, Sequence

import matplotlib

matplotlib.use("Agg")

from matplotlib import font_manager, rcParams  # noqa: E402
from matplotlib.backends.backend_pdf import PdfPages  # noqa: E402
from matplotlib.figure import Figure  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402

import batch_common as bc  # noqa: E402

A4 = (8.27, 11.69)
LEFT, RIGHT = 0.08, 0.92
WIDTH = RIGHT - LEFT

# 색: 글자·축은 무채색, 색은 데이터 표시에만 쓴다.
SURFACE = "#ffffff"
INK = "#191919"
INK_SECONDARY = "#666666"
GRID = "#e7e7e7"
BASELINE = "#c2c2c2"
HEADER_FILL = "#f4f4f4"
# 분야 식별용 8색. 순서를 고정해 날짜가 바뀌어도 같은 분야는 같은 색이다.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
NEUTRAL = "#b5b5b5"          # 8개를 넘는 분야와 미분류는 한 묶음(회색)으로 접는다
INCREASE, DECREASE = "#257de0", "#ec4647"
HEAT_STEPS = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#1b64be"]
OTHER_LABEL = "미분류·기타"

FONT_CANDIDATES = [
    "/usr/share/fonts/truetype/nanum/NanumGothic.ttf",
    "/usr/share/fonts/truetype/nanum/NanumBarunGothic.ttf",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
    "C:/Windows/Fonts/malgun.ttf",
    "/System/Library/Fonts/AppleSDGothicNeo.ttc",
    "/Library/Fonts/NanumGothic.ttf",
]
_FONT_READY: str | None = None
_MEASURE_FONT = None


def setup_font() -> str:
    """한글 글꼴을 등록한다. REPORT_FONT_PATH 가 있으면 그 파일을 먼저 쓴다. 반환값은 글꼴 이름."""
    global _FONT_READY
    if _FONT_READY is not None:
        return _FONT_READY
    candidates = [os.environ.get("REPORT_FONT_PATH", "").strip(), *FONT_CANDIDATES]
    name = ""
    for candidate in candidates:
        if not candidate or not Path(candidate).is_file():
            continue
        font_manager.fontManager.addfont(candidate)
        bold = Path(candidate).with_name(Path(candidate).stem + "Bold" + Path(candidate).suffix)
        if bold.is_file():
            font_manager.fontManager.addfont(str(bold))
        name = font_manager.FontProperties(fname=candidate).get_name()
        break
    if name:
        rcParams["font.family"] = [name, "DejaVu Sans"]
    else:
        print("[report] WARN 한글 글꼴을 찾지 못했습니다. REPORT_FONT_PATH 에 .ttf 경로를 지정하세요.", flush=True)
    rcParams["axes.unicode_minus"] = False
    rcParams["pdf.compression"] = 6
    _FONT_READY = name
    return name


# --------------------------------------------------------------------------- 공통 그리기
def text_width(text: str, size: float) -> float:
    """글꼴 기준으로 잰 문자열 너비(pt). 한글과 영문·숫자의 폭이 달라 글자 수로는 줄을 나눌 수 없다."""
    global _MEASURE_FONT
    if _MEASURE_FONT is None:
        setup_font()
        path = font_manager.findfont(font_manager.FontProperties(family=rcParams["font.family"]))
        _MEASURE_FONT = font_manager.get_font(path)
    _MEASURE_FONT.set_size(size, 72)        # 72dpi 에서는 1px = 1pt
    _MEASURE_FONT.set_text(text, 0.0)
    return _MEASURE_FONT.get_width_height()[0] / 64.0


def wrap_text(text: str, max_width: float, size: float) -> list[str]:
    """줄 너비가 max_width(pt)를 넘지 않게 나눈다. 공백에서 나누고, 공백 없는 긴 토막은 글자 단위로 자른다."""
    lines: list[str] = []
    for paragraph in str(text).splitlines() or [""]:
        current = ""
        for word in paragraph.split(" "):
            candidate = word if not current else f"{current} {word}"
            if text_width(candidate, size) <= max_width:
                current = candidate
                continue
            if current:
                lines.append(current)
            while text_width(word, size) > max_width and len(word) > 1:
                cut = len(word) - 1
                while cut > 1 and text_width(word[:cut], size) > max_width:
                    cut -= 1
                lines.append(word[:cut])
                word = word[cut:]
            current = word
        lines.append(current)
    return lines


def _new_page(title: str, subtitles: Sequence[str]) -> tuple[Figure, float]:
    """제목과 부제를 그린 새 쪽. 반환값의 두 번째는 본문을 시작할 y 좌표."""
    fig = Figure(figsize=A4, facecolor=SURFACE)
    fig.text(LEFT, 0.955, title, fontsize=17, fontweight="bold", color=INK, va="top")
    y = 0.922
    for line in subtitles:
        fig.text(LEFT, y, line, fontsize=8.5, color=INK_SECONDARY, va="top")
        y -= 0.0165
    return fig, y - 0.012


def _footer(fig: Figure, text: str, page: int) -> None:
    fig.text(LEFT, 0.032, text, fontsize=7, color=INK_SECONDARY, va="bottom")
    fig.text(RIGHT, 0.032, str(page), fontsize=7, color=INK_SECONDARY, va="bottom", ha="right")


def _heading(fig: Figure, y: float, text: str, note: str = "") -> float:
    fig.text(LEFT, y, text, fontsize=11.5, fontweight="bold", color=INK, va="top")
    if note:
        fig.text(RIGHT, y - 0.002, note, fontsize=8, color=INK_SECONDARY, va="top", ha="right")
    return y - 0.026


def _paragraph(fig: Figure, y: float, lines: Sequence[str], *, bullet: bool = False,
               size: float = 9.5, color: str = INK) -> float:
    indent = text_width("· ", size) if bullet else 0.0
    max_width = WIDTH * A4[0] * 72 - indent - 4
    for line in lines:
        for index, part in enumerate(wrap_text(line, max_width, size)):
            if bullet and index == 0:
                fig.text(LEFT, y, "·", fontsize=size, color=color, va="top")
            fig.text(LEFT + indent / (A4[0] * 72), y, part, fontsize=size, color=color, va="top")
            y -= 0.0185
        y -= 0.004
    return y - 0.006


def _tiles(fig: Figure, y: float, tiles: Sequence[tuple[str, str, str]]) -> float:
    """요약 수치 줄. 각 항목은 (이름, 값, 보조 설명)."""
    step = WIDTH / max(len(tiles), 1)
    for index, (label, value, note) in enumerate(tiles):
        x = LEFT + step * index
        fig.text(x, y, label, fontsize=8.5, color=INK_SECONDARY, va="top")
        fig.text(x, y - 0.019, value, fontsize=19, fontweight="bold", color=INK, va="top")
        if note:
            fig.text(x, y - 0.052, note, fontsize=8, color=INK_SECONDARY, va="top")
    fig.add_artist(_hline(y - 0.073))
    return y - 0.095


def _hline(y: float):
    from matplotlib.lines import Line2D
    return Line2D([LEFT, RIGHT], [y, y], color=GRID, linewidth=0.8)


def _style_axes(ax, *, grid_axis: str = "x") -> None:
    ax.set_facecolor(SURFACE)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    keep = "left" if grid_axis == "x" else "bottom"
    drop = "bottom" if grid_axis == "x" else "left"
    ax.spines[drop].set_visible(False)
    ax.spines[keep].set_color(BASELINE)
    ax.spines[keep].set_linewidth(0.8)
    ax.grid(True, axis=grid_axis, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(axis="both", length=0, labelsize=8.5, colors=INK_SECONDARY)


def _ranked_bars(fig: Figure, top: float, labels: Sequence[str], values: Sequence[int],
                 *, row_height: float = 0.021, label_width: float = 0.17) -> float:
    """가로 막대(큰 값부터). 한 가지 색, 값은 막대 끝에 적는다. 반환값은 차트 아래 y."""
    count = max(len(labels), 1)
    height = row_height * count + 0.02
    ax = fig.add_axes([LEFT + label_width, top - height, WIDTH - label_width - 0.02, height])
    positions = list(range(len(labels)))
    ax.barh(positions, values, height=0.56, color=SERIES[0], zorder=3)
    ax.set_yticks(positions)
    ax.set_yticklabels(labels)
    ax.invert_yaxis()
    _style_axes(ax, grid_axis="x")
    ax.tick_params(axis="y", labelsize=9, colors=INK)
    ax.xaxis.set_major_locator(MaxNLocator(integer=True, nbins=6))
    peak = max(values) if values else 0
    ax.set_xlim(0, (peak or 1) * 1.12)
    ax.set_ylim(len(labels) - 0.5, -0.5)
    for position, value in zip(positions, values):
        ax.text(value + (peak or 1) * 0.012, position, f"{value:,}", va="center", ha="left",
                fontsize=8.5, color=INK)
    return top - height - 0.03


def _table(fig: Figure, top: float, columns: Sequence[str], rows: Sequence[Sequence[Any]],
           *, widths: Sequence[float] | None = None, align: Sequence[str] | None = None,
           row_height: float = 0.0195, left: float = LEFT, width: float = WIDTH,
           fills: Mapping[tuple[int, int], tuple[str, str]] | None = None, size: float = 8.5) -> float:
    """표. fills 는 (행, 열) → (배경색, 글자색). 반환값은 표 아래 y."""
    if not rows:
        fig.text(left, top, "해당 데이터 없음", fontsize=9, color=INK_SECONDARY, va="top")
        return top - 0.03
    height = row_height * (len(rows) + 1)
    ax = fig.add_axes([left, top - height, width, height])
    ax.axis("off")
    widths = list(widths or [1 / len(columns)] * len(columns))
    align = list(align or ["left"] + ["right"] * (len(columns) - 1))
    table = ax.table(cellText=[[str(cell) for cell in row] for row in rows], colLabels=list(columns),
                     colWidths=widths, bbox=[0, 0, 1, 1], cellLoc="left")
    table.auto_set_font_size(False)
    table.set_fontsize(size)
    for (row, col), cell in table.get_celld().items():
        cell.set_edgecolor(GRID)
        cell.set_linewidth(0.6)
        cell.PAD = 0.035
        cell.get_text().set_ha(align[col])
        cell._loc = align[col]  # matplotlib 은 셀 정렬을 _loc 로 계산한다
        if row == 0:
            cell.set_facecolor(HEADER_FILL)
            cell.get_text().set_color(INK)
            cell.get_text().set_fontweight("bold")
        else:
            fill, ink = (fills or {}).get((row - 1, col), (SURFACE, INK))
            cell.set_facecolor(fill)
            cell.get_text().set_color(ink)
    return top - height - 0.028


def _save(pdf_path: str | os.PathLike, figures: Sequence[Figure], title: str) -> None:
    metadata = {"Title": title, "Creator": "data-pjt batch (Airflow + Spark)", "CreationDate": None}
    with PdfPages(str(pdf_path), metadata=metadata) as pdf:
        for fig in figures:
            fig.savefig(pdf, format="pdf")


def _yes(flag: Any) -> str:
    if flag is None:
        return "확인 불가"
    return "일치" if flag else "불일치"


# --------------------------------------------------------------------------- 일간 리포트
def render_daily_pdf(metrics: Mapping[str, Any], pdf_path: str | os.PathLike) -> None:
    setup_font()
    target = metrics["target_date"]
    window, info, body = metrics["window"], metrics["input"], metrics["metrics"]
    checks = metrics["checks"]
    title = f"일간 뉴스 리포트 · {target}"
    subtitles = [
        f"처리 기간 [{window['start']}, {window['end']})  ·  시작 포함, 종료 제외  ·  시간대 {metrics['timezone']}",
        f"입력 {info['table']} ({window['time_column']} 기준)  ·  상태 {metrics['status']}",
    ]
    footer = f"daily_news_report v{metrics['schema_version']}  ·  metrics_hash {metrics['metrics_hash'][:16]}"
    active = [item for item in body["category_counts"] if item["article_count"] > 0]
    summary = body["keyword_summary"]

    figures: list[Figure] = []
    fig, y = _new_page(title, subtitles)
    y = _tiles(fig, y, [
        ("입력 기사 수", f"{info['article_count']:,}", f"조회 행 {info['row_count']:,} · 중복 제외 {info['duplicates_dropped']:,}"),
        ("기사가 있는 분야", f"{len(active)}", f"전체 분야 {len(body['category_counts'])}개 중"),
        ("반복 키워드", f"{summary['repeated_keywords']:,}", f"{summary['min_repeat']}건 이상 · 전체 {summary['distinct_keywords']:,}개"),
        (f"{info.get('default_category', bc.DEFAULT_CATEGORY)} 기사", f"{info['uncategorized_count']:,}", f"키워드 없음 {info['no_keywords_count']:,}건"),
    ])
    y = _heading(fig, y, "요약")
    y = _paragraph(fig, y, bc.describe_daily(metrics), bullet=True)

    if metrics["status"] == bc.STATUS_EMPTY:
        y = _heading(fig, y, "빈 입력 처리")
        y = _paragraph(fig, y, [
            "처리 기간에 해당하는 행이 0건이어서 차트와 표를 만들지 않았습니다.",
            "빈 입력 정책: 실패로 처리하지 않고 status=EMPTY 인 결과를 남깁니다 (REPORT_FAIL_ON_EMPTY=true 이면 실패 처리).",
        ], bullet=True)
    else:
        y = _heading(fig, y, "분야별 기사 수", "단위: 건")
        y = _ranked_bars(fig, y, [item["category"] for item in body["category_counts"]],
                         [item["article_count"] for item in body["category_counts"]])
    y = _heading(fig, y, "입력과 집계의 대조")
    lines = [
        f"분야별 합계 {checks['category_sum']:,}건 / 입력 기사 수 {info['article_count']:,}건 → {_yes(checks['category_sum_equals_input'])}",
        f"수집원별 합계 {checks['source_sum']:,}건 / 입력 기사 수 {info['article_count']:,}건 → {_yes(checks['source_sum_equals_input'])}",
    ]
    precheck = metrics.get("precheck")
    if precheck:
        lines.append(f"Airflow 사전 조회 {precheck['row_count']:,}행 / Spark 조회 {info['row_count']:,}행 → {_yes(precheck['matches'])}")
    _paragraph(fig, y, lines, bullet=True)
    _footer(fig, footer, 1)
    figures.append(fig)

    if metrics["status"] != bc.STATUS_EMPTY:
        fig, y = _new_page(title, subtitles)
        y = _heading(fig, y, f"반복 키워드 상위 {len(body['keyword_counts'])}개",
                     f"키워드가 붙은 기사 수 · {summary['min_repeat']}건 이상")
        if body["keyword_counts"]:
            y = _ranked_bars(fig, y, [item["keyword"] for item in body["keyword_counts"]],
                             [item["article_count"] for item in body["keyword_counts"]], label_width=0.2)
        else:
            y = _paragraph(fig, y, [f"{summary['min_repeat']}건 이상의 기사에 반복된 키워드가 없습니다."])
        y = _paragraph(fig, y, [
            "키워드는 기사마다 한 번만 셉니다(같은 기사 안의 중복 제거). 영문은 소문자로, 공백은 한 칸으로 맞춘 뒤 집계합니다.",
            "전체 키워드 건수는 keyword_counts.csv 에 있습니다.",
        ], size=8.5, color=INK_SECONDARY)
        _footer(fig, footer, 2)
        figures.append(fig)

        fig, y = _new_page(title, subtitles)
        y = _heading(fig, y, "분야별 기사 수 (표)")
        y = _table(fig, y, ["분야", "기사 수", "비중"],
                   [(item["category"], f"{item['article_count']:,}", f"{item['share'] * 100:.1f}%")
                    for item in body["category_counts"]] + [("합계", f"{checks['category_sum']:,}", "100.0%")],
                   widths=[0.5, 0.25, 0.25])
        half = WIDTH / 2 - 0.02
        top = _heading(fig, y, "수집원별 · 가공 상태별 기사 수")
        left_bottom = _table(fig, top, ["수집원", "기사 수"],
                             [(item["source"], f"{item['article_count']:,}") for item in body["source_counts"]],
                             widths=[0.65, 0.35], left=LEFT, width=half)
        right_bottom = _table(fig, top, ["가공 상태", "기사 수"],
                              [(item["enrich_status"], f"{item['article_count']:,}")
                               for item in body["enrich_status_counts"]],
                              widths=[0.65, 0.35], left=LEFT + WIDTH / 2 + 0.02, width=half)
        y = min(left_bottom, right_bottom)
        y = _heading(fig, y, "입력 품질")
        _table(fig, y, ["항목", "값"], [
            ("조회한 행 수", f"{info['row_count']:,}"),
            ("집계한 기사 수 (url 기준 중복 제외)", f"{info['article_count']:,}"),
            (f"기본 분야({info.get('default_category', bc.DEFAULT_CATEGORY)})로 집계된 기사 수", f"{info['uncategorized_count']:,}"),
            ("키워드가 없는 기사 수", f"{info['no_keywords_count']:,}"),
            ("키워드 값을 해석하지 못한 기사 수", f"{info['keywords_unparseable_count']:,}"),
            ("가장 이른 / 늦은 시각", f"{info['first_event_time']} / {info['last_event_time']}"),
        ], widths=[0.55, 0.45])
        _footer(fig, footer, 3)
        figures.append(fig)

    _save(pdf_path, figures, title)


# --------------------------------------------------------------------------- 기간 비교 리포트
def _signed(value: float | int | None, digits: int = 0) -> str:
    if value is None:
        return "-"
    return f"{value:+,.{digits}f}"


def category_colors(order: Sequence[str], default_category: str) -> tuple[list[str], dict[str, str]]:
    """분야 → 색. 목록 순서대로 앞의 8개만 색을 주고 나머지와 기본 분야는 회색 한 묶음으로 접는다."""
    named = [name for name in order if name != default_category][:len(SERIES)]
    return named, {name: SERIES[index] for index, name in enumerate(named)}


def _trend_chart(fig: Figure, top: float, dates: Sequence[Mapping[str, Any]], base_date: str) -> float:
    """날짜별 기사 수 (선). 결과가 없는 날짜는 선을 잇지 않는다."""
    height = 0.17
    ax = fig.add_axes([LEFT + 0.03, top - height, WIDTH - 0.05, height])
    xs = list(range(len(dates)))
    values = [item["input_count"] if item["result"] != bc.STATUS_MISSING else None for item in dates]
    numeric = [float("nan") if value is None else value for value in values]
    ax.plot(xs, numeric, color=SERIES[0], linewidth=2, solid_capstyle="round", solid_joinstyle="round",
            marker="o", markersize=7, markerfacecolor=SERIES[0], markeredgecolor=SURFACE,
            markeredgewidth=1.6, zorder=3)
    _style_axes(ax, grid_axis="y")
    ax.set_xticks(xs)
    ax.set_xticklabels([item["date"][5:] for item in dates])
    ax.yaxis.set_major_locator(MaxNLocator(integer=True, nbins=5))
    present = [value for value in values if value is not None]
    peak = max(present) if present else 1
    ax.set_ylim(0, (peak or 1) * 1.22)
    ax.set_xlim(-0.5, len(xs) - 0.5)
    # 값은 기준일, 최댓값, 최솟값에만 적는다 (나머지는 대조표에 있음)
    marked: set[int] = set()
    if present:
        marked.add(max(range(len(values)), key=lambda i: -1 if values[i] is None else values[i]))
        marked.add(min(range(len(values)), key=lambda i: float("inf") if values[i] is None else values[i]))
    marked.update(i for i, item in enumerate(dates) if item["date"] == base_date and values[i] is not None)
    for index in sorted(marked):
        ax.annotate(f"{values[index]:,}", (index, values[index]), xytext=(0, 8), textcoords="offset points",
                    ha="center", fontsize=8.5, color=INK)
    for index, value in enumerate(values):
        if value is None:
            ax.text(index, (peak or 1) * 0.05, "결과 없음", ha="center", fontsize=7.5, color=INK_SECONDARY)
    return top - height - 0.04


def _stacked_chart(fig: Figure, top: float, comparison: Mapping[str, Any]) -> float:
    """날짜별 분야 구성 (누적 막대). 조각 사이는 흰 틈으로 구분하고 범례를 둔다."""
    default_category = comparison.get("default_category", bc.DEFAULT_CATEGORY)
    named, colors = category_colors(comparison["category_order"], default_category)
    dates = [item["date"] for item in comparison["dates"]]
    available = {item["date"] for item in comparison["dates"] if item["result"] != bc.STATUS_MISSING}
    counts: dict[tuple[str, str], int] = {}
    for row in comparison["category_by_date"]:
        key = row["category"] if row["category"] in colors else OTHER_LABEL
        counts[(row["date"], key)] = counts.get((row["date"], key), 0) + row["article_count"]
    layers = named + ([OTHER_LABEL] if any(key == OTHER_LABEL and value for (_, key), value in counts.items()) else [])

    height = 0.2
    ax = fig.add_axes([LEFT + 0.03, top - height, WIDTH - 0.26, height])
    xs = list(range(len(dates)))
    bottoms = [0] * len(dates)
    for layer in layers:
        values = [counts.get((day, layer), 0) for day in dates]
        ax.bar(xs, values, bottom=bottoms, width=0.5, color=colors.get(layer, NEUTRAL),
               edgecolor=SURFACE, linewidth=1.4, zorder=3)
        bottoms = [low + value for low, value in zip(bottoms, values)]
    _style_axes(ax, grid_axis="y")
    ax.set_xticks(xs)
    ax.set_xticklabels([day[5:] for day in dates])
    ax.yaxis.set_major_locator(MaxNLocator(integer=True, nbins=5))
    peak = max(bottoms) if bottoms else 1
    ax.set_ylim(0, (peak or 1) * 1.15)
    ax.set_xlim(-0.5, len(xs) - 0.5)
    for index, day in enumerate(dates):
        label = f"{bottoms[index]:,}" if day in available else "결과 없음"
        ax.text(index, bottoms[index] + (peak or 1) * 0.02, label, ha="center", va="bottom",
                fontsize=8 if day in available else 7.5, color=INK if day in available else INK_SECONDARY)
    handles = [Patch(facecolor=colors.get(layer, NEUTRAL), edgecolor="none", label=layer) for layer in layers]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(RIGHT - 0.2, top - 0.004), frameon=False,
               fontsize=8.5, labelcolor=INK, handlelength=1.0, handleheight=1.0, borderaxespad=0)
    return top - height - 0.04


def _change_chart(fig: Figure, top: float, changes: Sequence[Mapping[str, Any]]) -> float:
    """기준일과 전일의 분야별 기사 수 차이 (0 을 기준선으로 한 가로 막대)."""
    rows = [item for item in changes if item.get("delta") is not None]
    if not rows:
        return _paragraph(fig, top, ["전일 결과가 없어 분야별 차이를 계산하지 못했습니다."])
    height = 0.021 * len(rows) + 0.02
    label_width = 0.17
    ax = fig.add_axes([LEFT + label_width, top - height, WIDTH - label_width - 0.02, height])
    positions = list(range(len(rows)))
    deltas = [item["delta"] for item in rows]
    ax.barh(positions, deltas, height=0.56, zorder=3,
            color=[INCREASE if value >= 0 else DECREASE for value in deltas])
    ax.axvline(0, color=BASELINE, linewidth=0.8, zorder=2)
    ax.set_yticks(positions)
    ax.set_yticklabels([item["category"] for item in rows])
    _style_axes(ax, grid_axis="x")
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", labelsize=9, colors=INK)
    ax.xaxis.set_major_locator(MaxNLocator(integer=True, nbins=6))
    reach = max(max(abs(value) for value in deltas), 1)
    ax.set_xlim(-reach * 1.25, reach * 1.25)
    ax.set_ylim(len(rows) - 0.5, -0.5)
    for position, value in zip(positions, deltas):
        offset = reach * 0.03 * (1 if value >= 0 else -1)
        ax.text(value + offset, position, f"{value:+,}" if value else "0", va="center",
                ha="left" if value >= 0 else "right", fontsize=8.5, color=INK)
    handles = [Patch(facecolor=INCREASE, edgecolor="none", label="전일보다 증가"),
               Patch(facecolor=DECREASE, edgecolor="none", label="전일보다 감소")]
    fig.legend(handles=handles, loc="upper right", bbox_to_anchor=(RIGHT, top + 0.026), frameon=False,
               fontsize=8, labelcolor=INK_SECONDARY, ncols=2, handlelength=1.0, handleheight=1.0,
               borderaxespad=0, columnspacing=1.2)
    return top - height - 0.04


def _heat_fill(value: int, peak: int) -> tuple[str, str]:
    if value <= 0 or peak <= 0:
        return SURFACE, INK_SECONDARY
    step = min(int(value / peak * len(HEAT_STEPS)), len(HEAT_STEPS) - 1)
    return HEAT_STEPS[step], (SURFACE if step >= 3 else INK)


def render_comparison_pdf(comparison: Mapping[str, Any], commentary: Mapping[str, Any],
                          pdf_path: str | os.PathLike) -> None:
    setup_font()
    base = comparison["base_date"]
    period, basis, totals = comparison["period"], comparison["basis"], comparison["totals"]
    title = f"기간 비교 리포트 · 기준일 {base}"
    subtitles = [
        f"비교 기간 {period['start_date']} ~ {period['end_date']} ({period['days']}일)  ·  시간대 {comparison['timezone']}  ·  상태 {comparison['status']}",
        f"비교 기준: 전일 = {basis['previous_day']}  ·  직전 평균 = {basis['average_over']}",
    ]
    footer = (f"news_period_comparison v{comparison['schema_version']}  ·  "
              f"metrics_hash {comparison['metrics_hash'][:16]}")
    dates = comparison["dates"]
    available = [item for item in dates if item["result"] != bc.STATUS_MISSING]

    figures: list[Figure] = []
    fig, y = _new_page(title, subtitles)
    pct = totals.get("delta_pct")
    y = _tiles(fig, y, [
        ("기준일 기사 수", "-" if totals.get("base") is None else f"{totals['base']:,}", base),
        ("전일 대비", _signed(totals.get("delta")), "-" if pct is None else f"{pct:+.1f}% · 전일 {totals['previous_day']:,}건"),
        ("직전 평균 대비", _signed(totals.get("delta_vs_avg"), 1),
         "-" if totals.get("prev_avg") is None else f"직전 평균 {totals['prev_avg']:,.1f}건 ({totals['prev_days']}일)"),
        ("결과가 있는 날짜", f"{len(available)}/{len(dates)}", "결과 없음은 평균에서 제외"),
    ])
    y = _heading(fig, y, "해설", "수치는 아래 표와 같은 집계값")
    y = _paragraph(fig, y, commentary.get("rule_based") or [], bullet=True)
    if commentary.get("ai_text"):
        y = _heading(fig, y, "AI 해설", f"생성형 AI · {commentary.get('source', '')} · 위 수치를 바탕으로 작성")
        y = _paragraph(fig, y, [commentary["ai_text"]])
    else:
        y = _paragraph(fig, y, [f"AI 해설 없음: {commentary.get('note', '사용하지 않음')}"], size=8.5,
                       color=INK_SECONDARY)
    y = _heading(fig, y, "날짜별 입력·집계 대조", "리포트 기사 수 = 반영된 일간 결과, DB 조회 = 지금 다시 센 값")
    rows = []
    for item in dates:
        missing = item["result"] == bc.STATUS_MISSING
        if missing:
            verdict = "일간 결과 필요" if (item.get("db_count") or 0) > 0 else "-"
        else:
            verdict = _yes(item.get("matches_db"))
        rows.append((item["date"], item["result"],
                     "-" if missing else f"{item['input_count']:,}",
                     "-" if item.get("db_count") is None else f"{item['db_count']:,}",
                     verdict,
                     (item.get("metrics_hash") or "-")[:12]))
    _table(fig, y, ["날짜", "일간 결과", "리포트 기사 수", "DB 조회 건수", "대조", "metrics_hash"], rows,
           widths=[0.17, 0.14, 0.18, 0.18, 0.13, 0.2],
           align=["left", "left", "right", "right", "left", "left"])
    _footer(fig, footer, 1)
    figures.append(fig)

    if available:
        fig, y = _new_page(title, subtitles)
        y = _heading(fig, y, "날짜별 기사 수", "단위: 건")
        y = _trend_chart(fig, y, dates, base)
        y = _heading(fig, y, "날짜별 분야 구성", "단위: 건 · 막대 위 숫자는 그날 합계")
        y = _stacked_chart(fig, y, comparison)
        y = _heading(fig, y, "분야별 변화: 기준일 - 전일 (건)")
        _change_chart(fig, y, comparison["category_change"])
        _footer(fig, footer, 2)
        figures.append(fig)

        fig, y = _new_page(title, subtitles)
        y = _heading(fig, y, "분야별 변화 (표)", "직전 평균 = 기준일 이전의 결과가 있는 날짜 평균")
        y = _table(fig, y, ["분야", "기준일", "전일", "차이", "직전 평균", "평균 대비", "비중 변화(%p)"],
                   [(item["category"], f"{item['base_count']:,}",
                     "-" if item.get("prev_count") is None else f"{item['prev_count']:,}",
                     _signed(item.get("delta")),
                     "-" if item.get("prev_avg") is None else f"{item['prev_avg']:,.1f}",
                     _signed(item.get("delta_vs_avg"), 1),
                     _signed(item.get("share_delta_pp"), 1))
                    for item in comparison["category_change"]],
                   widths=[0.22, 0.12, 0.12, 0.12, 0.14, 0.14, 0.14])
        trend = comparison["keyword_trend"]
        y = _heading(fig, y, f"키워드 추이 (기준일 상위 {len(trend)}개)", "키워드가 붙은 기사 수 · 진할수록 많음")
        day_keys = [item["date"] for item in available]
        if trend:
            peak = max((count for item in trend for count in item["counts"].values()), default=0)
            fills = {}
            body_rows = []
            for row_index, item in enumerate(trend):
                cells = [item["keyword"]]
                for col_index, day in enumerate(day_keys, start=1):
                    value = item["counts"].get(day, 0)
                    cells.append(f"{value:,}")
                    fills[(row_index, col_index)] = _heat_fill(value, peak)
                body_rows.append(cells)
            first = 0.26
            rest = (1 - first) / max(len(day_keys), 1)
            y = _table(fig, y, ["키워드"] + [day[5:] for day in day_keys], body_rows,
                       widths=[first] + [rest] * len(day_keys), fills=fills,
                       align=["left"] + ["center"] * len(day_keys))
        else:
            y = _paragraph(fig, y, ["기준일에 반복 키워드가 없어 추이를 만들지 않았습니다."])
        rising = comparison["rising_keywords"]
        fresh = comparison["new_keywords"]
        y = _heading(fig, y, "늘어난 키워드 · 새로 나온 키워드")
        lines = []
        if rising:
            lines.append("직전 평균보다 많이 늘어난 키워드: " + ", ".join(
                f"{item['keyword']}({item['base_count']}건, 평균 {item['prev_avg']:.1f} → {item['delta']:+.1f})"
                for item in rising))
        if fresh:
            lines.append("비교 기간의 이전 날짜에 없던 키워드: " + ", ".join(
                f"{item['keyword']}({item['base_count']}건)" for item in fresh))
        _paragraph(fig, y, lines or ["해당 키워드가 없습니다."], bullet=True, size=9)
        _footer(fig, footer, 3)
        figures.append(fig)

    _save(pdf_path, figures, title)
