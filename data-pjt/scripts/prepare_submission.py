"""필수 제출 증빙을 실제 명령 실행 및 SQL 조회 결과에서 생성합니다.

실패 시 PASS 결과를 만들지 않습니다. docker/네트워크가 없는 환경에서도 단위 테스트는 동작합니다.
실행: python scripts/prepare_submission.py [--unit-only]
"""
from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
EVIDENCE = ROOT / 'docs' / 'verification'
PYTHON = sys.executable


def run(args: list[str], label: str, *, timeout: int = 300) -> tuple[bool, str]:
    try:
        result = subprocess.run(args, cwd=ROOT, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, encoding='utf-8', errors='replace',
                                timeout=timeout, check=False)
        return result.returncode == 0, f'$ {" ".join(args)}\nexit={result.returncode}\n{result.stdout}'
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, f'$ {" ".join(args)}\nERROR [{label}] {type(exc).__name__}: {exc}\n'


def save(name: str, content: str) -> None:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    (EVIDENCE / name).write_text(content.rstrip() + '\n', encoding='utf-8')


def create_env_if_missing() -> str:
    env = ROOT / '.env'
    if env.exists():
        return '기존 .env 사용(내용 변경 없음)'
    template = (ROOT / '.env.example').read_text(encoding='utf-8')
    password = secrets.token_urlsafe(27)
    env.write_text(template.replace('change-this-local-password', password), encoding='utf-8')
    return '새 .env 생성(무작위 DB 비밀번호 사용, Git 제외)'


def wait_db() -> tuple[bool, str]:
    from producer.config import load_env_file
    load_env_file()
    from producer.repository import get_connection
    for i in range(25):
        try:
            connection = get_connection()
            connection.close()
            return True, f'PostgreSQL에 연결 성공 (시도 {i+1}/25)'
        except Exception as exc:
            detail = f'{type(exc).__name__}: {exc}'
            time.sleep(2)
    return False, f'PostgreSQL에 연결할 수 없습니다. 마지막 오류: {detail}'


def sql_evidence() -> dict:
    from producer.repository import get_connection
    from producer.verify import QUERIES
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            result = {}
            for key, query in QUERIES.items():
                cursor.execute(query)
                rows = cursor.fetchall()
                result[key] = rows[0][0] if key in {
                    'article_count', 'duplicate_url_groups', 'missing_required_rows',
                    'run_count', 'multi_source_articles',
                } else rows
            return result
    finally:
        conn.close()


def latest_run_id() -> int:
    from producer.repository import get_connection
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT COALESCE(MAX(id), 0) FROM collection_run')
            return int(cur.fetchone()[0])
    finally:
        conn.close()


def new_runs(after_id: int) -> list[dict]:
    from producer.repository import get_connection
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute('''SELECT source, status, fetched_count, inserted_count, updated_count,
                                  unchanged_count, skipped_count, failed_count, error_message
                             FROM collection_run WHERE id > %s ORDER BY id''', (after_id,))
            keys = ['source', 'status', 'fetched', 'inserted', 'updated',
                    'unchanged', 'skipped', 'failed', 'error_message']
            return [dict(zip(keys, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def clean_cell(value) -> str:
    return str(value if value is not None else '').replace('|', '\\|').replace('\n', ' ')[:125]


def report_markdown(status: str, started: str, steps: dict, result: dict | None,
                    rows: list[dict], source_status: dict, env_note: str) -> str:
    out = [
        '# 1회차 뉴스 수집·PostgreSQL 실제 실행 검증 보고서',
        '',
        f'- 실행 시작(UTC): {started}',
        f'- 보고서 작성(UTC): {datetime.now(timezone.utc).isoformat()}',
        f'- **종합 판정: {status}**',
        f'- 설정: {env_note}',
        '- 본 문서는 실행 프로그램이 실제 실행과 SQL 조회값을 근거로 생성함. 미실행은 성공으로 표시하지 않음.',
        '', '## 단계별 실행', '', '| 단계 | 결과 |', '|---|---|',
    ]
    out += [f'| {clean_cell(key)} | {clean_cell(value)} |' for key, value in steps.items()]
    out += ['', '## 이번 실행에서 수집된 RSS 회차별 결과', '']
    if rows:
        out += ['| 수집원 | 상태 | 읽은 수 | 신규 | 변경 | 중복확인 | 건너뜀 | 저장 실패 | 오류 |',
                '|---|---|---:|---:|---:|---:|---:|---:|---|']
        for r in rows:
            out.append('| ' + ' | '.join(clean_cell(r[k]) for k in [
                'source', 'status', 'fetched', 'inserted', 'updated', 'unchanged',
                'skipped', 'failed', 'error_message']) + ' |')
    else:
        out.append('실RSS 수집 회차 없음(미실행 또는 DB 연결 실패).')
    out += ['', '## SQL 저장 결과 (실제 PostgreSQL)', '']
    if result:
        for key in ['article_count', 'duplicate_url_groups', 'missing_required_rows',
                    'run_count', 'multi_source_articles']:
            out.append(f'- {key}: **{result[key]}**')
        out += ['', '### 수집원별 기사 수', '']
        out += ['| 수집원 | 기사 수 |', '|---|---:|']
        for name, count in result['source_counts']:
            out.append(f'| {clean_cell(name)} | {count} |')
        out += ['', '### 저장 기사 예시 (SQL SELECT)', '']
        out += ['| 출처 | 제목 | URL |', '|---|---|---|']
        for item in result['latest_articles']:
            out.append(f'| {clean_cell(item[1])} | {clean_cell(item[2])} | {clean_cell(item[3])} |')
        out += ['', '### 조회 SQL', '', '```sql',
                'SELECT COUNT(*) FROM news_article;',
                'SELECT COUNT(*) FROM (SELECT url FROM news_article GROUP BY url HAVING COUNT(*) > 1) AS duplicates;',
                "SELECT COUNT(*) FROM news_article WHERE TRIM(title) = '' OR TRIM(content) = '' OR TRIM(url) = '' OR TRIM(source) = '' OR collected_at IS NULL;",
                'SELECT id, source, title, url, published_at, collected_at FROM news_article ORDER BY last_seen_at DESC LIMIT 5;',
                'SELECT source, status, fetched_count, inserted_count, updated_count, unchanged_count, skipped_count, failed_count, error_message FROM collection_run ORDER BY id DESC LIMIT 10;',
                '```', '']
    else:
        out += ['**실제 PostgreSQL 조회 미완료. SQL 값은 작성하지 않았습니다.**', '']
    out += ['## 판정 기준', '']
    out += [f'- {clean_cell(k)}: {clean_cell(v)}' for k, v in source_status.items()]
    out += ['', '단위 테스트만 성공했거나 샘플 RSS로만 수집된 결과는 **실제 RSS 뉴스 수집 완료**를 의미하지 않습니다.',
            '문서가 PASS인지 확인하고 제출하세요.', '']
    return '\n'.join(out)


def main():
    parser = argparse.ArgumentParser(description='단위 테스트 또는 전체 실제 DB 검증과 증빙 파일 생성')
    parser.add_argument('--unit-only', action='store_true', help='DB 없이 자동 테스트 결과만 저장')
    args = parser.parse_args()
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc).isoformat()
    steps = {}
    unit_ok, output = run([PYTHON, '-m', 'unittest', 'discover', '-s', 'tests', '-v'],
                          '16개 단위 테스트', timeout=120)
    save('01_unit_tests.txt', output)
    steps['단위 테스트'] = 'PASS' if unit_ok else 'FAIL (01_unit_tests.txt 확인)'
    print(f'단위 테스트: {steps["단위 테스트"]}')
    if args.unit_only:
        save('OFFLINE_ONLY.txt',
             f'실행 시각(UTC): {started}\n단위 테스트: {steps["단위 테스트"]}\n'
             '실제 PostgreSQL/RSS 실행 여부: 미수행. 이것만으로 최종 검증 완료 아님.\n')
        return 0 if unit_ok else 1

    env_note, data, rows, status_map = '미설정', None, [], {}
    try:
        env_note = create_env_if_missing()
        from producer.config import load_env_file, load_feeds
        load_env_file()
        sources = load_feeds()
        source_names = [source.name for source in sources]
        if not shutil.which('docker'):
            steps['Docker 실행'] = 'FAIL (Docker Desktop/CLI 없음)'
            raise RuntimeError('Docker CLI를 찾을 수 없습니다. Docker Desktop을 설치하고 실행하세요.')
        # 의존성은 자동 설치하되 pip 실패 원인은 기록한다.
        installed, output = run([PYTHON, '-m', 'pip', 'install', '-r', 'requirements.txt'],
                                'Python 의존성 설치', timeout=300)
        save('02_install.txt', output)
        steps['Python 의존성'] = 'PASS' if installed else 'FAIL (02_install.txt 확인)'
        if not installed:
            raise RuntimeError('Python 패키지 설치 실패')
        # 7회차부터 PostgreSQL 컨테이너는 공용 외부 네트워크(de_net)를 쓴다. 없으면 만든다.
        network = os.getenv('DOCKER_NETWORK', 'de_net')
        network_exists, _ = run(['docker', 'network', 'inspect', network], 'Docker 네트워크 확인',
                                timeout=60)
        network_log = ''
        if not network_exists:
            _, network_log = run(['docker', 'network', 'create', network], 'Docker 네트워크 생성',
                                 timeout=60)
        started_db, output = run(['docker', 'compose', '-f', 'docker-compose-postgres.yml',
                                  'up', '-d', 'postgres'], 'PostgreSQL 컨테이너', timeout=240)
        save('03_docker.txt', network_log + output)
        steps['Docker 실행'] = 'PASS' if started_db else 'FAIL (03_docker.txt 확인)'
        if not started_db:
            raise RuntimeError('Docker Compose로 PostgreSQL 실행 실패')
        db_ready, message = wait_db()
        steps['PostgreSQL 연결'] = 'PASS' if db_ready else 'FAIL'
        save('04_db_connection.txt', message)
        if not db_ready:
            raise RuntimeError(message)
        before = latest_run_id() if db_ready else 0
        live_ok, output = run([PYTHON, '-m', 'producer.collector', '--interval', '2',
                               '--max-cycles', '2'], 'RSS 실제 반복 수집', timeout=220)
        save('05_live_collection.txt', output)
        rows = new_runs(before)
        source_ok = all(sum(
            1 for row in rows if row['source'] == name and row['status'] in {'success', 'partial'}
            and row['fetched'] > 0 and row['failed'] == 0) >= 2 for name in source_names)
        steps['RSS 실수집 2회'] = 'PASS' if source_ok else 'FAIL (수집원별 이력 확인)'
        status_map['2개 수집원/2회 수집'] = 'PASS' if source_ok else 'FAIL'
        if not live_ok:
            status_map['수집기 반환 코드'] = 'FAIL (05_live_collection.txt 참조)'
        integration_ok, output = run([PYTHON, '-m', 'producer.integration_check',
                                       '--output', 'docs/verification/06_db_integration.json'],
                                      '실제 DB 중복/변경 통합 테스트', timeout=40)
        save('06_db_integration_console.txt', output)
        steps['PostgreSQL 통합 검증'] = 'PASS' if integration_ok else 'FAIL (06_db_integration.json 확인)'
        verify_ok, output = run([PYTHON, '-m', 'producer.verify', '--strict',
                                  '--output', 'docs/verification/07_db_query.json'],
                                 '실제 SQL 조회', timeout=40)
        save('07_db_query_console.txt', output)
        steps['PostgreSQL SQL 조회'] = 'PASS' if verify_ok else 'FAIL (07_db_query_console.txt 확인)'
        data = sql_evidence()
        source_counts = {name: count for name, count in data['source_counts']}
        valid_values = (data['article_count'] > 0 and data['run_count'] >= 4
                        and data['duplicate_url_groups'] == 0 and data['missing_required_rows'] == 0)
        source_filled = all(source_counts.get(name, 0) > 0 for name in source_names)
        status_map['저장 기사 존재/SQL 무결성'] = 'PASS' if valid_values else 'FAIL'
        status_map['수집원별 기사 실제 저장'] = 'PASS' if source_filled else 'FAIL'
        passed = unit_ok and source_ok and integration_ok and verify_ok and valid_values and source_filled
        summary = 'PASS' if passed else 'FAIL'
    except Exception as exc:
        summary = 'FAIL / 미실행 단계 있음'
        steps['중단 사유'] = f'{type(exc).__name__}: {exc}'
        passed = False
    save('00_submission_report.md', report_markdown(summary, started, steps, data,
                                                    rows, status_map, env_note))
    save('00_status.json', json.dumps({
        'result': summary, 'started_at_utc': started, 'steps': steps,
        'source_checks': status_map, 'actual_postgresql_checked': data is not None,
        'live_collection_runs': len(rows),
    }, ensure_ascii=False, indent=2))
    print(f'최종 결과: {summary}\n보고서: {EVIDENCE / "00_submission_report.md"}')
    return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
