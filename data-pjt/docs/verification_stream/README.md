# 7회차 검증 증빙

이 폴더에는 두 종류의 기록이 있습니다. 서로 다른 환경에서 만든 것이므로 섞어 읽지 마세요.

| 위치 | 만든 곳 | 내용 |
|---|---|---|
| `authoring/` | 코드를 작성한 환경 | 단위·통합 테스트, PyFlink 로컬 미니 클러스터 실행(파일 입력), SQL 조회, compose 문법 확인. **Docker 컨테이너·Kafka 브로커·실제 GMS는 포함되지 않음** |
| 이 폴더 바로 아래의 `00_report.md`, `00_status.json`, `01_…`~`08_…` | 사용자 PC | `python scripts/verify_stream.py` 가 컨테이너를 띄워 Kafka → Flink → PostgreSQL 흐름을 실제로 실행한 결과 |

아직 `00_status.json` 이 없다면 통합 검증을 실행하지 않은 상태입니다.

```bash
cd data-pjt
python scripts/verify_stream.py
```

실행이 끝나면 `00_status.json` 의 `result` 가 `PASS` 인지 확인하고, 생성된 파일을 함께 커밋합니다. `FAIL` 이면 `00_report.md` 의 판정표에서 실패한 항목과 근거를 확인합니다.
