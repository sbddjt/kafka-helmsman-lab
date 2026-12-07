# Kafka-Helmsman-Lab

Tesla [Kafka Helmsman](https://github.com/teslamotors/kafka-helmsman)의 **Kafka 운영 자동화** 설계를 실제 코드와 실험으로 학습하는 독립 프로젝트.

## 학습 목표
- 도구가 해결하는 운영 문제 → Kafka 개념 → 공식 소스 분석 → 격리 실습 → Python 재구현 → 회고 순서로 학습한다.
- 실제 측정값과 가설을 구분하고, 학습 결과를 Connected Car Telemetry 프로젝트의 운영 안정성 개선과 연결한다.
- 원본 소스는 읽기 전용으로 취급한다. 기존 개발·운영 환경은 건드리지 않는다.

## 공식 원본 및 기준
| 항목 | 확인 내용 |
|---|---|
| Upstream | https://github.com/teslamotors/kafka-helmsman |
| Default branch | `master` |
| **분석 기준 커밋** | `3bd903f2d3e5fb5ea24959e3fd4afcab8a31bf6a` (2026-10-14) |
| License | **MIT** (`LICENSE.txt`, copyright 2019 Tesla, Inc.) |
| Root build | Bazel **6.5.0** (`.bazelversion`), Java **17** (README) |
| JVM dependencies | Kafka clients **2.8.1**, Scala **2.12.16** (`dependencies.yaml`) |
| Python | `kafka_roller/`, `tox`, Fabric **2.4.0**, confluent-kafka **0.11.5**, Kazoo **2.5.0**, Requests **2.32.4** (`setup.py`) |
| Project version | 전역 릴리스 버전 미확인. Git SHA를 재현 기준으로 사용 |

> 중요: 저장소의 최근 변경 이력은 최신 Kafka/KRaft 동작 보증이 아니다. 실제 빌드/통합 테스트는 아직 진행하지 않았다.

## 시작하기 (Windows PowerShell / Git 필요)
```powershell
cd Kafka-Helmsman-Lab
powershell -ExecutionPolicy Bypass -File .\setup-upstream.ps1
```
이 스크립트는 `upstream/kafka-helmsman`이 없을 때만 clone하고, 기준 커밋으로 체크아웃한다. 기존 원본 폴더가 있으면 자동 변경하지 않는다. `upstream/`은 자체 Git 기록에서 제외한다.

## 폴더
- `upstream/kafka-helmsman/`: 원본 clone (실행 전에는 비어 있음)
- `docs/architecture/`: 전체 구조/의존성
- `docs/concepts/`: Kafka 개념
- `docs/source-analysis/`: 소스 근거, 함수 호출 흐름
- `labs/01~06/`: 도구별 격리 실험과 직접 구현
- `infrastructure/`: 이후 Docker Compose, KRaft 등 실습 환경
- `experiments/`: 가설, 명령, 관측값, 결과
- `notes/`: 질문과 학습 메모

## 도구별 개요
| 도구 | 역할 | 주요 전제/연결 |
|---|---|---|
| Consumer Freshness Tracker | consumer의 시간 기준 지연/freshness를 Prometheus로 노출 | Java, Burrow HTTP API, KafkaConsumer |
| Topic Enforcer | YAML로 토픽 설정 선언·검사·조정, 설정 drift 관측 | Java, Kafka AdminClient, 공통 enforcer, 선택적 Strimzi |
| Kafka Roller | 브로커를 순차 재시작하며 클러스터/consumer 건강 상태 확인 | Python, SSH/Fabric, systemd/upstart, ZooKeeper, Kafka API |
| Quota Enforcer | client/principal 쿼터를 선언적으로 관리 | Java, Kafka AdminClient, 공통 enforcer |
| ACL Enforcer | Kafka ACL 선언/적용 | Java, Kafka AdminClient, 공통 enforcer (세부 실행 방식 검증 예정) |
| Certificates | Kafka 클라이언트용 keystore 등 인증서 관련 유틸리티 | Java, 보안 라이브러리; 클러스터 의존성 별도 조사 |

**학습 순서와 출발 파일:** [`ROADMAP.md`](ROADMAP.md) 참고.

## 호환성 주의
- 선언된 Kafka Java 클라이언트 버전은 **2.8.1**이며 최신 KRaft 클러스터 호환성은 미검증이다.
- `kafka_roller/kafka_roller/zookeeper.py`는 `KazooClient`를 직접 사용한다. **KRaft 전용 Kafka에 Roller를 그대로 붙일 수 있다고 가정하지 않는다.**
- Freshness Tracker는 Burrow의 데이터가 필요하므로 Kafka만 실행해도 동일 기능이 작동하지 않는다.
- Topic·Quota·ACL Enforcer는 Admin API 기반 접근을 조사하되, API/권한/버전별 기능 차이를 실측한다.
- 원본 도구 재현용 레거시 환경과 직접 재구현용 KRaft 환경을 분리하고, 원본 실행을 바로 시도하지 않는다.

## 실험 기록 원칙
모든 실험은 `가설 / 버전·설정 / 실행 명령 / 관측 지표 / 실제 관측값 / 결론 / 한계`를 기록한다. 수행하지 않은 실험을 성공했다고 표시하지 않는다.

## 참고
- [Kafka 공식 문서](https://kafka.apache.org/documentation/)
- [Kafka KRaft](https://kafka.apache.org/documentation/#kraft)
- [Helmsman 공식 README](https://github.com/teslamotors/kafka-helmsman/blob/3bd903f2d3e5fb5ea24959e3fd4afcab8a31bf6a/README.md)
