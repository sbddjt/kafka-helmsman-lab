# Kafka Helmsman 학습 로드맵

**Status:** 초기 정적 조사 완료 / upstream 로컬 clone·실행·실험은 아직 미완료. **Base SHA:** `3bd903f2d3e5fb5ea24959e3fd4afcab8a31bf6a`.

## Stage 0 — 저장소 지도를 그리기 (첫 학습)
**문제:** Kafka는 데이터 송수신 API를 제공하지만 클러스터 구성·운영 안전장치·관측 도구 전체를 자동화해 주지는 않는다.

1. `upstream/kafka-helmsman/README.md` — 공식 문제 정의와 언어
2. `dependencies.yaml`, `.bazelversion`, `WORKSPACE` — 의존성·빌드
3. `kafka_consumer_freshness_tracker/README.md` — freshness 정의
4. `kafka_topic_enforcer/README.md`, `kafka_quota_enforcer/README.md` — 선언적 설정 관리
5. `kafka_roller/README.md` — 재시작과 구형 운영 전제
6. 각 모듈의 `BUILD`/`setup.py` — 실제 의존성 확인

**산출물:** 운영 문제 지도, 모듈 의존성 다이어그램, Kafka 자체 기능 vs Helmsman 추가 기능 표.
**이해도 질문:** 브로커 메트릭, consumer lag, freshness가 각각 무엇을 놓칠 수 있는가?

## Stage 1 — Consumer Freshness Tracker (읽기 중심)
**문제:** 레코드 수 기준 Lag만으로 실제 데이터의 시간 지연을 나타내기 어렵다.
**개념:** LEO, committed offset, record timestamp, CreateTime/LogAppendTime, retention, KafkaConsumer assign/seek/poll, Burrow.
**읽기 순서:**
1. `kafka_consumer_freshness_tracker/README.md`
2. `src/main/java/com/tesla/data/consumer/freshness/ConsumerFreshness.java` — 설정/실행 관리
3. 같은 폴더 `Burrow.java` — 외부 consumer 상태 조회
4. `FreshnessTracker.java` — 개별 파티션 계산과 오류 처리
5. `FreshnessMetrics.java` — 지표 노출
6. `src/test/java/com/tesla/data/consumer/freshness/FreshnessTrackerTest.java`, `ConsumerFreshnessTest.java` — 경계 조건

**실험 계획 (미실행):** 단일 브로커 KRaft, timestamp가 다른 레코드, consumer 중단·느린 처리, retention으로 사라진 레코드. 먼저 Python으로 lag와 시간 기준 freshness의 정의를 설계한 후 구현.
**주의:** 원본은 Burrow를 요구한다. Burrow 없이 실행할 수 있는 자체 관측 실험과 원본 재현 실험을 구분.
**질문:** consumer lag=100이라도 1초 지연일 수 있고 1시간 지연일 수도 있는 이유는?

## Stage 2 — Topic Enforcer
**문제:** 토픽 설정 수작업과 configuration drift.
**개념:** AdminClient, 토픽 구성/변경 가능성, partition 증가, replication, retention, idempotence of reconciliation, drift.
**읽기:** `kafka_topic_enforcer/README.md` → `.../Main.java` → `.../ConfiguredTopic.java` → `.../TopicEnforcer.java` → `.../TopicServiceImpl.java` → `.../ConfigDrift.java` → `.../RetentionMetrics.java` → `.../TopicEnforcerTest.java`; 공통 모듈 `kafka_enforcer_common/.../Enforcer.java` 선행.
**실험:** YAML 목표 설정과 실제 클러스터 불일치; dry run vs 반영; 예상치 못한 삭제는 차단. 최신 retention metric의 의미 확인.
**질문:** reconcile 작업의 반복 실행이 안전하려면 어떤 성질이 필요한가?

## Stage 3 — Quota Enforcer (Roller보다 먼저)
**문제:** 일부 클라이언트가 브로커 자원을 독점할 수 있다.
**개념:** producer/consumer byte rate, request percentage, client-id/principal, throttle.
**읽기:** `kafka_quota_enforcer/README.md` → `.../Main.java` → `.../ConfiguredQuota.java` → `.../AdminClientQuotaService.java` → `.../QuotaEnforcer.java` → `.../AdminClientQuotaServiceTest.java` + 공통 `Enforcer.java`.
**실험:** 별도 producer 부하와 quota에 따른 throttle 지표를 측정.
**질문:** 쿼터 설정을 낮추면 반드시 메시지가 유실되는가?

## Stage 4 — Kafka Roller
**문제:** 브로커 순차 재시작 중 가용성·복제 상태 유지.
**개념:** ISR, URP, offline partitions, leader imbalance, controller, rolling restart, ZK vs KRaft metadata.
**읽기:** `kafka_roller/README.md` → `setup.py` → `kafka_roller/cli.py` → `kafka_roller/tasks.py` → `kafka_roller/cluster_utils.py` → `kafka_roller/zookeeper.py` → `tests/test_cluster_utils.py`.
**실험:** 원본은 Kafka ZK + SSH/서비스 매니저 전제. 현대 KRaft 실험은 별도 Python 오케스트레이터 설계 후 3브로커 격리 환경에서 수행하며 원본 Roller를 그대로 실행하지 않는다.
**질문:** ISR이 줄어들 때 다음 브로커 재시작을 계속하면 왜 위험할 수 있는가?

## Stage 5 — ACL Enforcer
**문제:** Kafka 권한 정책의 반복 가능한 적용.
**읽기:** `kafka_acl_enforcer/src/main/java/com/tesla/data/acl/Main.java`, `AclEnforcer.java`, `AclService.java`, `AclEnforceCommand.java`, `src/test/java/com/tesla/data/acl/AclEnforcerTest.java` + 공통 모듈.
**실험:** SASL/TLS 여부 및 Admin API 권한 차이 조사 후 격리 클러스터에서 적용.
**질문:** 토픽 생성 권한과 메시지 읽기 권한을 왜 분리하는가?

## Stage 6 — Certificates
**문제:** Kafka 클라이언트 키 저장소/신뢰 사슬 관리.
**읽기:** `kafka_certificates/README.md` → `.../keystore/KeystoreConfig.java` → `KafkaClientKeystores.java` → `PasswordGenerator.java` → `KafkaClientKeystoresTest.java`.
**실험:** 교육용 자체 서명 인증서만 사용. 키/암호/실제 인증서는 Git에 커밋하지 않는다.
**질문:** truststore와 keystore의 역할은 무엇이 다른가?

## Stage 7 — 공통 코드 심화
`kafka_enforcer_common/src/main/java/com/tesla/data/enforcer/`의 `BaseCommand.java`, `EnforceCommand.java`, `Enforcer.java`, `ClusterEntities.java` 및 테스트를 비교한다. 실제 `BUILD`의 직접 의존성으로 Topic·Quota·ACL 모듈에서 선행 학습 필요.

## Stage 8 — 통합 운영 시나리오 (후속 단계)
단일 브로커 → 3브로커 KRaft 환경에서 freshness, topic drift, quota throttle, broker restart gate, ACL/TLS 관측을 하나의 운영 시나리오로 결합. Prometheus/Grafana에 실제 관측 지표 표시. Connected Car Telemetry의 acks/ISR/재시도·offset 관리와 차이를 기록.

## 공통 7단계 학습 방식
1. 운영 문제 정의
2. Kafka 선행 개념과 공식 문서
3. 파일·함수·호출 흐름·테스트 실제 검증
4. 격리된 실행 환경 준비
5. 정상·장애 실험과 재현성 기록
6. 힌트를 통한 Python 직접 재구현
7. 실험 기록·리뷰·Velog 소재·기존 프로젝트 적용점 정리

매 단계마다 실제 확인한 사실과 설계에 관한 추론을 표시한다. 사용자 코드 작성 전에 먼저 구현 방향과 테스트 조건을 질문한다.
