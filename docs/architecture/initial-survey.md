# 초기 정적 분석 — 2026-12-06

## 확인된 근거
- 원본 `README.md`: Kafka 배포 운영 자동화를 위한 여러 도구; Java와 Python.
- `dependencies.yaml`: Kafka Java client 및 Scala Kafka 의존성 2.8.1.
- `kafka_consumer_freshness_tracker/.../FreshnessTracker.java`: KafkaConsumer의 `assign`, `seek`, `poll`을 사용하여 레코드 timestamp를 읽고 freshness 계산; offset을 찾지 못할 경우 실패 메트릭 증가.
- `kafka_consumer_freshness_tracker/README.md`: Burrow API, Kafka, Prometheus 8081.
- `kafka_roller/kafka_roller/zookeeper.py`: Kazoo를 통한 read-only ZooKeeper 접근.
- `kafka_roller/README.md`: SSH + systemd/upstart 기반 순차 재시작; ZooKeeper로 preferred replica 정보를 확인.
- Topic Enforcer `BUILD`: 공통 enforcer, Kafka client, Strimzi/Fabric8 직접 의존.
- Topic Enforcer `README.md`: dry run, unsafe mode, continuous, retentionmetrics.

## 확인 전 보류
- KRaft 최신 브로커와 각 모듈의 완전한 호환성, Java 빌드 성공, Docker 런타임, 보안 인증 호환성.
- 전체 호출 그래프의 세부 분기와 장애 처리: 각 학습 단계에서 실제 소스/테스트로 확인.

## 출처
https://github.com/teslamotors/kafka-helmsman/tree/3bd903f2d3e5fb5ea24959e3fd4afcab8a31bf6a
