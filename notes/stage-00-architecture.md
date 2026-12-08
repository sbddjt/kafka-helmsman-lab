Stage 0. Kafka Helmsman 전체 구조 이해하기

Q1. Kafka가 이미 관리 기능을 제공하는데, Tesla는 왜 별도로 Kafka Helmsman을 만들었을까?

테슬라 엔지니어들은 카프카를 사용할 때 운영 정책의 일관성,  휴먼 에러를 줄이고, 장애 위험 감소 운영 자동화를 편리하게 하기 위해 Kafka 운영 자동화 도구인 Kafka Helmsman 도구 모음을 만듦.
Keyword = 운영 자동화, Toil, Kafka Admin API, 설정 일관성, 운영 안정성

Q2. Helmsman에는 어떤 도구들이 있을까?
Consumer Freshness Tracker	Consumer의 데이터 처리 지연을 시간 기준으로 추적
Topic Enforcer	Topic 설정의 불일치를 감지하고 정책 적용
Kafka Roller	브로커를 안전한 순서로 재시작
Quota Enforcer	과도한 클라이언트 리소스 사용 방지
ACL Enforcer	Kafka 접근 권한 관리
Certificates	TLS 인증서 및 키 저장소 관리
Enforcer Common	여러 Enforcer가 사용하는 공통 로직

---

Stage 1. Consumer Freshness Tracker

Consumer Freshness Tracker
선택 이유: 읽어봤을 때 consumer freshness tracker는 브로커와 소비자 사이의 offset의 차이로 인한 lag를 시간순으로 추적하는 도구라고 이해했어 실제 소비하는 것과 가져갔다고 확인되는 offset 차이를 추적해서 메세지의 지연을 확인하는거겠지

Consumer의 처리 위치와 실제 Kafka Record의 Timestamp를 이용해 데이터가 얼마나 오래 밀려 있는지 측정하는 도구

하지만 중요한 건, Offset Commit이 실제 비즈니스 처리 완료를 반드시 보장하지는 않는다는 점

Consumer의 Commit 진행 상황을 기반으로 하는 지연 지표

2. Consumer Lag = Log End Offset - Commited Offset

Commited Offset은 일반적으로 다음에 처리할 Record 위치

upstream/kafka-helmsman/kafka_consumer_freshness_tracker/src/main/java/com/tesla/data/consumer/freshness/FreshnessTracker.java 열어봄

설명해봄

지금 이해한 방향이 상당히 정확해. 특히 Consumer의 처리가 느려지면 Offset Commit도 늦어질 수 있고, 그 결과 Consumer Lag가 증가한다는 부분을 잘 이해했어.

다만 Kafka 내부 동작을 정확하게 이해하려면 세 가지를 구분해야 해.
1. Consumer가 메시지를 읽는 것
2. Consumer가 실제로 메시지를 처리하는 것
3. Consumer가 Offset을 Commit하는 것

Consumer는 Kafka에서 메시지를 가져와 처리하고, 설정된 시점에 Offset을 Commit하여 어디까지 처리했다고 기록할지를 알려준다.

Kafka는 이 Committed Offset을 내부 토픽인 __consumer_offsets에 관리해.

그런데 Consumer가 느려지면 어떻게 될까?
- Producer는 계속 메시지를 발행한다.
- Kafka의 Log End Offset(LEO)은 계속 증가한다.
- Consumer의 처리와 Commit 진행이 느려진다.
- 따라서 Consumer Lag가 증가할 수 있다.

자동 Commit(auto commit)을 사용한다면 실제 처리가 끝나기 전에 Offset이 Commit될 수도 있어. 따라서 Committed Offset이 진행된다고 해서 반드시 Redis나 MongoDB 저장이 성공했다고 단정할 수는 없어.

---

Burrow?

LinkedIn Burrow는 Kafka Consumer의 Offset과 Lag를 지속적으로 수집하고 상태를 평가하는 오픈소스 도구

![alt text](image.png)

소스 파일	역할
Burrow.java	Burrow API 호출
ConsumerFreshness.java	Consumer 상태 조회 및 작업 실행
FreshnessTracker.java	Kafka Record 조회 및 시간 계산
FreshnessMetrics.java	Prometheus 지표 기록

---

Java -> Python

Instant now = Instant.now(clock);

freshness = Math.max(
    now.toEpochMilli() - record.timestamp(), 0
);

from datetime import datetime, timezone

now_ms = datetime.now(timezone.utc).timestamp * 1000

freshness = max(now_ms - record_timestamp_ms, 0)

Consumer Lag는 Offset의 차이를 나타낸다.
Consumer Freshness는 Record Timestamp를 활용한 시간 지연 지표다.
Consumer의 Offset Commit은 외부 저장소의 처리 성공과 반드시 동일하지 않다.
Burrow는 Consumer의 Offset 및 Lag 상태를 수집한다.
Tesla는 Burrow와 Kafka 직접 조회를 결합해 Freshness를 계산한다.

이해한거 맞는지 봐봐 consumer lag는 consumer가 처리해서 commited offset으로 기록된 record와 카프카에 지속적으로 들어와서 제일 최신으로 쌓인 offset을 timestamp로 비교한거를 말하는거고 테슬라는 burrow와 실제 kafka를확인하는 방식으로 freshness를 구한다 왜 두개를 쓰는지는 잘모름 그냥 더 정확하기 위해? commited offset이 된다고 해도 db 저장과정에서 오류가 나면 consumer는 처리했찌만 실제 비즈니스 로직을 구현안된경우도 생길수있음 leo가 항상 먼저고 consumer가 처리하는게 늦는데 그 시간의 차이를 구한다는거임 근데 미래가 나와서 음수가 왜 되는지는 모르겠음 max의 사용이유?


(수정)
Consumer Lag는 Timestamp를 사용하지 않아. Offset이라는 숫자만 비교해. 반면 Freshness는 그 미처리 Record가 얼마나 오래되었는지를 확인하는 거야.
여기서 핵심은 LEO는 시간값이 아니라 Offset 위치라는 점이야.

또한 LEO가 숫자로 항상 Committed Offset보다 크다고 단정할 수는 없어. 정상적인 안정 상태에서는 같을 수 있고, 특수한 Offset 불일치 상황도 발생할 수 있어.

왜 Burrow와 Kafka를 둘 다 사용할까?
네가 "더 정확하게 측정하려고?"라고 생각한 것도 좋은 접근이야. 다만 정확성뿐 아니라 서로 다른 정보를 얻기 위해서 사용하는 거야.

도구	얻는 정보
Burrow	어떤 Consumer Group이 어느 Topic/Partition의 Offset까지 진행했는지, Lag가 있는지
Kafka 직접 조회	해당 Offset 근처에 있는 실제 Record와 Timestamp

Burrow
  ↓ Consumer Group / Partition / Offset 상태
ConsumerFreshness.java
  ↓ 측정 대상 전달
FreshnessTracker.java
  ↓ KafkaConsumer.assign(), seek(), poll()
Kafka에서 실제 Record 조회
  ↓ record.timestamp()
현재 시간과 비교
  ↓
Freshness 측정

즉, Burrow는 어떤 Record를 조회해야 할지 알려주고, Kafka는 실제 Record의 시간 정보를 제공하는 역할을 한다고 이해하면 돼.

왜 Math.max()가 필요할까?

대표적인 이유는 서버 간 시계 차이(Clock Skew) 때문이야.
0으로 표시한다고 해서 시계 문제가 해결된 것은 아니야. 이 경우 음수로 계산되었다는 정보는 지표에서 사라진다는 한계도 있어.

Consumer Lag는 Kafka의 Log End Offset과 Consumer의 Committed Offset 차이로, 소비자가 얼마나 많은 메시지를 따라가지 못했는지 나타낸다.

Tesla의 Consumer Freshness Tracker는 Burrow에서 Consumer 상태를 가져오고 Kafka에서 미처리 Record를 직접 조회해 Timestamp를 확인한다. 이를 현재 시각과 비교하여 데이터 지연 시간을 측정한다.

하지만 Consumer가 Offset을 Commit했다고 해서 외부 DB에 데이터가 정상적으로 저장되었다는 보장은 없다.

---

seek() 이해하기

long firstUncommittedOffset = consumer.offset + 1;
this.kafka.seek(from, position - 1);

이전에 공부했던 Committed Offset은 일반적으로 마지막으로 처리한 Offset + 1을 저장한다는 개념과 관련이 있어.

그런데 Tesla 코드를 이해하려면 한 가지를 더 알아야 해.

Kafka의 Committed Offset과 Burrow가 반환하는 Offset이 같은 의미인지 구분해야 한다는 거야.

1. seek()는 특정 파티션에서 다음에 읽을 offset 위치를 직접 지정하는 함수

2. 그럼 왜 Tesla는 +1 했다가 -1하나

Burrow가 전달한 Offset = 5라고 가정
1. Burrow에서 Offset 5를 가져옴
   
   마지막으로 처리한 Record의 Offset을 5로 해석
2. 첫 미처리 위치 계산
   
   firstUncommittedOffset = 5 + 1 = 6
3. Kafka Consumer 위치 지정
   
   seek(6 - 1) → seek(5)
4. Kafka에서 Record 조회
   
   poll()을 통해 Offset 5부터 Record를 가져와 Timestamp를 확인


Kafka Committed Offset은 일반적으로 다음에 읽을 위치를 기록한다.

seek(partition, 5)는 Offset 5부터 읽도록 위치를 지정한다.

Tesla 코드는 Burrow에서 가져온 Offset에 1을 더했다가 seek()에서 다시 1을 뺀다.

---

Consumer는 다음과 같은 순서로 데이터를 처리해.
1. Kafka에서 메시지 읽기 — poll()
2. 메시지를 MongoDB에 저장하기
3. 처리 위치를 Kafka에 기록하기 — commit()

2번 실패 3번 성공이면 데이터 유실이 발생할 수 있음

Kafka는 Offset Commit을 크게 두 방식으로 관리

auto commit `enable.auto.commit = true`

manual commit `enable.auto.commit = false`

manual commit도 완벽하지는 않음 데이터 중복 처리문제 

---

Freshness 지표는 정상적으로 보이더라도 실제 데이터가 누락가능
한계임

Kafka 자체에는 Transaction과 Exactly-once Semantics(EOS)가 있어. Kafka 토픽 간 처리에서는 이를 이용해 결과 기록과 Offset Commit을 하나의 트랜잭션으로 묶을 수 있어.

하지만 Kafka와 외부 MongoDB의 저장 작업을 자동으로 하나의 트랜잭션으로 묶어주지는 않아. 그래서 외부 DB를 사용하는 네 프로젝트에서는 별도 중복 방지 설계가 필요해.

---

Kafka Record Timestamp

CreateTime - Producer가 지정한 Record의 생성 시각
LogAppendTime - Broker가 Record를 로그에 추가할 때 부여하는 시간

Kafka는 Topic 설정에 따라 Record에 사용할 Timestamp 유형을 결정해. 기본적으로 CreateTime을 사용하며, LogAppendTime으로 설정하면 Broker가 Timestamp를 덮어써.

중요한 점은 하나의 Kafka Record에 두 Timestamp가 항상 함께 보관되는 것은 아니라는 것이야.

Tesla 코드의 계산식은 동일해.
freshness_ms = max(now_ms - record_timestamp_ms, 0)



하지만 Record Timestamp의 의미에 따라 지연값의 해석이 달라져.

CreateTime은 Producer가 기록한 시각부터의 경과 시간을, LogAppendTime은 Broker에 기록된 시각부터의 경과 시간을 나타내는 거야.

단, 차량에서 실제 GPS 위치를 측정한 시각은 별도의 event_time 필드일 수 있어. 따라서 CreateTime이 무조건 실제 차량 이벤트 발생 시각이라는 뜻은 아니야.

이 차이는 앞으로 텔레메트리 파이프라인의 지연을 정확하게 측정할 때 중요해.

Freshness = 0이 전체 데이터 파이프라인의 지연 = 0을 보장하지는 않아.


---

예외처리와 테스트 코드 분석

Consumer가 오랫동안 중단되어 Kafka의 데이터 보관 기간(Retention)이 지나버렸다고 생각해 보자.

Kafka에서 오래된 Record가 삭제되면, Freshness Tracker가 해당 Offset의 Record를 찾지 못할 수도 있어.

이것은 가능한 원인 중 하나야. 네트워크 문제나 Offset 상태 불일치 등 다른 이유도 있을 수 있어.

Kafka에서 가져온 Record의 Timestamp가 음수라면 계산하지 않고 무효한 값으로 처리해.

Tesla는 장애가 발생했을 때 실패 사실을 기록하고, 정상적인 측정값인 것처럼 위장하지 않도록 설계한 거야.

---

테스트 코드

![alt text](image-1.png)

Python으로 Consumer Lag와 Record Timestamp를 이용해 Freshness 계산 함수를 구현하고, 정상·Lag 0·미래 Timestamp·잘못된 Timestamp의 네 가지 경우를 검증한 결과

![alt text](image-2.png)

![alt text](image-3.png)

![alt text](image-4.png)

![alt text](image-5.png)

![alt text](image-6.png)

![alt text](image-7.png)

![alt text](image-9.png)


직접 구현 테슬라는 Burrow를 통해 Consumer Offset 정보를 얻지만, 나는 Kafka Client API를 통해 직접 조회하는 방식으로 시작

![alt text](image-10.png)

![alt text](image-11.png)

![alt text](image-12.png)

![alt text](image-13.png)

![alt text](image-14.png)

![alt text](image-15.png)

![alt text](image-16.png)

![alt text](image-17.png)

![alt text](image-18.png)

![alt text](image-19.png)

![alt text](image-20.png)

![alt text](image-21.png)

![alt text](image-22.png)

![alt text](image-23.png)

![alt text](image-24.png)

![alt text](image-25.png)

![alt text](image-26.png)

![alt text](image-27.png)

실제 retention으로 삭제된 것을 모방하고 실험
auto.offset.reset 기능으로 consumer는 알아서 소비 위치를 복구함, 삭제된 데이터는 어쩔수없는 한계

retention 기간을 충분히 설정, lag 모니터링, freshness 모니터링, altering, 외부 스토리지에 원본 저장, auto offset reset = error 등으로 예방 가능

Freshness Tracker는 데이터 유실을 직접 막는 도구가 아니라, 데이터 유실이 발생하기 전에 위험을 발견할 수 있도록 도와주는 도구