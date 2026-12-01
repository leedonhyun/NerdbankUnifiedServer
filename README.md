# Nerdbank.Streams Unified Cluster Server

기존 QUIC/WebTransport 기반 실시간 채팅 및 하이브리드 파일 공유 서버를 **WebSocket + Nerdbank.Streams (`MultiplexingStream` V3)** 기반으로 재구성한 전체 프로젝트입니다.

## 프로젝트 구조
- `Program.cs`: Kestrel HTTP/1.1 & HTTP/2 설정, `/ws/unified` WebSocket + `MultiplexingStream` 핸들러, `MultiplexedSessionBroker`, 대용량 파일 HTTP 스트리밍/Range API
- `Backplanes/ISessionBackplane.cs`: 다중 노드 클러스터 백플레인 추상화 인터페이스
- `Backplanes/PostgresSessionBackplane.cs`: PostgreSQL `LISTEN`/`NOTIFY` 기반 백플레인
- `Backplanes/RedisSessionBackplane.cs`: Redis Pub/Sub + 분산 세션/방 관리 백플레인
- `Backplanes/NatsSessionBackplane.cs`: NATS 와일드카드 Subject 기반 초저지연 백플레인
- `ChatRepository.cs` & `DbBatchWriterWorker.cs`: PostgreSQL `COPY` 바이너리 벌크 적재 워커 및 이력 조회
- `wwwroot/index.html`: `Nerdbank.Streams` V3 프레임 프로토콜(`NerdbankMultiplexingClient`)이 내장된 웹 클라이언트

## 실행 방법
1. `appsettings.json`에서 PostgreSQL 연결 문자열 및 백플레인(`Postgres` / `Redis` / `Nats`)을 설정합니다.
2. 프로젝트 루트에서 실행합니다:
   ```bash
   dotnet run
   ```
3. 브라우저에서 `http://localhost:5001` 로 접속합니다. (HTTPS 인증서 없이도 일반 HTTP/WS 환경에서 즉시 동작합니다.)
