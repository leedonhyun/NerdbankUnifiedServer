# Nerdbank.Streams Unified Cluster Server

기존 QUIC/WebTransport 기반 실시간 채팅 및 하이브리드 파일 공유 서버를 **WebSocket + Nerdbank.Streams** 기반으로 재구성한 전체 프로젝트입니다.

## 아키텍처 비교: QUIC (WebTransport) vs Nerdbank.Streams (WebSocket/TCP)

| 비교 항목 | QUIC (WebTransport / HTTP/3) | Nerdbank.Streams (WebSocket / TCP 기반) | 우위 및 특징 |
| :--- | :--- | :--- | :--- |
| **네트워크/방화벽 통과율** | UDP 443/5001 포트를 차단하는 기업 방화벽, 공공기관, 일부 Wi-Fi에서 연결 실패 가능 | 표준 TCP(HTTP/HTTPS 80/443) 위에서 동작하므로 거의 모든 네트워크 통과 | **Nerdbank.Streams** |
| **인프라 및 로드밸런서 호환** | L4/L7 로드밸런서(AWS ALB, Nginx 등)의 WebTransport/HTTP3 프록시 설정이 까다로움 | 기존 Nginx, ALB, Cloudflare 등 검증된 WebSocket 인프라 설정 그대로 사용 | **Nerdbank.Streams** |
| **.NET 런타임 성숙도** | ASP.NET Core Kestrel에서 `WebTransportAndH3Datagrams`가 실험적(`CA2252`) 기능 상태 | Visual Studio, VS Code Live Share 등에서 검증된 정식 프로덕션 라이브러리 | **Nerdbank.Streams** |
| **패킷 유실 복원력 (HOL Blocking)** | 스트림이 독립적이어서 파일 전송 중 패킷이 유실되어도 채팅 스트림 지연 없음 | 단일 TCP 연결 위에서 다중화하므로 패킷 유실 시 재전송될 때까지 모든 채널 일시 대기 | **QUIC** |
| **네트워크 전환 (Wi-Fi ↔ 5G)** | Connection ID 기반이라 IP가 변경되어도 세션이 끊기지 않고 유지됨 | TCP 소켓이 끊어지므로 클라이언트 재연결 로직 필수 | **QUIC** |
| **클라이언트 연동 방식** | 브라우저 표준 `WebTransport` API 네이티브 지원 (일부 구형 브라우저 제약) | C# ↔ C# 통신에 최적화되어 있으며, 웹 브라우저는 경량 프레이밍(채널 프리픽스) 사용 | **상황에 따라 다름** |

### 실무 선택 가이드
* **일반 웹 브라우저·기업망 대상 상용 서비스 (본 프로젝트 기본 채택):** 사내 방화벽(UDP 차단)이나 리버스 프록시 호환성 이슈 없이 99.9%에 가까운 연결 성공률과 운영 안정성을 확보할 수 있습니다.
* **모바일 네이티브 앱·초저지연 전용 클라이언트:** 이동 중 네트워크 전환이 잦고 패킷 유실 환경에서도 독립 스트림 보장이 필수적인 경우 QUIC(WebTransport) 방식이 유리합니다.

---

## 프로젝트 구조
- `Program.cs`: Kestrel HTTP/1.1 & HTTP/2 설정, `/ws/unified` WebSocket + `Nerdbank.Streams`(`Sequence<byte>`) 핸들러, `MultiplexedSessionBroker`, 대용량 파일 HTTP 스트리밍/Range API
- `Backplanes/ISessionBackplane.cs`: 다중 노드 클러스터 백플레인 추상화 인터페이스
- `Backplanes/PostgresSessionBackplane.cs`: PostgreSQL `LISTEN`/`NOTIFY` 기반 백플레인
- `Backplanes/RedisSessionBackplane.cs`: Redis Pub/Sub + 분산 세션/방 관리 백플레인
- `Backplanes/NatsSessionBackplane.cs`: NATS 와일드카드 Subject 기반 초저지연 백플레인
- `ChatRepository.cs` & `DbBatchWriterWorker.cs`: PostgreSQL `COPY` 바이너리 벌크 적재 워커 및 이력 조회
- `wwwroot/index.html`: 다중 채널 프레이밍(`0x01`: 채팅/제어 채널, `0x02`: 소용량 바이너리 파일 채널) 및 대용량 HTTP 스트리밍 업로드가 구현된 웹 클라이언트

## 실행 방법
1. `appsettings.json`에서 PostgreSQL 연결 문자열 및 백플레인(`Postgres` / `Redis` / `Nats`)을 설정합니다.
2. 프로젝트 루트에서 실행합니다:
   ```bash
   dotnet run