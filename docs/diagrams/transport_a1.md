# Sơ đồ transport — A1

Ngày 09/11/2026. Nguồn hành vi và hợp đồng: [protocol](../protocol.md). A phụ trách kiến trúc/state/handshake/loss; B phụ trách sequence chat/file ứng dụng.

Cập nhật A2, 10/11/2026: module TCP bootstrap và test harness TCP → UDP → login/chat đã chạy; các nhãn bootstrap “dự kiến” trong sơ đồ chỉ phần tích hợp production B1 chưa thực hiện. Xem [bàn giao A2](../A2-bootstrap.md).

Cập nhật A3: fast retransmit/recovery đã triển khai và test. Phần chat vượt lỗ hổng file trong sơ đồ cuối vẫn là mục tiêu test HoL A7; xem [kết quả A3](../A3-reliability.md).

Các ghi chú A2/A3 phía trên là lịch sử. Đối chiếu code hiện tại: TCP bootstrap đã được tích hợp trong `CollabServer.start` và `CollabClient._connect`; test HoL đã có trong `tests/test_reliability.py::test_no_head_of_line_blocking`.

## Kiến trúc hiện tại

```mermaid
flowchart LR
    Browser[Browser] <-->|HTTP và SSE qua TCP hiện có| UI[HTTP UI trong client daemon]
    UI <--> App[Client app]
    App <--> EP[Client Endpoint]
    EP <-->|UDP DATA mã hóa từng chặng| Server[Server Endpoint và router]
    Server <-->|UDP relay mã hóa từng chặng| Peer[Peer Endpoint và app]
    App <-->|TCP bootstrap| Boot[Server bootstrap listener]
```

Server đọc plaintext để routing/relay; không phải mã hóa E2E.

## State logic hiện tại (không phải enum trong code)

```mermaid
stateDiagram-v2
    [*] --> SocketReady: await start
    SocketReady --> HelloPending: client connect
    HelloPending --> HelloPending: gửi HELLO tối đa 4 lần tính cả lần đầu
    HelloPending --> Established: HELLO_REPLY hợp lệ
    HelloPending --> SocketReady: hết retry, connect raise
    SocketReady --> Established: server nhận HELLO hợp lệ
    Established --> Closed: local close hoặc peer CLOSE
    Established --> Closed: peer timeout hoặc hết retry DATA
    Closed --> [*]: xóa connection và HELLO cache
```

Endpoint có thể giữ nhiều connection; state trên chỉ mô tả một phiên. Server on_connect xảy ra khi tạo connection, chưa phải login thành công. Close hiện không chờ CLOSE ACK.

## Handshake đã tích hợp A2 + B1

```mermaid
sequenceDiagram
    participant C as Client daemon
    participant T as Server TCP bootstrap
    participant U as Server UDP Endpoint
    participant A as Server auth
    Note over C,T: Client gọi bootstrap trước Endpoint.connect
    C->>T: TCP connect, BOOTSTRAP(version)
    T-->>C: BOOTSTRAP_ACK(version, udp_port)
    Note over C,T: Đọc đủ frame, kiểm tra, đóng TCP
    C->>U: HELLO(client public key)
    U-->>C: HELLO_REPLY(conn_id, server public key)
    Note over C,U: X25519 + HKDF, khóa riêng mỗi chiều
    C->>U: DATA stream 0: AUTH mã hóa
    U->>A: Message AUTH đã giải mã
    A-->>C: AUTH_OK hoặc AUTH_FAIL qua UDP DATA
```

Sai version/oversize/timeout bootstrap phải thất bại rõ ràng, không đi thẳng UDP. UDP HELLO có retry riêng; reconnect do B chạy lại cả bootstrap, UDP và auth.

## Loss/recovery và tính độc lập giữa stream

```mermaid
sequenceDiagram
    participant S as Sender
    participant R as Receiver
    S->>R: DATA file seq 0
    S--xR: DATA file seq 1 bị mất
    S->>R: DATA file seq 2, 3, 4
    R-->>S: ack=1, sack=0b111
    Note over S: Ba seq khác nhau làm bằng chứng loss
    Note over S,R: Trong lúc file còn thiếu gói, chat stream 1 vẫn có thể được giao
    S->>R: Retransmit file seq 1, nguyên wire bytes
    R-->>S: ack=5
    Note over R: Ghép và giao file message theo EOM
```

`ack=1` nghĩa là đang chờ seq 1; `sack=0b111` xác nhận đã nhận seq 2, 3, 4 theo quy ước trong `RecvStream.ack_info`. Khi nhận lại seq 1, nếu đã đủ 0–4 thì ACK tiến lên 5. EOM đánh dấu kết thúc một message/chunk, không nhất thiết là toàn bộ file.

Code `_pump` xử lý retransmission trước khi gửi dữ liệu mới, nên không bảo đảm chat luôn được gửi trước gói truyền lại. Test HoL hiện có cố ý giữ seq 0 của stream file 5, kể cả các lần truyền lại, cho đến khi chat stream 1 được giao; sau đó mới thả file. Đây là tình huống kiểm thử riêng, khác ví dụ seq 1 trong hình. Hình không thay thế kết quả chạy test. ACK trùng không phải bằng chứng loss mới. Tail loss không có ba packet sau thì dùng RTO. Không bảo đảm chat latency không đổi vì cwnd vẫn dùng chung.

## Lời trình bày khoảng 1–2 phút

Chỉ lần lượt bốn sơ đồ, không cần đọc từng mũi tên:

> Đây là thiết kế tầng truyền tải của ứng dụng. Ở sơ đồ đầu, trình duyệt trao đổi HTTP và SSE với client daemon trên máy người dùng. Daemon truyền chat và file đến server bằng UDP có mã hóa; server giải mã để định tuyến rồi mã hóa gửi tới người nhận.
>
> Ở sơ đồ trạng thái, khi mở socket, client bắt đầu gửi HELLO và chờ phản hồi. HELLO được gửi tối đa bốn lần, tính cả lần đầu. Khi phản hồi hợp lệ, phiên chuyển sang Established. Trạng thái này mới xác nhận kết nối transport; người dùng vẫn phải đăng nhập. Phiên được đóng khi chủ động ngắt, hết thời gian chờ hoặc truyền lại quá số lần cho phép.
>
> Sơ đồ bắt tay thể hiện thứ tự thực tế: client kết nối TCP, nhận BOOTSTRAP_ACK chứa cổng UDP, rồi đóng kết nối TCP. Sau đó hai bên trao đổi khóa công khai qua UDP, dùng X25519 và HKDF tạo khóa riêng cho mỗi chiều. Client mới gửi AUTH được mã hóa trên stream 0. Phần bootstrap này hiện đã tích hợp vào chương trình.
>
> Cuối cùng, nếu gói file số 1 bị mất nhưng gói 2, 3, 4 đã đến, receiver gửi ACK bằng 1 cùng SACK để báo những gói đã nhận. Sender có đủ bằng chứng để truyền lại gói thiếu. Chat dùng stream riêng nên vẫn có thể được giao trong lúc file còn chờ. Cơ chế này tránh chặn giữa các stream, đồng thời vẫn giữ đúng thứ tự dữ liệu trong từng stream.
