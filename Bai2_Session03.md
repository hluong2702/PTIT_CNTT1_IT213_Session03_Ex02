# Báo cáo Phân tích & Khắc phục Lỗi: Endpoint Stream “Giả SSE”

Tài liệu này phân tích nguyên nhân lỗi khiến endpoint stream trong Spring WebFlux bị chặn (blocking), giải thích cơ chế Server-Sent Events (SSE), và cung cấp mã nguồn Java đã tối ưu để truyền tải dữ liệu realtime đúng chuẩn.

---

## 1. Nguyên Nhân Lỗi Cốt Lõi

Trong đoạn mã nguồn ban đầu của học viên:
```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

Có **hai vấn đề nghiêm trọng** khiến client không nhận được dữ liệu dạng stream mà bị chặn 20 giây:

1. **Thiếu cấu hình Header `produces = MediaType.TEXT_EVENT_STREAM_VALUE`:**
   - Mặc định, nếu không chỉ định thuộc tính `produces` trong `@GetMapping`, Spring WebFlux sẽ tự động hiểu định dạng trả về là `application/json`.
   - Để tuần tự hóa một `Flux<T>` thành JSON, Jackson Parser buộc phải gom tất cả các phần tử phát ra từ Flux thành một mảng JSON hoàn chỉnh (`[ "chunk1", "chunk2", ... ]`).
   - Do đó, WebFlux sẽ chặn kết nối (blocking) và chờ cho đến khi dòng dữ liệu (Flux) kết thúc hoàn toàn (onComplete), sau đó mới gửi toàn bộ mảng JSON về cho client cùng một lúc.

2. **Thiếu kiểm tra an toàn Null-safety trên các Chunk dữ liệu của LLM:**
   - Phương thức `response.getResult().getOutput().getText()` từ Spring AI có thể trả về giá trị rỗng (`""`) hoặc `null` ở một số chunk đặc biệt (như chunk cuối cùng chứa metadata/token-usage).
   - Trong lập trình phản ứng (Reactive Programming), việc truyền một giá trị `null` vào chuỗi Reactive sẽ ném ra `NullPointerException` làm đứt gãy dòng dữ liệu stream ngay lập tức.

---

## 2. Giải Trình Kỹ Thuật: Cơ Chế Stream SSE của WebFlux

Server-Sent Events (SSE) là một tiêu chuẩn HTTP cho phép server đẩy dữ liệu trực tiếp đến client dưới dạng một luồng dữ liệu liên tục (unidirectional stream) thông qua một kết nối HTTP duy nhất được duy trì (keep-alive).

```mermaid
sequenceDiagram
    Client->>Server: 1. GET /api/v1/ai/stream (Accept: text/event-stream)
    Server-->>Client: 2. HTTP 200 OK (Content-Type: text/event-stream)
    Note over Server,Client: Kết nối được giữ mở (Keep-Alive)
    loop Stream chunks
        Server-->>Client: data: "Xin "<br/>[Flush tức thì]
        Server-->>Client: data: "chào "<br/>[Flush tức thì]
        Server-->>Client: data: "bạn!"<br/>[Flush tức thì]
    end
    Server-->>Client: [onComplete - Đóng kết nối]
```

### Cách WebFlux xử lý SSE khi cấu hình đúng:
- **Thiết lập Content-Type:** Khi cấu hình `text/event-stream`, Spring WebFlux báo cho Web Server (thường là Netty) không được ghi đè buffer và không được đóng kết nối HTTP.
- **Định dạng SSE Protocol:** Mỗi phần tử phát ra từ `Flux` sẽ được định dạng theo giao thức SSE, chuẩn hóa thành:
  ```text
  data: <nội_dung_phát_ra>\n\n
  ```
- **Không chặn Buffer (Immediate Flushing):** Khác với JSON thông thường, WebFlux thực hiện flush dữ liệu xuống network socket ngay khi có một phần tử mới phát ra từ `Flux` mà không đợi luồng dữ liệu kết thúc.

---

## 3. Mã Nguồn Java Controller Hoàn Chỉnh & Tối Ưu

Dưới đây là mã nguồn đã sửa đổi, tối ưu hóa bằng cách khai báo đúng `MediaType` và bao bọc kiểu dữ liệu bằng `ServerSentEvent` để quản lý luồng dữ liệu tốt hơn.

```java
package com.rlogistics.chatbot.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.util.Optional;

@RestController
public class ChatStreamController {

    private final ChatModel chatModel;

    public ChatStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint stream câu trả lời từ AI theo chuẩn Server-Sent Events (SSE).
     * 
     * @param message Câu hỏi từ người dùng.
     * @return Flux phát ra các đối tượng ServerSentEvent<String> tương ứng với từng từ (token).
     */
    @GetMapping(value = "/api/v1/ai/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> getStreamResponse(@RequestParam String message) {
        return chatModel.stream(new Prompt(message))
                // 1. Trích xuất text an toàn, tránh lỗi NullPointerException
                .map(response -> {
                    String text = null;
                    if (response.getResult() != null && 
                        response.getResult().getOutput() != null) {
                        text = response.getResult().getOutput().getText();
                    }
                    return Optional.ofNullable(text).orElse("");
                })
                // 2. Lọc bỏ các chunk trống (nếu có) để tránh gửi gói tin rác xuống client
                .filter(text -> !text.isEmpty())
                // 3. Đóng gói dữ liệu thành chuẩn ServerSentEvent để WebFlux tự động cấu hình SSE
                .map(token -> ServerSentEvent.<String>builder()
                        .data(token)
                        .build())
                // 4. Xử lý lỗi trong dòng stream một cách lịch sự, tránh sập kết nối của client
                .onErrorReturn(ServerSentEvent.<String>builder()
                        .event("error")
                        .data("[Lỗi kết nối dịch vụ AI]")
                        .build());
    }
}
```

### Các điểm cải tiến chính trong mã nguồn mới:
1. **`produces = MediaType.TEXT_EVENT_STREAM_VALUE`**: Kích hoạt chế độ SSE của WebFlux, báo cho client sẵn sàng nhận luồng dữ liệu liên tục và ép flush ngay lập tức.
2. **`ServerSentEvent<String>`**: Bao bọc dữ liệu giúp client dễ dàng nhận diện cấu trúc sự kiện (có thể gửi kèm `id`, tên `event` hoặc thời gian `retry`).
3. **Xử lý Null & Chuỗi Rỗng (`Optional` & `.filter`)**: Giúp luồng Reactive bền bỉ trước các lỗi dữ liệu không mong muốn từ LLM APIs.
4. **`onErrorReturn`**: Đảm bảo nếu API của LLM xảy ra lỗi giữa chừng (ví dụ: bị timeout, hết token), hệ thống vẫn trả về một thông báo lỗi chuẩn SSE thân thiện thay vì crash đột ngột.
