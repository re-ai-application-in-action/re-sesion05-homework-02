# Thiết kế Kiến trúc Asynchronous Notification Service

Chào bạn, với tư cách là một Solutions Architect, tôi xin trình bày bản phân tích và thiết kế cho hệ thống Notification Service nhằm giải quyết vấn đề nghẽn API (Timeout) hiện tại của bạn. Chúng ta sẽ chuyển từ mô hình đồng bộ (Synchronous) sang bất đồng bộ (Asynchronous processing).

## 1. Ba Phương Án Kiến Trúc Bất Đồng Bộ (Multiple Options)

Để xử lý việc gửi thông báo cho 1 triệu người dùng, dưới đây là 3 phương án kiến trúc phổ biến có thể áp dụng:

### Phương án 1: Sử dụng Spring `@Async` với ThreadPool (In-memory)
Thay vì chờ xử lý xong email/SMS trong cùng một thread của HTTP Request, ta đẩy công việc đó sang một Thread Pool (hàng đợi trong bộ nhớ) được quản lý bởi Spring bằng annotation `@Async`. Request của người dùng sẽ được phản hồi (HTTP 200 OK) ngay lập tức.

### Phương án 2: Message Broker (RabbitMQ)
Sử dụng một hệ thống quản lý hàng đợi tin nhắn chuyên dụng (Message Broker) như RabbitMQ. Khi có yêu cầu gửi thông báo, API Service (Producer) sẽ gửi một tin nhắn vào RabbitMQ. Sau đó, một Notification Worker Service (Consumer) sẽ lấy tin nhắn từ RabbitMQ ra để xử lý gửi Email/SMS.

### Phương án 3: Event Streaming (Apache Kafka)
Sử dụng nền tảng streaming dữ liệu phân tán như Apache Kafka. API Service sẽ đóng vai trò là Publisher, đẩy các sự kiện (event) "Cần gửi thông báo" vào một Topic của Kafka. Các Notification Consumer sẽ subscribe Topic này để xử lý sự kiện.

---

## 2. Bảng Phân Tích Đánh Đổi (Trade-offs)

| Tiêu chí | 1. Spring `@Async` | 2. RabbitMQ | 3. Apache Kafka |
| :--- | :--- | :--- | :--- |
| **Ưu điểm** | - Rất dễ cài đặt (chỉ cần code, không cần cài cắm server ngoài).<br>- Tốc độ phản hồi cực nhanh do không qua mạng. | - Đảm bảo không mất tin nhắn (Durability).<br>- Cơ chế routing linh hoạt.<br>- Hỗ trợ Dead-letter queue (xử lý lỗi tốt). | - Thông lượng (Throughput) cực cao.<br>- Hỗ trợ lưu trữ sự kiện lâu dài (Retention) và có thể phát lại (Replay).<br>- Khả năng mở rộng ngang (Horizontal scaling) cực lớn. |
| **Nhược điểm** | - Dữ liệu nằm trong RAM, nếu ứng dụng crash sẽ mất toàn bộ tin nhắn chưa gửi.<br>- Khó mở rộng ngang (phụ thuộc vào cấu hình server ứng dụng). | - Tăng độ phức tạp của hệ thống (phải vận hành thêm RabbitMQ).<br>- Thông lượng thấp hơn Kafka nếu có hàng triệu message/giây. | - Thiết lập và vận hành rất phức tạp.<br>- Không hỗ trợ linh hoạt các kiểu routing phức tạp như RabbitMQ.<br>- Thường là "Overkill" (quá mức cần thiết) cho các bài toán gửi thông báo đơn giản. |
| **Độ phức tạp triển khai** | Rất Thấp | Trung Bình | Cao |
| **Khả năng mở rộng (Scalability)** | Kém (Bị giới hạn bởi tài nguyên của máy chủ chạy ứng dụng) | Tốt (Có thể tăng số lượng Consumer dễ dàng) | Rất Tốt (Thiết kế phân tán, thêm broker/partition dễ dàng) |

---

## 3. Phân Tích Giả Định (What-if Scenario)

**Biến cố:** Điều gì sẽ xảy ra nếu lưu lượng tăng đột biến lên 5 triệu requests trong 1 phút do một chiến dịch Flash Sale cực lớn?

*   **Phương án 1 (Spring `@Async`)**
    *   **Thành phần sụp đổ trước:** Bộ nhớ (RAM) của ứng dụng hoặc cạn kiệt Thread Pool.
    *   **Hậu quả:** Ứng dụng sẽ gặp lỗi `OutOfMemoryError` và crash, làm mất toàn bộ hàng triệu yêu cầu thông báo đang xếp hàng trong RAM. API cũng sẽ bị từ chối phục vụ (Downtime).
    *   **Cách khắc phục:** Cấu hình giới hạn hàng đợi (Bounded Queue) cho Thread Pool. Nếu hàng đợi đầy, từ chối request (Fail-fast) trả về HTTP 503. Áp dụng Rate Limiting ở API Gateway.

*   **Phương án 2 (RabbitMQ)**
    *   **Thành phần sụp đổ trước:** Consumer (Worker) không theo kịp tốc độ của Producer.
    *   **Hậu quả:** Hàng đợi (Queue) trong RabbitMQ sẽ phình to. Nếu RAM của máy chủ RabbitMQ bị cạn kiệt, nó sẽ kích hoạt trạng thái "Memory Alarm" và chặn (block) toàn bộ các kết nối từ Producer, khiến API không thể tiếp nhận thêm request.
    *   **Cách khắc phục:** 
        1. Sử dụng tính năng **Lazy Queues** của RabbitMQ để đẩy tin nhắn trực tiếp xuống ổ cứng thay vì giữ trên RAM.
        2. Tự động mở rộng (Auto-scale) thêm các node Consumer để xử lý nhanh hơn lượng message tồn đọng.

*   **Phương án 3 (Apache Kafka)**
    *   **Thành phần sụp đổ trước:** Mạng (Network I/O) hoặc API Producer.
    *   **Hậu quả:** Kafka sinh ra để xử lý hàng triệu tin nhắn mỗi giây nên bản thân nó sẽ khó sụp đổ. Tuy nhiên, các máy chủ Web API (đang đóng vai trò đẩy tin vào Kafka) có thể bị quá tải CPU/Mạng trước, hoặc Consumer Lag (độ trễ xử lý) sẽ tăng cao nhưng hệ thống không bị sập.
    *   **Cách khắc phục:** Tăng số lượng (Scale out) các API Server. Tăng số lượng Partition của Topic tương ứng với việc tăng số lượng Consumer instance để xử lý song song.

---

## 4. Kết Luận Giải Pháp Phù Hợp Nhất

Đối với bài toán **gửi thông báo cho 1 triệu người dùng** (quy mô trung bình - khá lớn), giải pháp **RabbitMQ (Phương án 2)** là sự lựa chọn hoàn hảo nhất.
- Nó khắc phục được điểm yếu "mất dữ liệu khi crash" của Spring `@Async`.
- Phù hợp với đặc thù "gửi xong rồi thôi" (không cần lưu trữ lâu dài hay replay) của hệ thống Notification, giúp tránh sự cồng kềnh, phức tạp không cần thiết của Kafka.
- Nó có sẵn Dead-letter queues rất hữu ích để cấu hình việc tự động gửi lại email/SMS (retry) nếu gọi API đối tác (SendGrid/Twilio) bị lỗi.

---

## 5. Mã Nguồn Spring Boot Minh Họa (RabbitMQ)

Dưới đây là thiết kế mã nguồn cốt lõi (sử dụng Spring AMQP) để tích hợp RabbitMQ cho Notification Service.

```java
// 1. Cấu hình RabbitMQ
package com.example.notification.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {
    public static final String QUEUE_NAME = "notification.queue";
    public static final String EXCHANGE_NAME = "notification.exchange";
    public static final String ROUTING_KEY = "notification.routing.key";

    @Bean
    public Queue queue() {
        return new Queue(QUEUE_NAME, true); // Durable = true (Giữ tin nhắn khi server restart)
    }

    @Bean
    public DirectExchange exchange() {
        return new DirectExchange(EXCHANGE_NAME);
    }

    @Bean
    public Binding binding(Queue queue, DirectExchange exchange) {
        return BindingBuilder.bind(queue).to(exchange).with(ROUTING_KEY);
    }

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}

// 2. DTO (Data Transfer Object)
package com.example.notification.dto;

import java.io.Serializable;

public class NotificationMessage implements Serializable {
    private String userId;
    private String type; // "EMAIL", "SMS"
    private String content;

    // Constructors, Getters, Setters
    public NotificationMessage() {}
    
    public NotificationMessage(String userId, String type, String content) {
        this.userId = userId;
        this.type = type;
        this.content = content;
    }
    
    public String getUserId() { return userId; }
    public String getType() { return type; }
    public String getContent() { return content; }
}

// 3. Producer (Service đẩy sự kiện gửi thông báo)
package com.example.notification.producer;

import com.example.notification.config.RabbitMQConfig;
import com.example.notification.dto.NotificationMessage;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class NotificationProducer {

    private static final Logger log = LoggerFactory.getLogger(NotificationProducer.class);

    @Autowired
    private RabbitTemplate rabbitTemplate;

    public void sendNotificationEvent(NotificationMessage message) {
        log.info("Bắt đầu gửi request tới RabbitMQ cho user: {}", message.getUserId());
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.EXCHANGE_NAME, 
                RabbitMQConfig.ROUTING_KEY, 
                message
        );
        log.info("Đã đưa yêu cầu gửi thông báo vào hàng đợi thành công.");
    }
}

// 4. Consumer (Worker Service nhận sự kiện và xử lý)
package com.example.notification.consumer;

import com.example.notification.config.RabbitMQConfig;
import com.example.notification.dto.NotificationMessage;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    @RabbitListener(queues = RabbitMQConfig.QUEUE_NAME)
    public void processNotification(NotificationMessage message) {
        try {
            log.info("Consumer nhận được yêu cầu. Đang xử lý {} cho user: {}", message.getType(), message.getUserId());
            
            // Giả lập logic gọi 3rd-party API (Twilio, SendGrid...)
            if ("EMAIL".equalsIgnoreCase(message.getType())) {
                sendEmail(message);
            } else if ("SMS".equalsIgnoreCase(message.getType())) {
                sendSms(message);
            }

            log.info("Đã gửi thông báo thành công cho user: {}", message.getUserId());
        } catch (Exception e) {
            log.error("Lỗi khi xử lý gửi thông báo: {}", e.getMessage());
            // Ném exception để hệ thống tự động retry hoặc đẩy vào Dead-letter Queue
            throw e; 
        }
    }

    private void sendEmail(NotificationMessage message) throws InterruptedException {
        // Xử lý gửi email
        Thread.sleep(1000); 
    }

    private void sendSms(NotificationMessage message) throws InterruptedException {
        // Xử lý gửi SMS
        Thread.sleep(500);
    }
}
```
