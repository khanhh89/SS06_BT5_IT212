# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

## 1. Ý đồ thiết kế quy trình 3 bước
Quy trình 3 bước này mô phỏng chân thực lại luồng tư duy và phương pháp làm việc của một System Architect khi thiết kế hệ thống phân tán (Distributed System) quy mô lớn:
- **Bước 1 (Consulting & Trade-offs):** Thiết lập nền móng kiến trúc. Việc phân tích và cân nhắc (Trade-off) giữa Kafka và RabbitMQ giúp xác định công nghệ lõi phù hợp với bài toán của doanh nghiệp (scale, độ tin cậy, lưu vết dữ liệu).
- **Bước 2 (Resilience & Edge-cases):** Khảo sát tính bền bỉ của hệ thống. Đặt ra kịch bản khắc nghiệt (sập dịch vụ trong thời gian dài) để kiểm tra luồng bảo toàn dữ liệu. Đặc biệt là giải quyết bài toán chống trùng lặp sự kiện (Idempotency) bằng Redis - một yếu tố bắt buộc phải có trong kiến trúc Microservices hướng sự kiện để bảo vệ trải nghiệm người dùng cuối.
- **Bước 3 (Implementation & CoT):** Chuyển từ bản thiết kế lý thuyết sang thực thi mã nguồn. Áp dụng kỹ thuật Chain-of-thought để chia nhỏ quá trình viết code (từ nhận event, check Redis, gọi logic, bắt lỗi sang DLQ), giúp AI sinh ra mã code Java chắc chắn, chặt chẽ, và chuẩn bị sẵn các cơ chế tự chữa lành (Retry/DLQ).

---

## 2. Nội dung 3 Prompt Thiết kế Hệ thống

**Prompt 1 (Lượt 1): Tư vấn và lựa chọn Broker**
> Đóng vai trò là Kỹ sư thiết kế hệ thống (System Designer) có kinh nghiệm. Hệ thống SpeedyCart của chúng tôi chuẩn bị chuyển đổi luồng xử lý đơn hàng hoàn tất sang kiến trúc hướng sự kiện (Event-Driven). Sau khi đơn hàng thanh toán xong, hệ thống phát ra `OrderCompletedEvent` để các dịch vụ phụ (Gửi Email, Tích điểm thành viên, Báo kho đóng gói) tiêu thụ hoàn toàn độc lập.
> Yêu cầu bạn đề xuất và so sánh 2 giải pháp công nghệ: Apache Kafka và RabbitMQ. Hãy lập bảng so sánh chi tiết dựa trên: Hiệu năng (Throughput), Khả năng mở rộng (Scalability), và Độ tin cậy (Cơ chế lưu trữ message). Dựa vào phân tích, hãy đưa ra lời khuyên nên chọn Broker nào cho SpeedyCart.

**Prompt 2 (Lượt 2): Phân tích kịch bản sập hệ thống (What-if Scenario)**
> Rất tốt. Hãy tiếp tục xem xét một kịch bản giả định (What-if): "Nếu dịch vụ Email (Email Service) bị sập nguồn hoàn toàn trong vòng 3 tiếng, các tin nhắn chứa sự kiện đơn hàng đang dồn ứ trên Broker có bị mất không? Khi Email Service được khởi động lại và tiêu thụ hàng loạt message cũ cùng lúc, làm thế nào để đảm bảo hệ thống chỉ gửi đúng 1 email cho mỗi đơn hàng (chống gửi trùng email - Idempotency), tránh làm phiền khách hàng do các lỗi retry mạng?"
> Hãy đề xuất giải pháp kỹ thuật cụ thể sử dụng Redis đóng vai trò làm Idempotency Key Store để giải quyết bài toán này.

**Prompt 3 (Lượt 3): Sinh mã nguồn (Code Generation with Chain-of-thought)**
> Giải pháp rất tuyệt! Bây giờ hãy đổi vai thành Senior Java Developer. Hãy áp dụng phương pháp Chain-of-thought (Hãy suy nghĩ từng bước một) để viết mã nguồn Spring Boot cho class `OrderEventListener` (Kafka Consumer) chuyên xử lý logic gửi Email.
> Ràng buộc code:
> 1. Dùng annotation `@KafkaListener` để bắt sự kiện.
> 2. Bắt buộc tích hợp `RedisTemplate` để thực hiện kiểm tra Idempotency: Kiểm tra xem Event ID đã được xử lý chưa trước khi gọi hàm gửi thư.
> 3. Nếu gặp lỗi kết nối với Mail Server (ném Exception), hãy cấu hình hoặc xử lý để Kafka tự động gửi lại (Retry), và tự động chuyển thông điệp sang Dead Letter Queue (DLQ) sau 3 lần thất bại.
> 4. Rải log chi tiết toàn bộ các case bằng `@Slf4j`.

---

## 3. Minh chứng chạy thực tế (Log phản hồi của AI)

### Lượt 1: So sánh Kafka & RabbitMQ

*Chào bạn, với tư cách là System Designer, để giải quyết bài toán phân phối `OrderCompletedEvent` cho nhiều dịch vụ tiêu thụ đồng thời trên SpeedyCart, dưới đây là bảng phân tích so sánh 2 "ông lớn" trong mảng Message Broker:*

**Bảng So sánh: Apache Kafka vs RabbitMQ**

| Tiêu chí | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Bản chất kiến trúc** | Distributed Commit Log (Lưu log dạng nối tiếp lên đĩa cứng). | Traditional Message Queue (Đẩy message vào hàng đợi). |
| **Hiệu năng (Throughput)** | **Cực khủng** (hàng triệu msg/giây) do xử lý IO đĩa cứng tuần tự cực tốt. | Rất cao (vài chục ngàn msg/giây), nhưng sẽ chậm đi rõ rệt nếu hàng đợi tồn đọng quá nhiều chưa được tiêu thụ. |
| **Khả năng mở rộng (Scalability)** | Được thiết kế mở rộng ngang (Horizontal Scaling) vô hạn ngay từ đầu thông qua các Partitions. | Khó mở rộng ngang tuyến tính hơn, thường dùng kiến trúc Clustering phân tán nhưng độ phức tạp vận hành cao. |
| **Độ tin cậy & Lưu trữ** | Tin nhắn KHÔNG bị xóa khi đọc. Dữ liệu tồn tại theo cấu hình Retention (VD: 7 ngày), có thể cấu hình để đọc lại (Replay Events). | Tin nhắn SẼ BỊ XÓA ngay sau khi Consumer xác nhận (ACK). Dữ liệu chỉ nằm tạm thời. Không thể đọc lại. |

**Lời khuyên:** 
SpeedyCart nên chọn **Apache Kafka**. Do sự kiện đơn hàng có nhiều hệ thống cùng quan tâm (Email, Điểm, Kho), Kafka cho phép nhiều Consumer Group độc lập đọc cùng một Topic mà không tranh chấp. Đặc biệt, khả năng lưu trữ dài hạn của Kafka giúp hệ thống dễ dàng xử lý các sự cố sập dịch vụ hoặc cần "Replay" dữ liệu để tính lại điểm thưởng nếu code cũ bị lỗi.

---

### Lượt 2: Phân tích kịch bản What-if & Giải pháp Idempotency

**1. Tin nhắn trên Broker có bị mất khi Email Service sập 3 tiếng không?**
- Đối với Kafka: **HOÀN TOÀN KHÔNG MẤT**. Kafka lưu trữ message lên ổ cứng độc lập với các Consumer. Khi Email Service sập, các event vẫn nằm an toàn trên Topic. Khi Email Service được khởi động lại, Kafka sẽ dựa vào `Consumer Offset` (vị trí cuối cùng đã đọc thành công) để bơm tiếp hàng ngàn message tồn đọng để Email Service xử lý từ từ.

**2. Bài toán gửi trùng Email & Giải pháp Idempotency với Redis**
Khi khởi động lại, việc xử lý ồ ạt dễ dẫn đến tình trạng mạng thiếu ổn định, Consumer có thể đọc message, gửi email thành công nhưng sập trước khi báo ACK về Kafka. Khi sống lại, Kafka ép đọc lại message đó dẫn đến việc gửi 2 email cho khách.

*Giải pháp sử dụng Redis làm Idempotency Key Store:*
- Ta quy định mỗi message phải mang theo một `eventId` định danh duy nhất (UUID).
- Khi Email Service nhận được thông điệp, nó dùng `eventId` này làm KEY đẩy vào Redis bằng lệnh `SETNX` (Set if Not eXists - Cài đặt nếu chưa tồn tại) kèm theo thời gian sống TTL khoảng 24 tiếng.
- Lệnh `SETNX` là một thao tác nguyên tử (Atomic). 
  - Nếu Redis trả về `TRUE`: Nghĩa là thông điệp này CHƯA từng xử lý. Dịch vụ tiến hành gửi mail.
  - Nếu Redis trả về `FALSE`: Nghĩa là KEY đã có mặt, thông điệp này ĐÃ xử lý (trường hợp trùng lặp do retry). Hệ thống báo log và Return ngay lập tức, không gửi mail nữa.

---

### Lượt 3: Sinh mã nguồn Kafka Consumer CoT

*Hãy suy nghĩ từng bước một (Chain-of-thought) để triển khai Consumer hoàn chỉnh:*

**Bước 1: Khai báo Consumer:** Sử dụng `@KafkaListener` lắng nghe topic `order-completed`.
**Bước 2: Triển khai kiểm tra Idempotency nguyên tử:** Khởi tạo `redisKey` từ Event ID. Gọi hàm `setIfAbsent()` của RedisTemplate.
**Bước 3: Xử lý nghiệp vụ an toàn:** Phân nhánh logic: Nếu trả về False -> return; Nếu True -> gọi Email Service.
**Bước 4: Bắt ngoại lệ và Cấu hình Retry/DLQ:** Nếu Email Service ném lỗi (ví dụ không gọi được SMTP), ta phải XÓA key trong Redis đi (để nhường chỗ cho lần Retry sau) rồi ném Exception ra để Spring Kafka biết luồng này bị lỗi. Spring Kafka cung cấp `DefaultErrorHandler` và `DeadLetterPublishingRecoverer` giúp tự động cấu hình Retry 3 lần, thất bại thì ném sang DLQ (`topic-name.DLT`).

Dưới đây là mã nguồn Java hoàn chỉnh:

```java
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventListener {

    private final RedisTemplate<String, String> redisTemplate;
    private final EmailService emailService; // Dependency ảo gửi mail thực tế

    // Tiền tố bảo vệ đụng độ tên Key trên Redis
    private static final String IDEMPOTENCY_PREFIX = "order_email_sent:event_id:";
    private static final Duration IDEMPOTENCY_TTL = Duration.ofHours(24);

    /**
     * Hàm Consumer bắt sự kiện Kafka. Bất kỳ Exception nào được ném ra khỏi hàm này 
     * sẽ kích hoạt cơ chế Retry của Spring Kafka.
     */
    @KafkaListener(topics = "order-completed-topic", groupId = "email-notification-group")
    public void handleOrderCompletedEvent(@Payload OrderEvent event) {
        log.info("Nhận sự kiện OrderCompleted. Event ID: {}, Order ID: {}", event.getEventId(), event.getOrderId());

        // 1. Tạo Key định danh
        String redisKey = IDEMPOTENCY_PREFIX + event.getEventId();

        try {
            // 2. Chốt chặn Idempotency sử dụng Redis Atomic SETNX
            Boolean isNewMessage = redisTemplate.opsForValue().setIfAbsent(redisKey, "PROCESSING", IDEMPOTENCY_TTL);

            if (Boolean.FALSE.equals(isNewMessage)) {
                // Key đã tồn tại, tức là luồng này là message trùng lặp (Duplicate Message)
                log.warn("CẢNH BÁO: Sự kiện ID {} đã được xử lý trước đó. Bỏ qua để tránh gửi trùng email.", event.getEventId());
                return; // Return để đánh dấu Consume thành công
            }

            // 3. Nghiệp vụ: Tiến hành gửi Email
            log.info("Đang tiến hành gửi email xác nhận cho đơn hàng ID: {}", event.getOrderId());
            emailService.sendConfirmationEmail(event);

            // Tùy chọn: Đánh dấu trạng thái thành công vững chắc
            redisTemplate.opsForValue().set(redisKey, "DONE", IDEMPOTENCY_TTL);
            log.info("Thành công! Đã gửi thư cho đơn hàng ID: {}", event.getOrderId());

        } catch (Exception e) {
            // 4. Nếu xử lý gửi mail lỗi, ta XÓA key đi để lần Retry tiếp theo Kafka gọi lại hàm không bị kẹt ở bước Idempotency
            log.error("Xảy ra lỗi khi gửi thư cho Order ID {}. Đang xóa Idempotency Key để sẵn sàng Retry...", event.getOrderId(), e);
            redisTemplate.delete(redisKey);
            
            // BẮT BUỘC NÉM EXCEPTION để Spring Kafka biết tiến trình thất bại, từ đó kích hoạt Retry/DLQ
            throw new RuntimeException("Gửi email thất bại do lỗi kết nối SMTP", e);
        }
    }
}
```

*Và đây là đoạn mã nằm trong class `@Configuration` để quy định cơ chế Retry 3 lần và chuyển sang DLQ:*
```java
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {
    
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
        // Recoverer sẽ gửi message hỏng sang topic "order-completed-topic.DLT"
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template);
        
        // FixedBackOff(1000L, 3) = Delay 1 giây giữa các lần thử, tối đa thử lại 3 lần
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3));
    }
}
```
