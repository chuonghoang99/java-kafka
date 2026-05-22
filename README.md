# Spring Boot 3 + Java 21 + Kafka Interactive Demo

Dự án này là một ứng dụng Spring Boot 3 & Java 21 trực quan và hoàn chỉnh, dùng để mô phỏng và trình diễn các trường hợp xử lý phổ biến với Apache Kafka. Dự án tích hợp giao diện **Web Dashboard** thời gian thực và sử dụng **Docker KRaft mode** để đơn giản hóa việc chạy hạ tầng.

---

## 🚀 Các Tính Năng Demo (5 Kịch Bản)

1. **Simple Message (String):** Mô hình Gửi & Nhận tin nhắn text cơ bản.
2. **JSON Object Serialization:** Tự động chuyển đổi giữa Đối tượng Java (`OrderEvent`) và định dạng JSON bằng Jackson.
3. **Non-Blocking Retry & DLT (Thử lại & Topic lỗi):**
   - Tự động cấu hình các Retry Topics và Dead Letter Topic (DLT) thông qua `@RetryableTopic`.
   - Consumer tự động thử lại 3 lần với khoảng cách thời gian tăng dần (2s -> 4s -> 8s) khi có ngoại lệ xảy ra.
   - Nếu vẫn thất bại sau số lần thử lại, tin nhắn được chuyển vào DLT.
4. **Kafka Transactions (Giao dịch nguyên tố):**
   - Thực hiện gửi nhiều tin nhắn đồng thời trong một giao dịch.
   - Demo kịch bản **Commit** (tất cả các tin nhắn đều khả dụng).
   - Demo kịch bản **Rollback** (chỉ có Consumer cấu hình `read_uncommitted` nhận được tin nhắn, còn Consumer `read_committed` sẽ bỏ qua hoàn toàn).
5. **Partitions & Concurrency (Phân vùng & Xử lý đồng thời):**
   - Topic có 3 partitions. Tin nhắn có cùng một `Key` sẽ luôn đi vào một partition cụ thể để bảo đảm thứ tự.
   - Consumer được cấu hình đa luồng (`concurrency = 3`), tự động gán mỗi luồng xử lý một partition để chứng minh sự phân phối tải.

---

## 🛠️ Yêu Cầu Hệ Thống

Để chạy dự án này, bạn cần có:
- **Docker** & **Docker Compose**
- **Java 21**
- **Maven** (hoặc sử dụng các lệnh Maven tự tải)

---

## 🏁 Hướng Dẫn Chạy Dự Án

### Bước 1: Khởi động Kafka & Kafdrop qua Docker
Mở Terminal tại thư mục gốc của dự án và chạy lệnh sau để khởi chạy Kafka (chế độ KRaft) và giao diện Kafdrop quản lý Kafka:
```bash
docker compose up -d
```
*Kiểm tra:*
- Kafka Broker sẽ chạy tại cổng `9092` (truy cập nội bộ qua container: `29092`).
- **Kafdrop UI** sẽ chạy tại địa chỉ: [http://localhost:9000](http://localhost:9000).

### Bước 2: Chạy ứng dụng Spring Boot
Chạy file Maven Wrapper được cung cấp sẵn để tự động tải Maven và khởi động ứng dụng Java Spring Boot:
```bash
./mvnw spring-boot:run
```
Ứng dụng sẽ bắt đầu biên dịch và chạy trên cổng `8080`.

### Bước 3: Trải nghiệm Interactive Dashboard
Mở trình duyệt và truy cập:
👉 **[http://localhost:8080](http://localhost:8080)**

Giao diện sẽ tự động kết nối WebSocket để stream trực tiếp tất cả hoạt động của hệ thống. Bạn có thể nhấn các nút bấm để gửi tin nhắn và xem log hiển thị lập tức trên console!

---

## 📊 Cấu Trúc Các Topic Được Tự Động Tạo
Khi ứng dụng khởi động, các Topic sau sẽ tự động được tạo trên Kafka:
- `demo-simple` (1 partition)
- `demo-json` (1 partition)
- `demo-retry` (1 partition) - *Các topic retry phụ như `demo-retry-retry-2000`, `demo-retry-retry-4000`, `demo-retry-retry-8000` và `demo-retry-dlt` sẽ tự động được Spring Kafka sinh ra khi có tin nhắn bị lỗi.*
- `demo-transaction` (1 partition)
- `demo-partition` (3 partitions)
# java-kafka
