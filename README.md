# PingBot — Discord Uptime & Ping Monitor

Bot Discord viết bằng **Python** (`discord.py`, `aiohttp`, `croniter`, `sqlite3`) dùng để ping giữ sống và giám sát trạng thái hoạt động của các bot hoặc HTTP/HTTPS endpoint khác.

## Tính năng chính

- **Lập lịch linh hoạt**: Chọn nhanh chu kỳ (1, 5, 10, 15, 30 phút, 1 giờ) hoặc nhập biểu thức Cron tùy chỉnh (chạy theo giờ hệ thống).
- **Ping theo URL đơn giản**: Hỗ trợ ping mọi URL `http://` hoặc `https://` (cả URL public lẫn URL local như `http://localhost:3000` nếu chạy cùng máy/mạng) với tùy chọn Timeout.
- **Theo dõi & Lưu lịch sử**: Đo độ trễ (ms), HTTP Status Code, tính tỉ lệ Uptime % và lưu lịch sử thực thi vào SQLite (`data/pingbot.sqlite`).
- **Cảnh báo tự động**: Gửi thông báo qua kênh Discord khi endpoint gặp sự cố (**DOWN**) hoặc hoạt động trở lại (**UP**).
- **Tự động tạm dừng (Auto-Disable)**: Tự tắt job nếu thất bại liên tiếp vượt ngưỡng `max_failures` để tránh spam.
- **Healthcheck tích hợp**: Mở sẵn endpoint `/health` (mặc định cổng `8080`) phục vụ kiểm tra trạng thái khi deploy.

## Cài đặt & Chạy

1. Cài đặt thư viện:
   ```bash
   pip install -r requirements.txt
   ```

2. Tạo file `.env` từ `.env.example`:
   ```bash
   copy .env.example .env
   ```
   Điền `DISCORD_TOKEN` (có thể thêm `GUILD_ID` để slash commands đồng bộ ngay lập tức trên server test và `DEFAULT_ALERT_CHANNEL_ID` để nhận cảnh báo mặc định).

3. Khởi chạy bot:
   ```bash
   python main.py
   ```

## Danh sách lệnh Discord

- `/job add` — Tạo job ping mới
- `/job list` — Xem danh sách tất cả job và trạng thái hiện tại
- `/job info <job>` — Xem chi tiết cấu hình & 10 lần ping gần nhất
- `/job run <job>` — Ping thử ngay lập tức
- `/job toggle <job>` — Bật hoặc tạm dừng job
- `/job delete <job>` — Xóa job và lịch sử chạy
- `/dashboard` — Xem tổng quan trạng thái toàn bộ hệ thống
