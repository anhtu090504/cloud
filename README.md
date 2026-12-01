# Xiaozhi Vietnam Cloud Music + MCP Server (Render / Koyeb — Free, No Docker, No Card)

Bản **FastAPI siêu nhẹ (~80 MB RAM)** chạy miễn phí trên **Render.com** hoặc **Koyeb** — KHÔNG cần Docker, KHÔNG cần thẻ Visa, tắt laptop xe ESP32-S3 vẫn gọi nhạc + hiển thị lời `.lrc` 24/7!

## Đưa lên Render.com miễn phí trong 3 bước

1. **Đẩy thư mục `cloud_music_server/` lên 1 repo GitHub** (Public hoặc Private đều được).
2. **Tạo Web Service miễn phí trên [render.com](https://render.com):**
   - Bấm **New +** → **Web Service** → chọn repo GitHub vừa tạo.
   - **Runtime:** `Python 3` *(không chọn Docker)*
   - **Root Directory:** `cloud_music_server` *(nếu bạn đẩy cả thư mục cha; để trống nếu đẩy riêng 4 file bên trong)*
   - **Build Command:** `pip install -r requirements.txt`
   - **Start Command:** `uvicorn server:app --host 0.0.0.0 --port $PORT`
   - **Instance Type:** chọn **Free ($0/month)**
   - Kéo xuống **Environment Variables** → bấm **Add Environment Variable**:
     - `MCP_ENDPOINT` = dán nguyên chuỗi `wss://api.xiaozhi.me/mcp/?token=...` từ trang `xiaozhi.me`
     - *(Tuỳ chọn)* `YOUTUBE_API_KEY` = khóa YouTube Data API v3 nếu muốn tìm nhanh hơn.
   - Bấm **Create Web Service** → đợi ~2 phút có link `https://<ten-app>.onrender.com`.
3. **Giữ Server thức 24/7 (không bao giờ ngủ):**
   - Vào [cron-job.org](https://cron-job.org) (miễn phí 100%, không cần thẻ) → **Create Cronjob**:
     - **URL:** `https://<ten-app>.onrender.com/health`
     - **Schedule:** Every `10` minutes → **Create**.

## Nếu dùng Koyeb (tương tự, ngủ sau 1 tiếng)
- Vào [app.koyeb.com](https://app.koyeb.com) → **Create Service** → **GitHub** → chọn repo → chọn **Free Instance** → thêm biến môi trường `MCP_ENDPOINT` → Deploy! (Có sẵn `Procfile` nên Koyeb tự nhận lệnh chạy).

## Gắn vào xe ESP32-S3
Sau khi mở link `https://<ten-app>.onrender.com` thấy 🟢 **Đã kết nối xiaozhi.me Cloud MCP**, chỉ cần nói với xe 1 lần:
> *"Đặt server nhạc thành `https://<ten-app>.onrender.com`"*

Từ đó tắt hẳn laptop đi ngủ, gọi **"Dậy mày, mở bài Lệ Lưu Ly"** là xe tự phát full bài MP3 + chạy lời `.lrc` trên màn hình LCD!
