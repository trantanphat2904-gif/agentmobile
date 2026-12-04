# AgentMobile

Agent harness local-first cho Android/Termux. Server Rust phục vụ giao diện web
và kết nối API chat-completions tương thích OpenAI.

## MVP hiện tại

- HTTP server chạy trong Termux, chỉ bind `127.0.0.1:8787`.
- Cấu hình API tương thích OpenAI bằng giao diện web hoặc biến môi trường.
- Có thể bật/tắt quyền gọi lệnh, đọc/ghi file, xem Git và tải web trong giao diện;
  có thể chọn duyệt từng thao tác hoặc tự động chạy các công cụ đã bật.
- Chọn đường dẫn project/workspace; hội thoại ghim đường dẫn tại thời điểm tạo.
- Quản lý prompt plugins có thể bật/tắt; plugin bổ sung hướng dẫn, không chạy mã.
- Kết nối GitHub qua GitHub App Device Flow trong trình duyệt để liệt kê repo,
  đọc file và (khi bật quyền ghi riêng) tạo/cập nhật file với commit trên repo.
- File agent được yêu cầu lưu nằm riêng trong
  `$HOME/.config/agentmobile/managed-files/`, không trộn với project.
- Lịch sử hội thoại được lưu thành file riêng, khôi phục hội thoại gần nhất khi
  tải lại trang hoặc khởi động lại server, tiếp tục hội thoại và dừng lượt agent.
- Thao tác Android cơ bản qua Termux:API (xem pin, mở URL, notification, rung);
  quyền này mặc định tắt và từng thao tác vẫn cần duyệt.
- Công cụ gồm: chạy lệnh trong proot rootfs đã cấu hình, đọc/ghi file, xem Git,
  tải trang web công khai và đọc GitHub.
- Công cụ `read_file` và `write_file` chỉ truy cập file trong workspace; file
  bên ngoài workspace, bao gồm HOME của Termux, bị từ chối.

## Cài đặt trong Termux

Cài Rust và các công cụ chạy:

```sh
pkg update
pkg install rust proot-distro git termux-api
proot-distro install debian
```

Để bật điều khiển Android, cài ứng dụng Termux:API cùng nguồn ký với Termux.
Các thao tác có thể bị Android chặn nếu thiếu quyền hệ thống.

Clone/build repo trong Termux rồi chạy server. Mở giao diện và nhập API base
URL, tên model, API key trong mục **Cấu hình AI**. AI config nằm tại
`$HOME/.config/agentmobile/ai-config.json`; GitHub token tại
`$HOME/.config/agentmobile/github-config.json`; project và plugins tại
`$HOME/.config/agentmobile/harness.json`; hội thoại tại
`$HOME/.config/agentmobile/conversations/`; file agent tại
`$HOME/.config/agentmobile/managed-files/`. Trên Termux, thư mục và file chỉ
cấp quyền cho tài khoản Termux. API key không được gửi lại cho trình duyệt.
Không commit các file dữ liệu này vào source control. `OPENAI_BASE_URL` là API
root (server tự nối `/chat/completions`); `OPENAI_MODEL` là tên model. Có thể
đặt ba giá trị bằng biến môi trường thay cho cấu hình trong giao diện khi chưa
có file cấu hình.

```sh
export OPENAI_BASE_URL='https://api.openai.com/v1'
export OPENAI_MODEL='your-model'
export AGENTMOBILE_WORKSPACE="$HOME/agent-work"
export AGENTMOBILE_PROOT_ROOTFS="$PREFIX/var/lib/proot-distro/containers/debian/rootfs"
cargo run --release
```

Mở <http://127.0.0.1:8787> bằng trình duyệt trên cùng thiết bị. Giữ server ở
localhost; MVP chưa có đăng nhập/xác thực nhiều người dùng. Cấu hình qua giao
diện được lưu trong file cấu hình; lịch sử hội thoại được lưu sau mỗi thay đổi.
Dừng server bằng Ctrl-C.

## Lưu ý an toàn

Mặc định mọi lời gọi công cụ từ model đều cần người dùng duyệt rõ ràng. Có thể
bật chế độ tự động để chạy các công cụ đã được bật trong cấu hình AI mà không
hỏi từng lần. Lệnh chạy qua `proot` đã cấu hình, với
workspace mount tại `/workspace`; project không dùng tùy chọn `-0` của proot.
`proot` chỉ cung cấp rootfs user-space, không phải sandbox bảo mật mạnh và không
giới hạn kernel/network; không coi đây là ranh giới cô lập như sandbox chuyên
dụng. Tự cấu hình rootfs và cài các lệnh cần dùng bên trong (ví dụ Git).
Một số Android kernel/emulator chặn `ptrace`; trong trường hợp đó PRoot không
thể chạy lệnh và AgentMobile sẽ báo lỗi rõ ràng, không tự chuyển sang chạy lệnh
trực tiếp ngoài PRoot.

Để kết nối GitHub, tạo GitHub App, bật **Device Flow**, cấp Metadata
(read-only) và Contents (read/write), rồi cài app vào các repo cần AgentMobile
quản lý. Nhập App Client ID một lần trong giao diện; không nhập Client Secret.
AgentMobile mở trang GitHub, hiển thị mã xác thực, tự nhận token sau khi bạn
chấp thuận và tự làm mới token hết hạn. Access/refresh token được lưu riêng tại
`$HOME/.config/agentmobile/github-config.json`, không gửi cho model. Quyền đọc
và ghi của agent vẫn được bật/tắt riêng trong giao diện. Tạo repo mới trên
GitHub trước; AgentMobile có thể thêm/cập nhật file và commit, nhưng chưa xóa
file/repo, tạo issue/PR hoặc đăng bài mạng xã hội.
Web tool hiện tải trang công khai theo URL, chưa chạy Chromium hay tương tác
JavaScript/login trong browser nền.

**proot không phải ranh giới bảo mật mạnh.** Công cụ không cung cấp cô lập ở
mức kernel; lệnh vẫn chạy dưới Android UID của ứng dụng Termux. Giới hạn đường
dẫn của `read_file`/`write_file` không giới hạn lệnh shell: lệnh được duyệt có
thể đọc hoặc sửa các file khác mà proot truy cập được. Chỉ duyệt lệnh và file
bạn hiểu. Web fetch chặn địa chỉ local/private và không theo redirect.

UI chỉ dành cho localhost. Không expose cổng ra LAN/internet nếu chưa bổ sung
xác thực và security review.
