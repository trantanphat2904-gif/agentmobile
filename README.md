# AgentMobile

Agent harness local-first cho Android/Termux. Server Rust phục vụ giao diện web,
kết nối API chat-completions tương thích OpenAI và chờ người dùng duyệt trước
mỗi lần gọi công cụ.

## MVP hiện tại

- HTTP server chạy trong Termux, chỉ bind `127.0.0.1:8787`.
- Cấu hình API model bằng biến môi trường.
- Công cụ cần duyệt: chạy lệnh trong proot rootfs đã cấu hình, đọc/ghi file,
  xem Git status/diff và tải trang web công khai.
- Công cụ `write_file` chỉ ghi trong workspace. Công cụ `read_file` có thể đọc
  trong workspace hoặc HOME của Termux, nhưng mỗi lần đọc đều phải được duyệt.
- Các lượt chạy chỉ lưu trong bộ nhớ và mất khi tắt server.

## Cài đặt trong Termux

Cài Rust và các công cụ chạy:

```sh
pkg update
pkg install rust proot-distro git
proot-distro install debian
```

Clone/build repo trong Termux rồi cấu hình. Đặt `OPENAI_API_KEY`, không lưu
secret vào source control. `OPENAI_BASE_URL` là API root (server tự nối
`/chat/completions`); `OPENAI_MODEL` là tên model.

```sh
export OPENAI_API_KEY='your-api-key'
export OPENAI_BASE_URL='https://api.openai.com/v1'
export OPENAI_MODEL='your-model'
export AGENTMOBILE_WORKSPACE="$HOME/agent-work"
export AGENTMOBILE_PROOT_ROOTFS="$PREFIX/var/lib/proot-distro/installed-rootfs/debian"
cargo run --release
```

Mở <http://127.0.0.1:8787> bằng trình duyệt trên cùng thiết bị. Giữ server ở
localhost; MVP chưa có đăng nhập/xác thực nhiều người dùng. Dừng server bằng
Ctrl-C.

## Lưu ý an toàn

Mọi lời gọi công cụ từ model đều cần người dùng duyệt rõ ràng. Giao diện hiển
thị công cụ và tham số trước khi duyệt. Lệnh chạy qua `proot` đã cấu hình, với
workspace mount tại `/workspace`; project không dùng tùy chọn `-0` của proot.
Tự cấu hình rootfs và cài các lệnh cần dùng bên trong (ví dụ Git).

**proot không phải ranh giới bảo mật mạnh.** Công cụ không cung cấp cô lập ở
mức kernel; lệnh vẫn chạy dưới Android UID của ứng dụng Termux. Giới hạn đường
dẫn của `read_file`/`write_file` không giới hạn lệnh shell: lệnh được duyệt có
thể đọc hoặc sửa các file khác mà proot truy cập được. Chỉ duyệt lệnh và file
bạn hiểu. Web fetch chặn địa chỉ local/private và không theo redirect.

UI chỉ dành cho localhost. Không expose cổng ra LAN/internet nếu chưa bổ sung
xác thực và security review.
