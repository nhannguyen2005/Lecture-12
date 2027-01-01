# INT1405 — Hệ thống Phân tán | Bài tập Chương 12 (Lecture 12)

---

## (A) Thông tin hành chính

- **Trường / Khoa**: Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh (PTITHCM)
- **Môn học phần**: `INT1405` — Hệ thống Phân tán
- **Thông tin sinh viên**:
  - **Mã sinh viên**: `N23DCCN178`
  - **Họ và tên**: Nguyễn Trọng Nhân
  - **Email do trường cung cấp**: `n23dccn178@student.ptithcm.edu.vn` *(cung cấp theo quy định vì tài khoản GitHub tạo repository sử dụng email cá nhân)*
- **Đường dẫn Git Repository**: `https://github.com/nhannguyen2005/Lecture-12`

---

## (B) Thông tin bài tập

### 1. Mô tả bài tập (Chương 12 — Lecture 12)

- **Chủ đề**: `Distributed File System (NFS/HDFS) Simulator`
- **Lĩnh vực / Công nghệ**: `Python, Java, or Go (Sockets)`
- **Yêu cầu đề bài**:
  > Socket-based VFS/Metadata Server and 3 Clients implementing NFS file handles, Close-to-Open TTL, and HDFS 2x chunks.
- **Sản phẩm yêu cầu**:
  > Server & client source code, RPC interaction console trace, design report.
- **Tiêu chí đánh giá (Rubric)**:
  - **NFS File Handle & RPC VFS Lookup Implementation (30%)**: Opaque file handle generation and VFS path lookup table.
  - **Close-to-Open Caching & TTL Attribute Validation (30%)**: Client caching with `mtime` TTL expiration and cache invalidation.
  - **HDFS Chunk Slicing & Replication Recovery (25%)**: 2x chunk replication across simulated DataNodes and failure recovery.
  - **Code Quality, Documentation & Design Report (15%)**: Clean socket architecture, trace logs, and concise report.

---

### 2. Kiến trúc hệ thống tệp phân tán (Socket NFS/HDFS)

> Báo cáo thiết kế chi tiết xem tại **[DESIGN_REPORT.md](DESIGN_REPORT.md)**.

```mermaid
flowchart LR
    C1["Client-1\n(TTL Cache + Close-to-Open)"]
    C2["Client-2\n(TTL Cache + GETATTR)"]
    C3["Client-3\n(Write Flush on Close)"]

    subgraph Server["TCP Socket VFS / NameNode Server (dfs_server.py)"]
        VFS["VFS Path Table +\nHMAC Opaque File Handles"]
        NN["HDFS Chunk Manager\n(32B Chunks, 2x Replication)"]
        DN1[("DataNode DN1")]
        DN2[("DataNode DN2")]
        DN3[("DataNode DN3")]
        VFS --> NN
        NN --> DN1
        NN --> DN2
        NN --> DN3
    end

    C1 <-->|"TCP Framed RPC"| VFS
    C2 <-->|"TCP Framed RPC"| VFS
    C3 <-->|"TCP Framed RPC"| VFS
```

- **NFS Opaque File Handle & VFS**: Ánh xạ đường dẫn sang `inode` qua bảng VFS và sinh handle mờ được ký HMAC-SHA256 (`Base64(fsid:inode:generation:sig)`), từ chối handle giả mạo bằng lỗi `ESTALE`.
- **Close-to-Open Caching & TTL**: Client lưu cache kèm `mtime` trong cửa sổ `attr_ttl` (`HIT_TTL` = 0 RPC); khi hết TTL gửi `GETATTR(handle)` so sánh `mtime` để quyết định `REVALIDATED` hoặc `INVALIDATED_REFETCH`.
- **HDFS 2x Chunks & Recovery**: Cắt file thành chunk 32 byte nhân bản `2x` trên 3 DataNode (`DN1`, `DN2`, `DN3`); khi `DN1` gặp sự cố, lệnh đọc tự động chuyển sang bản sao sống (`DN2`/`DN3`) và `HEAL_REPLICATION` sao chép phục hồi lại đủ hệ số `2x`.

---

### 3. Cấu trúc mã nguồn

| Tệp | Mô tả |
|---|---|
| `dfs_server.py` | Máy chủ TCP Socket VFS/Metadata (`LOOKUP`, `CREATE_OR_WRITE`, `GETATTR`, `READ`, `FAIL_DATANODE`, `HEAL_REPLICATION`), ký HMAC handle mờ và quản lý 3 DataNode nhân bản 2x. |
| `dfs_client.py` | Trình khách TCP Socket cài đặt Close-to-Open flush, TTL cache và vô hiệu hóa cache theo `mtime`. |
| `main.py` | Khởi chạy server và 3 client thật (`Client-1`, `Client-2`, `Client-3`) diễn tập đủ 4 giai đoạn kèm RPC trace. |
| `DESIGN_REPORT.md` | Báo cáo thiết kế giao thức socket, NFS handle, Close-to-Open TTL và HDFS 2x recovery. |
| `test_dfs.py` | Bộ kiểm thử tự động qua TCP socket thật (3 test cases). |
| `screenshots/run-demo.png` | Ảnh chụp màn hình kết quả chạy thực tế. |

---

### 4. Hướng dẫn cài đặt và chạy chương trình

#### Yêu cầu môi trường
- **Python `>= 3.10`** (đã kiểm thử trên **Python 3.13.9**), **không cần thư viện ngoài**.

#### Các bước thực thi
```bash
# 1. Clone repository
git clone https://github.com/nhannguyen2005/Lecture-12.git
cd Lecture-12

# 2. Chạy trình mô phỏng DFS Server + 3 TCP Clients
python main.py

# 3. Chạy bộ kiểm thử tự động qua TCP socket
python -m unittest discover -v
```

---

### 5. Ảnh chụp màn hình minh chứng chương trình đã chạy

![Lecture 12 Demo & Test Output](screenshots/run-demo.png)

