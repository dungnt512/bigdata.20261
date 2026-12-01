# Grain và quan hệ

Grain là ý nghĩa của một dòng dữ liệu trong mỗi bảng.

Silver và Gold của một lượt chạy nằm cùng namespace `lake.run_<run_id>`. Mỗi `quarantine_<entity>` giữ bản gốc, source file và lý do lỗi; `dq_report` lưu báo cáo JSON. `lake.control.publications` chỉ chứa lượt đã qua kiểm tra, kèm hash manifest, phiên bản code và snapshot ID. Đây là quy ước công bố nhiều bảng theo phiên bản, không phải giao dịch ghi nhiều bảng nguyên tử.

```mermaid
erDiagram
 works ||--o{ work_authors : has
 authors ||--o{ work_authors : writes
 work_authors ||--o{ work_author_institutions : affiliates
 institutions ||--o{ work_author_institutions : hosts
 works ||--o{ work_topics : classified
 topics ||--o{ work_topics : describes
 works ||--o{ work_references : cites
```

| Bảng | Grain / khóa duy nhất |
|---|---|
| works | Một work_id |
| authors / institutions / topics | Một ID của loại thực thể tương ứng |
| work_authors | (work_id, author_id); giữ cả tác giả thiếu tổ chức |
| work_author_institutions | (work_id, author_id, institution_id); không có affiliation giả null |
| work_topics | (work_id, topic_id) |
| work_references | (work_id, referenced_work_id); đầu đích có thể ngoài subset |

ID giữ tiền tố để tránh nối nhầm loại. ID của field có cấu trúc khác nên không ép qua quy tắc ID của topic hoặc thực thể khác.

Sản lượng tổ chức/quốc gia dùng full counting: khử trùng cặp công trình–tổ chức hoặc công trình–quốc gia trước khi tính tổng. Citation closure là tỷ lệ cạnh tham chiếu có đầu đích trong subset, không phải độ đầy đủ của toàn bộ mạng trích dẫn.
