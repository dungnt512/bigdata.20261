# Phần nhóm cần thao tác và phần chưa kiểm chứng

> **Cập nhật 2026-11-30:** Nội dung dưới đây ghi nhận trạng thái cũ ngày 2026-11-24. Dùng [trạng thái hiện tại](implementation-status.md) và [runbook](runbook.md) để tiếp tục; không coi danh sách cũ là công việc còn thiếu hiện tại.

## Cần nhóm cung cấp trước khi triển khai hệ thống thật

1. Chọn cluster Kubernetes/cloud có thể truy cập: context, namespace được phép dùng, StorageClass/PVC và tài nguyên khả dụng. Khi kiểm tra ngày 2026-11-24, kubectl báo chưa có context. Không gửi mật khẩu trong chat hoặc commit credential.
2. Chuẩn bị Docker hoạt động hoặc build image trên máy/CI có Docker. Phiên kiểm tra báo permission denied tại Docker pipe và không đọc được Docker config. Chưa kết luận Docker daemon đã bật hay chưa.
3. Chọn registry và đăng nhập bằng công cụ cục bộ. Việc tạo tài khoản, thanh toán và cấp quyền cloud cần chủ tài khoản thực hiện.
4. Nếu chạy Spark local: chuẩn bị Python 3.11 và JDK 17 riêng. Khi kiểm tra, Python là 3.13, Java là 25 và chưa có PySpark. Có thể dùng image để tránh thay Java hệ thống.
5. Chốt ngân sách tải/lưu dữ liệu và chạy thử nhỏ trước khi tải 20–60 GB. Xác nhận snapshot, chi phí mạng và tập file nguồn. SHA-256 phải lấy từ nguồn tin cậy hoặc bước khóa nguồn độc lập.

Nhóm không cần tự viết lại code đã có. Khi có môi trường, có thể tiếp tục cấu hình, build, deploy và kiểm thử tự động. Các thao tác cần con người gồm cấp tài khoản/quyền, xác nhận ngân sách và tập luyện thuyết trình.

## Công việc kỹ thuật còn lại

- Build và pin image Spark, Iceberg, PostgreSQL driver; tạo manifests MinIO/Postgres/Spark/Trino/Superset, Secret và persistence; smoke test Spark ghi → Trino đọc.
- Liệt kê và đóng băng manifest thật, upload object storage, tải ít nhất 3 loại thực thể và đo dung lượng/coverage. Downloader local chưa thay thế ingestion Kubernetes.
- Kiểm thử Spark với JSON null/hỏng, khử trùng, xóa dữ liệu và rebuild; đối chiếu bộ tính chuẩn. Đo chất lượng dữ liệu và độ đầy đủ của quan hệ.
- Chạy 8 SQL trên Trino thật, kiểm tra plan và tính đúng; chỉ số OA/chủ đề cần đủ dữ liệu và xét năm chưa hoàn tất.
- Thí nghiệm join strategy, skew, salting, partitioning, tăng dữ liệu, 1 → 2 → 4 worker, fault injection; thu metric và vẽ biểu đồ.
- Dashboard/export Superset; báo cáo, ảnh DAG, số liệu thật, bài trình bày và kiểm tra tái lập độc lập.

## Kết quả đã kiểm tra tại máy

- `python -X utf8 -m unittest discover -s tests -v`: đạt 5 test case. Bao gồm tính xác định của subset, giới hạn byte, mẫu lồng nhau, ID sai loại, tác giả thiếu tổ chức, chọn bản cập nhật mới, rebuild, closure, chống đếm trùng, join quốc gia/lĩnh vực, 8 SQL trên fixture SQLite, SHA-256/CRC và dọn file tải l`python -X utf8 -m etl.local_demo`: chạy 6 truy vấn không phụ thuộc dimension; growth trả rỗng đúng vì fixture chưa đạt ngưỡng 100 bài.
- `python -X utf8 -m compileall -q ingest etl tests`: đạt, chỉ xác minh cú pháp, không chứng minh Spark chạy.
