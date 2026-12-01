# Scientific Knowledge Lake

Project 4 — OpenAlex, nhóm 3 người.

## Trạng thái thực tế

Đã bổ sung pipeline Spark/Iceberg có quarantine, DQ gate, 8 bảng Gold và registry công bố theo phiên bản; ingestion MinIO; bộ thí nghiệm join/skew/layout/scale/fault; cấu hình Kubernetes và dashboard Superset.

Đã kiểm thử Spark/Iceberg thật trong Linux container, luồng MinIO → Spark → Iceberg/JDBC/Postgres → Trino, và 7 chart qua API Superset cùng export ZIP. Chưa triển khai lên Kubernetes, chưa có dữ liệu OpenAlex 20–60 GB, benchmark đa máy hoặc fault injection thật. Xem báo cáo kiểm chứng cập nhật trước khi sử dụng kết quả.

```powershell
docker build -t scientific-lake:test .
docker run --rm -e RUN_SPARK_TESTS=1 -e SPARK_LOCAL_IP=127.0.0.1 scientific-lake:test
```

- [Nhóm cần làm gì và giới hạn kiểm chứng](docs/HANDOFF.md)
- [Các lỗi trong kế hoạch đã rà soát](docs/review.md)
- [Mô hình dữ liệu](docs/erd.md)
- [Hướng dẫn chạy](docs/setup.md)
- [Đối chiếu với slide môn học](docs/slide-alignment.md)
- [Trạng thái triển khai và bằng chứng kiểm tra](docs/implementation-status.md)
- [Runbook và những bước nhóm cần tự làm](docs/runbook.md)
- [Ma trận thí nghiệm bắt buộc](docs/experiments.md)
- [Google Cloud: dự toán và hướng dẫn từng bước](docs/google-cloud.md)
- [Xử lý review: ingestion OpenAlex thật và join lớn × lớn](docs/review-resolution.md)
- [Kế hoạch gốc](docs/superpowers/plans/2026-11-24-scientific-knowledge-lake.md)

Chưa có số liệu benchmark thực tế; không dùng số liệu fixture làm kết quả dự án.
