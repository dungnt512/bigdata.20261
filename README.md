# Scientific Knowledge Lake

Project 4 — OpenAlex, nhóm 3 người.

## Trạng thái thực tế

Đã bổ sung pipeline Spark/Iceberg có quarantine, DQ gate, 8 bảng Gold và registry công bố theo phiên bản; ingestion MinIO; bộ thí nghiệm join/skew/layout/scale/fault; cấu hình Kubernetes và dashboard Superset.

Pilot `run_pilot_003` đã chạy trên Google Kubernetes Engine (GKE) với snapshot OpenAlex ngày 2026-10-14. Pilot dùng khoảng 1,21 GB đầu vào nén gồm Works, Institutions và Topics. Spark đã công bố 1.392.409 Works và 8 bảng Gold trong Iceberg. Trino đọc được kết quả và cả 7 biểu đồ Superset truy vấn thành công.

Minh chứng pilot gồm [báo cáo chất lượng](results/verification/2026-12-03-gke-pilot-003/pipeline-report.json), [dung lượng file Iceberg](results/verification/2026-12-03-gke-pilot-003/iceberg-files.csv) và [bản export dashboard](results/verification/2026-12-03-gke-pilot-003/dashboard-export.zip).

Đã hoàn thành 17 Job và 51 lượt đo trên GKE cho pilot, gồm join, skew, partition, tăng dữ liệu, tăng số worker và phục hồi khi mất executor. [Báo cáo benchmark](results/verification/2026-12-10-gke-benchmarks/benchmark-report.md) kèm số đo từng lượt, execution plan, metric và ảnh Spark UI. Các mức 25%, 50% và 100% đều lấy từ pilot 1,21 GB đầu vào nén. Quy mô 20–60 GB chưa được kiểm chứng.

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
