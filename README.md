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

## Cập nhật 2026-12-13: subset dense, phân tích đồ thị, dashboard mới

Lần chạy `run_dense_001` trên GKE (snapshot 2026-10-14): 2.242.636 công trình, 62.307 tổ chức, 6.782.048 cặp hợp tác, 33,5 triệu cạnh trích dẫn. Bằng chứng nằm trong [results/verification/2026-12-13-gke-dense-001](results/verification/2026-12-13-gke-dense-001) (`summary.json`, `evidence/`, `analytics/`, `dashboard/`, `logs/`, `runner.jsonl`).

- **Chọn subset dense**: `python -m ingest.lock --strategy dense --works-gb 5 --max-total-gb 6 --seed 42` chọn tệp Works có từ 2.000 byte nén/bản ghi và từ 1.000 bản ghi trở lên, chỉ dựa trên manifest. `python -m ingest.profile` phân tầng snapshot và thăm dò bằng HTTP Range.
- **Pipeline**: không cache dòng JSON gốc của bản ghi hợp lệ; gọi Iceberg `rewrite_data_files` trước khi công bố (`--compact-target-mb`, mặc định 128) và đối chiếu số dòng.
- **Đồ thị**: `analytics/graph.py` tính PageRank hợp tác tổ chức và PageRank trích dẫn (`--citation-scope open|induced`) với ba chế độ checkpoint (`none|local|reliable`). Khi chạy lại cùng cấu hình, Job tái sử dụng các bảng `graph_*` đã ghi và đăng ký snapshot trong `lake.control.derived` sau khi đủ bảng đầu ra. Dashboard dùng các bảng đồ thị đã đăng ký.
- **Dashboard**: `analytics/dashboard.json` và `infra/dashboard.py` dựng 15 biểu đồ (KPI, bản đồ, mạng hợp tác, heatmap, bảng) cho mọi schema đã công bố.
- **Hạ tầng**:
  - `cloudbuild.yaml` dựng image, chạy kiểm thử rồi đẩy image bằng Cloud Build.
  - `infra/source_version.py` sinh digest mã nguồn.
  - `infra/code_configmap.py` gắn mã nguồn qua ConfigMap khi không đẩy được image.
  - `infra/gke_jobs.py` sinh manifest Job; `--extra-conf` truyền các tham số thí nghiệm như `spark.locality.wait=0`.
  - `infra/launch.py` nhận thêm `SPARK_EXECUTOR_CORES`, `SPARK_DRIVER_MEMORY`, `SPARK_EXTRA_CONF`. Heap driver tối đa 2 GiB khi Pod giới hạn 3 GiB.
- **Kết quả thí nghiệm chính**:
  - Join: AQE nhanh hơn 60% so với SMJ.
  - Lineage: không checkpoint thì 8 vòng PageRank mất 1.004 s, so với khoảng 110 s khi có checkpoint.
  - Chịu lỗi: checkpoint `reliable` sống sót khi mất executor, còn `local` thì thất bại.
  - Scale-out: 4 worker chậm hơn 2 worker vì delay scheduling dồn task vào một executor; đặt `spark.locality.wait=0` thì speedup ở 4 worker đạt 3,58×.
