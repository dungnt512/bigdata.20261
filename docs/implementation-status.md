# Trạng thái triển khai và kiểm chứng

> **Cập nhật 2026-12-11:** Đã hoàn thành 17 Job và 51 lượt đo trên GKE, gồm thử mất executor trong lúc join. Spark hoàn tất với digest khớp lượt đối chứng. Xem [báo cáo và minh chứng benchmark](../results/verification/2026-12-10-gke-benchmarks/benchmark-report.md). Phạm vi đo là pilot 1,21 GB đầu vào nén.

> **Cập nhật 2026-12-04:** Pilot `run_pilot_003` đã chạy trên GKE với Works, Institutions và Topics. Trino đọc được bảng Iceberg và 7 biểu đồ Superset đã qua kiểm tra API. Xem [minh chứng trên GKE](../results/verification/2026-12-03-gke-pilot-003). Các mục có ngày cũ bên dưới ghi lại quá trình kiểm thử cục bộ trước khi triển khai pilot.

> **Cập nhật 2026-12-01:** Xem [kết quả xử lý review](review-resolution.md). Bộ bắt buộc đổi thành Works/Institutions/Topics, SHA-256 được tự tính khi ingest, có CLI khóa manifest, skip trước download, fault lookup theo driver UID và benchmark self-join lớn × lớn. Gold hiện kiểm invariant độc lập, không tính lại toàn bộ SQL để exceptAll.

Cập nhật: 2026-11-30. Đây là trạng thái hiện tại, thay cho danh sách công việc còn thiếu ngày 2026-11-24. Không coi số liệu fixture là kết quả nghiên cứu OpenAlex.

## Phần đã bổ sung

| Hạng mục | Triển khai | Kiểm chứng |
|---|---|---|
| Ingestion raw | `ingest/run.py`: manifest khóa nguồn, gzip/SHA-256, conditional PUT, skip/collision, retry/backoff/jitter, staging giới hạn từng file | Unit test với client giả; conditional upload và đọc raw đã chạy trên MinIO thật |
| Silver và quan hệ | `pipeline.py`: Works/Institutions/Topics bắt buộc, Authors tùy chọn; các bảng nối giữ tác giả thiếu tổ chức | Spark/Iceberg thật; đã chạy cả có và không có Authors |
| DQ và cách ly | Bản ghi lỗi giữ raw JSON, source file, lý do; báo cáo bền vững; chặn công bố theo reject fraction, coverage, duplicate và Gold mismatch | Candidate lỗi bị từ chối; registry không chứa candidate lỗi |
| Gold | 8 bảng Iceberg; invariant tổng công bố, OA denominator và k(k−1)/2 từ Silver | Fixture đúng qua gate; SQL hợp tác cố ý nhân đôi kết quả bị chặn công bố |
| Công bố theo phiên bản | Schema mới mỗi run; registry lưu hash manifest, code version và snapshot ID của các bảng | Hai run cùng input cho cùng kết quả; run ID trùng bị từ chối; schema bị DQ lỗi không công bố |
| Join/skew/layout | Benchmark SMJ/BHJ/SHJ/AQE/salting; mẫu hash theo Works; ba layout none/year/year+bucket | 5 cấu hình join và 3 layout chạy thật, output digest khớp nhau trên fixture; salting so multiset với duplicate/null |
| Metric | Event-log parser theo job group và stage: shuffle local/remote, spill, task duration, peak task memory | Unit test và event log Spark thật; không gán zero cho metric chưa có |
| Storage/catalog/SQL | Spark S3A + Iceberg S3FileIO + JDBC catalog Postgres + Trino 476 | Smoke 3 dòng, tổng ID 6; bản mở rộng chạy 4 thực thể → DQ → Gold → publication → Trino đọc đúng bảng hợp tác |
| Dashboard | Superset 4.1.2, metadata DB Postgres riêng, Trino driver, bootstrap 7 dataset/chart dạng bảng, export ZIP | HTTP dashboard 200; cả 7 chart truy vấn qua API thành công; đã export ZIP trên stack thật dùng fixture |
| Kubernetes/CI | Namespace, RBAC, PVC, MinIO/Postgres/Trino, pipeline/ingest/benchmark Job, Superset; CI test Linux | YAML parse và kiểm tra phạm vi RBAC đạt; chưa apply lên cluster. CI đã viết nhưng chưa chạy trên GitHub |

## Bằng chứng trên máy

- `results/local/linux-integration.log`: kết quả bộ unittest, gồm kiểm thử Spark/Iceberg; các lượt kiểm tra gần nhất đạt 15 test case.
- `results/local/integration/*.plan.txt`: initial/final physical plan sau action.
- `results/local/integration/*.jsonl`: runtime và digest của fixture; chỉ dùng xác minh công cụ.
- `results/local/integration/event-metrics.json`: shuffle/spill/task metric trích từ Spark event log.
- `results/local/integration/pipeline-report.json`: input, reject, dedup, coverage, citation closure và trạng thái công bố.
- `results/local/storage-smoke.json`, `storage-pipeline-smoke.log`: tích hợp MinIO/S3A/JDBC/Postgres/Trino và pipeline.
- `results/local/dashboard-check.json`, `dashboard-export.zip`: kiểm tra API và export Superset.
- `results/verification/`: bản sao bằng chứng nhỏ để lưu cùng repository; không bao gồm credential hoặc raw input.

Docker và runtime kiểm thử đã build/chạy trên máy này. Python 3.11, JDK 17 và dependency được chuẩn bị riêng trong `.tools`/`.venv`, không thay Python/Java hệ thống. Spark chạy trực tiếp trên Windows đã gặp thiếu Hadoop native tools; đường kiểm thử dùng Linux container đã chạy được.

## Ngưỡng DQ hiện tại và ý nghĩa

- Reject fraction tối đa mặc định 1%; fixture cố tình có lỗi dùng 2% trong test. Không tự tăng ngưỡng chỉ để một dataset xấu qua được.
- Dimension coverage tối thiểu 99% trên ID mà tập Works cần; phải có dữ liệu dimension thực sự được chọn. Thiếu bản ghi dimension không được âm thầm biến thành join đầy đủ.
- Duplicate theo business key và Gold mismatch: phải bằng 0.
- Citation closure được báo cáo, không dùng ngưỡng 10% tùy tiện để đánh trượt subset. Hợp tác tổ chức là graph-like analysis chính.
- Kiểm tra size tại pipeline không thay thế xác minh SHA-256 ở ingestion. Raw phải được phân quyền để không bị sửa bởi writer không tin cậy.

Ngưỡng 1%/99% là chính sách khởi đầu của dự án, không phải quy định của slide/đề. Nhóm cần giải thích và điều chỉnh dựa trên khảo sát nguồn.

## Những gì chưa được chứng minh

1. Chưa có kubeconfig/context để apply manifest. Chưa chứng minh RBAC, PVC, image pull, networking và executor scheduling trên cluster của nhóm.
2. Chưa tải/chạy tập OpenAlex thật khoảng 20–60 GB; chưa chốt snapshot/subset và chi phí dimension scan.
3. Chưa có số đo scale-out 1 → 2 → 4 executor trên cluster, tăng dữ liệu, skew thật hoặc partition pruning trên workload lớn. Công cụ đã có, kết quả thực nghiệm còn phải chạy.
4. Chưa xóa executor thật giữa một join phân tán; chỉ kiểm logic chọn đúng pod và công cụ đối soát. Không tuyên bố khả năng phục hồi đã được chứng minh.
5. Dashboard hiện là bản khởi đầu dạng bảng trên fixture. Chưa kiểm tra trực quan trong trình duyệt, native filters, biểu đồ cuối cùng và độ trễ trên dữ liệu thật.
6. Chưa có báo cáo/slide/video/bảo vệ cuối kỳ hoặc người ngoài tự dựng lại trên cluster mới.

Stack dùng một MinIO và một Postgres; không có HA cho hai thành phần này. Dữ liệu được công bố bằng registry theo phiên bản; đó không phải giao dịch ghi nhiều bảng nguyên tử hoặc tuyên bố exactly-once toàn hệ thống.

## Việc nhóm cần làm tiếp

Đọc [runbook](runbook.md) để cấp môi trường, chuẩn bị manifest thật và chạy thử. Đọc [ma trận thí nghiệm](experiments.md) để thu bằng chứng đúng yêu cầu Project 4. Các mốc tuần của kế hoạch gốc vẫn có thể dùng, nhưng không đánh dấu hoàn thành thí nghiệm chỉ vì đã viết script.
