# Hướng dẫn chạy, triển khai và phần nhóm cần tự thao tác

Ngày cập nhật: 2026-11-30. Đọc cùng `implementation-status.md` để phân biệt phần đã chạy với phần chỉ mới chuẩn bị cấu hình.

## 1. Những thao tác cần nhóm cung cấp

| Việc | Vì sao cần nhóm | Kết quả cần có |
|---|---|---|
| Chọn cluster hoặc cấp kubeconfig/context | Chưa có Kubernetes context trong phiên; cloud có thể cần tài khoản và thanh toán | Context, namespace lake, StorageClass, CPU/RAM và quyền tạo workload/PVC |
| Chọn registry và đăng nhập trên máy | Registry thuộc tài khoản nhóm | Registry path và quyền push/pull cho cluster |
| Chốt ngân sách và phạm vi OpenAlex | Chưa được chốt dung lượng, snapshot, nhóm lĩnh vực/năm và chi phí quét dimensions | Inventory khóa phiên bản, tập Works và các thực thể liên quan |
| Chốt mục tiêu hiệu năng sau pilot | Không thể suy ngưỡng từ fixture nhỏ | Batch duration, p95 query, recovery time và phạm vi dữ liệu đo |
| Kiểm tra giao diện, export và diễn tập | Cần nhóm xác nhận dashboard dễ hiểu và tự bảo vệ được | Dashboard export, ảnh DAG, báo cáo, video và bài trình bày |

Không gửi mật khẩu trong chat. File secret sinh trong `data/` đã bị gitignore. Không cần thay Java/Python hệ thống để chạy Docker.

## 2. Chạy lại bộ kiểm thử đã thực hiện

Từ thư mục gốc dự án, PowerShell:

```powershell
docker build -t scientific-lake:test .
docker run --rm --mount "type=bind,source=$($PWD.Path),target=/app" -e RUN_SPARK_TESTS=1 -e SPARK_LOCAL_IP=127.0.0.1 -e EVIDENCE_DIR=/app/results/local/integration -e PYTHONWARNINGS=ignore::ResourceWarning scientific-lake:test python -m unittest discover -s tests -v
```

Bộ này chạy Spark 3.5.7/Java 17/Python 3.11/Iceberg 1.8.1 thật, dùng Hadoop catalog local trong container để kiểm tính đúng. Nó kiểm thử DQ, quarantine, Gold, chạy lại, từ chối công bố dữ liệu lỗi, 5 cấu hình join và 3 layout. Không thay thế kiểm thử JDBC/S3/Trino bên dưới.

Dockerfile có entrypoint Kubernetes lấy từ tag Spark 3.5.7 chính thức. MinIO được build từ source chính thức vì các image công khai đã thử không còn tải được; không dựa vào một mirror bên thứ ba chưa kiểm chứng.

## 3. Smoke test storage và serving

```powershell
.venv/Scripts/python.exe -m infra.render_smoke
docker compose --env-file data/smoke.env -p scientific-lake-smoke -f infra/compose.smoke.yaml up --build --abort-on-container-exit --exit-code-from smoke
```

Lệnh đầu cần PyYAML; trên máy này đã có trong `.venv`. Nếu máy khác chưa có môi trường Python, có thể chạy công cụ render bằng image đã build:

```powershell
docker run --rm --mount "type=bind,source=$($PWD.Path),target=/app" scientific-lake:test python -m infra.render_smoke
```

Smoke dùng credential ngẫu nhiên trong `data/smoke.env`, không mở cổng ra host. Nó kiểm tra conditional upload, đọc raw bằng S3A, ghi Iceberg/JDBC/Postgres và đọc bằng Trino. Bản mở rộng còn chạy pipeline 4 thực thể, DQ, Gold và publication rồi đọc bảng hợp tác qua Trino.

Kết quả: `results/local/storage-smoke.json`; log: `results/local/storage-smoke.log` hoặc `storage-pipeline-smoke.log`. Kết thúc kiểm thử:

```powershell
docker compose --env-file data/smoke.env -p scientific-lake-smoke -f infra/compose.smoke.yaml down
```

Compose này chỉ phục vụ kiểm thử tích hợp trên một máy. Bài nộp vẫn cần Kubernetes hoặc cloud và thí nghiệm phân tán.

## 4. Chuẩn bị dữ liệu thật trước khi tải lớn

Bộ bắt buộc hiện là Works + Institutions + Topics; Authors tùy chọn. CLI dưới đọc manifest công khai, chọn file Works có seed, lấy toàn bộ Institutions/Topics và sinh inventory có giới hạn tổng dung lượng. CLI chỉ tải metadata, chưa tải dataset. Chạy từ repo root:

```powershell
.venv/Scripts/python.exe -m ingest.lock --works-gb 1 --max-total-gb 1.5 --seed 42 --output data/locked.json
```

Không ghi đè locked manifest khi đã dùng ingest; dùng tên mới cho mỗi lần chọn nguồn. Nguồn hiện hành là `data/jsonl/<entity>/manifest.json`, không dùng đường dẫn flat cũ. `--works-gb` tính GB nén thập phân riêng Works; `--max-total-gb` bao gồm dimension. CLI giữ bản metadata nguồn ở file `.sources.json` kề manifest. Chọn theo file có thể thiên lệch; không mặc nhiên đại diện toàn bộ OpenAlex.

Manifest ingestion là JSON có dạng:

```json
{
  "snapshot": "replace-with-frozen-source-version",
  "objects": [
    {
      "entity": "works",
      "key": "openalex/SNAPSHOT/works/part_000.gz",
      "url": "https://SOURCE/EXACT_OBJECT.gz",
      "size": 123,
      "record_count": 1
    }
  ]
}
```

Ví dụ trên chỉ minh họa cấu trúc; dùng CLI để lấy URL/size/record_count thật và đủ ba entity. Manifest OpenAlex không có SHA-256: downloader kiểm content_length, gzip CRC và số dòng rồi tự tính SHA-256 trong lần tải đầu, ghi hash vào resolved manifest và metadata raw. Hash tự tính là fingerprint của bản đã nhận, không phải chữ ký xác thực từ nhà cung cấp. Nếu có SHA-256 độc lập, vẫn có thể cung cấp thêm để đối chiếu. Mỗi object tối đa 5 GB vì uploader dùng conditional PUT đơn.

`ingest.run` HEAD raw trước khi tải. Nếu size, fingerprint nguồn, record_count và hash metadata khớp thì skip ngay, không GET lại nguồn. Nếu chưa có, nó tải/kiểm file, PUT với `IfNoneMatch=*`, kiểm metadata rồi xóa staging. Retry/backoff/jitter chỉ áp dụng lỗi tạm thời; lỗi dữ liệu hoặc collision dừng ngay. Chưa hỗ trợ tiếp tục giữa chừng một file. Skip tin cậy metadata raw nên cần giới hạn quyền ghi bucket.

Resolved manifest có `entities` chứa danh sách URI chính xác và `objects` chứa URI/size/hash. Pipeline kiểm tra inventory khớp đường dẫn và size nguồn. Gzip/hash đã kiểm tại ingestion; pipeline không hash lại toàn bộ raw để tránh đọc kép hàng chục GB.

## 5. Triển khai Kubernetes — nhóm cần cấp cluster trước

Các manifest hiện là cấu hình chuẩn bị, chưa được apply lên Kubernetes. Có thể cần điều chỉnh StorageClass, registry pull secret, tài nguyên, image architecture và network policy theo cluster. PVC mặc định yêu cầu 250 GiB cho MinIO, 10 GiB Postgres, 10 GiB evidence; đây là cấu hình ban đầu, không phải mức bắt buộc của đề.

Stack này dùng một MinIO và một Postgres có PVC; xử lý phân tán bằng nhiều Spark executor và Trino worker. Chưa có HA cho storage/catalog. Thử lỗi bắt buộc nhắm executor, không suy rộng thành chịu được lỗi toàn hệ thống.

Tạo cấu hình riêng bằng image kiểm thử, thay các giá trị minh họa:

```powershell
docker run --rm --mount "type=bind,source=$($PWD.Path),target=/app" scientific-lake:test python -m infra.render --registry ghcr.io/YOUR_TEAM --run-id pilot_001 --code-version YOUR_COMMIT
docker tag scientific-lake:test ghcr.io/YOUR_TEAM/scientific-lake:2026-11-30
docker tag scientific-lake-minio:2025-10-15 ghcr.io/YOUR_TEAM/scientific-lake-minio:2025-10-15
docker push ghcr.io/YOUR_TEAM/scientific-lake:2026-11-30
docker push ghcr.io/YOUR_TEAM/scientific-lake-minio:2025-10-15
```

Nhóm tự đăng nhập registry bằng công cụ cục bộ trước khi push. Nếu chưa có image MinIO, build `docker build -f infra/Dockerfile.minio -t scientific-lake-minio:2025-10-15 .`.

Kiểm tra context đúng rồi mới apply:

```powershell
kubectl config current-context
kubectl create namespace lake
kubectl apply -f data/lake-credentials.secret
kubectl apply -f data/rendered/stack.yaml
kubectl apply -f data/rendered/trino.yaml
kubectl -n lake get pods,pvc
```

Nếu namespace đã tồn tại, bỏ qua lệnh create. Chờ PVC Bound và deployment Ready; không chạy Job khi dịch vụ nền chưa sẵn sàng. Credential local không đổi khi render lại; không xóa file secret rồi sinh mật khẩu khác cho Postgres đã có dữ liệu.

Ingestion:

```powershell
kubectl -n lake create configmap lake-locked-input --from-file=locked.json=data/locked.json
kubectl apply -f data/rendered/ingest-job.yaml
kubectl -n lake wait --for=condition=complete job/lake-ingest --timeout=3600s
kubectl -n lake logs job/lake-ingest
```

Job lưu resolved manifest vào bucket results, key `manifests/<run-id>.json`. Tải manifest đó bằng S3 client của nhóm, lưu thành `data/manifest.json`; manifest không chứa credential. Với inventory lớn vượt giới hạn ConfigMap, mount manifest từ PVC hoặc bake manifest vào image, không nhồi hàng MB vào ConfigMap.

```powershell
kubectl -n lake create configmap lake-input --from-file=manifest.json=data/manifest.json
kubectl apply -f data/rendered/pipeline-job.yaml
kubectl -n lake wait --for=condition=complete job/lake-pipeline-pilot-001 --timeout=3600s
```

Pipeline tạo schema `run_pilot_001`. Mỗi lần chạy/backfill dùng run ID mới; không sửa bảng đã công bố. Nếu lỗi, xem `dq_report` và các bảng `quarantine_*` trong schema ứng viên; bản lỗi không xuất hiện trong `iceberg.control.publications`.

Trino kiểm tra:

```sql
SELECT * FROM iceberg.control.publications ORDER BY published_at DESC;
SELECT * FROM iceberg.run_pilot_001.dq_report;
SELECT * FROM iceberg.run_pilot_001.gold_04_collaboration;
```

Chọn đúng schema đã công bố cho toàn bộ truy vấn/dashboard. Không tự trỏ từng bảng vào một bản “latest” khác nhau. Registry công bố là một commit; các bảng trong schema là bất biến theo quy ước pipeline. Tránh ghi thủ công vào schema đã công bố.

## 6. Dashboard Superset

Build/push image `infra/Dockerfile.superset`, tag đúng template. Tạo database metadata riêng `superset` trong Postgres trước khi chạy `superset-init`; không dùng các bảng catalog Iceberg làm metadata Superset. Ví dụ lệnh chạy một lần:

```powershell
kubectl -n lake exec deployment/postgres -- sh -c 'createdb -U "$POSTGRES_USER" superset'
kubectl apply -f data/rendered/superset.yaml
kubectl -n lake wait --for=condition=complete job/superset-init --timeout=600s
kubectl -n lake exec deployment/superset -- python /app/infra/dashboard.py --schema run_pilot_001
kubectl -n lake port-forward deployment/superset 8088:8088
```

Không chạy lại create-admin hoặc createdb nếu đã tạo thành công. Tài khoản là `student`; mật khẩu ở file secret local. Script dashboard tạo 7 dataset/biểu đồ dạng bảng theo một phiên bản công bố và giữ nguyên chỉnh sửa nếu dashboard đã tồn tại.

Nhóm cần kiểm tra trình duyệt, đổi kiểu hiển thị theo `analytics/dashboard.json`, thêm filter năm/lĩnh vực/quốc gia thích hợp, đo thời gian tải và export dashboard. Không cộng tỷ lệ OA giữa các năm; dùng tỷ lệ từ tổng numerator/denominator nếu tổng hợp lại. Không so sánh năm đang dở với cả năm trước mà thiếu chú thích.

## 7. Chạy thí nghiệm bắt buộc

Xem `experiments.md`. Dùng `data/rendered/benchmark-job.yaml` cho một cấu hình mỗi Spark application. Đổi tên Job, label, variant và SPARK_WORKERS cho mỗi run; không chạy đè cùng label.

Kết quả plan/JSONL ở PVC `lake-evidence`, event log ở results/spark-events. Giữ PVC hoặc copy evidence ra trước khi xóa Job/pod. Chạy tuần tự nếu PVC là ReadWriteOnce. Không xóa namespace/PVC chỉ để dọn một lượt test.

## 8. Giới hạn kiểm chứng

Kiểm thử container nhỏ chứng minh tính tích hợp và tính đúng trên fixture. Nó chưa chứng minh tốc độ ở 20–60 GB, khả năng phân tán trên nhiều máy, phục hồi executor, cấu hình Kubernetes chạy được trên cluster của nhóm hoặc tính dễ dùng của dashboard trong trình duyệt. Những hạng mục này cần được đo và cập nhật vào báo cáo trước khi nộp.
