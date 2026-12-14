# Scientific Knowledge Lake

Bài tập lớn học phần **Lưu trữ và xử lý dữ liệu lớn (IT4931)**, Đại học Bách khoa Hà Nội, nhóm 15. Project 4: phân tích dữ liệu học thuật OpenAlex.

Hệ thống nạp một tập con của OpenAlex (công trình, tổ chức, chủ đề), làm sạch và kiểm tra chất lượng bằng Spark, lưu thành bảng Iceberg theo từng phiên bản, rồi cho phép truy vấn bằng Trino và xem trên dashboard Superset. Toàn bộ chạy trên Google Kubernetes Engine (GKE).

Kết quả của lần chạy chính `run_dense_001` gồm 2.242.636 công trình, 62.307 tổ chức, 6,78 triệu cặp hợp tác và 33,5 triệu cạnh trích dẫn. Dashboard có 15 biểu đồ.

## Thành viên và phân công

| Thành viên | MSSV | Phụ trách | Đóng góp |
| --- | --- | --- | --- |
| Nguyễn Tấn Dũng | 20230021 | Nạp dữ liệu OpenAlex vào MinIO; pipeline Spark/Iceberg (Raw → Silver → Gold, cổng chất lượng, quarantine, sổ công bố); triển khai hệ thống lên GKE | 1/3 |
| Trần Quốc Thái | 20230065 | Chọn tập con giàu quan hệ; so sánh chiến lược join và bộ tối ưu join; phân tích kế hoạch thực thi; PageRank mạng hợp tác và mạng trích dẫn | 1/3 |
| Phạm Bảo Yến | 20230077 | Dashboard Superset và các truy vấn phân tích; thí nghiệm dữ liệu lệch, mở rộng dữ liệu/worker và chịu lỗi; tổng hợp báo cáo và slide | 1/3 |

Cả ba thành viên đóng góp như nhau.

## Kiến trúc

```	ext
OpenAlex snapshot ──► MinIO (dữ liệu thô) ──► Spark trên Kubernetes ──► Iceberg (Raw/Silver/Gold)
                                                                     │
                                         Superset (dashboard) ◄── Trino (truy vấn SQL)
```

| Thành phần | Phiên bản | Vai trò |
| --- | --- | --- |
| MinIO | 2025-10-15 | Lưu dữ liệu thô và tệp bảng |
| Spark | 3.5.7 | Pipeline, join, PageRank, thí nghiệm |
| Iceberg (catalog JDBC trên Postgres 16) | 1.8.1 | Bảng có phiên bản, không ghi đè |
| Trino | 476 | Truy vấn tương tác cho dashboard |
| Superset | 4.1.2 | Dashboard |

## Cấu trúc thư mục

| Thư mục | Nội dung |
| --- | --- |
| `ingest/` | Chọn tập con (`lock.py`), tải và kiểm tra dữ liệu thô (`run.py`) |
| `etl/`, `pipeline.py` | Làm sạch, kiểm tra chất lượng, dựng bảng Gold, công bố |
| `analytics/` | Truy vấn phân tích, PageRank (`graph.py`), cấu hình dashboard (`dashboard.json`) |
| `experiments/` | Benchmark join, dữ liệu lệch, mở rộng, chịu lỗi, bộ tối ưu join |
| `infra/` | Dockerfile, manifest Kubernetes, script sinh job và dựng dashboard |
| `tests/` | Kiểm thử đơn vị và kiểm thử tích hợp Spark/Iceberg |
| `results/verification/` | Bằng chứng từ các lần chạy thật trên GKE |
| `docs/` | Tài liệu chi tiết |

## Tái dựng hệ thống

### Cần chuẩn bị

- Tài khoản Google Cloud có bật thanh toán; đã cài `gcloud`, `kubectl` và `gke-gcloud-auth-plugin`.
- Python 3.11 cùng thư viện phụ trợ: `pip install -e ".[dev]"`.
- Docker, để chạy kiểm thử và dựng image trên máy. Nếu không có Docker thì dựng image bằng Cloud Build (`cloudbuild.yaml`).

Các lệnh dưới đây chạy bằng PowerShell từ thư mục gốc của repo. Đặt trước các biến:

```powershell
$ProjectId = "<project-id>"; $Region = "us-central1"; $Zone = "us-central1-a"
$Cluster = "scientific-lake"; $Repo = "lake-images"
$Registry = "$Region-docker.pkg.dev/$ProjectId/$Repo"
```

### Bước 1. Kiểm thử trên máy (không tốn tiền)

```powershell
docker build -t scientific-lake:test .
docker run --rm -e RUN_SPARK_TESTS=1 -e SPARK_LOCAL_IP=127.0.0.1 scientific-lake:test python -m unittest discover -s tests -v
```

Bộ kiểm thử chạy Spark và Iceberg thật trong container: cổng chất lượng, quarantine, bảng Gold, join, PageRank và cấu hình dashboard.

### Bước 2. Dựng image và tạo cụm GKE

1. Tạo Artifact Registry, rồi dựng và đẩy ba image: `scientific-lake`, `scientific-lake-minio`, `scientific-lake-superset` ([docs/google-cloud.md](docs/google-cloud.md), mục 5).
2. Tạo service account cho node và mạng riêng (mục 6–7).
3. Tạo cụm gồm hai node pool (mục 7):
   - `default-pool`: 1 máy e2-standard-4, nhãn `lake-role=core`, chạy MinIO, Postgres, Trino, Superset và Spark driver.
   - `spark-workers`: 1–4 máy e2-standard-2, nhãn `lake-role=worker`, mỗi máy chạy một Spark executor.

### Bước 3. Triển khai MinIO và Postgres

```powershell
python -m infra.render --registry $Registry --run-id dense_001 --code-version working_copy
python -m infra.gcp_profile --minio-gib 100
kubectl create namespace lake
kubectl apply -f data/lake-credentials.secret
kubectl apply -f data/gcp/storageclass.yaml
kubectl apply -f data/gcp/stack.yaml
kubectl -n lake rollout status deployment/postgres --timeout=300s
kubectl -n lake rollout status deployment/minio --timeout=300s
```

`infra.render` sinh mật khẩu ngẫu nhiên vào `data/lake-credentials.secret`. Thư mục `data/` không được commit.

### Bước 4. Chọn tập con và nạp dữ liệu

```powershell
$Img = "$Registry/scientific-lake:<tag>"
python -m ingest.lock --strategy dense --works-gb 5 --max-total-gb 6 --seed 42 --output data/locked-dense.json
kubectl -n lake create configmap lake-locked-dense --from-file=locked.json=data/locked-dense.json
python -m infra.gke_jobs --image $Img ingest --run-id dense_001 --configmap lake-locked-dense | kubectl apply -f -
kubectl -n lake wait --for=condition=complete job/lake-ingest-dense-001 --timeout=3600s
```

`ingest.lock` chỉ đọc manifest công khai của OpenAlex, chọn các tệp Works có nhiều quan hệ và khóa danh sách tệp bằng hạt giống cố định. Job nạp kiểm tra kích thước, CRC và số dòng của từng tệp, rồi ghi mã băm SHA-256.

### Bước 5. Chạy pipeline

```powershell
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=spark-workers --num-nodes=4 --quiet
$Src = python -m infra.source_version
python -m infra.code_configmap > code.json; kubectl create -f code.json
python -m infra.gke_jobs --image $Img --code-configmap "lake-code-$Src" pipeline --run-id dense_001 --code-version $Src --workers 4 --cores 2 --request-cores 1500m --memory 4g --overhead 1g | kubectl apply -f -
kubectl -n lake wait --for=condition=complete job/lake-pipeline-dense-001 --timeout=3600s
```

Pipeline chỉ công bố schema `run_dense_001` khi dữ liệu qua cổng chất lượng. Lần chạy nào cũng để lại bảng `dq_report`. Bản ghi lỗi nằm trong các bảng `quarantine_*`.

### Bước 6. Phân tích đồ thị (PageRank)

```powershell
python -m infra.gke_jobs --image $Img --code-configmap "lake-code-$Src" graph --name prod --workers 4 --cores 2 --memory 4g -- --schema run_dense_001 --graph all --citation-scope open --checkpoint reliable --write --label dense_graph_prod --code-version $Src | kubectl apply -f -
kubectl -n lake wait --for=condition=complete job/lake-graph-prod --timeout=3600s
```

Job ghi các bảng `graph_*` vào cùng schema và đăng ký chúng trong `lake.control.derived`. Dashboard chỉ dùng các bảng đồ thị đã đăng ký. Chạy lại với cùng cấu hình thì job dùng lại các bảng đã ghi. Heap của driver tối đa 2 GiB, vì Pod driver giới hạn 3 GiB.

### Bước 7. Trino, Superset và dashboard

Tắt worker Spark rồi bật Trino và Superset. Các lệnh chi tiết nằm ở [docs/google-cloud.md](docs/google-cloud.md), mục 12.

```powershell
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=spark-workers --num-nodes=0 --quiet
kubectl apply -f data/gcp/trino.yaml
# lần đầu: tạo database superset, chạy job superset-init, rồi mới tạo deployment superset (mục 12)
kubectl -n lake exec deployment/superset -- python /app/infra/dashboard.py --schema run_dense_001
kubectl -n lake exec deployment/superset -- python /app/infra/check_dashboard.py --schema run_dense_001
kubectl -n lake port-forward deployment/superset 8088:8088
```

Mở <http://127.0.0.1:8088/superset/dashboard/openalex-run_dense_001/> và đăng nhập bằng tài khoản `student`. Mật khẩu là giá trị `SUPERSET_ADMIN_PASSWORD` trong `data/lake-credentials.secret`.

Dashboard được sinh hoàn toàn từ `analytics/dashboard.json`. Nếu dashboard đã tồn tại, `dashboard.py` giữ nguyên chỉnh sửa tay. Muốn sinh lại sau khi sửa cấu hình, chép `infra/drop_dashboard.py` vào pod Superset bằng `kubectl cp` rồi chạy `python drop_dashboard.py --schema run_dense_001`. Lệnh này mặc định chỉ liệt kê những gì sẽ xóa; thêm `--execute` để xóa thật. Sau đó chạy lại `dashboard.py`.

### Bước 8. Tắt cụm sau mỗi buổi

```powershell
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=spark-workers --num-nodes=0 --quiet
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=default-pool --num-nodes=0 --quiet
```

Dữ liệu vẫn nằm trên ổ đĩa (PVC), nên lần sau chỉ cần bật lại node pool. Phiên chạy chính tốn khoảng 1,5 USD; ba ổ đĩa tốn khoảng 4,8 USD/tháng.

## Thí nghiệm và bằng chứng

Các benchmark chạy bằng `python -m infra.gke_jobs ... benchmark` hoặc `... tuning`. Danh sách thí nghiệm nằm ở [docs/experiments.md](docs/experiments.md).

| Thư mục bằng chứng | Nội dung |
| --- | --- |
| [results/verification/2026-12-03-gke-pilot-003](results/verification/2026-12-03-gke-pilot-003) | Lần chạy thử 1,39 triệu công trình |
| [results/verification/2026-12-10-gke-benchmarks](results/verification/2026-12-10-gke-benchmarks) | 51 lượt đo trên tập thử: join, lệch, phân vùng, mở rộng, chịu lỗi |
| [results/verification/2026-12-13-gke-dense-001](results/verification/2026-12-13-gke-dense-001) | Lần chạy chính: pipeline, benchmark, PageRank, dashboard, log |
| [results/verification/2026-12-13-gke-tuning-001](results/verification/2026-12-13-gke-tuning-001) | Thí nghiệm bộ tối ưu join và kiểm thử trên cụm của bản mã nộp |
| [results/verification/2026-12-14-dashboard-citation-fix](results/verification/2026-12-14-dashboard-citation-fix) | Dashboard sinh lại với tên công trình trong bảng PageRank trích dẫn |

## Sử dụng công cụ AI

Nhóm dùng trợ lý AI Claude (Anthropic) để hỗ trợ viết mã, rà soát lỗi, viết tài liệu (kể cả README này) và báo cáo. Mọi số liệu đều lấy từ các lần chạy thật trên cụm và có tệp bằng chứng trong `results/verification/`. Chi tiết nằm ở phần "Sử dụng công cụ AI" của báo cáo.

## Tài liệu chi tiết

- [Triển khai trên Google Cloud từng bước](docs/google-cloud.md)
- [Hướng dẫn chạy và kiểm thử](docs/runbook.md)
- [Mô hình dữ liệu](docs/erd.md)
- [Ma trận thí nghiệm](docs/experiments.md)
- [Đối chiếu với yêu cầu môn học](docs/slide-alignment.md)
