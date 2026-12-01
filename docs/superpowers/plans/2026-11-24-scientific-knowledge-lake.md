> **Rà soát thực thi 2026-11-24:** Kế hoạch dưới đây chưa hoàn thành và có các giả định đã được sửa trong `docs/review.md`. Xem `docs/HANDOFF.md` để biết phần đã chạy và phần cần môi trường thật. Chỉ dẫn superpowers bên dưới thuộc kế hoạch cũ; skill đó không có trong phiên này.

# Scientific Knowledge Lake (OpenAlex) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Xây hệ thống Big Data phân tán chạy trên Kubernetes: OpenAlex subset 20–60 GB → MinIO → Iceberg → Spark joins → Trino → Superset, kèm thí nghiệm join/skew/partition/scale/fault.

**Architecture:** Downloader (K8s Job) kéo file `.gz` của snapshot OpenAlex vào MinIO bucket `raw` (bất biến). Spark-on-K8s parse JSON lồng nhau thành các bảng Iceberg (works, authorships, references, topics + dims) trong bucket `lake`. Trino đọc cùng Iceberg catalog để phục vụ truy vấn tương tác; Superset kết nối Trino. Các thí nghiệm là Spark job có tham số, ghi kết quả (runtime, shuffle bytes, plan) ra `results/*.csv`.

**Tech Stack:** Kubernetes (k3s/GKE/EKS), MinIO, Apache Iceberg (JDBC catalog trên Postgres), Spark 3.5 (PySpark), Trino, Superset, Python 3.11, pytest, Helm.

**Spec:** `BDSP_6_Project_Topics_2026.pdf`, Project 4 (trang 9–10) + Common Requirements (trang 2).

## Global Constraints

- Phải deploy trên **Kubernetes hoặc cloud**; chỉ Docker Compose một máy là **không đạt**.
- Flow bắt buộc: Sources → Ingestion → Object Storage → Table Layer → Distributed Processing → Query/Serving → Dashboard.
- Subset OpenAlex **~20–60 GB**, có **≥ 3 entity types** (Works, Authors, Institutions, + Topics/Sources), giữ đủ quan hệ chéo để join có nghĩa.
- Phải có: ingestion tái lập được, ≥1 multi-table distributed join, ≥1 graph-like analysis, xem **Spark physical plan**, dashboard, scalability test, ≥1 fault-injection.
- Thí nghiệm bắt buộc: join strategy (shuffle vs broadcast/repartition), scale (subset tăng dần), skew (+ ≥1 mitigation), partition layout (≥2), kill executor khi đang join.
- ML chỉ là stretch. Phải biện minh các quyết định kiến trúc (ghi vào `docs/decisions.md`).
- Mốc tuần: W1 chốt đề/data · W2 kiến trúc+capacity · W3–4 hạ tầng+ingest · W5 clean/schema · W6–7 batch processing · W8 query/serving · W9 dashboard · W10 scale · W11 fault+perf · W12 báo cáo/demo.
- Deliverables: git repo, deploy config, architecture diagram, data-quality report, setup guide, demo, dashboard, experiment logs, **ERD, subset-selection rationale, Spark DAG/plan evidence, thảo luận định lượng shuffle/skew**, báo cáo, slide 15–20 phút.
- Chấm điểm: Data/model design 15 · Distributed storage 10 · **Large-scale joins 20** · Analytical quality 15 · Execution-plan/perf analysis 15 · Scale/skew/fault 15 · Dashboard 5 · Report 5.

## Review Focus

- Trường null/thiếu trong JSON (`primary_location=null`, `authorships[].institutions=[]`, `abstract_inverted_index=null`): không được làm job crash; phải thành NULL/dòng bị loại có đếm.
- ID dạng URL (`https://openalex.org/W123`): chuẩn hóa một lần thành BIGINT/ngắn, nếu không join sẽ không khớp giữa các entity.
- `referenced_works` trỏ tới work **ngoài subset**: join citation phải xử lý (loại hoặc đánh dấu), nếu không số liệu citation sai.
- File `.gz` tải dở/hỏng: downloader phải kiểm checksum/size và resume, không để file nửa chừng vào `raw`.
- Chạy lại ingest/ETL hai lần: không được nhân đôi dữ liệu (idempotent, ghi đè theo partition).

---

## Phân công đề xuất (3 người)

| Vai trò | Phụ trách chính |
|---|---|
| **A – Platform/Ingestion** | Task 1–3, Task 9 (fault) |
| **B – Spark/Joins** | Task 4–5, Task 7–8 (experiments) |
| **C – Analytics/Serving/Report** | Task 6, Task 10–11 |

Mọi người review chéo PR của nhau; tuần 2 cả nhóm cùng làm Task 0.

## Cấu trúc file

```
infra/            # helm values, k8s manifests (minio, postgres, spark, trino, superset)
ingest/           # download.py, subset.py, Dockerfile
etl/              # schemas.py, normalize.py, build_tables.py
analytics/        # sql/*.sql (mandatory analytics)
experiments/      # common.py, join_strategies.py, skew.py, partitioning.py, scale.py, fault.py
tests/            # fixtures/*.jsonl (tiny), test_*.py
results/          # CSV/plan txt do experiments sinh ra (commit)
docs/             # decisions.md, erd.md, subset.md, dq_report.md, setup.md
```

---

### Task 0: Repo, môi trường dev, quyết định ban đầu (W1–W2)

**Files:** Create `README.md`, `docs/decisions.md`, `Makefile`, `pyproject.toml`

- [ ] **Step 1: Cài công cụ** (mỗi người): Docker Desktop, `kubectl`, `helm`, Python 3.11, Java 17 (để chạy PySpark local test), `aws` CLI (đọc S3 OpenAlex).
- [ ] **Step 2: `git init`, tạo GitHub repo, protect `main`**, tạo cấu trúc thư mục ở trên; `pyproject.toml` có `pyspark==3.5.*`, `pytest`, `requests`, `boto3`.
- [ ] **Step 3: Chọn cluster** và ghi vào `docs/decisions.md` (lý do + chi phí). Khuyến nghị: **3–4 node, mỗi node ≥ 8 vCPU / 32 GB / 200 GB disk** (k3s trên VM thuê, hoặc GKE/EKS dùng credit sinh viên). Laptop + kind chỉ dùng để dev/test nhỏ, **không** tính là deploy chính vì thí nghiệm 1→2→4 workers cần tài nguyên thật.
- [ ] **Step 4: Xác nhận dataset:** `aws s3 ls --no-sign-request s3://openalex/data/` (entities: works, authors, institutions, topics, sources...). Ghi kích thước từng entity vào `docs/subset.md` để làm capacity estimate (W2).
- [ ] **Step 5: Commit** `chore: repo skeleton and decisions`.

### Task 1: Chiến lược chọn subset (W1–W2, A)

**Files:** Create `docs/subset.md`, `ingest/subset.py`; Test `tests/test_subset.py`

**Interfaces:**
- Produces: `select_partitions(listing: list[str], seed: int, target_gb: float, sizes: dict[str,int]) -> list[str]` – trả danh sách key S3 được chọn, tái lập được theo `seed`.

Vấn đề cốt lõi: snapshot works rất lớn (hàng trăm GB nén) và citation chỉ có ý nghĩa nếu các work được trích dẫn cũng nằm trong subset. Phải **đo** tỉ lệ “closure” trước khi chốt.

- [ ] **Step 1: Test fail** – `test_select_partitions_is_deterministic` (cùng seed → cùng list), `test_select_partitions_respects_target` (tổng size ≤ target×1.05), `test_empty_listing_returns_empty`.
- [ ] **Step 2: Run** `pytest tests/test_subset.py -v` → FAIL (chưa có hàm).
- [ ] **Step 3: Implement** chọn ngẫu nhiên có seed các file `works/updated_date=*/part_*.gz` đến khi đủ `target_gb`. Authors/institutions/topics/sources: lấy **toàn bộ** (nhỏ so với works) rồi lọc theo ID có xuất hiện trong works ở Task 5.
- [ ] **Step 4: Đo closure** (sau Task 3): `% referenced_works nằm trong subset`. Nếu < ~10% thì graph analysis vô nghĩa → chuyển sang **lọc theo chủ đề** (vd. field = Computer Science, năm 2015–2024) bằng cách quét works một lần trong Spark rồi ghi subset ra `raw-subset/`. Ghi kết quả + quyết định vào `docs/subset.md` (đây là deliverable “subset-selection rationale”).
- [ ] **Step 5: Run test → PASS; commit** `feat: reproducible subset selection`.

### Task 2: Hạ tầng Kubernetes (W3, A)

**Files:** Create `infra/minio-values.yaml`, `infra/postgres.yaml`, `infra/spark-rbac.yaml`, `infra/trino-values.yaml`, `infra/superset-values.yaml`, `docs/setup.md`

- [ ] **Step 1: Namespace + MinIO**
  ```bash
  kubectl create ns lake
  helm repo add minio https://charts.min.io && helm install minio minio/minio -n lake \
    --set mode=distributed,replicas=4,persistence.size=100Gi,rootUser=admin,rootPassword=<secret>
  ```
  Tạo bucket `raw`, `lake`, `results` (bằng `mc`). Dùng Secret của K8s cho credential, **không commit** mật khẩu.
- [ ] **Step 2: Postgres** (cho Iceberg JDBC catalog + Superset metadata): 1 StatefulSet, DB `iceberg_catalog`, `superset`.
- [ ] **Step 3: Spark trên K8s:** ServiceAccount `spark` + Role cho phép tạo/xóa pod; build image chứa PySpark 3.5 + jars `iceberg-spark-runtime-3.5_2.12`, `hadoop-aws`, `aws-java-sdk-bundle`, driver Postgres. Push lên registry.
  Cấu hình chung (đặt trong `experiments/common.py`):
  ```
  spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
  spark.sql.catalog.lake.catalog-impl=org.apache.iceberg.jdbc.JdbcCatalog
  spark.sql.catalog.lake.uri=jdbc:postgresql://postgres.lake:5432/iceberg_catalog
  spark.sql.catalog.lake.warehouse=s3a://lake/
  spark.hadoop.fs.s3a.endpoint=http://minio.lake:9000
  spark.hadoop.fs.s3a.path.style.access=true
  ```
- [ ] **Step 4: Trino** (Helm `trino/trino`) với catalog `iceberg.properties`: `connector.name=iceberg`, `iceberg.catalog.type=jdbc`, cùng JDBC URI + `fs.native-s3.enabled=true`, endpoint MinIO. 1 coordinator + 2 workers.
- [ ] **Step 5: Superset** (Helm) + driver `trino` (`sqlalchemy-trino`).
- [ ] **Step 6: Smoke test:** chạy `spark-submit --master k8s://... --deploy-mode cluster` một job tạo bảng `lake.smoke(id int)`, insert 1 dòng; rồi `trino> select * from iceberg.default.smoke;` trả đúng 1 dòng. Đây là tiêu chí xong Task 2 (Spark ghi → Trino đọc được).
- [ ] **Step 7: Viết `docs/setup.md`** từng lệnh để người khác dựng lại từ đầu; commit `feat(infra): k8s stack`.

### Task 3: Ingestion tái lập được (W3–4, A)

**Files:** Create `ingest/download.py`, `ingest/Dockerfile`, `infra/ingest-job.yaml`; Test `tests/test_download.py`

**Interfaces:**
- Produces: `download_object(s3_key: str, dest_bucket: str, client) -> Result` với `Result(status: Literal["downloaded","skipped","failed"], bytes: int)`.
- Layout raw: `s3://raw/openalex/<entity>/updated_date=YYYY-MM-DD/part_NNN.gz` (giữ nguyên cấu trúc nguồn → bất biến).

- [ ] **Step 1: Test fail** (dùng `moto` hoặc fake client): `test_skips_when_size_matches`, `test_failed_download_leaves_no_partial_object`, `test_retries_then_fails_after_n_attempts`.
- [ ] **Step 2: Run → FAIL.**
- [ ] **Step 3: Implement** stream từ S3 `openalex` (unsigned) sang MinIO; so `ContentLength` để skip; ghi vào key tạm `.tmp` rồi rename/copy khi đủ size (không để file dở trong `raw`); retry với backoff; đọc danh sách key từ `select_partitions` (Task 1).
- [ ] **Step 4: Run → PASS.**
- [ ] **Step 5: Chạy Job song song** (`parallelism: 4` trong `ingest-job.yaml`), log tổng bytes/thời gian vào `results/ingest.csv`. Chạy lần 2 → toàn bộ `skipped` (kiểm tra idempotent).
- [ ] **Step 6: Commit** `feat(ingest): resumable downloader job`.

### Task 4: Schema, chuẩn hóa ID & bảng Silver (W5, B)

**Files:** Create `etl/schemas.py`, `etl/normalize.py`; Test `tests/test_normalize.py`, `tests/fixtures/works_sample.jsonl` (~20 dòng, gồm cả trường null/thiếu)

**Interfaces:**
- Produces:
  - `WORKS_SCHEMA: StructType` – schema tường minh (không `inferSchema` trên 50 GB).
  - `oa_id(col: Column) -> Column` – `"https://openalex.org/W123"` → `123` (BIGINT), null-safe.
  - `explode_authorships(works: DataFrame) -> DataFrame` cột `(work_id, author_id, institution_id, country_code, author_position)`.
  - `explode_references(works: DataFrame) -> DataFrame` cột `(work_id, referenced_work_id)`.
  - `explode_topics(works: DataFrame) -> DataFrame` cột `(work_id, topic_id, score)`.

- [ ] **Step 1: Test fail** (Spark local `master("local[2]")`):
  - `test_oa_id_strips_prefix`: `"https://openalex.org/W42"` → `42`; `None` → `None`.
  - `test_authorship_with_no_institution_keeps_row_with_null_institution` (dùng `explode_outer`, không mất tác giả).
  - `test_null_primary_location_does_not_crash`.
  - `test_references_count_matches_fixture` (tổng `len(referenced_works)` bằng số dòng).
- [ ] **Step 2: Run → FAIL.**
- [ ] **Step 3: Implement** theo chữ ký trên; dùng `explode_outer` cho authorships/institutions; `regexp_extract(col, r"(\d+)$", 1).cast("long")` cho `oa_id`.
- [ ] **Step 4: Run → PASS.**
- [ ] **Step 5: Viết `docs/erd.md`** (Mermaid ERD: works–work_authorships–authors–institutions; works–work_references–works; works–work_topics–topics; works–sources). Đây là deliverable ERD.
- [ ] **Step 6: Commit** `feat(etl): schemas and normalization`.

### Task 5: Build bảng Iceberg + data quality (W5–6, B)

**Files:** Create `etl/build_tables.py`, `docs/dq_report.md`; Test `tests/test_build_tables.py`

**Interfaces:**
- Consumes: hàm ở Task 4.
- Produces bảng Iceberg trong catalog `lake.sci`:
  `works(work_id, title, publication_year, publication_date, type, cited_by_count, is_oa, oa_status, source_id, primary_topic_id)` **PARTITIONED BY publication_year**;
  `work_authorships`, `work_references`, `work_topics`; dims `authors`, `institutions`, `sources`, `topics`.
- CLI: `build_tables.py --entity {works,authors,institutions,sources,topics} --raw s3a://raw/openalex`.

- [ ] **Step 1: Test fail:** `test_build_works_is_idempotent` (chạy 2 lần trên fixture → số dòng không đổi), `test_dq_counts_rejected_rows` (dòng thiếu `id` bị loại và được đếm trong bảng `lake.sci.dq_log`).
- [ ] **Step 2: Run → FAIL.**
- [ ] **Step 3: Implement:** đọc JSON với schema tường minh + `mode=PERMISSIVE` + `columnNameOfCorruptRecord`; ghi bằng `writeTo(...).overwritePartitions()` (idempotent); dedupe works theo `work_id` giữ bản `updated_date` mới nhất; ghi số đếm loại bỏ vào `dq_log`.
- [ ] **Step 4: Run → PASS.**
- [ ] **Step 5: Chạy thật** trên cluster (works trước, rồi dims). Kiểm tra bằng Trino: `select count(*) from iceberg.sci.works` khớp số dòng Spark. Điền `docs/dq_report.md`: số dòng/bảng, % null từng cột chính, % reference nằm trong subset (**closure**, xem Task 1).
- [ ] **Step 6: Commit** `feat(etl): iceberg tables and DQ log`.

### Task 6: Mandatory analytics qua Trino (W8, C)

**Files:** Create `analytics/sql/01_pubs_by_year_topic.sql` … `analytics/sql/08_*.sql`; Test `tests/test_sql_smoke.py`

Mỗi file SQL tương ứng một yêu cầu của đề:
1. publications theo năm/topic + phân phối citation (histogram bằng `width_bucket`);
2. output theo institution/country + hợp tác quốc tế (đếm work có ≥2 `country_code` khác nhau);
3. topic growth: tỉ lệ tăng năm N so với N-1 theo topic, lọc topic đủ lớn (tránh chia số nhỏ);
4. open-access / source trends theo năm;
5. **Multi-table join:** `works ⋈ work_authorships ⋈ institutions ⋈ topics` → output theo (country, field, year);
6. **Graph-like:** ma trận hợp tác institution–institution (self-join `work_authorships` theo `work_id`, `a.institution_id < b.institution_id`) và top cặp; (tùy chọn) citation: `work_references ⋈ works` đếm citation giữa các field.

- [ ] **Step 1: Test fail:** `test_every_sql_file_runs_and_returns_rows` – chạy từng file qua Trino (hoặc Spark SQL trên fixture) và assert `>0` dòng với fixture; fail vì chưa có file.
- [ ] **Step 2: Viết SQL**, mỗi query có comment mô tả câu hỏi. Đảm bảo **≥5 query quét lượng dữ liệu lớn** (không chỉ bảng tổng hợp sẵn) – ghi runtime từng query vào `results/queries.csv`.
- [ ] **Step 3: Run → PASS; commit** `feat(analytics): mandatory queries`.

### Task 7: Thí nghiệm join & execution plan (W6–7, B) — *trọng số 20% + 15%*

**Files:** Create `experiments/common.py`, `experiments/join_strategies.py`; Test `tests/test_experiments_common.py`

**Interfaces:**
- Produces: `run_timed(spark, label: str, df: DataFrame, out_csv: str) -> dict` – chạy `df.write.format("noop")`, trả `{label, seconds, shuffle_read_bytes, shuffle_write_bytes, peak_exec_mem}` (lấy từ Spark REST API/`SparkListener`), append vào `out_csv`, đồng thời lưu `df.explain("formatted")` ra `results/plans/<label>.txt`.

Workload chuẩn: `work_authorships ⋈ institutions` rồi `⋈ works`, group by (country, year).

- [ ] **Step 1: Test fail:** `test_run_timed_appends_row_and_saves_plan` (trên DataFrame nhỏ, local).
- [ ] **Step 2: Implement `run_timed`**; test PASS.
- [ ] **Step 3: `join_strategies.py`** chạy cùng workload với 4 biến thể, mỗi biến thể 3 lần lấy median:
  - `smj`: `spark.sql.autoBroadcastJoinThreshold=-1`, `spark.sql.adaptive.enabled=false` (sort-merge join thuần);
  - `bhj`: `broadcast(institutions)` (dims nhỏ);
  - `shj`: hint `SHUFFLE_HASH`;
  - `aqe`: AQE bật (mặc định) – ghi nhận AQE tự đổi plan hay không.
  Kiểm tra bằng `explain` rằng plan thật sự dùng đúng join (`BroadcastHashJoin` / `SortMergeJoin`), nếu không thì kết quả so sánh vô nghĩa. Với bảng lớn–lớn (`work_references ⋈ works`) **không** ép broadcast – ghi rõ “không hợp lệ vì vượt bộ nhớ” (đề cho phép “where valid”).
- [ ] **Step 4: Chụp Spark UI DAG** (stage, shuffle read/write) của `smj` và `bhj` vào `docs/evidence/`; viết phân tích 1 trang: shuffle bytes, thời gian, memory, vì sao khác nhau.
- [ ] **Step 5: Commit** `feat(exp): join strategy comparison`.

### Task 8: Skew, partitioning, scale (W10, B)

**Files:** Create `experiments/skew.py`, `experiments/partitioning.py`, `experiments/scale.py`; Test `tests/test_skew.py`

**Interfaces:**
- Produces: `top_keys(df: DataFrame, key: str, n: int) -> DataFrame` (key, count, share); `salted_join(left, right, key: str, buckets: int) -> DataFrame`.

- [ ] **Step 1: Test fail:** `test_salted_join_equals_plain_join` (dữ liệu có 1 key chiếm 80%; kết quả `salted_join` phải bằng join thường sau groupBy), `test_top_keys_reports_dominant_key`.
- [ ] **Step 2: Implement:** `salted_join` – left thêm `salt = floor(rand()*buckets)`, right `explode(sequence(0, buckets-1))`, join theo `(key, salt)`.
- [ ] **Step 3: Run → PASS.**
- [ ] **Step 4: Tìm skew thật:** chạy `top_keys` trên `work_authorships.institution_id`, `work_topics.topic_id`, `works.publication_year` (và author_id). Ghi share của key lớn nhất, so với median. Chạy join trên key lệch và thu **task duration max/median** từ Spark UI.
- [ ] **Step 5: Mitigation (≥1, nên so 2):** (a) AQE `spark.sql.adaptive.skewJoin.enabled=true`; (b) `salted_join`. Báo cáo runtime + max/median task time trước/sau.
- [ ] **Step 6: Partitioning:** tạo 2–3 layout cho `work_authorships`/`works`: `years` (publication_year), `year+bucket(16, work_id)`, không partition. So: latency query lọc theo năm, số file/bytes scanned (Trino `EXPLAIN ANALYZE`; Iceberg `files`/`partitions` metadata table), chi phí join. Nêu rủi ro small-file/imbalance.
- [ ] **Step 7: Scale (`scale.py`):** lặp workload join chuẩn trên subset 25% / 50% / 100% (tạo bằng `sample` theo `work_id` hash để tái lập, không dùng rand không seed) và, với executors 1→2→4 nếu muốn thêm trục thứ hai. Xuất `results/scale.csv` + biểu đồ runtime vs size (kỳ vọng ~tuyến tính; giải thích điểm gãy do spill).
- [ ] **Step 8: Commit** `feat(exp): skew, partitioning, scale`.

### Task 9: Fault injection (W11, A+B)

**Files:** Create `experiments/fault.py`, `docs/evidence/fault.md`

- [ ] **Step 1: Chạy join đắt nhất** (vd. `work_references ⋈ works` group by) với ≥3 executor, `spark.task.maxFailures=4`.
- [ ] **Step 2: Giữa chừng (khi stage shuffle đang chạy)** `kubectl delete pod <executor-pod> -n lake --grace-period=0 --force`. Script `fault.py` tự chờ stage đạt ~50% rồi xóa pod, ghi timestamp.
- [ ] **Step 3: Quan sát & ghi lại:** Spark UI (stage retry, `FetchFailed`, executor lost, recompute từ lineage), pod mới được tạo, tổng thời gian so với run không lỗi. **Kiểm tra tính đúng:** checksum/aggregate kết quả giống run bình thường (`sum(cnt)`, `hash` toàn bảng kết quả).
- [ ] **Step 4: (khuyến nghị) thêm 1 kịch bản nhẹ:** kill 1 pod MinIO hoặc Trino worker khi query chạy; ghi hành vi. Viết `docs/evidence/fault.md`.
- [ ] **Step 5: Commit** `feat(exp): fault injection evidence`.

### Task 10: Dashboard Superset (W9, C)

**Files:** Create `docs/dashboard/export.zip` (xuất từ Superset), `docs/dashboard/screenshots/`

- [ ] **Step 1:** Superset → Database connection `trino://admin@trino.lake:8080/iceberg/sci`.
- [ ] **Step 2: Dataset + chart** (dùng query Task 6, trỏ vào bảng đã aggregate **và** vài chart chạy query lớn trực tiếp): publications theo năm/topic; top topic tăng trưởng; bản đồ/bar country collaboration; heatmap institution collaboration (top 30); phân phối citation; OA trend.
- [ ] **Step 3:** Thêm filter (year range, field, country), đo thời gian load dashboard (cache bật/tắt) vào `results/dashboard_latency.csv`.
- [ ] **Step 4: Export** dashboard (`Settings → Export`) vào repo để tái lập.

### Task 11: Báo cáo, demo, tái lập (W12, tất cả)

**Files:** Create `docs/report.md`(→PDF), `docs/architecture.png`, `slides/`

- [ ] **Step 1: Architecture diagram** (Sources → Job → MinIO raw → Spark → Iceberg → Trino → Superset) + các quyết định có biện minh trong `docs/decisions.md` (vì sao Iceberg JDBC catalog, vì sao Trino cho serving, vì sao chọn partition layout thắng…).
- [ ] **Step 2: Báo cáo** theo deliverables: subset rationale, ERD, DQ report, bảng + biểu đồ từng thí nghiệm, **phân tích định lượng shuffle/skew**, Spark DAG evidence, bài học/giới hạn.
- [ ] **Step 3: Kiểm tra tái lập:** một người **chưa từng dựng** làm theo `docs/setup.md` trên namespace mới, chạy `make demo` (ingest sample nhỏ → build → 2 query → dashboard) trong ≤ 1 giờ; sửa tài liệu theo chỗ bị kẹt.
- [ ] **Step 4: Slide 15–20 phút**, rehearsal ≥ 1 lần; chuẩn bị video demo dự phòng.

---

## Stretch (chỉ khi dư thời gian, ưu tiên theo điểm)

1. **Iceberg partition evolution** (rẻ, nối thẳng Task 8): đổi spec của `work_authorships` không rewrite dữ liệu cũ.
2. **Bounded PageRank** trên citation sub-graph (GraphFrames, vài iteration) trên một field.
3. Bloom filter/data skipping, approximate distinct (`approx_count_distinct`) so với exact.

## Rủi ro chính

| Rủi ro | Giảm thiểu |
|---|---|
| Kích thước/chi phí cluster, download chậm | Chốt cluster ở W2; bắt đầu tải ngay W3; dev với subset 1–2 GB |
| Citation closure thấp | Đo ở Task 1/5, chuyển sang subset lọc theo field |
| Spark OOM/spill khi join lớn | Tăng `spark.sql.shuffle.partitions`, executor memory; ghi spill vào phân tích thay vì giấu |
| Trino/Spark lệch version Iceberg | Smoke test Task 2 Step 6 sớm, pin version |
| Kết quả thí nghiệm nhiễu | Mỗi cấu hình chạy 3 lần lấy median, cache lạnh/nóng ghi rõ |

## Self-review

- Spec coverage: subset strategy (T1), ≥3 entities + nested resolution (T4–5), joins + plan (T7), interactive + dashboard (T6, T10), join/skew/partition/scale/fault experiments (T7–9), ERD/DAG/shuffle evidence (T4, T7, T8, T11). Không còn yêu cầu bắt buộc nào chưa có task.
- Tên hàm nhất quán giữa task (`oa_id`, `explode_*`, `run_timed`, `salted_join`, `select_partitions`).
