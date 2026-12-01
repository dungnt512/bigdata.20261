# Xử lý bản review — 2026-12-01

## Đã xác minh nguồn thật

Đọc trực tiếp bốn manifest công khai của snapshot ngày **2026-10-14** tại `https://openalex.s3.amazonaws.com/data/jsonl/<entity>/manifest.json`.

Manifest hiện có `date`, `format`, `entity`, `record_count`, `content_length`, `files`; mỗi file có `url` dạng S3 và `meta.content_length`, `meta.record_count`. Không có SHA-256 trong các manifest đã kiểm tra. Đường dẫn `data/<entity>/manifest` của layout cũ không được hardcode vào CLI mới.

| Entity | Dung lượng nén từ manifest, byte | GB thập phân |
|---|---:|---:|
| Works | 675298563638 | 675,30 |
| Authors | 74121890690 | 74,12 |
| Institutions | 200441980 | 0,2004 |
| Topics | 7130725 | 0,0071 |

Vì vậy không mặc định tải toàn bộ Authors. Works + Institutions + Topics đủ ba loại entity chính; `work_authors` vẫn được tạo từ Works. Tùy chọn ingest Authors vẫn được hỗ trợ khi có nhu cầu và ngân sách.

Nguồn: [Works manifest](https://openalex.s3.amazonaws.com/data/jsonl/works/manifest.json), [Authors manifest](https://openalex.s3.amazonaws.com/data/jsonl/authors/manifest.json), [Institutions manifest](https://openalex.s3.amazonaws.com/data/jsonl/institutions/manifest.json), [Topics manifest](https://openalex.s3.amazonaws.com/data/jsonl/topics/manifest.json), [hướng dẫn snapshot chính thức](https://help.openalex.org/tutorials/download-the-snapshot/).

## Kết quả theo từng nhận xét

1. **SHA-256 đầu vào:** đã sửa. Input cần size và record_count của upstream khi chưa có hash. Downloader kiểm size, đọc gzip đến EOF để kiểm CRC/trailer, so số bản ghi và tự tính SHA-256. Resolved manifest và metadata raw giữ hash đã tính. Không cần tải dữ liệu hai lần qua mạng. Hash tự tính là fingerprint của bytes đã nhận, không phải chữ ký upstream.
2. **CLI tạo locked.json:** đã có `python -m ingest.lock`. Chỉ tải metadata; chọn file Works với seed; lấy Institutions/Topics; yêu cầu cùng ngày snapshot; giới hạn cả tổng dung lượng dimension; lưu metadata nguồn để tái lập. Đã sinh thử inventory 124 file, tổng 208572608 byte; chưa tải 208 MB đó.
3. **Authors:** đã chuyển sang tùy chọn. Pipeline ba thực thể đã được kiểm thử; khi không có Authors, không đòi author coverage. Nếu chủ động cung cấp Authors thì vẫn kiểm coverage để không âm thầm mất quan hệ.
4. **Ingest lại:** đã chuyển HEAD lên trước source download. Khi fingerprint nguồn/size/count/hash metadata phù hợp, skip mà không đọc lại nguồn. Unit test kiểm stage_object không được gọi khi skip; smoke dùng nguồn đã bị xóa sau lần upload đầu để kiểm đường chạy lại.
5. **Driver client-mode:** đã dùng `--driver-pod`, đọc UID và liên kết executor bằng ownerReferences. Không cần label application trên driver. `--selector` chỉ là kiểm tra thêm tùy chọn. Dry-run test dùng driver không có label và không gọi delete pod.
6. **Git:** đã khởi tạo repository cục bộ, kiểm gitignore cho data/secret/tools/cache/venv. Chưa tạo remote hoặc push ra ngoài. Commit cần dùng danh tính Git được cấu hình hợp lệ; không tự đặt tên/email thay người dùng.
7. **Join lớn × lớn:** đã thêm `--workload collaboration`: self-join đầy đủ theo work_id và institution_a < institution_b, chỉ collect tổng số cặp theo năm. Cho phép SMJ hoặc repartition; từ chối broadcast. So sánh hai cấu hình, layout, data scale và fault trên workload này; plan/metric vẫn được lưu. Kết quả fixture không chứng minh hiệu năng ở 20–60 GB.
8. **Đối soát Gold:** đồng ý phép chạy lại toàn bộ SQL tốn chi phí và không độc lập về logic. Không đồng ý xóa mọi kiểm tra: đã thay bằng invariant độc lập rẻ hơn — tổng công bố, tổng OA denominator và tổng cặp hợp tác so với SUM(k(k−1)/2) từ Silver. Test cố ý nhân đôi shared_works phải bị chặn công bố. Giữ tên gold_mismatches để tương thích báo cáo/gate hiện có.
9. **Code cũ:** bỏ đường main/latest ETL cũ; module build_tables chỉ còn schema và biểu thức ID. Bỏ selected_work không dùng cùng test tương ứng; benchmark dùng một cách lấy mẫu xxhash64 có seed.
10. **Tie-break theo source_file:** chưa thay một cách máy móc. Cùng ID/version có thể xuất hiện hai lần trong cùng file; source_file không phân biệt được. Hiện giữ hash nội dung để có thứ tự xác định. Chưa có số đo chứng minh hash là bottleneck; nếu tối ưu phải giữ semantics hoặc phát hiện xung đột đồng phiên bản.
11. **Tài nguyên:** vẫn là cấu hình pilot; không hứa 2 GB executor hoặc memory Trino đủ cho 60 GB. Chọn sau khi đo spill, GC, task skew và bytes scanned.
12. **Dashboard:** bản dạng bảng đã có kiểm tra API/export. Biểu đồ/filter cuối cùng và đánh giá trực quan trên dữ liệu thật vẫn cần làm; không đánh dấu hoàn thành giao diện chỉ vì API trả 200.

## Chạy thử an toàn

Chỉ khóa metadata, không tải dataset:

```powershell
.venv/Scripts/python.exe -m ingest.lock --works-gb 1 --max-total-gb 1.5 --seed 42 --output data/locked.json
```

File output có bảo vệ không ghi đè. Muốn chọn snapshot/tập file khác thì dùng tên mới. Đừng đồng bộ toàn snapshot để giải quyết lỗi thiếu dimension.

Benchmark lớn × lớn:

```bash
spark-submit --properties-file /tmp/spark-defaults.conf /app/experiments/benchmark.py --schema run_pilot_001 --workload collaboration --variant smj --label collab_smj --repeats 3 --output /evidence
spark-submit --properties-file /tmp/spark-defaults.conf /app/experiments/benchmark.py --schema run_pilot_001 --workload collaboration --variant repartition --label collab_repartition --repeats 3 --output /evidence
```

## Giới hạn cần giữ rõ

Đã kiểm metadata nguồn và ba file thật rất nhỏ (1078 + 583 + 702 byte), không phải toàn subset. Kiểm thử Spark/Iceberg sử dụng fixture; smoke MinIO/Postgres/Trino dùng dữ liệu giả. Chưa có Kubernetes context để thử kill executor thật, chưa tải/chạy tập OpenAlex hàng chục GB. Quyết định dùng laptop/K3s hay cloud vẫn cần cấu hình máy và điều kiện của nhóm.
