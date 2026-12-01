# Đối chiếu dự án với slide môn học

> Bảng dưới ghi nhận khoảng trống trước đợt bổ sung. Xem [trạng thái sau triển khai](implementation-status.md) để biết phần đã được lấp và bằng chứng kiểm thử.

Ngày rà soát: 2026-11-30. Nguồn: `D:/projects/bigdata/slide` và mã nguồn hiện có trong dự án.

## Kết luận

Kiến trúc dự kiến phù hợp với kiến thức môn học, đặc biệt bài 7, 11, 12 và lab Spark Joins. Chưa đủ bằng chứng để khẳng định hệ thống đã đáp ứng yêu cầu thực thi: Spark/Iceberg/Trino chưa được kiểm thử tích hợp, chưa có triển khai phân tán và benchmark/fault recovery thực tế.

Số trang dưới đây là thứ tự trang PDF, bắt đầu từ 1. Một số PDF có nhiều slide trên mỗi trang hoặc footer đánh số khác; không dùng số footer thay cho trang PDF.

## Bảng đối chiếu

| Kiến thức và nguồn | Áp dụng trong dự án | Trạng thái và bằng chứng còn thiếu |
|---|---|---|
| Bài 11, trang 4–5: tách nguồn, ingestion, storage, compute, serving | Snapshot → downloader → MinIO → Spark/Iceberg → Trino/Superset | Phù hợp ở thiết kế; chưa triển khai end-to-end |
| Bài 11, trang 9–10: Lakehouse, object storage, tách compute/storage | MinIO lưu byte; Spark xử lý; catalog quản lý bảng | Mới có template cấu hình; chưa kiểm tra storage bền vững |
| Bài 11, trang 11–16: Parquet, lưu theo cột, projection và pruning | Bảng phân tích dự kiến dùng file Parquet qua Iceberg | Cần xác nhận format thực tế, đo cột/file/byte được đọc; không suy ra tỷ lệ giảm I/O chỉ từ số cột |
| Bài 11, trang 17–23: Iceberg, metadata, snapshot và atomic commit | Spark và Trino dùng chung JDBC catalog và warehouse | Chưa có smoke test đọc/ghi xuyên engine; commit từng bảng không phải giao dịch nhiều bảng |
| Bài 11, trang 24 và 29: partition pruning, small files | Works partition theo publication_year | Đã có code, chưa chạy; chưa có layout đối chứng, file statistics hoặc compaction benchmark |
| Bài 11, trang 30: Bronze–Silver–Gold | Raw bất biến; Silver là bảng chuẩn hóa; SQL tạo sản phẩm phân tích | Chưa có Gold lưu thành bảng và quy trình công bố. SQL query file chưa tự tạo ra lớp Gold vật lý |
| Bài 11, trang 26, 33–35: workload, SLO, cost, replay, validation | Dự kiến benchmark và phục hồi lỗi | Cần định nghĩa chỉ số đo và mục tiêu phù hợp trước pilot; chưa có kết quả thực nghiệm |
| Bài 6, trang 23–24, 27, 29; bài 7, trang 13–20: partition, transformation/action, lazy evaluation, cache, lineage | ETL dùng DataFrame select/filter/explode/distinct/join, cache và action count/write | Code phù hợp mô hình; chưa có Spark plan/DAG hoặc executor recovery. SQLite test không kiểm chứng Spark |
| Lab `spark-lab/notebook/Chapter 8. Joins.ipynb`: loại join, shuffle/broadcast, explain và join hints | Lọc dimension bằng left_semi, workload join nhiều bảng trong kế hoạch | Chưa có harness so sánh join strategy hoặc final execution plan. Không coi hint là bảo đảm plan |
| Bài Presto, trang 13–14 và 21: SQL engine trên storage, DAG, predicate pushdown | Vai trò phục vụ truy vấn của Trino trong stack đề bài | Đối chiếu ở khái niệm; không coi cấu hình Presto và Trino thay thế nguyên xi. Trino chưa chạy |
| Bài 12, trang 25–26, 32–33: chạy lại an toàn, khóa/version, backfill | Chọn bản mới nhất theo ID; full rebuild từng bảng; downloader kiểm file cũ | Oracle local đã test. Full rebuild chưa chứng minh an toàn trên Iceberg khi job lỗi hoặc serving đồng thời |
| Bài 12, trang 28–29: retry có giới hạn/backoff, cách ly dữ liệu lỗi | Downloader xác minh hash/CRC; ETL đếm dòng loại | Thiếu retry/backoff/jitter; chưa có quarantine bền vững kèm bản gốc, lý do và source provenance |
| Bài 12, trang 30–31: DAG theo phụ thuộc, không xử lý từng event bằng orchestrator | Thứ tự dự kiến ingest → Works → dimensions → DQ → analytics | Hiện chạy lệnh thủ công; chưa có workflow với bước chặn công bố khi DQ thất bại. Airflow là lựa chọn công cụ, không phải bắt buộc thêm vì có trong slide |
| Bài 12, trang 34–36, 38–39: metric, SLO, đối soát, fault injection | Dự kiến so sánh baseline với kết quả sau kill executor | Chưa có benchmark hoặc thử lỗi cluster; checksum file nguồn không thay đối soát kết quả phân tích |

## Những công nghệ không bắt buộc đưa vào Project 4

- NoSQL/DynamoDB: bài `5.1_intro_nosql.pdf`, trang 6–8, 15 và 18 trình bày các mô hình và workload. Việc môn học dạy NoSQL không tự tạo yêu cầu dùng MongoDB/DynamoDB trong mọi dự án. Project 4 ưu tiên join phân tán và nêu sẵn stack Iceberg/Spark/Trino.
- HDFS/MapReduce: nắm block/replication, shuffle, phân tán và chịu lỗi; không cần dựng thêm Hadoop khi đề cho phép object storage và Spark. Không mô tả MinIO là HDFS.
- Kafka/streaming/watermark: không có workload realtime bắt buộc cho snapshot batch của Project 4. Bài 12 trang 6 và bài 11 trang 27 nhấn mạnh lựa chọn cơ chế theo yêu cầu. Không gọi pipeline batch này là Kappa hoặc Lambda nếu không có các nhánh/cơ chế tương ứng.
- Spark ML và GraphX: là kiến thức mở rộng. Phân tích mạng hợp tác qua cạnh và SQL self-join có thể đáp ứng graph-like analysis mà không bắt buộc thêm graph database hoặc ML.
- CAP, replication, naming và synchronization: dùng để giải thích ranh giới lỗi, định danh, consistency và thời gian đo. Không tự gán nhãn CP/AP cho toàn pipeline hoặc suy ra executor retry đảm bảo storage sẵn sàng.
- Lab tổng hợp có Kafka/dbt/Great Expectations/Airflow; đó là bài thực hành phối hợp công cụ. Không phải danh sách bắt buộc cài hết. Các kiểm tra chất lượng và phụ thuộc workflow vẫn phải được thực hiện bằng giải pháp đã chọn.

## Việc cần bổ sung theo mức ưu tiên

1. Chốt workload và SLO đo được: thời gian batch, p95 query trên bộ truy vấn xác định, thời gian phục hồi, số dòng trùng theo khóa, relationship coverage, dung lượng/chi phí. Các ngưỡng hiệu năng cần nhóm chốt sau pilot; không dùng số minh họa streaming trong slide làm chuẩn cho batch.
2. Smoke test Spark ghi → Trino đọc cùng bảng Iceberg. Lưu cấu hình phiên bản và bằng chứng snapshot/catalog. Xác nhận Parquet là data-file format thực tế.
3. Quarantine bản ghi lỗi có source file, lý do, run ID; báo cáo DQ phải được lưu bền vững, không chỉ print ra console. Chặn công bố khi vi phạm quy tắc đã xác định.
4. Workflow chạy lại được: raw → Silver → DQ → Gold → công bố. Lưu input manifest, phiên bản code và snapshot ID từng bảng. Giữ serving nhất quán giữa các bảng khi rebuild.
5. Lưu Gold cho dashboard với grain và khóa rõ ràng; giữ truy vấn trên Silver để thử nghiệm join lớn. Đối chiếu Gold với phép tính trực tiếp trên Silver.
6. Thực hiện thí nghiệm bắt buộc của Project 4: join strategy, skew mitigation, hai layout, tăng dữ liệu, scale-out và kill executor trong join. Lưu final plan/DAG, shuffle, spill, task duration, tài nguyên và phép đối soát kết quả.

## Các file đã đối chiếu

`etl/build_tables.py`, `etl/normalize.py`, `etl/local_demo.py`, `ingest/download.py`, `analytics/sql/*.sql`, cấu hình mẫu trong `infra/`, kế hoạch và trạng thái bàn giao hiện tại.

Đã trích xuất văn bản từ 23 PDF ở thư mục slide, tìm các phần liên quan và đọc chi tiết các nội dung được dẫn trên cùng README lab Lakehouse/PyIceberg và notebook Joins. Đây là rà soát nội dung/thiết kế, không phải kiểm thử runtime hay xác nhận thay giảng viên.
