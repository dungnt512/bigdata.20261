# Rà soát kế hoạch ngày 2026-11-24

1. Đề yêu cầu Kubernetes hoặc cloud, không cấm đích danh kind, không ấn định 3–4 node × 8 CPU/32 GB. kind có thể dùng phát triển; nếu nhiều worker cùng máy, công bố giới hạn vật lý và xác nhận với giảng viên cách đáp ứng scale-out. Cấu hình phải dựa vào pilot.
2. Không mặc định Authors là nhỏ; đo từng entity trước khi tải. Tập con chọn theo file không mặc nhiên đại diện toàn bộ khoa học. Đóng băng manifest/phiên bản trước khi lấy các thực thể liên quan.
3. Không có ngưỡng citation closure 10% trong đề. Đồ thị hợp tác vẫn hợp lệ khi closure thấp. Lọc field/năm không đảm bảo closure cao và có thể cần quét nguồn rất lớn.
4. Seed không đủ nếu listing thay đổi. Phải lưu manifest nguồn. Bộ chọn hiện ổn định khi đảo listing, không vượt budget; có thể trả ít hơn mục tiêu nếu file quá lớn.
5. ContentLength giống nhau không chứng minh file nguyên vẹn. Downloader yêu cầu SHA-256 đã xác minh độc lập, kiểm gzip CRC và công bố file local bằng hard link không ghi đè. Chưa có uploader S3, retry/resume hoặc Job K8s. S3 không có rename nguyên tử tương đương filesystem.
6. explode_outer trên mảng tác giả rỗng tạo dòng giả. Tách work_authors để giữ tác giả không có tổ chức; bảng affiliation chỉ chứa quan hệ hợp lệ. Đếm hợp tác phải DISTINCT công trình–tổ chức trước self-join.
7. Regex chỉ lấy đuôi số có thể nhận ID hỏng. Triển khai giữ tiền tố W/A/I/T/S và kiểm toàn chuỗi; đây là thay đổi interface có chủ đích so với BIGINT trong kế hoạch cũ.
8. overwritePartitions không xóa partition biến mất khỏi input. ETL dùng full createOrReplace theo subset đã khóa. Nguyên tử từng bảng, chưa nguyên tử toàn dataset; tạm dừng dashboard trong lúc rebuild và kiểm tra toàn bộ bảng trước công bố.
9. Join Works–authorships–institutions–topics phải nối topic qua work_topics hoặc primary_topic_id; không có cạnh institutions–topics trực tiếp. SQL hiện dùng primary topic và khử trùng quốc gia–công trình.
10. Ít nhất 5 truy vấn lớn là tiêu chí bổ sung tốt, không phải yêu cầu riêng của Project 4; nó xuất hiện ở Project 1.
11. Scale-out là yêu cầu, không phải tùy chọn. Đo cả tăng dữ liệu và tăng worker; cố định tài nguyên mỗi worker khi so sánh.
12. count() có thể tối ưu bỏ cột/nhánh tính toán. Benchmark cần ép tính output và giữ final AQE plan. Không điền 0 cho metric chưa thu được; lưu event log và kiểm kết quả tương đương.
13. Salting với null key và outer join cần xử lý ngữ nghĩa riêng. Bắt đầu bằng inner join, salt xác định, chỉ nhân bản phần dimension cần thiết và chứng minh multiset kết quả bằng nhau.
14. Spark/Trino phải trùng catalog-name nội bộ lake, JDBC schema version và warehouse, dù tên catalog phía Trino là iceberg. Template chưa được kiểm chứng trên image cụ thể.
15. Không xóa pod bất kỳ. Chọn executor của đúng application, kiểm stage đang chạy, ghi timestamp; xác minh output và retry. Lỗi driver/MinIO nằm ngoài baseline này.

Nguồn: PDF trang 2, 9–10; [Spark](https://spark.apache.org/docs/3.5.7/), [Trino](https://trino.io/docs/current/object-storage/metastores.html), [OpenAlex](https://help.openalex.org/tutorials/download-the-snapshot/).
