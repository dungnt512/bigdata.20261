# Scientific Knowledge Lake — báo cáo kỹ thuật

Đây là khung điền kết quả thật; chưa phải báo cáo hoàn thành. Không thay phần trống bằng số liệu kiểm thử fixture.

## 1. Câu hỏi nghiên cứu và phạm vi

Nêu câu hỏi về xu hướng chủ đề, sản lượng nghiên cứu và hợp tác tổ chức/quốc gia. Mô tả điều gì chỉ đúng trong subset và điều gì có thể suy rộng.

## 2. Dữ liệu và cách chọn subset

Snapshot, manifest hash, entity types, quy tắc chọn Works, cách lấy dimension liên quan; số bản ghi/dung lượng nén và curated; độ phủ join, citation closure và thiên lệch chọn mẫu. Ghi rõ chi phí quét nguồn, không chỉ kích thước subset cuối.

## 3. Kiến trúc, lưu trữ và mô hình

Sơ đồ end-to-end; ERD; grain và key; raw/Silver/Gold; Parquet so với Iceberg; catalog pointer, snapshot, công bố theo phiên bản; partition và file sizes. Nêu giới hạn một MinIO/một Postgres, PVC và failure domain.

## 4. Chất lượng và độ tin cậy

Ngưỡng DQ được biện minh; bảng số dòng input/reject/dedup/output; quarantine; dimension coverage; chạy lại/backfill; đối soát Gold; thử lỗi executor và phạm vi bảo đảm. Không đồng nhất task retry với exactly-once toàn pipeline.

## 5. Kết quả phân tích

Mỗi câu hỏi có định nghĩa chỉ số, SQL, kết quả và diễn giải. Phân biệt full/fractional counting; số trích dẫn hiện tại với trích dẫn phát sinh từng năm; OA unknown với false; tăng trưởng phần trăm với quy mô nền; năm chưa hoàn tất với cả năm.

## 6. Thí nghiệm hệ thống

Môi trường, image/code version, workers/core/RAM, dữ liệu và cache policy. Trình bày join strategy, skew mitigation, layout/pruning, tăng dữ liệu, scale-out và fault recovery. Lưu median/biến động qua ít nhất 3 run, plan/DAG, shuffle/spill/task skew và pod metrics. Giải thích bottleneck bằng bằng chứng.

## 7. Dashboard và tái lập

Schema đã công bố, dataset/chart/filter, thời gian tải, export ZIP; hướng dẫn dựng lại; thời gian và khó khăn của thành viên kiểm tra độc lập. Lưu video dự phòng.

## 8. Đánh giá theo rubric và giới hạn

Data/model 15%; storage 10%; joins 20%; analytics 15%; execution plan/performance 15%; scalability/skew/fault 15%; dashboard 5%; report/reproducibility/presentation 5%. Nêu trung thực mục chưa đo được và ảnh hưởng đến kết luận.
