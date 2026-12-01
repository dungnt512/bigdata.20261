# Chạy và kiểm tra

> **Cập nhật 2026-11-30:** Đây là hướng dẫn ban đầu. Pipeline chính hiện là `pipeline.py`, có schema theo phiên bản và DQ gate/Gold/publication. Xem [runbook hiện tại](runbook.md) và [báo cáo kiểm chứng](implementation-status.md). Không dùng `etl/build_tables.py` cũ làm đường công bố chính.

## Kiểm tra không cần dependency bổ sung

Từ thư mục gốc dự án, dùng Python từ 3.11:

```powershell
python -X utf8 -m unittest discover -s tests -v
python -X utf8 -m etl.local_demo
```

Output demo ở results/local, đã gitignore. Fixture là dữ liệu giả, không đại diện OpenAlex.

## Downloader local

Manifest là JSON array gồm key, url, size (byte), sha256. Khóa nguồn/checksum trước; không lấy checksum của bản tải lỗi làm chuẩn.

```powershell
python -m ingest.download manifest.json --raw data/raw
```

Chạy lại xác minh size/hash/gzip. File lỗi không ghi đè raw; cần điều tra nguồn nếu raw tồn tại nhưng sai checksum. Hiện cần filesystem hỗ trợ hard link, chưa retry/resume, chỉ staging local và chưa ghi S3.

## Tích hợp Spark — chưa chạy

Môi trường dự kiến: Python 3.11, Java 17, Spark 3.5.7. Pin Iceberg runtime tương thích Spark 3.5 Scala 2.12, AWS bundle cùng Iceberg version và JDBC PostgreSQL driver. Đối chiếu release docs rồi build image; chưa có image đã kiểm chứng.

infra/*.example là template, chưa phải manifest deploy được. Cần credential qua Secret, endpoint đúng service, bucket/PVC/catalog DB và RBAC. Không dùng credential minh họa.

Gửi package etl bằng --py-files hoặc copy vào image. Sau khi cấu hình catalog:

```bash
spark-submit --properties-file /config/spark-defaults.conf /app/etl/build_tables.py --entity works --input 's3a://raw/FROZEN_WORKS_PATH/*.gz'
```

**Chú ý:** S3FileIO trong template phục vụ Iceberg. Đọc raw qua s3a cần Hadoop S3A tương thích Hadoop đi kèm và credential riêng; hoặc mount raw đã tải rồi dùng đường dẫn local/shared. Chỉ có AWS bundle chưa đủ để đọc raw s3a.

Chạy Works trước, rồi Authors/Institutions/Topics với đường dẫn tương ứng. Full rebuild thay thế từng bảng; tạm dừng serving, kiểm tra mọi bảng rồi công bố dataset. Không chạy đồng thời nhiều rebuild.

Trino: chọn catalog iceberg, schema sci rồi chạy SQL. SQL không ghi cứng catalog để dùng cả fixture và Trino.

Smoke test trước dữ liệu lớn: tạo namespace sci; Spark ghi lake.sci.smoke một dòng; Trino đọc iceberg.sci.smoke; chạy lại và kiểm tra không trùng. Chỉ sau bước này mới đánh dấu tương thích stack đạt.
