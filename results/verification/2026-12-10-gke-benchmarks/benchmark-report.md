# Kết quả benchmark GKE trên pilot OpenAlex

Hoàn tất **17 Job, 51 lượt đo** trong khoảng **82 phút** tính từ khi Job đầu bắt đầu đến khi Job cuối hoàn tất. Snapshot ngày 2026-10-14, schema run_pilot_003, khoảng **1,21 GB đầu vào nén**.

Runtime đo truy vấn Spark và collect kết quả tổng hợp. Các cột I/O và bộ nhớ là trung vị của ba lượt. Peak task memory là bộ nhớ thực thi của task, khác với RAM toàn executor.

## Chiến lược join và skew

| Lượt | Dòng input join | Trung vị (s) | Input (MiB) | Shuffle đọc (MiB) | Shuffle ghi (MiB) | Peak task memory (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| [country_smj_w1](country_smj_w1/country_smj_w1.jsonl) | 62,501 | 46.17 | 8.53 | 27.27 | 27.27 | 192.44 |
| [country_bhj_w1](country_bhj_w1/country_bhj_w1.jsonl) | 62,501 | 36.05 | 8.53 | 24.86 | 24.86 | 257.06 |
| [country_shj_w1](country_shj_w1/country_shj_w1.jsonl) | 62,501 | 45.71 | 8.53 | 27.27 | 27.27 | 128.31 |
| [country_aqe_w1](country_aqe_w1/country_aqe_w1.jsonl) | 62,501 | 19.02 | 8.53 | 21.33 | 21.33 | 194.50 |
| [country_salt_w1](country_salt_w1/country_salt_w1.jsonl) | 62,501 | 49.14 | 8.53 | 28.22 | 28.22 | 192.37 |

## Tăng dữ liệu trên pilot

| Lượt | Dòng input join | Trung vị (s) | Input (MiB) | Shuffle đọc (MiB) | Shuffle ghi (MiB) | Peak task memory (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| [collab_p25_w1](collab_p25_w1/collab_p25_w1.jsonl) | 15,836 | 34.56 | 15.74 | 13.24 | 11.94 | 256.50 |
| [collab_p50_w1](collab_p50_w1/collab_p50_w1.jsonl) | 31,157 | 37.97 | 15.74 | 23.67 | 21.36 | 256.62 |
| [collab_smj_w1](collab_smj_w1/collab_smj_w1.jsonl) | 62,501 | 42.55 | 15.74 | 42.76 | 38.84 | 256.87 |

## Partition layout

| Lượt | Dòng input join | Trung vị (s) | Input (MiB) | Shuffle đọc (MiB) | Shuffle ghi (MiB) | Peak task memory (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| [collab_layout_none_all](collab_layout_none_all/collab_layout_none_all.jsonl) | 62,501 | 15.07 | 1.59 | 2.92 | 2.92 | 128.37 |
| [collab_layout_none_2023](collab_layout_none_2023/collab_layout_none_2023.jsonl) | 1,786 | 16.24 | 1.74 | 0.10 | 0.10 | 128.37 |
| [collab_layout_year_all](collab_layout_year_all/collab_layout_year_all.jsonl) | 62,501 | 17.64 | 1.39 | 4.25 | 4.25 | 128.37 |
| [collab_layout_year_2023](collab_layout_year_2023/collab_layout_year_2023.jsonl) | 1,786 | 7.14 | 0.02 | 0.10 | 0.10 | 128.37 |
| [collab_layout_bucket_all](collab_layout_bucket_all/collab_layout_bucket_all.jsonl) | 62,501 | 74.89 | 4.38 | 8.02 | 8.02 | 128.37 |
| [collab_layout_bucket_2023](collab_layout_bucket_2023/collab_layout_bucket_2023.jsonl) | 1,786 | 8.08 | 0.05 | 0.17 | 0.17 | 128.37 |

## Tăng worker và phục hồi

| Lượt | Dòng input join | Trung vị (s) | Input (MiB) | Shuffle đọc (MiB) | Shuffle ghi (MiB) | Peak task memory (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| [collab_smj_w1](collab_smj_w1/collab_smj_w1.jsonl) | 62,501 | 42.55 | 15.74 | 42.76 | 38.84 | 256.87 |
| [collab_smj_w2](collab_smj_w2/collab_smj_w2.jsonl) | 62,501 | 26.71 | 15.74 | 42.76 | 38.84 | 256.87 |
| [collab_smj_w4](collab_smj_w4/collab_smj_w4.jsonl) | 62,501 | 17.38 | 15.74 | 42.76 | 38.84 | 256.87 |
| [collab_fault_w2](collab_fault_w2/collab_fault_w2.jsonl) | 62,501 | 51.61 | 15.74 | 42.76 | 38.84 | 256.87 |

## Diễn giải và giới hạn

- AQE giảm trung vị **58.8%** so với Sort-Merge đối chứng. Final plan có AQEShuffleRead coalesced. Số đo này chưa cô lập riêng tác động của xử lý skew.
- Với lọc năm 2023, layout theo năm nhanh hơn layout không partition. Chỉ so trong cùng nhóm layout. Thời gian xây bảng nằm ngoài phần đo. Cột Input lấy từ event log Spark.
- Speedup là **1.59×** với 2 worker và **2.45×** với 4 worker. Hiệu suất lần lượt **79.6%** và **61.2%**.
- Spark mất một executor ở stage **21**, sau **82/200 task**, ghi nhận **2 lượt task chạy lại** và executor thay thế. Kết quả khớp lượt đối chứng 2 worker. [Biên bản thử lỗi](collab_fault_w2/fault.json).
- Ba mức 25/50/100% là các mẫu trong pilot. Kết quả hiện tại chưa đo ở quy mô 20–60 GB.

## Minh chứng

- [Tóm tắt từng Job](summary.json) và [đối chiếu kết quả](comparisons.json).
- Mỗi thư mục Job chứa ba số đo trong JSONL, metric trích từ Spark event log và execution plan của lượt đầu. Event log đầy đủ và log Job được lưu riêng ở máy chạy.
- [Ảnh Spark UI](screenshots) gồm SQL, DAG, stage và executor trước/sau thử lỗi.
