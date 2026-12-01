# Bộ thí nghiệm Project 4

Mọi benchmark phải dùng schema đã có trong `lake.control.publications`. Các số đo fixture chỉ kiểm tra công cụ, không dùng làm kết quả bài nộp.

## Cách chạy

Trong Spark driver có cùng image/config catalog với pipeline:

```bash
/opt/spark/bin/spark-submit --properties-file /tmp/spark-defaults.conf /app/experiments/benchmark.py --schema run_pilot_001 --variant smj --label smj_w2 --repeats 3 --output /evidence
```

Trên Kubernetes dùng Job benchmark đã chuẩn bị; launcher `infra.launch` tạo executor thật. Đổi SPARK_WORKERS thành 1, 2, 4, giữ 1 core và 2g memory mỗi executor theo launcher. Dynamic allocation tắt để tránh thay số worker giữa run. Đây là tăng tổng tài nguyên; không mô tả là thí nghiệm giữ tổng tài nguyên cố định.

Workload: khử trùng công trình–tổ chức, join với Works và Institutions, tổng hợp theo quốc gia/năm. Tính đầy đủ output rồi collect phần tổng hợp nhỏ, không collect bảng chi tiết lớn. Runtime gồm thực thi và đưa aggregate về driver. Chưa tính thời gian ghi output Parquet. Lưu initial/final plan sau action.

**Bổ sung join lớn × lớn:** `--workload collaboration --variant smj` chạy self-join toàn bộ tập công trình–tổ chức theo work_id, sinh các cặp institution_a < institution_b và tổng hợp theo năm. Chỉ collect tổng cuối nhỏ; toàn bộ self-join phải thực thi. So với `--variant repartition` hoặc các `--layout none/year/bucket`, cùng dữ liệu và year filter. Không cho broadcast cho workload này. Repartition có thể không nhanh hơn nếu plan SMJ vốn đã shuffle theo cùng khóa; phải giải thích bằng plan, không mặc định gọi đó là tối ưu.

```bash
spark-submit --properties-file /tmp/spark-defaults.conf /app/experiments/benchmark.py --schema run_pilot_001 --workload collaboration --variant smj --label collab_smj --repeats 3 --output /evidence
spark-submit --properties-file /tmp/spark-defaults.conf /app/experiments/benchmark.py --schema run_pilot_001 --workload collaboration --variant repartition --label collab_repartition --repeats 3 --output /evidence
```

Chạy self-join này trong các trục data-scale, scale-out và fault recovery. Hyperauthored works có k tổ chức sinh k(k−1)/2 cặp; ghi nhận hiện tượng này thay vì tự loại các work lớn giữa hai cấu hình. Digest của workload collaboration là số cặp theo năm; nó không thay kiểm tra chi tiết cặp tổ chức trong bảng Gold và các invariant độc lập.

## Ma trận thí nghiệm

| Trục | Các run | Điều kiện giữ nguyên |
|---|---|---|
| Join strategy | smj, bhj, shj, aqe | Cùng snapshot, percent, workers, core/RAM; BHJ chỉ khi dimension đủ nhỏ |
| Skew | smj đối chứng, aqe, salt | Cùng dữ liệu; lưu top keys, share và task max/median theo stage |
| Data scale | --percent 25, 50, 100 | Cùng worker; mẫu hash work_id với seed 42 lồng nhau, relations lọc qua Works |
| Scale-out | SPARK_WORKERS=1, 2, 4 | Cùng percent và query; ba lần mỗi cấu hình |
| Partitioning | --layout none, year, bucket | Cùng dữ liệu và query; chạy cả có/không --year 2023 |
| Recovery | baseline không lỗi và cùng workload bị kill executor | Cùng dữ liệu, tài nguyên và phiên bản code |

AQE ở bộ này so khả năng thích nghi/coalesce/skew khi tắt auto broadcast; không tuyên bố nó tự đổi sang broadcast. SMJ/BHJ/SHJ kiểm tên operator sau action. Hint áp dụng ở nhiều cạnh join của workload, vì vậy phải xem toàn plan chứ không quy mọi chênh lệch cho một cạnh duy nhất.

Salting hiện chỉ hỗ trợ inner equijoin, giữ semantics duplicate và null của inner join; đã kiểm bằng exceptAll hai chiều. Nó dùng 16 salt trên top 10 institution keys. Khi subset không có skew đáng kể, phải báo đúng là không thấy lợi ích, không tạo kết luận skew từ thời gian tổng đơn lẻ.

Layout bucket dùng year + bucket(16, work_id). Việc ghi layout và các phép đếm chẩn đoán diễn ra ngoài timer, nhưng có thể làm ấm cache hệ điều hành/object store. Cache Spark được clear; không gọi đó là benchmark cold-cache hoàn toàn. Đổi thứ tự run hoặc tách application, công bố điều kiện cache.

## Thu metric và đối soát

Sau khi Spark application kết thúc, tải đúng event log không nén về máy:

```bash
python -m experiments.event_metrics spark-event-log --output metrics.json
python -m experiments.compare smj_w2.jsonl bhj_w2.jsonl aqe_w2.jsonl salt_w2.jsonl
```

compare từ chối nếu digest output, input_rows hoặc percent khác nhau. Nó chỉ dùng cho cùng dữ liệu; không so digest giữa mẫu 25% và 100%. Ghi median/min/max ba lần chạy. Scale-out: S(p)=T(1)/T(p), E(p)=S(p)/p. Báo cả thời gian và tài nguyên, không chỉ speedup.

Event parser tính cả task retry cho chi phí thực tế; shuffle read là local + remote, peak task execution memory dùng MAX, không cộng peak. Missing metric là null. Task duration max/median có cả theo stage để không trộn các stage có bản chất khác nhau. Peak execution memory không phải RSS hoặc tổng RAM executor: cần thêm metric pod/CPU/GC/network từ cluster và Spark UI. Không suy ra bandwidth mạng chỉ từ tổng shuffle bytes.

Partition benchmark bổ sung `EXPLAIN ANALYZE` trên Trino và metadata `$files`, `$partitions` của Iceberg để ghi số file/byte và layout. Không khẳng định lưu cùng bucket tự động loại bỏ shuffle; phải có plan chứng minh.

## Fault injection: cần cluster và một job đủ dài

1. Chạy baseline, lưu digest và event log.
2. Chạy lại cùng query; port-forward Spark UI. Chọn đúng app ID, stage join/shuffle đang active và executor của application này.
3. Lấy tên pod Job driver và truyền `--driver-pod`. Script đọc UID driver trực tiếp và tìm executor theo ownerReferences; không cần gắn label application cho driver client-mode. `--selector` chỉ là kiểm tra bổ sung tùy chọn trên executor.
4. Chạy dry-run trước; nó chỉ chọn pod và lưu evidence:

```bash
python -m experiments.fault --context YOUR_CONTEXT --namespace lake --ui http://127.0.0.1:4040 --app-id YOUR_APP --driver-pod YOUR_DRIVER_JOB_POD --stage 12 --output results/fault-intent.json
```

5. Khi chạy thử lỗi thật, dùng đúng tham số của lượt hiện tại và thêm `--execute`. Script chờ stage đạt ít nhất 25% task hoàn tất, còn task đang chạy, có ít nhất hai executor phù hợp rồi mới xóa đúng một pod. Nếu quá 5 phút không đạt điều kiện, không xóa gì.
6. Ghi thời điểm executor lost, retry/recompute và thời gian hoàn thành. So digest giữa baseline và run lỗi bằng compare; kiểm event log và ảnh DAG. Bất kỳ khác biệt kết quả nào phải được điều tra trước kết luận phục hồi đúng.

Không tự động gây lỗi MinIO/Postgres/driver. Stack lưu trữ/catalog hiện chưa có HA. Không tuyên bố exactly-once toàn hệ thống chỉ vì Spark tự retry.

## Bằng chứng cần lưu để nộp

Input snapshot/manifest hash; phiên bản code/image; workers/CPU/RAM; runtime từng lần; output digest; plan trước/sau; shuffle, spill, task skew; pod metrics; số file/byte scanned; timestamp và log thử lỗi; phân tích vì sao nhanh/chậm. Không thay chỗ thiếu số liệu bằng số 0 hoặc hình minh họa.
