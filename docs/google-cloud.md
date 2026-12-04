# Triển khai Google Cloud theo từng bước và kiểm soát chi phí

Ngày đối chiếu tài liệu/giá: 2026-11-30. Các mức dưới đây là USD trước thuế/tỷ giá, là ước tính có giả định, không phải báo giá hay giới hạn thanh toán. Chưa có tài nguyên Google Cloud nào được tạo trong phiên làm việc này.

## A. Có thể miễn phí đến mức nào?

1. **Phát triển và kiểm thử trên Docker của máy nhóm:** không phát sinh phí Google Cloud.
2. **Free Trial:** tài khoản mới đủ điều kiện hiện được Google công bố $300 credit, dùng trong 90 ngày. Cần tự đăng ký và xác minh theo yêu cầu Google. Không mặc định tài khoản đã từng dùng Google Cloud còn được nhận ưu đãi. Kiểm tra số dư và ngày hết hạn trên chính billing account.
3. **GKE Free Tier:** $74.40/tháng/billing account bù phí quản lý một cluster zonal Standard hoặc Autopilot tương đương; **không miễn phí node VM và mọi ổ đĩa**. Credit được chia sẻ nếu billing account có nhiều cluster. Giữ một cluster zonal, release channel Regular, không chọn Extended.
4. Always Free có giới hạn nhỏ như e2-micro ở vùng đủ điều kiện; cấu hình đó không đủ làm toàn bộ workload phân tán Project 4. Không hứa dự án này chạy miễn phí vĩnh viễn.

Nguồn: [Free Trial FAQ](https://cloud.google.com/signup-faqs), [Free Program](https://docs.cloud.google.com/free/docs/free-cloud-features), [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing).

Nếu tài nguyên sử dụng đều thuộc phạm vi credit, credit còn hạn và còn số dư, tiền tự trả có thể là $0. Không bấm nâng cấp billing account hoặc chấp nhận chi phí chỉ vì thấy hướng dẫn này; hãy kiểm tra điều kiện và giới hạn tài khoản trước. Quota trial có thể không đủ cho lượt thí nghiệm lớn.

## B. Phương án đề xuất và dự toán trước

Để giữ code hiện có và kiểm soát số máy: **GKE Standard zonal tại us-central1-a**. Một node dịch vụ gắn nhãn `lake-role=core`; node pool Spark gắn nhãn `lake-role=worker`, tăng từ 1 lên 2 rồi 4 khi thực nghiệm. Không chạy Spark và toàn bộ BI cùng lúc trong cấu hình tiết kiệm.

- Core: 1 VM e2-standard-4, 4 vCPU/16 GiB RAM; giá niêm yết dùng tính toán $0.13402284/giờ.
- Worker: mỗi VM e2-standard-2, 2 vCPU/8 GiB RAM; $0.06701142/giờ.
- Boot disk: 50 GB pd-standard mỗi VM.
- Dữ liệu: tính dự phòng theo tổng PVC 270 GiB = MinIO 250 + Postgres 10 + evidence 10. Pilot có thể bắt đầu MinIO 100 GiB; chỉ mở rộng khi cần.
- Persistent Disk Standard: khoảng $0.04/GB-tháng tại us-central1. Hiệu năng thấp hơn lựa chọn balanced; phải quan sát I/O. Giữ cùng loại disk khi so sánh thí nghiệm.
- Node có IPv4 ngoài để tải image/nguồn mà không dựng Cloud NAT: tính $0.005/IP-giờ. Không dựng LoadBalancer, Ingress, Cloud SQL hoặc NAT trong phương án này.

Nguồn giá: [VM](https://cloud.google.com/products/compute/pricing/general-purpose), [disk](https://cloud.google.com/products/block-storage), [IPv4](https://cloud.google.com/vpc/network-pricing), [Artifact Registry](https://cloud.google.com/artifact-registry/pricing).

Công thức tính gần đúng, quy ước 730 giờ/tháng:

```text
N = số worker VM
VM/giờ = 0.13402284 + N × 0.06701142
IPv4/giờ = (1 + N) × 0.005
Disk/giờ = [270 + (1 + N) × 50] × 0.04 / 730
Tổng = VM + IPv4 + disk + các khoản phát sinh thực tế
```

| Chế độ | VM đang chạy | Giá cơ sở xấp xỉ/giờ | Chạy 8 giờ |
|---|---|---:|---:|
| Xem dashboard sau ETL | 1 core, 0 worker | $0.16 | $1.28 |
| Pilot và Spark 1 worker | 1 core + 1 worker | $0.23 | $1.84 |
| Spark 2 worker | 1 core + 2 worker | $0.31 | $2.48 |
| Spark 4 worker | 1 core + 4 worker | $0.46 | $3.68 |

Bảng giả định phí quản lý cluster được GKE Free Tier bù, cùng một zone, disk đúng loại/dung lượng ở trên. Nếu không còn GKE free credit, cộng khoảng $0.10/giờ cho cluster ở mức giá quản lý cơ bản. Chưa tính thuế, egress/download ra Internet, thêm disk/snapshot, registry vượt miễn phí, logging/monitoring ngoài hạn mức hoặc tài nguyên vô tình tạo thêm.

**Ngân sách kế hoạch ban đầu: khoảng $25–50 cho các buổi thử nghiệm tập trung**, nếu tổng khoảng 40–80 giờ, tài nguyên tắt khi nghỉ và không phải quét nguồn quá lớn. Đây không phải trần chi phí. Pilot mới cho biết ETL/benchmark thực tế cần bao lâu. Không để 5 VM chạy suốt: riêng cấu hình cao nhất gần $11/ngày hoặc hơn $330/tháng theo giả định trên.

Khi cả hai node pool về 0, PVC vẫn tính tiền: riêng 270 GiB pd-standard khoảng $10.80/tháng, cộng image và tài nguyên còn giữ. Ví dụ registry 5 GiB lưu cả tháng: khoảng (5−0.5)×$0.10 = $0.45/tháng, nếu hạn mức miễn phí còn dùng được. Không xóa raw rồi tải lại hằng ngày chỉ để tiết kiệm vài chục cent tiền disk.

## C. Quy ước thực hiện

- **TỰ LÀM:** thao tác chủ tài khoản phải thực hiện: đăng ký, billing, quota, đăng nhập, chọn budget và cho phép chi phí.
- **CHẠY LỆNH:** bạn có thể chạy theo hướng dẫn sau khi đã kiểm tra biến và tài khoản. Không có lệnh tạo cloud nào được tự chạy bởi tác giả tài liệu này.
- Tất cả lệnh bên dưới dùng **PowerShell trên máy Windows đang chứa dự án**, không trộn sang Bash/Cloud Shell. Mỗi khối dùng lại các biến đã khai báo; nếu mở terminal mới phải khai báo lại.
- Cloud Shell tiện cho xem trạng thái nhưng không nên dùng để build toàn bộ image dự án trong dung lượng home nhỏ. Tận dụng Docker/image đã build trên máy này.

## 1. Đăng ký và kiểm tra credit — TỰ LÀM, chưa tạo VM

Mở Google Cloud Console bằng tài khoản nhóm chọn. Đăng ký Free Trial nếu đủ điều kiện; tự nhập thông tin thanh toán/xác minh vào trang Google. Vào Billing kiểm tra: loại billing account, số dư credit, ngày hết hạn. Ghi lại cho cả nhóm; không gửi thông tin thẻ hoặc mật khẩu.

Nếu dùng credit do trường cấp, kiểm tra các dịch vụ được phép và thời hạn. Không chia nhỏ nhiều tài khoản để lách điều kiện trial.

## 2. Tạo project riêng và budget — TỰ LÀM

Trong Console tạo project riêng, ví dụ tên hiển thị `Scientific Knowledge Lake`; lấy **Project ID** duy nhất. Liên kết đúng billing account có credit. Không dùng chung project đang chứa ứng dụng khác.

Billing → Budgets & alerts: tạo budget ví dụ **$30 hoặc $50**, cảnh báo 50%, 80%, 100%; chọn scope project này. Kiểm tra cài đặt tính credit để hiểu cảnh báo đang theo chi phí trước hay sau khuyến mại; theo dõi số dư trial riêng.

**Budget cảnh báo thông thường không tự chặn GKE/VM khi chạm ngưỡng.** Không coi nó là công tắc ngắt chi tiêu. Nguồn: [Google Billing budgets](https://docs.cloud.google.com/billing/docs/how-to/budgets).

## 3. Chuẩn bị công cụ và đăng nhập — TỰ LÀM

Cài [Google Cloud CLI cho Windows](https://docs.cloud.google.com/sdk/docs/install-sdk). Docker và kubectl đã có trên máy dự án, nhưng vẫn kiểm tra:

```powershell
Set-Location D:\projects\bigdata\project
gcloud version
docker version
kubectl version --client
gcloud auth login
gcloud components install gke-gcloud-auth-plugin
```

Trình duyệt đăng nhập phải do bạn hoàn tất. Không gửi OAuth token cho người khác. Không cần tạo service-account JSON key cho hướng dẫn này.

```powershell
$ProjectId = 'THAY_PROJECT_ID_CUA_BAN'
$Region = 'us-central1'
$Zone = 'us-central1-a'
$Cluster = 'scientific-lake'
$Repo = 'lake-images'
$Registry = "$Region-docker.pkg.dev/$ProjectId/$Repo"
$NodeSA = "gke-lake-node@$ProjectId.iam.gserviceaccount.com"
gcloud config set project $ProjectId
gcloud auth list
gcloud projects describe $ProjectId
```

Đối chiếu tài khoản đang active và Project ID. Biến `$ProjectId` không phải project name hiển thị.

## 4. Kiểm tra quota và bật API — TỰ LÀM nếu bị thiếu quyền/quota

```powershell
gcloud services enable compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com
gcloud compute regions describe $Region --format='table(quotas.metric,quotas.limit,quotas.usage)'
```

Trong Console → Quotas & System Limits, lọc Compute Engine và vùng us-central1. Pilot cần khoảng **6 E2 vCPU và 2 external IPv4**; lượt 4 worker cần **12 E2 vCPU và 5 external IPv4**, cùng disk quota. Kiểm tra cả E2 CPUs, total CPUs và in-use addresses nếu có các quota riêng.

Nếu trial không cho 12 CPU/5 IP: dừng ở pilot, kiểm tra quyền tăng quota với Google/trường. Không tự nâng cấp billing vì một thông báo quota. Nếu chỉ đo được 1–2 VM rồi chia thành 4 executor, báo đúng là tăng executor trên 2 máy, không gọi là 4 máy.

## 5. Tạo Artifact Registry và đẩy image — bắt đầu có thể phát sinh phí lưu image

Làm bước này **trước khi bật cluster** để không trả tiền node trong lúc build lâu.

```powershell
gcloud artifacts repositories create $Repo --repository-format=docker --location=$Region --description='Scientific Knowledge Lake images'
gcloud auth configure-docker "$Region-docker.pkg.dev"
docker build -t scientific-lake:test .
docker build -f infra/Dockerfile.minio -t scientific-lake-minio:2025-10-15 .
docker build -f infra/Dockerfile.superset -t scientific-lake-superset:4.1.2 .
docker tag scientific-lake:test "$Registry/scientific-lake:2026-11-30"
docker tag scientific-lake-minio:2025-10-15 "$Registry/scientific-lake-minio:2025-10-15"
docker tag scientific-lake-superset:4.1.2 "$Registry/scientific-lake-superset:4.1.2"
docker push "$Registry/scientific-lake:2026-11-30"
docker push "$Registry/scientific-lake-minio:2025-10-15"
docker push "$Registry/scientific-lake-superset:4.1.2"
```

Repository đã tồn tại thì bỏ lệnh create. Không chọn Cloud Build ở bước này; build dùng máy của bạn. Giữ registry cùng vùng cluster để tránh đường truyền khác vùng không cần thiết.

## 6. Tạo node service account có quyền tối thiểu cần thiết

```powershell
gcloud iam service-accounts create gke-lake-node --display-name='GKE lake nodes'
gcloud projects add-iam-policy-binding $ProjectId --member="serviceAccount:$NodeSA" --role=roles/container.defaultNodeServiceAccount
gcloud artifacts repositories add-iam-policy-binding $Repo --location=$Region --member="serviceAccount:$NodeSA" --role=roles/artifactregistry.reader
```

Nếu không có quyền tạo/grant IAM, chủ project hoặc quản trị viên của trường phải thực hiện. Không thay bằng cấp Owner cho node. Xem [GKE service accounts](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/service-accounts) và [image pull permissions](https://docs.cloud.google.com/kubernetes-engine/docs/troubleshooting/image-pulls).

## 7. Tạo mạng và cluster pilot — TỰ XÁC NHẬN trước khi chạy, bắt đầu tính phí VM

Đọc lại dự toán và credit. Chuẩn bị một buổi có thể theo dõi khoảng 2–4 giờ, đặt nhắc nhở kết thúc buổi. Các lệnh dưới tạo **1 core + 1 worker**, không phải cluster miễn phí.

```powershell
gcloud compute networks create lake-net --subnet-mode=custom
gcloud compute networks subnets create lake-subnet --network=lake-net --region=$Region --range=10.40.0.0/20 --secondary-range=pods=10.44.0.0/16,services=10.45.0.0/20
gcloud container clusters create $Cluster --zone=$Zone --node-locations=$Zone --num-nodes=1 --machine-type=e2-standard-4 --disk-type=pd-standard --disk-size=50 --node-labels=lake-role=core --service-account=$NodeSA --scopes=cloud-platform --network=lake-net --subnetwork=lake-subnet --enable-ip-alias --cluster-secondary-range-name=pods --services-secondary-range-name=services --release-channel=regular --logging=SYSTEM --monitoring=SYSTEM --no-enable-autoscaling --no-enable-autoprovisioning
gcloud container node-pools create spark-workers --cluster=$Cluster --zone=$Zone --node-locations=$Zone --num-nodes=1 --machine-type=e2-standard-2 --disk-type=pd-standard --disk-size=50 --node-labels=lake-role=worker --service-account=$NodeSA --scopes=cloud-platform --no-enable-autoscaling
gcloud container clusters get-credentials $Cluster --zone=$Zone --project=$ProjectId
kubectl get nodes -L lake-role,topology.kubernetes.io/zone
gcloud container node-pools list --cluster=$Cluster --zone=$Zone
```

**Điều kiện qua bước:** đúng 2 VM, cùng zone, một nhãn core và một nhãn worker. Nếu thấy nhiều node hơn hoặc một ComputeClass tự cấp node ngoài dự kiến, kiểm tra cấu hình trước khi triển khai. Không bật node auto-provisioning hoặc autoscaling trong thí nghiệm có số máy cố định.

Lệnh theo [gcloud cluster create](https://docs.cloud.google.com/sdk/gcloud/reference/container/clusters/create); chưa thực thi trên tài khoản của bạn. Nếu một phiên bản CLI thay đổi flag, kiểm tra `gcloud container clusters create --help` và thông báo trước khi bỏ qua tùy chọn kiểm soát chi phí.

## 8. Render cấu hình GKE rẻ hơn — chỉ tạo file local

Dùng Python trong .venv đã có hoặc image dự án. Các lệnh dưới dùng .venv trên máy này:

```powershell
$RunId = 'pilot_001'
$PipelineJob = 'lake-pipeline-' + $RunId.Replace('_', '-')
.venv/Scripts/python.exe -m infra.render --registry $Registry --run-id $RunId --code-version working_copy
.venv/Scripts/python.exe -m infra.gcp_profile --minio-gib 100
```

Profile tạo `data/gcp/`: pd-standard, service/driver nằm core, một Trino worker cho giai đoạn BI, Spark executor nằm worker pool và tối đa một executor mỗi VM. Nó không tạo cloud resource. Mỗi lần backfill dùng Run ID mới và code version thực tế, không giữ `working_copy` trong báo cáo cuối.

```powershell
kubectl create namespace lake
kubectl apply -f data/lake-credentials.secret
kubectl apply -f data/gcp/storageclass.yaml
kubectl apply -f data/gcp/stack.yaml
kubectl -n lake get pods,pvc
kubectl -n lake rollout status deployment/postgres --timeout=300s
kubectl -n lake rollout status deployment/minio --timeout=300s
```

Namespace đã có thì bỏ create. Không commit file secret trong data. Với WaitForFirstConsumer, PVC evidence có thể Pending khi chưa có pod dùng nó; PVC MinIO/Postgres cần Bound và pod Ready. Nguồn: [GKE persistent volumes](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/persistent-volumes).

**Chưa apply Trino/Superset ở giai đoạn Spark.** Chúng sẽ dùng thêm tài nguyên mà chưa phục vụ việc ETL.

## 9. Chạy dữ liệu nhỏ trước — phần nhóm cần chốt manifest

Sinh `data/locked.json` bằng CLI `ingest.lock` theo [runbook mục dữ liệu](runbook.md). Bắt đầu bằng Works + Institutions + Topics có đủ quan hệ liên quan; Authors là tùy chọn. Không dùng ví dụ placeholder như dữ liệu thật.

```powershell
kubectl -n lake create configmap lake-locked-input --from-file=locked.json=data/locked.json
kubectl apply -f data/gcp/ingest-job.yaml
kubectl -n lake wait --for=condition=complete job/lake-ingest --timeout=3600s
kubectl -n lake logs job/lake-ingest
```

Nếu thất bại, xem log trước, không tăng retry vô hạn. Resolved manifest được lưu vào bucket results theo `manifests/<run-id>.json`. Để tải manifest mà không mở MinIO ra Internet, mở terminal PowerShell thứ hai:

```powershell
kubectl -n lake port-forward service/minio 9000:9000
```

Ở terminal dự án, có thể dùng Python/boto3 đọc credential từ file local và tải đúng manifest. Lệnh không in credential:

```powershell
.venv/Scripts/python.exe -c "import json,boto3; from pathlib import Path; c=json.loads(Path('data/lake-credentials.secret').read_text())['stringData']; s=boto3.client('s3',endpoint_url='http://127.0.0.1:9000',aws_access_key_id=c['AWS_ACCESS_KEY_ID'],aws_secret_access_key=c['AWS_SECRET_ACCESS_KEY']); s.download_file('results','manifests/$RunId.json','data/manifest.json')"
kubectl -n lake create configmap lake-input --from-file=manifest.json=data/manifest.json
kubectl apply -f data/gcp/pipeline-job.yaml
kubectl -n lake wait --for=condition=complete "job/$PipelineJob" --timeout=3600s
kubectl -n lake logs "job/$PipelineJob"
```

Nếu ConfigMap đã tồn tại, cập nhật nội dung có kiểm soát trước một run mới; không đổi manifest dưới chân job đang chạy. Nếu inventory vượt giới hạn ConfigMap, dùng PVC/file mount thay vì làm nhỏ manifest bằng cách bỏ provenance.

**Điều kiện qua bước:** có schema `run_pilot_001`, DQ pass, đủ dimension coverage, Gold đúng và một dòng publication. Nếu chưa đạt, sửa dữ liệu/logic trên pilot; không chạy hàng chục GB để thử vận may.

## 10. Mở rộng dữ liệu thật, không tăng tài nguyên khi chưa cần

Sau pilot, ước lượng thời gian bằng throughput đo được và kiểm tra số dư credit. Tạo subset nhỏ/vừa/lớn có manifest và quan hệ đầy đủ. Không tải tất cả Authors chỉ vì Works mới 20 GB.

Nếu cần tăng MinIO từ 100 lên 250 GiB, dùng StorageClass cho phép mở rộng:

```powershell
kubectl -n lake edit pvc minio-data
```

Đổi requests.storage thành `250Gi`, lưu và kiểm tra `kubectl -n lake get pvc`. Disk không thu nhỏ lại bằng cách sửa xuống 100. Chỉ tăng đủ cho raw + Silver + Gold + snapshot + các layout thí nghiệm; giá tính theo dung lượng provisioned, không chỉ byte đã ghi.

## 11. Thí nghiệm 1 → 2 → 4 worker VM

Đọc [ma trận thí nghiệm](experiments.md). Trước mỗi mức, resize đúng node pool, rồi chờ Ready:

```powershell
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=spark-workers --num-nodes=2
kubectl get nodes -L lake-role
```

Lặp với num-nodes=1, 2, 4. Kiểm tra quota trước mức 4. Profile dùng required pod anti-affinity nên một executor mỗi worker VM; nếu thiếu worker, executor Pending thay vì âm thầm dồn lên một máy.

Sao chép benchmark manifest local cho mỗi lượt. Sửa bốn nơi trước khi apply: metadata.name (duy nhất), `SPARK_WORKERS` (bằng số worker VM), `--schema` (đã published), `--label` (duy nhất, thể hiện variant và số máy). Bản template gốc có label `smj_w2`; với 1 worker phải đổi thành `smj_w1` để tránh ghi nhãn sai.

```powershell
Copy-Item data/gcp/benchmark-job.yaml data/gcp/benchmark-w2.yaml
# Mở benchmark-w2.yaml và sửa các trường nêu trên.
kubectl apply -f data/gcp/benchmark-w2.yaml
```

Đo ít nhất 3 lần mỗi cấu hình; giữ dữ liệu, core/RAM mỗi executor, loại node/disk như nhau. Không bật Trino/Superset trong lúc đo Spark. Dùng Spot có thể giảm giá nhưng gián đoạn tự phát làm nhiễu benchmark; baseline đầu tiên dùng VM thông thường.

Gây lỗi executor là bước chủ động sau khi đã có baseline và đúng app/stage; dùng script và hướng dẫn [fault injection](experiments.md), không xóa VM/MinIO/Postgres để thay cho thử lỗi executor.

## 12. Bật Trino/Superset khi xử lý xong

Chờ các Spark job kết thúc, lưu evidence, sau đó giảm worker pool về 0; core vẫn chạy storage/BI:

```powershell
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=spark-workers --num-nodes=0
kubectl apply -f data/gcp/trino.yaml
kubectl -n lake rollout status deployment/trino --timeout=600s
kubectl -n lake rollout status deployment/trino-worker --timeout=600s
kubectl -n lake exec deployment/postgres -- sh -c 'createdb -U "$POSTGRES_USER" superset'
$superset = (Get-Content -Raw -Encoding utf8 data/gcp/superset.yaml) -split '(?m)^---\s*$', 2
$superset[0] | kubectl apply -f -
kubectl -n lake wait --for=condition=complete job/superset-init --timeout=600s
$superset[1] | kubectl apply -f -
kubectl -n lake rollout status deployment/superset --timeout=600s
kubectl -n lake exec deployment/superset -- python /app/infra/dashboard.py --schema "run_$RunId"
kubectl -n lake port-forward deployment/superset 8088:8088
```

`createdb` và `superset-init` chỉ chạy lần đầu. Chạy từng lệnh và chỉ tạo Deployment sau khi Job báo `condition met`. Nếu Job lỗi hoặc hết thời gian chờ, xem `kubectl -n lake logs job/superset-init` trước khi tiếp tục. Job và Pod web cùng khởi động có thể tranh nhau tạo bảng quyền trong database metadata.

Mở http://127.0.0.1:8088 trong trình duyệt, đăng nhập bằng `student` và mật khẩu Superset trong secret local. Nhóm có thể dùng port-forward để xem dashboard. Kiểm tra biểu đồ và thử các bộ lọc đã cấu hình trước khi export.

Nếu pod Pending do tài nguyên, xem describe/events trước. Chạy theo giai đoạn; không thêm nhiều node một cách mù quáng. Cấu hình pilot không bảo đảm đạt SLA cho mọi query 60 GB.

## 13. Cuối mỗi buổi: xuất evidence và ngừng VM

Trước khi tắt, bảo đảm job không còn chạy và evidence đã lưu bền vững (PVC/results bucket). Copy plan, JSONL, event log và dashboard export ra máy nhóm; không tải toàn bộ raw về Việt Nam chỉ để sao lưu nếu chưa dự toán egress.

```powershell
kubectl -n lake get jobs,pods
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=spark-workers --num-nodes=0
gcloud container clusters resize $Cluster --zone=$Zone --node-pool=default-pool --num-nodes=0
gcloud container node-pools list --cluster=$Cluster --zone=$Zone
gcloud compute instances list
```

Xác nhận cả hai node pool về 0 và không còn VM node chạy. Không chỉ scale Deployment về 0: node VM còn tồn tại vẫn tính phí. Nguồn: [GKE manage/resize clusters](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/managing-clusters).

Disk/PVC, image và phí quản lý cluster ngoài hạn mức vẫn có thể phát sinh. Ngày hôm sau bật core-pool trước (tên mặc định là default-pool), chờ storage Ready, scale Trino/Superset về 0 nếu chuẩn bị đo Spark, rồi mới bật worker pool.

## 14. Kết thúc môn: xóa tài nguyên sau khi sao lưu — TỰ XÁC NHẬN, có mất dữ liệu

Đây là nhánh kết thúc vĩnh viễn, không phải cách nghỉ qua đêm. Export báo cáo, event log, dashboard ZIP, manifest và giữ secret backup an toàn trước khi làm.

```powershell
kubectl delete namespace lake
gcloud container clusters delete $Cluster --zone=$Zone
gcloud compute disks list
gcloud compute addresses list
gcloud artifacts repositories list --location=$Region
```

StorageClass dùng reclaimPolicy Delete; xóa PVC/namespace có thể xóa ổ chứa raw/catalog. Vì vậy chỉ làm sau khi đã quyết định bỏ dữ liệu. Xóa đúng disk còn sót theo danh sách, không xóa hàng loạt bằng wildcard. Registry vẫn tính phí nếu giữ image; chỉ xóa repo khi không còn cần tái dựng:

```powershell
gcloud artifacts repositories delete $Repo --location=$Region
```

Nếu project này chỉ dùng cho môn học, nhóm có thể chọn xóa cả project trong Console sau khi kiểm tra không chứa tài nguyên khác. Cuối cùng vào Billing → Reports/Cost table kiểm tra chi phí và tài nguyên còn sót; báo cáo chi phí có thể cập nhật trễ.

## Thứ tự ngắn gọn để thực hiện ngay

Hôm nay: kiểm tra trial/credit → tạo project riêng và budget → cài/đăng nhập gcloud → kiểm tra quota → build/push image. Chỉ bắt đầu tạo GKE khi đã có thời gian theo dõi pilot và đã chấp nhận dự toán. Khi đã có Project ID, trạng thái credit/quota và ngân sách nhóm chọn, có thể kiểm tra cấu hình cụ thể trước lượt tạo tài nguyên tính phí.
