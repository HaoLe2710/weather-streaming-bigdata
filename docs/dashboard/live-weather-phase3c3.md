# Phase 3C.3 — Automated Live Snapshot Delivery

## Trạng thái

**Implementation local: đã triển khai và kiểm thử. Azure/R2 deployment: chưa thực hiện, chưa xác minh.** Không tạo bucket/token, không đưa credentials vào repo, không cài hoặc bật timer, không chạy Spark trên Azure trong phase này.

Local snapshot thật tại `results/dashboard-live-weather/20261128T184335Z-dashboard-live-t2h/` được đọc chỉ để xác minh: Delta v12, 756 forecasts, manifest SHA-256 `f05c30fe265e31564be33b3b91e28ec9a4ef62804ae7160b61e687865aabeb76`, snapshot SHA-256 `fcf25e14633e42c5266fd76f96d19a8622e215fb249de67d71f6e8a0d254518f`. Các bytes trong thư mục evidence không bị sửa. Hash này chứng minh nội dung file cục bộ khớp pointer/manifest hiện có; nó không thay cho việc xác minh Azure runtime hoặc continuous operation.

Historical cohort October 2026, frozen model, feature list, model weights, Delta source và snapshot contracts v1 không bị thay đổi.

## Kiến trúc

```mermaid
flowchart LR
  T[systemd timer, mỗi 5 phút] --> L[Host orchestration + flock]
  L --> C[Strict Azure Compose + run/container/resource checks]
  C --> S[Inference container: Spark local[1], driver 2 GiB]
  S --> D[Delta history head]
  D -->|không tăng| N[No row collection; verify local + reconcile delivery]
  D -->|version tăng| E[Read-only versionAsOf export + receipts]
  E --> V[Local pointer/manifest/snapshot verification]
  V -->|PASS| U[Create-only R2 snapshot + manifest]
  U --> R[GET read-back + SHA-256]
  R --> P[Conditional current.json CAS]
  P --> Q[Next.js server-only R2 reader]
  Q --> Z[Pointer + manifest + snapshot + Zod checks]
  Z --> UI[Live Weather API/UI]
```

### Poll, export và tài nguyên

- Unit chạy ở Azure host, không chạy Spark trên Standalone Worker. Mỗi lượt chỉ dùng `docker compose config/ps/exec`, `docker inspect` và `docker stats`; không có `up`, `start`, `stop` hoặc `restart`.
- Trước khi chạy exporter, orchestrator yêu cầu chính xác `docker-compose.yml:compose.azure.yaml:compose.azure.resources.yaml`, xác nhận cả ba file tồn tại, `docker compose config --quiet` thành công, inference container đang `running` với đúng run ID/topic/provider/process, Delta `_delta_log` và receipts có mặt.
- Guard tài nguyên fail-closed nếu CPU inference container >85%, memory >80%, hoặc Docker không trả được số liệu. Exporter chạy `local[1]`, driver 2 GiB, tối đa 15 phút. Không gửi task tới Spark Worker; local Spark vẫn chia sẻ CPU/RAM của inference container nên guard này không thể thay thế Azure soak verification.
- Poll mỗi 5 phút để phát hiện commit mới, theo nhịp xuất hiện forecast hourly. Mỗi poll khởi động một Spark process để đọc Delta history bằng Delta API; **chỉ khi version tăng** mới load forecast rows, đối soát receipts và publish snapshot local. Chi phí dự kiến là tối đa 12 lần kiểm tra Delta history/giờ và tối đa một lần materialize mỗi giờ; đây là cấu hình khởi đầu cần đo trên VM thật.
- Nếu version không đổi, snapshot hiện tại vẫn phải vượt local validation; publisher kiểm tra R2 pointer và tự hoàn tất upload/pointer nếu lần trước bị gián đoạn. Không tạo snapshot mới chỉ để đổi export time.
- Process lock không blocking bao trùm Compose checks, Spark export và upload. Kernel tự nhả lock khi tiến trình kết thúc hoặc bị kill. Lần chạy thứ hai trả `LOCK_BUSY` trước khi thao tác Compose/service/evidence.

### R2 publication

Key layout:

```text
weather/live/20261128T184335Z-dashboard-live-t2h/current.json
weather/live/20261128T184335Z-dashboard-live-t2h/snapshots/<snapshot_id>/snapshot.json
weather/live/20261128T184335Z-dashboard-live-t2h/snapshots/<snapshot_id>/manifest.json
```

1. Validate bytes và identity của current local snapshot.
2. Tạo snapshot và manifest với `If-None-Match: *`; key đã tồn tại chỉ chấp nhận nếu bytes và SHA-256 trùng khớp.
3. Đọc từng object lại từ R2, kiểm tra size và SHA-256. Không dùng ETag làm checksum.
4. Đọc pointer hiện hành. Nếu Delta version từ xa lớn hơn, cùng version nhưng identity khác, hay pointer malformed thì dừng.
5. Publish current pointer cuối cùng bằng `If-None-Match: *` khi chưa có pointer hoặc `If-Match: <ETag hiện tại>` khi đã có. R2 xử lý conditional writes atomically; publisher đọc lại pointer sau ghi.

Cloudflare R2 hiện hỗ trợ conditional `PutObject` với `If-Match`/`If-None-Match` và đánh giá điều kiện tại thời điểm commit; AWS SDK/Boto3 exposes hai tham số này. [Cloudflare conditional operations](https://developers.cloudflare.com/r2/api/s3/conditional-operations/), [Boto3 `put_object`](https://docs.aws.amazon.com/boto3/latest/reference/services/s3/client/put_object.html).

R2 bucket phải private. Cloudflare R2 API tokens có quyền Object Read & Write hoặc Object Read Only và có thể scope đến bucket; Object Read & Write bao gồm read/list nên publisher cần bucket riêng cho live snapshots và token tách biệt với dashboard. Publisher cần GET để thực hiện remote read-back verification. Token không được đưa vào dashboard/browser bundle. [Cloudflare R2 token permissions](https://developers.cloudflare.com/r2/api/tokens/), [bucket privacy defaults](https://developers.cloudflare.com/r2/buckets/create-buckets/).

R2 API token có bucket scope chứ không prefix scope theo object key. Do đó dùng một bucket riêng cho live weather, không đặt artifacts khác trong bucket này. Token dashboard chỉ có Object Read Only. Giới hạn quyền bucket-level phải được chấp nhận khi tạo token.

### Next.js source modes

- `DASHBOARD_LIVE_WEATHER_SOURCE=local|r2`, mặc định `local` để giữ tương thích Phase 3C.2.
- R2 reader dùng endpoint cố định từ server environment và tự dựng key từ run ID/snapshot ID đã validate; không nhận URL từ request.
- Pointer đọc mỗi request với cache động/no-store; artifacts có giới hạn byte, xác minh pointer → manifest SHA → snapshot SHA/byte count → Zod schema → run/version/count identity.
- Freshness được tính lại từ thời điểm request cho snapshot age, source age và retrieval age. Snapshot stale vẫn hiện `STALE`; lỗi credentials/authorization/timeout/R2/integrity trả `UNAVAILABLE` với reason code không chứa thông tin nhạy cảm. API trả 200 cho dữ liệu verified (`FRESH`, `STALE`, `EMPTY`) và 503 cho `UNAVAILABLE`.
- Browser chỉ nhận snapshot đã sanitize. Lỗi request phía browser xóa trạng thái cũ để không giữ nhãn `FRESH`.

## Files trong Phase 3C.3

- `spark/jobs/live_weather_snapshot_export.py`: `--only-if-newer`, đọc history head và skip row collection khi pointer đã ở version hiện tại; version đọc sau đó được truyền nguyên vẹn vào `versionAsOf`.
- `ops/azure_t2h/live_weather_delivery.py`: strict Compose preflight, run identity/resource checks, exclusive lock, `local[1]` command, local verification, structured journal JSON và bounded timeout.
- `ops/azure_t2h/live_weather_r2_publisher.py`: local integrity check, immutable upload, retry/backoff, read-back SHA verification và compare-and-swap pointer.
- `ops/azure_t2h/live_snapshot_requirements.txt`: boto3 runtime dependency cho Azure host.
- `ops/azure_t2h/systemd/weather-live-snapshot-delivery.service.in` và `.timer.in`: chưa cài/bật.
- `dashboard/src/lib/live-weather.server.ts`: LOCAL/R2 server-only loader.
- `dashboard/src/lib/live-weather-schema.ts`: source mode/error reason trong API envelope; snapshot/manifest/pointer schemas vẫn v1.
- `dashboard/src/app/api/live-weather/route.ts`: 200/503 semantics, no-store.
- `dashboard/src/components/live-weather-panel.tsx`: source mode và lỗi delivery, giữ freshness semantics.
- `dashboard/.env.example`: cấu hình mẫu không có credentials; nested ignore cho phép commit riêng example.
- Tests: `tests/test_live_weather_delivery.py`, `tests/test_live_weather_r2_publisher.py`, update exporter/systemd tests, dashboard schema/loader/API/panel tests.

## Local verification

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\test_live_weather_snapshot_export.py tests\test_live_weather_r2_publisher.py tests\test_live_weather_delivery.py tests\test_azure_systemd_units.py
pnpm --dir dashboard test
pnpm --dir dashboard typecheck
pnpm --dir dashboard lint
pnpm --dir dashboard build
pnpm --dir dashboard test:e2e
```

Tests dùng fake S3 client và temporary files, không yêu cầu cloud credentials hoặc live services. Full root pytest và full Python `compileall` vẫn phải chạy trước khi kết luận implementation local.

## Cấu hình Cloudflare thủ công — chưa thực hiện

1. Trong Cloudflare Dashboard → R2, tạo bucket chuyên dụng `weather-live-forecasts`. Giữ public access và custom domain tắt.
2. Tạo API token **Object Read & Write**, giới hạn đúng bucket này cho publisher Azure; dùng API token riêng **Object Read Only**, cũng giới hạn bucket, cho Next.js server.
3. Ghi lại endpoint dạng `https://<32-hex-account-id>.r2.cloudflarestorage.com`, bucket name, Access Key ID và Secret Access Key trong password manager/secret store. Không đặt trong Git, report hay `NEXT_PUBLIC_*`.
4. Không cấu hình Cloudflare Monitoring Worker hoặc D1 cho snapshot này.

Cloudflare Dashboard được dùng vì không cần đưa account token vào repository/CLI. Bucket creation và API token creation chưa được chạy từ local agent.

## Cấu hình Dashboard R2

Trong runtime secret store của Next.js server, khai báo:

```dotenv
DASHBOARD_LIVE_WEATHER_SOURCE=r2
DASHBOARD_LIVE_WEATHER_R2_ENDPOINT=https://<32-hex-account-id>.r2.cloudflarestorage.com
DASHBOARD_LIVE_WEATHER_R2_BUCKET=weather-live-forecasts
DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID=<read-only-access-key-id>
DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY=<read-only-secret-access-key>
```

Không đưa các biến credentials vào build-time browser env. Local mode giữ nguyên:

```dotenv
DASHBOARD_LIVE_WEATHER_SOURCE=local
DASHBOARD_LIVE_WEATHER_DIR=../data/runtime/live-weather/20261128T184335Z-dashboard-live-t2h
```

## Azure cài đặt thủ công — chưa thực hiện

Chạy sau khi code đã được review và đồng bộ vào Azure, có đủ ba Compose files và operator được phép cấu hình R2. Không chạy `ops/azure_t2h/install-systemd.sh` cho Phase này; script đó cài/bật watchdog timer hiện có.

### 1. Kiểm tra source và Compose

```bash
cd /opt/weather-streaming/weather-streaming-bigdata
git status --short
test -f docker-compose.yml && test -f compose.azure.yaml && test -f compose.azure.resources.yaml
export WEATHER_AZURE_RUNTIME=1
export COMPOSE_FILE=docker-compose.yml:compose.azure.yaml:compose.azure.resources.yaml
docker compose --profile t2h-live config --quiet
```

Nếu repository có thay đổi dữ liệu/evidence ngoài ý muốn, overlay thiếu, hoặc compose config lỗi: dừng. Không fallback sang base Compose.

### 2. Cài runtime dependency và cấu hình credentials ngoài repo

```bash
sudo install -d -o root -g root -m 0755 /opt/weather-streaming/venvs
sudo python3 -m venv /opt/weather-streaming/venvs/weather-live-snapshot-delivery
sudo /opt/weather-streaming/venvs/weather-live-snapshot-delivery/bin/python -m pip install --upgrade pip
sudo /opt/weather-streaming/venvs/weather-live-snapshot-delivery/bin/pip install -r ops/azure_t2h/live_snapshot_requirements.txt
sudo install -o root -g root -m 0600 /dev/null /etc/weather-live-snapshot-delivery.env
sudoedit /etc/weather-live-snapshot-delivery.env
```

File secret chỉ có bốn biến `WEATHER_LIVE_R2_ENDPOINT`, `WEATHER_LIVE_R2_BUCKET`, `WEATHER_LIVE_R2_ACCESS_KEY_ID`, `WEATHER_LIVE_R2_SECRET_ACCESS_KEY`. Đừng dùng `set -x`, `env`, `systemctl show -p Environment` hoặc lệnh in file này vào terminal/log.

### 3. Render và kiểm tra unit, chưa bật timer

```bash
REPO_ROOT=/opt/weather-streaming/weather-streaming-bigdata
DEPLOY_USER=<user-thuoc-nhom-docker>
DEPLOY_GROUP=$(id -gn "$DEPLOY_USER")
sudo sed -e "s|@REPO_ROOT@|$REPO_ROOT|g" -e "s|@DEPLOY_USER@|$DEPLOY_USER|g" -e "s|@DEPLOY_GROUP@|$DEPLOY_GROUP|g" \
  "$REPO_ROOT/ops/azure_t2h/systemd/weather-live-snapshot-delivery.service.in" \
  | sudo tee /etc/systemd/system/weather-live-snapshot-delivery.service >/dev/null
sudo install -o root -g root -m 0644 \
  "$REPO_ROOT/ops/azure_t2h/systemd/weather-live-snapshot-delivery.timer.in" \
  /etc/systemd/system/weather-live-snapshot-delivery.timer
sudo systemd-analyze verify \
  /etc/systemd/system/weather-live-snapshot-delivery.service \
  /etc/systemd/system/weather-live-snapshot-delivery.timer
sudo systemctl daemon-reload
sudo systemctl is-enabled weather-live-snapshot-delivery.timer || true
```

Đơn vị timer chỉ được cài file; bước này không enable/start timer. Service chỉ dùng `docker compose config`, `ps`, `exec`, `docker inspect`, `docker stats`; không thay đổi trạng thái Compose.

### 4. Dry-run read-only, không Spark submit/upload

```bash
sudo -u "$DEPLOY_USER" env \
  WEATHER_AZURE_RUNTIME=1 \
  COMPOSE_FILE=docker-compose.yml:compose.azure.yaml:compose.azure.resources.yaml \
  /opt/weather-streaming/venvs/weather-live-snapshot-delivery/bin/python \
  "$REPO_ROOT/ops/azure_t2h/live_weather_delivery.py" \
  --repo-root "$REPO_ROOT" --dry-run
```

Kết quả phải là `DRY_RUN_PASS`, đúng run ID/container, `resource_guard_status=PASS`. Lượt dry-run chỉ kiểm tra config, process, resource và source paths.

### 5. Initial publication và bật scheduler chỉ sau phê duyệt riêng

Sau khi dry-run PASS và owner chấp thuận R2 publication, chạy một lượt:

```bash
sudo systemctl start weather-live-snapshot-delivery.service
sudo journalctl -u weather-live-snapshot-delivery.service -n 80 --no-pager
sudo systemctl status weather-live-snapshot-delivery.service --no-pager
```

Xác minh JSON log có `local_validation_status=PASS`, `upload_status=PASS`, `remote_verification_status=PASS`, pointer status `PUBLISHED_VERIFIED` hoặc `ALREADY_CURRENT`; xác minh object keys/checksums trong R2; cấu hình Next server R2 mode và kiểm tra `/api/live-weather` trả 200/503 cùng reason chính xác. Đây là bước Azure/Cloudflare thực chưa được chạy ở Phase 3C.3.

Chỉ sau khi initial publication và Dashboard verification thành công, mới chủ động enable timer:

```bash
sudo systemctl enable --now weather-live-snapshot-delivery.timer
systemctl list-timers weather-live-snapshot-delivery.timer --all
sudo journalctl -u weather-live-snapshot-delivery.service --since '30 minutes ago' --no-pager
```

## Theo dõi, khôi phục và tắt

- Log mỗi attempt là JSON một dòng trong systemd journal: run/execution ID, start/end UTC, Delta version, snapshot ID, integrity/upload/verification/pointer status, retry count, duration và error category. Không log R2 credentials hoặc Spark stderr thô.
- `NO_CHANGE` nghĩa là Delta version không tăng; không có forecast rows mới được collect. R2 remote pointer vẫn được reconcile để hoàn tất một publication còn dang dở.
- Các lỗi transient R2 retry tối đa 3 lần với backoff 1s/2s; lần timer kế tiếp có thể retry lại. Errors dữ liệu/integrity, credential, same-version conflict, remote pointer ahead và resource guard fail không bị tự sửa.
- Nếu snapshot/manifest đã lên nhưng pointer chưa đổi, lượt sau xác minh immutable bytes rồi thử CAS lại. Nếu immutable key đã tồn tại với bytes khác hoặc version từ xa cao hơn, dừng để điều tra.
- Inference container vẫn chạy nếu exporter/R2 fail; systemd service không restart service/container. Snapshot R2 không khả dụng không ảnh hưởng sáu historical analytics sections.
- Tắt lịch: `sudo systemctl disable --now weather-live-snapshot-delivery.timer`. Điều này không xóa R2 objects hoặc Delta/checkpoints.
- Xem đơn lẻ: `sudo systemctl start weather-live-snapshot-delivery.service` chỉ sau khi operator cho phép publication; `--dry-run` là command an toàn không gọi Spark.
- Retention lifecycle cho immutable R2 objects cần được cấu hình thủ công sau khi chọn retention period. Không tự đặt thời hạn retention vì artifacts là evidence đang vận hành.

## Nguy cơ còn lại

- Azure Compose overlays, active inference, Docker resource pressure, credentials, R2 bucket/policies và deployed Next.js runtime chưa được kiểm tra trực tiếp.
- Local Spark chạy trong inference container nên chia sẻ cgroup CPU/RAM; resource guard là ảnh chụp tức thời, không phải isolation/cap. Cần xác minh dưới tải thật trước khi bật timer.
- R2 bucket-scoped Object Read & Write token có thêm quyền read/list cần cho verification; dùng bucket dedicated. Không có prefix-only permission trong API token config được chọn.
- SHA-256 chain phát hiện corruption giữa pointer/manifest/snapshot nhưng không xác thực publisher trước kẻ có quyền ghi bucket. Nếu cần chống publisher độc hại, cần signing-key contract riêng và review riêng.
- Không có live R2 endpoint/cost/availability check, không đo Spark startup duration trên Azure, không xác minh 12 poll/hour trên VM thật.
