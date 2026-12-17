# Firebase Big Uploader

Chương trình C++20 cho Linux/EC2 liệt kê shard Firebase theo game và ngày export. Tối đa 20 shard được tải, giải nén và convert trực tiếp cùng lúc. Chương trình nén batch bằng Zstd rồi upload bất đồng bộ lên S3.

## Build và chạy

Cần GCC với libstdc++ hỗ trợ `<experimental/simd>`, GNU Make, Zstandard, zlib và AWS CRT C++. Trên Ubuntu 24.04 có thể cài các gói hệ thống bằng `sudo apt install g++ make cmake git libssl-dev libzstd-dev zlib1g-dev curl python3-venv`. Chế độ GCS cần `gcloud` và `curl` trong PATH. Chế độ upload cần `python3` có cài Boto3 để đọc và ghi DynamoDB.

Build AWS CRT C++ với shared libraries. Bản đã kiểm thử là commit `69c9c4244fe9a4ae5a9280fefda1d149b67f27ca`. Từ thư mục `firebase-big-uploader`, chạy:

```bash
git clone https://github.com/awslabs/aws-crt-cpp.git /tmp/aws-crt-cpp
git -C /tmp/aws-crt-cpp checkout 69c9c4244fe9a4ae5a9280fefda1d149b67f27ca
git -C /tmp/aws-crt-cpp submodule update --init --recursive
cmake -S /tmp/aws-crt-cpp -B /tmp/aws-crt-cpp/build -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_TESTING=OFF -DBUILD_SHARED_LIBS=ON -DUSE_OPENSSL=ON \
  -DCMAKE_INSTALL_PREFIX="$HOME/.local/aws-crt"
cmake --build /tmp/aws-crt-cpp/build -j4
cmake --install /tmp/aws-crt-cpp/build
make -j4 AWS_CRT_PREFIX="$HOME/.local/aws-crt"
python3 test.py
python3 test_tracking.py
```

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
```

Mỗi dòng trong `games.h` cấu hình một game theo thứ tự `account`, `dataset`, `project_id` BigQuery, `dataset_id` BigQuery, `creds_path`, `startDate` và `endDate`. Uploader ghép tên bucket GCS theo mẫu `export-data-buckets-<project_id>`. Đặt service-account JSON trong `credentials/` và tính đường dẫn tương đối từ thư mục chạy. Comment các dòng game cần bỏ qua, sau đó build lại.

Từ thư mục `firebase-big-uploader`, chạy lịch đã cấu hình bằng lệnh sau.

```bash
./build/firebase-big-uploader
```

Chương trình chạy theo thứ tự trong `games.h`, mỗi game lần lượt từ `startDate` đến hết `endDate` theo định dạng `YYYY-MM-DD`. Mỗi ngày liệt kê GCS, export từ BigQuery nếu cần, lọc tracking rồi xử lý các shard còn lại. Khi có dữ liệu mới, chương trình chờ S3 xác nhận và hoàn tất ghi tracking nếu bật trước khi sang ngày tiếp theo. Lỗi làm dừng lịch và log ghi rõ dataset cùng ngày đang xử lý.

Để chạy lẻ, chọn game bằng dataset khai báo trong `games.h`.

```bash
./build/firebase-big-uploader com.abi.colony.flow 2026-12-08
./build/firebase-big-uploader com.abi.colony.flow 2026-12-08 --list
./build/firebase-big-uploader com.abi.colony.flow 2026-12-08 --upload events_000000000002.gz
./build/firebase-big-uploader com.abi.colony.flow 2026-12-08 events_{000000000002..000000000013}.gz
```

Lệnh chỉ có game và ngày đọc hết các trang GCS rồi xử lý và upload các file `events_<12 chữ số>.gz` chưa có tracking. `--list` in danh sách GCS và kết thúc. `--upload` lọc tracking trên các shard đã chỉ định. Khi truyền danh sách shard trực tiếp mà không có `--upload`, chương trình chỉ đo pipeline và giải phóng buffer nén.

Để upload, tạo `.env` từ `.env.example` trong thư mục chạy và điền `S3_BUCKET` bằng tên bucket. Giá trị `S3_BUCKET` do môi trường chạy cung cấp được ưu tiên nếu đã đặt.

```sh
./build/firebase-big-uploader com.abi.colony.flow --local-gz /data/events_000000000002.gz /data/events_000000000004.gz
./build/firebase-big-uploader com.abi.colony.flow --local-gz /data/events_000000000004.gz
```

Service account cần quyền liệt kê và đọc object nguồn. Chương trình lấy access token từ `gcloud auth print-access-token`. Mỗi worker dùng `curl` gọi GCS JSON API để đọc byte nén qua pipe. Archive truyền qua `--local-gz` được giữ lại.

## Export từ BigQuery

Khi import cả ngày và GCS trả về danh sách rỗng sau khi lọc tên shard, uploader dùng `project_id` và `dataset_id` trong `games.h` để tra bảng `events_intraday_YYYYMMDD`. Bảng đủ 28 giờ kể từ `created` được export thành JSONL nén GZIP dưới prefix GCS của ngày. Sau khi BigQuery xác nhận job thành công, uploader liệt kê lại GCS rồi tra tracking theo tên file.

`make` đặt `export_bigquery.py` cạnh binary. Khi đóng gói source để build trên EC2, đưa cả file này vào gói và cài lại `requirements.txt`. Helper dùng cùng `creds_path` và location đọc từ bảng BigQuery. Service account cần quyền tạo job export và ghi các shard vào bucket GCS.

Bảng chưa đủ 28 giờ được ghi vào log thường. Bảng không tồn tại hoặc export thành công nhưng GCS vẫn trả về 0 shard được ghi vào log lỗi và lượt chạy chuyển sang ngày kế tiếp. Lỗi đọc metadata, chạy job và liệt kê lại GCS làm dừng lượt chạy.

## Xử lý

Pool dùng chung có tối đa 20 thread. Mỗi thread đọc byte nén từ GCS hoặc từ archive local. zlib giải nén thẳng vào buffer JSONL của worker theo khối tối đa 1 MiB. Worker quét và convert tại chỗ. Sau khi shard hoàn tất, thread nhận shard kế tiếp.

Khi kết nối GCS bị gián đoạn, worker giữ trạng thái zlib và gửi tiếp `Range` từ số byte nén đã nhận. Worker kiểm tra `generation` và `Content-Range` trước khi đọc phần tiếp theo. Mỗi shard có tối đa bốn lần thử lại, với thời gian chờ 1, 2, 4 và 8 giây. Log `gcs_retry` ghi offset byte nén và nguyên nhân. Cơ chế này hoạt động trong cùng một lần chạy.

Mỗi worker quét dấu xuống dòng bằng SIMD và giữ phần dòng dở sang lượt đọc sau. Mỗi worker có parser simdjson, formatter và 50 partition local riêng. ID được hash bằng FNV-1a 64-bit trên các byte UTF-8 rồi lấy modulo 50. ID thiếu, rỗng hoặc không phải chuỗi đi vào partition 0. Dòng convert lỗi được bỏ qua và đếm trong `failed`. Worker chỉ xử lý dòng cuối thiếu dấu xuống dòng, merge phần còn lại và ghi marker sau khi zlib đã kiểm tra trailer gzip và nguồn dữ liệu kết thúc thành công. Nếu tải, giải nén hoặc xử lý gặp lỗi, chương trình dừng nhận shard mới, đợi các shard đang chạy kết thúc và trả lỗi.

Sau mỗi 32 MiB JSONL đã quét trong đoạn được giao, worker merge toàn bộ event hoàn chỉnh trong các partition local vào các partition global tương ứng. Dòng vắt qua mốc merge được xử lý khi tìm thấy điểm kết thúc. Khi hết đoạn được giao, worker merge cả phần còn dư trước khi báo hoàn tất. Mỗi partition global có một mutex. Worker chuyển quyền sở hữu buffer khi batch global đang rỗng và append nguyên buffer local vào batch đang có dữ liệu. Thứ tự event giữa các worker phụ thuộc lịch chạy.

Khi batch global đạt ít nhất 500 MiB dữ liệu thô, worker tách nguyên buffer, gán số thứ tự trong partition rồi nhả mutex. Worker chuyển quyền sở hữu batch vào queue nén và tiếp tục merge. Pool nén dùng chung có 16 thread xử lý các batch bằng Zstd mức 9. Thread giải phóng buffer thô trước khi bàn giao buffer nén cho S3 client dùng chung. Client giữ buffer qua các lần retry và giải phóng khi request kết thúc. Có tối đa 16 upload đang xử lý. Nếu đủ 16, thread nén đợi chỗ trống sau khi đã giải phóng buffer thô.

Queue nén chứa tối đa 16 batch đang chờ, ngoài các batch mà pool đã lấy ra để nén. Khi queue đã đủ 16 batch, worker đợi sau khi đã nhả mutex partition. Các batch có thể hoàn tất khác thứ tự được đóng. Sau khi mọi shard hoàn tất, chương trình đưa phần dư của các partition vào queue nén, đợi pool xử lý hết rồi đối chiếu số event đã nén với số dòng convert thành công.

## Log và số đo

Mỗi lần chạy tạo một file `merged-XXXXXX.txt` trong thư mục làm việc. Luồng xử lý mỗi shard ghi một dòng `merged<TAB>nguồn` khi tất cả worker của shard đã merge thành công. Một phần dữ liệu lúc đó có thể vẫn nằm trong các batch global đang mở. Marker thể hiện tiến độ merge trong lần chạy đó. Nếu process gặp lỗi, chương trình trả exit code khác 0.

Khi có lỗi làm dừng lượt chạy, chương trình tạo `failed-XXXXXX.jsonl` trong thư mục làm việc và in đường dẫn ở `failure_log`. Lỗi theo shard ghi URI nguồn, giai đoạn, nguyên nhân, số lần retry và `compressed_received_bytes`. Với GCS, log cũng ghi `generation` và `compressed_size_bytes` nếu đã nhận metadata. Lỗi khi đọc hoặc giải nén có thêm `compressed_consumed_bytes` tại lúc phát hiện lỗi. Nếu lượt chạy có upload, `s3_run` trỏ tới prefix chứa dữ liệu. Từng bản ghi được ghi ngay khi gặp lỗi.

`compressed_received_bytes` là offset để tải tiếp khi còn giữ phần byte nén đứng trước offset. `compressed_consumed_bytes` cho biết zlib đã đọc tới đâu khi phát hiện lỗi. Với lỗi CRC, byte bị hỏng có thể nằm trước vị trí đó. Để kiểm tra lại riêng một shard GCS, truyền tên shard trực tiếp cho chương trình. Ví dụ:

```bash
./build/firebase-big-uploader com.abi.colony.flow 2026-12-08 events_000000000002.gz
```

Log phục vụ chẩn đoán thủ công. Khi tiến trình kết thúc, trạng thái zlib và các batch global còn trong RAM mất đi. Các shard đã merge có thể nằm chung batch S3. Vì vậy, đọc lại riêng shard lỗi có thể xác minh nguồn dữ liệu nhưng chưa hoàn tất prefix S3 của lượt cũ.

Mốc thời gian tính từ đầu lượt xử lý của từng ngày. Mỗi dòng `merged_source` ghi mốc mở pipeline (`stream_start_offset_s`), bắt đầu convert dòng đầu (`first_row_offset_s`, bằng -1 với shard rỗng), đọc đến EOF (`stream_eof_offset_s`) và merge xong (`merge_done_offset_s`).

`stream_read_s`, `gzip_inflate_s`, `worker_convert_s` và `worker_merge_s` lần lượt đo thời gian đọc byte nén, giải nén, convert và merge. Thời gian merge gồm chờ mutex partition và chờ chỗ trong queue nén. `stream_eof_offset_s` là mốc giải nén và đọc hết nguồn byte nén.

- Mỗi batch ghi partition, số thứ tự, số event, byte thô/nén và mốc `compressed_offset_s` sau khi nén và giải phóng buffer thô, tính từ đầu lượt chạy. `batches_before_final_flush` đếm các batch đã đóng trước khi đưa phần dư vào queue.
- `raw_queue_peak_bytes` và `raw_queue_peak_batches` là đỉnh số byte thô và số batch **đang chờ** trong queue nén. Các trường `stream_queue_peak_*` đo riêng giai đoạn xử lý shard. Batch đang nén, dung lượng dự trữ của buffer và các partition đang mở nằm ngoài các số đo này.
- `stream_queue_wait_count` và `flush_queue_wait_count` đếm số lần phải chờ queue có chỗ khi xử lý shard và khi flush cuối. Các trường `*_queue_wait_s` cộng thời gian chờ của các lượt đó. Thời gian chờ của nhiều worker có thể chồng nhau.
- `last_merge_to_last_compress_s` đo từ marker merge cuối đến lần ghi số liệu nén cuối, bằng 0 nếu toàn bộ batch đã xong trước đó hoặc đầu ra rỗng. `final_flush_s` đo từ khi mọi shard đã dọn JSONL đến khi pool nén kết thúc.
- `total_s` là thời gian thực. `cpu_s` cộng thời gian CPU user và system của C++ và các tiến trình tải đã kết thúc. `average_cpus = cpu_s / total_s`. Trên 16 vCPU, phần trăm công suất trung bình bằng `average_cpus / 16 × 100`.
- `VmHWM_kib` là RSS đỉnh của tiến trình C++. Tiến trình con tải GCS báo RSS đỉnh riêng.

## Đầu ra S3

Bucket lấy từ `S3_BUCKET`. Region là `eu-west-1`. AWS CRT đọc credential theo chuỗi mặc định, gồm biến môi trường, AWS profile và EC2 instance role. Credential cần quyền `s3:PutObject` cho các key dữ liệu dưới `incoming/`.

```text
s3://<bucket>/incoming/<account>/<project>/<date>/<partition-count>_<partition-index>_<random>.<epoch-ms>.zstd
```

Với Colony, `account` là `10012` và `project` lấy từ dataset `com.abi.colony.flow`. Tên batch dùng số partition thật của pipeline, index bắt đầu từ 0, một số ngẫu nhiên dạng thập phân và Unix timestamp tính bằng mili giây lúc đặt tên batch.

Log `s3_run` ghi prefix dữ liệu khi bắt đầu. Sau khi S3 xác nhận mọi batch, uploader ghi `s3_uploaded_batches` và `s3_uploaded_bytes`. Các lượt chạy cùng ngày dùng chung prefix `incoming`, nên một lượt lỗi có thể để lại object dữ liệu trong prefix đó.

## Tracking DynamoDB

Uploader đọc bảng `FirebaseImportTracking` ở `eu-west-1` trước khi bắt đầu upload. Query dùng khóa `folder` dạng `<gcs-bucket>/<date>/<dataset>/` và đọc hết các trang. File khớp `fileName` được bỏ qua. Log `tracking_skipped` và `tracking_to_process` ghi số shard đã lọc và số shard còn lại.

Chế độ mặc định `FIREBASE_TRACKING=read` dùng cho bucket test và chỉ cần quyền `dynamodb:Query`. Với lượt import thật, đặt `FIREBASE_TRACKING=write` trong `.env` hoặc môi trường và cấp thêm quyền `dynamodb:BatchWriteItem`. Bước này chạy sau khi S3 xác nhận tất cả batch, gồm cả phần dư. Mỗi shard vừa xử lý có một item chứa `folder`, `fileName` và `timeToLive` tính theo epoch giây, hết hạn sau 7 ngày.

Mỗi request ghi tối đa 25 item, với tối đa 16 request đồng thời. Chương trình retry riêng `UnprocessedItems` với thời gian chờ tăng dần. Nếu vẫn còn item chưa được xác nhận, uploader trả lỗi và ghi chúng vào `tracking-pending-*.jsonl` để đối chiếu. Nếu tiến trình dừng sau khi S3 đã nhận dữ liệu và trước khi tracking hoàn tất, cần kiểm tra thủ công trước khi chạy lại.
