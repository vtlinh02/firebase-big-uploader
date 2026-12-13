# Firebase Big Uploader

Chương trình C++20 cho Linux/EC2 xử lý danh sách shard Firebase của cùng một game và ngày export, với tối đa 20 shard được tải, giải nén và convert trực tiếp cùng lúc. Formatter và simdjson nằm trong thư mục này. Chương trình nén các batch bằng Zstd và giải phóng kết quả nén sau khi đo kích thước.

## Build và chạy

Cần GCC với libstdc++ hỗ trợ `<experimental/simd>`, GNU Make, thư viện phát triển Zstandard và zlib. Trên Ubuntu 24.04 có thể cài bằng `sudo apt install g++ make libzstd-dev zlib1g-dev curl`. Chế độ GCS cần `gcloud` và `curl` trong PATH.

```sh
make -j4
python3 test.py
./build/firebase-big-uploader colony 2026-12-08 events_{000000000002..000000000013}.gz
```

Ví dụ trên dùng Bash để mở rộng dãy tên shard từ 002 đến 013. Mỗi shard dùng một worker đọc và convert JSONL. Có thể truyền một shard hoặc chạy lại từ các archive đã tải về.

```sh
./build/firebase-big-uploader colony --local-gz /data/events_000000000002.gz /data/events_000000000004.gz
./build/firebase-big-uploader colony --local-gz /data/events_000000000004.gz
```

Cấu hình game trong `games.h`. Với Colony, đặt service-account JSON tại `credentials/colony.json` tính từ thư mục chạy, hoặc đặt biến `COLONY_GCP_CREDENTIAL` thành đường dẫn tuyệt đối. Service account cần quyền đọc object nguồn. Chương trình lấy access token dùng chung từ `gcloud auth print-access-token`. Mỗi worker dùng `curl` gọi GCS JSON API để đọc byte nén qua pipe. Archive truyền qua `--local-gz` được giữ lại.

## Xử lý

Pool dùng chung có tối đa 20 thread. Mỗi thread đọc byte nén từ GCS hoặc từ archive local. zlib giải nén thẳng vào buffer JSONL của worker theo khối tối đa 1 MiB. Worker quét và convert tại chỗ. Sau khi shard hoàn tất, thread nhận shard kế tiếp.

Khi kết nối GCS bị gián đoạn, worker giữ trạng thái zlib và gửi tiếp `Range` từ số byte nén đã nhận. Worker kiểm tra `generation` và `Content-Range` trước khi đọc phần tiếp theo. Mỗi shard có tối đa bốn lần thử lại, với thời gian chờ 1, 2, 4 và 8 giây. Log `gcs_retry` ghi offset byte nén và nguyên nhân. Cơ chế này hoạt động trong cùng một lần chạy.

Mỗi worker quét dấu xuống dòng bằng SIMD và giữ phần dòng dở sang lượt đọc sau. Mỗi worker có parser simdjson, formatter và 50 partition local riêng. ID được hash bằng FNV-1a 64-bit trên các byte UTF-8 rồi lấy modulo 50. ID thiếu, rỗng hoặc không phải chuỗi đi vào partition 0. Dòng convert lỗi được bỏ qua và đếm trong `failed`. Worker chỉ xử lý dòng cuối thiếu dấu xuống dòng, merge phần còn lại và ghi marker sau khi zlib đã kiểm tra trailer gzip và nguồn dữ liệu kết thúc thành công. Nếu tải, giải nén hoặc xử lý gặp lỗi, chương trình dừng nhận shard mới, đợi các shard đang chạy kết thúc và trả lỗi.

Sau mỗi 16 MiB JSONL đã quét trong đoạn được giao, worker merge toàn bộ event hoàn chỉnh trong các partition local vào các partition global tương ứng. Dòng vắt qua mốc merge được xử lý khi tìm thấy điểm kết thúc. Khi hết đoạn được giao, worker merge cả phần còn dư trước khi báo hoàn tất. Mỗi partition global có một mutex. Worker chuyển quyền sở hữu buffer khi batch global đang rỗng và append nguyên buffer local vào batch đang có dữ liệu. Thứ tự event giữa các worker phụ thuộc lịch chạy.

Khi batch global đạt ít nhất 210 MiB dữ liệu thô, worker tách nguyên buffer, gán số thứ tự trong partition rồi nhả mutex. Worker chuyển quyền sở hữu batch vào queue nén và tiếp tục merge. Pool nén dùng chung có 16 thread xử lý các batch bằng Zstd mức 9. Sau khi nén thành công, mỗi thread giải phóng cả buffer thô và buffer nén, ghi kích thước rồi nhận batch tiếp theo.

Queue nén chứa tối đa 16 batch đang chờ, ngoài các batch mà pool đã lấy ra để nén. Khi queue đã đủ 16 batch, worker đợi sau khi đã nhả mutex partition. Các batch có thể hoàn tất khác thứ tự được đóng. Sau khi mọi shard hoàn tất, chương trình đưa phần dư của các partition vào queue nén, đợi pool xử lý hết rồi đối chiếu số event đã nén với số dòng convert thành công.

## Log và số đo

Mỗi lần chạy tạo một file `merged-XXXXXX.txt` trong thư mục làm việc. Luồng xử lý mỗi shard ghi một dòng `merged<TAB>nguồn` khi tất cả worker của shard đã merge thành công. Một phần dữ liệu lúc đó có thể vẫn nằm trong các batch global đang mở. Marker thể hiện tiến độ merge trong lần chạy đó. Nếu process gặp lỗi, chương trình trả exit code khác 0.

Mốc thời gian tính từ đầu lượt chạy. Mỗi dòng `merged_source` ghi mốc mở pipeline (`stream_start_offset_s`), bắt đầu convert dòng đầu (`first_row_offset_s`, bằng -1 với shard rỗng), đọc đến EOF (`stream_eof_offset_s`) và merge xong (`merge_done_offset_s`).

`stream_read_s`, `gzip_inflate_s`, `worker_convert_s` và `worker_merge_s` lần lượt đo thời gian đọc byte nén, giải nén, convert và merge. Thời gian merge gồm chờ mutex partition và chờ chỗ trong queue nén. `stream_eof_offset_s` là mốc giải nén và đọc hết nguồn byte nén.

- Mỗi batch ghi partition, số thứ tự, số event, byte thô/nén và mốc `compressed_offset_s` sau khi giải phóng hai buffer, tính từ đầu lượt chạy. `batches_before_final_flush` đếm các batch đã đóng trước khi đưa phần dư vào queue.
- `raw_queue_peak_bytes` và `raw_queue_peak_batches` là đỉnh số byte thô và số batch **đang chờ** trong queue nén. Các trường `stream_queue_peak_*` đo riêng giai đoạn xử lý shard. Batch đang nén, dung lượng dự trữ của buffer và các partition đang mở nằm ngoài các số đo này.
- `stream_queue_wait_count` và `flush_queue_wait_count` đếm số lần phải chờ queue có chỗ khi xử lý shard và khi flush cuối. Các trường `*_queue_wait_s` cộng thời gian chờ của các lượt đó. Thời gian chờ của nhiều worker có thể chồng nhau.
- `last_merge_to_last_compress_s` đo từ marker merge cuối đến lần ghi số liệu nén cuối, bằng 0 nếu toàn bộ batch đã xong trước đó hoặc đầu ra rỗng. `final_flush_s` đo từ khi mọi shard đã dọn JSONL đến khi pool nén kết thúc.
- `total_s` là thời gian thực. `cpu_s` cộng thời gian CPU user và system của C++ và các tiến trình tải đã kết thúc. `average_cpus = cpu_s / total_s`. Trên 16 vCPU, phần trăm công suất trung bình bằng `average_cpus / 16 × 100`.
- `VmHWM_kib` là RSS đỉnh của tiến trình C++. Tiến trình con tải GCS báo RSS đỉnh riêng.

## Hướng tích hợp S3 thật

Dùng một S3 client chung với I/O bất đồng bộ. Thread nén bàn giao buffer nén rồi nhận batch kế tiếp. Một nhóm thread I/O của thư viện phục vụ nhiều request. Số upload đồng thời được cấu hình độc lập với số thread. Tác vụ upload giữ buffer tới khi request hoàn tất. [AWS CRT S3 client](https://awslabs.github.io/aws-crt-cpp/class_aws_1_1_crt_1_1_s3_1_1_s3_client.html)
