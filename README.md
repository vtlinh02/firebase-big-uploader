# Firebase Big Uploader

Chương trình C++20 cho Linux/EC2 xử lý danh sách shard Firebase của cùng một game và ngày export, với tối đa 16 shard được tải, giải nén và convert trực tiếp cùng lúc. Formatter và simdjson nằm trong thư mục này. Chương trình nén các batch bằng Zstd và giải phóng kết quả nén sau khi đo kích thước.

## Build và chạy

Cần GCC với libstdc++ hỗ trợ `<experimental/simd>`, GNU Make, thư viện phát triển Zstandard và gzip. Trên Ubuntu 24.04 có thể cài bằng `sudo apt install g++ make libzstd-dev gzip`. Chế độ GCS cần Google Cloud CLI và Bash trong PATH.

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

Cấu hình game trong `games.h`. Với Colony, đặt service-account JSON tại `credentials/colony.json` tính từ thư mục chạy, hoặc đặt biến `COLONY_GCP_CREDENTIAL` thành đường dẫn tuyệt đối. Service account cần quyền đọc object nguồn. Với mỗi shard GCS, `gcloud storage cp --do-not-decompress` truyền byte nén qua pipe vào `gzip -dc`. Archive truyền qua `--local-gz` được giữ lại.

## Xử lý

Pool dùng chung có tối đa 16 thread. Mỗi thread mở pipeline `gcloud → gzip` cho một shard và đọc trực tiếp JSONL từ pipe. Sau khi shard hoàn tất, thread nhận shard kế tiếp. Pipeline local dùng `gzip` đọc archive đã tải về. Cả hai đường chạy xử lý JSONL trực tiếp trong bộ nhớ theo từng khối đọc tối đa 1 MiB.

Mỗi worker quét dấu xuống dòng bằng SIMD và giữ phần dòng dở sang lượt đọc sau. Mỗi worker có parser simdjson, formatter và 50 partition local riêng. ID được hash bằng FNV-1a 64-bit trên các byte UTF-8 rồi lấy modulo 50. ID thiếu, rỗng hoặc không phải chuỗi đi vào partition 0. Dòng convert lỗi được bỏ qua và đếm trong `failed`. Worker xác nhận pipeline thành công trước khi xử lý dòng cuối thiếu dấu xuống dòng, merge phần còn lại và ghi marker. Nếu tải, giải nén hoặc xử lý gặp lỗi, chương trình dừng nhận shard mới, đợi các shard đang chạy kết thúc và trả lỗi.

Sau mỗi 16 MiB JSONL đã quét trong đoạn được giao, worker merge toàn bộ event hoàn chỉnh trong các partition local vào các partition global tương ứng. Dòng vắt qua mốc merge được xử lý khi tìm thấy điểm kết thúc. Khi hết đoạn được giao, worker merge cả phần còn dư trước khi báo hoàn tất. Mỗi partition global có một mutex. Worker chuyển quyền sở hữu buffer khi batch global đang rỗng và append nguyên buffer local vào batch đang có dữ liệu. Thứ tự event giữa các worker phụ thuộc lịch chạy.

Khi batch global đạt ít nhất 210 MiB dữ liệu thô, worker tách nguyên buffer, gán số thứ tự trong partition rồi nhả mutex. Worker chuyển quyền sở hữu batch vào queue nén và tiếp tục merge. Pool nén dùng chung có 16 thread xử lý các batch bằng Zstd mức 9. Sau khi nén thành công, mỗi thread giải phóng cả buffer thô và buffer nén, ghi kích thước rồi nhận batch tiếp theo.

Queue nén giới hạn 1 GiB payload thô đang chờ. Khi thiếu chỗ, worker đợi sau khi đã nhả mutex partition. Batch lớn hơn trần có thể vào khi queue trống. Các batch có thể hoàn tất khác thứ tự được đóng. Sau khi mọi shard hoàn tất, chương trình đưa phần dư của các partition vào queue nén, đợi pool xử lý hết rồi đối chiếu số event đã nén với số dòng convert thành công.

## Log và số đo

Mỗi lần chạy tạo một file `merged-XXXXXX.txt` trong thư mục làm việc. Luồng xử lý mỗi shard ghi một dòng `merged<TAB>nguồn` khi tất cả worker của shard đã merge thành công. Một phần dữ liệu lúc đó có thể vẫn nằm trong các batch global đang mở. Marker thể hiện tiến độ merge trong lần chạy đó. Nếu process gặp lỗi, chương trình trả exit code khác 0.

Mốc thời gian tính từ đầu lượt chạy. Mỗi dòng `merged_source` ghi mốc mở pipeline (`stream_start_offset_s`), bắt đầu convert dòng đầu (`first_row_offset_s`, bằng -1 với shard rỗng), đọc đến EOF (`stream_eof_offset_s`) và merge xong (`merge_done_offset_s`).

`stream_read_s`, `worker_convert_s` và `worker_merge_s` đo thời gian thực của các lời đọc pipe, convert và merge. Thời gian merge gồm chờ mutex partition và chờ chỗ trong queue nén. EOF bao gồm thời gian các công đoạn chạy chồng nhau và thời gian pipe bị chặn nếu bên đọc chưa kịp xử lý.

- Mỗi batch ghi partition, số thứ tự, số event, byte thô/nén và mốc `compressed_offset_s` sau khi giải phóng hai buffer, tính từ đầu lượt chạy. `batches_before_final_flush` đếm các batch đã đóng trước khi đưa phần dư vào queue.
- `raw_queue_peak_bytes` là đỉnh tổng số byte thô **đang chờ** trong queue nén. Batch đã được thread lấy ra xử lý, dung lượng dự trữ của buffer và các partition đang mở nằm ngoài số đo này.
- `last_merge_to_last_compress_s` đo từ marker merge cuối đến lần ghi số liệu nén cuối, bằng 0 nếu toàn bộ batch đã xong trước đó hoặc đầu ra rỗng. `final_flush_s` đo từ khi mọi shard đã dọn JSONL đến khi pool nén kết thúc.
- `total_s` là thời gian thực. `cpu_s` cộng thời gian CPU user và system của C++ và các tiến trình con đã kết thúc (gồm tải và giải nén). `average_cpus = cpu_s / total_s`. Trên 16 vCPU, phần trăm công suất trung bình bằng `average_cpus / 16 × 100`.
- `VmHWM_kib` là RSS đỉnh của tiến trình C++. Tiến trình con tải/giải nén báo RSS đỉnh riêng.

## Hướng tích hợp S3 thật

Dùng một S3 client chung với I/O bất đồng bộ. Thread nén bàn giao buffer nén rồi nhận batch kế tiếp. Một nhóm thread I/O của thư viện phục vụ nhiều request. Số upload đồng thời được cấu hình độc lập với số thread. Tác vụ upload giữ buffer tới khi request hoàn tất. [AWS CRT S3 client](https://awslabs.github.io/aws-crt-cpp/class_aws_1_1_crt_1_1_s3_1_1_s3_client.html)
