# Firebase Big Uploader

Chương trình C++20 cho Linux/EC2 xử lý một shard Firebase của một game trong mỗi lần chạy. Formatter và simdjson có trong thư mục này. Bản đo dừng sau bước nén Zstd và giải phóng batch.

## Build và chạy

Cần GCC với libstdc++ hỗ trợ `<experimental/simd>` (đã build với GCC 13), GNU Make, header và thư viện phát triển Zstandard, GNU gzip. Chế độ GCS cần thêm Google Cloud CLI (`gcloud` trong PATH). Trên Ubuntu 24.04 có thể cài các gói build bằng `sudo apt install g++ make libzstd-dev gzip`.

Chạy từ thư mục dự án:

```sh
make -j4
python3 test.py
./build/firebase-big-uploader colony 2026-12-08 events_000000000004.gz 14
```

Cấu hình từng game ở `games.h` gồm tên, GCS bucket, dataset, đường dẫn service-account JSON, tên biến môi trường tùy chọn và DataBuckets account. Với Colony, đặt file JSON trên EC2 tại `credentials/colony.json` tính từ thư mục chạy, hoặc đặt `COLONY_GCP_CREDENTIAL` thành đường dẫn tuyệt đối. Thư mục `credentials/` đã được thêm vào .gitignore. Service account cần quyền đọc object nguồn.

Chương trình dựng URI `gs://<bucket>/<ngày>/<dataset>/<shard>`, gọi `gcloud storage cp --do-not-decompress`, sau đó dùng `gzip -dc` để giải nén trong thư mục tạm riêng. Có thể đặt `TMPDIR` trỏ tới volume có đủ chỗ cho cả archive và JSONL. Thư mục tạm được dọn khi chương trình kết thúc bình thường hoặc bắt được lỗi.

Để đo lại cùng một archive đã tải, chạy:

```sh
./build/firebase-big-uploader colony --local-gz /data/events_000000000004.gz 1
./build/firebase-big-uploader colony --local-gz /data/events_000000000004.gz 14
```

## Xử lý và số đo

Mặc định 14 worker. Mỗi worker đọc một đoạn mmap có ranh giới trùng đầu dòng, quét dấu xuống dòng bằng SIMD theo khối 1 MiB và gợi ý kernel đọc trước khối tiếp theo. Sau khi xử lý xong một khối, worker dùng `MADV_DONTNEED` trên các trang bộ nhớ đã xử lý của khối trước. Nếu một dòng kéo dài qua nhiều khối, worker giữ các trang chứa dòng đó đến khi convert xong. Khi worker hoàn tất, nó báo bỏ cả các trang trọn vẹn còn lại trong đoạn của mình. Linux vẫn có thể giữ dữ liệu trong page cache của file. Mỗi dòng được parse bằng simdjson và convert bằng formatter riêng của worker. ID được hash bằng FNV-1a 64-bit trên các byte UTF-8 rồi lấy modulo 50. ID thiếu, rỗng hoặc không phải chuỗi đi vào partition 0 và được đếm trong `empty_or_missing_id`. Formatter bỏ qua và đếm dòng chuyển đổi lỗi.

Sau khi tất cả worker hoàn tất, chương trình merge từng partition theo thứ tự đoạn nguồn, giữ trọn từng event, đóng batch tối đa 210 MiB trước nén và dùng Zstd mức 9. Một event đơn lẻ vượt ngưỡng sẽ làm chương trình báo lỗi. Mỗi batch in partition, số dòng, byte trước/sau nén. Lệnh thành công khi hoàn thành cả shard và tổng số event trong các batch khớp số dòng convert thành công.

Các trường `download_s`, `gunzip_s`, `read_convert_partition_s`, `merge_s`, `zstd_s` và `total_s` tính theo giây đồng hồ thực. `VmHWM_kib` là RSS đỉnh của tiến trình C++ và có tính các trang input mmap đang nằm trong RAM. `RssAnon_kib` và `RssFile_kib` là số tại thời điểm in. `merge_sampled_rss_kib` là mẫu RSS lớn nhất đo ngay sau khi nén từng batch. Các tiến trình con tải/giải nén báo mức đỉnh riêng. `merge_append_bytes` đếm số byte append tường minh từ buffer local sang global.
