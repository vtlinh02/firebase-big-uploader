# Firebase Big Uploader

Chương trình C++20 cho Linux/EC2 xử lý tối đa 12 shard Firebase của cùng một game và ngày export trong mỗi lượt chạy. Formatter và simdjson nằm trong thư mục này. Bản đo nén dữ liệu thật bằng Zstd và mô phỏng upload S3 trong bộ nhớ.

## Build và chạy

Cần GCC với libstdc++ hỗ trợ `<experimental/simd>`, GNU Make, thư viện phát triển Zstandard và gzip. Trên Ubuntu 24.04 có thể cài bằng `sudo apt install g++ make libzstd-dev gzip`. Chế độ GCS cần Google Cloud CLI trong PATH.

```sh
make -j4
python3 test.py
./build/firebase-big-uploader colony 2026-12-08 events_{000000000002..000000000013}.gz
```

Ví dụ trên dùng Bash để mở rộng dãy tên shard từ 002 đến 013. Tham số số nguyên tùy chọn ở cuối là số worker **mỗi file**, mặc định 1. Có thể truyền một shard hoặc chạy lại từ các archive đã tải về.

```sh
./build/firebase-big-uploader colony --local-gz /data/events_000000000002.gz /data/events_000000000004.gz 7
./build/firebase-big-uploader colony --local-gz /data/events_000000000004.gz
```

Cấu hình game trong `games.h`. Với Colony, đặt service-account JSON tại `credentials/colony.json` tính từ thư mục chạy, hoặc đặt biến `COLONY_GCP_CREDENTIAL` thành đường dẫn tuyệt đối. Service account cần quyền đọc object nguồn. Chương trình chia shard theo thứ tự tham số thành các nhóm tối đa 4 file. Nhóm tiếp theo bắt đầu tải khi tất cả shard của nhóm trước đã tải thành công. Mỗi shard giải nén ngay khi tải xong và bắt đầu convert khi JSONL sẵn sàng. Việc giải nén và convert của nhóm trước có thể chồng lên lượt tải của nhóm sau. Lỗi tải chặn các nhóm kế tiếp. Lỗi giải nén vẫn làm lượt chạy báo lỗi và các nhóm tiếp tục được mở theo kết quả tải. Với archive local, bước tải hoàn thành ngay. Mỗi shard tự tải từ `gs://<bucket>/<ngày>/<dataset>/<shard>` bằng `gcloud storage cp --do-not-decompress`, giải nén bằng `gzip -dc` rồi bắt đầu convert. Thư mục tạm trên `TMPDIR` cần đủ chỗ cho các JSONL và các archive tải xuống. Chương trình dọn thư mục này khi thoát bình thường hoặc bắt được lỗi.

## Xử lý

Mỗi worker đọc một đoạn mmap có ranh giới trùng đầu dòng, quét dấu xuống dòng bằng SIMD theo khối 1 MiB và gợi ý kernel đọc trước khối kế tiếp. Sau mỗi 5 khối và ở cuối đoạn được giao, worker dùng `MADV_DONTNEED` cho các trang đã xử lý. Trong lúc quét, worker giữ các trang của khối hiện tại và phần dòng đang đọc dở. Mỗi worker có parser simdjson, formatter và 40 partition local riêng. ID được hash bằng FNV-1a 64-bit trên các byte UTF-8 rồi lấy modulo 40. ID thiếu, rỗng hoặc không phải chuỗi đi vào partition 0. Dòng convert lỗi được bỏ qua và đếm trong `failed`.

Sau mỗi 10 MiB JSONL đã quét trong đoạn được giao, worker merge toàn bộ event hoàn chỉnh trong các partition local vào các partition global tương ứng. Dòng vắt qua mốc merge được xử lý khi tìm thấy điểm kết thúc. Khi hết đoạn được giao, worker merge cả phần còn dư trước khi báo hoàn tất. Mỗi partition global có một mutex. Worker chuyển quyền sở hữu buffer khi batch global đang rỗng và append nguyên buffer local vào batch đang có dữ liệu. Thứ tự event giữa các worker phụ thuộc lịch chạy.

Sau khi nhận cả buffer local, nếu batch global có ít nhất 100 MiB dữ liệu thô, worker tách nguyên batch ra và nén Zstd mức 9 trong khi giữ mutex của partition đó. Kích thước batch có thể vượt 100 MiB vì worker giữ nguyên buffer vừa append. Khi nén thành công, worker nhả mutex, giải phóng buffer thô và gọi `uploadToS3()` mô phỏng. Buffer nén được giải phóng khi hàm upload trả về. Sau khi tất cả các file hoàn tất, chương trình nén các batch còn lại, rồi đối chiếu số event trong các batch với số dòng convert thành công.

## Log và số đo

Mỗi lần chạy tạo một file `merged-XXXXXX.txt` trong thư mục làm việc. Worker cuối cùng của mỗi shard ghi một dòng `merged<TAB>nguồn` khi tất cả worker của shard đã merge thành công. Một phần dữ liệu lúc đó có thể vẫn nằm trong các batch global đang mở. Marker thể hiện tiến độ merge trong lần chạy đó. Nếu process gặp lỗi, chương trình trả exit code khác 0.

Mốc thời gian tính từ đầu lượt chạy. Dòng `download_source` ghi lúc bắt đầu và hoàn tất tải (`start_offset_s`, `ready_offset_s`), thời lượng tải và số byte gzip. Dòng `source` ghi lúc bắt đầu giải nén, thời lượng, mốc JSONL sẵn sàng (`jsonl_ready_offset_s`) và số byte JSONL. Dòng `merged_source` ghi thời gian thực từ khi mở JSONL đến khi mọi worker của shard hoàn tất (`read_convert_merge_s`).

Ba trường `worker_convert_s`, `worker_merge_s` và `worker_compress_upload_s` là tổng số giây đồng hồ của các worker trong shard. Ba số lần lượt đo đọc/convert/partition local, merge (gồm chờ mutex) và xử lý các batch đóng trong lúc merge (gồm nén Zstd và upload mô phỏng). Các worker chạy song song và thời gian của nhiều shard có thể chồng nhau. `final_flush_s` đo riêng thời gian nén và xử lý các batch còn lại sau khi mọi shard đã merge xong.

Mỗi batch báo partition, số thứ tự, số event và byte trước/sau nén. Tổng kết gồm số batch đã đóng trong lúc merge (`batches_before_final_flush`), tổng thời gian (`total_s`) và RSS đỉnh của C++ (`VmHWM_kib`). Tiến trình con tải/giải nén báo RSS đỉnh riêng.
