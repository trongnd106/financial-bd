# Dự Án Big Data Xử Lý Dữ Liệu Cryptocurrency

## 📋 Tổng Quan Dự Án

Dự án này là một hệ thống Big Data hoàn chỉnh để thu thập, xử lý và hiển thị dữ liệu cryptocurrency (tiền điện tử) theo thời gian thực và lịch sử. Hệ thống sử dụng kiến trúc Lambda với xử lý batch và streaming, tích hợp các công nghệ:

- **Apache Spark** (Streaming & Batch Processing)
- **Apache Kafka** (Message Queue)
- **Elasticsearch** (Data Storage & Search)
- **HDFS** (Distributed File Storage)
- **Flask** (Web Dashboard)
- **XGBoost** (Machine Learning Prediction)

## 🏗️ Kiến Trúc Hệ Thống

```
┌─────────────────┐
│  Binance API    │
└────────┬────────┘
         │
    ┌────┴────┐
    │         │
┌───▼───┐ ┌──▼──────────┐
│Producer│ │Historical   │
│(1m)    │ │Crawler      │
└───┬───┘ └──┬───────────┘
    │        │
    ▼        ▼
┌─────────┐ ┌──────────┐
│  Kafka  │ │   HDFS   │
└────┬────┘ └────┬─────┘
     │           │
     ▼           ▼
┌──────────────┐ ┌──────────────┐
│Stream        │ │Batch         │
│Processor     │ │Processor     │
│(Spark)       │ │(Spark)       │
└──────┬───────┘ └──────┬───────┘
       │                │
       └────────┬───────┘
                ▼
         ┌─────────────┐
         │Elasticsearch│
         └──────┬──────┘
                │
                ▼
         ┌─────────────┐
         │Flask Web App│
         │(Dashboard)  │
         └─────────────┘
```

## 📁 Các File Chính và Nhiệm Vụ

### 1. **`ohlcv_1m_producer.py`** - Producer Dữ Liệu Real-time
**Nhiệm vụ:**
- Kết nối với Binance API để lấy dữ liệu OHLCV (Open, High, Low, Close, Volume) 1 phút
- Gửi dữ liệu vào Kafka topic `crypto_ohlcv_1m` theo chu kỳ (mặc định 60 giây)
- Hỗ trợ nhiều symbol (BTC/USDT, ETH/USDT, ...)

**Cách chạy:**
```bash
python ohlcv_1m_producer.py
```

**Cấu hình (file `.env`):**
- `KAFKA_BROKER`: Địa chỉ Kafka broker (mặc định: localhost:9092)
- `KAFKA_OHLCV_1M_TOPIC`: Tên topic Kafka
- `CRYPTO_SYMBOLS`: Danh sách symbol cần crawl (ví dụ: BTC/USDT,ETH/USDT)
- `MINUTE_CHART_FETCH_INTERVAL`: Khoảng thời gian fetch (giây)

---

### 2. **`stream_processor.py`** - Xử Lý Streaming với Spark
**Nhiệm vụ:**
- Đọc dữ liệu OHLCV 1 phút từ Kafka
- Xử lý streaming với Spark Structured Streaming
- Tạo 3 loại dữ liệu:
  1. **Latest OHLCV**: Giá và volume mới nhất cho mỗi symbol → `crypto_ohlcv_1m_latest`
  2. **Windowed Stats**: Thống kê trung bình/min/max theo cửa sổ thời gian → `crypto_ohlcv_1m_stats`
  3. **Raw Chart Data**: Dữ liệu thô cho biểu đồ → `crypto_ohlcv_1m_chartdata-YYYY-MM-DD`

**Cách chạy:**
```bash
spark-submit --jars elasticsearch-spark-30_2.12-8.14.0.jar stream_processor.py
```

**Cấu hình:**
- `KAFKA_BROKER`: Kafka broker address
- `ELASTICSEARCH_HOST`, `ELASTICSEARCH_PORT`: Địa chỉ Elasticsearch
- `OHLCV_WINDOW_DURATION`: Độ dài cửa sổ thống kê (mặc định: 10 minutes)
- `OHLCV_SLIDE_DURATION`: Khoảng trượt cửa sổ (mặc định: 1 minute)

---

### 3. **`historical_crawler.py`** - Crawler Dữ Liệu Lịch Sử
**Nhiệm vụ:**
- Tải dữ liệu OHLCV lịch sử từ Binance API
- Lưu dữ liệu vào HDFS dưới dạng CSV
- Hỗ trợ nhiều timeframe (1h, 4h, 1d, ...)

**Cách chạy:**
```bash
python historical_crawler.py
```

**Cấu hình (file `.env`):**
- `CRYPTO_SYMBOLS`: Danh sách symbol
- `CRYPTO_TIMEFRAME`: Timeframe (ví dụ: 1h, 4h, 1d)
- `CRYPTO_START_DATE`: Ngày bắt đầu (ISO format: 2024-01-01T00:00:00Z)
- `CRYPTO_END_DATE`: Ngày kết thúc (tùy chọn)
- `CRYPTO_EXCHANGE`: Tên exchange (mặc định: binance)

**Output:**
- File CSV lưu tại HDFS: `/user/{USER}/crypto_project/raw_historical_data/{SYMBOL}_{TIMEFRAME}.csv`

---

### 4. **`hourly_updater.py`** - Cập Nhật Dữ Liệu Theo Giờ
**Nhiệm vụ:**
- Kiểm tra dữ liệu mới nhất trong Elasticsearch
- Tải dữ liệu mới từ Binance API từ timestamp cuối cùng
- Lưu vào HDFS để batch processor xử lý
- Chạy định kỳ (thường qua cron job mỗi giờ)

**Cách chạy:**
```bash
python hourly_updater.py
```

**Cấu hình:**
- Tương tự `historical_crawler.py`
- Tự động tính toán timestamp bắt đầu từ dữ liệu cuối cùng trong ES

---

### 5. **`batch_processor.py`** - Xử Lý Batch với Spark
**Nhiệm vụ:**
- Đọc dữ liệu CSV từ HDFS (từ historical crawler và hourly updater)
- Trích xuất symbol và timeframe từ tên file
- Tính toán các chỉ báo kỹ thuật:
  - **SMA 7**: Simple Moving Average 7 kỳ
  - **SMA 30**: Simple Moving Average 30 kỳ
- Ghi dữ liệu đã xử lý vào Elasticsearch index `crypto_historical_data`

**Cách chạy:**
```bash
# Sử dụng script shell
bash run_batch_processor.sh

# Hoặc trực tiếp
spark-submit --jars elasticsearch-spark-30_2.12-8.14.0.jar batch_processor.py
```

**Input:**
- HDFS: `/user/{USER}/crypto_project/raw_historical_data/*.csv`
- HDFS: `/user/{USER}/crypto_project/raw_hourly_updates/*.csv`

**Output:**
- Elasticsearch index: `crypto_historical_data`

---

### 6. **`app.py`** - Web Dashboard với Flask
**Nhiệm vụ:**
- Cung cấp web interface để xem dữ liệu real-time và historical
- API endpoints cho frontend:
  - `/`: Dashboard real-time
  - `/historical`: Trang dữ liệu lịch sử
  - `/api/realtime_stats/<symbol>`: API lấy thống kê real-time
  - `/api/chart_data_1m/<symbol>`: API lấy dữ liệu biểu đồ 1 phút
  - `/api/historical_data/<symbol_timeframe>`: API lấy dữ liệu lịch sử
  - `/api/predict_xgboost/<symbol_timeframe>`: API dự đoán giá với XGBoost

**Cách chạy:**
```bash
python app.py
```

**Truy cập:**
- Real-time Dashboard: http://localhost:5000/
- Historical Data: http://localhost:5000/historical

**Cấu hình:**
- `ELASTICSEARCH_HOST`, `ELASTICSEARCH_PORT`: Địa chỉ Elasticsearch
- Model XGBoost được lưu trong `./trained_models/`

---

### 7. **`run_batch_processor.sh`** - Script Chạy Batch Processor
**Nhiệm vụ:**
- Script shell để chạy batch processor qua cron job
- Thiết lập các biến môi trường cần thiết (HADOOP_HOME, PATH, ...)

**Cấu hình:**
- Sửa `PROJECT_DIR` và các đường dẫn phù hợp với môi trường của bạn

---

## 🚀 Hướng Dẫn Chạy Dự Án Thành Công

### Bước 1: Cài Đặt Dependencies

```bash
# Cài đặt Python packages
pip install -r requirements.txt

# Đảm bảo có Java (cho Spark)
java -version  # Cần Java 8 hoặc 11

# Đảm bảo có Spark và Hadoop đã cài đặt và cấu hình
```

### Bước 2: Cấu Hình Môi Trường

Tạo file `.env` trong thư mục dự án:

```env
# Kafka
KAFKA_BROKER=localhost:9092
KAFKA_OHLCV_1M_TOPIC=crypto_ohlcv_1m

# Elasticsearch
ELASTICSEARCH_HOST=localhost
ELASTICSEARCH_PORT=9200
ES_NODES_WAN_ONLY=false

# Cryptocurrency Symbols
CRYPTO_SYMBOLS=BTC/USDT,ETH/USDT
CRYPTO_TIMEFRAME=1h
CRYPTO_EXCHANGE=binance

# Historical Crawler
CRYPTO_START_DATE=2024-01-01T00:00:00Z
CRYPTO_END_DATE=2024-12-31T23:59:59Z

# Producer
MINUTE_CHART_FETCH_INTERVAL=60
```

### Bước 3: Khởi Động Các Services

#### 3.1. Khởi động HDFS
```bash
start-dfs.sh
# Kiểm tra: hdfs dfsadmin -report
```

#### 3.2. Khởi động Kafka
```bash
# Khởi động Zookeeper
zookeeper-server-start.sh config/zookeeper.properties

# Khởi động Kafka (terminal khác)
kafka-server-start.sh config/server.properties

# Tạo topic (nếu chưa có)
kafka-topics.sh --create --topic crypto_ohlcv_1m --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

#### 3.3. Khởi động Elasticsearch
```bash
# Khởi động Elasticsearch
./bin/elasticsearch

# Kiểm tra: curl http://localhost:9200
```

### Bước 4: Chạy Các Component

#### 4.1. Tải Dữ Liệu Lịch Sử (Chạy 1 lần)
```bash
python historical_crawler.py
```

#### 4.2. Xử Lý Batch Dữ Liệu Lịch Sử
```bash
spark-submit --jars elasticsearch-spark-30_2.12-8.14.0.jar batch_processor.py
```

#### 4.3. Khởi Động Producer Real-time (Terminal 1)
```bash
python ohlcv_1m_producer.py
```

#### 4.4. Khởi Động Stream Processor (Terminal 2)
```bash
spark-submit --jars elasticsearch-spark-30_2.12-8.14.0.jar stream_processor.py
```

#### 4.5. Khởi Động Web Dashboard (Terminal 3)
```bash
python app.py
```

#### 4.6. (Tùy chọn) Cập Nhật Dữ Liệu Theo Giờ
Thiết lập cron job để chạy `hourly_updater.py` mỗi giờ:
```bash
# Thêm vào crontab
0 * * * * cd /path/to/project && /path/to/python hourly_updater.py && spark-submit --jars elasticsearch-spark-30_2.12-8.14.0.jar batch_processor.py
```

### Bước 5: Truy Cập Dashboard

Mở trình duyệt và truy cập:
- **Real-time Dashboard**: http://localhost:5000/
- **Historical Data**: http://localhost:5000/historical

---

## 📊 Cấu Trúc Dữ Liệu

### Elasticsearch Indices

1. **`crypto_ohlcv_1m_latest`**: Giá mới nhất cho mỗi symbol
2. **`crypto_ohlcv_1m_stats`**: Thống kê theo cửa sổ thời gian
3. **`crypto_ohlcv_1m_chartdata-YYYY-MM-DD`**: Dữ liệu biểu đồ theo ngày
4. **`crypto_historical_data`**: Dữ liệu lịch sử với các chỉ báo kỹ thuật

### HDFS Structure

```
/user/{USER}/crypto_project/
├── raw_historical_data/      # Dữ liệu lịch sử từ crawler
│   ├── BTC_USDT_1h.csv
│   └── ETH_USDT_1h.csv
├── raw_hourly_updates/        # Dữ liệu cập nhật theo giờ
│   └── BTC_USDT_1h_update_20241201_120000.csv
└── checkpoint/                # Spark checkpoint
    ├── stream_ohlcv_1m_processor_latest_ohlcv
    ├── stream_ohlcv_1m_processor_ohlcv_stats
    └── stream_ohlcv_1m_processor_raw_ohlcv_chart
```

---

## 🔧 Xử Lý Lỗi Thường Gặp

### 1. Lỗi kết nối Kafka
- Kiểm tra Kafka đã khởi động: `jps | grep Kafka`
- Kiểm tra topic đã tạo: `kafka-topics.sh --list --bootstrap-server localhost:9092`

### 2. Lỗi kết nối Elasticsearch
- Kiểm tra ES đã khởi động: `curl http://localhost:9200`
- Kiểm tra cấu hình `ELASTICSEARCH_HOST` và `ELASTICSEARCH_PORT`

### 3. Lỗi Spark không tìm thấy JAR
- Đảm bảo file `elasticsearch-spark-30_2.12-8.14.0.jar` nằm trong thư mục dự án
- Sử dụng đường dẫn tuyệt đối trong `--jars`

### 4. Lỗi HDFS không kết nối được
- Kiểm tra HDFS đã khởi động: `hdfs dfsadmin -report`
- Kiểm tra quyền truy cập thư mục HDFS

### 5. Lỗi thiếu model XGBoost
- Đảm bảo có các file model trong `./trained_models/`:
  - `BTC_USDT_xgboost_model.pkl`
  - `BTC_USDT_scaler.pkl`
  - `ETH_USDT_xgboost_model.pkl`
  - `ETH_USDT_scaler.pkl`

---

## 📝 Ghi Chú

- Dự án sử dụng Python 3.8+
- Spark version: 3.5.x
- Elasticsearch version: 8.14.x
- Kafka version: 2.x hoặc 3.x
- Tất cả timestamp được lưu dưới dạng UTC

---

## 👤 Tác Giả

Dự án Big Data xử lý dữ liệu Cryptocurrency

