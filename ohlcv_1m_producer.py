import time
import json
import os
import ccxt
from kafka import KafkaProducer
from datetime import datetime, timezone
from dotenv import load_dotenv

# --- 1. Cấu hình môi trường ---
# Load biến môi trường từ file .env
load_dotenv()

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC_NAME = os.getenv('KAFKA_OHLCV_1M_TOPIC', 'crypto_ohlcv_1m')
SYMBOLS_STR = os.getenv('CRYPTO_SYMBOLS', 'BTC/USDT,ETH/USDT')
SYMBOLS = [s.strip() for s in SYMBOLS_STR.split(',')]
FETCH_INTERVAL = int(os.getenv('MINUTE_CHART_FETCH_INTERVAL', 60)) # Mặc định 60 giây

print(f"--- Config ---")
print(f"Broker: {KAFKA_BROKER}")
print(f"Topic: {TOPIC_NAME}")
print(f"Symbols: {SYMBOLS}")
print(f"Interval: {FETCH_INTERVAL}s")
print(f"--------------")

# --- 2. Khởi tạo Kafka Producer ---
def json_serializer(data):
    return json.dumps(data).encode('utf-8')

producer = None
try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=json_serializer,
        # Thêm timeout để tránh treo nếu Kafka chưa bật
        api_version_auto_timeout_ms=5000 
    )
    print("Kafka Producer connected successfully.")
except Exception as e:
    print(f"Lỗi kết nối Kafka: {e}")
    print("Vui lòng kiểm tra lại xem Kafka Broker đã bật chưa (jps).")
    exit(1)

# --- 3. Khởi tạo Sàn (Binance) ---
exchange = ccxt.binance({
    'enableRateLimit': True, # Tự động sleep để tránh bị ban IP
})

def fetch_and_produce():
    print(f"\n--- Fetching data at {datetime.now()} ---")
    
    for symbol in SYMBOLS:
        try:
            # Theo báo cáo mục 5.2.1: Fetch N (ví dụ 2) nến gần nhất [cite: 205]
            ohlcv = exchange.fetch_ohlcv(symbol, timeframe='1m', limit=2)

            if not ohlcv:
                print(f"Warning: Không lấy được dữ liệu cho {symbol}")
                continue

            # Theo báo cáo mục 5.2.1: Chọn nến cuối cùng [cite: 206]
            # Nến cuối cùng trong mảng là nến mới nhất (đang chạy hoặc vừa đóng)
            last_candle = ohlcv[-1]
            # Timestamp từ ccxt là ms
            timestamp_ms = last_candle[0]

            # Format message JSON theo mục 5.2.1 [cite: 207] và Hình 8 [cite: 350]
            message = {
                "timestamp": timestamp_ms,
                "symbol": symbol,
                "timeframe": "1m",
                "open": float(last_candle[1]),
                "high": float(last_candle[2]),
                "low": float(last_candle[3]),
                "close": float(last_candle[4]),
                "volume": float(last_candle[5]),
                # Datetime string chuẩn ISO 8601 để debug và hiển thị
                "datetime_str": datetime.fromtimestamp(timestamp_ms / 1000, timezone.utc).isoformat()
            }

            # Gửi vào Kafka [cite: 208]
            producer.send(TOPIC_NAME, value=message)

            # Log ra màn hình để bạn dễ theo dõi
            print(f"Sent {symbol}: Price={message['close']} | Time={message['datetime_str']}")

        except ccxt.NetworkError as e:
            print(f"Lỗi mạng khi lấy {symbol}: {e}")
        except ccxt.ExchangeError as e:
            print(f"Lỗi sàn (Exchange Error) {symbol}: {e}")
        except Exception as e:
            print(f"Lỗi không xác định với {symbol}: {e}")
    
    # Đẩy dữ liệu đi ngay lập tức
    producer.flush()

# --- 4. Vòng lặp chính ---
if __name__ == "__main__":
    try:
        while True:
            fetch_and_produce()
            time.sleep(FETCH_INTERVAL)
    except KeyboardInterrupt:
        print("\nĐã dừng Producer.")
        if producer:
            producer.close()

