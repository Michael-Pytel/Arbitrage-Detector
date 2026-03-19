import happybase
from kafka import KafkaConsumer
import json
import time

# --- KONFIGURACJA ---
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
HBASE_HOST = 'localhost'

# Tematy Kafki
TOPIC_REALTIME = 'metrics-raw-stream'
TOPIC_SIGNALS = 'active-arbitrage-signals'
TOPIC_HOURLY = 'tracking_quality_hours'

# Nazwy tabel w HBase
TABLE_REALTIME = 'realtime_prices'
TABLE_SIGNALS = 'arbitrage_signals'
TABLE_HOURLY = 'tracking_metrics_hourly'

# Połączenie z HBase
try:
    connection = happybase.Connection(HBASE_HOST, autoconnect=False)
except Exception as e:
    print(f"BŁĄD: Nie można utworzyć obiektu połączenia HBase: {e}")
    exit(1)

def setup_database():
    """Tworzy tabele w HBase, jeśli nie istnieją."""
    try:
        connection.open()
        existing_tables = set(connection.tables())
        
        # Definicje tabel
        tables_to_create = {
            TABLE_REALTIME: {'cf': dict(), 'price': dict(), 'meta': dict()},
            TABLE_SIGNALS: {'meta': dict(), 'signal': dict(), 'prices': dict()},
            TABLE_HOURLY: {'meta': dict(), 'stats': dict()}
        }

        for table_name, families in tables_to_create.items():
            if table_name.encode() not in existing_tables:
                print(f"Tworzę tabelę {table_name}...")
                connection.create_table(table_name, families)
            
        print("Baza danych HBase gotowa.")
        connection.close()
    except Exception as e:
        print(f"Błąd podczas tworzenia tabel: {e}")

def process_msg(msg):
    """Logika zapisu do HBase."""
    try:
        topic = msg.topic
        # kafka-python zwraca bytes, dekodujemy
        if msg.value is None: return
        
        data = json.loads(msg.value.decode('utf-8'))
        
        connection.open()
        
        if topic == TOPIC_REALTIME:
            table = connection.table(TABLE_REALTIME)
            row_key = f"{data['symbol_etf']}_{data['timestamp']}".encode()
            payload = {
                b'meta:symbol_base': str(data.get('symbol_base', '')).encode(),
                b'price:etf': str(data.get('etf_price', 0)).encode(),
                b'price:crypto': str(data.get('crypto_price', 0)).encode(),
                b'meta:ref_as_of': str(data.get('ref_as_of', 'N/A')).encode()
            }
            table.put(row_key, payload)

        elif topic == TOPIC_SIGNALS:
            table = connection.table(TABLE_SIGNALS)
            row_key = f"{data['symbol_etf']}_{data['timestamp']}".encode()
            payload = {
                b'meta:symbol_base': str(data.get('symbol_base', '')).encode(),
                b'signal:delta': str(data.get('tracking_delta', 0)).encode(),
                b'signal:spread': str(data.get('etf_crypto_spread', 0)).encode(),
                b'prices:etf': str(data.get('etf_price', 0)).encode(),
                b'prices:crypto': str(data.get('crypto_price', 0)).encode()
            }
            table.put(row_key, payload)
            print(f"[SIGNAL] Zapisano sygnał dla {data['symbol_etf']} Delta: {data.get('tracking_delta')}")

        elif topic == TOPIC_HOURLY:
            table = connection.table(TABLE_HOURLY)
            win_start = data.get('window', {}).get('start', 'UNKNOWN')
            row_key = f"{data['symbol_etf']}_{win_start}".encode()
            payload = {
                b'meta:symbol_base': str(data.get('symbol_base', '')).encode(),
                b'stats:avg_spread': str(data.get('avg_spread', 0)).encode(),
                b'stats:count': str(data.get('signals_count_hourly', 0)).encode()
            }
            table.put(row_key, payload)
            print(f"[HOURLY] Zaktualizowano statystyki dla {data['symbol_etf']}")

        connection.close()

    except Exception as e:
        print(f"Błąd przetwarzania: {e}")
        try:
            connection.close()
        except:
            pass

def run_ingestor():
    print(f"HBase Ingestor ruszył (kafka-python).")
    
    # Konsument w tej bibliotece działa nieco prościej (jako iterator)
    consumer = KafkaConsumer(
        TOPIC_REALTIME, TOPIC_SIGNALS, TOPIC_HOURLY,
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        auto_offset_reset='latest',
        group_id='hbase_writer_python_v2',
        value_deserializer=lambda x: x  # Pobieramy surowe bajty, dekodujemy w process_msg
    )

    try:
        for msg in consumer:
            process_msg(msg)
            
    except KeyboardInterrupt:
        print("Zatrzymywanie...")
    finally:
        consumer.close()

if __name__ == "__main__":
    setup_database()
    run_ingestor()