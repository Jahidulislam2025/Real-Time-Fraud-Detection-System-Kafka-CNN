
import json
import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import train_test_split
from tensorflow.keras.models import Sequential
from tensorflow.keras.layers import Conv1D, Dense, Flatten, Dropout
from kafka import KafkaProducer, KafkaConsumer
from json import loads, dumps
import threading
import warnings
warnings.filterwarnings('ignore')

# ======================
# 1. Kafka Configuration
# ======================
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TRANSACTION_TOPIC = 'financial_transactions'
ALERT_TOPIC = 'security_alerts'

# ======================
# 2. Data Loading from JSON with Kafka Producer
# ======================
class TransactionProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda x: dumps(x).encode('utf-8')
        )

    def send_transactions(self, json_file):
        """Stream transactions from JSON to Kafka"""
        try:
            with open(json_file) as f:
                transactions = json.load(f)
                for tx in transactions:
                    self.producer.send(TRANSACTION_TOPIC, value=tx)
                    print(f"Sent transaction: {tx['user']} | {tx['action']} | ৳{tx['amount']}")
                self.producer.flush()
        except FileNotFoundError:
            print("JSON file not found. Sending sample transactions...")
            sample_tx = {
                "timestamp": pd.Timestamp.now().isoformat(),
                "ip": "192.168.1.100",
                "user": "test_user",
                "action": "transfer",
                "amount": 15000.50,
                "location": "BD-DHA",
                "label": 0
            }
            self.producer.send(TRANSACTION_TOPIC, value=sample_tx)

# ======================
# 3. CNN Threat Detection Model
# ======================
class CNNThreatDetector:
    def __init__(self):
        self.scaler = StandardScaler()
        self.model = self.build_cnn()
        self.alert_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda x: dumps(x).encode('utf-8')
        )

    def build_cnn(self):
        model = Sequential([
            Conv1D(filters=32, kernel_size=2, activation='relu', input_shape=(5, 1)),
            Dropout(0.2),
            Conv1D(filters=64, kernel_size=2, activation='relu'),
            Flatten(),
            Dense(64, activation='relu'),
            Dense(1, activation='sigmoid')
        ])
        model.compile(optimizer='adam', loss='binary_crossentropy', metrics=['accuracy'])
        return model

    def train_model(self, df):
        df_num = df[['amount', 'login_frequency', 'transfer_frequency', 'query_frequency', 'logout_frequency']]
        X = self.scaler.fit_transform(df_num)
        y = df['label'].values
        X = X.reshape(X.shape[0], X.shape[1], 1)
        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
        self.model.fit(X_train, y_train, epochs=5, batch_size=32, validation_data=(X_test, y_test))

    def process_transaction(self, transaction):
        """Process transaction from Kafka and send alerts"""
        df = pd.DataFrame([transaction])
        for action in ["login", "transfer", "query", "logout"]:
            df[f"{action}_frequency"] = (df['action'] == action).astype(int)

        features = df[['amount', 'login_frequency', 'transfer_frequency', 'query_frequency', 'logout_frequency']]
        X = self.scaler.transform(features).reshape(1, 5, 1)
        prediction = self.model.predict(X)[0][0]
        
        result = {
            'transaction': transaction,
            'cnn_score': float(prediction),
            'is_threat': prediction > 0.8,
            'timestamp': pd.Timestamp.now().isoformat()
        }

        if result['is_threat']:
            self.alert_producer.send(ALERT_TOPIC, value=result)
            print(f"🚨 ALERT SENT: {transaction['user']} from {transaction['ip']} | Score: {prediction:.2f}")

# ======================
# 4. Kafka Consumer for Real-Time Processing
# ======================
def start_kafka_consumer(detector):
    consumer = KafkaConsumer(
        TRANSACTION_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda x: loads(x.decode('utf-8'))
    )
    
    print("\n[KAFKA CONSUMER] Starting real-time threat detection...")
    for message in consumer:
        transaction = message.value
        print(f"\nProcessing transaction: {transaction['user']} | {transaction['action']}")
        detector.process_transaction(transaction)

# ======================
# 5. Main Execution
# ======================
if __name__ == "__main__":
    # Initialize components
    detector = CNNThreatDetector()
    producer = TransactionProducer()

    # Load and train model (using your existing dataset loading logic)
    try:
        transactions_df = pd.read_json('bangladesh_transactions.json')
    except FileNotFoundError:
        transactions_df = pd.DataFrame([...])  # Your fallback dataset

    # Add frequency features and train
    for action in ["login", "transfer", "query", "logout"]:
        transactions_df[f"{action}_frequency"] = (transactions_df['action'] == action).astype(int)
    detector.train_model(transactions_df)

    # Start Kafka consumer in background thread
    consumer_thread = threading.Thread(
        target=start_kafka_consumer,
        args=(detector,),
        daemon=True
    )
    consumer_thread.start()

    # Start streaming transactions
    print("\nStarting transaction simulation...")
    producer.send_transactions('bangladesh_transactions.json')

    # Keep main thread alive
    try:
        while True:
            pass
    except KeyboardInterrupt:
        print("\nShutting down security system...")