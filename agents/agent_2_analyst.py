import pika
import json
import joblib
import pandas as pd
import numpy as np
import time
import os
import csv
from datetime import datetime
import tensorflow as tf  # The Deep Learning Library

# --- CONFIGURATION ---
RABBITMQ_HOST = 'rabbitmq'
LISTEN_QUEUE = 'feature_queue'
PUBLISH_QUEUE = 'alert_queue'
LOG_FILE = '/app/data/events.csv'

# Model Paths
MODEL_PATH = 'autoencoder_model.h5'
THRESHOLD_PATH = 'ae_threshold.joblib'
SCALER_PATH = 'data_scaler.joblib'
COLUMNS_PATH = 'feature_columns.joblib'

# --- INITIALIZATION ---
print("[ANALYST] Initializing Deep Learning Engine...", flush=True)

# Load Scalers & Columns first (Fast)
scaler = joblib.load(SCALER_PATH)
feature_columns = joblib.load(COLUMNS_PATH)

# Load the Threshold (The "Limit" for Zero-Day detection)
threshold = joblib.load(THRESHOLD_PATH)

# Load the Keras Autoencoder Model (Slow)
print("[ANALYST] Loading Autoencoder Neural Network...", flush=True)
model = tf.keras.models.load_model(MODEL_PATH)
print(f"[ANALYST] Model Loaded. Zero-Day Threshold set to: {threshold:.4f}", flush=True)

# Ensure log file exists for Dashboard
if not os.path.exists(LOG_FILE):
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    with open(LOG_FILE, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['timestamp', 'status', 'confidence', 'loss'])

def preprocess(packet_data_dict):
    """Convert dictionary to scaled numpy array matching model input."""
    packet_df = pd.DataFrame([packet_data_dict], columns=feature_columns)
    packet_df = packet_df.fillna(0)
    packet_df.replace([np.inf, -np.inf], 0, inplace=True)
    return scaler.transform(packet_df)

def log_event(status, confidence, loss):
    """Save event to CSV for the Dashboard."""
    with open(LOG_FILE, 'a', newline='') as f:
        writer = csv.writer(f)
        writer.writerow([datetime.now().strftime("%H:%M:%S"), status, confidence, loss])

def on_message_received(ch, method, properties, body):
    packet_data_dict = json.loads(body.decode('utf-8'))
    
    # 1. Preprocess
    scaled_data = preprocess(packet_data_dict)
    
    # 2. Predict (Reconstruct)
    # The model tries to recreate the input. 
    # If it fails (high error), it means it has never seen this pattern before (Zero-Day).
    reconstruction = model.predict(scaled_data, verbose=0)
    
    # 3. Calculate Loss (Reconstruction Error)
    # Mean Squared Error between Input and Output
    loss = np.mean(np.power(scaled_data - reconstruction, 2), axis=1)[0]
    
    # 4. Determine Status based on Threshold
    if loss <= threshold:
        status = "BENIGN"
        # Confidence is relative to how safe it is (low loss = high confidence)
        conf = 1.0
    else:
        status = "ATTACK"
        # Calculate confidence based on how far it exceeded the threshold
        # We cap it at 100% (1.0)
        excess_error = loss - threshold
        conf = min(0.5 + (excess_error * 10), 1.0) 
    
    # 5. Log and Alert
    log_event(status, f"{conf:.2f}", f"{loss:.4f}")
    
    result = {
        "status": status, 
        "confidence": f"{conf*100:.2f}%", 
        "details": f"Reconstruction Error: {loss:.4f} (Threshold: {threshold:.4f})"
    }
    
    ch.basic_publish(
        exchange='',
        routing_key=PUBLISH_QUEUE,
        body=json.dumps(result),
        properties=pika.BasicProperties(delivery_mode=2)
    )
    
    print(f"[ANALYST] Loss: {loss:.4f} | Verdict: {status}", flush=True)
    ch.basic_ack(delivery_tag=method.delivery_tag)

# --- MAIN LOOP ---
print("[ANALYST] Waiting 30s for RabbitMQ...", flush=True)
time.sleep(30)

print("[ANALYST] Connecting to RabbitMQ...", flush=True)
connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
channel = connection.channel()
channel.queue_declare(queue=LISTEN_QUEUE, durable=True)
channel.queue_declare(queue=PUBLISH_QUEUE, durable=True)
channel.basic_qos(prefetch_count=1)
channel.basic_consume(queue=LISTEN_QUEUE, on_message_callback=on_message_received)

print("[ANALYST] Deep Learning Agent Online. Listening...", flush=True)
channel.start_consuming()