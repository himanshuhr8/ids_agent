import pika
import pandas as pd
import numpy as np
import json
import time
import os

# --- CONFIGURATION ---
RABBITMQ_HOST = 'rabbitmq' # Use the service name from docker-compose
QUEUE_NAME = 'feature_queue'
CSV_FILE_TO_READ = 'Friday-WorkingHours-Morning.pcap_ISCX.csv'

print("[PUBLISHER] Waiting 30s for RabbitMQ to be ready...", flush=True)
time.sleep(30) # Give RabbitMQ time to start

print("[PUBLISHER] Connecting to RabbitMQ...", flush=True)
connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
channel = connection.channel()
channel.queue_declare(queue=QUEUE_NAME, durable=True)

print(f"[PUBLISHER] Loading data from {CSV_FILE_TO_READ}...", flush=True)
df = pd.read_csv(CSV_FILE_TO_READ)
df.replace([np.inf, -np.inf], np.nan, inplace=True)
df.dropna(inplace=True)

# Drop labels for this simulation (agent wouldn't know the label)
df_features = df.drop([' Label'], axis=1, errors='ignore')

# ==========================================
# 😈 INJECT FAKE "ZERO-DAY" ATTACK PACKET
# ==========================================
print("  [>] 😈 GENERATING MONSTER ATTACK PACKET...", flush=True)

# 1. Take a normal row as a template so all columns exist
fake_attack = df_features.iloc[0].copy()

# 2. Modify values to look like a massive DDoS (High Volume, Low Duration)
# These impossible numbers will confuse the Autoencoder -> High Loss -> Attack
fake_attack[' Flow Duration'] = 1             
fake_attack[' Total Fwd Packets'] = 50000     
fake_attack[' Total Backward Packets'] = 0    
fake_attack['Total Length of Fwd Packets'] = 10000000 

# 3. Send this specific packet FIRST
message_json = json.dumps(fake_attack.to_dict())
channel.basic_publish(
    exchange='',
    routing_key=QUEUE_NAME,
    body=message_json,
    properties=pika.BasicProperties(delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE)
)
print("  [>] 😈 ATTACK SENT! Waiting 5s for detection log...", flush=True)
time.sleep(5) 
# ==========================================


print(f"[PUBLISHER] Starting to publish {len(df_features)} normal flows...", flush=True)

for index, row in df_features.iterrows():
    message_dict = row.to_dict()
    message_json = json.dumps(message_dict)
    
    channel.basic_publish(
        exchange='',
        routing_key=QUEUE_NAME,
        body=message_json,
        properties=pika.BasicProperties(delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE)
    )
    print(f"  [>] Sent flow {index}", flush=True)
    # Slow down slightly to make it easier to watch
    time.sleep(1)

print("[PUBLISHER] All flows sent. Closing connection.", flush=True)
connection.close()