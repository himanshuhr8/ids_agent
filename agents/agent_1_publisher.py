import pika, pandas as pd, numpy as np, json, time, os

RABBITMQ_HOST = 'rabbitmq' # Use the service name from docker-compose
QUEUE_NAME = 'feature_queue'
CSV_FILE_TO_READ = 'Friday-WorkingHours-Morning.pcap_ISCX.csv'

print("[PUBLISHER] Waiting for RabbitMQ to be ready...", flush=True)
time.sleep(30) # Give RabbitMQ time to start

print("[PUBLISHER] Connecting to RabbitMQ...", flush=True)
connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
channel = connection.channel()
channel.queue_declare(queue=QUEUE_NAME, durable=True)

print(f"[PUBLISHER] Loading data from {CSV_FILE_TO_READ}...", flush=True)
df = pd.read_csv(CSV_FILE_TO_READ)
df.replace([np.inf, -np.inf], np.nan, inplace=True)
df.dropna(inplace=True)
df_features = df.drop([' Label'], axis=1, errors='ignore')

print(f"[PUBLISHER] Starting to publish {len(df_features)} flows...", flush=True)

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
    time.sleep(1)

print("[PUBLISHER] All flows sent. Closing connection.", flush=True)
connection.close()