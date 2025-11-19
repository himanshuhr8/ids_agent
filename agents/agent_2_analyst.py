import pika, json, joblib, pandas as pd, numpy as np, time

RABBITMQ_HOST = 'rabbitmq' # Use the service name
LISTEN_QUEUE = 'feature_queue'
PUBLISH_QUEUE = 'alert_queue'

print("[ANALYST] Loading model components...", flush=True)
model = joblib.load('anomaly_detection_agent.joblib')
scaler = joblib.load('data_scaler.joblib')
feature_columns = joblib.load('feature_columns.joblib')
print("[ANALYST] Model components loaded.", flush=True)

def preprocess(packet_data_dict):
    packet_df = pd.DataFrame([packet_data_dict], columns=feature_columns)
    packet_df = packet_df.fillna(0)
    packet_df.replace([np.inf, -np.inf], 0, inplace=True)
    return scaler.transform(packet_df)

def on_message_received(ch, method, properties, body):
    packet_data_dict = json.loads(body.decode('utf-8'))
    print("[ANALYST]  [<] Received flow.", flush=True)
    
    scaled_data = preprocess(packet_data_dict)
    prediction = model.predict(scaled_data)[0]
    probability = model.predict_proba(scaled_data)[0]
    
    if prediction == 0:
        result = {"status": "BENIGN", "confidence": f"{probability[0]*100:.2f}%"}
    else:
        result = {"status": "ATTACK", "confidence": f"{probability[1]*100:.2f}%"}
    
    ch.basic_publish(
        exchange='',
        routing_key=PUBLISH_QUEUE,
        body=json.dumps(result),
        properties=pika.BasicProperties(delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE)
    )
    print(f"[ANALYST]  [>] Sent alert: {result['status']}", flush=True)
    ch.basic_ack(delivery_tag=method.delivery_tag)

print("[ANALYST] Waiting for RabbitMQ...", flush=True)
time.sleep(30)

print("[ANALYST] Connecting to RabbitMQ...", flush=True)
connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
channel = connection.channel()
channel.queue_declare(queue=LISTEN_QUEUE, durable=True)
channel.queue_declare(queue=PUBLISH_QUEUE, durable=True)
channel.basic_qos(prefetch_count=1)
channel.basic_consume(queue=LISTEN_QUEUE, on_message_callback=on_message_received)

print("[ANALYST] Waiting for features...", flush=True)
channel.start_consuming()