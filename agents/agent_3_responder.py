import pika, json, time

RABBITMQ_HOST = 'rabbitmq' # Use the service name
LISTEN_QUEUE = 'alert_queue'

def on_message_received(ch, method, properties, body):
    alert_data = json.loads(body.decode('utf-8'))
    status = alert_data.get('status')
    confidence = alert_data.get('confidence')

    if status == 'ATTACK':
        print(f"🚨🚨🚨 [RESPONDER] ALERT! 🚨🚨🚨", flush=True)
        print(f"    Type: {status}", flush=True)
        print(f"    Confidence: {confidence}", flush=True)
        print(f"    ACTION: Logging to SIEM and blocking IP.", flush=True)
    else:
        print(f"✅ [RESPONDER] Benign traffic detected.", flush=True)
        print(f"    Confidence: {confidence}", flush=True)
    
    ch.basic_ack(delivery_tag=method.delivery_tag)

print("[RESPONDER] Waiting for RabbitMQ...", flush=True)
time.sleep(30)

print("[RESPONDER] Connecting to RabbitMQ...", flush=True)
connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
channel = connection.channel()
channel.queue_declare(queue=LISTEN_QUEUE, durable=True)
channel.basic_consume(queue=LISTEN_QUEUE, on_message_callback=on_message_received)

print("[RESPONDER] Waiting for alerts...", flush=True)
channel.start_consuming()