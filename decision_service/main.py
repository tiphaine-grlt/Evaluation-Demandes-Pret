import pika, json, os, time

def callback(ch, method, properties, body):
    data = json.loads(body)

    print(f"[x] Prise de décision pour prêt {data['loan_id']}...")

    if data.get("credit_status") == "CREDIT_OK" and \
       data.get("property_status") == "PROPERTY_OK":
        decision = "loan.approved"
    else:
        decision = "loan.rejected"

    ch.basic_publish(
    exchange='loan_topic',
    routing_key=decision,
    body=json.dumps(data),
    properties=pika.BasicProperties(
        delivery_mode=2
    )
    )

    print(f"[x] Décision : {decision}")

    ch.basic_ack(delivery_tag=method.delivery_tag)


def consume():
    while True:
        try:
            conn = pika.BlockingConnection(
                pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
            )
            channel = conn.channel()

            channel.exchange_declare(exchange='loan_topic', exchange_type='topic', durable=True)

            channel.queue_declare(queue='decision_queue', durable=True)
            channel.queue_bind(
                exchange='loan_topic',
                queue='decision_queue',
                routing_key="loan.property.evaluated"
            )

            channel.basic_consume(
                queue='decision_queue',
                on_message_callback=callback
            )

            print("[*] En attente sur decision_queue...")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print("[!] RabbitMQ indisponible, retry...")
            time.sleep(2)

if __name__ == "__main__":
    consume()