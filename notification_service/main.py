import pika
import json
import os
import time
import requests


def callback(ch, method, properties, body):
    data = json.loads(body)

    loan_id = data.get("loan_id")
    user = data.get("user", "Client")

    # Détermination du statut selon la routing_key
    if method.routing_key == "loan.approved":
        status = "✅ APPROUVÉ"
    else:
        status = "❌ REFUSÉ"

    print("-" * 40)
    print("[NOTIFICATION SERVICE]")
    print(f"Destinataire : {user}")
    print(f"Sujet : Décision concernant votre prêt n°{loan_id}")
    print(f"Résultat : {status}")
    print("-" * 40)

    # Envoi notification au WebSocket FastAPI
    try:
        requests.post(
            "http://loan_service:8001/notify",
            json={
                "loan_id": loan_id,
                "user": user,
                "status": status
            }
        )
    except Exception as e:
        print("Erreur envoi WebSocket:", e)

    # ✅ ACK ICI → une fois le traitement terminé
    ch.basic_ack(delivery_tag=method.delivery_tag)


def consume():
    while True:
        try:
            print("[*] Notification Service : Connexion à RabbitMQ...")

            connection = pika.BlockingConnection(
                pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
            )

            channel = connection.channel()

            # Exchange durable
            channel.exchange_declare(
                exchange='loan_topic',
                exchange_type='topic',
                durable=True
            )

            # Queue durable
            channel.queue_declare(
                queue='notification_queue',
                durable=True
            )

            # Binding pour approved
            channel.queue_bind(
                exchange='loan_topic',
                queue='notification_queue',
                routing_key="loan.approved"
            )

            # Binding pour rejected
            channel.queue_bind(
                exchange='loan_topic',
                queue='notification_queue',
                routing_key="loan.rejected"
            )

            # ❌ PAS auto_ack=True
            channel.basic_consume(
                queue='notification_queue',
                on_message_callback=callback
            )

            print("[*] En attente des décisions finales...")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print("[!] RabbitMQ indisponible, nouvelle tentative...")
            time.sleep(2)


if __name__ == "__main__":
    consume()