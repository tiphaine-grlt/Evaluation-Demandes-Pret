import pika, json, os, time
from celery import Celery
from celery.utils.log import get_task_logger
from datetime import datetime, timedelta

logger = get_task_logger(__name__)

BROKER_URL = os.getenv('CELERY_BROKER_URL', 'amqp://guest:guest@rabbitmq:5672//')

celery_app = Celery('document_service', broker=BROKER_URL, backend=None)

celery_app.conf.update(
    task_serializer='json',
    result_serializer='json',
    accept_content=['json'],
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    task_default_queue='document_tasks'
)

@celery_app.task(bind=True, max_retries=3, default_retry_delay=5, name='document_service.generate_document')
def generate_document(self, data):
    try:
        loan_id = data['loan_id']
        user = data.get('user', 'Client')
        logger.info(f"[Celery] Génération document pour prêt {loan_id}...")
        time.sleep(2)

        # Génération calendrier de remboursement simplifié
        montant = 200000
        taux_mensuel = 0.003  # 3.6% annuel
        nb_mois = 240         # 20 ans
        mensualite = montant * taux_mensuel / (1 - (1 + taux_mensuel) ** -nb_mois)

        calendrier = []
        capital_restant = montant
        date = datetime.now()
        for mois in range(1, 13):  # On génère 12 premiers mois
            interets = capital_restant * taux_mensuel
            capital = mensualite - interets
            capital_restant -= capital
            date += timedelta(days=30)
            calendrier.append({
                'mois': mois,
                'date': date.strftime('%Y-%m-%d'),
                'mensualite': round(mensualite, 2),
                'capital': round(capital, 2),
                'interets': round(interets, 2),
                'capital_restant': round(capital_restant, 2),
            })

        document = {
            'loan_id': loan_id,
            'user': user,
            'type': 'Calendrier de remboursement',
            'generated_at': datetime.now().isoformat(),
            'calendrier_12_mois': calendrier,
        }

        print("-" * 50)
        print(f"[DOCUMENT SERVICE] Document généré pour {user} - Prêt n°{loan_id}")
        print(f"Mensualité : {round(mensualite, 2)} €/mois sur 240 mois")
        print(f"12 premières échéances générées.")
        print("-" * 50)

        return document

    except Exception as exc:
        logger.error(f"[Celery] Erreur génération document : {exc}")
        raise self.retry(exc=exc)


def consume():
    while True:
        try:
            conn = pika.BlockingConnection(
                pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
            )
            channel = conn.channel()
            channel.exchange_declare(exchange='loan_topic', exchange_type='topic', durable=True)
            channel.queue_declare(queue='document_queue', durable=True)
            # Se déclenche uniquement si prêt approuvé
            channel.queue_bind(exchange='loan_topic', queue='document_queue', routing_key='loan.approved')

            def callback(ch, method, properties, body):
                data = json.loads(body)
                print(f"[RabbitMQ] loan.approved reçu → génération document pour prêt {data['loan_id']}")
                generate_document.delay(data)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue='document_queue', on_message_callback=callback)
            print("[*] document_service en attente sur document_queue (loan.approved)...")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print("[!] RabbitMQ indisponible, retry...")
            time.sleep(2)

if __name__ == '__main__':
    consume()
