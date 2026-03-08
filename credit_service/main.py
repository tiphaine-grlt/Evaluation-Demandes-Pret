import pika, json, os, time
from celery import Celery
from celery.utils.log import get_task_logger

logger = get_task_logger(__name__)

BROKER_URL = os.getenv('CELERY_BROKER_URL', 'amqp://guest:guest@rabbitmq:5672//')

# --- Celery app ---
celery_app = Celery('credit_service', broker=BROKER_URL, backend=None)

celery_app.conf.update(
    task_serializer='json',
    result_serializer='json',
    accept_content=['json'],
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    task_max_retries=3,
    task_default_queue='credit_tasks'
)

@celery_app.task(bind=True, max_retries=3, default_retry_delay=5, name='credit_service.verify_credit')
def verify_credit(self, data):
    try:
        loan_id = data['loan_id']
        logger.info(f"[Celery] Vérification crédit pour prêt {loan_id}...")
        time.sleep(2)

        data['credit_status'] = 'CREDIT_OK'

        conn = pika.BlockingConnection(
            pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
        )
        channel = conn.channel()

        channel.exchange_declare(exchange='loan_topic', exchange_type='topic', durable=True)

        channel.basic_publish(
            exchange='loan_topic',
            routing_key='loan.credit.verified',
            body=json.dumps(data),
            properties=pika.BasicProperties(delivery_mode=2)
        )

        conn.close()

        logger.info(f"[Celery] Crédit OK pour prêt {loan_id}")
        return {'status': 'CREDIT_OK', 'loan_id': loan_id}

    except Exception as exc:
        logger.error(f"[Celery] Erreur crédit : {exc}")
        raise self.retry(exc=exc)


def consume():
    while True:
        try:
            conn = pika.BlockingConnection(
                pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
            )

            channel = conn.channel()

            channel.exchange_declare(exchange='loan_topic', exchange_type='topic', durable=True)

            # queue normale
            channel.queue_declare(queue='credit_queue', durable=True)

            channel.queue_bind(
                exchange='loan_topic',
                queue='credit_queue',
                routing_key='loan.created'
            )

            # queue compensation
            channel.queue_declare(queue='credit_compensation', durable=True)

            channel.queue_bind(
                exchange='loan_topic',
                queue='credit_compensation',
                routing_key='loan.property.failed'
            )

            # traitement normal
            def callback(ch, method, properties, body):
                data = json.loads(body)
                print(f"[RabbitMQ] loan.created reçu → délégation à Celery pour prêt {data['loan_id']}")

                verify_credit.delay(data)

                ch.basic_ack(delivery_tag=method.delivery_tag)

            # compensation
            def compensation_callback(ch, method, properties, body):
                data = json.loads(body)
                loan_id = data['loan_id']

                print(f"[COMPENSATION] Annulation du crédit pour prêt {loan_id}")

                ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(
                queue='credit_queue',
                on_message_callback=callback
            )

            channel.basic_consume(
                queue='credit_compensation',
                on_message_callback=compensation_callback
            )

            print("[*] credit_service en attente sur credit_queue et credit_compensation...")

            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print("[!] RabbitMQ indisponible, retry...")
            time.sleep(2)


if __name__ == '__main__':
    consume()