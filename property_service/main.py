import pika, json, os, time
from celery import Celery
from celery.utils.log import get_task_logger

logger = get_task_logger(__name__)

BROKER_URL = os.getenv('CELERY_BROKER_URL', 'amqp://guest:guest@rabbitmq:5672//')

celery_app = Celery('property_service', broker=BROKER_URL, backend=None)

celery_app.conf.update(
    task_serializer='json',
    result_serializer='json',
    accept_content=['json'],
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    task_default_queue='property_tasks'
)

@celery_app.task(bind=True, max_retries=3, default_retry_delay=5, name='property_service.evaluate_property')
def evaluate_property(self, data):
    try:
        loan_id = data['loan_id']
        logger.info(f"[Celery] Évaluation bien immobilier pour prêt {loan_id}...")
        time.sleep(3)  # Simulation traitement long
        
        #raise Exception("Estimation impossible")

        data['property_status'] = 'PROPERTY_OK'

        conn = pika.BlockingConnection(
            pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
        )
        channel = conn.channel()
        channel.exchange_declare(exchange='loan_topic', exchange_type='topic', durable=True)
        channel.basic_publish(
            exchange='loan_topic',
            routing_key='loan.property.evaluated',
            body=json.dumps(data),
            properties=pika.BasicProperties(delivery_mode=2)
        )
        conn.close()
        logger.info(f"[Celery] Bien OK pour prêt {loan_id}")
        return {'status': 'PROPERTY_OK', 'loan_id': loan_id}

    except Exception as exc:

        logger.error(f"[Celery] Échec évaluation bien : {exc}")

        data['property_status'] = 'PROPERTY_FAILED'

        conn = pika.BlockingConnection(
            pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
        )

        channel = conn.channel()

        channel.exchange_declare(exchange='loan_topic', exchange_type='topic', durable=True)

        # Evénement d’échec
        channel.basic_publish(
            exchange='loan_topic',
            routing_key='loan.property.failed',
            body=json.dumps(data),
            properties=pika.BasicProperties(delivery_mode=2)
        )

        conn.close()

        raise self.retry(exc=exc)


def consume():
    while True:
        try:
            conn = pika.BlockingConnection(
                pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'rabbitmq'))
            )
            channel = conn.channel()
            channel.exchange_declare(exchange='loan_topic', exchange_type='topic', durable=True)
            channel.queue_declare(queue='property_queue', durable=True)
            channel.queue_bind(exchange='loan_topic', queue='property_queue', routing_key='loan.credit.verified')

            def callback(ch, method, properties, body):
                data = json.loads(body)
                print(f"[RabbitMQ] loan.credit.verified reçu → délégation à Celery pour prêt {data['loan_id']}")
                evaluate_property.delay(data)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue='property_queue', on_message_callback=callback)
            print("[*] property_service en attente sur property_queue...")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print("[!] RabbitMQ indisponible, retry...")
            time.sleep(2)

if __name__ == '__main__':
    consume()
