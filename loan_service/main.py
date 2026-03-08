from fastapi import FastAPI, WebSocket
from fastapi.responses import StreamingResponse
import pika, json, os, asyncio
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Clients WebSocket connectés
clients = []

# File simple pour SSE
sse_messages = []


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    clients.append(websocket)

    try:
        while True:
            await websocket.receive_text()
    except:
        if websocket in clients:
            clients.remove(websocket)


async def notify_clients(message: str):
    dead_clients = []

    for client in clients:
        try:
            await client.send_text(message)
        except:
            dead_clients.append(client)

    for client in dead_clients:
        if client in clients:
            clients.remove(client)


async def sse_event_generator():
    while True:
        if sse_messages:
            message = sse_messages.pop(0)
            yield f"data: {message}\n\n"
        await asyncio.sleep(1)


@app.get("/events")
async def sse_events():
    return StreamingResponse(
        sse_event_generator(),
        media_type="text/event-stream"
    )


def send_event(routing_key, body):
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'localhost'))
    )
    channel = connection.channel()

    channel.exchange_declare(
        exchange='loan_topic',
        exchange_type='topic',
        durable=True
    )

    channel.basic_publish(
        exchange='loan_topic',
        routing_key=routing_key,
        body=json.dumps(body),
        properties=pika.BasicProperties(delivery_mode=2)
    )

    connection.close()


@app.post("/loans")
async def create_loan(data: dict):
    loan_id = data.get("id", 101)

    event = {
        "loan_id": loan_id,
        "user": data.get("user"),
        "credit_status": None,
        "property_status": None
    }

    print(f"[x] Demande de prêt {loan_id} créée.")

    send_event("loan.created", event)

    return {"status": "Loan application submitted", "loan_id": loan_id}


@app.post("/notify")
async def notify(data: dict):
    message = f"Loan {data['loan_id']} : {data['status']}"

    # Envoi WebSocket
    await notify_clients(message)

    # Envoi SSE
    sse_messages.append(message)

    return {"sent": True}