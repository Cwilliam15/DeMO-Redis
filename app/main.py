import asyncio, os
from datetime import datetime
from typing import List
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from dotenv import load_dotenv
import aio_pika
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse

load_dotenv()
RABBIT_HOST = os.getenv("RABBIT_HOST", "rabbit")
RABBIT_PORT = int(os.getenv("RABBIT_PORT", "5672"))
RABBIT_USER = os.getenv("RABBIT_USER", "guest")
RABBIT_PASS = os.getenv("RABBIT_PASS", "guest")
QUEUE_NAME = os.getenv("QUEUE_NAME", "demo.queue")

app = FastAPI(title="py-rabbit-demo-web", version="1.0.0")

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

MESSAGES: List[str] = []

class PublishRequest(BaseModel):
    message: str

async def get_connection():
    return await aio_pika.connect_robust(host=RABBIT_HOST, port=RABBIT_PORT, login=RABBIT_USER, password=RABBIT_PASS)

@app.on_event("startup")
async def startup_event():
    app.state.consumer_task = asyncio.create_task(consumer_worker())

@app.on_event("shutdown")
async def shutdown_event():
    task = getattr(app.state, "consumer_task", None)
    if task:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

@app.get("/")
async def root():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.post("/publish")
async def publish(req: PublishRequest):
    try:
        conn = await get_connection()
        async with conn:
            channel = await conn.channel()
            queue = await channel.declare_queue(QUEUE_NAME, durable=True)
            message = aio_pika.Message(body=req.message.encode("utf-8"), delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
            await channel.default_exchange.publish(message, routing_key=queue.name)
        return {"published": True}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/messages")
async def get_messages():
    return MESSAGES

async def consumer_worker():
    while True:
        try:
            conn = await get_connection()
            async with conn:
                channel = await conn.channel()
                await channel.set_qos(prefetch_count=10)
                queue = await channel.declare_queue(QUEUE_NAME, durable=True)
                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        async with message.process(requeue=False):
                            text = message.body.decode("utf-8")
                            MESSAGES.append(f"{datetime.now().strftime('%H:%M:%S')} - {text}")
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(2)
