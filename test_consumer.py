import asyncio
import json
from aiokafka import AIOKafkaConsumer

async def main():
    consumer = AIOKafkaConsumer(
        'crypto-trades',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',  # ← latest yerine earliest, eski mesajları da okusun
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    await consumer.start()
    print("Başladı, mesaj bekleniyor...", flush=True)
    
    async for message in consumer:
        print(f"GELDI: {message.value['symbol']} - {message.value['price']}", flush=True)
        break  # İlk mesajı alınca dur

asyncio.run(main())