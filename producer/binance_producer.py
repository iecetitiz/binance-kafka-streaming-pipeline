import asyncio
import json
from aiokafka import AIOKafkaProducer
import websockets
from datetime import datetime

from config import BOOTSTRAP_SERVERS, TOPIC, COINS

STREAMS = '/'.join([f'{coin}@trade' for coin in COINS])
WS_URL = f'wss://stream.binance.com:9443/stream?streams={STREAMS}'

async def main():
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8')
    )

    await producer.start()
    print(f"📡 Kafka Producer ready → topic: {TOPIC}\n")

    try:
        while True:  # ← reconnect on disconnection
            try:
                print("🔌 Connecting to Binance WebSocket...")
                async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    print(f"✅ Connected! Monitoring {len(COINS)} coins...\n")

                    async for message in ws:
                        data = json.loads(message)
                        trade = data['data']
                        symbol = trade['s']

                        record = {
                            'symbol': symbol,
                            'price': float(trade['p']),
                            'quantity': float(trade['q']),
                            'trade_id': trade['t'],
                            'trade_time': trade['T'],
                            'trade_time_readable': datetime.fromtimestamp(
                                trade['T'] / 1000
                            ).strftime('%Y-%m-%d %H:%M:%S'),
                            'is_buyer_maker': trade['m']
                        }

                        side = '🔴 SELL' if record['is_buyer_maker'] else '🟢 BUY '
                        print(
                            f"[{record['trade_time_readable']}] "
                            f"{symbol:<10} {side} "
                            f"${record['price']:>12,.4f} "
                            f"qty: {record['quantity']}",
                            flush=True
                        )

                        producer.send(
                            topic=TOPIC,
                            key=symbol,
                            value=record
                        )

            except Exception as e:
                print(f"⚠️ Connection lost: {e}")
                print("🔄 Reconnecting in 5 seconds...")
                await asyncio.sleep(5)

    except KeyboardInterrupt:
        print("\n⏹ Stopping producer...")
    finally:
        await producer.stop()
        print("✅ Producer closed.")


if __name__ == '__main__':
    asyncio.run(main())