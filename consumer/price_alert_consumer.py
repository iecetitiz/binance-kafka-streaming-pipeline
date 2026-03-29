import asyncio
import json
from aiokafka import AIOKafkaConsumer
from datetime import datetime
from collections import defaultdict

from config import BOOTSTRAP_SERVERS, TOPIC, GROUP_ID, ALERT_THRESHOLD

baseline_prices = defaultdict(lambda: None)
alert_counts = defaultdict(int)


def check_alert(symbol, current_price):
    baseline = baseline_prices[symbol]

    if baseline is None:
        baseline_prices[symbol] = current_price
        print(f"📌 [{symbol}] Baseline price set: ${current_price:,.4f}", flush=True)
        return

    change = (current_price - baseline) / baseline

    if abs(change) >= ALERT_THRESHOLD:
        direction = "🚀 UP" if change > 0 else "🔻 DOWN"
        alert_counts[symbol] += 1

        print(f"""
╔══════════════════════════════════════════╗
║           🚨 PRICE ALERT 🚨             ║
╠══════════════════════════════════════════╣
║  Coin     : {symbol:<30} ║
║  Direction: {direction:<30} ║
║  Baseline : ${baseline:<29,.4f} ║
║  Current  : ${current_price:<29,.4f} ║
║  Change   : %{change * 100:<29.2f} ║
║  Time     : {datetime.now().strftime('%Y-%m-%d %H:%M:%S'):<30} ║
║  Alert #  : {alert_counts[symbol]:<30} ║
╚══════════════════════════════════════════╝
        """, flush=True)

        baseline_prices[symbol] = current_price


async def main():
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        key_deserializer=lambda k: k.decode('utf-8') if k else None,
        auto_offset_reset='earliest'
    )

    await consumer.start()
    print(f"👂 Consumer started → topic: {TOPIC}", flush=True)
    print(f"⚡ Alert threshold: %{ALERT_THRESHOLD * 100:.1f}", flush=True)
    print(f"🪙 Monitored coins: BTC, ETH, SOL, BNB\n", flush=True)

    try:
        async for message in consumer:
            #print(f"📩 Message received: {message.value['symbol']}", flush=True)
            record = message.value
            symbol = record['symbol']
            price = record['price']
            #print(f"🔍 Calling check_alert: {symbol} - {price}", flush=True)
            check_alert(symbol, price)

    except KeyboardInterrupt:
        print("\n⏹ Stopping consumer...")
    except Exception as e:
        print(f"❌ ERROR: {e}", flush=True)
    finally:
        await consumer.stop()
        print("✅ Consumer closed.")


if __name__ == '__main__':
    asyncio.run(main())