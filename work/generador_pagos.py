import json
import time
import random
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

# Como ahora estamos DENTRO de Kafka, usamos localhost
producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'payments'

print("Generando perfiles base de clientes y tarjetas...")
customer_pool = [str(uuid.uuid4()) for _ in range(50)]
card_pool = {cust: [fake.credit_card_number() for _ in range(random.randint(1, 3))] for cust in customer_pool}
merchant_pool = [str(uuid.uuid4()) for _ in range(20)]
device_pool = {cust: [fake.mac_address() for _ in range(random.randint(1, 2))] for cust in customer_pool}

countries = ["US", "ES", "FR", "UK", "DE", "IT", "MX", "AR", "BR", "JP"]
currencies = ["USD", "EUR", "GBP", "MXN", "ARS", "BRL", "JPY"]

def create_base_event(customer_id=None, card_id=None):
    cust_id = customer_id or random.choice(customer_pool)
    c_id = card_id or random.choice(card_pool[cust_id])
    
    return {
        "event_time": datetime.now(timezone.utc).isoformat(),
        "payment_id": str(uuid.uuid4()),
        "customer_id": cust_id,
        "card_id": c_id,
        "merchant_id": random.choice(merchant_pool),
        "device_id": random.choice(device_pool[cust_id]),
        "ip": fake.ipv4(),
        "country": random.choice(countries),
        "amount": round(random.uniform(5.0, 1500.0), 2),
        "currency": random.choice(currencies),
        "status": random.choices(["approved", "declined"], weights=[0.85, 0.15])[0],
        "mcc": str(random.randint(5000, 5999))
    }

print(f"Iniciando envío de eventos al topic '{TOPIC_NAME}'...")

try:
    while True:
        scenario = random.random()
        
        if scenario < 0.80:
            event = create_base_event()
            producer.send(TOPIC_NAME, event)
            print(f"✅ NORMAL: {event['amount']} {event['currency']} | Tarjeta {event['card_id'][-4:]} | País: {event['country']} -> {event['status']}")
            time.sleep(random.uniform(0.5, 1.5))
            
        elif scenario < 0.90:
            event = create_base_event()
            event['status'] = 'declined'
            producer.send(TOPIC_NAME, event)
            print(f"⚠️ REINTENTO 1/2: Declinado | Tarjeta {event['card_id'][-4:]}")
            time.sleep(random.uniform(1.0, 2.0))
            
            event['payment_id'] = str(uuid.uuid4())
            event['event_time'] = datetime.now(timezone.utc).isoformat()
            event['status'] = 'approved'
            producer.send(TOPIC_NAME, event)
            print(f"✅ REINTENTO 2/2: Aprobado  | Tarjeta {event['card_id'][-4:]}")
            time.sleep(random.uniform(0.5, 1.0))
            
        else:
            fraud_cust = random.choice(customer_pool)
            fraud_card = random.choice(card_pool[fraud_cust])
            print(f"\n🚨 [ALERTA] RÁFAGA SOSPECHOSA INICIADA - Tarjeta {fraud_card[-4:]}")
            
            for _ in range(random.randint(3, 6)):
                event = create_base_event(customer_id=fraud_cust, card_id=fraud_card)
                event['amount'] = round(random.uniform(1500.0, 5000.0), 2)
                event['country'] = random.choice(countries)
                producer.send(TOPIC_NAME, event)
                print(f"   💸 FRAUDE: {event['amount']} en {event['country']} -> {event['status']}")
                time.sleep(random.uniform(0.1, 0.3))
            print("-" * 50)

except KeyboardInterrupt:
    print("\nProductor detenido manualmente.")
finally:
    producer.flush()
    producer.close()