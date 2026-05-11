import json, time, uuid, random
from datetime import datetime
from kafka import KafkaProducer


def load_ids():
    with open('data/ids.json') as f:
        return json.load(f)


def make_event(client_ids, produit_ids):
    return {
        'commande_id': str(uuid.uuid4()),
        'client_id': random.choice(client_ids),
        'produit_id': random.choice(produit_ids),
        'quantite': random.randint(1, 5),
        'montant_total': round(random.uniform(50, 2000), 2),
        'statut': random.choice(['payee', 'en_attente']),
        'date_commande': datetime.now().strftime('%Y-%m-%d'),
    }


if __name__ == '__main__':
    ids = load_ids()
    clients = ids['client_ids']
    produits = ids['produit_ids']

    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print('[Producer] Envoi en cours... Ctrl+C pour arreter.')
    count = 0

    try:
        while True:
            event = make_event(clients, produits)
            producer.send('shopflow-commandes-live', event)

            count += 1
            print(f'#{count} | {event["commande_id"][:8]} | {event["montant_total"]} MAD')

            time.sleep(1)

    except KeyboardInterrupt:
        print(f'\n[Producer] Arret. {count} messages envoyes.')

    finally:
        producer.close()