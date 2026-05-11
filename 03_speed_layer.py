import json
import mysql.connector
from datetime import datetime
from kafka import KafkaConsumer


def mysql_conn():
    return mysql.connector.connect(
        host='localhost',
        port=3306,
        user='etudiant',
        password='emsi2024',
        database='shopflow'
    )


def process(event, cur):
    cid = event.get('commande_id')
    clid = event.get('client_id')
    pid = event.get('produit_id')
    mnt = event.get('montant_total', 0) or 0
    stat = event.get('statut', '')
    date = event.get('date_commande', datetime.now().strftime('%Y-%m-%d'))
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    cur.execute('''
        INSERT INTO realtime_views_ca_jour
        (date_jour, nb_commandes, chiffre_affaires, updated_at)
        VALUES (%s, 1, %s, %s)
        ON DUPLICATE KEY UPDATE
        nb_commandes = nb_commandes + 1,
        chiffre_affaires = chiffre_affaires + %s,
        updated_at = %s
    ''', (date, mnt, now, mnt, now))

    cur.execute('''
        INSERT IGNORE INTO realtime_views_commandes_live
        (commande_id, client_id, produit_id, montant, statut, received_at)
        VALUES (%s, %s, %s, %s, %s, %s)
    ''', (cid, clid, pid, mnt, stat, now))

    cur.execute('''
        DELETE FROM realtime_views_commandes_live
        WHERE received_at < (
            SELECT received_at FROM (
                SELECT received_at
                FROM realtime_views_commandes_live
                ORDER BY received_at DESC
                LIMIT 1 OFFSET 499
            ) t
        )
    ''')


if __name__ == '__main__':
    consumer = KafkaConsumer(
        'shopflow-commandes-live',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    )

    conn = mysql_conn()
    cur = conn.cursor()
    total = 0

    print('[Speed] En attente de messages Kafka... Ctrl+C pour arreter.')

    try:
        for msg in consumer:
            process(msg.value, cur)
            conn.commit()

            total += 1
            mnt = msg.value.get('montant_total', 0)
            print(f'#{total} | offset={msg.offset} | {mnt} MAD')

    except KeyboardInterrupt:
        print(f'\n[Speed] Arret. {total} messages traites.')

    finally:
        cur.close()
        conn.close()
        consumer.close()