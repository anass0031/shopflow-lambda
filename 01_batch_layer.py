import os, io
import pandas as pd
import boto3
import mysql.connector
from datetime import datetime

# MinIO - compatible avec l'API S3 d'Amazon
def minio_client():
    return boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin'
    )


def mysql_conn():
    return mysql.connector.connect(
        host='mysql_shopflow',
        port=3306,
        user='etudiant',
        password='emsi2024',
        database='shopflow'
    )


def upload_csv(client, bucket, key, df):
    buf = io.StringIO()
    df.to_csv(buf, index=False)

    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=buf.getvalue().encode()
    )

    print(f' -> MinIO : {bucket}/{key} ({len(df)} lignes)')

def init_mysql():
    conn = mysql_conn()
    cursor = conn.cursor()

    tables = [
        '''CREATE TABLE IF NOT EXISTS batch_views_ventes_ville (
            ville VARCHAR(100) PRIMARY KEY,
            nb_commandes INT,
            chiffre_affaires DECIMAL(12,2),
            panier_moyen DECIMAL(10,2),
            updated_at DATETIME
        )''',

        '''CREATE TABLE IF NOT EXISTS batch_views_top_produits (
            produit_id VARCHAR(36) PRIMARY KEY,
            nom_produit VARCHAR(200),
            categorie VARCHAR(100),
            total_vendu INT,
            revenu_total DECIMAL(12,2),
            updated_at DATETIME
        )''',

        '''CREATE TABLE IF NOT EXISTS batch_views_clients (
            client_id VARCHAR(36) PRIMARY KEY,
            nom VARCHAR(200),
            ville VARCHAR(100),
            segment VARCHAR(50),
            nb_commandes INT,
            total_depense DECIMAL(12,2),
            updated_at DATETIME
        )''',

        '''CREATE TABLE IF NOT EXISTS realtime_views_ca_jour (
            date_jour DATE PRIMARY KEY,
            nb_commandes INT DEFAULT 0,
            chiffre_affaires DECIMAL(12,2) DEFAULT 0,
            updated_at DATETIME
        )''',

        '''CREATE TABLE IF NOT EXISTS realtime_views_commandes_live (
            commande_id VARCHAR(36) PRIMARY KEY,
            client_id VARCHAR(36),
            produit_id VARCHAR(36),
            montant DECIMAL(10,2),
            statut VARCHAR(50),
            received_at DATETIME
        )'''
    ]

    for sql in tables:
        cursor.execute(sql)

    conn.commit()
    cursor.close()
    conn.close()

def bronze_to_silver(s3):
    # -- clients --
    df = pd.read_csv('data/bronze/clients.csv')
    upload_csv(s3, 'bronze', 'clients.csv', df)

    df['email'] = df['email'].str.lower().str.strip()
    df['ville'] = df['ville'].str.title()
    df = df[df['email'].str.match(r'^[\w\.-]+@[\w\.-]+\.\w{2,}$', na=False)]
    df = df.drop_duplicates(subset=['email'], keep='first')

    df.to_csv('data/silver/clients.csv', index=False)
    upload_csv(s3, 'silver', 'clients.csv', df)

    clients = df
    print(f'[Silver] clients : {len(clients)} lignes')

    # -- produits --
    df = pd.read_csv('data/bronze/produits.csv')
    upload_csv(s3, 'bronze', 'produits.csv', df)

    df = df[df['prix'] > 0]
    df['prix'] = df['prix'].round(2)

    df.to_csv('data/silver/produits.csv', index=False)
    upload_csv(s3, 'silver', 'produits.csv', df)

    produits = df
    print(f'[Silver] produits : {len(produits)} lignes')

    # -- commandes --
    df = pd.read_csv('data/bronze/commandes.csv')
    upload_csv(s3, 'bronze', 'commandes.csv', df)

    df = df[df['quantite'] > 0]
    df = df.merge(produits[['produit_id', 'prix']], on='produit_id', how='left')

    mask = df['montant_total'].isna()
    df.loc[mask, 'montant_total'] = df.loc[mask, 'prix'] * df.loc[mask, 'quantite']

    df.drop(columns=['prix'], inplace=True)
    df['montant_total'] = df['montant_total'].round(2)

    df = df[df['statut'] == 'payee']

    df.to_csv('data/silver/commandes.csv', index=False)
    upload_csv(s3, 'silver', 'commandes.csv', df)

    commandes = df
    print(f'[Silver] commandes : {len(commandes)} lignes')

    return clients, produits, commandes

def truncate_insert(cursor, table, cols, rows):
    cursor.execute(f'TRUNCATE TABLE {table}')
    placeholders = ', '.join(['%s'] * len(cols))
    col_names = ', '.join(cols)
    sql = f'INSERT INTO {table} ({col_names}) VALUES ({placeholders})'
    cursor.executemany(sql, rows)


def silver_to_gold(clients, produits, commandes):
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    conn = mysql_conn()
    cur = conn.cursor()

    # ventes par ville
    df = commandes.merge(
        clients[['client_id', 'ville']],
        on='client_id',
        how='inner'
    )

    g = df.groupby('ville').agg(
        nb_commandes=('commande_id', 'count'),
        chiffre_affaires=('montant_total', 'sum'),
        panier_moyen=('montant_total', 'mean')
    ).reset_index()

    g[['chiffre_affaires', 'panier_moyen']] = g[
        ['chiffre_affaires', 'panier_moyen']
    ].round(2)

    rows = [
        (r.ville, r.nb_commandes, r.chiffre_affaires, r.panier_moyen, now)
        for _, r in g.iterrows()
    ]

    truncate_insert(
        cur,
        'batch_views_ventes_ville',
        ['ville', 'nb_commandes', 'chiffre_affaires', 'panier_moyen', 'updated_at'],
        rows
    )

    print(f'[Gold] ventes_ville : {len(g)} lignes -> MySQL')

    # top produits
    df = commandes.merge(
        produits[['produit_id', 'nom_produit', 'categorie']],
        on='produit_id',
        how='inner'
    )

    g = df.groupby(['produit_id', 'nom_produit', 'categorie']).agg(
        total_vendu=('quantite', 'sum'),
        revenu_total=('montant_total', 'sum')
    ).reset_index()

    g['revenu_total'] = g['revenu_total'].round(2)
    g = g.sort_values('revenu_total', ascending=False).head(10)

    rows = [
        (r.produit_id, r.nom_produit, r.categorie,
         int(r.total_vendu), r.revenu_total, now)
        for _, r in g.iterrows()
    ]

    truncate_insert(
        cur,
        'batch_views_top_produits',
        ['produit_id', 'nom_produit', 'categorie', 'total_vendu', 'revenu_total', 'updated_at'],
        rows
    )

    print(f'[Gold] top_produits : {len(g)} lignes -> MySQL')

    # clients
    df = commandes.groupby('client_id').agg(
        nb_commandes=('commande_id', 'count'),
        total_depense=('montant_total', 'sum')
    ).reset_index()

    df['total_depense'] = df['total_depense'].round(2)

    df = df.merge(
        clients[['client_id', 'nom', 'ville', 'segment']],
        on='client_id',
        how='inner'
    )

    rows = [
        (r.client_id, r.nom, r.ville, r.segment,
         int(r.nb_commandes), r.total_depense, now)
        for _, r in df.iterrows()
    ]

    truncate_insert(
        cur,
        'batch_views_clients',
        ['client_id', 'nom', 'ville', 'segment', 'nb_commandes', 'total_depense', 'updated_at'],
        rows
    )

    print(f'[Gold] clients : {len(df)} lignes -> MySQL')

    conn.commit()
    cur.close()
    conn.close()

if __name__ == '__main__':
    print(f'[Batch] Debut : {datetime.now()}')

    s3 = minio_client()
    init_mysql()

    clients, produits, commandes = bronze_to_silver(s3)
    silver_to_gold(clients, produits, commandes)

    print(f'[Batch] Fin : {datetime.now()}')