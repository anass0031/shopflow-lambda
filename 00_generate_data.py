import csv, json, os, random, uuid
from datetime import datetime, timedelta
from faker import Faker

fake = Faker('fr_FR')
random.seed(42)

VILLES = ['Casablanca','Rabat','Marrakech','Fes','Tanger',
'Agadir','Meknes','Oujda','Kenitra','Tetouan']

CATEGORIES = ['Electronique','Vetements','Maison','Sport','Beaute','Alimentation']
SEGMENTS = ['VIP','Standard','Nouveau']
STATUTS = ['payee','en_attente','annulee','remboursee']

os.makedirs('data/bronze', exist_ok=True)
os.makedirs('data/silver', exist_ok=True)


def generate_clients(n=300):
    clients = []
    email_pool = [fake.email() for _ in range(270)]

    for i in range(n):
        email = email_pool[i] if i < 270 else random.choice(email_pool[:30])
        clients.append({
            'client_id': str(uuid.uuid4()),
            'nom': fake.name(),
            'email': email,
            'ville': random.choice(VILLES),
            'date_inscription': (datetime.now() - timedelta(
                days=random.randint(1,730)
            )).strftime('%Y-%m-%d'),
            'segment': random.choice(SEGMENTS),
        })

    write_csv('data/bronze/clients.csv', clients)
    print(f'[OK] {n} clients -> data/bronze/clients.csv')
    return clients


def generate_produits(n=80):
    produits = []

    for i in range(n):
        prix = round(random.uniform(20, 3000), 2)
        if i < 4:
            prix = -prix

        produits.append({
            'produit_id': str(uuid.uuid4()),
            'nom_produit': fake.word().capitalize() + ' ' + fake.word().capitalize(),
            'categorie': random.choice(CATEGORIES),
            'prix': prix,
            'stock': random.randint(0, 300),
        })

    write_csv('data/bronze/produits.csv', produits)
    print(f'{n} produits -> data/bronze/produits.csv')
    return produits


def generate_commandes(clients, produits, n=1000):
    commandes = []
    client_ids = [c['client_id'] for c in clients]
    produit_ids = [p['produit_id'] for p in produits]

    for _ in range(n):
        montant = round(random.uniform(50, 2000), 2)
        if random.random() < 0.05:
            montant = None

        commandes.append({
            'commande_id': str(uuid.uuid4()),
            'client_id': random.choice(client_ids),
            'produit_id': random.choice(produit_ids),
            'quantite': random.randint(1, 5),
            'montant_total': montant,
            'statut': random.choice(STATUTS),
            'date_commande': (datetime.now() - timedelta(
                days=random.randint(0,90)
            )).strftime('%Y-%m-%d'),
        })

    write_csv('data/bronze/commandes.csv', commandes)
    print(f'{n} commandes -> data/bronze/commandes.csv')
    return commandes


def write_csv(path, rows):
    with open(path, 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=rows[0].keys())
        w.writeheader()
        w.writerows(rows)


if __name__ == '__main__':
    clients = generate_clients(300)
    produits = generate_produits(80)
    commandes = generate_commandes(clients, produits, 1000)

    ids = {
        'client_ids': [c['client_id'] for c in clients],
        'produit_ids': [p['produit_id'] for p in produits]
    }

    with open('data/ids.json', 'w') as f:
        json.dump(ids, f)

    print('ids.json sauvegarde')