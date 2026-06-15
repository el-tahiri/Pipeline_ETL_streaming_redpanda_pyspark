from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

# Configuration Redpanda
producer = KafkaProducer(
    bootstrap_servers="localhost:19092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Préfixes des villes
VILLES = {
    "Paris": "PA",
    "Marseille": "MA",
    "Lyon": "LY",
    "Toulouse": "TO",
    "Bordeaux": "BO"
}

# Demandes et types associés
DEMANDES = [
    ("Impossible de se connecter à mon compte", "Technique"),
    ("Mot de passe oublié", "Technique"),
    ("Erreur lors du paiement", "Facturation"),
    ("Problème de livraison", "Livraison"),
    ("Demande d'information sur un produit", "Information"),
    ("Application très lente", "Technique"),
    ("Facture incorrecte", "Facturation"),
    ("Compte bloqué", "Compte"),
    ("Demande de remboursement", "Facturation"),
    ("Problème de synchronisation des données", "Technique")
]

# Équipes de support
EQUIPES = {
    "Technique": "Support Technique",
    "Facturation": "Service Facturation",
    "Livraison": "Service Logistique",
    "Information": "Service Client",
    "Compte": "Gestion des Comptes"
}

CANAUX = [
    "Chat",
    "Email",
    "Téléphone",
    "Application"
]

compteur = 0


def generer_priorite(type_demande):
    """
    Génère une priorité cohérente avec le type de demande.
    """
    if type_demande == "Technique":
        return random.choice(["Moyenne", "Haute", "Critique"])

    if type_demande == "Facturation":
        return random.choice(["Moyenne", "Haute"])

    if type_demande == "Livraison":
        return random.choice(["Basse", "Moyenne", "Haute"])

    return random.choice(["Basse", "Moyenne"])


def generer_ticket():
    global compteur

    compteur += 1

    ville = random.choice(list(VILLES.keys()))
    prefixe = VILLES[ville]

    demande, type_demande = random.choice(DEMANDES)

    ticket = {
        "id_ticket": f"{prefixe}{compteur:06d}",
        "id_client": random.randint(1000, 9999),
        "ville": ville,
        "date_creation": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "demande": demande,
        "type_demande": type_demande,
        "priorite": generer_priorite(type_demande),
        "statut": "Ouvert",
        "canal": random.choice(CANAUX),
        "equipe_support": EQUIPES[type_demande]
    }

    return ticket


print("Production de tickets dans le topic 'client_tickets'...")

while True:
    ticket = generer_ticket()

    producer.send("client_tickets", ticket)
    producer.flush()

    print(ticket)

    time.sleep(2)