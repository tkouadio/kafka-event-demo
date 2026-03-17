```markdown
# Système de traitement de commandes orienté événements avec Apache Kafka

## 📌 Vue d’ensemble

Ce projet présente une **preuve de concept (PoC)** d’une **architecture orientée événements** utilisant **Apache Kafka** comme bus d’événements.

L’application simule un processus simplifié de traitement de commande dans un système de commerce électronique, où plusieurs services distribués communiquent de manière **asynchrone** via des topics Kafka.

Ce projet démontre :

- La publication et la consommation d’événements
- La communication asynchrone entre services
- Une architecture microservices découplée
- Un traitement complet de bout en bout
- Des résultats observables (logs, état du système)

---

## 🏗️ Architecture

### 📊 Architecture globale

```

Utilisateur → order-api → orders-topic → inventory-service
→ inventory-topic → payment-service
→ payments-topic → notification-service

````

### 🔧 Composants

| Service | Rôle |
|--------|------|
| order-api | Publie `order.created` |
| inventory-service | Consomme les commandes et publie `inventory.reserved` |
| payment-service | Consomme l’inventaire et publie `payment.completed` |
| notification-service | Envoie une confirmation |
| audit-service | Journalise tous les événements |
| Kafka | Bus d’événements |

---

## 🧩 Topics Kafka

| Topic | Description |
|------|------------|
| orders-topic | Événements de création de commande |
| inventory-topic | Événements de réservation de stock |
| payments-topic | Événements de paiement |

---

## 🔄 Flux d’événements

1. L’utilisateur crée une commande via une API REST
2. `order-api` publie `order.created`
3. `inventory-service` consomme et publie `inventory.reserved`
4. `payment-service` consomme et publie `payment.completed`
5. `notification-service` consomme et envoie une confirmation
6. `audit-service` enregistre tous les événements

---

## 🚀 Démarrage

### 📋 Prérequis

- Docker Desktop installé
- Docker Compose disponible

---

### ▶️ Lancer le projet

```bash
docker compose up --build
````

---

### ⚡ Déclencher un événement (stimulus)

```bash
curl -X POST http://localhost:3000/orders \
-H "Content-Type: application/json" \
-d '{"orderId":"CMD-1001","customer":"Thierry","product":"Laptop","quantity":1,"amount":1200}'
```

---

### 🔍 Vérifier l’état du système

```bash
curl http://localhost:3000/state
```

Exemple de sortie :

```json
{
  "orders": {
    "CMD-1001": {
      "status": "COMPLETED",
      "inventoryStatus": "RESERVED",
      "paymentStatus": "PAID",
      "notificationStatus": "SENT"
    }
  }
}
```

---

## 📊 Interface Kafka (visualisation)

Accéder à Kafka UI :

```
http://localhost:8080
```

Cette interface permet de :

* Visualiser les topics (`orders-topic`, `inventory-topic`, `payments-topic`)
* Inspecter les messages
* Observer les consommateurs
* Suivre le flux d’événements en temps réel

---

## 🧪 Résultats observables

Le système produit plusieurs résultats visibles :

* Logs dans les services
* `data/audit.log` → historique des événements
* `data/notifications.log` → notifications envoyées
* `data/state.json` → état du système

---

## 📁 Structure du projet

```
kafka-event-demo/
│
├── docker-compose.yml
├── README.md
│
├── order-api/
├── inventory-service/
├── payment-service/
├── notification-service/
├── audit-service/
│
└── data/
```

---

## 🧠 Concepts démontrés

* Architecture orientée événements
* Communication asynchrone
* Pattern Producteur / Consommateur
* Topics Kafka et groupes de consommateurs
* Découplage des services
* Chaînage d’événements

---

## 🎯 Couverture des exigences du projet

| Exigence              | Statut |
| --------------------- | ------ |
| ≥3 producteurs        | ✔      |
| ≥3 consommateurs      | ✔      |
| ≥3 topics             | ✔      |
| Stimulus manuel       | ✔      |
| Flux complet          | ✔      |
| Résultats observables | ✔      |
| Utilisation de Kafka  | ✔      |

---

## 📽️ Étapes de démonstration

1. Lancer le système avec Docker Compose
2. Ouvrir Kafka UI
3. Déclencher une commande via l’API
4. Observer les logs et les messages Kafka
5. Vérifier l’état final via `/state`

---

## 🏁 Conclusion

Ce projet démontre une architecture distribuée orientée événements basée sur Apache Kafka.

Il illustre comment des services indépendants peuvent collaborer de manière asynchrone via des événements, permettant de concevoir des systèmes évolutifs, flexibles et maintenables.

---