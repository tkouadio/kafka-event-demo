# Instructions de démarrage — kafka-event-demo

## 1. Prérequis

| Logiciel | Version minimale | Vérification |
|---|---|---|
| Docker | 20.x | `docker --version` |
| Docker Compose | v2 (intégré à Docker) | `docker compose version` |
| curl | toute version récente | `curl --version` |
| Node.js (optionnel) | 18.x | `node --version` |

> Node.js n'est **pas** requis pour faire tourner le système — tout s'exécute dans des conteneurs Docker. Il est utile uniquement si vous souhaitez modifier le code localement.

---

## 2. Étapes de lancement

### 2.1 Cloner le dépôt

```bash
git clone <url-du-depot>
cd kafka-event-demo
```

### 2.2 Créer le dossier de données partagé

```bash
mkdir -p data
```

> Ce dossier est monté en volume dans tous les conteneurs. Il contiendra `state.json`, `audit.log` et `notifications.log`.

### 2.3 Démarrer l'ensemble du système

```bash
docker compose up --build
```

Cette commande :
1. Construit les images de chaque microservice
2. Démarre Zookeeper, puis Kafka (avec un healthcheck)
3. Démarre les 5 microservices une fois Kafka prêt
4. Démarre Kafka UI sur le port 8080

> **Première exécution** : le téléchargement des images Confluent peut prendre quelques minutes.

### 2.4 Vérifier que tout est opérationnel

Attendez que les logs affichent les messages de connexion de chaque service, par exemple :

```
inventory-service  | [Consumer] Connected to Kafka
payment-service    | [Consumer] Connected to Kafka
notification-service | [Consumer] Connected to Kafka
audit-service      | [Consumer] Connected to Kafka
order-api          | Server listening on port 3000
```

Vous pouvez aussi vérifier les conteneurs en cours :

```bash
docker compose ps
```

---

## 3. Déclenchement du stimulus

Envoyez une commande de création de commande via l'API HTTP exposée par `order-api` :

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{
    "orderId": "CMD-1001",
    "customer": "Thierry",
    "product": "Laptop",
    "quantity": 1,
    "amount": 1200
  }'
```

Réponse attendue :

```json
{ "status": "accepted", "orderId": "CMD-1001" }
```

> Vous pouvez relancer la commande avec des `orderId` différents (`CMD-1002`, `CMD-1003`, etc.) pour observer plusieurs cycles.

---

## 4. Observation des résultats

### 4.1 État courant des commandes

```bash
curl http://localhost:3000/state
```

Retourne le contenu de `data/state.json` — un objet JSON indexé par `orderId` avec le statut final (`COMPLETED`) et les horodatages de chaque étape.

### 4.2 Journal d'audit (toutes les étapes)

```bash
cat data/audit.log
```

Chaque ligne est un événement JSON enregistré par `audit-service`. Flux complet : `order.created` → `inventory.reserved` → `payment.completed`.

### 4.3 Journal des notifications

```bash
cat data/notifications.log
```

Chaque ligne correspond à une notification envoyée par `notification-service` à la fin d'un cycle de commande.

### 4.4 Kafka UI (interface graphique)

Ouvrez dans un navigateur :

```
http://localhost:8080
```

Depuis cette interface vous pouvez :
- Lister les topics (`orders-topic`, `inventory-topic`, `payments-topic`)
- Inspecter les messages publiés dans chaque topic
- Voir les consumer groups et leurs offsets

### 4.5 Logs en temps réel (terminal)

Pour suivre un service spécifique en direct :

```bash
docker compose logs -f order-api
docker compose logs -f audit-service
```

---

## 5. Flux d'événements

### 5.1 Vue d'ensemble

Le système implémente une **chaîne linéaire d'événements** avec un **auditeur parallèle** :

```
Client HTTP
    │
    ▼
┌─────────────┐   publie   ┌──────────────┐
│  order-api  │──────────▶│ orders-topic │
└─────────────┘            └──────────────┘
                                   │ consomme
                                   ▼
                        ┌────────────────────┐
                        │ inventory-service  │
                        └────────────────────┘
                                   │ publie
                                   ▼
                           ┌─────────────────┐
                           │ inventory-topic │
                           └─────────────────┘
                                   │ consomme
                                   ▼
                         ┌──────────────────┐
                         │ payment-service  │
                         └──────────────────┘
                                   │ publie
                                   ▼
                           ┌──────────────────┐
                           │ payments-topic   │
                           └──────────────────┘
                                   │ consomme
                                   ▼
                      ┌────────────────────────┐
                      │ notification-service   │──▶ notifications.log
                      └────────────────────────┘    state: COMPLETED

┌───────────────────────────────────────────────────────────────┐
│  audit-service  (consomme les 3 topics en parallèle)          │──▶ audit.log
└───────────────────────────────────────────────────────────────┘
```

### 5.2 Détail étape par étape

| # | Acteur | Action | Topic produit | Événement émis | Statut commande |
|---|---|---|---|---|---|
| 1 | **Client** → `order-api` | `POST /orders` | — | — | — |
| 2 | `order-api` | Crée et publie l'événement | `orders-topic` | `order.created` | `CREATED` |
| 3 | `inventory-service` | Consomme `order.created`, réserve le stock | `inventory-topic` | `inventory.reserved` | `INVENTORY_RESERVED` |
| 4 | `payment-service` | Consomme `inventory.reserved`, débite le paiement | `payments-topic` | `payment.completed` | `PAID` |
| 5 | `notification-service` | Consomme `payment.completed`, écrit la confirmation | — | `notification.sent` | `COMPLETED` |
| 6 | `audit-service` | Consomme les **3 topics** en parallèle, trace tout | — | — | — |

### 5.3 Format d'un événement

Chaque message Kafka est un objet JSON avec les champs suivants :

```json
{
  "eventId":    "abe5cd9e-c9c0-4ece-ad39-5a165e170a5f",
  "eventType":  "order.created",
  "source":     "order-api",
  "timestamp":  "2026-03-23T15:08:04.049Z",
  "orderId":    "CMD-1001",
  "customer":   "Thierry",
  "product":    "Laptop",
  "quantity":   1,
  "amount":     1200,
  "currency":   "CAD"
}
```

> Les champs `eventId`, `eventType`, `source` et `timestamp` sont ajoutés automatiquement par la fonction `createEvent()` (`shared/events.js`). Les autres champs proviennent du payload métier.

### 5.4 Topics et consumer groups

| Topic | Producteur | Consommateurs (group ID) |
|---|---|---|
| `orders-topic` | `order-api` | `inventory-group`, `audit-group` |
| `inventory-topic` | `inventory-service` | `payment-group`, `audit-group` |
| `payments-topic` | `payment-service` | `notification-group`, `audit-group` |

> Chaque consumer group maintient son propre offset — `audit-group` reçoit donc une copie indépendante de chaque message sans perturber la chaîne principale.

### 5.5 Évolution du statut de commande

```
CREATED → INVENTORY_RESERVED → PAID → COMPLETED
```

L'état courant est visible à tout moment via :

```bash
curl http://localhost:3000/state
```

---

## 6. Rôles des composants

### 6.1 Infrastructure

| Composant | Image Docker | Port exposé | Rôle |
|---|---|---|---|
| **Zookeeper** | `confluentinc/cp-zookeeper:7.6.1` | 2181 | Coordonne le broker Kafka (élection, métadonnées) |
| **Kafka** | `confluentinc/cp-kafka:7.6.1` | 9092 (ext.) / 29092 (int.) | Bus de messages central — reçoit, stocke et distribue les événements |
| **Kafka UI** | `provectuslabs/kafka-ui` | 8080 | Interface graphique de supervision (topics, messages, offsets) |

### 6.2 Microservices

| Service | Rôle métier | Consomme | Produit | Effet de bord |
|---|---|---|---|---|
| **order-api** | Point d'entrée HTTP — reçoit les commandes clients | — | `orders-topic` (`order.created`) | Écrit le statut `CREATED` dans `state.json` |
| **inventory-service** | Vérifie et réserve le stock | `orders-topic` | `inventory-topic` (`inventory.reserved`) | Met à jour le statut `INVENTORY_RESERVED` dans `state.json` |
| **payment-service** | Traite le paiement | `inventory-topic` | `payments-topic` (`payment.completed`) | Met à jour le statut `PAID` dans `state.json` |
| **notification-service** | Envoie la confirmation de commande | `payments-topic` | — | Écrit dans `notifications.log`, statut `COMPLETED` |
| **audit-service** | Trace l'ensemble du flux pour conformité | `orders-topic` + `inventory-topic` + `payments-topic` | — | Écrit chaque événement dans `audit.log` |

### 6.3 Données partagées (volume Docker `./data`)

| Fichier | Écrit par | Lu par | Contenu |
|---|---|---|---|
| `state.json` | Tous les services | `order-api` (`GET /state`) | État courant de chaque commande, indexé par `orderId` |
| `audit.log` | `audit-service` | Opérateur / logs | Une ligne par événement reçu sur les 3 topics |
| `notifications.log` | `notification-service` | Opérateur / logs | Une ligne par confirmation de commande envoyée |

---

## 7. Topics et Consumer Groups

### 7.1 Topics Kafka

| Topic | Rôle | Partitions | Rétention |
|---|---|---|---|
| `orders-topic` | Transporte les nouvelles commandes dès leur réception par l'API | 1 | défaut Kafka (7 jours) |
| `inventory-topic` | Transporte les confirmations de réservation de stock | 1 | défaut Kafka (7 jours) |
| `payments-topic` | Transporte les confirmations de paiement | 1 | défaut Kafka (7 jours) |

> Les topics sont **auto-créés** au démarrage par `order-api` via l'Admin API de KafkaJS (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: true`).

### 7.2 Consumer Groups

Un consumer group permet à plusieurs instances d'un même service de se répartir les partitions. Ici chaque service a son propre group ID, ce qui garantit que **chaque groupe reçoit une copie complète** de tous les messages du topic auquel il souscrit.

| Group ID | Service associé | Topics souscrits | Comportement |
|---|---|---|---|
| `inventory-group` | `inventory-service` | `orders-topic` | Traite chaque `order.created` exactement une fois |
| `payment-group` | `payment-service` | `inventory-topic` | Traite chaque `inventory.reserved` exactement une fois |
| `notification-group` | `notification-service` | `payments-topic` | Traite chaque `payment.completed` exactement une fois |
| `audit-group` | `audit-service` | `orders-topic`, `inventory-topic`, `payments-topic` | Reçoit une copie indépendante de **tous** les événements sans perturber la chaîne principale |

### 7.3 Isolation des offsets

```
orders-topic
  ├── offset consommé par inventory-group  →  position indépendante
  └── offset consommé par audit-group      →  position indépendante

inventory-topic
  ├── offset consommé par payment-group    →  position indépendante
  └── offset consommé par audit-group      →  position indépendante

payments-topic
  ├── offset consommé par notification-group → position indépendante
  └── offset consommé par audit-group        → position indépendante
```

> Kafka ne supprime pas un message lorsqu'un groupe l'a lu — il conserve sa propre position (offset). Cela permet à `audit-service` de lire tous les événements sans bloquer ni retarder les services métier.

---

## 8. Producteurs et Consommateurs

### 8.1 Vue par service

| Service | Rôle Kafka | Topic(s) produits | Topic(s) consommés | Group ID |
|---|---|---|---|---|
| `order-api` | Producteur seul | `orders-topic` | — | — |
| `inventory-service` | Producteur + Consommateur | `inventory-topic` | `orders-topic` | `inventory-group` |
| `payment-service` | Producteur + Consommateur | `payments-topic` | `inventory-topic` | `payment-group` |
| `notification-service` | Consommateur seul | — | `payments-topic` | `notification-group` |
| `audit-service` | Consommateur seul | — | `orders-topic`, `inventory-topic`, `payments-topic` | `audit-group` |

### 8.2 Vue par topic

| Topic | Producteur | Consommateurs |
|---|---|---|
| `orders-topic` | `order-api` | `inventory-service` (group: `inventory-group`), `audit-service` (group: `audit-group`) |
| `inventory-topic` | `inventory-service` | `payment-service` (group: `payment-group`), `audit-service` (group: `audit-group`) |
| `payments-topic` | `payment-service` | `notification-service` (group: `notification-group`), `audit-service` (group: `audit-group`) |

### 8.3 Clé de partition utilisée

Tous les messages sont publiés avec `key = orderId` :

```js
producer.send({ topic, messages: [{ key: orderId, value: JSON.stringify(event) }] })
```

> Kafka garantit que tous les messages d'un même `orderId` arrivent dans le même ordre au consommateur, ce qui assure la cohérence séquentielle du cycle de vie d'une commande.

---

## 9. Stimulus et Effets

### 9.1 Le stimulus — `POST /orders`

Le seul point d'entrée externe du système est un appel HTTP sur `order-api` :

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{
    "orderId":  "CMD-1001",
    "customer": "Thierry",
    "product":  "Laptop",
    "quantity": 1,
    "amount":   1200
  }'
```

**Champs requis :** `orderId`, `customer`, `product`, `quantity`
**Champ optionnel :** `amount` (défaut : `quantity × 100`, en CAD)

Réponse immédiate (HTTP 202) :

```json
{
  "ok": true,
  "message": "Commande publiée",
  "event": {
    "eventId": "abe5cd9e-...",
    "eventType": "order.created",
    "source": "order-api",
    "timestamp": "2026-03-25T10:00:00.000Z",
    "orderId": "CMD-1001",
    "customer": "Thierry",
    "product": "Laptop",
    "quantity": 1,
    "amount": 1200,
    "currency": "CAD"
  }
}
```

> La réponse est renvoyée **avant** que la chaîne soit complète. Le traitement se poursuit de façon asynchrone dans Kafka.

---

### 9.2 Effets en cascade

| Étape | Service déclenché | Ce qu'il fait | Effet observable |
|---|---|---|---|
| **1** | `order-api` | Valide le payload, crée l'événement `order.created`, publie sur `orders-topic` | `state.json` → `status: CREATED` ; log : `order.created publié pour CMD-1001` |
| **2** | `inventory-service` | Consomme `order.created`, crée `inventory.reserved` avec `inventoryStatus: RESERVED`, publie sur `inventory-topic` | `state.json` → `status: INVENTORY_RESERVED` ; log : `inventory.reserved publié pour CMD-1001` |
| **3** | `payment-service` | Consomme `inventory.reserved`, crée `payment.completed` avec `paymentStatus: PAID`, publie sur `payments-topic` | `state.json` → `status: PAID` ; log : `payment.completed publié pour CMD-1001` |
| **4** | `notification-service` | Consomme `payment.completed`, écrit une ligne dans `notifications.log`, marque la commande terminée | `state.json` → `status: COMPLETED, notificationStatus: SENT` ; `notifications.log` mis à jour |
| **5** | `audit-service` | Consomme chaque événement sur les 3 topics dès qu'il est publié | `audit.log` : 3 lignes ajoutées (une par topic) |

---

### 9.3 Effets dans les fichiers

**`data/state.json`** après un cycle complet :

```json
{
  "CMD-1001": {
    "orderId": "CMD-1001",
    "customer": "Thierry",
    "product": "Laptop",
    "quantity": 1,
    "amount": 1200,
    "currency": "CAD",
    "inventoryStatus": "RESERVED",
    "paymentStatus": "PAID",
    "notificationStatus": "SENT",
    "status": "COMPLETED",
    "lastEvent": "notification.sent"
  }
}
```

**`data/audit.log`** — 3 lignes ajoutées :

```
[audit-service] 2026-03-25T10:00:00.123Z | topic=orders-topic    | type=order.created       | orderId=CMD-1001
[audit-service] 2026-03-25T10:00:00.456Z | topic=inventory-topic | type=inventory.reserved  | orderId=CMD-1001
[audit-service] 2026-03-25T10:00:00.789Z | topic=payments-topic  | type=payment.completed   | orderId=CMD-1001
```

**`data/notifications.log`** — 1 ligne ajoutée :

```
[notification-service] 2026-03-25T10:00:00.900Z - Confirmation envoyée pour CMD-1001 (1200 CAD)
```

---

### 9.4 Vérification rapide après le stimulus

```bash
# Statut final de la commande
curl http://localhost:3000/state

# Journal complet des événements
cat data/audit.log

# Confirmation de notification
cat data/notifications.log
```

---

## 10. Arrêt du système

```bash
docker compose down
```

Pour supprimer également les volumes (repart à zéro) :

```bash
docker compose down -v
rm -f data/state.json data/audit.log data/notifications.log
```
