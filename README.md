# TP3 — Coordination et cohérence dans les systèmes distribués

- **Binôme :** Meryem Acharqy — Boutayna Ouhammou
- **Langage :** Java (threads, JDBC)
- **Base de données (Partie C) :** MySQL avec le driver `mysql-connector-j`

## Structure du dépôt

```
src/
├── LamportExclusion.java          Partie A
├── LamportDistributedMutex.java   Partie B
├── distributed/                   Partie C
│   ├── ReplicaServer.java
│   ├── DatabaseClient.java
│   ├── UpdatePropagator.java
│   └── MainSimulation.java
└── partieD/                       Partie D
    ├── RessourcePartagee.java
    ├── GestionVerrou.java
    ├── Transaction.java
    ├── Simulation2PL.java
    ├── Message.java
    ├── NoeudConsensus.java
    └── SimulationConsensus.java
```

## Partie A — Exclusion mutuelle avec l'horloge de Lamport

Trois processus (threads) veulent accéder à une section critique (SC). Chaque processus possède une horloge logique de Lamport et échange des messages `REQUEST`, `REPLY` et `RELEASE`.

- **Code du support :** les processus pouvaient entrer en SC en même temps.
- **Correction :** la file des demandes est triée par horloge, puis par identifiant de processus. Un processus n'entre en SC que lorsqu'il a reçu toutes les réponses et que sa demande est en tête de la file. Les processus accèdent ainsi à la SC un par un, dans l'ordre des horloges logiques.

## Partie B — Exclusion mutuelle distribuée et simulation réseau

Version avancée avec un canal réseau simulé (délais aléatoires), la panne d'un processus, le comptage des messages et l'affichage de la file des demandes.

- **Correction du code du support :** file des requêtes triée par (horloge, identifiant), canal FIFO par lien entre deux processus, prise en compte des processus en panne.
- **Question 1 :** perte de messages (`PROBA_PERTE`).
- **Question 2 :** probabilité de panne (`PROBA_PANNE`).
- **Question 3 :** temps moyen d'attente avant l'entrée en SC.
- **Question 4 :** nombre de processus variable (`NB_PROCESSUS`), pour mesurer le nombre de messages échangés (théorie : 3(N − 1) messages par entrée en SC).

## Partie C — Cohérence dans un système distribué

Deux serveurs A et B, chacun avec sa base MySQL (`replica_A`, `replica_B`) contenant la table `user_profile(id, name, email, version)`. Java simule la réplication, la latence et les pannes.

**Exécution :** créer les bases et la table de l'énoncé, définir la variable d'environnement `MYSQL_PASSWORD` dans la configuration d'exécution, puis décommenter dans `MainSimulation.main` l'étape à lancer.

- **3.1 Incohérence des répliques :** `updateUserOnA()` puis `readFromB()`. B renvoie encore l'ancienne valeur.
- **3.2 Propagation :** `UpdatePropagator` copie la ligne de A vers B toutes les 5 secondes. Avant la propagation, B renvoie une donnée obsolète ; après, la nouvelle valeur.
- **3.3 Ordonnancement :** A et B font deux mises à jour simultanées, reçues dans un ordre inversé, et les répliques divergent. Correction avec l'horloge de Lamport (`incrementClock()`, `receiveEvent()`) : on applique d'abord l'événement le plus ancien, et les deux répliques deviennent identiques.
- **3.4 Latence réseau :** latence aléatoire de 0 à 3 secondes dans la propagation. Après plusieurs mises à jour rapides sur A, les lectures sur B sont incohérentes.
- **3.5 Pannes et partitions :** arrêt de la propagation, mises à jour sur A et sur B, puis relance. Les deux répliques divergent pendant la partition ; à la reconnexion, les écritures faites sur B sont écrasées : c'est un conflit.
- **3.6 Conflits d'écriture :** deux threads exécutent `updateEmail` en même temps, et l'email final est non déterministe. On applique ensuite un verrou SQL (`SELECT ... FOR UPDATE`) puis un verrou Java (`synchronized(lock)`).
- **3.7 Cohérence éventuelle :** mise à jour sur A, lecture immédiate sur B (ancienne valeur), attente, puis nouvelle lecture. Le délai de convergence est mesuré ; il reste compris entre 0 et 5 secondes.

**Adaptations nécessaires :**
- `propagator.stop()` lève une exception depuis Java 20. La propagation est donc arrêtée avec la méthode `arreter()`, qui utilise un drapeau et `interrupt()`.
- Le mot de passe MySQL est lu dans la variable d'environnement `MYSQL_PASSWORD`, pour ne pas le publier.

## Partie D — Cohérence et consensus

- **2PL (Two-Phase Locking) :** `RessourcePartagee`, `GestionVerrou`, `Transaction` et `Simulation2PL`. Les deux transactions T1 et T2 s'exécutent l'une après l'autre grâce au verrou, sans interférence.
- **Consensus :** `Message`, `NoeudConsensus` et `SimulationConsensus`. Le leader (nœud 0) propose une valeur, les autres nœuds votent aléatoirement, et le consensus est atteint si la majorité accepte.

**Adaptation nécessaire :** `id` et `autres` ne sont plus `private` dans `NoeudConsensus`, car `SimulationConsensus` y accède directement ; sans cela, le code de l'énoncé ne compile pas.