# TP3 · Analyse de visites en temps réel avec Kafka

**Youssef Falag** · Java 21 · Spring Boot 3.5.8 · Spring Cloud Stream 4.3.1 · Package `falag.youssef`

Le tableau de bord affiche combien de visites de plus de 100 ms ont été enregistrées sur les pages P1 et P2 pendant la fenêtre de cinq secondes en cours. Le navigateur reçoit un relevé par seconde et garde une minute d’historique.

![Tableau de bord en cours d’exécution avec les compteurs P1 et P2 et une minute de relevés](docs/screenshots/tableau-de-bord.png)

## Lancer la démonstration

Depuis la racine du dépôt, avec **Docker Desktop** démarré et **`JAVA_HOME` pointant vers un JDK 21**, exécuter ces commandes dans PowerShell. Le Maven Wrapper est inclus.

```powershell
docker compose up -d --wait
.\mvnw.cmd verify
java -jar target/page-analytics-1.0.0.jar
```

Ouvrir [le tableau de bord local](http://127.0.0.1:8085/). Le supplier alimente automatiquement les deux pages. Après la connexion, le graphique se remplit de droite à gauche au fil des relevés. Sous Linux ou macOS, utiliser `./mvnw verify` pour la compilation.

## Parcours d’un événement

```mermaid
flowchart LR
    R["GET /publish"] --> B["StreamBridge"]
    B --> T2["T2 · visites manuelles"] --> C["Consumer → journal"]
    B -. "topic=T3" .-> T3
    S["Supplier · 200 ms"] --> T3["T3 · visites à analyser"]
    T3 --> A["Kafka Streams · durée > 100 ms"]
    A --> W["Compteurs par page et par fenêtre de 5 s"]
    W --> T4["T4 · mises à jour des compteurs"]
    W --> M["count-store"]
    M --> E["GET /analytics · SSE"]
    E --> D["Tableau de bord"]
```

| Topic | Producteur | Consommateur | Contenu |
| --- | --- | --- | --- |
| `T1` | Console Kafka | Console Kafka | Texte du test de communication |
| `T2` | Contrôleur REST | `pageEventConsumer`, groupe `page-audit` | Une visite au format JSON |
| `T3` | `pageEventSupplier` ou contrôleur REST | `visitCounts` | Une visite au format JSON |
| `T4` | `visitCounts` | Console de vérification | Clé de page UTF-8 et compteur binaire de type `Long` |

## 1. Kafka et ZooKeeper en mode natif

Télécharger [la distribution binaire Apache Kafka 3.9.0](https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz) et extraire l’archive. Depuis la racine du dépôt, ouvrir trois terminaux PowerShell. Dans chacun, adapter le chemin des bibliothèques à l’emplacement de l’archive extraite.

```powershell
$libs = 'C:\outils\kafka_2.13-3.9.0\libs\*'
```

**Terminal 1 — ZooKeeper.** La configuration du dépôt écoute sur `127.0.0.1:22181`.

```powershell
java -cp $libs org.apache.zookeeper.server.quorum.QuorumPeerMain infra/native/zookeeper.properties
```

**Terminal 2 — Kafka.** Le broker natif écoute sur `127.0.0.1:19092`. Les deux processus écrivent leurs données sous `target/native/`.

```powershell
java -cp $libs kafka.Kafka infra/native/server.properties
```

**Terminal 3 — aller-retour sur T1.** Ces classes correspondent aux outils `kafka-topics`, `kafka-console-producer` et `kafka-console-consumer` de la distribution 3.9.0.

```powershell
java -cp $libs org.apache.kafka.tools.TopicCommand --bootstrap-server 127.0.0.1:19092 --create --if-not-exists --topic T1 --partitions 1 --replication-factor 1
@('visite P1 depuis Windows','visite P2 depuis Windows') | java -cp $libs kafka.tools.ConsoleProducer --bootstrap-server 127.0.0.1:19092 --topic T1
java -cp $libs org.apache.kafka.tools.consumer.ConsoleConsumer --bootstrap-server 127.0.0.1:19092 --topic T1 --from-beginning --max-messages 2
```

Avec un topic neuf, le consumer affiche les deux lignes envoyées, dans leur ordre de publication. Lors d’une nouvelle exécution, `--from-beginning` relit les premiers messages conservés. Pour utiliser ce broker avec l’application, définir `$env:KAFKA_BROKERS = '127.0.0.1:19092'` dans le terminal du JAR avant son lancement. Pour arrêter le mode natif, utiliser `Ctrl+C` dans le terminal du broker, puis dans celui de ZooKeeper.

## 2. Kafka et ZooKeeper avec Docker Compose

Le [fichier Compose](docker-compose.yml) crée deux services. L’application hôte joint Kafka sur `localhost:9092`. Les outils exécutés dans le conteneur utilisent `kafka-broker:29092`. ZooKeeper écoute sur le port `2181`. Les données de cette installation sont conservées dans des volumes Docker distincts du broker natif.

```powershell
docker compose up -d --wait
docker compose ps
docker compose exec -T kafka-broker kafka-topics --bootstrap-server kafka-broker:29092 --create --if-not-exists --topic T1 --partitions 1 --replication-factor 1
@('visite P1 depuis Docker','visite P2 depuis Docker') | docker compose exec -T kafka-broker kafka-console-producer --bootstrap-server kafka-broker:29092 --topic T1
docker compose exec -T kafka-broker kafka-console-consumer --bootstrap-server kafka-broker:29092 --topic T1 --from-beginning --max-messages 2
```

Les deux brokers ont chacun livré les deux messages envoyés sur leur propre topic `T1`. La capture rassemble les sorties des commandes exécutées sous Windows et dans les conteneurs. Pour la vérification native, les binaires Apache 3.9.0 ont été extraits de l’image officielle disponible localement, puis lancés directement dans deux JVM Windows.

![Sorties enregistrées des commandes de version, état Compose et lecture des deux topics T1](docs/screenshots/brokers.png)
