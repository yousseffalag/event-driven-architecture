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

## 3. Publier et consommer une visite avec Spring Cloud Stream

Les quatre rôles du TP sont des composants distincts dans la même application Spring Boot. [PageEvent](src/main/java/falag/youssef/events/PageEvent.java) contient le nom de la page, l’utilisateur, l’instant UTC de la visite et sa durée en millisecondes.

Depuis un autre terminal, publier une visite sur `T2`, puis retrouver les mêmes champs dans le journal de l’application.

```powershell
curl.exe -s "http://127.0.0.1:8085/publish?name=P2&topic=T2"
```

Lors de la vérification, le contrôleur a renvoyé une visite de **121 ms** de l’utilisateur **U1** sur **P2**. Le consumer a journalisé la même durée et le même horodatage. Le contrôleur accepte les pages `P1` et `P2`, avec `P1` par défaut. Il publie sur `T2` par défaut. Choisir `topic=T3` pour soumettre une visite manuelle au traitement analytique.

Le [supplier](src/main/java/falag/youssef/messaging/VisitSupplier.java) produit en parallèle une visite aléatoire toutes les 200 ms sur `T3`. Pour observer deux événements JSON, puis quatre mises à jour des compteurs, exécuter les commandes suivantes avec le broker Docker.

```powershell
docker compose exec -T kafka-broker kafka-console-consumer --bootstrap-server kafka-broker:29092 --topic T3 --from-beginning --max-messages 2
docker compose exec -T kafka-broker kafka-console-consumer --bootstrap-server kafka-broker:29092 --topic T4 --from-beginning --max-messages 4 --property print.key=true --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

![Sorties enregistrées du contrôleur REST, du consumer T2, des topics T3 et T4 et du flux SSE](docs/screenshots/pipeline.png)

## 4. Lire les compteurs en temps réel

La [topologie Kafka Streams](src/main/java/falag/youssef/analytics/VisitAnalytics.java) retient les événements dont la durée est **strictement supérieure à 100 ms**. Elle remplace la clé par le nom de page, groupe les événements et applique des fenêtres fixes de cinq secondes sans délai de grâce. Le découpage utilise l’horodatage du record Kafka. Un événement à la borne de fin appartient à la fenêtre suivante.

Le store en mémoire `count-store` garde les compteurs par page et par fenêtre, avec une rétention d’une minute et un changelog Kafka. `T4` reçoit les compteurs intermédiaires par page. Un compteur peut donc diminuer entre deux messages lorsque la fenêtre change.

Le [contrôleur SSE](src/main/java/falag/youssef/web/AnalyticsController.java) interroge le store local pour la fenêtre courante et diffuse une paire `p1`, `p2` chaque seconde. Une page sans visite dans cette fenêtre vaut zéro. La démonstration utilise une instance de l’application.

```powershell
curl.exe -N http://127.0.0.1:8085/analytics
```

Dans les relevés enregistrés, **P1 = 9** et **P2 = 7** à `23:03:19Z`. Une seconde plus tard, les deux compteurs sont repartis à zéro à l’ouverture de la fenêtre `23:03:20Z`. C’est cette remise à zéro que l’on retrouve sur les courbes. Le navigateur conserve les relevés reçus depuis l’ouverture de la page, dans la limite de 60 secondes.

## Vérification et arrêt

```powershell
.\mvnw.cmd verify
```

Le [test de topologie](src/test/java/falag/youssef/analytics/VisitAnalyticsTest.java) injecte des événements horodatés sans démarrer de broker. Il vérifie l’exclusion d’une durée de 100 ms, l’inclusion d’une durée de 101 ms, l’indépendance des compteurs P1/P2 et le passage de 4 999 à 5 000 ms. Il contrôle à la fois les valeurs du store et les résultats publiés sur `T4`.

Pour arrêter la démonstration, interrompre le JAR avec `Ctrl+C`, puis lancer `docker compose down`. Les volumes conservent les messages pour la prochaine exécution.

L’historique Git utilise les dates demandées du **19 au 21 octobre 2026**, en heure de Casablanca, à partir du **19 à 15 h 21**. Les captures et les horodatages des événements proviennent de l’exécution de vérification de décembre 2026. Les deux planches de sorties regroupent les extraits enregistrés pour en faciliter la lecture.

```powershell
git log --reverse --format="%h | %ai | %s"
```

Pour approfondir le démarrage du broker et l’interrogation du store, consulter le [guide Apache Kafka 3.9](https://kafka.apache.org/39/getting-started/quickstart/) et la [documentation Spring Cloud Stream sur les Interactive Queries](https://docs.spring.io/spring-cloud-stream/reference/kafka/kafka-streams-binder/interactive-queries.html).
