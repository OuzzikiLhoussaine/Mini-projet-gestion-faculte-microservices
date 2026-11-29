# TP3 — Microservices, Kafka et sécurité OAuth2 / JWT

Mini-projet pédagogique de gestion de faculté : services autonomes Filière et Étudiant, synchronisation asynchrone par Kafka et authentification JWT RSA. Réalisé à partir de l'énoncé du TP3 de Pr. Mohammed ACHKARI BEGDOURI.

## Architecture

```text
Postman ── login / refresh ──> auth-service :9000 ── JWKS public ──┐
   │                                                              │
   ├── API Filière ──> filiere-service :8081 ──> MySQL filiere_db │
   │                         │ AFTER_COMMIT                       │
   │                         ▼                                    │
   │               Kafka :9092 / faculte.filieres.v1               │
   │                         │                                    │
   └── API Étudiant ──> etudiant-service :8082 <──────────────────┘
                             │
                             └── MySQL etudiant_db : étudiants + projection
```

Aucun appel HTTP entre les services métier : Étudiant enrichit ses réponses à partir de sa projection locale. La cohérence est éventuelle, et une filière absente ou inactive est refusée pour une inscription.

## Technologies et prérequis

- Java 21, Maven 3.9+ ou Maven Wrapper, IntelliJ IDEA et Postman.
- Spring Boot **3.5.16** (version des POM de l'énoncé), Spring Security OAuth2 Resource Server, JPA, Spring Kafka, Lombok, springdoc-openapi 2.8.17.
- Kafka 3.9.1 binaire Scala 2.13 en mode KRaft, MySQL 8.
- Ports libres : 3306, 9000, 8081, 8082, 9092 et 9093.

**Remarque :** le tableau de prérequis de l'énoncé mentionne Spring Boot 4.2.0, mais ses trois POM indiquent 3.5.16. Ce projet suit les POM.

## Installation sur Ubuntu

1. Installer Java 21 et MySQL 8 : `sudo apt update && sudo apt install openjdk-21-jdk mysql-server`. Installer IntelliJ IDEA et Postman selon votre version d'Ubuntu.
2. Créer les bases et le compte : `sudo mysql < sql/01_initialisation.sql`. Le compte local `faculte` utilise le mot de passe pédagogique `faculte123`.
3. Télécharger le binaire `kafka_2.13-3.9.1.tgz` depuis <https://archive.apache.org/dist/kafka/3.9.1/>, l'extraire dans `~/kafka`, puis régler `log.dirs` dans `~/kafka/config/kraft/server.properties` vers un répertoire persistant, par exemple `/home/VOTRE_UTILISATEUR/kafka-data/kraft-logs`. Garder les autres paramètres KRaft de l'énoncé.
4. **Une seule fois, sur un stockage neuf** : depuis `~/kafka`, lancer `bin/kafka-storage.sh random-uuid`, puis `bin/kafka-storage.sh format -t UUID_OBTENU -c config/kraft/server.properties`. Ne pas reformater un stockage existant.
5. Démarrer le broker : `bin/kafka-server-start.sh config/kraft/server.properties`. Dans un autre terminal : `bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic faculte.filieres.v1 --partitions 1 --replication-factor 1`.
6. À la racine du projet, compiler : `./mvnw clean package`. Générer ensuite les clés en exécutant `RsaKeyGenerator` depuis IntelliJ (configuration fournie, répertoire de travail `auth-service`). Ou dans un terminal : `cd auth-service && java -cp target/classes ma.uae.faculte.auth.util.RsaKeyGenerator && cd ..`.

## Installation sur Windows

Installer Java 21, MySQL 8, IntelliJ et Postman. Exécuter le script SQL avec un administrateur MySQL. Extraire Kafka 3.9.1 dans `C:\kafka`, configurer `config\kraft\server.properties` avec `log.dirs=C:/kafka-data/kraft-logs`, puis utiliser les scripts `bin\windows\kafka-storage.bat`, `kafka-server-start.bat` et `kafka-topics.bat`, avec les mêmes paramètres que ci-dessus. Depuis la racine du projet : `mvnw.cmd clean package`. Générer les clés via la configuration IntelliJ fournie. Se référer à la partie A du PDF pour les commandes Windows détaillées.

## Démarrage

1. Démarrer MySQL puis Kafka et vérifier le topic.
2. Générer les clés RSA une première fois, puis lancer `Auth service` dans IntelliJ.
3. Lancer `Filiere service`, puis `Etudiant service`. La configuration composée `Tous les services` lance les trois en parallèle ; il faut auparavant avoir démarré MySQL et Kafka et généré les clés.
4. Contrôler la projection avec `sql/02_verifier_projection.sql`. Lancer les requêtes Postman après synchronisation.

Les configurations IntelliJ sont dans `.run/`. Ouvrir le `pom.xml` racine comme projet Maven et utiliser un JDK 21. Les clés dans `auth-service/keys/` sont générées localement et exclues de Git : ne jamais partager `private.pem`. Regénérer les clés invalide les jetons existants.

## API et autorisations

| Méthode et route | Accès | Fonction |
|---|---|---|
| POST :9000/api/auth/login | Public | Connexion |
| POST :9000/api/auth/refresh | Public | Renouvellement |
| GET :9000/.well-known/jwks.json | Public | Clé publique RSA |
| GET :8081/api/filieres/{id} | USER ou ADMIN | Lire une filière |
| GET :8082/api/etudiants/{id} | USER ou ADMIN | Lire un étudiant enrichi |
| GET :8081/api/filieres et GET :8082/api/etudiants | ADMIN | Lister |
| POST / PUT / DELETE sur les deux ressources | ADMIN | Créer, modifier, supprimer |

Comptes de TP : `admin/admin123` (ADMIN, USER) et `user/user123` (USER). Ces identifiants, les mots de passe et Kafka PLAINTEXT sont strictement pédagogiques. JWT d'accès : 15 minutes ; refresh : 7 jours. Swagger : `http://localhost:8081/swagger-ui/index.html` et `http://localhost:8082/swagger-ui/index.html`.

## Vérification en sandbox

Les tests HTTP automatisés dans la sandbox ont donné les statuts ci-dessous, avec Java 21, MySQL 8.0.46 et Kafka 3.9.1. Ils ne remplacent pas les tests Postman et captures à réaliser sur le poste de l'étudiant.

| Test | T01 | T02 | T03 | T04 | T05 | T06 | T07 | T08 | T09 | T10 | T11 | T12 | T13 | T14 | T15 | T16 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Statut | 200 | 401 | 401 | 200 | 403 | 403 | 201 | 409 | 200 | 200 | 204 | 409 | 404 | 401 | 200 | 401 |

E1 a aussi été exercé : création, projection, étudiant enrichi, mise à jour, suppression, projection inactive et refus d'inscription. Le refresh valide et le refus d'un access token sur `/refresh` ont été vérifiés. Détails : `docs/resultats-sandbox.txt`.

## Correction ciblée

Dans les deux services métier, `/error` est autorisé avant `.anyRequest().denyAll()` pour éviter qu'un transfert interne d'erreur masque des réponses 400/404/409 par un 403. La publication `AFTER_COMMIT` ne garantit pas à elle seule l'absence de perte d'événement ; un outbox transactionnel est une amélioration possible.

## Auteur

OUZZIKI LHOUSSAINE — Master DevOps et Cloud Computing, S3, Faculté Polydisciplinaire de Larache, Université Abdelmalek Essaâdi, 2026–2027.

## Schéma d’architecture

![Architecture des microservices, Kafka, JWT et bases de données](docs/captures/architecture_microservices.png)

## Captures de l’implémentation

Les captures suivantes présentent les parties principales du code dans IntelliJ IDEA. Les résultats Postman et les autres captures sont disponibles dans `docs/captures/`.

<details>
<summary>Afficher les captures de code</summary>

### Structure des trois services

**Auth**
![Arborescence du service Auth](docs/captures/STRUCTURE_01_auth.png)

**Étudiant**
![Arborescence du service Étudiant](docs/captures/STRUCTURE_02_etudiant.png)

**Filière**
![Arborescence du service Filière](docs/captures/STRUCTURE_03_filiere.png)

### Publication Kafka après commit SQL
![Publication Kafka après commit SQL](docs/captures/CODE_01_kafka_publisher.png)

### Consommation Kafka et projection locale
![Consommation Kafka et projection](docs/captures/CODE_02_kafka_consumer.png)

### Validation JWT et rôles
![Validation JWT et conversion des rôles](docs/captures/CODE_03_jwt_validation.png)

### Règles d’accès et correction de /error
![Règles de sécurité](docs/captures/CODE_04_security_rules.png)

### Réponse Étudiant enrichie
![Mapper Étudiant et filière imbriquée](docs/captures/CODE_05_etudiant_mapper.png)

### Création des jetons JWT
![Claims JWT et signature RSA](docs/captures/CODE_06_jwt_creation.png)

### Création d’un étudiant et contrôle du CNE
![Création Étudiant et contrôle du CNE](docs/captures/CODE_07_etudiant_creation.png)

### Vérification de la filière dans la projection
![Vérification de la projection](docs/captures/CODE_08_etudiant_projection.png)

</details>
