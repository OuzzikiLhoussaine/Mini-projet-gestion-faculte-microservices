# Mini-projet — Gestion de faculté

### Microservices, Kafka et sécurité OAuth2 / JWT

**Module :** Architecture orientée services et APIs  
**Réalisé par :** OUZZIKI LHOUSSAINE  
**Encadré par :** Pr. Mohammed ACHKARI BEGDOURI  
**Formation :** Master DevOps et Cloud Computing — S3  
**Établissement :** Faculté Polydisciplinaire de Larache, Université Abdelmalek Essaâdi  
**Année universitaire :** 2026–2027

---

## Sommaire

1. [Contexte et objectifs](#1-contexte-et-objectifs)
2. [Architecture générale](#2-architecture-générale)
3. [Stack technique](#3-stack-technique)
4. [Structure du projet](#4-structure-du-projet)
5. [Services et responsabilités](#5-services-et-responsabilités)
6. [Modèle de données](#6-modèle-de-données)
7. [Sécurité et autorisations](#7-sécurité-et-autorisations)
8. [Communication asynchrone avec Kafka](#8-communication-asynchrone-avec-kafka)
9. [Installation et démarrage](#9-installation-et-démarrage)
10. [Configuration](#10-configuration)
11. [Référence API](#11-référence-api)
12. [Tests et résultats](#12-tests-et-résultats)
13. [Captures des tests Postman](#13-captures-des-tests-postman)
14. [Captures IntelliJ et environnement](#14-captures-intellij-et-environnement)
15. [Dépannage](#15-dépannage)
16. [Limites et améliorations](#16-limites-et-améliorations)
17. [Conclusion](#17-conclusion)

---

## 1. Contexte et objectifs

Ce mini-projet individuel reprend le TP3 « Atelier Microservices, Kafka et sécurité OAuth2 / JWT — Gestion de Faculté : Étudiant & Filière ». Il met en œuvre une application pédagogique composée de trois services Spring Boot autonomes :

- **`auth-service`** : authentifie les utilisateurs et délivre des jetons JWT signés en RSA.
- **`filiere-service`** : gère le référentiel des filières et publie les changements métier vers Kafka.
- **`etudiant-service`** : gère les étudiants, consomme les événements Kafka et maintient une projection locale des filières pour enrichir les réponses.

### Objectifs pédagogiques

- Séparer les responsabilités métier et les données par service (base de données par service).
- Protéger les API avec des JWT RS256, en appliquant des règles d'autorisation basées sur les rôles.
- Propager les changements de filières de manière asynchrone avec Kafka, après commit de la transaction SQL.
- Construire une réponse Étudiant enrichie à partir d'une projection locale, **sans appel REST synchrone** entre services métier.
- Valider le comportement nominal et les cas d'erreur avec Postman.

> **Périmètre pédagogique.** Le service Auth est une implémentation simplifiée du TP basée sur Spring Security / OAuth2 Resource Server. Ce n'est pas un serveur OAuth2/OIDC complet destiné à la production.

---

## 2. Architecture générale

![Schéma des services, de Kafka et des bases de données](docs/captures/architecture_microservices.png)

### Composants

| Composant | Port | Rôle principal |
|---|---:|---|
| `auth-service` | `9000` | Login, refresh token, exposition JWKS, émission de JWT RS256 |
| `filiere-service` | `8081` | CRUD Filière, publication d'événements Kafka après commit |
| `etudiant-service` | `8082` | CRUD Étudiant, consommation Kafka, projection locale `filieres_snapshot` |
| Apache Kafka (KRaft) | `9092` broker / `9093` controller | Transport asynchrone des événements filière |
| MySQL 8 | `3306` | Persistance séparée : `filiere_db` et `etudiant_db` |

### Flux principaux

1. **Authentification** : le client appelle `POST /api/auth/login` sur Auth. Auth vérifie les identifiants en mémoire et retourne un `accessToken` + `refreshToken`.
2. **Accès aux API métier** : le client envoie `Authorization: Bearer <accessToken>` aux services métier. Chaque service valide le JWT via la clé publique JWKS d'Auth (`/.well-known/jwks.json`).
3. **Propagation Filière → Étudiant** : après commit SQL dans Filière, `FiliereEventPublisher` publie un événement `CREATED`, `UPDATED` ou `DELETED` sur `faculte.filieres.v1`, avec l'ID filière comme clé Kafka.
4. **Projection locale** : `FiliereEventConsumer` dans Étudiant met à jour `filieres_snapshot`.
5. **Lecture enrichie** : lors d'un `GET /api/etudiants/{id}`, Étudiant joint les données de l'étudiant avec la projection locale de sa filière, sans appel HTTP vers Filière.

La synchronisation est **éventuellement cohérente** : juste après une création/modification de filière, la projection peut être temporairement en retard.

---

## 3. Stack technique

| Technologie | Version / détail | Utilisation |
|---|---|---|
| Java | 21 | Langage |
| Maven Wrapper | `mvnw` / `mvnw.cmd` | Build reproductible |
| Spring Boot | 3.5.16 | Framework applicatif |
| Spring Web | starter-web | API REST |
| Spring Security | starter-security | Authentification/autorisation |
| OAuth2 Resource Server | starter-oauth2-resource-server | Validation JWT côté services |
| Nimbus JOSE + JWT | via Spring Security OAuth2 | Signature RS256, JWKS, JWT |
| Spring Data JPA / Hibernate | starter-data-jpa | Persistance ORM |
| MySQL Connector/J | runtime | Driver MySQL |
| Apache Kafka | 3.9.1, Scala 2.13, mode KRaft | Messaging événementiel |
| Spring for Apache Kafka | spring-kafka | Producteur/consommateur Kafka |
| springdoc-openapi | 2.8.17 | Swagger UI / OpenAPI |
| Lombok | provided | Réduction du boilerplate |
| IntelliJ IDEA / Postman | local | Développement et tests manuels |

> L'énoncé mentionne Spring Boot 4.2.0 dans ses prérequis, mais les POM du TP utilisent Spring Boot 3.5.16. Ce projet suit la version des POM.

---

## 4. Structure du projet

Structure basée sur le contenu du dépôt GitHub (`origin/main`) :

```text
.
├── .gitignore
├── .mvn/
│   └── wrapper/
│       └── maven-wrapper.properties
├── .run/                                  # Configurations IntelliJ
│   ├── Auth service.run.xml
│   ├── Etudiant service.run.xml
│   ├── Filiere service.run.xml
│   ├── Generer cles RSA.run.xml
│   └── Tous les services.run.xml
├── README.md
├── auth-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/ma/uae/faculte/auth/
│       │   ├── AuthApplication.java
│       │   ├── config/
│       │   │   ├── JwtKeyConfig.java
│       │   │   └── SecurityConfig.java
│       │   ├── controller/
│       │   │   ├── JwkController.java
│       │   │   └── OAuth2Controller.java
│       │   ├── dto/
│       │   │   ├── LoginRequest.java
│       │   │   ├── RefreshRequest.java
│       │   │   └── TokenResponse.java
│       │   ├── service/
│       │   │   └── TokenService.java
│       │   └── util/
│       │       └── RsaKeyGenerator.java
│       └── resources/
│           └── application.yml
├── docs/
│   └── captures/                          # Diagramme, captures Postman/IntelliJ/code
├── etudiant-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/ma/uae/faculte/etudiant/
│       │   ├── EtudiantApplication.java
│       │   ├── config/
│       │   │   ├── OpenApiConfig.java
│       │   │   └── SecurityConfig.java
│       │   ├── controller/
│       │   │   └── EtudiantController.java
│       │   ├── dto/
│       │   │   ├── RequestEtudiantDto.java
│       │   │   └── ResponseEtudiantDto.java
│       │   ├── entity/
│       │   │   ├── Etudiant.java
│       │   │   └── FiliereSnapshot.java
│       │   ├── event/
│       │   │   ├── FiliereEvent.java
│       │   │   └── FiliereEventConsumer.java
│       │   ├── mapper/
│       │   │   └── EtudiantMapper.java
│       │   ├── repository/
│       │   │   ├── EtudiantRepository.java
│       │   │   └── FiliereSnapshotRepository.java
│       │   └── service/
│       │       └── EtudiantService.java
│       └── resources/
│           └── application.yml
├── filiere-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/ma/uae/faculte/filiere/
│       │   ├── FiliereApplication.java
│       │   ├── config/
│       │   │   ├── OpenApiConfig.java
│       │   │   └── SecurityConfig.java
│       │   ├── controller/
│       │   │   └── FiliereController.java
│       │   ├── dto/
│       │   │   ├── RequestFiliereDto.java
│       │   │   └── ResponseFiliereDto.java
│       │   ├── entity/
│       │   │   └── Filiere.java
│       │   ├── event/
│       │   │   ├── FiliereEvent.java
│       │   │   └── FiliereEventPublisher.java
│       │   ├── mapper/
│       │   │   └── FiliereMapper.java
│       │   ├── repository/
│       │   │   └── FiliereRepository.java
│       │   └── service/
│       │       └── FiliereService.java
│       └── resources/
│           └── application.yml
├── mvnw
├── mvnw.cmd
├── pom.xml                                # POM parent Maven (packaging pom)
└── sql/
    ├── 01_initialisation.sql              # Création bases MySQL + utilisateur local
    └── 02_verifier_projection.sql         # Vérification de la projection filière
```

### Fichiers à ne pas versionner

Le `.gitignore` ignore notamment :

```text
target/
.idea/
*.iml
**/keys/
*.log
```

Les clés RSA (`auth-service/keys/private.pem`, `public.pem`) sont générées localement et ne doivent jamais être commitées.

---

## 5. Services et responsabilités

### 5.1 `auth-service` (port 9000)

Responsabilité : authentification et émission de jetons.

- Utilisateurs de démonstration en mémoire (`InMemoryUserDetailsManager`) avec mots de passe BCrypt.
- Authentification via `AuthenticationManager` / `DaoAuthenticationProvider`.
- Génération de JWT signés RS256 avec `kid=faculte-key-1`.
- Publication de la clé publique au format JWKS sur `/.well-known/jwks.json`.
- Endpoint de refresh : accepte uniquement un JWT dont le claim `type` vaut `refresh`.

Classes clés :

| Classe | Rôle |
|---|---|
| `OAuth2Controller` | `POST /api/auth/login`, `POST /api/auth/refresh` |
| `TokenService` | Création/validation logique des access et refresh tokens |
| `JwkController` | Exposition JWKS publique |
| `JwtKeyConfig` | Chargement PEM, `JwtEncoder`, `JwtDecoder` |
| `SecurityConfig` | Utilisateurs in-memory, routes publiques/authentifiées |
| `RsaKeyGenerator` | Génération locale de la paire RSA 2048 bits |

### 5.2 `filiere-service` (port 8081)

Responsabilité : référentiel des filières.

- CRUD REST sur `/api/filieres`.
- Persistance JPA dans `filiere_db.filieres`.
- Validation métier : code filière unique (`409 Conflict` si doublon).
- Publication Kafka après commit transactionnel (`@TransactionalEventListener(AFTER_COMMIT)`), ce qui évite de publier un événement si la transaction SQL échoue.

Classes clés :

| Classe | Rôle |
|---|---|
| `FiliereController` | Endpoints REST |
| `FiliereService` | Logique métier, vérification unicité, publication d'événement |
| `FiliereEventPublisher` | Envoi Kafka après commit |
| `SecurityConfig` | Validation JWT + règles d'accès par rôle |

### 5.3 `etudiant-service` (port 8082)

Responsabilité : gestion des étudiants et projection filière.

- CRUD REST sur `/api/etudiants`.
- Persistance JPA dans `etudiant_db.etudiants`.
- Projection locale `etudiant_db.filieres_snapshot` alimentée par Kafka.
- Validation métier à l'inscription/modification :
  - `409` si CNE déjà utilisé.
  - `409` si filière absente de la projection (`Filiere non synchronisee : verifier Kafka`).
  - `409` si filière inactive (`Filiere inactive : inscription interdite`).
- Réponse enrichie : l'étudiant retourné contient l'objet `filiere` issu de la projection.

Classes clés :

| Classe | Rôle |
|---|---|
| `EtudiantController` | Endpoints REST |
| `EtudiantService` | Règles métier et enrichissement |
| `FiliereEventConsumer` | Consommation Kafka, mise à jour snapshot |
| `EtudiantMapper` | Mapping entité ↔ DTO enrichi |
| `SecurityConfig` | Validation JWT + règles d'accès par rôle |

---

## 6. Modèle de données

### 6.1 Base `filiere_db`

#### Table `filieres`

| Colonne | Type logique | Contraintes / notes |
|---|---|---|
| `id` | BIGINT | PK, auto-incrément |
| `code` | VARCHAR | `NOT NULL`, `UNIQUE` |
| `libelle` | VARCHAR | `NOT NULL` |

### 6.2 Base `etudiant_db`

#### Table `etudiants`

| Colonne | Type logique | Contraintes / notes |
|---|---|---|
| `id` | BIGINT | PK, auto-incrément |
| `nom` | VARCHAR | `NOT NULL` |
| `prenom` | VARCHAR | `NOT NULL` |
| `cne` | VARCHAR | `NOT NULL`, `UNIQUE` |
| `filiereId` | BIGINT | `NOT NULL`, référence logique vers la filière (pas de FK inter-base) |

#### Table `filieres_snapshot`

| Colonne | Type logique | Contraintes / notes |
|---|---|---|
| `id` | BIGINT | PK, identifiant de la filière source |
| `code` | VARCHAR | Code filière projeté |
| `libelle` | VARCHAR | Libellé projeté |
| `active` | BOOLEAN | `true` pour CREATED/UPDATED, `false` après DELETED |

> La suppression d'une filière ne supprime pas les étudiants existants. La projection est marquée inactive pour conserver l'historique et bloquer les nouvelles inscriptions.

### 6.3 Script SQL d'initialisation

`sql/01_initialisation.sql` crée les bases et l'utilisateur local :

```sql
CREATE DATABASE IF NOT EXISTS filiere_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE DATABASE IF NOT EXISTS etudiant_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS 'faculte'@'localhost' IDENTIFIED BY 'faculte123';
GRANT ALL PRIVILEGES ON filiere_db.* TO 'faculte'@'localhost';
GRANT ALL PRIVILEGES ON etudiant_db.* TO 'faculte'@'localhost';
FLUSH PRIVILEGES;
```

Vérification projection :

```sql
USE etudiant_db;
SELECT id, code, libelle, active FROM filieres_snapshot ORDER BY id;
```

---

## 7. Sécurité et autorisations

### 7.1 Modèle JWT

| Élément | Valeur |
|---|---|
| Algorithme | `RS256` |
| Key ID | `faculte-key-1` |
| Issuer (`iss`) | `http://localhost:9000` |
| Audience (`aud`) | `faculte-api` |
| Claim rôles | `roles` (ex: `["ADMIN","USER"]`) |
| Claim type | `access` ou `refresh` |
| Access token | durée 15 min (`expiresIn=900`) |
| Refresh token | durée 7 jours |

Le `TokenResponse` retourné par Auth a la forme :

```json
{
  "tokenType": "Bearer",
  "accessToken": "<jwt-access>",
  "refreshToken": "<jwt-refresh>",
  "expiresIn": 900
}
```

### 7.2 Comptes de démonstration

| Utilisateur | Mot de passe | Rôles |
|---|---|---|
| `admin` | `admin123` | `ADMIN`, `USER` |
| `user` | `user123` | `USER` |

### 7.3 Règles d'accès

#### Auth service

| Endpoint | Accès |
|---|---|
| `POST /api/auth/login` | Public |
| `POST /api/auth/refresh` | Public (mais requiert un refresh token valide) |
| `GET /.well-known/jwks.json` | Public |
| Toute autre route | Authentifiée |

#### Filière / Étudiant services

| Endpoint | USER | ADMIN |
|---|:---:|:---:|
| `GET /api/filieres/{id}` | Oui | Oui |
| `GET /api/filieres` | Non (403) | Oui |
| `POST/PUT/DELETE /api/filieres...` | Non (403) | Oui |
| `GET /api/etudiants/{id}` | Oui | Oui |
| `GET /api/etudiants` | Non (403) | Oui |
| `POST/PUT/DELETE /api/etudiants...` | Non (403) | Oui |
| `/swagger-ui/**`, `/v3/api-docs/**` | Public | Public |
| `/error` | Public (évite de masquer 401/403) | Public |

### 7.4 Contrôles côté resource server

Les services métier valident :

- la signature RSA via JWKS ;
- l'issuer `http://localhost:9000` ;
- l'audience contenant `faculte-api` ;
- le claim `type == access` ;
- l'expiration du jeton.

Un refresh token présenté à une API métier est refusé (`401`) car `type != access`.

---

## 8. Communication asynchrone avec Kafka

### 8.1 Topic

| Paramètre | Valeur |
|---|---|
| Topic | `faculte.filieres.v1` |
| Clé | `event.id().toString()` (ID filière) |
| Valeur | JSON sérialisé |
| Producer | `filiere-service` |
| Consumer group | `etudiant-filiere-projection` |
| Offset reset | `earliest` |

### 8.2 Schéma d'événement

`FiliereEvent` :

```json
{
  "type": "CREATED | UPDATED | DELETED",
  "id": 1,
  "code": "DCC",
  "libelle": "DevOps et Cloud Computing",
  "occurredAt": "2026-01-01T10:00:00Z"
}
```

### 8.3 Règles de consommation

| Type | Action dans `filieres_snapshot` |
|---|---|
| `CREATED` | Crée ou met à jour la projection, `active=true` |
| `UPDATED` | Met à jour `code/libelle`, `active=true` |
| `DELETED` | Marque `active=false` (conserve l'historique) |
| Autre | Exception `Evenement inconnu` |

### 8.4 Garantie importante

La publication Kafka est déclenchée avec :

```java
@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
```

Cela garantit qu'aucun événement n'est publié si la transaction SQL de la filière échoue.

---

## 9. Installation et démarrage

### 9.1 Prérequis

- Java 21
- MySQL 8
- Apache Kafka 3.9.1 (`kafka_2.13-3.9.1.tgz`)
- IntelliJ IDEA (recommandé) ou ligne de commande
- Postman (tests manuels)
- Ports libres : `3306`, `9000`, `8081`, `8082`, `9092`, `9093`

### 9.2 Installation MySQL

#### Ubuntu

```bash
sudo apt update
sudo apt install openjdk-21-jdk mysql-server
java -version
sudo systemctl enable --now mysql
sudo mysql < sql/01_initialisation.sql
```

#### Windows

Installer MySQL 8, puis exécuter `sql/01_initialisation.sql` avec un compte administrateur MySQL (MySQL Workbench, client CLI, etc.).

> Les identifiants locaux `faculte/faculte123` sont destinés au TP. Une politique de mot de passe MySQL stricte peut les refuser : adapter les identifiants si nécessaire, puis mettre à jour les `application.yml`.

### 9.3 Installation et démarrage Kafka (KRaft)

#### Ubuntu

Télécharger Kafka depuis [archive.apache.org](https://archive.apache.org/dist/kafka/3.9.1/) et extraire dans `~/kafka`.

Configurer `~/kafka/config/kraft/server.properties` selon l'énoncé, notamment :

```properties
node.id=1
process.roles=broker,controller
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
controller.quorum.voters=1@localhost:9093
log.dirs=/home/<utilisateur>/kafka-data/kraft-logs
```

Formatage **uniquement à la première installation, sur un stockage neuf** :

```bash
cd ~/kafka
UUID_KAFKA=$(bin/kafka-storage.sh random-uuid)
echo "$UUID_KAFKA"
bin/kafka-storage.sh format -t "$UUID_KAFKA" -c config/kraft/server.properties
```

Démarrer Kafka (terminal dédié) :

```bash
cd ~/kafka
bin/kafka-server-start.sh config/kraft/server.properties
```

Créer/vérifier le topic :

```bash
cd ~/kafka
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic faculte.filieres.v1 --partitions 1 --replication-factor 1

bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe \
  --topic faculte.filieres.v1
```

#### Windows

Extraire Kafka dans `C:\kafka`, configurer `config\kraft\server.properties` avec un `log.dirs` persistant (ex. `C:/kafka-data/kraft-logs`), puis utiliser les scripts `bin\windows\` :

```bat
cd C:\kafka
bin\windows\kafka-storage.bat random-uuid
bin\windows\kafka-storage.bat format -t <UUID> -c config\kraft\server.properties
bin\windows\kafka-server-start.bat config\kraft\server.properties
```

Dans un autre terminal :

```bat
cd C:\kafka
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic faculte.filieres.v1 --partitions 1 --replication-factor 1
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --describe --topic faculte.filieres.v1
```

> Ne pas reformater un stockage Kafka existant. Ne pas changer l'UUID d'un cluster déjà formaté.

### 9.4 Générer les clés RSA (Auth)

Les services métier valident les JWT avec la clé publique exposée par Auth. La paire RSA doit exister avant le démarrage d'`auth-service`.

#### Option A — IntelliJ (recommandée)

1. Ouvrir le `pom.xml` racine comme projet Maven.
2. Sélectionner le JDK 21.
3. Exécuter la configuration `.run/Generer cles RSA.run.xml`.
4. Vérifier que le répertoire de travail est `auth-service` : le générateur écrit dans `keys/`.

#### Option B — Ligne de commande

Depuis `auth-service/` (répertoire de travail important) :

```bash
cd auth-service
../mvnw -q -DskipTests compile exec:java -Dexec.mainClass=ma.uae.faculte.auth.util.RsaKeyGenerator
```

Fichiers générés :

```text
auth-service/keys/private.pem
auth-service/keys/public.pem
```

> Le générateur écrase les fichiers existants. Une nouvelle paire invalide les jetons signés avec l'ancienne clé privée. Ne jamais partager `private.pem`.

### 9.5 Compiler le projet

Depuis la racine :

```bash
chmod +x mvnw        # Linux/macOS
./mvnw clean package
```

Windows :

```bat
mvnw.cmd clean package
```

### 9.6 Démarrer les services

Ordre recommandé :

1. **MySQL** + **Kafka** (topic créé)
2. **auth-service** (`9000`)
3. **filiere-service** (`8081`)
4. **etudiant-service** (`8082`)

#### Avec IntelliJ

Utiliser les configurations dans `.run/` :

- `Generer cles RSA.run.xml`
- `Auth service.run.xml`
- `Filiere service.run.xml`
- `Etudiant service.run.xml`
- `Tous les services.run.xml`

#### Avec Maven

Dans des terminaux séparés, depuis la racine :

```bash
./mvnw -pl auth-service spring-boot:run
./mvnw -pl filiere-service spring-boot:run
./mvnw -pl etudiant-service spring-boot:run
```

#### Avec les JAR

```bash
java -jar auth-service/target/auth-service-1.0.0-SNAPSHOT.jar
java -jar filiere-service/target/filiere-service-1.0.0-SNAPSHOT.jar
java -jar etudiant-service/target/etudiant-service-1.0.0-SNAPSHOT.jar
```

### 9.7 Vérifications rapides

```bash
# Auth JWKS
curl http://localhost:9000/.well-known/jwks.json

# Swagger
# http://localhost:8081/swagger-ui/index.html
# http://localhost:8082/swagger-ui/index.html
```

---

## 10. Configuration

### 10.1 Configuration par service

#### `auth-service/src/main/resources/application.yml`

```yaml
server:
  port: 9000
spring:
  application:
    name: auth-service
```

> Les clés RSA sont lues depuis `keys/private.pem` et `keys/public.pem` relativement au répertoire de travail du service.

#### `filiere-service/src/main/resources/application.yml`

```yaml
server:
  port: 8081
spring:
  application:
    name: filiere-service
  datasource:
    url: jdbc:mysql://localhost:3306/filiere_db?useSSL=false&allowPublicKeyRetrieval=true
    username: faculte
    password: faculte123
  jpa:
    hibernate:
      ddl-auto: update
    open-in-view: false
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
security:
  issuer: http://localhost:9000
  jwks-uri: http://localhost:9000/.well-known/jwks.json
```

#### `etudiant-service/src/main/resources/application.yml`

```yaml
server:
  port: 8082
spring:
  application:
    name: etudiant-service
  datasource:
    url: jdbc:mysql://localhost:3306/etudiant_db?useSSL=false&allowPublicKeyRetrieval=true
    username: faculte
    password: faculte123
  jpa:
    hibernate:
      ddl-auto: update
    open-in-view: false
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: etudiant-filiere-projection
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
security:
  issuer: http://localhost:9000
  jwks-uri: http://localhost:9000/.well-known/jwks.json
```

### 10.2 Variables / points à adapter

| Élément | Défaut | Quand le modifier |
|---|---|---|
| Port Auth | `9000` | Conflit de port ; mettre aussi à jour issuer/JWKS |
| Port Filière | `8081` | Conflit de port |
| Port Étudiant | `8082` | Conflit de port |
| MySQL user/password | `faculte/faculte123` | Politique sécurité locale ou autre utilisateur |
| Kafka bootstrap | `localhost:9092` | Kafka distant / autre port |
| `ddl-auto` | `update` | TP/local ; en prod préférer migrations contrôlées |

---

## 11. Référence API

### 11.1 Auth Service — `http://localhost:9000`

#### `POST /api/auth/login`

Authentifie un utilisateur et retourne les tokens.

**Request**

```json
{
  "username": "admin",
  "password": "admin123"
}
```

**Response `200`**

```json
{
  "tokenType": "Bearer",
  "accessToken": "<jwt-access>",
  "refreshToken": "<jwt-refresh>",
  "expiresIn": 900
}
```

**Erreurs**

| Code | Cas |
|---:|---|
| `400` | Body invalide (champs manquants) |
| `401` | Identifiants invalides |

#### `POST /api/auth/refresh`

Renouvelle une paire de jetons à partir d'un refresh token valide.

**Request**

```json
{
  "refreshToken": "<jwt-refresh>"
}
```

**Response `200`** : même format que login.

**Erreurs**

| Code | Cas |
|---:|---|
| `400` | Body invalide |
| `401` | Refresh token invalide, expiré, ou claim `type != refresh` |

#### `GET /.well-known/jwks.json`

Retourne la clé publique RSA au format JWKS pour les resource servers.

---

### 11.2 Filiere Service — `http://localhost:8081`

Toutes les routes `/api/filieres/**` nécessitent un access token, sauf Swagger/OpenAPI.

| Méthode | Endpoint | Rôle | Description | Statut succès |
|---|---|---|---|---:|
| `GET` | `/api/filieres` | `ADMIN` | Liste toutes les filières | `200` |
| `GET` | `/api/filieres/{id}` | `USER`/`ADMIN` | Récupère une filière | `200` |
| `POST` | `/api/filieres` | `ADMIN` | Crée une filière | `201` |
| `PUT` | `/api/filieres/{id}` | `ADMIN` | Modifie une filière | `200` |
| `DELETE` | `/api/filieres/{id}` | `ADMIN` | Supprime une filière | `204` |

#### DTO requête

```json
{
  "code": "DCC",
  "libelle": "DevOps et Cloud Computing"
}
```

Validation : `code` et `libelle` sont `@NotBlank`.

#### DTO réponse

```json
{
  "id": 1,
  "code": "DCC",
  "libelle": "DevOps et Cloud Computing"
}
```

#### Erreurs métier

| Code | Cas |
|---:|---|
| `400` | Validation DTO |
| `401` | Token absent/invalide/expiré/mauvais type |
| `403` | Rôle insuffisant |
| `404` | Filière absente |
| `409` | Code filière déjà utilisé |

---

### 11.3 Etudiant Service — `http://localhost:8082`

| Méthode | Endpoint | Rôle | Description | Statut succès |
|---|---|---|---|---:|
| `GET` | `/api/etudiants` | `ADMIN` | Liste tous les étudiants enrichis | `200` |
| `GET` | `/api/etudiants/{id}` | `USER`/`ADMIN` | Récupère un étudiant enrichi | `200` |
| `POST` | `/api/etudiants` | `ADMIN` | Crée un étudiant | `201` |
| `PUT` | `/api/etudiants/{id}` | `ADMIN` | Modifie un étudiant | `200` |
| `DELETE` | `/api/etudiants/{id}` | `ADMIN` | Supprime un étudiant | `204` |

#### DTO requête

```json
{
  "nom": "EXEMPLE",
  "prenom": "Ali",
  "cne": "P123456789",
  "filiereId": 1
}
```

Validation : `nom`, `prenom`, `cne` sont `@NotBlank`; `filiereId` est `@NotNull`.

#### DTO réponse enrichie

```json
{
  "id": 1,
  "nom": "EXEMPLE",
  "prenom": "Ali",
  "cne": "P123456789",
  "filiere": {
    "id": 1,
    "code": "DCC",
    "libelle": "DevOps et Cloud Computing",
    "active": true
  }
}
```

#### Erreurs métier

| Code | Cas |
|---:|---|
| `400` | Validation DTO |
| `401` | Token absent/invalide/expiré/mauvais type |
| `403` | Rôle insuffisant |
| `404` | Étudiant absent |
| `409` | CNE déjà utilisé |
| `409` | Filière non synchronisée dans la projection |
| `409` | Filière inactive (inscription interdite) |

---

### 11.4 Documentation OpenAPI / Swagger

- Filière : [http://localhost:8081/swagger-ui/index.html](http://localhost:8081/swagger-ui/index.html)
- Étudiant : [http://localhost:8082/swagger-ui/index.html](http://localhost:8082/swagger-ui/index.html)

> Pour appeler les endpoints protégés depuis Swagger, utiliser le bouton Authorize avec `Bearer <accessToken>`.

---

## 12. Tests et résultats

Les tests ci-dessous ont été réalisés localement avec Postman. Des tests HTTP distincts ont également été réalisés en sandbox.

| Test | Situation | Attendu | Observé |
|---|---|---:|---:|
| T01 | Connexion ADMIN valide | 200 | 200 |
| T02 | Connexion avec mauvais mot de passe | 401 | 401 |
| T03 | Lecture d'une filière sans jeton | 401 | 401 |
| T04 | Lecture d'une filière avec USER | 200 | 200 |
| T05 | Liste des filières avec USER | 403 | 403 |
| T06 | Création d'une filière avec USER | 403 | 403 |
| T07 | Création d'une filière avec ADMIN | 201 | 201 |
| T08 | Création avec un code de filière déjà utilisé | 409 | 409 |
| T09 | Lecture d'un étudiant enrichi avec USER | 200 | 200 |
| T10 | Modification d'une filière avec ADMIN | 200 | 200 |
| T11 | Suppression d'une filière avec ADMIN | 204 | 204 |
| T12 | Inscription dans une filière inactive | 409 | 409 |
| T13 | Lecture d'un étudiant inexistant | 404 | 404 |
| T14 | Refresh token présenté à une API métier | 401 | 401 |
| T15 | Renouvellement avec refresh token valide | 200 | 200 |
| T16 | Access token avec signature altérée | 401 | 401 |

### Scénario E1 — Propagation asynchrone

1. Créer une filière et constater l'événement `CREATED`, puis sa présence dans `filieres_snapshot`.
2. Créer un étudiant rattaché et lire sa réponse enrichie.
3. Modifier la filière : `UPDATED` actualise la projection et le libellé dans la réponse Étudiant.
4. Supprimer la filière : `DELETED` marque la projection `active=false`; l'historique reste consultable.
5. Vérifier qu'une nouvelle inscription sur cette filière est refusée avec `409`.

Contrôles complémentaires observés : refus d'un CNE déjà utilisé (`409`) et refus d'une filière non synchronisée (`409`).

---

## 13. Captures des tests Postman

Les captures ci-dessous illustrent les observations locales. Les valeurs de jetons ont été masquées dans les captures enregistrées ; les données de démonstration affichées, y compris le CNE, sont conservées pour le projet.

<details>
<summary><strong>Authentification et contrôle des rôles</strong></summary>

**T01 — Connexion ADMIN : 200**

![T01 — Connexion ADMIN : 200](docs/captures/T01_admin_login_200.png)

**T02 — Identifiants invalides : 401**

![T02 — Identifiants invalides : 401](docs/captures/T02_login_invalide_401.png)

**T03 — Sans jeton : 401**

![T03 — Sans jeton : 401](docs/captures/T03_sans_token_401.png)

**T04 — Lecture USER : 200**

![T04 — Lecture USER : 200](docs/captures/T04_user_filiere_200.png)

**T05 — Liste interdite à USER : 403**

![T05 — Liste interdite à USER : 403](docs/captures/T05_user_403.png)

**T06 — Création interdite à USER : 403**

![T06 — Création interdite à USER : 403](docs/captures/T06_user_creation_403.png)

</details>

<details>
<summary><strong>Gestion des filières et étudiants</strong></summary>

**T07 — Création de filière : 201**

![T07 — Création de filière : 201](docs/captures/T07_creation_filiere_201.png)

**T08 — Code de filière en doublon : 409**

![T08 — Code de filière en doublon : 409](docs/captures/T08_filiere_doublon_409.png)

**T09 — Étudiant enrichi : 200**

![T09 — Étudiant enrichi : 200](docs/captures/T09_etudiant_enrichi_200.png)

**T10 — Modification de filière : 200**

![T10 — Modification de filière : 200](docs/captures/T10_filiere_modifiee_200.png)

**T11 — Suppression de filière : 204**

![T11 — Suppression de filière : 204](docs/captures/T11_filiere_supprimee_204.png)

**T12 — Filière inactive : 409**

![T12 — Filière inactive : 409](docs/captures/T12_filiere_inactive_409.png)

**T13 — Étudiant inexistant : 404**

![T13 — Étudiant inexistant : 404](docs/captures/T13_etudiant_absent_404.png)

</details>

<details>
<summary><strong>Jetons, refresh et signature</strong></summary>

**T14 — Refresh sur API métier : 401**

![T14 — Refresh sur API métier : 401](docs/captures/T14_refresh_401.png)

**T15 — Renouvellement : 200**

![T15 — Renouvellement : 200](docs/captures/T15_refresh_200.png)

**T16 — Jeton valide : 200**

![T16 — Jeton valide : 200](docs/captures/T16_jeton_valide_200.png)

**T16 — Signature altérée : 401**

![T16 — Signature altérée : 401](docs/captures/T16_jeton_altere_401.png)

</details>

<details>
<summary><strong>Propagation E1 et contrôles complémentaires</strong></summary>

**E1 — Mise à jour propagée**

![E1 — Mise à jour propagée](docs/captures/E1_propagation_200.png)

**E1 — Filière inactive dans la réponse**

![E1 — Filière inactive dans la réponse](docs/captures/E1_filiere_inactive_200.png)

**E1 — Événements Kafka CREATED, UPDATED et DELETED**

![E1 — Événements Kafka CREATED, UPDATED et DELETED](docs/captures/E1_kafka_trois_evenements.png)

**CNE déjà utilisé : 409**

![CNE déjà utilisé : 409](docs/captures/CNE_doublon_409.png)

**Filière non synchronisée : 409**

![Filière non synchronisée : 409](docs/captures/filiere_non_synchronisee_409.png)

</details>

Les autres captures sont disponibles dans [`docs/captures/`](docs/captures/).

---

## 14. Captures IntelliJ et environnement

<details>
<summary><strong>Structure des trois services</strong></summary>

**Packages du service Auth**

![Packages du service Auth](docs/captures/STRUCTURE_01_auth.png)

**Packages du service Étudiant**

![Packages du service Étudiant](docs/captures/STRUCTURE_02_etudiant.png)

**Packages du service Filière**

![Packages du service Filière](docs/captures/STRUCTURE_03_filiere.png)

</details>

<details>
<summary><strong>Code — Kafka et projection</strong></summary>

**Publication après commit SQL**

![Publication après commit SQL](docs/captures/CODE_01_kafka_publisher.png)

**Consommation et mise à jour de la projection**

![Consommation et mise à jour de la projection](docs/captures/CODE_02_kafka_consumer.png)

**Construction de la réponse enrichie**

![Construction de la réponse enrichie](docs/captures/CODE_05_etudiant_mapper.png)

**Création et contrôle du CNE**

![Création et contrôle du CNE](docs/captures/CODE_07_etudiant_creation.png)

**Projection et statut de la filière**

![Projection et statut de la filière](docs/captures/CODE_08_etudiant_projection.png)

</details>

<details>
<summary><strong>Code — JWT et sécurité</strong></summary>

**Claims JWT et signature RS256**

![Claims JWT et signature RS256](docs/captures/CODE_06_jwt_creation.png)

**Validation JWT et conversion des rôles**

![Validation JWT et conversion des rôles](docs/captures/CODE_03_jwt_validation.png)

**Règles d’accès et correction de /error**

![Règles d’accès et correction de /error](docs/captures/CODE_04_security_rules.png)

</details>

<details>
<summary><strong>Environnement et démarrage</strong></summary>

**Modules dans IntelliJ**

![Modules dans IntelliJ](docs/captures/C3_intellij_modules.png)

**Configuration Java 21**

![Configuration Java 21](docs/captures/C3_java21_intellij.png)

**Topic Kafka**

![Topic Kafka](docs/captures/kafka_topic.png)

**Démarrage Auth**

![Démarrage Auth](docs/captures/B8_auth_demarre.png)

**Démarrage Filière**

![Démarrage Filière](docs/captures/C7_filiere_demarre.png)

**Démarrage Étudiant**

![Démarrage Étudiant](docs/captures/D8_etudiant_demarre.png)

**Projection dans MySQL**

![Projection dans MySQL](docs/captures/projection_mysql.png)

</details>

---

## 15. Dépannage

| Symptôme | Cause probable | Vérification / solution |
|---|---|---|
| `401` sur API métier | Token absent, expiré, mauvaise audience/issuer, signature altérée, ou refresh token utilisé | Vérifier `Authorization: Bearer <accessToken>`, régénérer via login/refresh, vérifier issuer/JWKS |
| `403` sur liste/création | Utilisateur authentifié sans rôle `ADMIN` | Utiliser le compte `admin` ou ajuster la règle métier |
| `409 Filiere non synchronisee` | Projection absente dans `etudiant_db.filieres_snapshot` | Vérifier Kafka démarré, topic créé, `etudiant-service` actif, consumer group, puis consulter `sql/02_verifier_projection.sql` |
| `409 Filiere inactive` | Filière supprimée côté Filière, projection marquée inactive | Comportement attendu ; créer/réactiver via flux métier prévu si nécessaire |
| `409 CNE deja utilise` / `Code deja utilise` | Contrainte d'unicité métier | Utiliser une autre valeur |
| Auth ne démarre pas | Clés RSA absentes ou mauvais répertoire de travail | Générer les clés et lancer Auth avec `auth-service` comme working directory |
| Erreur JWKS côté métier | Auth non démarré ou mauvaise URL `security.jwks-uri` | Vérifier `http://localhost:9000/.well-known/jwks.json` |
| Kafka ne démarre pas | `log.dirs` invalide, stockage non formaté, UUID changé | Vérifier config KRaft ; ne reformater qu'un stockage neuf |
| Événement non consommé | Topic absent, mauvais bootstrap server, service étudiant arrêté | Vérifier topic, logs consumer, `group-id` |
| MySQL access denied | Utilisateur/mot de passe non alignés | Vérifier `sql/01_initialisation.sql` et `application.yml` |

---

## 16. Limites et améliorations

### Limites actuelles

- Comptes utilisateurs en mémoire dans Auth (pas de persistance utilisateurs).
- Pas de révocation réelle des JWT ; un token reste valide jusqu'à expiration.
- Pas de gateway API / discovery service / config server (hors périmètre du mini-projet).
- `ddl-auto: update` pratique en TP, mais risqué en production.
- Gestion d'erreurs Kafka simple (log) ; pas de Dead Letter Topic/retry policy avancée.
- Pas de tests automatisés intégrés (JUnit/Testcontainers) dans le dépôt.

### Améliorations possibles

- Ajouter Docker Compose pour MySQL, Kafka et les services.
- Ajouter Testcontainers + tests d'intégration (sécurité, Kafka, projection).
- Externaliser la configuration sensible (secrets, mots de passe) via variables d'environnement.
- Ajouter une politique de retry/DLT Kafka et idempotence explicite côté consumer.
- Ajouter un API Gateway et une observabilité (Prometheus/Grafana/OpenTelemetry).
- Migrer la gestion des utilisateurs vers une base dédiée ou un IdP complet.

---

## 17. Conclusion

Ce projet met en pratique une architecture microservices cohérente : séparation des responsabilités, sécurité stateless par JWT RS256, persistance par service, et communication asynchrone Kafka pour la synchronisation des filières. Le point clé est l'enrichissement des étudiants via une projection locale, qui évite le couplage synchrone entre services métier tout en illustrant les compromis de la cohérence éventuelle.
