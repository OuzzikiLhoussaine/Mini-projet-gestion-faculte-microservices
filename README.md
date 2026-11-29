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
3. [Technologies et organisation](#3-technologies-et-organisation)
4. [Fonctionnement des services](#4-fonctionnement-des-services)
5. [Sécurité et autorisations](#5-sécurité-et-autorisations)
6. [Installation et démarrage](#6-installation-et-démarrage)
7. [API et exemples de requêtes](#7-api-et-exemples-de-requêtes)
8. [Tests et résultats](#8-tests-et-résultats)
9. [Captures des tests Postman](#9-captures-des-tests-postman)
10. [Captures IntelliJ et environnement](#10-captures-intellij-et-environnement)
11. [Difficultés, limites et améliorations](#11-difficultés-limites-et-améliorations)
12. [Conclusion](#12-conclusion)

## 1. Contexte et objectifs

Ce mini-projet individuel reprend le TP3 « Atelier Microservices, Kafka et sécurité OAuth2 / JWT — Gestion de Faculté : Étudiant & Filière ». Il met en place une application pédagogique composée de trois services autonomes. Le service Filière gère les formations ; le service Étudiant gère les inscriptions ; le service Auth délivre les jetons utilisés pour protéger les API.

Les objectifs sont de :

- séparer les responsabilités et les données des services métier ;
- protéger les API avec des jetons JWT signés en RSA et appliquer des règles selon les rôles ;
- propager les changements de filières de manière asynchrone avec Kafka ;
- construire une réponse Étudiant enrichie à partir d'une projection locale, sans appel REST entre les deux services métier ;
- valider le fonctionnement et les erreurs à l'aide de tests Postman.

> **Périmètre pédagogique :** le service Auth est une implémentation simplifiée du TP utilisant des JWT et des mécanismes Spring Security OAuth2 Resource Server ; ce n'est pas un serveur OAuth2 complet destiné à la production.

## 2. Architecture générale

![Schéma des services, de Kafka et des bases de données](docs/captures/architecture_microservices.png)

| Composant | Port | Responsabilité |
|---|---:|---|
| `auth-service` | 9000 | Authentification, création et renouvellement des jetons, publication de la clé publique via JWKS |
| `filiere-service` | 8081 | Gestion des filières et publication des événements Kafka |
| `etudiant-service` | 8082 | Gestion des étudiants et maintien d'une projection locale des filières |
| Kafka / KRaft | 9092 / 9093 | Transport des événements / contrôleur local |
| MySQL | 3306 | Stockage séparé dans `filiere_db` et `etudiant_db` |

**Flux métier.** Après validation d'une transaction SQL dans Filière, un événement `CREATED`, `UPDATED` ou `DELETED` est publié dans le topic `faculte.filieres.v1` avec l'identifiant de la filière comme clé. Étudiant consomme cet événement et met à jour `filieres_snapshot`. Lors d'une lecture, il utilise cette projection pour enrichir la réponse.

La synchronisation est **asynchrone** : la projection peut être temporairement en retard. Aucune requête HTTP directe entre les services métier n'est nécessaire pour l'enrichissement.

## 3. Technologies et organisation

| Technologie | Utilisation |
|---|---|
| Java 21 et Maven Wrapper | Langage et compilation multimodule |
| Spring Boot 3.5.16 | Développement des trois services |
| Spring Security et OAuth2 Resource Server | Validation des JWT et contrôle d'accès |
| Spring Data JPA / Hibernate | Persistance dans MySQL |
| Apache Kafka 3.9.1, Scala 2.13, KRaft | Communication par événements |
| MySQL 8 | Bases de données métier |
| springdoc-openapi 2.8.17 | Documentation Swagger des API métier |
| IntelliJ IDEA et Postman | Développement et tests manuels |

> L'énoncé mentionne Spring Boot 4.2.0 dans ses prérequis, mais ses POM utilisent 3.5.16. Ce projet suit la version des POM.

```text
.
├── auth-service/              # Authentification et clés locales
├── filiere-service/           # API Filière et producteur Kafka
├── etudiant-service/          # API Étudiant et consommateur Kafka
├── sql/                       # Initialisation et vérification de la projection
├── .run/                      # Configurations de lancement IntelliJ
├── docs/captures/             # Diagramme et captures des tests et du code
├── pom.xml                    # Projet Maven parent
├── mvnw                       # Maven Wrapper (Linux)
└── mvnw.cmd                   # Maven Wrapper (Windows)
```

Les clés RSA générées localement et les répertoires de compilation ne doivent pas être versionnés. Le dossier `auth-service/keys/` n'est pas fourni dans le dépôt.

## 4. Fonctionnement des services

### 4.1 Authentification — `auth-service`

Après vérification des identifiants, le service retourne un access token et un refresh token. Le JWT est signé avec une clé privée RSA et la clé publique est exposée par le point JWKS. Les services métier récupèrent la clé publique pour vérifier la signature sans disposer de la clé privée.

### 4.2 Filières — `filiere-service`

Le service expose les opérations CRUD et stocke les filières dans `filiere_db`. Après le commit, `FiliereEventPublisher` publie l'événement approprié. Un code de filière déjà utilisé provoque un conflit HTTP `409`.

### 4.3 Étudiants — `etudiant-service`

Le service stocke les étudiants dans `etudiant_db`. Le groupe de consommation `etudiant-filiere-projection` maintient la table `filieres_snapshot` : les événements `CREATED` et `UPDATED` créent ou actualisent la projection ; `DELETED` marque la filière inactive afin de conserver l'historique. Un CNE déjà utilisé, une filière absente de la projection ou inactive entraîne `409` lors de l'inscription.

## 5. Sécurité et autorisations

| Élément | Valeur / comportement |
|---|---|
| Signature | RSA, algorithme `RS256`, `kid=faculte-key-1` |
| Émetteur (`iss`) | `http://localhost:9000` |
| Audience (`aud`) | `faculte-api` |
| Access token | Type `access`, durée de 15 minutes, destiné aux API métier |
| Refresh token | Type `refresh`, durée de 7 jours, destiné au renouvellement auprès d'Auth |
| Rôles | Claim `roles`, converti en autorités avec le préfixe `ROLE_` |
| Vérifications | Signature, émetteur, expiration, audience et type du jeton |

| Compte de démonstration | Mot de passe | Rôles |
|---|---|---|
| `admin` | `admin123` | ADMIN et USER |
| `user` | `user123` | USER |

Un utilisateur authentifié peut consulter une ressource par identifiant. Les listes et les opérations de création, modification et suppression sont réservées à ADMIN. Un jeton absent, invalide, expiré ou d'un type non autorisé entraîne `401` ; un utilisateur authentifié sans le rôle nécessaire reçoit `403`.

> Les comptes, mots de passe et connexions locales en clair sont réservés au TP. Ne jamais publier de jetons actifs ni de clé privée. Une nouvelle connexion ne révoque pas automatiquement les anciens jetons.

## 6. Installation et démarrage

### 6.1 Prérequis

Java 21, MySQL 8, Kafka 3.9.1 (archive `kafka_2.13-3.9.1.tgz`), IntelliJ IDEA et Postman. Les ports `3306`, `9000`, `8081`, `8082`, `9092` et `9093` doivent être disponibles. Le Maven Wrapper télécharge Maven si nécessaire.

### 6.2 Ubuntu

**1. Java et MySQL**

```bash
sudo apt update
sudo apt install openjdk-21-jdk mysql-server
java -version
sudo systemctl enable --now mysql
sudo mysql < sql/01_initialisation.sql
```

Exécuter les commandes du projet depuis sa racine. Le script crée les bases et le compte local `faculte` / `faculte123`. Une politique MySQL stricte peut refuser ce mot de passe pédagogique : adapter la configuration ou les identifiants pour l'environnement concerné, puis rétablir toute politique temporairement modifiée.

**2. Kafka en mode KRaft**

Télécharger l'archive officielle depuis [Apache Kafka 3.9.1](https://archive.apache.org/dist/kafka/3.9.1/) et l'extraire dans `~/kafka`. Dans `~/kafka/config/kraft/server.properties`, reprendre la configuration KRaft de l'énoncé, notamment `node.id=1`, le broker `localhost:9092` et le contrôleur `localhost:9093`. Choisir un `log.dirs` persistant hors de `/tmp`, par exemple `/home/<utilisateur>/kafka-data/kraft-logs`.

**Uniquement lors de la première installation, sur un stockage neuf :**

```bash
cd ~/kafka
UUID_KAFKA=$(bin/kafka-storage.sh random-uuid)
echo "$UUID_KAFKA"
bin/kafka-storage.sh format -t "$UUID_KAFKA" -c config/kraft/server.properties
```

> Ne pas reformater un stockage Kafka existant et ne pas changer son UUID lors des redémarrages.

Démarrer Kafka dans un terminal, et le laisser ouvert :

```bash
cd ~/kafka
bin/kafka-server-start.sh config/kraft/server.properties
```

Dans un autre terminal, créer puis vérifier le topic :

```bash
cd ~/kafka
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic faculte.filieres.v1 --partitions 1 --replication-factor 1
bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe \
  --topic faculte.filieres.v1
```

**3. Compiler et générer les clés**

Depuis la racine du projet :

```bash
chmod +x mvnw
./mvnw clean package
```

Dans IntelliJ, ouvrir le `pom.xml` racine comme projet Maven et sélectionner le JDK 21. Exécuter la configuration **Generer cles RSA** uniquement si la paire n'existe pas encore, avec `auth-service` comme répertoire de travail. Le générateur écrit dans `auth-service/keys/` et **écrase les fichiers existants** ; une nouvelle paire invalide les jetons signés avec l'ancienne clé. Ne pas partager `private.pem`.

### 6.3 Windows

Installer Java 21, MySQL 8, IntelliJ IDEA et Postman. Exécuter `sql/01_initialisation.sql` avec un compte administrateur MySQL. Extraire Kafka 3.9.1 dans `C:\kafka`, puis configurer `config\kraft\server.properties` suivant l'énoncé, avec par exemple `log.dirs=C:/kafka-data/kraft-logs`. Depuis `C:\kafka`, utiliser les scripts du dossier `bin\windows\` : `kafka-storage.bat` pour le formatage **initial uniquement**, `kafka-server-start.bat` pour démarrer le broker et `kafka-topics.bat` pour créer le même topic. Compiler depuis la racine :

```bat
mvnw.cmd clean package
```

Générer les clés une seule fois avec IntelliJ, puis suivre le même ordre de démarrage. Les commandes détaillées figurent dans la partie A de l'énoncé.

### 6.4 Ordre de lancement

1. Démarrer MySQL et **Kafka**, puis vérifier le topic.
2. Démarrer **Auth service** sur `9000`, après génération initiale des clés.
3. Démarrer **Filiere service** sur `8081`.
4. Démarrer **Etudiant service** sur `8082` et attendre la synchronisation.
5. Utiliser Postman et consulter, si nécessaire, `sql/02_verifier_projection.sql`.

Les configurations de lancement IntelliJ sont fournies dans `.run/`. Pour Auth, vérifier que le répertoire de travail est `auth-service` afin que `keys/private.pem` et `keys/public.pem` soient trouvés.

## 7. API et exemples de requêtes

| Méthode | Adresse | Accès | Fonction |
|---|---|---|---|
| POST | `:9000/api/auth/login` | Public | Obtenir les jetons |
| POST | `:9000/api/auth/refresh` | Public | Renouveler les jetons avec un refresh valide |
| GET | `:9000/.well-known/jwks.json` | Public | Consulter la clé publique |
| GET | `:8081/api/filieres/{id}` | USER ou ADMIN | Lire une filière |
| GET | `:8081/api/filieres` | ADMIN | Lister les filières |
| POST / PUT / DELETE | `:8081/api/filieres[/{id}]` | ADMIN | Créer / modifier / supprimer une filière |
| GET | `:8082/api/etudiants/{id}` | USER ou ADMIN | Lire un étudiant enrichi |
| GET | `:8082/api/etudiants` | ADMIN | Lister les étudiants |
| POST / PUT / DELETE | `:8082/api/etudiants[/{id}]` | ADMIN | Créer / modifier / supprimer un étudiant |

Les adresses sont relatives à `http://localhost` ; `[/{id}]` signifie que l'identifiant est utilisé pour PUT et DELETE, pas pour POST. Les API métier attendent `Authorization: Bearer <accessToken>`. Pour un corps JSON, ajouter `Content-Type: application/json`.

**Connexion :** `POST http://localhost:9000/api/auth/login`

```json
{"username":"admin","password":"admin123"}
```

**Création d'une filière :** `POST http://localhost:8081/api/filieres`, avec un access token ADMIN :

```json
{"code":"DCC","libelle":"DevOps et Cloud Computing"}
```

**Création d'un étudiant :** `POST http://localhost:8082/api/etudiants`, avec un access token ADMIN, après propagation de la filière ; remplacer `filiereId` par l'identifiant retourné :

```json
{"nom":"EXEMPLE","prenom":"Ali","cne":"P123456789","filiereId":1}
```

**Renouvellement :** `POST http://localhost:9000/api/auth/refresh`, avec `Content-Type: application/json` :

```json
{"refreshToken":"<refreshToken>"}
```

Les valeurs entre chevrons sont des indications à remplacer localement, jamais des jetons à publier. Les exemples sont indépendants des données réelles et peuvent nécessiter des valeurs uniques.

Documentation interactive : [Swagger Filière](http://localhost:8081/swagger-ui/index.html) · [Swagger Étudiant](http://localhost:8082/swagger-ui/index.html).

## 8. Tests et résultats

Les tests ci-dessous ont été réalisés localement avec Postman. Les codes observés correspondent aux résultats attendus du TP ; les captures figurent dans la section suivante. Des tests HTTP distincts ont également été réalisés en sandbox (`docs/resultats-sandbox.txt`).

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

1. Créer une filière et constater `CREATED`, puis sa présence dans la projection.
2. Créer un étudiant rattaché et lire sa réponse enrichie.
3. Modifier la filière : `UPDATED` actualise la projection et le libellé dans la réponse Étudiant.
4. Supprimer la filière : `DELETED` marque la projection `active=false` ; l'historique reste consultable.
5. Vérifier qu'une nouvelle inscription sur cette filière est refusée avec `409`.

Des contrôles supplémentaires ont montré le refus d'un CNE déjà utilisé et d'une filière non synchronisée (`409`).

## 9. Captures des tests Postman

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

Les autres captures et leur suivi sont disponibles dans [`docs/captures/`](docs/captures/) et [`docs/SUIVI_CAPTURES.md`](docs/SUIVI_CAPTURES.md).

## 10. Captures IntelliJ et environnement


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

