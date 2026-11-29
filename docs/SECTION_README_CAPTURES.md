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
