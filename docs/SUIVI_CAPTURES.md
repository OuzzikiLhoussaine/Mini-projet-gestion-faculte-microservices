# Suivi des captures

Cinquante captures personnelles reçues à ce stade. Les captures Postman sont classées avant celles d'IntelliJ. Ne pas inclure de jetons JWT ou de clés privées dans le dépôt ; les jetons des captures de connexion ont été masqués avant enregistrement.

| Nom | Contenu | Statut |
|---|---|---|
| T01_admin_login_200.png | Connexion administrateur, jetons masqués | Reçue et enregistrée dans docs/captures/ |
| T02_login_invalide_401.png | Connexion avec mot de passe incorrect | Reçue et enregistrée dans docs/captures/ |
| T03_sans_token_401.png | Lecture de filière sans authentification | Reçue et enregistrée dans docs/captures/ |
| T04_user_filiere_200.png | Lecture d’une filière par USER | Reçue et enregistrée dans docs/captures/ |
| B8_jwks_200.png | JWKS public | Reçue et enregistrée dans docs/captures/ |
| B8_user_login_200.png | Connexion USER, jetons masqués | Reçue et enregistrée dans docs/captures/ |
| B8_access_sur_refresh_401.png | Access token refusé sur refresh, jeton masqué | Reçue et enregistrée dans docs/captures/ |
| T05_user_403.png | Liste des filières interdite à USER | Reçue et enregistrée dans docs/captures/ |
| T06_user_creation_403.png | Création de filière interdite à USER | Reçue et enregistrée dans docs/captures/ |
| T07_creation_filiere_201.png | Création de la filière DCC | Reçue et enregistrée dans docs/captures/ |
| T08_filiere_doublon_409.png | Code de filière en double | Reçue et enregistrée dans docs/captures/ |
| D9_creation_etudiant_201.png | Création d’étudiant et filière imbriquée | Reçue et enregistrée dans docs/captures/ ; CNE conservé à la demande de l’étudiant |
| CNE_filiere_test_201.png | Création de la filière de test CNE | Reçue et enregistrée dans docs/captures/ |
| CNE_doublon_409.png | CNE dupliqué refusé sur filière active | Reçue ; CNE conservé à la demande de l’étudiant |
| filiere_non_synchronisee_409.png | Filière absente de la projection | Reçue et enregistrée dans docs/captures/ |
| T09_etudiant_enrichi_200.png | Étudiant avec filière imbriquée | Reçue et enregistrée dans docs/captures/ ; CNE conservé à la demande de l’étudiant |
| T10_filiere_modifiee_200.png | Mise à jour de la filière | Reçue et enregistrée dans docs/captures/ |
| T11_filiere_supprimee_204.png | Suppression de la filière | Reçue et enregistrée dans docs/captures/ |
| T12_filiere_inactive_409.png | Inscription refusée sur filière inactive | Reçue et enregistrée dans docs/captures/ |
| T13_etudiant_absent_404.png | Étudiant inexistant | Reçue et enregistrée dans docs/captures/ |
| E1_filiere_inactive_200.png | Historique de l’étudiant avec filière inactive | Reçue ; CNE conservé à la demande de l’étudiant |
| E1_propagation_200.png | Libellé actualisé dans la réponse Étudiant | Reçue ; CNE conservé à la demande de l’étudiant |
| E1_propagation_user_200.png | Libellé actualisé avec jeton USER | Reçue ; CNE conservé à la demande de l’étudiant |
| T14_refresh_401.png | Refresh token refusé par une API métier | Reçue et enregistrée dans docs/captures/ |
| T15_refresh_200.png | Renouvellement du jeton, jetons masqués | Reçue et enregistrée dans docs/captures/ |
| T16_jeton_valide_200.png | Vérification du jeton valide avant altération | Reçue ; CNE conservé à la demande de l’étudiant |
| T16_jeton_altere_401.png | Jeton altéré refusé | Reçue ; altération de la signature confirmée par l’étudiant |
| A1_uuid.png | Identifiant Kafka KRaft | Reçue et enregistrée dans docs/captures/ |
| kafka_topic.png | Description du topic | Reçue et enregistrée dans docs/captures/ |
| C8_evenement_created.png | Événement Kafka CREATED pour DCC | Reçue et enregistrée dans docs/captures/ |
| T10_kafka_updated.png | Événements Kafka CREATED et UPDATED | Reçue et enregistrée dans docs/captures/ |
| E1_kafka_trois_evenements.png | Événements CREATED, UPDATED et DELETED | Reçue et enregistrée dans docs/captures/ |
| projection_mysql.png | Projection filieres_snapshot, identifiant masqué | Reçue et enregistrée dans docs/captures/ |
| CNE_projection_active.png | Filière de test synchronisée et active | Reçue et enregistrée dans docs/captures/ |
| C3_intellij_modules.png | Trois modules ouverts dans IntelliJ | Reçue et enregistrée dans docs/captures/ |
| C3_java21_intellij.png | SDK Java 21 dans IntelliJ | Reçue et enregistrée dans docs/captures/ |
| B8_auth_demarre.png | Service d’authentification démarré | Reçue et enregistrée dans docs/captures/ |
| C7_filiere_demarre.png | Service Filière démarré | Reçue et enregistrée dans docs/captures/ |
| D8_etudiant_demarre.png | Service Étudiant démarré | Reçue et enregistrée dans docs/captures/ |
| CODE_01_kafka_publisher.png | Publication Kafka après commit SQL | Reçue et enregistrée dans docs/captures/ |
| CODE_02_kafka_consumer.png | Consommation Kafka et mise à jour de la projection | Reçue et enregistrée dans docs/captures/ |
| CODE_03_jwt_validation.png | Validation JWT et conversion des rôles | Reçue et enregistrée dans docs/captures/ |
| CODE_04_security_rules.png | Règles d’accès et correction /error | Reçue et enregistrée dans docs/captures/ |
| CODE_05_etudiant_mapper.png | Construction de la réponse Étudiant enrichie | Reçue et enregistrée dans docs/captures/ |
| CODE_06_jwt_creation.png | Claims JWT et signature RS256 | Reçue et enregistrée dans docs/captures/ |
| CODE_07_etudiant_creation.png | Contrôle du CNE à la création | Reçue et enregistrée dans docs/captures/ |
| CODE_08_etudiant_projection.png | Vérification de la projection et du statut actif | Reçue et enregistrée dans docs/captures/ |
| STRUCTURE_01_auth.png | Arborescence du service Auth | Reçue et enregistrée dans docs/captures/ |
| STRUCTURE_02_etudiant.png | Arborescence du service Étudiant | Reçue et enregistrée dans docs/captures/ |
| STRUCTURE_03_filiere.png | Arborescence du service Filière | Reçue et enregistrée dans docs/captures/ |
| services_intellij.png | Services démarrés | À réaliser |
