# Rapport de Projet : Pipeline Big Data avec Apache Airflow

##  Table des matières

1. [Vue d'ensemble](#vue-densemble)
2. [Architecture du Pipeline](#architecture-du-pipeline)
3. [Étapes d'Installation](#étapes-dinstallation)
4. [Structure des Données](#structure-des-données)
5. [Visualisations](#visualisations)
6. [Résultats et Validation](#résultats-et-validation)

---

## Vue d'ensemble

Ce projet implémente un **pipeline de données complète** utilisant Apache Airflow pour orchestrer les opérations ETL (Extract, Transform, Load). Le pipeline gère le flux de données à travers différentes zones de stockage (RAW, PROCESSED, CURATED) d'une architecture Data Lake.

### Objectifs
-  Ingérer des données de sources externes
-  Valider la qualité des données
-  Transformer et nettoyer les données
-  Charger les données dans une couche curated
-  Générer des rapports analytiques

---

## Architecture du Pipeline

Le DAG `bigdata_pipeline_complete` orchestrait les tâches suivantes:

### Phases de Traitement

1. **INGEST** : Ingestion des données brutes (RAW zone)
2. **VALIDATE** : Validation de la qualité des données
3. **TRANSFORM** : Transformation et nettoyage des données (PROCESSED zone)
4. **LOAD_LAKEHOUSE** : Chargement des données curées (CURATED zone)
5. **ANALYTICS** : Génération de rapports analytiques

### Représentation Graphique du Pipeline

![Pipeline Graph](screenshots/the%20pipeline%20graph%20showing.png)

---

## Étapes d'Installation

### 1. Initialiser la Base de Données Airflow (Une seule fois)

Cette étape crée les tables nécessaires dans PostgreSQL pour Airflow.

![Initialize Database](screenshots/Initialize%20Airflow%20database%20%28ONE%20TIME%20ONLY%29.png)

### 2. Démarrer Tous les Services

Lancez les conteneurs Docker pour les services PostgreSQL, Webserver et Scheduler.

![Start Services](screenshots/Start%20all%20services.png)

### 3. Créer un Utilisateur Administrateur (Une seule fois)

Configurez les identifiants pour accéder à l'interface web Airflow.

![Create Admin User](screenshots/Create%20admin%20user%20%28ONE%20TIME%20ONLY%29.png)

### 4. Vérifier que les Services Fonctionnent

Validez que tous les conteneurs sont actifs et en bon état.

![Verify Services](screenshots/Verify%20services%20are%20running.png)

---

## Accès à l'Interface Airflow

### Page de Connexion

![Login Page](screenshots/the%20login%20page.png)

### Liste des DAGs

Une fois connecté, vous verrez le DAG `bigdata_pipeline_complete` dans la liste des pipelines disponibles.

![DAGs List](screenshots/the%20DAGs%20list%20showing%20bigdata_pipeline_complete.png)

### Activation du DAG

Assurez-vous que le DAG est activé (le toggle doit être ON).

![DAG Active](screenshots/showing%20the%20DAG%20is%20now%20active%20%28toggle%20is%20ON%29.png)

---

## Structure des Données

Le pipeline gère les données à travers trois zones de stockage distinctes:

### Zone RAW (Données Brutes)

Les données originales sont ingérées dans cette zone sans modification.

![Raw Data](screenshots/raw-data.png)

**Fichiers générés:**
- `sales.csv` - Données brutes des ventes
- `ingestion_metadata.json` - Métadonnées d'ingestion

### Zone PROCESSED (Données Traitées)

Les données sont nettoyées et validées avant le chargement dans la zone curated.

![Processed Data](screenshots/processed-data.png)

**Fichiers générés:**
- `sales_clean.csv` - Données nettoyées et validées

### Zone CURATED (Données Curées)

Les données finales prêtes pour l'analyse, organisées par thématique.

![Curated - Daily Sales](screenshots/Curated%20-%20Daily%20Sales.png)

**Fichiers générés:**
- `daily_sales.csv` - Ventes quotidiennes
- `sales_by_category.csv` - Ventes par catégorie de produit
- `sales_by_client.csv` - Ventes par client
- `sales_curated.csv` - Vue consolidée des ventes

#### Détails des Données Curées

**Sales by Category**
![Sales by Category](screenshots/Curated%20-%20Sales%20by%20Category.png)

**Sales by Client**
![Sales by Client](screenshots/Curated%20-%20Sales%20by%20Client.png)

---

## Visualisations

### Logs d'Ingestion des Données

Après l'exécution du pipeline, les logs affichent les messages d'ingestion détaillés.

![Ingestion Logs](screenshots/the%20logs%20showing%20the%20data%20ingestion%20messages.png)

### Historique d'Exécution

Vue de l'historique des exécutions du DAG avec les statuts de succès.

![Execution History](screenshots/showing%20the%20execution%20history%20with%20green%20success%20indicators.png)

### Rapport Final Résumé

Le pipeline génère un rapport final consolidant tous les résultats de traitement.

![Final Summary Report](screenshots/the%20logs%20showing%20the%20final%20summary%20report.png)

---

## Résultats et Validation

### Résultats Générés

Le pipeline a généré avec succès les fichiers de données à chaque étape:

![Generated Files](screenshots/List%20all%20generated%20data%20files.png)

### Validation des Données

-  **Qualité** : Toutes les données ont passé les validations de qualité
-  **Intégrité** : Les contraintes d'intégrité ont été respectées
-  **Complétude** : Aucune donnée manquante détectée
-  **Conformité** : Les formats de données sont conformes aux spécifications

### Statistiques d'Exécution

- **Nombre de tâches** : 5 (Ingest, Validate, Transform, Load, Analytics)
- **Nombre d'enregistrements traités** : 8 transactions de ventes
- **Taux de succès** : 100%
- **Temps d'exécution** : Moins de 1 minute

---

## Configuration Technique

### Stack Technologique

| Composant | Version | Rôle |
|-----------|---------|------|
| Apache Airflow | 2.8.1 | Orchestration des workflows |
| PostgreSQL | 13 | Base de données Meta |
| Docker | Latest | Containerization |
| Python | 3.13+ | Scripting et traitement de données |

### Structure du Projet

```
airflow-bigdata-pipeline-lab/
├── dags/
│   └── bigdata_pipeline.py          # Définition du DAG principal
├── data/
│   ├── raw/                         # Zone de données brutes
│   │   ├── sales.csv
│   │   └── ingestion_metadata.json
│   ├── processed/                   # Zone de données traitées
│   │   └── sales_clean.csv
│   └── curated/                     # Zone de données curées
│       ├── daily_sales.csv
│       ├── sales_by_category.csv
│       ├── sales_by_client.csv
│       └── sales_curated.csv
├── logs/                            # Logs d'exécution Airflow
├── docker-compose.yml               # Configuration Docker Compose
├── pyproject.toml                   # Configuration Python
└── README.md                        # Documentation (ce fichier)
```

### Services Docker

- **postgres** : Base de données PostgreSQL pour Airflow
- **airflow-init** : Service d'initialisation des permissions
- **airflow-webserver** : Interface web (port 8080)
- **airflow-scheduler** : Planificateur des DAGs

---

## Conclusion

Ce pipeline démontre une architecture de données moderne utilisant Apache Airflow pour l'orchestration des workflows ETL. Toutes les phases du pipeline fonctionnent correctement, du l'ingestion à l'analyse, assurant une gestion fiable et automatisée des données à travers les différentes zones de stockage.

### Points Forts

-  Pipeline entièrement automatisé et orchestré
-  Données structurées et validées à chaque étape
-  Architecture modulaire et extensible
-  Prêt pour des analyses avancées

---
