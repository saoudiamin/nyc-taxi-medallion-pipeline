# 🚕 NYC TLC Yellow Taxi — Pipeline ETL & Data Warehouse (Medallion)

Pipeline Data Engineering complet et automatisé de bout en bout pour le traitement, la modélisation et la visualisation des données **NYC TLC Yellow Taxi** (~2,8 millions de trajets nettoyés), orchestré avec **Apache Airflow** sous **Docker**.

---

## 🏗️ Architecture Medallion

```text
[Fichiers CSV Raw]
        │
        ▼ (Talend Open Studio — Nettoyage & Dédoublonnage)
[Bronze : public.nyc_taxi_dw]
        │
        ▼ (Airflow + Python/SQL — Modélisation en Étoile)
[Silver : Schéma dwh (fact_trips + dim_vendor, dim_zone, dim_payment, dim_ratecode)]
        │
        ▼ (Vues SQL Analytiques)
[Gold : Schéma datamart (vw_kpi_global, vw_hourly_demand, vw_zone_performance, vw_payment_and_rates)]
        │
        ▼
[Dashboard BI : Tableau]
```

---

## 🛠️ Stack Technique

* **ETL & Nettoyage :** Talend Open Studio
* **Base de données & DWH :** PostgreSQL (pgAdmin)
* **Orchestration :** Apache Airflow & Python (`psycopg2`)
* **Conteneurisation :** Docker Desktop & Docker Compose
* **Visualisation BI :** Tableau

---

## 📁 Structure du Projet

```text
├── dags/
│   └── nyc_taxi_pipeline.py      # DAG Airflow (4 tâches automatisées)
├── sql/
│   └── nyc_taxi_medallion.sql    # Création DWH (Silver), chargement & Vues (Gold)
├── TABLEAU/
│   └── nyc_taxi_dashboard.twbx   # Tableau de bord analytique
├── SCRIPTS/                      # Scripts utilitaires Python
├── NOTBOOK/                      # Notebooks d'exploration des données
├── images/
│   └── talend_job.png            # Capture du job Talend ETL
├── docker-compose.yaml           # Configuration des services Airflow
├── Dockerfile                    # Image Airflow personnalisée
├── requirements.txt              # Dépendances Python
└── .gitignore
```

---

## 🔄 Flux ETL & Orchestration

### 1. Nettoyage & Chargement Bronze (Talend)
Le job Talend effectue la jointure entre les trajets et les zones géographiques (`taxi_zone_lookup`), filtre les anomalies, supprime les doublons (`tUniqRow`) et charge les données propres dans `public.nyc_taxi_dw`.

![Job Talend ETL](images/talend_job.png)

### 2. Orchestration Airflow (`nyc_taxi_pipeline`)
Le DAG exécute automatiquement les 4 étapes suivantes :
1. **`verifier_fichier_raw`** : Vérifie la présence des fichiers sources dans `/opt/airflow/data/raw`.
2. **`run_talend_etl`** : Exécute le job Talend compilé (`.sh`) pour alimenter la couche **Bronze**.
3. **`load_dwh_silver`** : Alimente le modèle en étoile (`dwh.fact_trips` et les 4 dimensions) de manière idempotente (`TRUNCATE` + `ON CONFLICT DO NOTHING`).
4. **`verifier_datamart`** : Contrôle les vues analytiques de la couche **Gold** destinées à Tableau.

---

## 🚀 Lancer le Projet en Local

1. **Démarrer Airflow avec Docker :**
   ```bash
   docker compose up -d
   ```
2. **Accéder à l'interface Airflow :**
   Ouvrir `http://localhost:8080` et déclencher le DAG **`nyc_taxi_pipeline`**.
3. **Visualiser les résultats :**
   Ouvrir le fichier dans `TABLEAU/` et actualiser la connexion PostgreSQL.

---

## 👤 Auteur
**Mohamed Amin Saoudi**