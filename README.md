# Modern Data Lakehouse

![CI](https://github.com/2SMT-ai/modern-data-lakehouse/actions/workflows/ci.yml/badge.svg)

Architecture Big Data de bout en bout : **Kafka -> Spark Structured Streaming -> Delta Lake sur stockage objet (MinIO/S3) -> controle qualite -> deploiement cloud**.

## Architecture

```mermaid
flowchart LR
    P[Producteur<br/>commandes simulees] --> K[(Kafka<br/>topic orders)]
    K --> B[Spark Streaming<br/>Bronze]
    B --> S[Spark Streaming<br/>controle qualite + Silver]
    S --> G[Spark batch<br/>Gold]
    S -. rejets .-> Q[(Quarantaine)]
    subgraph MinIO / S3 - Delta Lake
      B1[(bronze)]
      S1[(silver)]
      G1[(gold)]
      Q
    end
    B --> B1
    S --> S1
    G --> G1
    A{{Airflow}} -. planifie .-> G
    A -. surveille .-> G1
    A -. maintenance .-> S1
```

## Architecture (medaillon)

```
Producteur --> Kafka --> Spark Streaming --> Bronze (brut)
                                              |  controle qualite (phase 3)
                                              v
                                          Silver (type, dedoublonne) --> quarantine (rejets)
                                              |
                                              v
                                          Gold (agregats) --> Dashboard
```

## Etat d'avancement

- [x] Phase 1 : socle local (Kafka, MinIO, producteur)
- [x] Phase 2 : Spark Streaming -> Bronze / Silver / Gold (Delta Lake)
- [x] Phase 3 : controle qualite + quarantaine
- [x] Phase 4a : orchestration Airflow (3 DAGs)
- [x] Phase 4b : validation cloud sans frais (CI GitHub + Codespaces) ; Terraform AWS fourni mais non deploye (budget)
- [ ] Phase 5 : dashboard, documentation, demo

## Demarrage rapide

```bash
cp .env.example .env
docker compose up -d --build        # Kafka, MinIO, producteur, Spark Bronze + Silver
docker compose run --rm spark-gold  # calcule les tables Gold (a relancer pour rafraichir)
docker compose run --rm spark-inspect  # compte les lignes de chaque couche, time travel
```

### Phase 3 : qualite des donnees

```bash
docker compose logs -f spark-silver                       # une ligne par batch : lus / acceptes / quarantaine / doublons
docker compose run --rm -T spark-quality > docs/quality_report.md   # rapport Markdown
docker compose run --rm spark-tests                       # tests unitaires des regles
```

Rejouer Silver depuis Bronze apres un changement de regles (Bronze n'est jamais modifie) :

```bash
docker compose stop spark-silver
docker compose run --rm reset-derived    # vide silver, gold et quarantine
docker compose up -d spark-silver
```

### Phase 4a : orchestration Airflow

```bash
docker compose --profile orchestration up -d --build   # Postgres + Airflow (premier build : plusieurs minutes)
```

Interface : http://localhost:8081 (admin / admin - usage local uniquement).

| DAG | Frequence | Role |
|---|---|---|
| `gold_refresh` | toutes les 15 min | recalcule les agregats Gold depuis Silver |
| `quality_monitoring` | toutes les 30 min | portail qualite (fraicheur + taux de rejet) puis rapport |
| `delta_maintenance` | quotidien | OPTIMIZE + VACUUM de toutes les tables Delta |

Bronze et Silver restent des jobs streaming permanents (conteneurs `spark-bronze` / `spark-silver`) ;
Airflow orchestre les traitements batch, la surveillance et la maintenance.

### Phase 4b : validation dans le cloud, sans frais

- **CI GitHub Actions** (gratuite pour un depot public) : a chaque `push`, elle lance les tests, valide les fichiers
  Docker Compose et Terraform, puis **demarre le pipeline complet** (Kafka, Spark, Delta, MinIO), le laisse tourner
  et verifie les garanties du lakehouse : aucun doublon, aucune donnee invalide en Silver, rejets en quarantaine,
  tables Gold remplies (`spark/jobs/e2e_check.py`).
- **GitHub Codespaces** : ouvrir le depot > *Code* > *Codespaces* > *Create* lance une machine cloud (4 coeurs, 16 Go)
  avec Docker ; puis `docker compose up -d --build`. Quota gratuit mensuel inclus dans le compte personnel.
- **Infrastructure as code AWS** : Terraform pret dans [infra/](infra/README.md) (S3, DynamoDB, IAM, EC2, budget),
  valide en CI mais **non deploye** faute de budget.

### Infrastructure AWS (Terraform, non deployee)

Infrastructure as code (Terraform) : buckets S3 chiffres, verrou DynamoDB pour Delta Lake, role IAM au moindre privilege,
instance EC2 sans port ouvert, alerte de budget et arret automatique. Guide pas a pas : [infra/README.md](infra/README.md).

| Service | URL |
|---|---|
| Kafka UI | http://localhost:8080 |
| MinIO Console | http://localhost:9001 (minioadmin / minioadmin123) |
| Spark UI Bronze | http://localhost:4040 |
| Spark UI Silver | http://localhost:4041 |
| Airflow | http://localhost:8081 |

> MinIO a retire ses images de Docker Hub et quay.io : l'image est compilee depuis les sources (premier build : quelques minutes).

Arreter : `docker compose down` (ajouter `-v` pour effacer les donnees).
