# Modern Data Lakehouse

Architecture Big Data de bout en bout : **Kafka -> Spark Structured Streaming -> Delta Lake sur stockage objet (MinIO/S3) -> controle qualite -> deploiement cloud**.

## Architecture (medaillon)

```
Producteur --> Kafka --> Spark Streaming --> Bronze (brut)
                                              |  controle qualite
                                              v
                                          Silver (nettoye)  --> quarantine (rejets)
                                              |
                                              v
                                          Gold (agregats) --> Dashboard
```

## Etat d'avancement

- [x] Phase 1 : socle local (Kafka, MinIO, producteur)
- [ ] Phase 2 : Spark Streaming -> Bronze / Silver / Gold (Delta Lake)
- [ ] Phase 3 : controle qualite + quarantaine
- [ ] Phase 4 : deploiement cloud
- [ ] Phase 5 : dashboard, documentation, demo

## Demarrage rapide

```bash
cp .env.example .env
docker compose up -d --build
```

| Service | URL |
|---|---|
| Kafka UI | http://localhost:8080 |
| MinIO Console | http://localhost:9001 (minioadmin / minioadmin123) |

> MinIO a retire ses images de Docker Hub et quay.io : l image est compilee depuis les sources (premier build : quelques minutes).

Verifier que les evenements arrivent : Kafka UI -> Topics -> `orders` -> Messages.
Arreter : `docker compose down` (ajouter `-v` pour effacer les donnees).
