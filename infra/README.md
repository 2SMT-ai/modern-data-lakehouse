# Deploiement AWS (phase 4b)

> **Statut** : code valide par la CI (`terraform fmt` et `terraform validate`), **non deploye** faute de budget.
> Les alternatives gratuites utilisees pour la demo sont decrites dans le README principal.

Terraform cree toute l'infrastructure ; `docker-compose.cloud.yml` lance le pipeline dessus.

```
 Ta machine --SSH (ton IP seulement)--> EC2 Ubuntu 24.04
                                         |-- Kafka, producteur
                                         |-- Spark Bronze + Silver (streaming)
                                         |-- Airflow (+ Postgres)
                                         '-- role IAM (aucune cle d'acces)
                                                |
                          .---------------------+--------------------.
                          v                                          v
        4 buckets S3 chiffres, non publics                 table DynamoDB (verrou Delta)
        bronze / silver / gold / quarantine
```

## Ce qui change par rapport au local

| Local | AWS | Pourquoi |
|---|---|---|
| MinIO | S3 reel | Meme API : seul `S3_ENDPOINT` change |
| Cles `minioadmin` | Role IAM de l'instance | Aucun secret dans le code ni dans Git |
| Ports ouverts | **Aucun** (SSH depuis ton IP seulement) | Interfaces via tunnel SSH |
| Ecriture Delta libre | Verrou **DynamoDB** | S3 n'arbitre pas deux ecritures simultanees sur une table |

## 1. Pre-requis (une seule fois)

1. **Compte AWS** avec carte bancaire. Les nouveaux comptes recoivent des credits (jusqu'a 200 $ au moment de la redaction) ;
   verifie dans la console si ton plan limite certains types d'instances : le plan gratuit peut imposer
   des restrictions, auquel cas passe au plan payant (les credits restent utilises en premier).
2. **Utilisateur IAM** dedie (jamais le compte root) : console AWS > IAM > Users > Create user,
   politique `AdministratorAccess` pour ce projet d'apprentissage, active le MFA, puis cree une cle d'acces.
3. **AWS CLI** :
   ```bash
   curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o awscliv2.zip
   unzip awscliv2.zip && sudo ./aws/install
   aws configure          # cle d'acces, cle secrete, region eu-west-1
   aws sts get-caller-identity   # doit afficher ton compte
   ```
4. **Terraform** (Linux Mint) :
   ```bash
   wget -O- https://apt.releases.hashicorp.com/gpg | sudo gpg --dearmor -o /usr/share/keyrings/hashicorp-archive-keyring.gpg
   echo "deb [signed-by=/usr/share/keyrings/hashicorp-archive-keyring.gpg] https://apt.releases.hashicorp.com $(grep -oP '(?<=UBUNTU_CODENAME=).*' /etc/os-release) main" | sudo tee /etc/apt/sources.list.d/hashicorp.list
   sudo apt update && sudo apt install terraform
   ```
5. **Cle SSH** : `ls ~/.ssh/id_ed25519.pub` ; sinon `ssh-keygen -t ed25519`.
6. Le depot GitHub doit etre **public** (l'instance le clone sans identifiants) et contenir `docker-compose.cloud.yml`.

## 2. Deployer

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars
nano terraform.tfvars          # ton IP (curl -s ifconfig.me) en /32, ton e-mail, ton budget

terraform init
terraform plan                 # LIS le plan : il liste ce qui sera cree
terraform apply                # tape yes
```

Compte **10 a 20 minutes** apres `apply` : l'instance installe Docker puis construit les images.

```bash
$(terraform output -raw bootstrap_log_hint)      # suivre l'installation ; attend "Lakehouse demarre"
```

## 3. Utiliser

```bash
$(terraform output -raw tunnel_command)           # laisse ce terminal ouvert
terraform output -raw airflow_password            # mot de passe (utilisateur : admin)
```

Dans le navigateur : Airflow http://localhost:8081, Spark Bronze http://localhost:4040, Spark Silver http://localhost:4041.

Verifier le lac sur S3 : console AWS > S3 > `lakehouse-bronze-<compte>` doit contenir `orders/` et `_delta_log/`.
Sur l'instance (`ssh ubuntu@IP`) :

```bash
cd lakehouse
docker compose --env-file .env.cloud -f docker-compose.cloud.yml run --rm spark-gold
docker compose --env-file .env.cloud -f docker-compose.cloud.yml run --rm -T spark-quality
```

## 4. Couts et garde-fous

- **Arret automatique** de l'instance apres `auto_shutdown_hours` (8 par defaut) : une instance arretee ne coute plus que son disque.
  Pour la relancer : console EC2 > Start ; les conteneurs redemarrent seuls, mais l'IP publique change (`terraform refresh` puis `terraform output`).
- **Alerte budget** par e-mail a 50 %, 80 % et 100 % de `monthly_budget_usd`. Une alerte previent, elle ne bloque rien.
- Ce qui coute : l'instance (a l'heure, uniquement quand elle tourne), le disque (au mois), S3 et DynamoDB (quelques centimes a ce volume).
  Verifie les tarifs sur la calculatrice AWS avant de choisir un autre `instance_type`.
- **Detruire apres la demo** (S3 inclus, `force_destroy`) :
  ```bash
  terraform destroy
  ```
  Verifie ensuite la console EC2, S3 et DynamoDB : plus rien ne doit rester.

## 5. Securite

- SSH ouvert a **une seule adresse IP** (`allowed_ssh_cidr`) ; `0.0.0.0/0` est refuse par Terraform.
- Buckets : acces public bloque, chiffrement AES-256.
- Le role IAM ne donne acces qu'aux 4 buckets et a la table DynamoDB du projet.
- IMDSv2 obligatoire. Le fichier d'etat Terraform et `terraform.tfvars` sont ignores par Git (l'etat contient des secrets) :
  ne les commite jamais.
- Donnees 100 % synthetiques : aucune donnee personnelle.

## 6. Depannage

| Symptome | Piste |
|---|---|
| `terraform apply` refuse l'instance | Type non autorise par ton plan : change `instance_type` ou passe au plan payant |
| Erreur `AccessDenied` sur `aws_budgets_budget` | Active l'acces IAM a la facturation (compte root > Account), ou cree le budget dans la console |
| Rien dans S3 apres 20 min | `tail -f /var/log/lakehouse-bootstrap.log` puis `docker compose ... logs spark-bronze` |
| Erreur Spark `403` / `AccessDenied` | Role IAM non applique : verifie l'instance dans la console EC2 > Securite |
| Erreur DynamoDB dans Silver | Verifie que `DELTA_DYNAMODB_TABLE` dans `.env.cloud` correspond a la table creee |
