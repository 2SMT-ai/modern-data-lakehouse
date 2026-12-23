variable "aws_region" {
  description = "Region AWS"
  type        = string
  default     = "eu-west-1"
}

variable "project" {
  description = "Prefixe des ressources (minuscules, chiffres, tirets)"
  type        = string
  default     = "lakehouse"
  validation {
    condition     = can(regex("^[a-z0-9-]{3,20}$", var.project))
    error_message = "Le nom du projet doit faire 3 a 20 caracteres : minuscules, chiffres, tirets."
  }
}

variable "instance_type" {
  description = "Type d'instance EC2 (16 Go de RAM recommandes pour Kafka + Spark + Airflow)"
  type        = string
  default     = "t3.xlarge"
}

variable "disk_gb" {
  description = "Taille du disque racine (Go)"
  type        = number
  default     = 60
}

variable "allowed_ssh_cidr" {
  description = "Ton IP publique au format x.x.x.x/32 (SSH uniquement depuis cette adresse)"
  type        = string
  validation {
    condition     = var.allowed_ssh_cidr != "0.0.0.0/0"
    error_message = "N'ouvre jamais SSH a tout Internet : indique ton IP en /32."
  }
}

variable "ssh_public_key_path" {
  description = "Chemin de ta cle publique SSH"
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}

variable "repo_url" {
  description = "Depot Git public a deployer"
  type        = string
  default     = "https://github.com/2SMT-ai/modern-data-lakehouse.git"
}

variable "repo_branch" {
  type    = string
  default = "main"
}

variable "alert_email" {
  description = "Adresse qui recoit les alertes de budget"
  type        = string
}

variable "monthly_budget_usd" {
  description = "Budget mensuel en dollars (alertes a 50 %, 80 % et 100 %)"
  type        = number
  default     = 10
}

variable "auto_shutdown_hours" {
  description = "Arret automatique de l'instance apres N heures (0 = desactive). Garde-fou anti-oubli."
  type        = number
  default     = 8
}
