terraform {
  required_version = ">= 1.5"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 5.60" }
    random = { source = "hashicorp/random", version = "~> 3.6" }
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project   = var.project
      ManagedBy = "terraform"
    }
  }
}

data "aws_caller_identity" "me" {}
data "aws_vpc" "default" { default = true }

# AMI Ubuntu 24.04 officielle, toujours la plus recente
data "aws_ssm_parameter" "ubuntu" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

locals {
  layers = ["bronze", "silver", "gold", "quarantine"]
  # Les noms de buckets S3 sont uniques mondialement : on ajoute l'identifiant du compte
  buckets   = { for l in local.layers : l => "${var.project}-${l}-${data.aws_caller_identity.me.account_id}" }
  ddb_table = "${var.project}-delta-log"
}

# ------------------------------------------------------------------ stockage objet (le "lac")
resource "aws_s3_bucket" "layer" {
  for_each      = local.buckets
  bucket        = each.value
  force_destroy = true # permet `terraform destroy` meme si les buckets contiennent des donnees
}

resource "aws_s3_bucket_public_access_block" "layer" {
  for_each                = aws_s3_bucket.layer
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "layer" {
  for_each = aws_s3_bucket.layer
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

# Le streaming peut laisser des envois incomplets : on les nettoie pour ne pas payer pour rien
resource "aws_s3_bucket_lifecycle_configuration" "layer" {
  for_each = aws_s3_bucket.layer
  bucket   = each.value.id
  rule {
    id     = "abort-incomplete-multipart"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 7 }
  }
}

# ------------------------------------------------------------------ verrou Delta Lake sur S3
# S3 ne sait pas arbitrer deux ecritures simultanees sur une meme table Delta.
# Cette table DynamoDB joue ce role (streaming Silver + maintenance Airflow en parallele).
resource "aws_dynamodb_table" "delta_log" {
  name         = local.ddb_table
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "tablePath"
  range_key    = "fileName"

  attribute {
    name = "tablePath"
    type = "S"
  }
  attribute {
    name = "fileName"
    type = "S"
  }
  ttl {
    attribute_name = "expireTime"
    enabled        = true
  }
}

# ------------------------------------------------------------------ droits (moindre privilege)
data "aws_iam_policy_document" "assume_ec2" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "access" {
  statement {
    sid       = "ListLakehouseBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
    resources = [for b in aws_s3_bucket.layer : b.arn]
  }
  statement {
    sid = "ReadWriteLakehouseObjects"
    actions = [
      "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
      "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts",
    ]
    resources = [for b in aws_s3_bucket.layer : "${b.arn}/*"]
  }
  statement {
    sid = "DeltaLogStore"
    actions = [
      "dynamodb:DescribeTable", "dynamodb:GetItem", "dynamodb:PutItem",
      "dynamodb:Query", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:Scan",
    ]
    resources = [aws_dynamodb_table.delta_log.arn]
  }
}

resource "aws_iam_role" "host" {
  name               = "${var.project}-host"
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
}

resource "aws_iam_role_policy" "host" {
  name   = "lakehouse-access"
  role   = aws_iam_role.host.id
  policy = data.aws_iam_policy_document.access.json
}

resource "aws_iam_instance_profile" "host" {
  name = "${var.project}-host"
  role = aws_iam_role.host.name
}

# ------------------------------------------------------------------ reseau : SSH depuis ton IP seulement
resource "aws_security_group" "host" {
  name        = "${var.project}-host"
  description = "SSH depuis une seule adresse IP"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "SSH depuis ma machine"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.allowed_ssh_cidr]
  }
  egress {
    description = "Sortie libre (images Docker, S3, GitHub)"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_key_pair" "me" {
  key_name   = "${var.project}-key"
  public_key = file(pathexpand(var.ssh_public_key_path))
}

# ------------------------------------------------------------------ secrets generes (jamais dans Git)
resource "random_password" "airflow_admin" {
  length  = 20
  special = false
}

resource "random_password" "airflow_secret" {
  length  = 32
  special = false
}

# ------------------------------------------------------------------ la machine
resource "aws_instance" "host" {
  ami                                  = data.aws_ssm_parameter.ubuntu.value
  instance_type                        = var.instance_type
  key_name                             = aws_key_pair.me.key_name
  vpc_security_group_ids               = [aws_security_group.host.id]
  iam_instance_profile                 = aws_iam_instance_profile.host.name
  instance_initiated_shutdown_behavior = "stop" # `shutdown` arrete (et ne detruit pas) l'instance

  # IMDSv2 obligatoire ; hop limit 2 pour que les conteneurs Docker atteignent le role IAM
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_size           = var.disk_gb
    volume_type           = "gp3"
    encrypted             = true
    delete_on_termination = true
  }

  user_data = templatefile("${path.module}/user_data.sh.tftpl", {
    repo_url               = var.repo_url
    repo_branch            = var.repo_branch
    aws_region             = var.aws_region
    bucket_bronze          = local.buckets["bronze"]
    bucket_silver          = local.buckets["silver"]
    bucket_gold            = local.buckets["gold"]
    bucket_quarantine      = local.buckets["quarantine"]
    ddb_table              = local.ddb_table
    airflow_admin_password = random_password.airflow_admin.result
    airflow_secret_key     = random_password.airflow_secret.result
    auto_shutdown_minutes  = var.auto_shutdown_hours * 60
  })

  tags = { Name = "${var.project}-host" }
}

# ------------------------------------------------------------------ garde-fou de cout
resource "aws_budgets_budget" "monthly" {
  name         = "${var.project}-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.alert_email]
    }
  }
}
