output "public_ip" {
  value = aws_instance.host.public_ip
}

output "ssh_command" {
  value = "ssh ubuntu@${aws_instance.host.public_ip}"
}

output "tunnel_command" {
  description = "Ouvre Airflow (8081), Spark Bronze (4040) et Spark Silver (4041) sur ta machine"
  value       = "ssh -N -L 8081:localhost:8081 -L 4040:localhost:4040 -L 4041:localhost:4041 ubuntu@${aws_instance.host.public_ip}"
}

output "airflow_password" {
  description = "Mot de passe Airflow (utilisateur admin) : terraform output -raw airflow_password"
  value       = random_password.airflow_admin.result
  sensitive   = true
}

output "buckets" {
  value = local.buckets
}

output "bootstrap_log_hint" {
  value = "ssh ubuntu@${aws_instance.host.public_ip} 'tail -f /var/log/lakehouse-bootstrap.log'"
}
