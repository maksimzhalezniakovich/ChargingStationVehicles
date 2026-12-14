output "cluster_name" {
  description = "Имя созданного кластера"
  value       = kind_cluster.local.name
}

output "endpoint" {
  description = "Адрес API-сервера кластера"
  value       = kind_cluster.local.endpoint
}

output "kubeconfig" {
  description = "Kubeconfig кластера для kubectl/helm"
  value       = kind_cluster.local.kubeconfig
  sensitive   = true
}
