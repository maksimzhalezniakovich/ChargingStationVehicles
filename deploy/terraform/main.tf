# Локальный кластер для стенда ChargingStationVehicles.
#
# Terraform владеет только кластером: приложения и инфраструктуру ставит Helm.
# `terraform destroy` удаляет кластер вместе со всем содержимым.

resource "kind_cluster" "local" {
  name           = var.cluster_name
  wait_for_ready = true

  kind_config {
    kind        = "Cluster"
    api_version = "kind.x-k8s.io/v1alpha4"

    node {
      role = "control-plane"
    }
  }
}
