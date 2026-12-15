# CC008: charm modules must output the deployed application object.
output "application" {
  value = juju_application.airflow_coordinator_k8s
}

output "provides" {
  value = {
    airflow_coordinator = "airflow-coordinator"
    grafana_dashboards  = "grafana-dashboards"
  }
}

output "requires" {
  value = {
    postgres                       = "postgres"
    airflow_api_server             = "airflow-api-server"
    airflow_kubernetes_executor    = "airflow-kubernetes-executor-config"
    airflow_provider_configuration = "airflow-provider-configuration"
    oauth                          = "oauth"
    send_otlp                      = "send-otlp"
    logging                        = "logging"
  }
}
