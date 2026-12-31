resource "azurerm_monitor_action_group" "main" {
  name                = "ag-gondola"
  resource_group_name = azurerm_resource_group.main.name
  short_name          = "gondola"

  email_receiver {
    name                    = "owner"
    email_address           = var.alert_email
    use_common_alert_schema = true
  }
}

resource "azurerm_monitor_metric_alert" "pipeline_failed" {
  name                = "alert-adf-pipeline-failed"
  resource_group_name = azurerm_resource_group.main.name
  scopes              = [azurerm_data_factory.main.id]
  description         = "A Data Factory pipeline of gondola failed. Check Monitor > Pipeline runs in Data Factory Studio."
  severity            = 1
  frequency           = "PT5M"
  window_size         = "PT15M"

  criteria {
    metric_namespace = "Microsoft.DataFactory/factories"
    metric_name      = "PipelineFailedRuns"
    aggregation      = "Total"
    operator         = "GreaterThan"
    threshold        = 0
  }

  action {
    action_group_id = azurerm_monitor_action_group.main.id
  }
}

# A run that never starts does not fail, so the alert above cannot see it. The job writes this
# line only when it ends well.
resource "azurerm_monitor_scheduled_query_rules_alert_v2" "no_daily_run" {
  name                 = "alert-no-daily-run"
  resource_group_name  = azurerm_resource_group.main.name
  location             = azurerm_resource_group.main.location
  scopes               = [azurerm_log_analytics_workspace.main.id]
  description          = "The daily run of gondola has not ended well in the last 26 hours. Check the trigger in Data Factory Studio."
  severity             = 1
  evaluation_frequency = "PT1H"
  window_duration      = "P1D"
  # A day plus two hours, so that a run a bit later than yesterday's is not an alert.
  query_time_range_override = "P2D"

  criteria {
    query                   = <<-QUERY
      ContainerAppConsoleLogs_CL
      | where TimeGenerated > ago(26h)
      | where ContainerGroupName_s startswith "${azurerm_container_app_job.daily.name}"
      | where Log_s has "gondola.cloud: Built"
    QUERY
    time_aggregation_method = "Count"
    operator                = "LessThan"
    threshold               = 1
  }

  # One email per incident, not one per hour.
  auto_mitigation_enabled = true

  action {
    action_groups = [azurerm_monitor_action_group.main.id]
  }
}

resource "azurerm_consumption_budget_subscription" "monthly" {
  name            = "budget-gondola"
  subscription_id = "/subscriptions/${data.azurerm_client_config.current.subscription_id}"
  amount          = 10
  time_grain      = "Monthly"

  time_period {
    start_date = "2026-12-01T00:00:00Z"
    end_date   = "2027-12-31T00:00:00Z"
  }

  dynamic "notification" {
    for_each = [50, 90]
    content {
      operator       = "GreaterThanOrEqualTo"
      threshold      = notification.value
      threshold_type = "Actual"
      contact_emails = [var.budget_email]
    }
  }
}
