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
