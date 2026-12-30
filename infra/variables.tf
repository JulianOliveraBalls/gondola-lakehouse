variable "location" {
  description = "Azure region of every resource."
  type        = string
  default     = "brazilsouth"
}

variable "alert_email" {
  description = "Address that receives the alerts of the daily run."
  type        = string
  sensitive   = true
}

variable "budget_email" {
  description = "Address that receives the budget notices."
  type        = string
  sensitive   = true
}

variable "github_repository" {
  description = "GitHub repository, as owner/name. It holds the pipelines, the image and the dashboard data."
  type        = string
  default     = "JulianOliveraBalls/gondola-lakehouse"
}
