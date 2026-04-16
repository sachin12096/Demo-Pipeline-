locals {
  github_org  = "Broadcastmed-LLC-DBA-Conexiant"
  github_repo = "insights360-source"

  rg_name = {
    dev  = "insight360-dev-eus2-shared-rg"
    prod = "insight360-prod-eus2-shared-rg"
  }

  sa_name = {
    dev  = "tfstatedeveus2sa"
    prod = "tfstateprodeus2sa"
  }

  azuread_app_name = {
    dev  = "insight360-github-oidc-dev"
    prod = "insight360-github-oidc-prod"
  }

  kv_secret_names_common = [
    "ga4-client-id",
    "ga4-client-secret",
    "ga4-refresh-token",
    "sftp-host",
    "sftp-port",
    "sftp-username",
    "sftp-password",
    "netsuite-account-id",
    "netsuite-consumer-key",
    "netsuite-consumer-secret",
    "netsuite-token-id",
    "netsuite-token-secret",
    "gam-application-name",
    "gam-network-code",
    "gam-client-id",
    "gam-client-secret",
    "gam-refresh-token",
    "email-alerts-app-secret",
    "email-alerts-app-id",
    "email-alerts-sender-user-id",
    "insights360-tenant-id",
    "salesforce-client-id",
    "salesforce-client-secret",
    "salesforce-refresh-token"
  ]

  kv_secret_names = {
    dev  = local.kv_secret_names_common
    prod = local.kv_secret_names_common
  }

  kv_secret_content_types_common = {
    "ga4-client-id"               = "GA4"
    "ga4-client-secret"           = "GA4"
    "ga4-refresh-token"           = "GA4"
    "sftp-host"                   = "SFTP"
    "sftp-port"                   = "SFTP"
    "sftp-username"               = "SFTP"
    "sftp-password"               = "SFTP"
    "netsuite-account-id"         = "NetSuite"
    "netsuite-consumer-key"       = "NetSuite"
    "netsuite-consumer-secret"    = "NetSuite"
    "netsuite-token-id"           = "NetSuite"
    "netsuite-token-secret"       = "NetSuite"
    "gam-application-name"        = "GAM"
    "gam-network-code"            = "GAM"
    "gam-client-id"               = "GAM"
    "gam-client-secret"           = "GAM"
    "gam-refresh-token"           = "GAM"
    "email-alerts-app-secret"     = "EmailAlerts"
    "email-alerts-app-id"         = "EmailAlerts"
    "email-alerts-sender-user-id" = "EmailAlerts"
    "insights360-tenant-id"       = "Tenant"
    "salesforce-client-id"        = "Salesforce"
    "salesforce-client-secret"    = "Salesforce"
    "salesforce-refresh-token"    = "Salesforce"
  }

  kv_secret_content_types = {
    dev  = local.kv_secret_content_types_common
    prod = local.kv_secret_content_types_common
  }

  # Object IDs of members who should read secrets
  kv_secrets_readers_object_ids = {
    dev = [
      "374d209f-1964-4119-99d4-98c523b4dbce", # Project Insights 360 Developer SG
      "5d1c4480-8418-47d5-83b1-424648501854"  # Insights 360 Developer User
    ]
    prod = [
      "374d209f-1964-4119-99d4-98c523b4dbce", # Project Insights 360 Developer SG
      "5d1c4480-8418-47d5-83b1-424648501854"  # Insights 360 Developer User
    ]
  }

  kv_secrets_officer_object_ids = {
    dev = [
      "deb416f8-f344-4292-b7bc-c7a255cb243d", # Sumit(p41)
      "6b77feb3-33c2-4dec-ae7f-b7445b49b795"  # IT Admin
    ]
    prod = [
      "deb416f8-f344-4292-b7bc-c7a255cb243d", # Sumit(p41)
      "6b77feb3-33c2-4dec-ae7f-b7445b49b795"  # IT Admin
    ]
  }

}
