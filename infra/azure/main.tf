resource "azurerm_resource_group" "neoledger" {
  name     = "rg-neoledger-dev"
  location = "italynorth"
}

resource "azurerm_storage_account" "neoledger" {
  name                     = "neoledgerdl2026"
  resource_group_name      = azurerm_resource_group.neoledger.name
  location                 = "germanywestcentral"
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"

  is_hns_enabled             = true
  https_traffic_only_enabled = true
  min_tls_version            = "TLS1_2"
  public_network_access      = "Enabled"
  shared_access_key_enabled  = true
}

resource "azurerm_data_factory" "neoledger" {
  name                = "adf-neoledger-dev-2026"
  location            = "germanywestcentral"
  resource_group_name = azurerm_resource_group.neoledger.name

  public_network_enabled = true

  identity {
    type = "SystemAssigned"
  }

  tags = {
    environment = "dev"
    project     = "NeoLedger"
  }
}

data "azurerm_client_config" "current" {}

resource "azurerm_key_vault" "neoledger" {
  name                = "neoledgerkv2026"
  location            = "germanywestcentral"
  resource_group_name = azurerm_resource_group.neoledger.name
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"

  soft_delete_retention_days = 7
  purge_protection_enabled   = true

  rbac_authorization_enabled = true

  tags = {
    environment = "dev"
    project     = "NeoLedger"
  }
}

resource "azurerm_role_assignment" "adf_key_vault_secrets" {
  scope                = azurerm_key_vault.neoledger.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_data_factory.neoledger.identity[0].principal_id
}
