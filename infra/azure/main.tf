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