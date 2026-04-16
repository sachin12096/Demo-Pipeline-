locals {
  normalized = [
    for a in var.assignments : merge(
      a,
      {
        scope = (
          (
            length(
              trimspace(
                (try(a.scope, null) == null) ? "" : a.scope
              )
            ) > 0
          )
          ? ((try(a.scope, null) == null) ? "" : a.scope)
          : (
            length(trimspace(var.scope)) > 0
            ? var.scope
            : null
          )
        )
        skip_service_principal_aad_check = try(a.skip_service_principal_aad_check, false)
      }
    )
  ]

  keyed = {
    for a in local.normalized : (
      "${
        (length(trimspace((try(a.role_definition_name, null) == null) ? "" : a.role_definition_name)) > 0)
        ? "name:${trimspace((try(a.role_definition_name, null) == null) ? "" : a.role_definition_name)}"
        : "id:${trimspace((try(a.role_definition_id, null) == null) ? "" : a.role_definition_id)}"
      }:${a.principal_id}"
    ) => a
  }
}

resource "azurerm_role_assignment" "this" {
  for_each = local.keyed

  scope                                  = each.value.scope
  principal_id                           = each.value.principal_id
  role_definition_name                   = try(each.value.role_definition_name, null)
  role_definition_id                     = try(each.value.role_definition_id, null)
  description                            = try(each.value.description, null)
  condition                              = try(each.value.condition, null)
  condition_version                      = try(each.value.condition_version, null)
  delegated_managed_identity_resource_id = try(each.value.delegated_managed_identity_resource_id, null)
  skip_service_principal_aad_check       = each.value.skip_service_principal_aad_check

  lifecycle {
    create_before_destroy = true

    # ensure non-empty scope (either module var or per-item)
    precondition {
      condition     = length(trimspace(((each.value.scope) == null) ? "" : each.value.scope)) > 0
      error_message = "RBAC assignment requires a non-empty scope. Provide module var `scope` or per-assignment `scope`."
    }
    # belt-and-suspenders check
    precondition {
      condition = (
        length(trimspace((try(each.value.role_definition_name, null) == null) ? "" : each.value.role_definition_name)) > 0
        ||
        length(trimspace((try(each.value.role_definition_id, null) == null) ? "" : each.value.role_definition_id)) > 0
      )
      error_message = "RBAC assignment requires either role_definition_name or role_definition_id."
    }
  }
}
