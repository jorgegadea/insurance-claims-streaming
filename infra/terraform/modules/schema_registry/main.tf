# Glue Schema Registry holds the event contract on AWS. The schema is created here from the
# same .avsc the local stack registers, with BACKWARD compatibility enforced by the registry:
# producers look the version up (never register) and the job resolves the writer schema by
# version id from the 18-byte Glue header (clients/wire.py).

resource "aws_glue_registry" "this" {
  registry_name = var.registry_name
  description   = "Insurance claims event contracts"
}

resource "aws_glue_schema" "this" {
  for_each          = var.schemas
  schema_name       = each.key
  registry_arn      = aws_glue_registry.this.arn
  data_format       = "AVRO"
  compatibility     = "BACKWARD"
  schema_definition = file(each.value)
}

# Lookup by definition (producers) and by version id (consumers). Glue authorizes both
# against the registry and schema ARNs. Plain statements (not a policy document data
# source) so roles can merge them and tests can assert them at plan time.
locals {
  reader_statements = [{
    Sid    = "GlueSchemaRead"
    Effect = "Allow"
    Action = [
      "glue:GetRegistry",
      "glue:GetSchema",
      "glue:GetSchemaVersion",
      "glue:GetSchemaByDefinition",
      "glue:ListSchemaVersions",
    ]
    Resource = concat([aws_glue_registry.this.arn], [for s in aws_glue_schema.this : s.arn])
  }]
}

