mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "592964949672"
    }
  }

  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"*\",\"Resource\":\"*\"}]}"
    }
  }
}

mock_provider "archive" {
  mock_data "archive_file" {
    defaults = {
      output_path         = "../build/datalake_layers.zip"
      output_base64sha256 = "dGVzdA=="
    }
  }
}

run "sagemaker_role_is_scoped_to_gold_and_ml" {
  command = plan

  override_resource {
    target          = aws_s3_bucket.datalake
    override_during = plan
    values = {
      arn = "arn:aws:s3:::flight-disruption-datalake-592964949672"
    }
  }

  assert {
    condition     = aws_iam_role.sagemaker.name == "flight-disruption-sagemaker"
    error_message = "SageMaker execution role must be named flight-disruption-sagemaker."
  }

  assert {
    condition = alltrue([
      contains(data.aws_iam_policy_document.sagemaker_access.statement[0].resources, "arn:aws:s3:::flight-disruption-datalake-592964949672/lake/gold/*"),
      data.aws_iam_policy_document.sagemaker_access.statement[0].actions == toset(["s3:GetObject"]),
      contains(data.aws_iam_policy_document.sagemaker_access.statement[1].resources, "arn:aws:s3:::flight-disruption-datalake-592964949672/ml/*"),
    ])
    error_message = "SageMaker may only read lake/gold/* and write only under ml/*."
  }
}
