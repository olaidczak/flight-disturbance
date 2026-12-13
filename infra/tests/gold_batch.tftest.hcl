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

run "gold_job_has_cost_limits" {
  command = plan

  assert {
    condition     = aws_glue_job.gold.glue_version == "5.0"
    error_message = "Glue 5.0 (Python 3.11) is required, same as the batch job."
  }

  assert {
    condition     = aws_glue_job.gold.number_of_workers == 2 && aws_glue_job.gold.timeout <= 60 && aws_glue_job.gold.max_retries == 0
    error_message = "The gold job must keep the minimum 2 workers, a timeout of at most 60 minutes and no automatic retries."
  }

  assert {
    condition     = aws_glue_job.gold.execution_property[0].max_concurrent_runs == 1
    error_message = "Only one run at a time, so concurrent runs cannot overwrite each other's partitions."
  }

  assert {
    condition     = aws_glue_job.gold.command[0].script_location == "s3://${aws_s3_bucket.datalake.bucket}/glue/gold_job.py"
    error_message = "The gold job must run glue/gold_job.py from the data lake bucket."
  }
}

run "gold_trigger_is_enabled_by_default_and_runs_after_batch" {
  command = plan

  assert {
    condition     = aws_glue_trigger.gold_nightly.enabled == true && aws_glue_trigger.gold_nightly.schedule == "cron(30 3 * * ? *)"
    error_message = "The gold trigger must be enabled by default and run at 03:30 UTC (after the 02:00 UTC batch job)."
  }
}

run "gold_trigger_can_be_disabled" {
  command = plan

  variables {
    gold_nightly_enabled = false
  }

  assert {
    condition     = aws_glue_trigger.gold_nightly.enabled == false
    error_message = "gold_nightly_enabled = false must disable the trigger."
  }
}

run "gold_job_registers_tables_in_the_gold_catalog_database" {
  command = plan

  assert {
    condition     = aws_glue_catalog_database.gold.name == "flight_disruption_gold" && aws_glue_job.gold.default_arguments["--database"] == "flight_disruption_gold"
    error_message = "The job must register tables in the flight_disruption_gold catalog database."
  }

  assert {
    condition     = aws_glue_job.gold.default_arguments["--extra-py-files"] == "s3://${aws_s3_bucket.datalake.bucket}/glue/deps.zip"
    error_message = "The gold job must load its dependencies from glue/deps.zip."
  }
}
