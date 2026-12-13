# Gold: nocny job AWS Glue (Spark) buduje tabele cech ML z lake/silver (Parquet).
#
#   lake/silver/opensky, lake/silver/tomorrow_io --Glue job gold--> s3://<datalake>/lake/gold/<tabela>/date=D/
#   znaczniki gotowości:  lake/_done/ingest_date=D (silver)  ->  lake/_done_gold/<tabela>/date=D (gold)
#
# Tabele i kolumny: docs/ml-task1-eta.md (landing_eta), docs/ml-task2-3-weather.md (airport_weather_t60).
# Dzień D jest budowany, gdy silver ma znaczniki D-1, D i D+1 (job nadrabia zaległe dni sam).
# Koszt: DPU-godziny z kredytów konta; limit to number_of_workers i timeout poniżej.
# Skrypt i zależności wysyła scripts/build_glue.sh do s3://<datalake>/glue/.

locals {
  gold_name = "${var.project}-gold"
}

resource "aws_glue_catalog_database" "gold" {
  name        = "flight_disruption_gold"
  description = "Tabele gold (cechy ML) z lake/gold; tabele i partycje rejestruje job ${local.gold_name}."
}

# ------------------------------------------------------------------ rola jobu
resource "aws_iam_role" "gold_job" {
  name               = "${local.gold_name}-job-role"
  assume_role_policy = data.aws_iam_policy_document.glue_trust.json
}

# logi CloudWatch i dostęp do katalogu Glue
resource "aws_iam_role_policy_attachment" "gold_service" {
  role       = aws_iam_role.gold_job.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "gold_job" {
  statement {
    sid     = "ReadInputs"
    actions = ["s3:GetObject"]
    resources = [
      "${local.lake_arn}/lake/silver/*",
      "${local.lake_arn}/lake/gold/*",
      "${local.lake_arn}/glue/*",
    ]
  }
  statement {
    sid     = "WriteGold"
    actions = ["s3:PutObject", "s3:DeleteObject"] # DeleteObject: nadpisanie partycji i pliki _temporary
    resources = [
      "${local.lake_arn}/lake/gold/*",
      "${local.lake_arn}/lake/_done_gold/*",
      "${local.lake_arn}/lake_$folder$",      # znaczniki katalogów tworzone przez konektor S3 Sparka
      "${local.lake_arn}/lake/gold_$folder$", # (poza prefiksami lake/gold/* i lake/_done_gold/*)
    ]
  }
  statement {
    sid       = "List"
    actions   = ["s3:ListBucket"] # także listowanie znaczników lake/_done/
    resources = [local.lake_arn]
  }
}

resource "aws_iam_role_policy" "gold_job" {
  name   = "gold-job"
  role   = aws_iam_role.gold_job.id
  policy = data.aws_iam_policy_document.gold_job.json
}

# ------------------------------------------------------------------ job i harmonogram
resource "aws_glue_job" "gold" {
  name              = local.gold_name
  role_arn          = aws_iam_role.gold_job.arn
  glue_version      = "5.0"  # Spark 3.5, Python 3.11 (jak job batch)
  worker_type       = "G.1X" # 1 DPU = 4 vCPU, 16 GB
  number_of_workers = 2      # minimum dla Spark; limit kosztów nocnego jobu (backfill: --number-of-workers przy starcie)
  timeout           = 60     # minuty; twardy bezpiecznik kosztów
  max_retries       = 0      # ponowienie robi kolejny nocny przebieg (nadrabia zaległe dni)

  execution_property {
    max_concurrent_runs = 1 # dwa joby naraz nie nadpiszą sobie partycji
  }

  command {
    name            = "glueetl"
    script_location = "s3://${local.lake_name}/glue/gold_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--extra-py-files"                   = "s3://${local.lake_name}/glue/deps.zip"
    "--bucket"                           = local.lake_name
    "--database"                         = aws_glue_catalog_database.gold.name
    "--enable-continuous-cloudwatch-log" = "true"
  }

  depends_on = [aws_iam_role_policy.gold_job, aws_iam_role_policy_attachment.gold_service]
}

variable "gold_nightly_enabled" {
  description = "Czy nocny harmonogram jobu gold jest włączony. Włączony po backfillu i porównaniu z niezależną implementacją (docs/gold-layer.md)."
  type        = bool
  default     = true
}

resource "aws_glue_trigger" "gold_nightly" {
  name     = "${local.gold_name}-nightly"
  type     = "SCHEDULED"
  schedule = "cron(30 3 * * ? *)" # 03:30 UTC, po nocnym jobie batch (02:00 UTC)
  enabled  = var.gold_nightly_enabled

  actions {
    job_name = aws_glue_job.gold.name
  }
}

output "gold_job_name" {
  value = aws_glue_job.gold.name
}

output "gold_database_name" {
  value = aws_glue_catalog_database.gold.name
}
