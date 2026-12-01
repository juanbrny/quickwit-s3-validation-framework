# The Google Cloud Storage baseline of the synthetic test: one bucket, one VM in the same region.
# Everything is labelled, and `tofu destroy` removes everything.

terraform {
  required_providers {
    google = { source = "hashicorp/google", version = "~> 6.0" }
  }
}

variable "run_mode" {
  description = "none: build the resources only. smoke: a short run. full: the real baseline."
  type        = string
  default     = "none"
  validation {
    condition     = contains(["none", "smoke", "full"], var.run_mode)
    error_message = "run_mode must be none, smoke or full."
  }
}

variable "project" {
  description = "The Google Cloud project that holds the test resources."
  type        = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zone" {
  type    = string
  default = "us-central1-a"
}

variable "endpoint" {
  description = <<-EOT
    The S3-compatible endpoint. Over HTTPS, Google negotiates HTTP/2, which puts every request on
    one connection with about 100 concurrent streams. The test then measures that connection (a
    ceiling of about 850 GETs per second), not the storage. Plain HTTP uses one connection per
    request, as AWS S3 and most on-premises stores do.
  EOT
  type        = string
  default     = "http://storage.googleapis.com"
}

variable "machine_type" {
  description = "16 vCPUs, and a 32 Gbit/s network limit, above the 10 GbE of the test."
  type        = string
  default     = "n2-standard-16"
}

variable "owner" {
  description = "The value of the ts_creator label. Labels allow lowercase letters, digits, - and _ only: write an email address with _ for @ and - for each dot."
  type        = string
}

variable "team" {
  description = "The value of the ts_team label."
  type        = string
}

locals {
  # Labels allow lowercase letters, digits, - and _ only. The email uses _ for @ and - for the dots.
  labels = {
    ts_creator = var.owner
    ts_team    = var.team
    ts_purpose = "byoc-synthetic-baseline"
    env        = "dev"
    service    = "byoc-s3-validation"
    version    = "50579fb"
  }
  bucket      = "byoc-synthetic-baseline-${var.project}"
  max_minutes = var.run_mode == "full" ? 900 : 150
}

provider "google" {
  project = var.project
  region  = var.region
  zone    = var.zone
}

resource "google_storage_bucket" "baseline" {
  name                        = local.bucket
  location                    = upper(var.region)
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.labels
  # A safety net: nothing stays longer than three days, whatever happens to the run.
  lifecycle_rule {
    condition { age = 3 }
    action { type = "Delete" }
  }
}

# The test engine signs with HMAC keys, through the S3-compatible API. This service account
# can reach this one bucket and nothing else.
resource "google_service_account" "test" {
  account_id   = "byoc-synthetic-baseline"
  display_name = "BYOC synthetic test baseline (psa, byoc-synthetic-baseline)"
}

resource "google_storage_bucket_iam_member" "test" {
  bucket = google_storage_bucket.baseline.name
  role   = "roles/storage.admin"
  member = "serviceAccount:${google_service_account.test.email}"
}

resource "google_storage_hmac_key" "test" {
  service_account_email = google_service_account.test.email
}

resource "google_compute_instance" "vm" {
  name         = "byoc-synthetic-baseline-gcp"
  machine_type = var.machine_type
  zone         = var.zone
  labels       = local.labels

  boot_disk {
    initialize_params {
      image  = "debian-cloud/debian-12"
      size   = 100
      type   = "pd-balanced"
      labels = local.labels
    }
  }

  network_interface {
    network = "default"
    access_config {}
  }

  service_account {
    email  = google_service_account.test.email
    scopes = ["cloud-platform"]
  }

  scheduling {
    automatic_restart = false
  }

  metadata = {
    startup-script = templatefile("${path.module}/../user_data.sh.tftpl", {
      cloud         = "gcp"
      bucket        = google_storage_bucket.baseline.name
      region        = var.region
      provider      = "gcs"
      endpoint      = var.endpoint
      instance_type = var.machine_type
      run_mode      = var.run_mode
      max_minutes   = local.max_minutes
      wait_for      = ""
      access_key    = google_storage_hmac_key.test.access_id
      secret_key    = google_storage_hmac_key.test.secret
      body          = base64encode(file("${path.module}/../bootstrap.sh"))
    })
  }

  depends_on = [google_storage_bucket_iam_member.test]
}

output "bucket" {
  value = google_storage_bucket.baseline.name
}

output "instance" {
  value = google_compute_instance.vm.name
}
