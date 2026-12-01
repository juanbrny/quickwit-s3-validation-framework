# The second Google Cloud pass: it adds the 100 TB/day soak to the Google Cloud Storage baseline.
# It reuses the bucket and the service account of ../gcp, and changes nothing there. It has its own state.
# The VM waits until the first run has uploaded its results, so it never loads the bucket
# while that run is measuring. Destroy this folder BEFORE ../gcp.

terraform {
  required_providers {
    google = { source = "hashicorp/google", version = "~> 6.0" }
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

variable "machine_type" {
  type    = string
  default = "n2-standard-16"
}

variable "endpoint" {
  description = "Plain HTTP: over HTTPS, Google negotiates HTTP/2, and one connection then caps the run at about 850 GETs per second."
  type        = string
  default     = "http://storage.googleapis.com"
}

variable "second_run_mode" {
  description = "pass100: the 100 TB/day soak, after the first run has uploaded its results. s4burst: only the burst steps of stage S4, with no wait."
  type        = string
  default     = "pass100"
  validation {
    condition     = contains(["pass100", "s4burst"], var.second_run_mode)
    error_message = "second_run_mode must be pass100 or s4burst."
  }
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
  labels = {
    ts_creator = var.owner
    ts_team    = var.team
    ts_purpose = "byoc-synthetic-baseline"
    env        = "dev"
    service    = "byoc-s3-validation"
    version    = "50579fb"
  }
  bucket = "byoc-synthetic-baseline-${var.project}"
}

provider "google" {
  project = var.project
  region  = var.region
  zone    = var.zone
}

data "google_storage_bucket" "baseline" {
  name = local.bucket
}

data "google_service_account" "test" {
  account_id = "byoc-synthetic-baseline"
}

# A second HMAC key for the same service account. Destroying removes it.
resource "google_storage_hmac_key" "pass100" {
  service_account_email = data.google_service_account.test.email
}

resource "google_compute_instance" "vm" {
  name         = "byoc-synthetic-baseline-gcp-pass100"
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
    email  = data.google_service_account.test.email
    scopes = ["cloud-platform"]
  }

  scheduling {
    automatic_restart = false
  }

  metadata = {
    startup-script = templatefile("${path.module}/../user_data.sh.tftpl", {
      cloud         = "gcp"
      bucket        = data.google_storage_bucket.baseline.name
      region        = var.region
      provider      = "gcs"
      endpoint      = var.endpoint
      instance_type = var.machine_type
      run_mode      = var.second_run_mode
      max_minutes   = var.second_run_mode == "pass100" ? 900 : 360
      wait_for      = var.second_run_mode == "pass100" ? "gcp-full-" : ""
      access_key    = google_storage_hmac_key.pass100.access_id
      secret_key    = google_storage_hmac_key.pass100.secret
      body          = base64encode(file("${path.module}/../bootstrap.sh"))
    })
  }
}

output "instance" {
  value = google_compute_instance.vm.name
}
