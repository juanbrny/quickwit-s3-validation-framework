# The second AWS pass: it adds the 100 TB/day soak to the AWS S3 baseline.
# It reuses the bucket and the IAM user of ../aws, and changes nothing there. It has its own state.
# The VM waits until the first run has uploaded its results, so it never loads the bucket
# while that run is measuring. Destroy this folder BEFORE ../aws.

terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "instance_type" {
  type    = string
  default = "m5a.8xlarge"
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
  description = "The value of the ts_creator tag, for example the email address of the person who runs the test."
  type        = string
}

variable "team" {
  description = "The value of the ts_team tag."
  type        = string
}

locals {
  tags = {
    ts_creator = var.owner
    ts_team    = var.team
    ts_purpose = "byoc-synthetic-baseline"
    env        = "dev"
    service    = "byoc-s3-validation"
    version    = "50579fb"
  }
}

provider "aws" {
  region = var.region
  default_tags { tags = local.tags }
}

data "aws_caller_identity" "me" {}

locals {
  bucket = "byoc-synthetic-baseline-${data.aws_caller_identity.me.account_id}"
}

data "aws_s3_bucket" "baseline" {
  bucket = local.bucket
}

data "aws_iam_user" "test" {
  user_name = "byoc-synthetic-baseline"
}

# A second key for the same user, so this folder never needs the first one. Destroying removes it.
resource "aws_iam_access_key" "pass100" {
  user = data.aws_iam_user.test.user_name
}

data "aws_ssm_parameter" "ami" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnet" "zone_a" {
  vpc_id            = data.aws_vpc.default.id
  availability_zone = "${var.region}a"
  default_for_az    = true
}

resource "aws_security_group" "vm" {
  name        = "byoc-synthetic-baseline-pass100"
  description = "Outbound only, for the second baseline VM"
  vpc_id      = data.aws_vpc.default.id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "vm" {
  ami                                  = data.aws_ssm_parameter.ami.value
  instance_type                        = var.instance_type
  subnet_id                            = data.aws_subnet.zone_a.id
  vpc_security_group_ids               = [aws_security_group.vm.id]
  associate_public_ip_address          = true
  instance_initiated_shutdown_behavior = "terminate"
  metadata_options {
    http_tokens = "required"
  }
  root_block_device {
    volume_size = 100
    volume_type = "gp3"
  }
  volume_tags = local.tags
  user_data = templatefile("${path.module}/../user_data.sh.tftpl", {
    cloud         = "aws"
    bucket        = data.aws_s3_bucket.baseline.id
    region        = var.region
    provider      = "aws"
    endpoint      = ""
    instance_type = var.instance_type
    run_mode      = var.second_run_mode
    max_minutes   = var.second_run_mode == "pass100" ? 900 : 360
    wait_for      = var.second_run_mode == "pass100" ? "aws-full-" : ""
    access_key    = aws_iam_access_key.pass100.id
    secret_key    = aws_iam_access_key.pass100.secret
    body          = base64encode(file("${path.module}/../bootstrap.sh"))
  })
  user_data_replace_on_change = true
  tags                        = { Name = "byoc-synthetic-baseline-aws-pass100" }
}

output "instance_id" {
  value = aws_instance.vm.id
}
