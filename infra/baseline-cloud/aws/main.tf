# The AWS S3 baseline of the synthetic test: one bucket, one VM in the same Availability Zone.
# Everything is tagged, and `tofu destroy` removes everything.

terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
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

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "instance_type" {
  description = "10 GbE all the time: m5a.8xlarge is the machine of the bundled AWS profile."
  type        = string
  default     = "m5a.8xlarge"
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
  max_minutes = var.run_mode == "full" ? 900 : 150
}

provider "aws" {
  region = var.region
  default_tags { tags = local.tags }
}

data "aws_caller_identity" "me" {}

locals {
  bucket = "byoc-synthetic-baseline-${data.aws_caller_identity.me.account_id}"
}

resource "aws_s3_bucket" "baseline" {
  bucket        = local.bucket
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "baseline" {
  bucket                  = aws_s3_bucket.baseline.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# A safety net: nothing stays longer than three days, whatever happens to the run.
resource "aws_s3_bucket_lifecycle_configuration" "baseline" {
  bucket = aws_s3_bucket.baseline.id
  rule {
    id     = "expire-everything"
    status = "Enabled"
    filter {}
    expiration { days = 3 }
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
}

# The test engine reads fixed keys. This user can reach this one bucket and nothing else.
resource "aws_iam_user" "test" {
  name = "byoc-synthetic-baseline"
}

resource "aws_iam_user_policy" "test" {
  name = "this-bucket-only"
  user = aws_iam_user.test.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "s3:*"
      Resource = [aws_s3_bucket.baseline.arn, "${aws_s3_bucket.baseline.arn}/*"]
    }]
  })
}

resource "aws_iam_access_key" "test" {
  user = aws_iam_user.test.name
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

# No inbound rule. The VM only reaches out, to download packages and to talk to S3.
resource "aws_security_group" "vm" {
  name        = "byoc-synthetic-baseline"
  description = "Outbound only, for the baseline VM"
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
    bucket        = aws_s3_bucket.baseline.id
    region        = var.region
    provider      = "aws"
    endpoint      = ""
    instance_type = var.instance_type
    run_mode      = var.run_mode
    max_minutes   = local.max_minutes
    wait_for      = ""
    access_key    = aws_iam_access_key.test.id
    secret_key    = aws_iam_access_key.test.secret
    body          = base64encode(file("${path.module}/../bootstrap.sh"))
  })
  user_data_replace_on_change = true
  tags                        = { Name = "byoc-synthetic-baseline-aws" }
}

output "bucket" {
  value = aws_s3_bucket.baseline.id
}

output "instance_id" {
  value = aws_instance.vm.id
}
