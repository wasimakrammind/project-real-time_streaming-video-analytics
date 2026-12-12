terraform {
  required_version = ">= 1.5.0"
  required_providers {
    docker = { source = "kreuzwerker/docker", version = "~> 3.0" }
  }
}

provider "docker" {}

variable "port" {
  type    = number
  default = 8502
}

resource "docker_image" "demo" {
  name = "streamscope-demo:local"
  build { context = "${path.module}/.." }
}

resource "docker_volume" "data" { name = "streamscope-terraform-data" }

resource "docker_container" "demo" {
  name  = "streamscope-terraform-demo"
  image = docker_image.demo.image_id
  env   = ["SERVING_DB=/data/serving.db"]
  ports {
    internal = 8501
    external = var.port
    ip       = "127.0.0.1"
  }
  volumes {
    volume_name    = docker_volume.data.name
    container_path = "/data"
  }
}

output "dashboard" { value = "http://localhost:${var.port}" }
