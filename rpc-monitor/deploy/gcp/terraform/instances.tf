# Reserved so a stop/start (e.g. a machine_type change) keeps each monitor's
# public IP; providers may allowlist these addresses.
resource "google_compute_address" "monitor" {
  for_each    = var.locations
  name        = "rpc-latency-monitor-${each.key}-ip"
  region      = each.key
  description = "Promoted from ephemeral to keep the monitor IP across the #108 resize"
  depends_on  = [google_project_service.compute]
}

# The addresses were promoted from the VMs' ephemeral IPs by hand; adopt them.
import {
  for_each = var.locations
  to       = google_compute_address.monitor[each.key]
  id       = "projects/${var.project_id}/regions/${each.key}/addresses/rpc-latency-monitor-${each.key}-ip"
}

resource "google_compute_instance" "monitor" {
  for_each     = var.locations
  name         = "rpc-latency-monitor-${each.key}"
  machine_type = var.machine_type
  zone         = each.value
  depends_on   = [google_project_service.compute, google_project_iam_member.monitor_ar_reader]

  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "projects/cos-cloud/global/images/family/cos-stable"
      size  = 20
    }
  }

  network_interface {
    network = "default"
    access_config {
      nat_ip = google_compute_address.monitor[each.key].address
    }
  }

  service_account {
    email  = google_service_account.monitor.email
    scopes = ["cloud-platform"]
  }

  metadata = {
    monitor-region = each.key
    monitor-image  = var.monitor_image
    doppler-token  = var.doppler_token
    monitor-config = file(var.config_file)
    alloy-config   = file(var.alloy_config_file)
    startup-script = "${file("${path.module}/../startup-script.sh")}\n${file("${path.module}/../../shared/run-monitor.sh")}"
  }

  labels = {
    service = "rpc-latency-monitor"
    region  = each.key
  }
}
