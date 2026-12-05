project_id                 = "chronoracer-prod"
region                     = "europe-west1"
artifact_registry_location = "europe-west1"
zone                       = "europe-west1-b"
dns_zone_dns_name          = "chronoracer.live."
kafka_fqdn                 = "ingest.chronoracer.live."
# Match CONTROL_PLANE_IMAGE_TAG (default latest). Publish first: docs/operator-control-plane-images.md
iap_ssh_members  = ["user:ignacy.smolinski@gmail.com"]
