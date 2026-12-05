# Operator flow — GCP project migration

Use this runbook to move the always-on stack to a replacement GCP project. The run is disruptive: plan for DNS and service downtime, stop all races first, and preserve only artifacts, images, and secret payloads required by the target project. The completed migration record is [MIGRATION-STATUS.md](../MIGRATION-STATUS.md).

Terraform layout and stack ownership: [Terraform](component-terraform.md). Resource contracts: [`names.json`](../infra/contract/names.json) and [`platform.json`](../infra/contract/platform.json).

## Migration sequence

1. **Prepare the cutover.** Confirm there are no active races, choose a permanent target project ID, identify the project owner and billing account, and schedule downtime. GCP project IDs cannot be reused after deletion. Record the old project ID, project number, Terraform revision, and backend configuration so the old stack can still be destroyed with its original state.

2. **Create the target project.** Create the GCP project and link billing. Verify its lifecycle is `ACTIVE` and billing is enabled. Keep the old project active until target validation is complete.

3. **Configure fresh infrastructure inputs.** Update bootstrap, always-on, and race project inputs, Artifact Registry location, and all project-specific image or dashboard defaults. Give the target new bucket names, update all three bucket entries in [`names.json`](../infra/contract/names.json), and update the literal backend bucket in [`always-on/versions.tf`](../infra/always-on/versions.tf) and [`race/versions.tf`](../infra/race/versions.tf). Bootstrap a new state bucket and initialize empty `base` and `race` states. Do not copy old Terraform state into the target.

4. **Create the target foundation.** Enable APIs, create Artifact Registry and the new buckets, and run Terraform validation. Deploy a private Cloud Run route probe in the chosen region; require `Ready=True` and `RoutesReady=True`, then delete the probe (regression tests for restored projects).

5. **Copy and publish preserved artifacts.** Copy the artifacts bucket and verify object checksums, both release pointers, and every referenced release object. Publish the images to the target registry using the [image decisions](#image-decisions) below. Publish the immutable Analysis payload that reads its bucket from the deployment contract, then advance the target Analysis release pointer. Image and bucket procedures: [Control-plane images](operator-control-plane-images.md), [Compute images](component-images.md), and [GCS buckets](component-gcs_buckets.md).

6. **Recreate secrets.** Create the target Secret Manager resources, upload the required Kafka TLS, browser OAuth, and Influx token payloads, and verify an enabled version for each. Regenerate project-specific Relay config from Terraform. Never print secret payloads or put them in Terraform state. Follow [Domain and TLS](operator-domain-and-tls.md), [Browser OAuth](operator-browser-oauth.md), and [Influx token](operator-influx-token.md).

7. **Create and delegate DNS.** Create the public Cloud DNS zone in the target project and add the Relay and Dashboard CNAME records to `ghs.googlehosted.com.`. Use the new zone's assigned authoritative name servers; do not copy the old zone's SOA or NS records. In Porkbun, manually replace the domain's nameserver delegation with the full set assigned by the new zone. Save the previous delegation until cutover validation completes. If DNSSEC is enabled, coordinate the registrar DS records with the new zone; the current `chronoracer.live` zone has DNSSEC disabled. Verify delegation and public records using `dig +trace`.

8. **Verify Cloud Run domain ownership and deploy.** Verify `chronoracer.live` for Cloud Run in the target project and add the required verification TXT record to the new authoritative zone. Check for hostname ownership conflicts, then apply always-on Terraform, including domain mappings. Confirm the services and routes are ready on generated `run.app` URLs and custom domains, and that both managed certificates are provisioned. Domain verification details: [Domain and TLS](operator-domain-and-tls.md).

9. **Reconfigure the shared Auth0 application.** After the always-on apply, this is a manual Auth0 Dashboard change; Auth0 is not managed by GCP Terraform. Keep using the `chronoracer-relay` application. Add the target Dashboard callback and logout URLs from `terraform output dashboard_oauth_callback_url` and `terraform output dashboard_uri`. Add the target Telemetry callback and logout URLs. Telemetry uses the deterministic URL `https://telemetry-{target-project-number}.{region}.run.app`; its callback is `/auth/callback`, and its logout return URL is the service root. The project number, region, and service name come from the target project and [`names.json`](../infra/contract/names.json). Keep old callbacks during cutover; remove them only after target login validation and rollback is no longer needed. Browser OAuth setup and the application name are documented in [Browser OAuth](operator-browser-oauth.md) and [Okta](component-okta.md).

   A race start request does not contain a Telemetry URL. For example, [`race_start_request.json`](../curls/relay/race_start_request.json) only supplies race configuration; Relay returns the URL generated by race Terraform in race status. The new project number changes that URL, so update Auth0's Telemetry callback before operators open the new Telemetry UI.

10. **Validate the target before teardown.** Check public DNS delegation and CNAMEs, HTTPS and application health for Relay and Dashboard, both generated Cloud Run URLs, service readiness, target Terraform plan, secret versions, and copied artifacts. Start a test race only if the migration requires runtime validation; verify its returned Telemetry URL and Auth0 login. Do not delete the old project until all required checks pass.

11. **Destroy the old stack with its original state.** Use a checkout of the original Terraform revision, original project inputs, and original backend. Ensure no race is active and destroy both old Terraform roots. Terraform-managed buckets with `force_destroy = false` must be empty first: verify their contents are preserved in the target or intentionally discarded, then remove old objects. Keep the old state bucket available through the Terraform destroy.

12. **Delete the old project and recheck production.** Request deletion of the old project only after Terraform destroy succeeds. GCP reports `DELETE_REQUESTED` while project deletion is pending. Recheck that the target project remains `ACTIVE`, target Terraform reports no changes, public DNS still delegates to the new zone, both custom HTTPS health checks pass, generated Cloud Run URLs work, and the always-on services remain ready.

## Image decisions

| Image | Action | Reason |
| --- | --- | --- |
| Controller | Rebuild from the migration branch. | It embeds both contract files and the race Terraform module, including the GCS backend bucket. |
| Core and Analysis VMs | Rebuild from the migration branch. | Packer bakes both contract files into the images. Both VMs read the artifacts bucket from the baked contract; Core also reads the race bucket. |
| Kafka VM | Copy the current image into the same family. Rebuild if its embedded Kafka settings or names change. | It embeds both contract files; current startup values remain unchanged for this migration. |
| Dashboard | Update the baked Grafana datasource default and dashboard project variables, then rebuild. | Terraform injects a project environment variable, and provisioned Grafana files also contain literal project settings. |
| Relay | Copy the required image and tag. | Terraform supplies the new project and race bucket through the mounted Relay config. |
| Telemetry | Copy the required image and tag. | The build embeds the sensor catalog; Terraform supplies deployment settings. |

Publish rebuilt images directly in the target project. The [control-plane image runbook](operator-control-plane-images.md) owns the build and publish procedure.

## Manual actions checklist

These actions require access outside Terraform:

- Link target project billing in Google Cloud and verify project ownership/domain verification.
- Change Porkbun nameservers to the new Cloud DNS zone's assigned set and verify public delegation.
- Update the existing Auth0 `chronoracer-relay` application's target Dashboard and Telemetry callback/logout allowlists. Telemetry's `run.app` host changes with the target project number; the race start request itself remains project-neutral.
- Upload secret payloads to target Secret Manager versions using the linked runbooks.
- Build/publish or copy the required images and verify target artifacts before removing old project resources.
- Request old project deletion after its Terraform stacks are destroyed.
