The Qlik Sense plugin discovers analytics apps from your Qlik deployment and catalogs them as **Dashboard** assets in Marmot.

## Prerequisites

- **Qlik Cloud** or **Qlik Sense Enterprise** with REST API access
- An API key or OAuth bearer token with permission to list apps
- For Enterprise sheet discovery: QRS API access via a service account

:::tip[Authentication]

**Qlik Cloud:** Create an API key in the Qlik Cloud Management Console and pass it as `api_key`. The key is sent as a `Bearer` token to the Items REST API.

**Qlik Sense Enterprise:** Provide a JWT or API token plus `user_directory` and `user_id` for the `X-Qlik-User` header used by the QRS API. Set `virtual_proxy` if your deployment uses a virtual proxy prefix.

:::

## What gets discovered

| Qlik resource | Marmot asset type | Notes |
|---|---|---|
| App (cloud) | Dashboard | Via `/api/v1/items?resourceType=app` |
| App (enterprise) | Dashboard | Via QRS `/qrs/app/hublist/full` |
| Sheet (enterprise) | Dashboard | Optional; linked to parent app with `CONTAINS` lineage |

Sheet discovery on Qlik Cloud requires the QIX Engine API and is not yet supported via REST. Leave `discover_sheets: false` for cloud deployments.

## Example pipeline

```yaml
name: qlik_dashboards
runs:
  - qliksense:
      host: "https://your-tenant.region.qlikcloud.com"
      deployment: cloud
      api_key: "${QLIK_API_KEY}"
      discover_apps: true
      tags:
        - qlik
        - bi
```
