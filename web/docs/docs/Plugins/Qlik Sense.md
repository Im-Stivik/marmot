---
title: Qlik Sense
description: Discovers Qlik Sense analytics apps and sheets as dashboard assets.
status: experimental
---

# Qlik Sense

<div class="flex flex-col gap-3 mb-6 pb-6 border-b border-gray-200">
<div class="flex items-center gap-3">
<span class="inline-flex items-center rounded-full px-4 py-2 text-sm font-medium bg-earthy-yellow-300 text-earthy-yellow-900">Experimental</span>
</div>
<div class="flex items-center gap-2">
<span class="text-sm text-gray-500">Creates:</span>
<div class="flex flex-wrap gap-2"><span class="inline-flex items-center rounded-lg px-4 py-2 text-sm font-medium bg-earthy-green-100 text-earthy-green-800 border border-earthy-green-300">Assets</span><span class="inline-flex items-center rounded-lg px-4 py-2 text-sm font-medium bg-earthy-green-100 text-earthy-green-800 border border-earthy-green-300">Lineage</span></div>
</div>
</div>

import { CalloutCard } from '@site/src/components/DocCard';

<CalloutCard
  title="Configure in the UI"
  description="This plugin can be configured directly in the Marmot UI with a step-by-step wizard."
  href="/docs/Populating/UI"
  buttonText="View Guide"
  variant="secondary"
  icon="mdi:cursor-default-click"
/>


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



## Example Configuration

```yaml

host: "https://your-tenant.region.qlikcloud.com"
deployment: "cloud"
api_key: "${QLIK_API_KEY}"
discover_apps: true
discover_sheets: false
filter:
  include:
    - "^sales.*"
tags:
  - "qlik"
  - "bi"

```

## Configuration
The following configuration options are available:

| Property | Type | Required | Description |
|----------|------|----------|-------------|
| api_key | string | false | API key or OAuth bearer token for Qlik Cloud |
| deployment | string | false | Deployment type: cloud or enterprise |
| discover_apps | bool | false | Discover Qlik apps as Dashboard assets |
| discover_sheets | bool | false | Discover sheets within apps (supported on enterprise via QRS) |
| external_links | []ExternalLink | false | External links to show on all assets |
| filter | Filter | false | Filter discovered assets by name (regex) |
| host | string | false | Qlik Sense host URL (e.g., https://tenant.region.qlikcloud.com or https://qlik.example.com) |
| tags | TagsConfig | false | Tags to apply to discovered assets |
| user_directory | string | false | User directory for Qlik Sense Enterprise (e.g., Internal) |
| user_id | string | false | User ID for Qlik Sense Enterprise API calls |
| virtual_proxy | string | false | Virtual proxy prefix for enterprise deployments (e.g., virtualproxy/myvp) |

## Available Metadata

The following metadata fields are available:

| Field | Type | Description |
|-------|------|-------------|
| app_id | string | Parent app identifier |
| app_id | string | Unique Qlik app identifier |
| app_name | string | Parent app name |
| description | string | App description |
| engine_object_id | string | QIX engine object ID |
| object_type | string | QRS object type |
| owner_id | string | Owner user identifier |
| published | bool | Whether the sheet is published |
| published | bool | Whether the app is published to a stream |
| resource_reload_status | string | Last reload status |
| resource_type | string | Qlik resource type (app, qvapp, etc.) |
| resource_updated_at | string | Last resource update timestamp |
| sheet_id | string | Engine object identifier for the sheet |
| space_id | string | Space the app belongs to |
| stream_name | string | Published stream name |